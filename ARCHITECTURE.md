# Architecture

## 1. System parts and flow

```
                 X-API-Key                       ┌──────────────────────────────┐
  client ───────────────────▶  API (FastAPI)  ──▶│                              │
     ▲      POST /jobs          :8000           │          MongoDB              │
     │      GET  /jobs/{id}                      │  (single-node replica set,   │
     │                                            │   the ONLY shared state)     │
     │                                            │                              │
     │                        ┌─ worker 1 ──────▶│  jobs        tenants         │
     └── reads result ─────── ├─ worker 2 ──────▶│  schedules   workflows       │
                              └─ worker 3 ──────▶│  scheduler_state (fair vclock)│
                                 each worker:     └──────────────────────────────┘
                                 • reap expired leases
                                 • claim (SFQ tenant → priority/age job)
                                 • run handler + heartbeat
                                 • fenced complete / fail
                                 • cron tick loop (every ~1s)
```

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant M as MongoDB
    participant W as Worker
    C->>A: POST /jobs (X-API-Key, Idempotency-Key)
    A->>M: txn: check parents, insert job (status pending|blocked)
    A-->>C: 201 {id, status}
    loop every poll (random 0.2–1s when idle)
        W->>M: reap expired leases (CAS per job)
        W->>M: findAndModify(pending, run_at<=$$NOW) → running, fence+1, lease=$$NOW+30s
    end
    par heartbeat every lease/3
        W->>M: update {_id, fence, running, lease_until>$$NOW} → lease_until=$$NOW+30s
    end
    W->>M: txn: fenced update → succeeded + unblock children
    C->>A: GET /jobs/{id}
    A->>M: find {_id, tenant_id}
    A-->>C: {status: succeeded, result}
```

There are three process types. All of them talk only to MongoDB:

* **API** (one container, uvicorn): validates input, authenticates by API key and writes jobs. It never runs jobs.
* **Workers** (3 containers, `deploy.replicas: ${WORKER_COUNT}`): each is a separate process with one job slot. Workers know nothing about each other.
* **Cron loop**: runs inside every worker. There's no special scheduler leader. Correctness comes from a unique index, not from leader election.

## 2. Data model

| Collection | Contents |
|---|---|
| `tenants` | `_id` (name), `key_hash` (SHA-256 of the API key), `weight`, `vtime` (fair-queue virtual time) |
| `jobs` | id, tenant_id, type, payload, priority, status, run_at, attempts, max_attempts, timeout_seconds, `fence` (token), lease_until, worker_id, cancel_requested, result, last_error, `errors` (last 10), `parent_ids`, `pending_parents`, `resolved_parents`, on_parent_failure, canceled_by, idempotency_key + request_hash, schedule_id + scheduled_for, workflow_id, timestamps |
| `schedules` | tenant_id, cron, job template, enabled, `next_run_at`, last_fired_for |
| `workflows` | tenant_id, key→job id map, idempotency_key |
| `scheduler_state` | one doc `{_id:"fair", vclock}`: the system virtual time |

| Index | Serves |
|---|---|
| `jobs.claim_order (tenant_id, status, priority -1, run_at 1)` | The claim. Equality on tenant+status, the same order as the claim's sort, and `run_at <= $$NOW` as an index bound. No sort stage. |
| `jobs.running_by_lease (lease_until)` partial `{status:"running"}` | The reaper looking for expired leases. Only running jobs are in it, so it stays small. |
| `jobs.children (parent_ids)` multikey | Finding a job's children (unblock, cascade, GET detail). |
| `jobs.list_all / list_status / list_type (tenant_id, [status\|type], _id -1)` | `GET /jobs`, `/dlq` cursor pagination. Also `/stats` via the claim_order prefix. |
| `jobs.idempotency (tenant_id, idempotency_key)` unique, partial | One job per Idempotency-Key per tenant. |
| `jobs.cron_tick (schedule_id, scheduled_for)` unique, partial | One job per schedule tick. |
| `tenants.key_hash` unique | Auth lookup. |
| `schedules.due (enabled, next_run_at)` | Cron loop. |

**Millions of jobs.** The claim never touches finished jobs. It seeks straight to `(tenant, "pending", priority 9…0)` and reads the first entry whose `run_at` has passed. `explain()` shows 1 key and 1 document examined out of 20,000 (see DSA.md). The cost grows with log N, not N.

**Fairness state** lives in `tenants.vtime` plus `scheduler_state.vclock`. It has to be in the DB because 3 independent processes must agree on it. In-process memory would give each worker its own, wrong idea of who is owed service.

## 3. The claim

```python
db.jobs.find_one_and_update(
  {"tenant_id": T, "status": "pending", "$expr": {"$lte": ["$run_at", "$$NOW"]}},
  [{"$set": {"status": "running",
             "fence":    {"$add": [{"$ifNull": ["$fence", 0]}, 1]},
             "attempts": {"$add": [{"$ifNull": ["$attempts", 0]}, 1]},
             "lease_until": {"$add": ["$$NOW", lease_ms]},
             "started_at": "$$NOW", "worker_id": W, "cancel_requested": False}}],
  sort=[("priority", -1), ("run_at", 1)], return_document=AFTER)
```

**Why two workers can't both succeed.** `findAndModify` on one document is atomic. The first worker's update changes `status` to `running`, so a second worker evaluating the same document no longer matches the filter and moves on to the next one. This is proven by `test_50_concurrent_claimers_each_job_claimed_exactly_once` (20 rounds × 50 claimers). `test_claim_is_single_atomic_operation_not_read_then_write` checks with a command listener that only `findAndModify` touches `jobs`.

**If the reply is lost on the network.** The job is `running` with a lease, but no worker knows about it. Nobody heartbeats it, so the lease expires and the reaper sends it back to `pending` (attempt counted, backoff applied). The job is delayed by one lease length, never lost. PyMongo's retryable writes may retry `findAndModify` once. The server deduplicates that by transaction number, so it can't claim two jobs.

## 4. Leases and fencing

```
t0  claim            fence=1  lease_until = $$NOW + 30s
t0+10 heartbeat      filter {_id, fence:1, running, lease_until>$$NOW} → lease_until=$$NOW+30s
t0+20 heartbeat      ...
      (worker frozen / killed — no more heartbeats)
t_exp lease_until passes
      any worker's reaper: CAS {_id, fence:1, running, lease_until:<old>, lease_until<$$NOW}
                           → pending (run_at=$$NOW+backoff) or dead (no attempts left)
      claim by worker B   fence=2
```

**Zombie, step by step** (also shown live by `scripts/demo.sh zombie`):
1. A claims the job: token 1.
2. A is frozen (`docker pause`). Its heartbeats stop.
3. The lease expires by DB time. B's reaper moves the job to `pending`. B claims it: token 2.
4. B finishes: `{_id, fence:2, running, …}` matches, so the job is `succeeded` with B's result.
5. A wakes up. Its heartbeat or completion filters on `fence:1` and `status:"running"`, matches nothing, and raises `LeaseLost`. A throws its result away. Log: `write rejected by fencing token: … token 1 no longer valid (status=succeeded, current token=2)`.

**Writes that carry the token:** heartbeat, complete, fail, release and finalize_cancel. The check is part of the update filter itself (`app/queue.py::_owned_filter`), so it's one atomic operation. There's no read-then-check. The filter also requires `lease_until > $$NOW`, so a zombie is rejected *even before* anyone else has reclaimed the job.

**Guarantee:** a handler runs **at least once**. After a crash or freeze it may run again elsewhere, but **at most one run saves a result**. For handler authors this means: make external side effects idempotent (use the job id as the idempotency key downstream). Don't assume "my handler is running" means "I own the job". And check results only through the job record.

## 5. Time

* Every lease decision uses **`$$NOW` inside the update**, which is the MongoDB server clock: claim start, `lease_until`, heartbeat renewal, the expiry check in the reaper, the `lease_until > $$NOW` guard on writes, and `run_at <= $$NOW` for delayed jobs and backoff.
* Python code that needs "now" (cron tick math, `delay_seconds`) calls `db_now()`, which reads `localTime` from the `hello` command.
* The worker uses only the **monotonic** loop clock, and only to decide it has run too long (`timeout_seconds`) or hasn't renewed for a whole lease.
* **A worker's wrong clock breaks nothing**, because it's never read. With a design that used local time, a +60 s worker would steal live leases and a −60 s worker would keep zombie jobs alive for an extra minute. `test_clock_skew_*` runs with `time.time` shifted by ±60 s and statically checks that lease modules never call the wall clock.
* **The remaining risk is the DB clock itself.** If the primary's clock jumps, all leases shift together. That's consistent, but a forward jump could expire live leases early (the fencing token still prevents a double result).

## 6. Fairness

**Algorithm: Start-time Fair Queueing (SFQ).** It's explained in plain words below; DSA.md has the full worked example.

Each tenant has a virtual time: "how much service it has received, divided by its weight". To pick the next job, take the tenant with the smallest virtual time that has a ready job. Charge it `1/weight`. A weight-3 tenant's clock moves three times slower, so it comes up three times as often: with weights 1, 1, 3 the sequence repeats as `C A B C C`, which is 20/20/60.

A tenant coming back from idle starts at the current system virtual time instead of its old low value. So it can't cash in a backlog of "credit".

**What it costs to keep this in the DB:** about 3 extra small round trips per claim (read the tenants, charge the tenant, bump the vclock). There's also contention on the `scheduler_state` document and the tenant documents, because every claim writes them. With 3 workers that's negligible. At hundreds of workers the single `vclock` document becomes a hot spot (see §10).

The charge is a separate atomic update after the claim. If a worker dies between the two, the tenant gets one job for free. That's a bounded error, and I chose it over a multi-document transaction on every claim.

## 7. Retries and the DLQ

* **Failure** means one of: the handler raised, `timeout_seconds` was exceeded (the heartbeat stops renewing and the run is recorded as failed), or the lease expired (worker crash or freeze, handled by the reaper).
* **Delay before attempt N+1** = `min(cap, base·2^(N−1)) · U(jitter_min, 1)`. The defaults are 2 s, 300 s and 0.5, all set by env. It's computed on the worker and applied as `run_at = $$NOW + delay`.
* **When it goes to the DLQ (`status: dead`):** when attempts reach `max_attempts`, immediately on a `PermanentError`, or when the reaper finds a lease expired with no attempts left. That last one is the poison-job case: every claim counts as an attempt, so a job that keeps killing its workers ends up here. The last 10 errors are kept, each with `at`, `worker_id`, `attempt`, `message` and `kind`.
* **Replay** is a conditional update `{status: dead} → pending`. It sets `attempts=0`, `run_at=$$NOW` and `replay_count+1`. Error history and `fence` are untouched, so the next claim gets the next token. A second replay matches nothing and returns 409, so no extra work is created. Children held with `hold` continue once the replayed parent succeeds.

## 8. DAG and cascade

* **Storage.** Each child stores `parent_ids` (with the multikey index `children`), `pending_parents` (a counter) and `resolved_parents` (which parents have already been counted).
* **Cycle detection** happens on `POST /workflows`, in memory, before any write. It's an iterative three-colour DFS that returns one loop path (`a -> b -> c -> a`), followed by Kahn's algorithm for insert order. A single `POST /jobs` can't create a cycle, because nothing can depend on a job that doesn't exist yet.
* **Unblock exactly once.** The parent's success write runs in a transaction with:
  1. `update_many({parent_ids: P, status: blocked, resolved_parents: {$ne: P}}, {$inc: {pending_parents: -1}, $addToSet: {resolved_parents: P}})`
  2. `update_many({parent_ids: P, status: blocked, pending_parents: 0}, {$set: {status: pending}})`

  The second update changes the field it filters on, so it can match a child only once. When two parents commit at the same time, they both write the same child document. MongoDB detects the write conflict, and the driver retries the loser's transaction, which then sees the other parent's decrement. `test_parents_finishing_together_unblock_child_exactly_once` (20 rounds) asserts `unblock_count == 1`.
* **Child created while its parent finishes.** Creating a job reads its parents *and* writes to them (`$inc child_count`) inside the same transaction. That forces a write conflict with a concurrent "parent succeeded" transaction. Without it, snapshot isolation allows write skew: the child reads the parent as running, the parent's unblock misses the not-yet-committed child, and the child is blocked forever. This is tested by `test_child_created_while_parent_finishes_is_never_left_blocked`.
* **Cascade without double work.** The walk is breadth-first from the failed job. Each child is cancelled with a conditional update on `status: blocked`, so a job already cancelled through another parent isn't touched again. A `visited` set prevents re-enqueueing in diamond shapes. The walk ends because the graph is acyclic and each job is enqueued at most once. Cancelled children record `canceled_by`.

## 9. Failure halfway

| Failure | State left | Recovery |
|---|---|---|
| Worker dies mid-job | Job `running` with a lease that is no longer renewed | Any worker's reaper sees `lease_until < $$NOW`, moves it to pending with backoff (or dead), and another worker claims it with token+1. The reaper runs before every claim *and* on each worker's 1 s background timer, so it works even if the only surviving worker is busy with a long job. Proven with real SIGKILL in `test_crash_recovery_*`. |
| API dies after saving a job, before replying | Job exists; the client got a timeout | The client retries with the same `Idempotency-Key` and gets the same job (200, `Idempotent-Replayed: true`). Without a key, the retry creates a second job; that's documented and why the key exists. |
| Workflow created halfway | Nothing: the workflow doc and all jobs are inserted in **one transaction** | All-or-nothing. A crash before commit leaves no jobs. |
| Cron loop dies between choosing a tick and creating the job | `next_run_at` still points at the tick (it's advanced *after* the insert) | The next loop on any worker re-runs the tick. The unique index `(schedule_id, scheduled_for)` makes the insert idempotent. If it died after the insert but before advancing, the retry hits DuplicateKey and just advances. |
| Parent finishes, child update fails | Impossible: same transaction | — |

## 10. Running it for real on AWS, and scaling

* **Compute.** ECS on Fargate: an API service behind an ALB, and a worker service with its own task definition. EKS only if the company already runs Kubernetes.
* **Database.** MongoDB Atlas (a dedicated cluster in the same region, with VPC peering or PrivateLink). DocumentDB is *not* a safe drop-in. Its `$$NOW`, pipeline updates and transaction semantics differ, and this design depends on those, so I'd need to test them first.
* **Secrets.** The Mongo URI goes in AWS Secrets Manager, injected as task env by ECS. Tenant API keys are stored hashed (as now), with a key-rotation endpoint.
* **Deploys without losing jobs.** ECS sends SIGTERM. The worker stops claiming, finishes its job within `SHUTDOWN_GRACE_SECONDS`, or releases the lease and hands the attempt back, so a deploy never dead-letters a job. ECS `stopTimeout` should be at least the grace period. A hard kill is still safe: the lease expires and the job retries (at-least-once).
* **Autoscaling.** Target tracking on a custom CloudWatch metric, ready jobs per worker. It comes from a tiny metrics task that counts `status:pending, run_at<=now` per tenant every 30 s, plus API p95 latency for the API service.
* **Monitoring.** JSON logs (`job_id`, `tenant_id`, `worker_id`, `token` on every line) go to CloudWatch Logs or OpenSearch. I'd alarm on DLQ growth, lease-expiry rate, oldest-ready-job age, and claim latency.

**What breaks first at 100×:**
1. **The fairness hot spot.** Every claim reads all tenants, probes each idle tenant with an empty `findAndModify`, and writes `scheduler_state.vclock`. At 300 workers and 10k tenants that becomes the bottleneck. Fix: keep a `has_ready` flag or count per tenant, plus an index on `(has_ready, vtime)`, so picking a tenant is one indexed `find_one` instead of a scan of all T tenants. Shard vclock per worker group.
2. **Idle polling.** With 300 workers it adds up. Fix: longer idle backoff, or a change stream to wake workers.
3. **The jobs collection size.** Fix: a TTL index or archive for finished jobs, and shard on `tenant_id` (the claim is already tenant-scoped).
4. **Transaction conflicts** on very wide fan-in DAGs (500 parents finishing at once). Fix: batch the child decrements.

## What I left out and what I would build next

* **Optional extras I didn't do:** the `/metrics` endpoint, per-tenant running caps and rate limits (429), job cost in fair scheduling, an audit-log API, and SSE live status. Structured JSON logs and SIGTERM graceful drain *are* done.
* **Fairness in O(log T).** The tenant pick currently scans all T tenants (see DSA.md).
* **A `hold` child whose parent is *canceled*** stays blocked forever, because a canceled job can't be replayed. It needs a "release held children" operation.
* **Replaying a dead parent doesn't revive children that the cascade already cancelled.** It needs a "replay subtree" option.
* **Synchronous / CPU-bound handlers** would block the event loop and the heartbeat, so the lease is lost and the job reruns. A handler process pool would fix that.
* **Retention** of finished jobs (TTL index) and API-key rotation.

---

# Failure and threat note

1. **Queue flooding / huge payloads.** *Partly defended.* The payload is capped at 64 KB, the request body at 16 MB, workflows at 500 jobs, parents at 100, and schedules at 50 per tenant. Fair scheduling means a flooding tenant only hurts itself. **Not defended:** total job count or creation rate per tenant (no 429), so a flood can still fill the disk.
2. **Guessing other tenants' ids.** *Defended.* Every query includes `tenant_id`. Malformed, unknown and foreign ids all give the same 404 body. ObjectIds are guessable-ish, but guessing gains nothing.
3. **Huge, deep or hidden-loop workflows.** *Defended.* Max 500 jobs; the iterative DFS is O(V+E) and won't overflow the stack (tested with a 5000-deep chain); self-loops and hidden loops are rejected with the path; cross-tenant references are rejected; everything happens in one transaction.
4. **Poison job (crashes or hangs every worker).** *Defended.* Every claim is an attempt, so after `max_attempts` crashes it's dead. A hang hits `timeout_seconds`. **Limit:** a *synchronous* hang blocks the worker until its lease is lost (see "left out").
5. **A client retrying after a timeout.** *Defended* when the client sends `Idempotency-Key` (a unique index; 20 concurrent copies are tested). Reusing a key with a different body gives 422. *Not defended* without a key; that's by design.
6. **A slow, frozen or disconnected worker coming back.** *Defended* with fencing tokens and the `lease_until > $$NOW` guard. Its writes are rejected and its result discarded (demoed with `docker pause`).
7. **Wrong clocks.** *Worker clock: defended* (never read for leases). *DB clock:* trusted; a jump shifts all leases together (fencing still prevents double results).
8. **A stolen API key.** *Not defended* beyond hashing at rest. There's no rotation, expiry or IP allow-list, and a thief has full tenant access until the key is re-seeded. I'd add rotation, per-key scopes and audit logs next.
9. **A cron expression creating many jobs.** *Bounded.* With 5-field cron the maximum is 1 job per minute per schedule, at most 50 schedules per tenant, and missed ticks create at most one catch-up job.
