# Distributed Job Scheduler

A multi-tenant background job scheduler built on **FastAPI + MongoDB only**. There's no Redis, no broker and no queue library: the queue logic is built here.

It provides lease-based atomic claiming, fencing tokens against zombie workers, weighted fair scheduling across tenants (Start-time Fair Queueing), retries with backoff and jitter, a dead-letter queue with replay, job DAGs with cascading failure policies, and cron schedules.

| Document | What's in it |
|---|---|
| [ARCHITECTURE.md](ARCHITECTURE.md) | Diagrams, data model, claim, leases/fencing, time, fairness, failure-halfway table, AWS and scaling, **failure and threat note** |
| [DSA.md](DSA.md) | Index vs heap, big-O, **`explain()` proof**, topological sort and cascade, SFQ with a worked example |
| [NOT_DONE.md](NOT_DONE.md) | **What has not been done and why**: optional extras, known gaps, security limits, what wasn't tested |
| [DESIGN_RATIONALE.md](DESIGN_RATIONALE.md) | **Reasoning for every task (commit by commit) and every design decision**, with trade-offs |
| [DECISIONS.md](DECISIONS.md) | Key decisions, **what the AI got wrong and how it was caught**, how the work was verified |

---

## Quick start (one command)

```bash
cp .env.example .env        # optional: every value has a safe default
docker compose up --build   # starts mongo (replica set), seed, api, 3 workers
```

Wait until the API is healthy (`docker compose ps` shows `healthy`, or `curl localhost:8000/health`). Then:

```bash
curl -s -X POST localhost:8000/jobs \
  -H 'X-API-Key: demo-key-alpha-change-me' -H 'content-type: application/json' \
  -d '{"type":"echo","payload":{"hello":"world"}}'
# → {"id":"…","status":"pending",…}

curl -s localhost:8000/jobs/<id> -H 'X-API-Key: demo-key-alpha-change-me'
# → {"status":"succeeded","result":{"hello":"world"},"attempts":1,"fencing_token":1,…}
```

Interactive API docs: http://localhost:8000/docs

### Demo tenants

| Tenant | Weight | API key (`X-API-Key`) |
|---|---|---|
| `alpha` | 1 | `demo-key-alpha-change-me` |
| `beta` | 1 | `demo-key-beta-change-me` |
| `gamma` | 3 | `demo-key-gamma-change-me` |

These keys are demo placeholders, set through `SEED_TENANTS` in `.env`. Only their SHA-256 hashes are stored. The `seed` service runs once per `up`; it upserts by tenant name, so running it again never creates duplicates.

### What starts

* `mongo`: MongoDB 7 as a single-node replica set (not published on the host by default) (needed for transactions). The healthcheck runs `rs.initiate` on first boot by itself. Data lives in the named volume `mongo_data`.
* `seed`: a one-shot job that creates indexes and demo tenants (it restarts on failure).
* `api`: FastAPI on port **8000**, with a healthcheck on `GET /health`.
* `worker` × `${WORKER_COUNT:-3}`: separate processes (containers), each with its own id.

The API and workers wait for Mongo to be healthy. They also retry with backoff if Mongo goes away briefly; during an outage the API answers `503 database_unavailable` with `Retry-After` (verified by stopping Mongo). All containers run as a non-root user on `python:3.12-slim`.

### Kill a worker on purpose (crash recovery)

Each job shows the worker running it in `worker_id`. In Docker that's the container id, so you can pass it straight to `docker kill`:

```bash
docker kill --signal SIGKILL <worker_id>        # e.g. the worker_id from GET /jobs/{id}
docker kill --signal SIGKILL jobsched-worker-2  # or by container name
docker start jobsched-worker-2                  # bring it back
```

The job's lease expires (30 s by default), another worker picks it up with fencing token +1, and `attempts` goes up by one. For quick demos, start with short leases:

```bash
LEASE_SECONDS=6 HEARTBEAT_SECONDS=2 BACKOFF_BASE_SECONDS=1 docker compose up --build -d
```

Graceful stop: `docker compose stop worker` sends SIGTERM. The worker stops claiming, finishes its current job (up to `SHUTDOWN_GRACE_SECONDS`), or else gives the lease back.

### Demo script (for the recording)

```bash
./scripts/demo.sh            # all scenarios, against the running stack
./scripts/demo.sh zombie     # one of: normal | crash | zombie | fair | dlq | workflow
docker compose logs -f worker   # in another terminal: JSON logs with job_id/worker_id/token
```

It covers a normal run, a worker SIGKILLed mid-job, a zombie worker frozen with `docker pause` and then rejected by its fencing token, fair sharing between weights 1/1/3, retries reaching the DLQ and a replay, and a workflow with a failed parent (cancel, hold and continue).

---

## Tests (one command)

```bash
docker compose run --rm --build tests     # or: make test
```

This runs **195 tests** against the real MongoDB from compose, in a separate database `jobsched_test`. Nothing is mocked. They take about 60 s. The concurrency tests repeat (20 rounds for claiming, unblock and cron). Waits poll a condition with a timeout instead of using fixed sleeps, and leases and backoff are shortened (lease 1 s, heartbeat 0.3 s, backoff base 0.05 s).

To run locally instead: publish Mongo on the host with `docker compose -f docker-compose.yml -f docker-compose.dev.yml up -d`, then `pip install -r requirements-dev.txt && pytest` (it defaults to `mongodb://localhost:27017/?directConnection=true`). Each run uses its own database (`jobsched_test_<pid>`, dropped at the end), so parallel runs don't interfere. The default stack doesn't publish Mongo's port, so a local `mongod` on 27017 can't block `docker compose up`.

| Test file | Requirements proven |
|---|---|
| `test_tenant_isolation.py` | 4.1: 401 for missing or bad key; tenant B can't read, cancel, list, replay, depend on, or touch schedules of A's jobs; guessed and malformed ids give the same 404; keys stored hashed |
| `test_claiming.py` | 5.1: **50 concurrent claimers × 20 rounds**, every job claimed exactly once and none lost; a command listener checks the claim is only `findAndModify` (no read-then-write) |
| `test_leases_fencing.py` | 5.1 lease expiry (reclaimed after the lease ends, not before; heartbeat keeps it); 5.2 **zombie A (token 1) vs B (token 2)**, where A's heartbeat, success and failure are all rejected and B's result is kept; rejected even before anyone reclaims; token keeps growing across retry and replay; **clock skew ±60 s** plus a static check that lease code never reads the wall clock |
| `test_crash_recovery.py` | 4.4 / 5.1: **real worker processes**, one SIGKILLed mid-job; the job finishes on the other with attempts = 2 and token = 2 (3 rounds); SIGTERM finishes the current job and exits 0; SIGTERM past the grace period releases the lease |
| `test_fairness.py` | 5.3: **1/1/3 within 5 points over 1,000 claims** (1 and 3 concurrent claimers); a late small tenant starts within about 10 claims behind a 3,000-job backlog; an idle tenant gets no burst; a single tenant uses all capacity; priority can't jump tenants; state lives in Mongo |
| `test_priority_delay.py` | 4.2: higher priority first, FIFO on ties, `delay_seconds` and `run_at` never start early (DB time) |
| `test_retries_dlq.py` | 5.4: backoff doubles and is capped; jitter stays in [50%, 100%]; measured retry delays are inside the range; `PermanentError` skips retries; timeout counts as a failure; dead with error history; only the last 10 errors kept; replay once, second replay 409, 10 concurrent replays leave exactly one success |
| `test_idempotency_api.py` | 4.3: **same Idempotency-Key 20× concurrently creates exactly 1 job** (5 rounds); keys are per tenant; reuse with a different body gives 422; 422 format for bad inputs; cursor pagination; filters; stats; health; parents and children in detail |
| `test_dag_cascade.py` | 5.5 / 6.2: loop and self-dependency give 422 with the path; unknown key and cross-tenant references rejected all-or-nothing; 500-job limit; runs in dependency order; **3 parents finishing together unblock the child exactly once** (20 rounds); child created while its parent finishes is never stuck (10 rounds); cascade **cancel** (with recorded cause), **diamond handled once**, **hold** then continues after replay, **continue**; no double counting on replay |
| `test_cancel_cron.py` | 4.6: cancel pending or blocked (cascades); **cancel running blocks every later worker write**; the worker stops at the next heartbeat; a dead worker's cancelled job ends canceled; finished job gives 409. 4.5: **3 concurrent cron processes create exactly 1 job per tick** (20 rounds); **missed ticks create one catch-up job**; disabled schedules create nothing |
| `test_explain.py` | 6.1: the claim query uses `claim_order` with IXSCAN, no COLLSCAN and no SORT, ≤ 5 docs examined out of 20k; the reaper and children queries use their indexes |

**Tests I'm not fully sure are stable on a slow or overloaded machine:**
* `test_crash_recovery.py`: real subprocesses with a 1.5 s lease. Heavy CPU starvation could delay heartbeats beyond the lease. The test would still pass, but the job might take an extra attempt.
* `test_fairness.py::…[3]` (3 concurrent claimers) and `test_fairness_idle_tenant_…`: concurrency adds a small, bounded scheduling error. They passed 5/5 repeated runs with comfortable margin, but they're statistical by nature.
* `test_cancel_running_job_end_to_end…`: relies on a heartbeat arriving within 5 s (it's 0.3 s).

---

## API

All endpoints except `/health` need `X-API-Key`. Every error has one shape:

```json
{"error": {"code": "not_found", "message": "job not found", "details": null}}
```

| Method and path | Notes |
|---|---|
| `POST /jobs` | Body: `type` (`echo`, `sleep`, `fail`, `flaky`), `payload` (≤ 64 KB), `priority` 0–9 (default 5), `run_at` or `delay_seconds`, `max_attempts` 1–10 (default 3), `timeout_seconds` (default 300), `depends_on: [job ids]`, `on_parent_failure`: `cancel` / `hold` / `continue`. Header `Idempotency-Key`: returns 201 for a new job, 200 plus `Idempotent-Replayed: true` for a repeat. |
| `GET /jobs/{id}` | Status, attempts, fencing token, result or error, last 10 errors, parents and children |
| `GET /jobs?status=&type=&limit=&cursor=` | Newest first; `next_cursor` is opaque |
| `POST /jobs/{id}/cancel` | pending or blocked → canceled; running → `cancel_requested`; finished → 409 |
| `POST /workflows` | `{"jobs": [{"key": "a", …}, {"key": "b", "depends_on": ["a"]}]}`. `depends_on` takes local keys or existing job ids. All-or-nothing, ≤ 500 jobs, supports `Idempotency-Key` |
| `GET /workflows/{id}` | Key → job id |
| `POST /schedules`, `GET /schedules`, `PATCH /schedules/{id}` (`{"enabled": bool}`), `DELETE /schedules/{id}` | `{"cron": "*/5 * * * *", "job": {"type": "echo", …}, "enabled": true}` |
| `GET /dlq`, `POST /dlq/{id}/replay` | Replay of a non-dead job gives 409 |
| `GET /stats` | Counts by status |
| `GET /health` | 200 `{"status":"ok","database":"up"}` or 503 |

Job types: `echo` returns its payload. `sleep` takes `{"seconds": N}`. `fail` always fails; `{"permanent": true}` raises `PermanentError`. `flaky` takes `{"fail_rate": 0.5}`.

## The guarantee

**At-least-once execution, at-most-once result.** A handler may run more than once: after a worker crash, a freeze, or a lost network reply, the job is re-run elsewhere. Only the run holding the current fencing token can save anything. Every write by a worker is checked against `{_id, fence, status: running, lease_until > $$NOW}` in the same atomic update.

**What this means for handler authors:** make side effects idempotent (for example, pass the job id as an idempotency key to payment or email APIs). Don't keep state outside the job that assumes a single run. Return the result instead of writing it somewhere else.

## Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `LEASE_SECONDS` | 30 | Lease length |
| `HEARTBEAT_SECONDS` | lease / 3 | Heartbeat interval (leave unset to derive it from the lease) |
| `BACKOFF_BASE_SECONDS` / `BACKOFF_CAP_SECONDS` / `BACKOFF_JITTER_MIN` | 2 / 300 / 0.5 | Delay = min(cap, base·2^(N−1)) · U(jitter_min, 1) |
| `WORKER_COUNT` | 3 | Worker replicas |
| `POLL_MIN_SECONDS` / `POLL_MAX_SECONDS` | 0.2 / 1.0 | Random idle pause |
| `SHUTDOWN_GRACE_SECONDS` | 20 | SIGTERM: time to finish before releasing the lease |
| `SEED_TENANTS` | demo tenants | `name:weight:key,…` |
| `MONGO_URI`, `MONGO_DB`, `LOG_LEVEL` | | |

## Assumptions (where the brief was silent)

1. **Default priority is 5** (the middle of 0–9).
2. **Unknown job types are rejected at creation** (422), not at run time.
3. **Lease expiry counts as a failed attempt** and goes through the same backoff as a handler error (the brief lists it as a failure). A cancel-requested job whose lease expires ends `canceled`, not retried.
4. **A SIGTERM lease release hands the attempt back.** The run was interrupted by us, not failed by the job, so a deploy never pushes a job to the DLQ. The job is immediately claimable again with no backoff, and the release is still recorded in its error history. Crashes (SIGKILL, freezes) *do* count, so a poison job still ends in the DLQ.
5. **Cancel of a running job:** once `cancel_requested` is set, *every* later write by that worker is rejected, even one that arrives before its next heartbeat. The worker or the reaper then sets `canceled`.
6. **A late write after the lease expired is rejected** even if nobody has reclaimed the job yet (`lease_until > $$NOW` is part of the guard).
7. **Cron catch-up:** if ticks were missed, exactly **one** job is created, for the **most recent** missed tick, and `next_run_at` jumps past now. Re-enabling a disabled schedule doesn't back-fill the disabled period. Cron jobs start immediately at their tick with the template's settings.
8. **Cascade:** each descendant applies its *own* `on_parent_failure`, and a cancelled job counts as a failed parent for its children. With the default `cancel` everywhere, the whole subtree is cancelled.
9. **New job whose parent is already dead or canceled:** `cancel` creates it as canceled, `hold` creates it blocked, `continue` creates it pending.
10. **Replaying a dead parent doesn't revive children the cascade already cancelled.** `hold` children resume when the replayed parent succeeds.
11. **`Idempotency-Key` reused with a different body gives 422** (for both `/jobs` and `/workflows`). The key is scoped per tenant, and keys don't expire.
12. **Cursor pagination** is newest-first by `_id`. A malformed job id answers 404 (same as unknown), not 422.
13. **Fairness counts one claim as one unit of work**, so a retry is charged again.
14. **Job ids** are MongoDB ObjectIds.

## Known limitations

The full list, with reasons and next steps, is in [NOT_DONE.md](NOT_DONE.md). The short version:

* **Not built (optional extras):** `/metrics`, per-tenant running caps and rate limits (429), job cost, an audit-log API, SSE. JSON structured logs and SIGTERM drain are done.
* There's **no per-tenant cap on job count or creation rate**, so a tenant can fill the disk.
* **Picking a tenant costs about one MongoDB round trip per idle tenant** per claim (idle tenants sort first; see DSA.md §6.3). That's fine for a handful of tenants, but not for hundreds of mostly idle ones; DSA.md gives the O(log T) design.
* **The per-tenant schedule limit (50)** is checked with count-then-insert, so concurrent `POST /schedules` calls can slightly exceed it.
* **A handler that ignores cancellation** makes its worker exit after 5 s so Docker restarts it; the job's lease expires and it is retried.
* Charging fairness is a second atomic write after the claim. A crash in between gives one free job.
* **Synchronous / CPU-bound handlers** would block the worker's event loop and its heartbeat. The built-in handlers are async.
* A `hold` child of a *canceled* parent stays blocked forever (only dead jobs can be replayed).
* There's **no key rotation and no retention** (TTL) for finished jobs. The virtual time is a float that grows forever (fine for years of claims, but never renormalised).
* `DocumentDB` compatibility is untested (it relies on `$$NOW` in pipeline updates and on transactions).

## Project layout

```
app/
  api/            FastAPI app, routes, auth dependency
  queue.py        claim / heartbeat / complete / fail / release / reap (fencing)
  fairness.py     SFQ tenant selection and atomic charge
  dag.py          cycle detection, topo sort, unblock, cascade
  services.py     job and workflow creation, cancel, replay
  cron.py         schedule ticking (exactly once per tick)
  worker.py       worker process (python -m app.worker)
  seed.py         demo tenants (python -m app.seed)
tests/            174 tests, one file per requirement area
scripts/demo.sh   recorded-demo scenarios
docs/             explain() output, running AI-corrections log
```

## AI history

This project was built with Claude Code. The full conversation (prompts, answers, corrections, debugging) is exported separately as required by the brief. [DECISIONS.md](DECISIONS.md) lists the code the AI got wrong and how each problem was caught.
