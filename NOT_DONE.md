# What has not been done, and why

The brief says: *"Incomplete but honest is better than unfinished but claimed as done."* This file lists everything that isn't done, is only partly done, or is done with a known weakness, with the reason for each and what I would do next.

Everything not listed here is implemented and covered by tests (see the test map in [README.md](README.md)).

**Contents:** 1. Submission items not in the repo · 2. Optional extras (§11) · 3. Known gaps in core behaviour · 4. Security and abuse limits · 5. What was not tested or verified · 6. Out of scope by the brief

---

## 1. Submission items that are not in the repository

| Item (§12) | Status | Why |
|---|---|---|
| **Complete AI history** | Not in the repo | It's the export of the Claude Code conversation used to build this, and can only be produced from the chat client. It's submitted alongside the repo, unedited. |
| **Demo recording / screenshots** | Not in the repo | It needs a screen recording made by a person. Everything needed is ready: `scripts/demo.sh` runs all six required scenarios against the live stack, and each has been run successfully. |

---

## 2. Optional extras (§11)

The brief says to try these only after everything else works, and that they never make up for missing core features. I spent the time on the core and on a second review pass, which found 9 real bugs. That was the better trade.

| Extra | Status | Why not | How I'd build it |
|---|---|---|---|
| **Audit log + API** | ❌ Not built | Optional. A partial substitute exists: each job keeps its last 10 errors (time, worker, attempt, message), and every worker log line has job id, tenant, worker and token. | An `audit` collection written in the same transaction as each state change, indexed `(tenant_id, _id)`, exposed as `GET /audit?job_id=` with cursor pagination. |
| **`/metrics`** | ❌ Not built | Optional. `GET /stats` gives per-tenant counts by status. | A Prometheus endpoint: queue depth per tenant (an aggregation on `claim_order`), and counters for claims, retries and lease expiries emitted by the workers. Wait time = `started_at − run_at` as a histogram. |
| **Job cost (1–10) in fairness** | ❌ Not exposed | Optional. The fairness code is ready: `fairness.charge()` already takes a `cost` argument (each job is charged 1/weight × cost), but there's no API field for it yet. | Add `cost: int = Field(1, ge=1, le=10)` to the job model, store it, and pass `doc["cost"]` to `charge()`. Add a test that weights × costs produce the expected shares. |
| **Per-tenant limits + 429** | ❌ Not built | Optional. Only the size limits exist (payload, workflow, parents, schedules). | A token bucket per tenant in a `rate_limits` document, updated atomically with a pipeline. For the running cap, add a `running < cap` condition to the claim (a per-tenant counter updated with the claim). |
| **Live status via SSE** | ❌ Not built | Optional. Clients poll `GET /jobs/{id}`. | A `StreamingResponse` fed by a MongoDB change stream filtered on `_id` and `tenant_id` (the replica set is already there, so change streams work). |
| **Structured logs** | ⚠️ Partly done | Worker and app logs are JSON, with `job_id`, `tenant_id`, `worker_id`, `token`, `attempt` and `outcome`. **Not done:** uvicorn's own access logs are still plain text, and **there's no test for the log format**, so it probably earns no bonus (the brief says extras must "work and are tested"). | Pass a JSON `log_config` to uvicorn, and add a test that captures a job's log lines across two workers. |
| **Graceful drain** | ✅ Done | SIGTERM stops new claims, finishes the current job within `SHUTDOWN_GRACE_SECONDS`, or releases the lease. Tested with real processes. | — |

---

## 3. Known gaps in core behaviour

These work correctly for the brief's tests and demo, but have limits worth knowing.

| Gap | Why it was left | Impact | Fix |
|---|---|---|---|
| **Fairness costs about one DB round trip per idle tenant per claim.** Idle tenants sort first, because their virtual time is clamped to the system clock, so each claim first probes them with an empty `findAndModify`. | With 3 tenants this is a few sub-millisecond indexed calls, and the simple version is obviously correct. I chose correctness first within the time limit. | Fine for a handful of tenants; slow with hundreds of mostly idle ones. | A `has_ready` / `next_ready_at` field per tenant with an index, so picking a tenant is one O(log T) query (designed in DSA.md §6.3). |
| **The fairness charge is a separate write after the claim.** | A transaction on every claim (the hottest path) would add latency and conflicts. | A worker crash between the two writes gives that tenant one job "for free". | Accept it (bounded), or charge inside a transaction. |
| **A `hold` child whose parent was *canceled* stays blocked forever.** | Only `dead` jobs can be replayed (the brief defines replay for the DLQ). A canceled parent can't succeed later. | The child stays visible as `blocked`; the client can cancel it. | A `POST /jobs/{id}/release-hold` endpoint, or treat canceled like dead for hold children. |
| **Replaying a dead parent doesn't bring back children the cascade already cancelled.** | The brief defines replay for one job; reviving a subtree is a policy decision it doesn't make. | The client must resubmit those children. | A `replay?cascade=true` option that resets cancelled descendants to blocked. |
| **Synchronous or CPU-bound handlers aren't supported well.** | The built-in handlers are all async. A blocking handler freezes the worker's event loop, including its heartbeat. | The lease is lost, the job reruns elsewhere, and a handler that ignores cancellation makes its worker exit after 5 s (Docker restarts it). | Run handlers in a process pool, with a hard kill on timeout. |
| **A SIGTERM release hands the attempt back.** | So a deploy never pushes a job into the DLQ ("give the lease back cleanly"). | A job that always outlives the grace period could cycle across many deploys. Each run is still capped by `timeout_seconds`. | Count releases separately and dead-letter after N. |
| **The schedule limit (50 per tenant) can be exceeded slightly.** | It's a count-then-insert check; the limit is a soft guard, not a guarantee the brief asks for. | Concurrent `POST /schedules` calls can each pass the count. | A per-tenant counter document with a conditional `$inc`. |
| **Cancel retries up to 10 times** if the job keeps changing state, then returns 409 "retry". | It needs a bound, and 10 is far more than a real job changes state in a few milliseconds. | Practically never seen. | — |
| **Cron is minute-level and UTC only.** | The brief specifies 5-field cron in UTC. | No seconds, no time zones. | — |
| **The tenant virtual time is a float that keeps growing.** | Simple; float precision is fine for many years of claims. | None in practice. | Periodically subtract the minimum from all tenants and the vclock. |
| **There's no retention** for finished jobs. | Not required; the history is useful for review. | The collection grows forever. | A TTL index on `finished_at` (for example 30 days), or archiving. |
| **`payload` must be a JSON object.** | The brief says "JSON payload". An object is the common case and keeps handlers simple. | An array or scalar payload gives 422. | Accept any JSON value. |
| **The workflow size limits interact.** 500 jobs × 64 KB payloads is about 32 MB, but the request body limit is 16 MB. | A 16 MB body limit protects the API. | A maximum-size workflow with maximum-size payloads can't be sent in one request. | Raise the body limit for `/workflows`, or document a combined limit. |

---

## 4. Security and abuse: what isn't defended

(See also the threat note in [ARCHITECTURE.md](ARCHITECTURE.md).)

| Not defended | Why | Next step |
|---|---|---|
| **No quota on job count or creation rate** per tenant | Rate limiting is an optional extra (§11) that wasn't built. | A per-tenant token bucket plus a job cap, returning 429. |
| **Stolen API key:** no rotation, expiry, scopes or IP allow-list | Out of scope (no user management in the brief). Keys are only hashed at rest. | Key rotation, expiry, scopes, and an audit log of key use. |
| **Unsalted SHA-256** for keys, and the demo keys are guessable | Fine for random high-entropy tokens, which real keys should be. The demo keys are placeholders, as the README says. | Generate random 32-byte keys in seed; optionally HMAC with a server secret. |
| **The body-size limit relies on the `Content-Length` header** | It covers normal clients; a chunked request without the header isn't counted by the middleware (the 64 KB payload validation still applies). | Enforce a limit while streaming the body, or at a reverse proxy. |
| **`Idempotency-Key` values never expire**, and there's no protection without a key | The brief doesn't set an expiry. Retrying without a key creates a duplicate, by design. | A TTL on keys (for example 24 h). |
| **The DB server's clock is trusted** | The brief requires the DB clock as the single time source. | Monitor clock sync on the DB host. |

---

## 5. What was not tested or verified

| Not verified | Why | What was done instead |
|---|---|---|
| **The brief's literal "100,000 jobs vs 5 jobs" example** | Inserting 100k jobs per test run would make the suite slow. | The same behaviour was tested at a 3,000-job backlog: the late tenant's 5 jobs all start within about 10 claims. The algorithm doesn't depend on backlog size. |
| **Load and throughput** (jobs per second, latency under load) | No requirement; time was spent on correctness. | `explain()` shows the claim examines 1 key and 1 document out of 20k. |
| **AWS deployment** (ECS, Atlas, Secrets Manager) | §9.10 asks for a design, not a deployment. | Written up in ARCHITECTURE.md §10. |
| **Amazon DocumentDB compatibility** | Not available locally. The design relies on `$$NOW` in pipeline updates and on transactions, which DocumentDB may handle differently. | MongoDB Atlas is recommended instead. |
| **Some timing-sensitive tests on slow machines** | Crash recovery uses real processes with a 1.5 s lease; the fairness tests are statistical. | They passed repeatedly (fairness 5/5 runs; the full suite in Docker several times). They're listed as possibly flaky in the README. |
| **Structured log format** | The bonus feature wasn't finished (section 2). | Checked by eye in the demo output. |

---

## 6. Out of scope by the brief (deliberately not built)

* **User registration, passwords, login pages:** tenants are identified by API key only (§2).
* **A frontend / dashboard:** the demo is a terminal script plus a recording (§2, §12).
* **Redis, RabbitMQ, Kafka, Celery or any queue library:** not allowed. MongoDB is the only shared state (§2).
