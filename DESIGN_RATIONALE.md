# Design rationale

This document explains **why**: why each task was done the way it was, and why each design decision was made. It's in two parts:

* **Part A: task log.** Every commit in build order: what it did, the reasoning, and how it was verified.
* **Part B: decision record.** Every significant decision, grouped by area: the choice, the reason, and what was traded away.

The summary table and the list of AI mistakes are in [DECISIONS.md](DECISIONS.md). Deep dives are in [ARCHITECTURE.md](ARCHITECTURE.md) and [DSA.md](DSA.md).

---

## Part A: Task log (in build order)

**Approach.** I built the riskiest part first. The brief says "the hard part is not the API", so the order was: the queue core (claim, lease, fencing, fairness, DAG), then the services, worker, API and Docker, then tests for every guarantee, and docs last. Each task got its own commit, so the history shows the reasoning step by step.

### Step 0: Spike to check the claim query uses an index (no commit)
* **What:** I started a throwaway MongoDB 7, inserted 20,000 jobs, and ran `explain()` on a claim filter that uses `$$NOW` inside `$expr`.
* **Why first:** The whole design depended on one question: can every lease decision use the database clock (required by the clock-skew rule) *and* still be indexed (required by "fast with millions of jobs")? If `$$NOW` had disabled index bounds, I would have needed a different approach, such as fetching server time first.
* **Result:** IXSCAN, with `$$NOW` folded to a constant index bound; 2 keys and 1 document examined. Decision: use `$$NOW` directly in the claim.

### Step 1: Scaffold, settings, DB layer, indexes (`0c0cc2f`)
* **What:** `config.py` (every tunable read from env vars), `db.py` (async client, `wait_for_db` with backoff, `db_now()`, a transaction helper, all index definitions).
* **Why:**
  * The brief requires lease, heartbeat, backoff and worker count to be env-configurable, so tests can shrink them. A single typed `Settings` object makes that the only way to configure anything.
  * Indexes were defined next to the client because every later query was designed around a specific index. Writing them down first forced me to decide which query each index serves.
  * `wait_for_db` exists because containers start in any order, and the brief requires retrying instead of crashing.
* **Verified:** imports, plus the spike above.

### Step 2: Queue core (`6bf95dd`)
* **What:** `queue.py` (claim, heartbeat, complete, fail, release, reap, all fenced), `fairness.py` (SFQ), `dag.py` (cycle detection, topological sort, unblock, cascade), `backoff.py`, `handlers.py`, `security.py`.
* **Why this order:** These carry 35% of the grade and every requirement in §5. Writing them before the API meant the API would be a thin layer over correct primitives, not the other way round.
* **Key reasoning, detailed in Part B:**
  * The claim is one `findAndModify` (the brief explicitly warns against read-then-update).
  * Every worker write filters on `{fence, status: running, lease_until > $$NOW}`.
  * The reaper is part of each worker loop, so there's no separate cleanup process.

### Step 3: API models and error format (`f39a73e`)
* **What:** Pydantic request and response models, and one error shape `{"error": {code, message, details}}` for every non-2xx response.
* **Why:**
  * The brief asks for "one consistent error format", "422 with a clear message" and Pydantic models.
  * Putting validation (priority 0–9, max_attempts 1–10, a 64 KB payload, a valid 5-field cron, `run_at` xor `delay_seconds`, known job types) in the models means every endpoint, workflow item and cron template gets identical rules for free.

### Step 4: Services and cron (`86e3eb9`)
* **What:** `services.py` (create job with idempotency and parent handling, create workflow, cancel, replay) and `cron.py`.
* **Why a service layer:** The same job-creation logic is used by `POST /jobs`, `POST /workflows` and cron. Putting it in one place means the dependency rules (initial status from the parents' statuses) can't drift between the three entry points.
* **Why cron uses a unique index:** It's the simplest way to make "exactly one job per tick" true with 3 workers and no leader (Part B §5).

### Step 5: Worker process (`824c6d7`)
* **What:** `worker.py`, a loop of reap, fair claim, run the handler with a heartbeat task, then a fenced final write. It has a monotonic timeout, cancel detection, SIGTERM handling, a cron loop and JSON logs.
* **Why:**
  * The brief requires workers to be separate processes that only share the DB, so the worker imports the same `queue` primitives and nothing else.
  * The heartbeat is a separate asyncio task so it keeps renewing while the handler runs.
  * The time limit uses the monotonic clock (allowed by the brief) so a hung handler can't keep its lease forever.
* **Self-review correction:** `suppress(BaseException)` around awaiting the cancelled handler would also swallow the worker's own cancellation. Replaced with `asyncio.wait`.

### Step 6: FastAPI app, routes, seed (`1318b12`)
* **What:** All endpoints from §4.3, plus `GET /workflows/{id}` and `PATCH /schedules/{id}` (the "on/off switch"). It also adds API-key auth as a dependency, a body-size limit, and an idempotent seed.
* **Why:**
  * Every route takes `tenant_id` from the auth dependency and adds it to *every* query, so isolation is structural rather than remembered per route.
  * A malformed id gives 404 rather than 422, so a probe can't tell "malformed" from "someone else's" (the brief: "the same answer as for an id that does not exist").

### Step 7: Docker (`c8802bc`)
* **What:** A multi-stage Dockerfile (`runtime` and `test` stages, non-root, slim), compose with a self-initialising replica set, a one-shot seed, the API healthcheck, 3 worker replicas, a test profile, `.env.example` and `.dockerignore`.
* **Why:** The brief says that if the one command doesn't work, the Docker files earn nothing, and most checks can't run. So it was built and smoke-tested (create a job, see it succeed) before writing tests.
* **Bug caught here:** compose built the `test` stage for every service, so the API ran pytest. Fix: `target: runtime`.

### Step 8: Tests, in three batches (`4766a38`, `7739d5a`, `821f95b`)
* **What:** One test file per row of the brief's §8 table, all against real MongoDB, with concurrency tests repeated (20 rounds).
* **Why batches:** Run each batch immediately so bugs surface while the code is fresh. This found three real bugs:
  * a naive datetime from `db_now`;
  * the worker timeout crash;
  * the SFQ virtual-clock overshoot, which only the 3-concurrent-claimer test exposed.
* **Why real processes for crash recovery:** The brief tests with `docker compose kill -s SIGKILL`. Simulating a crash in-process wouldn't prove that nothing in the dead process's memory was needed.

### Step 9: Demo script and explain capture (`4ea46c5`)
* **What:** `scripts/demo.sh` with the six scenarios §12 asks for, and `docs/explain-claim.json`.
* **Why a script instead of a frontend:** A frontend is out of scope in the brief, and a recording or screenshots are what's asked for. A script makes the demo repeatable and shows real evidence (container kills, `docker pause`, and the fencing rejection in the logs).

### Step 10: Documentation (`160f69c`)
* **What:** README, ARCHITECTURE (with the threat note), DSA (with the `explain()` output) and DECISIONS.
* **Why written from the running system:** Every claim in the docs points at a test or a demo run that proves it, for example "1 key and 1 document examined" or "25/22/53 before the fix".

### Steps 11–16: Recheck pass (`2bf940b` … `2603234`)
* **What:** An independent reviewer agent audited the code against the PDF without seeing my conclusions. I also stopped MongoDB on the live stack, tested env-var edge cases, and ran ruff, mypy, and a Python 3.11 compile.
* **Why:** Self-review is anchored on my own assumptions; a fresh read and real failure injection aren't.
* **Fixed, in separate commits:**
  * `2bf940b`: a MongoDB outage now returns a 503 in the standard error format instead of a bare 500.
  * `5ee10b7`: the heartbeat is derived from the lease (`LEASE_SECONDS=6` crash-looped the workers); seed restarts on failure; Mongo's host port moved to a dev override (a local mongod could have blocked `docker compose up`).
  * `f30870b`: children of a workflow job created canceled were stuck blocked; cancel could wrongly return 409; workflow idempotency now checks the body.
  * `e06a8ce`: a SIGTERM release hands the attempt back; the reaper also runs on a timer; a handler that ignores cancellation can't wedge a worker.
  * `50b7c9e`: lint and type config; Python 3.11 syntax kept (an auto-fixer had broken it); one database per test run.
  * `2603234`: docs corrected, including the fairness cost, which I had understated.

---

## Part B: Decision record

Each entry gives the decision, why, and what was traded away.

### 1. Stack and driver
| Decision | Why | Trade-off |
|---|---|---|
| Python 3.12 image, code compatible with 3.11 | The brief requires 3.11+. 3.12 is current and well supported by slim images. | Avoid 3.12-only syntax (enforced by ruff config). |
| **PyMongo native async** (`AsyncMongoClient`) | The API and worker are asyncio. Motor is deprecated and wraps the same driver in a thread pool. A sync driver would block the heartbeat during writes. | A newer API with fewer examples online. |
| MongoDB 7 as a single-node **replica set** | Transactions need a replica set, and DAG and workflow atomicity need transactions. | Slightly more complex startup, solved by a healthcheck that runs `rs.initiate`. |
| `croniter` for cron parsing | The brief allows libraries for "normal" things. Parsing cron isn't the point of the task. | One dependency. |

### 2. Data model
| Decision | Why | Trade-off |
|---|---|---|
| One `jobs` collection for every status (DLQ = `status: "dead"`) | Replay is then a single conditional update, and history and fencing tokens stay on the same document. A separate DLQ collection would need a cross-collection move. | `/dlq` is a filtered list, not its own store. |
| A single `run_at` field means "eligible from" (creation, delay or backoff) | One field serves delay, retry backoff and FIFO ordering ("waited longest" = earliest eligible time). | Original requested time isn't kept separately after a retry. |
| `fence` (token) and `attempts` both incremented inside the claim | The brief: "each successful claim increases it by one, atomically". Doing it in the same operation means no window where they disagree. | — |
| Last 10 errors stored inline (`$slice: -10`) | The brief requires the last 10 with time, worker, attempt and message. Inline means one read for `GET /jobs/{id}`. | Older errors are dropped by design. |
| Dependencies stored on the **child** (`parent_ids`, `pending_parents`, `resolved_parents`) | Unblocking needs a counter on the child. Finding children uses a multikey index on `parent_ids`, so nothing is stored on parents and parent documents never grow. | Finding parents is trivial; finding children needs the index (and has it). |
| `resolved_parents` set alongside the counter | Makes "this parent has been counted" idempotent: a parent that failed (continue) and was then replayed and succeeded is never counted twice. | A small array per child. |
| ObjectId job ids | Unique, sortable by creation time, and cheap. They also give cursor pagination for free. | Not secret; isolation relies on tenant-scoped queries, not unguessable ids. |
| API keys stored as SHA-256 | Keys are random tokens, not passwords, so a fast hash is safe and allows an indexed lookup. | Not suitable for human-chosen passwords (out of scope). |

### 3. Claiming, leases, fencing, time
| Decision | Why | Trade-off |
|---|---|---|
| **Claim = one `findAndModify`** with a pipeline update | Atomic on one document: the first worker changes `status`, so nobody else matches. The brief calls out read-then-update as the classic bug. | — |
| **`$$NOW` for every lease decision** | The brief allows workers to be off by up to 60 s. Server time inside the update means no worker clock is ever read; there's even a static test for that. | Trusts the DB server's clock (documented). |
| Write guard = `{_id, fence, status: running, cancel_requested != true, lease_until > $$NOW}` | The token stops zombies after a reclaim. `lease_until > $$NOW` also stops a zombie *before* anyone reclaims. `cancel_requested` blocks writes after a cancel. | A worker whose heartbeat is delayed past its lease loses the job even if nobody took it (the correct, conservative behaviour). |
| **The reaper** (CAS on `fence` and `lease_until`) instead of claiming expired jobs directly | Expiry must apply backoff, the DLQ decision and cancel handling, which a claim filter can't do. It also keeps the claim query a clean index range instead of an `$or`. It runs before each claim and on a 1 s timer, so no separate process is needed and one worker is enough. | Recovery takes one lease length plus a short backoff. |
| Lease expiry counts as a failed attempt with backoff | The brief lists "the lease expired" as a failure. Counting it is also what sends poison jobs to the DLQ. | — |
| Heartbeat every lease/3 (derived unless set) | Two missed heartbeats still leave margin before expiry. Deriving it avoids invalid combinations. | — |
| Time limit on the monotonic clock | The brief allows a monotonic timer for "ran too long"; it's immune to wall-clock jumps. | — |
| SIGTERM: finish within the grace period, else release and hand the attempt back | "Gives the lease back cleanly": a deploy shouldn't burn attempts or dead-letter jobs. | A job that outlives every grace period could cycle across repeated deploys (bounded by `timeout_seconds` per run). |

### 4. Fair scheduling
| Decision | Why | Trade-off |
|---|---|---|
| **Start-time Fair Queueing** with per-tenant virtual time | Deterministic and provably proportional; idle-credit handling is simple (clamp to the system virtual time); the state is tiny. Weighted random was ruled out by the brief. DRR needs a shared round pointer plus deficits, which is harder to update atomically from 3 workers. | Reads all tenants per claim (see the cost note below). |
| Fairness first, priority second (pick the tenant, then the job by priority and age) | Required by the brief: high priority must never let a tenant jump ahead of others. | — |
| `vclock` advanced from the **pick snapshot**, not the atomically read value | It stops the virtual clock from overtaking backlogged tenants when several workers pick the same tenant at once. A concurrency test found this bug (25/22/53 → within tolerance). | A slight lag in vclock, which only makes returning idle tenants re-enter a hair earlier. |
| Charge after the claim, as a separate atomic update | Avoids a multi-document transaction on every claim (the hottest path). | A crash between the two gives a tenant one free job (bounded, documented). |
| Accepted O(T) round trips per claim | With 3 tenants it's negligible and keeps the logic obviously correct. | Doesn't scale to hundreds of idle tenants; the fix is designed in DSA.md (`has_ready` index). |

### 5. Retries, DLQ, cron, cancel
| Decision | Why | Trade-off |
|---|---|---|
| Backoff computed on the worker, applied as `run_at = $$NOW + delay` | The jitter needs a random number. The time anchor is still the DB clock. | — |
| `PermanentError` dead-letters immediately | Required; it also saves pointless retries for bad input. | — |
| Replay = conditional `dead → pending`; second replay gives 409 | The condition makes repeats safe and makes concurrent replays produce exactly one success (tested 10 at once). Token and history are kept, as required. | Cascade-cancelled children aren't revived (documented). |
| Cron: unique `(schedule_id, scheduled_for)`, advance `next_run_at` after the insert | No leader needed; any crash point is recoverable (DuplicateKey just means "already done"). | — |
| Missed ticks: **one** catch-up job, for the **most recent** tick | Required "at most one". The latest tick is the most useful one to run. | Older missed ticks are skipped by design. |
| Cancel of a running job = a `cancel_requested` flag; the worker or reaper finalises it | The worker may be mid-write, so only the token owner (or the reaper after expiry) moves it to canceled. The flag is in the write guard, so every later write is rejected. | — |
| Cancel retries across state changes | A job can move from running to pending (a retry) during a cancel; 409 must mean "really finished". | Up to 10 short attempts. |

### 6. DAG and workflows
| Decision | Why | Trade-off |
|---|---|---|
| Cycle detection with **iterative three-colour DFS**; insert order with **Kahn's algorithm** | DFS naturally yields the loop path the brief wants in the message. Iterative means deep chains can't overflow the stack. Kahn gives a clean parents-first order. Both are O(V+E). | — |
| Workflow = one transaction (workflow doc plus all jobs) | Required all-or-nothing. | A transaction size of up to 500 jobs (fine). |
| Parent success, decrement and unblock in **one transaction**; unblock filters on `pending_parents: 0, status: blocked` | Concurrent parents conflict on the child document; the driver retries; the status filter makes the unblock happen once (asserted via `unblock_count`). | Write-conflict retries on very wide fan-in. |
| Child creation also writes its parents (`$inc child_count`) | Forces a conflict with a concurrently finishing parent, preventing write skew (a child stuck blocked forever). | An extra write per parent at creation. |
| Each descendant applies its own `on_parent_failure` in a cascade | The policy is defined per job, so it should hold at every level. With the default (`cancel`) everywhere, the whole subtree is cancelled as the brief describes. | — |
| Breadth-first cascade with a conditional cancel and a `visited` set | Each job is changed at most once (diamonds), and the walk ends because the graph is acyclic. | — |

### 7. API behaviour
| Decision | Why | Trade-off |
|---|---|---|
| Malformed, unknown and foreign ids all give the same 404 | The brief requires identical answers, so ids can't be probed. | Clients get 404, not 422, for a typo'd id. |
| `Idempotency-Key` with a unique index per tenant; body hash compared | A unique index is the only race-free guarantee (tested 20× concurrently). The hash catches accidental key reuse (gives 422). | Keys never expire (documented). |
| 201 for a new job, 200 plus `Idempotent-Replayed: true` for a repeat | The client can tell a replay apart without a second call. | — |
| Cursor pagination by `_id` (opaque base64) | Stable under inserts, O(log N) per page with the `(tenant_id, …, _id)` indexes, and required instead of page numbers. | Newest-first only. |
| Unknown job types rejected at creation (422) | Fail fast, rather than a job that can only ever die in the DLQ. | — |
| DB outage gives 503 + `Retry-After` | Retryable by clients, in the same error format (found in the recheck). | — |
| Body limit 16 MB, payload 64 KB, workflow ≤ 500, parents ≤ 100, schedules ≤ 50 per tenant | Bounds what one request can make the system do (threat note). | No total-job or rate quota (documented). |

### 8. Docker and operations
| Decision | Why | Trade-off |
|---|---|---|
| `docker compose up --build` starts everything; `.env` optional | The grader's check is "a clean clone plus one command". Defaults live in compose, so a missing `.env` can't break it (verified on a fresh clone). | — |
| Mongo healthcheck that also runs `rs.initiate` | The replica set must create itself, and "healthy" must mean "writable primary", so dependants start only when writes work. | — |
| One-shot `seed` (upsert by name, `restart: on-failure`); API and workers wait for it | Tenants exist before any request; running it twice creates no duplicates. | — |
| Workers as `deploy.replicas: ${WORKER_COUNT:-3}` | Worker count comes from env, as required. | Container names are `jobsched-worker-N`; the `worker_id` is the container id (directly `docker kill`-able). |
| Non-root user, `python:3.12-slim`, `.dockerignore`, named volume | Required by the brief; the volume keeps data across restarts. | — |
| Mongo port not published by default (dev override file instead) | A local mongod on 27017 would otherwise make `up` fail on a grader's machine. | Local, non-Docker test runs need `-f docker-compose.dev.yml`. |
| Tests in their own image stage, run with `docker compose run --rm tests` | One documented command, the same code as production, and the real Mongo. | — |

### 9. Testing strategy
| Decision | Why | Trade-off |
|---|---|---|
| Real MongoDB, never mocked | The brief: mocks hide the exact race bugs being tested. The SFQ bug proves it: only a real concurrent run showed it. | Tests need the DB running. |
| Concurrency tests repeated (20 rounds) | Rare races need many tries to show up. | About 60 s total. |
| Condition polling with timeouts, short leases (1 s) and short backoff | Repeatable and fast; no long fixed sleeps. | — |
| Real subprocess workers for SIGKILL and SIGTERM | Proves recovery doesn't depend on anything in the dead process. | Timing-sensitive on a very slow machine (listed in the README). |
| One database per test run | Two concurrent runs once wiped each other's data and produced false failures. | — |
| Static guard test: lease modules never call the wall clock | Makes the clock-skew guarantee hold for future edits too. | — |
