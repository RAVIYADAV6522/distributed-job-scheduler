# Decision notes

This is the summary. For the reasoning behind every task (commit by commit) and every smaller decision (data model, API, Docker, testing), see [DESIGN_RATIONALE.md](DESIGN_RATIONALE.md).

## Key technical decisions

| Decision | Why | Alternatives rejected |
|---|---|---|
| **PyMongo native async (`AsyncMongoClient`)** | FastAPI and the worker are both asyncio. Motor is now a deprecated wrapper over the same driver and adds a thread pool. | Motor (deprecated); sync PyMongo (would block the heartbeat while a write is in flight). |
| **Claim = one `findAndModify` with a pipeline update using `$$NOW`** | Atomic per document, so two workers can't both match. The token, attempt count and lease are set in the same operation, from the DB clock. I verified *before* coding that `$$NOW` inside `$expr` still produces index bounds. | Read-then-update (racy); claiming from an in-memory heap (3 inconsistent heaps). |
| **The reaper runs inside every worker's loop**, not as a separate process | The brief requires no cleanup job and that recovery works with one worker left. Each expiry is a CAS on `(fence, lease_until)`, so concurrent reapers can't both apply it. | Letting the claim match expired `running` jobs directly. That makes the claim filter an `$or` (it loses the clean index order), and it can't apply backoff or the dead-letter decision. |
| **Fencing check inside the write filter, plus `lease_until > $$NOW`** | Rejects zombies even before anyone reclaims the job; there's no separate read. | Checking only the token (a zombie could extend an expired lease). |
| **SFQ (virtual time) for fairness** | Deterministic, provable share bound, simple "no banked credit" via the clamp, and the state is two kinds of small documents. | Weighted random (fair only on average, as the brief says); DRR (needs per-round deficit state and a round-robin pointer, which is harder to keep atomic across 3 workers). |
| **Transactions (replica set) for job completion, failure and DAG updates, workflow creation and job creation** | The parent's status change and its children's counters must change together, or a crash leaves a child stuck. The workflow must be all-or-nothing. | Best-effort follow-up updates plus a repair sweep (more moving parts, and windows of inconsistency). |
| **Write-conflict "lock" on parents during child creation** (`$inc child_count`) | Snapshot isolation allows write skew between "create child of P" and "P succeeds". A write to P forces a conflict and a retry. I found this by reasoning about the race and proved it with a 10-round race test. | Re-checking after insert (still racy). |
| **Exactly-once cron via a unique index `(schedule_id, scheduled_for)`** | Correct without leader election: whichever worker inserts first wins. A crash anywhere is recoverable. | A leader lease for the cron loop (more failure modes, and correctness would depend on the lease). |
| **`unblock_count` audit counter** | "Unblocked exactly once" can't be seen from the final state alone; the counter makes it testable. | Inferring it from the status only. |
| **SHA-256 for API keys** | Keys are random high-entropy tokens, not passwords. An indexed hash lookup is O(log T). | bcrypt/argon2: needed for low-entropy passwords, and it prevents indexed lookup. |
| **Worker id = container hostname** | It shows up in `GET /jobs/{id}` and can be passed straight to `docker kill`. | Reverse-DNS container names (tried; returned the hostname anyway). |

## Code the AI got wrong (and how it was caught)

The full running log is in [docs/ai-corrections-log.md](docs/ai-corrections-log.md). The important ones:

1. **The SFQ virtual clock overshot under concurrency.** This was a real algorithm bug. `charge()` advanced the global `vclock` using the tenant's atomically read virtual time. When 3 workers picked the same tenant at the same moment, `vclock` jumped two steps past tenants that were still backlogged, and the no-banked-credit clamp then pushed those tenants forward. The 1-worker fairness test passed. **The 3-concurrent-claimer test failed with shares 25/22/53** (the ideal is 20/20/60). Fix: advance `vclock` with the tag from the pick snapshot. Verified with 5 repeated runs.
2. **`db_now()` returned a naive datetime.** `Database.command()` ignores the client's `tz_aware=True` unless `codec_options` is passed. Cron compares it with aware datetimes from the DB, so the cron loop would have raised `TypeError` in every worker. This was caught by a lease test comparing `lease_until < db_now()`. Fix: pass `codec_options=db.codec_options` and assert the result is tz-aware.
3. **Worker `_write(lease, kind, …)` parameter clash.** The parameter name `kind` collided with the `kind="timeout"` keyword forwarded to `queue.fail()`, so **every timed-out job crashed the worker loop** instead of being recorded. Caught by `test_timeout_counts_as_failure`.
4. **Docker Compose built the test image for every service.** The Dockerfile's last stage is `test`, and `build: .` without `target` builds the last stage, so the API ran pytest in a restart loop. Caught on the first `docker compose up`. Fix: `target: runtime`.
5. **A broken assertion about claim atomicity.** The first version asserted the claim sends exactly one `findAndModify`. But `claim_next` tries one atomic claim per tenant in fairness order, so empty tenants also appear. The *invariant* is "only `findAndModify` touches `jobs`, never find-then-update". I fixed the assertion, not the code.
6. **Leftover junk in AI-written tests** (removed before running): a `del ObjectId` inside a test function, which would have raised `UnboundLocalError`; placeholder lines like `sorted(ids, key=lambda k: … and 0)`; and assertions ending in `or True`, which can never fail. Asserts that can't fail are worse than no test, so I reviewed every test file for them.
7. **`suppress(BaseException)` around awaiting a cancelled handler** would also swallow a cancellation of the worker's own task. Caught in self-review before the first commit. Replaced with `asyncio.wait({task})`.

## Found in the recheck (independent review + live failure tests)

After everything was "done", I ran a second pass: an independent reviewer agent audited the code against the PDF without seeing my conclusions, and I ran live failure tests and static analysis (ruff, mypy). That pass found the following, all now fixed with regression tests unless noted:

8. **A workflow job created already `canceled` left its in-workflow children blocked forever.** Creation passed every in-workflow parent as `"pending"`. A job in a workflow that depends on an existing dead job is created canceled, but its children never heard about it. The independent reviewer found this. Reproduced with a failing test first, then fixed by using each parent's real computed status (they're built in topological order).
9. **A MongoDB outage returned a bare `Internal Server Error` (500)** instead of the standard error format. Found by stopping Mongo on the live stack. It now returns `503 database_unavailable` with `Retry-After`.
10. **`LEASE_SECONDS=6 docker compose up` would crash-loop every worker.** Compose defaulted `HEARTBEAT_SECONDS=10`, which the validator rejects because it isn't below the lease. The heartbeat is now derived (lease/3) unless it's set explicitly.
11. **Cancel could answer 409 "already finished" for a job that wasn't finished,** if it moved from running to pending (a retry) between cancel's steps. The reviewer found this. Cancel now retries until a transition applies or the job is truly terminal.
12. **The auto-fixer broke Python 3.11 support.** `ruff --fix` rewrote a generic function to PEP 695 syntax (3.12+ only). Caught by the reviewer and confirmed by compiling under 3.11. Reverted, and ruff is now configured to keep 3.11 syntax.
13. **The DSA write-up understated the fairness cost.** Idle tenants always sort first, so each claim pays one empty `findAndModify` per idle tenant. The docs said "usually one probe". Docs corrected; this is a known limitation, not changed in code.
14. **Other hardening:**
    - A SIGTERM release no longer dead-letters a job on its last attempt.
    - The reaper also runs on a background timer.
    - A handler that ignores cancellation makes its worker exit and restart instead of hanging.
    - The workflow `Idempotency-Key` now checks the body.
    - Seed restarts on failure.
    - Mongo's host port is no longer published by default, so it can't clash with a local mongod.
    - Each test run uses its own database. Two concurrent runs (mine and the reviewer's) had wiped each other's data and produced false failures.

## How the work was checked

* **The claim's index use was verified before writing the queue code** (explain on a throwaway Mongo, 20k docs: 2 keys and 1 doc examined). That check decided the design (`$$NOW` in the filter).
* **195 automated tests against real MongoDB**, run both locally and with the documented command `docker compose run --rm tests`. Concurrency tests repeat 20 times. Crash recovery uses real worker processes and real `SIGKILL`.
* **The end-to-end demo ran against the full Docker stack** (`scripts/demo.sh`). A real container was killed with `docker kill -s SIGKILL` and its job finished elsewhere with attempts=2 and token=2. A real container was frozen with `docker pause` and, on `unpause`, logged `write rejected by fencing token … token 1 no longer valid (status=succeeded, current token=2)`.
* **A static guard test** checks that lease-related modules never call the wall clock.
* **A second, independent review pass plus live failure tests** (Mongo stopped mid-run, the heartbeat env var, a fresh clone with no `.env`); see "Found in the recheck" above.
* **Static analysis:** `ruff` and `mypy` (with the pydantic plugin) are clean; config is in `pyproject.toml`.
* Each step was committed separately; see `git log`.
