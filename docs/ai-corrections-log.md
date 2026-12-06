# Running log: AI-written code that was wrong, and how it was caught

1. **Compose built the test image for every service.** The Dockerfile's last stage is `test`;
   `build: .` without `target` builds the last stage, so the API container ran pytest in a
   restart loop. Caught by the first `docker compose up` (API never became healthy).
   Fix: `target: runtime` on all app services.
2. **`db_now()` returned a naive datetime.** `Database.command()` ignores the client's
   `tz_aware=True`. Cron compares it with aware datetimes from the DB -> `TypeError` in every
   worker's cron loop. Caught by `test_zombie_rejected_even_before_anyone_reclaims`.
   Fix: pass `codec_options=db.codec_options`, assert tz-aware.
3. **Handler cleanup swallowed all exceptions.** `with suppress(BaseException): await task`
   would also swallow a cancellation of the worker's own task. Caught in self-review before
   commit. Fix: `await asyncio.wait({task})`, which does not raise.
4. **Worker id via reverse DNS** returned the container hostname anyway (from /etc/hosts),
   so the "nice name" code was dead weight. Replaced with hostname (= short container id,
   which `docker kill` accepts directly).
5. **`Worker._write(lease, kind, ...)` parameter clash.** The positional parameter `kind`
   collided with the `kind="timeout"` keyword forwarded to `queue.fail()`, so every timed-out
   job raised `TypeError` in the worker loop instead of being recorded. Caught by
   `test_timeout_counts_as_failure`. Fix: rename the parameter to `op`.
6. **SFQ virtual clock overshoot under concurrency (algorithm bug).** `charge()` advanced the
   global `vclock` with the tenant's atomically-read "before" vtime. When 3 workers picked
   the same tenant at once, the starts were t, t+1/w, t+2/w; vclock jumped past tenants that
   were still backlogged, and the no-banked-credit clamp then pushed them forward. With 3
   concurrent claimers, weights 1/1/3 gave 25/22/53% (C 7 points under). The single-worker
   test passed, so only the concurrent variant exposed it. Fix: advance vclock with the start
   tag from the pick snapshot (the minimum over all tenants at pick time), so vclock can never
   pass a backlogged tenant. After the fix: 5/5 repeated runs within tolerance.
7. **Workflow child of a job created canceled stuck blocked** (found by independent review; reproduced with a test before fixing).
8. **Bare 500 during a MongoDB outage** (found by stopping Mongo on the live stack); now a 503 in the standard format.
9. **Compose heartbeat default crash-looped workers** when only `LEASE_SECONDS` was lowered.
10. **Cancel could return 409 for a job moving running -> pending**; now retries until terminal.
11. **`ruff --fix` introduced PEP 695 syntax**, breaking the Python 3.11 support the brief allows.
12. **False test failures from two concurrent pytest runs sharing one database**; now one database per run.
