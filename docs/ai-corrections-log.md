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
