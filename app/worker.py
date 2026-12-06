"""Worker process: `python -m app.worker`.

Loop: reap expired leases -> claim (fair) -> run handler with heartbeat ->
record result. Workers know nothing about each other; MongoDB is the only
shared state. Each worker also runs the cron tick loop.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import random
import signal
import socket
from typing import Any

from pymongo.errors import PyMongoError

from app import cron, queue
from app.config import Settings, get_settings
from app.db import Db, ensure_indexes, make_client, wait_for_db
from app.handlers import REGISTRY, Handler, PermanentError
from app.logging_setup import setup_logging
from app.queue import CancelRequested, Lease, LeaseLost

log = logging.getLogger("worker")
UNWIND_TIMEOUT = 5.0


def default_worker_id() -> str:
    """In Docker the hostname is the short container id, so the worker_id shown
    by GET /jobs/{id} can be passed straight to `docker kill`. Outside Docker
    the pid is appended so several local workers stay distinct."""
    host = socket.gethostname()
    if os.path.exists("/.dockerenv"):
        return host
    return f"{host}-{os.getpid()}"


class Worker:
    def __init__(
        self,
        db: Db,
        settings: Settings,
        worker_id: str | None = None,
        handlers: dict[str, Handler] | None = None,
        run_cron: bool = True,
    ) -> None:
        self.db = db
        self.settings = settings
        self.worker_id = worker_id or settings.worker_id or default_worker_id()
        self.handlers = handlers if handlers is not None else REGISTRY
        self.run_cron = run_cron
        self.stopping = asyncio.Event()
        self.current: Lease | None = None
        self.wedged = False

    def request_stop(self) -> None:
        if not self.stopping.is_set():
            log.info("stop requested; no new claims", extra={"worker_id": self.worker_id})
        self.stopping.set()

    def _ctx(self, lease: Lease, **kw: Any) -> dict[str, Any]:
        return {
            "job_id": lease.job_id,
            "tenant_id": lease.tenant_id,
            "worker_id": self.worker_id,
            "token": lease.token,
            "attempt": lease.attempt,
            **kw,
        }

    # ------------------------------------------------------------ main loop

    async def run(self) -> None:
        cron_task = asyncio.create_task(self._cron_loop()) if self.run_cron else None
        db_backoff = 0.5
        try:
            while not self.stopping.is_set():
                try:
                    await queue.reap_expired(self.db, self.settings)
                    lease = await queue.claim_next(self.db, self.settings, self.worker_id)
                    db_backoff = 0.5
                except PyMongoError as exc:
                    log.warning("db error in claim loop: %r; retrying", exc, extra={"worker_id": self.worker_id})
                    await self._sleep(db_backoff)
                    db_backoff = min(db_backoff * 2, 10.0)
                    continue
                if lease is None:
                    await self._sleep(random.uniform(self.settings.poll_min_seconds, self.settings.poll_max_seconds))
                    continue
                await self.execute(lease)
        finally:
            if cron_task:
                cron_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await cron_task
            log.info("worker stopped", extra={"worker_id": self.worker_id})

    async def _sleep(self, seconds: float) -> None:
        """Sleep, but wake immediately on stop."""
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self.stopping.wait(), timeout=seconds)

    async def _cron_loop(self) -> None:
        """Background timer, independent of job execution: fires cron ticks and
        reaps expired leases, so a dead peer's job is recovered (to pending or
        the DLQ) even while this worker is busy with a long job."""
        while True:
            try:
                await queue.reap_expired(self.db, self.settings)
                await cron.run_due_schedules(self.db)
            except PyMongoError as exc:
                log.warning("cron loop db error: %r", exc)
            except Exception:  # never let a bad schedule kill the worker
                log.exception("cron loop error")
            await asyncio.sleep(self.settings.cron_interval_seconds * random.uniform(0.8, 1.2))

    # ------------------------------------------------------------ one job

    async def execute(self, lease: Lease) -> str:
        """Run one claimed job. Returns the outcome for logging/tests."""
        self.current = lease
        log.info("claimed", extra=self._ctx(lease))
        try:
            return await self._execute(lease)
        finally:
            self.current = None

    async def _execute(self, lease: Lease) -> str:
        handler = self.handlers.get(lease.type)
        if handler is None:
            return await self._write(lease, "fail", f"no handler for job type {lease.type!r}", permanent=True)

        state = {"lost": False, "cancel": False, "release": False, "timeout": False}
        loop = asyncio.get_running_loop()
        started = loop.time()  # monotonic: decides "ran too long", never lease validity
        task: asyncio.Task[Any] = asyncio.create_task(handler(lease.payload))
        hb = asyncio.create_task(self._heartbeat_loop(lease, task, state, started))
        watch = asyncio.create_task(self._shutdown_watch(task, state))
        try:
            done, _ = await asyncio.wait({task}, timeout=lease.timeout_seconds)
            if not done:
                state["timeout"] = True
                task.cancel()
            if not task.done():
                # Let the cancelled handler unwind, but never wait forever: a
                # handler that swallows cancellation or blocks would wedge the
                # worker. Its lease simply expires; we exit so Docker restarts us.
                await asyncio.wait({task}, timeout=UNWIND_TIMEOUT)
                if not task.done():
                    log.error("handler ignored cancellation; restarting worker", extra=self._ctx(lease))
                    self.wedged = True
                    self.request_stop()
                    return "wedged"
        finally:
            for t in (hb, watch):
                t.cancel()
            await asyncio.gather(hb, watch, return_exceptions=True)

        if state["lost"]:
            log.warning("lease lost; result discarded", extra=self._ctx(lease, outcome="lost"))
            return "lost"
        if state["cancel"]:
            await self._safe(queue.finalize_cancel(self.db, lease))
            log.info("job canceled by request", extra=self._ctx(lease, outcome="canceled"))
            return "canceled"
        if state["release"]:
            await self._safe(queue.release(self.db, lease, self.worker_id))
            log.info("lease released on shutdown", extra=self._ctx(lease, outcome="released"))
            return "released"
        if state["timeout"]:
            return await self._write(lease, "fail", f"timed out after {lease.timeout_seconds}s", kind="timeout")
        if task.cancelled():
            return await self._write(lease, "fail", "handler was cancelled")
        exc = task.exception()
        if isinstance(exc, PermanentError):
            return await self._write(lease, "fail", f"PermanentError: {exc}", permanent=True)
        if exc is not None:
            return await self._write(lease, "fail", f"{type(exc).__name__}: {exc}")
        return await self._write(lease, "complete", task.result())

    async def _heartbeat_loop(
        self, lease: Lease, task: asyncio.Task[Any], state: dict[str, bool], started: float
    ) -> None:
        loop = asyncio.get_running_loop()
        last_ok = started
        while True:
            await asyncio.sleep(self.settings.hb_interval)
            if loop.time() - started >= lease.timeout_seconds:
                return  # past the time limit: stop renewing; main path records the timeout
            try:
                await queue.heartbeat(self.db, self.settings, lease)
                last_ok = loop.time()
            except CancelRequested:
                state["cancel"] = True
                task.cancel()
                return
            except LeaseLost:
                state["lost"] = True
                task.cancel()
                return
            except PyMongoError as exc:
                log.warning("heartbeat db error: %r", exc, extra=self._ctx(lease))
                if loop.time() - last_ok >= self.settings.lease_seconds:
                    # Could not renew for a whole lease: assume someone else may own it now.
                    state["lost"] = True
                    task.cancel()
                    return

    async def _shutdown_watch(self, task: asyncio.Task[Any], state: dict[str, bool]) -> None:
        await self.stopping.wait()
        await asyncio.sleep(self.settings.shutdown_grace_seconds)
        if not task.done():
            state["release"] = True
            task.cancel()

    async def _write(self, lease: Lease, op: str, value: Any, **kw: Any) -> str:
        """Final fenced write with a few retries for transient DB errors. A
        LeaseLost here means a newer owner exists: drop our result."""
        for attempt in range(3):
            try:
                if op == "complete":
                    await queue.complete(self.db, lease, value)
                    log.info("succeeded", extra=self._ctx(lease, outcome="succeeded"))
                    return "succeeded"
                outcome = await queue.fail(self.db, self.settings, lease, self.worker_id, str(value), **kw)
                log.info("failed: %s", value, extra=self._ctx(lease, outcome=outcome))
                return outcome
            except CancelRequested:
                await self._safe(queue.finalize_cancel(self.db, lease))
                log.info("write rejected: cancel requested", extra=self._ctx(lease, outcome="canceled"))
                return "canceled"
            except LeaseLost as exc:
                log.warning("write rejected by fencing token: %s", exc, extra=self._ctx(lease, outcome="lost"))
                return "lost"
            except PyMongoError as exc:
                log.warning("final write db error (try %d): %r", attempt + 1, exc, extra=self._ctx(lease))
                await asyncio.sleep(0.5 * (attempt + 1))
        return "unknown"  # lease will expire and the reaper takes over

    async def _safe(self, coro: Any) -> None:
        try:
            await coro
        except (PyMongoError, LeaseLost) as exc:
            log.warning("best-effort write failed: %r", exc)


async def amain() -> None:
    settings = get_settings()
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"))
    client = make_client(settings)
    await wait_for_db(client)
    db = client[settings.mongo_db]
    await ensure_indexes(db)
    worker = Worker(db, settings)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, worker.request_stop)
    log.info(
        "worker started lease=%ss heartbeat=%ss", settings.lease_seconds, settings.hb_interval,
        extra={"worker_id": worker.worker_id},
    )
    try:
        await worker.run()
    finally:
        await client.close()
    if worker.wedged:
        os._exit(1)  # a stuck handler thread/task cannot be joined; let Docker restart us


if __name__ == "__main__":
    asyncio.run(amain())
