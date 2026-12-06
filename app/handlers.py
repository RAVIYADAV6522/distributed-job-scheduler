"""Built-in job types. Handlers are async callables payload -> JSON result.

Handlers are run AT LEAST ONCE: after a crash or lease expiry the same job may
run again on another worker, but only the run that still holds the current
fencing token can save its result. Handlers with external side effects must
therefore be idempotent (e.g. use the job id as an idempotency key downstream).
"""

from __future__ import annotations

import asyncio
import random
from collections.abc import Callable, Coroutine
from typing import Any


class PermanentError(Exception):
    """Raise from a handler to send the job straight to the DLQ (no retries)."""


Handler = Callable[[dict[str, Any]], Coroutine[Any, Any, Any]]


async def echo(payload: dict[str, Any]) -> Any:
    return payload


async def sleep(payload: dict[str, Any]) -> Any:
    seconds = float(payload.get("seconds", 1))
    await asyncio.sleep(seconds)
    return {"slept": seconds}


async def fail(payload: dict[str, Any]) -> Any:
    msg = str(payload.get("message", "job type 'fail' always fails"))
    if payload.get("permanent"):
        raise PermanentError(msg)
    raise RuntimeError(msg)


async def flaky(payload: dict[str, Any]) -> Any:
    rate = float(payload.get("fail_rate", 0.5))
    if random.random() < rate:
        raise RuntimeError(f"flaky failure (fail_rate={rate})")
    return {"ok": True}


REGISTRY: dict[str, Handler] = {"echo": echo, "sleep": sleep, "fail": fail, "flaky": flaky}
