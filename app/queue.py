"""The job queue: claim, heartbeat, finish, fail, release, reap.

Invariants
* Claim is ONE atomic find_one_and_update. The filter only matches a pending
  job whose run_at <= $$NOW; the same operation flips it to running, bumps the
  fencing token and attempt count, and sets lease_until = $$NOW + lease. Two
  workers cannot both match the same document: the first update changes
  `status`, so the second worker's filter no longer matches it.
* Every later write by a worker filters on {_id, fence: <token>, status:
  running, cancel_requested != true, lease_until > $$NOW}. A zombie with an old
  token, an expired lease, or a cancelled job matches nothing -> LeaseLost.
* Time: lease start/end/expiry use $$NOW (the DB server clock), never the
  worker's clock.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from bson import ObjectId
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession

from app import dag, fairness
from app.backoff import backoff_delay
from app.config import Settings
from app.db import Db, in_transaction

log = logging.getLogger(__name__)

MAX_ERRORS_KEPT = 10
TERMINAL = ("succeeded", "dead", "canceled")


class LeaseLost(Exception):
    """The worker no longer owns the job (token superseded, lease expired,
    or the job left the running state). Its result must be discarded."""


class CancelRequested(LeaseLost):
    """The job is still ours by token, but a client asked to cancel it."""


@dataclass(frozen=True)
class Lease:
    job_id: ObjectId
    token: int
    tenant_id: str
    type: str
    payload: dict[str, Any]
    attempt: int
    max_attempts: int
    timeout_seconds: int
    lease_until: datetime

    @classmethod
    def from_doc(cls, doc: dict[str, Any]) -> "Lease":
        return cls(
            job_id=doc["_id"],
            token=int(doc["fence"]),
            tenant_id=doc["tenant_id"],
            type=doc["type"],
            payload=doc.get("payload") or {},
            attempt=int(doc["attempts"]),
            max_attempts=int(doc["max_attempts"]),
            timeout_seconds=int(doc["timeout_seconds"]),
            lease_until=doc["lease_until"],
        )


# ---------------------------------------------------------------- helpers


def _owned_filter(lease: Lease) -> dict[str, Any]:
    return {
        "_id": lease.job_id,
        "fence": lease.token,
        "status": "running",
        "cancel_requested": {"$ne": True},
        "$expr": {"$gt": ["$lease_until", "$$NOW"]},
    }


def _error_entry(worker_id: str | None, attempt: int, message: str, kind: str) -> dict[str, Any]:
    # Inside an aggregation-pipeline update, user strings must be $literal so a
    # message like "$foo" is never interpreted as a field path.
    return {
        "at": "$$NOW",
        "worker_id": {"$literal": worker_id},
        "attempt": {"$literal": attempt},
        "message": {"$literal": message[:2000]},
        "kind": {"$literal": kind},
    }


def _push_error(entry: dict[str, Any]) -> dict[str, Any]:
    return {"$slice": [{"$concatArrays": [{"$ifNull": ["$errors", []]}, [entry]]}, -MAX_ERRORS_KEPT]}


async def _raise_lost(db: Db, lease: Lease) -> None:
    """The guarded write matched nothing. Read the job only to tell the worker
    *why* (cancel vs lost); correctness never depends on this read."""
    doc = await db.jobs.find_one({"_id": lease.job_id}, {"fence": 1, "status": 1, "cancel_requested": 1})
    if doc and doc.get("fence") == lease.token and doc.get("status") == "running" and doc.get("cancel_requested"):
        raise CancelRequested(f"job {lease.job_id} cancel requested")
    raise LeaseLost(
        f"job {lease.job_id} token {lease.token} no longer valid "
        f"(status={doc and doc.get('status')}, current token={doc and doc.get('fence')})"
    )


# ---------------------------------------------------------------- claim


async def claim_for_tenant(db: Db, tenant_id: str, worker_id: str, lease_ms: int) -> dict[str, Any] | None:
    """Single atomic claim of the best ready job of one tenant."""
    return await db.jobs.find_one_and_update(
        {"tenant_id": tenant_id, "status": "pending", "$expr": {"$lte": ["$run_at", "$$NOW"]}},
        [
            {
                "$set": {
                    "status": "running",
                    "fence": {"$add": [{"$ifNull": ["$fence", 0]}, 1]},
                    "attempts": {"$add": [{"$ifNull": ["$attempts", 0]}, 1]},
                    "lease_until": {"$add": ["$$NOW", lease_ms]},
                    "started_at": "$$NOW",
                    "updated_at": "$$NOW",
                    "worker_id": {"$literal": worker_id},
                    "cancel_requested": False,
                }
            }
        ],
        sort=[("priority", -1), ("run_at", 1)],
        return_document=ReturnDocument.AFTER,
    )


async def claim_next(db: Db, settings: Settings, worker_id: str) -> Lease | None:
    """Fairness first (choose tenant by SFQ), then priority/age inside it."""
    tenants, vclock = await fairness.tenant_order(db)
    for t in tenants:
        doc = await claim_for_tenant(db, t["_id"], worker_id, settings.lease_ms)
        if doc is not None:
            start_seen = max(float(t.get("vtime", 0.0)), vclock)
            await fairness.charge(db, t["_id"], float(t["weight"]), vclock, start_seen)
            return Lease.from_doc(doc)
    return None


# ---------------------------------------------------------------- worker writes (all fenced)


async def heartbeat(db: Db, settings: Settings, lease: Lease) -> datetime:
    doc = await db.jobs.find_one_and_update(
        _owned_filter(lease),
        [{"$set": {"lease_until": {"$add": ["$$NOW", settings.lease_ms]}, "heartbeat_at": "$$NOW"}}],
        projection={"lease_until": 1},
        return_document=ReturnDocument.AFTER,
    )
    if doc is None:
        await _raise_lost(db, lease)
    assert doc is not None
    lease_until = doc["lease_until"]
    assert isinstance(lease_until, datetime)
    return lease_until


async def complete(db: Db, lease: Lease, result: Any) -> None:
    async def txn(s: AsyncClientSession) -> bool:
        doc = await db.jobs.find_one_and_update(
            _owned_filter(lease),
            [
                {
                    "$set": {
                        "status": "succeeded",
                        "result": {"$literal": result},
                        "finished_at": "$$NOW",
                        "updated_at": "$$NOW",
                        "lease_until": None,
                    }
                }
            ],
            projection={"_id": 1},
            session=s,
        )
        if doc is None:
            return False
        await dag.on_parent_succeeded(db, lease.job_id, s)
        return True

    if not await in_transaction(db.client, txn):
        await _raise_lost(db, lease)


async def fail(
    db: Db,
    settings: Settings,
    lease: Lease,
    worker_id: str,
    message: str,
    *,
    permanent: bool = False,
    kind: str = "error",
) -> str:
    """Record a failed attempt. Returns 'dead' or 'retry'. The attempt count in
    the lease is authoritative: only a claim changes attempts, and a claim also
    changes the token, which this write is guarded by."""
    dead = permanent or lease.attempt >= lease.max_attempts
    entry = _error_entry(worker_id, lease.attempt, message, "permanent" if permanent else kind)
    if dead:
        update: dict[str, Any] = {
            "status": "dead",
            "finished_at": "$$NOW",
            "lease_until": None,
        }
    else:
        delay_ms = int(backoff_delay(lease.attempt, settings) * 1000)
        update = {"status": "pending", "run_at": {"$add": ["$$NOW", delay_ms]}, "lease_until": None}
    update |= {"updated_at": "$$NOW", "last_error": {"$literal": message[:2000]}, "errors": _push_error(entry)}

    async def txn(s: AsyncClientSession) -> bool:
        doc = await db.jobs.find_one_and_update(
            _owned_filter(lease), [{"$set": update}], projection={"_id": 1}, session=s
        )
        if doc is None:
            return False
        if dead:
            await dag.on_parent_failed(db, lease.job_id, s)
        return True

    if not await in_transaction(db.client, txn):
        await _raise_lost(db, lease)
    return "dead" if dead else "retry"


async def finalize_cancel(db: Db, lease: Lease) -> bool:
    """Worker saw cancel_requested: end the job as canceled (and cascade)."""

    async def txn(s: AsyncClientSession) -> bool:
        doc = await db.jobs.find_one_and_update(
            {"_id": lease.job_id, "fence": lease.token, "status": "running", "cancel_requested": True},
            {
                "$set": {"status": "canceled", "cancel_reason": "user", "lease_until": None},
                "$currentDate": {"updated_at": True, "finished_at": True},
            },
            projection={"_id": 1},
            session=s,
        )
        if doc is None:
            return False
        await dag.on_parent_failed(db, lease.job_id, s)
        return True

    return await in_transaction(db.client, txn)


async def release(db: Db, lease: Lease, worker_id: str) -> None:
    """Give the lease back on shutdown: job is immediately claimable again.
    The attempt is still counted (every claim is an attempt), which also
    stops a job that always outlives the shutdown grace from looping forever."""
    entry = _error_entry(worker_id, lease.attempt, "lease released on worker shutdown", "released")
    doc = await db.jobs.find_one_and_update(
        _owned_filter(lease),
        [
            {
                "$set": {
                    "status": {"$cond": [{"$gte": ["$attempts", "$max_attempts"]}, "dead", "pending"]},
                    "run_at": "$$NOW",
                    "lease_until": None,
                    "updated_at": "$$NOW",
                    "errors": _push_error(entry),
                }
            }
        ],
        projection={"status": 1},
        return_document=ReturnDocument.AFTER,
    )
    if doc is None:
        try:
            await _raise_lost(db, lease)
        except CancelRequested:
            await finalize_cancel(db, lease)
        return
    if doc["status"] == "dead":
        async def txn(s: AsyncClientSession) -> None:
            await dag.on_parent_failed(db, lease.job_id, s)

        await in_transaction(db.client, txn)


# ---------------------------------------------------------------- lease expiry


async def reap_expired(db: Db, settings: Settings, limit: int | None = None) -> int:
    """Move jobs whose lease expired (worker died/froze) back to pending with
    backoff, or to dead when attempts are used up, or to canceled when a
    cancel was requested. Every worker runs this before each claim, so no
    separate cleanup process is needed and one surviving worker is enough.
    Each transition is a compare-and-set on (fence, lease_until): concurrent
    reapers cannot both apply it."""
    n = 0
    for _ in range(limit or settings.reap_batch):
        doc = await db.jobs.find_one(
            {"status": "running", "$expr": {"$lt": ["$lease_until", "$$NOW"]}},
            {"fence": 1, "attempts": 1, "max_attempts": 1, "cancel_requested": 1, "lease_until": 1, "worker_id": 1},
        )
        if doc is None:
            break
        if await _expire_one(db, settings, doc):
            n += 1
    return n


async def _expire_one(db: Db, settings: Settings, doc: dict[str, Any]) -> bool:
    attempts = int(doc.get("attempts", 0))
    cas = {
        "_id": doc["_id"],
        "fence": doc["fence"],
        "status": "running",
        "lease_until": doc["lease_until"],
        "$expr": {"$lt": ["$lease_until", "$$NOW"]},
    }
    entry = _error_entry(doc.get("worker_id"), attempts, "lease expired (worker crashed, froze or lost connection)", "lease_expired")
    cascade = True
    if doc.get("cancel_requested"):
        update: dict[str, Any] = {"status": "canceled", "cancel_reason": "user", "finished_at": "$$NOW"}
    elif attempts >= int(doc["max_attempts"]):
        update = {"status": "dead", "finished_at": "$$NOW", "last_error": {"$literal": "lease expired"}, "errors": _push_error(entry)}
    else:
        cascade = False
        delay_ms = int(backoff_delay(attempts, settings) * 1000)
        update = {
            "status": "pending",
            "run_at": {"$add": ["$$NOW", delay_ms]},
            "last_error": {"$literal": "lease expired"},
            "errors": _push_error(entry),
        }
    update |= {"lease_until": None, "updated_at": "$$NOW"}

    async def txn(s: AsyncClientSession) -> bool:
        got = await db.jobs.find_one_and_update(cas, [{"$set": update}], projection={"_id": 1}, session=s)
        if got is None:
            return False
        if cascade:
            await dag.on_parent_failed(db, doc["_id"], s)
        return True

    ok = await in_transaction(db.client, txn)
    if ok:
        log.info("reaped expired lease job=%s token=%s -> %s", doc["_id"], doc["fence"], update["status"])
    return ok
