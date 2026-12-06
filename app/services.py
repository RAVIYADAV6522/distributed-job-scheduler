"""Job creation, workflows, cancel and replay — shared by the API and cron."""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta
from typing import Any

from bson import ObjectId
from bson.errors import InvalidId
from pymongo import ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.errors import DuplicateKeyError

from app import dag
from app.db import Db, db_now, in_transaction
from app.errors import ApiError, not_found
from app.models import JobCreate, JobSpec, WorkflowCreate

FAILED = ("dead", "canceled")


def parse_oid(value: str) -> ObjectId | None:
    try:
        return ObjectId(value)
    except (InvalidId, TypeError):
        return None


def _request_hash(model: Any) -> str:
    return hashlib.sha256(model.model_dump_json().encode()).hexdigest()


def build_job_doc(
    tenant_id: str, spec: JobSpec, run_at: datetime, now: datetime, **extra: Any
) -> dict[str, Any]:
    doc: dict[str, Any] = {
        "_id": ObjectId(),
        "tenant_id": tenant_id,
        "type": spec.type,
        "payload": spec.payload,
        "priority": spec.priority,
        "max_attempts": spec.max_attempts,
        "timeout_seconds": spec.timeout_seconds,
        "status": "pending",
        "run_at": run_at,
        "attempts": 0,
        "fence": 0,
        "errors": [],
        "parent_ids": [],
        "pending_parents": 0,
        "resolved_parents": [],
        "on_parent_failure": "cancel",
        "cancel_requested": False,
        "replay_count": 0,
        "created_at": now,
        "updated_at": now,
    }
    doc.update(extra)
    return doc


def _run_at(body: JobCreate, now: datetime) -> datetime:
    if body.run_at is not None:
        return body.run_at
    if body.delay_seconds is not None:
        return now + timedelta(seconds=body.delay_seconds)
    return now


def initial_dependency_state(
    parents: list[dict[str, Any]], policy: str
) -> dict[str, Any]:
    """Decide a new job's starting status from its parents' current statuses."""
    unresolved: list[ObjectId] = []
    resolved: list[ObjectId] = []
    failed: list[ObjectId] = []
    for p in parents:
        st = p["status"]
        if st == "succeeded":
            resolved.append(p["_id"])
        elif st in FAILED:
            failed.append(p["_id"])
            (resolved if policy == "continue" else unresolved).append(p["_id"])
        else:
            unresolved.append(p["_id"])
    state: dict[str, Any] = {
        "parent_ids": [p["_id"] for p in parents],
        "resolved_parents": resolved,
        "pending_parents": len(unresolved),
        "on_parent_failure": policy,
    }
    if failed and policy == "cancel":
        state |= {"status": "canceled", "canceled_by": failed[0], "cancel_reason": "parent_failed"}
    elif unresolved:
        state["status"] = "blocked"
    else:
        state["status"] = "pending"
    return state


async def _lock_parents(
    db: Db, tenant_id: str, parent_ids: list[ObjectId], session: AsyncClientSession
) -> list[dict[str, Any]]:
    """Read parents inside the transaction AND write to each of them. The write
    makes a concurrent "parent finished" transaction conflict with ours, so we
    can never read 'running', insert the child, and miss the parent's success
    (classic write skew under snapshot isolation). The driver retries the loser."""
    if not parent_ids:
        return []
    docs = await db.jobs.find(
        {"_id": {"$in": parent_ids}, "tenant_id": tenant_id}, {"status": 1}, session=session
    ).to_list(None)
    found = {d["_id"] for d in docs}
    missing = [str(p) for p in parent_ids if p not in found]
    if missing:
        raise ApiError(422, "unknown_parent", f"unknown parent job id(s): {', '.join(missing)}", {"missing": missing})
    await db.jobs.update_many(
        {"_id": {"$in": parent_ids}}, {"$inc": {"child_count": 1}}, session=session
    )
    by_id = {d["_id"]: d for d in docs}
    return [by_id[p] for p in parent_ids]


async def create_job(
    db: Db, tenant_id: str, body: JobCreate, idempotency_key: str | None
) -> tuple[dict[str, Any], bool]:
    """Returns (job_doc, created). created=False for an idempotent replay."""
    req_hash = _request_hash(body)
    if idempotency_key:
        existing = await db.jobs.find_one({"tenant_id": tenant_id, "idempotency_key": idempotency_key})
        if existing:
            return _check_same_request(existing, req_hash), False

    parent_ids: list[ObjectId] = []
    for raw in body.depends_on:
        oid = parse_oid(raw)
        if oid is None:
            raise ApiError(422, "unknown_parent", f"unknown parent job id(s): {raw}", {"missing": [raw]})
        parent_ids.append(oid)

    now = await db_now(db)
    base = build_job_doc(tenant_id, body, _run_at(body, now), now)
    if idempotency_key:
        base |= {"idempotency_key": idempotency_key, "request_hash": req_hash}

    async def txn(s: AsyncClientSession) -> dict[str, Any]:
        doc = dict(base)
        parents = await _lock_parents(db, tenant_id, parent_ids, s)
        doc |= initial_dependency_state(parents, body.on_parent_failure)
        if doc["status"] == "canceled":
            doc["finished_at"] = now
        await db.jobs.insert_one(doc, session=s)
        return doc

    try:
        return await in_transaction(db.client, txn), True
    except DuplicateKeyError:
        existing = await db.jobs.find_one({"tenant_id": tenant_id, "idempotency_key": idempotency_key})
        if existing is None:  # pragma: no cover - would mean a different unique index fired
            raise
        return _check_same_request(existing, req_hash), False


def _check_same_request(existing: dict[str, Any], req_hash: str) -> dict[str, Any]:
    if existing.get("request_hash") not in (None, req_hash):
        raise ApiError(
            422,
            "idempotency_key_reused",
            "Idempotency-Key was already used with a different request body",
            {"existing_id": str(existing["_id"])},
        )
    return existing


async def create_workflow(
    db: Db, tenant_id: str, body: WorkflowCreate, idempotency_key: str | None
) -> tuple[dict[str, Any], bool]:
    req_hash = _request_hash(body)
    if idempotency_key:
        existing = await db.workflows.find_one({"tenant_id": tenant_id, "idempotency_key": idempotency_key})
        if existing:
            return _check_same_request(existing, req_hash), False

    items = {j.key: j for j in body.jobs}
    if len(items) != len(body.jobs):
        seen: set[str] = set()
        dups = sorted({j.key for j in body.jobs if j.key in seen or seen.add(j.key)})  # type: ignore[func-returns-value]
        raise ApiError(422, "duplicate_key", f"duplicate workflow key(s): {', '.join(dups)}", {"keys": dups})

    graph: dict[str, list[str]] = {}
    external: dict[str, ObjectId] = {}
    for key, job in items.items():
        graph[key] = []
        for dep in job.depends_on:
            if dep in items:
                graph[key].append(dep)
                continue
            oid = parse_oid(dep)
            if oid is None:
                raise ApiError(
                    422, "unknown_reference", f"job {key!r} depends on unknown key {dep!r}", {"job": key, "ref": dep}
                )
            external[dep] = oid

    cycle = dag.find_cycle(graph)
    if cycle:
        path = " -> ".join(cycle)
        raise ApiError(422, "dependency_cycle", f"dependency cycle: {path}", {"cycle": cycle})

    order = dag.topo_order(graph)
    now = await db_now(db)
    workflow_id = ObjectId()
    ids = {k: ObjectId() for k in items}

    async def txn(s: AsyncClientSession) -> dict[str, Any]:
        ext_docs = await _lock_parents(db, tenant_id, list(dict.fromkeys(external.values())), s)
        ext_by_id = {d["_id"]: d for d in ext_docs}
        docs = []
        status_of: dict[str, str] = {}
        for key in order:  # topological: every in-workflow parent is already decided
            job = items[key]
            parents: list[dict[str, Any]] = []
            for dep in job.depends_on:
                if dep in items:
                    # A new parent is unresolved (pending/blocked) unless it was itself
                    # created canceled, in which case this child's policy applies now.
                    parents.append({"_id": ids[dep], "status": status_of[dep]})
                else:
                    parents.append(ext_by_id[external[dep]])
            doc = build_job_doc(
                tenant_id, job, _run_at(job, now), now, _id=ids[key], workflow_id=workflow_id, workflow_key=key
            )
            doc |= initial_dependency_state(parents, job.on_parent_failure)
            if doc["status"] == "canceled":
                doc["finished_at"] = now
            status_of[key] = doc["status"]
            docs.append(doc)
        wf: dict[str, Any] = {
            "_id": workflow_id,
            "tenant_id": tenant_id,
            "jobs": {k: ids[k] for k in items},
            "created_at": now,
        }
        if idempotency_key:
            wf |= {"idempotency_key": idempotency_key, "request_hash": req_hash}
        await db.workflows.insert_one(wf, session=s)
        await db.jobs.insert_many(docs, ordered=True, session=s)
        return wf

    try:
        return await in_transaction(db.client, txn), True
    except DuplicateKeyError:
        existing = await db.workflows.find_one({"tenant_id": tenant_id, "idempotency_key": idempotency_key})
        if existing is None:  # pragma: no cover
            raise
        return _check_same_request(existing, req_hash), False


async def cancel_job(db: Db, tenant_id: str, job_id: ObjectId) -> dict[str, Any]:
    """pending/blocked -> canceled now (with cascade); running -> cancel
    requested (worker finalises at its next heartbeat or the reaper does on
    lease expiry); finished -> 409."""

    async def txn(s: AsyncClientSession) -> dict[str, Any] | None:
        doc = await db.jobs.find_one_and_update(
            {"_id": job_id, "tenant_id": tenant_id, "status": {"$in": ["pending", "blocked"]}},
            {"$set": {"status": "canceled", "cancel_reason": "user"}, "$currentDate": {"updated_at": True, "finished_at": True}},
            return_document=ReturnDocument.AFTER,
            session=s,
        )
        if doc is not None:
            await dag.on_parent_failed(db, job_id, s)
        return doc

    # The job can move between states while we try (running -> pending on a
    # retry, pending -> running on a claim), so loop until one transition
    # applies or the job is really finished. Each step is a conditional update.
    for _ in range(10):
        doc = await in_transaction(db.client, txn)
        if doc is not None:
            return doc
        doc = await db.jobs.find_one_and_update(
            {"_id": job_id, "tenant_id": tenant_id, "status": "running"},
            {"$set": {"cancel_requested": True}, "$currentDate": {"updated_at": True}},
            return_document=ReturnDocument.AFTER,
        )
        if doc is not None:
            return doc
        cur = await db.jobs.find_one({"_id": job_id, "tenant_id": tenant_id}, {"status": 1})
        if cur is None:
            raise not_found()
        if cur["status"] in ("succeeded", "dead", "canceled"):
            raise ApiError(
                409, "conflict", f"job already finished with status {cur['status']!r}", {"status": cur["status"]}
            )
    raise ApiError(409, "conflict", "job is changing state too quickly to cancel; retry")


async def replay_job(db: Db, tenant_id: str, job_id: ObjectId) -> dict[str, Any]:
    """dead -> pending, attempts reset to 0. Error history and the fencing token
    are kept (token keeps growing on the next claim). Only matches status=dead,
    so a repeated replay gets 409 and creates no extra work."""
    doc = await db.jobs.find_one_and_update(
        {"_id": job_id, "tenant_id": tenant_id, "status": "dead"},
        [
            {
                "$set": {
                    "status": "pending",
                    "attempts": 0,
                    "run_at": "$$NOW",
                    "updated_at": "$$NOW",
                    "finished_at": None,
                    "replay_count": {"$add": [{"$ifNull": ["$replay_count", 0]}, 1]},
                }
            }
        ],
        return_document=ReturnDocument.AFTER,
    )
    if doc is not None:
        return doc
    cur = await db.jobs.find_one({"_id": job_id, "tenant_id": tenant_id}, {"status": 1})
    if cur is None:
        raise not_found("dead-letter entry")
    raise ApiError(409, "conflict", f"job is not dead (status {cur['status']!r}); nothing to replay", {"status": cur["status"]})
