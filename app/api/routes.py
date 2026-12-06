from __future__ import annotations

import base64
from typing import Annotated, Any

from bson import ObjectId
from fastapi import APIRouter, Header, Query, Response
from pymongo import ReturnDocument

from app import services
from app.api.deps import DbDep, TenantDep
from app.cron import next_tick_after
from app.config import get_settings
from app.db import db_now
from app.errors import ApiError, not_found
from app.models import (
    ALL_STATUSES,
    HealthOut,
    JobCreate,
    JobList,
    JobOut,
    JobStatus,
    ScheduleCreate,
    ScheduleList,
    ScheduleOut,
    ScheduleUpdate,
    StatsOut,
    WorkflowCreate,
    WorkflowOut,
    job_out,
    schedule_out,
)

router = APIRouter()
IdemKey = Annotated[str | None, Header(alias="Idempotency-Key", max_length=200)]


def _oid_or_404(raw: str, what: str = "job") -> ObjectId:
    oid = services.parse_oid(raw)
    if oid is None:  # malformed id answers exactly like an unknown id
        raise not_found(what)
    return oid


def _encode_cursor(oid: ObjectId) -> str:
    return base64.urlsafe_b64encode(oid.binary).decode().rstrip("=")


def _decode_cursor(cursor: str) -> ObjectId:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        return ObjectId(raw)
    except Exception as exc:
        raise ApiError(422, "validation_error", "cursor: invalid cursor") from exc


async def _page(db: DbDep, flt: dict[str, Any], limit: int, cursor: str | None) -> JobList:
    if cursor:
        flt["_id"] = {"$lt": _decode_cursor(cursor)}
    docs = await db.jobs.find(flt).sort("_id", -1).limit(limit + 1).to_list(None)
    more = len(docs) > limit
    docs = docs[:limit]
    return JobList(items=[job_out(d) for d in docs], next_cursor=_encode_cursor(docs[-1]["_id"]) if more else None)


# ------------------------------------------------------------------ jobs


@router.post("/jobs", response_model=JobOut, status_code=201, tags=["jobs"])
async def create_job(body: JobCreate, db: DbDep, tenant: TenantDep, response: Response, idempotency_key: IdemKey = None) -> JobOut:
    doc, created = await services.create_job(db, tenant["_id"], body, idempotency_key)
    if not created:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return job_out(doc)


@router.get("/jobs", response_model=JobList, tags=["jobs"])
async def list_jobs(
    db: DbDep,
    tenant: TenantDep,
    status: JobStatus | None = None,
    type: str | None = Query(None, max_length=100),
    limit: int = Query(50, ge=1, le=200),
    cursor: str | None = None,
) -> JobList:
    flt: dict[str, Any] = {"tenant_id": tenant["_id"]}
    if status:
        flt["status"] = status
    if type:
        flt["type"] = type
    return await _page(db, flt, limit, cursor)


@router.get("/jobs/{job_id}", response_model=JobOut, tags=["jobs"])
async def get_job(job_id: str, db: DbDep, tenant: TenantDep) -> JobOut:
    oid = _oid_or_404(job_id)
    doc = await db.jobs.find_one({"_id": oid, "tenant_id": tenant["_id"]})
    if doc is None:
        raise not_found()
    children = await db.jobs.find({"parent_ids": oid, "tenant_id": tenant["_id"]}, {"_id": 1}).limit(1000).to_list(None)
    return job_out(doc, children=[str(c["_id"]) for c in children])


@router.post("/jobs/{job_id}/cancel", response_model=JobOut, tags=["jobs"])
async def cancel_job(job_id: str, db: DbDep, tenant: TenantDep) -> JobOut:
    doc = await services.cancel_job(db, tenant["_id"], _oid_or_404(job_id))
    return job_out(doc)


# ------------------------------------------------------------------ workflows


@router.post("/workflows", response_model=WorkflowOut, status_code=201, tags=["workflows"])
async def create_workflow(
    body: WorkflowCreate, db: DbDep, tenant: TenantDep, response: Response, idempotency_key: IdemKey = None
) -> WorkflowOut:
    wf, created = await services.create_workflow(db, tenant["_id"], body, idempotency_key)
    if not created:
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
    return WorkflowOut(workflow_id=str(wf["_id"]), jobs={k: str(v) for k, v in wf["jobs"].items()})


@router.get("/workflows/{workflow_id}", response_model=WorkflowOut, tags=["workflows"])
async def get_workflow(workflow_id: str, db: DbDep, tenant: TenantDep) -> WorkflowOut:
    wf = await db.workflows.find_one({"_id": _oid_or_404(workflow_id, "workflow"), "tenant_id": tenant["_id"]})
    if wf is None:
        raise not_found("workflow")
    return WorkflowOut(workflow_id=str(wf["_id"]), jobs={k: str(v) for k, v in wf["jobs"].items()})


# ------------------------------------------------------------------ DLQ


@router.get("/dlq", response_model=JobList, tags=["dlq"])
async def list_dlq(
    db: DbDep, tenant: TenantDep, limit: int = Query(50, ge=1, le=200), cursor: str | None = None
) -> JobList:
    return await _page(db, {"tenant_id": tenant["_id"], "status": "dead"}, limit, cursor)


@router.post("/dlq/{job_id}/replay", response_model=JobOut, tags=["dlq"])
async def replay(job_id: str, db: DbDep, tenant: TenantDep) -> JobOut:
    doc = await services.replay_job(db, tenant["_id"], _oid_or_404(job_id, "dead-letter entry"))
    return job_out(doc)


# ------------------------------------------------------------------ schedules


@router.post("/schedules", response_model=ScheduleOut, status_code=201, tags=["schedules"])
async def create_schedule(body: ScheduleCreate, db: DbDep, tenant: TenantDep) -> ScheduleOut:
    limit = get_settings().max_schedules_per_tenant
    if await db.schedules.count_documents({"tenant_id": tenant["_id"]}) >= limit:
        raise ApiError(409, "limit_reached", f"a tenant can have at most {limit} schedules")
    now = await db_now(db)
    doc = {
        "_id": ObjectId(),
        "tenant_id": tenant["_id"],
        "name": body.name,
        "cron": body.cron,
        "template": body.job.model_dump(),
        "enabled": body.enabled,
        "next_run_at": next_tick_after(body.cron, now),
        "created_at": now,
    }
    await db.schedules.insert_one(doc)
    return schedule_out(doc)


@router.get("/schedules", response_model=ScheduleList, tags=["schedules"])
async def list_schedules(db: DbDep, tenant: TenantDep) -> ScheduleList:
    docs = await db.schedules.find({"tenant_id": tenant["_id"]}).sort("_id", -1).to_list(None)
    return ScheduleList(items=[schedule_out(d) for d in docs])


@router.patch("/schedules/{schedule_id}", response_model=ScheduleOut, tags=["schedules"])
async def update_schedule(schedule_id: str, body: ScheduleUpdate, db: DbDep, tenant: TenantDep) -> ScheduleOut:
    oid = _oid_or_404(schedule_id, "schedule")
    cur = await db.schedules.find_one({"_id": oid, "tenant_id": tenant["_id"]})
    if cur is None:
        raise not_found("schedule")
    update: dict[str, Any] = {"enabled": body.enabled}
    if body.enabled and not cur["enabled"]:
        # Re-enabling does not back-fill the time it was switched off.
        update["next_run_at"] = next_tick_after(cur["cron"], await db_now(db))
    doc = await db.schedules.find_one_and_update(
        {"_id": oid, "tenant_id": tenant["_id"]}, {"$set": update}, return_document=ReturnDocument.AFTER
    )
    if doc is None:
        raise not_found("schedule")
    return schedule_out(doc)


@router.delete("/schedules/{schedule_id}", status_code=204, tags=["schedules"])
async def delete_schedule(schedule_id: str, db: DbDep, tenant: TenantDep) -> Response:
    res = await db.schedules.delete_one({"_id": _oid_or_404(schedule_id, "schedule"), "tenant_id": tenant["_id"]})
    if res.deleted_count == 0:
        raise not_found("schedule")
    return Response(status_code=204)


# ------------------------------------------------------------------ stats / health


@router.get("/stats", response_model=StatsOut, tags=["system"])
async def stats(db: DbDep, tenant: TenantDep) -> StatsOut:
    counts = {s: 0 for s in ALL_STATUSES}
    async for row in await db.jobs.aggregate(
        [{"$match": {"tenant_id": tenant["_id"]}}, {"$group": {"_id": "$status", "n": {"$sum": 1}}}]
    ):
        counts[row["_id"]] = row["n"]
    return StatsOut(counts=counts, total=sum(counts.values()))


@router.get("/health", response_model=HealthOut, tags=["system"])
async def health(db: DbDep, response: Response) -> HealthOut:
    try:
        await db.command("ping")
        return HealthOut(status="ok", database="up")
    except Exception:
        response.status_code = 503
        return HealthOut(status="degraded", database="down")
