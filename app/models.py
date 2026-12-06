"""Pydantic request/response models."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any, Literal

from croniter import croniter
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.config import get_settings
from app.handlers import REGISTRY

JobStatus = Literal["blocked", "pending", "running", "succeeded", "dead", "canceled"]
ALL_STATUSES: tuple[str, ...] = ("blocked", "pending", "running", "succeeded", "dead", "canceled")
OnParentFailure = Literal["cancel", "hold", "continue"]


def _utc(v: datetime | None) -> datetime | None:
    if v is None:
        return None
    return v.replace(tzinfo=timezone.utc) if v.tzinfo is None else v.astimezone(timezone.utc)


class JobSpec(BaseModel):
    """What a job runs. Shared by POST /jobs, workflow items and cron templates."""

    model_config = ConfigDict(extra="forbid")

    type: str = Field(description=f"one of: {', '.join(REGISTRY)}")
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(5, ge=0, le=9, description="0 lowest .. 9 highest")
    max_attempts: int = Field(3, ge=1, le=10)
    timeout_seconds: int = Field(300, ge=1, le=86_400)

    @field_validator("type")
    @classmethod
    def _known_type(cls, v: str) -> str:
        if v not in REGISTRY:
            raise ValueError(f"unknown job type {v!r}; expected one of {sorted(REGISTRY)}")
        return v

    @field_validator("payload")
    @classmethod
    def _payload_size(cls, v: dict[str, Any]) -> dict[str, Any]:
        limit = get_settings().max_payload_bytes
        size = len(json.dumps(v, separators=(",", ":"), default=str).encode())
        if size > limit:
            raise ValueError(f"payload is {size} bytes; the limit is {limit} bytes")
        return v


class JobCreate(JobSpec):
    run_at: datetime | None = Field(None, description="UTC; naive values are treated as UTC")
    delay_seconds: float | None = Field(None, ge=0, le=365 * 86_400)
    depends_on: list[str] = Field(default_factory=list, max_length=100)
    on_parent_failure: OnParentFailure = "cancel"

    @field_validator("run_at")
    @classmethod
    def _run_at_utc(cls, v: datetime | None) -> datetime | None:
        return _utc(v)

    @field_validator("depends_on")
    @classmethod
    def _dedupe(cls, v: list[str]) -> list[str]:
        return list(dict.fromkeys(v))

    @model_validator(mode="after")
    def _one_time_field(self) -> "JobCreate":
        if self.run_at is not None and self.delay_seconds is not None:
            raise ValueError("give either run_at or delay_seconds, not both")
        return self


class WorkflowJob(JobCreate):
    key: str = Field(min_length=1, max_length=100, pattern=r"^[A-Za-z0-9_.:-]+$")


class WorkflowCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    jobs: list[WorkflowJob] = Field(min_length=1, max_length=500)


class ScheduleCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str | None = Field(None, max_length=200)
    cron: str = Field(description="5-field cron expression, evaluated in UTC")
    job: JobSpec
    enabled: bool = True

    @field_validator("cron")
    @classmethod
    def _cron(cls, v: str) -> str:
        v = " ".join(v.split())
        if len(v.split(" ")) != 5 or not croniter.is_valid(v):
            raise ValueError("cron must be a valid 5-field expression (minute hour day month weekday)")
        return v


class ScheduleUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    enabled: bool


# ------------------------------------------------------------------ responses


class ErrorEntry(BaseModel):
    at: datetime | None = None
    worker_id: str | None = None
    attempt: int | None = None
    message: str
    kind: str | None = None


class JobOut(BaseModel):
    id: str
    type: str
    payload: dict[str, Any]
    priority: int
    status: JobStatus
    run_at: datetime | None
    attempts: int
    max_attempts: int
    timeout_seconds: int
    fencing_token: int
    result: Any = None
    last_error: str | None = None
    errors: list[ErrorEntry] = Field(default_factory=list)
    parents: list[str] = Field(default_factory=list)
    children: list[str] | None = None
    pending_parents: int = 0
    on_parent_failure: OnParentFailure = "cancel"
    cancel_requested: bool = False
    canceled_by: str | None = None
    cancel_reason: str | None = None
    worker_id: str | None = None
    lease_until: datetime | None = None
    schedule_id: str | None = None
    scheduled_for: datetime | None = None
    workflow_id: str | None = None
    replay_count: int = 0
    created_at: datetime
    updated_at: datetime
    started_at: datetime | None = None
    finished_at: datetime | None = None


class JobList(BaseModel):
    items: list[JobOut]
    next_cursor: str | None


class StatsOut(BaseModel):
    counts: dict[str, int]
    total: int


class WorkflowOut(BaseModel):
    workflow_id: str
    jobs: dict[str, str] = Field(description="local key -> job id")


class ScheduleOut(BaseModel):
    id: str
    name: str | None
    cron: str
    job: JobSpec
    enabled: bool
    next_run_at: datetime | None
    last_fired_for: datetime | None = None
    created_at: datetime


class ScheduleList(BaseModel):
    items: list[ScheduleOut]


class HealthOut(BaseModel):
    status: Literal["ok", "degraded"]
    database: Literal["up", "down"]


def _sid(v: Any) -> str | None:
    return None if v is None else str(v)


def job_out(doc: dict[str, Any], children: list[str] | None = None) -> JobOut:
    return JobOut(
        id=str(doc["_id"]),
        type=doc["type"],
        payload=doc.get("payload") or {},
        priority=doc["priority"],
        status=doc["status"],
        run_at=doc.get("run_at"),
        attempts=doc.get("attempts", 0),
        max_attempts=doc["max_attempts"],
        timeout_seconds=doc["timeout_seconds"],
        fencing_token=doc.get("fence", 0),
        result=doc.get("result"),
        last_error=doc.get("last_error"),
        errors=[ErrorEntry(**e) for e in doc.get("errors", [])],
        parents=[str(p) for p in doc.get("parent_ids", [])],
        children=children,
        pending_parents=max(doc.get("pending_parents", 0), 0),
        on_parent_failure=doc.get("on_parent_failure", "cancel"),
        cancel_requested=bool(doc.get("cancel_requested")),
        canceled_by=_sid(doc.get("canceled_by")),
        cancel_reason=doc.get("cancel_reason"),
        worker_id=doc.get("worker_id"),
        lease_until=doc.get("lease_until"),
        schedule_id=_sid(doc.get("schedule_id")),
        scheduled_for=doc.get("scheduled_for"),
        workflow_id=_sid(doc.get("workflow_id")),
        replay_count=doc.get("replay_count", 0),
        created_at=doc["created_at"],
        updated_at=doc["updated_at"],
        started_at=doc.get("started_at"),
        finished_at=doc.get("finished_at"),
    )


def schedule_out(doc: dict[str, Any]) -> ScheduleOut:
    return ScheduleOut(
        id=str(doc["_id"]),
        name=doc.get("name"),
        cron=doc["cron"],
        job=JobSpec(**doc["template"]),
        enabled=doc["enabled"],
        next_run_at=doc.get("next_run_at"),
        last_fired_for=doc.get("last_fired_for"),
        created_at=doc["created_at"],
    )
