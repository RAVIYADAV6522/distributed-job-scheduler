"""Cron schedules.

Every worker runs `run_due_schedules` about once per second. Exactly-once per
tick comes from the unique index jobs(schedule_id, scheduled_for): whichever
process inserts first wins, the others get DuplicateKeyError and move on.
Advancing `next_run_at` is a compare-and-set on its old value.

Catch-up rule: if ticks were missed (system down), we create ONE job for the
most recent missed tick and then jump next_run_at past "now". We never create
one job per missed tick.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any

from croniter import croniter
from pymongo.errors import DuplicateKeyError

from app.db import Db, db_now
from app.models import JobSpec
from app.services import build_job_doc

log = logging.getLogger(__name__)


def next_tick_after(expr: str, t: datetime) -> datetime:
    nxt = croniter(expr, t).get_next(datetime)
    assert isinstance(nxt, datetime)
    return nxt


def latest_tick_at_or_before(expr: str, t: datetime) -> datetime:
    prev = croniter(expr, t + timedelta(microseconds=1)).get_prev(datetime)
    assert isinstance(prev, datetime)
    return prev


async def fire_schedule(db: Db, sched: dict[str, Any], now: datetime) -> bool:
    """Create the job for the schedule's current due tick. Returns True if
    this call created it."""
    tick = latest_tick_at_or_before(sched["cron"], now)
    created = False
    if tick >= sched["next_run_at"]:
        spec = JobSpec(**sched["template"])
        doc = build_job_doc(
            sched["tenant_id"], spec, run_at=now, now=now, schedule_id=sched["_id"], scheduled_for=tick
        )
        try:
            await db.jobs.insert_one(doc)
            created = True
        except DuplicateKeyError:
            pass  # another worker already created this tick's job
    await db.schedules.update_one(
        {"_id": sched["_id"], "next_run_at": sched["next_run_at"]},
        {"$set": {"next_run_at": next_tick_after(sched["cron"], now), "last_fired_for": tick}},
    )
    if created:
        log.info("cron schedule=%s created job=%s for tick %s", sched["_id"], doc["_id"], tick.isoformat())
    return created


async def run_due_schedules(db: Db, limit: int = 100) -> int:
    now = await db_now(db)
    due = await db.schedules.find({"enabled": True, "next_run_at": {"$lte": now}}).limit(limit).to_list(None)
    n = 0
    for s in due:
        if await fire_schedule(db, s, now):
            n += 1
    return n
