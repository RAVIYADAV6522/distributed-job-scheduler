"""Req 4.6 cancel + 4.5 cron schedules."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from bson import ObjectId

from app import cron, queue
from app.db import db_now, make_client
from app.queue import CancelRequested
from app.worker import Worker
from tests.conftest import claim, hdr, job, wait_for

# ---------------------------------------------------------------- cancel


async def _create(api, **body):
    return (await api.post("/jobs", json={"type": "echo", **body}, headers=hdr("A"))).json()["id"]


async def test_cancel_pending_job_is_canceled_immediately(api, db):
    jid = await _create(api)
    r = await api.post(f"/jobs/{jid}/cancel", headers=hdr("A"))
    assert r.status_code == 200 and r.json()["status"] == "canceled"


async def test_cancel_blocked_job_cascades_to_its_children(api, db):
    p = await _create(api, delay_seconds=3600)
    c = await _create(api, depends_on=[p])
    g = await _create(api, depends_on=[c])
    assert (await api.post(f"/jobs/{c}/cancel", headers=hdr("A"))).json()["status"] == "canceled"
    gd = await job(db, g)
    assert gd["status"] == "canceled" and str(gd["canceled_by"]) == c


async def test_cancel_running_job_blocks_every_later_write_by_its_worker(api, db, settings):
    jid = await _create(api)
    lease = await claim(db, settings, "w1")
    r = await api.post(f"/jobs/{jid}/cancel", headers=hdr("A"))
    assert r.status_code == 200 and r.json()["status"] == "running" and r.json()["cancel_requested"]

    with pytest.raises(CancelRequested):
        await queue.heartbeat(db, settings, lease)
    with pytest.raises(CancelRequested):
        await queue.complete(db, lease, "should not be saved")
    with pytest.raises(CancelRequested):
        await queue.fail(db, settings, lease, "w1", "nope")
    assert await queue.finalize_cancel(db, lease)
    doc = await job(db, jid)
    assert doc["status"] == "canceled" and doc.get("result") is None


async def test_cancel_running_job_end_to_end_worker_stops_at_next_heartbeat(api, db, settings):
    jid = await _create(api, type="sleep", payload={"seconds": 30})
    lease = await claim(db, settings, "w1")
    w = Worker(db, settings, worker_id="w1", run_cron=False)
    run = asyncio.create_task(w.execute(lease))
    await asyncio.sleep(0.1)
    await api.post(f"/jobs/{jid}/cancel", headers=hdr("A"))
    outcome = await asyncio.wait_for(run, timeout=5)  # well before the 30s sleep ends
    assert outcome == "canceled"
    assert (await job(db, jid))["status"] == "canceled"


async def test_cancel_running_job_whose_worker_died_ends_canceled_not_retried(api, db, settings):
    jid = await _create(api)
    await claim(db, settings, "dead-worker")
    await api.post(f"/jobs/{jid}/cancel", headers=hdr("A"))
    await wait_for(lambda: _status_is(db, jid, "canceled", settings), timeout=10, msg="reaper cancels")


async def _status_is(db, jid, status, settings):
    await queue.reap_expired(db, settings)
    return (await job(db, jid))["status"] == status


async def test_cancel_finished_job_returns_409(api, db, settings):
    jid = await _create(api)
    lease = await claim(db, settings)
    await queue.complete(db, lease, 1)
    r = await api.post(f"/jobs/{jid}/cancel", headers=hdr("A"))
    assert r.status_code == 409 and r.json()["error"]["code"] == "conflict"
    canceled = await _create(api)
    await api.post(f"/jobs/{canceled}/cancel", headers=hdr("A"))
    assert (await api.post(f"/jobs/{canceled}/cancel", headers=hdr("A"))).status_code == 409


# ---------------------------------------------------------------- cron


async def _schedule(api, cron_expr="* * * * *"):
    r = await api.post("/schedules", json={"cron": cron_expr, "job": {"type": "echo", "payload": {"c": 1}}}, headers=hdr("A"))
    assert r.status_code == 201, r.text
    return r.json()


async def test_cron_rejects_invalid_expression(api):
    for bad in ("* * * *", "61 * * * *", "* * * * * *", "nonsense"):
        r = await api.post("/schedules", json={"cron": bad, "job": {"type": "echo"}}, headers=hdr("A"))
        assert r.status_code == 422, bad


@pytest.mark.parametrize("round_no", range(20))
async def test_cron_three_concurrent_processes_create_exactly_one_job_per_tick(api, db, settings, round_no):
    s = await _schedule(api)
    now = await db_now(db)
    tick = cron.latest_tick_at_or_before("* * * * *", now)
    await db.schedules.update_one({"_id": ObjectId(s["id"])}, {"$set": {"next_run_at": tick}})

    # Three separate clients = three independent "worker processes".
    clients = [make_client(settings) for _ in range(3)]
    try:
        created = await asyncio.gather(*(cron.run_due_schedules(c[settings.mongo_db]) for c in clients))
    finally:
        for c in clients:
            await c.close()
    assert sum(created) == 1
    jobs = await db.jobs.find({"schedule_id": ObjectId(s["id"])}).to_list(None)
    assert len(jobs) == 1 and jobs[0]["scheduled_for"] == tick
    sched = await db.schedules.find_one({"_id": ObjectId(s["id"])})
    assert sched["next_run_at"] > now


async def test_cron_missed_ticks_create_at_most_one_catch_up_job(api, db):
    s = await _schedule(api)
    now = await db_now(db)
    # System was "down" for 30 minutes: 30 ticks were missed.
    await db.schedules.update_one({"_id": ObjectId(s["id"])}, {"$set": {"next_run_at": now - timedelta(minutes=30)}})
    for _ in range(3):
        await cron.run_due_schedules(db)
    jobs = await db.jobs.find({"schedule_id": ObjectId(s["id"])}).to_list(None)
    assert len(jobs) == 1
    assert jobs[0]["scheduled_for"] == cron.latest_tick_at_or_before("* * * * *", now)


async def test_cron_disabled_schedule_creates_nothing_and_reenable_skips_downtime(api, db):
    s = await _schedule(api)
    sid = ObjectId(s["id"])
    r = await api.patch(f"/schedules/{s['id']}", json={"enabled": False}, headers=hdr("A"))
    assert r.json()["enabled"] is False
    await db.schedules.update_one({"_id": sid}, {"$set": {"next_run_at": (await db_now(db)) - timedelta(minutes=5)}})
    assert await cron.run_due_schedules(db) == 0
    r = await api.patch(f"/schedules/{s['id']}", json={"enabled": True}, headers=hdr("A"))
    assert r.status_code == 200 and r.json()["enabled"] is True
    sched = await db.schedules.find_one({"_id": sid})
    assert sched["next_run_at"] > await db_now(db)


async def test_cron_job_is_run_by_a_worker(api, db, settings):
    s = await _schedule(api)
    tick = cron.latest_tick_at_or_before("* * * * *", await db_now(db))
    await db.schedules.update_one({"_id": ObjectId(s["id"])}, {"$set": {"next_run_at": tick}})
    await cron.run_due_schedules(db)
    lease = await claim(db, settings)
    assert lease is not None and lease.payload == {"c": 1}
