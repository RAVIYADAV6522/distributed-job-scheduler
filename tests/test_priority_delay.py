"""Req 4.2: priority inside a tenant, FIFO on ties, delayed jobs never start early."""

from __future__ import annotations

from datetime import timedelta

from app.db import db_now
from tests.conftest import claim, hdr, job, wait_for


async def test_higher_priority_runs_first_within_tenant(api, db, settings):
    ids = {}
    for p in (1, 9, 5, 0, 7):
        r = await api.post("/jobs", json={"type": "echo", "priority": p}, headers=hdr("A"))
        ids[r.json()["id"]] = p
    order = []
    while (lease := await claim(db, settings)) is not None:
        order.append(ids[str(lease.job_id)])
    assert order == [9, 7, 5, 1, 0]


async def test_equal_priority_oldest_runs_first(api, db, settings):
    created = []
    for i in range(5):
        r = await api.post("/jobs", json={"type": "echo", "payload": {"i": i}}, headers=hdr("A"))
        created.append(r.json()["id"])
    order = []
    while (lease := await claim(db, settings)) is not None:
        order.append(str(lease.job_id))
    assert order == created


async def test_delayed_job_with_delay_seconds_never_starts_early(api, db, settings):
    r = await api.post("/jobs", json={"type": "echo", "delay_seconds": 1.5}, headers=hdr("A"))
    jid = r.json()["id"]
    assert await claim(db, settings) is None
    lease = await wait_for(lambda: claim(db, settings), timeout=10, msg="delayed claim")
    doc = await job(db, jid)
    assert str(lease.job_id) == jid
    assert doc["started_at"] >= doc["run_at"]


async def test_delayed_job_with_run_at_never_starts_early(api, db, settings):
    run_at = await db_now(db) + timedelta(seconds=1.2)
    r = await api.post("/jobs", json={"type": "echo", "run_at": run_at.isoformat()}, headers=hdr("A"))
    jid = r.json()["id"]
    assert await claim(db, settings) is None
    await wait_for(lambda: claim(db, settings), timeout=10, msg="run_at claim")
    doc = await job(db, jid)
    assert doc["started_at"] >= doc["run_at"]
