"""Req 5.1 lease expiry + 5.2 fencing tokens + clock skew."""

from __future__ import annotations

import asyncio
import re
import time
from pathlib import Path

import pytest

from app import queue
from app.db import db_now
from app.queue import LeaseLost
from tests.conftest import claim, insert_jobs, job, wait_for


async def test_lease_expiry_job_reclaimed_after_lease_ends_not_before(db, settings):
    [jid] = await insert_jobs(db, "A", 1)
    first = await claim(db, settings, "w1")
    assert first is not None and first.token == 1

    # Before expiry: nobody else can take it (the reaper finds nothing either).
    assert await claim(db, settings, "w2") is None
    assert (await job(db, jid))["status"] == "running"

    # Worker w1 stops renewing. After the lease ends, w2 gets it.
    second = await wait_for(lambda: claim(db, settings, "w2"), timeout=10, msg="reclaim")
    assert second.job_id == jid and second.token == 2
    doc = await job(db, jid)
    assert doc["started_at"] >= first.lease_until, "reclaimed before the lease ended"
    assert doc["attempts"] == 2
    assert doc["errors"][-1]["kind"] == "lease_expired"


async def test_heartbeat_extends_lease_so_job_is_not_reclaimed(db, settings):
    await insert_jobs(db, "A", 1)
    lease = await claim(db, settings, "w1")
    for _ in range(6):  # ~1.8s total, longer than the 1s lease
        await queue.heartbeat(db, settings, lease)
        assert await claim(db, settings, "w2") is None
        await asyncio.sleep(settings.hb_interval)


@pytest.mark.parametrize("round_no", range(5))
async def test_fencing_zombie_worker_writes_rejected_and_new_result_kept(db, settings, round_no):
    [jid] = await insert_jobs(db, "A", 1)
    a = await claim(db, settings, "worker-A")
    assert a.token == 1
    # Worker A is "frozen" past its lease; worker B takes over and finishes.
    b = await wait_for(lambda: claim(db, settings, "worker-B"), timeout=10, msg="B claims")
    assert b.token == 2
    await queue.complete(db, b, {"by": "B"})

    # Worker A wakes up and tries every kind of write with token 1.
    with pytest.raises(LeaseLost):
        await queue.heartbeat(db, settings, a)
    with pytest.raises(LeaseLost):
        await queue.complete(db, a, {"by": "A"})
    with pytest.raises(LeaseLost):
        await queue.fail(db, settings, a, "worker-A", "boom")

    doc = await job(db, jid)
    assert doc["status"] == "succeeded"
    assert doc["result"] == {"by": "B"}
    assert doc["fence"] == 2


async def test_zombie_rejected_even_before_anyone_reclaims(db, settings):
    """Lease expired but no other worker has claimed yet: the late write is
    still rejected because lease_until > $$NOW is part of the guard."""
    [jid] = await insert_jobs(db, "A", 1)
    a = await claim(db, settings, "worker-A")
    await wait_for(
        lambda: _expired(db, jid), timeout=5, msg="lease expiry by DB clock"
    )
    with pytest.raises(LeaseLost):
        await queue.complete(db, a, {"late": True})


async def _expired(db, jid):
    return (await job(db, jid))["lease_until"] < await db_now(db)


async def test_fencing_token_only_grows_across_retry_and_replay(db, settings):
    [jid] = await insert_jobs(db, "A", 1, max_attempts=2)
    tokens = []
    for _ in range(2):
        lease = await wait_for(lambda: claim(db, settings), msg="claim")
        tokens.append(lease.token)
        await queue.fail(db, settings, lease, "w", "err")
    assert (await job(db, jid))["status"] == "dead"
    from app.services import replay_job

    await replay_job(db, "A", jid)
    lease = await wait_for(lambda: claim(db, settings), msg="claim after replay")
    tokens.append(lease.token)
    assert tokens == [1, 2, 3]


# ----------------------------------------------------------------- clock skew


@pytest.mark.parametrize("skew", [60.0, -60.0])
async def test_clock_skew_worker_clock_60s_off_still_follows_db_lease_times(db, settings, monkeypatch, skew):
    """A worker whose wall clock is 60s fast or slow. Lease start/end/expiry
    come from $$NOW, so the skew changes nothing."""
    real_time = time.time
    monkeypatch.setattr(time, "time", lambda: real_time() + skew)

    [jid] = await insert_jobs(db, "A", 1)
    lease = await claim(db, settings, "skewed")
    now = await db_now(db)
    # Lease end is DB-now + lease length, not skewed-now + lease length.
    delta = (lease.lease_until - now).total_seconds()
    assert 0 < delta <= settings.lease_seconds + 0.5

    # A fast clock would think the lease expired long ago; a slow one that it
    # is valid for another minute. Neither matters: no early reclaim...
    assert await claim(db, settings, "other") is None
    # ...and the reclaim happens right after the DB lease ends, not 60s later.
    other = await wait_for(lambda: claim(db, settings, "other"), timeout=10, msg="reclaim")
    assert other.job_id == jid
    assert (await job(db, jid))["started_at"] >= lease.lease_until


def test_clock_skew_lease_code_never_reads_local_wall_clock():
    """Static guard: the modules that make lease decisions do not call the
    worker's wall clock (only $$NOW / the monotonic loop timer)."""
    root = Path(__file__).resolve().parents[1] / "app"
    banned = re.compile(r"datetime\.now|datetime\.utcnow|time\.time\(")
    for name in ("queue.py", "fairness.py", "worker.py", "dag.py"):
        src = (root / name).read_text()
        assert not banned.search(src), f"{name} reads the local wall clock"


async def test_expired_lease_is_reaped_by_background_timer_even_while_worker_is_busy(db, settings):
    """The reaper also runs on the worker's background timer, so a dead peer's
    job is recovered without waiting for this worker to finish its own job."""
    import asyncio

    from app.worker import Worker

    [jid] = await insert_jobs(db, "A", 1)
    await claim(db, settings, "dead-peer")  # claimed, then the peer "dies"
    w = Worker(db, settings, worker_id="busy", run_cron=True)
    timer = asyncio.create_task(w._cron_loop())  # only the timer runs; no claim loop
    try:
        await wait_for(lambda: _status_pending(db, jid), timeout=10, msg="timer reaped the lease")
    finally:
        timer.cancel()
    doc = await job(db, jid)
    assert doc["errors"][-1]["kind"] == "lease_expired" and doc["errors"][-1]["worker_id"] == "dead-peer"


async def _status_pending(db, jid):
    return (await job(db, jid))["status"] == "pending"
