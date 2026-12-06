"""Req 5.1: atomic claim — 50 concurrent claimers, every job claimed exactly once."""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest

from app.queue import claim_next
from tests.conftest import insert_jobs

ROUNDS = 20
CLAIMERS = 50
JOBS = 120


@pytest.mark.parametrize("round_no", range(ROUNDS))
async def test_50_concurrent_claimers_each_job_claimed_exactly_once(db, settings, round_no):
    ids = set()
    for t in ("A", "B", "C"):
        ids |= set(await insert_jobs(db, t, JOBS // 3))

    claimed: list = []

    async def claimer(n: int) -> None:
        while True:
            lease = await claim_next(db, settings, f"claimer-{n}")
            if lease is None:
                return
            claimed.append((lease.job_id, lease.token, n))

    await asyncio.gather(*(claimer(i) for i in range(CLAIMERS)))

    counts = Counter(j for j, _, _ in claimed)
    assert set(counts) == ids, "some job was lost (never claimed)"
    assert all(c == 1 for c in counts.values()), f"double-claimed: {[j for j, c in counts.items() if c > 1]}"
    # Each job is running with token 1 / attempt 1, owned by exactly the claimer that got it.
    owners = {j: n for j, _, n in claimed}
    async for doc in db.jobs.find({}):
        assert doc["status"] == "running"
        assert doc["fence"] == 1 and doc["attempts"] == 1
        assert doc["worker_id"] == f"claimer-{owners[doc['_id']]}"


async def test_claim_is_single_atomic_operation_not_read_then_write(db, settings):
    """Guard against the classic bug: the claim must go through one
    find_one_and_update. We count commands sent to the jobs collection."""
    from pymongo import monitoring

    await insert_jobs(db, "A", 1)
    seen: list[str] = []

    class L(monitoring.CommandListener):
        def started(self, event):
            if event.command.get(event.command_name) == "jobs":
                seen.append(event.command_name)

        def succeeded(self, event): ...
        def failed(self, event): ...

    from pymongo import AsyncMongoClient

    mon = AsyncMongoClient(settings.mongo_uri, tz_aware=True, event_listeners=[L()])
    try:
        mdb = mon[settings.mongo_db]
        lease = await claim_next(mdb, settings, "w")
        assert lease is not None
        # One findAndModify per tenant tried in fairness order (empty tenants
        # return nothing); never a find followed by a separate update.
        assert seen and set(seen) == {"findAndModify"}, seen
    finally:
        await mon.close()
