"""Req 5.3 / 6.3: weighted fair scheduling (SFQ) with state in MongoDB."""

from __future__ import annotations

import asyncio
from collections import Counter

import pytest

from app.queue import claim_next
from tests.conftest import WEIGHTS, insert_jobs

IDEAL = {t: w / sum(WEIGHTS.values()) for t, w in WEIGHTS.items()}  # A .2, B .2, C .6


async def _claims(db, settings, n, workers=1):
    out: list[str] = []

    async def w(i):
        while len(out) < n:
            lease = await claim_next(db, settings, f"w{i}")
            if lease is None:
                return
            out.append(lease.tenant_id)

    await asyncio.gather(*(w(i) for i in range(workers)))
    return out[:n]


@pytest.mark.parametrize("workers", [1, 3])
async def test_fairness_weights_1_1_3_shares_within_5_points_over_1000_claims(db, settings, workers):
    for t in ("A", "B", "C"):
        await insert_jobs(db, t, 800)  # everyone stays backlogged for 1000 claims
    got = Counter(await _claims(db, settings, 1000, workers))
    shares = {t: got[t] / 1000 for t in IDEAL}
    for t, ideal in IDEAL.items():
        assert abs(shares[t] - ideal) <= 0.05, f"{t}: {shares[t]:.3f} vs ideal {ideal:.2f} ({shares})"


async def test_fairness_late_small_tenant_starts_quickly_behind_huge_backlog(db, settings):
    await insert_jobs(db, "A", 3000)
    await _claims(db, settings, 300)  # A has been running alone for a while
    await insert_jobs(db, "B", 5)
    order = await _claims(db, settings, 20)
    b_positions = [i for i, t in enumerate(order) if t == "B"]
    assert len(b_positions) == 5, order
    # Equal weights: B alternates with A, so all 5 start within ~10 claims.
    assert max(b_positions) < 12, order


async def test_fairness_idle_tenant_gets_no_burst_advantage_when_it_returns(db, settings):
    await insert_jobs(db, "A", 2000)
    await insert_jobs(db, "B", 2000)
    await _claims(db, settings, 600)  # C (weight 3) idle the whole time
    await insert_jobs(db, "C", 500)
    window = await _claims(db, settings, 50)
    c = window.count("C")
    # Ideal with A, B, C all active is 60% for C. A "banked credit" design
    # would give C all of the first ~200 claims. Allow normal SFQ wobble.
    assert c <= 35, f"C took {c}/50 right after returning: {window}"
    assert c >= 20, f"C should get its fair share once back: {window}"
    first10 = window[:10]
    assert first10.count("A") + first10.count("B") >= 2, first10


async def test_fairness_no_wasted_capacity_single_tenant_uses_all_claims(db, settings):
    await insert_jobs(db, "B", 30)
    got = await _claims(db, settings, 30, workers=3)
    assert got.count("B") == 30


async def test_fairness_first_priority_second_high_priority_cannot_jump_tenants(db, settings):
    await insert_jobs(db, "A", 300, priority=9)
    await insert_jobs(db, "B", 300, priority=0)
    got = Counter(await _claims(db, settings, 200))
    assert abs(got["A"] - got["B"]) <= 4, got


async def test_fairness_state_lives_in_mongodb(db, settings):
    await insert_jobs(db, "A", 3)
    await _claims(db, settings, 3)
    t = await db.tenants.find_one({"_id": "A"})
    state = await db.scheduler_state.find_one({"_id": "fair"})
    assert t["vtime"] == pytest.approx(3.0)
    assert state["vclock"] == pytest.approx(2.0)
