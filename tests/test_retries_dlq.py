"""Req 5.4: backoff + jitter, PermanentError, timeouts, DLQ and replay."""

from __future__ import annotations

import asyncio
import random

import pytest

from app.backoff import backoff_ceiling, backoff_delay
from tests.conftest import hdr, job, make_settings, run_one, wait_for


def test_backoff_ceiling_doubles_and_respects_cap():
    s = make_settings(backoff_base_seconds=2, backoff_cap_seconds=300)
    assert [backoff_ceiling(n, s) for n in range(1, 11)] == [2, 4, 8, 16, 32, 64, 128, 256, 300, 300]


def test_backoff_delay_stays_inside_jitter_range_and_cap():
    s = make_settings(backoff_base_seconds=2, backoff_cap_seconds=300, backoff_jitter_min=0.5)
    rng = random.Random(42)
    for n in range(1, 15):
        c = backoff_ceiling(n, s)
        for _ in range(500):
            d = backoff_delay(n, s, rng)
            assert 0.5 * c <= d <= c <= 300


async def _create(api, tenant="A", **body):
    r = await api.post("/jobs", json=body, headers=hdr(tenant))
    assert r.status_code == 201, r.text
    return r.json()["id"]


async def test_retry_delays_grow_and_stay_within_jitter_range(api, db):
    s = make_settings(backoff_base_seconds=0.4, backoff_cap_seconds=0.8)
    jid = await _create(api, type="fail", max_attempts=4)
    for attempt in (1, 2, 3):
        outcome = await wait_for(lambda: run_one(db, s), timeout=10, msg=f"attempt {attempt}")
        assert outcome == "retry"
        doc = await job(db, jid)
        assert doc["status"] == "pending" and doc["attempts"] == attempt
        failed_at = doc["errors"][-1]["at"]
        delay = (doc["run_at"] - failed_at).total_seconds()
        ceiling = min(0.8, 0.4 * 2 ** (attempt - 1))
        assert 0.5 * ceiling - 0.01 <= delay <= ceiling + 0.01, (attempt, delay)
    assert await wait_for(lambda: run_one(db, s), msg="final") == "dead"


async def test_permanent_error_skips_retries_and_goes_to_dlq(api, db, settings):
    jid = await _create(api, type="fail", payload={"permanent": True}, max_attempts=5)
    assert await run_one(db, settings) == "dead"
    doc = await job(db, jid)
    assert doc["status"] == "dead" and doc["attempts"] == 1
    assert doc["errors"][-1]["kind"] == "permanent"


async def test_timeout_counts_as_failure(api, db, settings):
    jid = await _create(api, type="sleep", payload={"seconds": 30}, timeout_seconds=1, max_attempts=1)
    assert await run_one(db, settings) == "dead"
    doc = await job(db, jid)
    assert doc["errors"][-1]["kind"] == "timeout"


async def test_dlq_job_out_of_attempts_is_dead_with_error_history(api, db, settings):
    jid = await _create(api, type="fail", max_attempts=3)
    for _ in range(3):
        await wait_for(lambda: run_one(db, settings, "w-dlq"), msg="attempt")
    r = await api.get("/dlq", headers=hdr("A"))
    [entry] = r.json()["items"]
    assert entry["id"] == jid and entry["status"] == "dead"
    errs = entry["errors"]
    assert [e["attempt"] for e in errs] == [1, 2, 3]
    assert all(e["worker_id"] == "w-dlq" and e["message"] and e["at"] for e in errs)


async def test_dlq_keeps_only_last_10_errors(api, db, settings):
    s = make_settings(backoff_base_seconds=0.0, backoff_cap_seconds=0.0)
    jid = await _create(api, type="fail", max_attempts=10)
    for _ in range(10):
        await wait_for(lambda: run_one(db, s), msg="attempt")
    await api.post(f"/dlq/{jid}/replay", headers=hdr("A"))
    for _ in range(2):
        await wait_for(lambda: run_one(db, s), msg="attempt after replay")
    doc = await job(db, jid)
    assert len(doc["errors"]) == 10


async def test_dlq_replay_works_once_and_second_replay_is_safe(api, db, settings):
    jid = await _create(api, type="fail", max_attempts=1)
    assert await run_one(db, settings) == "dead"
    before = await job(db, jid)

    r1 = await api.post(f"/dlq/{jid}/replay", headers=hdr("A"))
    assert r1.status_code == 200
    body = r1.json()
    assert body["status"] == "pending" and body["attempts"] == 0
    assert body["fencing_token"] == before["fence"]  # not reset
    assert len(body["errors"]) == len(before["errors"])  # history kept

    r2 = await api.post(f"/dlq/{jid}/replay", headers=hdr("A"))
    assert r2.status_code == 409
    assert await db.jobs.count_documents({}) == 1  # no extra work created


@pytest.mark.parametrize("round_no", range(5))
async def test_dlq_concurrent_replays_only_one_succeeds(api, db, settings, round_no):
    jid = await _create(api, type="fail", max_attempts=1)
    assert await run_one(db, settings) == "dead"
    rs = await asyncio.gather(*(api.post(f"/dlq/{jid}/replay", headers=hdr("A")) for _ in range(10)))
    codes = sorted(r.status_code for r in rs)
    assert codes == [200] + [409] * 9
    assert (await job(db, jid))["replay_count"] == 1


async def test_replay_of_non_dead_job_returns_409(api):
    jid = await _create(api, type="echo")
    assert (await api.post(f"/dlq/{jid}/replay", headers=hdr("A"))).status_code == 409


async def test_flaky_job_eventually_succeeds_or_dies(api, db, settings):
    jid = await _create(api, type="flaky", payload={"fail_rate": 0.5}, max_attempts=10)
    for _ in range(10):
        await wait_for(lambda: run_one(db, settings), msg="attempt")
        if (await job(db, jid))["status"] in ("succeeded", "dead"):
            break
    assert (await job(db, jid))["status"] in ("succeeded", "dead")
