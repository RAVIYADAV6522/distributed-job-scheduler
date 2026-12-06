"""Req 4.3: Idempotency-Key, validation (422), pagination, stats, health."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from tests.conftest import hdr


@pytest.mark.parametrize("round_no", range(20))
async def test_idempotency_same_key_20_concurrent_requests_create_exactly_one_job(api, db, round_no):
    body = {"type": "echo", "payload": {"n": round_no}}
    rs = await asyncio.gather(
        *(api.post("/jobs", json=body, headers=hdr("A", **{"Idempotency-Key": f"k-{round_no}"})) for _ in range(20))
    )
    assert all(r.status_code in (200, 201) for r in rs), [r.text for r in rs if r.status_code >= 300]
    assert sorted(r.status_code for r in rs).count(201) == 1
    assert len({r.json()["id"] for r in rs}) == 1
    assert await db.jobs.count_documents({}) == 1


async def test_idempotency_key_is_per_tenant(api, db):
    h = {"Idempotency-Key": "shared"}
    a = await api.post("/jobs", json={"type": "echo"}, headers=hdr("A", **h))
    b = await api.post("/jobs", json={"type": "echo"}, headers=hdr("B", **h))
    assert a.status_code == b.status_code == 201
    assert a.json()["id"] != b.json()["id"]


async def test_idempotency_key_reused_with_different_body_is_rejected(api):
    h = hdr("A", **{"Idempotency-Key": "k"})
    assert (await api.post("/jobs", json={"type": "echo", "payload": {"a": 1}}, headers=h)).status_code == 201
    r = await api.post("/jobs", json={"type": "echo", "payload": {"a": 2}}, headers=h)
    assert r.status_code == 422 and r.json()["error"]["code"] == "idempotency_key_reused"


@pytest.mark.parametrize(
    "body,field",
    [
        ({"type": "echo", "priority": 10}, "priority"),
        ({"type": "echo", "priority": -1}, "priority"),
        ({"type": "echo", "max_attempts": 0}, "max_attempts"),
        ({"type": "echo", "max_attempts": 11}, "max_attempts"),
        ({"type": "nope"}, "type"),
        ({"type": "echo", "payload": {"x": "a" * 70_000}}, "payload"),
        ({"type": "echo", "delay_seconds": 5, "run_at": "2030-01-01T00:00:00Z"}, None),
        ({"type": "echo", "unknown_field": 1}, "unknown_field"),
        ({}, "type"),
    ],
)
async def test_bad_input_returns_422_with_consistent_error_format(api, body, field):
    r = await api.post("/jobs", json=body, headers=hdr("A"))
    assert r.status_code == 422, r.text
    err = r.json()["error"]
    assert err["code"] == "validation_error" and err["message"]
    if field:
        assert field in err["message"]


async def test_list_jobs_cursor_pagination_and_filters(api):
    ids = []
    for i in range(7):
        r = await api.post("/jobs", json={"type": "echo" if i % 2 else "sleep"}, headers=hdr("A"))
        ids.append(r.json()["id"])
    seen, cursor = [], None
    while True:
        params = {"limit": 3, **({"cursor": cursor} if cursor else {})}
        page = (await api.get("/jobs", params=params, headers=hdr("A"))).json()
        seen += [j["id"] for j in page["items"]]
        cursor = page["next_cursor"]
        if not cursor:
            break
    assert seen == list(reversed(ids))  # newest first, no duplicates, nothing missed
    echo = (await api.get("/jobs", params={"type": "echo"}, headers=hdr("A"))).json()["items"]
    assert len(echo) == 3
    pending = (await api.get("/jobs", params={"status": "pending"}, headers=hdr("A"))).json()["items"]
    assert len(pending) == 7
    bad = await api.get("/jobs", params={"status": "bogus"}, headers=hdr("A"))
    assert bad.status_code == 422
    bad_cursor = await api.get("/jobs", params={"cursor": "!!"}, headers=hdr("A"))
    assert bad_cursor.status_code == 422


async def test_stats_counts_by_status(api, db):
    for _ in range(3):
        await api.post("/jobs", json={"type": "echo"}, headers=hdr("A"))
    s = (await api.get("/stats", headers=hdr("A"))).json()
    assert s["counts"]["pending"] == 3 and s["total"] == 3 and s["counts"]["dead"] == 0


async def test_health_reports_db_up(api):
    r = await api.get("/health")
    assert r.status_code == 200 and r.json() == {"status": "ok", "database": "up"}


async def test_get_job_shows_parents_and_children(api):
    p = (await api.post("/jobs", json={"type": "echo"}, headers=hdr("A"))).json()["id"]
    c = (await api.post("/jobs", json={"type": "echo", "depends_on": [p]}, headers=hdr("A"))).json()
    assert c["parents"] == [p] and c["status"] == "blocked"
    parent = (await api.get(f"/jobs/{p}", headers=hdr("A"))).json()
    assert parent["children"] == [c["id"]]


async def test_database_unavailable_returns_503_in_standard_error_format(settings):
    """Req 4.3 + 7: a DB outage must not leak a bare 500; clients get a
    retryable 503 in the same error shape."""
    from pymongo import AsyncMongoClient

    from app.api.main import create_app

    dead = AsyncMongoClient("mongodb://127.0.0.1:1/?directConnection=true", serverSelectionTimeoutMS=300)
    try:
        app = create_app(settings, dead["nowhere"])
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            r = await c.get("/jobs", headers=hdr("A"))
            h = await c.get("/health")
        assert r.status_code == 503 and r.headers["Retry-After"]
        assert r.json()["error"]["code"] == "database_unavailable"
        assert h.status_code == 503 and h.json()["database"] == "down"
    finally:
        await dead.close()
