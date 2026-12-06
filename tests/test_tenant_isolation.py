"""Req 4.1: API keys, tenant isolation (404 for other tenants' ids), 401."""

from __future__ import annotations

from bson import ObjectId

from tests.conftest import hdr


async def _create(api, tenant="A", **body):
    r = await api.post("/jobs", json={"type": "echo", **body}, headers=hdr(tenant))
    assert r.status_code == 201, r.text
    return r.json()["id"]


async def test_missing_key_returns_401(api):
    r = await api.get("/jobs")
    assert r.status_code == 401
    assert r.json()["error"]["code"] == "unauthorized"


async def test_wrong_key_returns_401(api):
    r = await api.get("/jobs", headers={"X-API-Key": "not-a-real-key"})
    assert r.status_code == 401


async def test_other_tenant_cannot_read_job_gets_404_like_unknown_id(api):
    jid = await _create(api, "A")
    other = await api.get(f"/jobs/{jid}", headers=hdr("B"))
    unknown = await api.get(f"/jobs/{ObjectId()}", headers=hdr("B"))
    malformed = await api.get("/jobs/not-an-id", headers=hdr("B"))
    assert other.status_code == unknown.status_code == malformed.status_code == 404
    assert other.json() == unknown.json()


async def test_other_tenant_cannot_cancel_job(api, db):
    jid = await _create(api, "A")
    r = await api.post(f"/jobs/{jid}/cancel", headers=hdr("B"))
    assert r.status_code == 404
    assert (await db.jobs.find_one({"_id": ObjectId(jid)}))["status"] == "pending"


async def test_other_tenant_cannot_list_jobs(api):
    await _create(api, "A")
    r = await api.get("/jobs", headers=hdr("B"))
    assert r.status_code == 200 and r.json()["items"] == []
    stats = await api.get("/stats", headers=hdr("B"))
    assert stats.json()["total"] == 0


async def test_other_tenant_cannot_replay_or_list_dead_job(api, db):
    jid = await _create(api, "A")
    await db.jobs.update_one({"_id": ObjectId(jid)}, {"$set": {"status": "dead"}})
    assert (await api.post(f"/dlq/{jid}/replay", headers=hdr("B"))).status_code == 404
    assert (await api.get("/dlq", headers=hdr("B"))).json()["items"] == []
    assert len((await api.get("/dlq", headers=hdr("A"))).json()["items"]) == 1


async def test_other_tenant_cannot_see_or_delete_schedules(api):
    r = await api.post("/schedules", json={"cron": "* * * * *", "job": {"type": "echo"}}, headers=hdr("A"))
    sid = r.json()["id"]
    assert (await api.get("/schedules", headers=hdr("B"))).json()["items"] == []
    assert (await api.delete(f"/schedules/{sid}", headers=hdr("B"))).status_code == 404
    assert (await api.delete(f"/schedules/{sid}", headers=hdr("A"))).status_code == 204


async def test_cannot_depend_on_other_tenants_job(api):
    jid = await _create(api, "A")
    r = await api.post("/jobs", json={"type": "echo", "depends_on": [jid]}, headers=hdr("B"))
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "unknown_parent"


async def test_api_keys_are_stored_hashed(db):
    async for t in db.tenants.find():
        assert "key-tenant" not in str(t)
        assert len(t["key_hash"]) == 64
