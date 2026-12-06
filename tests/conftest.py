"""Test fixtures. Everything runs against a REAL MongoDB replica set (the one
from docker compose); nothing is mocked. Each test starts from empty
collections in a dedicated database (MONGO_DB, default jobsched_test)."""

from __future__ import annotations

import asyncio
import os
from typing import Any
from collections.abc import AsyncIterator, Awaitable, Callable

import httpx
import pytest
from pymongo import AsyncMongoClient

from app.api.main import create_app
from app.config import Settings
from app.db import Db, db_now, ensure_indexes, make_client
from app.models import JobSpec
from app.queue import Lease, claim_next, reap_expired
from app.seed import seed_tenants
from app.services import build_job_doc
from app.worker import Worker

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017/?directConnection=true")
# Unique database per test run so two runs never wipe each other's data.
MONGO_DB = f'{os.environ.get("MONGO_DB", "jobsched_test")}_{os.getpid()}'


KEYS = {"A": "key-tenant-a", "B": "key-tenant-b", "C": "key-tenant-c"}
WEIGHTS = {"A": 1.0, "B": 1.0, "C": 3.0}


def make_settings(**overrides: Any) -> Settings:
    base: dict[str, Any] = dict(
        mongo_uri=MONGO_URI,
        mongo_db=MONGO_DB,
        lease_seconds=1.0,
        heartbeat_seconds=0.3,
        backoff_base_seconds=0.05,
        backoff_cap_seconds=0.4,
        backoff_jitter_min=0.5,
        poll_min_seconds=0.02,
        poll_max_seconds=0.05,
        shutdown_grace_seconds=1.0,
        cron_interval_seconds=0.2,
    )
    base.update(overrides)
    return Settings(**base)


@pytest.fixture(scope="session", autouse=True)
def _drop_test_database():
    yield
    from pymongo import MongoClient

    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000) as c:
        c.drop_database(MONGO_DB)


@pytest.fixture
def settings() -> Settings:
    return make_settings()


@pytest.fixture
async def client(settings: Settings) -> AsyncIterator[AsyncMongoClient[Any]]:
    c = make_client(settings)
    yield c
    await c.close()


@pytest.fixture
async def db(client: AsyncMongoClient[Any], settings: Settings) -> Db:
    database = client[settings.mongo_db]
    await ensure_indexes(database)
    for name in ("jobs", "tenants", "schedules", "workflows", "scheduler_state"):
        await database[name].delete_many({})
    await seed_tenants(database, [(t, WEIGHTS[t], KEYS[t]) for t in ("A", "B", "C")])
    return database


@pytest.fixture
async def api(db: Db, settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
    app = create_app(settings, db)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as c:
        yield c


def hdr(tenant: str, **extra: str) -> dict[str, str]:
    return {"X-API-Key": KEYS[tenant], **extra}


async def wait_for(
    cond: Callable[[], Awaitable[Any]], timeout: float = 10.0, interval: float = 0.05, msg: str = "condition"
) -> Any:
    """Poll an async condition until it returns a truthy value (no fixed sleeps)."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        value = await cond()
        if value:
            return value
        if loop.time() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {msg}")
        await asyncio.sleep(interval)


async def insert_jobs(db: Db, tenant: str, n: int, **spec: Any) -> list[Any]:
    """Bulk-insert ready jobs directly (fast setup for queue-level tests)."""
    now = await db_now(db)
    s = JobSpec(**{"type": "echo", **spec})
    docs = [build_job_doc(tenant, s, run_at=now, now=now) for _ in range(n)]
    if docs:
        await db.jobs.insert_many(docs)
    return [d["_id"] for d in docs]


async def claim(db: Db, settings: Settings, worker_id: str = "w-test") -> Lease | None:
    await reap_expired(db, settings)
    return await claim_next(db, settings, worker_id)


async def run_one(db: Db, settings: Settings, worker_id: str = "w-test") -> str | None:
    """One full worker iteration: reap, claim, execute. Returns the outcome."""
    lease = await claim(db, settings, worker_id)
    if lease is None:
        return None
    return await Worker(db, settings, worker_id=worker_id, run_cron=False).execute(lease)


async def job(db: Db, job_id: Any) -> dict[str, Any]:
    from bson import ObjectId

    doc = await db.jobs.find_one({"_id": ObjectId(str(job_id))})
    assert doc is not None
    return doc
