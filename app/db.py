"""MongoDB client, indexes, and the single time source (the DB server clock).

Driver choice: PyMongo's native async API (AsyncMongoClient). Motor is now a
thin, deprecated wrapper over the same code; the native async client avoids a
thread pool and fits FastAPI's and the worker's asyncio loops directly.
"""

from __future__ import annotations

import asyncio
import logging
import random
from datetime import datetime
from typing import Any, TypeVar
from collections.abc import Awaitable, Callable

from pymongo import ASCENDING, DESCENDING, AsyncMongoClient, IndexModel
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import PyMongoError

from app.config import Settings

log = logging.getLogger(__name__)

T = TypeVar("T")
Db = AsyncDatabase[dict[str, Any]]


def make_client(settings: Settings) -> AsyncMongoClient[dict[str, Any]]:
    return AsyncMongoClient(
        settings.mongo_uri,
        tz_aware=True,
        serverSelectionTimeoutMS=5000,
        maxPoolSize=200,
        retryWrites=True,
    )


async def wait_for_db(client: AsyncMongoClient[Any], max_wait: float = 120.0) -> None:
    """Block until the DB answers a ping. Retries with capped backoff so a
    container that starts before MongoDB is ready does not crash."""
    delay = 0.5
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max_wait
    while True:
        try:
            await client.admin.command("ping")
            return
        except PyMongoError as exc:
            if loop.time() > deadline:
                raise
            log.warning("mongo not ready (%s); retrying in %.1fs", exc.__class__.__name__, delay)
            await asyncio.sleep(delay + random.random() * 0.2)
            delay = min(delay * 2, 5.0)


async def db_now(db: Db) -> datetime:
    """Current time according to the MongoDB server. Used wherever Python code
    needs 'now' (e.g. cron tick math). Lease logic goes further and uses $$NOW
    inside the update itself, so no round trip is needed there."""
    # Database.command() ignores the client's tz_aware setting unless the
    # codec options are passed explicitly; without this we got naive datetimes.
    res = await db.command("hello", codec_options=db.codec_options)
    now = res["localTime"]
    assert isinstance(now, datetime) and now.tzinfo is not None
    return now


async def in_transaction(
    client: AsyncMongoClient[Any], fn: Callable[[AsyncClientSession], Awaitable[T]]
) -> T:
    """Run fn inside a transaction; the driver retries on transient write
    conflicts (e.g. two parents completing at once touching the same child)."""
    async with client.start_session() as session:
        return await session.with_transaction(fn)


JOB_INDEXES = [
    # Claim: equality on tenant+status, then the exact sort order the claim uses
    # (priority desc, run_at asc). run_at <= $$NOW becomes an index bound.
    IndexModel(
        [("tenant_id", ASCENDING), ("status", ASCENDING), ("priority", DESCENDING), ("run_at", ASCENDING)],
        name="claim_order",
    ),
    # Expired-lease reaping: only running jobs are in this (small) index.
    IndexModel(
        [("lease_until", ASCENDING)],
        name="running_by_lease",
        partialFilterExpression={"status": "running"},
    ),
    # DAG: find children of a job (multikey on the parent list).
    IndexModel([("parent_ids", ASCENDING)], name="children", sparse=True),
    # Listing with cursor pagination (newest first), optional filters.
    IndexModel([("tenant_id", ASCENDING), ("_id", DESCENDING)], name="list_all"),
    IndexModel([("tenant_id", ASCENDING), ("status", ASCENDING), ("_id", DESCENDING)], name="list_status"),
    IndexModel([("tenant_id", ASCENDING), ("type", ASCENDING), ("_id", DESCENDING)], name="list_type"),
    # Idempotency-Key: one job per (tenant, key).
    IndexModel(
        [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
        name="idempotency",
        unique=True,
        partialFilterExpression={"idempotency_key": {"$type": "string"}},
    ),
    # Cron: at most one job per (schedule, tick).
    IndexModel(
        [("schedule_id", ASCENDING), ("scheduled_for", ASCENDING)],
        name="cron_tick",
        unique=True,
        partialFilterExpression={"schedule_id": {"$type": "objectId"}},
    ),
]


async def ensure_indexes(db: Db) -> None:
    await db.jobs.create_indexes(JOB_INDEXES)
    await db.tenants.create_indexes([IndexModel([("key_hash", ASCENDING)], name="key_hash", unique=True)])
    await db.schedules.create_indexes(
        [
            IndexModel([("enabled", ASCENDING), ("next_run_at", ASCENDING)], name="due"),
            IndexModel([("tenant_id", ASCENDING), ("_id", DESCENDING)], name="by_tenant"),
        ]
    )
    await db.workflows.create_indexes(
        [
            IndexModel(
                [("tenant_id", ASCENDING), ("idempotency_key", ASCENDING)],
                name="idempotency",
                unique=True,
                partialFilterExpression={"idempotency_key": {"$type": "string"}},
            )
        ]
    )
