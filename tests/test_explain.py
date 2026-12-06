"""Req 6.1: the claim query uses the claim_order index (no collection scan,
no in-memory sort), even with many non-ready jobs present."""

from __future__ import annotations

import json
import os
from datetime import timedelta

from app.db import db_now
from app.models import JobSpec
from app.services import build_job_doc


def _stages(plan: dict) -> list[str]:
    out = [plan.get("stage", "")]
    for key in ("inputStage", "queryPlan"):
        if key in plan:
            out += _stages(plan[key])
    for child in plan.get("inputStages", []):
        out += _stages(child)
    return out


async def test_claim_query_uses_index_not_collection_scan(db):
    now = await db_now(db)
    docs = []
    for i in range(20_000):
        st = ("pending", "succeeded", "dead", "running")[i % 4]
        run_at = now + timedelta(minutes=(i % 7) - 3)
        docs.append(build_job_doc(("A", "B", "C")[i % 3], JobSpec(type="echo", priority=i % 10), run_at, now, status=st))
    await db.jobs.insert_many(docs)

    cmd = {
        "explain": {
            "find": "jobs",
            "filter": {"tenant_id": "A", "status": "pending", "$expr": {"$lte": ["$run_at", "$$NOW"]}},
            "sort": {"priority": -1, "run_at": 1},
            "limit": 1,
        },
        "verbosity": "executionStats",
    }
    res = await db.command(cmd)
    plan = res["queryPlanner"]["winningPlan"]
    stages = _stages(plan)
    stats = res["executionStats"]
    assert "IXSCAN" in stages and "COLLSCAN" not in stages and "SORT" not in stages, stages
    assert _find_index(plan) == "claim_order"
    assert stats["totalDocsExamined"] <= 5 and stats["totalKeysExamined"] <= 50, stats

    if os.environ.get("EXPLAIN_OUT"):
        with open(os.environ["EXPLAIN_OUT"], "w") as f:  # noqa: ASYNC230 - test-only debug output
            json.dump(
                {
                    "winningPlan": plan,
                    "nReturned": stats["nReturned"],
                    "totalKeysExamined": stats["totalKeysExamined"],
                    "totalDocsExamined": stats["totalDocsExamined"],
                    "executionTimeMillis": stats["executionTimeMillis"],
                    "collectionSize": 20_000,
                },
                f,
                indent=2,
                default=str,
            )


def _find_index(plan: dict) -> str | None:
    if plan.get("stage") == "IXSCAN":
        return plan.get("indexName")
    for key in ("inputStage", "queryPlan"):
        if key in plan:
            got = _find_index(plan[key])
            if got:
                return got
    return None


async def test_find_children_uses_children_index(db):
    res = await db.command(
        {"explain": {"find": "jobs", "filter": {"parent_ids": "x", "status": "blocked"}}, "verbosity": "queryPlanner"}
    )
    assert _find_index(res["queryPlanner"]["winningPlan"]) == "children"


async def test_reaper_query_uses_partial_running_index(db):
    res = await db.command(
        {
            "explain": {"find": "jobs", "filter": {"status": "running", "$expr": {"$lt": ["$lease_until", "$$NOW"]}}},
            "verbosity": "queryPlanner",
        }
    )
    assert _find_index(res["queryPlanner"]["winningPlan"]) == "running_by_lease"
