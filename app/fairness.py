"""Weighted fair scheduling across tenants: Start-time Fair Queueing (SFQ).

State (all in MongoDB, shared by every worker):
  tenants.vtime            per-tenant virtual time = start tag of its next job
  scheduler_state['fair'].vclock   system virtual time = start tag of the most
                                   recently served job (monotonic)

Pick:   among tenants, order by effective start = max(vtime, vclock); the
        smallest goes first (ties: higher weight, then id). Try to claim a job
        from that tenant; if it has nothing ready, try the next one.
Charge: after a successful claim, atomically
            vtime  <- max(vtime, vclock_seen) + 1/weight
            vclock <- max(vclock, start)
        Each claim costs one unit of work, so a weight-w tenant's vtime grows
        by 1/w per job -> over time tenants are served in ratio of weights.
No banked credit: an idle tenant's vtime is clamped up to vclock when it
        returns, so it re-enters level with active tenants instead of far behind.
"""

from __future__ import annotations

from typing import Any

from pymongo import ReturnDocument

from app.db import Db

FAIR_STATE_ID = "fair"


async def tenant_order(db: Db) -> tuple[list[dict[str, Any]], float]:
    state = await db.scheduler_state.find_one({"_id": FAIR_STATE_ID})
    vclock = float(state["vclock"]) if state else 0.0
    tenants = await db.tenants.find({}, {"weight": 1, "vtime": 1}).to_list(None)

    def key(t: dict[str, Any]) -> tuple[float, float, str]:
        return (max(float(t.get("vtime", 0.0)), vclock), -float(t["weight"]), str(t["_id"]))

    tenants.sort(key=key)
    return tenants, vclock


async def charge(db: Db, tenant_id: str, weight: float, vclock_seen: float, cost: float = 1.0) -> float:
    """Advance the tenant's virtual time by cost/weight. One atomic
    find_one_and_update with a pipeline, so concurrent charges by different
    workers never lose an increment. Returns the start tag used."""
    before = await db.tenants.find_one_and_update(
        {"_id": tenant_id},
        [
            {
                "$set": {
                    "vtime": {
                        "$add": [
                            {"$max": [{"$ifNull": ["$vtime", 0.0]}, vclock_seen]},
                            {"$divide": [cost, "$weight"]},
                        ]
                    }
                }
            }
        ],
        projection={"vtime": 1},
        return_document=ReturnDocument.BEFORE,
    )
    start = max(float((before or {}).get("vtime", 0.0)), vclock_seen)
    await db.scheduler_state.update_one({"_id": FAIR_STATE_ID}, {"$max": {"vclock": start}}, upsert=True)
    return start
