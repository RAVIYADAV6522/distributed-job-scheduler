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
            vclock <- max(vclock, start_seen)   (start tag from the pick snapshot)
        Each claim costs one unit of work, so a weight-w tenant's vtime grows
        by 1/w per job -> over time tenants are served in ratio of weights.
No banked credit: an idle tenant's vtime is clamped up to vclock when it
        returns, so it re-enters level with active tenants instead of far behind.
"""

from __future__ import annotations

from typing import Any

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


async def charge(
    db: Db, tenant_id: str, weight: float, vclock_seen: float, start_seen: float, cost: float = 1.0
) -> None:
    """Advance the tenant's virtual time by cost/weight with one atomic
    pipeline update, so concurrent charges by different workers never lose an
    increment.

    vclock is advanced to `start_seen` -- the tag this worker saw for the
    tenant in its *snapshot* when it picked it, which was the smallest tag of
    all tenants at that moment. Using the snapshot (not the atomically read
    value) matters under concurrency: if 3 workers pick the same tenant at
    once, their atomic 'before' values are t, t+1/w, t+2/w; pushing vclock to
    t+2/w would overshoot tenants that are still backlogged at t and the
    no-banked-credit clamp would then wrongly push them forward. With the
    snapshot value vclock never passes any backlogged tenant."""
    await db.tenants.update_one(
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
    )
    await db.scheduler_state.update_one({"_id": FAIR_STATE_ID}, {"$max": {"vclock": start_seen}}, upsert=True)
