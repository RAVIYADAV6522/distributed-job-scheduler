"""Req 5.5 / 6.2: workflows, cycle detection, exactly-once unblock, cascade."""

from __future__ import annotations

import asyncio

import pytest

from app import queue
from app.dag import find_cycle, topo_order
from tests.conftest import claim, hdr, job, run_one, wait_for


# ---------------------------------------------------------------- pure graph


def test_find_cycle_reports_loop_path():
    cyc = find_cycle({"a": ["c"], "b": ["a"], "c": ["b"]})
    assert cyc is not None and cyc[0] == cyc[-1] and set(cyc) == {"a", "b", "c"} and len(cyc) == 4


def test_find_cycle_self_dependency():
    assert find_cycle({"x": ["x"]}) == ["x", "x"]


def test_find_cycle_none_for_dag_and_topo_order_parents_first():
    g = {"a": [], "b": ["a"], "c": ["a"], "d": ["b", "c"]}
    assert find_cycle(g) is None
    order = topo_order(g)
    assert order.index("a") < order.index("b") < order.index("d") and order.index("c") < order.index("d")


def test_find_cycle_deep_chain_is_iterative():
    n = 5000
    g = {str(i): [str(i - 1)] if i else [] for i in range(n)}
    assert find_cycle(g) is None
    g["0"] = [str(n - 1)]
    assert len(find_cycle(g)) == n + 1


# ---------------------------------------------------------------- workflows API


def wf(*jobs):
    return {"jobs": [{"type": "echo", **j} for j in jobs]}


async def test_workflow_with_loop_rejected_422_with_path(api, db):
    r = await api.post(
        "/workflows",
        json=wf({"key": "a", "depends_on": ["c"]}, {"key": "b", "depends_on": ["a"]}, {"key": "c", "depends_on": ["b"]}),
        headers=hdr("A"),
    )
    assert r.status_code == 422
    err = r.json()["error"]
    assert err["code"] == "dependency_cycle"
    assert " -> " in err["message"] and len(err["details"]["cycle"]) == 4
    assert await db.jobs.count_documents({}) == 0


async def test_workflow_self_dependency_rejected_422(api):
    r = await api.post("/workflows", json=wf({"key": "x", "depends_on": ["x"]}), headers=hdr("A"))
    assert r.status_code == 422 and "x -> x" in r.json()["error"]["message"]


async def test_workflow_unknown_key_rejected(api):
    r = await api.post("/workflows", json=wf({"key": "a", "depends_on": ["ghost"]}), headers=hdr("A"))
    assert r.status_code == 422 and r.json()["error"]["code"] == "unknown_reference"


async def test_workflow_other_tenants_job_rejected_and_nothing_created(api, db):
    other = (await api.post("/jobs", json={"type": "echo"}, headers=hdr("B"))).json()["id"]
    r = await api.post(
        "/workflows", json=wf({"key": "a"}, {"key": "b", "depends_on": ["a", other]}), headers=hdr("A")
    )
    assert r.status_code == 422
    assert await db.jobs.count_documents({"tenant_id": "A"}) == 0  # all-or-nothing
    assert await db.workflows.count_documents({}) == 0


async def test_workflow_limit_500_jobs(api):
    r = await api.post("/workflows", json=wf(*({"key": f"k{i}"} for i in range(501))), headers=hdr("A"))
    assert r.status_code == 422


async def test_workflow_runs_in_dependency_order(api, db, settings):
    r = await api.post(
        "/workflows",
        json=wf({"key": "a"}, {"key": "b", "depends_on": ["a"]}, {"key": "c", "depends_on": ["a"]}, {"key": "d", "depends_on": ["b", "c"]}),
        headers=hdr("A"),
    )
    assert r.status_code == 201
    ids = r.json()["jobs"]
    statuses = {k: (await job(db, v))["status"] for k, v in ids.items()}
    assert statuses == {"a": "pending", "b": "blocked", "c": "blocked", "d": "blocked"}
    while await run_one(db, settings) is not None:
        pass
    docs = {k: await job(db, v) for k, v in ids.items()}
    assert all(d["status"] == "succeeded" for d in docs.values())
    assert docs["a"]["finished_at"] <= docs["b"]["started_at"]
    assert max(docs["b"]["finished_at"], docs["c"]["finished_at"]) <= docs["d"]["started_at"]
    assert docs["d"]["unblock_count"] == 1


async def test_workflow_idempotency_key(api, db):
    h = hdr("A", **{"Idempotency-Key": "wf-1"})
    r1 = await api.post("/workflows", json=wf({"key": "a"}), headers=h)
    r2 = await api.post("/workflows", json=wf({"key": "a"}), headers=h)
    assert r1.status_code == 201 and r2.status_code == 200
    assert r1.json() == r2.json()
    assert await db.jobs.count_documents({}) == 1


# ---------------------------------------------------------------- concurrency


@pytest.mark.parametrize("round_no", range(20))
async def test_parents_finishing_together_unblock_child_exactly_once(api, db, settings, round_no):
    r = await api.post(
        "/workflows",
        json=wf({"key": "p1"}, {"key": "p2"}, {"key": "p3"}, {"key": "child", "depends_on": ["p1", "p2", "p3"]}),
        headers=hdr("A"),
    )
    ids = r.json()["jobs"]
    leases = [await claim(db, settings, f"w{i}") for i in range(3)]
    assert sorted(str(lease.job_id) for lease in leases) == sorted([ids["p1"], ids["p2"], ids["p3"]])

    # Never early: after 2 of 3 parents the child is still blocked.
    await queue.complete(db, leases[0], "ok")
    assert (await job(db, ids["child"]))["status"] == "blocked"

    # The last two parents finish at the same instant on different "workers".
    await asyncio.gather(queue.complete(db, leases[1], "ok"), queue.complete(db, leases[2], "ok"))
    child = await job(db, ids["child"])
    assert child["status"] == "pending"
    assert child["unblock_count"] == 1
    assert child["pending_parents"] == 0
    assert len(child["resolved_parents"]) == 3


@pytest.mark.parametrize("round_no", range(10))
async def test_child_created_while_parent_finishes_is_never_left_blocked(api, db, settings, round_no):
    """Race between POST /jobs (child of P) and P completing."""
    p = (await api.post("/jobs", json={"type": "echo"}, headers=hdr("A"))).json()["id"]
    lease = await claim(db, settings)
    resp, _ = await asyncio.gather(
        api.post("/jobs", json={"type": "echo", "depends_on": [p]}, headers=hdr("A")),
        queue.complete(db, lease, "ok"),
    )
    child = await job(db, resp.json()["id"])
    assert child["status"] == "pending", child


# ---------------------------------------------------------------- cascade


async def _wf(api, *jobs):
    r = await api.post("/workflows", json=wf(*jobs), headers=hdr("A"))
    assert r.status_code == 201, r.text
    return r.json()["jobs"]


async def _kill(db, settings, jid):
    """Drive a parent to dead: claim it and fail permanently."""
    lease = await wait_for(lambda: claim(db, settings), msg="claim parent")
    assert str(lease.job_id) == jid
    await queue.fail(db, settings, lease, "w", "boom", permanent=True)


async def test_cascade_cancel_cancels_child_and_descendants_and_records_cause(api, db, settings):
    ids = await _wf(
        api, {"key": "p", "type": "fail"}, {"key": "c", "depends_on": ["p"]}, {"key": "g", "depends_on": ["c"]}
    )
    await _kill(db, settings, ids["p"])
    c, g = await job(db, ids["c"]), await job(db, ids["g"])
    assert c["status"] == g["status"] == "canceled"
    assert str(c["canceled_by"]) == ids["p"] and str(g["canceled_by"]) == ids["c"]
    assert c["cancel_reason"] == "parent_failed"


async def test_cascade_diamond_job_with_two_parents_handled_once(api, db, settings):
    ids = await _wf(
        api,
        {"key": "a", "type": "fail"},
        {"key": "b", "depends_on": ["a"]},
        {"key": "c", "depends_on": ["a"]},
        {"key": "d", "depends_on": ["b", "c"]},
    )
    await _kill(db, settings, ids["a"])
    docs = {k: await job(db, v) for k, v in ids.items()}
    assert [docs[k]["status"] for k in "bcd"] == ["canceled"] * 3
    assert str(docs["d"]["canceled_by"]) in (ids["b"], ids["c"])  # canceled by exactly one parent
    assert "unblock_count" not in docs["d"]  # never unblocked along the way


async def test_cascade_two_parents_one_fails_child_canceled_once(api, db, settings):
    ids = await _wf(api, {"key": "ok"}, {"key": "bad", "type": "fail"}, {"key": "c", "depends_on": ["ok", "bad"]})
    for _ in range(2):
        lease = await claim(db, settings)
        if str(lease.job_id) == ids["ok"]:
            await queue.complete(db, lease, 1)
        else:
            await queue.fail(db, settings, lease, "w", "boom", permanent=True)
    c = await job(db, ids["c"])
    assert c["status"] == "canceled" and str(c["canceled_by"]) == ids["bad"]


async def test_cascade_hold_child_stays_blocked_then_continues_after_parent_replay(api, db, settings):
    ids = await _wf(
        api, {"key": "p", "type": "echo"}, {"key": "c", "depends_on": ["p"], "on_parent_failure": "hold"}
    )
    await _kill(db, settings, ids["p"])
    assert (await job(db, ids["c"]))["status"] == "blocked"
    assert (await api.post(f"/dlq/{ids['p']}/replay", headers=hdr("A"))).status_code == 200
    assert await wait_for(lambda: run_one(db, settings), msg="replayed parent") == "succeeded"
    assert (await job(db, ids["c"]))["status"] == "pending"


async def test_cascade_continue_child_runs_anyway(api, db, settings):
    ids = await _wf(
        api, {"key": "p", "type": "fail"}, {"key": "c", "depends_on": ["p"], "on_parent_failure": "continue"}
    )
    await _kill(db, settings, ids["p"])
    assert (await job(db, ids["c"]))["status"] == "pending"
    assert await run_one(db, settings) == "succeeded"


async def test_continue_child_not_double_counted_when_failed_parent_is_replayed(api, db, settings):
    ids = await _wf(
        api,
        {"key": "p", "type": "echo"},
        {"key": "q", "type": "echo", "delay_seconds": 3600},
        {"key": "c", "depends_on": ["p", "q"], "on_parent_failure": "continue"},
    )
    await _kill(db, settings, ids["p"])  # p resolved for c via continue
    await api.post(f"/dlq/{ids['p']}/replay", headers=hdr("A"))
    await wait_for(lambda: run_one(db, settings), msg="p again")  # p succeeds now
    c = await job(db, ids["c"])
    assert c["status"] == "blocked" and c["pending_parents"] == 1  # still waiting for q


async def test_new_job_with_already_dead_parent_follows_policy(api, db, settings):
    p = (await api.post("/jobs", json={"type": "echo"}, headers=hdr("A"))).json()["id"]
    await _kill(db, settings, p)
    def mk(pol):
        return api.post("/jobs", json={"type": "echo", "depends_on": [p], "on_parent_failure": pol}, headers=hdr("A"))
    assert (await mk("cancel")).json()["status"] == "canceled"
    assert (await mk("hold")).json()["status"] == "blocked"
    assert (await mk("continue")).json()["status"] == "pending"


@pytest.mark.parametrize("policy,expected", [("cancel", "canceled"), ("continue", "pending"), ("hold", "blocked")])
async def test_workflow_child_of_job_created_canceled_is_resolved(api, db, settings, policy, expected):
    """A workflow job that starts out canceled (its external parent is
    already dead) must propagate to in-workflow children at creation."""
    dead = (await api.post("/jobs", json={"type": "echo"}, headers=hdr("A"))).json()["id"]
    await _kill(db, settings, dead)
    ids = await _wf(
        api,
        {"key": "a", "depends_on": [dead]},  # created canceled (default policy cancel)
        {"key": "b", "depends_on": ["a"], "on_parent_failure": policy},
    )
    a, b = await job(db, ids["a"]), await job(db, ids["b"])
    assert a["status"] == "canceled"
    assert b["status"] == expected, b
    if policy == "cancel":
        assert str(b["canceled_by"]) == ids["a"]


async def test_workflow_idempotency_key_reused_with_different_body_is_rejected(api):
    h = hdr("A", **{"Idempotency-Key": "wf-x"})
    assert (await api.post("/workflows", json=wf({"key": "a"}), headers=h)).status_code == 201
    r = await api.post("/workflows", json=wf({"key": "b"}), headers=h)
    assert r.status_code == 422 and r.json()["error"]["code"] == "idempotency_key_reused"
