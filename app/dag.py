"""Dependency graph logic.

Pure part:   find_cycle / topo_order on an in-memory graph (POST /workflows).
DB part:     what happens to children when a parent succeeds or fails.

Storage: every child stores `parent_ids` (multikey index `children`), a counter
`pending_parents` (parents not yet resolved) and `resolved_parents` (which
parents have already been counted). A parent is "resolved" for a child when it
succeeds, or when it fails and the child's policy is `continue`.

The decrement filter includes `resolved_parents: {$ne: parent}` so the same
parent can never be counted twice (e.g. a parent that failed -> child used
`continue` -> parent replayed -> parent succeeded). Unblocking is a separate
conditional update `status: blocked, pending_parents: 0 -> pending`, which can
match each child only once because it changes the status it filters on.
All of this runs inside the same transaction as the parent's own status change.
"""

from __future__ import annotations

from collections import deque
from typing import Any

from bson import ObjectId
from pymongo.asynchronous.client_session import AsyncClientSession

from app.db import Db

WHITE, GREY, BLACK = 0, 1, 2


def find_cycle(graph: dict[str, list[str]]) -> list[str] | None:
    """Iterative DFS with three colours. `graph[node]` lists the node's parents
    (edges child -> parent; a cycle in that direction is a cycle in the DAG).
    Returns one loop as a path that starts and ends with the same node, e.g.
    ['a', 'b', 'c', 'a'], or None if the graph is acyclic. O(V + E)."""
    color = {n: WHITE for n in graph}
    for root in graph:
        if color[root] != WHITE:
            continue
        stack: list[tuple[str, int]] = [(root, 0)]
        path: list[str] = [root]
        color[root] = GREY
        while stack:
            node, idx = stack[-1]
            edges = graph.get(node, [])
            if idx < len(edges):
                stack[-1] = (node, idx + 1)
                nxt = edges[idx]
                if nxt not in color:  # external reference, not part of this graph
                    continue
                if color[nxt] == GREY:
                    start = path.index(nxt)
                    return path[start:] + [nxt]
                if color[nxt] == WHITE:
                    color[nxt] = GREY
                    stack.append((nxt, 0))
                    path.append(nxt)
            else:
                color[node] = BLACK
                stack.pop()
                path.pop()
    return None


def topo_order(graph: dict[str, list[str]]) -> list[str]:
    """Kahn's algorithm, parents before children. Caller must have checked
    for cycles first. O(V + E)."""
    indeg = {n: 0 for n in graph}
    children: dict[str, list[str]] = {n: [] for n in graph}
    for node, parents in graph.items():
        for p in parents:
            if p in graph:
                indeg[node] += 1
                children[p].append(node)
    queue = deque(n for n, d in indeg.items() if d == 0)
    out: list[str] = []
    while queue:
        n = queue.popleft()
        out.append(n)
        for c in children[n]:
            indeg[c] -= 1
            if indeg[c] == 0:
                queue.append(c)
    return out


async def _resolve_parent_for_children(
    db: Db, parent_id: ObjectId, session: AsyncClientSession, child_filter: dict[str, Any] | None = None
) -> None:
    flt: dict[str, Any] = {
        "parent_ids": parent_id,
        "status": "blocked",
        "resolved_parents": {"$ne": parent_id},
    }
    if child_filter:
        flt.update(child_filter)
    await db.jobs.update_many(
        flt,
        {
            "$inc": {"pending_parents": -1},
            "$addToSet": {"resolved_parents": parent_id},
            "$currentDate": {"updated_at": True},
        },
        session=session,
    )
    unblock: dict[str, Any] = {"parent_ids": parent_id, "status": "blocked", "pending_parents": {"$lte": 0}}
    if child_filter:
        unblock.update(child_filter)
    await db.jobs.update_many(
        unblock,
        # unblock_count is an audit counter: tests assert it is exactly 1.
        {"$set": {"status": "pending"}, "$inc": {"unblock_count": 1}, "$currentDate": {"updated_at": True}},
        session=session,
    )


async def on_parent_succeeded(db: Db, parent_id: ObjectId, session: AsyncClientSession) -> None:
    await _resolve_parent_for_children(db, parent_id, session)


async def on_parent_failed(db: Db, root_id: ObjectId, session: AsyncClientSession) -> list[ObjectId]:
    """Called when a job ends as dead or canceled. Walks descendants breadth
    first. Each child applies its own on_parent_failure policy:
      cancel   -> child becomes canceled (records the parent), and its own
                  children are processed in turn
      hold     -> child stays blocked (resumes if the parent is replayed and succeeds)
      continue -> parent counts as resolved for this child
    A job is changed at most once: the cancel update filters on status=blocked,
    and `visited` stops re-enqueueing in diamond shapes. The walk ends because
    the graph is acyclic and every enqueue requires a successful state change.
    Returns the ids of jobs canceled by the cascade."""
    canceled: list[ObjectId] = []
    visited: set[ObjectId] = {root_id}
    queue: deque[ObjectId] = deque([root_id])
    while queue:
        pid = queue.popleft()
        # Continue-policy children: treat the parent as resolved.
        await _resolve_parent_for_children(db, pid, session, {"on_parent_failure": "continue"})
        cursor = db.jobs.find(
            {"parent_ids": pid, "status": "blocked", "on_parent_failure": "cancel"},
            {"_id": 1},
            session=session,
        )
        async for child in cursor:
            cid = child["_id"]
            if cid in visited:
                continue
            res = await db.jobs.update_one(
                {"_id": cid, "status": "blocked"},
                {
                    "$set": {
                        "status": "canceled",
                        "canceled_by": pid,
                        "cancel_reason": "parent_failed",
                    },
                    "$currentDate": {"updated_at": True, "finished_at": True},
                },
                session=session,
            )
            if res.modified_count:
                visited.add(cid)
                canceled.append(cid)
                queue.append(cid)
    return canceled
