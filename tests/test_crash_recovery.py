"""Req 4.4 / 5.1: real worker PROCESSES. One is SIGKILLed mid-job; another
finishes the job. SIGTERM drains gracefully."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
from pathlib import Path

import pytest

from tests.conftest import MONGO_DB, MONGO_URI, hdr, job, wait_for

ROOT = Path(__file__).resolve().parents[1]


def spawn_worker(worker_id: str, **env: str) -> subprocess.Popen[bytes]:
    e = {
        **os.environ,
        "MONGO_URI": MONGO_URI,
        "MONGO_DB": MONGO_DB,
        "WORKER_ID": worker_id,
        "LEASE_SECONDS": "1.5",
        "HEARTBEAT_SECONDS": "0.4",
        "BACKOFF_BASE_SECONDS": "0.05",
        "BACKOFF_CAP_SECONDS": "0.2",
        "POLL_MIN_SECONDS": "0.05",
        "POLL_MAX_SECONDS": "0.1",
        "SHUTDOWN_GRACE_SECONDS": "5",
        "LOG_LEVEL": "WARNING",
        **env,
    }
    return subprocess.Popen(
        [sys.executable, "-m", "app.worker"], cwd=ROOT, env=e, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )


@pytest.fixture
def procs():
    started: list[subprocess.Popen[bytes]] = []
    yield started
    for p in started:
        if p.poll() is None:
            p.kill()
        p.wait(timeout=10)


@pytest.mark.parametrize("round_no", range(3))
async def test_crash_recovery_killed_worker_job_finishes_on_another_worker(api, db, procs, round_no):
    r = await api.post("/jobs", json={"type": "sleep", "payload": {"seconds": 2}}, headers=hdr("A"))
    jid = r.json()["id"]
    workers = {f"crash-w{i}": spawn_worker(f"crash-w{i}") for i in range(2)}
    procs.extend(workers.values())

    running = await wait_for(lambda: _running(db, jid), timeout=20, msg="job running")
    victim = running["worker_id"]
    workers[victim].send_signal(signal.SIGKILL)  # no cleanup, no lease release
    workers[victim].wait(timeout=5)

    done = await wait_for(lambda: _status(db, jid, "succeeded"), timeout=30, msg="job finished elsewhere")
    assert done["worker_id"] != victim
    assert done["attempts"] == 2  # the killed run + the successful run
    assert done["fence"] == 2
    assert any(e["kind"] == "lease_expired" and e["worker_id"] == victim for e in done["errors"])


async def test_sigterm_worker_finishes_current_job_then_exits(api, db, procs):
    r = await api.post("/jobs", json={"type": "sleep", "payload": {"seconds": 1}}, headers=hdr("A"))
    jid = r.json()["id"]
    p = spawn_worker("term-w")
    procs.append(p)
    await wait_for(lambda: _running(db, jid), timeout=20, msg="job running")
    p.send_signal(signal.SIGTERM)
    # It should stop claiming but finish this job, then exit cleanly.
    await wait_for(lambda: _status(db, jid, "succeeded"), timeout=15, msg="job finished")
    assert p.wait(timeout=10) == 0
    assert (await job(db, jid))["attempts"] == 1


async def test_sigterm_worker_gives_lease_back_when_job_outlives_grace(api, db, procs):
    r = await api.post("/jobs", json={"type": "sleep", "payload": {"seconds": 60}}, headers=hdr("A"))
    jid = r.json()["id"]
    p = spawn_worker("term-release", SHUTDOWN_GRACE_SECONDS="0.5")
    procs.append(p)
    await wait_for(lambda: _running(db, jid), timeout=20, msg="job running")
    p.send_signal(signal.SIGTERM)
    assert p.wait(timeout=10) == 0
    doc = await job(db, jid)
    assert doc["status"] == "pending" and doc["errors"][-1]["kind"] == "released"
    assert doc["attempts"] == 0  # interrupted by us, so the attempt is handed back


async def _running(db, jid):
    d = await job(db, jid)
    return d if d["status"] == "running" else None


async def _status(db, jid, status):
    d = await job(db, jid)
    return d if d["status"] == status else None
