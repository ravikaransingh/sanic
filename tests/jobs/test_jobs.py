"""End-to-end tests for the sanic.jobs package."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
import time

import pytest

from sanic.jobs import KeySchema, Worker, WorkerConfig, collect_status
from sanic.jobs.telemetry import collect_status as collect_status_explicit
from tests.jobs import jobs_module as jm


pytestmark = pytest.mark.asyncio


async def _drive_worker_until(
    worker: Worker, predicate, *, timeout: float
) -> None:
    """Run the worker concurrently and stop it as soon as ``predicate``
    returns a truthy value (or ``timeout`` elapses)."""
    task = asyncio.create_task(worker.run())
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if predicate():
                break
            await asyncio.sleep(0.05)
        worker.request_shutdown()
        await asyncio.wait_for(task, timeout=timeout + 5)
    finally:
        if not task.done():
            worker.request_shutdown()
            try:
                await asyncio.wait_for(task, timeout=5)
            except asyncio.TimeoutError:  # pragma: no cover
                task.cancel()


# ---------------------------------------------------------------------
# Acceptance Criterion 1 — concurrency bounds are strictly enforced.
# ---------------------------------------------------------------------
async def test_concurrency_bounds_enforced(redis_client, redis_server):
    """With concurrency=2, 10 jobs each sleeping ``D`` seconds must take
    at least ``5*D`` wall-clock seconds. This is the exact invariant
    behind the spec's "5s × 10 jobs @ concurrency=2 → ≥25s" requirement;
    we use a smaller D so CI stays fast, but the math is identical."""
    duration = 0.3
    jobs_total = 10
    concurrency = 2
    expected_floor = (jobs_total / concurrency) * duration

    jm.EXECUTION_TIMESTAMPS.clear()
    for _ in range(jobs_total):
        await jm.SleepJob.perform_later(redis_client, duration)

    worker = Worker(
        WorkerConfig(
            redis_url=redis_server,
            concurrency=concurrency,
            queues=["default"],
            heartbeat_interval=1.0,
            shutdown_timeout=10.0,
            poll_timeout=0.2,
        )
    )
    start = time.monotonic()
    await _drive_worker_until(
        worker,
        lambda: len(jm.EXECUTION_TIMESTAMPS) >= jobs_total,
        timeout=expected_floor + 5,
    )
    elapsed = time.monotonic() - start

    assert len(jm.EXECUTION_TIMESTAMPS) == jobs_total
    # Allow a tiny tolerance below the theoretical floor to absorb event
    # loop scheduling jitter — but require the throttle to be enforced
    # meaningfully (>= 90% of the theoretical minimum).
    assert elapsed >= expected_floor * 0.9, (
        f"expected >= {expected_floor:.2f}s, got {elapsed:.2f}s"
    )

    # And no more than ``concurrency`` jobs ever ran concurrently — the
    # stronger structural check.
    events: list[tuple[float, int]] = []
    for s, e in jm.EXECUTION_TIMESTAMPS:
        events.append((s, +1))
        events.append((e, -1))
    events.sort()
    peak = running = 0
    for _, delta in events:
        running += delta
        peak = max(peak, running)
    assert peak <= concurrency, f"peak in-flight {peak} exceeded {concurrency}"


# ---------------------------------------------------------------------
# Acceptance Criterion 2 — telemetry JSON contract.
# ---------------------------------------------------------------------
async def test_status_json_contract(redis_client, redis_server):
    # Pre-seed jobs so a queue depth shows up even before the worker
    # touches them.
    for _ in range(3):
        await jm.EchoJob.perform_later(redis_client, "x", queue="heavy")
    for _ in range(2):
        await jm.EchoJob.perform_later(redis_client, "y", queue="default")

    worker = Worker(
        WorkerConfig(
            redis_url=redis_server,
            concurrency=1,
            queues=["default", "heavy"],
            heartbeat_interval=0.2,
            shutdown_timeout=5.0,
            poll_timeout=0.2,
        )
    )

    async def _runner():
        await worker.run()

    runner_task = asyncio.create_task(_runner())
    try:
        # Wait for the worker to register and write its first heartbeat.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            members = await redis_client.smembers("sanic_jobs:workers")
            if members:
                break
            await asyncio.sleep(0.05)
        else:  # pragma: no cover
            pytest.fail("worker never registered")

        status = await collect_status(redis_client)

        # ---- top-level keys ----
        assert set(status.keys()) == {"workers", "queues", "stats"}

        # ---- workers block ----
        assert worker.worker_id in status["workers"]
        wmeta = status["workers"][worker.worker_id]
        assert wmeta["status"] in {"active", "stopping"}
        assert wmeta["concurrency_limit"] == 1
        assert isinstance(wmeta["active_threads"], int)
        assert wmeta["active_threads"] >= 0
        assert wmeta["queues"] == ["default", "heavy"]
        assert isinstance(wmeta["heartbeat_at"], float)

        # ---- queues block ----
        for q in ("default", "heavy"):
            assert q in status["queues"]
            assert "enqueued_jobs" in status["queues"][q]
            assert isinstance(status["queues"][q]["enqueued_jobs"], int)

        # ---- stats block ----
        assert set(status["stats"]) == {"processed_total", "failed_total"}
        assert isinstance(status["stats"]["processed_total"], int)
        assert isinstance(status["stats"]["failed_total"], int)

        # And the whole document must round-trip through JSON cleanly
        # (the "extendible API" requirement).
        round_tripped = json.loads(json.dumps(status))
        assert round_tripped == status
    finally:
        worker.request_shutdown()
        await asyncio.wait_for(runner_task, timeout=10)


# ---------------------------------------------------------------------
# Acceptance Criterion 3 — failures are isolated and counted.
# ---------------------------------------------------------------------
async def test_failure_isolation_and_counter(redis_client, redis_server):
    # Mix failing and succeeding jobs; the consumer must survive every
    # failure, increment failed_total once per failure, and still
    # process every good job.
    for _ in range(5):
        await jm.FailingJob.perform_later(redis_client)
    for _ in range(3):
        await jm.EchoJob.perform_later(redis_client, "ok")

    jm.EXECUTED_ARGS.clear()
    worker = Worker(
        WorkerConfig(
            redis_url=redis_server,
            concurrency=3,
            queues=["default"],
            heartbeat_interval=1.0,
            shutdown_timeout=5.0,
            poll_timeout=0.2,
        )
    )
    await _drive_worker_until(
        worker,
        lambda: len(jm.EXECUTED_ARGS) >= 3,
        timeout=10,
    )

    status = await collect_status(redis_client)
    assert status["stats"]["failed_total"] == 5
    assert status["stats"]["processed_total"] == 3

    # The consumer's processing list must be empty — every slot was
    # cleared, including the failing ones.
    schema = KeySchema()
    leftover = await redis_client.llen(schema.processing(worker.worker_id))
    assert leftover == 0


# ---------------------------------------------------------------------
# System Integrity — connection-pool cleanup under load.
# ---------------------------------------------------------------------
async def test_pool_cleanup_under_load(redis_client, redis_server):
    import redis.asyncio as redis_async

    job_count = 50
    jm.EXECUTED_ARGS.clear()
    for _ in range(job_count):
        await jm.ChurnJob.perform_later(redis_client)

    worker = Worker(
        WorkerConfig(
            redis_url=redis_server,
            concurrency=8,
            queues=["default"],
            heartbeat_interval=0.5,
            shutdown_timeout=5.0,
            poll_timeout=0.2,
        )
    )
    await _drive_worker_until(
        worker,
        lambda: len(jm.EXECUTED_ARGS) >= job_count,
        timeout=15,
    )
    # The worker owns its client; after run() returns it must have
    # released the connection back. We can verify by issuing a fresh
    # connection from a new client and checking the worker key is gone.
    fresh = redis_async.from_url(redis_server, decode_responses=True)
    try:
        assert await fresh.exists(KeySchema().worker(worker.worker_id)) == 0
        assert (
            await fresh.sismember(KeySchema().workers_set, worker.worker_id)
            == 0
        )
    finally:
        try:
            await fresh.aclose()
        except AttributeError:  # pragma: no cover
            await fresh.close()

    # No payload should be stuck in the processing list either —
    # everything succeeded.
    assert (
        await redis_client.llen(KeySchema().processing(worker.worker_id)) == 0
    )
    assert (await collect_status(redis_client))["stats"][
        "processed_total"
    ] == job_count


# ---------------------------------------------------------------------
# Graceful shutdown — in-flight jobs drain on signal.
# ---------------------------------------------------------------------
async def test_graceful_shutdown_drains_in_flight(redis_client, redis_server):
    jm.EXECUTION_TIMESTAMPS.clear()
    # Three jobs, one slot — first one runs immediately, two stay
    # queued. We trigger shutdown after the first one starts; it must
    # be allowed to finish (drain), and the two queued ones must remain
    # in Redis for another worker to pick up later.
    duration = 0.5
    for _ in range(3):
        await jm.SleepJob.perform_later(redis_client, duration)

    worker = Worker(
        WorkerConfig(
            redis_url=redis_server,
            concurrency=1,
            queues=["default"],
            heartbeat_interval=0.5,
            shutdown_timeout=5.0,
            poll_timeout=0.1,
        )
    )
    runner = asyncio.create_task(worker.run())
    try:
        # Wait until exactly one job has started.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if jm.EXECUTION_TIMESTAMPS or worker._active >= 1:
                break
            await asyncio.sleep(0.02)
        worker.request_shutdown()
        await asyncio.wait_for(runner, timeout=10)
    finally:
        if not runner.done():
            runner.cancel()

    # The first job got to finish.
    assert len(jm.EXECUTION_TIMESTAMPS) == 1
    # And the remaining two are still queued — no loss.
    schema = KeySchema()
    queued_after = await redis_client.llen(schema.queue("default"))
    in_flight_after = await redis_client.llen(
        schema.processing(worker.worker_id)
    )
    assert queued_after + in_flight_after == 2


# ---------------------------------------------------------------------
# CLI surface — `python -m sanic.jobs status` emits valid JSON.
# ---------------------------------------------------------------------
async def test_status_cli_outputs_valid_json(redis_client, redis_server):
    await jm.EchoJob.perform_later(redis_client, "cli")

    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-m",
        "sanic.jobs",
        "status",
        "--redis-url",
        redis_server,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    assert proc.returncode == 0, stderr.decode()
    doc = json.loads(stdout.decode())
    assert set(doc.keys()) == {"workers", "queues", "stats"}
    assert doc["queues"]["default"]["enqueued_jobs"] == 1


# Reusable so the telemetry collector's explicit import path also stays
# covered (the public re-export and the direct import must agree).
async def test_collect_status_alias(redis_client):
    a = await collect_status(redis_client)
    b = await collect_status_explicit(redis_client)
    assert a == b
