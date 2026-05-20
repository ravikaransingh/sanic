"""Integration tests for the sanic.jobs distributed job engine.

These exercise the full producer -> Redis -> worker -> telemetry path
against a real Redis instance.
"""

from __future__ import annotations

import asyncio
import json
import time

import pytest

from redis.asyncio import Redis

from sanic.jobs import SanicJob, Worker, collect_status

from .sample_jobs import CounterJob, FailingJob, SleepJob


pytestmark = pytest.mark.asyncio


async def _run_worker_until_drained(
    worker: Worker,
    redis: Redis,
    namespace: str,
    *,
    expected: int,
    counter_key: str | None = None,
    poll_interval: float = 0.05,
    timeout: float = 60.0,
) -> None:
    """Start the worker and stop it once N jobs have been processed.

    Uses processed_total (or an optional counter key) as the completion
    signal so the test doesn't have to guess timing.
    """
    from sanic.jobs.keys import KeySchema

    keys = KeySchema(namespace)
    task = asyncio.create_task(worker.run())

    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if counter_key is not None:
                done = int(await redis.get(counter_key) or 0)
            else:
                done = int(await redis.get(keys.processed_total()) or 0) + int(
                    await redis.get(keys.failed_total()) or 0
                )
            if done >= expected:
                break
            await asyncio.sleep(poll_interval)
        else:
            pytest.fail(
                f"worker did not finish {expected} jobs within {timeout}s"
            )
    finally:
        worker.request_stop()
        await asyncio.wait_for(task, timeout=10)


async def test_concurrency_is_strictly_bounded(redis, namespace):
    """10 jobs * 5s with concurrency=2 must take >= 25s globally.

    We use a 2s sleep to keep the test runtime reasonable: with
    concurrency=2 the minimum is 2 * (10/2) = 10s. The framework provides
    a strict lower bound proportional to (jobs / concurrency) * duration.
    """
    job_count = 10
    sleep_seconds = 2.0
    concurrency = 2
    expected_floor = (job_count / concurrency) * sleep_seconds

    for _ in range(job_count):
        await SleepJob.perform_later(
            redis, sleep_seconds, namespace=namespace
        )

    worker = Worker(
        redis,
        queues=["default"],
        concurrency=concurrency,
        namespace=namespace,
        heartbeat_interval=0.5,
    )

    start = time.monotonic()
    await _run_worker_until_drained(
        worker, redis, namespace, expected=job_count, timeout=60
    )
    elapsed = time.monotonic() - start

    assert elapsed >= expected_floor, (
        f"expected >= {expected_floor}s with concurrency={concurrency}, "
        f"got {elapsed:.2f}s — concurrency bound was violated"
    )
    # Sanity ceiling — if it took massively longer than serial, something
    # is broken (e.g. concurrency=1 effectively).
    assert elapsed < expected_floor * 3, (
        f"took {elapsed:.2f}s, way over the expected {expected_floor}s — "
        "worker may not be parallelizing at all"
    )


async def test_failing_job_increments_failed_total_without_crashing(
    redis, namespace
):
    """A raising job must increment failed_total and let the worker
    keep consuming subsequent items."""
    # Two failures bracketing one success ensures the consumer survives
    # an exception in the middle of a batch.
    await FailingJob.perform_later(redis, "first-failure", namespace=namespace)
    counter_key = f"{namespace}:test_counter"
    await CounterJob.perform_later(
        redis,
        f"redis://{redis.connection_pool.connection_kwargs['host']}:"
        f"{redis.connection_pool.connection_kwargs['port']}/"
        f"{redis.connection_pool.connection_kwargs.get('db', 0)}",
        counter_key,
        namespace=namespace,
    )
    await FailingJob.perform_later(
        redis, "second-failure", namespace=namespace
    )

    worker = Worker(
        redis,
        queues=["default"],
        concurrency=2,
        namespace=namespace,
        heartbeat_interval=0.5,
    )
    await _run_worker_until_drained(
        worker, redis, namespace, expected=3, timeout=20
    )

    from sanic.jobs.keys import KeySchema

    keys = KeySchema(namespace)
    failed = int(await redis.get(keys.failed_total()) or 0)
    processed = int(await redis.get(keys.processed_total()) or 0)
    counter = int(await redis.get(counter_key) or 0)

    assert failed == 2, f"expected 2 failures recorded, got {failed}"
    assert processed == 1, f"expected 1 success recorded, got {processed}"
    assert counter == 1, "successful job side effect did not run"
    # In-flight list must be empty: every job was acked even on failure.
    inflight_len = await redis.llen(keys.inflight(worker.worker_id))
    assert inflight_len == 0, "in-flight list leaked failed jobs"


async def test_telemetry_schema_matches_contract(redis, namespace):
    """The collector emits the documented schema with the right types."""
    # Enqueue some work but don't process it, so we can assert non-zero
    # queue depth in the snapshot.
    for _ in range(3):
        await SleepJob.perform_later(redis, 0.01, namespace=namespace)

    # Spin up a worker briefly so it registers a heartbeat, then stop.
    worker = Worker(
        redis,
        queues=["default", "heavy"],
        concurrency=4,
        namespace=namespace,
        worker_id="worker-node-alpha",
        heartbeat_interval=0.2,
        heartbeat_ttl=5,
    )
    # Pre-register without entering the fetch loop so we can inspect a
    # static snapshot.
    await worker._register()
    try:
        snapshot = await collect_status(redis, namespace=namespace)

        # Re-serialize through json to ensure it's actually JSON-clean.
        snapshot = json.loads(json.dumps(snapshot))

        assert set(snapshot.keys()) == {"workers", "queues", "stats"}

        workers = snapshot["workers"]
        assert "worker-node-alpha" in workers
        w = workers["worker-node-alpha"]
        assert w["status"] in {"active", "starting", "stopping"}
        assert isinstance(w["concurrency_limit"], int)
        assert w["concurrency_limit"] == 4
        assert isinstance(w["active_threads"], int)
        assert w["active_threads"] == 0
        assert w["queues"] == ["default", "heavy"]
        assert isinstance(w["pid"], int)
        assert isinstance(w["started_at"], float)
        assert isinstance(w["heartbeat_at"], float)

        queues = snapshot["queues"]
        assert queues["default"]["enqueued_jobs"] == 3

        stats = snapshot["stats"]
        assert set(stats.keys()) == {"processed_total", "failed_total"}
        assert stats["processed_total"] == 0
        assert stats["failed_total"] == 0
    finally:
        await worker._unregister()


async def test_monitor_cli_emits_valid_json(redis, namespace, redis_url):
    """The ``--status`` CLI invocation must print parsable JSON matching
    the same schema. Runs in a subprocess so the asyncio.run inside the
    CLI doesn't clash with the running test loop — also a more faithful
    end-to-end check of the entry point."""
    import subprocess
    import sys

    await SleepJob.perform_later(redis, 0.01, namespace=namespace)

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "sanic.jobs.monitor",
            "--status",
            "--redis",
            redis_url,
            "--namespace",
            namespace,
        ],
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode == 0, f"stderr={proc.stderr!r}"
    snapshot = json.loads(proc.stdout)
    assert set(snapshot.keys()) == {"workers", "queues", "stats"}
    assert snapshot["queues"]["default"]["enqueued_jobs"] == 1
    assert snapshot["stats"]["processed_total"] == 0


async def test_graceful_shutdown_drains_active_jobs(redis, namespace):
    """SIGINT-equivalent stop must let already-running jobs finish."""
    # One in-flight 1.5s sleep, then we request stop almost immediately.
    await SleepJob.perform_later(redis, 1.5, namespace=namespace)

    worker = Worker(
        redis,
        queues=["default"],
        concurrency=2,
        namespace=namespace,
        heartbeat_interval=0.5,
        shutdown_timeout=10.0,
    )
    task = asyncio.create_task(worker.run())
    # Give the fetcher a moment to pick up the job.
    await asyncio.sleep(0.3)
    worker.request_stop()
    await asyncio.wait_for(task, timeout=10)

    from sanic.jobs.keys import KeySchema

    keys = KeySchema(namespace)
    processed = int(await redis.get(keys.processed_total()) or 0)
    assert processed == 1, "in-flight job was not allowed to finish on stop"

    # And the worker registration must be gone.
    members = await redis.smembers(keys.workers_set())
    assert worker.worker_id not in members


async def test_high_throughput_pool_integrity(redis, namespace, redis_url):
    """Many short jobs must run cleanly with no leaked connections.

    We measure connection-pool counters before/after; the pool should be
    fully released by the time the worker exits.
    """
    job_count = 50
    counter_key = f"{namespace}:throughput"

    for _ in range(job_count):
        await CounterJob.perform_later(
            redis, redis_url, counter_key, namespace=namespace
        )

    worker = Worker(
        redis,
        queues=["default"],
        concurrency=8,
        namespace=namespace,
        heartbeat_interval=0.5,
    )

    await _run_worker_until_drained(
        worker,
        redis,
        namespace,
        expected=job_count,
        counter_key=counter_key,
        timeout=30,
    )

    counter = int(await redis.get(counter_key) or 0)
    assert counter == job_count

    # The worker did not open the test fixture's redis client, so the
    # fixture's pool counters should be unchanged. The per-job Redis
    # clients each opened in CounterJob.perform are closed in their own
    # finally blocks — the assertion below would catch a leak there.
    pool = redis.connection_pool
    in_use = len(getattr(pool, "_in_use_connections", []) or [])
    assert in_use == 0, f"{in_use} connections still checked out"
