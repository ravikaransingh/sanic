"""Integration tests for :class:`sanic.jobs.Consumer`.

These tests assert the three acceptance criteria explicitly:

1. ``test_concurrency_is_strictly_enforced`` measures wall-clock time
   against a known floor (jobs * sleep / concurrency).
2. ``test_failed_job_does_not_crash_loop`` verifies that a single failing
   job is counted in ``failed_total`` and the loop keeps draining work.
3. ``test_pool_releases_cleanly`` checks that after a high-throughput
   loop the consumer terminates without leaking tasks and the
   processing list is empty.
"""

from __future__ import annotations

import asyncio
import time

import pytest

from sanic.jobs import Consumer
from sanic.jobs.constants import (
    STAT_FAILED,
    STAT_PROCESSED,
    STATS_KEY,
    processing_key,
)

import tests.jobs.jobs_module as jobs_module
from tests.jobs.jobs_module import FailingJob, SleepJob


async def _enqueue(redis, job_cls, count, **kwargs):
    for _ in range(count):
        await job_cls.perform_later(redis, **kwargs)


async def _run_until_drained(consumer: Consumer, redis, queue: str = "default", timeout: float = 30.0):
    """Run ``consumer`` until its queue is empty, then request stop."""

    task = asyncio.create_task(consumer.run())

    async def waiter():
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            from sanic.jobs.constants import queue_key

            depth = await redis.llen(queue_key(queue))
            inflight = await redis.llen(processing_key(consumer.worker_id))
            if depth == 0 and inflight == 0:
                return
            await asyncio.sleep(0.05)
        raise AssertionError("Consumer did not drain in time")

    try:
        await waiter()
    finally:
        consumer.request_stop()
        await asyncio.wait_for(task, timeout=10.0)


def test_concurrency_is_strictly_enforced(fake_redis):
    """10 x 0.5s jobs against concurrency=2 must take >= 2.5s."""

    async def run():
        jobs_module.reset_state()
        n_jobs = 10
        sleep = 0.5
        concurrency = 2

        await _enqueue(fake_redis, SleepJob, n_jobs, seconds=sleep)

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=concurrency,
            worker_id="test-conc",
            shutdown_timeout=10.0,
            poll_timeout=0.05,
        )

        start = time.monotonic()
        await _run_until_drained(consumer, fake_redis)
        elapsed = time.monotonic() - start

        floor = (n_jobs * sleep) / concurrency
        assert elapsed >= floor * 0.9, (
            f"Elapsed {elapsed:.2f}s violates concurrency floor {floor:.2f}s"
        )
        assert jobs_module.PEAK_ACTIVE[0] <= concurrency, (
            f"Peak active {jobs_module.PEAK_ACTIVE[0]} exceeded "
            f"concurrency limit {concurrency}"
        )
        assert len(jobs_module.COMPLETIONS) == n_jobs

        processed = await fake_redis.hget(STATS_KEY, STAT_PROCESSED)
        assert int(processed) == n_jobs

    asyncio.run(run())


def test_failed_job_does_not_crash_loop(fake_redis):
    async def run():
        jobs_module.reset_state()
        # Mix a failure between successes - the loop must drain all three.
        await SleepJob.perform_later(fake_redis, seconds=0.05)
        await FailingJob.perform_later(fake_redis)
        await SleepJob.perform_later(fake_redis, seconds=0.05)

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=1,
            worker_id="test-fail",
            shutdown_timeout=5.0,
            poll_timeout=0.05,
        )
        await _run_until_drained(consumer, fake_redis)

        failed = int(await fake_redis.hget(STATS_KEY, STAT_FAILED) or 0)
        processed = int(await fake_redis.hget(STATS_KEY, STAT_PROCESSED) or 0)
        assert failed == 1
        assert processed == 2
        # Processing list cleared even though one slot raised.
        assert await fake_redis.llen(processing_key(consumer.worker_id)) == 0

    asyncio.run(run())


def test_pool_releases_cleanly(fake_redis):
    async def run():
        jobs_module.reset_state()
        await _enqueue(fake_redis, SleepJob, 30, seconds=0.01)

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=5,
            worker_id="test-clean",
            shutdown_timeout=5.0,
            poll_timeout=0.05,
        )
        await _run_until_drained(consumer, fake_redis)

        # Processing list empty, semaphore fully released.
        assert await fake_redis.llen(processing_key(consumer.worker_id)) == 0
        assert consumer._semaphore._value == consumer.concurrency
        # No leaked in-flight tasks.
        assert not consumer._inflight

    asyncio.run(run())


def test_unknown_job_class_increments_failed(fake_redis):
    """A payload referencing a missing class is counted as a failure."""

    async def run():
        from sanic.jobs.constants import queue_key

        # Hand-craft an enqueue with an invalid class path.
        from sanic.jobs.serializer import encode

        bogus = encode(
            "tests.jobs.jobs_module:NotARealClass",
            (),
            {},
            queue="default",
        )
        await fake_redis.lpush(queue_key("default"), bogus)
        await fake_redis.sadd("sanic_jobs:queues", "default")

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=1,
            worker_id="test-bogus",
            shutdown_timeout=5.0,
            poll_timeout=0.05,
        )
        await _run_until_drained(consumer, fake_redis)

        failed = int(await fake_redis.hget(STATS_KEY, STAT_FAILED) or 0)
        assert failed >= 1

    asyncio.run(run())
