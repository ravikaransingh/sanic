"""Graceful-shutdown tests for the worker consumer."""

from __future__ import annotations

import asyncio
import time

from sanic.jobs import Consumer
from sanic.jobs.constants import (
    HB_STATUS,
    STAT_PROCESSED,
    STATS_KEY,
    STATUS_DRAINING,
    processing_key,
    worker_key,
)

import tests.jobs.jobs_module as jobs_module
from tests.jobs.jobs_module import SleepJob


def test_stop_drains_active_jobs_within_timeout(fake_redis):
    """request_stop() must let in-flight jobs complete before shutdown."""

    async def run():
        jobs_module.reset_state()
        # Two slow jobs, concurrency 2, so both will be picked up at once.
        for _ in range(2):
            await SleepJob.perform_later(fake_redis, seconds=0.3)

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=2,
            worker_id="shutdown-graceful",
            shutdown_timeout=5.0,
            poll_timeout=0.05,
        )
        runner = asyncio.create_task(consumer.run())
        # Wait until both have actually started.
        deadline = time.monotonic() + 2.0
        while jobs_module.ACTIVE[0] < 2 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert jobs_module.ACTIVE[0] == 2

        consumer.request_stop()
        await asyncio.wait_for(runner, timeout=5.0)

        # Both jobs ran to completion despite the stop signal.
        assert len(jobs_module.COMPLETIONS) == 2
        processed = int(await fake_redis.hget(STATS_KEY, STAT_PROCESSED) or 0)
        assert processed == 2

    asyncio.run(run())


def test_stop_forces_cancellation_after_timeout(fake_redis):
    """A long-running job must be cancelled when timeout is too short."""

    async def run():
        jobs_module.reset_state()
        await SleepJob.perform_later(fake_redis, seconds=5.0)

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=1,
            worker_id="shutdown-force",
            shutdown_timeout=0.2,
            poll_timeout=0.05,
        )
        runner = asyncio.create_task(consumer.run())
        # Wait until the job has started.
        deadline = time.monotonic() + 2.0
        while jobs_module.ACTIVE[0] < 1 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)
        assert jobs_module.ACTIVE[0] == 1

        start = time.monotonic()
        consumer.request_stop()
        await asyncio.wait_for(runner, timeout=3.0)
        elapsed = time.monotonic() - start

        # We didn't wait for the full 5s sleep - the consumer cancelled
        # the in-flight task once shutdown_timeout elapsed.
        assert elapsed < 2.0

    asyncio.run(run())


def test_consumer_stops_accepting_new_work_immediately(fake_redis):
    """Once request_stop is called, no further queue items are reserved."""

    async def run():
        jobs_module.reset_state()
        # One slow job and a backlog of fast ones.
        await SleepJob.perform_later(fake_redis, seconds=0.5)
        for _ in range(5):
            await SleepJob.perform_later(fake_redis, seconds=0.01)

        consumer = Consumer(
            fake_redis,
            queues=["default"],
            concurrency=1,
            worker_id="shutdown-no-new",
            shutdown_timeout=5.0,
            poll_timeout=0.05,
        )
        runner = asyncio.create_task(consumer.run())
        # Wait until the slow job starts.
        deadline = time.monotonic() + 2.0
        while jobs_module.ACTIVE[0] < 1 and time.monotonic() < deadline:
            await asyncio.sleep(0.01)

        consumer.request_stop()
        await asyncio.wait_for(runner, timeout=5.0)

        # Slow job finished, backlog jobs were never reserved.
        assert len(jobs_module.COMPLETIONS) == 1
        from sanic.jobs.constants import queue_key

        # The backlog is still in the queue (intact for another worker).
        remaining = await fake_redis.llen(queue_key("default"))
        assert remaining == 5
        # Processing list cleared.
        assert await fake_redis.llen(processing_key(consumer.worker_id)) == 0

    asyncio.run(run())
