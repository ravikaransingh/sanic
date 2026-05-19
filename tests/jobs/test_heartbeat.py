"""Tests for the heartbeat / telemetry writer."""

from __future__ import annotations

import asyncio

from sanic.jobs.constants import (
    HB_ACTIVE,
    HB_CONCURRENCY,
    HB_STATUS,
    STAT_FAILED,
    STAT_PROCESSED,
    STATS_KEY,
    STATUS_ACTIVE,
    STATUS_DRAINING,
    WORKERS_SET,
    worker_key,
)
from sanic.jobs.heartbeat import Heartbeat


def test_register_writes_expected_hash(fake_redis):
    async def run():
        hb = Heartbeat(
            fake_redis,
            worker_id="alpha",
            concurrency_limit=4,
            queues=["default", "heavy"],
        )
        await hb.register()
        members = {
            (m if isinstance(m, str) else m.decode())
            for m in await fake_redis.smembers(WORKERS_SET)
        }
        assert "alpha" in members
        raw = await fake_redis.hgetall(worker_key("alpha"))
        meta = {k: v for k, v in raw.items()}
        assert meta[HB_STATUS] == STATUS_ACTIVE
        assert int(meta[HB_CONCURRENCY]) == 4
        assert int(meta[HB_ACTIVE]) == 0
        # TTL was applied.
        ttl = await fake_redis.ttl(worker_key("alpha"))
        assert ttl > 0

    asyncio.run(run())


def test_counters_increment(fake_redis):
    async def run():
        hb = Heartbeat(
            fake_redis,
            worker_id="beta",
            concurrency_limit=2,
            queues=["default"],
        )
        await hb.register()
        await hb.increment_active()
        await hb.increment_active()
        await hb.decrement_active()
        await hb.record_processed()
        await hb.record_processed()
        await hb.record_failed()

        meta = await fake_redis.hgetall(worker_key("beta"))
        assert int(meta[HB_ACTIVE]) == 1
        stats = await fake_redis.hgetall(STATS_KEY)
        assert int(stats[STAT_PROCESSED]) == 2
        assert int(stats[STAT_FAILED]) == 1

    asyncio.run(run())


def test_mark_draining_sets_status(fake_redis):
    async def run():
        hb = Heartbeat(
            fake_redis,
            worker_id="gamma",
            concurrency_limit=1,
            queues=["default"],
        )
        await hb.register()
        await hb.mark_draining()
        meta = await fake_redis.hgetall(worker_key("gamma"))
        assert meta[HB_STATUS] == STATUS_DRAINING

    asyncio.run(run())


def test_stop_clears_worker_entry(fake_redis):
    async def run():
        hb = Heartbeat(
            fake_redis,
            worker_id="delta",
            concurrency_limit=1,
            queues=["default"],
            interval=0.05,
        )
        await hb.register()
        hb.start()
        await asyncio.sleep(0.1)
        await hb.stop()
        # After stop(), the worker entry should be cleaned up.
        members = {
            (m if isinstance(m, str) else m.decode())
            for m in await fake_redis.smembers(WORKERS_SET)
        }
        assert "delta" not in members
        assert await fake_redis.exists(worker_key("delta")) == 0

    asyncio.run(run())
