"""Schema tests for :func:`sanic.jobs.collect_status` and the CLI tool."""

from __future__ import annotations

import asyncio
import io
import json

from contextlib import redirect_stdout
from unittest.mock import patch

import pytest

from sanic.jobs import collect_status
from sanic.jobs.constants import (
    QUEUES_SET,
    STAT_FAILED,
    STAT_PROCESSED,
    STATS_KEY,
    WORKERS_SET,
    queue_key,
    worker_key,
)
from sanic.jobs.heartbeat import Heartbeat
from sanic.jobs import status as status_cli

from tests.jobs.jobs_module import EchoJob


REQUIRED_TOP_KEYS = {"workers", "queues", "stats"}
REQUIRED_WORKER_KEYS = {
    "status",
    "concurrency_limit",
    "active_threads",
    "queues",
    "host",
    "pid",
    "started_at",
    "heartbeat_at",
}
REQUIRED_QUEUE_KEYS = {"enqueued_jobs"}
REQUIRED_STATS_KEYS = {"processed_total", "failed_total"}


def test_empty_cluster_has_complete_schema(fake_redis):
    async def run():
        result = await collect_status(fake_redis)
        assert set(result.keys()) == REQUIRED_TOP_KEYS
        assert result["workers"] == {}
        assert result["queues"] == {}
        assert result["stats"] == {"processed_total": 0, "failed_total": 0}

    asyncio.run(run())


def test_populated_cluster_matches_documented_shape(fake_redis):
    async def run():
        # Set up two workers, two queues, some stats.
        hb = Heartbeat(
            fake_redis,
            worker_id="worker-node-alpha",
            concurrency_limit=10,
            queues=["default", "heavy"],
        )
        await hb.register()
        # Simulate three active slots without going through the consumer.
        for _ in range(3):
            await hb.increment_active()

        await EchoJob.perform_later(fake_redis, n=1)
        await EchoJob.perform_later(fake_redis, n=2)
        await fake_redis.sadd(QUEUES_SET, "heavy")  # register empty queue
        await fake_redis.hincrby(STATS_KEY, STAT_PROCESSED, 1540)
        await fake_redis.hincrby(STATS_KEY, STAT_FAILED, 12)
        # The default queue from perform_later above plus heavy.

        result = await collect_status(fake_redis)
        assert set(result.keys()) == REQUIRED_TOP_KEYS

        # Worker subschema.
        assert set(result["workers"].keys()) == {"worker-node-alpha"}
        w = result["workers"]["worker-node-alpha"]
        assert set(w.keys()) == REQUIRED_WORKER_KEYS
        assert w["status"] == "active"
        assert w["concurrency_limit"] == 10
        assert w["active_threads"] == 3
        assert w["queues"] == ["default", "heavy"]

        # Queue subschema.
        assert set(result["queues"].keys()) == {"default", "heavy"}
        for q in result["queues"].values():
            assert set(q.keys()) == REQUIRED_QUEUE_KEYS
        assert result["queues"]["default"]["enqueued_jobs"] == 2
        assert result["queues"]["heavy"]["enqueued_jobs"] == 0

        # Stats subschema.
        assert set(result["stats"].keys()) == REQUIRED_STATS_KEYS
        assert result["stats"] == {
            "processed_total": 1540,
            "failed_total": 12,
        }

        # The whole thing must JSON-serialize losslessly.
        encoded = json.dumps(result)
        assert json.loads(encoded) == result

    asyncio.run(run())


def test_status_cli_emits_valid_json(fake_redis):
    """The CLI must round-trip through stdout as valid JSON."""

    async def seed():
        await EchoJob.perform_later(fake_redis, k="v")

    asyncio.run(seed())

    async def fake_gather(args, redis=None):
        return await status_cli.collect_status(fake_redis)

    # Patch the redis factory so the CLI doesn't open a real socket.
    with patch.object(status_cli, "_gather", side_effect=fake_gather):
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = status_cli.main(["--status"])
    assert rc == 0
    payload = json.loads(buf.getvalue())
    assert set(payload.keys()) == REQUIRED_TOP_KEYS
    assert payload["queues"]["default"]["enqueued_jobs"] == 1


def test_stale_worker_id_in_set_is_skipped(fake_redis):
    """If the worker hash has expired but the discovery set still lists
    the id, the monitor should silently drop it (rather than emit junk)."""

    async def run():
        await fake_redis.sadd(WORKERS_SET, "ghost")
        # Note: no worker_key('ghost') hash exists.
        result = await collect_status(fake_redis)
        assert "ghost" not in result["workers"]

    asyncio.run(run())
