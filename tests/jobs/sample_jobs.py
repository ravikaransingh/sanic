"""Job classes used by the sanic.jobs test suite.

These live in their own module (not inside a test function) because the
worker resolves jobs by dotted import path — it has to be able to
``importlib.import_module`` them.
"""

from __future__ import annotations

import asyncio

from sanic.jobs import SanicJob


class SleepJob(SanicJob):
    queue = "default"

    async def perform(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class FailingJob(SanicJob):
    queue = "default"

    async def perform(self, message: str = "boom") -> None:
        raise RuntimeError(message)


class CounterJob(SanicJob):
    """Increments a per-namespace key so tests can assert side effects."""

    queue = "default"

    async def perform(self, redis_url: str, key: str) -> None:
        from redis.asyncio import Redis

        client = Redis.from_url(redis_url, decode_responses=True)
        try:
            await client.incr(key)
        finally:
            await client.aclose()


class SyncSleepJob(SanicJob):
    """Confirms blocking ``perform`` is offloaded to the executor."""

    queue = "heavy"

    def perform(self, seconds: float) -> None:
        import time as _time

        _time.sleep(seconds)
