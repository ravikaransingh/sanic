"""Shared fixtures for the Sanic Jobs test suite.

We use ``fakeredis.aioredis`` to keep the tests hermetic - they exercise the
real Redis protocol surface (BLMOVE, LMOVE, HSET, HGETALL, HINCRBY, SADD,
SMEMBERS, EXPIRE, LREM, LLEN) without needing a server.
"""

from __future__ import annotations

import pytest

import fakeredis.aioredis


@pytest.fixture
def fake_redis():
    """Yield a fresh in-memory Redis with full pool teardown.

    The fixture is synchronous so it composes with both ``asyncio.run`` and
    plain pytest tests without requiring pytest-asyncio.
    """

    client = fakeredis.aioredis.FakeRedis(decode_responses=True)
    try:
        yield client
    finally:
        import asyncio

        async def _close():
            try:
                await client.aclose()
            except AttributeError:
                close = getattr(client, "close", None)
                if close is not None:
                    res = close()
                    if asyncio.iscoroutine(res):
                        await res

        try:
            asyncio.run(_close())
        except RuntimeError:
            # Loop already closed/running; best-effort cleanup.
            pass
