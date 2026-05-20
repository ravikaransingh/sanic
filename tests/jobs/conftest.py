"""Shared fixtures for sanic.jobs tests.

A live Redis on ``SANIC_JOBS_TEST_REDIS`` (default ``redis://127.0.0.1:6390/0``)
is required. Tests are skipped automatically if it can't be reached so they
don't break unrelated CI runs.
"""

from __future__ import annotations

import asyncio
import os
import uuid

import pytest
import pytest_asyncio

from redis.asyncio import Redis


REDIS_URL = os.environ.get(
    "SANIC_JOBS_TEST_REDIS", "redis://127.0.0.1:6390/0"
)


async def _ping(url: str) -> bool:
    client = Redis.from_url(url, decode_responses=True)
    try:
        await client.ping()
        return True
    except Exception:
        return False
    finally:
        try:
            await client.aclose()
        except Exception:
            pass


@pytest.fixture(scope="session")
def redis_url() -> str:
    if not asyncio.run(_ping(REDIS_URL)):
        pytest.skip(
            f"Redis not reachable at {REDIS_URL}; "
            "set SANIC_JOBS_TEST_REDIS or start one to run sanic.jobs tests"
        )
    return REDIS_URL


@pytest.fixture
def namespace() -> str:
    """Fresh namespace per test so cases don't bleed into each other."""
    return f"sanic_jobs_test_{uuid.uuid4().hex[:10]}"


@pytest_asyncio.fixture
async def redis(redis_url: str, namespace: str):
    client = Redis.from_url(redis_url, decode_responses=True)
    yield client
    # Clean every key we wrote under this namespace.
    try:
        async for key in client.scan_iter(match=f"{namespace}:*"):
            await client.delete(key)
    finally:
        await client.aclose()
