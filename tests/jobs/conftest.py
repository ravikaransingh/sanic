"""Test fixtures for the sanic.jobs package.

Spawns an isolated redis-server on a free TCP port per test session so
the suite stays hermetic and parallel-safe — tests do not collide with
any locally-running Redis or with each other.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import subprocess
import tempfile
import time

from collections.abc import AsyncIterator, Iterator

import pytest
import pytest_asyncio


def _free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


@pytest.fixture(scope="session")
def redis_server() -> Iterator[str]:
    binary = shutil.which("redis-server")
    if binary is None:
        pytest.skip("redis-server binary not available")
    port = _free_port()
    workdir = tempfile.mkdtemp(prefix="sanic-jobs-redis-")
    proc = subprocess.Popen(
        [
            binary,
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            workdir,
            "--bind",
            "127.0.0.1",
            "--protected-mode",
            "no",
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    # Wait until accepting connections.
    deadline = time.time() + 10
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                break
        except OSError:
            time.sleep(0.05)
    else:  # pragma: no cover
        proc.kill()
        pytest.fail("redis-server failed to start in time")

    url = f"redis://127.0.0.1:{port}/0"
    try:
        yield url
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:  # pragma: no cover
            proc.kill()
            proc.wait()
        shutil.rmtree(workdir, ignore_errors=True)


@pytest_asyncio.fixture
async def redis_client(redis_server: str) -> AsyncIterator[object]:
    import redis.asyncio as redis_async

    client = redis_async.from_url(redis_server, decode_responses=True)
    try:
        await client.flushdb()
        yield client
    finally:
        await client.flushdb()
        try:
            await client.aclose()
        except AttributeError:  # pragma: no cover
            await client.close()


# pytest-asyncio in strict mode requires this declaration; keep it
# localized to this subpackage so global config isn't affected.
def pytest_collection_modifyitems(config, items):  # pragma: no cover
    for item in items:
        if asyncio.iscoroutinefunction(getattr(item, "function", None)):
            item.add_marker(pytest.mark.asyncio)


# Avoid clobbering parent-suite settings.
os.environ.setdefault("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "0")
