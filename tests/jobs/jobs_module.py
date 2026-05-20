"""Job classes used by the tests.

Defined at module scope so :func:`sanic.jobs.job.resolve_job_class` can
import them by fully-qualified name — exactly the way a worker on a
different node would.
"""

from __future__ import annotations

import asyncio
import os
import time

from sanic.jobs.job import SanicJob


# Shared in-process state for assertions. Workers are launched in the
# same process as the tests, so module globals are visible.
EXECUTION_TIMESTAMPS: list[tuple[float, float]] = []
EXECUTED_ARGS: list[tuple[tuple, dict]] = []


class SleepJob(SanicJob):
    queue = "default"

    async def perform(self, duration: float) -> None:
        start = time.monotonic()
        await asyncio.sleep(duration)
        EXECUTION_TIMESTAMPS.append((start, time.monotonic()))


class EchoJob(SanicJob):
    queue = "default"

    async def perform(self, *args, **kwargs) -> None:
        EXECUTED_ARGS.append((args, kwargs))


class FailingJob(SanicJob):
    queue = "default"

    async def perform(self) -> None:
        raise RuntimeError("boom")


class ChurnJob(SanicJob):
    """Cheap job for throughput tests — verifies connection cleanup."""

    queue = "default"

    async def perform(self) -> None:
        # Trivial yield so the event loop gets a chance to interleave.
        await asyncio.sleep(0)
        EXECUTED_ARGS.append((("churn", os.getpid()), {}))
