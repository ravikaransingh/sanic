"""Job classes used by the test suite.

They live in a dedicated module so the consumer's ``load_job_class`` import
machinery can resolve them by dotted path, the same way it would resolve
user-defined jobs in a real deployment.
"""

from __future__ import annotations

import asyncio

from sanic.jobs import SanicJob


# Module-level state the tests inspect after a run.
COMPLETIONS: list[float] = []
PEAK_ACTIVE: list[int] = [0]
ACTIVE: list[int] = [0]


def reset_state() -> None:
    COMPLETIONS.clear()
    PEAK_ACTIVE[0] = 0
    ACTIVE[0] = 0


class SleepJob(SanicJob):
    """Sleeps for ``seconds`` and records its completion time.

    Used to assert that ``--concurrency N`` actually caps the number of
    in-flight coroutines at N: with N=2 and 10 jobs sleeping 1s each, the
    wall-clock floor is 5s, not 1s.
    """

    async def perform(self, seconds: float = 0.1) -> None:
        import time

        ACTIVE[0] += 1
        if ACTIVE[0] > PEAK_ACTIVE[0]:
            PEAK_ACTIVE[0] = ACTIVE[0]
        try:
            await asyncio.sleep(seconds)
        finally:
            ACTIVE[0] -= 1
            COMPLETIONS.append(time.monotonic())


class FailingJob(SanicJob):
    """Always raises - exercises the exception-resiliency path."""

    async def perform(self) -> None:
        raise RuntimeError("boom")


class EchoJob(SanicJob):
    """Records its kwargs - used by serialization round-trip tests."""

    received: list[dict] = []

    async def perform(self, **kwargs) -> None:
        EchoJob.received.append(kwargs)
