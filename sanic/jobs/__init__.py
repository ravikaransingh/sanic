"""Distributed, Redis-backed background job framework for Sanic.

The public surface intentionally mirrors familiar Sidekiq / ActiveJob
ergonomics: subclass :class:`SanicJob`, implement :py:meth:`perform`, and
dispatch from a Sanic handler with ``MyJob.perform_later(redis, *args)``.
A separate worker process consumes jobs via the standalone CLI in
:mod:`sanic.jobs.cli`.
"""

from sanic.jobs.job import SanicJob
from sanic.jobs.keys import KeySchema
from sanic.jobs.telemetry import collect_status
from sanic.jobs.worker import Worker, WorkerConfig


__all__ = (
    "KeySchema",
    "SanicJob",
    "Worker",
    "WorkerConfig",
    "collect_status",
)
