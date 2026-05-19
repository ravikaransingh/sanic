"""Sanic Jobs: a Redis-backed distributed background job framework.

Producers (e.g. Sanic HTTP handlers) call :meth:`SanicJob.perform_later`
to enqueue work. Consumers run as standalone CLI processes via
``python -m sanic.jobs.worker``; ``python -m sanic.jobs.status`` returns
JSON telemetry suitable for a future dashboard UI.
"""

from __future__ import annotations

from .base import SanicJob, load_job_class
from .consumer import Consumer
from .heartbeat import Heartbeat
from .monitor import collect_status


__all__ = [
    "SanicJob",
    "Consumer",
    "Heartbeat",
    "collect_status",
    "load_job_class",
]
