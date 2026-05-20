"""Sanic distributed job engine.

Public API::

    from sanic.jobs import SanicJob, Worker, collect_status

The producer side (``SanicJob.perform_later``) and the consumer side
(``Worker``) talk to each other exclusively through Redis — they do not
need to share a Python process or even a host.
"""

from .job import SanicJob
from .keys import DEFAULT_NAMESPACE, KeySchema
from .telemetry import collect_status
from .worker import Worker, run_worker_cli


__all__ = (
    "SanicJob",
    "Worker",
    "KeySchema",
    "DEFAULT_NAMESPACE",
    "collect_status",
    "run_worker_cli",
)
