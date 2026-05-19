"""Exceptions raised by the Sanic jobs subsystem."""

from __future__ import annotations


class SanicJobsError(Exception):
    """Base class for all Sanic jobs errors."""


class JobClassNotFound(SanicJobsError):
    """A worker received a payload whose job class is not importable."""


class JobPayloadError(SanicJobsError):
    """A payload could not be decoded into a valid job descriptor."""
