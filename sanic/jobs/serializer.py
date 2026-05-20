"""JSON payload serialization for queued jobs.

Each enqueued job is a JSON object:

    {
      "id":     "<uuid4>",
      "job":    "package.module.ClassName",   # dotted import path
      "queue":  "default",
      "args":   [...],
      "kwargs": {...},
      "enqueued_at": <unix_ts>
    }

The dotted ``job`` field is what lets a standalone worker process — which
shares no Python state with the producer — resolve the class to execute.
"""

from __future__ import annotations

import importlib
import json
import time
import uuid

from typing import Any


def make_envelope(
    job_cls_path: str,
    queue: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
) -> dict[str, Any]:
    return {
        "id": str(uuid.uuid4()),
        "job": job_cls_path,
        "queue": queue,
        "args": list(args),
        "kwargs": dict(kwargs),
        "enqueued_at": time.time(),
    }


def dumps(envelope: dict[str, Any]) -> str:
    return json.dumps(envelope, separators=(",", ":"), default=str)


def loads(raw: str | bytes) -> dict[str, Any]:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    return json.loads(raw)


def resolve_job_class(dotted: str) -> type:
    """Import ``pkg.mod.ClassName`` and return the class.

    Raised exceptions propagate to the worker, which treats them as a job
    failure (not a crash) — see Worker._run_one.
    """
    module_path, _, attr = dotted.rpartition(".")
    if not module_path:
        raise ImportError(f"Invalid job class path: {dotted!r}")
    module = importlib.import_module(module_path)
    return getattr(module, attr)


def class_path(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"
