"""JSON serializer for job payloads.

A payload is a flat JSON document describing which class to instantiate and
the arguments to invoke ``perform`` with. Keeping the wire format simple and
language-agnostic means anything that can talk to Redis can enqueue work for
a Sanic worker.
"""

from __future__ import annotations

import json
import time
import uuid

from typing import Any

from .exceptions import JobPayloadError


def encode(
    job_class_path: str,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    *,
    queue: str,
    job_id: str | None = None,
) -> str:
    payload = {
        "id": job_id or uuid.uuid4().hex,
        "class": job_class_path,
        "args": list(args),
        "kwargs": kwargs,
        "queue": queue,
        "enqueued_at": time.time(),
    }
    return json.dumps(payload, separators=(",", ":"))


def decode(raw: str | bytes) -> dict[str, Any]:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8")
    try:
        payload = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise JobPayloadError(f"Invalid JSON payload: {exc}") from exc
    if not isinstance(payload, dict):
        raise JobPayloadError("Payload must be a JSON object")
    for field in ("id", "class", "args", "kwargs", "queue"):
        if field not in payload:
            raise JobPayloadError(f"Payload missing field {field!r}")
    if not isinstance(payload["args"], list):
        raise JobPayloadError("args must be a list")
    if not isinstance(payload["kwargs"], dict):
        raise JobPayloadError("kwargs must be an object")
    return payload
