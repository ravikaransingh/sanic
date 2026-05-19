"""Read-only telemetry collector.

This module compiles a JSON document describing the cluster's current
state by reading Redis directly. It is the same data source a future web
dashboard would consume, so the schema is intentionally stable and only
ever grows (new fields rather than renames).

Schema
------
``{"workers": {<id>: {...}}, "queues": {<name>: {...}}, "stats": {...}}``

* ``workers[<id>]``: ``status``, ``concurrency_limit``, ``active_threads``,
  ``queues`` (list), ``host``, ``pid``, ``started_at``, ``heartbeat_at``.
* ``queues[<name>]``: ``enqueued_jobs``.
* ``stats``: ``processed_total``, ``failed_total``.
"""

from __future__ import annotations

from typing import Any

from .constants import (
    HB_ACTIVE,
    HB_CONCURRENCY,
    HB_HEARTBEAT_AT,
    HB_HOST,
    HB_PID,
    HB_QUEUES,
    HB_STARTED_AT,
    HB_STATUS,
    QUEUES_SET,
    STAT_FAILED,
    STAT_PROCESSED,
    STATS_KEY,
    WORKERS_SET,
    queue_key,
    worker_key,
)


def _to_str(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _to_int(value: Any, default: int = 0) -> int:
    if value is None:
        return default
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def _to_float(value: Any) -> float | None:
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _normalise_hash(raw: dict[Any, Any]) -> dict[str, str]:
    return {_to_str(k): _to_str(v) for k, v in raw.items()}


async def collect_status(redis: Any) -> dict[str, Any]:
    """Return the cluster status as a JSON-serializable dict."""

    workers = await _collect_workers(redis)
    queues = await _collect_queues(redis)
    stats = await _collect_stats(redis)
    return {"workers": workers, "queues": queues, "stats": stats}


async def _collect_workers(redis: Any) -> dict[str, dict[str, Any]]:
    raw_ids = await redis.smembers(WORKERS_SET)
    worker_ids = sorted(_to_str(i) for i in raw_ids)
    out: dict[str, dict[str, Any]] = {}
    for worker_id in worker_ids:
        raw = await redis.hgetall(worker_key(worker_id))
        if not raw:
            # Stale entry in the discovery set - skip and let it age out.
            continue
        meta = _normalise_hash(raw)
        queues_field = meta.get(HB_QUEUES, "")
        out[worker_id] = {
            "status": meta.get(HB_STATUS, "unknown"),
            "concurrency_limit": _to_int(meta.get(HB_CONCURRENCY)),
            "active_threads": _to_int(meta.get(HB_ACTIVE)),
            "queues": [q for q in queues_field.split(",") if q],
            "host": meta.get(HB_HOST, ""),
            "pid": _to_int(meta.get(HB_PID)),
            "started_at": _to_float(meta.get(HB_STARTED_AT)),
            "heartbeat_at": _to_float(meta.get(HB_HEARTBEAT_AT)),
        }
    return out


async def _collect_queues(redis: Any) -> dict[str, dict[str, Any]]:
    raw_names = await redis.smembers(QUEUES_SET)
    names = sorted(_to_str(n) for n in raw_names)
    out: dict[str, dict[str, Any]] = {}
    for name in names:
        depth = await redis.llen(queue_key(name))
        out[name] = {"enqueued_jobs": _to_int(depth)}
    return out


async def _collect_stats(redis: Any) -> dict[str, int]:
    raw = await redis.hgetall(STATS_KEY)
    meta = _normalise_hash(raw)
    return {
        "processed_total": _to_int(meta.get(STAT_PROCESSED)),
        "failed_total": _to_int(meta.get(STAT_FAILED)),
    }
