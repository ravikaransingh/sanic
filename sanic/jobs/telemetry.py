"""Telemetry collector.

Reads worker heartbeats, queue depths, and counters out of Redis and
returns a single JSON-shaped dict. The schema is the public contract; both
the CLI and any future web dashboard call :func:`collect_status` and render
the same payload.

Schema
------
::

    {
      "workers": {
        "<worker_id>": {
          "status": "active" | "stopping" | "starting",
          "concurrency_limit": int,
          "active_threads": int,
          "queues": ["default", ...],
          "hostname": str,
          "pid": int,
          "started_at": float,
          "heartbeat_at": float
        },
        ...
      },
      "queues": {
        "<queue_name>": {"enqueued_jobs": int},
        ...
      },
      "stats": {
        "processed_total": int,
        "failed_total": int
      }
    }
"""

from __future__ import annotations

from typing import Any

from redis.asyncio import Redis

from .keys import DEFAULT_NAMESPACE, KeySchema


def _coerce_worker_fields(raw: dict[str, Any]) -> dict[str, Any]:
    """Convert flat hash strings into the typed schema values."""
    out: dict[str, Any] = {}
    for k, v in raw.items():
        key = k.decode() if isinstance(k, bytes) else k
        val = v.decode() if isinstance(v, bytes) else v
        out[key] = val
    typed: dict[str, Any] = {}
    typed["status"] = out.get("status", "unknown")
    typed["concurrency_limit"] = int(out.get("concurrency_limit", 0) or 0)
    typed["active_threads"] = int(out.get("active_threads", 0) or 0)
    queues_csv = out.get("queues", "") or ""
    typed["queues"] = [q for q in queues_csv.split(",") if q]
    typed["hostname"] = out.get("hostname", "")
    typed["pid"] = int(out.get("pid", 0) or 0)
    typed["started_at"] = float(out.get("started_at", 0) or 0)
    typed["heartbeat_at"] = float(out.get("heartbeat_at", 0) or 0)
    return typed


async def collect_status(
    redis: Redis,
    namespace: str = DEFAULT_NAMESPACE,
) -> dict[str, Any]:
    """Snapshot the current job system state into the public schema."""
    keys = KeySchema(namespace)

    # Workers — the ``workers`` set is best-effort; ground truth is whether
    # the per-worker hash still exists (its TTL is the liveness signal).
    worker_ids_raw = await redis.smembers(keys.workers_set())
    worker_ids = sorted(
        wid.decode() if isinstance(wid, bytes) else wid
        for wid in (worker_ids_raw or set())
    )

    workers: dict[str, Any] = {}
    stale: list[str] = []
    if worker_ids:
        pipe = redis.pipeline(transaction=False)
        for wid in worker_ids:
            pipe.hgetall(keys.worker(wid))
        results = await pipe.execute()
        for wid, raw in zip(worker_ids, results):
            if not raw:
                # Heartbeat hash expired but the set still has the id —
                # collect into a stale list for cleanup so a long-running
                # monitor doesn't keep reporting ghosts.
                stale.append(wid)
                continue
            workers[wid] = _coerce_worker_fields(raw)
    if stale:
        # Best-effort cleanup; do not fail the snapshot if SREM errors.
        try:
            await redis.srem(keys.workers_set(), *stale)
        except Exception:
            pass

    # Queues — same best-effort treatment; depth is LLEN on each.
    queue_names_raw = await redis.smembers(keys.queues_set())
    queue_names = sorted(
        q.decode() if isinstance(q, bytes) else q
        for q in (queue_names_raw or set())
    )
    queues: dict[str, dict[str, int]] = {}
    if queue_names:
        pipe = redis.pipeline(transaction=False)
        for q in queue_names:
            pipe.llen(keys.queue(q))
        depths = await pipe.execute()
        for q, depth in zip(queue_names, depths):
            queues[q] = {"enqueued_jobs": int(depth or 0)}

    processed = await redis.get(keys.processed_total())
    failed = await redis.get(keys.failed_total())

    return {
        "workers": workers,
        "queues": queues,
        "stats": {
            "processed_total": int(processed or 0),
            "failed_total": int(failed or 0),
        },
    }
