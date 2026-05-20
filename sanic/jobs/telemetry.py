"""Status / telemetry assembly.

The schema returned by :func:`collect_status` is the public contract that
the CLI emits and that a future dashboard would consume. It must remain
backwards-compatible: only add new keys, never rename or remove the
documented ones.
"""

from __future__ import annotations

from typing import Any

from sanic.jobs.keys import KeySchema


_INT_FIELDS = ("concurrency_limit", "active_threads", "pid")
_FLOAT_FIELDS = ("heartbeat_at",)


def _coerce_worker(raw: dict[str, str]) -> dict[str, Any]:
    out: dict[str, Any] = dict(raw)
    for f in _INT_FIELDS:
        if f in out:
            try:
                out[f] = int(out[f])
            except (TypeError, ValueError):
                pass
    for f in _FLOAT_FIELDS:
        if f in out:
            try:
                out[f] = float(out[f])
            except (TypeError, ValueError):
                pass
    if "queues" in out and isinstance(out["queues"], str):
        out["queues"] = (
            [q for q in out["queues"].split(",") if q] if out["queues"] else []
        )
    return out


async def collect_status(
    redis: Any, schema: KeySchema | None = None
) -> dict[str, Any]:
    """Return the canonical telemetry document.

    Shape::

        {
          "workers": {<worker_id>: {...heartbeat fields...}, ...},
          "queues":  {<queue_name>: {"enqueued_jobs": <int>}, ...},
          "stats":   {"processed_total": <int>, "failed_total": <int>}
        }
    """
    schema = schema or KeySchema()

    worker_ids = sorted(await redis.smembers(schema.workers_set) or [])
    workers: dict[str, Any] = {}
    for wid in worker_ids:
        raw = await redis.hgetall(schema.worker(wid))
        if not raw:
            # Heartbeat expired — drop the stale registration so a
            # restart of the collector eventually reaches a steady state.
            await redis.srem(schema.workers_set, wid)
            continue
        workers[wid] = _coerce_worker(raw)

    queue_names = sorted(await redis.smembers(schema.queues_set) or [])
    queues: dict[str, Any] = {}
    for name in queue_names:
        depth = await redis.llen(schema.queue(name))
        queues[name] = {"enqueued_jobs": int(depth)}

    async with redis.pipeline(transaction=False) as pipe:
        pipe.get(schema.processed_total)
        pipe.get(schema.failed_total)
        processed, failed = await pipe.execute()

    return {
        "workers": workers,
        "queues": queues,
        "stats": {
            "processed_total": int(processed or 0),
            "failed_total": int(failed or 0),
        },
    }
