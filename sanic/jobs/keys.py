"""Redis key schema for the sanic-jobs engine.

All keys live under a single namespace (default ``sanic_jobs:``) so a single
Redis instance can host multiple isolated job systems. Keeping the layout in
one module makes the schema auditable and lets the telemetry collector reuse
the exact same key names the worker writes.

Layout
------
``<ns>:queue:<name>``                    LIST  pending jobs (RPUSH / BLMOVE)
``<ns>:inflight:<worker_id>``            LIST  jobs being processed by a
                                               worker, restored on crash
``<ns>:queues``                          SET   known queue names
``<ns>:workers``                         SET   known worker ids (heartbeat TTL
                                               is the source of truth for
                                               "alive"; this set is best-effort
                                               and may contain dead entries)
``<ns>:worker:<worker_id>``              HASH  heartbeat fields, EXPIREd
``<ns>:stats:processed_total``           STR   monotonic counter
``<ns>:stats:failed_total``              STR   monotonic counter
"""

from __future__ import annotations


DEFAULT_NAMESPACE = "sanic_jobs"


class KeySchema:
    """Resolve fully-qualified Redis keys for a given namespace."""

    __slots__ = ("namespace",)

    def __init__(self, namespace: str = DEFAULT_NAMESPACE) -> None:
        self.namespace = namespace

    def queue(self, name: str) -> str:
        return f"{self.namespace}:queue:{name}"

    def inflight(self, worker_id: str) -> str:
        return f"{self.namespace}:inflight:{worker_id}"

    def queues_set(self) -> str:
        return f"{self.namespace}:queues"

    def workers_set(self) -> str:
        return f"{self.namespace}:workers"

    def worker(self, worker_id: str) -> str:
        return f"{self.namespace}:worker:{worker_id}"

    def processed_total(self) -> str:
        return f"{self.namespace}:stats:processed_total"

    def failed_total(self) -> str:
        return f"{self.namespace}:stats:failed_total"
