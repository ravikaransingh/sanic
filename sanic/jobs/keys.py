"""Redis key schema for the job engine.

All keys live under a configurable namespace (``sanic_jobs`` by default)
so multiple isolated job systems can share one Redis instance. The schema
is centralized here so the worker, dispatcher, and telemetry collector
never disagree about where a piece of data lives.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class KeySchema:
    namespace: str = "sanic_jobs"

    @property
    def queues_set(self) -> str:
        # Set of every queue name that has ever been written to. Used by
        # the status collector to discover queues without scanning.
        return f"{self.namespace}:queues"

    def queue(self, name: str) -> str:
        return f"{self.namespace}:queue:{name}"

    def processing(self, worker_id: str) -> str:
        # Reliable-queue tail. BRPOPLPUSH moves a job from a queue into
        # this list atomically; the slot only removes it after success.
        return f"{self.namespace}:processing:{worker_id}"

    @property
    def workers_set(self) -> str:
        return f"{self.namespace}:workers"

    def worker(self, worker_id: str) -> str:
        return f"{self.namespace}:workers:{worker_id}"

    @property
    def processed_total(self) -> str:
        return f"{self.namespace}:stats:processed_total"

    @property
    def failed_total(self) -> str:
        return f"{self.namespace}:stats:failed_total"
