"""Redis key layout and protocol constants for the Sanic jobs subsystem.

All keys are namespaced under ``sanic_jobs:`` so a single Redis instance can
coexist with other applications. The schema is intentionally flat and based
on Redis-native data structures so a future dashboard (or any other client)
can read it without consulting a centralized broker database.

Layout
------
* ``sanic_jobs:queue:<queue>``         LIST - pending jobs
* ``sanic_jobs:processing:<worker>``   LIST - in-flight jobs per worker
* ``sanic_jobs:queues``                SET  - known queue names
* ``sanic_jobs:workers``               SET  - known worker ids
* ``sanic_jobs:workers:<worker_id>``   HASH - heartbeat (TTL refreshed)
* ``sanic_jobs:stats``                 HASH - processed/failed counters
"""

from __future__ import annotations


NAMESPACE = "sanic_jobs"

# Discovery sets used by the monitor to enumerate dynamic keys.
QUEUES_SET = f"{NAMESPACE}:queues"
WORKERS_SET = f"{NAMESPACE}:workers"

# Aggregate stats hash. Fields are incremented atomically with HINCRBY.
STATS_KEY = f"{NAMESPACE}:stats"
STAT_PROCESSED = "processed_total"
STAT_FAILED = "failed_total"

# Worker heartbeat hash fields.
HB_STATUS = "status"
HB_CONCURRENCY = "concurrency_limit"
HB_ACTIVE = "active_threads"
HB_QUEUES = "queues"
HB_HOST = "host"
HB_PID = "pid"
HB_STARTED_AT = "started_at"
HB_HEARTBEAT_AT = "heartbeat_at"

# Worker status values.
STATUS_ACTIVE = "active"
STATUS_DRAINING = "draining"
STATUS_STOPPED = "stopped"

# TTL on the worker heartbeat key. The heartbeat task refreshes well within
# this window so a worker that crashes disappears from the monitor on its own.
HEARTBEAT_TTL_SECONDS = 30
HEARTBEAT_INTERVAL_SECONDS = 5

DEFAULT_QUEUE = "default"


def queue_key(queue: str) -> str:
    return f"{NAMESPACE}:queue:{queue}"


def processing_key(worker_id: str) -> str:
    return f"{NAMESPACE}:processing:{worker_id}"


def worker_key(worker_id: str) -> str:
    return f"{NAMESPACE}:workers:{worker_id}"
