"""Worker heartbeat / telemetry writer.

Each worker owns a Redis hash at ``sanic_jobs:workers:<worker_id>``. The
:class:`Heartbeat` task keeps that hash fresh on a short interval and bumps
its TTL so a crashed worker disappears from the monitor view on its own.

The heartbeat object also exposes thin helpers for incrementing the
``processed_total`` / ``failed_total`` counters and tracking the number of
currently-active concurrency slots. Everything is written with Redis-native
primitives (HSET/HINCRBY/EXPIRE) so any other client can observe the state
without going through Python.
"""

from __future__ import annotations

import asyncio
import os
import socket
import time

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
    HEARTBEAT_INTERVAL_SECONDS,
    HEARTBEAT_TTL_SECONDS,
    STAT_FAILED,
    STAT_PROCESSED,
    STATS_KEY,
    STATUS_ACTIVE,
    STATUS_DRAINING,
    STATUS_STOPPED,
    WORKERS_SET,
    worker_key,
)


class Heartbeat:
    """Owns the Redis-side telemetry of a single worker instance."""

    def __init__(
        self,
        redis: Any,
        *,
        worker_id: str,
        concurrency_limit: int,
        queues: list[str],
        interval: float = HEARTBEAT_INTERVAL_SECONDS,
        ttl: int = HEARTBEAT_TTL_SECONDS,
    ) -> None:
        self.redis = redis
        self.worker_id = worker_id
        self.concurrency_limit = concurrency_limit
        self.queues = queues
        self.interval = interval
        self.ttl = ttl
        self._active = 0
        self._status: str = STATUS_ACTIVE
        self._key = worker_key(worker_id)
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    # -- counters -----------------------------------------------------

    async def increment_active(self) -> None:
        self._active += 1
        await self.redis.hset(self._key, HB_ACTIVE, self._active)

    async def decrement_active(self) -> None:
        if self._active > 0:
            self._active -= 1
        await self.redis.hset(self._key, HB_ACTIVE, self._active)

    async def record_processed(self) -> None:
        await self.redis.hincrby(STATS_KEY, STAT_PROCESSED, 1)

    async def record_failed(self) -> None:
        await self.redis.hincrby(STATS_KEY, STAT_FAILED, 1)

    # -- state transitions --------------------------------------------

    async def set_status(self, status: str) -> None:
        self._status = status
        await self.redis.hset(self._key, HB_STATUS, status)

    async def mark_draining(self) -> None:
        await self.set_status(STATUS_DRAINING)

    # -- lifecycle ----------------------------------------------------

    async def register(self) -> None:
        await self.redis.sadd(WORKERS_SET, self.worker_id)
        mapping = {
            HB_STATUS: STATUS_ACTIVE,
            HB_CONCURRENCY: self.concurrency_limit,
            HB_ACTIVE: 0,
            HB_QUEUES: ",".join(self.queues),
            HB_HOST: socket.gethostname(),
            HB_PID: os.getpid(),
            HB_STARTED_AT: time.time(),
            HB_HEARTBEAT_AT: time.time(),
        }
        await self.redis.hset(self._key, mapping=mapping)
        await self.redis.expire(self._key, self.ttl)

    async def _beat(self) -> None:
        await self.redis.hset(self._key, HB_HEARTBEAT_AT, time.time())
        await self.redis.expire(self._key, self.ttl)

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await self._beat()
            except Exception:
                # Telemetry should never crash the worker.
                pass
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.interval
                )
            except asyncio.TimeoutError:
                continue

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run())

    async def stop(self, *, mark_stopped: bool = True) -> None:
        self._stop.set()
        if self._task is not None:
            try:
                await self._task
            except Exception:
                pass
            self._task = None
        if mark_stopped:
            try:
                await self.set_status(STATUS_STOPPED)
            except Exception:
                pass
            try:
                await self.redis.srem(WORKERS_SET, self.worker_id)
                await self.redis.delete(self._key)
            except Exception:
                pass
