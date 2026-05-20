"""Asynchronous, Redis-backed job worker.

Concurrency model
-----------------
A single worker instance maintains:

* one ``BoundedSemaphore(concurrency)`` capping parallel executions,
* one dispatcher coroutine that — while the worker is running — acquires
  a slot, atomically moves a job from a source queue into the worker's
  reliable processing list (``LMOVE`` / ``BLMOVE``), then spawns an
  execution task and immediately loops to fill the next slot,
* one heartbeat coroutine refreshing telemetry in Redis.

Each execution task is responsible for releasing its own semaphore slot
and clearing its own entry from the processing list. Failures are
caught, counted, and never propagate to the dispatcher — so one bad job
cannot bring down the worker.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import socket
import time
import uuid

from dataclasses import dataclass, field
from typing import Any

from sanic.jobs.job import resolve_job_class
from sanic.jobs.keys import KeySchema


log = logging.getLogger("sanic.jobs.worker")


@dataclass
class WorkerConfig:
    redis_url: str = "redis://localhost:6379/0"
    concurrency: int = 5
    queues: list[str] = field(default_factory=lambda: ["default"])
    worker_id: str | None = None
    heartbeat_interval: float = 5.0
    shutdown_timeout: float = 25.0
    # How long the inner BLMOVE blocks before we re-check the shutdown
    # flag. Short enough to feel responsive on Ctrl+C, long enough to
    # avoid hammering Redis when idle.
    poll_timeout: float = 1.0
    namespace: str = "sanic_jobs"

    def resolved_worker_id(self) -> str:
        if self.worker_id:
            return self.worker_id
        return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:6]}"


class Worker:
    def __init__(
        self,
        config: WorkerConfig,
        redis: Any | None = None,
    ) -> None:
        self.config = config
        self.schema = KeySchema(namespace=config.namespace)
        self.worker_id = config.resolved_worker_id()
        self._redis = redis
        self._owns_redis = redis is None
        self._semaphore = asyncio.BoundedSemaphore(config.concurrency)
        self._active = 0
        self._active_lock = asyncio.Lock()
        self._shutdown = asyncio.Event()
        self._in_flight: set[asyncio.Task[Any]] = set()
        self._stopped = False

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    async def _connect(self) -> Any:
        if self._redis is None:
            # Imported lazily so the jobs package can be imported in
            # environments that don't have redis installed (e.g., to
            # only enqueue from a process that uses a different client).
            import redis.asyncio as redis_async

            self._redis = redis_async.from_url(
                self.config.redis_url, decode_responses=True
            )
        return self._redis

    async def aclose(self) -> None:
        # Tear down only what we created; never close a client the
        # caller passed in.
        if self._owns_redis and self._redis is not None:
            try:
                await self._redis.aclose()
            except AttributeError:  # pragma: no cover - older redis-py
                await self._redis.close()
            self._redis = None

    def request_shutdown(self) -> None:
        """Signal the dispatcher to stop accepting new work."""
        if not self._shutdown.is_set():
            log.info("worker %s: shutdown requested", self.worker_id)
            self._shutdown.set()

    def install_signal_handlers(
        self, loop: asyncio.AbstractEventLoop | None = None
    ) -> None:
        loop = loop or asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_shutdown)
            except (NotImplementedError, RuntimeError):
                # Windows / non-main thread: caller can wire their own.
                pass

    # ------------------------------------------------------------------
    # main entry point
    # ------------------------------------------------------------------
    async def run(self) -> None:
        redis = await self._connect()
        await self._register(redis)
        heartbeat_task = asyncio.create_task(
            self._heartbeat_loop(redis), name="sanic-jobs-heartbeat"
        )
        try:
            await self._dispatch_loop(redis)
            await self._drain(redis)
        finally:
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except (asyncio.CancelledError, Exception):
                pass
            await self._deregister(redis)
            await self.aclose()
            self._stopped = True

    # ------------------------------------------------------------------
    # dispatcher
    # ------------------------------------------------------------------
    async def _dispatch_loop(self, redis: Any) -> None:
        processing_key = self.schema.processing(self.worker_id)
        queue_keys = [self.schema.queue(q) for q in self.config.queues]
        while not self._shutdown.is_set():
            # Block on a free slot before we ever ask Redis for work —
            # this is what enforces the concurrency limit.
            await self._semaphore.acquire()
            if self._shutdown.is_set():
                self._semaphore.release()
                break
            payload = await self._fetch(redis, queue_keys, processing_key)
            if payload is None:
                # No work right now; give the slot back and loop.
                self._semaphore.release()
                continue
            task = asyncio.create_task(
                self._execute(redis, payload, processing_key),
                name="sanic-jobs-exec",
            )
            self._in_flight.add(task)
            task.add_done_callback(self._in_flight.discard)

    async def _fetch(
        self,
        redis: Any,
        queue_keys: list[str],
        processing_key: str,
    ) -> str | None:
        # First sweep all queues with non-blocking LMOVEs so priority is
        # honored when work exists. Only block on the highest-priority
        # queue when the whole set is empty — this preserves single-key
        # atomicity (LMOVE is atomic on its own).
        for key in queue_keys:
            payload = await redis.lmove(key, processing_key, "RIGHT", "LEFT")
            if payload is not None:
                return payload
        try:
            payload = await redis.blmove(
                queue_keys[0],
                processing_key,
                self.config.poll_timeout,
                "RIGHT",
                "LEFT",
            )
        except Exception as exc:  # pragma: no cover - transport errors
            log.warning("worker %s: fetch error: %r", self.worker_id, exc)
            await asyncio.sleep(self.config.poll_timeout)
            return None
        return payload

    # ------------------------------------------------------------------
    # execution
    # ------------------------------------------------------------------
    async def _execute(
        self, redis: Any, payload: str, processing_key: str
    ) -> None:
        async with self._active_lock:
            self._active += 1
        try:
            try:
                envelope = json.loads(payload)
                cls = resolve_job_class(envelope["job_class"])
                job = cls()
                await job.perform(
                    *envelope.get("args", []),
                    **envelope.get("kwargs", {}),
                )
            except BaseException as exc:
                # BaseException so even KeyboardInterrupt raised inside
                # a job body doesn't kill the dispatcher.
                if isinstance(exc, asyncio.CancelledError):
                    raise
                log.exception("worker %s: job failed: %r", self.worker_id, exc)
                await redis.incr(self.schema.failed_total)
            else:
                await redis.incr(self.schema.processed_total)
            finally:
                # LREM with count=1 removes exactly this payload from the
                # processing list, even if duplicates exist.
                try:
                    await redis.lrem(processing_key, 1, payload)
                except Exception:  # pragma: no cover
                    log.exception(
                        "worker %s: failed to clear processing slot",
                        self.worker_id,
                    )
        finally:
            async with self._active_lock:
                self._active -= 1
            self._semaphore.release()

    # ------------------------------------------------------------------
    # graceful drain
    # ------------------------------------------------------------------
    async def _drain(self, redis: Any) -> None:
        if not self._in_flight:
            return
        log.info(
            "worker %s: draining %d in-flight job(s) (timeout=%.1fs)",
            self.worker_id,
            len(self._in_flight),
            self.config.shutdown_timeout,
        )
        pending = list(self._in_flight)
        try:
            done, still_running = await asyncio.wait(
                pending, timeout=self.config.shutdown_timeout
            )
        except Exception:  # pragma: no cover
            still_running = set(pending)
        else:
            if still_running:
                log.warning(
                    "worker %s: shutdown timeout exceeded; cancelling "
                    "%d job(s)",
                    self.worker_id,
                    len(still_running),
                )
                for t in still_running:
                    t.cancel()
                await asyncio.gather(*still_running, return_exceptions=True)
        # Push anything still in our processing list back onto the front
        # of its queue so another worker picks it up. The reliable-queue
        # pattern: in-flight payloads never disappear.
        await self._requeue_orphans(redis)

    async def _requeue_orphans(self, redis: Any) -> None:
        processing_key = self.schema.processing(self.worker_id)
        # Workers may run several queues; the envelope carries its
        # original queue name, so we honor that.
        while True:
            payload = await redis.rpop(processing_key)
            if payload is None:
                return
            try:
                envelope = json.loads(payload)
                queue_name = envelope.get("queue", self.config.queues[0])
            except Exception:
                queue_name = self.config.queues[0]
            await redis.rpush(self.schema.queue(queue_name), payload)

    # ------------------------------------------------------------------
    # telemetry
    # ------------------------------------------------------------------
    async def _register(self, redis: Any) -> None:
        await redis.sadd(self.schema.workers_set, self.worker_id)
        # Make sure the configured queues are visible in the queue set
        # even before any job has been enqueued — the status command
        # surfaces them regardless.
        if self.config.queues:
            await redis.sadd(self.schema.workers_set, self.worker_id)
        await self._write_heartbeat(redis)

    async def _deregister(self, redis: Any) -> None:
        try:
            await redis.srem(self.schema.workers_set, self.worker_id)
            await redis.delete(self.schema.worker(self.worker_id))
        except Exception:  # pragma: no cover
            log.exception("worker %s: deregister failed", self.worker_id)

    async def _heartbeat_loop(self, redis: Any) -> None:
        try:
            while not self._shutdown.is_set():
                await self._write_heartbeat(redis)
                try:
                    await asyncio.wait_for(
                        self._shutdown.wait(),
                        timeout=self.config.heartbeat_interval,
                    )
                except asyncio.TimeoutError:
                    pass
        except asyncio.CancelledError:
            pass

    async def _write_heartbeat(self, redis: Any) -> None:
        key = self.schema.worker(self.worker_id)
        # TTL > heartbeat_interval so a single missed beat doesn't evict
        # the worker — but short enough that crashed workers disappear.
        ttl = max(int(self.config.heartbeat_interval * 3), 10)
        data = {
            "worker_id": self.worker_id,
            "hostname": socket.gethostname(),
            "pid": str(os.getpid()),
            "status": "stopping" if self._shutdown.is_set() else "active",
            "concurrency_limit": str(self.config.concurrency),
            "active_threads": str(self._active),
            "queues": ",".join(self.config.queues),
            "heartbeat_at": f"{time.time():.3f}",
        }
        async with redis.pipeline(transaction=False) as pipe:
            pipe.hset(key, mapping=data)
            pipe.expire(key, ttl)
            await pipe.execute()
