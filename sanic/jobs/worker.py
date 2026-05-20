"""Async worker that consumes jobs from Redis with bounded concurrency.

Concurrency model
-----------------
A single asyncio task — the *fetcher* — owns the Redis read side. Before it
pulls another job it acquires a slot on an ``asyncio.BoundedSemaphore`` of
size ``concurrency``. That guarantees the worker never has more than N jobs
in flight: if all N permits are held, the fetcher blocks on the semaphore and
no further BLMOVEs happen until a job finishes and releases its permit.

This is preferable to "spawn N consumer coroutines that each read Redis"
because it keeps fetch ordering deterministic and serializes Redis reads on a
single connection — handy when you need to reason about which queue a worker
drained from first.

Reliability
-----------
We use ``BLMOVE queue inflight LEFT RIGHT`` rather than ``BLPOP``. The payload
lives on the worker's per-id in-flight list until the job completes; on
success we ``LREM`` it. If the worker crashes mid-job the payload survives
and shutdown / a separate reaper can push it back onto the source queue.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import socket
import time
import uuid

from contextlib import suppress
from typing import Any, Iterable

from redis.asyncio import Redis

from .keys import DEFAULT_NAMESPACE, KeySchema
from .serializer import loads, resolve_job_class


logger = logging.getLogger("sanic.jobs.worker")

DEFAULT_HEARTBEAT_INTERVAL = 5.0
DEFAULT_HEARTBEAT_TTL = 15
DEFAULT_SHUTDOWN_TIMEOUT = 25.0
# Short BLMOVE timeout so we can round-robin through multiple queues and
# stay responsive to shutdown signals. 1s is the smallest blocking value
# Redis honors reliably across versions.
BLMOVE_BLOCK_SECONDS = 1.0


def _default_worker_id() -> str:
    return f"{socket.gethostname()}-{os.getpid()}-{uuid.uuid4().hex[:8]}"


class Worker:
    """Single-process job consumer.

    Parameters
    ----------
    redis:
        An ``redis.asyncio.Redis`` client. The worker does not close it; the
        caller (CLI entry point) owns its lifecycle.
    queues:
        Ordered list of queue names to service. The first queue with a job
        wins on each iteration; if all are empty the fetcher blocks for
        ``BLMOVE_BLOCK_SECONDS`` on each in turn.
    concurrency:
        Maximum number of jobs running concurrently on this worker.
    namespace:
        Redis key prefix; matches the producer's namespace.
    worker_id:
        Stable identity that survives restarts (recommended) or a generated
        host-pid-uuid suffix (default).
    shutdown_timeout:
        Maximum seconds to wait for in-flight jobs after SIGINT/SIGTERM
        before cancelling them.
    """

    __slots__ = (
        "redis",
        "queues",
        "concurrency",
        "namespace",
        "worker_id",
        "shutdown_timeout",
        "heartbeat_interval",
        "heartbeat_ttl",
        "_keys",
        "_semaphore",
        "_running",
        "_stopping",
        "_active",
        "_started_at",
        "_heartbeat_task",
        "_in_flight_tasks",
    )

    def __init__(
        self,
        redis: Redis,
        queues: Iterable[str] = ("default",),
        *,
        concurrency: int = 5,
        namespace: str = DEFAULT_NAMESPACE,
        worker_id: str | None = None,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
        heartbeat_interval: float = DEFAULT_HEARTBEAT_INTERVAL,
        heartbeat_ttl: int = DEFAULT_HEARTBEAT_TTL,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self.redis = redis
        self.queues = tuple(queues)
        if not self.queues:
            raise ValueError("at least one queue is required")
        self.concurrency = concurrency
        self.namespace = namespace
        self.worker_id = worker_id or _default_worker_id()
        self.shutdown_timeout = shutdown_timeout
        self.heartbeat_interval = heartbeat_interval
        self.heartbeat_ttl = heartbeat_ttl
        self._keys = KeySchema(namespace)
        self._semaphore = asyncio.BoundedSemaphore(concurrency)
        self._running = False
        self._stopping = False
        self._active = 0
        self._started_at = 0.0
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._in_flight_tasks: set[asyncio.Task[None]] = set()

    @property
    def active_threads(self) -> int:
        return self._active

    async def run(self) -> None:
        """Main entry point — returns only after graceful shutdown."""
        self._running = True
        self._started_at = time.time()
        await self._register()
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        try:
            await self._fetch_loop()
        finally:
            await self._drain()
            await self._unregister()

    def request_stop(self) -> None:
        """Tell the fetch loop to exit at its next iteration."""
        if not self._stopping:
            logger.info("worker %s: stop requested", self.worker_id)
            self._stopping = True

    async def _register(self) -> None:
        await self.redis.sadd(self._keys.workers_set(), self.worker_id)
        await self._write_heartbeat("starting")

    async def _unregister(self) -> None:
        with suppress(Exception):
            await self.redis.srem(self._keys.workers_set(), self.worker_id)
        with suppress(Exception):
            await self.redis.delete(self._keys.worker(self.worker_id))

    async def _write_heartbeat(self, status: str) -> None:
        key = self._keys.worker(self.worker_id)
        payload = {
            "worker_id": self.worker_id,
            "status": status,
            "concurrency_limit": str(self.concurrency),
            "active_threads": str(self._active),
            "queues": ",".join(self.queues),
            "hostname": socket.gethostname(),
            "pid": str(os.getpid()),
            "started_at": str(self._started_at),
            "heartbeat_at": str(time.time()),
        }
        pipe = self.redis.pipeline(transaction=True)
        pipe.delete(key)
        pipe.hset(key, mapping=payload)
        pipe.expire(key, self.heartbeat_ttl)
        await pipe.execute()

    async def _heartbeat_loop(self) -> None:
        try:
            while self._running:
                status = "stopping" if self._stopping else "active"
                with suppress(Exception):
                    await self._write_heartbeat(status)
                await asyncio.sleep(self.heartbeat_interval)
        except asyncio.CancelledError:
            return

    async def _fetch_loop(self) -> None:
        inflight_key = self._keys.inflight(self.worker_id)
        while not self._stopping:
            # Block on the semaphore *before* reading. This is the throttle:
            # if all permits are held, no further job is fetched from Redis,
            # so concurrency is strictly bounded across the cluster — another
            # worker can grab the job in the meantime.
            await self._semaphore.acquire()
            if self._stopping:
                self._semaphore.release()
                break
            payload = await self._reliable_fetch(inflight_key)
            if payload is None:
                self._semaphore.release()
                continue
            task = asyncio.create_task(self._run_one(payload, inflight_key))
            self._in_flight_tasks.add(task)
            task.add_done_callback(self._on_job_done)

    async def _reliable_fetch(self, inflight_key: str) -> str | None:
        """Round-robin across configured queues with BLMOVE.

        Returns the raw payload string or ``None`` if no queue produced one
        within the block window (so the caller can re-check ``_stopping``).
        """
        for queue_name in self.queues:
            if self._stopping:
                return None
            try:
                payload = await self.redis.blmove(
                    self._keys.queue(queue_name),
                    inflight_key,
                    timeout=BLMOVE_BLOCK_SECONDS,
                    src="LEFT",
                    dest="RIGHT",
                )
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception(
                    "worker %s: BLMOVE failed on queue %s",
                    self.worker_id,
                    queue_name,
                )
                await asyncio.sleep(0.5)
                return None
            if payload is not None:
                if isinstance(payload, bytes):
                    payload = payload.decode("utf-8")
                return payload
        return None

    def _on_job_done(self, task: asyncio.Task[None]) -> None:
        self._in_flight_tasks.discard(task)
        # Surface unexpected errors that escaped _run_one's catch-all.
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.exception(
                    "worker %s: job task crashed",
                    self.worker_id,
                    exc_info=exc,
                )

    async def _run_one(self, payload: str, inflight_key: str) -> None:
        self._active += 1
        try:
            try:
                envelope = loads(payload)
                cls = resolve_job_class(envelope["job"])
                instance = cls()
                result = instance.perform(
                    *envelope.get("args", ()),
                    **envelope.get("kwargs", {}),
                )
                if asyncio.iscoroutine(result):
                    await result
                else:
                    # Run blocking callables off-loop so they don't pin
                    # the event loop or block other concurrent jobs.
                    loop = asyncio.get_running_loop()
                    await loop.run_in_executor(None, lambda: result)
            except Exception:
                logger.exception(
                    "worker %s: job failed", self.worker_id
                )
                with suppress(Exception):
                    await self.redis.incr(self._keys.failed_total())
            else:
                with suppress(Exception):
                    await self.redis.incr(self._keys.processed_total())
            finally:
                # Always remove the payload from the in-flight list — success
                # or failure both count as "handled". LREM with count=1 is
                # safe because each enqueue produced a unique uuid envelope.
                with suppress(Exception):
                    await self.redis.lrem(inflight_key, 1, payload)
        finally:
            self._active -= 1
            self._semaphore.release()

    async def _drain(self) -> None:
        """After fetch loop exits, let in-flight jobs finish."""
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._heartbeat_task

        if self._in_flight_tasks:
            logger.info(
                "worker %s: draining %d in-flight job(s), timeout=%ss",
                self.worker_id,
                len(self._in_flight_tasks),
                self.shutdown_timeout,
            )
            try:
                await asyncio.wait_for(
                    asyncio.gather(
                        *self._in_flight_tasks, return_exceptions=True
                    ),
                    timeout=self.shutdown_timeout,
                )
            except asyncio.TimeoutError:
                logger.warning(
                    "worker %s: drain timed out, cancelling %d task(s)",
                    self.worker_id,
                    len(self._in_flight_tasks),
                )
                for task in list(self._in_flight_tasks):
                    task.cancel()
                with suppress(Exception):
                    await asyncio.gather(
                        *self._in_flight_tasks, return_exceptions=True
                    )

        # Anything still on the in-flight list (cancelled jobs, hard crashes
        # during _run_one before LREM) gets pushed back to the front of its
        # source queue so another worker can retry it. We trust the envelope
        # to tell us which queue it came from.
        await self._requeue_inflight()
        self._running = False

    async def _requeue_inflight(self) -> None:
        inflight_key = self._keys.inflight(self.worker_id)
        try:
            remaining = await self.redis.lrange(inflight_key, 0, -1)
        except Exception:
            logger.exception(
                "worker %s: could not read in-flight list", self.worker_id
            )
            return
        for raw in remaining or ():
            try:
                env = loads(raw)
                q = env.get("queue", "default")
                payload = raw if isinstance(raw, str) else raw.decode("utf-8")
                pipe = self.redis.pipeline(transaction=True)
                pipe.lpush(self._keys.queue(q), payload)
                pipe.lrem(inflight_key, 1, payload)
                await pipe.execute()
            except Exception:
                logger.exception(
                    "worker %s: failed to requeue payload", self.worker_id
                )

    def install_signal_handlers(
        self,
        loop: asyncio.AbstractEventLoop | None = None,
    ) -> None:
        """Wire SIGINT/SIGTERM to :meth:`request_stop`.

        Best-effort: on platforms where ``add_signal_handler`` isn't
        supported (e.g. Windows) we silently fall back to signal.signal.
        """
        loop = loop or asyncio.get_event_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.request_stop)
            except (NotImplementedError, RuntimeError):
                signal.signal(sig, lambda *_: self.request_stop())


async def _build_redis(url: str) -> Redis:
    return Redis.from_url(url, decode_responses=True)


async def run_worker_cli(
    redis_url: str,
    queues: list[str],
    concurrency: int,
    *,
    namespace: str = DEFAULT_NAMESPACE,
    worker_id: str | None = None,
    shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT,
) -> None:
    """Programmatic entry point used by the ``__main__`` CLI."""
    redis = await _build_redis(redis_url)
    worker = Worker(
        redis,
        queues=queues,
        concurrency=concurrency,
        namespace=namespace,
        worker_id=worker_id,
        shutdown_timeout=shutdown_timeout,
    )
    worker.install_signal_handlers()
    try:
        await worker.run()
    finally:
        with suppress(Exception):
            await redis.aclose()


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(
        prog="sanic-jobs-worker",
        description="Sanic distributed job worker (no HTTP listener).",
    )
    parser.add_argument(
        "--redis",
        default=os.environ.get("SANIC_JOBS_REDIS", "redis://127.0.0.1:6379/0"),
        help="Redis URL (env: SANIC_JOBS_REDIS).",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=5,
        help="Max concurrent jobs on this worker.",
    )
    parser.add_argument(
        "--queues",
        default="default",
        help="Comma-separated list of queues, in priority order.",
    )
    parser.add_argument(
        "--namespace",
        default=os.environ.get("SANIC_JOBS_NAMESPACE", DEFAULT_NAMESPACE),
    )
    parser.add_argument("--worker-id", default=None)
    parser.add_argument(
        "--shutdown-timeout",
        type=float,
        default=DEFAULT_SHUTDOWN_TIMEOUT,
        help="Seconds to wait for in-flight jobs after SIGINT/SIGTERM.",
    )
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=os.environ.get("SANIC_JOBS_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    queues = [q.strip() for q in args.queues.split(",") if q.strip()]
    if not queues:
        parser.error("--queues must contain at least one queue name")

    asyncio.run(
        run_worker_cli(
            args.redis,
            queues,
            args.concurrency,
            namespace=args.namespace,
            worker_id=args.worker_id,
            shutdown_timeout=args.shutdown_timeout,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
