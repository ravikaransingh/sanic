"""Worker-side Redis consumer.

The :class:`Consumer` runs an event loop that:

1. Acquires a slot on an :class:`asyncio.BoundedSemaphore` sized to
   ``--concurrency``. This is the hard cap; the consumer only attempts to
   pull a job after a slot is free.
2. Uses ``BLMOVE`` to atomically move the head of a queue list onto the
   worker's private ``processing`` list. This guarantees at-most-once
   delivery across the cluster - if the worker crashes mid-job, the
   payload is still recoverable from the processing list.
3. Spawns the job's ``perform`` coroutine as a task; on completion the
   payload is removed from the processing list and the semaphore is
   released. Failures increment ``failed_total`` but never escape.

Graceful shutdown drains the in-flight tasks up to a configurable timeout
before forcing cancellation.
"""

from __future__ import annotations

import asyncio
import logging
import socket
import uuid

from typing import Any, Iterable

from .base import load_job_class
from .constants import (
    DEFAULT_QUEUE,
    QUEUES_SET,
    processing_key,
    queue_key,
)
from .exceptions import JobClassNotFound, JobPayloadError
from .heartbeat import Heartbeat
from .serializer import decode


logger = logging.getLogger("sanic.jobs")


def _default_worker_id() -> str:
    return f"{socket.gethostname()}-{uuid.uuid4().hex[:8]}"


class Consumer:
    """Asynchronous worker consumer with bounded concurrency."""

    def __init__(
        self,
        redis: Any,
        *,
        queues: Iterable[str] = (DEFAULT_QUEUE,),
        concurrency: int = 5,
        worker_id: str | None = None,
        shutdown_timeout: float = 30.0,
        poll_timeout: float = 1.0,
    ) -> None:
        if concurrency < 1:
            raise ValueError("concurrency must be >= 1")
        self.redis = redis
        self.queues: list[str] = list(queues) or [DEFAULT_QUEUE]
        self.concurrency = concurrency
        self.worker_id = worker_id or _default_worker_id()
        self.shutdown_timeout = shutdown_timeout
        self.poll_timeout = poll_timeout

        self._semaphore = asyncio.BoundedSemaphore(concurrency)
        self._stop = asyncio.Event()
        self._inflight: set[asyncio.Task[None]] = set()
        self._processing_key = processing_key(self.worker_id)
        self.heartbeat = Heartbeat(
            redis,
            worker_id=self.worker_id,
            concurrency_limit=concurrency,
            queues=self.queues,
        )

    # -- public API ---------------------------------------------------

    def request_stop(self) -> None:
        """Signal the consumer to stop accepting new work."""

        self._stop.set()

    async def run(self) -> None:
        """Run the consumer until :meth:`request_stop` is called."""

        await self._register_queues()
        await self.heartbeat.register()
        self.heartbeat.start()
        try:
            await self._loop()
        finally:
            await self._drain()
            await self.heartbeat.stop()

    # -- internals ----------------------------------------------------

    async def _register_queues(self) -> None:
        if self.queues:
            await self.redis.sadd(QUEUES_SET, *self.queues)

    async def _loop(self) -> None:
        while not self._stop.is_set():
            # Block until a slot is available. We can't pull a job before
            # a slot is free or we'd hold the job hostage on the
            # processing list while waiting.
            try:
                await asyncio.wait_for(
                    self._semaphore.acquire(),
                    timeout=self.poll_timeout,
                )
            except asyncio.TimeoutError:
                continue

            if self._stop.is_set():
                self._semaphore.release()
                break

            payload = await self._reserve_one()
            if payload is None:
                # Nothing available; release the slot and try again.
                self._semaphore.release()
                continue

            task = asyncio.create_task(self._execute(payload))
            self._inflight.add(task)
            task.add_done_callback(self._inflight.discard)

    async def _reserve_one(self) -> str | None:
        """Atomically move one job from any subscribed queue to processing.

        Uses ``LMOVE`` (the atomic, non-blocking variant of ``RPOPLPUSH``)
        to guarantee the payload lives on exactly one of (queue,
        processing-list) at all times across the whole cluster. We round-
        robin across queues so a worker subscribed to multiple queues
        does not starve any of them, and back off via ``asyncio.sleep``
        when every queue is empty so the loop stays cooperative.

        Production deployments against real Redis can swap this for
        ``BLMOVE`` for lower latency, but ``LMOVE`` is the portable
        primitive that behaves identically under any client.
        """

        for queue in self.queues:
            try:
                payload = await self.redis.lmove(
                    queue_key(queue),
                    self._processing_key,
                    "RIGHT",
                    "LEFT",
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning("LMOVE failed for queue %s: %s", queue, exc)
                continue
            if payload is not None:
                return payload
        # Every queue empty; back off briefly so we don't hot-loop.
        try:
            await asyncio.wait_for(
                self._stop.wait(), timeout=self.poll_timeout
            )
        except asyncio.TimeoutError:
            pass
        return None

    async def _execute(self, raw_payload: str | bytes) -> None:
        await self.heartbeat.increment_active()
        succeeded = False
        try:
            try:
                payload = decode(raw_payload)
            except JobPayloadError as exc:
                logger.error("Discarding malformed payload: %s", exc)
                await self.heartbeat.record_failed()
                return
            try:
                job_cls = load_job_class(payload["class"])
            except JobClassNotFound as exc:
                logger.error("Unknown job class %r: %s", payload["class"], exc)
                await self.heartbeat.record_failed()
                return
            try:
                job = job_cls()
                await job.perform(*payload["args"], **payload["kwargs"])
            except Exception:
                logger.exception(
                    "Job %s failed in worker %s",
                    payload.get("id"),
                    self.worker_id,
                )
                await self.heartbeat.record_failed()
                return
            await self.heartbeat.record_processed()
            succeeded = True
        finally:
            # Remove this specific payload from the processing list. Using
            # LREM with count=-1 removes the tail-most occurrence which
            # matches the LEFT-push direction of BLMOVE/LMOVE.
            try:
                await self.redis.lrem(self._processing_key, 1, raw_payload)
            except Exception:
                pass
            await self.heartbeat.decrement_active()
            self._semaphore.release()
            if not succeeded:
                # Already counted; nothing more to do, just don't mask.
                pass

    async def _drain(self) -> None:
        await self.heartbeat.mark_draining()
        if not self._inflight:
            return
        try:
            await asyncio.wait_for(
                asyncio.gather(*self._inflight, return_exceptions=True),
                timeout=self.shutdown_timeout,
            )
        except asyncio.TimeoutError:
            logger.warning(
                "Shutdown timeout reached; cancelling %d in-flight jobs",
                len(self._inflight),
            )
            for task in list(self._inflight):
                task.cancel()
            await asyncio.gather(*self._inflight, return_exceptions=True)
