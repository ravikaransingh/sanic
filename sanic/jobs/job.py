"""Job base class and enqueue protocol."""

from __future__ import annotations

import json
import time
import uuid

from typing import Any, ClassVar

from sanic.jobs.keys import KeySchema


_REGISTRY: dict[str, type["SanicJob"]] = {}


def _job_name(cls: type) -> str:
    return f"{cls.__module__}.{cls.__qualname__}"


class SanicJob:
    """Subclass and implement :py:meth:`perform`.

    A job is identified across the wire by its fully-qualified class name
    (``module.ClassName``). The worker imports that name to resolve the
    class — meaning the worker process must have the job module on its
    PYTHONPATH, but it does NOT need to import the producer's Sanic app.
    """

    queue: ClassVar[str] = "default"

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)
        _REGISTRY[_job_name(cls)] = cls

    async def perform(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @classmethod
    async def perform_later(
        cls,
        redis: Any,
        *args: Any,
        queue: str | None = None,
        schema: KeySchema | None = None,
        **kwargs: Any,
    ) -> str:
        """Enqueue this job for asynchronous execution by a worker.

        Returns the job id. ``redis`` is a ``redis.asyncio.Redis`` client.
        """
        schema = schema or KeySchema()
        queue_name = queue or cls.queue
        job_id = uuid.uuid4().hex
        envelope = {
            "id": job_id,
            "job_class": _job_name(cls),
            "queue": queue_name,
            "args": list(args),
            "kwargs": kwargs,
            "enqueued_at": time.time(),
        }
        payload = json.dumps(envelope, separators=(",", ":"))
        # Pipeline so the queue registry and the enqueue happen in one
        # round-trip. LPUSH + BRPOPLPUSH gives us FIFO ordering.
        async with redis.pipeline(transaction=False) as pipe:
            pipe.sadd(schema.queues_set, queue_name)
            pipe.lpush(schema.queue(queue_name), payload)
            await pipe.execute()
        return job_id


def resolve_job_class(name: str) -> type[SanicJob]:
    """Resolve a job class from its registered name, importing if needed."""
    if name in _REGISTRY:
        return _REGISTRY[name]
    # Lazy import: producer may register jobs in a module the worker
    # hasn't imported yet.
    module_path, _, qualname = name.rpartition(".")
    if not module_path:
        raise LookupError(f"Cannot resolve job class {name!r}")
    import importlib

    module = importlib.import_module(module_path)
    obj: Any = module
    for part in qualname.split("."):
        obj = getattr(obj, part)
    if name not in _REGISTRY:
        raise LookupError(f"{name!r} did not register as a SanicJob subclass")
    return _REGISTRY[name]
