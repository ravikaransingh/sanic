"""``SanicJob`` base class.

Users subclass :class:`SanicJob` and implement an async ``perform`` method.
Calling ``MyJob.perform_later(redis, *args, **kwargs)`` serializes the call
and pushes it onto a Redis list; a worker process later pops it and invokes
``perform`` on a freshly-constructed instance.
"""

from __future__ import annotations

import importlib

from typing import Any, ClassVar

from .constants import DEFAULT_QUEUE, QUEUES_SET, queue_key
from .exceptions import JobClassNotFound
from .serializer import encode


class SanicJob:
    """Base class for asynchronous, Redis-backed background jobs."""

    #: Override on a subclass to route a job to a non-default queue.
    queue: ClassVar[str] = DEFAULT_QUEUE

    async def perform(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError(
            "Subclasses of SanicJob must implement async perform()."
        )

    @classmethod
    def job_class_path(cls) -> str:
        return f"{cls.__module__}:{cls.__qualname__}"

    @classmethod
    async def perform_later(
        cls,
        redis: Any,
        *args: Any,
        queue: str | None = None,
        **kwargs: Any,
    ) -> str:
        """Enqueue this job for asynchronous execution.

        ``redis`` is an instance of ``redis.asyncio.Redis``. Returns the new
        job id so callers can correlate it with telemetry later.
        """

        target_queue = queue or cls.queue
        payload = encode(
            cls.job_class_path(),
            args,
            kwargs,
            queue=target_queue,
        )
        # SADD + LPUSH is not atomic but it is idempotent: at worst the
        # queue's name is repeatedly added to the discovery set.
        await redis.sadd(QUEUES_SET, target_queue)
        await redis.lpush(queue_key(target_queue), payload)
        import json

        return json.loads(payload)["id"]


def load_job_class(path: str) -> type[SanicJob]:
    """Import a job class given a ``module:Qualname`` path."""

    if ":" not in path:
        raise JobClassNotFound(
            f"Invalid job class path {path!r} (expected 'module:Class')"
        )
    module_name, qualname = path.split(":", 1)
    try:
        module = importlib.import_module(module_name)
    except ImportError as exc:
        raise JobClassNotFound(
            f"Could not import module {module_name!r}: {exc}"
        ) from exc
    obj: Any = module
    for part in qualname.split("."):
        try:
            obj = getattr(obj, part)
        except AttributeError as exc:
            raise JobClassNotFound(
                f"Could not resolve {qualname!r} in {module_name!r}"
            ) from exc
    if not isinstance(obj, type) or not issubclass(obj, SanicJob):
        raise JobClassNotFound(
            f"{path!r} is not a SanicJob subclass"
        )
    return obj
