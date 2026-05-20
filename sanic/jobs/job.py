"""Base class for jobs producers enqueue and workers execute."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, ClassVar

from .keys import DEFAULT_NAMESPACE, KeySchema
from .serializer import class_path, dumps, make_envelope


if TYPE_CHECKING:
    from redis.asyncio import Redis


class SanicJob:
    """Subclass and override :meth:`perform` to define a job.

    ``perform`` may be ``async def`` or a plain ``def``; the worker awaits
    coroutines and offloads sync callables to the default executor so a
    blocking job cannot stall the asyncio loop. Override ``queue`` on the
    subclass to route to a non-default queue.
    """

    queue: ClassVar[str] = "default"

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        self.args = args
        self.kwargs = kwargs

    async def perform(self, *args: Any, **kwargs: Any) -> Any:
        raise NotImplementedError

    @classmethod
    async def perform_later(
        cls,
        redis: "Redis",
        *args: Any,
        namespace: str = DEFAULT_NAMESPACE,
        queue: str | None = None,
        **kwargs: Any,
    ) -> str:
        """Enqueue this job for asynchronous execution.

        Returns the generated job id. Uses RPUSH so workers can pop
        FIFO with BLMOVE from the left side.
        """
        keys = KeySchema(namespace)
        q = queue or cls.queue
        envelope = make_envelope(class_path(cls), q, args, kwargs)
        payload = dumps(envelope)

        pipe = redis.pipeline(transaction=False)
        pipe.sadd(keys.queues_set(), q)
        pipe.rpush(keys.queue(q), payload)
        await pipe.execute()
        return envelope["id"]
