"""``python -m sanic.jobs.worker`` - standalone worker entrypoint.

The worker is intentionally independent of the Sanic HTTP server: it does
not bind a port, register routes, or import the application package. It
just connects to Redis, consumes jobs, and writes heartbeats.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal

from typing import Any

from .constants import DEFAULT_QUEUE
from .consumer import Consumer


logger = logging.getLogger("sanic.jobs.worker")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sanic-jobs-worker",
        description="Run a Sanic Jobs Redis-backed worker.",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=5,
        help="Maximum number of jobs executed concurrently (default: 5).",
    )
    parser.add_argument(
        "--queues",
        type=str,
        default=DEFAULT_QUEUE,
        help=(
            "Comma-separated list of queues this worker subscribes to "
            f"(default: {DEFAULT_QUEUE})."
        ),
    )
    parser.add_argument(
        "--redis-url",
        type=str,
        default="redis://localhost:6379/0",
        help="Redis connection URL.",
    )
    parser.add_argument(
        "--worker-id",
        type=str,
        default=None,
        help="Stable worker identifier (defaults to <hostname>-<rand>).",
    )
    parser.add_argument(
        "--shutdown-timeout",
        type=float,
        default=30.0,
        help="Seconds to wait for in-flight jobs to finish on shutdown.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        help="Python logging level (DEBUG, INFO, WARNING, ERROR).",
    )
    return parser


async def _run(args: argparse.Namespace, redis: Any | None = None) -> None:
    """Run the worker until interrupted. ``redis`` is injectable for tests."""

    own_redis = redis is None
    if redis is None:
        from redis import asyncio as redis_asyncio

        redis = redis_asyncio.from_url(args.redis_url, decode_responses=True)

    queues = [q.strip() for q in args.queues.split(",") if q.strip()]
    consumer = Consumer(
        redis,
        queues=queues,
        concurrency=args.concurrency,
        worker_id=args.worker_id,
        shutdown_timeout=args.shutdown_timeout,
    )

    loop = asyncio.get_running_loop()
    install_signals = True
    try:
        loop.add_signal_handler(signal.SIGINT, consumer.request_stop)
        loop.add_signal_handler(signal.SIGTERM, consumer.request_stop)
    except (NotImplementedError, RuntimeError):
        install_signals = False

    try:
        await consumer.run()
    finally:
        if install_signals:
            try:
                loop.remove_signal_handler(signal.SIGINT)
                loop.remove_signal_handler(signal.SIGTERM)
            except (NotImplementedError, RuntimeError):
                pass
        if own_redis:
            try:
                await redis.aclose()
            except AttributeError:
                # redis < 5 used .close()
                close = getattr(redis, "close", None)
                if close is not None:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        asyncio.run(_run(args))
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
