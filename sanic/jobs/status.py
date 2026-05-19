"""``python -m sanic.jobs.status`` - CLI telemetry tool.

Prints a JSON document describing the cluster state, suitable for piping
into ``jq`` or for being consumed by a future dashboard UI. The schema is
defined in :mod:`sanic.jobs.monitor`.
"""

from __future__ import annotations

import argparse
import asyncio
import json

from typing import Any

from .monitor import collect_status


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sanic-jobs",
        description="Print Sanic Jobs cluster telemetry as JSON.",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Emit a JSON status document (default action).",
    )
    parser.add_argument(
        "--redis-url",
        type=str,
        default="redis://localhost:6379/0",
        help="Redis connection URL.",
    )
    parser.add_argument(
        "--pretty",
        action="store_true",
        help="Pretty-print the JSON output.",
    )
    return parser


async def _gather(
    args: argparse.Namespace, redis: Any | None = None
) -> dict[str, Any]:
    own_redis = redis is None
    if redis is None:
        from redis import asyncio as redis_asyncio

        redis = redis_asyncio.from_url(args.redis_url, decode_responses=True)
    try:
        return await collect_status(redis)
    finally:
        if own_redis:
            try:
                await redis.aclose()
            except AttributeError:
                close = getattr(redis, "close", None)
                if close is not None:
                    result = close()
                    if asyncio.iscoroutine(result):
                        await result


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    # --status is the implicit default; the flag is accepted for parity
    # with the spec but doesn't gate execution.
    payload = asyncio.run(_gather(args))
    indent = 2 if args.pretty else None
    print(json.dumps(payload, indent=indent, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
