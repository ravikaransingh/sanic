"""Command-line monitor: ``python -m sanic.jobs.monitor --status``.

Prints the telemetry collector's JSON snapshot. Intentionally tiny — it is
just an adapter from CLI flags to :func:`telemetry.collect_status`. A web
dashboard would import :mod:`sanic.jobs.telemetry` directly instead.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from contextlib import suppress

from redis.asyncio import Redis

from .keys import DEFAULT_NAMESPACE
from .telemetry import collect_status


async def _run(redis_url: str, namespace: str, indent: int | None) -> int:
    redis = Redis.from_url(redis_url, decode_responses=True)
    try:
        snapshot = await collect_status(redis, namespace=namespace)
    finally:
        with suppress(Exception):
            await redis.aclose()
    json.dump(snapshot, sys.stdout, indent=indent, sort_keys=True)
    sys.stdout.write("\n")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="sanic-jobs", description="Sanic distributed jobs monitor."
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Emit current cluster status as JSON.",
    )
    parser.add_argument(
        "--redis",
        default=os.environ.get(
            "SANIC_JOBS_REDIS", "redis://127.0.0.1:6379/0"
        ),
    )
    parser.add_argument(
        "--namespace",
        default=os.environ.get("SANIC_JOBS_NAMESPACE", DEFAULT_NAMESPACE),
    )
    parser.add_argument(
        "--pretty",
        action="store_true",
        help="Pretty-print JSON with indent=2.",
    )
    args = parser.parse_args(argv)

    if not args.status:
        parser.error("must pass --status (no other actions are implemented)")

    return asyncio.run(
        _run(args.redis, args.namespace, 2 if args.pretty else None)
    )


if __name__ == "__main__":
    raise SystemExit(main())
