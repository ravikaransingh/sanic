"""Command-line entry points for the job engine.

Two subcommands::

    python -m sanic.jobs worker --concurrency 10 --queues default,heavy
    python -m sanic.jobs status [--namespace sanic_jobs]

The worker subcommand intentionally does NOT start a Sanic HTTP listener
— it is a pure asyncio consumer suitable for deploying on a node that
serves no web traffic.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib
import json
import logging
import sys

from typing import Sequence

from sanic.jobs.keys import KeySchema
from sanic.jobs.telemetry import collect_status
from sanic.jobs.worker import Worker, WorkerConfig


def _split_csv(value: str) -> list[str]:
    return [v.strip() for v in value.split(",") if v.strip()]


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sanic-jobs",
        description="Redis-backed background job engine for Sanic.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    w = sub.add_parser("worker", help="Run a worker consumer.")
    w.add_argument("--redis-url", default="redis://localhost:6379/0")
    w.add_argument("--concurrency", type=int, default=5)
    w.add_argument(
        "--queues",
        default="default",
        help="Comma-separated queue names in priority order.",
    )
    w.add_argument("--worker-id", default=None)
    w.add_argument("--heartbeat-interval", type=float, default=5.0)
    w.add_argument("--shutdown-timeout", type=float, default=25.0)
    w.add_argument("--namespace", default="sanic_jobs")
    w.add_argument(
        "--import",
        dest="imports",
        action="append",
        default=[],
        help="Module(s) to import so job classes register before"
        " consumption (repeatable).",
    )
    w.add_argument("--log-level", default="INFO")

    s = sub.add_parser("status", help="Emit current telemetry as JSON.")
    s.add_argument("--redis-url", default="redis://localhost:6379/0")
    s.add_argument("--namespace", default="sanic_jobs")
    s.add_argument("--indent", type=int, default=2)

    return parser


async def _run_worker(args: argparse.Namespace) -> int:
    for module_path in args.imports:
        importlib.import_module(module_path)

    config = WorkerConfig(
        redis_url=args.redis_url,
        concurrency=args.concurrency,
        queues=_split_csv(args.queues) or ["default"],
        worker_id=args.worker_id,
        heartbeat_interval=args.heartbeat_interval,
        shutdown_timeout=args.shutdown_timeout,
        namespace=args.namespace,
    )
    worker = Worker(config)
    worker.install_signal_handlers()
    await worker.run()
    return 0


async def _run_status(args: argparse.Namespace) -> int:
    import redis.asyncio as redis_async

    redis = redis_async.from_url(args.redis_url, decode_responses=True)
    try:
        doc = await collect_status(redis, KeySchema(namespace=args.namespace))
    finally:
        try:
            await redis.aclose()
        except AttributeError:  # pragma: no cover - older redis-py
            await redis.close()
    json.dump(doc, sys.stdout, indent=args.indent, sort_keys=True)
    sys.stdout.write("\n")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    if args.command == "worker":
        logging.basicConfig(
            level=getattr(logging, args.log_level.upper(), logging.INFO),
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
        return asyncio.run(_run_worker(args))
    elif args.command == "status":
        return asyncio.run(_run_status(args))
    parser.error(f"unknown command: {args.command}")
    return 2  # pragma: no cover


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
