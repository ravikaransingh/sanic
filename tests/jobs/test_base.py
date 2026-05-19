"""Unit tests for :class:`SanicJob` and the JSON serializer."""

from __future__ import annotations

import asyncio
import json

import pytest

from sanic.jobs import SanicJob, load_job_class
from sanic.jobs.constants import QUEUES_SET, queue_key
from sanic.jobs.exceptions import JobClassNotFound, JobPayloadError
from sanic.jobs.serializer import decode, encode

from tests.jobs.jobs_module import EchoJob


def test_serializer_round_trip():
    raw = encode(
        "tests.jobs.jobs_module:EchoJob",
        (1, "two"),
        {"k": "v"},
        queue="default",
    )
    payload = decode(raw)
    assert payload["class"] == "tests.jobs.jobs_module:EchoJob"
    assert payload["args"] == [1, "two"]
    assert payload["kwargs"] == {"k": "v"}
    assert payload["queue"] == "default"
    assert "id" in payload and "enqueued_at" in payload


def test_serializer_rejects_garbage():
    with pytest.raises(JobPayloadError):
        decode("not json")
    with pytest.raises(JobPayloadError):
        decode(json.dumps([1, 2]))
    with pytest.raises(JobPayloadError):
        decode(json.dumps({"id": "x"}))


def test_load_job_class_round_trip():
    cls = load_job_class("tests.jobs.jobs_module:EchoJob")
    assert cls is EchoJob


def test_load_job_class_rejects_non_jobs():
    with pytest.raises(JobClassNotFound):
        load_job_class("no_colon_path")
    with pytest.raises(JobClassNotFound):
        load_job_class("nonexistent_module:Thing")
    with pytest.raises(JobClassNotFound):
        load_job_class("json:JSONDecoder")  # real class, not a SanicJob


def test_perform_later_enqueues_to_redis(fake_redis):
    async def run():
        job_id = await EchoJob.perform_later(fake_redis, hello="world")
        # Discovery set records the queue.
        members = await fake_redis.smembers(QUEUES_SET)
        assert "default" in {m if isinstance(m, str) else m.decode() for m in members}
        depth = await fake_redis.llen(queue_key("default"))
        assert depth == 1
        raw = await fake_redis.lindex(queue_key("default"), 0)
        payload = decode(raw)
        assert payload["id"] == job_id
        assert payload["class"] == "tests.jobs.jobs_module:EchoJob"
        assert payload["kwargs"] == {"hello": "world"}

    asyncio.run(run())


def test_perform_later_respects_queue_override(fake_redis):
    async def run():
        await EchoJob.perform_later(fake_redis, queue="priority", hello="q")
        members = {
            (m if isinstance(m, str) else m.decode())
            for m in await fake_redis.smembers(QUEUES_SET)
        }
        assert members == {"priority"}
        assert await fake_redis.llen(queue_key("priority")) == 1

    asyncio.run(run())


def test_sanicjob_perform_is_abstract():
    class _BadJob(SanicJob):
        pass

    async def run():
        with pytest.raises(NotImplementedError):
            await _BadJob().perform()

    asyncio.run(run())
