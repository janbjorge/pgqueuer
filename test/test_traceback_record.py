from __future__ import annotations

import asyncio
import json
import logging
import os
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from pgqueuer.core.qm import QueueManager
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.types import QueueExecutionMode
from pgqueuer.models import Job, JobId, TracebackRecord
from pgqueuer.queries import Queries


def test_timestamp() -> None:
    job_id: JobId = JobId(456)

    try:
        raise RuntimeError("Another test error")
    except Exception as exc:
        record: TracebackRecord = TracebackRecord.from_exception(exc, job_id)
    now: datetime = datetime.now(UTC)

    assert record.timestamp <= now
    diff: float = (now - record.timestamp).total_seconds()
    assert diff < 5  # Ensure the recorded timestamp is recent


def test_model_dump() -> None:
    job_id: JobId = JobId(789)
    additional: dict[str, object] = {"key": "value"}
    try:
        raise KeyError("Missing key")
    except Exception as exc:
        record: TracebackRecord = TracebackRecord.from_exception(exc, job_id, additional)
    record_dict: dict[str, Any] = record.model_dump()
    expected_keys: set[str] = {
        "job_id",
        "timestamp",
        "exception_type",
        "exception_message",
        "traceback",
        "additional_context",
    }
    assert set(record_dict.keys()) == expected_keys
    assert record_dict["job_id"] == job_id
    assert isinstance(record_dict["timestamp"], datetime)
    assert record_dict["additional_context"] == additional


def test_default_additional_context() -> None:
    job_id: JobId = JobId(1)
    try:
        raise Exception("Generic error")
    except Exception as exc:
        record: TracebackRecord = TracebackRecord.from_exception(exc, job_id)
    assert record.additional_context is None


def test_nul_is_spelled_out_wherever_it_appears() -> None:
    """jsonb cannot hold a NUL, so every string a record carries is free of it."""
    context: dict[str, object] = {
        "reason": "a\x00b",
        "nested": {"k\x00": ["c\x00d"]},
        "pair": ("e\x00f", 2),
        "n": 1,
    }
    try:
        raise ValueError("x\x00y")
    except Exception as exc:
        record = TracebackRecord.from_exception(exc, JobId(1), context)

    assert record.exception_message == "x\\x00y"
    assert "\x00" not in record.traceback
    assert "x\\x00y" in record.traceback
    assert record.additional_context == {
        "reason": "a\\x00b",
        "nested": {"k\\x00": ["c\\x00d"]},
        "pair": ("e\\x00f", 2),
        "n": 1,
    }
    assert "\\u0000" not in record.model_dump_json()


def test_lone_surrogate_is_spelled_out() -> None:
    """The JSON holds a lone surrogate as a backslash escape."""
    text = "open /tmp/\udcff"
    try:
        raise ValueError(text)
    except ValueError as exc:
        record = TracebackRecord.from_exception(exc, JobId(1), {"reason": text})

    dumped = json.loads(record.model_dump_json())

    assert dumped["exception_message"] == "open /tmp/\\udcff"
    assert dumped["additional_context"] == {"reason": "open /tmp/\\udcff"}
    assert "open /tmp/\\udcff" in dumped["traceback"]


async def test_lone_surrogate_does_not_hold_back_the_job_end(
    apgdriver: AsyncpgDriver,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A lone surrogate in an error text does not stop the log write."""
    # pytest-xdist cannot send a lone surrogate in a captured log line to the main process.
    caplog.set_level(logging.CRITICAL, logger="pgqueuer")
    queries = Queries(apgdriver)
    qm = QueueManager(queries)

    @qm.entrypoint("ep")
    async def ep(job: Job) -> None:
        raise ValueError("open " + os.fsdecode(b"/tmp/\xff"))

    (job_id,) = await queries.enqueue("ep", None)
    async with asyncio.timeout(10):
        await qm.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    assert [entry.status for entry in await queries.job_log_history(job_id)] == [
        "queued",
        "picked",
        "exception",
    ]
    assert qm.unwritten_job_logs == []


def test_exception_whose_str_raises_still_makes_a_record() -> None:
    class BrokenError(Exception):
        def __str__(self) -> str:
            raise AttributeError("no such field")

    record = TracebackRecord.from_exception(BrokenError(), JobId(1))

    assert record.exception_message == "<exception str() failed>"


def test_exception_that_cannot_be_formatted_still_makes_a_record(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Python cannot format, for example, a SyntaxError whose offset is not a number."""

    def raising(*_: object) -> list[str]:
        raise TypeError("'>' not supported")

    # Logfire replaces this function with one that never raises, so make it raise here.
    monkeypatch.setattr("traceback.format_exception", raising)
    try:
        raise SyntaxError("bad template")
    except SyntaxError as exc:
        record = TracebackRecord.from_exception(exc, JobId(1))

    assert record.exception_type == "SyntaxError"
    assert "test_exception_that_cannot_be_formatted_still_makes_a_record" in record.traceback
