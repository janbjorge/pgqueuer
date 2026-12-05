from __future__ import annotations

import asyncio
import logging
import os
from datetime import timedelta

import pytest

from pgqueuer.core.qm import QueueManager
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.types import QueueExecutionMode
from pgqueuer.models import Job, JobId, TracebackRecord
from pgqueuer.queries import Queries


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
