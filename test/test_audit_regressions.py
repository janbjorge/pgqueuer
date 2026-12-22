"""Regression tests for defects found in the October 2026 code audit.

Each test pins one defect and names its issue. Until the fix lands the test
is a strict xfail, so a fix that makes it pass fails the run until the
marker is removed.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import timedelta
from typing import cast

import asyncpg
import pytest

from pgqueuer.adapters.inmemory.jobs import job_status_rank
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.schema.declaration import target
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import (
    JOB_STATUS,
    QueueEntrypoint,
    QueueManagerId,
)
from pgqueuer.ports.repository import EntrypointExecutionParameter
from pgqueuer.queries import Queries


async def test_eligible_probe_and_dequeue_agree_at_execute_after_now(dsn: str) -> None:
    """A job due exactly at NOW() is either eligible and dequeued, or neither."""
    connection = await asyncpg.connect(dsn)
    try:
        queries = Queries(AsyncpgDriver(connection))
        # NOW() is fixed for the whole transaction, so execute_after == NOW() holds.
        async with connection.transaction():
            await queries.enqueue("ep", None)
            eligible = await queries.eligible_queued_work([QueueEntrypoint("ep")])
            picked = await queries.dequeue(
                10,
                {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)},
                QueueManagerId(uuid.uuid4()),
                None,
                heartbeat_timeout=timedelta(seconds=30),
            )
            assert (eligible > 0) == (len(picked) > 0)
    finally:
        await connection.close()


@pytest.mark.parametrize("retry", [False, True], ids=["requeue", "retry"])
async def test_requeued_and_retried_jobs_notify_listeners(
    dsn: str, apgdriver: AsyncpgDriver, retry: bool
) -> None:
    """Requeued or retried work may be due now, so an idle worker must hear about it."""
    queries = Queries(apgdriver)
    channel = queries.qbq.settings.channel
    operations: asyncio.Queue[str] = asyncio.Queue()

    def on_notify(_conn: object, _pid: int, _channel: str, payload: object) -> None:
        assert isinstance(payload, str)
        operations.put_nowait(json.loads(payload)["operation"])

    async def heard_until_marker(marker: str) -> list[str]:
        # Notifications arrive in commit order, so a marker sent after a
        # statement arrives after everything that statement emitted.
        await apgdriver.execute(
            "SELECT pg_notify($1, $2)", channel, json.dumps({"operation": marker})
        )
        heard: list[str] = []
        while (operation := await asyncio.wait_for(operations.get(), timeout=5)) != marker:
            heard.append(operation)
        return heard

    listener = await asyncpg.connect(dsn)
    try:
        await listener.add_listener(channel, on_notify)
        await queries.enqueue("ep", None)
        # The listener works: the enqueue INSERT is heard.
        assert await heard_until_marker("after-enqueue") == ["insert"]

        (job,) = await queries.dequeue(
            10,
            {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)},
            QueueManagerId(uuid.uuid4()),
            None,
            heartbeat_timeout=timedelta(seconds=30),
        )
        if not retry:
            await queries.log_jobs([(job, "failed", None)])
        await heard_until_marker("before-requeue")

        if retry:
            await queries.retry_job(job, timedelta(0), None)
        else:
            await queries.requeue_jobs([job.id])

        # Requeue is an upsert, so the trigger also announces an insert.
        expected = ["update"] if retry else ["insert", "update"]
        assert await heard_until_marker("after-requeue") == expected
    finally:
        await listener.close()


def test_inmemory_status_rank_follows_the_postgres_enum() -> None:
    """In-memory sorts statuses the way PostgreSQL sorts pgqueuer_status."""
    (status_enum,) = target(DBSettings()).enums

    labels = list(cast(tuple[JOB_STATUS, ...], status_enum.labels))

    assert sorted(labels, key=job_status_rank) == labels
