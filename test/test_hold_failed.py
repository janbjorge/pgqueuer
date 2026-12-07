"""Tests for holding failed jobs via on_failure='hold'."""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.core.applications import PgQueuer
from pgqueuer.core.executors import DatabaseRetryEntrypointExecutor
from pgqueuer.core.qm import QueueManager
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.models import Job
from pgqueuer.domain.types import JobId, QueueEntrypoint, QueueExecutionMode, QueueManagerId
from pgqueuer.ports.repository import EntrypointExecutionParameter
from pgqueuer.queries import Queries


def ep() -> EntrypointExecutionParameter:
    return EntrypointExecutionParameter(0)


# ---------------------------------------------------------------------------
# InMemory: log_jobs partitions correctly
# ---------------------------------------------------------------------------


async def test_inmemory_requeue_resets_attempts(queries: InMemoryQueries) -> None:
    """Re-queued jobs have attempts reset to 0."""
    await queries.enqueue("ep", b"payload", priority=1)
    qm_id = QueueManagerId(uuid.uuid4())
    jobs = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )
    job = jobs[0]

    # Simulate a few retries then hold; only the worker holding the job can retry it.
    for _ in range(2):
        await queries.retry_job(job, timedelta(0), None)
        (job,) = await queries.dequeue(
            10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
        )
    assert job.attempts == 2

    await queries.log_jobs([(job, "failed", None)])
    await queries.requeue_jobs([job.id])

    jobs3 = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )
    assert jobs3[0].attempts == 0


async def test_inmemory_requeue_ignores_non_failed(queries: InMemoryQueries) -> None:
    """requeue_jobs leaves a picked job picked."""
    await queries.enqueue("ep", b"payload", priority=1)
    qm_id = QueueManagerId(uuid.uuid4())
    jobs = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )
    await queries.requeue_jobs([jobs[0].id])
    assert [(s.status, s.count) for s in await queries.queue_size()] == [("picked", 1)]


async def test_inmemory_list_failed_ordered_by_created(queries: InMemoryQueries) -> None:
    """list_failed_jobs returns jobs ordered by created DESC."""
    for i in range(3):
        await queries.enqueue("ep", f"job-{i}".encode(), priority=1)

    qm_id = QueueManagerId(uuid.uuid4())
    jobs = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )
    for j in jobs:
        await queries.log_jobs([(j, "failed", None)])

    failed = await queries.list_failed_jobs()
    assert len(failed) == 3
    # Most recently created first
    assert failed[0].created >= failed[1].created >= failed[2].created


async def test_inmemory_list_failed_respects_limit(queries: InMemoryQueries) -> None:
    """list_failed_jobs respects the limit parameter."""
    for i in range(5):
        await queries.enqueue("ep", f"job-{i}".encode(), priority=1)

    qm_id = QueueManagerId(uuid.uuid4())
    jobs = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )
    for j in jobs:
        await queries.log_jobs([(j, "failed", None)])

    failed = await queries.list_failed_jobs(limit=2)
    assert len(failed) == 2


# ---------------------------------------------------------------------------
# Integration: PgQueuer with on_failure="hold"
# ---------------------------------------------------------------------------


async def test_requeue_resets_attempts_postgres(apgdriver: AsyncpgDriver) -> None:
    """Re-queued jobs have attempts reset to 0 in Postgres."""
    queries = Queries(apgdriver)
    pgq = PgQueuer(apgdriver)

    @pgq.entrypoint(
        "retry_hold_test",
        on_failure="hold",
        executor_factory=lambda params: DatabaseRetryEntrypointExecutor(
            parameters=params,
            max_attempts=2,
            initial_delay=timedelta(seconds=0),
        ),
    )
    async def handler(job: Job) -> None:
        raise RuntimeError("always fails")

    await queries.enqueue("retry_hold_test", b"payload", priority=1)

    async with asyncio.timeout(10):
        await pgq.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    failed = await queries.list_failed_jobs()
    assert len(failed) == 1
    assert failed[0].attempts > 0

    await queries.requeue_jobs([failed[0].id])

    # The job is back in queue; dequeue and check attempts
    pgq2 = PgQueuer(apgdriver)
    attempts_seen: list[int] = []

    @pgq2.entrypoint("retry_hold_test", on_failure="hold")
    async def handler2(job: Job) -> None:
        attempts_seen.append(job.attempts)
        raise RuntimeError("fails again")

    async with asyncio.timeout(10):
        await pgq2.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    assert attempts_seen[0] == 0


async def test_database_retry_executor_then_hold(apgdriver: AsyncpgDriver) -> None:
    """DatabaseRetryEntrypointExecutor retries N times, then holds on terminal failure."""
    queries = Queries(apgdriver)
    pgq = PgQueuer(apgdriver)

    call_count = 0

    @pgq.entrypoint(
        "retry_then_hold",
        on_failure="hold",
        executor_factory=lambda params: DatabaseRetryEntrypointExecutor(
            parameters=params,
            max_attempts=2,
            initial_delay=timedelta(seconds=0),
        ),
    )
    async def handler(job: Job) -> None:
        nonlocal call_count
        call_count += 1
        raise RuntimeError("always fails")

    await queries.enqueue("retry_then_hold", b"payload", priority=1)

    async with asyncio.timeout(10):
        await pgq.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    # Should have been called 3 times: attempt 0, 1, 2 (max_attempts=2 means retry twice)
    assert call_count == 3

    failed = await queries.list_failed_jobs()
    assert len(failed) == 1
    assert failed[0].entrypoint == "retry_then_hold"
    assert failed[0].payload == b"payload"


# ---------------------------------------------------------------------------
# Integration: failed job releases dedupe_key (PostgreSQL)
# ---------------------------------------------------------------------------


async def test_pg_failed_releases_dedupe_key(apgdriver: AsyncpgDriver) -> None:
    """A held/failed job must release its dedupe_key so a new job can be enqueued."""
    queries = Queries(apgdriver)
    pgq = PgQueuer(apgdriver)

    @pgq.entrypoint("dedupe_hold", on_failure="hold")
    async def handler(job: Job) -> None:
        raise RuntimeError("fail")

    await queries.enqueue("dedupe_hold", b"first", priority=1, dedupe_key="dk1")

    async with asyncio.timeout(10):
        await pgq.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    failed = await queries.list_failed_jobs()
    assert len(failed) == 1

    # A new job with the same dedupe_key should succeed because the failed job
    # is excluded from the unique index (status IN ('queued', 'picked')).
    ids = await queries.enqueue("dedupe_hold", b"second", priority=1, dedupe_key="dk1")
    assert len(ids) == 1


async def test_inmemory_requeue_clears_cancel_requested(queries: InMemoryQueries) -> None:
    """Re-queuing a failed job that had cancel_requested set clears it so it executes."""
    await queries.enqueue("ep", b"payload", priority=1)
    qm_id = QueueManagerId(uuid.uuid4())
    (job,) = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )

    await queries.mark_job_as_cancelled([job.id])
    picked_row = await queries.queue_job_by_id(job.id)
    assert picked_row is not None
    assert picked_row.cancel_requested is not None

    await queries.log_jobs([(job, "failed", None)])
    await queries.requeue_jobs([job.id])

    requeued = await queries.queue_job_by_id(job.id)
    assert requeued is not None

    qm = QueueManager(queries)
    ran: list[JobId] = []

    @qm.entrypoint("ep")
    async def handler(j: Job) -> None:
        ran.append(j.id)

    async with asyncio.timeout(5):
        await qm.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    status = await queries.job_status([job.id])
    assert (requeued.cancel_requested, ran, status) == (
        None,
        [job.id],
        [(job.id, "successful")],
    )


async def test_requeue_clears_cancel_requested_postgres(apgdriver: AsyncpgDriver) -> None:
    """Re-queuing a failed job in Postgres clears cancel_requested so it executes."""
    queries = Queries(apgdriver)
    await queries.enqueue("ep", b"payload", priority=1)
    qm_id = QueueManagerId(uuid.uuid4())
    (job,) = await queries.dequeue(
        10, {QueueEntrypoint("ep"): ep()}, qm_id, None, heartbeat_timeout=timedelta(seconds=30)
    )

    await queries.mark_job_as_cancelled([job.id])
    picked_row = await queries.queue_job_by_id(job.id)
    assert picked_row is not None
    assert picked_row.cancel_requested is not None

    await queries.log_jobs([(job, "failed", None)])
    await queries.requeue_jobs([job.id])

    requeued = await queries.queue_job_by_id(job.id)
    assert requeued is not None

    qm = QueueManager(queries)
    ran: list[JobId] = []

    @qm.entrypoint("ep")
    async def handler(j: Job) -> None:
        ran.append(j.id)

    async with asyncio.timeout(5):
        await qm.run(dequeue_timeout=timedelta(seconds=0.1), mode=QueueExecutionMode.drain)

    status = await queries.job_status([job.id])
    assert (requeued.cancel_requested, ran, status) == (
        None,
        [job.id],
        [(job.id, "successful")],
    )
