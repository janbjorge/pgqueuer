"""A worker whose job was re-picked after a heartbeat timeout must not resolve it (#956)."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
from typing import Any, NamedTuple

import pytest

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.adapters.persistence.queries import Queries
from pgqueuer.core import tm
from pgqueuer.core.qm import QueueManager
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.models import Job
from pgqueuer.domain.types import (
    JOB_STATUS,
    JobId,
    QueueEntrypoint,
    QueueExecutionMode,
    QueueManagerId,
)
from pgqueuer.ports.repository import EntrypointExecutionParameter, QueueRepositoryPort

Stall = Callable[[Job], Awaitable[None]]


class Takeover(NamedTuple):
    stale: Job
    current: Job


async def dequeue_as(queries: QueueRepositoryPort, queue_manager_id: QueueManagerId) -> list[Job]:
    return await queries.dequeue(
        batch_size=1,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(concurrency_limit=0)},
        queue_manager_id=queue_manager_id,
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )


async def take_over(queries: QueueRepositoryPort, stall: Stall) -> Takeover:
    """Worker A picks the job, stalls past the heartbeat timeout, worker B re-picks it."""
    await queries.enqueue(["ep"], [None], [0])
    (stale,) = await dequeue_as(queries, QueueManagerId(uuid.uuid4()))
    await stall(stale)
    (current,) = await dequeue_as(queries, QueueManagerId(uuid.uuid4()))
    assert current.id == stale.id
    assert current.queue_manager_id != stale.queue_manager_id
    return Takeover(stale=stale, current=current)


async def take_over_in_postgres(queries: Queries, apgdriver: AsyncpgDriver) -> Takeover:
    async def stall(job: Job) -> None:
        # Backdating the heartbeat stands in for worker A stalling past heartbeat_timeout.
        await apgdriver.execute(
            f"""
            UPDATE {queries.qbq.qualified.queue_table}
            SET heartbeat = NOW() - interval '1 hour'
            WHERE id = $1
            """,
            job.id,
        )

    return await take_over(queries, stall)


async def take_over_in_memory(queries: InMemoryQueries) -> Takeover:
    async def stall(job: Job) -> None:
        queries.jobs[int(job.id)].heartbeat = datetime(2000, 1, 1, tzinfo=UTC)

    return await take_over(queries, stall)


async def queue_rows(
    queries: Queries, apgdriver: AsyncpgDriver, job: Job
) -> list[dict[str, object]]:
    return await apgdriver.fetch(
        f"""
        SELECT status, queue_manager_id
        FROM {queries.qbq.qualified.queue_table}
        WHERE id = $1
        """,
        job.id,
    )


def in_memory_rows(queries: InMemoryQueries, job: Job) -> list[dict[str, object]]:
    row = queries.jobs.get(int(job.id))
    if row is None:
        return []
    return [{"status": row.status, "queue_manager_id": row.queue_manager_id}]


async def log_statuses(queries: QueueRepositoryPort, job: Job) -> list[str]:
    return sorted(log.status for log in await queries.queue_log() if log.job_id == job.id)


@pytest.mark.parametrize("status", ["successful", "exception", "failed"])
async def test_stale_worker_cannot_resolve_a_job_another_worker_holds(
    apgdriver: AsyncpgDriver,
    status: JOB_STATUS,
) -> None:
    """A's late completion leaves B's claim and logs nothing for A."""
    queries = Queries(apgdriver)
    takeover = await take_over_in_postgres(queries, apgdriver)

    await queries.log_jobs([(takeover.stale, status, None)])

    assert await queue_rows(queries, apgdriver, takeover.current) == [
        {"status": "picked", "queue_manager_id": takeover.current.queue_manager_id}
    ]
    assert await log_statuses(queries, takeover.current) == ["picked", "picked", "queued"]


async def test_stale_worker_cannot_requeue_a_job_another_worker_holds(
    apgdriver: AsyncpgDriver,
) -> None:
    """A's late retry leaves B's claim, so a third worker cannot pick the job."""
    queries = Queries(apgdriver)
    takeover = await take_over_in_postgres(queries, apgdriver)

    await queries.retry_job(takeover.stale, timedelta(0), None)

    assert await queue_rows(queries, apgdriver, takeover.current) == [
        {"status": "picked", "queue_manager_id": takeover.current.queue_manager_id}
    ]
    assert await dequeue_as(queries, QueueManagerId(uuid.uuid4())) == []


@pytest.mark.parametrize("status", ["successful", "exception", "failed"])
async def test_in_memory_stale_worker_cannot_resolve_a_job_another_worker_holds(
    queries: InMemoryQueries,
    status: JOB_STATUS,
) -> None:
    """The in-memory adapter applies the same owner check as Postgres."""
    takeover = await take_over_in_memory(queries)

    await queries.log_jobs([(takeover.stale, status, None)])

    assert in_memory_rows(queries, takeover.current) == [
        {"status": "picked", "queue_manager_id": takeover.current.queue_manager_id}
    ]
    assert await log_statuses(queries, takeover.current) == ["picked", "picked", "queued"]


async def test_in_memory_stale_worker_cannot_requeue_a_job_another_worker_holds(
    queries: InMemoryQueries,
) -> None:
    """The in-memory adapter applies the same owner check as Postgres."""
    takeover = await take_over_in_memory(queries)

    await queries.retry_job(takeover.stale, timedelta(0), None)

    assert in_memory_rows(queries, takeover.current) == [
        {"status": "picked", "queue_manager_id": takeover.current.queue_manager_id}
    ]
    assert await dequeue_as(queries, QueueManagerId(uuid.uuid4())) == []


async def test_takeover_of_a_cancelled_job_does_not_run_it(apgdriver: AsyncpgDriver) -> None:
    """A cancel sent after the worker died stops the job when another worker takes it (#1088)."""
    queries = Queries(apgdriver)
    (job_id,) = await queries.enqueue(["ep"], [None], [0])
    await dequeue_as(queries, QueueManagerId(uuid.uuid4()))
    await queries.mark_job_as_cancelled([job_id])
    await apgdriver.execute(
        f"UPDATE {queries.qbq.qualified.queue_table} SET heartbeat = NOW() - interval '1 hour'"
    )
    qm = QueueManager(queries)
    ran = list[JobId]()

    @qm.entrypoint("ep")
    async def handler(job: Job) -> None:
        ran.append(job.id)

    await qm.run(mode=QueueExecutionMode.drain, dequeue_timeout=timedelta(seconds=1))

    assert ran == []
    assert await queries.job_status([job_id]) == [(job_id, "canceled")]


async def test_stale_recovery_bypasses_concurrency_limit(queries: InMemoryQueries) -> None:
    """Stale rows are recoverable even when picked count == concurrency_limit."""
    heartbeat_timeout = timedelta(milliseconds=20)
    serial = {QueueEntrypoint("ep"): EntrypointExecutionParameter(1)}

    await queries.enqueue("ep", b"x", priority=1)
    (leaked,) = await queries.dequeue(
        10, serial, QueueManagerId(uuid.uuid4()), None, heartbeat_timeout=heartbeat_timeout
    )

    await asyncio.sleep(heartbeat_timeout.total_seconds() * 3)

    jobs_b = await queries.dequeue(
        10, serial, QueueManagerId(uuid.uuid4()), None, heartbeat_timeout=heartbeat_timeout
    )
    assert [j.id for j in jobs_b] == [leaked.id]


async def stop_worker(
    qm: QueueManager,
    release: asyncio.Event,
    task: asyncio.Task[None],
) -> None:
    release.set()
    qm.shutdown.set()
    await task


async def test_stale_worker_heartbeat_does_not_refresh_taken_over_job_postgres(
    apgdriver: AsyncpgDriver,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Worker A's heartbeat must not refresh Worker B's claim after takeover."""
    queries = Queries(apgdriver)
    (job_id,) = await queries.enqueue(["ep"], [None], [0])

    started = asyncio.Event()
    release = asyncio.Event()
    qm_a = QueueManager(queries)

    @qm_a.entrypoint("ep")
    async def handler(job: Job) -> None:
        started.set()
        await release.wait()

    async with AsyncExitStack() as stack:
        worker_a = asyncio.create_task(
            qm_a.run(
                batch_size=1,
                max_concurrent_tasks=1,
                dequeue_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(milliseconds=300),
            )
        )
        stack.push_async_callback(stop_worker, qm_a, release, worker_a)

        async with asyncio.timeout(5):
            await started.wait()
        await asyncio.sleep(0.02)

        await apgdriver.execute(
            f"""
            UPDATE {queries.qbq.qualified.queue_table}
            SET heartbeat = NOW() - interval '1 hour'
            WHERE id = $1
            """,
            job_id,
        )

        worker_b = QueueManagerId(uuid.uuid4())
        (taken_over,) = await dequeue_as(queries, worker_b)
        assert taken_over.id == job_id
        assert taken_over.queue_manager_id == worker_b

        await apgdriver.execute(
            f"""
            UPDATE {queries.qbq.qualified.queue_table}
            SET heartbeat = NOW() - interval '1 hour'
            WHERE id = $1
            """,
            job_id,
        )
        row_before = await queries.queue_job_by_id(job_id)
        assert row_before is not None
        stale_heartbeat = row_before.heartbeat

        beat_after_takeover = asyncio.Event()
        original_update_heartbeat = queries.update_heartbeat

        async def spy_update_heartbeat(*args: Any, **kwargs: Any) -> None:
            await original_update_heartbeat(*args, **kwargs)
            beat_after_takeover.set()

        monkeypatch.setattr(queries, "update_heartbeat", spy_update_heartbeat)

        async with asyncio.timeout(5):
            await beat_after_takeover.wait()

        row_after = await queries.queue_job_by_id(job_id)
        assert row_after is not None
        assert row_after.queue_manager_id == worker_b
        assert row_after.heartbeat == stale_heartbeat

        recovered = await dequeue_as(queries, QueueManagerId(uuid.uuid4()))
        assert [j.id for j in recovered] == [job_id]


async def test_in_memory_stale_worker_heartbeat_does_not_refresh_taken_over_job(
    queries: InMemoryQueries,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """InMemory Worker A's heartbeat must not refresh Worker B's claim after takeover."""
    (job_id,) = await queries.enqueue(["ep"], [None], [0])

    started = asyncio.Event()
    release = asyncio.Event()
    qm_a = QueueManager(queries)

    @qm_a.entrypoint("ep")
    async def handler(job: Job) -> None:
        started.set()
        await release.wait()

    async with AsyncExitStack() as stack:
        worker_a = asyncio.create_task(
            qm_a.run(
                batch_size=1,
                max_concurrent_tasks=1,
                dequeue_timeout=timedelta(seconds=30),
                heartbeat_timeout=timedelta(milliseconds=300),
            )
        )
        stack.push_async_callback(stop_worker, qm_a, release, worker_a)

        async with asyncio.timeout(5):
            await started.wait()
        await asyncio.sleep(0.02)

        queries.jobs[int(job_id)].heartbeat = datetime(2000, 1, 1, tzinfo=UTC)

        worker_b = QueueManagerId(uuid.uuid4())
        (taken_over,) = await dequeue_as(queries, worker_b)
        assert taken_over.id == job_id
        assert taken_over.queue_manager_id == worker_b

        stale_heartbeat = datetime(2000, 1, 1, tzinfo=UTC)
        queries.jobs[int(job_id)].heartbeat = stale_heartbeat

        beat_after_takeover = asyncio.Event()
        original_update_heartbeat = queries.update_heartbeat

        async def spy_update_heartbeat(*args: Any, **kwargs: Any) -> None:
            await original_update_heartbeat(*args, **kwargs)
            beat_after_takeover.set()

        monkeypatch.setattr(queries, "update_heartbeat", spy_update_heartbeat)

        async with asyncio.timeout(5):
            await beat_after_takeover.wait()

        row_after = queries.jobs[int(job_id)]
        assert row_after.queue_manager_id == worker_b
        assert row_after.heartbeat == stale_heartbeat

        recovered = await dequeue_as(queries, QueueManagerId(uuid.uuid4()))
        assert [j.id for j in recovered] == [job_id]


async def dequeue_ep(
    queries: QueueRepositoryPort,
    queue_manager_id: QueueManagerId,
    budget: int | None = None,
    heartbeat_timeout: timedelta = timedelta(seconds=30),
) -> list[Job]:
    return await queries.dequeue(
        batch_size=1,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(concurrency_limit=0)},
        queue_manager_id=queue_manager_id,
        global_concurrency_limit=budget,
        heartbeat_timeout=heartbeat_timeout,
    )


@pytest.mark.parametrize("backend", ("postgres", "inmemory"))
async def test_own_stale_job_does_not_fill_the_worker_budget(
    backend: str, apgdriver: AsyncpgDriver, queries: InMemoryQueries
) -> None:
    """A claim whose response was lost stays picked; its worker must get it again."""
    repository = Queries(apgdriver) if backend == "postgres" else queries
    worker = QueueManagerId(uuid.uuid4())
    await repository.enqueue(["ep"], [None], [0])
    (lost,) = await dequeue_ep(repository, worker, budget=1)
    await asyncio.sleep(0.2)
    again = await dequeue_ep(repository, worker, budget=1, heartbeat_timeout=timedelta(seconds=0.1))
    assert [job.id for job in again] == [lost.id]


@pytest.mark.parametrize("backend", ("postgres", "inmemory"))
async def test_resent_retry_leaves_the_next_attempt_running(
    backend: str, apgdriver: AsyncpgDriver, queries: InMemoryQueries
) -> None:
    repository = Queries(apgdriver) if backend == "postgres" else queries
    worker = QueueManagerId(uuid.uuid4())
    await repository.enqueue(["ep"], [None], [0])
    (first,) = await dequeue_ep(repository, worker)
    await repository.retry_job(first, timedelta(0), None)
    await dequeue_ep(repository, worker)
    await repository.retry_job(first, timedelta(0), None)
    assert [(s.status, s.count) for s in await repository.queue_size()] == [("picked", 1)]


async def test_late_heartbeats_do_not_lift_the_worker_limit(queries: InMemoryQueries) -> None:
    """Running jobs with a late heartbeat still count against max_concurrent_tasks."""
    qm = QueueManager(queries)
    started: list[bytes | None] = []
    release = asyncio.Event()

    @qm.entrypoint("ep")
    async def handler(job: Job) -> None:
        started.append(job.payload)
        if job.payload == b"block":
            await queries.enqueue(["ep"] * 4, [b"next"] * 4, [10] * 4)
            time.sleep(0.6)  # noqa: ASYNC251 - stalls the loop past heartbeat_timeout
        await release.wait()

    await queries.enqueue(["ep"] * 2, [b"first", b"block"], [0] * 2)
    worker = qm.run(
        batch_size=2,
        max_concurrent_tasks=2,
        heartbeat_timeout=timedelta(seconds=0.4),
        dequeue_timeout=timedelta(seconds=0.05),
    )
    async with tm.cancel_on_exit(asyncio.create_task(worker)) as run:
        await asyncio.sleep(1.2)
        assert len(started) == 2
        release.set()
        qm.shutdown.set()
        await run
