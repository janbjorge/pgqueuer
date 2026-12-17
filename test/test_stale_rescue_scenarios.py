"""Postgres scenarios for a stale picked job, as the dequeue SQL behaves today (#1223).

These tests describe current behavior so v3 work has a baseline. They do not endorse it.
Other files cover the fencing of a late worker (test_stale_worker_fencing.py), the
heartbeat loop (test_heartbeat.py) and the SQL text (test_dequeue_shapes.py). The in-memory
adapter has its own tests: test_stale_recovery_bypasses_concurrency_limit and
test_dequeue_stale_priority_beats_fresh_work.

No test sleeps: each one moves ``heartbeat`` in the database.
"""

from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any

import pytest

from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.models import Job
from pgqueuer.domain.types import JobId, QueueEntrypoint, QueueManagerId
from pgqueuer.ports.repository import EntrypointExecutionParameter
from pgqueuer.queries import Queries

HEARTBEAT_TIMEOUT = timedelta(seconds=30)
WORKER_A = QueueManagerId(uuid.UUID(int=1))
WORKER_B = QueueManagerId(uuid.UUID(int=2))
HOUR = timedelta(hours=1)


async def dequeue(
    queries: Queries,
    worker: QueueManagerId,
    *,
    limit: int = 0,
    batch_size: int = 10,
    global_limit: int | None = None,
) -> list[Job]:
    """Dequeue entrypoint ``ep`` as *worker*; *limit* is its concurrency limit (0 = none)."""
    return await queries.dequeue(
        batch_size=batch_size,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(concurrency_limit=limit)},
        queue_manager_id=worker,
        global_concurrency_limit=global_limit,
        heartbeat_timeout=HEARTBEAT_TIMEOUT,
    )


async def set_age(
    apgdriver: AsyncpgDriver, queries: Queries, job_id: JobId, age: timedelta
) -> None:
    """Set the heartbeat of a job to NOW() minus *age*."""
    await apgdriver.execute(
        f"UPDATE {queries.qbq.qualified.queue_table} "
        f"SET heartbeat = NOW() - $2 * interval '1 second' WHERE id = $1",
        job_id,
        age.total_seconds(),
    )


async def row(apgdriver: AsyncpgDriver, queries: Queries, job_id: JobId) -> dict[str, Any]:
    (found,) = await apgdriver.fetch(
        f"SELECT status, queue_manager_id, slot FROM {queries.qbq.qualified.queue_table} "
        f"WHERE id = $1",
        job_id,
    )
    return dict(found)


async def picked_count(apgdriver: AsyncpgDriver, queries: Queries) -> int:
    (found,) = await apgdriver.fetch(
        f"SELECT COUNT(*) AS total FROM {queries.qbq.qualified.queue_table} "
        f"WHERE status = 'picked' AND entrypoint = 'ep'"
    )
    total = found["total"]
    assert isinstance(total, int)
    return total


async def pick_one(queries: Queries, worker: QueueManagerId) -> Job:
    """Enqueue one job and let *worker* pick it."""
    await queries.enqueue(["ep"], [None], [0])
    (job,) = await dequeue(queries, worker, batch_size=1)
    return job


@pytest.mark.parametrize("age", [HOUR, timedelta(seconds=31)])
async def test_stale_job_is_picked_again_by_another_worker(
    apgdriver: AsyncpgDriver, age: timedelta
) -> None:
    queries = Queries(apgdriver)
    job = await pick_one(queries, WORKER_A)
    await set_age(apgdriver, queries, job.id, age)

    (again,) = await dequeue(queries, WORKER_B)

    assert again.id == job.id
    assert again.queue_manager_id == WORKER_B
    assert (await row(apgdriver, queries, job.id))["queue_manager_id"] == WORKER_B


@pytest.mark.parametrize("age", [timedelta(0), timedelta(seconds=29)])
async def test_job_with_a_live_heartbeat_stays_with_its_owner(
    apgdriver: AsyncpgDriver, age: timedelta
) -> None:
    queries = Queries(apgdriver)
    job = await pick_one(queries, WORKER_A)
    await set_age(apgdriver, queries, job.id, age)

    assert await dequeue(queries, WORKER_B) == []
    assert (await row(apgdriver, queries, job.id))["queue_manager_id"] == WORKER_A


async def test_update_heartbeat_keeps_a_stale_job_with_its_owner(
    apgdriver: AsyncpgDriver,
) -> None:
    """A heartbeat that arrives late, before another dequeue, keeps the job."""
    queries = Queries(apgdriver)
    job = await pick_one(queries, WORKER_A)
    await set_age(apgdriver, queries, job.id, HOUR)

    await queries.update_heartbeat([job.id])

    assert await dequeue(queries, WORKER_B) == []
    assert (await row(apgdriver, queries, job.id))["queue_manager_id"] == WORKER_A


async def test_limited_entrypoint_keeps_its_seat_count_on_a_stale_pick(
    apgdriver: AsyncpgDriver,
) -> None:
    """Limit 2, one live and one stale holder, one job queued: the queued job gets no seat."""
    queries = Queries(apgdriver)
    await queries.enqueue(["ep"] * 3, [None] * 3, [0] * 3)
    stale, live = await dequeue(queries, WORKER_A, limit=2, batch_size=2)
    await set_age(apgdriver, queries, stale.id, HOUR)
    slots = {job.id: (await row(apgdriver, queries, job.id))["slot"] for job in (stale, live)}

    picked = await dequeue(queries, WORKER_B, limit=2)

    assert [job.id for job in picked] == [stale.id]
    assert await picked_count(apgdriver, queries) == 2
    for job in (stale, live):
        assert (await row(apgdriver, queries, job.id))["slot"] == slots[job.id]
    assert sorted(slots.values()) == [0, 1]


async def test_full_limited_entrypoint_still_picks_its_stale_job_again(
    apgdriver: AsyncpgDriver,
) -> None:
    """Limit 1 and the seat is held by a stale job: it is picked again, the queued job waits."""
    queries = Queries(apgdriver)
    await queries.enqueue(["ep"] * 2, [None] * 2, [0] * 2)
    (stale,) = await dequeue(queries, WORKER_A, limit=1)
    await set_age(apgdriver, queries, stale.id, HOUR)

    picked = await dequeue(queries, WORKER_B, limit=1)

    assert [job.id for job in picked] == [stale.id]
    assert await picked_count(apgdriver, queries) == 1


async def test_stale_job_waits_for_its_execute_after(apgdriver: AsyncpgDriver) -> None:
    queries = Queries(apgdriver)
    job = await pick_one(queries, WORKER_A)
    await set_age(apgdriver, queries, job.id, HOUR)
    await apgdriver.execute(
        f"UPDATE {queries.qbq.qualified.queue_table} "
        f"SET execute_after = NOW() + interval '1 hour' WHERE id = $1",
        job.id,
    )

    assert await dequeue(queries, WORKER_B) == []


async def test_worker_budget_stops_a_stale_pick(apgdriver: AsyncpgDriver) -> None:
    """A worker that already holds its global limit does not take a stale job."""
    queries = Queries(apgdriver)
    stale = await pick_one(queries, WORKER_A)
    await queries.enqueue(["ep"], [None], [0])
    (own,) = await dequeue(queries, WORKER_B, batch_size=1, global_limit=1)
    assert own.id != stale.id
    await set_age(apgdriver, queries, stale.id, HOUR)

    assert await dequeue(queries, WORKER_B, global_limit=1) == []
    assert (await row(apgdriver, queries, stale.id))["queue_manager_id"] == WORKER_A
