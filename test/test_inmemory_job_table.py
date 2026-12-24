"""Edge cases of the in-memory job rows: id gaps, repeated ids and held dedupe keys."""

from __future__ import annotations

import uuid
from datetime import timedelta

import pytest

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.domain.errors import DuplicateJobError
from pgqueuer.domain.models import Job
from pgqueuer.domain.types import QueueEntrypoint, QueueManagerId
from pgqueuer.ports.repository import EntrypointExecutionParameter


async def claim(queries: InMemoryQueries, batch_size: int = 10) -> list[Job]:
    return await queries.dequeue(
        batch_size=batch_size,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )


async def hold(queries: InMemoryQueries, dedupe_key: str) -> Job:
    """Enqueue one job and hold it as failed."""
    await queries.enqueue("ep", None, dedupe_key=dedupe_key)
    (job,) = await claim(queries)
    await queries.log_jobs([(job, "failed", None)])
    return job


@pytest.mark.parametrize(
    "keys",
    [pytest.param(["a", "a"], id="in-batch"), pytest.param([None, "held"], id="held")],
)
async def test_a_refused_batch_adds_no_row_and_uses_its_ids(
    queries: InMemoryQueries,
    keys: list[str | None],
) -> None:
    (first,) = await queries.enqueue("ep", None, dedupe_key="held")
    with pytest.raises(DuplicateJobError):
        await queries.enqueue(["ep", "ep"], [None, None], [0, 0], dedupe_key=keys)
    assert list(queries.jobs) == [first]
    assert await queries.enqueue("ep", None) == [first + 3]


async def test_jobs_without_a_key_never_conflict(queries: InMemoryQueries) -> None:
    ids = await queries.enqueue(["ep"] * 3, [None] * 3, [0] * 3, dedupe_key=[None, "a", None])
    assert len(set(ids)) == 3


async def test_skip_keeps_positions_and_uses_an_id(queries: InMemoryQueries) -> None:
    (held,) = await queries.enqueue("ep", None, dedupe_key="held")
    ids = await queries.enqueue(
        ["ep"] * 3, [None] * 3, [0] * 3, dedupe_key=["new", "held", None], on_conflict="skip"
    )
    assert ids == [held + 1, None, held + 3]


async def test_a_repeated_id_requeues_once(queries: InMemoryQueries) -> None:
    job = await hold(queries, "k")
    await queries.requeue_jobs([job.id, job.id])
    assert [log.status for log in await queries.queue_log()].count("queued") == 2
    assert [claimed.id for claimed in await claim(queries)] == [job.id]


async def test_a_held_job_frees_its_key_until_requeue(queries: InMemoryQueries) -> None:
    job = await hold(queries, "k")
    (newer,) = await queries.enqueue("ep", None, dedupe_key="k")
    with pytest.raises(DuplicateJobError):
        await queries.requeue_jobs([job.id])

    await queries.mark_job_as_cancelled([newer])
    await queries.requeue_jobs([job.id])
    with pytest.raises(DuplicateJobError):
        await queries.enqueue("ep", None, dedupe_key="k")

    (claimed,) = await claim(queries)
    await queries.log_jobs([(claimed, "successful", None)])
    assert await queries.enqueue("ep", None, dedupe_key="k")


async def test_a_deferred_job_does_not_block_a_later_due_one(queries: InMemoryQueries) -> None:
    await queries.enqueue("ep", None, priority=9, execute_after=timedelta(hours=1))
    due = await queries.enqueue(["ep"] * 3, [None] * 3, [0] * 3)
    assert [job.id for job in await claim(queries, batch_size=2)] == due[:2]
    assert [job.id for job in await claim(queries, batch_size=2)] == due[2:]
