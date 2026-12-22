"""Epic SQL integration tests for persistence adapter (Queries).

Tests real PostgreSQL behavior: concurrency, locking, LISTEN/NOTIFY,
transactions, constraints. Complements unit tests (InMemoryQueries).

Each test validates SQL-specific semantics that the in-memory fake cannot.
"""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta
from typing import cast, get_args

import asyncpg
import pytest

from pgqueuer.adapters.connections import connect_asyncpg
from pgqueuer.adapters.persistence.queries import Queries
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.errors import DuplicateJobError
from pgqueuer.domain.models import CronExpressionEntrypoint
from pgqueuer.domain.types import (
    JOB_STATUS,
    CronEntrypoint,
    CronExpression,
    JobId,
    OnConflict,
    QueueEntrypoint,
    QueueManagerId,
)
from pgqueuer.ports.repository import EntrypointExecutionParameter


async def test_stale_job_recovery_heartbeat_timeout(
    apgdriver: AsyncpgDriver,
) -> None:
    """Heartbeat timeout: stale job re-picked by different worker."""
    q = Queries(apgdriver)

    await q.enqueue(["ep"], [None], [0])

    qm1_id = QueueManagerId(uuid.uuid4())
    jobs = await q.dequeue(
        batch_size=1,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(concurrency_limit=1)},
        queue_manager_id=qm1_id,
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=1),
    )
    assert len(jobs) == 1
    original_qm_id = jobs[0].queue_manager_id
    assert original_qm_id == qm1_id

    await asyncio.sleep(1.2)

    qm2_id = QueueManagerId(uuid.uuid4())
    jobs2 = await q.dequeue(
        batch_size=1,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(concurrency_limit=1)},
        queue_manager_id=qm2_id,
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=1),
    )

    assert len(jobs2) == 1
    assert jobs2[0].queue_manager_id == qm2_id
    assert jobs2[0].queue_manager_id != original_qm_id


async def test_cancel_keeps_picked_row_until_worker_logs(apgdriver: AsyncpgDriver) -> None:
    """Cancel of a running job keeps its slot and dedupe key until the worker logs (#1031)."""
    q = Queries(apgdriver)
    params = {QueueEntrypoint("serial"): EntrypointExecutionParameter(concurrency_limit=1)}
    owner = QueueManagerId(uuid.uuid4())
    timeout = timedelta(seconds=30)
    (running_id,) = await q.enqueue("serial", None, dedupe_key="a")
    (waiting_id,) = await q.enqueue("serial", None, dedupe_key="b")
    (queued_id,) = await q.enqueue("serial", None, dedupe_key="c")

    (running,) = await q.dequeue(1, params, owner, None, timeout)
    assert running.id == running_id

    await q.mark_job_as_cancelled([running_id, queued_id])

    assert await q.queue_job_by_id(queued_id) is None
    assert [entry.status for entry in await q.job_log_history(queued_id)] == ["queued", "canceled"]
    held = await q.queue_job_by_id(running_id)
    assert held is not None
    assert held.status == "picked"
    assert [entry.status for entry in await q.job_log_history(running_id)] == ["queued", "picked"]
    assert await q.dequeue(1, params, owner, None, timeout) == []
    with pytest.raises(DuplicateJobError):
        await q.enqueue("serial", None, dedupe_key="a")

    await q.log_jobs([(running, "canceled", None)])

    assert await q.queue_job_by_id(running_id) is None
    assert [entry.status for entry in await q.job_log_history(running_id)] == [
        "queued",
        "picked",
        "canceled",
    ]
    (next_job,) = await q.dequeue(1, params, owner, None, timeout)
    assert next_job.id == waiting_id
    (replacement,) = await q.enqueue("serial", None, dedupe_key="a")
    assert replacement is not None


async def test_cancel_removes_failed_job(apgdriver: AsyncpgDriver) -> None:
    """A held failed job is still removed and logged canceled."""
    q = Queries(apgdriver)
    (jid,) = await q.enqueue("ep", None)
    (job,) = await q.dequeue(
        1,
        {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)},
        QueueManagerId(uuid.uuid4()),
        None,
        timedelta(seconds=30),
    )
    await q.log_jobs([(job, "failed", None)])

    await q.mark_job_as_cancelled([jid])

    assert await q.queue_job_by_id(jid) is None
    assert [entry.status for entry in await q.job_log_history(jid)] == [
        "queued",
        "picked",
        "failed",
        "canceled",
    ]


@pytest.mark.parametrize("outcome", ["successful", "canceled", "exception", "failed"])
async def test_log_jobs_skips_job_cleared_while_it_ran(
    apgdriver: AsyncpgDriver,
    outcome: JOB_STATUS,
) -> None:
    """log_jobs writes nothing for a job cleared while it ran."""
    q = Queries(apgdriver)
    (jid,) = await q.enqueue("ep", None)
    (job,) = await q.dequeue(
        batch_size=1,
        entrypoints={QueueEntrypoint("ep"): EntrypointExecutionParameter(concurrency_limit=1)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )
    await q.clear_queue("ep")

    await q.log_jobs([(job, outcome, None)])

    history = await q.job_log_history(jid)
    assert [e.status for e in history] == ["queued", "picked", "deleted"]
    assert await q.job_status([jid]) == [(jid, "deleted")]


@pytest.mark.parametrize(
    "writer",
    ("log_jobs", "update_heartbeat", "mark_job_as_cancelled", "requeue_jobs", "clear_queue"),
)
async def test_job_writers_lock_rows_in_id_order(
    apgdriver: AsyncpgDriver,
    dsn: str,
    writer: str,
) -> None:
    """A writer that waits for the lowest id holds no other row, so it cannot deadlock."""
    q = Queries(apgdriver)
    low, high = await q.enqueue(["ep", "ep"], [None, None], [0, 1])
    params = {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)}
    owner = QueueManagerId(uuid.uuid4())
    # One claim per job, highest id first, so the table stores the rows in reverse id order.
    jobs = [
        job
        for _ in range(2)
        for job in await q.dequeue(1, params, owner, None, timedelta(seconds=30))
    ]
    assert [job.id for job in jobs] == [high, low]
    if writer == "requeue_jobs":
        for job in jobs:
            await q.log_jobs([(job, "failed", None)])
    # A plain index scan sorts the ids and hides the storage order.
    await apgdriver.execute("SET enable_indexscan = off")
    lock_row = "SELECT FROM pgqueuer WHERE id = $1 FOR UPDATE"

    # The writer runs in a task group that outlives the transaction it waits for.
    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        other.transaction(),
        asyncio.timeout(10),
    ):
        await other.execute(lock_row, low)
        if writer == "log_jobs":
            tasks.create_task(q.log_jobs([(job, "successful", None) for job in jobs]))
        elif writer == "update_heartbeat":
            tasks.create_task(q.update_heartbeat([high, low], queue_manager_id=owner))
        elif writer == "mark_job_as_cancelled":
            tasks.create_task(q.mark_job_as_cancelled([high, low]))
        elif writer == "requeue_jobs":
            tasks.create_task(q.requeue_jobs([high, low]))
        else:
            tasks.create_task(q.clear_queue("ep"))
        while not await other.fetchval("SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"):
            await asyncio.sleep(0.01)
        await other.execute(lock_row, high)


@pytest.mark.parametrize("on_conflict", get_args(OnConflict))
async def test_enqueue_takes_dedupe_keys_in_one_order(
    apgdriver: AsyncpgDriver,
    dsn: str,
    on_conflict: OnConflict,
) -> None:
    """A call that waits for its first key holds no other key, so it cannot deadlock."""
    q = Queries(apgdriver)
    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        asyncio.timeout(10),
    ):
        async with other.transaction():
            other_q = Queries(AsyncpgDriver(other))
            held = await other_q.enqueue("ep", None, dedupe_key="a")
            waiting = tasks.create_task(enqueue_keys(q, ["b", "a"], on_conflict))
            while not await other.fetchval(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"
            ):
                await asyncio.sleep(0.01)
            held += await other_q.enqueue("ep", None, dedupe_key="b")
        expected = {"raise": None, "skip": [None, None], "update_priority": held[::-1]}
        assert await waiting == expected[on_conflict]


async def test_requeue_takes_dedupe_keys_in_one_order(apgdriver: AsyncpgDriver, dsn: str) -> None:
    """Requeue takes keys in the same order as enqueue, so the two cannot deadlock."""
    q = Queries(apgdriver)
    ids = await q.enqueue(["ep", "ep"], [None, None], [0, 0], dedupe_key=["b", "a"])
    params = {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)}
    owner = QueueManagerId(uuid.uuid4())
    jobs = await q.dequeue(2, params, owner, None, timedelta(seconds=30))
    await q.log_jobs([(job, "failed", None) for job in jobs])
    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        asyncio.timeout(10),
    ):
        async with other.transaction():
            other_q = Queries(AsyncpgDriver(other))
            await other_q.enqueue("ep", None, dedupe_key="a")
            waiting = tasks.create_task(requeue_is_duplicate(q, ids))
            while not await other.fetchval(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"
            ):
                await asyncio.sleep(0.01)
            await other_q.enqueue("ep", None, dedupe_key="b")
        assert await waiting


async def requeue_is_duplicate(q: Queries, ids: list[JobId]) -> bool:
    try:
        await q.requeue_jobs(ids)
    except DuplicateJobError:
        return True
    return False


async def enqueue_keys(
    q: Queries,
    keys: list[str | None],
    on_conflict: OnConflict,
) -> list[JobId] | list[JobId | None] | None:
    """Enqueue one job per key; None when the call raises DuplicateJobError."""
    names: list[str] = ["ep"] * len(keys)
    payloads: list[bytes | None] = [None] * len(keys)
    priorities = [0] * len(keys)
    try:
        if on_conflict == "skip":
            return await q.enqueue(
                names, payloads, priorities, dedupe_key=keys, on_conflict=on_conflict
            )
        return await q.enqueue(
            names, payloads, priorities, dedupe_key=keys, on_conflict=on_conflict
        )
    except DuplicateJobError:
        return None


async def test_enqueue_update_priority_locks_rows_in_id_order(
    apgdriver: AsyncpgDriver,
    dsn: str,
) -> None:
    """The other job writers lock rows in id order, whatever the order of the dedupe keys."""
    q = Queries(apgdriver)
    low, high = await q.enqueue(["ep", "ep"], [None, None], [0, 0], dedupe_key=["b", "a"])
    lock_row = "SELECT FROM pgqueuer WHERE id = $1 FOR UPDATE"
    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        asyncio.timeout(10),
    ):
        async with other.transaction():
            await other.execute(lock_row, low)
            waiting = tasks.create_task(
                q.enqueue(
                    ["ep", "ep"],
                    [None, None],
                    [5, 5],
                    dedupe_key=["a", "b"],
                    on_conflict="update_priority",
                )
            )
            while not await other.fetchval(
                "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"
            ):
                await asyncio.sleep(0.01)
            await other.execute(lock_row, high)
        assert await waiting == [high, low]
    assert {job.priority for job in await q.browse_queue()} == {5}


async def test_insert_schedule_takes_rows_in_one_order(
    apgdriver: AsyncpgDriver,
    dsn: str,
) -> None:
    """Schedulers that register the same schedules in a different order cannot deadlock."""
    q = Queries(apgdriver)
    first, second = (
        CronExpressionEntrypoint(CronEntrypoint(name), CronExpression("* * * * *"))
        for name in ("a", "b")
    )
    delay = timedelta(minutes=1)
    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        other.transaction(),
        asyncio.timeout(10),
    ):
        other_q = Queries(AsyncpgDriver(other))
        await other_q.insert_schedule({first: delay})
        tasks.create_task(q.insert_schedule({second: delay, first: delay}))
        while not await other.fetchval("SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"):
            await asyncio.sleep(0.01)
        await other_q.insert_schedule({second: delay})
    assert len(await q.peek_schedule()) == 2


async def test_schedule_fetch_skips_row_locked_by_another_picker(
    apgdriver: AsyncpgDriver,
    dsn: str,
) -> None:
    """A locked due schedule is not returned to another picker."""
    key = CronExpressionEntrypoint(
        CronEntrypoint("locked_schedule"),
        CronExpression("* * * * *"),
    )
    await Queries(apgdriver).insert_schedule({key: timedelta(seconds=0)})

    first_connection = await asyncpg.connect(dsn=dsn)
    second_connection = await asyncpg.connect(dsn=dsn)
    transaction = first_connection.transaction()
    await transaction.start()
    try:
        first = await Queries.from_asyncpg_connection(first_connection).fetch_schedule(
            {key: timedelta(minutes=1)}
        )
        second = await Queries.from_asyncpg_connection(second_connection).fetch_schedule(
            {key: timedelta(minutes=1)}
        )

        assert len(first) == 1
        assert second == []
    finally:
        await transaction.rollback()
        await first_connection.close()
        await second_connection.close()


async def test_schedule_fetch_reclaims_stale_picked_schedule(
    apgdriver: AsyncpgDriver,
) -> None:
    """A picked schedule with an expired heartbeat can be claimed again."""
    queries = Queries(apgdriver)
    key = CronExpressionEntrypoint(
        CronEntrypoint("stale_schedule"),
        CronExpression("* * * * *"),
    )
    await queries.insert_schedule({key: timedelta(seconds=0)})
    first = await queries.fetch_schedule({key: timedelta(hours=1)})
    assert len(first) == 1

    await apgdriver.execute(
        f"UPDATE {queries.qbs.qualified.schedules_table} "
        "SET heartbeat = NOW() - interval '31 seconds' WHERE id = $1",
        first[0].id,
    )

    reclaimed = await queries.fetch_schedule({key: timedelta(hours=1)})

    assert len(reclaimed) == 1
    assert reclaimed[0].id == first[0].id
    assert reclaimed[0].heartbeat > first[0].heartbeat


async def test_schedule_fetch_moves_next_run_on(
    apgdriver: AsyncpgDriver,
) -> None:
    """A picked schedule's next run moves to now + delay, so it is not due again at once."""
    queries = Queries(apgdriver)
    key = CronExpressionEntrypoint(
        CronEntrypoint("next_run_schedule"),
        CronExpression("0 * * * *"),
    )
    await queries.insert_schedule({key: timedelta(seconds=0)})
    (picked,) = await queries.fetch_schedule({key: timedelta(hours=1)})
    await queries.set_schedule_queued({picked.id})

    assert await queries.fetch_schedule({key: timedelta(hours=1)}) == []
    (schedule,) = await queries.peek_schedule()
    assert schedule.next_run == picked.updated + timedelta(hours=1)


async def test_schedule_heartbeat_update_persists_timestamps(
    apgdriver: AsyncpgDriver,
) -> None:
    """Schedule heartbeat updates advance heartbeat while preserving updated as the fence."""
    queries = Queries(apgdriver)
    key = CronExpressionEntrypoint(
        CronEntrypoint("heartbeat_schedule"),
        CronExpression("* * * * *"),
    )
    await queries.insert_schedule({key: timedelta(hours=1)})
    before = await queries.peek_schedule()
    assert len(before) == 1

    await asyncio.sleep(0.01)
    await queries.update_schedule_heartbeat({before[0].id})
    after = await queries.peek_schedule()

    assert len(after) == 1
    assert after[0].heartbeat > before[0].heartbeat
    assert after[0].updated == before[0].updated


@pytest.mark.parametrize("writer", ["heartbeat", "release", "delete"])
async def test_schedule_writers_lock_rows_in_id_order(
    apgdriver: AsyncpgDriver,
    dsn: str,
    writer: str,
) -> None:
    """A writer that waits for the lowest id holds no other row, so it cannot deadlock."""
    q = Queries(apgdriver)
    keys = [
        CronExpressionEntrypoint(CronEntrypoint(name), CronExpression("* * * * *"))
        for name in ("a", "b")
    ]
    await q.insert_schedule(dict.fromkeys(keys, timedelta(0)))
    low, high = sorted(schedule.id for schedule in await q.peek_schedule())
    # An update moves the lowest id behind the other row, so a table scan reads it last.
    await apgdriver.execute("UPDATE pgqueuer_schedules SET heartbeat = NOW() WHERE id = $1", low)
    await apgdriver.execute("SET enable_indexscan = off")
    await apgdriver.execute("SET enable_bitmapscan = off")
    lock_row = "SELECT FROM pgqueuer_schedules WHERE id = $1 FOR UPDATE"

    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        other.transaction(),
        asyncio.timeout(10),
    ):
        await other.execute(lock_row, low)
        if writer == "heartbeat":
            tasks.create_task(q.update_schedule_heartbeat({low, high}))
        elif writer == "release":
            tasks.create_task(q.set_schedule_queued({low, high}))
        else:
            tasks.create_task(q.delete_schedule(set(), {key.entrypoint for key in keys}))
        while not await other.fetchval("SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"):
            await asyncio.sleep(0.01)
        await other.execute(lock_row, high)


async def test_clear_statistics_waits_for_aggregation(apgdriver: AsyncpgDriver, dsn: str) -> None:
    """Aggregation updates buckets in no fixed order, so a clear must not hold any meanwhile."""
    q = Queries(apgdriver)
    first, second = [
        cast(int, row["id"])
        for row in await apgdriver.fetch(
            "INSERT INTO pgqueuer_statistics (count, created, entrypoint, priority, status)"
            " VALUES (1, NOW(), 'ep', 0, 'successful'), (1, NOW(), 'ep', 1, 'successful')"
            " RETURNING id"
        )
    ]
    lock_row = "SELECT FROM pgqueuer_statistics WHERE id = $1 FOR UPDATE"

    async with (
        connect_asyncpg(dsn=dsn) as other,
        asyncio.TaskGroup() as tasks,
        other.transaction(),
        asyncio.timeout(10),
    ):
        await Queries(AsyncpgDriver(other)).aggregate_logs()
        await other.execute(lock_row, second)
        tasks.create_task(q.clear_statistics_log("ep"))
        while not await other.fetchval("SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted)"):
            await asyncio.sleep(0.01)
        await other.execute(lock_row, first)

    assert await q.log_statistics(limit=None) == []
