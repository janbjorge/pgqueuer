import asyncio
import contextlib
import uuid
from datetime import UTC, datetime, timedelta

import asyncpg
import psycopg
import pytest

from pgqueuer import db, errors, models, queries
from pgqueuer.adapters.persistence.query_helpers import cell
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import JobId, QueueEntrypoint, QueueManagerId


@pytest.mark.parametrize("N", (1, 2, 64))
async def test_queries_put(apgdriver: db.Driver, N: int) -> None:
    q = queries.Queries(apgdriver)

    assert sum(x.count for x in await q.queue_size()) == 0

    for _ in range(N):
        await q.enqueue("placeholder", None)

    assert sum(x.count for x in await q.queue_size()) == N


async def test_enqueue_rejects_short_payload_without_null_padding(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.enqueue("existing", b"keep")

    with pytest.raises(ValueError, match="payload"):
        await q.enqueue(["a", "b"], [b"first"], [1, 2])

    assert sum(x.count for x in await q.queue_size()) == 1


def test_sync_enqueue_rejects_short_payload_without_null_padding(pgdriver: db.SyncDriver) -> None:
    q = queries.SyncQueries(pgdriver)
    q.enqueue("existing", b"keep")

    with pytest.raises(ValueError, match="payload"):
        q.enqueue(["a", "b"], [b"first"], [1, 2])

    assert sum(x.count for x in q.queue_size()) == 1


async def test_enqueue_stores_bytearray_and_memoryview_payload(apgdriver: db.Driver) -> None:
    """PostgreSQL stores a bytearray or memoryview payload as bytes."""
    q = queries.Queries(apgdriver)
    [x_id] = await q.enqueue("ep", bytearray(b"x"))  # type: ignore[call-overload]  # ty: ignore[invalid-argument-type]
    [y_id] = await q.enqueue("ep", memoryview(b"y"))  # type: ignore[call-overload]  # ty: ignore[invalid-argument-type]
    rows = await fetch_jobs_by_id(apgdriver, [x_id, y_id])
    assert (rows[x_id]["payload"], rows[y_id]["payload"]) == (b"x", b"y")


@pytest.mark.parametrize("N", (1, 2, 64))
async def test_queries_next_jobs(
    apgdriver: db.Driver,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)

    await q.enqueue(
        ["placeholder"] * N,
        [f"{n}".encode() for n in range(N)],
        [0] * N,
    )

    seen = list[int]()
    while jobs := await q.dequeue(
        batch_size=10,
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        for job in jobs:
            payoad = job.payload
            assert payoad is not None
            seen.append(int(payoad))
            await q.log_jobs([(job, "successful", None)])

    assert seen == list(range(N))


@pytest.mark.parametrize("N", (1, 2, 64))
@pytest.mark.parametrize("concurrency", (1, 2, 4, 16))
async def test_queries_next_jobs_concurrent(
    apgdriver: db.Driver,
    N: int,
    concurrency: int,
) -> None:
    q = queries.Queries(apgdriver)

    await q.enqueue(
        ["placeholder"] * N,
        [f"{n}".encode() for n in range(N)],
        [0] * N,
    )

    seen = list[int]()

    async def consumer() -> None:
        while jobs := await q.dequeue(
            entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(1)},
            batch_size=10,
            queue_manager_id=QueueManagerId(uuid.uuid4()),
            global_concurrency_limit=1000,
            heartbeat_timeout=timedelta(seconds=30),
        ):
            for job in jobs:
                payload = job.payload
                assert payload is not None
                seen.append(int(payload))
                await q.log_jobs([(job, "successful", None)])

    await asyncio.wait_for(
        asyncio.gather(*[consumer() for _ in range(concurrency)]),
        10,
    )

    assert sorted(seen) == list(range(N))


async def test_queries_clear(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.clear_queue()
    assert sum(x.count for x in await q.queue_size()) == 0

    await q.enqueue("placeholder", None)
    assert sum(x.count for x in await q.queue_size()) == 1

    await q.clear_queue()
    assert sum(x.count for x in await q.queue_size()) == 0


@pytest.mark.parametrize("N", (1, 2, 64))
async def test_move_job_log(
    apgdriver: db.Driver,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)

    await q.enqueue(
        ["placeholder"] * N,
        [f"{n}".encode() for n in range(N)],
        [0] * N,
    )

    while jobs := await q.dequeue(
        batch_size=10,
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        for job in jobs:
            await q.log_jobs([(job, "successful", None)])

    assert sum(x.status == "successful" for x in await q.queue_log()) == N


@pytest.mark.parametrize("N", (1, 2, 5))
async def test_clear_queue(
    apgdriver: db.Driver,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)

    # Test delete all by listing all
    await q.enqueue(
        [f"placeholder{n}" for n in range(N)],
        [None] * N,
        [0] * N,
    )

    assert all(x.count == 1 for x in await q.queue_size())
    assert sum(x.count for x in await q.queue_size()) == N
    await q.clear_queue([f"placeholder{n}" for n in range(N)])
    assert sum(x.count for x in await q.queue_size()) == 0

    # Test delete all by None
    await q.enqueue(
        [f"placeholder{n}" for n in range(N)],
        [None] * N,
        [0] * N,
    )

    assert all(x.count == 1 for x in await q.queue_size())
    assert sum(x.count for x in await q.queue_size()) == N
    await q.clear_queue(None)
    assert sum(x.count for x in await q.queue_size()) == 0
    assert sum(x.status == "deleted" for x in await q.queue_log()) == N
    assert sum(x.count for x in await q.log_statistics(limit=None) if x.status == "deleted") == N
    assert sum(x.status == "deleted" for x in await q.queue_log()) == N

    # Test delete one(1).
    await q.enqueue(
        [f"placeholder{n}" for n in range(N)],
        [None] * N,
        [0] * N,
    )

    assert all(x.count == 1 for x in await q.queue_size())
    assert sum(x.count for x in await q.queue_size()) == N
    await q.clear_queue("placeholder0")
    assert sum(x.count for x in await q.queue_size()) == N - 1
    assert sum(x.status == "deleted" for x in await q.queue_log()) == N + 1


async def test_clear_queue_empty_entrypoint_deletes_nothing(apgdriver: db.Driver) -> None:
    """An empty entrypoint list matches no jobs; only None truncates."""
    q = queries.Queries(apgdriver)
    await q.enqueue(["a", "b"], [None, None], [0, 0])

    await q.clear_queue([])

    assert sum(x.count for x in await q.queue_size()) == 2
    assert not any(x.status == "deleted" for x in await q.queue_log())


async def test_clear_queue_log_empty_entrypoint_deletes_nothing(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.enqueue(["a", "b"], [None, None], [0, 0])

    await q.clear_queue_log([])

    assert len(await q.queue_log()) == 2


async def test_clear_statistics_log_empty_entrypoint_deletes_nothing(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.enqueue(["a", "b"], [None, None], [0, 0])
    before = await q.log_statistics(limit=None)
    assert sum(x.count for x in before) == 2

    await q.clear_statistics_log([])

    assert await q.log_statistics(limit=None) == before


async def test_clear_entrypoint_list_deletes_only_listed(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.enqueue(["a", "b"], [None, None], [0, 0])
    await q.log_statistics(limit=None)

    await q.clear_statistics_log(["a"])
    await q.clear_queue(["a"])
    await q.clear_queue_log(["a"])

    assert {x.entrypoint for x in await q.log_statistics(limit=None)} == {"b"}
    assert {x.entrypoint for x in await q.queue_size()} == {"b"}
    assert {x.entrypoint for x in await q.queue_log()} == {"b"}


async def test_clear_empty_string_entrypoint_deletes_only_that(apgdriver: db.Driver) -> None:
    """A string filter names one entrypoint, including the empty string."""
    q = queries.Queries(apgdriver)
    await q.enqueue(["", "b"], [None, None], [0, 0])
    await q.log_statistics(limit=None)

    await q.clear_statistics_log("")
    await q.clear_queue("")
    await q.clear_queue_log("")

    assert {x.entrypoint for x in await q.log_statistics(limit=None)} == {"b"}
    assert {x.entrypoint for x in await q.queue_size()} == {"b"}
    assert {x.entrypoint for x in await q.queue_log()} == {"b"}


async def test_clear_none_truncates(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.enqueue(["a", "b"], [None, None], [0, 0])
    await q.log_statistics(limit=None)

    await q.clear_queue(None)
    await q.clear_queue_log(None)
    await q.clear_statistics_log(None)

    assert await q.queue_size() == []
    assert await q.queue_log() == []
    assert await q.log_statistics(limit=None) == []


@pytest.mark.parametrize("N", (1, 2, 64))
async def test_queue_priority(
    apgdriver: db.Driver,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)
    jobs = list[models.Job]()

    await q.enqueue(
        ["placeholder"] * N,
        [f"{n}".encode() for n in range(N)],
        list(range(N)),
    )

    while next_jobs := await q.dequeue(
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        batch_size=10,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        for job in next_jobs:
            jobs.append(job)
            await q.log_jobs([(job, "successful", None)])

    assert jobs == sorted(jobs, key=lambda x: x.priority, reverse=True)


@pytest.mark.parametrize("batch_size", (1, 3, 10))
async def test_queue_priority_across_entrypoints(
    apgdriver: db.Driver,
    batch_size: int,
) -> None:
    """Draining several entrypoints yields one global priority DESC, id ASC order (#668)."""
    q = queries.Queries(apgdriver)

    entrypoints = ["alpha", "beta", "gamma"]
    # Tie priorities across entrypoints so the id tiebreak spans entrypoints.
    enqueue_ep = [entrypoints[n % len(entrypoints)] for n in range(60)]
    enqueue_prio = [n % 5 for n in range(60)]

    await q.enqueue(
        enqueue_ep,
        [f"{n}".encode() for n in range(60)],
        enqueue_prio,
    )

    drained = list[models.Job]()
    while next_jobs := await q.dequeue(
        entrypoints={
            QueueEntrypoint(ep): queries.EntrypointExecutionParameter(0) for ep in entrypoints
        },
        batch_size=batch_size,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        assert next_jobs == sorted(next_jobs, key=lambda j: (-j.priority, j.id))
        for job in next_jobs:
            drained.append(job)
            await q.log_jobs([(job, "successful", None)])

    assert len(drained) == 60
    assert len({job.id for job in drained}) == 60
    assert drained == sorted(drained, key=lambda j: (-j.priority, j.id))


async def test_stale_job_priority_beats_fresh_work(apgdriver: db.Driver) -> None:
    """A stale high-priority job outranks fresh lower-priority work (#684)."""
    q = queries.Queries(apgdriver)
    entrypoints = {QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)}
    heartbeat_timeout = timedelta(seconds=0.01)

    await q.enqueue("placeholder", b"stale-hi", priority=10)
    picked = await q.dequeue(
        batch_size=10,
        entrypoints=entrypoints,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )
    assert len(picked) == 1
    stale_id = picked[0].id

    await q.enqueue(["placeholder"] * 3, [b"fresh-lo"] * 3, [0] * 3)
    await asyncio.sleep(heartbeat_timeout.total_seconds())

    recovered = await q.dequeue(
        batch_size=1,
        entrypoints=entrypoints,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=heartbeat_timeout,
    )
    assert [j.id for j in recovered] == [stale_id]


@pytest.mark.parametrize("batch_size", (1, 5, 7))
async def test_dequeue_caps_at_batch_size_across_entrypoints(
    apgdriver: db.Driver,
    batch_size: int,
) -> None:
    """A single dequeue returns at most batch_size jobs total across all entrypoints (#668)."""
    q = queries.Queries(apgdriver)

    entrypoints = ["a", "b", "c", "d"]
    per_ep = 5
    enqueue_ep = [ep for ep in entrypoints for _ in range(per_ep)]
    total = len(enqueue_ep)

    await q.enqueue(enqueue_ep, [None] * total, [0] * total)

    picked = await q.dequeue(
        batch_size=batch_size,
        entrypoints={
            QueueEntrypoint(ep): queries.EntrypointExecutionParameter(0) for ep in entrypoints
        },
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )

    assert len(picked) == min(batch_size, total)


async def test_has_queued_work_existence_contract(apgdriver: db.Driver) -> None:
    """queued_work reports positive when work exists, zero otherwise, ignoring picked rows."""
    q = queries.Queries(apgdriver)

    assert await q.queued_work([QueueEntrypoint("foo")]) == 0

    await q.enqueue(["foo"] * 3, [None] * 3, [0] * 3)

    assert await q.queued_work([QueueEntrypoint("foo")]) > 0
    assert await q.queued_work([QueueEntrypoint("bar")]) == 0

    picked = await q.dequeue(
        batch_size=10,
        entrypoints={QueueEntrypoint("foo"): queries.EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )
    assert len(picked) == 3
    assert await q.queued_work([QueueEntrypoint("foo")]) == 0


async def test_dequeue_caps_picks_to_entrypoint_remaining_slots(apgdriver: db.Driver) -> None:
    """One dequeue never picks more jobs for an entrypoint than its free slots."""
    q = queries.Queries(apgdriver)

    await q.enqueue(["tight"] * 10, [None] * 10, [0] * 10)
    await q.enqueue(["loose"] * 10, [None] * 10, [0] * 10)

    picked = await q.dequeue(
        batch_size=10,
        entrypoints={
            QueueEntrypoint("tight"): queries.EntrypointExecutionParameter(2),
            QueueEntrypoint("loose"): queries.EntrypointExecutionParameter(0),
        },
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )

    tight = [job for job in picked if job.entrypoint == "tight"]
    assert len(tight) <= 2
    assert len(picked) == 10


async def test_dequeue_hard_caps_worker_budget(apgdriver: db.Driver) -> None:
    """A worker's picked total never exceeds global_concurrency_limit, even mid-batch."""
    q = queries.Queries(apgdriver)
    queue_manager_id = QueueManagerId(uuid.uuid4())

    await q.enqueue(["fetch"] * 10, [None] * 10, [0] * 10)

    async def dequeue() -> list[models.Job]:
        return await q.dequeue(
            batch_size=4,
            entrypoints={QueueEntrypoint("fetch"): queries.EntrypointExecutionParameter(0)},
            queue_manager_id=queue_manager_id,
            global_concurrency_limit=5,
            heartbeat_timeout=timedelta(seconds=30),
        )

    assert len(await dequeue()) == 4
    assert len(await dequeue()) == 1
    assert len(await dequeue()) == 0


async def test_eligible_queued_work_excludes_deferred(apgdriver: db.Driver) -> None:
    """eligible_queued_work ignores jobs whose execute_after is in the future."""
    q = queries.Queries(apgdriver)

    await q.enqueue("foo", None, 0)
    await q.enqueue("foo", None, 0, execute_after=timedelta(seconds=30))

    assert await q.queued_work([QueueEntrypoint("foo")]) > 0
    assert await q.eligible_queued_work([QueueEntrypoint("foo")]) > 0

    picked = await q.dequeue(
        batch_size=10,
        entrypoints={QueueEntrypoint("foo"): queries.EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )
    assert len(picked) == 1

    # Only the deferred job remains: still queued work, but none eligible.
    assert await q.queued_work([QueueEntrypoint("foo")]) > 0
    assert await q.eligible_queued_work([QueueEntrypoint("foo")]) == 0


@pytest.mark.parametrize("N", (1, 2, 64))
async def test_queue_retry_timer(
    apgdriver: db.Driver,
    N: int,
) -> None:
    retry_timer = timedelta(seconds=0.1)
    q = queries.Queries(apgdriver)
    jobs = list[models.Job]()

    await q.enqueue(
        ["placeholder"] * N,
        [f"{n}".encode() for n in range(N)],
        list(range(N)),
    )

    # Pick all jobs, and mark then as "in progress"
    while _ := await q.dequeue(
        batch_size=10,
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        ...

    assert (
        len(
            await q.dequeue(
                batch_size=10,
                entrypoints={
                    QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)
                },
                queue_manager_id=QueueManagerId(uuid.uuid4()),
                global_concurrency_limit=1000,
                heartbeat_timeout=timedelta(seconds=30),
            ),
        )
        == 0
    )

    # Sim. slow entrypoint function.
    await asyncio.sleep(retry_timer.total_seconds())

    # Re-fetch, should get the same number of jobs as queued (N).
    while next_jobs := await q.dequeue(
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        batch_size=10,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=retry_timer,
    ):
        jobs.extend(next_jobs)

    assert len(jobs) == N


@pytest.mark.parametrize("N", (1, 3, 15))
async def test_queue_log_queued_picked_successful(
    apgdriver: db.Driver,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)

    # Test delete all by listing all
    await q.enqueue(
        ["test_queue_log_queued_picked_successful"] * N,
        [None] * N,
        [0] * N,
    )
    assert sum(x.status == "queued" for x in await q.queue_log()) == N

    # Pick all jobs
    picked_jobs = []
    queue_manager_id = QueueManagerId(uuid.uuid4())
    while jobs := await q.dequeue(
        batch_size=10,
        entrypoints={
            QueueEntrypoint(
                "test_queue_log_queued_picked_successful"
            ): queries.EntrypointExecutionParameter(0)
        },
        queue_manager_id=queue_manager_id,
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        picked_jobs.extend(jobs)

    assert sum(x.status == "picked" for x in await q.queue_log()) == N

    for job in picked_jobs:
        await q.log_jobs([(job, "successful", None)])

    assert sum(x.status == "successful" for x in await q.queue_log()) == N


async def test_queue_log_fetches_inserted_rows(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    await q.clear_queue_log()

    created = datetime.now(UTC)
    entries = [
        {
            "created": created,
            "job_id": 1,
            "status": "queued",
            "priority": 5,
            "entrypoint": "inserted-entrypoint",
            "traceback": None,
            "aggregated": False,
        },
        {
            "created": created + timedelta(seconds=1),
            "job_id": 2,
            "status": "successful",
            "priority": 7,
            "entrypoint": "inserted-entrypoint",
            "traceback": None,
            "aggregated": False,
        },
    ]

    insert_log_sql = f"""
        INSERT INTO {q.qbq.settings.queue_table_log} (
            created,
            job_id,
            status,
            priority,
            entrypoint,
            traceback,
            aggregated
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
    """

    for entry in entries:
        await q.driver.execute(
            insert_log_sql,
            entry["created"],
            entry["job_id"],
            entry["status"],
            entry["priority"],
            entry["entrypoint"],
            entry["traceback"],
            entry["aggregated"],
        )

    logs = await q.queue_log()

    assert sorted(logs, key=lambda log: log.job_id) == sorted(
        [models.Log.model_validate(entry) for entry in entries], key=lambda log: log.job_id
    )


@pytest.mark.parametrize("N", (1, 3, 15))
async def test_queue_log_queued_picked_exception(
    apgdriver: db.Driver,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)

    # Test delete all by listing all
    await q.enqueue(
        ["test_queue_log_queued_picked_exception"] * N,
        [None] * N,
        [0] * N,
    )
    assert sum(x.status == "queued" for x in await q.queue_log()) == N

    # Pick all jobs
    picked_jobs = []
    queue_manager_id = QueueManagerId(uuid.uuid4())
    while jobs := await q.dequeue(
        batch_size=10,
        entrypoints={
            QueueEntrypoint(
                "test_queue_log_queued_picked_exception"
            ): queries.EntrypointExecutionParameter(0)
        },
        queue_manager_id=queue_manager_id,
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    ):
        picked_jobs.extend(jobs)

    assert sum(x.status == "picked" for x in await q.queue_log()) == N

    for job in picked_jobs:
        await q.log_jobs([(job, "exception", None)])

    assert sum(x.status == "exception" for x in await q.queue_log()) == N


async def test_queue_log_queued_dedupe_key_raises(
    apgdriver: db.Driver,
    pgdriver: db.SyncDriver,
) -> None:
    aq = queries.Queries(apgdriver)

    await aq.enqueue(
        "test_queue_log_queued_dedupe_key_raises",
        None,
        dedupe_key="test_queue_log_queued_dedupe_key_raises",
    )
    assert sum(x.count for x in await aq.queue_size()) == 1

    with pytest.raises(errors.DuplicateJobError):
        await aq.enqueue(
            "test_queue_log_queued_dedupe_key_raises",
            None,
            dedupe_key="test_queue_log_queued_dedupe_key_raises",
        )
    assert sum(x.count for x in await aq.queue_size()) == 1

    sq = queries.SyncQueries(pgdriver)
    with pytest.raises(errors.DuplicateJobError):
        sq.enqueue(
            "test_queue_log_queued_dedupe_key_raises",
            None,
            dedupe_key="test_queue_log_queued_dedupe_key_raises",
        )

    assert sum(x.count for x in sq.queue_size()) == 1


async def test_queue_log_queued_dedupe_key_raises_array(
    apgdriver: db.Driver,
    pgdriver: db.SyncDriver,
) -> None:
    aq = queries.Queries(apgdriver)

    await aq.enqueue(
        ["test_queue_log_queued_dedupe_key_raises_array"],
        [None],
        [0],
        dedupe_key=["test_queue_log_queued_dedupe_key_raises_array"],
    )
    assert sum(x.count for x in await aq.queue_size()) == 1

    with pytest.raises(errors.DuplicateJobError):
        await aq.enqueue(
            ["test_queue_log_queued_dedupe_key_raises_array"],
            [None],
            [0],
            dedupe_key=["test_queue_log_queued_dedupe_key_raises_array"],
        )

    assert sum(x.count for x in await aq.queue_size()) == 1

    sq = queries.SyncQueries(pgdriver)
    with pytest.raises(errors.DuplicateJobError):
        sq.enqueue(
            ["test_queue_log_queued_dedupe_key_raises_array"],
            [None],
            [0],
            dedupe_key=["test_queue_log_queued_dedupe_key_raises_array"],
        )

    assert sum(x.count for x in sq.queue_size()) == 1


@pytest.mark.parametrize("batch_size", (2, 10))
@pytest.mark.parametrize("loop_size", (2, 10))
async def test_queue_log_queued_dedupe_key_raises_concurrent(
    dsn: str,
    batch_size: int,
    loop_size: int,
    apgdriver: db.Driver,
) -> None:
    async with asyncpg.create_pool(dsn=dsn) as pool:
        for _ in range(loop_size):
            with pytest.raises(errors.DuplicateJobError):
                await asyncio.gather(
                    *[
                        queries.Queries(db.AsyncpgPoolDriver(pool)).enqueue(
                            "test_queue_log_queued_dedupe_key_raises_concurrent",
                            None,
                            dedupe_key="test_queue_log_queued_dedupe_key_raises_concurrent",
                        )
                        for _ in range(batch_size)
                    ],
                )
            assert sum(x.count for x in await queries.Queries(apgdriver).queue_size()) == 1

    assert sum(x.count for x in await queries.Queries(apgdriver).queue_size()) == 1


async def test_queue_log_queued_dedupe_key_raises_contains_dedupe_key(
    apgdriver: db.Driver,
    pgdriver: db.SyncDriver,
) -> None:
    dedupe_key = "test_queue_log_queued_dedupe_key_raises_contains_dedupe_key"
    await queries.Queries(apgdriver).enqueue("...", None, dedupe_key=dedupe_key)
    assert sum(x.count for x in await queries.Queries(apgdriver).queue_size()) == 1

    with pytest.raises(errors.DuplicateJobError) as raised:
        await queries.Queries(apgdriver).enqueue("...", None, dedupe_key=dedupe_key)
    assert dedupe_key in raised.value.dedupe_key

    with pytest.raises(errors.DuplicateJobError) as raised:
        queries.SyncQueries(pgdriver).enqueue("...", None, dedupe_key=dedupe_key)
    assert dedupe_key in raised.value.dedupe_key


async def test_enqueue_on_conflict_skip_single(
    apgdriver: db.Driver,
    pgdriver: db.SyncDriver,
) -> None:
    aq = queries.Queries(apgdriver)

    (first,) = await aq.enqueue("ep", None, dedupe_key="k", on_conflict="skip")
    assert first is not None
    assert sum(x.count for x in await aq.queue_size()) == 1

    assert await aq.enqueue("ep", None, dedupe_key="k", on_conflict="skip") == [None]
    assert sum(x.count for x in await aq.queue_size()) == 1

    sq = queries.SyncQueries(pgdriver)
    assert sq.enqueue("ep", None, dedupe_key="k", on_conflict="skip") == [None]
    assert sum(x.count for x in sq.queue_size()) == 1


async def fetch_jobs_by_id(
    driver: db.Driver, ids: list[models.JobId | None]
) -> dict[object, dict[str, object]]:
    sql = f"SELECT id, entrypoint, payload FROM {DBSettings().queue_table} WHERE id = ANY($1)"
    return {r["id"]: r for r in await driver.fetch(sql, [x for x in ids if x is not None])}


async def test_enqueue_on_conflict_skip_batch_preserves_shape(apgdriver: db.Driver) -> None:
    """Skip mode returns one entry per input; ids land on the matching rows."""
    aq = queries.Queries(apgdriver)

    await aq.enqueue("existing", None, dedupe_key="b")

    ids = await aq.enqueue(
        ["ep_0", "ep_1", "ep_2"],
        [b"0", b"1", b"2"],
        [0, 0, 0],
        dedupe_key=["a", "b", "c"],
        on_conflict="skip",
    )
    assert [x is None for x in ids] == [False, True, False]

    rows = await fetch_jobs_by_id(apgdriver, ids)
    for position in (0, 2):
        assert rows[ids[position]]["entrypoint"] == f"ep_{position}"
        assert rows[ids[position]]["payload"] == f"{position}".encode()


async def test_enqueue_on_conflict_skip_interleaved_null_keys(apgdriver: db.Driver) -> None:
    aq = queries.Queries(apgdriver)

    await aq.enqueue("existing", None, dedupe_key="dup")

    ids = await aq.enqueue(
        ["ep_0", "ep_1", "ep_2", "ep_3"],
        [b"0", b"1", b"2", b"3"],
        [0, 0, 0, 0],
        dedupe_key=[None, "dup", None, "new"],
        on_conflict="skip",
    )
    assert [x is None for x in ids] == [False, True, False, False]

    rows = await fetch_jobs_by_id(apgdriver, ids)
    for position in (0, 2, 3):
        assert rows[ids[position]]["entrypoint"] == f"ep_{position}"
        assert rows[ids[position]]["payload"] == f"{position}".encode()


async def test_enqueue_on_conflict_skip_within_batch_duplicate(apgdriver: db.Driver) -> None:
    aq = queries.Queries(apgdriver)

    ids = await aq.enqueue(
        ["ep", "ep"],
        [None, None],
        [0, 0],
        dedupe_key=["k", "k"],
        on_conflict="skip",
    )
    assert ids[0] is not None
    assert ids[1] is None
    assert sum(x.count for x in await aq.queue_size()) == 1


async def test_enqueue_on_conflict_skip_no_log_for_skipped(apgdriver: db.Driver) -> None:
    aq = queries.Queries(apgdriver)

    (first,) = await aq.enqueue("ep", None, dedupe_key="k")
    ids = await aq.enqueue(
        ["ep", "ep"],
        [None, None],
        [0, 0],
        dedupe_key=["k", "other"],
        on_conflict="skip",
    )
    assert ids[0] is None
    second = ids[1]
    assert second is not None

    logged_job_ids = [log.job_id for log in await aq.queue_log() if log.status == "queued"]
    assert sorted(logged_job_ids) == sorted([first, second])


async def test_enqueue_on_conflict_skip_all_new_keys(apgdriver: db.Driver) -> None:
    aq = queries.Queries(apgdriver)

    ids = await aq.enqueue(
        ["ep_a", "ep_b"],
        [None, None],
        [0, 0],
        dedupe_key=["a", "b"],
        on_conflict="skip",
    )
    assert all(x is not None for x in ids)
    assert sum(x.count for x in await aq.queue_size()) == 2


@pytest.mark.parametrize("batch_size", (2, 10))
async def test_enqueue_on_conflict_skip_concurrent(
    dsn: str,
    batch_size: int,
    apgdriver: db.Driver,
) -> None:
    async with asyncpg.create_pool(dsn=dsn) as pool:
        results = await asyncio.gather(
            *[
                queries.Queries(db.AsyncpgPoolDriver(pool)).enqueue(
                    "ep",
                    None,
                    dedupe_key="test_enqueue_on_conflict_skip_concurrent",
                    on_conflict="skip",
                )
                for _ in range(batch_size)
            ],
        )

    inserted = [x for (x,) in results if x is not None]
    assert len(inserted) == 1
    assert sum(x.count for x in await queries.Queries(apgdriver).queue_size()) == 1


async def test_enqueue_on_conflict_update_priority_only_raises(
    apgdriver: db.Driver,
    pgdriver: db.SyncDriver,
) -> None:
    """A duplicate raises the active job's priority, and never lowers it (#679)."""
    aq = queries.Queries(apgdriver)
    (job_id,) = await aq.enqueue("ep", None, priority=1, dedupe_key="k")

    bumped = await aq.enqueue("ep", None, 5, dedupe_key="k", on_conflict="update_priority")
    assert bumped == [job_id]
    assert [(x.priority, x.count) for x in await aq.queue_size()] == [(5, 1)]

    lowered = await aq.enqueue("ep", None, 2, dedupe_key="k", on_conflict="update_priority")
    assert lowered == [job_id]
    assert [(x.priority, x.count) for x in await aq.queue_size()] == [(5, 1)]

    sq = queries.SyncQueries(pgdriver)
    assert sq.enqueue("ep", None, 9, dedupe_key="k", on_conflict="update_priority") == [job_id]
    assert [(x.priority, x.count) for x in sq.queue_size()] == [(9, 1)]


async def test_enqueue_on_conflict_update_priority_batch(apgdriver: db.Driver) -> None:
    """New keys insert, an active key maps to its job, and only new jobs are logged (#679)."""
    aq = queries.Queries(apgdriver)
    (existing,) = await aq.enqueue("ep", None, dedupe_key="dup")

    ids = await aq.enqueue(
        ["ep", "ep", "ep", "ep"],
        [None, None, None, None],
        [3, 3, 3, 3],
        dedupe_key=[None, "dup", None, "new"],
        on_conflict="update_priority",
    )

    assert ids[1] == existing
    assert len(set(ids)) == 4
    assert sum(x.count for x in await aq.queue_size()) == 4
    logged = [log.job_id for log in await aq.queue_log() if log.status == "queued"]
    assert sorted(logged) == sorted([existing, ids[0], ids[2], ids[3]])


async def test_enqueue_on_conflict_update_priority_rejects_repeated_key(
    apgdriver: db.Driver,
) -> None:
    aq = queries.Queries(apgdriver)

    with pytest.raises(ValueError, match="at most once"):
        await aq.enqueue(
            ["ep", "ep"],
            [None, None],
            [0, 0],
            dedupe_key=["k", "k"],
            on_conflict="update_priority",
        )
    assert await aq.queue_size() == []


async def test_enqueue_on_conflict_update_priority_moves_job_ahead(apgdriver: db.Driver) -> None:
    """The bumped job is dequeued first; once picked, a duplicate adds no job (#679)."""
    aq = queries.Queries(apgdriver)
    (job_id,) = await aq.enqueue("ep", None, priority=0, dedupe_key="k")
    await aq.enqueue("ep", None, priority=1)
    await aq.enqueue("ep", None, 10, dedupe_key="k", on_conflict="update_priority")

    jobs = await aq.dequeue(
        1,
        {QueueEntrypoint("ep"): queries.EntrypointExecutionParameter(0)},
        QueueManagerId(uuid.uuid4()),
        None,
        heartbeat_timeout=timedelta(seconds=30),
    )
    assert [job.id for job in jobs] == [job_id]

    again = await aq.enqueue("ep", None, 20, dedupe_key="k", on_conflict="update_priority")
    assert again == [job_id]
    assert sum(x.count for x in await aq.queue_size()) == 2


@pytest.mark.parametrize("limit", (None, 10))
@pytest.mark.parametrize("last", (None, timedelta(minutes=5)))
@pytest.mark.parametrize("N", (2, 10))
async def test_log_statistics(
    apgdriver: db.Driver,
    limit: int | None,
    last: timedelta | None,
    N: int,
) -> None:
    q = queries.Queries(apgdriver)

    # Enqueue jobs
    await q.enqueue(["placeholder"] * N, [None] * N, [0] * N)

    # Log jobs
    jobs = await q.dequeue(
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        batch_size=N,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )
    assert len(jobs) == N
    for job in jobs:
        await q.log_jobs([(job, "successful", None)])

    # Fetch statistics
    stats = await q.log_statistics(limit=limit, last=last)

    assert sum(x.count for x in stats if x.status == "queued") == N
    assert sum(x.count for x in stats if x.status == "picked") == N
    assert sum(x.count for x in stats if x.status == "successful") == N
    assert sum(x.count for x in stats) == 3 * N


@pytest.mark.parametrize(
    ("limit", "last", "expected"),
    [
        (None, None, ["old", "recent_3", "recent_2", "recent_1"]),
        (2, None, ["old", "recent_3"]),
        (None, timedelta(hours=1), ["recent_3", "recent_2", "recent_1"]),
        (2, timedelta(hours=1), ["recent_3", "recent_2"]),
    ],
)
async def test_log_statistics_window_and_cap(
    apgdriver: db.Driver,
    limit: int | None,
    last: timedelta | None,
    expected: list[str],
) -> None:
    """Rows older than *last* drop out before *limit* caps the rest, highest id first."""
    q = queries.Queries(apgdriver)
    # Inserted last, the old row comes first in id order; only the window can skip it.
    for entrypoint, age in (
        ("recent_1", timedelta(0)),
        ("recent_2", timedelta(0)),
        ("recent_3", timedelta(0)),
        ("old", timedelta(hours=2)),
    ):
        await apgdriver.execute(
            f"""
            INSERT INTO {q.qbq.qualified.statistics_table}
                (created, count, priority, status, entrypoint)
            VALUES (NOW() - $1::interval, 1, 0, 'successful', $2)
            """,
            age,
            entrypoint,
        )

    stats = await q.log_statistics(limit=limit, last=last)

    assert [x.entrypoint for x in stats] == expected


async def _unaggregated_count(q: queries.Queries) -> int:
    rows = await q.driver.fetch(q.qbq.build_unaggregated_log_count_query())
    return cell(rows[0], "unaggregated", int)


async def _log_n_successful(q: queries.Queries, N: int) -> None:
    await q.enqueue(["placeholder"] * N, [None] * N, [0] * N)
    jobs = await q.dequeue(
        entrypoints={QueueEntrypoint("placeholder"): queries.EntrypointExecutionParameter(0)},
        batch_size=N,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )
    assert len(jobs) == N
    for job in jobs:
        await q.log_jobs([(job, "successful", None)])


async def test_aggregate_logs_populates_statistics_without_read(apgdriver: db.Driver) -> None:
    """aggregate_logs folds log rows into statistics with no log_statistics read."""
    q = queries.Queries(apgdriver)
    N = 5
    await _log_n_successful(q, N)

    assert await _unaggregated_count(q) > 0

    await q.aggregate_logs()

    assert await _unaggregated_count(q) == 0
    stats_query = q.qbq.build_log_statistics_query(limit=None, last=None)
    stats = await q.driver.fetch(stats_query.sql, *stats_query.args)
    assert sum(cell(r, "count", int) for r in stats) == 3 * N  # queued + picked + successful


async def test_aggregate_logs_advisory_lock_skips_when_held(
    apgdriver: db.Driver,
    dsn: str,
) -> None:
    """aggregate_logs no-ops while another session holds the aggregation advisory lock."""
    q = queries.Queries(apgdriver)
    N = 4
    await _log_n_successful(q, N)

    lock_key = f"hashtext('{q.qbq.qualified.statistics_table}')"

    # Hold the advisory xact lock in a separate session for the duration.
    holder = await asyncpg.connect(dsn=dsn)
    try:
        tx = holder.transaction()
        await tx.start()
        await holder.execute(f"SELECT pg_advisory_xact_lock({lock_key})")

        # Lock held -> aggregation must be a no-op.
        await q.aggregate_logs()
        assert await _unaggregated_count(q) == 3 * N

        await tx.rollback()  # release the lock
    finally:
        await holder.close()

    # Lock free -> aggregation proceeds.
    await q.aggregate_logs()
    assert await _unaggregated_count(q) == 0


async def statistics_total(q: queries.Queries) -> int:
    stats_query = q.qbq.build_log_statistics_query(limit=None, last=None)
    stats = await q.driver.fetch(stats_query.sql, *stats_query.args)
    return sum(cell(r, "count", int) for r in stats)


async def read_statistics(q: queries.Queries, reader: str) -> None:
    if reader == "log_statistics":
        await q.log_statistics(limit=None)
    elif reader == "throughput_summary":
        await q.throughput_summary()
    else:
        await q.throughput_timeseries(timedelta(hours=1))


async def wait_until_waiting_on_lock(dsn: str, pid: int) -> bool:
    watcher = await asyncpg.connect(dsn=dsn)
    try:
        for _ in range(250):
            waiting = await watcher.fetchval(
                "SELECT wait_event_type = 'Lock' FROM pg_stat_activity WHERE pid = $1",
                pid,
            )
            if waiting:
                return True
            await asyncio.sleep(0.02)
        return False
    finally:
        await watcher.close()


@pytest.mark.parametrize(
    "reader", ("log_statistics", "throughput_summary", "throughput_timeseries")
)
@pytest.mark.parametrize("holder_aggregates", ("aggregate_logs", "log_statistics"))
async def test_overlapping_aggregation_counts_each_log_row_once(
    apgdriver: db.Driver,
    dsn: str,
    holder_aggregates: str,
    reader: str,
) -> None:
    """A stats read that overlaps another aggregation does not count its rows again."""
    q = queries.Queries(apgdriver)
    N = 4
    await _log_n_successful(q, N)
    assert await _unaggregated_count(q) == 3 * N
    assert await statistics_total(q) == 0
    rows = await apgdriver.fetch("SELECT pg_backend_pid() AS pid")
    reader_pid = cell(rows[0], "pid", int)

    # Another session (a worker's tick or another reader) has flagged the rows
    # but not committed yet when this read starts.
    holder = await asyncpg.connect(dsn=dsn)
    read: asyncio.Task[None] | None = None
    try:
        hq = queries.Queries(db.AsyncpgDriver(holder))
        tx = holder.transaction()
        await tx.start()
        if holder_aggregates == "aggregate_logs":
            await hq.aggregate_logs()
        else:
            await hq.log_statistics(limit=None)
        assert await _unaggregated_count(hq) == 0

        read = asyncio.create_task(read_statistics(q, reader))
        assert await wait_until_waiting_on_lock(dsn, reader_pid)
        await tx.commit()
        async with asyncio.timeout(10):
            await read
    finally:
        if read is not None and not read.done():  # ty: ignore[redundant-condition-strict]
            read.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await read
        await holder.close()

    assert await _unaggregated_count(q) == 0
    assert await statistics_total(q) == 3 * N  # queued + picked + successful


async def test_aggregate_logs_while_another_aggregation_is_uncommitted(
    apgdriver: db.Driver,
    dsn: str,
) -> None:
    """A second worker tick no-ops on the advisory lock; the first one's counts stand."""
    q = queries.Queries(apgdriver)
    N = 4
    await _log_n_successful(q, N)

    holder = await asyncpg.connect(dsn=dsn)
    try:
        hq = queries.Queries(db.AsyncpgDriver(holder))
        tx = holder.transaction()
        await tx.start()
        await hq.aggregate_logs()
        assert await _unaggregated_count(hq) == 0

        async with asyncio.timeout(10):
            await q.aggregate_logs()
        # The second tick lost the advisory lock and did nothing.
        assert await _unaggregated_count(q) == 3 * N
        assert await statistics_total(q) == 0
        await tx.commit()
    finally:
        await holder.close()

    assert await _unaggregated_count(q) == 0
    assert await statistics_total(q) == 3 * N


async def test_upgrade_from_legacy_composite_index_still_aggregates(
    apgdriver: db.Driver,
) -> None:
    """An install carrying #668's composite aggregation index upgrades and aggregates.

    Reverting the index only matters if the migration SQL is sound: the
    schema-qualified DROP must find the index, the CREATE must not collide, and
    re-running upgrade must stay a no-op. Drive the real upgrade + aggregation
    path against a seeded legacy composite so a broken migration fails here --
    the index shape alone has no behavioral effect worth asserting.
    """
    log_table = DBSettings().queue_table_log
    index = f"{log_table}_not_aggregated"
    q = queries.Queries(apgdriver)

    # Recreate the fattened index #668 shipped to fresh installs of its era.
    await apgdriver.execute(f"DROP INDEX {index};")
    await apgdriver.execute(
        f"CREATE INDEX {index} ON {log_table} "
        "(entrypoint, priority, status, created) WHERE not aggregated;"
    )

    # Upgrade rebuilds the index and stays idempotent across repeated runs.
    await q.upgrade()
    assert await q.table_has_index(log_table, index)
    await q.upgrade()
    assert await q.table_has_index(log_table, index)

    # The aggregation path that relies on this index still folds log -> stats.
    N = 5
    await _log_n_successful(q, N)
    assert await _unaggregated_count(q) > 0
    await q.aggregate_logs()
    assert await _unaggregated_count(q) == 0
    stats_query = q.qbq.build_log_statistics_query(limit=None, last=None)
    stats = await q.driver.fetch(stats_query.sql, *stats_query.args)
    assert sum(cell(r, "count", int) for r in stats) == 3 * N  # queued + picked + successful


async def test_enqueue_with_headers(apgdriver: db.Driver) -> None:
    q = queries.Queries(apgdriver)
    headers = {"trace": "abc"}
    await q.enqueue("header_task", None, headers=headers)

    jobs = await q.dequeue(
        entrypoints={QueueEntrypoint("header_task"): queries.EntrypointExecutionParameter(0)},
        batch_size=1,
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )

    assert len(jobs) == 1
    assert jobs[0].headers == headers
    await q.log_jobs([(jobs[0], "successful", None)])


async def test_dequeue_returns_batch_with_non_object_headers(apgdriver: db.Driver) -> None:
    """A job whose headers are not a JSON object dequeues with its batch."""
    q = queries.Queries(apgdriver)
    (plain,) = await q.enqueue("ep", None)
    # A producer that writes the row itself, as in the PostgREST guide, can store any jsonb.
    (row,) = await apgdriver.fetch(
        f"""INSERT INTO {q.qbq.settings.queue_table} (priority, entrypoint, status, headers)
        VALUES (0, 'ep', 'queued', '[1]') RETURNING id"""
    )
    bad = JobId(cell(row, "id", int))

    jobs = await q.dequeue(
        batch_size=10,
        entrypoints={QueueEntrypoint("ep"): queries.EntrypointExecutionParameter(0)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )

    assert {job.id: job.headers for job in jobs} == {plain: None, bad: None}


async def test_queue_log_reads_a_traceback_that_is_not_a_json_object(apgdriver: db.Driver) -> None:
    """A log row whose traceback is not a JSON object reads as no traceback."""
    q = queries.Queries(apgdriver)
    await q.clear_queue_log()
    await apgdriver.execute(
        f"""INSERT INTO {q.qbq.settings.queue_table_log}
        (job_id, status, priority, entrypoint, traceback) VALUES (1, 'exception', 0, 'ep', '[1]')"""
    )

    assert [log.traceback for log in await q.queue_log()] == [None]


async def test_queries_from_asyncpg_connection(dsn: str) -> None:
    """Test creating Queries from an asyncpg connection."""
    connection = await asyncpg.connect(dsn=dsn)
    try:
        q = queries.Queries.from_asyncpg_connection(connection)

        # Verify the instance is properly configured
        assert isinstance(q, queries.Queries)
        assert isinstance(q.driver, db.AsyncpgDriver)

        # Test that it can be used to enqueue jobs
        await q.enqueue("test_job", b"payload")
        queue_sizes = await q.queue_size()
        assert sum(x.count for x in queue_sizes) > 0
    finally:
        await connection.close()


async def test_queries_from_asyncpg_pool(dsn: str) -> None:
    """Test creating Queries from an asyncpg connection pool."""
    pool = await asyncpg.create_pool(dsn=dsn, min_size=2, max_size=5)
    try:
        q = queries.Queries.from_asyncpg_pool(pool)

        # Verify the instance is properly configured
        assert isinstance(q, queries.Queries)
        assert isinstance(q.driver, db.AsyncpgPoolDriver)

        # Test that it can be used to enqueue jobs
        await q.enqueue("test_job", b"payload")
        queue_sizes = await q.queue_size()
        assert sum(x.count for x in queue_sizes) > 0
    finally:
        await pool.close()


async def test_enqueue_on_pool_connection_follows_its_transaction(
    dsn: str, apgdriver: db.Driver
) -> None:
    """An enqueue on an acquired pool connection commits and rolls back with its transaction."""
    async with asyncpg.create_pool(dsn=dsn) as pool, pool.acquire() as connection:
        q = queries.Queries(db.AsyncpgDriver(connection))
        with pytest.raises(RuntimeError):  # noqa: PT012 - the raise must leave the transaction
            async with connection.transaction():
                await q.enqueue("rolled_back", None)
                raise RuntimeError
        async with connection.transaction():
            await q.enqueue("committed", None)

    assert [(x.entrypoint, x.count) for x in await queries.Queries(apgdriver).queue_size()] == [
        ("committed", 1)
    ]


async def test_queries_from_psycopg_connection(dsn: str) -> None:
    """Test creating Queries from a psycopg async connection."""
    connection = await psycopg.AsyncConnection.connect(dsn, autocommit=True)
    try:
        q = queries.Queries.from_psycopg_connection(connection)

        # Verify the instance is properly configured
        assert isinstance(q, queries.Queries)
        assert isinstance(q.driver, db.PsycopgDriver)

        # Test that it can be used to enqueue jobs
        await q.enqueue("test_job", b"payload")
        queue_sizes = await q.queue_size()
        assert sum(x.count for x in queue_sizes) > 0
    finally:
        await connection.close()
