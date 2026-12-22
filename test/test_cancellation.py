import asyncio
import uuid
from datetime import timedelta
from typing import Any

import pytest

from pgqueuer import db
from pgqueuer.adapters.connections import connect_asyncpg
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.errors import RetryRequested
from pgqueuer.models import AnyEvent, CancellationEvent, Job
from pgqueuer.ports.repository import EntrypointExecutionParameter
from pgqueuer.qm import QueueManager
from pgqueuer.queries import Queries
from pgqueuer.types import JobId, QueueEntrypoint, QueueExecutionMode, QueueManagerId


@pytest.mark.parametrize("N", (1, 4, 32, 100))
async def test_cancellation_async(
    apgdriver: db.Driver,
    N: int,
) -> None:
    event = asyncio.Event()
    cancel_called_not_cancel_called = list[bool]()
    q = Queries(apgdriver)
    qm = QueueManager(Queries(apgdriver), resources={"test_key": "async"})

    @qm.entrypoint("to_be_canceled")
    async def to_be_canceled(job: Job) -> None:
        scope = qm.get_context(job.id).cancellation
        assert qm.get_context(job.id).resources["test_key"] == "async"
        await event.wait()
        cancel_called_not_cancel_called.append(scope.cancel_called)

    job_ids = await q.enqueue(
        ["to_be_canceled"] * N,
        [f"{n}".encode() for n in range(N)],
        [0] * N,
    )

    async def waiter() -> None:
        while sum(x.count for x in await q.queue_size() if x.status == "picked") < N:
            await asyncio.sleep(0.01)

        await q.mark_job_as_cancelled(job_ids)
        event.set()

        qm.shutdown.set()

    await asyncio.gather(
        qm.run(dequeue_timeout=timedelta(seconds=0.0)),
        waiter(),
    )

    assert sum(cancel_called_not_cancel_called) == N

    # Logged as canceled

    assert sum(x.status == "canceled" for x in await q.queue_log()) == N


async def test_cancellation_drain_mode(apgdriver: db.Driver) -> None:
    N = 10
    event = asyncio.Event()
    q = Queries(apgdriver)
    qm = QueueManager(Queries(apgdriver), resources={"test_key": "drain"})

    @qm.entrypoint("to_be_canceled")
    async def to_be_canceled(job: Job) -> None:
        ctx = qm.get_context(job.id)
        with ctx.cancellation:
            assert ctx.resources["test_key"] == "drain"
            await event.wait()

    jids = await q.enqueue(
        ["to_be_canceled"] * N,
        [f"{n}".encode() for n in range(N)],
        [0] * N,
    )

    async def cancel_after() -> None:
        await asyncio.sleep(0.5)
        await q.mark_job_as_cancelled(jids)

    await asyncio.gather(
        cancel_after(),
        qm.run(mode=QueueExecutionMode.drain),
    )

    assert sum(x.status == "canceled" for x in await q.queue_log()) == N


async def test_cancelled_error_from_job_code_fails_the_job(queries: InMemoryQueries) -> None:
    """A CancelledError from job code with no cancel request fails the job."""
    qm = QueueManager(queries)

    @qm.entrypoint("ep")
    async def handler(job: Job) -> None:
        raise asyncio.CancelledError

    await queries.enqueue(["ep"], [None], [0])
    async with asyncio.timeout(5):
        await qm.run(mode=QueueExecutionMode.drain, dequeue_timeout=timedelta(seconds=1))

    log = await queries.queue_log()
    assert [entry.status for entry in log] == ["queued", "picked", "exception"]
    assert log[-1].traceback is not None
    assert log[-1].traceback.exception_type == "CancelledError"


async def test_retry_after_cancel_ends_the_job_canceled(queries: InMemoryQueries) -> None:
    """A retry request after the worker saw a cancel ends the job canceled, with no re-run."""
    qm = QueueManager(queries)

    @qm.entrypoint("ep")
    async def handler(job: Job) -> None:
        if job.attempts > 0:
            return
        await queries.mark_job_as_cancelled([job.id])
        with qm.get_context(job.id).cancellation:
            await asyncio.Event().wait()  # The cancel ends this wait when it reaches the worker.
        raise RetryRequested

    await queries.enqueue(["ep"], [None], [0])
    async with asyncio.timeout(5):
        await qm.run(mode=QueueExecutionMode.drain, dequeue_timeout=timedelta(seconds=1))

    log = await queries.queue_log()
    assert [entry.status for entry in log] == ["queued", "picked", "canceled"]


async def test_cancel_too_large_for_one_notify_payload(apgdriver: db.Driver) -> None:
    """A listener receives each id of a cancel too large for one NOTIFY payload."""
    q = Queries(apgdriver)
    ids = [JobId(n) for n in range(2000)]
    notices = asyncio.Queue[str | bytes | bytearray]()
    await q.add_listener(q.qbq.settings.channel, notices.put_nowait)

    await q.mark_job_as_cancelled(ids)

    notified = list[JobId]()
    async with asyncio.timeout(5):
        while len(notified) < len(ids):
            event = AnyEvent.model_validate_json(await notices.get()).root
            if isinstance(event, CancellationEvent):
                notified += event.ids
    assert sorted(notified) == ids


async def test_cancel_logs_a_repeated_id_once(apgdriver: db.Driver) -> None:
    q = Queries(apgdriver)
    (jid,) = await q.enqueue(["to_be_canceled"], [None], [0])

    await q.mark_job_as_cancelled([jid, jid])

    assert [log.job_id for log in await q.queue_log() if log.status == "canceled"] == [jid]


async def test_cancel_does_not_notify_when_the_update_fails() -> None:
    driver = InMemoryDriver()
    notified: list[str] = []

    async def execute(query: str, *args: object) -> str:
        await asyncio.sleep(0)
        raise RuntimeError("db failed")

    async def notify(channel: str, payload: str) -> None:
        notified.append(payload)

    driver.execute = execute
    driver.notify = notify

    with pytest.raises(RuntimeError, match="db failed"):
        await Queries(driver).mark_job_as_cancelled([JobId(1)])

    assert notified == []


async def test_cancel_sticks_when_a_claim_commits_during_it(
    apgdriver: db.Driver,
    dsn: str,
) -> None:
    """A cancel that waits for a claim's row lock still marks the claimed row."""
    q = Queries(apgdriver)
    await q.enqueue(["ep"], [None], [0])
    async with connect_asyncpg(dsn=dsn) as other:
        async with other.transaction():
            (job,) = await Queries(db.AsyncpgDriver(other)).dequeue(
                1,
                {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)},
                QueueManagerId(uuid.uuid4()),
                None,
                timedelta(seconds=30),
            )
            cancel = asyncio.create_task(q.mark_job_as_cancelled([job.id]))
            await asyncio.sleep(0.5)
            assert not cancel.done()
        await cancel

    rows = await apgdriver.fetch("SELECT cancel_requested FROM pgqueuer")
    assert rows[0]["cancel_requested"] is not None


async def test_cancel_notified_before_the_job_is_registered(
    queries: InMemoryQueries, monkeypatch: pytest.MonkeyPatch
) -> None:
    qm = QueueManager(queries)
    cancelled: list[bool] = []
    claim = queries.dequeue

    async def cancel_before_the_reply(*args: Any, **kwargs: Any) -> list[Job]:
        jobs = await claim(*args, **kwargs)
        if jobs:
            await queries.mark_job_as_cancelled([job.id for job in jobs])
            await asyncio.sleep(0.05)
        return jobs

    monkeypatch.setattr(queries, "dequeue", cancel_before_the_reply)

    @qm.entrypoint("ep")
    async def handler(job: Job) -> None:
        cancelled.append(qm.get_context(job.id).cancellation.cancel_called)

    await queries.enqueue(["ep"], [None], [0])
    async with asyncio.timeout(5):
        await qm.run(mode=QueueExecutionMode.drain)

    assert cancelled in ([], [True])
