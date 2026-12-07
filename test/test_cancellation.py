from __future__ import annotations

import asyncio
from datetime import timedelta
from typing import Self

import pytest

from pgqueuer import db
from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.errors import RetryRequested
from pgqueuer.models import AnyEvent, CancellationEvent, Job
from pgqueuer.ports.driver import NotifyCallback
from pgqueuer.qm import QueueManager
from pgqueuer.queries import Queries
from pgqueuer.types import JobId, QueueExecutionMode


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


class RecordingCancelDriver(db.Driver):
    """Driver double recording execute/notify ordering and payloads."""

    def __init__(
        self,
        *,
        fail_execute: Exception | None = None,
        yield_in_execute: bool = False,
    ) -> None:
        self.fail_execute = fail_execute
        self.yield_in_execute = yield_in_execute
        self.events: list[str] = []
        self.notified_payloads: list[str] = []
        self.shutdown_event = asyncio.Event()

    async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
        raise NotImplementedError

    async def execute(self, query: str, *args: object) -> str:
        self.events.append("execute:start")
        if self.yield_in_execute:
            await asyncio.sleep(0)
        if self.fail_execute is not None:
            raise self.fail_execute
        self.events.append("execute:end")
        return ""

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        raise NotImplementedError

    async def notify(self, channel: str, payload: str) -> None:
        self.events.append("notify")
        self.notified_payloads.append(payload)

    @property
    def shutdown(self) -> asyncio.Event:
        return self.shutdown_event

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None


async def test_mark_job_as_cancelled_executes_before_notifying() -> None:
    """DB execute must complete before cancellation NOTIFY is sent."""
    driver = RecordingCancelDriver(yield_in_execute=True)
    q = Queries(driver)

    await q.mark_job_as_cancelled([JobId(1)])

    assert driver.events == ["execute:start", "execute:end", "notify"]


async def test_mark_job_as_cancelled_does_not_notify_when_execute_fails() -> None:
    """No cancellation NOTIFY may be sent when DB execute raises."""
    driver = RecordingCancelDriver(
        fail_execute=RuntimeError("db failed"),
        yield_in_execute=True,
    )
    q = Queries(driver)

    with pytest.raises(RuntimeError, match="db failed"):
        await q.mark_job_as_cancelled([JobId(1)])

    assert driver.notified_payloads == []


async def test_mark_job_as_cancelled_deduplicates_notified_ids() -> None:
    """Cancellation NOTIFY payload must deduplicate repeated job IDs."""
    driver = RecordingCancelDriver()
    q = Queries(driver)

    await q.mark_job_as_cancelled([JobId(7), JobId(7)])

    assert len(driver.notified_payloads) == 1
    event = AnyEvent.model_validate_json(driver.notified_payloads[0]).root
    assert isinstance(event, CancellationEvent)
    assert event.ids == [JobId(7)]
