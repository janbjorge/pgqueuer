import asyncio
import asyncio.selector_events
import contextlib
from collections import Counter
from collections.abc import Generator
from datetime import timedelta

import pytest

from pgqueuer import db, queries
from pgqueuer.adapters.persistence.query_helpers import cell
from pgqueuer.domain.settings import DBSettings
from pgqueuer.models import Job
from pgqueuer.qm import QueueManager
from pgqueuer.types import JobId, QueueManagerId

# Buffer timing is challenging due to built-in jitter, which helps avoid too
# much concurrent writing.


async def test_cancellation_marks_canceled_no_retry(apgdriver: db.Driver) -> None:
    """A cancel of the running dispatch marks the job 'canceled' with no retry (GH #630)."""
    retry_timer = timedelta(seconds=0.100)
    qm = QueueManager(queries.Queries(apgdriver))
    calls = Counter[JobId]()

    @qm.entrypoint("fetch")
    async def fetch(context: Job) -> None:
        calls[context.id] += 1
        qm.shutdown.set()
        # Cancel the dispatch task, as a shutdown does. The cancel lands at the next await.
        task = asyncio.current_task()
        assert task is not None
        task.cancel()
        await asyncio.sleep(0)

    await qm.queries.enqueue(["fetch"], [None], [0])

    await qm.run(dequeue_timeout=timedelta(seconds=0), heartbeat_timeout=retry_timer)

    assert sum(calls.values()) == 1, f"Expected one call, got {dict(calls)}"

    log = await qm.queries.queue_log()
    canceled = [e for e in log if e.status == "canceled"]
    assert len(canceled) == 1, f"Expected one 'canceled' log entry, got {log}"


async def test_heartbeat_db_datetime(apgdriver: db.Driver) -> None:
    retry_timer = timedelta(seconds=0.150)
    event = asyncio.Event()
    started = asyncio.Event()
    qm = QueueManager(queries.Queries(apgdriver))

    async def fetch_db_heartbeat(jobid: JobId) -> timedelta:
        sql = f"""SELECT NOW() - heartbeat AS dt FROM {DBSettings().queue_table} WHERE id = ANY($1::bigint[])"""  # noqa: E501
        rows = await apgdriver.fetch(sql, [jobid])
        assert len(rows) == 1
        return cell(rows[0], "dt", timedelta)

    @qm.entrypoint("fetch")
    async def fetch(context: Job) -> None:
        started.set()
        await event.wait()

    jid, *_ = await qm.queries.enqueue(["fetch"], [None], [0])

    async def entrypoint_waiter() -> None:
        await started.wait()
        await asyncio.sleep(retry_timer.total_seconds() * 2)
        event.set()
        qm.shutdown.set()

    async def poller() -> list[timedelta]:
        # Until the job is picked, heartbeat holds the enqueue time and ages
        # with however long qm.run takes to start.
        await started.wait()
        samples = list[timedelta]()
        while not event.is_set():
            samples.append(await fetch_db_heartbeat(jid))
        return samples

    samples, *_ = await asyncio.gather(
        poller(),
        qm.run(dequeue_timeout=timedelta(seconds=0), heartbeat_timeout=retry_timer),
        entrypoint_waiter(),
    )

    assert samples
    leeway = retry_timer / 10
    for sample in samples:
        assert sample - leeway < retry_timer, (sample, retry_timer, sample - retry_timer)


async def test_job_not_retried_while_running(
    apgdriver: db.Driver, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Job should not be retried while still running (issue #430)."""
    retry_timer = timedelta(seconds=0.1)
    waiter = asyncio.Event()
    calls = 0
    qm = QueueManager(queries.Queries(apgdriver))

    async def no_heartbeat(
        job_ids: list[JobId],
        *,
        queue_manager_id: QueueManagerId | None = None,
    ) -> None:
        return None

    # No heartbeat lands, so the running job goes stale and the worker's own dequeue re-picks it.
    monkeypatch.setattr(qm.queries, "update_heartbeat", no_heartbeat)

    @qm.entrypoint("fetch")
    async def fetch(job: Job) -> None:
        nonlocal calls
        calls += 1
        # Run longer than the retry timer to expose premature retry
        await waiter.wait()

    await qm.queries.enqueue(["fetch"], [None], [0])

    async def stopper() -> None:
        await asyncio.sleep(retry_timer.total_seconds() * 10)
        waiter.set()
        qm.shutdown.set()

    await asyncio.gather(
        qm.run(dequeue_timeout=timedelta(seconds=0), heartbeat_timeout=retry_timer),
        stopper(),
    )

    # Expect only a single execution
    assert calls == 1


async def test_job_reruns_after_its_dispatch_dies_before_it_starts(apgdriver: db.Driver) -> None:
    """A dispatch that fails before running the job must not block its re-pick."""
    ran = asyncio.Event()

    class FailFirstSpan:
        def __init__(self) -> None:
            self.spans = 0

        def trace_publish(self, entrypoints: list[str]) -> Generator[dict[str, object], None, None]:
            for _ in entrypoints:
                yield {}

        def trace_process(self, job: Job) -> contextlib.AbstractAsyncContextManager[None]:
            # The call fails before the job starts. An error in the span is a job error.
            self.spans += 1
            if self.spans == 1:
                raise RuntimeError("span failed")
            return contextlib.nullcontext()

    qm = QueueManager(queries.Queries(apgdriver), tracer=FailFirstSpan())

    @qm.entrypoint("fetch")
    async def fetch(job: Job) -> None:
        ran.set()

    await qm.queries.enqueue(["fetch"], [None], [0])

    async def stopper() -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(ran.wait(), timeout=3)
        qm.shutdown.set()

    await asyncio.gather(
        qm.run(dequeue_timeout=timedelta(seconds=0), heartbeat_timeout=timedelta(seconds=0.2)),
        stopper(),
    )

    assert ran.is_set()
