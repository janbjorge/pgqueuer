import asyncio
import logging
from datetime import timedelta

import pytest

from pgqueuer.applications import PgQueuer
from pgqueuer.models import Job


async def test_pgqueuer_run_propagates_scheduler_failure(caplog: pytest.LogCaptureFixture) -> None:
    pgq = PgQueuer.in_memory()
    queue_cancelled = asyncio.Event()

    async def queue_manager_run(**_kwargs: object) -> None:
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            queue_cancelled.set()
            raise

    async def scheduler_manager_run() -> None:
        raise RuntimeError("scheduler failure")

    pgq.qm.run = queue_manager_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    pgq.sm.run = scheduler_manager_run

    with caplog.at_level(logging.ERROR), pytest.raises(RuntimeError, match="scheduler failure"):
        await pgq.run()

    assert not caplog.records
    assert pgq.shutdown.is_set()
    assert queue_cancelled.is_set()


async def test_pgqueuer_run_propagates_queue_failure(caplog: pytest.LogCaptureFixture) -> None:
    pgq = PgQueuer.in_memory()
    scheduler_cancelled = asyncio.Event()

    async def queue_manager_run(**_kwargs: object) -> None:
        raise RuntimeError("queue failure")

    async def scheduler_manager_run() -> None:
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            scheduler_cancelled.set()
            raise

    pgq.qm.run = queue_manager_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    pgq.sm.run = scheduler_manager_run

    with caplog.at_level(logging.ERROR), pytest.raises(RuntimeError, match="queue failure"):
        await pgq.run()

    assert not caplog.records
    assert pgq.shutdown.is_set()
    assert scheduler_cancelled.is_set()


async def test_pgqueuer_run_both_fail_propagates_first(caplog: pytest.LogCaptureFixture) -> None:
    """The error that is not raised gets logged (#898)."""
    pgq = PgQueuer.in_memory()

    async def queue_manager_run(**_kwargs: object) -> None:
        await asyncio.sleep(0)
        raise RuntimeError("queue failure")

    async def scheduler_manager_run() -> None:
        # Fails while being cancelled, so the outcome does not depend on timer order.
        try:
            await asyncio.Future()
        finally:
            raise RuntimeError("scheduler failure")

    pgq.qm.run = queue_manager_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    pgq.sm.run = scheduler_manager_run

    with (
        caplog.at_level(logging.ERROR),
        pytest.raises(RuntimeError, match="queue failure"),
    ):
        await pgq.run()

    assert pgq.shutdown.is_set()
    (record,) = caplog.records
    assert isinstance(record.exc_info, tuple)
    logged = record.exc_info[1]
    assert isinstance(logged, RuntimeError)
    assert str(logged) == "scheduler failure"


async def test_pgqueuer_run_cancelled_externally() -> None:
    pgq = PgQueuer.in_memory()

    async def queue_manager_run(**_kwargs: object) -> None:
        await asyncio.Future()

    async def scheduler_manager_run() -> None:
        await asyncio.Future()

    pgq.qm.run = queue_manager_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    pgq.sm.run = scheduler_manager_run

    task = asyncio.create_task(pgq.run())
    await asyncio.sleep(0.01)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert pgq.shutdown.is_set()


async def test_second_failure_does_not_cancel_a_draining_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A cancelled job is logged 'canceled' and deleted, so a drain must finish."""
    pgq = PgQueuer.in_memory()
    queries = pgq.qm.queries
    started, release = asyncio.Event(), asyncio.Event()
    finished: list[bool] = []

    @pgq.entrypoint("long")
    async def long(job: Job) -> None:
        started.set()
        await release.wait()
        finished.append(True)

    failures: list[int] = []

    async def queue_fails(*_args: object, **_kwargs: object) -> None:
        failures.append(1)
        raise ConnectionError("db blip")

    async def scheduler_fails() -> None:
        while len(failures) < 3:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.1)  # the queue manager now drains
        asyncio.get_running_loop().call_later(0.1, release.set)
        raise RuntimeError("scheduler failure")

    pgq.sm.run = scheduler_fails
    await queries.enqueue("long", None)
    run = asyncio.create_task(pgq.run(dequeue_timeout=timedelta(seconds=0.05)))
    await started.wait()
    monkeypatch.setattr(queries, "dequeue", queue_fails)

    with pytest.raises(RuntimeError, match="scheduler failure"):
        async with asyncio.timeout(10):
            await run

    assert finished == [True]
