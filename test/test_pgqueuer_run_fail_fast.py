import asyncio
import logging

import pytest

from pgqueuer.applications import PgQueuer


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


async def test_pgqueuer_run_normal_shutdown_no_exception() -> None:
    pgq = PgQueuer.in_memory()

    async def queue_manager_run(**_kwargs: object) -> None:
        await pgq.shutdown.wait()

    async def scheduler_manager_run() -> None:
        await pgq.shutdown.wait()

    pgq.qm.run = queue_manager_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    pgq.sm.run = scheduler_manager_run

    # Trigger shutdown after a brief delay
    async def trigger_shutdown() -> None:
        await asyncio.sleep(0.01)
        pgq.shutdown.set()

    trigger = asyncio.create_task(trigger_shutdown())
    await pgq.run()  # Should return cleanly, no exception
    await trigger

    assert pgq.shutdown.is_set()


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
