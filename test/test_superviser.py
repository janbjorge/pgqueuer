from __future__ import annotations

import asyncio
import logging
import os
import signal
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from functools import partial
from typing import Any

import pytest

from pgqueuer import AsyncpgDriver, PgQueuer, QueueManager, SchedulerManager
from pgqueuer.adapters.cli import supervisor
from pgqueuer.adapters.cli.supervisor import CarriesUnwrittenJobLogs, UnwrittenJobLogs
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.buffers import JobLogEntry
from pgqueuer.errors import FailingListenerError
from pgqueuer.models import HealthCheckEvent, Job
from pgqueuer.queries import Queries
from pgqueuer.types import QueueExecutionMode
from test.helpers import mocked_job


@pytest.fixture
async def queue_manager(apgdriver: AsyncpgDriver) -> QueueManager:
    """Fixture to instantiate QueueManager."""
    return QueueManager(Queries(apgdriver))


@pytest.fixture
async def scheduler_manager(apgdriver: AsyncpgDriver) -> SchedulerManager:
    """Fixture to instantiate SchedulerManager."""
    return SchedulerManager(Queries(apgdriver))


@pytest.fixture
async def pg_queuer(apgdriver: AsyncpgDriver) -> PgQueuer:
    """Fixture to instantiate PgQueuer."""
    return PgQueuer(connection=apgdriver)


@pytest.fixture
def shutdown_event() -> asyncio.Event:
    """Fixture to create a shutdown asyncio.Event."""
    return asyncio.Event()


async def test_setup_shutdown_handlers_queue_manager(
    queue_manager: QueueManager,
    shutdown_event: asyncio.Event,
) -> None:
    manager = supervisor.setup_shutdown_handlers(queue_manager, shutdown_event)
    assert manager.shutdown is shutdown_event


async def test_setup_shutdown_handlers_scheduler_manager(
    scheduler_manager: SchedulerManager,
    shutdown_event: asyncio.Event,
) -> None:
    manager = supervisor.setup_shutdown_handlers(scheduler_manager, shutdown_event)
    assert manager.shutdown is shutdown_event


async def test_setup_shutdown_handlers_pg_queuer(
    pg_queuer: PgQueuer,
    shutdown_event: asyncio.Event,
) -> None:
    manager = supervisor.setup_shutdown_handlers(pg_queuer, shutdown_event)
    assert manager.shutdown is shutdown_event
    assert pg_queuer.qm.shutdown is shutdown_event
    assert pg_queuer.sm.shutdown is shutdown_event


async def test_setup_shutdown_handlers_invalid_manager(
    shutdown_event: asyncio.Event,
) -> None:
    class InvalidManager:
        pass

    with pytest.raises(NotImplementedError, match=r"Unsupported instance type: .*InvalidManager.*"):
        supervisor.setup_shutdown_handlers(InvalidManager(), shutdown_event)


async def test_setup_signal_handlers() -> None:
    """SIGTERM sets shutdown in the block. The block removes the handlers on exit."""
    shutdown = asyncio.Event()
    with supervisor.setup_signal_handlers(shutdown):
        os.kill(os.getpid(), signal.SIGTERM)
        await asyncio.wait_for(shutdown.wait(), timeout=1)

    assert asyncio.get_running_loop().remove_signal_handler(signal.SIGINT) is False


async def test_runit_normal_operation(
    pg_queuer: PgQueuer,
    shutdown_event: asyncio.Event,
) -> None:
    @asynccontextmanager
    async def foo() -> AsyncGenerator[PgQueuer]:
        yield pg_queuer

    # Run runit in the background
    runit_task = asyncio.create_task(
        supervisor.runit(
            factory=foo,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=2),
            restart_on_failure=False,
            shutdown=shutdown_event,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )

    # Allow some time for runit to start
    await asyncio.sleep(0.1)

    # Signal shutdown
    shutdown_event.set()

    # Allow some time for runit to handle shutdown
    await asyncio.sleep(0.2)

    # Ensure runit_task is completed
    async with asyncio.timeout(1):
        await runit_task
    assert runit_task.done()


async def test_runit_with_partial_function(
    pg_queuer: PgQueuer,
    shutdown_event: asyncio.Event,
) -> None:
    @asynccontextmanager
    async def foo(arg: object) -> AsyncGenerator[PgQueuer]:
        yield pg_queuer

    # Run runit in the background
    runit_task = asyncio.create_task(
        supervisor.runit(
            factory=partial(foo, arg=42),
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=2),
            restart_on_failure=False,
            shutdown=shutdown_event,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )

    # Allow some time for runit to start
    await asyncio.sleep(0.1)

    # Signal shutdown
    shutdown_event.set()

    # Allow some time for runit to handle shutdown
    await asyncio.sleep(0.2)

    # Ensure runit_task is completed
    async with asyncio.timeout(1):
        await runit_task
    assert runit_task.done()


async def test_runit_restart_on_failure(
    pg_queuer: PgQueuer,
    shutdown_event: asyncio.Event,
) -> None:
    calls = 0

    async def failing_run(*args: object, **kwargs: object) -> None:
        nonlocal calls
        calls += 1
        raise Exception("Simulated failure")

    pg_queuer.run = failing_run

    @asynccontextmanager
    async def foo() -> AsyncGenerator[PgQueuer]:
        yield pg_queuer

    # Run runit in the background
    runit_task = asyncio.create_task(
        supervisor.runit(
            factory=foo,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0.05),
            restart_on_failure=True,
            shutdown=shutdown_event,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )

    # Allow some time for runit to attempt running and failing
    await asyncio.sleep(0.2)

    # Signal shutdown to stop the runit loop
    shutdown_event.set()

    # Ensure runit_task is completed
    async with asyncio.timeout(1):
        await runit_task
    assert runit_task.done()
    assert calls > 1


async def test_runit_restarts_when_pgqueuer_inner_run_fails() -> None:
    """PgQueuer.run's finally must not latch process shutdown and defeat restart.

    Replaces only ``qm.run`` so the real ``PgQueuer.run`` ``finally: shutdown.set()``
    path executes — the case missed by patching ``PgQueuer.run`` wholesale.
    """
    calls = 0

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer]:
        nonlocal calls
        calls += 1
        pgq = PgQueuer.in_memory()

        async def boom(*args: object, **kwargs: object) -> None:
            raise RuntimeError(f"qm failed on attempt {calls}")

        pgq.qm.run = boom
        yield pgq

    shutdown = asyncio.Event()
    runit_task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0.05),
            restart_on_failure=True,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )

    await asyncio.sleep(0.3)
    assert not runit_task.done(), "supervisor exited instead of restarting"
    assert not shutdown.is_set(), "PgQueuer.finally latched the process shutdown event"
    assert calls > 1, f"expected multiple restart attempts, got {calls}"

    shutdown.set()
    async with asyncio.timeout(2):
        await runit_task


async def test_runit_pgqueuer_failure_without_restart_still_raises() -> None:
    """Without restart_on_failure, a real PgQueuer.run failure must propagate."""

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer]:
        pgq = PgQueuer.in_memory()

        async def boom(*args: object, **kwargs: object) -> None:
            raise RuntimeError("qm failed")

        pgq.qm.run = boom
        yield pgq

    with pytest.raises(RuntimeError, match="qm failed"):
        await supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0.05),
            restart_on_failure=False,
            shutdown=asyncio.Event(),
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )


def test_pgqueuer_carries_the_queue_managers_unwritten_job_logs() -> None:
    """PgQueuer exposes the same list the queue manager keeps."""
    pgq = PgQueuer.in_memory()
    scheduler = SchedulerManager(InMemoryQueries(driver=InMemoryDriver()))

    assert isinstance(pgq, CarriesUnwrittenJobLogs)
    assert isinstance(pgq.qm, CarriesUnwrittenJobLogs)
    assert pgq.unwritten_job_logs is pgq.qm.unwritten_job_logs
    assert not isinstance(scheduler, CarriesUnwrittenJobLogs)


async def test_unwritten_job_logs_stay_held_when_the_write_fails() -> None:
    """A failed replay does not drop the ends, and does not run the body."""
    entry: JobLogEntry = (mocked_job(id=1, status="picked"), "successful", None)

    class Carrier:
        def __init__(self) -> None:
            self.unwritten_job_logs: list[JobLogEntry] = []

        async def write_job_ends(self, logs: list[JobLogEntry]) -> None:
            raise RuntimeError("down")

    held = UnwrittenJobLogs()
    held.entries = [entry]
    carrier = Carrier()
    with pytest.raises(RuntimeError, match="down"):
        async with held.around(carrier):
            raise AssertionError("body must not run")

    assert held.entries == [entry]
    assert carrier.unwritten_job_logs == []


async def test_unwritten_job_logs_capture_what_the_run_could_not_write() -> None:
    """Ends left on the manager replace the ones just written."""
    entry: JobLogEntry = (mocked_job(id=1, status="picked"), "successful", None)
    fresh: JobLogEntry = (mocked_job(id=2, status="picked"), "exception", None)
    written: list[JobLogEntry] = []

    class Carrier:
        def __init__(self) -> None:
            self.unwritten_job_logs: list[JobLogEntry] = []

        async def write_job_ends(self, logs: list[JobLogEntry]) -> None:
            written.extend(logs)

    held = UnwrittenJobLogs()
    held.entries = [entry]
    carrier = Carrier()
    async with held.around(carrier):
        carrier.unwritten_job_logs = [fresh]

    assert written == [entry]
    assert held.entries == [fresh]


async def test_restart_writes_job_end_the_first_run_could_not() -> None:
    """An in-process restart writes the job end the failed flush kept."""
    shared = InMemoryQueries(driver=InMemoryDriver())
    real_log = shared.log_jobs
    real_dequeue = shared.dequeue
    cycle = 0
    polls = 0
    ran = 0

    async def log_jobs(job_status: list[JobLogEntry]) -> None:
        if cycle == 1:
            raise RuntimeError("connection lost")
        await real_log(job_status)

    async def dequeue(*args: Any, **kwargs: Any) -> list[Job]:
        nonlocal polls
        if cycle == 1:
            polls += 1
            if polls > 1:
                raise RuntimeError("poll failed")
        return await real_dequeue(*args, **kwargs)

    shared.log_jobs = log_jobs
    shared.dequeue = dequeue

    @asynccontextmanager
    async def factory() -> AsyncGenerator[QueueManager]:
        nonlocal cycle
        cycle += 1
        qm = QueueManager(shared)

        @qm.entrypoint("work")
        async def work(job: Job) -> None:
            nonlocal ran
            ran += 1

        yield qm

    await shared.enqueue(["work"], [None], [0])
    await supervisor.runit(
        factory=factory,
        dequeue_timeout=timedelta(seconds=0.05),
        batch_size=10,
        restart_delay=timedelta(0),
        restart_on_failure=True,
        shutdown=asyncio.Event(),
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=None,
        shutdown_on_listener_failure=False,
    )

    assert cycle == 2
    assert ran == 1
    assert sum(row.count for row in await shared.queue_size()) == 0
    assert any(log.status == "successful" for log in await shared.queue_log())


async def test_runit_drain_exits_once_with_restart_on_failure() -> None:
    """Successful drain must not loop just because restart_on_failure is enabled."""
    calls = 0

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer]:
        nonlocal calls
        calls += 1
        yield PgQueuer.in_memory()

    await supervisor.runit(
        factory=factory,
        dequeue_timeout=timedelta(seconds=0.1),
        batch_size=10,
        restart_delay=timedelta(seconds=0.05),
        restart_on_failure=True,
        shutdown=asyncio.Event(),
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=None,
        shutdown_on_listener_failure=False,
    )
    assert calls == 1


async def test_runit_no_restart_on_failure(
    pg_queuer: PgQueuer,
    shutdown_event: asyncio.Event,
) -> None:
    async def failing_run(*args: object, **kwargs: object) -> None:
        raise Exception("Simulated failure")

    pg_queuer.run = failing_run

    @asynccontextmanager
    async def foo() -> AsyncGenerator[PgQueuer]:
        yield pg_queuer

    with pytest.raises(Exception, match="Simulated failure"):
        await supervisor.runit(
            factory=foo,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=2),
            restart_on_failure=False,
            shutdown=shutdown_event,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )


async def test_runit_negative_restart_delay(shutdown_event: asyncio.Event) -> None:
    with pytest.raises(ValueError, match="'restart_delay' must be >= 0"):
        await supervisor.runit(
            factory=...,  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=-1),
            restart_on_failure=True,
            shutdown=shutdown_event,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )


async def test_run_manager_invalid_manager() -> None:
    class InvalidManager:
        pass

    with pytest.raises(NotImplementedError, match=r"Unsupported instance type: .*InvalidManager.*"):
        await supervisor.run_manager(
            InvalidManager(),  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )


async def test_run_max_concurrent_tasks_below_batch_size(
    queue_manager: QueueManager,
) -> None:
    with pytest.raises(
        RuntimeError,
        match=r"max_concurrent_tasks must be at least the batch size",
    ):
        await supervisor.run_manager(
            queue_manager,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=9,
            shutdown_on_listener_failure=False,
        )


async def test_run_manager_forwards_heartbeat_timeout_queue_manager(
    queue_manager: QueueManager,
) -> None:
    """run_manager passes heartbeat_timeout through to QueueManager.run (#674)."""
    captured: dict[str, object] = {}

    async def capture_run(**kwargs: object) -> None:
        captured.update(kwargs)

    queue_manager.run = capture_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    await supervisor.run_manager(
        queue_manager,
        dequeue_timeout=timedelta(seconds=1),
        batch_size=10,
        mode=QueueExecutionMode.continuous,
        max_concurrent_tasks=None,
        shutdown_on_listener_failure=False,
        heartbeat_timeout=timedelta(seconds=7),
    )
    assert captured["heartbeat_timeout"] == timedelta(seconds=7)


async def test_run_manager_forwards_heartbeat_timeout_pg_queuer(
    pg_queuer: PgQueuer,
) -> None:
    """run_manager passes heartbeat_timeout through to PgQueuer.run (#674)."""
    captured: dict[str, object] = {}

    async def capture_run(**kwargs: object) -> None:
        captured.update(kwargs)

    pg_queuer.run = capture_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    await supervisor.run_manager(
        pg_queuer,
        dequeue_timeout=timedelta(seconds=1),
        batch_size=10,
        mode=QueueExecutionMode.continuous,
        max_concurrent_tasks=None,
        shutdown_on_listener_failure=False,
        heartbeat_timeout=timedelta(seconds=7),
    )
    assert captured["heartbeat_timeout"] == timedelta(seconds=7)


async def test_shutdown_on_listener_failure(queue_manager: QueueManager) -> None:
    with pytest.raises(FailingListenerError):
        await queue_manager.listener_healthy(timedelta(seconds=0))

    async def mocked_listener_healthy(timeout: timedelta) -> HealthCheckEvent:
        await asyncio.sleep(0.1)
        raise RuntimeError("Mocked")

    queue_manager.listener_healthy = mocked_listener_healthy  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    with pytest.raises(RuntimeError):
        await supervisor.run_manager(
            queue_manager,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=True,
        )


async def test_listener_failure_ends_run_before_dequeue_timeout(
    queue_manager: QueueManager,
) -> None:
    """A failed health check must not wait out a long dequeue_timeout."""

    async def failing_listener_healthy(timeout: timedelta) -> HealthCheckEvent:
        await asyncio.sleep(0.1)
        raise FailingListenerError

    queue_manager.listener_healthy = failing_listener_healthy  # type: ignore[assignment]  # ty: ignore[invalid-assignment]
    with pytest.raises(FailingListenerError):
        await asyncio.wait_for(
            queue_manager.run(
                dequeue_timeout=timedelta(seconds=60),
                shutdown_on_listener_failure=True,
            ),
            timeout=5,
        )


async def test_listener_failure_without_shutdown_does_not_spin(
    queue_manager: QueueManager,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With shutdown_on_listener_failure off, a dead health check must not wake the loop."""

    async def failing_listener_healthy(timeout: timedelta) -> HealthCheckEvent:
        raise FailingListenerError

    queue_manager.listener_healthy = failing_listener_healthy  # type: ignore[assignment]  # ty: ignore[invalid-assignment]

    dequeue_calls = 0
    real_dequeue = queue_manager.queries.dequeue

    async def counting_dequeue(**kwargs: object) -> list[Job]:
        nonlocal dequeue_calls
        dequeue_calls += 1
        return await real_dequeue(**kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]

    monkeypatch.setattr(queue_manager.queries, "dequeue", counting_dequeue)

    run = asyncio.create_task(
        queue_manager.run(
            dequeue_timeout=timedelta(seconds=60),
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.5)
    queue_manager.shutdown.set()
    await asyncio.wait_for(run, timeout=5)

    assert dequeue_calls <= 2


async def test_fallback_when_add_signal_handler_is_missing(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    loop: asyncio.AbstractEventLoop = asyncio.get_running_loop()

    # Simulate Windows/Proactor behavior
    def boom(*_: object) -> None:
        raise NotImplementedError

    monkeypatch.setattr(loop, "add_signal_handler", boom)

    caplog.set_level(logging.WARNING)

    with supervisor.setup_signal_handlers(asyncio.Event()):
        assert "not supported on this platform" in caplog.text.lower()


async def test_second_sigint_raises_keyboard_interrupt() -> None:
    """The first SIGINT sets shutdown. The second SIGINT raises KeyboardInterrupt (#1133)."""
    shutdown = asyncio.Event()
    with supervisor.setup_signal_handlers(shutdown):
        os.kill(os.getpid(), signal.SIGINT)
        await asyncio.wait_for(shutdown.wait(), timeout=1)
        with pytest.raises(KeyboardInterrupt):
            os.kill(os.getpid(), signal.SIGINT)
