"""Tests for the factory -> supervisor -> orchestrator chain.

The factory contract requires an async context manager (AsyncContextManager).
Bare awaitables and sync context managers are rejected with clear migration
instructions.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from datetime import timedelta
from typing import Any

import pytest

from pgqueuer.adapters.cli import supervisor
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.applications import PgQueuer
from pgqueuer.core.qm import QueueManager
from pgqueuer.core.sm import SchedulerManager
from pgqueuer.domain.types import ListenerMode, QueueExecutionMode

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_pgqueuer() -> PgQueuer:
    return PgQueuer.in_memory()


def _make_queue_manager() -> QueueManager:
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    return QueueManager(queries)


def _make_scheduler_manager() -> SchedulerManager:
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    return SchedulerManager(queries)


# ---------------------------------------------------------------------------
# Async CM factory x all 3 manager types
# ---------------------------------------------------------------------------


async def test_asynccm_factory_pgqueuer() -> None:
    pgq = _make_pgqueuer()
    teardown_called = False

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer, None]:
        nonlocal teardown_called
        yield pgq
        teardown_called = True

    shutdown = asyncio.Event()
    task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.1)
    shutdown.set()
    async with asyncio.timeout(2):
        await task
    assert teardown_called, "Async CM teardown must execute on shutdown"


async def test_asynccm_factory_queue_manager() -> None:
    qm = _make_queue_manager()
    teardown_called = False

    @asynccontextmanager
    async def factory() -> AsyncGenerator[QueueManager, None]:
        nonlocal teardown_called
        yield qm
        teardown_called = True

    shutdown = asyncio.Event()
    task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.1)
    shutdown.set()
    async with asyncio.timeout(2):
        await task
    assert teardown_called


async def test_asynccm_factory_scheduler_manager() -> None:
    sm = _make_scheduler_manager()
    teardown_called = False

    @asynccontextmanager
    async def factory() -> AsyncGenerator[SchedulerManager, None]:
        nonlocal teardown_called
        yield sm
        teardown_called = True

    shutdown = asyncio.Event()
    task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.1)
    shutdown.set()
    async with asyncio.timeout(2):
        await task
    assert teardown_called


# ---------------------------------------------------------------------------
# Rejected factory types
# ---------------------------------------------------------------------------


async def test_coroutine_factory_rejected_with_migration() -> None:
    async def factory() -> PgQueuer:
        return _make_pgqueuer()

    with pytest.raises(TypeError, match="AsyncContextManager") as exc_info:
        await supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=asyncio.Event(),
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    msg = str(exc_info.value)
    assert "@asynccontextmanager" in msg
    assert "yield" in msg


async def test_sync_cm_factory_rejected_with_migration() -> None:
    @contextmanager
    def factory() -> Generator[PgQueuer, None, None]:
        yield _make_pgqueuer()

    with pytest.raises(TypeError, match="AsyncContextManager") as exc_info:
        await supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=asyncio.Event(),
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    msg = str(exc_info.value)
    assert "@asynccontextmanager" in msg


async def test_arbitrary_return_rejected_with_migration() -> None:
    def factory() -> str:
        return "not a manager"

    with pytest.raises(TypeError, match="AsyncContextManager") as exc_info:
        await supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=asyncio.Event(),
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    msg = str(exc_info.value)
    assert "@asynccontextmanager" in msg


# ---------------------------------------------------------------------------
# Shutdown injection
# ---------------------------------------------------------------------------


async def test_shutdown_injected_into_pgqueuer() -> None:
    pgq = _make_pgqueuer()
    shutdown = asyncio.Event()

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer, None]:
        yield pgq

    task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.1)
    # Process shutdown is forwarded into a per-cycle event (not identity-shared),
    # so PgQueuer.run's finally cannot latch the supervisor loop.
    assert not pgq.shutdown.is_set()
    assert pgq.shutdown is pgq.qm.shutdown is pgq.sm.shutdown
    shutdown.set()
    async with asyncio.timeout(2):
        await pgq.shutdown.wait()
        await task
    assert pgq.qm.shutdown.is_set()
    assert pgq.sm.shutdown.is_set()


async def test_shutdown_injected_into_queue_manager() -> None:
    qm = _make_queue_manager()
    shutdown = asyncio.Event()

    @asynccontextmanager
    async def factory() -> AsyncGenerator[QueueManager, None]:
        yield qm

    task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.1)
    assert not qm.shutdown.is_set()
    shutdown.set()
    async with asyncio.timeout(2):
        await qm.shutdown.wait()
        await task


async def test_shutdown_injected_into_scheduler_manager() -> None:
    sm = _make_scheduler_manager()
    shutdown = asyncio.Event()

    @asynccontextmanager
    async def factory() -> AsyncGenerator[SchedulerManager, None]:
        yield sm

    task = asyncio.create_task(
        supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=shutdown,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )
    )
    await asyncio.sleep(0.1)
    assert not sm.shutdown.is_set()
    shutdown.set()
    async with asyncio.timeout(2):
        await sm.shutdown.wait()
        await task


# ---------------------------------------------------------------------------
# Error scenarios
# ---------------------------------------------------------------------------


async def test_asynccm_teardown_error_propagates() -> None:
    pgq = _make_pgqueuer()

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer, None]:
        yield pgq
        raise RuntimeError("teardown boom")

    with pytest.raises(RuntimeError, match="teardown boom"):
        await supervisor.runit(
            factory=factory,
            dequeue_timeout=timedelta(seconds=1),
            batch_size=10,
            restart_delay=timedelta(seconds=0),
            restart_on_failure=False,
            shutdown=asyncio.Event(),
            mode=QueueExecutionMode.drain,
            max_concurrent_tasks=None,
            shutdown_on_listener_failure=False,
        )


# ---------------------------------------------------------------------------
# run_manager dispatch
# ---------------------------------------------------------------------------


async def test_run_manager_dispatches_to_queue_manager() -> None:
    qm = _make_queue_manager()
    qm.shutdown.set()

    original_run = qm.run
    called_with: dict[str, Any] = {}

    async def spy_run(**kwargs: object) -> None:
        called_with.update(kwargs)
        return await original_run(**kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]

    qm.run = spy_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]

    await supervisor.run_manager(
        qm,
        dequeue_timeout=timedelta(seconds=5),
        batch_size=7,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        shutdown_on_listener_failure=True,
    )
    assert called_with["dequeue_timeout"] == timedelta(seconds=5)
    assert called_with["batch_size"] == 7
    assert called_with["mode"] is QueueExecutionMode.drain
    assert called_with["max_concurrent_tasks"] == 100
    assert called_with["listener_mode"] is ListenerMode.required


async def test_run_manager_dispatches_to_pgqueuer() -> None:
    pgq = _make_pgqueuer()
    pgq.shutdown.set()

    called_with: dict[str, Any] = {}
    original_run = pgq.run

    async def spy_run(**kwargs: object) -> None:
        called_with.update(kwargs)
        return await original_run(**kwargs)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]

    pgq.run = spy_run  # type: ignore[assignment]  # ty: ignore[invalid-assignment]

    await supervisor.run_manager(
        pgq,
        dequeue_timeout=timedelta(seconds=3),
        batch_size=5,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=50,
        shutdown_on_listener_failure=True,
    )
    assert called_with["dequeue_timeout"] == timedelta(seconds=3)
    assert called_with["batch_size"] == 5
    assert called_with["mode"] is QueueExecutionMode.drain
    assert called_with["max_concurrent_tasks"] == 50
    assert called_with["listener_mode"] is ListenerMode.required


# ---------------------------------------------------------------------------
# Factory fresh instance per restart cycle
# ---------------------------------------------------------------------------


async def test_factory_called_each_restart_cycle() -> None:
    instances: list[PgQueuer] = []
    call_count = 0

    @asynccontextmanager
    async def factory() -> AsyncGenerator[PgQueuer, None]:
        nonlocal call_count
        call_count += 1
        pgq = _make_pgqueuer()
        instances.append(pgq)
        if call_count <= 2:
            raise RuntimeError("transient")
        yield pgq

    shutdown = asyncio.Event()
    task = asyncio.create_task(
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
    await asyncio.sleep(0.5)
    shutdown.set()
    async with asyncio.timeout(2):
        await task

    assert call_count >= 3, f"Expected >=3 cycles, got {call_count}"
    assert len({id(p) for p in instances}) == len(instances)


# ---------------------------------------------------------------------------
# Extra args passthrough (-- args forwarded to factory)
# ---------------------------------------------------------------------------


def test_cli_run_forwards_extra_args_via_typer() -> None:
    """Verify the CLI plumbing: args after -- reach the factory_args parameter."""
    from typer.testing import CliRunner

    from pgqueuer.adapters.cli.cli import create_app

    runner = CliRunner()
    result = runner.invoke(
        create_app(),
        ["run", "nonexistent_module:fn", "--batch-size", "5", "--", "arg1", "--flag"],
    )
    assert result.exit_code != 0
    assert "nonexistent_module" in (result.output + str(result.exception))


def test_cli_run_rejects_typo_before_separator() -> None:
    """Typos in pgq options before -- must still be caught."""
    from typer.testing import CliRunner

    from pgqueuer.adapters.cli.cli import create_app

    runner = CliRunner()
    result = runner.invoke(create_app(), ["run", "mod:fn", "--btach-size", "5"])
    assert result.exit_code != 0
    assert "No such option" in result.output or "btach-size" in result.output
