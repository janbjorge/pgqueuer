"""Tests for ListenerMode and shutdown_on_listener_failure deprecation."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

import pytest
from typer.testing import CliRunner

from pgqueuer import ListenerMode, PgQueuer, QueueExecutionMode
from pgqueuer.adapters.cli import cli, supervisor
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core import listeners
from pgqueuer.domain.errors import FailingListenerError
from pgqueuer.domain.models import HealthCheckEvent, Job
from pgqueuer.qm import QueueManager


def test_resolve_listener_mode_defaults_to_optional() -> None:
    assert listeners.resolve_listener_mode(None, None) is ListenerMode.optional


@pytest.mark.parametrize("mode", list(ListenerMode))
def test_resolve_listener_mode_explicit(mode: ListenerMode) -> None:
    assert listeners.resolve_listener_mode(mode, None) is mode


@pytest.mark.parametrize(
    ("flag", "expected"),
    [
        (True, ListenerMode.required),
        (False, ListenerMode.optional),
    ],
)
def test_resolve_listener_mode_deprecated_flag(flag: bool, expected: ListenerMode) -> None:
    with pytest.warns(DeprecationWarning, match="shutdown_on_listener_failure is deprecated"):
        assert listeners.resolve_listener_mode(None, flag) is expected


@pytest.mark.parametrize("mode", list(ListenerMode))
@pytest.mark.parametrize("flag", [True, False])
def test_resolve_listener_mode_rejects_both(mode: ListenerMode, flag: bool) -> None:
    with pytest.raises(ValueError, match="not both"):
        listeners.resolve_listener_mode(mode, flag)


async def test_disabled_mode_skips_listener_and_polls_jobs(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """ListenerMode.disabled never calls LISTEN or health probes and still processes jobs."""
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    qm = QueueManager(queries)

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("Listener or health probe must not be called in disabled mode")

    monkeypatch.setattr(queries, "add_listener", forbidden)
    monkeypatch.setattr(queries, "remove_listener", forbidden)
    monkeypatch.setattr(queries, "notify_health_check", forbidden)

    seen: list[bytes | None] = []
    done = asyncio.Event()

    @qm.entrypoint("work")
    async def work(job: Job) -> None:
        seen.append(job.payload)
        if len(seen) == 2:
            done.set()

    await queries.enqueue("work", b"first")

    with caplog.at_level(logging.WARNING, logger="pgqueuer"):
        runner = asyncio.create_task(
            qm.run(
                dequeue_timeout=timedelta(milliseconds=20),
                listener_mode=ListenerMode.disabled,
            )
        )
        try:
            await asyncio.sleep(0.05)
            await queries.enqueue("work", b"second")
            await asyncio.wait_for(done.wait(), timeout=2)
            assert not qm.listening.is_set()
        finally:
            qm.shutdown.set()
            await asyncio.wait_for(runner, timeout=2)

    assert seen == [b"first", b"second"]
    assert not [r for r in caplog.records if "Listener health" in r.getMessage()]


async def test_disabled_mode_exits_promptly_on_shutdown() -> None:
    """Shutdown interrupts the poll sleep immediately even with a long dequeue_timeout."""
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    qm = QueueManager(queries)

    @qm.entrypoint("work")
    async def work(job: Job) -> None:
        pass

    runner = asyncio.create_task(
        qm.run(
            dequeue_timeout=timedelta(seconds=30),
            listener_mode=ListenerMode.disabled,
        )
    )
    await asyncio.sleep(0.05)
    qm.shutdown.set()
    await asyncio.wait_for(runner, timeout=1)


async def test_disabled_mode_drain_exits_promptly_after_inflight_jobs() -> None:
    """Drain mode in ListenerMode.disabled wakes when in-flight jobs finish."""
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    qm = QueueManager(queries)
    release = asyncio.Event()
    started = asyncio.Event()

    @qm.entrypoint("work")
    async def work(job: Job) -> None:
        started.set()
        await release.wait()

    await queries.enqueue("work", b"payload")

    runner = asyncio.create_task(
        qm.run(
            dequeue_timeout=timedelta(seconds=30),
            mode=QueueExecutionMode.drain,
            listener_mode=ListenerMode.disabled,
        )
    )
    await asyncio.wait_for(started.wait(), timeout=2)
    release.set()
    await asyncio.wait_for(runner, timeout=2)


async def test_required_mode_shuts_down_on_listener_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """ListenerMode.required raises FailingListenerError when health probes fail."""
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    qm = QueueManager(queries)

    async def failing_health(timeout: timedelta = timedelta(seconds=10)) -> HealthCheckEvent:
        raise FailingListenerError

    monkeypatch.setattr(qm, "listener_healthy", failing_health)

    with pytest.raises(FailingListenerError):
        await asyncio.wait_for(
            qm.run(
                dequeue_timeout=timedelta(seconds=30),
                listener_mode=ListenerMode.required,
            ),
            timeout=2,
        )


async def test_pgqueuer_forwards_disabled_listener_mode(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PgQueuer.run forwards listener_mode=ListenerMode.disabled without registering a listener."""
    pgq = PgQueuer.in_memory()

    def forbidden(*args: object, **kwargs: object) -> None:
        raise AssertionError("add_listener must not be called in disabled mode")

    monkeypatch.setattr(pgq.queries, "add_listener", forbidden)

    done = asyncio.Event()

    @pgq.entrypoint("work")
    async def work(job: Job) -> None:
        done.set()

    assert pgq.queries is not None
    await pgq.queries.enqueue("work", b"x")

    runner = asyncio.create_task(
        pgq.run(
            dequeue_timeout=timedelta(milliseconds=20),
            listener_mode=ListenerMode.disabled,
        )
    )
    try:
        await asyncio.wait_for(done.wait(), timeout=2)
    finally:
        pgq.shutdown.set()
        await asyncio.wait_for(runner, timeout=2)


async def test_supervisor_forwards_listener_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """supervisor.run forwards listener_mode to QueueManager.run."""
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver=driver)
    qm = QueueManager(queries)
    called_with: dict[str, Any] = {}

    async def fake_run(**kwargs: Any) -> None:
        called_with.update(kwargs)

    monkeypatch.setattr(qm, "run", fake_run)

    @asynccontextmanager
    async def factory() -> AsyncGenerator[QueueManager, None]:
        yield qm

    await supervisor.run(
        factory,
        listener_mode=ListenerMode.disabled,
        shutdown=asyncio.Event(),
    )
    assert called_with["listener_mode"] is ListenerMode.disabled


def test_cli_listener_mode_conflict_fails() -> None:
    """Passing both --listener-mode and --shutdown-on-listener-failure exits with an error."""
    runner = CliRunner()
    result = runner.invoke(
        cli.create_app(),
        [
            "run",
            "pgqueuer.applications:PgQueuer",
            "--listener-mode",
            "disabled",
            "--shutdown-on-listener-failure",
        ],
    )
    assert result.exit_code != 0
    assert "not both" in result.output


def test_cli_deprecated_flag_logs_warning(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """--shutdown-on-listener-failure logs a deprecation warning on the CLI."""

    async def fake_run(*args: object, **kwargs: object) -> None:
        pass

    monkeypatch.setattr(supervisor, "run", fake_run)
    runner = CliRunner()
    with (
        caplog.at_level(logging.WARNING, logger="pgqueuer"),
        pytest.warns(DeprecationWarning, match="shutdown_on_listener_failure is deprecated"),
    ):
        result = runner.invoke(
            cli.create_app(),
            ["run", "pgqueuer.applications:PgQueuer", "--shutdown-on-listener-failure"],
        )
    assert result.exit_code == 0
    assert any("--shutdown-on-listener-failure is deprecated" in r.message for r in caplog.records)
