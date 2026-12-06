from __future__ import annotations

import asyncio
import logging
import signal
import sys
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager, suppress
from datetime import timedelta

import pytest

import pgqueuer
from pgqueuer import Job, PgQueuer
from pgqueuer.domain.types import QueueExecutionMode


@asynccontextmanager
async def factory() -> AsyncGenerator[PgQueuer, None]:
    pgq = PgQueuer.in_memory()

    @pgq.entrypoint("work")
    async def work(job: Job) -> None:
        logging.getLogger(__name__).info("handled job %s", job.id)

    await pgq.qm.queries.enqueue(["work"], [None], [0])
    yield pgq


@pytest.mark.parametrize("target", (factory, f"{__name__}:factory"))
@pytest.mark.skipif(sys.platform == "win32", reason="loop signal handlers")
async def test_run_drains_a_job_from_factory(
    target: str | Callable[[], object], caplog: pytest.LogCaptureFixture
) -> None:
    """pgqueuer.run runs a worker like `pgq run`, from a callable or an import path (#459)."""
    with caplog.at_level(logging.INFO, logger=__name__):
        await asyncio.wait_for(
            pgqueuer.run(target, mode=QueueExecutionMode.drain, dequeue_timeout=timedelta(0.1)),
            timeout=5,
        )

    assert len([record for record in caplog.records if record.name == __name__]) == 1


@pytest.mark.skipif(sys.platform == "win32", reason="loop signal handlers")
async def test_run_stops_on_caller_shutdown_without_signal_handlers() -> None:
    """A caller-owned shutdown event stops the worker and leaves signals to the caller."""
    shutdown = asyncio.Event()
    run = asyncio.create_task(pgqueuer.run(factory, shutdown=shutdown))
    await asyncio.sleep(0.2)
    installed = asyncio.get_running_loop().remove_signal_handler(signal.SIGINT)
    shutdown.set()
    await asyncio.wait_for(run, timeout=5)

    assert not installed


@pytest.mark.skipif(sys.platform == "win32", reason="loop signal handlers")
async def test_run_installs_signal_handlers_by_default() -> None:
    """Without a shutdown event, run() owns SIGINT/SIGTERM like `pgq run`."""
    run = asyncio.create_task(pgqueuer.run(factory, dequeue_timeout=timedelta(0.1)))
    await asyncio.sleep(0.2)
    loop = asyncio.get_running_loop()
    installed = [loop.remove_signal_handler(signum) for signum in (signal.SIGINT, signal.SIGTERM)]
    run.cancel()
    with suppress(asyncio.CancelledError):
        await run

    assert installed == [True, True]


@pytest.mark.skipif(sys.platform == "win32", reason="loop signal handlers")
async def test_run_removes_signal_handlers_on_return() -> None:
    """run() removes its SIGINT/SIGTERM handlers when it returns (#1133)."""
    await pgqueuer.run(factory, mode=QueueExecutionMode.drain, dequeue_timeout=timedelta(0.1))

    loop = asyncio.get_running_loop()
    removed = [loop.remove_signal_handler(signum) for signum in (signal.SIGINT, signal.SIGTERM)]
    assert removed == [False, False]
