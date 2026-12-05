from __future__ import annotations

import asyncio
import os
import signal
import sys
from contextlib import suppress
from dataclasses import dataclass, field as dataclass_field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from itertools import count
from pathlib import Path
from typing import NoReturn, Protocol

import asyncpg
import psycopg
import typer
import uvloop
from pydantic import AwareDatetime, BaseModel
from tabulate import tabulate
from tqdm.asyncio import tqdm

from pgqueuer import PgQueuer, types
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.db import AsyncpgDriver, AsyncpgPoolDriver, PsycopgDriver
from pgqueuer.models import Job
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.tracing import TracingProtocol
from pgqueuer.queries import Queries


def tablefmt() -> str:
    """Tabulate table format; PGQUEUER_TABLEFMT preferred, legacy TABLEFMT honored."""
    return os.environ.get("PGQUEUER_TABLEFMT", os.environ.get("TABLEFMT", "pretty"))


def job_progress_bar(total: int | None = None) -> tqdm[NoReturn]:
    """Return a progress bar configured for job throughput measurements."""
    return tqdm(total=total, ascii=True, unit=" job", unit_scale=True, file=sys.stdout)


class DriverEnum(StrEnum):
    apg = "apg"
    apgpool = "apgpool"
    psy = "psy"
    mem = "mem"


class StrategyEnum(StrEnum):
    """Available benchmarking strategies."""

    throughput = "throughput"
    drain = "drain"


class BenchmarkResult(BaseModel):
    created_at: AwareDatetime
    driver: DriverEnum
    elapsed: timedelta
    strategy: StrategyEnum
    github_ref_name: str
    queued: int
    rate: float
    steps: int

    def pretty_print(self) -> None:
        print(
            tabulate(
                [
                    ["Created At", self.created_at],
                    ["Driver", self.driver],
                    ["Elapsed Time", self.elapsed],
                    ["GitHub Ref Name", self.github_ref_name],
                    ["Rate", f"{self.rate:.2f}"],
                    ["Steps", self.steps],
                    ["Queued", self.queued],
                ],
                headers=["Field", "Value"],
                tablefmt=tablefmt(),
                colalign=("left", "left"),
            )
        )


class ThroughputSettings(BaseModel):
    driver: DriverEnum = typer.Option(
        DriverEnum.apg,
        help="Postgres driver to use.",
    )
    strategy: StrategyEnum = typer.Option(
        StrategyEnum.throughput,
        help="Benchmarking strategy to execute.",
    )
    timer: timedelta = typer.Option(
        30.0,
        help="Run the benchmark for this number of seconds.",
    )
    dequeue: int = typer.Option(
        5,
        help="Number of concurrent dequeue tasks.",
    )
    dequeue_batch_size: int = typer.Option(
        10,
        help="Batch size for dequeue tasks.",
    )
    enqueue: int = typer.Option(
        1,
        help="Number of concurrent enqueue tasks.",
    )
    enqueue_batch_size: int = typer.Option(
        10,
        help="Batch size for enqueue tasks.",
    )
    output_json: Path | None = typer.Option(
        None,
        help="Output JSON file for benchmark metrics.",
    )

    def pretty_print(self) -> None:
        print(
            tabulate(
                [
                    ["Driver", self.driver],
                    ["Strategy", self.strategy],
                    ["Timer (s)", self.timer.total_seconds()],
                    ["Dequeue Tasks", self.dequeue],
                    ["Dequeue Batch Size", self.dequeue_batch_size],
                    ["Enqueue Tasks", self.enqueue],
                    ["Enqueue Batch Size", self.enqueue_batch_size],
                    ["Output JSON", self.output_json or "None"],
                ],
                headers=["Field", "Value"],
                tablefmt=tablefmt(),
                colalign=("left", "left"),
            )
        )


class DrainSettings(BaseModel):
    driver: DriverEnum = typer.Option(
        DriverEnum.apg,
        help="Postgres driver to use.",
    )
    strategy: StrategyEnum = typer.Option(
        StrategyEnum.drain,
        help="Benchmarking strategy to execute.",
    )
    jobs: int = typer.Option(
        50_000,
        help="Number of jobs to enqueue for the drain strategy.",
    )
    dequeue: int = typer.Option(
        5,
        help="Number of concurrent dequeue tasks.",
    )
    dequeue_batch_size: int = typer.Option(
        10,
        help="Batch size for dequeue tasks.",
    )
    output_json: Path | None = typer.Option(
        None,
        help="Output JSON file for benchmark metrics.",
    )

    def pretty_print(self) -> None:
        print(
            tabulate(
                [
                    ["Driver", self.driver],
                    ["Strategy", self.strategy],
                    ["Jobs", self.jobs],
                    ["Dequeue Tasks", self.dequeue],
                    ["Dequeue Batch Size", self.dequeue_batch_size],
                    ["Output JSON", self.output_json or "None"],
                ],
                headers=["Field", "Value"],
                tablefmt=tablefmt(),
                colalign=("left", "left"),
            )
        )


async def make_queries(
    driver: DriverEnum, tracer: TracingProtocol | None, inmem: RepositoryPort, conninfo: str = ""
) -> RepositoryPort:
    match driver:
        case "apg":
            return Queries(AsyncpgDriver(await asyncpg.connect(dsn=conninfo)), tracer=tracer)
        case "apgpool":
            pool = await asyncpg.create_pool(dsn=conninfo)
            assert pool is not None
            return Queries(AsyncpgPoolDriver(pool), tracer=tracer)
        case "psy":
            return Queries(
                PsycopgDriver(
                    await psycopg.AsyncConnection.connect(conninfo=conninfo, autocommit=True)
                ),
                tracer=tracer,
            )
        case "mem":
            return inmem
    raise NotImplementedError(driver)


@dataclass
class Consumer:
    pgq: PgQueuer
    batch_size: int
    bar: tqdm[NoReturn]
    mode: types.QueueExecutionMode = types.QueueExecutionMode.continuous

    async def run(self) -> None:
        @self.pgq.entrypoint("fetch")
        async def fetch(_job: Job) -> None:
            self.bar.update()

        await self.pgq.run(batch_size=self.batch_size, mode=self.mode)


@dataclass
class Producer:
    shutdown: asyncio.Event
    queries: RepositoryPort
    batch_size: int
    cnt: count[int]

    async def run(self) -> None:
        while not self.shutdown.is_set():
            await self.queries.enqueue(
                ["fetch"] * self.batch_size,
                [f"{next(self.cnt)}".encode() for _ in range(self.batch_size)],
                [0] * self.batch_size,
            )
            # InMemory enqueue is pure Python with no I/O suspension.
            # Yield so the event loop can process signals and other tasks.
            await asyncio.sleep(0)


class BenchmarkStrategy(Protocol):
    """Strategy interface for running benchmarks."""

    async def setup(self) -> None:
        """Prepare environment for benchmarking."""

    async def run(self) -> BenchmarkResult:
        """Execute the benchmark and return results."""

    async def teardown(self) -> None:
        """Clean up resources after the benchmark."""


@dataclass
class ThroughputStrategy:
    """Replicate the original benchmark measuring throughput."""

    settings: ThroughputSettings
    tracer: TracingProtocol | None
    shared_inmem: RepositoryPort
    shutdown: asyncio.Event = dataclass_field(
        default_factory=asyncio.Event,
        init=False,
    )
    pgqs: list[PgQueuer] = dataclass_field(
        default_factory=list,
        init=False,
    )
    tqdm_format_dict: dict[str, str] = dataclass_field(
        default_factory=dict,
        init=False,
    )

    async def run_enqueuers(self) -> None:
        cnt = count()
        tasks = []
        for _ in range(self.settings.enqueue):
            q = await make_queries(self.settings.driver, self.tracer, self.shared_inmem)
            p = Producer(self.shutdown, q, self.settings.enqueue_batch_size, cnt)
            tasks.append(p.run())
        await asyncio.gather(*tasks)

    async def run_dequeuers(self) -> None:
        queries = [
            await make_queries(self.settings.driver, self.tracer, self.shared_inmem)
            for _ in range(self.settings.dequeue)
        ]
        for q in queries:
            self.pgqs.append(PgQueuer(q.driver, queries=q, tracer=self.tracer))
        with job_progress_bar() as bar:
            tasks = [
                Consumer(pgq, self.settings.dequeue_batch_size, bar).run() for pgq in self.pgqs
            ]
            await asyncio.gather(*tasks)
            self.tqdm_format_dict.update(bar.format_dict)

    async def shutdown_timer(self) -> None:
        with suppress(TimeoutError):
            async with asyncio.timeout(self.settings.timer.total_seconds()):
                await self.shutdown.wait()

        self.graceful_shutdown()

    async def setup(self) -> None:
        loop = asyncio.get_event_loop()
        loop.add_signal_handler(signal.SIGINT, self.graceful_shutdown)
        loop.add_signal_handler(signal.SIGTERM, self.graceful_shutdown)

        self.settings.pretty_print()
        queries = await make_queries(self.settings.driver, self.tracer, self.shared_inmem)
        await queries.clear_statistics_log()
        await queries.clear_queue()

    def graceful_shutdown(self) -> None:
        self.shutdown.set()
        for qm in self.pgqs:
            qm.shutdown.set()

    async def run(self) -> BenchmarkResult:
        dequeuers = asyncio.ensure_future(self.run_dequeuers())
        enqueuers = asyncio.ensure_future(self.run_enqueuers())

        # Wait for the timer (which fires graceful_shutdown internally)
        await self.shutdown_timer()

        # Give workers a grace period to exit naturally after shutdown signals
        grace = max(5.0, self.settings.timer.total_seconds() * 0.1)
        done, pending = await asyncio.wait({dequeuers, enqueuers}, timeout=grace)
        for task in pending:
            task.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)

        # Propagate unexpected errors from completed tasks
        for task in done:
            if not task.cancelled() and (exc := task.exception()):
                raise exc

        qsize = await (
            await make_queries(self.settings.driver, self.tracer, self.shared_inmem)
        ).queue_size()
        return BenchmarkResult(
            created_at=datetime.now(UTC),
            driver=self.settings.driver,
            strategy=StrategyEnum.throughput,
            elapsed=timedelta(seconds=float(self.tqdm_format_dict.get("elapsed", 0))),
            github_ref_name=os.environ.get("REF_NAME", ""),
            queued=sum(x.count for x in qsize),
            rate=float(self.tqdm_format_dict.get("n", 0))
            / max(float(self.tqdm_format_dict.get("elapsed", 1)), 1),
            steps=int(self.tqdm_format_dict.get("n", 0)),
        )

    async def teardown(self) -> None:  # pragma: no cover - nothing to clean up
        pass


@dataclass
class DrainStrategy:
    """Benchmark strategy that drains a pre-populated queue."""

    settings: DrainSettings
    tracer: TracingProtocol | None
    shared_inmem: RepositoryPort
    pgqs: list[PgQueuer] = dataclass_field(default_factory=list, init=False)
    tqdm_format_dict: dict[str, str] = dataclass_field(default_factory=dict, init=False)

    async def setup(self) -> None:
        loop = asyncio.get_event_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, self.graceful_shutdown)

        self.settings.pretty_print()
        queries = await make_queries(self.settings.driver, self.tracer, self.shared_inmem)
        await queries.clear_statistics_log()
        await queries.clear_queue()

        await queries.enqueue(
            ["fetch"] * self.settings.jobs,
            [b"" for _ in range(self.settings.jobs)],
            [0] * self.settings.jobs,
        )

    def graceful_shutdown(self) -> None:
        for qm in self.pgqs:
            qm.shutdown.set()

    async def run(self) -> BenchmarkResult:
        queries = [
            await make_queries(self.settings.driver, self.tracer, self.shared_inmem)
            for _ in range(self.settings.dequeue)
        ]
        for q in queries:
            self.pgqs.append(PgQueuer(q.driver, queries=q, tracer=self.tracer))

        start = datetime.now(UTC)
        with job_progress_bar(total=self.settings.jobs) as bar:
            tasks = [
                Consumer(
                    pgq,
                    self.settings.dequeue_batch_size,
                    bar,
                    types.QueueExecutionMode.drain,
                ).run()
                for pgq in self.pgqs
            ]
            await asyncio.gather(*tasks)
            self.tqdm_format_dict.update(bar.format_dict)
        elapsed = datetime.now(UTC) - start
        return BenchmarkResult(
            created_at=datetime.now(UTC),
            driver=self.settings.driver,
            strategy=StrategyEnum.drain,
            elapsed=elapsed,
            github_ref_name=os.environ.get("REF_NAME", ""),
            queued=0,
            rate=self.settings.jobs / elapsed.total_seconds(),
            steps=self.settings.jobs,
        )

    async def teardown(self) -> None:  # pragma: no cover - nothing to clean up
        pass


@dataclass
class BenchmarkRunner:
    """Execute benchmarks using a chosen strategy."""

    strategy: BenchmarkStrategy
    output_json: Path | None

    async def execute(self) -> None:
        await self.strategy.setup()
        result = await self.strategy.run()
        await self.strategy.teardown()
        if self.output_json:
            await asyncio.to_thread(self.output_json.write_text, result.model_dump_json())
        result.pretty_print()


def tracer_from_env() -> TracingProtocol | None:
    """Configure Logfire (LOGFIRE=1) and/or Sentry (SENTRY_DSN); Sentry wins when both are set."""
    tracer: TracingProtocol | None = None
    if os.environ.get("LOGFIRE", "0") == "1":
        import logfire  # noqa: PLC0415 - extra

        from pgqueuer.adapters.tracing.logfire import LogfireTracing  # noqa: PLC0415 - extra

        logfire.configure(service_name="pgqueuer")
        tracer = LogfireTracing()

    if sentry_dsn := os.environ.get("SENTRY_DSN"):
        import sentry_sdk  # noqa: PLC0415 - extra

        from pgqueuer.adapters.tracing.sentry import SentryTracing  # noqa: PLC0415 - extra

        sentry_sdk.init(
            dsn=sentry_dsn,
            sample_rate=1,
            traces_sample_rate=1.0,
        )
        tracer = SentryTracing()
    return tracer


def main(
    driver: DriverEnum = typer.Option(DriverEnum.apg, "-d", "--driver"),
    timer: float = typer.Option(30.0, "-t", "--time"),
    dequeue: int = typer.Option(5),
    dequeue_batch_size: int = typer.Option(10),
    enqueue: int = typer.Option(1),
    enqueue_batch_size: int = typer.Option(10),
    jobs: int = typer.Option(50_000, help="Number of jobs for the drain strategy"),
    output_json: Path | None = typer.Option(None),
    strategy: StrategyEnum = typer.Option(StrategyEnum.throughput, "-s", "--strategy"),
) -> None:
    tracer = tracer_from_env()
    shared_inmem = InMemoryQueries(driver=InMemoryDriver(), tracer=tracer)
    if strategy is StrategyEnum.drain:
        drain_settings = DrainSettings(
            driver=driver,
            strategy=strategy,
            jobs=jobs,
            dequeue=dequeue,
            dequeue_batch_size=dequeue_batch_size,
            output_json=output_json,
        )
        strategy_impl: BenchmarkStrategy = DrainStrategy(drain_settings, tracer, shared_inmem)
    else:
        tp_settings = ThroughputSettings(
            driver=driver,
            strategy=strategy,
            timer=timedelta(seconds=timer),
            dequeue=dequeue,
            dequeue_batch_size=dequeue_batch_size,
            enqueue=enqueue,
            enqueue_batch_size=enqueue_batch_size,
            output_json=output_json,
        )
        strategy_impl = ThroughputStrategy(tp_settings, tracer, shared_inmem)
    runner = BenchmarkRunner(strategy=strategy_impl, output_json=output_json)
    uvloop.run(runner.execute())


if __name__ == "__main__":
    from pgqueuer.core import logconfig as _logconfig

    _logconfig.setup_fancy_logger(_logconfig.LogLevel.INFO)
    with suppress(KeyboardInterrupt):
        typer.run(main)
