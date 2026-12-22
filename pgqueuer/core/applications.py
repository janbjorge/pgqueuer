from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from collections.abc import AsyncGenerator, Callable, MutableMapping
from datetime import timedelta
from typing import TYPE_CHECKING

from pgqueuer.adapters.drivers.asyncpg import AsyncpgDriver, AsyncpgPoolDriver
from pgqueuer.adapters.drivers.psycopg import PsycopgDriver
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.adapters.persistence.queries import Queries
from pgqueuer.core import listeners, logconfig
from pgqueuer.core.buffers import JobLogEntry
from pgqueuer.core.executors import (
    AbstractEntrypointExecutor,
    AbstractScheduleExecutor,
    EntrypointExecutorParameters,
    EntrypointTypeVar,
    ScheduleCrontab,
    ScheduleExecutorFactoryParameters,
)
from pgqueuer.core.qm import QueueManager
from pgqueuer.core.sm import SchedulerManager
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import Channel, ListenerMode, OnFailure, QueueExecutionMode
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.driver import Driver
from pgqueuer.ports.tracing import TracedRepository, TracingProtocol

if TYPE_CHECKING:
    import asyncpg
    import psycopg


@dataclasses.dataclass
class PgQueuer:
    """PgQueuer class.

    This class provides a unified interface for job queue management and task scheduling,
    leveraging PostgreSQL for managing job states and distributed processing.

    Resources:
        resources: Mutable mapping for user-provided shared objects (DB pools, HTTP
            clients, caches, ML models) created once at startup and injected into
            each job Context via QueueManager.
    """

    connection: Driver
    # Empty: use the channel of ``queries``, where the queries notify.
    channel: Channel = Channel("")
    # Shared resources mapping passed to QueueManager and propagated into each job Context.
    resources: MutableMapping[str, object] = dataclasses.field(
        default_factory=dict,
    )
    queries: RepositoryPort | None = dataclasses.field(default=None)
    # Table, channel and schema names for the default ``Queries``; None reads the
    # PGQUEUER_* env vars. Pass settings to your own ``queries`` instead when you
    # bring one.
    settings: DBSettings | None = None
    # Tracer for the queue manager and the default queries. None uses the global tracer.
    # With your own ``queries``, give them the same tracer; PgQueuer raises otherwise.
    tracer: TracingProtocol | None = None
    shutdown: asyncio.Event = dataclasses.field(
        init=False,
        default_factory=asyncio.Event,
    )
    qm: QueueManager = dataclasses.field(
        init=False,
    )
    sm: SchedulerManager = dataclasses.field(
        init=False,
    )

    def __post_init__(self) -> None:
        if self.queries is None:
            self.queries = Queries(
                self.connection, self.settings or DBSettings(), tracer=self.tracer
            )
        elif self.settings is not None and self.settings is not self.queries.qbe.settings:
            raise ValueError("Pass settings to the queries, not to PgQueuer alongside them.")
        queries_carry_tracer = (
            isinstance(self.queries, TracedRepository) and self.queries.tracer is self.tracer
        )
        if self.tracer is not None and not queries_carry_tracer:
            raise ValueError("Give your queries the same tracer as PgQueuer.")
        self.channel = self.channel or listeners.channel_of(self.queries)
        self.qm = QueueManager(
            self.queries,
            self.channel,
            resources=self.resources,
            tracer=self.tracer,
        )
        self.sm = SchedulerManager(
            self.queries,
            resources=self.resources,
        )
        self.qm.shutdown = self.shutdown
        self.sm.shutdown = self.shutdown

    @property
    def unwritten_job_logs(self) -> list[JobLogEntry]:
        """Job ends the queue manager could not write on its last run."""
        return self.qm.unwritten_job_logs

    async def write_job_ends(self, logs: list[JobLogEntry]) -> None:
        """Write *logs* through the queue manager's queries."""
        await self.qm.write_job_ends(logs)

    @classmethod
    def from_asyncpg_connection(
        cls,
        connection: asyncpg.Connection | asyncpg.pool.PoolConnectionProxy,
        channel: Channel | None = None,
        resources: MutableMapping[str, object] | None = None,
        settings: DBSettings | None = None,
        tracer: TracingProtocol | None = None,
    ) -> PgQueuer:
        """Build PgQueuer over an asyncpg connection."""
        return cls._from_driver(
            driver=AsyncpgDriver(connection),
            channel=channel,
            resources=resources,
            settings=settings,
            tracer=tracer,
        )

    @classmethod
    def from_asyncpg_pool(
        cls,
        pool: asyncpg.Pool,
        channel: Channel | None = None,
        resources: MutableMapping[str, object] | None = None,
        settings: DBSettings | None = None,
        tracer: TracingProtocol | None = None,
    ) -> PgQueuer:
        """Build PgQueuer over an asyncpg pool."""
        return cls._from_driver(
            driver=AsyncpgPoolDriver(pool),
            channel=channel,
            resources=resources,
            settings=settings,
            tracer=tracer,
        )

    @classmethod
    def from_psycopg_connection(
        cls,
        connection: psycopg.AsyncConnection,
        channel: Channel | None = None,
        resources: MutableMapping[str, object] | None = None,
        settings: DBSettings | None = None,
        tracer: TracingProtocol | None = None,
    ) -> PgQueuer:
        """Build PgQueuer over a psycopg async connection (must have autocommit=True)."""
        return cls._from_driver(
            driver=PsycopgDriver(connection),
            channel=channel,
            resources=resources,
            settings=settings,
            tracer=tracer,
        )

    @classmethod
    def _from_driver(
        cls,
        driver: Driver,
        channel: Channel | None = None,
        resources: MutableMapping[str, object] | None = None,
        settings: DBSettings | None = None,
        tracer: TracingProtocol | None = None,
    ) -> PgQueuer:
        return cls(
            connection=driver,
            channel=channel or Channel(""),
            resources={} if resources is None else resources,
            settings=settings,
            tracer=tracer,
        )

    @classmethod
    def in_memory(
        cls,
        channel: Channel | None = None,
        resources: MutableMapping[str, object] | None = None,
        settings: DBSettings | None = None,
        tracer: TracingProtocol | None = None,
    ) -> PgQueuer:
        """Create a PgQueuer backed entirely by in-memory data structures.

        No PostgreSQL connection is needed.  Useful for testing, dev,
        and short-lived batch-processing containers.
        """
        driver = InMemoryDriver()
        inmem = InMemoryQueries(driver=driver, settings=settings or DBSettings(), tracer=tracer)
        return cls(
            connection=driver,
            channel=channel or Channel(""),
            queries=inmem,
            resources={} if resources is None else resources,
            tracer=tracer,
        )

    async def run(
        self,
        dequeue_timeout: timedelta = timedelta(seconds=30),
        batch_size: int = 10,
        mode: QueueExecutionMode = QueueExecutionMode.continuous,
        max_concurrent_tasks: int | None = None,
        shutdown_on_listener_failure: bool | None = None,
        heartbeat_timeout: timedelta = timedelta(seconds=30),
        log_aggregation_interval: timedelta = timedelta(seconds=30),
        listener_mode: ListenerMode | None = None,
    ) -> None:
        """Run QueueManager and SchedulerManager concurrently."""
        resolved_listener_mode = listeners.resolve_listener_mode(
            listener_mode, shutdown_on_listener_failure
        )
        tasks = [
            asyncio.create_task(
                self.qm.run(
                    batch_size=batch_size,
                    dequeue_timeout=dequeue_timeout,
                    mode=mode,
                    max_concurrent_tasks=max_concurrent_tasks,
                    heartbeat_timeout=heartbeat_timeout,
                    log_aggregation_interval=log_aggregation_interval,
                    listener_mode=resolved_listener_mode,
                )
            ),
            asyncio.create_task(self.sm.run()),
        ]
        async with self.stop_managers_on_exit(*tasks):
            await asyncio.gather(*tasks)

    @contextlib.asynccontextmanager
    async def stop_managers_on_exit(
        self,
        queue_task: asyncio.Task[None],
        scheduler_task: asyncio.Task[None],
    ) -> AsyncGenerator[None, None]:
        """Stop both manager tasks on exit."""
        raised: BaseException | None = None
        try:
            yield
        except BaseException as exc:
            raised = exc
            raise
        finally:
            await self.stop_managers(queue_task, scheduler_task, raised)

    async def stop_managers(
        self,
        queue_task: asyncio.Task[None],
        scheduler_task: asyncio.Task[None],
        raised: BaseException | None,
    ) -> None:
        """Stop and await both managers. Log each failure that is not *raised*."""
        self.shutdown.set()
        # A cancel during the drain reaches the handlers, and their jobs are then
        # logged 'canceled' and deleted. The gather below waits for the drain.
        if not self.qm.draining:
            queue_task.cancel()
        scheduler_task.cancel()
        outcomes = await asyncio.gather(queue_task, scheduler_task, return_exceptions=True)
        for outcome in outcomes:
            if isinstance(outcome, Exception) and outcome is not raised:
                logconfig.logger.error("Manager failed during shutdown", exc_info=outcome)

    def entrypoint(
        self,
        name: str,
        *,
        concurrency_limit: int = 0,
        accepts_context: bool | None = None,
        on_failure: OnFailure = "delete",
        executor_factory: Callable[
            [EntrypointExecutorParameters],
            AbstractEntrypointExecutor,
        ]
        | None = None,
    ) -> Callable[[EntrypointTypeVar], EntrypointTypeVar]:
        return self.qm.entrypoint(
            name=name,
            concurrency_limit=concurrency_limit,
            accepts_context=accepts_context,
            on_failure=on_failure,
            executor_factory=executor_factory,
        )

    def schedule(
        self,
        entrypoint: str,
        expression: str,
        executor_factory: Callable[
            [ScheduleExecutorFactoryParameters],
            AbstractScheduleExecutor,
        ]
        | None = None,
        clean_old: bool = False,
        accepts_context: bool | None = None,
    ) -> Callable[[ScheduleCrontab], ScheduleCrontab]:
        return self.sm.schedule(
            entrypoint=entrypoint,
            expression=expression,
            executor_factory=executor_factory,
            clean_old=clean_old,
            accepts_context=accepts_context,
        )
