from __future__ import annotations

import asyncio
import dataclasses
import warnings
from collections.abc import Callable, MutableMapping
from contextlib import suppress
from datetime import timedelta
from typing import TypeGuard

import anyio
import croniter

from pgqueuer.core import executors, logconfig, tm
from pgqueuer.domain import models, types
from pgqueuer.domain.types import ScheduleId
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.repository import (
    FencedScheduleRepository,
    ScheduleRepositoryPort,
    SchemaVerifier,
    accepts_keyword,
)


def supports_fenced_schedule_release(
    repository: ScheduleRepositoryPort,
) -> TypeGuard[FencedScheduleRepository]:
    """Return True when *repository* accepts ``expected_updated`` on ``set_schedule_queued``."""
    return accepts_keyword(repository.set_schedule_queued, "expected_updated")


# A release that does not finish in time is skipped: the stale-heartbeat reclaim frees the row.
RELEASE_TIMEOUT = timedelta(seconds=10)


@dataclasses.dataclass
class SchedulerManager:
    """Cron-driven scheduler. ``resources`` is propagated into each ScheduleContext."""

    queries: RepositoryPort
    resources: MutableMapping[str, object] = dataclasses.field(default_factory=dict)
    shutdown: asyncio.Event = dataclasses.field(
        init=False,
        default_factory=asyncio.Event,
    )
    registry: dict[models.CronExpressionEntrypoint, executors.AbstractScheduleExecutor] = (
        dataclasses.field(
            init=False,
            default_factory=dict,
        )
    )
    active_heartbeat_ids: set[ScheduleId] = dataclasses.field(
        init=False,
        default_factory=set,
    )
    fenced_queries: FencedScheduleRepository | None = dataclasses.field(
        init=False,
        default=None,
    )
    warned_unfenced_release: bool = dataclasses.field(
        init=False,
        default=False,
    )

    def __post_init__(self) -> None:
        if supports_fenced_schedule_release(self.queries):
            self.fenced_queries = self.queries

    def warn_unfenced_release(self) -> None:
        if self.warned_unfenced_release:
            return
        self.warned_unfenced_release = True
        warnings.warn(
            f"{type(self.queries).__name__}.set_schedule_queued does not accept "
            "expected_updated, so schedule releases are not fenced to this run. "
            "Add the expected_updated keyword argument (see "
            "pgqueuer.ports.repository.FencedScheduleRepository). "
            "The next major release requires it.",
            DeprecationWarning,
            stacklevel=3,
        )

    def schedule(
        self,
        entrypoint: str,
        expression: str,
        executor_factory: Callable[
            [executors.ScheduleExecutorFactoryParameters],
            executors.AbstractScheduleExecutor,
        ]
        | None = None,
        clean_old: bool = False,
        accepts_context: bool | None = None,
    ) -> Callable[[executors.ScheduleCrontab], executors.ScheduleCrontab]:
        """Decorator: register a cron-scheduled job.

        Raises ValueError on invalid cron, RuntimeError on duplicate (entrypoint, expression).
        """
        if not croniter.croniter.is_valid(expression):
            raise ValueError(f"Invalid cron expression: {expression}")

        expression = types.CronExpression(" ".join(croniter.croniter(expression).expressions))
        entrypoint = types.CronEntrypoint(entrypoint)

        key = models.CronExpressionEntrypoint(
            entrypoint=entrypoint,
            expression=expression,
        )
        if key in self.registry:
            raise RuntimeError(
                f"{key} already in registry, tuple (name, expression) must be unique."
            )

        executor_factory = executor_factory or executors.ScheduleExecutor

        def register(func: executors.ScheduleCrontab) -> executors.ScheduleCrontab:
            resolved_context = (
                executors.wants_context(func, models.ScheduleContext)
                if accepts_context is None
                else accepts_context
            )
            self.registry[key] = executor_factory(
                executors.ScheduleExecutorFactoryParameters(
                    entrypoint=entrypoint,
                    expression=expression,
                    func=func,
                    clean_old=clean_old,
                    accepts_context=resolved_context,
                )
            )
            return func

        return register

    async def run(self) -> None:
        """Poll for due schedules and dispatch them until shutdown."""
        if isinstance(self.queries, SchemaVerifier):
            await self.queries.verify_schema()
        elif not (await self.queries.has_table(self.queries.qbe.settings.schedules_table)):
            raise RuntimeError(
                f"The {self.queries.qbe.settings.schedules_table} table is missing "
                "please run 'pgq upgrade'"
            )
        elif not (await self.queries.has_table(self.queries.qbe.settings.queue_table_log)):
            raise RuntimeError(
                f"The {self.queries.qbe.settings.queue_table_log} table is missing "
                "please run 'pgq upgrade'"
            )

        if self.fenced_queries is None:
            self.warn_unfenced_release()

        if to_clean := {k.entrypoint for k, v in self.registry.items() if v.parameters.clean_old}:
            # Spare expressions still registered, so a due next_run survives restart.
            await self.queries.delete_schedule(
                ids=set(),
                entrypoints=to_clean,
                keep={key for key in self.registry if key.entrypoint in to_clean},
            )

        if self.registry:
            await self.queries.insert_schedule({k: v.next_in() for k, v in self.registry.items()})

        finished = asyncio.Event()
        async with (
            # Outside the TaskManager so it keeps beating until running schedules drain.
            tm.cancel_on_exit(asyncio.create_task(self._heartbeat_loop(finished))),
        ):
            try:
                async with tm.TaskManager() as task_manager:
                    await self._poll_schedules(task_manager)
            finally:
                finished.set()
                # Let the heartbeat finish cooperatively before cancelling any pending I/O.
                await asyncio.sleep(0)

    async def _poll_schedules(self, task_manager: tm.TaskManager) -> None:
        poll_failures = 0
        while not self.shutdown.is_set():
            if not self.registry:
                await self._wait_for_next_tick()
                continue
            due = {key: executor.next_in() for key, executor in self.registry.items()}
            try:
                schedules = await self.queries.fetch_schedule(due)
            except Exception:
                # One failed query is not a dead connection: three in a row end the run.
                poll_failures += 1
                if poll_failures >= 3:
                    raise
                logconfig.logger.warning("Schedule poll %d/3 failed.", poll_failures, exc_info=True)
                wait = min(timedelta(seconds=poll_failures), self.next_tick_delay())
                with suppress(TimeoutError):
                    async with asyncio.timeout(wait.total_seconds()):
                        await self.shutdown.wait()
                continue
            poll_failures = 0
            for schedule in schedules:
                key = models.CronExpressionEntrypoint(schedule.entrypoint, schedule.expression)
                task = asyncio.create_task(self.dispatch(self.registry[key], schedule))
                task_manager.add(task)
            await self._wait_for_next_tick()

    def next_tick_delay(self) -> timedelta:
        # Each tick runs once, at most about 0.5 s late, while query latency stays under 0.5 s.
        # Worker and database clock skew does not change this for one scheduler process.
        leeway = timedelta(milliseconds=500)
        delay = (
            min(executor.next_in() for executor in self.registry.values())
            if self.registry
            else timedelta(seconds=1)
        )
        return delay + leeway

    async def _wait_for_next_tick(self) -> None:
        with suppress(TimeoutError):
            async with asyncio.timeout(self.next_tick_delay().total_seconds()):
                await self.shutdown.wait()

    async def dispatch(
        self,
        executor: executors.AbstractScheduleExecutor,
        schedule: models.Schedule,
    ) -> None:
        """Run *executor* against *schedule*; always release the schedule back to queued."""
        logconfig.logger.debug(
            "Dispatching entrypoint/expression: %s/%s",
            schedule.entrypoint,
            schedule.expression,
        )

        self.active_heartbeat_ids.add(schedule.id)
        context = models.ScheduleContext(resources=self.resources)
        try:
            await executor.execute(schedule, context)
        except Exception:
            logconfig.logger.exception(
                "Exception while processing entrypoint/expression: %s/%s",
                schedule.entrypoint,
                schedule.expression,
            )
        else:
            logconfig.logger.debug(
                "Dispatching entrypoint/expression: %s/%s - successful",
                schedule.entrypoint,
                schedule.expression,
            )
        finally:
            self.active_heartbeat_ids.discard(schedule.id)
            with (
                anyio.CancelScope(shield=True),
                anyio.move_on_after(RELEASE_TIMEOUT.total_seconds()),
            ):
                if self.fenced_queries is not None:
                    await self.fenced_queries.set_schedule_queued(
                        {schedule.id},
                        expected_updated={schedule.id: schedule.updated},
                    )
                else:
                    self.warn_unfenced_release()
                    await self.queries.set_schedule_queued({schedule.id})

    async def _heartbeat_loop(self, finished: asyncio.Event) -> None:
        """Send heartbeats until schedule fetching and dispatch have finished.

        A schedule whose heartbeat goes stale can be picked again and run twice.
        """
        while not finished.is_set():
            if self.active_heartbeat_ids:
                try:
                    await self.queries.update_schedule_heartbeat(
                        set(self.active_heartbeat_ids),
                    )
                except Exception:
                    logconfig.logger.exception("Failed to update schedule heartbeat")
            with suppress(TimeoutError):
                async with asyncio.timeout(1.0):
                    await finished.wait()
