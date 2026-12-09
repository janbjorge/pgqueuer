"""Legacy repositories without fencing kwargs still work and emit a DeprecationWarning."""

from __future__ import annotations

import asyncio
import uuid
import warnings
from datetime import timedelta
from typing import cast

import pytest

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.core.buffers import HeartbeatBuffer, HeartbeatSink, supports_fenced_heartbeat
from pgqueuer.core.executors import ScheduleExecutor, ScheduleExecutorFactoryParameters
from pgqueuer.core.qm import QueueManager
from pgqueuer.core.sm import SchedulerManager, supports_fenced_schedule_release
from pgqueuer.domain import models, types
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.driver import NotifyCallback
from pgqueuer.ports.repository import (
    FencedHeartbeatRepository,
    FencedScheduleRepository,
    ScheduleRepositoryPort,
)


class ProxyRepository:
    """Delegating proxy that forwards methods via __getattr__."""

    def __init__(self, inner: InMemoryQueries) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> object:
        return getattr(self._inner, name)


class LegacyHeartbeatSink:
    """Custom heartbeat sink from before queue_manager_id fencing."""

    def __init__(self) -> None:
        self.calls: list[list[types.JobId]] = []

    async def update_heartbeat(self, job_ids: list[types.JobId]) -> None:
        self.calls.append(job_ids)


class LegacyHeartbeatRepository(ProxyRepository):
    """Custom repository whose update_heartbeat takes only job_ids."""

    def __init__(self, inner: InMemoryQueries) -> None:
        super().__init__(inner)
        self.heartbeat_calls: list[list[types.JobId]] = []

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        await self._inner.add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        await self._inner.remove_listener(channel, callback)

    async def update_heartbeat(self, job_ids: list[types.JobId]) -> None:
        self.heartbeat_calls.append(job_ids)
        await self._inner.update_heartbeat(job_ids)


class LegacyScheduleRepository(ProxyRepository):
    """Custom repository whose set_schedule_queued takes only ids."""

    def __init__(self, inner: InMemoryQueries) -> None:
        super().__init__(inner)
        self.release_calls: list[set[types.ScheduleId]] = []

    async def set_schedule_queued(self, ids: set[types.ScheduleId]) -> None:
        self.release_calls.append(ids)
        await self._inner.set_schedule_queued(ids)


async def fetch_schedule_and_executor(
    queries: InMemoryQueries,
) -> tuple[models.Schedule, ScheduleExecutor]:
    """Insert and fetch one due schedule paired with a no-op executor."""
    key = models.CronExpressionEntrypoint(
        entrypoint=types.CronEntrypoint("tick"),
        expression=types.CronExpression("* * * * *"),
    )
    await queries.insert_schedule({key: timedelta(seconds=0)})
    (schedule,) = await queries.fetch_schedule({key: timedelta(seconds=60)})

    async def noop(item: models.Schedule) -> None:
        return None

    executor = ScheduleExecutor(
        ScheduleExecutorFactoryParameters(
            entrypoint=key.entrypoint,
            expression=key.expression,
            func=noop,
            clean_old=False,
        )
    )
    return schedule, executor


def test_supports_fenced_heartbeat_detects_keyword_support(queries: InMemoryQueries) -> None:
    """InMemoryQueries, proxies, and **kwargs pass; 1-arg and positional-only repos do not."""

    class KwargsRepo:
        async def update_heartbeat(self, *args: object, **kwargs: object) -> None: ...

    class PositionalOnlyRepo:
        async def update_heartbeat(
            self,
            job_ids: list[types.JobId],
            queue_manager_id: types.QueueManagerId | None = None,
            /,
        ) -> None: ...

    proxy = cast(RepositoryPort, ProxyRepository(queries))
    assert isinstance(queries, FencedHeartbeatRepository)
    assert supports_fenced_heartbeat(queries)
    assert supports_fenced_heartbeat(proxy)
    assert supports_fenced_heartbeat(KwargsRepo())
    assert not supports_fenced_heartbeat(LegacyHeartbeatSink())
    assert not supports_fenced_heartbeat(cast(HeartbeatSink, PositionalOnlyRepo()))


def test_supports_fenced_schedule_release_detects_keyword_support(
    queries: InMemoryQueries,
) -> None:
    """InMemoryQueries, proxies, and **kwargs pass; 1-arg and positional-only repos do not."""

    class KwargsRepo:
        async def set_schedule_queued(self, *args: object, **kwargs: object) -> None: ...

    class PositionalOnlyRepo:
        async def set_schedule_queued(
            self,
            ids: set[types.ScheduleId],
            expected_updated: object = None,
            /,
        ) -> None: ...

    legacy = cast(ScheduleRepositoryPort, LegacyScheduleRepository(queries))
    proxy = cast(RepositoryPort, ProxyRepository(queries))
    assert isinstance(queries, FencedScheduleRepository)
    assert supports_fenced_schedule_release(queries)
    assert supports_fenced_schedule_release(proxy)
    assert supports_fenced_schedule_release(cast(ScheduleRepositoryPort, KwargsRepo()))
    assert not supports_fenced_schedule_release(legacy)
    assert not supports_fenced_schedule_release(cast(ScheduleRepositoryPort, PositionalOnlyRepo()))


async def test_heartbeat_buffer_falls_back_and_warns_once_for_legacy_sink() -> None:
    """HeartbeatBuffer warns once and calls update_heartbeat(items) for a 1-arg sink."""
    sink = LegacyHeartbeatSink()
    qm_id = types.QueueManagerId(uuid.uuid4())

    with pytest.warns(DeprecationWarning, match="queue_manager_id"):
        buffer = HeartbeatBuffer(
            max_size=10,
            repository=sink,
            queue_manager_id=qm_id,
        )

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await buffer.flush_items([types.JobId(1)])
        await buffer.flush_items([types.JobId(2)])

    assert sink.calls == [[types.JobId(1)], [types.JobId(2)]]


async def test_heartbeat_buffer_no_warning_when_fenced_or_unscoped(
    queries: InMemoryQueries,
) -> None:
    """Fenced repositories and unscoped buffers emit no DeprecationWarning."""
    legacy = LegacyHeartbeatSink()
    qm_id = types.QueueManagerId(uuid.uuid4())

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        fenced_buffer = HeartbeatBuffer(
            max_size=10,
            repository=queries,
            queue_manager_id=qm_id,
        )
        await fenced_buffer.flush_items([types.JobId(1)])

        unscoped_buffer = HeartbeatBuffer(
            max_size=10,
            repository=legacy,
        )
        await unscoped_buffer.flush_items([types.JobId(2)])

    assert legacy.calls == [[types.JobId(2)]]


async def test_qm_runs_with_legacy_heartbeat_repository(queries: InMemoryQueries) -> None:
    """QueueManager runs and flushes heartbeats against a 1-arg repository with a warning."""
    legacy = LegacyHeartbeatRepository(queries)
    qm = QueueManager(cast(RepositoryPort, legacy))
    (job_id,) = await queries.enqueue("work", None)

    @qm.entrypoint("work")
    async def work(job: models.Job) -> None:
        await asyncio.sleep(0.12)

    with pytest.warns(DeprecationWarning, match="queue_manager_id") as record:
        await qm.run(
            mode=types.QueueExecutionMode.drain,
            heartbeat_timeout=timedelta(milliseconds=100),
            dequeue_timeout=timedelta(milliseconds=50),
        )

    assert len(record) == 1
    assert any(job_id in batch for batch in legacy.heartbeat_calls)


async def test_sm_dispatch_falls_back_and_warns_once_for_legacy_repository(
    queries: InMemoryQueries,
) -> None:
    """SchedulerManager.dispatch warns once and calls set_schedule_queued(ids) for a 1-arg repo."""
    schedule, executor = await fetch_schedule_and_executor(queries)
    legacy = LegacyScheduleRepository(queries)
    sm = SchedulerManager(cast(RepositoryPort, legacy))

    with pytest.warns(DeprecationWarning, match="expected_updated"):
        await sm.dispatch(executor, schedule)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await sm.dispatch(executor, schedule)

    assert legacy.release_calls == [{schedule.id}, {schedule.id}]


async def test_sm_run_warns_for_legacy_repository(queries: InMemoryQueries) -> None:
    """SchedulerManager.run warns on startup for a 1-arg repository."""
    legacy = LegacyScheduleRepository(queries)
    sm = SchedulerManager(cast(RepositoryPort, legacy))
    sm.shutdown.set()

    with pytest.warns(DeprecationWarning, match="expected_updated"):
        await sm.run()


async def test_sm_dispatch_no_warning_for_fenced_repository(queries: InMemoryQueries) -> None:
    """SchedulerManager.dispatch emits no warning for a fenced repository."""
    schedule, executor = await fetch_schedule_and_executor(queries)
    sm = SchedulerManager(queries)

    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await sm.dispatch(executor, schedule)
