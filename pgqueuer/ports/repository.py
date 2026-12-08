"""Repository port protocols satisfied by Queries via structural subtyping."""

from __future__ import annotations

import dataclasses
import inspect
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Literal, Protocol, overload, runtime_checkable

from pgqueuer.domain import models, types
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import (
    CronEntrypoint,
    HealthCheckId,
    OnConflict,
    QueueEntrypoint,
    QueueManagerId,
    SortOrder,
)
from pgqueuer.ports.driver import Driver, NotifyCallback


class QueryBuilderEnvironmentPort(Protocol):
    """Protocol for query builder environment used in schema operations."""

    settings: DBSettings


@dataclasses.dataclass
class EntrypointExecutionParameter:
    """Per-entrypoint dequeue parameter. ``concurrency_limit=0`` means unlimited."""

    concurrency_limit: int


class QueueRepositoryPort(Protocol):
    """Persistence operations for the job queue."""

    async def dequeue(
        self,
        batch_size: int,
        entrypoints: dict[QueueEntrypoint, EntrypointExecutionParameter],
        queue_manager_id: QueueManagerId,
        global_concurrency_limit: int | None,
        heartbeat_timeout: timedelta,
    ) -> list[models.Job]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: str,
        payload: bytes | None,
        priority: int = 0,
        execute_after: timedelta | None = None,
        dedupe_key: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        on_conflict: Literal["raise", "update_priority"] = "raise",
    ) -> list[types.JobId]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: str,
        payload: bytes | None,
        priority: int = 0,
        execute_after: timedelta | None = None,
        dedupe_key: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        on_conflict: Literal["skip"],
    ) -> list[types.JobId | None]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: list[str],
        payload: list[bytes | None],
        priority: list[int],
        execute_after: list[timedelta | None] | None = None,
        dedupe_key: list[str | None] | None = None,
        headers: list[dict[str, str] | None] | None = None,
        *,
        on_conflict: Literal["raise", "update_priority"] = "raise",
    ) -> list[types.JobId]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: list[str],
        payload: list[bytes | None],
        priority: list[int],
        execute_after: list[timedelta | None] | None = None,
        dedupe_key: list[str | None] | None = None,
        headers: list[dict[str, str] | None] | None = None,
        *,
        on_conflict: Literal["skip"],
    ) -> list[types.JobId | None]: ...

    async def enqueue(
        self,
        entrypoint: str | list[str],
        payload: bytes | list[bytes | None] | None,
        priority: int | list[int] = 0,
        execute_after: timedelta | list[timedelta | None] | None = None,
        dedupe_key: str | list[str | None] | None = None,
        headers: dict[str, str] | list[dict[str, str] | None] | None = None,
        *,
        on_conflict: OnConflict = "raise",
    ) -> list[types.JobId] | list[types.JobId | None]: ...

    async def log_jobs(
        self,
        job_status: list[
            tuple[
                models.Job,
                types.JOB_STATUS,
                models.TracebackRecord | None,
            ]
        ],
    ) -> None: ...

    async def retry_job(
        self,
        job: models.Job,
        delay: timedelta,
        traceback_record: models.TracebackRecord | None,
    ) -> None: ...

    async def requeue_jobs(self, ids: list[types.JobId]) -> None: ...

    async def list_failed_jobs(
        self, limit: int = 100, order: SortOrder = "DESC"
    ) -> list[models.Job]: ...

    async def clear_queue(self, entrypoint: str | list[str] | None = None) -> None: ...

    async def queue_size(self) -> list[models.QueueStatistics]: ...

    async def mark_job_as_cancelled(self, ids: list[types.JobId]) -> None: ...

    async def update_heartbeat(self, job_ids: list[types.JobId]) -> None: ...

    async def queued_work(self, entrypoints: list[QueueEntrypoint]) -> int: ...

    async def eligible_queued_work(
        self,
        entrypoints: list[QueueEntrypoint],
        *,
        concurrency_limits: list[int] | None = None,
    ) -> int:
        """Like ``queued_work`` but counting only jobs whose ``execute_after`` has passed.

        With ``concurrency_limits`` (parallel to *entrypoints*, 0 for unlimited), an
        entrypoint counts only while its picked jobs are below its limit.
        """
        ...

    async def queue_log(self) -> list[models.Log]: ...

    async def aggregate_logs(self) -> None:
        """Fold unaggregated log rows into statistics without reading them back."""
        ...

    async def log_statistics(
        self,
        limit: int | None,
        last: timedelta | None = None,
    ) -> list[models.LogStatistics]: ...

    async def job_status(
        self,
        ids: list[types.JobId],
    ) -> list[tuple[types.JobId, types.JOB_STATUS]]: ...

    @property
    def driver(self) -> Driver: ...

    async def clear_statistics_log(self, entrypoint: str | list[str] | None = None) -> None: ...

    async def next_deferred_eta(self, entrypoints: list[QueueEntrypoint]) -> timedelta | None:
        """Return time until the soonest deferred job becomes eligible, or None."""
        ...

    async def next_stale_eta(
        self,
        entrypoints: list[QueueEntrypoint],
        *,
        queue_manager_id: QueueManagerId,
        heartbeat_timeout: timedelta,
    ) -> timedelta | None:
        """Time until a job picked by another manager first goes stale (zero if one is), or None."""
        ...


class InsightsRepositoryPort(Protocol):
    """Read-only queue introspection consumed by presentation layers (web, CLI)."""

    async def queue_size(self) -> list[models.QueueStatistics]: ...

    async def queue_age(self) -> list[models.QueueAgeStats]: ...

    async def job_duration_percentiles(
        self,
        last: timedelta,
    ) -> list[models.JobDurationStats]: ...

    async def throughput_summary(
        self,
        last: timedelta | None = None,
    ) -> list[models.ThroughputStats]: ...

    async def throughput_timeseries(
        self,
        last: timedelta,
        bucket: timedelta = timedelta(minutes=1),
    ) -> list[models.ThroughputBucket]: ...

    async def log_statistics(
        self,
        limit: int | None,
        last: timedelta | None = None,
    ) -> list[models.LogStatistics]: ...

    async def active_workers(self) -> list[models.ActiveWorker]: ...

    async def stale_jobs(
        self,
        threshold: timedelta,
        limit: int = 100,
    ) -> list[models.StaleJob]: ...

    async def exception_logs(self, limit: int = 100) -> list[models.Log]: ...

    async def list_failed_jobs(
        self, limit: int = 100, order: SortOrder = "DESC"
    ) -> list[models.Job]: ...

    async def browse_queue(
        self,
        limit: int = 50,
        offset: int = 0,
        statuses: list[types.JOB_STATUS] | None = None,
        entrypoints: list[str] | None = None,
    ) -> list[models.Job]: ...

    async def queue_job_by_id(self, id: types.JobId) -> models.Job | None: ...

    async def job_log_history(
        self,
        id: types.JobId,
        limit: int = 100,
    ) -> list[models.Log]: ...

    async def unaggregated_log_count(self) -> int: ...

    async def schema_info(self) -> list[models.TableInfo]: ...

    async def peek_schedule(self) -> list[models.Schedule]: ...


class ScheduleRepositoryPort(Protocol):
    """Persistence operations for cron schedules."""

    async def insert_schedule(
        self,
        schedules: dict[models.CronExpressionEntrypoint, timedelta],
    ) -> None: ...

    async def fetch_schedule(
        self,
        entrypoints: dict[models.CronExpressionEntrypoint, timedelta],
    ) -> list[models.Schedule]: ...

    async def set_schedule_queued(self, ids: set[types.ScheduleId]) -> None: ...

    async def update_schedule_heartbeat(self, ids: set[types.ScheduleId]) -> None: ...

    async def peek_schedule(self) -> list[models.Schedule]: ...

    async def delete_schedule(
        self,
        ids: set[types.ScheduleId],
        entrypoints: set[CronEntrypoint],
        *,
        keep: set[models.CronExpressionEntrypoint] | None = None,
    ) -> None: ...

    async def clear_schedule(self) -> None: ...


class NotificationPort(Protocol):
    """Abstraction over PostgreSQL NOTIFY for inter-process signalling."""

    async def notify_job_cancellation(self, ids: list[types.JobId]) -> None: ...

    async def notify_health_check(self, health_check_event_id: HealthCheckId) -> None: ...


@runtime_checkable
class NotificationListener(Protocol):
    """Repository that delivers the NOTIFY payloads on a channel to a callback.

    Separate from ``NotificationPort`` so existing custom repositories still satisfy it.
    The next major release moves these methods into ``NotificationPort``.
    """

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        """Send the NOTIFY payloads on *channel* to *callback*."""
        ...

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        """Stop sending the NOTIFY payloads on *channel* to *callback*."""
        ...


@runtime_checkable
class NotificationChannel(Protocol):
    """Repository that names the channel its notifications go to."""

    @property
    def channel(self) -> types.Channel: ...


class SchemaManagementPort(Protocol):
    """DDL operations for installing, upgrading, and inspecting the schema."""

    @property
    def qbe(self) -> QueryBuilderEnvironmentPort: ...

    async def install(self) -> None: ...

    async def uninstall(self) -> None: ...

    async def upgrade(self) -> None: ...

    async def has_table(self, table: str) -> bool: ...

    async def table_has_column(self, table: str, column: str) -> bool: ...

    async def table_has_index(self, table: str, index: str) -> bool: ...

    async def has_user_defined_enum(self, key: str, enum: str) -> bool: ...

    async def has_function(self, function: str) -> bool: ...

    async def has_trigger(self, trigger: str) -> bool: ...


@runtime_checkable
class SchemaVerifier(Protocol):
    """Repository that checks the installed schema against its own declaration."""

    async def verify_schema(self) -> None:
        """Raise RuntimeError naming every missing object a worker cannot run without."""
        ...


@runtime_checkable
class FencedHeartbeatRepository(Protocol):
    """Repository that fences job heartbeats to the worker that holds the job.

    Separate from ``QueueRepositoryPort`` so existing custom repositories still
    satisfy it. The next major release moves ``queue_manager_id`` into
    ``QueueRepositoryPort.update_heartbeat``.
    """

    async def update_heartbeat(
        self,
        job_ids: list[types.JobId],
        *,
        queue_manager_id: QueueManagerId | None = None,
    ) -> None: ...


@runtime_checkable
class FencedScheduleRepository(Protocol):
    """Repository that fences schedule release on the fetched ``updated`` value.

    Separate from ``ScheduleRepositoryPort`` so existing custom repositories still
    satisfy it. The next major release moves ``expected_updated`` into
    ``ScheduleRepositoryPort.set_schedule_queued``.
    """

    async def set_schedule_queued(
        self,
        ids: set[types.ScheduleId],
        *,
        expected_updated: Mapping[types.ScheduleId, datetime] | None = None,
    ) -> None: ...


def accepts_keyword(func: object, name: str) -> bool:
    """Return True when *func* accepts keyword argument *name*."""
    if not callable(func):
        return False
    try:
        signature = inspect.signature(func)
    except (TypeError, ValueError):
        return False
    parameter = signature.parameters.get(name)
    if parameter is not None and parameter.kind in (
        inspect.Parameter.POSITIONAL_OR_KEYWORD,
        inspect.Parameter.KEYWORD_ONLY,
    ):
        return True
    return any(
        param.kind is inspect.Parameter.VAR_KEYWORD for param in signature.parameters.values()
    )
