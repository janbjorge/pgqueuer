"""Backward-compatibility shim. Canonical: pgqueuer.domain.models."""

from __future__ import annotations

from pgqueuer.domain.models import (
    AnyEvent as AnyEvent,
    CancellationEvent as CancellationEvent,
    Context as Context,
    CronExpressionEntrypoint as CronExpressionEntrypoint,
    Event as Event,
    HealthCheckEvent as HealthCheckEvent,
    Job as Job,
    Log as Log,
    LogStatistics as LogStatistics,
    QueueStatistics as QueueStatistics,
    Schedule as Schedule,
    ScheduleContext as ScheduleContext,
    TableChangedEvent as TableChangedEvent,
    TracebackRecord as TracebackRecord,
)
from pgqueuer.domain.types import (
    EVENT_TYPES as EVENT_TYPES,
    JOB_STATUS as JOB_STATUS,
    OPERATIONS as OPERATIONS,
    Channel as Channel,
    CronEntrypoint as CronEntrypoint,
    CronExpression as CronExpression,
    HealthCheckId as HealthCheckId,
    JobId as JobId,
    QueueEntrypoint as QueueEntrypoint,
    QueueManagerId as QueueManagerId,
    ScheduleId as ScheduleId,
    Slot as Slot,
)
