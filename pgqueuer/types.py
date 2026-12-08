"""Backward-compatibility shim. Canonical: pgqueuer.domain.types."""

from __future__ import annotations

from pgqueuer.domain.types import (
    EVENT_TYPES as EVENT_TYPES,
    JOB_STATUS as JOB_STATUS,
    OPERATIONS as OPERATIONS,
    Channel as Channel,
    CronEntrypoint as CronEntrypoint,
    CronExpression as CronExpression,
    HealthCheckId as HealthCheckId,
    JobId as JobId,
    ListenerMode as ListenerMode,
    OnConflict as OnConflict,
    OnFailure as OnFailure,
    QueueEntrypoint as QueueEntrypoint,
    QueueExecutionMode as QueueExecutionMode,
    QueueManagerId as QueueManagerId,
    ScheduleId as ScheduleId,
    Slot as Slot,
)
