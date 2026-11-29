"""Backward-compatibility shim. Canonical: pgqueuer.core.executors."""

from __future__ import annotations

from pgqueuer.core.executors import (
    AbstractEntrypointExecutor as AbstractEntrypointExecutor,
    AbstractScheduleExecutor as AbstractScheduleExecutor,
    AsyncContextCrontab as AsyncContextCrontab,
    AsyncContextEntrypoint as AsyncContextEntrypoint,
    AsyncCrontab as AsyncCrontab,
    AsyncEntrypoint as AsyncEntrypoint,
    DatabaseRetryEntrypointExecutor as DatabaseRetryEntrypointExecutor,
    Entrypoint as Entrypoint,
    EntrypointExecutor as EntrypointExecutor,
    EntrypointExecutorParameters as EntrypointExecutorParameters,
    EntrypointTypeVar as EntrypointTypeVar,
    ScheduleCrontab as ScheduleCrontab,
    ScheduleExecutor as ScheduleExecutor,
    ScheduleExecutorFactoryParameters as ScheduleExecutorFactoryParameters,
    is_async_callable as is_async_callable,
    wants_context as wants_context,
)
