from __future__ import annotations

from typing import TYPE_CHECKING

from pgqueuer.adapters.cli.supervisor import run as run
from pgqueuer.adapters.connections import (
    connect_asyncpg as connect_asyncpg,
    create_asyncpg_pool as create_asyncpg_pool,
    create_psycopg_pool as create_psycopg_pool,
)
from pgqueuer.adapters.inmemory import (
    InMemoryDriver as InMemoryDriver,
    InMemoryQueries as InMemoryQueries,
)
from pgqueuer.adapters.persistence.schema_ddl import version
from pgqueuer.adapters.tracing.logfire import LogfireTracing as LogfireTracing
from pgqueuer.adapters.tracing.opentelemetry import OpenTelemetryTracing as OpenTelemetryTracing
from pgqueuer.adapters.tracing.sentry import SentryTracing as SentryTracing
from pgqueuer.applications import PgQueuer as PgQueuer
from pgqueuer.core.completion import CompletionWatcher as CompletionWatcher
from pgqueuer.db import (
    AsyncpgDriver as AsyncpgDriver,
    AsyncpgPoolDriver as AsyncpgPoolDriver,
    PsycopgDriver as PsycopgDriver,
    SyncPsycopgDriver as SyncPsycopgDriver,
)
from pgqueuer.domain.settings import (
    ConnectionSettings as ConnectionSettings,
    DBSettings as DBSettings,
)
from pgqueuer.errors import (
    DuplicateJobError as DuplicateJobError,
    RetryRequested as RetryRequested,
)
from pgqueuer.executors import (
    AbstractEntrypointExecutor as AbstractEntrypointExecutor,
    DatabaseRetryEntrypointExecutor as DatabaseRetryEntrypointExecutor,
)
from pgqueuer.models import (
    Context as Context,
    Job as Job,
    JobId as JobId,
    Schedule as Schedule,
    ScheduleContext as ScheduleContext,
)
from pgqueuer.qm import QueueManager as QueueManager
from pgqueuer.queries import Queries as Queries, SyncQueries as SyncQueries
from pgqueuer.sm import SchedulerManager as SchedulerManager
from pgqueuer.types import (
    ListenerMode as ListenerMode,
    QueueExecutionMode as QueueExecutionMode,
)

__version__: str

if not TYPE_CHECKING:
    # Type checkers skip this block, so a typo in an import from pgqueuer stays an error.
    def __getattr__(name: str) -> str:
        if name == "__version__":
            return version()
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
