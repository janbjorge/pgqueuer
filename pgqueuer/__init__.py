from __future__ import annotations

from typing import TYPE_CHECKING

from pgqueuer.adapters.cli.supervisor import run as run
from pgqueuer.adapters.inmemory import (
    InMemoryDriver as InMemoryDriver,
    InMemoryQueries as InMemoryQueries,
)
from pgqueuer.adapters.persistence.schema_ddl import version
from pgqueuer.applications import PgQueuer as PgQueuer
from pgqueuer.db import (
    AsyncpgDriver as AsyncpgDriver,
    AsyncpgPoolDriver as AsyncpgPoolDriver,
    PsycopgDriver as PsycopgDriver,
)
from pgqueuer.domain.settings import DBSettings as DBSettings
from pgqueuer.errors import RetryRequested as RetryRequested
from pgqueuer.executors import DatabaseRetryEntrypointExecutor as DatabaseRetryEntrypointExecutor
from pgqueuer.models import Job as Job, JobId as JobId
from pgqueuer.qm import QueueManager as QueueManager
from pgqueuer.queries import Queries as Queries
from pgqueuer.sm import SchedulerManager as SchedulerManager

__version__: str

if not TYPE_CHECKING:
    # Type checkers skip this block, so a typo in an import from pgqueuer stays an error.
    def __getattr__(name: str) -> str:
        if name == "__version__":
            return version()
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
