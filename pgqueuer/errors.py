"""Backward-compatibility shim. Canonical: pgqueuer.domain.errors."""

from __future__ import annotations

from pgqueuer.domain.errors import (
    DuplicateJobError as DuplicateJobError,
    FailingListenerError as FailingListenerError,
    PgqException as PgqException,
    RetryException as RetryException,
    RetryRequested as RetryRequested,
)
