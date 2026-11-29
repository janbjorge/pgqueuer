"""Backward-compatibility shim. Canonical: pgqueuer.adapters.persistence.queries."""

from __future__ import annotations

from pgqueuer.adapters.persistence.queries import (
    Queries as Queries,
    SyncQueries as SyncQueries,
    is_unique_violation as is_unique_violation,
)
from pgqueuer.ports.repository import EntrypointExecutionParameter as EntrypointExecutionParameter
