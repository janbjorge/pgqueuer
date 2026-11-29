"""Backward-compatibility shim. Canonical: pgqueuer.ports.driver + pgqueuer.adapters.drivers.*."""

from __future__ import annotations

from pgqueuer.adapters.drivers.asyncpg import (
    AsyncpgDriver as AsyncpgDriver,
    AsyncpgPoolDriver as AsyncpgPoolDriver,
)
from pgqueuer.adapters.drivers.psycopg import (
    PsycopgDriver as PsycopgDriver,
    SyncPsycopgDriver as SyncPsycopgDriver,
)
from pgqueuer.ports.driver import Driver as Driver, SyncDriver as SyncDriver
