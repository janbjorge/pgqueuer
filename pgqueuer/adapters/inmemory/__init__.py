"""In-memory adapter — drop-in replacement for the PostgreSQL backend."""

from __future__ import annotations

from pgqueuer.adapters.inmemory.driver import InMemoryDriver as InMemoryDriver
from pgqueuer.adapters.inmemory.queries import InMemoryQueries as InMemoryQueries
