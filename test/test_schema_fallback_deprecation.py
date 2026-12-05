"""Deprecation of the fixed-list schema check for repositories without verify_schema."""

from __future__ import annotations

import warnings
from typing import cast

import pytest

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.core.qm import QueueManager
from pgqueuer.core.sm import SchedulerManager
from pgqueuer.ports import RepositoryPort


class OldRepository:
    """A custom repository from before SchemaVerifier."""

    def __init__(self, inner: InMemoryQueries, has_table: bool = True) -> None:
        self._inner = inner
        self._has_table = has_table

    async def has_table(self, table: str) -> bool:
        return self._has_table and await self._inner.has_table(table)

    def __getattr__(self, name: str) -> object:
        if name == "verify_schema":
            raise AttributeError(name)
        return getattr(self._inner, name)


def old_repository(queries: InMemoryQueries, has_table: bool = True) -> RepositoryPort:
    return cast(RepositoryPort, OldRepository(queries, has_table))


async def test_queue_manager_warns_and_passes(queries: InMemoryQueries) -> None:
    with pytest.warns(DeprecationWarning, match="OldRepository has no verify_schema"):
        await QueueManager(old_repository(queries)).verify_structure()


async def test_queue_manager_verifier_is_silent(queries: InMemoryQueries) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await QueueManager(queries).verify_structure()


async def test_fallback_still_refuses_missing_table(queries: InMemoryQueries) -> None:
    qm = QueueManager(old_repository(queries, has_table=False))
    with (
        pytest.warns(DeprecationWarning, match="OldRepository has no verify_schema"),
        pytest.raises(RuntimeError, match="required table"),
    ):
        await qm.verify_structure()


async def test_scheduler_warns(queries: InMemoryQueries) -> None:
    sm = SchedulerManager(old_repository(queries))
    sm.shutdown.set()
    with pytest.warns(DeprecationWarning, match="OldRepository has no verify_schema"):
        await sm.run()


async def test_scheduler_verifier_is_silent(queries: InMemoryQueries) -> None:
    sm = SchedulerManager(queries)
    sm.shutdown.set()
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await sm.run()
