"""CompletionWatcher builds from the queries alone; the driver argument is deprecated."""

from __future__ import annotations

import warnings
from typing import cast

import pytest

from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.completion import CompletionWatcher
from pgqueuer.core.listeners import DriverListener
from pgqueuer.ports import RepositoryPort
from test.test_notification_listener import OldRepository


async def test_watcher_without_driver_warns_nothing_and_resolves(
    queries: InMemoryQueries,
) -> None:
    (jid,) = await queries.enqueue(["fetch"], [None], [0])
    await queries.mark_job_as_cancelled([jid])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        async with CompletionWatcher(queries=queries, refresh_interval=None) as watcher:
            assert await watcher.wait_for(jid) == "canceled"


def test_driver_argument_warns_at_the_caller(
    driver: InMemoryDriver,
    queries: InMemoryQueries,
) -> None:
    with pytest.warns(DeprecationWarning, match="driver argument of CompletionWatcher") as rec:
        CompletionWatcher(driver, queries=queries)
    assert rec[0].filename == __file__


def test_old_repository_listens_through_its_driver(queries: InMemoryQueries) -> None:
    old = cast(RepositoryPort, OldRepository(queries))
    with pytest.warns(DeprecationWarning, match="OldRepository has no add_listener"):
        watcher = CompletionWatcher(queries=old)
    assert isinstance(watcher.listener, DriverListener)
    assert watcher.listener.driver is queries.driver


def test_old_repository_uses_the_passed_driver(queries: InMemoryQueries) -> None:
    old = cast(RepositoryPort, OldRepository(queries))
    other = InMemoryDriver()
    with pytest.warns(DeprecationWarning, match="driver argument of CompletionWatcher"):
        watcher = CompletionWatcher(other, queries=old)
    assert isinstance(watcher.listener, DriverListener)
    assert watcher.listener.driver is other
