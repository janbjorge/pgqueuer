"""The core reads the channel from the repository, with a qbe fallback for old repositories."""

from __future__ import annotations

import dataclasses
import warnings
from typing import cast

import pytest

from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.applications import PgQueuer
from pgqueuer.core.completion import CompletionWatcher
from pgqueuer.core.listeners import channel_of
from pgqueuer.core.qm import QueueManager
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import Channel
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.driver import NotifyCallback
from pgqueuer.ports.repository import NotificationChannel
from pgqueuer.queries import Queries


@dataclasses.dataclass
class OtherChannelQueries(InMemoryQueries):
    calls: list[tuple[str, str]] = dataclasses.field(default_factory=list)

    @property
    def channel(self) -> Channel:
        return Channel("other_ch")

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        self.calls.append(("add", channel))
        await super().add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        self.calls.append(("remove", channel))
        await super().remove_listener(channel, callback)


class OldRepository:
    """A custom repository from before NotificationChannel."""

    def __init__(self, inner: InMemoryQueries) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> object:
        if name == "channel":
            raise AttributeError(name)
        return getattr(self._inner, name)


def test_queries_name_their_channel() -> None:
    settings = DBSettings(prefix="acme_")
    in_memory = InMemoryQueries(InMemoryDriver(), settings=settings)
    postgres = Queries(InMemoryDriver(), settings)
    for repository in (in_memory, postgres):
        assert repository.channel == "acme_ch_pgqueuer"
        assert isinstance(repository, NotificationChannel)


def test_channel_of_reads_the_repository(queries: InMemoryQueries) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert channel_of(queries) == queries.channel


def test_channel_of_falls_back_to_qbe(queries: InMemoryQueries) -> None:
    old = cast(RepositoryPort, OldRepository(queries))
    with pytest.warns(DeprecationWarning, match="OldRepository has no channel"):
        assert channel_of(old) == queries.qbe.settings.channel


async def test_core_reads_the_port_not_qbe(driver: InMemoryDriver) -> None:
    q = OtherChannelQueries(driver=driver)
    assert QueueManager(q).channel == "other_ch"
    pgq = PgQueuer(driver, queries=q)
    assert pgq.channel == "other_ch"
    assert pgq.qm.channel == "other_ch"
    async with CompletionWatcher(driver, queries=q, refresh_interval=None):
        assert q.calls == [("add", "other_ch")]
    assert q.calls == [("add", "other_ch"), ("remove", "other_ch")]


def test_explicit_channel_wins(queries: InMemoryQueries) -> None:
    assert QueueManager(queries, Channel("x")).channel == "x"


def test_pgqueuer_warns_once_for_an_old_repository(queries: InMemoryQueries) -> None:
    old = cast(RepositoryPort, OldRepository(queries))
    with pytest.warns(DeprecationWarning, match="has no channel") as record:
        PgQueuer(queries.driver, queries=old)
    assert len([w for w in record if "has no channel" in str(w.message)]) == 1
