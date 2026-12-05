from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import suppress
from dataclasses import dataclass, field

import asyncpg
import pytest
from psycopg import sql

from pgqueuer.adapters.drivers.asyncpg import AsyncpgDriver, AsyncpgPoolDriver, _released
from pgqueuer.adapters.drivers.psycopg import PsycopgDriver
from pgqueuer.ports.driver import ListenerRemover


@dataclass
class FakeAsyncpgConnection:
    """Keeps listeners like asyncpg does: removed by equality."""

    listeners: list[Callable[..., None]] = field(default_factory=list)

    async def add_listener(self, channel: str, callback: Callable[..., None]) -> None:
        self.listeners.append(callback)

    async def remove_listener(self, channel: str, callback: Callable[..., None]) -> None:
        self.listeners.remove(callback)

    def notify(self, payload: str) -> None:
        for listener in list(self.listeners):
            listener(self, 1, "ch", payload)

    async def reset(self) -> None:
        self.listeners.clear()

    def is_closed(self) -> bool:
        return False


@dataclass
class FakePool:
    connection: FakeAsyncpgConnection
    released: int = 0

    def get_max_size(self) -> int:
        return 10

    async def acquire(self) -> FakeAsyncpgConnection:
        return self.connection

    async def release(self, connection: FakeAsyncpgConnection) -> None:
        self.released += 1


@pytest.mark.parametrize("pool", (False, True))
async def test_asyncpg_remove_listener_keeps_other_callbacks(pool: bool) -> None:
    """remove_listener unhooks only the given callback (#886)."""
    connection = FakeAsyncpgConnection()
    driver = (
        AsyncpgPoolDriver(FakePool(connection))  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        if pool
        else AsyncpgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    )
    removed: list[str | bytes | bytearray] = []
    kept: list[str | bytes | bytearray] = []
    await driver.add_listener("ch", removed.append)
    await driver.add_listener("ch", kept.append)

    connection.notify("a")
    await driver.remove_listener("ch", removed.append)
    connection.notify("b")

    assert isinstance(driver, ListenerRemover)
    assert removed == ["a"]
    assert kept == ["a", "b"]


async def test_asyncpg_pool_releases_listener_with_last_callback(dsn: str) -> None:
    """Removing the last callback returns the listener connection to the pool."""
    async with asyncpg.create_pool(dsn=dsn, min_size=2, max_size=2) as pool:
        driver = AsyncpgPoolDriver(pool)
        await driver.add_listener("ch", print)
        await driver.remove_listener("ch", print)
        idle = pool.get_idle_size()
        async with driver:
            pass
        assert idle == 2


@pytest.mark.parametrize("remove_first", [True, False])
async def test_asyncpg_pool_listens_again_after_a_lost_connection(
    dsn: str, remove_first: bool
) -> None:
    """A lost listener connection breaks neither remove_listener nor the next add_listener."""
    async with asyncpg.create_pool(dsn=dsn, min_size=2, max_size=2) as pool:
        driver = AsyncpgPoolDriver(pool)
        await driver.add_listener("ch", print)
        lost = driver.listener.connection
        assert lost is not None
        await pool.execute("SELECT pg_terminate_backend($1)", lost.get_server_pid())
        async with asyncio.timeout(5):
            while not _released(lost):
                await asyncio.sleep(0.01)

        if remove_first:
            await driver.remove_listener("ch", print)

        heard = asyncio.Event()

        def hear(payload: str | bytes | bytearray) -> None:
            heard.set()

        await driver.add_listener("ch", hear)
        await pool.execute("NOTIFY ch")
        async with asyncio.timeout(5):
            await heard.wait()

        await driver.remove_listener("ch", print)
        await driver.remove_listener("ch", hear)
        assert driver.listener.connection is None


@dataclass
class Notify:
    channel: str
    payload: str


@dataclass
class FakePsycopgConnection:
    autocommit: bool = True
    executed: list[str] = field(default_factory=list)
    notes: asyncio.Queue[Notify] = field(default_factory=asyncio.Queue)

    async def execute(self, query: str | sql.Composable) -> None:
        self.executed.append(query.as_string() if isinstance(query, sql.Composable) else query)

    async def notifies(self, *, timeout: float, stop_after: int) -> AsyncGenerator[Notify, None]:
        with suppress(TimeoutError):
            yield await asyncio.wait_for(self.notes.get(), timeout)


@dataclass
class GatedPsycopgConnection(FakePsycopgConnection):
    """Blocks in notifies() until *gate* is set so tests control watcher progress."""

    started: asyncio.Event = field(default_factory=asyncio.Event)
    gate: asyncio.Event = field(default_factory=asyncio.Event)
    error: BaseException | None = None

    async def notifies(self, *, timeout: float, stop_after: int) -> AsyncGenerator[Notify, None]:
        del timeout, stop_after
        self.started.set()
        await self.gate.wait()
        if self.error is not None:
            raise self.error
        empty: tuple[Notify, ...] = ()
        for note in empty:
            yield note


async def test_psycopg_remove_listener_stops_watcher() -> None:
    """remove_listener cancels the watcher and UNLISTENs once nothing listens (#886)."""
    connection = FakePsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    received: list[str | bytes | bytearray] = []
    await driver.add_listener("ch", received.append)

    await connection.notes.put(Notify("ch", "a"))
    await asyncio.sleep(0.05)
    await driver.remove_listener("ch", received.append)
    await connection.notes.put(Notify("ch", "b"))
    await asyncio.sleep(0.05)

    assert isinstance(driver, ListenerRemover)
    assert received == ["a"]
    assert not driver._tasks
    assert connection.executed == ['LISTEN "ch"', 'UNLISTEN "ch"']


async def test_asyncpg_pool_keeps_listener_until_last_exit() -> None:
    """A nested exit leaves the shared listener connection in place (#895)."""
    connection = FakeAsyncpgConnection()
    pool = FakePool(connection)
    driver = AsyncpgPoolDriver(pool)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    received: list[str | bytes | bytearray] = []

    async with driver:
        await driver.add_listener("ch", received.append)
        async with driver:
            pass
        connection.notify("a")
        assert pool.released == 0

    assert received == ["a"]
    assert pool.released == 1


async def test_psycopg_delivers_each_notify_to_its_channel() -> None:
    """Every NOTIFY reaches the callbacks of its own channel, and only those (#894)."""
    connection = FakePsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    on_a: list[str | bytes | bytearray] = []
    on_b: list[str | bytes | bytearray] = []
    await driver.add_listener("a", on_a.append)
    await driver.add_listener("b", on_b.append)

    for note in (Notify("a", "1"), Notify("b", "2"), Notify("a", "3"), Notify("b", "4")):
        await connection.notes.put(note)
    await asyncio.sleep(0.1)

    assert on_a == ["1", "3"]
    assert on_b == ["2", "4"]


async def test_psycopg_remove_listener_keeps_other_channels() -> None:
    """Removing one channel's listener leaves other channels receiving."""
    connection = FakePsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    on_b: list[str | bytes | bytearray] = []
    await driver.add_listener("a", print)
    await driver.add_listener("b", on_b.append)

    await driver.remove_listener("a", print)
    await connection.notes.put(Notify("b", "1"))
    await asyncio.sleep(0.05)

    assert on_b == ["1"]
    assert connection.executed == ['LISTEN "a"', 'LISTEN "b"', 'UNLISTEN "a"']


async def test_psycopg_keeps_listening_until_last_exit() -> None:
    """A nested exit does not stop the shared watcher (#895)."""
    connection = FakePsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    received: list[str | bytes | bytearray] = []

    async with driver:
        await driver.add_listener("ch", received.append)
        async with driver:
            pass
        await connection.notes.put(Notify("ch", "a"))
        await asyncio.sleep(0.05)

    assert received == ["a"]


async def test_psycopg_driver_can_be_entered_again() -> None:
    """After the last exit, entering again starts listening afresh (#895)."""
    connection = FakePsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    first: list[str | bytes | bytearray] = []
    second: list[str | bytes | bytearray] = []

    async with driver:
        await driver.add_listener("ch", first.append)
    async with driver:
        await driver.add_listener("ch", second.append)
        await connection.notes.put(Notify("ch", "a"))
        await asyncio.sleep(0.05)

    assert first == []
    assert second == ["a"]


async def test_psycopg_last_exit_waits_for_watcher() -> None:
    """The last exit waits until the notify watcher finishes."""
    connection = GatedPsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    async with driver:
        await driver.add_listener("ch", lambda _: None)
        await connection.started.wait()
        watcher = driver._watcher
        assert watcher is not None
        assert not watcher.done()
        connection.gate.set()

    assert watcher.done()
    assert not driver._tasks


async def test_psycopg_aexit_swallows_notifies_error() -> None:
    """A failed notifies() watcher does not raise from the last exit."""
    connection = GatedPsycopgConnection(error=RuntimeError("notifies failed"))
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    async with driver:
        await driver.add_listener("ch", lambda _: None)
        await connection.started.wait()
        watcher = driver._watcher
        connection.gate.set()

    assert watcher is not None
    assert watcher.done()
    assert isinstance(watcher.exception(), RuntimeError)
    assert not driver._tasks


async def test_psycopg_two_channels_share_one_watcher() -> None:
    """One connection has one notifies() reader; extra LISTENs reuse it."""
    connection = FakePsycopgConnection()
    driver = PsycopgDriver(connection)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
    ignored: list[str | bytes | bytearray] = []
    await driver.add_listener("a", ignored.append)
    watcher = driver._watcher
    await driver.add_listener("b", ignored.append)

    assert watcher is not None
    assert driver._watcher is watcher
    assert driver._tasks == {watcher}

    await driver.remove_listener("a", ignored.append)
    await driver.remove_listener("b", ignored.append)
    assert not driver._tasks
