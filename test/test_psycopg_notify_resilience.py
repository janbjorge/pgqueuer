from __future__ import annotations

import asyncio
import time

import psycopg

from pgqueuer.adapters.drivers.psycopg import PsycopgDriver


async def test_notify_watcher_survives_callback_exception(dsn: str) -> None:
    """If a listener callback raises, the watcher must keep running."""
    received: list[str] = []
    call_count = 0

    def callback(payload: str | bytes | bytearray) -> None:
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise RuntimeError("deliberate test error")
        received.append(str(payload))

    channel = "test_resilience"

    async with (
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as listener_conn,
        PsycopgDriver(listener_conn) as driver,
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as sender_conn,
    ):
        await driver.add_listener(channel, callback)
        # Small delay to let the watcher task start.
        await asyncio.sleep(0.1)

        # First notification — callback will raise.
        await sender_conn.execute(f"NOTIFY {channel}, 'msg1'")
        await asyncio.sleep(0.5)

        # Second notification — callback should succeed if watcher survived.
        await sender_conn.execute(f"NOTIFY {channel}, 'msg2'")
        await asyncio.sleep(0.5)

    assert call_count == 2, f"Expected 2 calls, got {call_count}"
    assert received == ["msg2"], f"Expected ['msg2'], got {received}"


async def test_listener_does_not_hold_the_connection(dsn: str) -> None:
    """A query waits at most one watcher slice, and notifications still arrive (#1121)."""
    channel = "test_lock"
    received: asyncio.Queue[str] = asyncio.Queue()

    async with (
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as listener_conn,
        PsycopgDriver(listener_conn) as driver,
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as sender_conn,
    ):
        await driver.add_listener(channel, lambda payload: received.put_nowait(str(payload)))
        await asyncio.sleep(0.1)

        start = time.monotonic()
        await driver.fetch("SELECT 1")
        assert time.monotonic() - start < 0.2

        query = asyncio.create_task(driver.fetch("SELECT pg_sleep(0.3)"))
        await asyncio.sleep(0.1)
        await sender_conn.execute(f"NOTIFY {channel}, 'busy'")
        await query
        assert await asyncio.wait_for(received.get(), 1) == "busy"


async def test_concurrent_add_listener_keeps_both_callbacks(dsn: str) -> None:
    """Two add_listener calls for one new channel at the same time both keep listening."""
    channel = "test_concurrent_add"
    first: list[str] = []
    second: list[str] = []

    async with (
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as listener_conn,
        PsycopgDriver(listener_conn) as driver,
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as sender_conn,
    ):
        await asyncio.gather(
            driver.add_listener(channel, lambda payload: first.append(str(payload))),
            driver.add_listener(channel, lambda payload: second.append(str(payload))),
        )
        await sender_conn.execute(f"NOTIFY {channel}, 'hello'")
        await asyncio.sleep(0.3)

    assert first == ["hello"]
    assert second == ["hello"]


async def test_add_listener_while_the_last_callback_is_removed(dsn: str) -> None:
    """A callback added while the channel's last callback is removed still hears the channel."""
    channel = "test_add_during_remove"
    received: list[str] = []

    def old(payload: str | bytes | bytearray) -> None:
        pass

    async with (
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as listener_conn,
        PsycopgDriver(listener_conn) as driver,
        await psycopg.AsyncConnection.connect(conninfo=dsn, autocommit=True) as sender_conn,
    ):
        await driver.add_listener(channel, old)
        await asyncio.gather(
            driver.remove_listener(channel, old),
            driver.add_listener(channel, lambda payload: received.append(str(payload))),
        )
        await sender_conn.execute(f"NOTIFY {channel}, 'hello'")
        await asyncio.sleep(0.3)

    assert received == ["hello"]
