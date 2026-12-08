import asyncio
import uuid
from datetime import UTC, datetime, timedelta

from pgqueuer import db
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.listeners import (
    QueueListener,
    initialize_notice_event_listener,
)
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import Channel, QueueEntrypoint, QueueManagerId
from pgqueuer.models import (
    AnyEvent,
    TableChangedEvent,
)
from pgqueuer.queries import EntrypointExecutionParameter, Queries


async def test_handle_table_changed_event() -> None:
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver)
    channel = Channel("channel_1")
    ql = QueueListener(
        notifier=queries,
        listener=queries,
        channel=channel,
        on_cancellation=lambda _: None,
    )

    event = TableChangedEvent(
        channel=channel,
        sent_at=datetime.now(tz=UTC),
        type="table_changed_event",
        operation="insert",
        table="jobs_table",
    )
    async with ql.listen(enabled=True):
        await driver.notify(channel, event.model_dump_json())

        assert ql.events.qsize() == 1
        assert isinstance(ql.events.get_nowait(), TableChangedEvent)


async def test_emit_stable_changed_update(apgdriver: db.Driver) -> None:
    evnets = list[AnyEvent]()
    await initialize_notice_event_listener(
        apgdriver,
        Channel(DBSettings().channel),
        evnets.append,
    )

    await Queries(apgdriver).enqueue(
        "test_emit_stable_changed_update",
        None,
    )

    async with asyncio.timeout(1):
        while len(evnets) < 1:
            await asyncio.sleep(0)

    (event,) = evnets

    assert event.root.type == "table_changed_event"
    assert event.root.table == DBSettings().queue_table
    assert event.root.operation == "insert"
    evnets.clear()

    await Queries(apgdriver).dequeue(
        100,
        {QueueEntrypoint("test_emit_stable_changed_update"): EntrypointExecutionParameter(0)},
        QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=1000,
        heartbeat_timeout=timedelta(seconds=30),
    )
    await asyncio.sleep(0.1)
    assert len(evnets) == 0


async def test_emits_truncate_table_truncate(apgdriver: db.Driver) -> None:
    evnets = list[AnyEvent]()
    await initialize_notice_event_listener(
        apgdriver,
        Channel(DBSettings().channel),
        evnets.append,
    )

    await Queries(apgdriver).enqueue(
        "test_emits_truncate_table_truncate",
        None,
    )
    async with asyncio.timeout(1):
        while len(evnets) < 1:
            await asyncio.sleep(0)

    evnets.clear()

    await Queries(apgdriver).clear_queue()
    async with asyncio.timeout(1):
        while len(evnets) < 1:
            await asyncio.sleep(0)

    (event,) = evnets

    assert event.root.type == "table_changed_event"
    assert event.root.table == DBSettings().queue_table
    assert event.root.operation == "truncate"
    evnets.clear()


async def test_pgqueuer_heartbeat_event_trigger(apgdriver: db.Driver) -> None:
    evnets = list[AnyEvent]()
    await initialize_notice_event_listener(
        apgdriver,
        Channel(DBSettings().channel),
        evnets.append,
    )

    (job_id,) = await Queries(apgdriver).enqueue(
        "test_pgqueuer_heartbeat_event_trigger",
        None,
    )

    async with asyncio.timeout(1):
        while len(evnets) < 1:
            await asyncio.sleep(0)

    (event,) = evnets
    assert event.root.type == "table_changed_event"
    assert event.root.table == DBSettings().queue_table
    evnets.clear()

    await asyncio.gather(
        *[Queries(apgdriver).update_heartbeat([job_id]) for _ in range(10)],
    )
    await asyncio.sleep(0.1)
    assert len(evnets) == 0
