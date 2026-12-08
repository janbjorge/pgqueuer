from __future__ import annotations

import asyncio
import uuid
from datetime import UTC, datetime

from pgqueuer import db
from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.completion import CompletionWatcher
from pgqueuer.core.listeners import QueueListener
from pgqueuer.domain.types import Channel, HealthCheckId
from pgqueuer.models import (
    HealthCheckEvent,
    Job,
)
from pgqueuer.qm import QueueManager
from pgqueuer.queries import Queries
from pgqueuer.types import QueueExecutionMode


async def test_health_check_callback_ignores_done_future() -> None:
    """Router callback must not crash when the future is already resolved."""
    driver = InMemoryDriver()
    queries = InMemoryQueries(driver)
    channel = Channel("ch")
    ql = QueueListener(
        notifier=queries,
        listener=queries,
        channel=channel,
        on_cancellation=lambda _: None,
    )

    event = HealthCheckEvent(
        channel=channel,
        sent_at=datetime.now(tz=UTC),
        type="health_check_event",
        id=HealthCheckId(uuid.uuid4()),
    )

    # Pre-resolve the future before the callback fires.
    fut: asyncio.Future[HealthCheckEvent] = asyncio.Future()
    fut.set_result(event)
    ql.pending_health_check[event.id] = fut

    # Must not raise InvalidStateError.
    async with ql.listen(enabled=True):
        await driver.notify(channel, event.model_dump_json())


async def test_completion_waiter_ignores_cancelled_future(apgdriver: db.Driver) -> None:
    """_refresh_waiters must not crash when a waiter future is already cancelled."""
    qm = QueueManager(Queries(apgdriver))

    @qm.entrypoint("task")
    async def task(job: Job) -> None: ...

    jids = await qm.queries.enqueue(["task"], [None], [0])
    await qm.run(mode=QueueExecutionMode.drain)

    async with CompletionWatcher(queries=Queries(apgdriver)) as watcher:
        waiter = watcher.wait_for(jids[0])
        # Cancel the waiter before refresh resolves it.
        waiter.cancel()
        # Force a refresh — must not raise InvalidStateError.
        await watcher._refresh_waiters()
