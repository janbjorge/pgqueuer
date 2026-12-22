"""Unit tests for QueueListener and HealthMonitor."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import timedelta

import pytest

from pgqueuer.core import tm
from pgqueuer.core.listeners import QueueListener
from pgqueuer.domain import errors, models, types
from pgqueuer.ports.driver import NotifyCallback


@dataclass
class FakeNotificationBus:
    """Fake NotificationPort and NotificationListener for QueueListener tests."""

    channel: types.Channel = types.Channel("test_channel")
    echo_health_checks: bool = True
    calls: list[tuple[str, str]] = field(default_factory=list)
    callbacks: dict[str, list[NotifyCallback]] = field(default_factory=dict)
    health_check_ids: list[types.HealthCheckId] = field(default_factory=list)

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        self.calls.append(("add", channel))
        self.callbacks.setdefault(channel, []).append(callback)

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        self.calls.append(("remove", channel))
        if channel in self.callbacks and callback in self.callbacks[channel]:
            self.callbacks[channel].remove(callback)

    async def notify_job_cancellation(self, ids: list[types.JobId]) -> None:
        event = models.CancellationEvent(
            channel=self.channel,
            sent_at=models.utc_now(),
            type="cancellation_event",
            ids=ids,
        )
        self.deliver(event.model_dump_json())

    async def notify_health_check(self, health_check_event_id: types.HealthCheckId) -> None:
        self.health_check_ids.append(health_check_event_id)
        if self.echo_health_checks:
            event = models.HealthCheckEvent(
                channel=self.channel,
                sent_at=models.utc_now(),
                type="health_check_event",
                id=health_check_event_id,
            )
            self.deliver(event.model_dump_json())

    def deliver(self, payload: str, channel: str | None = None) -> None:
        target = self.channel if channel is None else channel
        for callback in list(self.callbacks.get(target, [])):
            callback(payload)

    def deliver_table_changed(self) -> models.TableChangedEvent:
        event = models.TableChangedEvent(
            channel=self.channel,
            sent_at=models.utc_now(),
            type="table_changed_event",
            operation="insert",
            table="pgqueuer",
        )
        self.deliver(event.model_dump_json())
        return event


def make_listener(
    bus: FakeNotificationBus,
    *,
    canceled: list[list[types.JobId]] | None = None,
    health_check_interval: timedelta = timedelta(milliseconds=50),
    health_check_max_misses: int = 3,
) -> QueueListener:
    sink = canceled if canceled is not None else []
    return QueueListener(
        notifier=bus,
        channel=bus.channel,
        on_cancellation=sink.append,
        health_check_interval=health_check_interval,
        health_check_max_misses=health_check_max_misses,
    )


async def test_listen_none_makes_no_calls_and_clears_state() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)
    ql.listening.set()
    ql.events.put_nowait(
        models.TableChangedEvent(
            channel=bus.channel,
            sent_at=models.utc_now(),
            type="table_changed_event",
            operation="insert",
            table="pgqueuer",
        )
    )

    async with ql.listen(None):
        assert not ql.listening.is_set()
        assert ql.events.empty()
        assert bus.calls == []

    assert bus.calls == []


async def test_listen_attaches_routes_events_and_cleans_up_on_exit() -> None:
    bus = FakeNotificationBus()
    canceled: list[list[types.JobId]] = []
    ql = make_listener(bus, canceled=canceled)

    async with ql.listen(bus):
        assert ql.listening.is_set()
        assert bus.calls == [("add", bus.channel)]

        table_evt = bus.deliver_table_changed()
        assert ql.events.get_nowait() == table_evt

        await bus.notify_job_cancellation([types.JobId(1), types.JobId(2)])
        assert canceled == [[types.JobId(1), types.JobId(2)]]

        hc_reply = await ql.check_health(wait_timeout=timedelta(seconds=1))
        assert hc_reply.id == bus.health_check_ids[0]
        assert ql.pending_health_check == {}

    assert not ql.listening.is_set()
    assert bus.calls == [("add", bus.channel), ("remove", bus.channel)]
    assert bus.callbacks[bus.channel] == []


async def test_listen_cleans_up_on_exception() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async def fail_inside() -> None:
        async with ql.listen(bus):
            assert bus.calls == [("add", bus.channel)]
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await fail_inside()

    assert not ql.listening.is_set()
    assert bus.calls == [("add", bus.channel), ("remove", bus.channel)]
    assert bus.callbacks[bus.channel] == []


async def test_health_monitor_disabled_is_inert() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(bus)
    shutdown = asyncio.Event()

    async with ql.health_monitor(enabled=False, fail_on_error=True, shutdown=shutdown) as monitor:
        assert monitor.task is None
        assert monitor.wake_task is None
        await monitor.raise_if_failed()
        assert not shutdown.is_set()
        assert bus.health_check_ids == []


async def test_health_monitor_required_wakes_and_raises() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(
        bus,
        health_check_interval=timedelta(milliseconds=10),
        health_check_max_misses=2,
    )
    shutdown = asyncio.Event()

    async with (
        ql.listen(bus),
        ql.health_monitor(enabled=True, fail_on_error=True, shutdown=shutdown) as monitor,
    ):
        assert monitor.task is not None
        assert monitor.wake_task is monitor.task
        await asyncio.wait({monitor.wake_task}, timeout=2)
        with pytest.raises(errors.FailingListenerError):
            await monitor.raise_if_failed()
        assert shutdown.is_set()


async def test_wait_wakes_on_table_changed_event() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async with ql.listen(bus):
        waiter = asyncio.create_task(ql.wait(timedelta(seconds=10), wake_on=set()))
        await asyncio.sleep(0.01)
        assert not waiter.done()

        bus.deliver_table_changed()
        await asyncio.wait_for(waiter, timeout=1)


async def test_wait_drains_prequeued_event_and_blocks_next_wait() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async with ql.listen(bus):
        bus.deliver_table_changed()
        await asyncio.wait_for(ql.wait(timedelta(seconds=10), wake_on=set()), timeout=1)
        assert ql.events.empty()

        second_wait = asyncio.create_task(ql.wait(timedelta(seconds=10), wake_on=set()))
        await asyncio.sleep(0.02)
        assert not second_wait.done()
        bus.deliver_table_changed()
        await asyncio.wait_for(second_wait, timeout=1)


async def test_wait_wakes_on_wake_on_task() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)
    trigger = asyncio.Event()
    wake_task = asyncio.create_task(trigger.wait())

    waiter = asyncio.create_task(ql.wait(timedelta(seconds=10), wake_on={wake_task}))
    await asyncio.sleep(0.01)
    assert not waiter.done()

    trigger.set()
    await asyncio.wait_for(waiter, timeout=1)
    await wake_task


async def test_wait_returns_on_timeout() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)
    await asyncio.wait_for(ql.wait(timedelta(milliseconds=20), wake_on=set()), timeout=1)


async def test_drain_events_clears_backlog() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async with ql.listen(bus):
        for _ in range(3):
            bus.deliver_table_changed()

        assert ql.events.qsize() == 3
        ql.drain_events()
        assert ql.events.empty()


async def test_health_check_waits_after_a_probe_that_fails_at_once() -> None:
    """A short blip does not spend all allowed misses in one go."""
    probes: list[types.HealthCheckId] = []
    bus = FakeNotificationBus()

    async def refuse(health_check_event_id: types.HealthCheckId) -> None:
        probes.append(health_check_event_id)
        raise ConnectionError("blip")

    bus.notify_health_check = refuse
    ql = make_listener(bus, health_check_interval=timedelta(seconds=10))
    ql.listening.set()
    async with tm.cancel_on_exit(
        asyncio.create_task(ql.run_periodic_health_check(asyncio.Event()))
    ) as checks:
        await asyncio.sleep(0.05)
        assert not checks.done()
        assert len(probes) == 1
