"""Unit tests for QueueListener and HealthMonitor."""

from __future__ import annotations

import asyncio
import logging
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import timedelta

import pytest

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
    on_health_check_notify: Callable[[types.HealthCheckId], None] | None = None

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
        if self.on_health_check_notify is not None:
            self.on_health_check_notify(health_check_event_id)
            return
        if self.echo_health_checks:
            self.deliver_health_check(health_check_event_id)

    def deliver(self, payload: str, channel: str | None = None) -> None:
        target = self.channel if channel is None else channel
        for callback in list(self.callbacks.get(target, [])):
            callback(payload)

    def health_check_event(self, hc_id: types.HealthCheckId) -> models.HealthCheckEvent:
        return models.HealthCheckEvent(
            channel=self.channel,
            sent_at=models.utc_now(),
            type="health_check_event",
            id=hc_id,
        )

    def deliver_health_check(self, hc_id: types.HealthCheckId) -> models.HealthCheckEvent:
        event = self.health_check_event(hc_id)
        self.deliver(event.model_dump_json())
        return event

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
        listener=bus,
        channel=bus.channel,
        on_cancellation=sink.append,
        health_check_interval=health_check_interval,
        health_check_max_misses=health_check_max_misses,
    )


async def test_listen_disabled_makes_no_calls_and_clears_listening() -> None:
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

    async with ql.listen(enabled=False):
        assert not ql.listening.is_set()
        assert ql.events.empty()
        assert bus.calls == []

    assert bus.calls == []


async def test_listen_attaches_routes_events_and_removes_on_exit() -> None:
    bus = FakeNotificationBus()
    canceled: list[list[types.JobId]] = []
    ql = make_listener(bus, canceled=canceled)

    async with ql.listen(enabled=True):
        assert ql.listening.is_set()
        assert bus.calls == [("add", bus.channel)]

        table_evt = bus.deliver_table_changed()
        assert ql.events.get_nowait() == table_evt

        await bus.notify_job_cancellation([types.JobId(1), types.JobId(2)])
        assert canceled == [[types.JobId(1), types.JobId(2)]]

        hc_reply = await ql.check_health(wait_timeout=timedelta(seconds=1))
        assert hc_reply.type == "health_check_event"

    assert not ql.listening.is_set()
    assert bus.calls == [("add", bus.channel), ("remove", bus.channel)]
    assert bus.callbacks[bus.channel] == []


async def test_listen_removes_listener_on_exception() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async def fail_inside() -> None:
        async with ql.listen(enabled=True):
            assert bus.calls == [("add", bus.channel)]
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        await fail_inside()

    assert not ql.listening.is_set()
    assert bus.calls == [("add", bus.channel), ("remove", bus.channel)]
    assert bus.callbacks[bus.channel] == []


async def test_check_health_happy_path() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async with ql.listen(enabled=True):
        reply = await ql.check_health(wait_timeout=timedelta(seconds=1))
        assert reply.id == bus.health_check_ids[0]
        assert ql.pending_health_check == {}


async def test_check_health_timeout_raises_and_cleans_up() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(bus)

    with pytest.raises(errors.FailingListenerError):
        await ql.check_health(wait_timeout=timedelta(milliseconds=20))

    assert ql.pending_health_check == {}


async def test_check_health_cancellation_racing_with_reply() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(bus)

    def reply_and_cancel(hc_id: types.HealthCheckId) -> None:
        future = ql.pending_health_check[hc_id]
        task = asyncio.current_task()
        assert task is not None

        def trigger() -> None:
            future.set_result(bus.health_check_event(hc_id))
            task.cancel()

        asyncio.get_running_loop().call_soon(trigger)

    bus.on_health_check_notify = reply_and_cancel

    with pytest.raises(asyncio.CancelledError):
        await ql.check_health(wait_timeout=timedelta(seconds=1))

    assert ql.pending_health_check == {}


async def test_check_health_ignores_duplicate_and_late_replies() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(bus)

    def send_twice(hc_id: types.HealthCheckId) -> None:
        payload = bus.health_check_event(hc_id).model_dump_json()
        bus.deliver(payload)
        bus.deliver(payload)

    bus.on_health_check_notify = send_twice

    async with ql.listen(enabled=True):
        reply = await ql.check_health(wait_timeout=timedelta(seconds=1))
        assert reply.id == bus.health_check_ids[0]

        bus.deliver_health_check(types.HealthCheckId(uuid.uuid4()))
        assert ql.pending_health_check == {}


async def test_health_monitor_disabled_yields_inert_monitor() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(bus)
    shutdown = asyncio.Event()

    async with ql.health_monitor(enabled=False, fail_on_error=True, shutdown=shutdown) as monitor:
        assert monitor.task is None
        assert monitor.wake_task is None
        await monitor.raise_if_failed()
        assert not shutdown.is_set()
        assert bus.health_check_ids == []


async def test_health_monitor_waits_for_listening_before_first_probe() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus, health_check_interval=timedelta(milliseconds=20))
    shutdown = asyncio.Event()

    async with ql.health_monitor(enabled=True, fail_on_error=False, shutdown=shutdown):
        await asyncio.sleep(0.05)
        assert bus.health_check_ids == []

        async with ql.listen(enabled=True):
            async with asyncio.timeout(1):
                while not bus.health_check_ids:
                    await asyncio.sleep(0.01)

    assert len(bus.health_check_ids) >= 1


async def test_health_monitor_retries_transient_misses() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(
        bus,
        health_check_interval=timedelta(milliseconds=20),
        health_check_max_misses=3,
    )
    shutdown = asyncio.Event()
    attempts = 0

    def fail_twice_then_succeed(hc_id: types.HealthCheckId) -> None:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return
        bus.deliver_health_check(hc_id)

    bus.on_health_check_notify = fail_twice_then_succeed

    async with (
        ql.listen(enabled=True),
        ql.health_monitor(enabled=True, fail_on_error=True, shutdown=shutdown) as monitor,
    ):
        async with asyncio.timeout(2):
            while attempts < 4:
                await asyncio.sleep(0.01)
        assert monitor.task is not None
        assert not monitor.task.done()
        await monitor.raise_if_failed()
        assert not shutdown.is_set()


async def test_health_monitor_optional_logs_once_and_does_not_fail(
    caplog: pytest.LogCaptureFixture,
) -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(
        bus,
        health_check_interval=timedelta(milliseconds=10),
        health_check_max_misses=2,
    )
    shutdown = asyncio.Event()

    with caplog.at_level(logging.ERROR, logger="pgqueuer"):
        async with (
            ql.listen(enabled=True),
            ql.health_monitor(enabled=True, fail_on_error=False, shutdown=shutdown) as monitor,
        ):
            assert monitor.task is not None
            assert monitor.wake_task is None
            done, _ = await asyncio.wait({monitor.task}, timeout=2)
            assert monitor.task in done
            await monitor.raise_if_failed()
            assert not shutdown.is_set()

    error_records = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(error_records) == 1
    assert "listener health check failed" in error_records[0].getMessage().lower()


async def test_health_monitor_required_wakes_and_raises() -> None:
    bus = FakeNotificationBus(echo_health_checks=False)
    ql = make_listener(
        bus,
        health_check_interval=timedelta(milliseconds=10),
        health_check_max_misses=2,
    )
    shutdown = asyncio.Event()

    async with (
        ql.listen(enabled=True),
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

    async with ql.listen(enabled=True):
        waiter = asyncio.create_task(ql.wait(timedelta(seconds=10), wake_on=set()))
        await asyncio.sleep(0.01)
        assert not waiter.done()

        bus.deliver_table_changed()
        await asyncio.wait_for(waiter, timeout=1)


async def test_wait_drains_prequeued_event_and_blocks_next_wait() -> None:
    bus = FakeNotificationBus()
    ql = make_listener(bus)

    async with ql.listen(enabled=True):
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

    async with ql.listen(enabled=True):
        for _ in range(3):
            bus.deliver_table_changed()

        assert ql.events.qsize() == 3
        ql.drain_events()
        assert ql.events.empty()
