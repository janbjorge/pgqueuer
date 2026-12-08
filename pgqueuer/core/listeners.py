"""PostgreSQL NOTIFY event-routing helpers."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
import warnings
from collections.abc import AsyncGenerator, Callable, MutableMapping
from dataclasses import dataclass, field
from datetime import timedelta
from typing import NamedTuple, assert_never

from pgqueuer.core import logconfig, tm
from pgqueuer.domain import errors, models, types
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.driver import Driver, ListenerRemover, NotifyCallback
from pgqueuer.ports.repository import (
    NotificationChannel,
    NotificationListener,
    NotificationPort,
)


class PGNoticeEventListener(asyncio.Queue[models.TableChangedEvent]):
    """Queue for PostgreSQL NOTIFY events."""


@dataclass
class EventRouter:
    """Dispatch a parsed NOTIFY envelope to the handler for its event type."""

    on_table_changed: Callable[[models.TableChangedEvent], None]
    on_cancellation: Callable[[models.CancellationEvent], None]
    on_health_check: Callable[[models.HealthCheckEvent], None]

    def __call__(self, envelope: models.AnyEvent) -> None:
        event = envelope.root
        if isinstance(event, models.TableChangedEvent):
            self.on_table_changed(event)
        elif isinstance(event, models.CancellationEvent):
            self.on_cancellation(event)
        elif isinstance(event, models.HealthCheckEvent):
            self.on_health_check(event)
        else:
            assert_never(event)


def default_event_router(
    *,
    notice_event_queue: PGNoticeEventListener,
    canceled: MutableMapping[types.JobId, models.Context],
    pending_health_check: MutableMapping[
        types.HealthCheckId, asyncio.Future[models.HealthCheckEvent]
    ],
) -> EventRouter:
    """Return an `EventRouter` wired with handlers for all known event types."""

    def on_table_changed(evt: models.TableChangedEvent) -> None:
        notice_event_queue.put_nowait(evt)

    def on_cancellation(evt: models.CancellationEvent) -> None:
        for jid in evt.ids:
            if ctx := canceled.get(jid):
                ctx.cancellation.cancel()

    def on_health_check(evt: models.HealthCheckEvent) -> None:
        if (fut := pending_health_check.get(evt.id)) and not fut.done():
            fut.set_result(evt)

    return EventRouter(
        on_table_changed=on_table_changed,
        on_cancellation=on_cancellation,
        on_health_check=on_health_check,
    )


async def initialize_notice_event_listener(
    connection: Driver | NotificationListener,
    channel: types.Channel,
    event_handler: Callable[[models.AnyEvent], None],
) -> NotifyCallback:
    """Add a listener on *channel* and funnel parsed events to *event_handler*.

    Returns the callback that this function adds. Use it with ``remove_listener``
    to remove the listener.
    """

    def _process_payload(payload: str | bytes | bytearray) -> None:
        try:
            parsed = models.AnyEvent.model_validate_json(payload)
        except Exception as exc:  # logged; a bad event must not stop the listener
            logconfig.logger.critical(
                "Error parsing notification payload: %s", payload, exc_info=exc
            )
            return

        try:
            event_handler(parsed)
        except Exception as exc:  # logged; a bad event must not stop the listener
            logconfig.logger.critical(
                "Error while handling parsed event: %s", payload, exc_info=exc
            )

    await connection.add_listener(channel, _process_payload)
    return _process_payload


def wait_for_notice_event(
    queue: PGNoticeEventListener,
    timeout: timedelta,
) -> asyncio.Task[models.TableChangedEvent | None]:
    """Wait for a table change event with a timeout, returning None on expiry."""

    async def suppressed_timeout() -> models.TableChangedEvent | None:
        with contextlib.suppress(TimeoutError):
            async with asyncio.timeout(timeout.total_seconds()):
                return await queue.get()
        return None

    return asyncio.create_task(suppressed_timeout())


@dataclass
class DriverListener:
    """Listen through a driver, for a repository without ``NotificationListener``."""

    # shortcut: fallback for old custom repositories; delete it in the next major release.
    driver: Driver

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        await self.driver.add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        if isinstance(self.driver, ListenerRemover):
            await self.driver.remove_listener(channel, callback)


def listener_for(
    repository: RepositoryPort,
    driver: Driver | None = None,
) -> NotificationListener:
    """Return *repository* when it can listen. Otherwise listen through a driver.

    The fallback uses *driver*, or ``repository.driver`` when *driver* is None,
    and emits a ``DeprecationWarning``.
    """
    if isinstance(repository, NotificationListener):
        return repository
    warnings.warn(
        f"{type(repository).__name__} has no add_listener and remove_listener, so PgQueuer "
        "listens through its driver. Add the two methods (see "
        "pgqueuer.ports.repository.NotificationListener). The next major release removes "
        "this fallback.",
        DeprecationWarning,
        stacklevel=3,
    )
    return DriverListener(driver if driver is not None else repository.driver)


def channel_of(repository: RepositoryPort) -> types.Channel:
    """Return the channel that *repository* notifies on."""
    if isinstance(repository, NotificationChannel):
        return repository.channel
    return types.Channel(repository.qbe.settings.channel)


class ListenerPolicy(NamedTuple):
    """Flags derived from a resolved ``ListenerMode``."""

    use_listener: bool
    fail_on_error: bool


def listener_policy(mode: types.ListenerMode) -> ListenerPolicy:
    """Return listener behavior flags for *mode*."""
    if mode is types.ListenerMode.disabled:
        return ListenerPolicy(use_listener=False, fail_on_error=False)
    if mode is types.ListenerMode.optional:
        return ListenerPolicy(use_listener=True, fail_on_error=False)
    if mode is types.ListenerMode.required:
        return ListenerPolicy(use_listener=True, fail_on_error=True)
    assert_never(mode)


def resolve_listener_mode(
    listener_mode: types.ListenerMode | None,
    shutdown_on_listener_failure: bool | None,
) -> types.ListenerMode:
    """Resolve listener mode, warning when deprecated shutdown_on_listener_failure is used."""
    if listener_mode is not None and shutdown_on_listener_failure is not None:
        raise ValueError("Pass listener_mode or shutdown_on_listener_failure, not both.")
    if shutdown_on_listener_failure is not None:
        replacement = (
            types.ListenerMode.required
            if shutdown_on_listener_failure
            else types.ListenerMode.optional
        )
        warnings.warn(
            "shutdown_on_listener_failure is deprecated; pass "
            f"listener_mode=ListenerMode.{replacement.name} instead. "
            "The next major release removes it.",
            DeprecationWarning,
            stacklevel=3,
        )
        return replacement
    return listener_mode if listener_mode is not None else types.ListenerMode.optional


@dataclass
class DeferredRepositoryListener:
    """Call ``listener_for(repository)`` in ``add_listener`` so warnings occur on listen."""

    repository: RepositoryPort
    resolved: NotificationListener | None = field(init=False, default=None)

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        self.resolved = listener_for(self.repository)
        await self.resolved.add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        if self.resolved is not None:
            await self.resolved.remove_listener(channel, callback)


@dataclass
class HealthMonitor:
    """Track a periodic listener health-check task."""

    task: asyncio.Task[None] | None
    fail_on_error: bool
    shutdown: asyncio.Event

    @property
    def wake_task(self) -> asyncio.Task[None] | None:
        """Return the task that stops a poll wait on failure, or None."""
        return self.task if self.fail_on_error and self.task is not None else None

    async def raise_if_failed(self) -> None:
        """Set shutdown and raise the health-check error when failure stops the worker."""
        if (
            self.fail_on_error
            and self.task is not None
            and self.task.done()
            and not self.task.cancelled()
            and self.task.exception() is not None
        ):
            self.shutdown.set()
            await self.task


@dataclass
class QueueListener:
    """Manage LISTEN/NOTIFY registration, event routing, poll waits, and health checks."""

    notifier: NotificationPort
    listener: NotificationListener
    channel: types.Channel
    on_cancellation: Callable[[list[types.JobId]], None]
    shutdown: asyncio.Event
    health_check_interval: timedelta = timedelta(seconds=10)
    health_check_max_misses: int = 3

    listening: asyncio.Event = field(init=False, default_factory=asyncio.Event)
    events: PGNoticeEventListener = field(init=False, default_factory=PGNoticeEventListener)
    pending_health_check: dict[types.HealthCheckId, asyncio.Future[models.HealthCheckEvent]] = (
        field(init=False, default_factory=dict)
    )

    @contextlib.asynccontextmanager
    async def listen(self, *, enabled: bool = True) -> AsyncGenerator[None, None]:
        """Register the NOTIFY listener when *enabled* is True and remove it on exit."""
        self.listening.clear()
        self.drain_events()
        if not enabled:
            yield
            return

        def on_cancellation(evt: models.CancellationEvent) -> None:
            self.on_cancellation(evt.ids)

        def on_health_check(evt: models.HealthCheckEvent) -> None:
            if (fut := self.pending_health_check.get(evt.id)) and not fut.done():
                fut.set_result(evt)

        router = EventRouter(
            on_table_changed=self.events.put_nowait,
            on_cancellation=on_cancellation,
            on_health_check=on_health_check,
        )

        async with contextlib.AsyncExitStack() as stack:
            callback = await initialize_notice_event_listener(
                self.listener,
                self.channel,
                router,
            )
            stack.push_async_callback(self.listener.remove_listener, self.channel, callback)
            self.listening.set()
            yield

    @contextlib.asynccontextmanager
    async def health_monitor(
        self,
        *,
        enabled: bool,
        fail_on_error: bool,
    ) -> AsyncGenerator[HealthMonitor, None]:
        """Run periodic health checks in this context when *enabled* is True."""
        if not enabled:
            yield HealthMonitor(task=None, fail_on_error=False, shutdown=self.shutdown)
            return

        async with tm.cancel_on_exit(asyncio.create_task(self.run_periodic_health_check())) as task:
            yield HealthMonitor(
                task=task,
                fail_on_error=fail_on_error,
                shutdown=self.shutdown,
            )

    async def check_health(
        self,
        wait_timeout: timedelta = timedelta(seconds=10),
    ) -> models.HealthCheckEvent:
        """Send a health-check NOTIFY and wait for its reply.

        Raise ``FailingListenerError`` if no reply arrives before *wait_timeout*.
        """
        health_check_event_id = types.HealthCheckId(uuid.uuid4())
        fut = asyncio.Future[models.HealthCheckEvent]()
        self.pending_health_check[health_check_event_id] = fut
        try:
            await self.notifier.notify_health_check(health_check_event_id)
            done, _ = await asyncio.wait({fut}, timeout=wait_timeout.total_seconds())
            if not done:
                raise errors.FailingListenerError
            return fut.result()
        finally:
            self.pending_health_check.pop(health_check_event_id, None)
            if not fut.done():
                fut.cancel()

    async def run_periodic_health_check(self) -> None:
        """Run health checks on each interval and raise after consecutive misses reach max."""
        await self.listening.wait()
        misses = 0
        while not self.shutdown.is_set():
            try:
                await self.check_health(wait_timeout=self.health_check_interval)
            except Exception:
                misses += 1
                if misses < self.health_check_max_misses:
                    # One late or dropped NOTIFY is not a dead listener; the miss
                    # already waited *interval*, so probe again right away.
                    logconfig.logger.warning(
                        "Listener health probe %d/%d failed; retrying.",
                        misses,
                        self.health_check_max_misses,
                        exc_info=True,
                    )
                    continue
                # Without required mode nothing reads this task's exception.
                logconfig.logger.exception(
                    "Listener health check failed: NOTIFY wake-ups and job cancellations "
                    "no longer reach this worker. Unless listener_mode is required, "
                    "it keeps running and only polls every dequeue timeout: restart it."
                )
                raise
            misses = 0
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(self.health_check_interval.total_seconds()):
                    await self.shutdown.wait()

    def drain_events(self) -> None:
        """Remove all queued table-change events."""
        while not self.events.empty():
            self.events.get_nowait()

    async def wait(
        self,
        wait_timeout: timedelta,
        *,
        wake_on: set[asyncio.Task[object]],
    ) -> None:
        """Wait for a table-change event, a *wake_on* task, or *wait_timeout*."""
        if not self.listening.is_set():
            if wake_on:
                await asyncio.wait(
                    wake_on,
                    timeout=wait_timeout.total_seconds(),
                    return_when=asyncio.FIRST_COMPLETED,
                )
            else:
                await asyncio.sleep(wait_timeout.total_seconds())
            return

        if not self.events.empty():
            return

        async with tm.cancel_on_exit(
            wait_for_notice_event(self.events, wait_timeout)
        ) as event_task:
            await asyncio.wait({*wake_on, event_task}, return_when=asyncio.FIRST_COMPLETED)
