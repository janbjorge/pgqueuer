"""PostgreSQL NOTIFY event-routing helpers."""

from __future__ import annotations

import asyncio
import contextlib
import warnings
from collections.abc import Callable, MutableMapping
from dataclasses import dataclass
from datetime import timedelta
from typing import NamedTuple, assert_never

from pgqueuer.core import logconfig
from pgqueuer.domain import models, types
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.driver import Driver, ListenerRemover, NotifyCallback
from pgqueuer.ports.repository import NotificationChannel, NotificationListener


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
