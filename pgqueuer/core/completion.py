from __future__ import annotations

import asyncio
import functools
import warnings
from collections import defaultdict
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import timedelta
from itertools import chain
from typing import Literal, Self, cast

from pgqueuer.core import listeners, tm
from pgqueuer.domain import models, types
from pgqueuer.ports import RepositoryPort
from pgqueuer.ports.driver import Driver
from pgqueuer.ports.repository import NotificationListener


@dataclass
class CompletionWatcher:
    """Resolve per-job Futures when a job lands in a terminal state.

    Combines LISTEN/NOTIFY for instant updates with a periodic safety-net
    poll (``refresh_interval``) for missed notifications. NOTIFY bursts are
    coalesced into a single status query per ``debounce`` window.
    Terminal states: ``canceled``, ``deleted``, ``exception``, ``successful``.

    Usage example::

        async with CompletionWatcher(queries=queries,
                                     refresh_interval=timedelta(seconds=2),
                                     debounce=timedelta(milliseconds=100)) as w:
            status = await w.wait_for(job_id)
            print("final status ->", status)
    """

    driver: Driver | None = None
    queries: RepositoryPort = field(kw_only=True)
    refresh_interval: timedelta | None = field(
        default_factory=lambda: timedelta(seconds=5),
    )

    debounce: timedelta = field(
        default_factory=lambda: timedelta(milliseconds=50),
        repr=False,
    )
    waiters: defaultdict[types.JobId, list[asyncio.Future[types.JOB_STATUS]]] = field(
        default_factory=lambda: defaultdict(list),
        init=False,
        repr=False,
    )
    task_manager: tm.TaskManager = field(
        default_factory=tm.TaskManager,
        init=False,
        repr=False,
    )
    shutdown: asyncio.Event = field(
        default_factory=asyncio.Event,
        init=False,
        repr=False,
    )
    lock: asyncio.Lock = field(
        default_factory=asyncio.Lock,
        init=False,
        repr=False,
    )
    debounce_task: asyncio.Task[None] | None = field(
        default=None,
        init=False,
        repr=False,
    )
    refresh_requested: bool = field(
        default=False,
        init=False,
        repr=False,
    )
    # The queries when they can listen; otherwise ``driver`` (deprecated fallback).
    listener: NotificationListener = field(init=False, repr=False)

    def __post_init__(self) -> None:
        if self.driver is not None:
            warnings.warn(
                "The driver argument of CompletionWatcher is deprecated. Pass only queries=. "
                "The next major release removes it.",
                DeprecationWarning,
                stacklevel=3,
            )
        self.listener = listeners.listener_for(self.queries, self.driver)

    async def __aenter__(self) -> Self:
        await self.listener.add_listener(
            listeners.channel_of(self.queries), self._is_relevant_event
        )
        # Started after the listener: __aexit__ does not run when this method raises.
        if self.refresh_interval is not None:
            self.task_manager.add(asyncio.create_task(self._poll_for_change(self.refresh_interval)))
        self._schedule_refresh_waiters()
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None, *_: object) -> Literal[False]:
        if exc_type is not None:
            for waiter in chain.from_iterable(self.waiters.values()):
                waiter.cancel()
        self._schedule_refresh_waiters()
        try:
            await asyncio.gather(
                *chain.from_iterable(self.waiters.values()),
                return_exceptions=True,
            )
        finally:
            # Set only now: the poll must keep running while a waiter's NOTIFY may be lost.
            self.shutdown.set()
            await self.task_manager.gather_tasks()
            await self.listener.remove_listener(
                listeners.channel_of(self.queries), self._is_relevant_event
            )
        return False

    def wait_for(self, jid: types.JobId) -> asyncio.Future[types.JOB_STATUS]:
        """Return a Future that resolves when *jid* reaches a terminal state."""
        fut = cast("asyncio.Future[types.JOB_STATUS]", asyncio.get_running_loop().create_future())
        self.waiters[jid].append(fut)
        fut.add_done_callback(functools.partial(self.discard_waiter, jid))
        self._schedule_refresh_waiters()
        return fut

    def discard_waiter(
        self,
        jid: types.JobId,
        fut: asyncio.Future[types.JOB_STATUS],
    ) -> None:
        """Remove *fut* from ``waiters`` once done, pruning empty job entries."""
        waiters = self.waiters.get(jid)
        if waiters is None:
            return
        with suppress(ValueError):
            waiters.remove(fut)
        if not waiters:
            self.waiters.pop(jid, None)

    def _schedule_refresh_waiters(self) -> None:
        """(Re)arm debounce timer; coalesces multiple triggers into one query."""
        if not self.waiters:
            return
        self.refresh_requested = True
        if self.debounce_task and not self.debounce_task.done():
            return  # the running task picks the request up
        self.debounce_task = asyncio.create_task(self._debounced())
        self.task_manager.add(self.debounce_task)

    async def _debounced(self) -> None:
        """Sleep for the debounce interval, then run the consolidated check.

        Repeats while triggers arrive, so at most one status query is in flight.
        """
        try:
            while self.refresh_requested:
                with suppress(TimeoutError):
                    async with asyncio.timeout(self.debounce.total_seconds()):
                        await self.shutdown.wait()
                self.refresh_requested = False
                await self._refresh_waiters()
        finally:
            self.debounce_task = None

    def _is_relevant_event(self, payload: str | bytes | bytearray) -> None:
        """LISTEN/NOTIFY callback -- schedules a debounced change check."""
        try:
            evt = models.AnyEvent.model_validate_json(payload)
        except Exception:  # noqa: BLE001 - malformed NOTIFY payloads are ignored
            return
        if evt.root.type == "table_changed_event":
            self._schedule_refresh_waiters()

    async def _poll_for_change(self, refresh_interval: timedelta) -> None:
        """Safety-net poller for missed NOTIFY events."""
        while not self.shutdown.is_set():
            try:
                async with asyncio.timeout(refresh_interval.total_seconds()):
                    await self.shutdown.wait()
            except TimeoutError:
                self._schedule_refresh_waiters()
            except asyncio.CancelledError:
                break

    async def _refresh_waiters(self) -> None:
        """Resolve Futures for waiting jobs that have reached a terminal state."""
        async with self.lock:
            if not self.waiters:
                return
            for jid, status in await self.queries.job_status(list(self.waiters.keys())):
                if self._is_terminal(status):
                    for waiter in self.waiters.pop(jid, []):
                        if not waiter.done():
                            waiter.set_result(status)

    def _is_terminal(self, status: types.JOB_STATUS) -> bool:
        """Return ``True`` if *status* is terminal."""
        return status in ("canceled", "deleted", "exception", "successful")
