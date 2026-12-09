"""Batched async buffers for heartbeats and job status logs."""

from __future__ import annotations

import asyncio
import dataclasses
import random
import warnings
from contextlib import suppress
from datetime import timedelta
from typing import Generic, Protocol, Self, TypeAlias, TypeGuard, TypeVar

from pgqueuer.core import logconfig
from pgqueuer.domain import models, types
from pgqueuer.ports.repository import FencedHeartbeatRepository, accepts_keyword

T = TypeVar("T")

JobLogEntry: TypeAlias = tuple[models.Job, types.JOB_STATUS, models.TracebackRecord | None]


@dataclasses.dataclass
class TimedOverflowBuffer(Generic[T]):
    """Batches items and flushes on size overflow or periodic timeout.

    Subclasses must override :meth:`flush_items` to process each batch.
    """

    max_size: int
    _: dataclasses.KW_ONLY
    timeout: timedelta = dataclasses.field(
        default_factory=lambda: timedelta(seconds=0.1),
    )
    # Receives the items the shutdown flush could not write.
    unwritten: list[T] = dataclasses.field(default_factory=list)

    events: asyncio.Queue[T] = dataclasses.field(
        init=False,
        default_factory=asyncio.Queue,
    )
    shutdown: asyncio.Event = dataclasses.field(
        init=False,
        default_factory=asyncio.Event,
    )
    pending_tasks: set[asyncio.Task[None]] = dataclasses.field(
        init=False,
        default_factory=set,
    )
    flush_lock: asyncio.Lock = dataclasses.field(
        init=False,
        default_factory=asyncio.Lock,
    )
    flush_task: asyncio.Task[None] | None = dataclasses.field(
        init=False,
        default=None,
    )

    async def flush_items(self, items: list[T]) -> None:
        """Process a batch of flushed items. Subclasses must override this."""
        raise NotImplementedError

    async def add(self, item: T) -> None:
        """Add an item; trigger flush if buffer reaches *max_size*."""
        await self.events.put(item)
        if self.events.qsize() >= self.max_size:
            self.schedule_flush()

    async def flush(self) -> None:
        """Drain the queue and call :meth:`flush_items`. Requeues on failure."""
        async with self.flush_lock:
            while True:
                items = self.drain_queue()
                if not items:
                    return

                try:
                    await self.flush_items(items)
                except Exception:
                    logconfig.logger.exception("Flush failed, requeuing %d items", len(items))
                    for item in items:
                        self.events.put_nowait(item)
                    return

                # Items that overflowed during the write did not start a flush of their own.
                if self.events.qsize() < self.max_size:
                    return

    async def __aenter__(self) -> Self:
        self.add_task(asyncio.create_task(self.periodic_flush()))
        return self

    async def __aexit__(self, *_: object) -> None:
        self.shutdown.set()
        await asyncio.gather(*list(self.pending_tasks), return_exceptions=True)

        # Best-effort drain with a few retries.
        for _attempt in range(5):
            async with self.flush_lock:
                items = self.drain_queue()
                if not items:
                    break
                try:
                    await self.flush_items(items)
                except Exception:  # noqa: BLE001 - best-effort flush at shutdown; items are requeued
                    logconfig.logger.warning(
                        "Shutdown flush failed, %d items remaining", len(items)
                    )
                    for item in items:
                        self.events.put_nowait(item)
                    await asyncio.sleep(0)
        self.unwritten.extend(self.drain_queue())

    def drain_queue(self) -> list[T]:
        items: list[T] = []
        while not self.events.empty():
            items.append(self.events.get_nowait())
        return items

    def schedule_flush(self) -> None:
        if self.flush_task is not None and not self.flush_task.done():
            return
        self.flush_task = asyncio.create_task(self.flush())
        self.add_task(self.flush_task)

    def add_task(self, task: asyncio.Task[None]) -> None:
        self.pending_tasks.add(task)
        task.add_done_callback(self.pending_tasks.discard)

    async def periodic_flush(self) -> None:
        while not self.shutdown.is_set():
            if self.events.qsize() > 0:
                await self.flush()

            with suppress(TimeoutError):
                async with asyncio.timeout(self.timeout.total_seconds() * random.uniform(0.8, 1.2)):  # noqa: S311 - timing jitter, not crypto
                    await self.shutdown.wait()


class JobLogSink(Protocol):
    """Narrow port: accepts batched job status log entries."""

    async def log_jobs(self, job_status: list[JobLogEntry]) -> None: ...


class HeartbeatSink(Protocol):
    """Narrow port: accepts batched heartbeat updates."""

    async def update_heartbeat(self, job_ids: list[types.JobId]) -> None: ...


@dataclasses.dataclass
class JobStatusLogBuffer(TimedOverflowBuffer[JobLogEntry]):
    """Batched buffer for job completion / failure log entries."""

    repository: JobLogSink

    async def flush_items(self, items: list[JobLogEntry]) -> None:
        await self.repository.log_jobs(items)


def supports_fenced_heartbeat(repository: HeartbeatSink) -> TypeGuard[FencedHeartbeatRepository]:
    """Return True when *repository* accepts ``queue_manager_id`` on ``update_heartbeat``."""
    return accepts_keyword(repository.update_heartbeat, "queue_manager_id")


@dataclasses.dataclass
class HeartbeatBuffer(TimedOverflowBuffer[types.JobId]):
    """Batched buffer for heartbeat updates."""

    repository: HeartbeatSink
    queue_manager_id: types.QueueManagerId | None = None
    fenced_repository: FencedHeartbeatRepository | None = dataclasses.field(
        init=False,
        default=None,
    )

    def __post_init__(self) -> None:
        if self.queue_manager_id is None:
            return
        if supports_fenced_heartbeat(self.repository):
            self.fenced_repository = self.repository
            return
        warnings.warn(
            f"{type(self.repository).__name__}.update_heartbeat does not accept "
            "queue_manager_id, so job heartbeats are not fenced to this worker. "
            "Add the queue_manager_id keyword argument (see "
            "pgqueuer.ports.repository.FencedHeartbeatRepository). "
            "The next major release requires it.",
            DeprecationWarning,
            stacklevel=3,
        )

    async def flush_items(self, items: list[types.JobId]) -> None:
        if self.fenced_repository is not None and self.queue_manager_id is not None:
            await self.fenced_repository.update_heartbeat(
                items,
                queue_manager_id=self.queue_manager_id,
            )
            return
        await self.repository.update_heartbeat(items)
