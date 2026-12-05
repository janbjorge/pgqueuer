import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest

from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core import buffers, heartbeat
from pgqueuer.core.buffers import HeartbeatBuffer, HeartbeatSink
from pgqueuer.core.heartbeat import Heartbeat
from pgqueuer.core.qm import QueueManager
from pgqueuer.domain.models import Job
from pgqueuer.types import JobId


class _FakeHeartbeatSink:
    """Test double satisfying the HeartbeatSink protocol."""

    def __init__(self, fn: Callable[[list[JobId]], Awaitable[None]]) -> None:
        self._fn = fn

    async def update_heartbeat(self, job_ids: list[JobId]) -> None:
        await self._fn(job_ids)


@pytest.mark.parametrize(
    "interval",
    (
        timedelta(seconds=0.01),
        timedelta(seconds=0.05),
    ),
)
async def test_heartbeat_interval(interval: timedelta) -> None:
    callbacks = list[tuple[list[JobId], datetime]]()

    async def callback(jids: list[JobId]) -> None:
        nonlocal callbacks
        callbacks.append((jids, datetime.now(UTC)))

    async with (
        HeartbeatBuffer(
            max_size=1_000,
            timeout=interval,
            repository=_FakeHeartbeatSink(callback),
        ) as buffer,
        Heartbeat(
            JobId(1),
            interval=interval / 2,
            buffer=buffer,
        ),
    ):
        await asyncio.sleep(interval.total_seconds() * 4)

    assert len(callbacks) >= 2


@pytest.mark.parametrize("max_size", (10, 100))
async def test_heartbeat_max_size(max_size: int) -> None:
    callbacks = list[tuple[list[JobId], datetime]]()

    async def callback(jids: list[JobId]) -> None:
        nonlocal callbacks
        callbacks.append((jids, datetime.now(UTC)))

    async with (
        HeartbeatBuffer(
            max_size=max_size,
            timeout=timedelta(seconds=0.01),
            repository=_FakeHeartbeatSink(callback),
        ) as buffer,
        Heartbeat(
            JobId(1),
            interval=timedelta(seconds=0.001),
            buffer=buffer,
        ),
    ):
        await asyncio.sleep(timedelta(seconds=0.1).total_seconds())

    assert len(callbacks) >= 2


async def test_no_heartbeat_when_job_completes_before_interval() -> None:
    """Fast-completing jobs must never write to the heartbeat buffer.

    The heartbeat loop should wait the full interval before sending.
    If shutdown fires during that wait, the buffer should remain untouched.
    """

    class _NoopSink:
        async def update_heartbeat(self, job_ids: list[JobId]) -> None:
            pass

    class DummyBuffer(HeartbeatBuffer):
        def __init__(self) -> None:
            super().__init__(
                max_size=10,
                timeout=timedelta(seconds=0),
                repository=_NoopSink(),
            )
            self.received = 0

        async def add(self, item: object) -> None:
            self.received += 1

    hbuf = DummyBuffer()
    # Interval is 10s but we exit immediately — no heartbeat should fire.
    async with Heartbeat(JobId(1), timedelta(seconds=10), hbuf):
        await asyncio.sleep(0)
    assert hbuf.received == 0, f"Expected 0 heartbeat writes, got {hbuf.received}"


async def test_heartbeat_exit_propagates_caller_cancel() -> None:
    """A cancel aimed at the caller while the heartbeat finishes is not swallowed (#889)."""
    adding = asyncio.Event()
    release = asyncio.Event()

    class BlockingBuffer(HeartbeatBuffer):
        def __init__(self) -> None:
            super().__init__(max_size=10, timeout=timedelta(seconds=0), repository=_FakeSink())

        async def add(self, item: object) -> None:
            adding.set()
            await release.wait()

    class _FakeSink:
        async def update_heartbeat(self, job_ids: list[JobId]) -> None:
            pass

    beat = Heartbeat(JobId(1), timedelta(milliseconds=10), BlockingBuffer())

    async def caller() -> None:
        async with beat:
            await adding.wait()

    task = asyncio.create_task(caller())
    await adding.wait()
    await asyncio.sleep(0.01)
    task.cancel()
    try:
        with pytest.raises(asyncio.CancelledError):
            await task
        assert beat.heartbeat_task is not None
        assert beat.heartbeat_task.cancelled()
    finally:
        release.set()
        assert beat.heartbeat_task is not None
        await asyncio.wait({beat.heartbeat_task})


async def test_heartbeat_keeps_buffer_ticking() -> None:
    class _NoopSink:
        async def update_heartbeat(self, job_ids: list[JobId]) -> None:
            pass

    class DummyBuffer(HeartbeatBuffer):
        def __init__(self) -> None:
            super().__init__(
                max_size=10,
                timeout=timedelta(seconds=0),
                repository=_NoopSink(),
            )
            self.received = 0

        async def add(self, item: object) -> None:
            self.received += 1

    hbuf = DummyBuffer()
    async with Heartbeat(JobId(1), timedelta(seconds=0.1), hbuf):
        await asyncio.sleep(0.35)
    assert hbuf.received >= 3  # ~1 beat per 0.1 s


async def test_cadence_keeps_a_live_job_through_one_failed_flush(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """beat + 1.2 * 2 * flush <= 0.8 T; see docs/guides/heartbeat.md."""
    heartbeat_timeout = timedelta(seconds=1)
    beats = list[timedelta]()
    flushes = list[timedelta]()

    def spy_heartbeat(job_id: JobId, interval: timedelta, buffer: HeartbeatBuffer) -> Heartbeat:
        beats.append(interval)
        return Heartbeat(job_id, interval, buffer)

    def spy_buffer(
        *, max_size: int, timeout: timedelta, repository: HeartbeatSink
    ) -> HeartbeatBuffer:
        flushes.append(timeout)
        return HeartbeatBuffer(max_size=max_size, timeout=timeout, repository=repository)

    monkeypatch.setattr(heartbeat, "Heartbeat", spy_heartbeat)
    monkeypatch.setattr(buffers, "HeartbeatBuffer", spy_buffer)
    qm = QueueManager(InMemoryQueries(driver=InMemoryDriver()))

    @qm.entrypoint("fetch")
    async def fetch(job: Job) -> None:
        qm.shutdown.set()

    await qm.queries.enqueue(["fetch"], [None], [0])
    await qm.run(dequeue_timeout=timedelta(seconds=0), heartbeat_timeout=heartbeat_timeout)

    (beat,) = beats
    (flush,) = flushes
    assert beat + 1.2 * 2 * flush <= 0.8 * heartbeat_timeout


@pytest.mark.parametrize("heartbeat_timeout", [timedelta(0), timedelta(seconds=-1)])
async def test_run_rejects_a_heartbeat_timeout_that_is_not_positive(
    heartbeat_timeout: timedelta,
) -> None:
    """A zero timeout makes every running job stale, so another worker runs it again."""
    qm = QueueManager(InMemoryQueries(InMemoryDriver()))

    with pytest.raises(ValueError, match="heartbeat_timeout"):
        await asyncio.wait_for(qm.run(heartbeat_timeout=heartbeat_timeout), timeout=5)
