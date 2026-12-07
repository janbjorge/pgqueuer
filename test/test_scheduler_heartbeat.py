from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import timedelta
from unittest.mock import patch

import pytest

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.models import CronExpressionEntrypoint, Schedule, utc_now
from pgqueuer.domain.types import CronEntrypoint, CronExpression, ScheduleId
from pgqueuer.queries import Queries
from pgqueuer.sm import SchedulerManager


async def test_scheduler_heartbeat_batches(queries: InMemoryQueries) -> None:
    """The heartbeat loop must send batched updates for all active schedule IDs."""
    sm = SchedulerManager(queries)
    finished = asyncio.Event()

    captured_calls: list[set[ScheduleId]] = []

    async def capture_heartbeat(ids: set[ScheduleId]) -> None:
        captured_calls.append(set(ids))

    # Simulate two active schedules.
    sm.active_heartbeat_ids.add(ScheduleId(1))
    sm.active_heartbeat_ids.add(ScheduleId(2))

    with patch.object(sm.queries, "update_schedule_heartbeat", side_effect=capture_heartbeat):

        async def stop_after() -> None:
            await asyncio.sleep(2.5)
            sm.active_heartbeat_ids.clear()
            finished.set()

        await asyncio.gather(
            sm._heartbeat_loop(finished),
            stop_after(),
        )

    # Should have at least 1 batched call containing both IDs.
    assert captured_calls, "Expected at least one heartbeat call"
    assert any(len(c) == 2 for c in captured_calls), (
        f"Expected a call with 2 IDs, got: {captured_calls}"
    )
    assert all({ScheduleId(1), ScheduleId(2)} == c for c in captured_calls), (
        f"Unexpected IDs in calls: {captured_calls}"
    )


async def test_scheduler_heartbeat_skips_when_empty(queries: InMemoryQueries) -> None:
    """The heartbeat loop must not call update when no schedules are active."""
    sm = SchedulerManager(queries)
    finished = asyncio.Event()

    call_count = 0

    async def counting_heartbeat(ids: set[ScheduleId]) -> None:
        nonlocal call_count
        call_count += 1

    with patch.object(sm.queries, "update_schedule_heartbeat", side_effect=counting_heartbeat):

        async def stop_after() -> None:
            await asyncio.sleep(1.5)
            finished.set()

        await asyncio.gather(
            sm._heartbeat_loop(finished),
            stop_after(),
        )

    assert call_count == 0, f"Expected no heartbeat calls with empty set, got {call_count}"


async def test_scheduler_heartbeat_survives_a_failed_update(queries: InMemoryQueries) -> None:
    """One failing heartbeat update does not end the loop (#880)."""
    sm = SchedulerManager(queries)
    sm.active_heartbeat_ids.add(ScheduleId(1))
    finished = asyncio.Event()
    calls = 0

    async def flaky_heartbeat(ids: set[ScheduleId]) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("transient")

    with patch.object(sm.queries, "update_schedule_heartbeat", side_effect=flaky_heartbeat):
        loop = asyncio.create_task(sm._heartbeat_loop(finished))
        await asyncio.sleep(2.5)
        assert not loop.done()
        sm.active_heartbeat_ids.clear()
        finished.set()
        await asyncio.wait_for(loop, timeout=2)

    assert calls >= 3


async def test_scheduler_heartbeat_during_shutdown_with_pending_fetch(
    queries: InMemoryQueries,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A schedule fetched during shutdown keeps its heartbeat while draining (#1083)."""
    sm = SchedulerManager(queries)
    fetched = asyncio.Event()
    release_fetch = asyncio.Event()
    started = asyncio.Event()
    release_job = asyncio.Event()

    @sm.schedule("pending_fetch", "* * * * *", accepts_context=False)
    async def handler(schedule: Schedule) -> None:
        started.set()
        await release_job.wait()

    key = next(iter(sm.registry))
    await queries.insert_schedule({key: -timedelta(seconds=1)})
    fetch_schedule = queries.fetch_schedule

    async def delayed_fetch(
        entrypoints: dict[CronExpressionEntrypoint, timedelta],
    ) -> list[Schedule]:
        schedules = await fetch_schedule(entrypoints)
        assert len(schedules) == 1
        fetched.set()
        await release_fetch.wait()
        return schedules

    monkeypatch.setattr(queries, "fetch_schedule", delayed_fetch)
    run = asyncio.create_task(sm.run())
    try:
        await asyncio.wait_for(fetched.wait(), timeout=2)
        sm.shutdown.set()
        # Let the heartbeat observe shutdown while the fetch is still pending.
        await asyncio.sleep(0)
        release_fetch.set()
        await asyncio.wait_for(started.wait(), timeout=2)
        before = (await queries.peek_schedule())[0].heartbeat
        await asyncio.sleep(1.2)
        after = (await queries.peek_schedule())[0].heartbeat
        assert not run.done()
        assert after > before
    finally:
        release_fetch.set()
        release_job.set()
        sm.shutdown.set()
        await asyncio.wait_for(run, timeout=2)


async def assert_stale_worker_cannot_unlock_reclaimed_schedule(
    queries: InMemoryQueries | Queries,
    make_stale: Callable[[ScheduleId], Awaitable[None]],
) -> None:
    key = CronExpressionEntrypoint(
        CronEntrypoint("fenced_schedule"),
        CronExpression("* * * * * *"),
    )
    await queries.insert_schedule({key: timedelta(seconds=0)})

    sm_a = SchedulerManager(queries)
    sm_b = SchedulerManager(queries)
    a_started = asyncio.Event()
    release_a = asyncio.Event()
    b_started = asyncio.Event()
    release_b = asyncio.Event()

    @sm_a.schedule(str(key.entrypoint), str(key.expression))
    async def handler_a(schedule: Schedule) -> None:
        a_started.set()
        await release_a.wait()

    @sm_b.schedule(str(key.entrypoint), str(key.expression))
    async def handler_b(schedule: Schedule) -> None:
        b_started.set()
        await release_b.wait()

    (sched_a,) = await queries.fetch_schedule({key: timedelta(seconds=0)})
    task_a = asyncio.create_task(sm_a.dispatch(sm_a.registry[key], sched_a))
    await asyncio.wait_for(a_started.wait(), timeout=2)

    await make_stale(sched_a.id)
    await asyncio.sleep(0.02)
    (sched_b,) = await queries.fetch_schedule({key: timedelta(seconds=0)})
    assert sched_b.id == sched_a.id

    task_b = asyncio.create_task(sm_b.dispatch(sm_b.registry[key], sched_b))
    await asyncio.wait_for(b_started.wait(), timeout=2)

    await asyncio.sleep(0.02)
    await queries.update_schedule_heartbeat({sched_b.id})

    try:
        release_a.set()
        await asyncio.wait_for(task_a, timeout=2)

        (during_b,) = await queries.peek_schedule()
        assert during_b.status == "picked"
        assert await queries.fetch_schedule({key: timedelta(seconds=0)}) == []

        release_b.set()
        await asyncio.wait_for(task_b, timeout=2)

        (after_b,) = await queries.peek_schedule()
        assert after_b.status == "queued"
    finally:
        release_a.set()
        release_b.set()
        await asyncio.gather(task_a, task_b, return_exceptions=True)


async def test_stale_worker_cannot_unlock_reclaimed_schedule_inmemory(
    queries: InMemoryQueries,
) -> None:
    """A stale scheduler worker finishing late must not reset a reclaimed schedule to queued."""

    async def make_stale(schedule_id: ScheduleId) -> None:
        queries.schedules.rows[int(schedule_id)].heartbeat = utc_now() - timedelta(seconds=31)

    await assert_stale_worker_cannot_unlock_reclaimed_schedule(queries, make_stale)


async def test_stale_worker_cannot_unlock_reclaimed_schedule_postgres(
    apgdriver: AsyncpgDriver,
) -> None:
    """A stale scheduler worker finishing late must not reset a reclaimed schedule on Postgres."""
    queries = Queries(apgdriver)

    async def make_stale(schedule_id: ScheduleId) -> None:
        await apgdriver.execute(
            f"UPDATE {queries.qbs.qualified.schedules_table} "
            "SET heartbeat = NOW() - interval '31 seconds' WHERE id = $1",
            schedule_id,
        )

    await assert_stale_worker_cannot_unlock_reclaimed_schedule(queries, make_stale)


async def test_dispatch_cancel_does_not_detach_set_schedule_queued(
    queries: InMemoryQueries,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling dispatch during release must not detach set_schedule_queued via asyncio.shield."""
    sm = SchedulerManager(queries)
    key = CronExpressionEntrypoint(
        CronEntrypoint("cancel_release"),
        CronExpression("* * * * *"),
    )

    @sm.schedule(str(key.entrypoint), str(key.expression))
    async def handler(schedule: Schedule) -> None:
        return

    await queries.insert_schedule({key: timedelta(seconds=0)})
    (sched,) = await queries.fetch_schedule({key: timedelta(seconds=0)})

    release_started = asyncio.Event()
    release_exited = asyncio.Event()

    async def slow_set_schedule_queued(*args: object, **kwargs: object) -> None:
        release_started.set()
        try:
            await asyncio.sleep(0.2)
        finally:
            release_exited.set()

    monkeypatch.setattr(queries, "set_schedule_queued", slow_set_schedule_queued)

    before_tasks = set(asyncio.all_tasks())
    dispatch_task = asyncio.create_task(sm.dispatch(sm.registry[key], sched))
    await asyncio.wait_for(release_started.wait(), timeout=2)

    dispatch_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await dispatch_task

    leaked = set(asyncio.all_tasks()) - before_tasks - {dispatch_task}
    try:
        assert release_exited.is_set(), (
            "dispatch exited on cancel while set_schedule_queued was still running detached"
        )
        assert not leaked, f"detached task leaked after dispatch cancel: {leaked}"
    finally:
        if leaked:
            await asyncio.gather(*leaked, return_exceptions=True)
