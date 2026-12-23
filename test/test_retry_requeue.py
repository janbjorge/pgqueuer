"""Tests for database-level retry via RetryRequested."""

from __future__ import annotations

import asyncio
import uuid
from datetime import timedelta
from typing import Any

import anyio
import pytest

from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.core.applications import PgQueuer
from pgqueuer.core.executors import (
    DatabaseRetryEntrypointExecutor,
    EntrypointExecutorParameters,
)
from pgqueuer.core.qm import QueueManager
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.errors import RetryException, RetryRequested
from pgqueuer.domain.models import Context, Job, TracebackRecord
from pgqueuer.domain.types import (
    JobId,
    QueueEntrypoint,
    QueueExecutionMode,
    QueueManagerId,
)
from pgqueuer.ports.repository import EntrypointExecutionParameter
from pgqueuer.queries import Queries

# ---------------------------------------------------------------------------
# RetryRequested exception
# ---------------------------------------------------------------------------


def test_retry_requested_default_delay() -> None:
    exc = RetryRequested()
    assert exc.delay == timedelta(0)
    assert exc.reason is None
    assert str(exc) == "Retry requested"


def test_retry_requested_is_retry_exception() -> None:
    exc = RetryRequested()
    assert isinstance(exc, RetryException)


# ---------------------------------------------------------------------------
# Values that no retry write accepts
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("delay", [timedelta.max, timedelta.min])
async def test_extreme_retry_delay_can_be_written(
    apgdriver: AsyncpgDriver,
    delay: timedelta,
) -> None:
    """The worker repeats a failed retry write, so an unwritable delay never ends."""
    for queries in (InMemoryQueries(driver=InMemoryDriver()), Queries(apgdriver)):
        (job_id,) = await queries.enqueue("ep", None)
        (job,) = await queries.dequeue(
            1,
            {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)},
            QueueManagerId(uuid.uuid4()),
            None,
            timedelta(seconds=30),
        )

        await queries.retry_job(job, RetryRequested(delay=delay).delay, None)

        row = await queries.queue_job_by_id(job_id)
        assert row is not None
        assert (row.status, row.attempts) == ("queued", 1)


def test_retry_reason_is_text() -> None:
    """An exception given as the reason must not make the log record unwritable."""
    reason: Any = ValueError("rate limited")
    assert RetryRequested(reason=reason).reason == "rate limited"


# ---------------------------------------------------------------------------
# QueueManager integration — InMemory
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("n_jobs", "batch_size"), ((1, 10), (2, 1)))
async def test_retry_requested_requeues_and_succeeds(n_jobs: int, batch_size: int) -> None:
    """Handler raises RetryRequested once, then succeeds on the second execution.

    Because retry uses UPDATE (same row, same id), call_count tracks attempts
    by job.id — the id is stable across retries. With batch_size=1 our own
    dequeue re-picks a retried row before its first dispatch has finished (#882).
    """
    pq = PgQueuer.in_memory()
    call_count: dict[int, int] = {}

    @pq.entrypoint("retry_ep")
    async def handler(job: Job) -> None:
        call_count[job.id] = call_count.get(job.id, 0) + 1
        if call_count[job.id] == 1:
            raise RetryRequested(delay=timedelta(0), reason="transient failure")

    await pq.qm.queries.enqueue(["retry_ep"] * n_jobs, [b"data"] * n_jobs, [0] * n_jobs)

    async with asyncio.timeout(5):
        await pq.qm.run(
            batch_size=batch_size,
            mode=QueueExecutionMode.drain,
            max_concurrent_tasks=100,
            dequeue_timeout=timedelta(seconds=1),
        )

    # Each job is called exactly twice: first raises RetryRequested, second succeeds
    assert sorted(call_count.values()) == [2] * n_jobs

    logs = await pq.qm.queries.queue_log()
    assert sum(1 for log in logs if log.status == "successful") == n_jobs

    # Queue is empty after success
    assert await pq.qm.queries.queue_size() == []


async def test_forget_job_keeps_context_of_rerun(queries: InMemoryQueries) -> None:
    """A finished dispatch does not drop the context of its job's re-run (#882)."""
    qm = QueueManager(queries)
    first, rerun = (Context(cancellation=anyio.CancelScope(), resources={}) for _ in range(2))
    task = asyncio.create_task(asyncio.sleep(0))
    await task

    qm.job_context[JobId(1)] = rerun
    qm.forget_job(JobId(1), first, task)
    assert qm.job_context[JobId(1)] is rerun

    qm.forget_job(JobId(1), rerun, task)
    assert JobId(1) not in qm.job_context


async def test_retry_write_is_retried_until_it_lands(monkeypatch: pytest.MonkeyPatch) -> None:
    """One failed retry write is tried again, and the handler runs with attempts 1 (#1030)."""
    pq = PgQueuer.in_memory()
    seen: list[int] = []
    writes = 0
    original = pq.qm.queries.retry_job

    @pq.entrypoint("retry_ep")
    async def handler(job: Job) -> None:
        seen.append(job.attempts)
        if job.attempts == 0:
            raise RetryRequested(delay=timedelta(0))

    async def flaky_retry_job(
        job: Job,
        delay: timedelta,
        traceback_record: TracebackRecord | None,
    ) -> None:
        nonlocal writes
        writes += 1
        if writes == 1:
            raise ConnectionError("retry write failed")
        await original(job, delay, traceback_record)

    monkeypatch.setattr(pq.qm.queries, "retry_job", flaky_retry_job)
    await pq.qm.queries.enqueue("retry_ep", b"data", priority=0)

    async with asyncio.timeout(5):
        await pq.qm.run(
            batch_size=10,
            mode=QueueExecutionMode.drain,
            max_concurrent_tasks=100,
            dequeue_timeout=timedelta(seconds=1),
        )

    assert seen == [0, 1]
    assert writes == 2
    assert await pq.qm.queries.queue_size() == []
    assert [log.status for log in await pq.qm.queries.queue_log()][-1] == "successful"


async def test_retry_write_stops_on_shutdown_and_leaves_the_job_picked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Shutdown during a failing retry write leaves the job picked (#1030)."""
    pq = PgQueuer.in_memory()

    @pq.entrypoint("retry_ep")
    async def handler(job: Job) -> None:
        raise RetryRequested

    async def failing_retry_job(*_args: object) -> None:
        pq.qm.shutdown.set()
        raise ConnectionError("retry write failed")

    monkeypatch.setattr(pq.qm.queries, "retry_job", failing_retry_job)
    [job_id] = await pq.qm.queries.enqueue("retry_ep", b"data", priority=0)

    async with asyncio.timeout(5):
        await pq.qm.run(
            batch_size=10,
            mode=QueueExecutionMode.continuous,
            max_concurrent_tasks=100,
            dequeue_timeout=timedelta(seconds=1),
        )

    assert isinstance(pq.qm.queries, InMemoryQueries)
    job = await pq.qm.queries.queue_job_by_id(job_id)
    assert job is not None
    assert job.status == "picked"
    assert job.attempts == 0
    logs = await pq.qm.queries.queue_log()
    assert [log.status for log in logs] == ["queued", "picked"]
    assert all(log.traceback is None for log in logs)


async def raise_from_task_group(*errors: Exception) -> None:
    async def fail(error: Exception) -> None:
        raise error

    async with asyncio.TaskGroup() as group:
        for error in errors:
            _ = group.create_task(fail(error))


@pytest.mark.parametrize(
    ("with_other_error", "status"), ((False, "successful"), (True, "exception"))
)
async def test_retry_requested_from_task_group(with_other_error: bool, status: str) -> None:
    """A TaskGroup of only RetryRequested retries the job; a mixed group fails it (#899)."""
    pq = PgQueuer.in_memory()
    calls = 0

    @pq.entrypoint("group_ep")
    async def handler(job: Job) -> None:
        nonlocal calls
        calls += 1
        if job.attempts == 0:
            other = [ValueError("boom")] if with_other_error else []
            await raise_from_task_group(RetryRequested(), *other)

    await pq.qm.queries.enqueue("group_ep", b"data", priority=0)

    async with asyncio.timeout(5):
        await pq.qm.run(
            batch_size=10,
            mode=QueueExecutionMode.drain,
            max_concurrent_tasks=100,
            dequeue_timeout=timedelta(seconds=1),
        )

    assert calls == (1 if with_other_error else 2)
    assert [log.status for log in await pq.qm.queries.queue_log()][-1] == status


async def test_database_retry_executor_honours_retry_from_task_group() -> None:
    """A grouped RetryRequested stays an explicit retry, outside max_attempts (#899)."""
    pq = PgQueuer.in_memory()

    @pq.entrypoint(
        "group_retry_ep",
        executor_factory=lambda params: DatabaseRetryEntrypointExecutor(
            parameters=params,
            max_attempts=1,
            initial_delay=timedelta(0),
        ),
    )
    async def handler(job: Job) -> None:
        if job.attempts < 2:
            await raise_from_task_group(RetryRequested())

    await pq.qm.queries.enqueue("group_retry_ep", b"data", priority=0)

    async with asyncio.timeout(5):
        await pq.qm.run(
            batch_size=10,
            mode=QueueExecutionMode.drain,
            max_concurrent_tasks=100,
            dequeue_timeout=timedelta(seconds=1),
        )

    assert [log.status for log in await pq.qm.queries.queue_log()][-1] == "successful"


async def test_retry_graph_traceability() -> None:
    """Log entries form a complete, ordered retry graph queryable by job_id."""
    pq = PgQueuer.in_memory()
    call_count: dict[int, int] = {}

    @pq.entrypoint("trace_ep")
    async def handler(job: Job) -> None:
        call_count[job.id] = call_count.get(job.id, 0) + 1
        if call_count[job.id] <= 2:
            raise RetryRequested(
                delay=timedelta(0),
                reason=f"retry attempt {call_count[job.id]}",
            )

    ids = await pq.qm.queries.enqueue("trace_ep", b"payload", priority=0)

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    assert sum(call_count.values()) == 3

    logs = await pq.qm.queries.queue_log()
    job_logs = [log for log in logs if log.job_id == ids[0]]

    # Retry log entries carry full traceability context
    retry_logs = [log for log in job_logs if log.status == "queued" and log.traceback is not None]
    assert len(retry_logs) == 2

    for retry_log in retry_logs:
        assert retry_log.traceback is not None
        assert retry_log.traceback.additional_context is not None
        ctx = retry_log.traceback.additional_context
        assert "attempt" in ctx
        assert "retry_delay" in ctx
        assert "reason" in ctx
        assert "entrypoint" in ctx

    # Terminal success also logged
    assert sum(1 for log in job_logs if log.status == "successful") == 1


async def test_payload_preserved_across_retries() -> None:
    """The job payload survives retry — same row, UPDATE not DELETE."""
    pq = PgQueuer.in_memory()
    payloads_seen: list[bytes | None] = []

    @pq.entrypoint("payload_ep")
    async def handler(job: Job) -> None:
        payloads_seen.append(job.payload)
        if job.attempts == 0:
            raise RetryRequested(delay=timedelta(0))

    await pq.qm.queries.enqueue("payload_ep", b"important-data", priority=0)

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    assert payloads_seen == [b"important-data", b"important-data"]


# ---------------------------------------------------------------------------
# DatabaseRetryEntrypointExecutor
# ---------------------------------------------------------------------------


async def test_database_retry_executor_passes_through_retry_requested() -> None:
    """If the handler raises RetryRequested directly, it passes through unchanged."""
    pq = PgQueuer.in_memory()

    @pq.entrypoint(
        "passthrough_ep",
        executor_factory=lambda params: DatabaseRetryEntrypointExecutor(
            parameters=params,
            max_attempts=1,
        ),
    )
    async def handler(job: Job) -> None:
        if job.attempts == 0:
            raise RetryRequested(delay=timedelta(0), reason="explicit retry")

    await pq.qm.queries.enqueue("passthrough_ep", b"x", priority=0)

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    logs = await pq.qm.queries.queue_log()
    retry_logs = [
        log
        for log in logs
        if log.entrypoint == "passthrough_ep"
        and log.status == "queued"
        and log.traceback is not None
    ]
    assert len(retry_logs) == 1
    assert retry_logs[0].traceback is not None
    assert retry_logs[0].traceback.additional_context is not None
    assert retry_logs[0].traceback.additional_context["reason"] == "explicit retry"


@pytest.mark.parametrize(
    ("backoff_multiplier", "attempts", "expected"),
    [
        pytest.param(2.0, 3, timedelta(seconds=8), id="x2-below-cap"),
        pytest.param(2.0, 46, timedelta(minutes=5), id="x2-last-in-timedelta-range"),
        pytest.param(2.0, 47, timedelta(minutes=5), id="x2-past-timedelta-range"),
        pytest.param(10.0, 14, timedelta(minutes=5), id="x10-past-timedelta-range"),
        pytest.param(2.0, 1100, timedelta(minutes=5), id="x2-past-float-range"),
    ],
)
async def test_database_retry_executor_caps_delay_past_timedelta_range(
    backoff_multiplier: float,
    attempts: int,
    expected: timedelta,
) -> None:
    """A backoff too large for a timedelta is capped at max_delay instead of raising."""

    async def handler(job: Job) -> None:
        raise ValueError("still failing")

    executor = DatabaseRetryEntrypointExecutor(
        parameters=EntrypointExecutorParameters(
            concurrency_limit=0,
            func=handler,
        ),
        max_attempts=attempts + 1,
        initial_delay=timedelta(seconds=1),
        max_delay=timedelta(minutes=5),
        backoff_multiplier=backoff_multiplier,
    )
    job = Job.model_validate(
        {
            "id": JobId(1),
            "priority": 0,
            "created": "2024-01-01T00:00:00Z",
            "updated": "2024-01-01T00:00:00Z",
            "heartbeat": "2024-01-01T00:00:00Z",
            "execute_after": "2024-01-01T00:00:00Z",
            "status": "picked",
            "entrypoint": QueueEntrypoint("overflow_ep"),
            "payload": None,
            "attempts": attempts,
            "queue_manager_id": None,
            "headers": None,
        }
    )

    with pytest.raises(RetryRequested) as excinfo:
        await executor.execute(job, Context(cancellation=anyio.CancelScope()))

    assert excinfo.value.delay == expected
    assert isinstance(excinfo.value.__cause__, ValueError)


# ---------------------------------------------------------------------------
# Postgres integration
# ---------------------------------------------------------------------------


async def test_retry_requested_postgres(apgdriver: AsyncpgDriver) -> None:
    """Full retry lifecycle against real Postgres."""
    q = Queries(apgdriver)
    qm = QueueManager(Queries(apgdriver))
    seen_attempts: list[int] = []

    @qm.entrypoint("pg_retry_ep")
    async def handler(job: Job) -> None:
        seen_attempts.append(job.attempts)
        if job.attempts == 0:
            raise RetryRequested(delay=timedelta(0), reason="transient")

    ids = await q.enqueue("pg_retry_ep", b"test-payload", priority=0)

    async with asyncio.timeout(10):
        await qm.run(
            mode=QueueExecutionMode.drain,
            dequeue_timeout=timedelta(seconds=1),
        )

    # Handler saw attempts 0 then 1
    assert seen_attempts == [0, 1]

    logs = await q.queue_log()

    # Exactly one success
    success_logs = [log for log in logs if log.status == "successful"]
    assert len(success_logs) == 1

    # Retry log entry with full traceability
    retry_logs = [
        log
        for log in logs
        if log.job_id == ids[0] and log.status == "queued" and log.traceback is not None
    ]
    assert len(retry_logs) == 1
    assert retry_logs[0].traceback is not None
    assert retry_logs[0].traceback.exception_message == "transient"
    assert retry_logs[0].traceback.additional_context is not None
    ctx = retry_logs[0].traceback.additional_context
    assert ctx["attempt"] == 0
    assert ctx["reason"] == "transient"
    assert "retry_delay" in ctx


@pytest.mark.parametrize(
    "max_attempts",
    [
        pytest.param(10, id="budget-below-overflow"),
        pytest.param(20, id="budget-past-overflow"),
    ],
)
async def test_database_retry_executor_uses_full_budget_postgres(
    apgdriver: AsyncpgDriver,
    max_attempts: int,
) -> None:
    """Every attempt in max_attempts runs, even once the uncapped backoff would overflow."""
    q = Queries(apgdriver)
    qm = QueueManager(Queries(apgdriver))
    seen_attempts: list[int] = []

    # 1 ms * 10**17 is past timedelta's range, so attempts 17 and up rely on the cap.
    @qm.entrypoint(
        "pg_long_budget_ep",
        executor_factory=lambda params: DatabaseRetryEntrypointExecutor(
            parameters=params,
            max_attempts=max_attempts,
            initial_delay=timedelta(milliseconds=1),
            max_delay=timedelta(milliseconds=5),
            backoff_multiplier=10.0,
        ),
    )
    async def handler(job: Job) -> None:
        seen_attempts.append(job.attempts)
        raise ValueError("still failing")

    (job_id,) = await q.enqueue("pg_long_budget_ep", None, priority=0)

    async with asyncio.timeout(15):
        await qm.run(
            mode=QueueExecutionMode.drain,
            dequeue_timeout=timedelta(seconds=1),
        )

    assert seen_attempts == list(range(max_attempts + 1))
    (terminal,) = [
        log for log in await q.queue_log() if log.job_id == job_id and log.status == "exception"
    ]
    assert terminal.traceback is not None
    assert terminal.traceback.exception_type == "ValueError"


# ---------------------------------------------------------------------------
# Edge cases — InMemory
# ---------------------------------------------------------------------------


async def test_retry_preserves_priority() -> None:
    """Priority is unchanged after retry — UPDATE does not modify it."""
    pq = PgQueuer.in_memory()
    seen_priorities: list[int] = []

    @pq.entrypoint("prio_ep")
    async def handler(job: Job) -> None:
        seen_priorities.append(job.priority)
        if job.attempts == 0:
            raise RetryRequested(delay=timedelta(0))

    await pq.qm.queries.enqueue("prio_ep", b"x", priority=42)

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    assert seen_priorities == [42, 42]


async def test_retry_preserves_headers() -> None:
    """Headers survive retry — UPDATE keeps the row intact."""
    pq = PgQueuer.in_memory()
    seen_headers: list[dict[str, Any] | None] = []

    @pq.entrypoint("headers_ep")
    async def handler(job: Job) -> None:
        seen_headers.append(job.headers)
        if job.attempts == 0:
            raise RetryRequested(delay=timedelta(0))

    await pq.qm.queries.enqueue("headers_ep", b"x", priority=0, headers={"trace_id": "abc123"})

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    assert len(seen_headers) == 2
    for h in seen_headers:
        assert h is not None
        assert h["trace_id"] == "abc123"


async def test_multiple_jobs_only_one_retries() -> None:
    """Retrying one job does not affect other jobs in the same batch."""
    pq = PgQueuer.in_memory()
    results: dict[int, str] = {}

    @pq.entrypoint("multi_ep")
    async def handler(job: Job) -> None:
        payload = job.payload.decode() if job.payload else ""
        if payload == "retry-me" and job.attempts == 0:
            raise RetryRequested(delay=timedelta(0))
        results[job.id] = f"{payload}-attempt-{job.attempts}"

    await pq.qm.queries.enqueue("multi_ep", b"ok-job", priority=0)
    await pq.qm.queries.enqueue("multi_ep", b"retry-me", priority=0)
    await pq.qm.queries.enqueue("multi_ep", b"another-ok", priority=0)

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    # All three jobs completed
    assert len(results) == 3

    payloads = set(results.values())
    assert "ok-job-attempt-0" in payloads
    assert "another-ok-attempt-0" in payloads
    assert "retry-me-attempt-1" in payloads

    assert await pq.qm.queries.queue_size() == []


async def test_inmemory_retry_job_nonexistent_is_noop(queries: InMemoryQueries) -> None:
    """Calling retry_job on a nonexistent job is a silent no-op."""
    fake_job = Job.model_validate(
        {
            "id": JobId(99999),
            "priority": 0,
            "created": "2024-01-01T00:00:00Z",
            "updated": "2024-01-01T00:00:00Z",
            "heartbeat": "2024-01-01T00:00:00Z",
            "execute_after": "2024-01-01T00:00:00Z",
            "status": "picked",
            "entrypoint": QueueEntrypoint("ghost"),
            "payload": None,
            "attempts": 0,
            "queue_manager_id": None,
            "headers": None,
        }
    )
    # Should not raise
    await queries.retry_job(fake_job, timedelta(0), None)

    # No log entries written
    logs = await queries.queue_log()
    assert len(logs) == 0


# ---------------------------------------------------------------------------
# Edge cases — DatabaseRetryEntrypointExecutor
# ---------------------------------------------------------------------------


async def test_database_retry_executor_max_attempts_zero() -> None:
    """With max_attempts=0, the very first exception is immediately terminal."""
    pq = PgQueuer.in_memory()

    @pq.entrypoint(
        "zero_ep",
        executor_factory=lambda params: DatabaseRetryEntrypointExecutor(
            parameters=params,
            max_attempts=0,
            initial_delay=timedelta(0),
        ),
    )
    async def handler(job: Job) -> None:
        raise ValueError("fail immediately")

    await pq.qm.queries.enqueue("zero_ep", b"x", priority=0)

    await pq.qm.run(
        batch_size=10,
        mode=QueueExecutionMode.drain,
        max_concurrent_tasks=100,
        dequeue_timeout=timedelta(seconds=1),
    )

    logs = await pq.qm.queries.queue_log()
    ep_logs = [log for log in logs if log.entrypoint == "zero_ep"]

    # No retries — straight to terminal exception
    retry_logs = [log for log in ep_logs if log.status == "queued" and log.traceback is not None]
    assert len(retry_logs) == 0

    exception_logs = [log for log in ep_logs if log.status == "exception"]
    assert len(exception_logs) == 1


async def test_database_retry_executor_chains_cause() -> None:
    """The RetryRequested raised by the executor preserves the original exception as __cause__."""
    pq = PgQueuer.in_memory()
    captured_cause: list[BaseException | None] = []

    @pq.entrypoint("cause_ep")
    async def handler(job: Job) -> None:
        # On attempt 1, the RetryRequested from the executor will have been
        # caught by qm._dispatch, so we can't inspect it there. Instead,
        # test the executor directly.
        pass

    # Test the executor in isolation
    executor = DatabaseRetryEntrypointExecutor(
        parameters=EntrypointExecutorParameters(
            concurrency_limit=0,
            func=handler,
        ),
        max_attempts=5,
        initial_delay=timedelta(0),
    )

    original = ValueError("the root cause")

    fake_job = Job.model_validate(
        {
            "id": JobId(1),
            "priority": 0,
            "created": "2024-01-01T00:00:00Z",
            "updated": "2024-01-01T00:00:00Z",
            "heartbeat": "2024-01-01T00:00:00Z",
            "execute_after": "2024-01-01T00:00:00Z",
            "status": "picked",
            "entrypoint": QueueEntrypoint("cause_ep"),
            "payload": None,
            "attempts": 0,
            "queue_manager_id": None,
            "headers": None,
        }
    )

    # Monkey-patch the executor's func to raise
    async def failing_func(job: Job) -> None:
        raise original

    executor.parameters.func = failing_func

    try:
        await executor.execute(fake_job, Context(cancellation=anyio.CancelScope()))
    except RetryRequested as e:
        captured_cause.append(e.__cause__)

    assert len(captured_cause) == 1
    assert captured_cause[0] is original


async def test_retry_with_delay_defers_dequeue_postgres(apgdriver: AsyncpgDriver) -> None:
    q = Queries(apgdriver)
    await q.enqueue("ep", b"x", priority=0)
    ep_params = {QueueEntrypoint("ep"): EntrypointExecutionParameter(0)}
    qm_id = QueueManagerId(uuid.uuid4())
    (job,) = await q.dequeue(10, ep_params, qm_id, None, timedelta(seconds=30))

    await q.retry_job(job, timedelta(hours=1), None)

    assert await q.dequeue(10, ep_params, qm_id, None, timedelta(seconds=30)) == []
    assert [(s.status, s.count) for s in await q.queue_size()] == [("queued", 1)]


async def test_database_retry_executor_retries_an_exception_that_cannot_print(
    queries: InMemoryQueries,
) -> None:
    class UnprintableError(Exception):
        def __str__(self) -> str:
            raise AttributeError("no such field")

    pgq = PgQueuer(queries.driver, queries=queries)
    attempts: list[int] = []

    def executor(params: EntrypointExecutorParameters) -> DatabaseRetryEntrypointExecutor:
        return DatabaseRetryEntrypointExecutor(params, initial_delay=timedelta(0))

    @pgq.entrypoint("ep", executor_factory=executor)
    async def handler(job: Job) -> None:
        attempts.append(job.attempts)
        if not job.attempts:
            raise UnprintableError

    await queries.enqueue("ep", None)
    async with asyncio.timeout(5):
        await pgq.qm.run(mode=QueueExecutionMode.drain)

    assert attempts == [0, 1]
