"""Graceful degradation of the Sentry/Logfire tracing adapters when the SDK is absent."""

from __future__ import annotations

import sys
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest

from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.adapters.tracing.logfire import LogfireTracing, has_logfire
from pgqueuer.adapters.tracing.sentry import SentryTracing, has_sentry
from pgqueuer.domain.models import Job
from pgqueuer.domain.types import JobId, QueueEntrypoint, QueueManagerId


@pytest.fixture(autouse=True)
def clear_sdk_check_caches() -> Iterator[None]:
    """Clear the cached SDK checks around each test, so no result leaks between tests."""
    has_logfire.cache_clear()
    has_sentry.cache_clear()
    yield
    has_logfire.cache_clear()
    has_sentry.cache_clear()


def _make_job(headers: dict[str, Any]) -> Job:
    now = datetime.now(UTC)
    return Job(
        id=JobId(1),
        priority=0,
        created=now,
        updated=now,
        heartbeat=now,
        execute_after=now,
        status="queued",
        entrypoint=QueueEntrypoint("say_hello"),
        payload=b"hello",
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        headers=headers,
    )


def test_sentry_publish_yields_one_header_per_entrypoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "sentry_sdk", None)
    assert list(SentryTracing().trace_publish(["a", "b"])) == [{}, {}]


def test_logfire_publish_yields_one_header_per_entrypoint(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "logfire", None)
    assert list(LogfireTracing().trace_publish(["a", "b"])) == [{}, {}]


async def test_sentry_batch_enqueue_does_not_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without this, merge_tracing_headers' strict zip raises on batch enqueue."""
    monkeypatch.setitem(sys.modules, "sentry_sdk", None)
    queries = InMemoryQueries(driver=InMemoryDriver(), tracer=SentryTracing())
    ids = await queries.enqueue(["a", "b", "c"], [None, None, None], [0, 0, 0])
    assert len(ids) == 3


async def test_logfire_batch_enqueue_does_not_crash(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without this, merge_tracing_headers' strict zip raises on batch enqueue."""
    monkeypatch.setitem(sys.modules, "logfire", None)
    queries = InMemoryQueries(driver=InMemoryDriver(), tracer=LogfireTracing())
    ids = await queries.enqueue(["a", "b", "c"], [None, None, None], [0, 0, 0])
    assert len(ids) == 3


async def test_sentry_process_yields_without_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "sentry_sdk", None)
    ran = False
    async with SentryTracing().trace_process(_make_job({"sentry": {"sentry-trace": "x"}})):
        ran = True
    assert ran


async def test_logfire_process_yields_without_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "logfire", None)
    ran = False
    async with LogfireTracing().trace_process(_make_job({"logfire": {"traceparent": "x"}})):
        ran = True
    assert ran


def test_sentry_check_keeps_its_result_until_cache_clear(monkeypatch: pytest.MonkeyPatch) -> None:
    """has_sentry() keeps its first result until cache_clear()."""
    pytest.importorskip("sentry_sdk")
    assert has_sentry()
    monkeypatch.setitem(sys.modules, "sentry_sdk", None)
    assert has_sentry()
    has_sentry.cache_clear()
    assert not has_sentry()
