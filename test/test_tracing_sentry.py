"""Behavioral coverage for the Sentry tracing adapter."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import pytest
import sentry_sdk
from sentry_sdk.transport import Transport

from pgqueuer.adapters.tracing.sentry import SentryTracing
from pgqueuer.domain.models import Job
from pgqueuer.domain.types import JobId, QueueEntrypoint, QueueManagerId


def _make_job(headers: dict[str, Any] | None, *, entrypoint: str = "say_hello") -> Job:
    now = datetime.now(UTC)
    return Job(
        id=JobId(1),
        priority=0,
        created=now,
        updated=now,
        heartbeat=now,
        execute_after=now,
        status="queued",
        entrypoint=QueueEntrypoint(entrypoint),
        payload=b"hello",
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        headers=headers,
    )


class _RecordingTransport(Transport):
    def __init__(self) -> None:
        self.spans: list[dict[str, Any]] = []

    def capture_envelope(self, envelope: Any) -> None:
        for item in envelope.items:
            if item.type == "span":
                self.spans.extend(item.payload.json["items"])


@pytest.fixture
def spans() -> Iterator[list[dict[str, Any]]]:
    transport = _RecordingTransport()
    previous = sentry_sdk.get_global_scope().client
    sentry_sdk.init(
        dsn="https://public@example.com/1",
        traces_sample_rate=1.0,
        transport=transport,
    )
    try:
        yield transport.spans
    finally:
        sentry_sdk.get_global_scope().set_client(previous)


def _attr(span: dict[str, Any], key: str) -> Any:
    return span["attributes"][key]["value"]


def _consumer(spans: list[dict[str, Any]]) -> dict[str, Any]:
    sentry_sdk.flush()
    matches = [s for s in spans if s.get("name") == "queue_consumer_transaction"]
    assert len(matches) == 1, [s.get("name") for s in spans]
    return matches[0]


def test_publish_injects_sentry_headers(spans: list[dict[str, Any]]) -> None:
    (headers,) = list(SentryTracing().trace_publish(["say_hello"]))
    sentry = headers["sentry"]
    assert isinstance(sentry, dict)
    assert set(sentry) == {"sentry-trace", "baggage"}
    # sentry-trace = "{trace_id}-{span_id}-{sampled}"; trace_id is 16 bytes hex.
    assert len(sentry["sentry-trace"].split("-")[0]) == 32  # ty: ignore[invalid-argument-type, missing-attribute]


def test_publish_emits_one_span_per_entrypoint(spans: list[dict[str, Any]]) -> None:
    headers = list(SentryTracing().trace_publish(["a", "b", "c"]))
    assert len(headers) == 3
    sentry_sdk.flush()
    publish_spans = [s for s in spans if _attr(s, "sentry.op") == "queue.publish"]
    span_destinations = [_attr(s, "messaging.destination.name") for s in publish_spans]
    assert span_destinations == ["a", "b", "c"]


async def test_consumer_continues_producer_trace(spans: list[dict[str, Any]]) -> None:
    tracing = SentryTracing()
    (headers,) = list(tracing.trace_publish(["say_hello"]))
    sentry = headers["sentry"]
    assert isinstance(sentry, dict)
    publish_trace_id = sentry["sentry-trace"].split("-")[0]  # ty: ignore[invalid-argument-type, missing-attribute]

    async with tracing.trace_process(_make_job(headers)):
        pass

    assert _consumer(spans)["trace_id"] == publish_trace_id


async def test_consumer_records_job_metadata(spans: list[dict[str, Any]]) -> None:
    tracing = SentryTracing()
    (headers,) = list(tracing.trace_publish(["say_hello"]))
    job = _make_job(headers)

    async with tracing.trace_process(job):
        pass

    sentry_sdk.flush()
    (span,) = [s for s in spans if _attr(s, "sentry.op") == "queue.process"]
    assert _attr(span, "messaging.message.id") == job.id
    assert _attr(span, "messaging.destination.name") == job.entrypoint
    assert _attr(span, "messaging.message.body.size") == len(job.payload or b"")


async def test_process_is_noop_without_sentry_key(spans: list[dict[str, Any]]) -> None:
    async with SentryTracing().trace_process(_make_job({"otel": {"traceparent": "x"}})):
        pass
    sentry_sdk.flush()
    assert not [s for s in spans if s.get("name") == "queue_consumer_transaction"]
