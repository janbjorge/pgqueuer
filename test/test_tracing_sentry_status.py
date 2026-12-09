"""Status and control-flow contract for ``SentryTracing.trace_process``."""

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


def _make_job(headers: dict[str, Any] | None) -> Job:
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


def _status(spans: list[dict[str, Any]]) -> str:
    sentry_sdk.flush()
    consumer = [s for s in spans if s.get("name") == "queue_consumer_transaction"]
    assert len(consumer) == 1, [s.get("name") for s in spans]
    status = consumer[0]["status"]
    assert isinstance(status, str)
    return status


async def test_status_ok_on_success(spans: list[dict[str, Any]]) -> None:
    tracing = SentryTracing()
    (headers,) = list(tracing.trace_publish(["say_hello"]))
    async with tracing.trace_process(_make_job(headers)):
        pass
    assert _status(spans) == "ok"


async def test_status_error_and_exception_propagates(
    spans: list[dict[str, Any]],
) -> None:
    tracing = SentryTracing()
    (headers,) = list(tracing.trace_publish(["say_hello"]))

    with pytest.raises(ValueError, match="boom"):
        async with tracing.trace_process(_make_job(headers)):
            raise ValueError("boom")

    assert _status(spans) == "error"
