from __future__ import annotations

import functools
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager

from pgqueuer.domain.models import Job
from pgqueuer.ports.tracing import TracingProtocol


# The tracer calls this per publish and per job, and a failed import is slow.
@functools.cache
def has_sentry() -> bool:
    """Return True if Python can import the Sentry SDK."""
    try:
        import sentry_sdk  # noqa: F401 - the import is the check
    except ImportError:
        return False
    return True


class SentryTracing(TracingProtocol):
    def trace_publish(self, entrypoints: list[str]) -> Generator[dict[str, object], None, None]:
        if not has_sentry():
            # One header per entrypoint: merge_tracing_headers zips against
            # the entrypoint list with strict=True.
            for _ in entrypoints:
                yield {}
            return

        import sentry_sdk

        with sentry_sdk.start_span(
            name="queue_producer_transaction",
            attributes={"sentry.op": "function"},
        ) as transaction:
            for entrypoint in entrypoints:
                with sentry_sdk.start_span(
                    name="queue_producer",
                    attributes={
                        "sentry.op": "queue.publish",
                        "messaging.destination.name": entrypoint,
                    },
                ):
                    yield {
                        "sentry": {
                            "sentry-trace": sentry_sdk.get_traceparent(),
                            "baggage": sentry_sdk.get_baggage(),
                        }
                    }
            transaction.status = "ok"

    @asynccontextmanager
    async def trace_process(self, job: Job) -> AsyncGenerator[None, None]:
        """Wrap consumer processing of *job* in a Sentry segment + span."""
        if not has_sentry() or job.headers is None:
            yield
            return

        if not (sentry_trace_headers := job.sentry_headers()):
            yield
            return

        import sentry_sdk

        with sentry_sdk.isolation_scope():
            sentry_sdk.continue_trace(sentry_trace_headers)
            with (
                sentry_sdk.start_span(
                    name="queue_consumer_transaction",
                    attributes={"sentry.op": "function"},
                    parent_span=None,
                ) as transaction,
                sentry_sdk.start_span(
                    name="queue_consumer",
                    attributes={
                        "sentry.op": "queue.process",
                        "messaging.message.id": job.id,
                        "messaging.destination.name": job.entrypoint,
                        "messaging.message.body.size": len(job.payload or b""),
                        "messaging.message.receive.latency": round(
                            (job.updated - job.created).total_seconds() * 1000
                        ),
                    },
                ),
            ):
                try:
                    yield
                    transaction.status = "ok"
                except Exception:
                    transaction.status = "error"
                    raise
