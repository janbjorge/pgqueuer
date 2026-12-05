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

        with sentry_sdk.start_transaction(
            op="function",
            name="queue_producer_transaction",
        ) as transaction:
            for entrypoint in entrypoints:
                with sentry_sdk.start_span(
                    op="queue.publish",
                    name="queue_producer",
                ) as span:
                    span.set_data("messaging.destination.name", entrypoint)
                    yield {
                        "sentry": {
                            "sentry-trace": sentry_sdk.get_traceparent(),
                            "baggage": sentry_sdk.get_baggage(),
                        }
                    }
            transaction.set_status("ok")

    @asynccontextmanager
    async def trace_process(self, job: Job) -> AsyncGenerator[None, None]:
        """Wrap consumer processing of *job* in a Sentry transaction + span."""
        if not has_sentry() or job.headers is None:
            yield
            return

        if not (sentry_trace_headers := job.sentry_headers()):
            yield
            return

        import sentry_sdk

        with (
            sentry_sdk.start_transaction(
                sentry_sdk.continue_trace(
                    sentry_trace_headers,
                    op="function",
                    name="queue_consumer_transaction",
                )
            ) as transaction,
            sentry_sdk.start_span(
                op="queue.process",
                name="queue_consumer",
            ) as span,
        ):
            span.set_data(
                "messaging.message.id",
                job.id,
            )
            span.set_data(
                "messaging.destination.name",
                job.entrypoint,
            )
            span.set_data(
                "messaging.message.body.size",
                len(job.payload or b""),
            )
            span.set_data(
                "messaging.message.receive.latency",
                round((job.updated - job.created).total_seconds() * 1000),
            )

            try:
                yield
                transaction.set_status("ok")
            except Exception:
                transaction.set_status("internal_error")
                raise
