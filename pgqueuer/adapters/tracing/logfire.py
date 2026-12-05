from __future__ import annotations

import functools
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager

from pgqueuer.domain.models import Job
from pgqueuer.ports.tracing import TracingProtocol


# The tracer calls this per publish and per job, and a failed import is slow.
@functools.cache
def has_logfire() -> bool:
    """Return True if Python can import the Logfire SDK."""
    try:
        import logfire.propagate  # noqa: F401 - the import is the check
    except ImportError:
        return False
    return True


class LogfireTracing(TracingProtocol):
    def trace_publish(self, entrypoints: list[str]) -> Generator[dict[str, object], None, None]:
        if not has_logfire():
            # One header per entrypoint: merge_tracing_headers zips against
            # the entrypoint list with strict=True.
            for _ in entrypoints:
                yield {}
            return

        import logfire.propagate

        with logfire.span("Enqueue"):
            for entrypoint in entrypoints:
                with logfire.span("Enqueued: {entrypoint=}", entrypoint=entrypoint):
                    yield {"logfire": dict(logfire.propagate.get_context())}

    @asynccontextmanager
    async def trace_process(self, job: Job) -> AsyncGenerator[None, None]:
        """Wrap consumer processing of *job* in a Logfire span when SDK + headers present."""
        if not has_logfire() or job.headers is None:
            yield
            return

        if not (log_fire_headers := job.logfire_headers()):
            yield
            return

        import logfire.propagate

        with (
            logfire.propagate.attach_context(log_fire_headers),
            logfire.span(
                "Processing job: {job_id=}",
                job_id=job.id,
                entrypoint=job.entrypoint,
                payload_size=len(job.payload or b""),
            ),
        ):
            yield
