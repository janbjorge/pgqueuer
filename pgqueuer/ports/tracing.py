"""Port protocol for tracing operations."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import AbstractAsyncContextManager
from typing import Protocol, runtime_checkable

from pgqueuer.domain.models import Job


class TracingProtocol(Protocol):
    """Tracing operations for queue producer and consumer paths."""

    def trace_publish(self, entrypoints: list[str]) -> Generator[dict[str, object], None, None]:
        """Yield one tracing-header dict per entrypoint, in input order."""
        ...

    def trace_process(self, job: Job) -> AbstractAsyncContextManager[None]:
        """Wrap consumer processing of *job* in a tracing span."""
        ...


@runtime_checkable
class TracedRepository(Protocol):
    """Repository that carries its own tracer."""

    tracer: TracingProtocol | None
