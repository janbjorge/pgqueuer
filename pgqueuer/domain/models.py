from __future__ import annotations

import contextlib
import dataclasses
import traceback
from collections.abc import MutableMapping
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal, NamedTuple, cast

import anyio
from pydantic import AwareDatetime, BaseModel, BeforeValidator, Field, RootModel, field_validator
from pydantic_core import from_json

from pgqueuer.domain.payload import PayloadModel, decode_payload
from pgqueuer.domain.types import (
    EVENT_TYPES,
    JOB_STATUS,
    OPERATIONS,
    Channel,
    CronEntrypoint,
    CronExpression,
    HealthCheckId,
    JobId,
    QueueEntrypoint,
    QueueManagerId,
    ScheduleId,
    Slot,
)


def utc_now() -> datetime:
    """Return the current time in UTC."""
    return datetime.now(UTC)


class Event(BaseModel):
    """Base NOTIFY event. ``received_at`` is stamped on validation."""

    channel: Channel
    sent_at: AwareDatetime
    type: EVENT_TYPES
    received_at: AwareDatetime = Field(
        init=False,
        default_factory=lambda: datetime.now(
            tz=UTC,
        ),
    )

    @property
    def latency(self) -> timedelta:
        """``received_at - sent_at``."""
        return self.received_at - self.sent_at


class TableChangedEvent(Event):
    """Row-level change on the queue table."""

    # The Literal is AnyEvent's discriminator; no code assigns `type` after parsing.
    type: Literal["table_changed_event"]  # ty: ignore[incompatible-mutable-override]
    operation: OPERATIONS
    table: str


class CancellationEvent(Event):
    """Request cancellation of *ids*."""

    # The Literal is AnyEvent's discriminator; no code assigns `type` after parsing.
    type: Literal["cancellation_event"]  # ty: ignore[incompatible-mutable-override]
    ids: list[JobId]


class HealthCheckEvent(Event):
    """Echo response for a health-check probe; ``id`` matches the originating probe."""

    id: HealthCheckId
    # The Literal is AnyEvent's discriminator; no code assigns `type` after parsing.
    type: Literal["health_check_event"]  # ty: ignore[incompatible-mutable-override]


class AnyEvent(
    RootModel[
        Annotated[
            TableChangedEvent | CancellationEvent | HealthCheckEvent,
            Field(discriminator="type"),
        ]
    ]
): ...


def parse_headers(value: object) -> dict[str, object] | None:
    """Return the job headers, or None for a value that is not a JSON object.

    asyncpg returns jsonb as text, and psycopg returns it as parsed data.
    So a JSON string from psycopg is text that can fail to parse.
    """
    if isinstance(value, (str, bytes)):
        with contextlib.suppress(ValueError):
            value = from_json(value)
    return cast("dict[str, object]", value) if isinstance(value, dict) else None


class Job(BaseModel):
    """A queued or in-flight job row.

    ``slot`` is the capacity seat held while picked under a ``concurrency_limit``;
    None for unlimited entrypoints and for rows not currently picked.
    ``cancel_requested`` is the time a cancel found the job picked.
    """

    id: JobId
    priority: int
    created: AwareDatetime
    updated: AwareDatetime
    heartbeat: AwareDatetime
    execute_after: AwareDatetime
    status: JOB_STATUS
    entrypoint: QueueEntrypoint
    payload: bytes | None
    attempts: int = 0
    queue_manager_id: QueueManagerId | None
    slot: Slot | None = None
    cancel_requested: AwareDatetime | None = None
    headers: Annotated[dict[str, object] | None, BeforeValidator(parse_headers)]

    def payload_as(self, model: type[PayloadModel]) -> PayloadModel:
        """Return the payload validated as JSON for *model*.

        The call raises ValueError when the payload is None or does not validate.
        """
        return decode_payload(self.payload, model)

    def header_section(self, key: str) -> dict[str, object] | None:
        """Return the nested header dict under *key*, or None when absent or not a dict."""
        section = None if self.headers is None else self.headers.get(key)
        return cast("dict[str, object]", section) if isinstance(section, dict) else None

    def logfire_headers(self) -> dict[str, object] | None:
        """Return the ``logfire`` sub-dict from job headers, or None."""
        return self.header_section("logfire")

    def sentry_headers(self) -> dict[str, object] | None:
        """Return the ``sentry`` sub-dict from job headers, or None."""
        return self.header_section("sentry")

    def otel_headers(self) -> dict[str, object] | None:
        """Return the ``otel`` W3C propagation sub-dict from job headers, or None."""
        return self.header_section("otel")


class Log(BaseModel):
    """Represents a job status log entry recording a state transition."""

    created: AwareDatetime
    job_id: JobId
    status: JOB_STATUS
    priority: int
    entrypoint: QueueEntrypoint
    traceback: Annotated[TracebackRecord | None, BeforeValidator(parse_headers)]
    aggregated: bool


class JobStatusRow(BaseModel):
    """One ``(job_id, status)`` pair from a job-status lookup."""

    job_id: JobId
    status: JOB_STATUS


class QueueStatistics(BaseModel):
    """Per-(entrypoint, priority, status) job count snapshot."""

    count: int
    entrypoint: QueueEntrypoint
    priority: int
    status: JOB_STATUS


class LogStatistics(BaseModel):
    """Per-(entrypoint, priority, status) processing counts bucketed by second."""

    count: int
    created: AwareDatetime
    entrypoint: QueueEntrypoint
    priority: int
    status: JOB_STATUS


@dataclasses.dataclass
class Context:
    """Runtime context shared across components.

    Attributes:
        cancellation: The root CancelScope controlling shutdown of running tasks.
        resources: A mutable mapping for user-provided, pre-initialized shared
            resources (e.g. DB pools, HTTP clients, ML models, caches). Always a
            mapping; never None. Users can mutate this at runtime if needed.
    """

    cancellation: anyio.CancelScope
    resources: MutableMapping[str, object] = dataclasses.field(default_factory=dict)


@dataclasses.dataclass
class ScheduleContext:
    """Runtime context for scheduled tasks, mirroring Context for queue jobs.

    Attributes:
        resources: A mutable mapping for user-provided, pre-initialized shared
            resources (e.g. DB pools, HTTP clients, ML models, caches). Always a
            mapping; never None. Users can mutate this at runtime if needed.
    """

    resources: MutableMapping[str, object] = dataclasses.field(default_factory=dict)


class CronExpressionEntrypoint(NamedTuple):
    entrypoint: CronEntrypoint
    expression: CronExpression


class Schedule(BaseModel):
    id: ScheduleId
    expression: CronExpression
    heartbeat: AwareDatetime
    created: AwareDatetime
    updated: AwareDatetime
    next_run: AwareDatetime
    last_run: AwareDatetime | None = None
    status: JOB_STATUS
    entrypoint: CronEntrypoint


class QueueAgeStats(BaseModel):
    """Per-entrypoint backlog age for queued jobs."""

    entrypoint: QueueEntrypoint
    queued_count: int
    oldest_created: AwareDatetime
    oldest_age_seconds: float
    avg_age_seconds: float


class JobDurationStats(BaseModel):
    """Per-entrypoint execution-duration percentiles derived from log transitions."""

    entrypoint: QueueEntrypoint
    completed: int
    p50_seconds: float
    p95_seconds: float
    p99_seconds: float
    max_seconds: float


class ThroughputStats(BaseModel):
    """Total processed jobs per (entrypoint, status) over a time window."""

    entrypoint: QueueEntrypoint
    status: JOB_STATUS
    total_count: int


class ThroughputBucket(BaseModel):
    """Processed-job count for one (entrypoint, status) in one time bucket."""

    bucket: AwareDatetime
    entrypoint: QueueEntrypoint
    status: JOB_STATUS
    count: int


class ActiveWorker(BaseModel):
    """A queue manager currently holding picked jobs."""

    queue_manager_id: QueueManagerId
    active_jobs: int
    oldest_heartbeat: AwareDatetime
    newest_heartbeat: AwareDatetime
    entrypoints: list[QueueEntrypoint]


class StaleJob(BaseModel):
    """A picked job whose heartbeat is older than the staleness threshold."""

    id: JobId
    priority: int
    queue_manager_id: QueueManagerId | None
    created: AwareDatetime
    updated: AwareDatetime
    heartbeat: AwareDatetime
    execute_after: AwareDatetime
    status: JOB_STATUS
    entrypoint: QueueEntrypoint
    seconds_since_heartbeat: float


class TableInfo(BaseModel):
    """Size and persistence mode of one PgQueuer table."""

    table_name: str
    persistence: str
    estimated_rows: int
    total_size: str


class EntrypointStat(BaseModel):
    """Combined per-entrypoint health row: depth, latency, durations, failure rate."""

    entrypoint: QueueEntrypoint
    queued: int
    picked: int
    oldest_age_seconds: float | None
    p50_seconds: float | None
    p95_seconds: float | None
    p99_seconds: float | None
    completed: int
    failure_rate: float | None
    sparkline: list[int]


class OverviewSnapshot(BaseModel):
    """Headline numbers for the dashboard overview."""

    queued_total: int
    picked_total: int
    failed_total: int
    active_workers: int
    oldest_queued_age_seconds: float | None
    exceptions_recent: int
    failed_recent: int = 0


def safe_str(exc: BaseException) -> str:
    """Return str(exc); user code can make it raise, and a failed job must still be handled."""
    try:
        return str(exc)
    except Exception:  # noqa: BLE001
        return "<exception str() failed>"


def safe_traceback(exc: BaseException) -> str:
    """Return the formatted traceback, or only its frames when *exc* cannot be formatted."""
    try:
        return "".join(traceback.format_exception(exc))
    except Exception:  # noqa: BLE001
        return "".join(traceback.format_tb(exc.__traceback__)) + "<exception format failed>"


class TracebackRecord(BaseModel):
    job_id: JobId
    timestamp: datetime
    exception_type: str
    exception_message: str
    traceback: str
    additional_context: dict[str, object] | None

    @field_validator("exception_message", "traceback", "additional_context", mode="after")
    @classmethod
    def escape_nul(cls, value: object) -> object:
        """Spell out NUL and lone surrogates in strings, also in nested dicts, lists, and tuples.

        PostgreSQL jsonb does not accept NUL, and UTF-8 cannot encode a lone surrogate.
        Either one in a record fails the whole log write.
        """
        if isinstance(value, str):
            escaped = value.replace("\x00", "\\x00")
            return escaped.encode("utf-8", "backslashreplace").decode("utf-8")
        if isinstance(value, dict):
            return {cls.escape_nul(key): cls.escape_nul(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            items = (cls.escape_nul(item) for item in value)
            # ty reads list(...) on an isinstance-narrowed list as taking only Never items.
            return type(value)(items)  # ty: ignore[invalid-argument-type]
        return value

    @classmethod
    def from_exception(
        cls,
        exc: BaseException,
        job_id: JobId,
        additional_context: dict[str, object] | None = None,
    ) -> TracebackRecord:
        return cls(
            job_id=job_id,
            timestamp=utc_now(),
            exception_type=exc.__class__.__name__,
            exception_message=safe_str(exc),
            traceback=safe_traceback(exc),
            additional_context=additional_context,
        )
