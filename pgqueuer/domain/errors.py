from __future__ import annotations

from datetime import timedelta

from pgqueuer.domain.types import ColumnName, SqlType, TableName


class PgqException(Exception):  # noqa: N818 - public API name
    """Base class for all exceptions raised by PgQueuer."""


class RetryException(PgqException):
    """Exception raised for retry-related errors in PgQueuer."""


class RetryRequested(RetryException):
    """Raise inside a job handler to request a database-level retry.

    Instead of marking the job as a terminal failure, the job is re-queued
    with status 'queued', a bumped execute_after, and incremented attempts.

    Attributes:
        delay: Time to wait before the next attempt, kept between zero and 100 years.
        reason: Optional human-readable explanation for the retry.
    """

    def __init__(
        self,
        delay: timedelta = timedelta(0),
        reason: str | None = None,
    ) -> None:
        super().__init__(reason or "Retry requested")
        # The worker repeats a failed retry write, so a value that no write accepts never ends.
        self.delay = min(max(delay, timedelta(0)), timedelta(days=36500))
        self.reason = None if reason is None else str(reason)


def retry_request(exc: BaseException) -> RetryRequested | None:
    """Return the retry *exc* asks for, or ``None``.

    That is *exc* itself, or, for an exception group made only of retries (such as
    a TaskGroup whose children raised RetryRequested), the one with the longest delay.
    """
    if isinstance(exc, RetryRequested):
        return exc
    if isinstance(exc, BaseExceptionGroup):
        found = [retry_request(inner) for inner in exc.exceptions]
        retries = [retry for retry in found if retry is not None]
        if retries and len(retries) == len(found):
            return max(retries, key=lambda retry: retry.delay)
    return None


class DuplicateJobError(PgqException):
    """Raised when enqueue violates a deduplication constraint."""

    def __init__(self, dedupe_key: list[str | None]) -> None:
        super().__init__(dedupe_key)
        self.dedupe_key = dedupe_key

    def __str__(self) -> str:
        keys = [repr(key) for key in self.dedupe_key if key is not None]
        if not keys:
            return "A different job holds the dedupe key of a job to requeue."
        shown = ", ".join(keys[:10]) + (", ..." if len(keys) > 10 else "")
        return (
            "At least one dedupe key in the call is already in use or is repeated. "
            f"Keys in the call: {shown}. "
            "To skip such jobs, enqueue with on_conflict='skip'."
        )


class FailingListenerError(PgqException):
    """Raised when a listener fails to process a job."""


class SchemaDriftError(PgqException):
    """Raised when an upgrade meets a schema change it cannot safely convert."""

    def __init__(
        self,
        *,
        table: TableName,
        column: ColumnName,
        installed: SqlType,
        declared: SqlType,
    ) -> None:
        super().__init__(
            f"{table}.{column} is {installed} in the database but declared {declared}; "
            "no supported conversion. Alter the column by hand, then re-run upgrade."
        )
        self.table = table
        self.column = column
        self.installed = installed
        self.declared = declared
