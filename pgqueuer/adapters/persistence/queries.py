from __future__ import annotations

import asyncio
import dataclasses
import logging
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from datetime import timedelta
from typing import TYPE_CHECKING, Literal, overload

if TYPE_CHECKING:
    import asyncpg
    import psycopg

from typing import assert_never

from pydantic_core import to_json

from pgqueuer.adapters.drivers.asyncpg import AsyncpgDriver, AsyncpgPoolDriver
from pgqueuer.adapters.drivers.psycopg import PsycopgDriver
from pgqueuer.adapters.persistence import (
    qb,
    query_helpers,
    schema_inspect,
    schema_plan,
    sqlstate,
)
from pgqueuer.adapters.persistence.query_helpers import cell, merge_tracing_headers
from pgqueuer.domain import errors, models, types
from pgqueuer.domain.schema import model as models_schema
from pgqueuer.domain.schema.declaration import target
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import CronEntrypoint, HealthCheckId, QueueEntrypoint, QueueManagerId
from pgqueuer.ports import tracing
from pgqueuer.ports.driver import Driver, ListenerRemover, NotifyCallback, SyncDriver
from pgqueuer.ports.repository import EntrypointExecutionParameter
from pgqueuer.ports.tracing import TracingProtocol


def is_unique_violation(exc: Exception) -> bool:
    """Return True if *exc* is a unique-constraint violation from the driver."""
    return sqlstate.is_unique_violation(exc)


@contextmanager
def raising_duplicate_job(dedupe_key: list[str | None]) -> Iterator[None]:
    try:
        yield
    except Exception as e:
        if is_unique_violation(e):
            raise errors.DuplicateJobError(dedupe_key) from e
        raise


def lost_capacity_slot_race(exc: Exception, slot_index: str) -> bool:
    """Return True if a concurrent dequeue took the capacity slot this claim wanted.

    The loser sees a unique violation on *slot_index*, or a deadlock when
    several limited entrypoints in one batch make two dequeues cross each
    other. Other unique violations are not a lost slot and must propagate.
    """
    if sqlstate.is_deadlock_detected(exc):
        return True
    return sqlstate.is_unique_violation(exc) and sqlstate.constraint_of(exc) == slot_index


def cancellation_payloads(event: models.CancellationEvent) -> list[str]:
    """Serialize *event* as NOTIFY payloads that each hold as many of its ids as fit."""
    # Each id adds its JSON width and one comma. The first id of a payload has no comma.
    base = len(event.model_copy(update={"ids": []}).model_dump_json().encode()) - 1
    batches: list[list[types.JobId]] = [[]]
    size = base
    for job_id in event.ids:
        width = len(to_json(job_id)) + 1
        # PostgreSQL rejects a NOTIFY payload of 8000 bytes or more.
        if size + width >= 8000:
            batches.append([])
            size = base
        batches[-1].append(job_id)
        size += width
    return [event.model_copy(update={"ids": batch}).model_dump_json() for batch in batches]


@dataclasses.dataclass
class Queries:
    """High-level job-queue operations: schema install/upgrade, enqueue/dequeue, log, stats."""

    driver: Driver

    # Table, channel and schema names. The builders, and every caller holding
    # these queries, read this one object; defaults to the PGQUEUER_* env vars.
    settings: DBSettings = dataclasses.field(default_factory=DBSettings)

    qbe: qb.QueryBuilderEnvironment = dataclasses.field(init=False)
    qbq: qb.QueryQueueBuilder = dataclasses.field(init=False)
    qbs: qb.QuerySchedulerBuilder = dataclasses.field(init=False)

    # Optional injected tracer; falls back to the global ``tracing.TRACER.tracer``.
    tracer: TracingProtocol | None = None

    def __post_init__(self) -> None:
        self.qbe = qb.QueryBuilderEnvironment(self.settings)
        self.qbq = qb.QueryQueueBuilder(self.settings)
        self.qbs = qb.QuerySchedulerBuilder(self.settings)

    @classmethod
    def from_asyncpg_connection(
        cls,
        connection: asyncpg.Connection,
        settings: DBSettings | None = None,
    ) -> Queries:
        """Build Queries over an asyncpg connection."""
        return cls(AsyncpgDriver(connection), settings or DBSettings())

    @classmethod
    def from_asyncpg_pool(
        cls,
        pool: asyncpg.Pool,
        settings: DBSettings | None = None,
    ) -> Queries:
        """Build Queries over an asyncpg pool."""
        return cls(AsyncpgPoolDriver(pool), settings or DBSettings())

    @classmethod
    def from_psycopg_connection(
        cls,
        connection: psycopg.AsyncConnection,
        settings: DBSettings | None = None,
    ) -> Queries:
        """Build Queries over a psycopg async connection (must have autocommit=True)."""
        return cls(PsycopgDriver(connection), settings or DBSettings())

    async def install(
        self,
        create_schema: bool = True,
        durability: qb.Durability | None = None,
    ) -> None:
        """Create the schema (when configured), tables, types, indexes, triggers, and functions.

        *durability* overrides the configured level for this install only.
        """
        await self.driver.execute(
            self.qbe.build_install_query(create_schema=create_schema, durability=durability)
        )

    async def uninstall(self) -> None:
        """Drop every PgQueuer schema object. Destructive.

        Without db_schema, raise PgqException and drop nothing when search_path
        resolves the queue table outside current_schema().
        """
        await schema_inspect.require_current_schema(self.driver, self.qbe.settings)
        await self.driver.execute(self.qbe.build_uninstall_query())

    async def schema_is_installed(self) -> bool:
        """Whether any object this installation declares is already present.

        Partial state counts: an interrupted install leaves the enum behind,
        and :meth:`install` fails on that just as it does on a whole schema.
        """
        live = await schema_inspect.inspect(self.driver, self.qbe.settings)
        return bool(live.tables or live.enums)

    async def plan_upgrade(self, widen_id: bool | None = None) -> models_schema.Plan:
        """What :meth:`upgrade` would do to this database, without doing it.

        *widen_id* overrides the configured ``widen_id`` for this plan only.
        """
        settings = (
            self.qbe.settings
            if widen_id is None
            else self.qbe.settings.model_copy(update={"widen_id": widen_id})
        )
        live = await schema_inspect.inspect(self.driver, settings)
        return schema_plan.plan(live, target(settings), settings)

    async def missing_schema(self) -> models_schema.MissingObjects:
        """Declared objects this database lacks, by name; see :meth:`verify_schema`."""
        live = await schema_inspect.inspect(self.driver, self.qbe.settings)
        return schema_plan.missing(live, target(self.qbe.settings))

    async def verify_schema(self) -> None:
        """Raise RuntimeError naming every declared object a worker cannot run without.

        A missing non-unique index only slows queries, so it is logged as a warning.
        """
        found = await self.missing_schema()
        if found.speed_only:
            logging.getLogger("pgqueuer").warning(
                "Queries run slower until 'pgq upgrade' creates the missing %s.",
                ", ".join(entry.describe() for entry in found.speed_only),
            )
        if found.blocking:
            raise RuntimeError(
                f"The PgQueuer schema is missing "
                f"{', '.join(entry.describe() for entry in found.blocking)}. "
                f"Please run 'pgq upgrade' to ensure all schema changes are applied."
            )

    @asynccontextmanager
    async def schema_lock(self) -> AsyncIterator[None]:
        """Serialize upgrades of this installation against each other.

        Session-scoped, since the statements cannot share a transaction, so it
        only binds one connection: over a pool the statements may land on
        others and escape it. ``pgq upgrade`` uses a single connection.
        """
        key = schema_plan.advisory_key(self.qbe.settings)
        await self.driver.execute("SELECT pg_advisory_lock($1)", key)
        try:
            yield
        finally:
            await self.driver.execute("SELECT pg_advisory_unlock($1)", key)

    async def apply_upgrade(self, widen_id: bool | None = None) -> models_schema.Plan:
        """Converge the installed schema onto the declaration; return what ran.

        One statement per round trip, never batched: ``ALTER TYPE ... ADD
        VALUE`` and the statements using the new label cannot share a
        transaction. Planned inside the lock, so the result is what was applied.
        """
        async with self.schema_lock():
            computed = await self.plan_upgrade(widen_id)
            for statement in computed.statements:
                await self.driver.execute(statement)
        for note in computed.notes:
            logging.getLogger("pgqueuer").warning("%s", note)
        return computed

    async def upgrade(self) -> None:
        """Converge the schema, returning nothing for ``SchemaManagementPort``.

        Use :meth:`apply_upgrade` to see what it did.
        """
        await self.apply_upgrade()

    async def alter_durability(self, durability: qb.Durability | None = None) -> None:
        """Switch table durability to *durability* (default: configured) without data loss.

        Each ALTER runs in its own transaction, so a rewrite locks only its own table.
        A failed run can leave some tables switched. Run it again to finish.
        """
        query = self.qbe.build_unlogged_query()
        rows = await self.driver.fetch(query.sql, *query.args)
        live = {cell(row, "name", str): cell(row, "unlogged", bool) for row in rows}
        for statement in self.qbe.build_alter_durability_query(durability, live):
            await self.driver.execute(statement)

    async def optimize_autovacuum(self) -> None:
        """Apply autovacuum settings."""
        query = self.qbe.build_optimize_autovacuum_query()
        await self.driver.execute(query)

    async def optimize_autovacuum_rollback(self) -> None:
        """Revert autovacuum settings."""
        query = self.qbe.build_optimize_autovacuum_rollback_query()
        await self.driver.execute(query)

    async def table_has_column(self, table: str, column: str) -> bool:
        """Return True if *column* exists on *table*."""
        rows = await self.driver.fetch(
            self.qbe.build_table_has_column_query(),
            table,
            column,
        )
        (row,) = rows
        return cell(row, "exists", bool)

    async def table_has_index(self, table: str, index: str) -> bool:
        """Return True if *index* exists on *table*."""
        rows = await self.driver.fetch(
            self.qbe.build_table_has_index_query(),
            table,
            index,
        )
        (row,) = rows
        return cell(row, "exists", bool)

    async def has_user_defined_enum(self, key: str, enum: str) -> bool:
        """Check if a value exists in a user-defined ENUM type."""
        rows = await self.driver.fetch(self.qbe.build_user_types_query())
        return (key, enum) in {(row["enumlabel"], row["typname"]) for row in rows}

    async def has_table(self, table: str) -> bool:
        rows = await self.driver.fetch(
            self.qbe.build_has_table_query(),
            table,
        )
        (row,) = rows
        return cell(row, "exists", bool)

    async def has_function(self, function: str) -> bool:
        rows = await self.driver.fetch(
            self.qbe.build_has_function_query(),
            function,
        )
        (row,) = rows
        return cell(row, "exists", bool)

    async def has_trigger(self, trigger: str) -> bool:
        rows = await self.driver.fetch(
            self.qbe.build_has_trigger_query(),
            trigger,
        )
        (row,) = rows
        return cell(row, "exists", bool)

    async def dequeue(
        self,
        batch_size: int,
        entrypoints: dict[QueueEntrypoint, EntrypointExecutionParameter],
        queue_manager_id: QueueManagerId,
        global_concurrency_limit: int | None,
        heartbeat_timeout: timedelta,
    ) -> list[models.Job]:
        """Retrieve and update jobs from the queue to be processed.

        Selects jobs that are queued or whose heartbeat has gone stale
        (exceeding heartbeat_timeout), locks them with FOR UPDATE SKIP
        LOCKED, and atomically sets their status to 'picked'.
        """
        if batch_size < 1:
            raise ValueError("Batch size must be greater than or equal to one (1)")

        query = self.qbq.build_dequeue_query(
            batch_size=batch_size,
            entrypoints=list(entrypoints.keys()),
            concurrency_limits=[x.concurrency_limit for x in entrypoints.values()],
            queue_manager_id=queue_manager_id,
            global_concurrency_limit=global_concurrency_limit,
            heartbeat_timeout=heartbeat_timeout,
        )
        # Losing the slot race means the capacity went to another worker, which
        # is the same outcome as finding nothing claimable: report an empty
        # batch and let the poll loop try again. Match the slot index by name
        # so a 23505 on any other unique constraint still surfaces.
        slot_index = f"{self.qbe.settings.queue_table}_picked_slot_idx"
        try:
            rows = await self.driver.fetch(query.sql, *query.args)
        except Exception as exc:
            if lost_capacity_slot_race(exc, slot_index):
                return []
            raise
        return [models.Job.model_validate(row) for row in rows]

    @overload
    async def enqueue(
        self,
        entrypoint: str,
        payload: bytes | None,
        priority: int = 0,
        execute_after: timedelta | None = None,
        dedupe_key: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        on_conflict: Literal["raise", "update_priority"] = "raise",
    ) -> list[types.JobId]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: str,
        payload: bytes | None,
        priority: int = 0,
        execute_after: timedelta | None = None,
        dedupe_key: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        on_conflict: Literal["skip"],
    ) -> list[types.JobId | None]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: list[str],
        payload: list[bytes | None],
        priority: list[int],
        execute_after: list[timedelta | None] | None = None,
        dedupe_key: list[str | None] | None = None,
        headers: list[dict[str, str] | None] | None = None,
        *,
        on_conflict: Literal["raise", "update_priority"] = "raise",
    ) -> list[types.JobId]: ...

    @overload
    async def enqueue(
        self,
        entrypoint: list[str],
        payload: list[bytes | None],
        priority: list[int],
        execute_after: list[timedelta | None] | None = None,
        dedupe_key: list[str | None] | None = None,
        headers: list[dict[str, str] | None] | None = None,
        *,
        on_conflict: Literal["skip"],
    ) -> list[types.JobId | None]: ...

    async def enqueue(
        self,
        entrypoint: str | list[str],
        payload: bytes | None | list[bytes | None],
        priority: int | list[int] = 0,
        execute_after: timedelta | None | list[timedelta | None] = None,
        dedupe_key: str | list[str | None] | None = None,
        headers: dict[str, str] | list[dict[str, str] | None] | None = None,
        *,
        on_conflict: types.OnConflict = "raise",
    ) -> list[types.JobId] | list[types.JobId | None]:
        """Insert one or many jobs. Scalar args = single insert; lists = batch insert.

        With ``on_conflict="skip"``, dedupe-key duplicates are skipped instead of
        raising; the result keeps one entry per input, ``None`` at skipped positions.
        """
        normed_params = query_helpers.normalize_enqueue_params(
            entrypoint, payload, priority, execute_after, dedupe_key, headers
        )
        active_tracer = self.tracer or tracing.TRACER.tracer
        if active_tracer:
            normed_params.headers = list(
                merge_tracing_headers(
                    normed_params.headers,
                    active_tracer.trace_publish(normed_params.entrypoint),
                )
            )

        if on_conflict == "update_priority":
            query_helpers.reject_repeated_dedupe_keys(normed_params.dedupe_key)

        with raising_duplicate_job(normed_params.dedupe_key):
            rows = await self.driver.fetch(
                self.qbq.build_enqueue_query(on_conflict),
                normed_params.priority,
                normed_params.entrypoint,
                normed_params.payload,
                normed_params.execute_after,
                normed_params.dedupe_key,
                [to_json(x).decode() for x in normed_params.headers],
            )

        if on_conflict == "skip":
            return query_helpers.scatter_ids_by_ordinal(rows, len(normed_params.entrypoint))
        if on_conflict == "raise" or on_conflict == "update_priority":  # noqa: PLR1714 - mypy narrows ==, not in
            return [types.JobId(cell(row, "id", int)) for row in rows]
        assert_never(on_conflict)

    async def queued_work(self, entrypoints: list[QueueEntrypoint]) -> int:
        rows = await self.driver.fetch(self.qbq.build_has_queued_work(), entrypoints)
        return cell(rows[0], "queued_work", int) if rows else 0

    async def eligible_queued_work(
        self,
        entrypoints: list[QueueEntrypoint],
        *,
        concurrency_limits: list[int] | None = None,
    ) -> int:
        """Like ``queued_work`` but counting only jobs whose ``execute_after`` has passed."""
        limits = concurrency_limits or [0] * len(entrypoints)
        rows = await self.driver.fetch(
            self.qbq.build_has_eligible_queued_work(), entrypoints, limits
        )
        return cell(rows[0], "queued_work", int) if rows else 0

    async def clear_queue(self, entrypoint: str | list[str] | None = None) -> None:
        """Delete jobs; restrict to *entrypoint* unless it is None, which truncates."""
        if entrypoint is not None:
            await self.driver.execute(
                self.qbq.build_delete_from_queue_query(),
                [entrypoint] if isinstance(entrypoint, str) else entrypoint,
            )
        else:
            await self.driver.execute(self.qbq.build_truncate_queue_query())

    async def mark_job_as_cancelled(self, ids: list[types.JobId]) -> None:
        """Cancel *ids* and emit the cancellation NOTIFYs.

        A ``queued`` or ``failed`` row is logged ``canceled`` and removed. A
        ``picked`` row stays until its worker logs the outcome, so the job keeps
        its concurrency slot and dedupe key while the handler runs.
        """
        # The log query writes one row per input id, so each id must occur once.
        unique_ids = list(dict.fromkeys(ids))
        await asyncio.gather(
            self.driver.execute(
                self.qbq.build_log_job_query(),
                unique_ids,
                ["canceled"] * len(unique_ids),
                [None] * len(unique_ids),
                [None] * len(unique_ids),
            ),
            self.notify_job_cancellation(ids),
        )

    async def queue_size(self) -> list[models.QueueStatistics]:
        """Per-(entrypoint, priority, status) queue counts."""
        return [
            models.QueueStatistics.model_validate(x)
            for x in await self.driver.fetch(self.qbq.build_queue_size_query())
        ]

    async def log_jobs(
        self,
        job_status: list[
            tuple[
                models.Job,
                types.JOB_STATUS,
                models.TracebackRecord | None,
            ]
        ],
    ) -> None:
        """Move completed or failed jobs from the queue to the log table.

        Jobs with status ``'failed'`` are held in the queue table (UPDATE)
        rather than deleted.  All other statuses are removed (DELETE) as before.
        Both paths write an entry to the log table.  A job whose row another
        worker has re-picked is skipped, so a stale worker cannot resolve it.
        """
        await self.driver.execute(
            self.qbq.build_log_job_query(),
            [job.id for job, _, _ in job_status],
            [status for _, status, _ in job_status],
            [tb.model_dump_json() if tb else None for _, _, tb in job_status],
            [job.queue_manager_id for job, _, _ in job_status],
        )

    async def retry_job(
        self,
        job: models.Job,
        delay: timedelta,
        traceback_record: models.TracebackRecord | None,
    ) -> None:
        """Re-queue a job for retry with the given delay.

        Atomically updates the job in-place (status → queued, execute_after
        bumped, attempts incremented) and writes a log entry recording the
        retry event.  A no-op when another worker has re-picked the job.
        """
        retried = await self.driver.fetch(
            self.qbq.build_retry_job_query(),
            job.id,
            delay,
            traceback_record.model_dump_json() if traceback_record else None,
            job.queue_manager_id,
        )
        if retried:
            await self.notify_table_changed("update")

    async def requeue_jobs(self, ids: list[types.JobId]) -> None:
        """Move failed jobs back to queued status for reprocessing.

        Resets attempts to 0 and sets execute_after to NOW().
        Only affects jobs with status ``'failed'``.
        """
        requeued = await self.driver.fetch(self.qbq.build_requeue_jobs_query(), ids)
        # The statement-level trigger cannot tell UPDATEs apart, so it stays silent on them.
        if requeued:
            await self.notify_table_changed("update")

    async def list_failed_jobs(
        self,
        limit: int = 100,
        order: types.SortOrder = "DESC",
    ) -> list[models.Job]:
        """List jobs held with status ``'failed'``, ordered by creation time."""
        rows = await self.driver.fetch(
            self.qbq.build_list_failed_jobs_query(order=order),
            limit,
        )
        return [models.Job.model_validate(r) for r in rows]

    async def clear_statistics_log(self, entrypoint: str | list[str] | None = None) -> None:
        """Delete statistics rows; restrict to *entrypoint* unless it is None, which truncates."""
        if entrypoint is not None:
            await self.driver.execute(
                self.qbq.build_delete_from_log_statistics_query(),
                [entrypoint] if isinstance(entrypoint, str) else entrypoint,
            )
        else:
            await self.driver.execute(self.qbq.build_truncate_log_statistics_query())

    async def clear_queue_log(self, entrypoint: str | list[str] | None = None) -> None:
        """Delete queue-log rows; restrict to *entrypoint* unless it is None, which truncates."""
        if entrypoint is not None:
            await self.driver.execute(
                self.qbq.build_delete_log_query(),
                [entrypoint] if isinstance(entrypoint, str) else entrypoint,
            )
        else:
            await self.driver.execute(self.qbq.build_truncate_log_query())

    async def aggregate_logs(self) -> None:
        """Fold unaggregated pgqueuer_log rows into pgqueuer_statistics.

        Advisory-locked so concurrent workers running the periodic task serialize
        on aggregation instead of double-counting.
        """
        await self.driver.execute(
            self.qbq.build_aggregate_log_data_to_statistics_query(advisory_lock=True)
        )

    async def log_statistics(
        self,
        limit: int | None,
        last: timedelta | None = None,
    ) -> list[models.LogStatistics]:
        """Aggregate pending log rows, then return up to *limit* recent stats within *last*."""
        await self.driver.execute(
            self.qbq.build_aggregate_log_data_to_statistics_query(advisory_lock=False)
        )
        query = self.qbq.build_log_statistics_query(limit=limit, last=last)
        rows = await self.driver.fetch(query.sql, *query.args)
        return [models.LogStatistics.model_validate(row) for row in rows]

    async def notify_job_cancellation(self, ids: list[types.JobId]) -> None:
        """Emit ``cancellation_event`` NOTIFYs that together carry *ids*."""
        event = models.CancellationEvent(
            channel=self.qbq.settings.channel,
            ids=ids,
            sent_at=models.utc_now(),
            type="cancellation_event",
        )
        for payload in cancellation_payloads(event):
            await self.driver.notify(self.qbq.settings.channel, payload)

    async def notify_table_changed(self, operation: types.OPERATIONS) -> None:
        """Emit a ``table_changed_event`` NOTIFY, as the queue table trigger does."""
        await self.driver.notify(
            self.qbq.settings.channel,
            models.TableChangedEvent(
                channel=self.qbq.settings.channel,
                sent_at=models.utc_now(),
                type="table_changed_event",
                operation=operation,
                table=self.qbq.settings.queue_table,
            ).model_dump_json(),
        )

    async def add_listener(self, channel: str, callback: NotifyCallback) -> None:
        await self.driver.add_listener(channel, callback)

    async def remove_listener(self, channel: str, callback: NotifyCallback) -> None:
        if isinstance(self.driver, ListenerRemover):
            await self.driver.remove_listener(channel, callback)

    async def notify_health_check(self, health_check_event_id: HealthCheckId) -> None:
        """Emit a ``health_check_event`` NOTIFY tagged with ``health_check_event_id``."""
        await self.driver.notify(
            self.qbq.settings.channel,
            models.HealthCheckEvent(
                channel=self.qbq.settings.channel,
                sent_at=models.utc_now(),
                type="health_check_event",
                id=health_check_event_id,
            ).model_dump_json(),
        )

    async def update_heartbeat(self, job_ids: list[types.JobId]) -> None:
        await self.driver.execute(
            self.qbq.build_update_heartbeat_query(),
            list(set(job_ids)),
        )

    async def insert_schedule(
        self,
        schedules: dict[models.CronExpressionEntrypoint, timedelta],
    ) -> None:
        await self.driver.execute(
            f"""WITH params AS (
            SELECT UNNEST($1::text[])       AS expression,
                   UNNEST($2::text[])       AS entrypoint,
                   UNNEST($3::interval[])   AS delay
            )
            INSERT INTO {self.settings.qualified.schedules_table} (expression, next_run, entrypoint)
            SELECT expression, NOW() + delay, entrypoint FROM params
            ON CONFLICT (entrypoint, expression) DO NOTHING""",
            [k.expression for k in schedules],
            [k.entrypoint for k in schedules],
            list(schedules.values()),
        )

    async def fetch_schedule(
        self,
        entrypoints: dict[models.CronExpressionEntrypoint, timedelta],
    ) -> list[models.Schedule]:
        return [
            models.Schedule.model_validate(row)
            for row in await self.driver.fetch(
                self.qbs.build_fetch_schedule_query(),
                [x.expression for x in entrypoints],
                [x.entrypoint for x in entrypoints],
                list(entrypoints.values()),
            )
        ]

    async def set_schedule_queued(self, ids: set[types.ScheduleId]) -> None:
        await self.driver.execute(
            f"""UPDATE {self.settings.qualified.schedules_table} SET status = 'queued', last_run = NOW(), updated = NOW() WHERE id = ANY($1);""",  # noqa: E501 - one-line SQL; splitting it changes the sent text
            list(ids),
        )

    async def update_schedule_heartbeat(self, ids: set[types.ScheduleId]) -> None:
        await self.driver.execute(
            f"""UPDATE {self.settings.qualified.schedules_table} SET heartbeat = NOW(), updated = NOW() WHERE id = ANY($1);""",  # noqa: E501 - one-line SQL; splitting it changes the sent text
            list(ids),
        )

    async def peek_schedule(self) -> list[models.Schedule]:
        return [
            models.Schedule.model_validate(row)
            for row in await self.driver.fetch(
                f"""SELECT * FROM {self.settings.qualified.schedules_table} ORDER BY last_run ASC""",  # noqa: E501 - one-line SQL; splitting it changes the sent text
            )
        ]

    async def delete_schedule(
        self,
        ids: set[types.ScheduleId],
        entrypoints: set[CronEntrypoint],
        *,
        keep: set[models.CronExpressionEntrypoint] | None = None,
    ) -> None:
        """Delete schedules by id or entrypoint.

        A pair in *keep* survives the entrypoint match. An id in *ids* is
        deleted even when its pair is listed.
        """
        spared = keep or set()
        # An empty keep deletes every row of the entrypoint.
        await self.driver.execute(
            f"""WITH keep AS (
                SELECT UNNEST($3::text[]) AS entrypoint,
                       UNNEST($4::text[]) AS expression
            )
            DELETE FROM {self.settings.qualified.schedules_table}
            WHERE id = ANY($1)
                OR (
                    entrypoint = ANY($2)
                    AND NOT EXISTS (
                        SELECT 1 FROM keep
                        WHERE keep.entrypoint = {self.settings.qualified.schedules_table}.entrypoint
                        AND keep.expression = {self.settings.qualified.schedules_table}.expression
                    )
                )
            """,
            list(ids),
            list(entrypoints),
            [key.entrypoint for key in spared],
            [key.expression for key in spared],
        )

    async def clear_schedule(self) -> None:
        await self.driver.execute(
            f"""TRUNCATE {self.settings.qualified.schedules_table}""",
        )

    async def queue_log(self) -> list[models.Log]:
        return [
            models.Log.model_validate(x)
            for x in await self.driver.fetch(self.qbq.build_fetch_log_query())
        ]

    async def job_status(
        self,
        ids: list[types.JobId],
    ) -> list[tuple[types.JobId, types.JOB_STATUS]]:
        rows = await self.driver.fetch(self.qbq.build_job_status_query(), ids)
        return [
            (row.job_id, row.status)
            for row in (models.JobStatusRow.model_validate(r) for r in rows)
        ]

    async def next_deferred_eta(self, entrypoints: list[QueueEntrypoint]) -> timedelta | None:
        """Return time until the soonest deferred job becomes eligible, or None."""
        rows = await self.driver.fetch(self.qbq.build_next_deferred_eta_query(), entrypoints)
        if not rows or rows[0]["eta"] is None:
            return None
        return cell(rows[0], "eta", timedelta)

    async def next_stale_eta(
        self,
        entrypoints: list[QueueEntrypoint],
        *,
        queue_manager_id: QueueManagerId,
        heartbeat_timeout: timedelta,
    ) -> timedelta | None:
        """Time until a job picked by another manager first goes stale (zero if one is), or None."""
        rows = await self.driver.fetch(
            self.qbq.build_next_stale_eta_query(),
            entrypoints,
            queue_manager_id,
            heartbeat_timeout,
        )
        return cell(rows[0], "eta", timedelta) if rows else None

    async def queue_age(self) -> list[models.QueueAgeStats]:
        """Backlog age of queued jobs per entrypoint, ordered by entrypoint."""
        return [
            models.QueueAgeStats.model_validate(row)
            for row in await self.driver.fetch(self.qbq.build_queue_age_query())
        ]

    async def job_duration_percentiles(
        self,
        last: timedelta,
    ) -> list[models.JobDurationStats]:
        """Execution-duration percentiles per entrypoint within the *last* window."""
        return [
            models.JobDurationStats.model_validate(row)
            for row in await self.driver.fetch(
                self.qbq.build_job_duration_percentiles_query(),
                last,
            )
        ]

    async def throughput_summary(
        self,
        last: timedelta | None = None,
    ) -> list[models.ThroughputStats]:
        """Total processed jobs per (entrypoint, status), optionally within *last*."""
        await self.driver.execute(self.qbq.build_aggregate_log_data_to_statistics_query())
        return [
            models.ThroughputStats.model_validate(row)
            for row in await self.driver.fetch(
                self.qbq.build_throughput_summary_query(),
                last,
            )
        ]

    async def throughput_timeseries(
        self,
        last: timedelta,
        bucket: timedelta = timedelta(minutes=1),
    ) -> list[models.ThroughputBucket]:
        """Processed-job counts per *bucket* (a minute by default) within the *last* window."""
        await self.driver.execute(self.qbq.build_aggregate_log_data_to_statistics_query())
        return [
            models.ThroughputBucket.model_validate(row)
            for row in await self.driver.fetch(
                self.qbq.build_throughput_timeseries_query(),
                last,
                bucket,
            )
        ]

    async def active_workers(self) -> list[models.ActiveWorker]:
        """Queue managers currently holding picked jobs."""
        return [
            models.ActiveWorker.model_validate(row)
            for row in await self.driver.fetch(self.qbq.build_active_workers_query())
        ]

    async def stale_jobs(
        self,
        threshold: timedelta,
        limit: int = 100,
    ) -> list[models.StaleJob]:
        """Picked jobs whose heartbeat is older than *threshold*."""
        return [
            models.StaleJob.model_validate(row)
            for row in await self.driver.fetch(
                self.qbq.build_stale_jobs_query(),
                threshold,
                limit,
            )
        ]

    async def exception_logs(self, limit: int = 100) -> list[models.Log]:
        """Most recent 'exception' log entries, including tracebacks."""
        return [
            models.Log.model_validate(row)
            for row in await self.driver.fetch(self.qbq.build_failed_jobs_query(), limit)
        ]

    async def browse_queue(
        self,
        limit: int = 50,
        offset: int = 0,
        statuses: list[types.JOB_STATUS] | None = None,
        entrypoints: list[str] | None = None,
    ) -> list[models.Job]:
        """Paginated queue rows, optionally filtered by status and entrypoint."""
        rows = await self.driver.fetch(
            self.qbq.build_browse_queue_query(),
            limit,
            offset,
            list(statuses) if statuses else None,
            list(entrypoints) if entrypoints else None,
        )
        return [models.Job.model_validate(row) for row in rows]

    async def queue_job_by_id(self, id: types.JobId) -> models.Job | None:
        rows = await self.driver.fetch(self.qbq.build_queue_job_by_id_query(), id)
        return models.Job.model_validate(rows[0]) if rows else None

    async def job_log_history(
        self,
        id: types.JobId,
        limit: int = 100,
    ) -> list[models.Log]:
        """State transitions of one job, oldest first."""
        return [
            models.Log.model_validate(row)
            for row in await self.driver.fetch(
                self.qbq.build_job_log_history_query(),
                id,
                limit,
            )
        ]

    async def unaggregated_log_count(self) -> int:
        rows = await self.driver.fetch(self.qbq.build_unaggregated_log_count_query())
        return cell(rows[0], "unaggregated", int) if rows else 0

    async def schema_info(self) -> list[models.TableInfo]:
        """Size, row estimate, and persistence mode of each PgQueuer table."""
        return [
            models.TableInfo.model_validate(row)
            for row in await self.driver.fetch(self.qbq.build_schema_info_query())
        ]


@dataclasses.dataclass
class SyncQueries:
    """Synchronous subset of :class:`Queries` (currently enqueue + queue_size)."""

    driver: SyncDriver

    # Table, channel and schema names; defaults to the PGQUEUER_* env vars.
    settings: DBSettings = dataclasses.field(default_factory=DBSettings)

    qbq: qb.QueryQueueBuilder = dataclasses.field(init=False)

    # Optional injected tracer; falls back to the global ``tracing.TRACER.tracer``.
    tracer: TracingProtocol | None = None

    def __post_init__(self) -> None:
        self.qbq = qb.QueryQueueBuilder(self.settings)

    @overload
    def enqueue(
        self,
        entrypoint: str,
        payload: bytes | None,
        priority: int = 0,
        execute_after: timedelta | None = None,
        dedupe_key: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        on_conflict: Literal["raise", "update_priority"] = "raise",
    ) -> list[types.JobId]: ...

    @overload
    def enqueue(
        self,
        entrypoint: str,
        payload: bytes | None,
        priority: int = 0,
        execute_after: timedelta | None = None,
        dedupe_key: str | None = None,
        headers: dict[str, str] | None = None,
        *,
        on_conflict: Literal["skip"],
    ) -> list[types.JobId | None]: ...

    @overload
    def enqueue(
        self,
        entrypoint: list[str],
        payload: list[bytes | None],
        priority: list[int],
        execute_after: list[timedelta | None] | None = None,
        dedupe_key: list[str | None] | None = None,
        headers: list[dict[str, str] | None] | None = None,
        *,
        on_conflict: Literal["raise", "update_priority"] = "raise",
    ) -> list[types.JobId]: ...

    @overload
    def enqueue(
        self,
        entrypoint: list[str],
        payload: list[bytes | None],
        priority: list[int],
        execute_after: list[timedelta | None] | None = None,
        dedupe_key: list[str | None] | None = None,
        headers: list[dict[str, str] | None] | None = None,
        *,
        on_conflict: Literal["skip"],
    ) -> list[types.JobId | None]: ...

    def enqueue(
        self,
        entrypoint: str | list[str],
        payload: bytes | None | list[bytes | None],
        priority: int | list[int] = 0,
        execute_after: timedelta | None | list[timedelta | None] = None,
        dedupe_key: str | list[str | None] | None = None,
        headers: dict[str, str] | list[dict[str, str] | None] | None = None,
        *,
        on_conflict: types.OnConflict = "raise",
    ) -> list[types.JobId] | list[types.JobId | None]:
        """Insert one or many jobs. Scalar args = single insert; lists = batch insert.

        With ``on_conflict="skip"``, dedupe-key duplicates are skipped instead of
        raising; the result keeps one entry per input, ``None`` at skipped positions.
        """
        normed_params = query_helpers.normalize_enqueue_params(
            entrypoint,
            payload,
            priority,
            execute_after,
            dedupe_key,
            headers,
        )

        active_tracer = self.tracer or tracing.TRACER.tracer
        if active_tracer:
            normed_params.headers = list(
                merge_tracing_headers(
                    normed_params.headers,
                    active_tracer.trace_publish(normed_params.entrypoint),
                )
            )

        if on_conflict == "update_priority":
            query_helpers.reject_repeated_dedupe_keys(normed_params.dedupe_key)

        with raising_duplicate_job(normed_params.dedupe_key):
            rows = self.driver.fetch(
                self.qbq.build_enqueue_query(on_conflict),
                normed_params.priority,
                normed_params.entrypoint,
                normed_params.payload,
                normed_params.execute_after,
                normed_params.dedupe_key,
                [to_json(x).decode() for x in normed_params.headers],
            )

        if on_conflict == "skip":
            return query_helpers.scatter_ids_by_ordinal(rows, len(normed_params.entrypoint))
        if on_conflict == "raise" or on_conflict == "update_priority":  # noqa: PLR1714 - mypy narrows ==, not in
            return [types.JobId(cell(row, "id", int)) for row in rows]
        assert_never(on_conflict)

    def queue_size(self) -> list[models.QueueStatistics]:
        """Per-(entrypoint, priority, status) queue counts."""
        return [
            models.QueueStatistics.model_validate(x)
            for x in self.driver.fetch(self.qbq.build_queue_size_query())
        ]
