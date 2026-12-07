from __future__ import annotations

import uuid
from datetime import timedelta

import pytest

from pgqueuer.adapters.inmemory import InMemoryQueries
from pgqueuer.adapters.inmemory.logs import percentile_cont
from pgqueuer.core.insights import (
    InsightsService,
    QueueManagementService,
    check_bucket,
    clamp_window,
    sparkline_buckets,
)
from pgqueuer.domain import models
from pgqueuer.domain.types import QueueEntrypoint, QueueManagerId
from pgqueuer.ports.repository import EntrypointExecutionParameter


async def dequeue_all(queries: InMemoryQueries, entrypoint: str) -> list[models.Job]:
    return await queries.dequeue(
        batch_size=100,
        entrypoints={
            QueueEntrypoint(entrypoint): EntrypointExecutionParameter(concurrency_limit=0)
        },
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )


class TestPercentileCont:
    def test_empty_raises(self) -> None:
        with pytest.raises(ValueError, match="empty"):
            percentile_cont([], 0.5)

    def test_matches_postgres_definition(self) -> None:
        # percentile_cont(0.95) over [1..4]: rank = 3 * 0.95 = 2.85 -> 3 + 0.85
        assert percentile_cont([1.0, 2.0, 3.0, 4.0], 0.95) == pytest.approx(3.85)
        assert percentile_cont([1.0, 2.0, 3.0, 4.0], 0.5) == 2.5


class TestCheckBucket:
    def test_none_is_one_minute(self) -> None:
        assert check_bucket(None) == timedelta(minutes=1)

    @pytest.mark.parametrize(
        "bucket",
        (timedelta(seconds=1), timedelta(minutes=5), timedelta(days=1)),
    )
    def test_whole_seconds_pass_through(self, bucket: timedelta) -> None:
        assert check_bucket(bucket) == bucket

    @pytest.mark.parametrize(
        "bucket",
        (timedelta(0), timedelta(seconds=-60), timedelta(milliseconds=500), timedelta(seconds=1.5)),
    )
    def test_rejects_less_than_a_second_or_part_seconds(self, bucket: timedelta) -> None:
        with pytest.raises(ValueError, match="whole number of seconds"):
            check_bucket(bucket)

    async def test_service_passes_bucket_to_repository(self, queries: InMemoryQueries) -> None:
        await queries.enqueue(["ep"], [None], [0])
        await dequeue_all(queries, "ep")
        service = InsightsService(queries)
        with pytest.raises(ValueError, match="whole number of seconds"):
            await service.throughput_timeseries(bucket=timedelta(milliseconds=10))
        hourly = await service.throughput_timeseries(bucket=timedelta(hours=1))
        assert all(row.bucket.minute == row.bucket.second == 0 for row in hourly)

    async def test_default_bucket_keeps_old_repository_signature(
        self, queries: InMemoryQueries
    ) -> None:
        """A repository without the *bucket* parameter still serves the default bucket."""

        class OldRepository:
            async def throughput_timeseries(self, last: timedelta) -> list[models.ThroughputBucket]:
                return await queries.throughput_timeseries(last)

        await queries.enqueue(["ep"], [None], [0])
        service = InsightsService(OldRepository())  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        (row,) = await service.throughput_timeseries()
        assert row.count == 1


class TestClampWindow:
    def test_none_is_default(self) -> None:
        assert clamp_window(None) == timedelta(hours=1)

    def test_capped_at_max(self) -> None:
        assert clamp_window(timedelta(days=30)) == timedelta(hours=24)

    def test_floor_is_one_second(self) -> None:
        assert clamp_window(timedelta(0)) == timedelta(seconds=1)

    def test_in_range_passes_through(self) -> None:
        assert clamp_window(timedelta(hours=6)) == timedelta(hours=6)


class TestInsightsService:
    async def test_overview_counts_statuses(self, queries: InMemoryQueries) -> None:
        service = InsightsService(queries)
        await queries.enqueue(["ep_a", "ep_a", "ep_b"], [None] * 3, [0] * 3)
        await dequeue_all(queries, "ep_b")

        snapshot = await service.overview()
        assert snapshot.queued_total == 2
        assert snapshot.picked_total == 1
        assert snapshot.failed_total == 0
        assert snapshot.active_workers == 1
        assert snapshot.oldest_queued_age_seconds is not None

    async def test_overview_empty_queue(self, queries: InMemoryQueries) -> None:
        snapshot = await InsightsService(queries).overview()
        assert snapshot.queued_total == 0
        assert snapshot.oldest_queued_age_seconds is None

    async def test_overview_counts_recent_held_failures_apart(
        self, queries: InMemoryQueries
    ) -> None:
        # on_failure="hold" logs a failure as "failed", not "exception".
        await queries.enqueue(["ep", "ep"], [None, None], [0, 0])
        jobs = await dequeue_all(queries, "ep")
        await queries.log_jobs([(jobs[0], "exception", None), (jobs[1], "failed", None)])

        snapshot = await InsightsService(queries).overview()
        assert snapshot.failed_total == 1
        assert snapshot.exceptions_recent == 1
        assert snapshot.failed_recent == 1

    async def test_overview_detail_returns_snapshot_ages_and_timeseries_in_one_pass(
        self,
        queries: InMemoryQueries,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await queries.enqueue(["ep", "ep", "ep"], [None] * 3, [0] * 3)
        jobs = await dequeue_all(queries, "ep")
        await queries.enqueue("queued_ep", None)
        await queries.log_jobs([(jobs[0], "exception", None), (jobs[1], "failed", None)])

        original_queue_age = queries.queue_age
        original_aggregate = queries.logs.aggregate
        age_calls = 0
        aggregate_calls = 0

        async def tracked_queue_age() -> list[models.QueueAgeStats]:
            nonlocal age_calls
            age_calls += 1
            return await original_queue_age()

        def tracked_aggregate() -> None:
            nonlocal aggregate_calls
            aggregate_calls += 1
            original_aggregate()

        monkeypatch.setattr(queries, "queue_age", tracked_queue_age)
        monkeypatch.setattr(queries.logs, "aggregate", tracked_aggregate)

        detail = await InsightsService(queries).overview_detail()
        assert age_calls == 1
        assert aggregate_calls == 1
        assert detail.snapshot.queued_total == 1
        assert detail.snapshot.picked_total == 1
        assert detail.snapshot.failed_total == 1
        assert detail.snapshot.exceptions_recent == 1
        assert detail.snapshot.failed_recent == 1
        assert [a.entrypoint for a in detail.ages] == ["queued_ep"]
        assert sum(b.count for b in detail.timeseries if b.status == "exception") == 1
        assert sum(b.count for b in detail.timeseries if b.status == "failed") == 1

    async def test_queue_age_groups_by_entrypoint(self, queries: InMemoryQueries) -> None:
        await queries.enqueue(["ep_a", "ep_a", "ep_b"], [None] * 3, [0] * 3)
        ages = await InsightsService(queries).queue_age()
        by_ep = {a.entrypoint: a for a in ages}
        assert by_ep[QueueEntrypoint("ep_a")].queued_count == 2
        assert by_ep[QueueEntrypoint("ep_b")].queued_count == 1
        assert all(a.oldest_age_seconds >= 0 for a in ages)

    async def test_job_durations_from_transitions(self, queries: InMemoryQueries) -> None:
        await queries.enqueue("ep", b"x")
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "successful", None)])

        durations = await InsightsService(queries).job_durations()
        assert len(durations) == 1
        assert durations[0].entrypoint == "ep"
        assert durations[0].completed == 1
        assert durations[0].p50_seconds >= 0
        assert durations[0].max_seconds >= durations[0].p50_seconds

    async def test_entrypoint_stats_failure_rate(self, queries: InMemoryQueries) -> None:
        await queries.enqueue(["ep", "ep"], [None, None], [0, 0])
        jobs = await dequeue_all(queries, "ep")
        await queries.log_jobs([(jobs[0], "successful", None), (jobs[1], "exception", None)])

        (stat,) = await InsightsService(queries).entrypoint_stats()
        assert stat.entrypoint == "ep"
        assert stat.completed == 2
        assert stat.failure_rate == pytest.approx(0.5)
        assert sum(stat.sparkline) == 2

    async def test_entrypoint_stats_aggregates_logs_once(
        self,
        queries: InMemoryQueries,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        await queries.enqueue("ep", None)
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "successful", None)])

        original_aggregate = queries.logs.aggregate
        calls = 0

        def tracked_aggregate() -> None:
            nonlocal calls
            calls += 1
            original_aggregate()

        monkeypatch.setattr(queries.logs, "aggregate", tracked_aggregate)

        (stat,) = await InsightsService(queries).entrypoint_stats()
        assert stat.completed == 1
        assert sum(stat.sparkline) == 1
        assert calls == 1

    async def test_stale_jobs_threshold(self, queries: InMemoryQueries) -> None:
        await queries.enqueue("ep", None)
        await dequeue_all(queries, "ep")
        service = InsightsService(queries)
        assert await service.stale_jobs(timedelta(minutes=5)) == []
        stale = await service.stale_jobs(timedelta(seconds=-1))
        assert len(stale) == 1
        assert stale[0].seconds_since_heartbeat >= 0
        assert len(await service.stale_jobs(timedelta(0))) == 1

    async def test_browse_queue_filters(self, queries: InMemoryQueries) -> None:
        await queries.enqueue(["ep_a", "ep_b"], [None, None], [0, 0])
        service = InsightsService(queries)
        assert len(await service.browse_queue()) == 2
        only_a = await service.browse_queue(entrypoints=["ep_a"])
        assert [j.entrypoint for j in only_a] == ["ep_a"]
        assert await service.browse_queue(statuses=["picked"]) == []

    async def test_unaggregated_count_drops_after_stats(self, queries: InMemoryQueries) -> None:
        await queries.enqueue("ep", None)
        service = InsightsService(queries)
        assert await service.unaggregated_log_count() == 1
        await service.throughput()
        assert await service.unaggregated_log_count() == 0

    async def test_schema_info_lists_tables(self, queries: InMemoryQueries) -> None:
        tables = await InsightsService(queries).schema_info()
        assert len(tables) == 4


class TestSparklineBuckets:
    def test_empty_series(self) -> None:
        assert sparkline_buckets([], "ep", timedelta(hours=1)) == [0] * 30

    @pytest.mark.parametrize(
        ("age", "slot"),
        [
            (timedelta(seconds=-30), 29),
            (timedelta(0), 29),
            (timedelta(minutes=31), 14),
            (timedelta(minutes=49), 5),
        ],
        ids=["ahead", "now", "31m", "49m"],
    )
    def test_bucket_lands_by_its_age(self, age: timedelta, slot: int) -> None:
        # One entrypoint that went quiet: its last bucket is not "now". A negative
        # age is a bucket ahead of this clock, as skew with the database gives.
        series = [
            models.ThroughputBucket(
                bucket=models.utc_now() - age,
                entrypoint=QueueEntrypoint("ep"),
                status="successful",
                count=4,
            )
        ]
        buckets = sparkline_buckets(series, "ep", timedelta(hours=1))
        assert buckets[slot] == 4
        assert sum(buckets) == 4

    def test_bucket_older_than_window_start_counts_in_first_slot(self) -> None:
        # The timeseries truncates to the minute, so its oldest bucket can start
        # up to a minute before the window does.
        series = [
            models.ThroughputBucket(
                bucket=models.utc_now() - timedelta(hours=1, seconds=40),
                entrypoint=QueueEntrypoint("ep"),
                status="successful",
                count=1,
            ),
            models.ThroughputBucket(
                bucket=models.utc_now(),
                entrypoint=QueueEntrypoint("ep"),
                status="successful",
                count=2,
            ),
        ]
        buckets = sparkline_buckets(series, "ep", timedelta(hours=1))
        assert buckets[0] == 1
        assert buckets[29] == 2


class TestQueueManagementService:
    async def test_requeue_flips_failed_only(self, queries: InMemoryQueries) -> None:
        await queries.enqueue("ep", None)
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "failed", None)])

        await QueueManagementService(queries).requeue([job.id])
        refreshed = await queries.queue_job_by_id(job.id)
        assert refreshed is not None
        assert refreshed.status == "queued"
        assert refreshed.attempts == 0

    async def test_cancel_removes_and_logs(self, queries: InMemoryQueries) -> None:
        (job_id,) = await queries.enqueue("ep", None)
        await QueueManagementService(queries).cancel([job_id])
        assert await queries.queue_job_by_id(job_id) is None
        history = await queries.job_log_history(job_id)
        assert [h.status for h in history] == ["queued", "canceled"]
