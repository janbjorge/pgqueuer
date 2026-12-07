"""Presentation-agnostic queue insights and management services.

These services are the single reusable API for queue introspection and job
actions. Frontends (web dashboard, CLI, Prometheus exporters)
consume them instead of talking to SQL or ``Queries`` directly.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta

from pgqueuer.domain import models, types
from pgqueuer.ports.repository import InsightsRepositoryPort, QueueRepositoryPort


def default_stale_threshold() -> timedelta:
    return timedelta(minutes=5)


def clamp_window(last: timedelta | None) -> timedelta:
    """Bound a look-back window to (0, 24 hours]; None means one hour."""
    if last is None:
        return timedelta(hours=1)
    return max(min(last, timedelta(hours=24)), timedelta(seconds=1))


def check_bucket(bucket: timedelta | None) -> timedelta:
    """A timeseries bucket; None means one minute.

    Statistics rows are per second, so a bucket must be a whole number of seconds,
    or a second's count would be split between two buckets.
    """
    if bucket is None:
        return timedelta(minutes=1)
    if bucket < timedelta(seconds=1) or bucket % timedelta(seconds=1):
        raise ValueError(f"bucket must be a whole number of seconds, at least one: {bucket!r}")
    return bucket


@dataclasses.dataclass(frozen=True)
class OverviewDetail:
    """Overview snapshot paired with the backlog ages and throughput buckets used to build it."""

    snapshot: models.OverviewSnapshot
    ages: list[models.QueueAgeStats]
    timeseries: list[models.ThroughputBucket]


def build_overview_snapshot(
    sizes: Sequence[models.QueueStatistics],
    ages: Sequence[models.QueueAgeStats],
    workers: Sequence[models.ActiveWorker],
    status_totals: Mapping[types.JOB_STATUS, int],
) -> models.OverviewSnapshot:
    return models.OverviewSnapshot(
        queued_total=sum(s.count for s in sizes if s.status == "queued"),
        picked_total=sum(s.count for s in sizes if s.status == "picked"),
        failed_total=sum(s.count for s in sizes if s.status == "failed"),
        active_workers=len(workers),
        oldest_queued_age_seconds=max(
            (a.oldest_age_seconds for a in ages),
            default=None,
        ),
        exceptions_recent=status_totals.get("exception", 0),
        failed_recent=status_totals.get("failed", 0),
    )


@dataclasses.dataclass
class InsightsService:
    """Read-only queue insights over the repository port.

    Usage example::

        service = InsightsService(Queries(driver))
        snapshot = await service.overview()
    """

    repository: InsightsRepositoryPort

    async def queue_size(self) -> list[models.QueueStatistics]:
        return await self.repository.queue_size()

    async def queue_age(self) -> list[models.QueueAgeStats]:
        return await self.repository.queue_age()

    async def job_durations(self, last: timedelta | None = None) -> list[models.JobDurationStats]:
        return await self.repository.job_duration_percentiles(clamp_window(last))

    async def throughput(self, last: timedelta | None = None) -> list[models.ThroughputStats]:
        return await self.repository.throughput_summary(clamp_window(last))

    async def throughput_timeseries(
        self,
        last: timedelta | None = None,
        bucket: timedelta | None = None,
    ) -> list[models.ThroughputBucket]:
        """Processed-job counts per *bucket* (a minute by default) within the *last* window."""
        if bucket is None:
            # A repository written before *bucket* existed still serves the default.
            return await self.repository.throughput_timeseries(clamp_window(last))
        return await self.repository.throughput_timeseries(clamp_window(last), check_bucket(bucket))

    async def active_workers(self) -> list[models.ActiveWorker]:
        return await self.repository.active_workers()

    async def stale_jobs(
        self,
        threshold: timedelta | None = None,
        limit: int = 100,
    ) -> list[models.StaleJob]:
        if threshold is None:
            threshold = default_stale_threshold()
        return await self.repository.stale_jobs(threshold, limit)

    async def exception_logs(self, limit: int = 100) -> list[models.Log]:
        return await self.repository.exception_logs(limit)

    async def failed_jobs(self, limit: int = 100) -> list[models.Job]:
        return await self.repository.list_failed_jobs(limit)

    async def browse_queue(
        self,
        limit: int = 50,
        offset: int = 0,
        statuses: list[types.JOB_STATUS] | None = None,
        entrypoints: list[str] | None = None,
    ) -> list[models.Job]:
        return await self.repository.browse_queue(limit, offset, statuses, entrypoints)

    async def job(self, id: types.JobId) -> models.Job | None:
        return await self.repository.queue_job_by_id(id)

    async def job_history(self, id: types.JobId) -> list[models.Log]:
        return await self.repository.job_log_history(id)

    async def schedules(self) -> list[models.Schedule]:
        return await self.repository.peek_schedule()

    async def schema_info(self) -> list[models.TableInfo]:
        return await self.repository.schema_info()

    async def unaggregated_log_count(self) -> int:
        return await self.repository.unaggregated_log_count()

    async def overview(self, last: timedelta | None = None) -> models.OverviewSnapshot:
        """Headline dashboard numbers; the ``*_recent`` counts are within *last*."""
        sizes = await self.repository.queue_size()
        ages = await self.repository.queue_age()
        workers = await self.repository.active_workers()
        throughput = await self.repository.throughput_summary(clamp_window(last))
        status_totals: dict[types.JOB_STATUS, int] = {}
        for t in throughput:
            status_totals[t.status] = status_totals.get(t.status, 0) + t.total_count
        return build_overview_snapshot(sizes, ages, workers, status_totals)

    async def overview_detail(self, last: timedelta | None = None) -> OverviewDetail:
        """Headline numbers, per-entrypoint ages, and throughput buckets from one pass."""
        window = clamp_window(last)
        sizes = await self.repository.queue_size()
        ages = await self.repository.queue_age()
        workers = await self.repository.active_workers()
        timeseries = await self.repository.throughput_timeseries(window)
        status_totals: dict[types.JOB_STATUS, int] = {}
        for t in timeseries:
            status_totals[t.status] = status_totals.get(t.status, 0) + t.count
        return OverviewDetail(
            snapshot=build_overview_snapshot(sizes, ages, workers, status_totals),
            ages=ages,
            timeseries=timeseries,
        )

    async def entrypoint_stats(
        self,
        last: timedelta | None = None,
    ) -> list[models.EntrypointStat]:
        """One combined health row per entrypoint: depth, latency, durations, failures."""
        window = clamp_window(last)
        sizes = await self.repository.queue_size()
        ages = {a.entrypoint: a for a in await self.repository.queue_age()}
        durations = {
            d.entrypoint: d for d in await self.repository.job_duration_percentiles(window)
        }
        timeseries = await self.repository.throughput_timeseries(window)
        # One end for every row, so all sparklines share a time axis.
        now = models.utc_now()

        entrypoints = sorted(
            {s.entrypoint for s in sizes}
            | set(ages)
            | set(durations)
            | {t.entrypoint for t in timeseries}
        )

        terminal = {"successful", "exception", "canceled", "failed"}
        stats = []
        for ep in entrypoints:
            processed = sum(
                t.count for t in timeseries if t.entrypoint == ep and t.status in terminal
            )
            exceptions = sum(
                t.count
                for t in timeseries
                if t.entrypoint == ep and t.status in ("exception", "failed")
            )
            duration = durations.get(ep)
            age = ages.get(ep)
            stats.append(
                models.EntrypointStat(
                    entrypoint=ep,
                    queued=sum(
                        s.count for s in sizes if s.entrypoint == ep and s.status == "queued"
                    ),
                    picked=sum(
                        s.count for s in sizes if s.entrypoint == ep and s.status == "picked"
                    ),
                    oldest_age_seconds=age.oldest_age_seconds if age else None,
                    p50_seconds=duration.p50_seconds if duration else None,
                    p95_seconds=duration.p95_seconds if duration else None,
                    p99_seconds=duration.p99_seconds if duration else None,
                    completed=duration.completed if duration else 0,
                    failure_rate=(exceptions / processed) if processed else None,
                    sparkline=sparkline_buckets(timeseries, ep, window, end=now),
                )
            )
        return stats


def sparkline_buckets(
    timeseries: list[models.ThroughputBucket],
    entrypoint: str,
    window: timedelta,
    slots: int = 30,
    end: datetime | None = None,
) -> list[int]:
    """Terminal-status counts folded into *slots* equal time slices of *window*.

    The window ends at *end*, now by default, so the last slot is the current one.
    *timeseries* holds that window's rows, as ``throughput_timeseries(window)`` returns.
    """
    terminal = {"successful", "exception", "canceled", "failed"}
    relevant = [t for t in timeseries if t.entrypoint == entrypoint and t.status in terminal]
    counts = [0] * slots
    if not relevant:
        return counts
    start = (models.utc_now() if end is None else end) - window
    span = window.total_seconds() or 1.0
    for t in relevant:
        offset = (t.bucket - start).total_seconds() / span
        # A minute bucket can start just before the window, or after *end* on clock skew.
        slot = min(max(int(offset * slots), 0), slots - 1)
        counts[slot] += t.count
    return counts


@dataclasses.dataclass
class QueueManagementService:
    """Job actions over the repository port: requeue held-failed jobs, cancel jobs.

    Usage example::

        service = QueueManagementService(Queries(driver))
        await service.requeue([JobId(42)])
    """

    repository: QueueRepositoryPort

    async def requeue(self, ids: list[types.JobId]) -> None:
        """Move held ``'failed'`` jobs back to queued; other statuses are unaffected."""
        await self.repository.requeue_jobs(ids)

    async def cancel(self, ids: list[types.JobId]) -> None:
        """Cancel jobs: logs ``'canceled'`` and notifies in-flight workers."""
        await self.repository.mark_job_as_cancelled(ids)
