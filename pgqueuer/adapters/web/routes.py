from __future__ import annotations

import dataclasses
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

try:
    from fastapi import (
        APIRouter,
        Depends,
        HTTPException,
        Path as PathParam,
        Query,
        Request,
        Response,
        params,
    )
    from fastapi.responses import (
        FileResponse,
        HTMLResponse,
        PlainTextResponse,
        RedirectResponse,
        StreamingResponse,
    )
    from fastapi.templating import Jinja2Templates
except ImportError as e:
    raise ImportError(
        "fastapi is required for this module. Install with: pip install pgqueuer[web]"
    ) from e

from typing import Annotated

from pydantic import Field, TypeAdapter, ValidationError

from pgqueuer.adapters.web.deps import get_broadcaster, get_insights, get_management
from pgqueuer.adapters.web.payload import render_payload
from pgqueuer.adapters.web.sse import Broadcaster
from pgqueuer.core.insights import (
    InsightsService,
    QueueManagementService,
    default_stale_threshold,
)
from pgqueuer.domain import errors, models, types

# Bounds keep a hostile number out of int8, OFFSET and timedelta, which fail with a 500.
JobIdParam = Annotated[int, PathParam(ge=0, le=2**63 - 1)]
CountParam = Annotated[int, Query(le=2**31 - 1)]
# PostgreSQL text cannot hold NUL.
TextParam = Annotated[str, Query(pattern=r"^[^\x00]*$")]


# Not a Form() parameter: that needs python-multipart just to build the router.
requeue_ids = TypeAdapter(list[Annotated[int, Field(ge=0, le=2**63 - 1)]])


def static_media_type(filename: str) -> str | None:
    match filename:
        case "htmx.min.js" | "idiomorph-ext.min.js" | "sse.js":
            return "application/javascript"
        case "style.css":
            return "text/css"
        case _:
            return None


def windows() -> dict[str, timedelta]:
    return {
        "1h": timedelta(hours=1),
        "6h": timedelta(hours=6),
        "24h": timedelta(hours=24),
    }


def active_statuses() -> tuple[types.JOB_STATUS, ...]:
    return ("queued", "picked")


def page_size() -> int:
    return 50


def fmt_age(seconds: float | None) -> str:
    if seconds is None:
        return "–"
    s = int(seconds)
    if s < 60:
        return f"{s}s"
    if s < 3600:
        return f"{s // 60}m {s % 60}s"
    if s < 86400:
        return f"{s // 3600}h {(s % 3600) // 60}m"
    return f"{s // 86400}d {(s % 86400) // 3600}h"


def fmt_duration(seconds: float | None) -> str:
    if seconds is None:
        return "–"
    if seconds < 1:
        return f"{seconds * 1000:.0f}ms"
    if seconds < 60:
        return f"{seconds:.2f}s"
    return fmt_age(seconds)


def fmt_dt(dt: datetime | None) -> str:
    if dt is None:
        return "–"
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")


def fmt_rate(rate: float | None) -> str:
    if rate is None:
        return "–"
    return f"{rate * 100:.1f}%"


@dataclasses.dataclass(frozen=True)
class ChartSlot:
    """One stacked-bar column of the overview throughput chart."""

    start: datetime
    end: datetime
    successful: int
    errors: int
    canceled: int

    @property
    def total(self) -> int:
        return self.successful + self.errors + self.canceled


def chart_slots(
    timeseries: list[models.ThroughputBucket],
    window: timedelta,
    end: datetime,
    slots: int = 60,
) -> list[ChartSlot]:
    """Fold terminal-status buckets into *slots* stacked columns ending at *end*."""
    series = {
        "successful": "successful",
        "exception": "errors",
        "failed": "errors",
        "canceled": "canceled",
    }
    start = end - window
    span = window.total_seconds()
    counts: list[dict[str, int]] = [
        {"successful": 0, "errors": 0, "canceled": 0} for _ in range(slots)
    ]
    for t in timeseries:
        key = series.get(t.status)
        if key is None or t.bucket > end:
            continue
        offset = (t.bucket - start).total_seconds() / span
        counts[max(0, min(int(offset * slots), slots - 1))][key] += t.count
    step = window / slots
    return [
        ChartSlot(
            start=start + i * step,
            end=start + (i + 1) * step,
            successful=c["successful"],
            errors=c["errors"],
            canceled=c["canceled"],
        )
        for i, c in enumerate(counts)
    ]


def throughput_chart_svg(slots: Sequence[ChartSlot], width: int = 720, height: int = 72) -> str:
    """Stacked-bar SVG: successful at the baseline, errors above, canceled on top.

    Fixed stacking order plus per-slot tooltips keep the series readable without
    relying on the red/green hue pair alone.
    """
    if not slots or not any(s.total for s in slots):
        return ""
    peak = max(s.total for s in slots)
    bar_width = width / len(slots)
    columns = []
    for i, slot in enumerate(slots):
        if not slot.total:
            continue
        x = i * bar_width
        w = max(bar_width - 2, 1)
        rects = []
        y = float(height)
        for name, count in (
            ("successful", slot.successful),
            ("errors", slot.errors),
            ("canceled", slot.canceled),
        ):
            if not count:
                continue
            h = max((count / peak) * height, 1.0)
            y -= h
            rects.append(
                f'<rect class="{name}" x="{x:.1f}" y="{y:.1f}" width="{w:.1f}" height="{h:.1f}"/>'
            )
            y -= 2  # surface gap between stacked segments
        title = (
            f"{slot.start:%H:%M}–{slot.end:%H:%M} UTC · {slot.successful} successful"
            f" · {slot.errors} errors · {slot.canceled} canceled"
        )
        columns.append(f"<g><title>{title}</title>{''.join(rects)}</g>")
    return (
        f'<svg class="tchart" viewBox="0 0 {width} {height}" width="{width}" '
        f'height="{height}" preserveAspectRatio="none">{"".join(columns)}</svg>'
    )


def sparkline_svg(values: Sequence[int], width: int = 120, height: int = 24) -> str:
    """Inline-SVG bar sparkline; no client-side charting library needed."""
    if not values:
        return ""
    peak = max(values) or 1
    bar_width = width / len(values)
    bars = []
    for i, value in enumerate(values):
        bar_height = max((value / peak) * height, 1 if value else 0)
        bars.append(
            f'<rect x="{i * bar_width:.1f}" y="{height - bar_height:.1f}" '
            f'width="{max(bar_width - 1, 1):.1f}" height="{bar_height:.1f}"/>'
        )
    return (
        f'<svg class="sparkline" viewBox="0 0 {width} {height}" '
        f'width="{width}" height="{height}">{"".join(bars)}</svg>'
    )


def create_templates() -> Jinja2Templates:
    templates = Jinja2Templates(directory=Path(__file__).parent / "templates")
    templates.env.filters["age"] = fmt_age
    templates.env.filters["duration"] = fmt_duration
    templates.env.filters["dt"] = fmt_dt
    templates.env.filters["rate"] = fmt_rate
    templates.env.filters["sparkline"] = sparkline_svg
    return templates


def verify_same_origin(request: Request) -> None:
    """Return 403 for a cross-site POST. Check Sec-Fetch-Site, else Origin, else Referer."""
    site = request.headers.get("sec-fetch-site")
    source = request.headers.get("origin") or request.headers.get("referer")
    if site is None:
        cross_site = source is not None and urlsplit(source).netloc != request.url.netloc
    else:
        cross_site = site not in ("same-origin", "none")
    if cross_site:
        raise HTTPException(status_code=403, detail="cross-site request rejected")


def parse_window(name: str) -> timedelta:
    return windows().get(name, timedelta(hours=1))


def parse_statuses(status: str) -> list[types.JOB_STATUS]:
    """Held-failed jobs are owned by the failures page; the browser only shows active rows."""
    return [s for s in active_statuses() if s == status] or list(active_statuses())


def create_web_router(  # noqa: C901, PLR0915 - registers every route
    *,
    dependencies: Sequence[params.Depends] | None = None,
    include_sse: bool = True,
) -> APIRouter:
    """Build the dashboard router; repository is read from ``app.state.pgq_queries``.

    Usage example::

        from contextlib import asynccontextmanager
        from fastapi import FastAPI
        from pgqueuer.web import create_web_router
        from pgqueuer.queries import Queries

        @asynccontextmanager
        async def lifespan(app: FastAPI):
            app.state.pgq_queries = Queries(driver)
            yield

        app = FastAPI(lifespan=lifespan)
        app.include_router(create_web_router(include_sse=False), prefix="/pgqueuer")

    Pass ``dependencies=[Depends(my_auth)]`` to guard dashboard routes with custom
    auth; ``/healthz`` remains unauthenticated for orchestrator liveness probes.
    With ``include_sse=False`` live regions fall back to their polling triggers,
    and no broadcaster is required on ``app.state``.
    """  # noqa: D214, D405, D411, D412, D416
    root_router = APIRouter()
    router = APIRouter(dependencies=list(dependencies) if dependencies else None)
    templates = create_templates()

    def render(
        request: Request,
        name: str,
        context: dict[str, object],
        status_code: int = 200,
    ) -> HTMLResponse:
        context.setdefault("sse_enabled", include_sse)
        return templates.TemplateResponse(request, name, context, status_code=status_code)

    @router.get("/static/{filename}", name="web_static", include_in_schema=False)
    async def web_static(filename: str) -> FileResponse:
        media_type = static_media_type(filename)
        if media_type is None:
            raise HTTPException(status_code=404)
        return FileResponse(Path(__file__).parent / "static" / filename, media_type=media_type)

    @root_router.get("/healthz", name="healthz", include_in_schema=False)
    async def healthz(
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> dict[str, str]:
        # Read one row by primary key: the probe has no auth, so it must not scan the queue.
        await insights.job(types.JobId(0))
        return {"status": "ok"}

    if include_sse:

        @router.get("/events", name="sse_events", include_in_schema=False)
        async def sse_events(
            broadcaster: Annotated[Broadcaster, Depends(get_broadcaster)],
        ) -> StreamingResponse:
            return StreamingResponse(
                broadcaster.stream(),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )

    async def overview_context(insights: InsightsService) -> dict[str, object]:
        window = timedelta(hours=1)
        detail = await insights.overview_detail(window)
        slots = chart_slots(
            detail.timeseries,
            window,
            end=datetime.now(UTC),
        )
        return {
            "snapshot": detail.snapshot,
            "ages": detail.ages,
            "chart_svg": throughput_chart_svg(slots),
            "chart_totals": {
                "successful": sum(s.successful for s in slots),
                "errors": sum(s.errors for s in slots),
                "canceled": sum(s.canceled for s in slots),
            },
        }

    @router.get("/", name="overview", response_class=HTMLResponse)
    async def overview(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        return render(request, "overview.html", await overview_context(insights))

    @router.get("/partials/overview", name="partial_overview", response_class=HTMLResponse)
    async def partial_overview(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        return render(request, "partials/overview.html", await overview_context(insights))

    async def entrypoints_context(
        insights: InsightsService,
        window: str,
    ) -> dict[str, object]:
        return {
            "stats": await insights.entrypoint_stats(parse_window(window)),
            "window": window if window in windows() else "1h",
            "windows": list(windows()),
        }

    @router.get("/entrypoints", name="entrypoints", response_class=HTMLResponse)
    async def entrypoints(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
        window: str = "1h",
    ) -> HTMLResponse:
        return render(request, "entrypoints.html", await entrypoints_context(insights, window))

    @router.get(
        "/partials/entrypoints",
        name="partial_entrypoints",
        response_class=HTMLResponse,
    )
    async def partial_entrypoints(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
        window: str = "1h",
    ) -> HTMLResponse:
        return render(
            request,
            "partials/entrypoints.html",
            await entrypoints_context(insights, window),
        )

    async def jobs_context(
        request: Request,
        insights: InsightsService,
        status: str,
        entrypoint: str,
        page: int,
    ) -> dict[str, object]:
        page = max(page, 1)
        size = page_size()
        jobs = await insights.browse_queue(
            limit=size + 1,
            offset=(page - 1) * size,
            statuses=parse_statuses(status),
            entrypoints=[entrypoint] if entrypoint else None,
        )
        has_next = len(jobs) > size
        query = {"status": status, "entrypoint": entrypoint}

        def partial(page_no: int) -> str:
            return str(request.url_for("partial_jobs").include_query_params(**query, page=page_no))

        return {
            "jobs": jobs[:size],
            "status": status,
            "entrypoint": entrypoint,
            "statuses": active_statuses(),
            "page": page,
            "filter_url": str(request.url_for("partial_jobs")),
            "prev_url": partial(page - 1) if page > 1 else None,
            "next_url": partial(page + 1) if has_next else None,
        }

    @router.get("/jobs", name="jobs", response_class=HTMLResponse)
    async def jobs(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
        status: str = "",
        entrypoint: TextParam = "",
        page: CountParam = 1,
    ) -> HTMLResponse:
        return render(
            request,
            "jobs.html",
            await jobs_context(request, insights, status, entrypoint, page),
        )

    @router.get("/partials/jobs", name="partial_jobs", response_class=HTMLResponse)
    async def partial_jobs(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
        status: str = "",
        entrypoint: TextParam = "",
        page: CountParam = 1,
    ) -> HTMLResponse:
        return render(
            request,
            "partials/jobs_table.html",
            await jobs_context(request, insights, status, entrypoint, page),
        )

    @router.get("/jobs/goto", name="goto_job", include_in_schema=False)
    async def goto_job(request: Request, id: str = "") -> RedirectResponse:
        """Jump box in the header: numeric input lands on the job detail page."""
        target = id.strip()
        # isdecimal, not isdigit: isdigit accepts superscripts like "²" that int() rejects
        # An int8 has at most 19 digits, and int() rejects a number with thousands of digits
        if target.isdecimal() and len(target) <= 19:
            return RedirectResponse(request.url_for("job_detail", job_id=int(target)))
        return RedirectResponse(request.url_for("jobs"))

    @router.get("/jobs/{job_id}", name="job_detail", response_class=HTMLResponse)
    async def job_detail(
        request: Request,
        job_id: JobIdParam,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        job = await insights.job(types.JobId(job_id))
        history = await insights.job_history(types.JobId(job_id))
        if job is None and not history:
            raise HTTPException(status_code=404, detail=f"job {job_id} not found")
        return render(
            request,
            "job_detail.html",
            {
                "job_id": job_id,
                "job": job,
                "history": history,
                "payload": render_payload(job.payload) if job else None,
            },
        )

    async def failures_context(insights: InsightsService) -> dict[str, object]:
        return {
            "held": await insights.failed_jobs(),
            "exceptions": await insights.exception_logs(),
        }

    @router.get("/failures", name="failures", response_class=HTMLResponse)
    async def failures(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        return render(request, "failures.html", await failures_context(insights))

    @router.get("/partials/failures", name="partial_failures", response_class=HTMLResponse)
    async def partial_failures(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        return render(request, "partials/failures.html", await failures_context(insights))

    async def workers_context(
        insights: InsightsService,
        stale_after: int,
    ) -> dict[str, object]:
        threshold = timedelta(seconds=stale_after) if stale_after > 0 else default_stale_threshold()
        return {
            "workers": await insights.active_workers(),
            "stale": await insights.stale_jobs(threshold),
            "stale_after": int(threshold.total_seconds()),
        }

    @router.get("/workers", name="workers", response_class=HTMLResponse)
    async def workers(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
        stale_after: CountParam = 0,
    ) -> HTMLResponse:
        return render(request, "workers.html", await workers_context(insights, stale_after))

    @router.get("/partials/workers", name="partial_workers", response_class=HTMLResponse)
    async def partial_workers(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
        stale_after: CountParam = 0,
    ) -> HTMLResponse:
        return render(
            request,
            "partials/workers.html",
            await workers_context(insights, stale_after),
        )

    @router.get("/schedules", name="schedules", response_class=HTMLResponse)
    async def schedules(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        return render(
            request,
            "schedules.html",
            {"schedules": await insights.schedules(), "now": datetime.now(UTC)},
        )

    @router.get("/system", name="system", response_class=HTMLResponse)
    async def system(
        request: Request,
        insights: Annotated[InsightsService, Depends(get_insights)],
    ) -> HTMLResponse:
        return render(
            request,
            "system.html",
            {
                "tables": await insights.schema_info(),
                "unaggregated": await insights.unaggregated_log_count(),
            },
        )

    @router.post(
        "/jobs/{job_id}/cancel",
        name="cancel_job",
        dependencies=[Depends(verify_same_origin)],
    )
    async def cancel_job(
        job_id: JobIdParam,
        management: Annotated[QueueManagementService, Depends(get_management)],
    ) -> Response:
        await management.cancel([types.JobId(job_id)])
        return Response(status_code=204, headers={"HX-Refresh": "true"})

    @router.post(
        "/jobs/requeue",
        name="requeue_jobs_action",
        dependencies=[Depends(verify_same_origin)],
    )
    async def requeue_jobs_action(
        request: Request,
        management: Annotated[QueueManagementService, Depends(get_management)],
    ) -> Response:
        form = await request.form()
        try:
            ids = requeue_ids.validate_python(form.getlist("ids"))
        except ValidationError as exc:
            raise HTTPException(status_code=422, detail="invalid job id") from exc
        if ids:
            try:
                await management.requeue([types.JobId(job_id) for job_id in ids])
            except errors.DuplicateJobError:
                # htmx swaps 409 only with the htmx-config in base.html.
                return PlainTextResponse(
                    "Requeue refused: a newer job holds the dedupe key of a selected job.",
                    status_code=409,
                    headers={"HX-Reswap": "afterbegin"},
                )
        return Response(status_code=204, headers={"HX-Refresh": "true"})

    root_router.include_router(router)
    return root_router
