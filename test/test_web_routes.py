from __future__ import annotations

import asyncio
import re
import sys
import uuid
from collections.abc import AsyncGenerator
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import pytest_asyncio
from fastapi import Depends, FastAPI

from pgqueuer.adapters.inmemory import InMemoryDriver, InMemoryQueries
from pgqueuer.adapters.web.auth import create_basic_auth_dependency, password_env, user_env
from pgqueuer.adapters.web.payload import render_payload
from pgqueuer.adapters.web.routes import (
    ChartSlot,
    chart_slots,
    create_web_router,
    fmt_age,
    fmt_dt,
    fmt_duration,
    fmt_rate,
    page_size,
    sparkline_svg,
    throughput_chart_svg,
)
from pgqueuer.adapters.web.sse import Broadcaster
from pgqueuer.domain import models, types
from pgqueuer.domain.types import QueueEntrypoint, QueueManagerId
from pgqueuer.ports.repository import EntrypointExecutionParameter


def build_app(queries: InMemoryQueries) -> FastAPI:
    app = FastAPI()
    app.state.pgq_queries = queries
    app.state.pgq_broadcaster = Broadcaster(
        driver=queries.driver,
        channel=queries.qbq.settings.channel,
        debounce=timedelta(milliseconds=10),
    )
    app.include_router(create_web_router())
    return app


@pytest_asyncio.fixture
async def client(queries: InMemoryQueries) -> AsyncGenerator[httpx.AsyncClient, None]:
    transport = httpx.ASGITransport(app=build_app(queries))
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        yield c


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


class TestPages:
    @pytest.mark.parametrize(
        "path",
        ["/", "/entrypoints", "/jobs", "/failures", "/workers", "/schedules", "/system"],
    )
    async def test_pages_render(self, client: httpx.AsyncClient, path: str) -> None:
        response = await client.get(path)
        assert response.status_code == 200
        assert "<html" in response.text

    async def test_healthz_does_not_scan_the_queue(
        self,
        client: httpx.AsyncClient,
        queries: InMemoryQueries,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """The probe has no auth, so it must not scan the whole queue table."""

        async def scan() -> list[models.QueueStatistics]:
            raise AssertionError("/healthz scanned the whole queue table")

        monkeypatch.setattr(queries, "queue_size", scan)
        response = await client.get("/healthz")
        assert response.status_code == 200
        assert response.json() == {"status": "ok"}

    async def test_static_files_served(self, client: httpx.AsyncClient) -> None:
        for filename, media_type in (
            ("htmx.min.js", "application/javascript"),
            ("idiomorph-ext.min.js", "application/javascript"),
            ("sse.js", "application/javascript"),
            ("style.css", "text/css"),
        ):
            response = await client.get(f"/static/{filename}")
            assert response.status_code == 200
            assert response.headers["content-type"].startswith(media_type)

    async def test_tracebacks_wrap_without_horizontal_scrolling(
        self, client: httpx.AsyncClient
    ) -> None:
        stylesheet = (await client.get("/static/style.css")).text
        start = stylesheet.index(".exc-tb")
        rules = stylesheet[start : stylesheet.index("}", start)]
        assert "overflow-x" not in rules
        assert "white-space: pre-wrap;" in rules
        assert "overflow-wrap: anywhere;" in rules

    async def test_live_regions_morph_and_throttle(self, client: httpx.AsyncClient) -> None:
        """Live dashboards must morph the DOM and throttle SSE refreshes to avoid flicker."""
        for path in ("/", "/failures", "/workers"):
            page = (await client.get(path)).text
            assert 'hx-swap="morph:innerHTML"' in page
            assert "sse:queue-change throttle:2s" in page
        # Jobs browser morphs but does not live-refresh (it would yank the reader).
        jobs = (await client.get("/jobs")).text
        assert 'hx-swap="morph:innerHTML"' in jobs
        assert "sse:queue-change" not in jobs
        assert 'hx-swap="morph:innerHTML"' in (await client.get("/entrypoints")).text

    async def test_jobs_filter_auto_submits_without_button(self, client: httpx.AsyncClient) -> None:
        """The jobs filter applies on change/typing; there is no Filter button."""
        page = (await client.get("/jobs")).text
        assert 'hx-trigger="change, keyup changed delay:400ms' in page
        assert ">Filter</button>" not in page

    async def test_live_rows_have_stable_ids(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        """Rows carry stable ids so idiomorph pins them across refreshes."""
        await queries.enqueue("ep", None)
        assert 'id="job-' in (await client.get("/jobs")).text

    async def test_theme_control_present(self, client: httpx.AsyncClient) -> None:
        page = (await client.get("/")).text
        assert 'onchange="pgqSetTheme(this.value)"' in page
        assert "data-theme" in page

    async def test_static_rejects_unknown(self, client: httpx.AsyncClient) -> None:
        assert (await client.get("/static/evil.js")).status_code == 404

    async def test_partials_are_fragments(self, client: httpx.AsyncClient) -> None:
        for path in (
            "/partials/overview",
            "/partials/entrypoints",
            "/partials/jobs",
            "/partials/failures",
            "/partials/workers",
        ):
            response = await client.get(path)
            assert response.status_code == 200
            assert "<html" not in response.text

    async def test_jobs_status_filter(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue("queued_ep", None)
        response = await client.get("/jobs", params={"status": "picked"})
        assert "queued_ep" not in response.text

    async def test_job_detail_renders_payload(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        (job_id,) = await queries.enqueue("ep", b'{"key": "value"}')
        response = await client.get(f"/jobs/{job_id}")
        assert response.status_code == 200
        assert "&#34;key&#34;: &#34;value&#34;" in response.text

    async def test_job_detail_unknown_404(self, client: httpx.AsyncClient) -> None:
        assert (await client.get("/jobs/999999")).status_code == 404

    async def test_failures_shows_held_and_exceptions(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue(["held_ep", "exc_ep"], [None, None], [0, 0])
        held_job = (await dequeue_all(queries, "held_ep"))[0]
        exc_job = (await dequeue_all(queries, "exc_ep"))[0]
        record = models.TracebackRecord.from_exception(ValueError("kaboom"), exc_job.id)
        await queries.log_jobs([(held_job, "failed", None), (exc_job, "exception", record)])

        response = await client.get("/failures")
        assert "held_ep" in response.text
        assert "exc_ep" in response.text
        assert "ValueError: kaboom" in response.text

    async def test_job_detail_exception_panel_no_table_details(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        """Exceptions render as a dedicated panel, not expandable table cells."""
        await queries.enqueue("exc_ep", None)
        (job,) = await dequeue_all(queries, "exc_ep")
        record = models.TracebackRecord.from_exception(RuntimeError("nope"), job.id)
        await queries.log_jobs([(job, "exception", record)])

        page = (await client.get(f"/jobs/{job.id}")).text
        assert 'class="exc"' in page
        assert "RuntimeError: nope" in page
        assert "<details" not in page

    async def test_jobs_excludes_held_failed_failures_owns_them(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        """/jobs shows only active queue rows; held-failed jobs belong to /failures."""
        await queries.enqueue(["active_ep", "held_ep"], [None, None], [0, 0])
        (held,) = await dequeue_all(queries, "held_ep")
        await queries.log_jobs([(held, "failed", None)])

        jobs_page = (await client.get("/jobs")).text
        assert "active_ep" in jobs_page
        assert "held_ep" not in jobs_page
        assert ">failed</option>" not in jobs_page

        failures_page = (await client.get("/failures")).text
        assert "held_ep" in failures_page

    @pytest.mark.parametrize("path", ["/", "/partials/overview"])
    async def test_overview_queries_queue_age_and_logs_once(
        self,
        client: httpx.AsyncClient,
        queries: InMemoryQueries,
        monkeypatch: pytest.MonkeyPatch,
        path: str,
    ) -> None:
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

        response = await client.get(path)
        assert response.status_code == 200
        assert age_calls == 1
        assert aggregate_calls == 1


class TestActions:
    async def test_cancel_job(self, client: httpx.AsyncClient, queries: InMemoryQueries) -> None:
        (job_id,) = await queries.enqueue("ep", None)
        response = await client.post(f"/jobs/{job_id}/cancel")
        assert response.status_code == 204
        assert response.headers["HX-Refresh"] == "true"
        assert await queries.queue_job_by_id(job_id) is None

    async def test_requeue_selected(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue("ep", None)
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "failed", None)])

        response = await client.post("/jobs/requeue", data={"ids": str(job.id)})
        assert response.status_code == 204
        refreshed = await queries.queue_job_by_id(job.id)
        assert refreshed is not None
        assert refreshed.status == "queued"

    async def test_requeue_with_live_dedupe_key_answers_409(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue("ep", None, dedupe_key="k")
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "failed", None)])
        await queries.enqueue("ep", None, dedupe_key="k")

        response = await client.post("/jobs/requeue", data={"ids": str(job.id)})
        assert response.status_code == 409
        assert "dedupe key" in response.text
        assert response.headers["HX-Reswap"] == "afterbegin"
        assert [failed.id for failed in await queries.list_failed_jobs()] == [job.id]

    async def test_requeue_without_ids_is_noop(self, client: httpx.AsyncClient) -> None:
        assert (await client.post("/jobs/requeue", data={})).status_code == 204

    async def test_cross_site_post_rejected(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        (job_id,) = await queries.enqueue("ep", None)
        response = await client.post(
            f"/jobs/{job_id}/cancel",
            headers={"sec-fetch-site": "cross-site"},
        )
        assert response.status_code == 403
        assert await queries.queue_job_by_id(job_id) is not None

    async def test_same_origin_post_accepted(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        (job_id,) = await queries.enqueue("ep", None)
        response = await client.post(
            f"/jobs/{job_id}/cancel",
            headers={"sec-fetch-site": "same-origin"},
        )
        assert response.status_code == 204

    async def test_foreign_origin_post_forbidden(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        """A POST from a foreign Origin without Sec-Fetch-Site receives 403 (#1128)."""
        (job_id,) = await queries.enqueue("ep", None)
        response = await client.post(
            f"/jobs/{job_id}/cancel",
            headers={"origin": "https://evil.example"},
        )
        assert response.status_code == 403


class TestBasicAuth:
    async def test_auth_matrix(
        self, monkeypatch: pytest.MonkeyPatch, queries: InMemoryQueries
    ) -> None:
        monkeypatch.setenv(user_env(), "admin")
        monkeypatch.setenv(password_env(), "hunter2")
        auth = create_basic_auth_dependency()
        assert auth is not None

        app = FastAPI()
        app.state.pgq_queries = queries
        app.include_router(create_web_router(dependencies=[Depends(auth)], include_sse=False))
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            assert (await client.get("/")).status_code == 401
            assert (await client.get("/", auth=("admin", "wrong"))).status_code == 401
            assert (await client.get("/", auth=("admin", "hunter2"))).status_code == 200
            healthz = await client.get("/healthz")
            assert healthz.status_code == 200
            assert healthz.json() == {"status": "ok"}

    async def test_create_web_app_healthz_open_when_auth_enabled(
        self, monkeypatch: pytest.MonkeyPatch, queries: InMemoryQueries
    ) -> None:
        from pgqueuer.adapters.web.app import create_web_app

        monkeypatch.setenv(user_env(), "admin")
        monkeypatch.setenv(password_env(), "hunter2")
        app = create_web_app()
        app.state.pgq_queries = queries
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            assert (await client.get("/")).status_code == 401
            healthz = await client.get("/healthz")
            assert healthz.status_code == 200
            assert healthz.json() == {"status": "ok"}


class TestCreateWebApp:
    def test_warns_when_unauthenticated(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        from pgqueuer.adapters.web.app import create_web_app

        monkeypatch.delenv(user_env(), raising=False)
        monkeypatch.delenv(password_env(), raising=False)
        with caplog.at_level("WARNING", logger="pgqueuer"):
            create_web_app()
        assert any("WITHOUT authentication" in r.getMessage() for r in caplog.records)

    def test_no_warning_when_auth_configured(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        from pgqueuer.adapters.web.app import create_web_app

        monkeypatch.setenv(user_env(), "admin")
        monkeypatch.setenv(password_env(), "hunter2")
        with caplog.at_level("WARNING", logger="pgqueuer"):
            create_web_app()
        assert not any("WITHOUT authentication" in r.getMessage() for r in caplog.records)


class TestRouterWithoutSse:
    async def test_events_route_absent(self, queries: InMemoryQueries) -> None:
        app = FastAPI()
        app.state.pgq_queries = queries
        app.include_router(create_web_router(include_sse=False))
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
            assert (await client.get("/events")).status_code == 404
            assert (await client.get("/")).status_code == 200


class TestBroadcaster:
    async def test_debounced_fanout(self, queries: InMemoryQueries) -> None:
        driver: InMemoryDriver = queries.driver
        broadcaster = Broadcaster(
            driver=driver,
            channel=queries.qbq.settings.channel,
            debounce=timedelta(milliseconds=10),
        )
        await broadcaster.start()

        stream = broadcaster.stream()
        assert (await anext(stream)).startswith("retry:")

        await queries.enqueue(["ep"] * 3, [None] * 3, [0] * 3)
        frame = await asyncio.wait_for(anext(stream), timeout=2)
        assert "queue-change" in frame

        # The burst above collapsed into one pending signal at most.
        assert broadcaster.subscribers
        assert all(q.qsize() <= 1 for q in broadcaster.subscribers)
        await stream.aclose()
        assert not broadcaster.subscribers


class TestRenderPayload:
    def test_none_is_empty(self) -> None:
        assert render_payload(None).kind == "empty"

    def test_json_pretty_printed(self) -> None:
        rendered = render_payload(b'{"a":1}')
        assert rendered.kind == "json"
        assert rendered.text == '{\n  "a": 1\n}'

    def test_plain_text(self) -> None:
        rendered = render_payload(b"hello world")
        assert rendered.kind == "text"
        assert rendered.text == "hello world"

    def test_binary_hex_preview(self) -> None:
        rendered = render_payload(bytes(range(256)) * 4)
        assert rendered.kind == "binary"
        assert "bytes total" in rendered.text

    @pytest.mark.parametrize("payload", (b"9" * 5000, b"[" * 100_000))
    def test_json_python_cannot_load_is_text(self, payload: bytes) -> None:
        assert render_payload(payload).kind == "text"


class TestSparklineSvg:
    def test_empty_values(self) -> None:
        assert sparkline_svg([]) == ""

    def test_bars_rendered(self) -> None:
        svg = sparkline_svg([0, 1, 2])
        assert svg.startswith("<svg")
        assert svg.count("<rect") == 3


class TestTemplateFormatters:
    @pytest.mark.parametrize(
        ("seconds", "expected"),
        [
            (None, "–"),
            (5, "5s"),
            (65, "1m 5s"),
            (3660, "1h 1m"),
            (90000, "1d 1h"),
        ],
    )
    def test_fmt_age(self, seconds: float | None, expected: str) -> None:
        assert fmt_age(seconds) == expected

    @pytest.mark.parametrize(
        ("seconds", "expected"),
        [
            (None, "–"),
            (0.25, "250ms"),
            (5.5, "5.50s"),
            (65, "1m 5s"),
        ],
    )
    def test_fmt_duration(self, seconds: float | None, expected: str) -> None:
        assert fmt_duration(seconds) == expected

    def test_fmt_dt(self) -> None:
        assert fmt_dt(None) == "–"
        aware = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
        assert fmt_dt(aware) == "2026-01-02 03:04:05"

    def test_fmt_rate(self) -> None:
        assert fmt_rate(None) == "–"
        assert fmt_rate(0.123) == "12.3%"


class TestChartSlots:
    def now(self) -> datetime:
        return datetime(2026, 7, 19, 12, 0, tzinfo=UTC)

    def bucket(
        self, minutes_ago: int, status: types.JOB_STATUS, count: int
    ) -> models.ThroughputBucket:
        return models.ThroughputBucket(
            bucket=self.now() - timedelta(minutes=minutes_ago),
            entrypoint=QueueEntrypoint("ep"),
            status=status,
            count=count,
        )

    def test_counts_conserved_and_routed(self) -> None:
        series = [
            self.bucket(30, "successful", 7),
            self.bucket(30, "exception", 2),
            self.bucket(30, "failed", 1),
            self.bucket(30, "canceled", 4),
            self.bucket(5, "successful", 3),
        ]
        slots = chart_slots(series, timedelta(hours=1), end=self.now())
        assert sum(s.successful for s in slots) == 10
        assert sum(s.errors for s in slots) == 3
        assert sum(s.canceled for s in slots) == 4

    def test_non_terminal_dropped(self) -> None:
        slots = chart_slots([self.bucket(30, "queued", 5)], timedelta(hours=1), end=self.now())
        assert all(s.total == 0 for s in slots)

    def test_slot_boundaries_cover_window(self) -> None:
        slots = chart_slots([], timedelta(hours=1), end=self.now())
        assert len(slots) == 60
        assert slots[0].start == self.now() - timedelta(hours=1)
        assert slots[-1].end == self.now()

    def test_mid_minute_end_preserves_oldest_overlapping_bucket(self) -> None:
        end = datetime(2026, 7, 19, 12, 0, 30, tzinfo=UTC)
        # Window is [11:00:30, 12:00:30]; a job at 11:00:45 is binned to 11:00:00.
        series = [
            models.ThroughputBucket(
                bucket=datetime(2026, 7, 19, 11, 0, 0, tzinfo=UTC),
                entrypoint=QueueEntrypoint("ep"),
                status="successful",
                count=3,
            ),
        ]
        slots = chart_slots(series, timedelta(hours=1), end=end)
        assert slots[0].successful == 3


class TestThroughputChartSvg:
    def test_stacked_rects_and_tooltip(self) -> None:
        now = datetime(2026, 7, 19, 12, 0, tzinfo=UTC)
        slot = ChartSlot(
            start=now - timedelta(minutes=1),
            end=now,
            successful=5,
            errors=2,
            canceled=1,
        )
        svg = throughput_chart_svg([slot])
        assert svg.count("<rect") == 3
        assert 'class="successful"' in svg
        assert 'class="errors"' in svg
        assert 'class="canceled"' in svg
        assert "5 successful · 2 errors · 1 canceled" in svg
        assert "11:59–12:00 UTC" in svg
        assert throughput_chart_svg([]) == ""


class TestOverviewChart:
    async def test_overview_renders_chart_after_completions(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue("ep", None)
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "successful", None)])
        response = await client.get("/")
        assert response.status_code == 200
        assert '<svg class="tchart"' in response.text
        assert "successful 1" in response.text

    async def test_overview_shows_recent_held_failures(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue("ep", None)
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "failed", None)])
        response = await client.get("/")
        card = re.search(r'<div class="card alert">.{0,60}failed \(1h\)', response.text)
        assert card is not None
        assert '<span class="value">1</span>' in card.group()

    async def test_overview_empty_chart_message(self, client: httpx.AsyncClient) -> None:
        response = await client.get("/")
        assert "No jobs finished in the last hour." in response.text
        assert "tchart" not in response.text


class TestGotoJob:
    async def test_numeric_redirects_to_detail(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        (job_id,) = await queries.enqueue("ep", None)
        response = await client.get("/jobs/goto", params={"id": f" {job_id} "})
        assert response.status_code == 307
        assert response.headers["location"].endswith(f"/jobs/{job_id}")

    @pytest.mark.parametrize("bad", ["-1; drop", "²", "12.5", "", "9" * 5000])
    async def test_garbage_redirects_to_jobs(self, client: httpx.AsyncClient, bad: str) -> None:
        response = await client.get("/jobs/goto", params={"id": bad})
        assert response.status_code == 307
        assert response.headers["location"].endswith("/jobs")

    async def test_jump_box_in_header(self, client: httpx.AsyncClient) -> None:
        response = await client.get("/")
        assert 'action="http://testserver/jobs/goto"' in response.text


class TestBadInput:
    @pytest.mark.parametrize(
        "url",
        [
            "/jobs?page=999999999999999999999",
            "/partials/jobs?page=999999999999999999999",
            "/jobs/99999999999999999999",
            "/jobs/-99999999999999999999",
            "/workers?stale_after=999999999999999",
            "/partials/workers?stale_after=999999999999999",
            "/jobs?entrypoint=%00",
        ],
    )
    async def test_get_is_rejected(self, client: httpx.AsyncClient, url: str) -> None:
        assert (await client.get(url)).status_code == 422

    @pytest.mark.parametrize("raw", ["abc", "99999999999999999999", "-99999999999999999999"])
    async def test_requeue_id_is_rejected(self, client: httpx.AsyncClient, raw: str) -> None:
        response = await client.post("/jobs/requeue", data={"ids": raw})
        assert response.status_code == 422

    @pytest.mark.parametrize("raw", ["99999999999999999999", "-99999999999999999999"])
    async def test_cancel_id_is_rejected(self, client: httpx.AsyncClient, raw: str) -> None:
        response = await client.post(f"/jobs/{raw}/cancel")
        assert response.status_code == 422


def test_router_builds_without_python_multipart(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fastapi extra has no python-multipart, and the router must still build."""
    monkeypatch.setitem(sys.modules, "python_multipart", None)
    monkeypatch.setitem(sys.modules, "multipart", None)
    create_web_router()


class TestFailuresSelectAll:
    async def test_header_checkbox_present_with_held_jobs(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await queries.enqueue("ep", None)
        (job,) = await dequeue_all(queries, "ep")
        await queries.log_jobs([(job, "failed", None)])
        response = await client.get("/failures")
        assert 'aria-label="Select all"' in response.text


class TestJobsPagination:
    async def fill(self, queries: InMemoryQueries, count: int) -> None:
        for _ in range(count):
            await queries.enqueue("page_ep", None)

    async def test_first_page_links_forward_only(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await self.fill(queries, page_size() + 1)
        response = await client.get("/partials/jobs")
        assert response.status_code == 200
        assert "older »" in response.text
        assert "page=2" in response.text
        assert "« newer" not in response.text

    async def test_second_page_links_back(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await self.fill(queries, page_size() + 1)
        response = await client.get("/partials/jobs", params={"page": 2})
        assert response.status_code == 200
        assert "« newer" in response.text
        assert "older »" not in response.text
        assert response.text.count("<tr id=") == 1

    async def test_page_clamped_to_one(
        self, client: httpx.AsyncClient, queries: InMemoryQueries
    ) -> None:
        await self.fill(queries, 1)
        response = await client.get("/partials/jobs", params={"page": 0})
        assert response.status_code == 200
        assert "page 1" in response.text
