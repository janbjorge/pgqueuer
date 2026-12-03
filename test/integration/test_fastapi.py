from __future__ import annotations

import queue
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager
from functools import partial
from http import HTTPStatus

import asyncpg
import pytest
from fastapi.testclient import TestClient

from examples import fastapi_worker
from examples.fastapi_usage import create_app
from pgqueuer import Job, PgQueuer, Queries, connect_asyncpg
from pgqueuer.db import AsyncpgDriver


@pytest.fixture(autouse=True)
def patch_asyncpg(dsn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        asyncpg,
        "create_pool",
        partial(asyncpg.create_pool, dsn=dsn),
    )


@pytest.fixture
def client() -> Generator[TestClient, None, None]:
    with TestClient(create_app()) as client:
        yield client


async def test_enqueue_and_size(
    client: TestClient,
    apgdriver: AsyncpgDriver,
) -> None:
    # Initial size check
    r1 = client.get("/queue-size")
    assert r1.status_code == HTTPStatus.OK
    assert sum(row["count"] for row in r1.json()) == 0

    # Enqueue job
    r2 = client.post("/reset_password_email", params={"user_name": "alice"})
    assert r2.status_code == HTTPStatus.CREATED

    # Check size after enqueue
    r3 = client.get("/queue-size")
    assert r3.status_code == HTTPStatus.OK
    assert any(
        row["entrypoint"] == "reset_email_by_user_name" and row["count"] == 1 for row in r3.json()
    )


async def test_fastapi_worker_example_runs_job_on_postgres(
    dsn: str,
    apgdriver: AsyncpgDriver,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The lifespan worker runs a job from PostgreSQL and stops when the app stops."""
    payloads = queue.Queue[bytes | None]()

    @asynccontextmanager
    async def create_pgqueuer() -> AsyncGenerator[PgQueuer, None]:
        async with connect_asyncpg(dsn) as connection:
            pgq = PgQueuer.from_asyncpg_connection(connection)

            @pgq.entrypoint("reset_email_by_user_name")
            async def reset_email_by_user_name(job: Job) -> None:
                payloads.put(job.payload)

            yield pgq

    with TestClient(fastapi_worker.create_app(create_pgqueuer)) as client:
        response = client.post("/reset_password_email", params={"user_name": "alice"})
        assert response.status_code == HTTPStatus.CREATED
        assert payloads.get(timeout=5) == b'{"user_name": "alice"}'
    assert caplog.records == []
    assert await Queries(apgdriver).queue_size() == []
