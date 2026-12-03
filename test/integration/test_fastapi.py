from __future__ import annotations

from collections.abc import Generator
from functools import partial
from http import HTTPStatus

import asyncpg
import pytest
from fastapi.testclient import TestClient

from examples.fastapi_usage import create_app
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
