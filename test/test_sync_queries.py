from typing import Any

import psycopg
import pytest

from pgqueuer import db, queries


@pytest.mark.parametrize("N", (1, 2, 64))
async def test_queries_batch_put(
    pgdriver: db.SyncDriver,
    N: int,
) -> None:
    q = queries.SyncQueries(pgdriver)

    assert sum(x.count for x in q.queue_size()) == 0

    q.enqueue(
        ["placeholder"] * N,
        [f"{n}".encode() for n in range(N)],
        [0] * N,
    )

    assert sum(x.count for x in q.queue_size()) == N


async def test_enqueue_stores_a_psycopg_binary(pgdriver: db.SyncDriver) -> None:
    payload: Any = psycopg.Binary(b"x")
    queries.SyncQueries(pgdriver).enqueue("placeholder", payload)
    (row,) = pgdriver.fetch("SELECT payload FROM pgqueuer")
    assert row["payload"] == b"x"
