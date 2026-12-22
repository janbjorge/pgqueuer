from __future__ import annotations

import copy
import uuid
from datetime import timedelta

import asyncpg
import psycopg
import pytest

from pgqueuer.adapters.persistence import sqlstate
from pgqueuer.adapters.persistence.queries import (
    Queries,
    lost_capacity_slot_race,
    raising_duplicate_job,
)
from pgqueuer.domain.errors import DuplicateJobError
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import QueueEntrypoint, QueueManagerId
from pgqueuer.models import Job
from pgqueuer.queries import EntrypointExecutionParameter


def slot_index() -> str:
    return f"{DBSettings().queue_table}_picked_slot_idx"


def other_index() -> str:
    return f"{DBSettings().queue_table}_unique_dedupe_key"


class AsyncpgNamedUnique(asyncpg.UniqueViolationError):
    def __init__(self, constraint_name: str | None) -> None:
        super().__init__()
        self.constraint_name = constraint_name


class ConstraintDiag:
    def __init__(self, constraint_name: str | None) -> None:
        self.constraint_name = constraint_name


class PsycopgNamedUnique(Exception):  # noqa: N818 - stands in for a driver error
    """psycopg exposes the constraint on ``diag``, which is not settable on the real error."""

    sqlstate = sqlstate.SqlState.UNIQUE_VIOLATION

    def __init__(self, constraint_name: str | None) -> None:
        super().__init__()
        self.diag = ConstraintDiag(constraint_name)


@pytest.mark.parametrize(
    "exc, lost",
    (
        (AsyncpgNamedUnique(slot_index()), True),
        (PsycopgNamedUnique(slot_index()), True),
        (asyncpg.DeadlockDetectedError(), True),
        (psycopg.errors.DeadlockDetected(), True),
        (AsyncpgNamedUnique(other_index()), False),
        (PsycopgNamedUnique(other_index()), False),
        (asyncpg.UniqueViolationError(), False),
        (psycopg.errors.UniqueViolation(), False),
        (asyncpg.SerializationError(), False),
        (psycopg.errors.NotNullViolation(), False),
        (ValueError("not from the database"), False),
    ),
)
def test_lost_capacity_slot_race_matches_only_the_slot_index(
    exc: Exception,
    lost: bool,
) -> None:
    assert lost_capacity_slot_race(exc, slot_index()) is lost


class FetchBoom:
    def __init__(self, exc: Exception) -> None:
        self.exc = exc

    async def fetch(self, query: str, *args: object) -> list[dict[str, object]]:
        raise self.exc


async def dequeue_jobs(driver: object) -> list[Job]:
    return await Queries(driver).dequeue(  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]
        batch_size=1,
        entrypoints={QueueEntrypoint("fetch"): EntrypointExecutionParameter(1)},
        queue_manager_id=QueueManagerId(uuid.uuid4()),
        global_concurrency_limit=None,
        heartbeat_timeout=timedelta(seconds=30),
    )


async def test_dequeue_returns_empty_on_slot_unique_violation() -> None:
    assert await dequeue_jobs(FetchBoom(AsyncpgNamedUnique(slot_index()))) == []
    assert await dequeue_jobs(FetchBoom(PsycopgNamedUnique(slot_index()))) == []
    assert await dequeue_jobs(FetchBoom(asyncpg.DeadlockDetectedError())) == []


async def test_dequeue_reraises_unrelated_unique_violation() -> None:
    with pytest.raises(asyncpg.UniqueViolationError):
        await dequeue_jobs(FetchBoom(AsyncpgNamedUnique(other_index())))
    with pytest.raises(PsycopgNamedUnique):
        await dequeue_jobs(FetchBoom(PsycopgNamedUnique(other_index())))
    with pytest.raises(asyncpg.UniqueViolationError):
        await dequeue_jobs(FetchBoom(asyncpg.UniqueViolationError()))


def test_raising_duplicate_job_translates_unique_violation() -> None:
    exc = asyncpg.UniqueViolationError()
    with pytest.raises(DuplicateJobError) as raised, raising_duplicate_job(["k"]):
        raise exc
    assert raised.value.dedupe_key == ["k"]
    assert raised.value.__cause__ is exc


def test_duplicate_job_error_names_the_keys() -> None:
    error = DuplicateJobError(["a", None, "b"])
    assert "Keys in the call: 'a', 'b'." in str(error)
    assert str(copy.copy(error)) == str(error)
    assert "requeue" in str(DuplicateJobError([]))


async def enqueue_job(driver: object) -> object:
    return await Queries(driver).enqueue("ep", None, dedupe_key="k")  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]


async def test_enqueue_propagates_non_unique_violations() -> None:
    with pytest.raises(asyncpg.DeadlockDetectedError):
        await enqueue_job(FetchBoom(asyncpg.DeadlockDetectedError()))
