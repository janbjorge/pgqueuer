"""The fixed checks that QueueManager makes for a repository without verify_schema."""

from __future__ import annotations

from typing import cast

import pytest

from pgqueuer.adapters.persistence.qb import QueryBuilderEnvironment
from pgqueuer.core.qm import QueueManager
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import Channel
from pgqueuer.ports import RepositoryPort

INSTALL = "Please run 'pgq install' to set up the necessary tables."
UPGRADE = "Please run 'pgq upgrade' to ensure all schema changes are applied."
COLUMNS = (
    ("pgqueuer", "updated"),
    ("pgqueuer", "heartbeat"),
    ("pgqueuer", "queue_manager_id"),
    ("pgqueuer", "execute_after"),
    ("pgqueuer", "headers"),
    ("pgqueuer", "attempts"),
    ("pgqueuer", "slot"),
    ("pgqueuer", "cancel_requested"),
    ("pgqueuer_log", "traceback"),
)
INDEXES = (
    ("pgqueuer_log", "pgqueuer_log_job_id_status"),
    ("pgqueuer", "pgqueuer_picked_slot_idx"),
)


class CustomRepository:
    """Answers each probe, in order; *missing* is the one object it lacks."""

    def __init__(self, missing: tuple[str, ...] | None) -> None:
        self.qbe = QueryBuilderEnvironment(DBSettings(prefix=""))
        self.missing = missing
        self.asked: list[tuple[str, ...]] = []

    def answer(self, *probe: str) -> bool:
        self.asked.append(probe)
        return probe != self.missing

    async def has_table(self, table: str) -> bool:
        return self.answer(table)

    async def table_has_column(self, table: str, column: str) -> bool:
        return self.answer(table, column)

    async def has_user_defined_enum(self, key: str, enum: str) -> bool:
        return self.answer(key, enum)

    async def table_has_index(self, table: str, index: str) -> bool:
        return self.answer(table, index)

    async def has_function(self, function: str) -> bool:
        return self.answer(function)

    async def has_trigger(self, trigger: str) -> bool:
        return self.answer(trigger)


def manager(repository: CustomRepository) -> QueueManager:
    return QueueManager(cast(RepositoryPort, repository), channel=Channel("test"))


async def test_every_object_is_checked_once_in_order() -> None:
    repository = CustomRepository(missing=None)
    await manager(repository).verify_structure()
    assert repository.asked == [
        ("pgqueuer",),
        ("pgqueuer_statistics",),
        ("pgqueuer_log",),
        *COLUMNS,
        ("canceled", "pgqueuer_status"),
        ("failed", "pgqueuer_status"),
        *INDEXES,
        ("fn_pgqueuer_changed",),
        ("tg_pgqueuer_changed",),
    ]


@pytest.mark.parametrize(
    ("missing", "message"),
    [
        *(
            ((table,), f"The required table '{table}' is missing. {INSTALL}")
            for table in ("pgqueuer", "pgqueuer_statistics")
        ),
        (("pgqueuer_log",), "The pgqueuer_log table is missing please run 'pgq upgrade'"),
        *(
            (
                (table, column),
                f"The required column '{column}' is missing in the '{table}' table. {UPGRADE}",
            )
            for table, column in COLUMNS
        ),
        *(
            (
                (key, "pgqueuer_status"),
                f"The pgqueuer_status is missing the '{key}' type, please run 'pgq upgrade'",
            )
            for key in ("canceled", "failed")
        ),
        *(
            (
                (table, index),
                f"The required index '{index}' is missing in the '{table}' table. {UPGRADE}",
            )
            for table, index in INDEXES
        ),
        (
            ("fn_pgqueuer_changed",),
            f"The required function 'fn_pgqueuer_changed' is missing. {UPGRADE}",
        ),
        (
            ("tg_pgqueuer_changed",),
            f"The required trigger 'tg_pgqueuer_changed' is missing. {UPGRADE}",
        ),
    ],
)
async def test_a_missing_object_is_named(missing: tuple[str, ...], message: str) -> None:
    with pytest.raises(RuntimeError) as raised:
        await manager(CustomRepository(missing)).verify_structure()
    assert str(raised.value) == message
