from __future__ import annotations

import pytest

from pgqueuer.domain.schema import model
from pgqueuer.domain.schema.declaration import target
from pgqueuer.domain.settings import DBSettings


def custom() -> DBSettings:
    return DBSettings(
        prefix="acme_",
        db_schema="billing",
    )


def all_names(schema: model.Schema) -> list[str]:
    return [
        *(enum.name for enum in schema.enums),
        *(table.name for table in schema.tables),
        *(index.name for index in schema.indexes),
        *(function.name for function in schema.functions),
        *(trigger.name for trigger in schema.triggers),
    ]


def test_every_object_carries_the_prefix() -> None:
    for name in all_names(target(custom())):
        assert name.startswith("acme_"), name


def test_target_is_recomputed_per_call() -> None:
    """Equal settings give equal but distinct values, so nothing is cached."""
    first, second = target(DBSettings()), target(DBSettings())
    assert first == second
    assert first is not second


def test_long_prefix_is_rejected() -> None:
    """A prefix that makes an object name longer than 63 bytes causes an error."""
    with pytest.raises(ValueError, match="63 bytes"):
        target(DBSettings(prefix="a" * 40))
