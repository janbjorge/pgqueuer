"""Renderer shape checks for what reading the catalog back cannot show.

``test_schema_inspect.py`` proves the DDL is correct; these cover the settings
switches and the spellings PostgreSQL rewrites on the way in.
"""

from __future__ import annotations

import pytest

from pgqueuer.adapters.persistence.schema_ddl import render_install, render_uninstall, spelled
from pgqueuer.domain.settings import DBSettings, Durability


def test_install_starts_with_provenance() -> None:
    """The version is not asserted: a source checkout reports 0.0.0."""
    header = render_install(DBSettings(prefix="acme_", db_schema="billing")).splitlines()[0]
    assert header.startswith("-- pgqueuer ")
    assert "prefix='acme_'" in header
    assert "schema='billing'" in header
    assert "durability=durable" in header


@pytest.mark.parametrize(
    ("durability", "expected"),
    [(Durability.durable, 0), (Durability.balanced, 2), (Durability.volatile, 4)],
)
def test_durability_decides_which_tables_are_unlogged(
    durability: Durability,
    expected: int,
) -> None:
    install = render_install(DBSettings(durability=durability))
    assert install.count("CREATE UNLOGGED TABLE") == expected


def test_uninstall_drops_dependents_first_and_the_retired_type() -> None:
    lines = render_uninstall(DBSettings()).splitlines()
    assert all(line.startswith("DROP ") for line in lines)
    kinds = [line.split()[1] for line in lines]
    assert kinds == ["TRIGGER", "FUNCTION"] + ["TABLE"] * 4 + ["TYPE"] * 2
    assert "DROP TYPE IF EXISTS pgqueuer_statistics_status;" in lines


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("status", "billing.status"),
        ("'queued'::status", "'queued'::billing.status"),
        ("(status = 'queued'::status)", "(status = 'queued'::billing.status)"),
        ("'queued'::status_history", "'queued'::status_history"),
        ("status_history", "status_history"),
    ],
)
def test_spelled_qualifies_the_enum_and_not_a_column_sharing_its_name(
    value: str,
    expected: str,
) -> None:
    settings = DBSettings(db_schema="billing", queue_status_type="status")
    assert spelled(value, settings) == expected
