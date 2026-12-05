from __future__ import annotations

import sys

import pytest

import pgqueuer
from pgqueuer.adapters.persistence.schema_ddl import provenance
from pgqueuer.domain.settings import DBSettings


def test_package_version_is_the_built_release() -> None:
    built = pytest.importorskip("pgqueuer._version")
    assert pgqueuer.__version__ == built.version
    assert provenance(DBSettings()).startswith(f"-- pgqueuer {built.version} ")


def test_source_checkout_without_a_build_reports_0_0_0(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "pgqueuer._version", None)
    assert pgqueuer.__version__ == "0.0.0"
    assert provenance(DBSettings()).startswith("-- pgqueuer 0.0.0 ")


def test_names_the_docs_import_resolve_on_the_package() -> None:
    """The names the docs import from pgqueuer resolve on the package."""
    for name in (
        "AbstractEntrypointExecutor",
        "CompletionWatcher",
        "ConnectionSettings",
        "Context",
        "LogfireTracing",
        "OpenTelemetryTracing",
        "QueueExecutionMode",
        "Schedule",
        "ScheduleContext",
        "SentryTracing",
        "SyncPsycopgDriver",
        "SyncQueries",
        "connect_asyncpg",
        "create_asyncpg_pool",
        "create_psycopg_pool",
    ):
        assert getattr(pgqueuer, name) is not None


def test_unknown_package_attribute_raises_attribute_error() -> None:
    with pytest.raises(AttributeError, match="module 'pgqueuer' has no attribute 'nonexistent'"):
        _ = pgqueuer.nonexistent  # type: ignore[attr-defined]  # ty: ignore[missing-attribute]
