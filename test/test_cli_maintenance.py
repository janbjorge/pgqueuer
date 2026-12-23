from __future__ import annotations

import pytest
from typer.testing import CliRunner

from pgqueuer import db, queries
from pgqueuer.adapters.cli.cli import create_app
from pgqueuer.adapters.persistence.qb import DBSettings
from test.helpers import env_from_dsn


def queue_table_storage(pgdriver: db.SyncDriver) -> tuple[object, object]:
    """Persistence and storage options of the queue table."""
    (row,) = pgdriver.fetch(
        "SELECT relpersistence::text AS persistence, reloptions AS options "
        f"FROM pg_class WHERE oid = '{DBSettings().queue_table}'::regclass"
    )
    return row["persistence"], row["options"]


@pytest.mark.parametrize(("level", "persistence"), [("volatile", "u"), ("durable", "p")])
def test_cli_durability_switches_the_queue_table(
    dsn: str,
    pgdriver: db.SyncDriver,
    level: str,
    persistence: str,
) -> None:
    result = CliRunner().invoke(create_app(), ["durability", level], env=env_from_dsn(dsn))

    assert result.exit_code == 0, result.output
    assert result.stderr.strip() == f"Set PgQueuer durability to {level}."
    assert queue_table_storage(pgdriver)[0] == persistence


def test_cli_autovac_applies_and_rolls_back(dsn: str, pgdriver: db.SyncDriver) -> None:
    env = env_from_dsn(dsn)

    applied = CliRunner().invoke(create_app(), ["autovac"], env=env)
    assert applied.exit_code == 0, applied.output
    assert applied.stderr.strip() == "Applied recommended autovacuum settings."
    assert "autovacuum" in str(queue_table_storage(pgdriver)[1])

    reset = CliRunner().invoke(create_app(), ["autovac", "--rollback"], env=env)
    assert reset.exit_code == 0, reset.output
    assert reset.stderr.strip() == "Reset autovacuum settings to defaults."
    assert "autovacuum" not in str(queue_table_storage(pgdriver)[1])


def test_cli_dashboard_prints_one_table(dsn: str, pgdriver: db.SyncDriver) -> None:
    queries.SyncQueries(pgdriver).enqueue("ep", None)

    result = CliRunner().invoke(create_app(), ["dashboard"], env=env_from_dsn(dsn))

    assert result.exit_code == 0, result.output
    assert "Entrypoint" in result.stdout
    assert result.stdout.count(" ep ") == 1


def test_cli_schedules_prints_a_table_and_removes_by_name(
    dsn: str, pgdriver: db.SyncDriver
) -> None:
    env = env_from_dsn(dsn)
    pgdriver.fetch(
        f"INSERT INTO {DBSettings().schedules_table} (expression, entrypoint, next_run) "
        "VALUES ('* * * * *', 'nightly', NOW()) RETURNING id"
    )

    listed = CliRunner().invoke(create_app(), ["schedules"], env=env)
    assert listed.exit_code == 0, listed.output
    assert "nightly" in listed.stdout

    removed = CliRunner().invoke(create_app(), ["schedules", "-r", "nightly"], env=env)
    assert removed.exit_code == 0, removed.output
    assert "nightly" not in removed.stdout


def test_cli_log_exceptions_hides_other_entries(dsn: str, pgdriver: db.SyncDriver) -> None:
    queries.SyncQueries(pgdriver).enqueue("ep", None)
    env = env_from_dsn(dsn)

    everything = CliRunner().invoke(create_app(), ["log"], env=env)
    assert everything.exit_code == 0, everything.output
    assert "queued" in everything.stdout

    exceptions = CliRunner().invoke(create_app(), ["log", "--exceptions"], env=env)
    assert exceptions.exit_code == 0, exceptions.output
    assert exceptions.stdout.strip() == "No log entries."
