from __future__ import annotations

import pytest
from typer.testing import CliRunner

from pgqueuer.adapters.cli import cli, sql_cmd
from pgqueuer.adapters.cli.cli import create_app
from pgqueuer.domain.schema.model import Plan
from pgqueuer.domain.settings import DBSettings


def sql_commands() -> list[tuple[list[str], str]]:
    return [
        (["sql", "install"], "CREATE TYPE"),
        (["sql", "uninstall"], "DROP TABLE"),
        (["sql", "upgrade"], "ALTER TABLE"),
        (["sql", "durability", "volatile"], "SET UNLOGGED"),
        (["sql", "autovac"], "autovacuum_vacuum_scale_factor"),
    ]


@pytest.mark.parametrize(("args", "marker"), sql_commands())
def test_sql_commands_emit_sql(args: list[str], marker: str) -> None:
    """SQL on stdout: expected statements, semicolon-terminated, one trailing newline,
    no dash separator lines."""
    result = CliRunner().invoke(create_app(), args)
    assert result.exit_code == 0, result.output
    assert marker in result.output
    assert result.output.endswith(";\n")
    assert not result.output.endswith(";\n\n")
    assert not any(line.startswith("-----") for line in result.output.splitlines())


def test_sql_statements_are_left_aligned() -> None:
    """Top-level statements start at column 0; only inner structure (columns,
    plpgsql body) is indented."""
    uninstall = CliRunner().invoke(create_app(), ["sql", "uninstall"]).output
    assert all(line.startswith("DROP") for line in uninstall.splitlines() if line.strip())

    install = CliRunner().invoke(create_app(), ["sql", "install"]).output
    assert install.startswith("-- pgqueuer ")
    assert "\nCREATE TYPE" in install
    assert "\n    CREATE TABLE" not in install
    assert "\n    id bigserial" in install  # column indentation preserved


def test_sql_commands_are_deterministic() -> None:
    first = CliRunner().invoke(create_app(), ["sql", "upgrade"]).output
    second = CliRunner().invoke(create_app(), ["sql", "upgrade"]).output
    assert first == second


def test_sql_install_respects_prefix_and_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    # AppConfig.setup_env writes PGQUEUER_* into os.environ. Clear them for a
    # clean starting state; the autouse _restore_pgqueuer_env fixture in
    # conftest restores those keys afterward so the mutation cannot leak.
    monkeypatch.delenv("PGQUEUER_PREFIX", raising=False)
    monkeypatch.delenv("PGQUEUER_SCHEMA", raising=False)

    result = CliRunner().invoke(
        create_app(), ["--prefix", "foo_", "--schema", "myschema", "sql", "install"]
    )
    assert result.exit_code == 0, result.output
    assert "CREATE SCHEMA IF NOT EXISTS myschema;" in result.output
    assert "myschema.foo_pgqueuer" in result.output

    no_create = CliRunner().invoke(
        create_app(),
        ["--prefix", "foo_", "--schema", "myschema", "sql", "install", "--no-create-schema"],
    )
    assert "CREATE SCHEMA" not in no_create.output


@pytest.mark.parametrize(
    "args",
    [
        ["install"],
        ["uninstall"],
        ["upgrade"],
        ["durability", "volatile"],
        ["autovac"],
        ["autovac", "--rollback"],
    ],
)
def test_sql_commands_respect_prefix(monkeypatch: pytest.MonkeyPatch, args: list[str]) -> None:
    monkeypatch.delenv("PGQUEUER_PREFIX", raising=False)
    result = CliRunner().invoke(create_app(), ["--prefix", "foo_", "sql", *args])
    assert result.exit_code == 0, result.output
    assert "foo_pgqueuer" in result.output


@pytest.mark.parametrize("command", ["install", "upgrade"])
def test_sql_install_durability_option(command: str) -> None:
    result = CliRunner().invoke(create_app(), ["sql", command, "-d", "volatile"])
    assert result.exit_code == 0, result.output
    assert "CREATE UNLOGGED TABLE" in result.output


def test_sql_upgrade_widen_id_option() -> None:
    """Assert on the widening itself; DO blocks guard other converge steps too."""
    with_widen = CliRunner().invoke(create_app(), ["sql", "upgrade"]).output
    without_widen = CliRunner().invoke(create_app(), ["sql", "upgrade", "--no-widen-id"]).output
    assert "ALTER COLUMN id TYPE BIGINT" in with_widen
    assert "ALTER SEQUENCE %s AS BIGINT" in with_widen
    assert "ALTER COLUMN id TYPE BIGINT" not in without_widen
    assert "ALTER SEQUENCE %s AS BIGINT" not in without_widen


def test_a_rendered_plan_is_headed_and_empty_when_there_is_nothing_to_do() -> None:
    """A plan redirected to a file has to say which database it came from.

    Empty in, empty out: a converged database leaves an empty file rather than
    one holding a stray newline.
    """
    settings = DBSettings()
    assert sql_cmd.render_plan((), settings) == ""

    rendered = sql_cmd.render_plan(("ALTER TABLE pgqueuer ADD COLUMN slot bigint;",), settings)
    assert rendered.startswith("-- pgqueuer ")
    assert "'pgq sql upgrade'" in rendered
    assert rendered.endswith("ALTER TABLE pgqueuer ADD COLUMN slot bigint;")


def test_sql_autovac_rollback_option() -> None:
    result = CliRunner().invoke(create_app(), ["sql", "autovac", "--rollback"])
    assert "RESET" in result.output


@pytest.mark.parametrize(
    "args",
    [args for args, _ in sql_commands()] + [["sql", "autovac", "--rollback"]],
)
def test_sql_commands_never_connect(monkeypatch: pytest.MonkeyPatch, args: list[str]) -> None:
    def raiser(*args: object) -> None:
        raise AssertionError("sql emission must not reach the event loop")

    monkeypatch.setattr(cli, "asyncio_run", raiser)
    result = CliRunner().invoke(create_app(), args)
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize(
    "args",
    [
        ["install", "--dry-run"],
        ["uninstall", "--dry-run"],
        ["upgrade", "--dry-run"],
        ["durability", "volatile", "--dry-run"],
        ["autovac", "--dry-run"],
    ],
)
def test_dry_run_is_rejected(args: list[str]) -> None:
    result = CliRunner().invoke(create_app(), args)
    assert result.exit_code == 2
    assert "No such option" in result.output


@pytest.mark.parametrize(
    ("statements", "planned_only", "expected"),
    [
        ((), False, "PgQueuer schema is already up to date."),
        (("CREATE INDEX a ON t (c);",), False, "Applied 1 statement."),
        (("a;", "b;"), False, "Applied 2 statements."),
        (("a;", "b;"), True, "Would apply 2 statements."),
    ],
)
def test_report_upgrade_summarises_on_stderr(
    capsys: pytest.CaptureFixture[str],
    statements: tuple[str, ...],
    planned_only: bool,
    expected: str,
) -> None:
    """Summary and notes go to stderr so stdout carries only SQL."""
    cli.report_upgrade(Plan(statements=statements), planned_only=planned_only)

    captured = capsys.readouterr()
    assert captured.out == ""
    assert expected in captured.err


def test_report_upgrade_prefixes_notes(capsys: pytest.CaptureFixture[str]) -> None:
    cli.report_upgrade(Plan(notes=("time_in_queue is unused",)), planned_only=False)

    captured = capsys.readouterr()
    assert "note: time_in_queue is unused" in captured.err
    assert "already up to date" in captured.err


def test_sql_upgrade_widen_id_falls_back_to_env() -> None:
    env = {"PGQUEUER_WIDEN_ID": "false"}
    from_env = CliRunner().invoke(create_app(), ["sql", "upgrade"], env=env).output
    flag_wins = CliRunner().invoke(create_app(), ["sql", "upgrade", "--widen-id"], env=env).output
    assert "ALTER COLUMN id TYPE BIGINT" not in from_env
    assert "ALTER COLUMN id TYPE BIGINT" in flag_wins


def test_sql_install_durability_falls_back_to_env() -> None:
    env = {"PGQUEUER_DURABILITY": "volatile"}
    from_env = CliRunner().invoke(create_app(), ["sql", "install"], env=env).output
    flag_wins = (
        CliRunner().invoke(create_app(), ["sql", "install", "-d", "durable"], env=env).output
    )
    assert "UNLOGGED" in from_env
    assert "UNLOGGED" not in flag_wins
