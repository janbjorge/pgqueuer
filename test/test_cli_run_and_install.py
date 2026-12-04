from __future__ import annotations

import os
import re
import signal
import subprocess
import sys
import textwrap
import time
from datetime import timedelta
from pathlib import Path

import psycopg
import pytest
from typer.testing import CliRunner

from pgqueuer.adapters.cli import supervisor
from pgqueuer.adapters.cli.cli import create_app
from pgqueuer.domain.settings import DBSettings
from test.helpers import env_from_dsn


def quickstart_block(tab: str) -> str:
    """Return the Python code under a tab of the Quick Start page."""
    page = Path("docs/getting-started/quickstart.md").read_text(encoding="utf-8")
    block = re.search(
        rf'^=== "{re.escape(tab)}"\n\n    ```python\n(.*?)^    ```', page, re.MULTILINE | re.DOTALL
    )
    assert block, f'The Quick Start has no Python block under the tab "{tab}".'
    return textwrap.dedent(block[1])


@pytest.mark.skipif(
    sys.platform.startswith("win"), reason="SIGINT process signaling differs on Windows"
)
@pytest.mark.parametrize("tab", [None, "asyncpg", "asyncpg pool", "psycopg"])
def test_cli_run_handles_sigint_gracefully(dsn: str, tmp_path: Path, tab: str | None) -> None:
    """
    Spawn the CLI worker with examples.consumer:main or a Quick Start tab and
    ensure it shuts down cleanly when sent SIGINT.

    Accepts exit codes 0 (graceful) or 130 (default SIGINT termination) to avoid
    flakiness across environments while still asserting proper signal handling.
    """
    env = os.environ.copy()
    env.update(env_from_dsn(dsn))
    # Unbuffered so logs appear promptly (mirrors CI step)
    env["PYTHONUNBUFFERED"] = "1"
    factory = "examples.consumer:main"
    if tab is not None:
        (tmp_path / "myapp.py").write_text(quickstart_block(tab), encoding="utf-8")
        env["PYTHONPATH"] = str(tmp_path)
        factory = "myapp:main"

    # Use -m to invoke the cli module; avoids relying on console script path.
    cmd = [
        sys.executable,
        "-m",
        "pgqueuer.adapters.cli.cli",
        "run",
        factory,
        "--dequeue-timeout",
        "1",
        "--batch-size",
        "1",
    ]

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )

    try:
        # Allow the worker to start; keep this short to not slow down test suite.
        time.sleep(2.0)
        proc.send_signal(signal.SIGINT)
        try:
            stdout, stderr = proc.communicate(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate()
            pytest.fail(
                f"CLI process failed to exit after SIGINT.\nSTDOUT:\n{stdout}\nSTDERR:\n{stderr}"
            )

        exit_code = proc.returncode
        # Provide rich debugging info on failure
        if exit_code not in (0, 130):
            pytest.fail(
                "Unexpected exit code "
                f"{exit_code} (expected 0 or 130).\n"
                f"STDOUT:\n{stdout}\n"
                f"STDERR:\n{stderr}"
            )
    finally:
        # Double safeguard in case of early exceptions
        if proc.poll() is None:
            proc.kill()


@pytest.mark.parametrize(
    ("tab", "call", "jobs"),
    [("Async", "import asyncio; asyncio.run(enqueue_jobs())", 10), ("Sync", "", 1)],
)
def test_quickstart_producer_enqueues_jobs(dsn: str, tab: str, call: str, jobs: int) -> None:
    """A Quick Start producer tab, run as a script, puts its jobs in the queue."""
    subprocess.run(
        [sys.executable, "-c", f"{quickstart_block(tab)}\n{call}"],
        env=os.environ | env_from_dsn(dsn),
        check=True,
    )
    with psycopg.connect(dsn, autocommit=True) as connection:
        count = connection.execute(f"SELECT count(*) FROM {DBSettings().queue_table}".encode())
        assert count.fetchone() == (jobs,)


def test_cli_install_upgrade_uninstall_cycle(dsn: str) -> None:
    """
    Exercise the full install -> verify present -> upgrade -> uninstall -> verify absent flow.

    The test DB provided by the 'dsn' fixture starts with PgQueuer objects
    already installed (template cloning). To mirror the exact CI sequence
    (which starts clean), we first perform an uninstall + verify absent, then
    proceed with the normal cycle.

    Sequence:
      1. uninstall (ignore failures if already absent)
      2. verify --expect absent
      3. install
      4. verify --expect present
      5. upgrade (idempotent / no-op if latest)
      6. uninstall
      7. verify --expect absent
    """
    runner = CliRunner()

    # Build base PG* env for each CLI invocation
    base_env = env_from_dsn(dsn)

    # Helper to invoke and assert success
    def invoke_ok(args: list[str], env: dict[str, str]) -> str:
        result = runner.invoke(create_app(), args, env=env)
        if result.exit_code != 0:
            pytest.fail(
                "Command failed:\n"
                f"args={args}\nexit_code={result.exit_code}\n"
                f"stdout={result.stdout}\nexc={result.exception}"
            )
        return result.stdout

    # 1. Ensure absent (uninstall). All objects are dropped with IF EXISTS,
    #    so this exits 0 even when nothing is installed.
    result_uninstall_initial = runner.invoke(create_app(), ["uninstall"], env=base_env)
    # Accept exit_code 0 only.
    if result_uninstall_initial.exit_code != 0:
        pytest.fail(
            "Initial uninstall failed:\n"
            f"stdout={result_uninstall_initial.stdout}\nexc={result_uninstall_initial.exception}"
        )

    # 2. verify absent
    result_verify_absent = runner.invoke(
        create_app(), ["verify", "--expect", "absent"], env=base_env
    )
    if result_verify_absent.exit_code != 0:
        pytest.fail(
            "verify --expect absent failed:\n"
            f"stdout={result_verify_absent.stdout}\nexc={result_verify_absent.exception}"
        )

    # 3. install (real execution keeps stdout free of SQL; use 'pgq sql install' for that)
    assert "CREATE TABLE" not in invoke_ok(["install"], base_env)

    # 4. verify present
    invoke_ok(["verify", "--expect", "present"], base_env)

    # 5. upgrade (should succeed even if no changes)
    assert "ALTER TABLE" not in invoke_ok(["upgrade"], base_env)

    # 6. uninstall
    assert "DROP TABLE" not in invoke_ok(["uninstall"], base_env)

    # 7. verify absent again
    invoke_ok(["verify", "--expect", "absent"], base_env)


def test_cli_install_refuses_an_installed_database(dsn: str) -> None:
    """Re-running install used to surface a raw DuplicateObjectError traceback.

    The dsn fixture arrives with PgQueuer already installed, which is the state
    a provisioning script that runs install twice would find.
    """
    env = env_from_dsn(dsn)

    result = CliRunner().invoke(create_app(), ["install"], env=env)

    assert result.exit_code == 1
    assert "already installed" in result.stderr
    assert "pgq upgrade" in result.stderr


def test_cli_upgrade_reports_drift_without_a_traceback(dsn: str) -> None:
    """Drift is the one failure here addressed to an operator, not a developer.

    It used to arrive on line 145 of a rich traceback through uvloop and asyncpg.
    """
    env = env_from_dsn(dsn)
    with psycopg.connect(dsn, autocommit=True) as connection:
        table = DBSettings().queue_table
        connection.execute(f"ALTER TABLE {table} ALTER COLUMN payload TYPE text".encode())

    result = CliRunner().invoke(create_app(), ["upgrade"], env=env)

    assert result.exit_code == 1
    assert "Traceback" not in result.stderr
    assert "no supported conversion" in result.stderr
    assert result.stdout.strip() == ""


def test_cli_verify_names_a_missing_column(dsn: str) -> None:
    table = DBSettings().queue_table
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(f"ALTER TABLE {table} DROP COLUMN headers".encode())

    result = CliRunner().invoke(
        create_app(), ["verify", "--expect", "present"], env=env_from_dsn(dsn)
    )

    assert result.exit_code == 1
    assert f"missing column '{table}.headers'" in result.stdout


def test_cli_verify_warns_on_a_missing_non_unique_index(dsn: str) -> None:
    name = f"{DBSettings().queue_table}_ep_ea_idx"
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(f"DROP INDEX {name}".encode())

    result = CliRunner().invoke(
        create_app(), ["verify", "--expect", "present"], env=env_from_dsn(dsn)
    )

    assert result.exit_code == 0, result.stdout
    assert f"warning: missing index '{name}'" in result.stdout


def test_cli_verify_absent_stops_on_a_queue_table_outside_current_schema(dsn: str) -> None:
    env = env_from_dsn(dsn)
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(b"CREATE SCHEMA tenant")
        connection.execute(
            f"ALTER DATABASE {env['PGDATABASE']} SET search_path TO tenant, public".encode()
        )

    result = CliRunner().invoke(create_app(), ["verify", "--expect", "absent"], env=env)

    assert result.exit_code == 1, result.output
    assert "resolves to the schema public" in str(result.exception)


@pytest.mark.parametrize("flag", ["--durability", "-d"])
def test_cli_upgrade_rejects_a_durability_flag(flag: str) -> None:
    result = CliRunner().invoke(create_app(), ["upgrade", flag, "volatile"])

    assert result.exit_code == 2
    assert "No such option" in result.output


@pytest.mark.parametrize(
    ("extra_args", "expected"),
    [
        ([], timedelta(seconds=30)),
        (["--heartbeat-timeout", "7"], timedelta(seconds=7)),
    ],
)
def test_cli_run_forwards_heartbeat_timeout(
    monkeypatch: pytest.MonkeyPatch,
    extra_args: list[str],
    expected: timedelta,
) -> None:
    """`pgq run` forwards --heartbeat-timeout (default 30s) to supervisor.runit (#674)."""
    captured: dict[str, object] = {}

    async def fake_runit(factory: object, **kwargs: object) -> None:
        captured.update(kwargs)

    monkeypatch.setattr(supervisor, "runit", fake_runit)
    result = CliRunner().invoke(create_app(), ["run", "examples.consumer:main", *extra_args])
    assert result.exit_code == 0, result.output
    assert captured["heartbeat_timeout"] == expected


def test_cli_upgrade_reports_converged_and_plans_the_delta(dsn: str) -> None:
    """`pgq upgrade` reports what it did on stderr; `--plan` prints only the delta on stdout."""
    runner = CliRunner()
    env = env_from_dsn(dsn)

    converged = runner.invoke(create_app(), ["upgrade"], env=env)
    assert converged.exit_code == 0, converged.stdout
    assert "already up to date" in converged.stderr
    assert converged.stdout.strip() == ""

    name = f"{DBSettings().queue_table}_ep_ea_idx"
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute(f"DROP INDEX {name}".encode())

    planned = runner.invoke(create_app(), ["upgrade", "--plan"], env=env)
    assert planned.exit_code == 0, planned.stdout
    assert planned.stdout.count("CREATE INDEX") == 1
    assert name in planned.stdout
    assert planned.stdout.startswith("-- pgqueuer ")
    assert "Would apply 1 statement." in planned.stderr

    applied = runner.invoke(create_app(), ["upgrade"], env=env)
    assert applied.exit_code == 0, applied.stdout
    assert "Applied 1 statement." in applied.stderr
    assert applied.stdout.strip() == ""

    assert "already up to date" in runner.invoke(create_app(), ["upgrade"], env=env).stderr
