"""The offline converge script, applied to a real database rather than read as text."""

from __future__ import annotations

import asyncpg

from pgqueuer.adapters.persistence import schema_ddl
from pgqueuer.adapters.persistence.query_helpers import cell
from pgqueuer.adapters.persistence.schema_inspect import inspect
from pgqueuer.adapters.persistence.schema_plan import plan
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.schema.declaration import target
from pgqueuer.domain.settings import DBSettings
from test.helpers import install_release


async def apply_converge_script(driver: AsyncpgDriver, settings: DBSettings) -> None:
    """One statement per round trip, as ``pgq sql upgrade | psql`` would."""
    for statement in schema_ddl.render_converge(settings):
        await driver.execute(statement)


async def relfilenode(driver: AsyncpgDriver, relation: str) -> int:
    """Changes whenever a table or index is physically rebuilt."""
    rows = await driver.fetch(
        "SELECT relfilenode FROM pg_class WHERE relname = $1",
        relation,
    )
    return cell(rows[0], "relfilenode", int)


async def index_definition(driver: AsyncpgDriver, index: str) -> str:
    rows = await driver.fetch(
        """SELECT pg_get_indexdef(index_class.oid) AS definition
        FROM pg_class index_class
        WHERE index_class.relname = $1 AND index_class.relkind = 'i'""",
        index,
    )
    return cell(rows[0], "definition", str)


async def test_the_script_does_not_rewrite_a_current_statistics_table(
    apgdriver: AsyncpgDriver,
) -> None:
    """The retype is guarded, so re-applying the script is not a table rewrite.

    Unguarded it fired every run, rewriting the table under ACCESS EXCLUSIVE
    for anyone piping ``pgq sql upgrade`` at an already-current database.
    """
    settings = DBSettings()
    before = await relfilenode(apgdriver, settings.statistics_table)

    await apply_converge_script(apgdriver, settings)

    assert await relfilenode(apgdriver, settings.statistics_table) == before


async def test_the_script_does_not_rebuild_current_redefined_indexes(
    apgdriver: AsyncpgDriver,
) -> None:
    settings = DBSettings()
    names = (
        f"{settings.queue_table}_ep_prio_id_idx",
        f"{settings.queue_table_log}_not_aggregated",
        f"{settings.queue_table_log}_status",
        f"{settings.statistics_table}_unique_count",
    )
    before = {name: await relfilenode(apgdriver, name) for name in names}

    await apply_converge_script(apgdriver, settings)

    assert {name: await relfilenode(apgdriver, name) for name in names} == before


async def test_the_script_rebuilds_a_stale_redefined_index(
    apgdriver: AsyncpgDriver,
) -> None:
    settings = DBSettings()
    name = f"{settings.queue_table_log}_not_aggregated"
    await apgdriver.execute(f"DROP INDEX {name};")
    await apgdriver.execute(
        f"CREATE INDEX {name} ON {settings.queue_table_log} USING btree (created);"
    )

    await apply_converge_script(apgdriver, settings)

    definition = await index_definition(apgdriver, name)
    assert "USING btree ((1)) WHERE (NOT aggregated)" in definition


async def test_the_script_rebuilds_a_stale_claim_index(apgdriver: AsyncpgDriver) -> None:
    settings = DBSettings()
    name = f"{settings.queue_table}_ep_prio_id_idx"
    await apgdriver.execute(f"DROP INDEX {name};")
    await apgdriver.execute(
        f"CREATE INDEX {name} ON {settings.queue_table} (entrypoint, priority DESC, id);"
    )

    await apply_converge_script(apgdriver, settings)

    assert "execute_after" in await index_definition(apgdriver, name)


async def test_the_script_rebuilds_a_stale_log_status_index(
    apgdriver: AsyncpgDriver,
) -> None:
    settings = DBSettings()
    name = f"{settings.queue_table_log}_status"
    await apgdriver.execute(f"DROP INDEX {name};")
    await apgdriver.execute(
        f"CREATE INDEX {name} ON {settings.queue_table_log} USING btree (status);"
    )

    await apply_converge_script(apgdriver, settings)

    definition = await index_definition(apgdriver, name)
    assert (
        f"USING btree (created DESC) WHERE (status = 'exception'::{settings.queue_status_type})"
        in definition
    )


async def test_the_script_folds_split_statistics_buckets(apgdriver: AsyncpgDriver) -> None:
    """Offline, like online, the unique index cannot build over split buckets."""
    settings = DBSettings()
    await install_release(apgdriver, "v0.18.10")
    await apgdriver.execute(
        """
        INSERT INTO pgqueuer_statistics
            (created, count, priority, time_in_queue, status, entrypoint)
        VALUES
            ('2024-01-01 00:00:00.100+00', 1, 0, '1 second', 'successful', 'split'),
            ('2024-01-01 00:00:00.200+00', 2, 0, '2 seconds', 'successful', 'split'),
            ('2024-01-01 00:00:00.000+00', 5, 0, '1 second', 'successful', 'alone')
        """
    )

    await apply_converge_script(apgdriver, settings)
    await apply_converge_script(apgdriver, settings)

    rows = await apgdriver.fetch(
        "SELECT entrypoint, count FROM pgqueuer_statistics ORDER BY entrypoint"
    )
    assert [(cell(row, "entrypoint", str), cell(row, "count", int)) for row in rows] == [
        ("alone", 5),
        ("split", 3),
    ]


async def test_a_rerun_takes_no_lock_that_blocks_writers(
    apgdriver: AsyncpgDriver,
    dsn: str,
) -> None:
    """A rerun on a current database does not wait behind an open writer."""
    settings = DBSettings(db_schema="pgq_rerun")  # Off search_path: defaults read back qualified.
    await apgdriver.execute(schema_ddl.render_install(settings))
    # An upgrade from v0.18 leaves this retired column, nullable.
    await apgdriver.execute(
        f"ALTER TABLE {settings.qualified.statistics_table} ADD COLUMN time_in_queue INTERVAL"
    )
    await apgdriver.execute("SET lock_timeout = '1s'")
    tables = ", ".join(settings.qualify(table.name) for table in target(settings).tables)
    async with (
        asyncpg.create_pool(dsn=dsn, min_size=1, max_size=1) as pool,
        pool.acquire() as writer,
        writer.transaction(),
    ):
        await writer.execute(f"LOCK TABLE {tables} IN ROW EXCLUSIVE MODE")
        await writer.fetchval(
            "SELECT nextval(pg_get_serial_sequence($1, 'id'))", settings.qualified.queue_table
        )

        await apply_converge_script(apgdriver, settings)


async def test_the_script_still_converges_the_oldest_release(apgdriver: AsyncpgDriver) -> None:
    """The guards let each statement run when the catalog shows work to do."""
    settings = DBSettings()
    await install_release(apgdriver, "v0.18.10")
    # The release has the current trigger. The drop gives the trigger guard work to do.
    await apgdriver.execute(f"DROP TRIGGER {settings.trigger} ON {settings.queue_table};")
    await apply_converge_script(apgdriver, settings)
    assert plan(await inspect(apgdriver, settings), target(settings), settings).statements == ()


async def test_a_rerun_does_not_scan_or_lock_current_statistics_table(
    apgdriver: AsyncpgDriver,
    dsn: str,
) -> None:
    """Re-running the converge script on a current DB does not scan or lock pgqueuer_statistics."""
    settings = DBSettings()
    await apgdriver.execute(
        f"""
        INSERT INTO {settings.statistics_table} (created, count, priority, status, entrypoint)
        SELECT NOW() - g * interval '1 second', 1, 0, 'successful', 'ep'
        FROM generate_series(1, 1000) g;
        """
    )
    await apgdriver.execute("SET lock_timeout = '500ms'")
    async with (
        asyncpg.create_pool(dsn=dsn, min_size=1, max_size=1) as pool,
        pool.acquire() as holder,
        holder.transaction(),
    ):
        # SHARE conflicts with ROW EXCLUSIVE (taken by UPDATE/DELETE in collapse_statistics).
        await holder.execute(f"LOCK TABLE {settings.statistics_table} IN SHARE MODE")
        await apply_converge_script(apgdriver, settings)
