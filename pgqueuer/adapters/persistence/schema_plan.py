"""Diff the installed schema against the declaration and emit only the delta."""

from __future__ import annotations

import dataclasses
import zlib
from enum import Enum
from typing import assert_never

from pgqueuer.adapters.persistence.schema_ddl import (
    collapse_statistics,
    render_column,
    render_enum,
    render_function,
    render_index,
    render_table,
    render_trigger,
    spelled,
    widen_id_sequence,
)
from pgqueuer.domain.errors import SchemaDriftError
from pgqueuer.domain.schema.declaration import retired
from pgqueuer.domain.schema.model import (
    Column,
    Index,
    MissingObject,
    MissingObjects,
    Plan,
    Schema,
    Table,
)
from pgqueuer.domain.schema.statistics import unique_count_name
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import IndexName, SqlType


def plan_namespace(live: Schema, settings: DBSettings) -> list[str]:
    if settings.db_schema and not live.namespace_exists:
        return [f"CREATE SCHEMA IF NOT EXISTS {settings.db_schema};"]
    return []


def plan_enums(live: Schema, declared: Schema, settings: DBSettings) -> list[str]:
    """Create absent enums; add absent labels one statement at a time.

    A value added by ``ALTER TYPE`` cannot be used in the transaction that
    added it, so the caller must not batch them.
    """
    found = {entry.name: entry for entry in live.enums}
    statements: list[str] = []
    for enum in declared.enums:
        installed = found.get(enum.name)
        if installed is None:
            statements.append(render_enum(enum, settings))
            continue
        statements += [
            f"ALTER TYPE {settings.qualify(enum.name)} ADD VALUE IF NOT EXISTS '{label}';"
            for label in enum.labels
            if label not in installed.labels
        ]
    return statements


def plan_columns(installed: Table, declared: Table, settings: DBSettings) -> list[str]:
    """Add absent columns, skipping serial and identity ones.

    A table that exists already has its id, and ``ADD COLUMN`` cannot add a
    serial primary key to one.
    """
    present = {entry.name for entry in installed.columns}
    qualified = settings.qualify(declared.name)
    return [
        f"ALTER TABLE {qualified} ADD COLUMN {render_column(column, settings)};"
        for column in declared.columns
        if column.kind == "plain" and column.name not in present
    ]


class ColumnChange(Enum):
    """How an installed column differs in type from the one declared."""

    widen_id = "widen_id"
    into_status_enum = "into_status_enum"
    unsupported = "unsupported"


def classify(installed: Column, declared: Column, settings: DBSettings) -> ColumnChange:
    """Only the two conversions PgQueuer has shipped are recognised."""
    if installed.type == SqlType("integer") and declared.type == SqlType("bigint"):
        return ColumnChange.widen_id
    if declared.type == SqlType(settings.queue_status_type):
        return ColumnChange.into_status_enum
    return ColumnChange.unsupported


def plan_column_type(
    installed: Column,
    declared: Column,
    table: Table,
    settings: DBSettings,
) -> list[str]:
    """Convert a column whose installed type is not the declared one.

    A kind change is a data question rather than a DDL one, so it is refused.
    """
    qualified = settings.qualify(table.name)
    drift = SchemaDriftError(
        table=table.name,
        column=declared.name,
        installed=installed.type,
        declared=declared.type,
    )
    if installed.kind != declared.kind:
        raise drift

    change = classify(installed, declared, settings)
    if change is ColumnChange.widen_id:
        # Rewrites the table under ACCESS EXCLUSIVE, so it is opt-out.
        if not settings.widen_id:
            return []
        return [f"ALTER TABLE {qualified} ALTER COLUMN {declared.name} TYPE bigint;"]
    if change is ColumnChange.into_status_enum:
        status = settings.qualified.queue_status_type
        return [
            (
                f"ALTER TABLE {qualified} ALTER COLUMN {declared.name} "
                f"TYPE {status} USING {declared.name}::TEXT::{status};"
            )
        ]
    if change is ColumnChange.unsupported:
        raise drift
    assert_never(change)


def skipped_widening(installed: Table, declared: Table, settings: DBSettings) -> list[str]:
    """Notes for an id column and its sequence, left narrow because ``widen_id`` is off.

    The sequence gets its own note because widening the column does not widen
    it, and the sequence is the half that runs out.
    """
    if settings.widen_id:
        return []
    qualified = settings.qualify(declared.name)
    found = {entry.name: entry for entry in installed.columns}
    notes = []
    for column in declared.columns:
        live_column = found.get(column.name)
        if live_column is None or live_column.type == column.type:
            continue
        if classify(live_column, column, settings) is ColumnChange.widen_id:
            notes.append(
                f"{declared.name}.{column.name} is still {live_column.type} and widening is "
                f"disabled. Run ALTER TABLE {qualified} "
                f"ALTER COLUMN {column.name} TYPE bigint out of band."
            )
    if installed.id_sequence_type not in (None, declared.id_sequence_type):
        notes.append(
            f"The id sequence behind {declared.name} is still {installed.id_sequence_type} "
            f"and widening is disabled. Widening the column leaves it capped: run "
            f"ALTER SEQUENCE ... AS BIGINT on what "
            f"pg_get_serial_sequence('{qualified}', 'id') returns."
        )
    return notes


def plan_column_constraints(
    installed: Column,
    declared: Column,
    table: Table,
    settings: DBSettings,
) -> list[str]:
    """Bring NOT NULL and DEFAULT into line; both are catalog-only changes.

    ``SET NOT NULL`` fails on an existing null, which is the correct outcome:
    PgQueuer must not fabricate a value to satisfy its own declaration.
    """
    qualified = settings.qualify(table.name)
    statements: list[str] = []
    if installed.not_null != declared.not_null:
        verb = "SET NOT NULL" if declared.not_null else "DROP NOT NULL"
        statements.append(f"ALTER TABLE {qualified} ALTER COLUMN {declared.name} {verb};")
    if installed.default != declared.default:
        change = (
            "DROP DEFAULT"
            if declared.default is None
            else f"SET DEFAULT {spelled(declared.default, settings)}"
        )
        statements.append(f"ALTER TABLE {qualified} ALTER COLUMN {declared.name} {change};")
    return statements


def plan_changed_columns(installed: Table, declared: Table, settings: DBSettings) -> list[str]:
    found = {entry.name: entry for entry in installed.columns}
    statements: list[str] = []
    for column in declared.columns:
        live_column = found.get(column.name)
        if live_column is None or live_column == column:
            continue
        if live_column.type != column.type:
            statements += plan_column_type(live_column, column, declared, settings)
        statements += plan_column_constraints(live_column, column, declared, settings)
    return statements


def plan_sequence(installed: Table, declared: Table, settings: DBSettings) -> list[str]:
    """Widen the id sequence, which ``ALTER COLUMN TYPE`` leaves capped.

    Resolved through ``pg_get_serial_sequence`` rather than assuming
    ``<table>_id_seq``: the catalog gives the sequence's type, not its name.
    """
    if installed.id_sequence_type in (None, declared.id_sequence_type) or not settings.widen_id:
        return []
    return [widen_id_sequence(declared.name, settings)]


def plan_constraints(installed: Table, declared: Table, settings: DBSettings) -> list[str]:
    present = set(installed.unique_constraints)
    qualified = settings.qualify(declared.name)
    return [
        f"ALTER TABLE {qualified} ADD UNIQUE ({', '.join(unique.columns)});"
        for unique in declared.unique_constraints
        if unique not in present
    ]


def plan_tables(live: Schema, declared: Schema, settings: DBSettings) -> list[str]:
    found = {entry.name: entry for entry in live.tables}
    statements: list[str] = []
    for table in declared.tables:
        installed = found.get(table.name)
        if installed is None:
            statements.append(render_table(table, settings))
            continue
        statements += plan_columns(installed, table, settings)
        statements += plan_changed_columns(installed, table, settings)
        statements += plan_sequence(installed, table, settings)
        statements += plan_constraints(installed, table, settings)
    return statements


def rewrite_note(installed: Table, declared: Table, settings: DBSettings) -> list[str]:
    """Warn before a retype, which is the one thing here that rewrites a table.

    Asked through ``plan_column_type`` rather than by matching types again, so
    a conversion the planner decided to skip is not announced.
    """
    found = {entry.name: entry for entry in installed.columns}
    columns = [
        column.name
        for column in declared.columns
        if (live_column := found.get(column.name)) is not None
        and live_column.type != column.type
        and plan_column_type(live_column, column, declared, settings)
    ]
    if not columns:
        return []
    return [
        (
            f"Upgrading {declared.name} rewrites it ({', '.join(columns)}). Postgres holds "
            f"ACCESS EXCLUSIVE for the whole rewrite, blocking enqueues, dequeues and reads, "
            f"for a time that scales with row count. Prefer a maintenance window."
        )
    ]


def table_notes(live: Schema, declared: Schema, settings: DBSettings) -> list[str]:
    found = {entry.name: entry for entry in live.tables}
    notes = durability_notes(live, declared, settings)
    for table in declared.tables:
        installed = found.get(table.name)
        if installed is not None:
            notes += rewrite_note(installed, table, settings)
            notes += skipped_widening(installed, table, settings)
            notes += unconverted_columns(installed, table)
    return notes


def unconverted_columns(installed: Table, declared: Table) -> list[str]:
    """Report what the planner has no statement for, rather than calling it current.

    A kind change alongside a type change already raises in ``plan_column_type``.
    """
    found = {entry.name: entry for entry in installed.columns}
    notes = []
    for column in declared.columns:
        live_column = found.get(column.name)
        if live_column is None:
            continue
        if live_column.type == column.type and live_column.kind != column.kind:
            notes.append(
                f"{declared.name}.{column.name} is {live_column.kind} in the database but "
                f"declared {column.kind}. Upgrade does not convert it; change it by hand."
            )
        if column.primary_key and not live_column.primary_key:
            notes.append(
                f"{declared.name}.{column.name} is not the primary key, which PgQueuer "
                f"declares it to be. Upgrade does not add one; add it by hand."
            )
    return notes


def rebuild_name(index: Index) -> IndexName:
    """Fixed width, so a long prefix cannot truncate it into the name it replaces."""
    return IndexName(f"pgq_rebuild_{zlib.crc32(index.name.encode()):08x}")


def plan_rebuild(index: Index, settings: DBSettings) -> list[str]:
    """Build the new definition beside the old, and only then swap it in.

    If the build fails, on a duplicate for instance, the old index is still
    there. The first DROP clears a replacement left behind by an interrupted
    run, which would otherwise fail the build on its name.
    """
    replacement = dataclasses.replace(index, name=rebuild_name(index))
    return [
        f"DROP INDEX IF EXISTS {settings.qualify(replacement.name)};",
        render_index(replacement, settings),
        f"DROP INDEX IF EXISTS {settings.qualify(index.name)};",
        f"ALTER INDEX {settings.qualify(replacement.name)} RENAME TO {index.name};",
    ]


def awaits_rename(index: Index, leftover: Index | None) -> bool:
    """Whether *leftover* is *index* under its rebuild name, so a rename finishes it."""
    return leftover is not None and dataclasses.replace(leftover, name=index.name) == index


def build_notes(live: Schema, declared: Schema) -> list[str]:
    """Warn before an index build: it blocks writes to its table until it finishes.

    A table that this plan creates is empty, so its indexes have no note. A rename
    that finishes a cut-off rebuild builds nothing, so it has no note either.
    """
    found = {entry.name: entry for entry in live.indexes}
    tables = {entry.name for entry in live.tables}
    notes = []
    for index in declared.indexes:
        installed = found.get(index.name)
        if installed == index or index.table not in tables:
            continue
        if installed is None and awaits_rename(index, found.get(rebuild_name(index))):
            continue
        verb = "creates" if installed is None else "rebuilds"
        notes.append(
            f"Upgrading {verb} {index.name}. Postgres holds a SHARE lock on {index.table} "
            f"for the whole build, blocking writes to it, for a time that scales with row "
            f"count. Prefer a maintenance window."
        )
    return notes


def plan_create(index: Index, leftover: Index | None, settings: DBSettings) -> list[str]:
    """Create an absent index, or finish a rebuild cut off between its drop and rename.

    A leftover replacement from an older declaration is dropped, not renamed in.
    """
    if awaits_rename(index, leftover):
        return [f"ALTER INDEX {settings.qualify(rebuild_name(index))} RENAME TO {index.name};"]
    stale = [] if leftover is None else [f"DROP INDEX {settings.qualify(leftover.name)};"]
    return [*stale, render_index(index, settings)]


def plan_collapse(index: Index, live: Schema, settings: DBSettings) -> list[str]:
    """Fold split statistics buckets before their unique index is built.

    Only for a table that is already there: a table this plan creates is empty.
    """
    if index.name != unique_count_name(settings):
        return []
    if index.table not in {entry.name for entry in live.tables}:
        return []
    return [collapse_statistics(settings)]


def plan_indexes(live: Schema, declared: Schema, settings: DBSettings) -> list[str]:
    """Create absent indexes; rebuild the ones defined differently.

    A live index PgQueuer does not declare is somebody else's, and is left alone.
    """
    found = {entry.name: entry for entry in live.indexes}
    statements: list[str] = []
    for index in declared.indexes:
        installed = found.get(index.name)
        if installed == index:
            continue
        statements += plan_collapse(index, live, settings)
        if installed is None:
            statements += plan_create(index, found.get(rebuild_name(index)), settings)
        else:
            statements += plan_rebuild(index, settings)
    return statements


def collapsed(body: str) -> str:
    """Function bodies compare on their tokens, not their indentation."""
    return " ".join(body.split())


def plan_routines(live: Schema, declared: Schema, settings: DBSettings) -> list[str]:
    functions = {entry.name: collapsed(entry.body) for entry in live.functions}
    triggers = {entry.name: entry for entry in live.triggers}
    statements: list[str] = []
    for function in declared.functions:
        installed = functions.get(function.name)
        if installed == collapsed(function.body):
            continue
        statements.append(render_function(function, settings, replace=installed is not None))
    for trigger in declared.triggers:
        if triggers.get(trigger.name) == trigger:
            continue
        statements.append(render_trigger(trigger, settings, replace=trigger.name in triggers))
    return statements


def plan_retired(live: Schema, settings: DBSettings) -> Plan:
    """Clean up what earlier releases created and this one does not declare.

    Conditional on the object being there: a database already cleaned up must
    plan nothing, or no upgrade could report itself converged.
    """
    gone = retired(settings)
    tables = {entry.name: entry for entry in live.tables}
    present = {entry.name for entry in live.indexes}
    statements = [
        f"DROP INDEX IF EXISTS {settings.qualify(name)};"
        for name in gone.indexes
        if name in present
    ]
    notes: list[str] = []

    for reference in gone.columns:
        table = tables.get(reference.table)
        if table is None:
            continue
        installed = next((entry for entry in table.columns if entry.name == reference.column), None)
        if installed is None:
            continue
        if installed.not_null:
            statements.append(
                f"ALTER TABLE {settings.qualify(reference.table)} "
                f"ALTER COLUMN {reference.column} DROP NOT NULL;"
            )
        notes.append(
            f"{reference.table}.{reference.column} is no longer used by PgQueuer. Once you no "
            f"longer need the data: ALTER TABLE {settings.qualify(reference.table)} "
            f"DROP COLUMN {reference.column};"
        )

    return Plan(statements=tuple(statements), notes=tuple(notes))


def plan_retired_types(live: Schema, settings: DBSettings) -> list[str]:
    """Last of all: a column references one until its retype has run."""
    present = {entry.name for entry in live.enums}
    return [
        f"DROP TYPE IF EXISTS {settings.qualify(name)};"
        for name in retired(settings).types
        if name in present
    ]


def durability_notes(live: Schema, declared: Schema, settings: DBSettings) -> list[str]:
    """Durability is never changed here; rewriting a table is ``pgq durability``."""
    found = {entry.name: entry for entry in live.tables}
    level = settings.durability.value
    return [
        f"{table.name} is {'UNLOGGED' if found[table.name].unlogged else 'LOGGED'}, but "
        f"PGQUEUER_DURABILITY={level} declares it {'UNLOGGED' if table.unlogged else 'LOGGED'}. "
        f"If the table is as intended, set PGQUEUER_DURABILITY to match; to change the table, "
        f"run 'pgq durability {level}'."
        for table in declared.tables
        if table.name in found and found[table.name].unlogged != table.unlogged
    ]


def plan(live: Schema, declared: Schema, settings: DBSettings) -> Plan:
    """Statements bringing *live* up to *declared*, in dependency order.

    Column work precedes index work so an index never covers a column the plan
    has yet to add or retype; retired types come last, since a column may
    still reference one. Nothing here drops a table or a column: an object the
    declaration does not name is somebody else's.
    """
    gone = plan_retired(live, settings)
    statements = (
        plan_namespace(live, settings)
        + plan_enums(live, declared, settings)
        + plan_tables(live, declared, settings)
        + list(gone.statements)
        + plan_indexes(live, declared, settings)
        + plan_routines(live, declared, settings)
        + plan_retired_types(live, settings)
    )
    notes = table_notes(live, declared, settings) + build_notes(live, declared) + list(gone.notes)
    return Plan(statements=tuple(statements), notes=tuple(notes))


def advisory_key(settings: DBSettings) -> int:
    """Lock number for one installation, keyed on the qualified queue table.

    ``zlib.crc32`` rather than ``hash()``: string hashing is randomised per
    process, and two concurrent upgrades must arrive at the same number.
    """
    return zlib.crc32(settings.qualified.queue_table.encode())


def missing(live: Schema, declared: Schema) -> MissingObjects:
    """Declared objects absent from *live*, by name; shape differences are the planner's.

    An absent table or enum stands in for the columns, indexes, trigger or labels it holds.
    """
    tables = {table.name: table for table in live.tables}
    enums = {enum.name: enum for enum in live.enums}
    blocking = list[MissingObject]()
    for table in declared.tables:
        installed = tables.get(table.name)
        if installed is None:
            blocking.append(MissingObject("table", table.name))
            continue
        present = {column.name for column in installed.columns}
        blocking += [
            MissingObject("column", f"{table.name}.{column.name}")
            for column in table.columns
            if column.name not in present
        ]
    for enum in declared.enums:
        if (installed_enum := enums.get(enum.name)) is None:
            blocking.append(MissingObject("enum", enum.name))
            continue
        blocking += [
            MissingObject("enum label", f"{enum.name}.{label}")
            for label in enum.labels
            if label not in installed_enum.labels
        ]
    live_indexes = {index.name for index in live.indexes}
    absent_indexes = [
        index
        for index in declared.indexes
        if index.table in tables and index.name not in live_indexes
    ]
    blocking += [MissingObject("index", index.name) for index in absent_indexes if index.unique]
    live_functions = {function.name for function in live.functions}
    blocking += [
        MissingObject("function", function.name)
        for function in declared.functions
        if function.name not in live_functions
    ]
    live_triggers = {trigger.name for trigger in live.triggers}
    blocking += [
        MissingObject("trigger", trigger.name)
        for trigger in declared.triggers
        if trigger.table in tables and trigger.name not in live_triggers
    ]
    return MissingObjects(
        blocking=tuple(blocking),
        speed_only=tuple(
            MissingObject("index", index.name) for index in absent_indexes if not index.unique
        ),
    )
