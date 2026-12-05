"""Offline SQL emission commands; never connect to a database."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Annotated

import typer

from pgqueuer.adapters.persistence import qb, schema_ddl

# Shared option/argument definitions; the executing twins in cli.py reuse these
# so `pgq sql X` and `pgq X` stay flag-compatible without drifting help text.
DurabilityOption = Annotated[
    qb.Durability | None,
    typer.Option(
        "--durability",
        "-d",
        help="Durability level for tables. Defaults to PGQUEUER_DURABILITY.",
        show_default=False,
    ),
]
CreateSchemaOption = Annotated[
    bool,
    typer.Option(
        "--create-schema/--no-create-schema",
        help=(
            "Include CREATE SCHEMA IF NOT EXISTS when --schema is set. Disable when "
            "the role lacks CREATE on the database and the schema already exists."
        ),
    ),
]
WidenIdOption = Annotated[
    bool | None,
    typer.Option(
        "--widen-id/--no-widen-id",
        help=(
            "Widen legacy int4 id columns and sequences to BIGINT. Takes an "
            "ACCESS EXCLUSIVE lock and rewrites each table; use --no-widen-id "
            "to skip and apply the widening out-of-band. Defaults to PGQUEUER_WIDEN_ID."
        ),
        show_default=False,
    ),
]
DurabilityArgument = Annotated[
    qb.Durability,
    typer.Argument(
        help=(
            "The durability mode to set: 'volatile' (all unlogged), "
            "'balanced' (main table logged, others unlogged), 'durable' (all logged)."
        ),
    ),
]


def render_upgrade(settings: qb.DBSettings) -> str:
    return "\n\n".join(schema_ddl.render_converge(settings))


def render_plan(statements: Sequence[str], settings: qb.DBSettings) -> str:
    """A computed plan as a file: header first, so it cannot be mistaken for a migration.

    Empty when there is nothing to do, so a redirect leaves an empty file
    rather than one holding a stray newline.
    """
    if not statements:
        return ""
    header = (
        f"{schema_ddl.provenance(settings)}\n"
        "-- Computed from this database's catalog: the delta for this database\n"
        "-- only. Replaying it elsewhere assumes the other database drifted the\n"
        "-- same way. For a script that suits any installation of this release,\n"
        "-- use 'pgq sql upgrade'."
    )
    return "\n\n".join([header, *statements])


def render_durability(durability: qb.Durability, settings: qb.DBSettings) -> str:
    qbe = qb.QueryBuilderEnvironment(settings)
    return "\n\n".join(qbe.build_alter_durability_query(durability))


def render_autovac(rollback: bool, settings: qb.DBSettings) -> str:
    qbe = qb.QueryBuilderEnvironment(settings)
    return (
        qbe.build_optimize_autovacuum_rollback_query()
        if rollback
        else qbe.build_optimize_autovacuum_query()
    )


def db_settings(ctx: typer.Context) -> qb.DBSettings:
    settings: object = ctx.obj.settings
    if not isinstance(settings, qb.DBSettings):
        raise TypeError(f"expected DBSettings on the CLI context, got {type(settings).__name__}")
    return settings


def install(
    ctx: typer.Context,
    durability: DurabilityOption = None,
    create_schema: CreateSchemaOption = True,
) -> None:
    settings = db_settings(ctx)
    durability = settings.durability if durability is None else durability
    settings = settings.model_copy(update={"durability": durability})
    typer.echo(schema_ddl.render_install(settings, create_schema=create_schema))


def uninstall(ctx: typer.Context) -> None:
    typer.echo(schema_ddl.render_uninstall(db_settings(ctx)))


def upgrade(
    ctx: typer.Context,
    durability: DurabilityOption = None,
    widen_id: WidenIdOption = None,
) -> None:
    settings = db_settings(ctx)
    durability = settings.durability if durability is None else durability
    widen_id = settings.widen_id if widen_id is None else widen_id
    settings = settings.model_copy(update={"durability": durability, "widen_id": widen_id})
    typer.echo(render_upgrade(settings))


def durability(
    ctx: typer.Context,
    durability: DurabilityArgument,
) -> None:
    typer.echo(render_durability(durability, db_settings(ctx)))


def autovac(
    ctx: typer.Context,
    rollback: bool = typer.Option(False, help="Reset to defaults instead."),
) -> None:
    typer.echo(render_autovac(rollback, db_settings(ctx)))


def create_sql_app() -> typer.Typer:
    sql_app = typer.Typer(
        help=(
            "Emit PgQueuer SQL to stdout without connecting to a database. "
            "Output is deterministic, semicolon-terminated SQL suitable for "
            "piping to psql or saving as a migration file."
        ),
        no_args_is_help=True,
    )
    sql_app.command(help="SQL to create the PgQueuer schema.")(install)
    sql_app.command(help="SQL to drop all PgQueuer objects.")(uninstall)
    sql_app.command(
        help=(
            "SQL to migrate an existing installation to the current version. "
            "Re-states every object behind IF NOT EXISTS; for the exact delta a "
            "database needs, use 'pgq upgrade --plan'."
        )
    )(upgrade)
    sql_app.command(help="SQL to switch table durability without data loss.")(durability)
    sql_app.command(help="SQL for recommended autovacuum settings (--rollback to reset).")(autovac)
    return sql_app
