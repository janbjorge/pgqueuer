from __future__ import annotations

from pgqueuer.domain.schema.model import (
    Table,
    UniqueConstraint,
    column,
    timestamptz,
)
from pgqueuer.domain.settings import DBSettings
from pgqueuer.domain.types import ColumnName, SqlType, TableName


def schedules_table(settings: DBSettings) -> Table:
    status = settings.queue_status_type
    return Table(
        name=TableName(settings.schedules_table),
        unlogged=settings.durability.config.schedules_table == "UNLOGGED",
        id_sequence_type=SqlType("bigint"),
        unique_constraints=(
            UniqueConstraint(columns=(ColumnName("expression"), ColumnName("entrypoint"))),
        ),
        columns=(
            column("id", "bigint", not_null=True, kind="serial", primary_key=True),
            column("expression", "text", not_null=True),
            column("entrypoint", "text", not_null=True),
            column("heartbeat", timestamptz(), not_null=True, default="now()"),
            column("created", timestamptz(), not_null=True, default="now()"),
            column("updated", timestamptz(), not_null=True, default="now()"),
            column("next_run", timestamptz(), not_null=True, default="now()"),
            column("last_run", timestamptz()),
            column("status", status, default=f"'queued'::{status}"),
        ),
    )
