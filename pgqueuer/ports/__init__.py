from __future__ import annotations

from typing import Protocol

from pgqueuer.ports.driver import Driver as Driver, SyncDriver as SyncDriver
from pgqueuer.ports.repository import (
    NotificationPort as NotificationPort,
    QueryBuilderEnvironmentPort as QueryBuilderEnvironmentPort,
    QueueRepositoryPort as QueueRepositoryPort,
    ScheduleRepositoryPort as ScheduleRepositoryPort,
    SchemaManagementPort as SchemaManagementPort,
)
from pgqueuer.ports.tracing import TracingProtocol as TracingProtocol


class RepositoryPort(
    QueueRepositoryPort,
    ScheduleRepositoryPort,
    NotificationPort,
    SchemaManagementPort,
    Protocol,
):
    """Combined repository protocol for drop-in adapter implementations."""
