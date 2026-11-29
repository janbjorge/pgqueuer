from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime

import asyncpg

from pgqueuer import PgQueuer
from pgqueuer.db import AsyncpgDriver
from pgqueuer.domain.logger import get_logger
from pgqueuer.models import Context, Job, Schedule


async def create_pgqueuer() -> PgQueuer:
    connection = await asyncpg.connect()
    driver = AsyncpgDriver(connection)

    # Initialize shared resources once. These are injected into every job Context.
    # Examples: HTTP clients, ML models, connection pools, caches, feature flags.
    resources: dict[str, object] = {
        "feature_flags": {"beta_mode": True},
        "startup_timestamp": datetime.now(UTC),
    }

    pgq = PgQueuer(driver, resources=resources)

    # Setup the 'fetch' entrypoint. Declaring a Context parameter makes PgQueuer
    # inject the job's Context (auto-detected from the signature).
    @pgq.entrypoint("fetch")
    async def process_message(job: Job, ctx: Context) -> None:
        processed = ctx.resources.get("processed_jobs", 0)
        assert isinstance(processed, int)
        processed += 1
        ctx.resources["processed_jobs"] = processed
        feature_flags = ctx.resources["feature_flags"]
        assert isinstance(feature_flags, dict)
        print(
            f"Processed message: {job!r} "
            f"(processed_jobs={processed}, beta_mode={feature_flags['beta_mode']})"
        )

    @pgq.schedule("scheduled_every_minute", "* * * * *")
    async def scheduled_every_minute(schedule: Schedule) -> None:
        # Scheduled tasks currently access shared resources via closure
        print(
            f"Executed every minute {schedule!r} {datetime.now(UTC)!r} "
            f"(processed_jobs={pgq.resources.get('processed_jobs', 0)})"
        )

    return pgq


@asynccontextmanager
async def main() -> AsyncGenerator[PgQueuer, None]:
    """A context manager for setting up and tearing down the PgQueuer instance.

    This function manages the lifecycle of the PgQueuer instance, ensuring proper setup and teardown
    when used in an asynchronous context. It includes the following steps:

    Setup:
        - Logs the start of the setup process.
        - Creates and configures a PgQueuer instance by connecting to the database and initializing
          entrypoints and schedules.

    Teardown:
        - Logs the start of the teardown process.
        - Ensures cleanup actions for the PgQueuer instance, releasing resources like database
          connections.

    Yields:
        PgQueuer: The configured instance ready for processing jobs and schedules.
    """
    logger = get_logger()
    logger.info("setup")
    try:
        pgq = await create_pgqueuer()
        yield pgq
    finally:
        logger.info("teardown")
