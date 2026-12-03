from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager

from fastapi import FastAPI, Request, Response

from pgqueuer import PgQueuer
from pgqueuer.ports import QueueRepositoryPort


def create_app(
    create_pgqueuer: Callable[[], AbstractAsyncContextManager[PgQueuer]],
) -> FastAPI:
    """Create a FastAPI app whose lifespan runs a PgQueuer worker in the same process."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        async with create_pgqueuer() as pgq, asyncio.TaskGroup() as tasks:
            app.state.pgq_queries = pgq.qm.queries
            _ = tasks.create_task(pgq.run())
            yield
            pgq.shutdown.set()

    app = FastAPI(lifespan=lifespan)

    @app.post("/reset_password_email")
    async def reset_password_email(user_name: str, request: Request) -> Response:
        """Enqueue a job to reset a user's password, identified by user_name."""
        queries: QueueRepositoryPort = request.app.state.pgq_queries
        await queries.enqueue(
            "reset_email_by_user_name",
            payload=json.dumps({"user_name": user_name}).encode(),
        )
        return Response(status_code=201)

    return app
