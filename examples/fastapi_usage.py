from __future__ import annotations

import json
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Annotated

import asyncpg
from fastapi import Depends, FastAPI, Request, Response

from pgqueuer import AsyncpgPoolDriver, Queries
from pgqueuer.ports import QueueRepositoryPort


def get_pgq_queries(request: Request) -> QueueRepositoryPort:
    """Return the queries that the lifespan stored on ``app.state``."""
    queries: QueueRepositoryPort = request.app.state.pgq_queries
    return queries


def create_app() -> FastAPI:
    """Create a FastAPI app whose lifespan manages the database connection."""

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        """Manage async database connection throughout the app's lifespan."""
        async with asyncpg.create_pool() as pool:
            app.state.pgq_queries = Queries(AsyncpgPoolDriver(pool))
            yield

    app = FastAPI(lifespan=lifespan)

    @app.post("/reset_password_email")
    async def reset_password_email(
        user_name: str,
        queries: Annotated[QueueRepositoryPort, Depends(get_pgq_queries)],
    ) -> Response:
        """Enqueue a job to reset a user's password, identified by user_name."""
        await queries.enqueue(
            "reset_email_by_user_name",
            payload=json.dumps({"user_name": user_name}).encode(),
        )
        return Response(status_code=201)

    @app.get("/queue-size")
    async def get_queue_size(
        queries: Annotated[QueueRepositoryPort, Depends(get_pgq_queries)],
    ) -> list[dict[str, object]]:
        stats = await queries.queue_size()
        return [
            {
                "entrypoint": s.entrypoint,
                "priority": s.priority,
                "status": s.status,
                "count": s.count,
            }
            for s in stats
        ]

    return app


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(create_app())
