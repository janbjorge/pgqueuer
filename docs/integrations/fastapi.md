# FastAPI

Enqueue jobs from a FastAPI app. Run the jobs in a separate worker process. Test the
routes without PostgreSQL. The code on this page comes from `examples/fastapi_usage.py`
in the repository.

## Lifespan and dependency

The lifespan opens a connection pool. It stores the queries on `app.state.pgq_queries`.
The [web dashboard](web-dashboard.md) reads the same attribute, so you can mount it in the
same app.

```python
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
```

The dependency returns `QueueRepositoryPort` from `pgqueuer.ports`. `Queries` and
`InMemoryQueries` both satisfy this protocol. Thus a test can replace the dependency with
the in-memory adapter.

## Enqueue from a route

Enqueue from a `POST` route. The route sets the entrypoint. Do not take the entrypoint from
the request. A client could then start any job that your worker runs.

```python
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
```

The port accepts `bytes` or `None` as the payload. To enqueue a pydantic model through it,
pass `model.model_dump_json().encode()`.

These queries use the pool, so the job does not join a transaction that your route opens.
To commit the job with your data, use
[`AsyncpgDriver` on the connection of the transaction](../reference/drivers.md#asyncpgpooldriver).

## Run the worker

The app only enqueues jobs. A worker dequeues the jobs and runs them. Run the worker as a
separate process with `pgq run`. The worker factory registers the
`reset_email_by_user_name` entrypoint. [Deployment Patterns](../guides/deployment.md)
shows a factory and the `pgq run` command.

## Run the worker in the app process

A separate `pgq run` process is the default. When one process must serve requests and run
jobs, start the worker in the lifespan. `examples/fastapi_worker.py` does this:

```python
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        async with create_pgqueuer() as pgq, asyncio.TaskGroup() as tasks:
            app.state.pgq_queries = pgq.qm.queries
            _ = tasks.create_task(pgq.run())
            yield
            pgq.shutdown.set()
```

`create_app(create_pgqueuer)` takes a factory like the one that `pgq run` takes. The
factory yields a `PgQueuer` and registers its entrypoints. The route enqueues on
`app.state.pgq_queries`, so the worker in the same process gets the job.

`PgQueuer.run` does not change signal handlers, so uvicorn still stops on SIGINT and SIGTERM.
Do not call `pgqueuer.run` without a `shutdown` event here. It replaces the handlers of
uvicorn, so the first SIGTERM stops only the worker.

- Each uvicorn process runs the lifespan. With `uvicorn --workers 4`, four PgQueuer workers run.
- At shutdown, the lifespan waits until the running jobs finish. A long job delays the stop.
- Nothing restarts a failed worker. `pgq run --restart-on-failure` does.

## Test a route without PostgreSQL

`TestClient` runs the lifespan only inside a `with` block. Without the block, the test
opens no connection pool. `app.dependency_overrides` replaces `get_pgq_queries` with
queries from the [in-memory adapter](../reference/in-memory.md).

```python
import asyncio
from http import HTTPStatus

from fastapi.testclient import TestClient

from examples.fastapi_usage import create_app, get_pgq_queries
from pgqueuer import InMemoryDriver, InMemoryQueries


def test_fastapi_example_enqueues_without_postgres() -> None:
    queries = InMemoryQueries(driver=InMemoryDriver())
    app = create_app()
    app.dependency_overrides[get_pgq_queries] = lambda: queries
    response = TestClient(app).post("/reset_password_email", params={"user_name": "alice"})
    assert response.status_code == HTTPStatus.CREATED
    [stat] = asyncio.run(queries.queue_size())
    assert stat.entrypoint == "reset_email_by_user_name"
```

The override does not cover a route that builds `Queries` on its own transaction connection.
Test that route with PostgreSQL.
