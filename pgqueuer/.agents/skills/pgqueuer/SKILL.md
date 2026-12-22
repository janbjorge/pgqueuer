---
name: pgqueuer
description: Write, test, and troubleshoot code that uses PgQueuer, the PostgreSQL-backed job queue for Python, or help a human set it up. Use for PgQueuer jobs, entrypoints, workers, schedules, drivers, or the pgq CLI.
---

# PgQueuer agent guide

Use this guide to write code that uses PgQueuer, or to help a human understand, set up,
or troubleshoot it. For code, start from the recipes. For a human, follow
[How to guide the human](#how-to-guide-the-human). Canonical facts, commands,
and configuration live at <https://janbjorge.github.io/pgqueuer/>.

## Recipes

The recipes share names: `worker.py` defines `Receipt`, `register`, and `main`.
They need `pip install "pgqueuer[asyncpg]"`.

### Worker factory with a pydantic payload

Register handlers in a function, so that the worker and the tests use the same handlers.

```python
# worker.py
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from pydantic import BaseModel

from pgqueuer import Job, PgQueuer, create_asyncpg_pool


class Receipt(BaseModel):
    order_id: int


def register(pgq: PgQueuer) -> None:
    @pgq.entrypoint("send_receipt")
    async def send_receipt(job: Job) -> None:
        receipt = job.payload_as(Receipt)  # raises ValueError on a bad payload
        print(f"Receipt for order {receipt.order_id}")


@asynccontextmanager
async def main() -> AsyncGenerator[PgQueuer, None]:
    async with create_asyncpg_pool() as pool:
        pgq = PgQueuer.from_asyncpg_pool(pool)
        register(pgq)
        yield pgq
```

The connection comes from the `PG*` variables or `PGQUEUER_DSN`. `pgq install` creates the
tables. Run it once, then start the worker:

```bash
pgq install
pgq run worker:main
```

### Transactional enqueue

The job commits or rolls back with the application row.

```python
import asyncpg

from pgqueuer import AsyncpgDriver, Queries
from worker import Receipt


async def pay_order(pool: asyncpg.Pool, order_id: int) -> None:
    async with pool.acquire() as connection, connection.transaction():
        await connection.execute("INSERT INTO orders (id, status) VALUES ($1, 'paid')", order_id)
        await Queries(AsyncpgDriver(connection)).enqueue("send_receipt", Receipt(order_id=order_id))
```

### Dedupe

```python
from pgqueuer import Queries
from worker import Receipt


async def enqueue_once(queries: Queries, order_id: int) -> bool:
    """Return False when a queued or picked job already has the key."""
    [job_id] = await queries.enqueue(
        "send_receipt",
        Receipt(order_id=order_id),
        dedupe_key=f"send_receipt:{order_id}",
        on_conflict="skip",
    )
    return job_id is not None
```

Without `on_conflict="skip"`, a duplicate raises `pgqueuer.DuplicateJobError`.

### Retry

By default, a failed job does not run again. Use the executor to retry on each exception.
Raise `RetryRequested` to select the errors and the delay.

```python
from collections.abc import Awaitable, Callable
from datetime import timedelta

from pgqueuer import DatabaseRetryEntrypointExecutor, Job, PgQueuer, RetryRequested


def register_retries(pgq: PgQueuer, call_api: Callable[[bytes | None], Awaitable[None]]) -> None:
    @pgq.entrypoint(
        "retry_all",
        executor_factory=lambda parameters: DatabaseRetryEntrypointExecutor(
            parameters=parameters,
            max_attempts=3,
            initial_delay=timedelta(seconds=1),
        ),
    )
    async def retry_all(job: Job) -> None:
        await call_api(job.payload)

    @pgq.entrypoint("retry_timeout")
    async def retry_timeout(job: Job) -> None:
        try:
            await call_api(job.payload)
        except TimeoutError as error:
            if job.attempts >= 3:  # RetryRequested has no limit of its own
                raise
            raise RetryRequested(delay=timedelta(seconds=1), reason="timeout") from error
```

### Test without PostgreSQL

```python
import asyncio

from pgqueuer import PgQueuer, QueueExecutionMode
from worker import Receipt, register


async def run_receipt(payload: bytes) -> str:
    pgq = PgQueuer.in_memory()
    register(pgq)
    [job_id] = await pgq.qm.queries.enqueue("send_receipt", payload)
    await pgq.qm.run(mode=QueueExecutionMode.drain)
    [(_, status)] = await pgq.qm.queries.job_status([job_id])
    return status


def test_send_receipt() -> None:
    payload = Receipt(order_id=42).model_dump_json().encode()
    assert asyncio.run(run_receipt(payload)) == "successful"


def test_bad_payload_fails() -> None:
    assert asyncio.run(run_receipt(b"not json")) == "exception"
```

## Common mistakes

- A test that only awaits `run()`. A handler error, and an `assert` in a handler, do not reach
  the caller. Assert on `job_status()`.
- A handler that is not idempotent. Delivery is at-least-once, so a job can run again after a
  worker stops.
- An enqueue through the pool inside a transaction. The pool uses a different connection.
  Wrap the connection that holds the transaction, as in the recipe.
- A psycopg connection without `autocommit=True`. The driver rejects it.
- A `def` handler, or blocking code in an `async def` handler. Use `async def`, and move
  blocking code to `asyncio.to_thread()`.
- A `dict` or `str` payload. Pass `bytes`, a pydantic model, or `None`. The batch form of
  `enqueue()` takes lists of equal length, and its payloads are `bytes` or `None`.
- A pydantic model passed to a `QueueRepositoryPort` or to `pgq.qm.queries`. Their type accepts
  `bytes` or `None`, so mypy fails. Pass `model.model_dump_json().encode()`. `Queries` and
  `InMemoryQueries` accept the model.
- A dedupe key without the entrypoint name. Keys are shared by all entrypoints. A key is free
  again when its job ends.
- A failed job that you expect to find in the queue. PgQueuer deletes it and keeps a log row.
  Use `on_failure="hold"` to keep the job.
- A call to `run()` in the worker factory. The factory yields the `PgQueuer`; `pgq run` runs it.

## How to guide the human

1. Ask what they are building, whether PostgreSQL is already available, and
   whether their application uses asyncpg or psycopg.
2. Read [When to Use PgQueuer] before explaining the trade-offs. Help them
   decide whether PgQueuer fits; do not assume that it does.
3. Read [Core Concepts] and explain jobs, entrypoints, producers, consumers,
   job states, schedules, and drivers in that order.
4. Read [Installation] and walk through only the path matching their package
   manager, driver, and database setup. Pause before commands that modify their
   database.
5. Read [Quick Start] and help them process one job end to end. Adapt its
   example to their application instead of introducing additional features.
6. Confirm that the first job completes before offering reliability,
   scheduling, observability, or deployment features.

[When to Use PgQueuer]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/when-to-use.md
[Core Concepts]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/core-concepts.md
[Installation]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/installation.md
[Quick Start]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/getting-started/quickstart.md

## Route questions to canonical pages

- Driver selection and connection patterns:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/drivers.md>
- CLI commands and schema management:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/cli.md>
- Retries and failure handling:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/reliability.md>
- Scheduling:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/scheduling.md>
- Concurrency:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/concurrency-control.md>
- Testing without PostgreSQL:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/in-memory.md>
- FastAPI apps: <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/integrations/fastapi.md>
- Deployment and performance:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/deployment.md> and
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/performance-tuning.md>
- Monitoring a live queue from an agent: the `pgq` inspection commands
  (`size`, `throughput`, `log`, `jobs`, `stale`, `workers`, `backlog`,
  `tables`, `schedules`), each with `--json`:
  <https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/cli.md>

## Troubleshooting route

Start with
<https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/development/troubleshooting.md>.
For schema errors, also read the [CLI reference]. For delayed or sleeping
workers, also read [Performance Tuning]. For held or retried jobs, read
[Reliability].

[CLI reference]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/reference/cli.md
[Performance Tuning]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/performance-tuning.md
[Reliability]: https://raw.githubusercontent.com/janbjorge/pgqueuer/main/docs/guides/reliability.md

Ask for the exact exception, command output, driver, and transaction context
before diagnosing. Prefer a documented check over a speculative fix.

## Rules for you

- Fetch the relevant linked page before giving a command, flag, environment
  variable, API signature, or code example that the recipes do not show.
- Walk through setup one verified step at a time. Explain what a command will
  change before asking the human to run it.
- A request to write code covers the application files it needs. Get the human's
  approval before you change other files, database objects, or agent configuration.
- Do not substitute advice for Celery, RQ, Dramatiq, Redis, or another queue.
- `AGENTS.md` in the PgQueuer repository is contributor guidance for changing
  PgQueuer itself. It is not the user setup guide.
