# Job Cancellation

PgQueuer supports canceling queued or in-progress jobs programmatically via PostgreSQL's
NOTIFY system. Cancellations are best-effort and may not halt a job already underway.

## Enqueueing jobs

```python
from pgqueuer import Queries

queries = Queries(db_driver)
job_ids = await queries.enqueue("task_entrypoint", b"Job data", priority=5)
```

From synchronous code:

```python
from pgqueuer import SyncQueries

queries = SyncQueries(sync_db_driver)
job_ids = queries.enqueue("task_entrypoint", b"Job data", priority=5)
```

## Cancelling jobs

```python
await queries.mark_job_as_cancelled(job_ids)
```

`mark_job_as_cancelled` accepts a list of job IDs. A job that is still `queued` is
removed at once and logged as `canceled`. A job that is already `picked` stays in the
queue until its worker logs the outcome, so it keeps its `concurrency_limit` slot and
its `dedupe_key` while the handler runs. The NOTIFY still asks the handler to stop.
The request is also stored in the row, in `cancel_requested`. A worker that claims the job
later, after a crash or a lost NOTIFY, logs it `canceled` and does not run it.
A NOTIFY that arrives while the worker claims the job does not stop that run. Cancel again
if the run must stop.
`requeue_jobs` clears `cancel_requested`, so a requeued job runs.
Jobs that have already completed are unaffected.

The list can have any length. A long list goes out as several NOTIFY events, because
PostgreSQL rejects a NOTIFY payload of 8000 bytes or more.

## Handling cancellation in job code

Use the job's cancellation scope to stop processing when a cancel request arrives:

Declare a `Context` parameter and PgQueuer injects the job's cancellation scope:

```python
from pgqueuer import Context, Job

@pgq.entrypoint("task_entrypoint")
async def process_job(job: Job, ctx: Context) -> None:
    with ctx.cancellation:
        await perform_task(job.payload)
```

## Job status after cancellation

A queued job is logged `canceled` immediately. A picked job is logged `canceled` when
its worker sees the request and the handler returns, or when a later worker claims it;
until that log, the row stays `picked`. See [Architecture](../reference/architecture.md)
for the full status lifecycle.

After a cancel request, the worker logs the job `canceled` when the handler raises
`CancelledError` or asks for a retry. The job does not run again. With no cancel request,
a `CancelledError` from job code is a job failure with a traceback.
