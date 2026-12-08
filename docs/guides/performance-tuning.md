# Performance Tuning

This page covers the knobs available for tuning PgQueuer throughput and latency in production.

## Batch size

`batch_size` controls how many jobs are fetched from the database in a single `FOR UPDATE SKIP LOCKED` query. Per the PostgreSQL manual, the `LIMIT` this maps to also bounds how many rows the statement locks per round-trip; see [Row Locking & SKIP LOCKED](../reference/skip-locked.md) for the mechanics.

```python
await pgq.run(batch_size=25, dequeue_timeout=timedelta(seconds=10))
```

| Parameter | Default | Effect |
|-----------|---------|--------|
| `batch_size` | `10` | Jobs fetched per dequeue round-trip |
| `dequeue_timeout` | `30 s` | How long to wait for new NOTIFY before polling |
| `max_concurrent_tasks` | `max(100, 2 × batch_size)` | Most jobs one worker holds at once; `0` is unlimited |
| `log_aggregation_interval` | `30 s` | How often to roll `pgqueuer_log` into `pgqueuer_statistics`; skipped on ticks where the worker logged no jobs, `0` disables (aggregate on read) |

**Tuning guidance:**
- Increase `batch_size` when jobs are short-lived (< 1 s) and you see many dequeue round-trips
  per second in your query logs.
- Decrease it when jobs are long-running and you want finer concurrency control.
- `max_concurrent_tasks` must be at least `batch_size`; PgQueuer enforces this. Set both to `1`
  to run one job at a time per worker.

## Concurrency limits

Limit concurrent execution globally or per-entrypoint:

```python
# Global cap across all entrypoints
await pgq.run(batch_size=20, max_concurrent_tasks=100)

# Per-entrypoint cap
@pgq.entrypoint("resize_image", concurrency_limit=4)
async def resize_image(job: Job) -> None:
    ...
```

`concurrency_limit` is enforced **globally at the database level** across every worker; set
`concurrency_limit=4` and at most 4 such jobs run across your entire fleet. Use it when tasks
share a scarce external resource (e.g., an API with rate limits). `max_concurrent_tasks`, by
contrast, is a per-process safety ceiling on total asyncio tasks. Its default keeps one worker
from claiming a whole backlog, so a fleet shares it and a crashed worker strands a bounded number
of jobs until their heartbeats go stale. Raise it for many concurrent I/O-bound jobs per worker;
`0` removes the ceiling.

## Connection pooling

For high-throughput deployments, use a connection pool driver instead of a single connection:

```python
import asyncpg
from pgqueuer import AsyncpgPoolDriver

pool = await asyncpg.create_pool(min_size=5, max_size=20)
driver = AsyncpgPoolDriver(pool)
pgq = PgQueuer(driver)
```

**Pool sizing guidance:**
- A single `QueueManager` uses one connection for the LISTEN channel and borrows connections
  briefly for each dequeue/status-update round-trip.
- Start with `max_size = 2 × expected_concurrent_jobs` and adjust based on `pg_stat_activity`.
- Avoid pools larger than your PostgreSQL `max_connections` allows.

## Durability vs. throughput

Choose the durability level that matches your risk tolerance:

| Level | Tables | Crash behaviour | Throughput |
|-------|--------|-----------------|------------|
| `durable` (default) | Logged (WAL) | No data loss | Baseline |
| `balanced` | Queue + Schedules: logged; Log + Statistics: unlogged | Statistics lost on crash | ~2× |
| `volatile` | All unlogged | All data lost on crash | Highest |

Change durability after installation without data loss:

```bash
pgq durability balanced
```

!!! warning
    `volatile` and `balanced` modes lose in-flight jobs on a PostgreSQL crash or restart.
    Use only for jobs that are safe to drop and re-enqueue (e.g., cache-warming, fire-and-forget
    analytics).

## Autovacuum tuning

The `pgqueuer` table is high-churn: rows are inserted and then deleted rapidly. Without tuned
autovacuum, dead tuple bloat accumulates and slows down index scans.

Apply PgQueuer's recommended autovacuum settings:

```bash
pgq autovac
```

What this sets on `pgqueuer` and `pgqueuer_schedules` (high-churn tables):

| Setting | Value | Reason |
|---------|-------|--------|
| `autovacuum_vacuum_scale_factor` | `0.01` | Vacuum at 1% dead-tuple ratio |
| `autovacuum_vacuum_cost_limit` | `10000` | Aggressive vacuum speed |
| `autovacuum_vacuum_cost_delay` | `0` | No throttling |
| `fillfactor` | `70` | Leave 30% free for HOT updates |

`pgqueuer_log` and `pgqueuer_statistics` use conservative settings (vacuum at 95% dead-tuple
ratio) since they are append-only.

Revert to system defaults:

```bash
pgq autovac --rollback
```

## NOTIFY channel and polling fallback

PgQueuer uses `LISTEN/NOTIFY` for low-latency job pickup. A trigger fires on every insert
into `pgqueuer` and sends a notification on the `ch_pgqueuer` channel.

**What can go wrong:** pgBouncer in transaction-pooling mode drops `LISTEN` subscriptions
between transactions. PgQueuer handles this in two ways:

1. **Polling fallback**: `QueueManager` re-polls after `dequeue_timeout` even without a
   NOTIFY, so jobs are never permanently stuck.
2. **Listener health check**: start with `--listener-mode required` so a supervisor
   can restart a manager whose LISTEN channel has become unhealthy:

```bash
pgq run myapp:main --listener-mode required
```

3. **Polling-only mode (PgBouncer transaction pooling)**: if your pooler does not support
   `LISTEN`, pass `--listener-mode disabled` and lower `--dequeue-timeout` (e.g. `2` seconds).

!!! tip "Use a dedicated connection for LISTEN"
    Always use a direct `asyncpg` connection (not a pool) for the `QueueManager`. Reserve
    the pool for producers. This avoids the LISTEN-loss problem entirely.

## Indexes

PgQueuer installs all required indexes automatically. The most important for throughput:

```sql
-- Used for every dequeue: priority-ordered job selection
CREATE INDEX ON pgqueuer (priority ASC, id DESC)
INCLUDE (id) WHERE status = 'queued';

-- Used to find stale 'picked' jobs for crash/retry recovery
CREATE INDEX ON pgqueuer (updated ASC, id DESC)
INCLUDE (id) WHERE status = 'picked';
```

These partial indexes are maintained by `pgq install` and `pgq upgrade`. Do not drop them:
both commands render the same declaration, so an index you drop is one `pgq upgrade`
will put back.

## PostgreSQL JIT

PostgreSQL compiles a statement when its estimated cost is above
`jit_above_cost` (default `100000`). The compiled code is not reused, so the
next poll compiles it again.

The dequeue returns at most `batch_size` rows, and compiling it does not make
it faster. If its estimate is above that threshold, turn JIT off for the role
your workers connect as, then reconnect:

```sql
ALTER ROLE pgqueuer_app SET jit = off;
```

Raising `jit_above_cost` has the same effect.

## Quick-reference checklist

- [ ] Run `pgq autovac` after installation
- [ ] Choose a `durability` level appropriate for your crash recovery requirements
- [ ] Use `AsyncpgPoolDriver` for producers; a single connection for `QueueManager`
- [ ] Set `heartbeat_timeout` on `pgq.run()` to recover from worker crashes automatically
- [ ] Use `--listener-mode required` on direct connections, or `--listener-mode disabled` behind PgBouncer transaction pooling
- [ ] Monitor `pgqueuer_log` table size and prune if needed
