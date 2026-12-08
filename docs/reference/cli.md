# CLI Reference

The `pgq` CLI installs, inspects, and runs PgQueuer. Invoke it as `pgq` or
`python3 -m pgqueuer`.

## Commands

### `install`

Set up the necessary database schema for PgQueuer.

**Options:**

- `--durability`: Define the durability level for tables.
  - `volatile`: All tables are unlogged: maximum performance, no crash recovery.
  - `balanced`: Critical tables (`pgqueuer`, `pgqueuer_schedules`) are logged; auxiliary
    tables are unlogged.
  - `durable` *(default)*: All tables are logged: full crash recovery.

```bash
pgq install --durability balanced
```

On success, a confirmation is written to stderr; stdout stays empty. To preview or
capture the SQL instead of executing it, use [`pgq sql install`](#sql).

`install` creates objects from nothing. Pointed at a database that already has
this installation it refuses and exits `1`, naming the prefix and schema it
found. For a command that is safe to run repeatedly -- including against an
empty database, where it installs everything -- use [`pgq upgrade`](#upgrade).

---

### `uninstall`

Remove the PgQueuer schema from the database.

```bash
pgq uninstall
```

Without `--schema`, `uninstall` drops nothing and exits `1` when `search_path`
resolves the queue table outside `current_schema()`. Set `--schema` to that
schema, or change `search_path`.

---

### `upgrade`

Bring the database schema up to what this PgQueuer release declares.

The schema is read from `pg_catalog` and compared against the declaration, so
only the statements this particular database needs are run. A database that is
already current runs nothing and says so.

**Options:**

- `--plan`: Print the statements this database needs and exit without applying
  them. Notes and the summary go to stderr, so stdout carries only SQL, headed
  by a comment naming the release and warning that the delta belongs to this
  database. A converged database prints nothing at all. See
  [`pgq sql upgrade`](#sql) for the artifact to check in.
- `--widen-id/--no-widen-id`: Widen legacy `int4` id columns to `BIGINT`. See
  [Upgrading](../getting-started/upgrading.md).

```bash
pgq upgrade --plan          # what would change, nothing applied
pgq upgrade                 # apply it
```

`upgrade` never changes durability. Switching a table between `LOGGED` and
`UNLOGGED` rewrites it, which does not belong in a command that runs on every
deploy. A table whose durability differs
from the declared level is reported as a `note:` and left alone; use
[`pgq durability`](#durability) to change it. The declared level comes from
`PGQUEUER_DURABILITY` (default `durable`), so an installation running
`volatile` should set that variable for the notes to be accurate.

Output goes to stderr: `PgQueuer schema is already up to date.`, or
`Applied 3 statements.` Anything the upgrade will not do on its own is reported
as a `note:` line -- a column an older release left behind, for instance, is
never dropped for you.

An upgrade that rewrites a table also gets a `note:`, but `pgq upgrade` prints
its notes only after it has applied, so read them from `--plan`. Converting a
column type is the only thing here that rewrites a table, and Postgres holds
`ACCESS EXCLUSIVE` for the whole rewrite, blocking enqueues, dequeues and
reads. Run `--plan` first on any database old enough to still be on `int4` ids
or the pre-v0.27 statistics enum:

```
note: Upgrading pgqueuer rewrites it (id). Postgres holds ACCESS EXCLUSIVE for
      the whole rewrite, blocking enqueues, dequeues and reads, for a time that
      scales with row count. Prefer a maintenance window.
```

An index build does not rewrite the table, but it holds a `SHARE` lock that
blocks writes to the table. Each build of an absent or redefined index on a
table that exists has a `note:` too.

A column whose installed type the planner has no conversion for stops the
upgrade rather than guessing at a cast. It exits `1` with one line on stderr
naming the column and both types; alter it by hand and re-run.

!!! note "Concurrency"
    Upgrades of one installation serialize on a session advisory lock, keyed on
    the qualified queue table and held across planning and applying. Two
    installations in one database do not block each other.

    The statements cannot share a transaction, because PostgreSQL forbids using
    a new enum value in the transaction that added it. That makes the lock
    session-scoped, so it only binds the connection that took it -- `pgq
    upgrade` uses one. Over `AsyncpgPoolDriver` the lock is not held at all:
    asyncpg runs `pg_advisory_unlock_all()` when the connection that took it
    goes back to the pool, so `Queries.upgrade()` through a pool serializes
    nothing.

---

### `verify`

Ensure PgQueuer database objects exist (or are absent).

**Options:**

- `--expect` *(required)*: `present` or `absent`.

With `present`, checks every table, column, index and enum label the schema
declares, plus the notify function and trigger, by name. It runs the same check
a worker runs at startup. Each missing object is printed. A missing non-unique
index only slows queries: it prints as a `warning:` line and does not change
the exit code. With `absent`, checks the tables, the function and the trigger.

Exits with code `1` if an object a worker needs is missing (`present`) or any
object is found (`absent`); `0` otherwise. Without `--schema`, both modes also
exit `1` when `search_path` resolves the queue table outside `current_schema()`.

```bash
pgq verify --expect present
```

---

### `durability`

Change the durability level of existing PgQueuer tables **without data loss**.

The command switches one table at a time and does not lock a table that is already at
the level. PostgreSQL rewrites each table that changes and holds an `ACCESS EXCLUSIVE`
lock on it during the rewrite. Enqueue, dequeue and job completion write to the log table,
so they wait while PostgreSQL rewrites it. If the command stops before it completes, run
it again.

**Arguments:**

- `durability` *(required)*: `volatile`, `balanced`, or `durable`.

```bash
pgq durability durable
```

---

### `autovac`

Apply recommended autovacuum settings for PgQueuer tables.

**Options:**

- `--rollback`: Reset autovacuum settings to system defaults.

```bash
pgq autovac
pgq autovac --rollback
```

---

### `sql`

Emit PgQueuer SQL to stdout without connecting to a database. No DSN or
credentials are needed. Use it to preview DDL, pipe it to `psql` or another
Postgres client, or capture it as a migration file for tools like Flyway,
sqitch, or Alembic.

**Subcommands:**

- `sql install`: SQL to create the PgQueuer schema. Accepts `--durability` and
  `--create-schema/--no-create-schema` like `install`.
- `sql uninstall`: SQL to drop all PgQueuer objects.
- `sql upgrade`: SQL to migrate an existing installation to the current version.
  Accepts `--widen-id/--no-widen-id` like `upgrade`, plus `--durability`, which
  `upgrade` ignores: the offline script renders the tables it may have to
  create, while a connected upgrade never changes durability. Since it
  cannot see the database, it re-states every object behind `IF NOT EXISTS`
  rather than emitting a delta. That makes it the version-portable artifact:
  the same script for every database on this release, which is what a migration
  tool wants checked in. For the delta one particular database needs, use
  [`pgq upgrade --plan`](#upgrade) -- but read it rather than filing it, since
  it is only valid for the database it was computed from.
- `sql durability <level>`: SQL to switch table durability without data loss.
- `sql autovac [--rollback]`: SQL for recommended autovacuum settings.

Global `--prefix` and `--schema` apply as usual.

**Output contract:** stdout carries only SQL: every statement is
semicolon-terminated, statements are separated by blank lines, and the output is
deterministic for a given PgQueuer version and settings (diff-friendly in CI).

```bash
# Preview the schema
pgq sql install

# Apply with psql instead of the built-in drivers
pgq sql install | psql -v ON_ERROR_STOP=1

# Capture a migration file for your migration tool
pgq --schema billing sql upgrade > migrations/V2__pgqueuer_upgrade.sql
```

!!! warning "Transactions and `sql upgrade`"
    The upgrade script adds enum values with `ALTER TYPE ... ADD VALUE` and then
    references the enum in later statements. PostgreSQL forbids using a new enum
    value in the same transaction that added it, so apply the script with
    autocommit (the default). Do not wrap it in `psql --single-transaction` or a
    `BEGIN`/`COMMIT` block. The `install`, `uninstall`, `durability`, and
    `autovac` scripts have no such restriction.

---

### `queue`

Manually enqueue a job.

**Arguments:**

- `entrypoint` *(required)*: The entrypoint name.
- `payload` *(optional)*: A serialized string or JSON payload.

**Options:**

- `--dedupe-key`: Deduplication key; an active (`queued`/`picked`) job with the same key
  blocks the enqueue.
- `--on-conflict`: What to do on a dedupe-key conflict: `raise` (default) exits with an
  error, `skip` exits 0 without enqueuing.

```bash
pgq queue my_module.my_function '{"key": "value"}'
pgq queue my_module.my_function '{"key": "value"}' --dedupe-key invoice-42 --on-conflict skip
```

---

### `dashboard`

Display a live dashboard showing job statistics.

**Options:**

- `-i`, `--interval <seconds>`: Refresh interval. If not set, updates once and exits.
- `-n`, `--limit <number>`: Number of most recent log entries to display (default: `25`).
- `--json`: Print the statistics once as a JSON array on stdout and exit. Cannot be
  combined with `--interval`.

Like [`pgq throughput`](#throughput), it first folds pending log rows into the
statistics table, so it needs write access to the log and statistics tables.

The table format can be controlled via the `PGQUEUER_TABLEFMT` environment
variable (legacy spelling `TABLEFMT` still works; default: `pretty`).

```bash
pgq dashboard --interval 10 --limit 25
pgq dashboard --json
```

---

### `listen`

Listen to PostgreSQL NOTIFY channels for debugging.

**Options:**

- `--channel`: Channel name to listen on (default: `ch_pgqueuer`).

```bash
pgq listen
pgq listen --channel my_custom_channel
```

---

### `schedules`

Manage schedules. Display all schedules or remove specific ones by ID or name.

**Options:**

- `-r` / `--remove <id or name>`: Remove a schedule. Repeat to remove several.
- `--json`: Print the schedules as a JSON array on stdout instead of a table.
  With `--remove`, the array holds the schedules that remain.

```bash
pgq schedules
pgq schedules --remove fetch_db
pgq schedules --json
```

---

### `failed`

List jobs held with `status='failed'` for manual intervention. Held jobs come from
entrypoints registered with `on_failure="hold"`: see [Holding Failed Jobs](../guides/hold-failed-jobs.md).

**Options:**

- `-n` / `--limit <number>` *(default: 25)*: Maximum number of jobs to display.
- `--json`: Print the jobs as a JSON array on stdout instead of a table.

```bash
pgq failed
pgq failed -n 100
pgq failed --json
```

Output: job ID, entrypoint, attempt count, creation time, and payload size.

With `--json`, each element carries the job's fields with ISO-8601 timestamps.
The payload is replaced by `payload_bytes`, its size, because payloads are
arbitrary bytes. No held jobs prints `[]` and exits `0`.

---

### `requeue`

Re-queue failed jobs by ID so they can be processed again. Status changes from
`failed` back to `queued`, `execute_after` is set to `NOW()`, and `attempts` is
reset to `0`.

**Arguments:**

- `ids` *(required)*: One or more job IDs to re-queue.

```bash
pgq requeue 42 43 44
```

---

### `stale`

List jobs in `picked` status whose heartbeat is older than a threshold. A stale
job usually means its worker crashed, was killed, or is hanging.

**Options:**

- `-t` / `--threshold <seconds>` *(default: 300)*: How old the last heartbeat
  must be before a picked job counts as stale.
- `-n` / `--limit <number>` *(default: 25)*: Maximum number of jobs to display.
- `--json`: Print the jobs as a JSON array on stdout instead of a table.

```bash
pgq stale
pgq stale -t 1800
pgq stale --json
```

Output: job ID, entrypoint, queue manager ID, last heartbeat, and seconds since
that heartbeat, oldest heartbeat first. With `--json`, each element also carries
the job's priority, status, and timestamps, in ISO-8601. No stale jobs prints
`[]` and exits `0`.

---

### `workers`

List queue managers that currently hold picked jobs, one row per
`queue_manager_id`. A running worker with nothing picked does not appear.

**Options:**

- `--json`: Print the workers as a JSON array on stdout instead of a table.

```bash
pgq workers
pgq workers --json
```

Output: queue manager ID, number of picked jobs, oldest and newest heartbeat
among those jobs, and the entrypoints they belong to. An old oldest heartbeat
points at a stuck job; [`pgq stale`](#stale) lists it. No workers prints `[]`
with `--json` and exits `0`.

---

### `backlog`

Show, per entrypoint, how many jobs are in `queued` status and how long they
have waited since they were enqueued. A growing oldest age means workers are
not keeping up with that entrypoint.

Age is measured from each job's `created` time. Jobs whose `execute_after` is
still in the future are counted too, so a queue with scheduled jobs can show a
backlog before any of them is due.

**Options:**

- `--json`: Print one object per entrypoint as a JSON array on stdout instead
  of a table.

```bash
pgq backlog
pgq backlog --json
```

Output: entrypoint, queued count, oldest creation time, and the oldest and
average age in seconds, sorted by entrypoint. No queued jobs prints `[]` with
`--json` and exits `0`.

---

### `size`

Count the jobs in the queue table, grouped by entrypoint, status, and priority.
Finished jobs have left the queue table, so only `queued`, `picked`, and held
`failed` jobs appear.

**Options:**

- `--json`: Print one object per group as a JSON array on stdout instead of a
  table.

```bash
pgq size
pgq size --json
```

Output: entrypoint, status, priority, and count. An empty queue prints `[]`
with `--json` and exits `0`.

---

### `throughput`

Total jobs per entrypoint and status, read from the statistics table. Pending
log rows are folded into the statistics table first, so the command needs
write access to the log and statistics tables.

**Options:**

- `-p` / `--period <seconds>`: Only count the last this many seconds. Default:
  all history.
- `--json`: Print one object per entrypoint and status as a JSON array on
  stdout instead of a table.

```bash
pgq throughput
pgq throughput --period 3600
pgq throughput --json
```

Output: entrypoint, status, and total count. Compare `successful` with
`exception` to see an entrypoint's failure ratio. No statistics prints `[]`
with `--json` and exits `0`.

---

### `log`

Show the most recent job status changes from the log table, newest first. Each
row is one transition: `queued`, `picked`, `successful`, `exception`,
`canceled`, `deleted`, or `failed`.

**Options:**

- `-n` / `--limit <number>` *(default: 25)*: Maximum number of entries to display.
- `--exceptions`: Only show entries with status `exception`.
- `--json`: Print the entries as a JSON array on stdout instead of a table.

```bash
pgq log
pgq log --exceptions -n 10
pgq log --exceptions --json
```

Output: time, job ID, entrypoint, status, priority, and, for exceptions, the
exception type and message. With `--json`, `traceback` holds the full record:
`exception_type`, `exception_message`, `traceback`, `timestamp`, and
`additional_context`. No entries prints `[]` with `--json` and exits `0`.

---

### `jobs`

List the jobs in the queue table, highest priority first, then by ID.

**Options:**

- `-n` / `--limit <number>` *(default: 25)*: Maximum number of jobs to display.
- `--offset <number>` *(default: 0)*: Skip this many jobs first, to page through
  a large queue.
- `--json`: Print the jobs as a JSON array on stdout instead of a table.

```bash
pgq jobs
pgq jobs -n 50 --offset 50
pgq jobs --json
```

Output: job ID, entrypoint, status, priority, attempts, creation time,
`execute_after`, and payload size. With `--json`, each element carries the
job's fields with ISO-8601 timestamps, and the payload is replaced by
`payload_bytes`, as in [`pgq failed`](#failed). No jobs prints `[]` and exits
`0`.

---

### `tables`

Show each PgQueuer table's persistence (`LOGGED` or `UNLOGGED`), estimated row
count, and total size on disk. The row count comes from `pg_class` and is only
as fresh as the last `ANALYZE`.

**Options:**

- `--json`: Print one object per table as a JSON array on stdout instead of a
  table.

```bash
pgq tables
pgq tables --json
```

To check that every declared PgQueuer object exists, use
[`pgq verify`](#verify). It checks names only, not that the schema is current.

---

### `run`

Start a `QueueManager` to process jobs.

**Options:**

| Flag | Type | Default | Description |
|------|------|---------|-------------|
| `--dequeue-timeout` | float | 30.0 | Max seconds to wait for new jobs per batch |
| `--batch-size` | int | 10 | Jobs to dequeue per batch |
| `--heartbeat-timeout` | float | 30.0 | Seconds without a heartbeat before a job is re-picked by another worker |
| `--restart-delay` | float | 5.0 | Seconds between restarts when `--restart-on-failure` is set |
| `--restart-on-failure` | bool | False | Restart the manager automatically after failures |
| `--log-level` | str | INFO | Logging level (DEBUG, INFO, WARNING, ERROR) |
| `--mode` | str | continuous | `continuous` or `drain` |
| `--max-concurrent-tasks` | int | max(100, 2 × `--batch-size`) | Most jobs this runner holds at once (0 = unlimited). Must be at least `--batch-size` |
| `--listener-mode` | str | optional | `optional`, `required`, or `disabled` (see below) |
| `--shutdown-on-listener-failure` | bool | None | Deprecated alias for `--listener-mode required` |

```bash
# Run with a limit of 20 concurrent tasks (at least --batch-size)
pgq run my_module:my_factory --max-concurrent-tasks 20

# Drain mode: process all queued jobs then exit
pgq run my_module:my_factory --mode drain

# Polling-only mode (e.g. behind PgBouncer in transaction pooling mode)
pgq run my_module:my_factory --listener-mode disabled --dequeue-timeout 2
```

#### Listener modes

| Mode | `LISTEN` / health check | On listener failure | Use when |
|------|-------------------------|---------------------|----------|
| `optional` *(default)* | On | Log error, fall back to polling | Default / local dev |
| `required` | On | Shut down (`FailingListenerError`) | Direct Postgres with a supervisor |
| `disabled` | Off | N/A (polling only) | PgBouncer transaction pooling (lower `--dequeue-timeout`; no live cancel NOTIFY) |

#### Execution modes

- **continuous** *(default)*: Keeps processing jobs indefinitely, waiting for new ones.
- **drain**: Processes all available jobs and shuts down once the queue is empty.

Use **continuous** for long-running workers and **drain** for batch processing.

---

## Durability levels

Durability controls whether PgQueuer tables are WAL-logged, which trades write speed
against crash recovery. PostgreSQL does not replicate unlogged tables to standbys, so a
failover or a switchover leaves them empty.

### Volatile

- All tables are **unlogged**: no Write-Ahead Log (WAL) writes.
- Data is **lost** if PostgreSQL crashes.
- Best for: temporary workloads where data loss is acceptable, or maximum throughput testing.

### Balanced

- Critical tables (`pgqueuer`, `pgqueuer_schedules`) are **logged**: survive crashes.
- Auxiliary tables (`pgqueuer_log`, `pgqueuer_statistics`) are **unlogged**: faster writes.
- Best for: production systems where job data must survive crashes but log/statistics can be
  sacrificed for speed.

### Durable *(default)*

- All tables are **logged**: full WAL writes.
- Data survives crashes and restarts.
- Best for: production environments where data integrity is critical.

---

## Factory pattern (`run` command)

The `run` command uses a factory pattern. Your factory function creates and configures the
manager instance; the CLI loads it, calls it, and runs the returned manager until shutdown.

### Execution flow

```
pgq run my_module:factory
          │
          ▼
  1. LOAD FACTORY: import module, retrieve function
          │
          ▼
  2. SETUP SIGNAL HANDLERS: SIGINT, SIGTERM
          │
          ▼
  3. SUPERVISOR LOOP: continues until shutdown
          │
          ▼
  4. INVOKE YOUR FACTORY: create connection, register entrypoints
          │
          ▼
  5. LINK SHUTDOWN EVENT: connect signal to manager
          │
          ▼
  6. RUN THE MANAGER
          │
     ┌────┴────┐
     ▼         ▼
  7a. GRACEFUL    7b. RESTART ON FAILURE
      SHUTDOWN        (if --restart-on-failure)
```

### Factory contract

The factory **must** return an `AsyncContextManager` (typically via `@asynccontextmanager`).
Bare awaitables and sync context managers are **not** accepted; passing one raises
`TypeError` with migration instructions.

```python
from contextlib import asynccontextmanager
from pgqueuer import PgQueuer, connect_asyncpg

@asynccontextmanager
async def create_pgqueuer():
    async with connect_asyncpg() as conn:
        pgq = PgQueuer.from_asyncpg_connection(conn)

        @pgq.entrypoint("fetch")
        async def process(job): ...

        yield pgq
```

```bash
pgq run myapp:create_pgqueuer
```

Extra arguments after `--` are forwarded to the factory as `list[str]`:

```bash
pgq run myapp:create_pgqueuer -- --region us-east-1 --workers 4
```

```python
@asynccontextmanager
async def create_pgqueuer(args: list[str]):
    # parse args however you like
    ...
    yield pgq
```

### Things worth knowing

- With `--restart-on-failure`, the factory runs again after each failure, so every restart
  gets fresh connections and state.
- The factory must be an `@asynccontextmanager` that yields; nothing else is accepted.
- Arguments after `--` reach the factory as `list[str]`. Factories that don't need them
  omit the parameter.
- Shutdown is graceful: in-flight jobs complete before teardown runs.

See `examples/consumer.py` in the repository for a working example.

---

## Migrating from the MCP server

PgQueuer 2.2 removes the MCP server (`python -m pgqueuer.adapters.mcp`) and
the `pgqueuer[mcp]` extra. Agents and scripts call the `pgq` commands below
instead. Each takes `--json` and prints a JSON array on stdout. Remove the
`pgqueuer` entry from your MCP client configuration.

| MCP tool | `pgq` command |
|----------|---------------|
| `queue_size` | [`pgq size --json`](#size) |
| `queue_stats` | [`pgq dashboard --json`](#dashboard) |
| `throughput_summary` | [`pgq throughput --json`](#throughput) |
| `failed_jobs` | [`pgq log --exceptions --json`](#log) |
| `queue_log` | [`pgq log --json`](#log) |
| `queue_table_info` | [`pgq jobs --json`](#jobs) |
| `schema_info` | [`pgq tables --json`](#tables) |
| `schedules` | [`pgq schedules --json`](#schedules) |
| `stale_jobs` | [`pgq stale --json`](#stale) |
| `active_workers` | [`pgq workers --json`](#workers) |
| `queue_age` | [`pgq backlog --json`](#backlog) |

Differences from the MCP tools:

- Time arguments are seconds, not ISO-8601 durations: `pgq throughput --period 3600`
  replaces `period="PT1H"`, and `pgq stale --threshold 1800` replaces
  `threshold="PT30M"`.
- `pgq jobs --json` reports the payload as `payload_bytes`, its size, not the
  bytes.
- `pgq dashboard --json` has no period filter. Use `pgq throughput --period`
  for totals over a window.

---

## Exit codes

Scripts and agents should branch on the exit code, not on output text. The
text output of commands is meant for humans and may change between releases.

| Code | Meaning |
|------|---------|
| `0` | Success. Also returned when there is nothing to report (e.g. `pgq failed` with no held jobs). |
| `1` | The command ran and reported a failure, or an unhandled error occurred. See below. |
| `2` | Usage error: unknown command, unknown option, or a missing required option. Nothing was sent to the database. |

Code `1` is returned for:

- `install`: PgQueuer is already installed in the target schema.
- `verify`: an object a worker needs is missing (`--expect present`; a
  missing non-unique index only warns) or an object is unexpected
  (`--expect absent`).
- `upgrade`: the live schema has drifted from what this release can upgrade.
- `queue`: a duplicate `--dedupe-key` with `--on-conflict raise`.
- Any unhandled error, such as a refused database connection. A traceback is
  printed to stderr.

Code `1` does not distinguish these cases. Read stderr to tell a reported
failure from an unhandled error.

---

## Global options

All commands accept the following connection options:

| Flag | Env Variable | Description |
|------|-------------|-------------|
| `--pg-dsn` | `PGQUEUER_DSN`, then `PGDSN` | Full PostgreSQL connection string (DSN) |
| `--prefix` | `PGQUEUER_PREFIX` | Prefix for PgQueuer database objects |
| `--schema` | `PGQUEUER_SCHEMA` | Postgres schema holding all PgQueuer objects |

When `--pg-dsn` is omitted, the database drivers (asyncpg / psycopg) read standard
libpq environment variables automatically: `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`,
`PGDATABASE`.

A custom factory receives the `--pg-dsn` value through `PGQUEUER_DSN`.

`pgq install` accepts `--create-schema/--no-create-schema` (default: create). It
controls whether `CREATE SCHEMA IF NOT EXISTS` is emitted when `--schema` is set;
disable it when the role lacks `CREATE` on the database and the schema already
exists.

The CLI connection (both drivers) also honors `PGQUEUER_DSN`,
`PGQUEUER_CONNECT_TIMEOUT`, and `PGQUEUER_APPLICATION_NAME`. See
[Pool and Connection Tuning](../getting-started/installation.md#pool-and-connection-tuning)
for the full list of `PGQUEUER_*` connection variables and the
[libpq variable support matrix](../getting-started/installation.md#libpq-environment-variable-support).
