# Release Notes

- PgQueuer follows semantic versioning from v1.0.0 onward.
- Schema changes are applied by `pgq install` / `pgq upgrade`. Run the upgrade
  **before** starting workers on a new version; `QueueManager.run()` verifies
  the schema at startup and refuses to boot against an old one.
- Identifiers below use the default unprefixed names; substitute your own if
  you set `--prefix` / `PGQUEUER_PREFIX`.
- The top section is the next release. Add to it under the version the change
  warrants and cut the tag from it when it ships. Release dates live in the git
  tags, so a section is written once and never revisited.

---

## v2.5.0

### Added

- `pgqueuer` exports `DuplicateJobError`. The old import path still works.
- The agent skill has recipes for a worker, a transactional enqueue, dedupe,
  retries and tests, and a list of common mistakes.

### Changed

- `enqueue()` raises `TypeError` for a payload of an unsupported type, such as
  a `dict`. The message tells you to encode it first. Before, psycopg could
  store a `psycopg.Binary` or a `tuple`. Pass `bytes`, a pydantic model or
  `None`.
- `DuplicateJobError` has a message. For an enqueue, it lists the first 10
  dedupe keys in the call, not only the duplicates, and names
  `on_conflict='skip'`. Before, it was empty.

### Fixed

- The job log, heartbeat, cancel, `requeue_jobs` and
  `clear_queue(entrypoint)` statements lock their rows in id order. Before,
  two of them on the same jobs could deadlock. The median time of the job
  log, heartbeat and cancel statements is 7-18% higher. A large
  `clear_queue(entrypoint)` is slower, because it locks all its rows first.
  A deadlock is still possible with
  `enqueue(on_conflict="update_priority")`, and in rare cases with the claim
  of an entrypoint that has a concurrency limit.
- Drain mode with `listener_mode=disabled` continues when one of its own jobs
  ends. Before, it could wait for the full `dequeue_timeout`: between two jobs
  of an entrypoint with a concurrency limit, or before it stopped.
- The docs say that delivery is at-least-once, and that `run()` does not raise
  when a handler fails. The test examples assert on `job_status()`.

---

## v2.4.1

### Changed

- The `psycopg` extra requires `psycopg>=3.2.4`. Older releases lose a NOTIFY
  that arrives while a query runs. A healthy worker then failed its health
  check, or lost a cancel.
- PgQueuer does not read the schema from a bare `DB_SCHEMA` environment
  variable. Set `PGQUEUER_SCHEMA`. Before, `DB_SCHEMA` won over it.
- `pgq web` waits at most 5 seconds for open requests when it stops. Before,
  an open event stream stopped the shutdown.
- The dashboard answers `422` for an id, page or `stale_after` value that is
  out of range or not a number. Before, it answered `500`.

### Fixed

- A cancel is not lost when a worker claims or retries the job at the same
  time, or gets the NOTIFY before it registers the job.
- A retry that is sent again does not requeue the next attempt.
- A worker claims its own job again when the reply to the claim was lost.
  Before, that job could fill `max_concurrent_tasks`.
- `PgQueuer.run` lets running jobs finish when the scheduler fails after the
  queue manager. Before, it cancelled and deleted them.
- `pgq sql upgrade` rebuilds the claim index `ep_prio_id_idx`. If you used
  that script to upgrade to v2.3.0 or later, run it again.
- An exception whose `__str__` raises is logged, retried and traced.
- The listener health check waits before it retries a probe that failed at
  once.
- `job_status` returns the status that was written last. Before, a
  `clear_queue` during a claim could leave the status `picked`, and
  `CompletionWatcher` waited forever.
- `CompletionWatcher` leaves no poll task when it cannot listen.
- `PGCONNECT_TIMEOUT=0` means no limit for asyncpg. Before, each connect
  failed.
- The job page shows a payload as text when Python cannot load its JSON.
- `pgq schedules -r` accepts a superscript digit as a name.
- `InMemoryQueries` sends table events on cancel and clear, logs the priority
  of the row, reads an empty browse filter as no filter, and adds no job when
  a batch fails.

---

## v2.4.0

### Added

- `ListenerMode` with the values `optional` (default), `required` and
  `disabled`. Pass it as `listener_mode=` to `PgQueuer.run`,
  `QueueManager.run` or `pgqueuer.run`, or as `pgq run --listener-mode`.
  `disabled` uses no LISTEN and no health check. The worker then only polls,
  and a cancel does not reach a job that already runs (#1289).
- `Queries.channel`, `InMemoryQueries.channel` and the `NotificationChannel`
  protocol. The core reads the channel from the repository. A repository
  without `channel` still works: the core then reads `qbe.settings.channel`
  (#1250).
- `FencedHeartbeatRepository` and `FencedScheduleRepository` runtime-checkable
  protocols in `pgqueuer.ports.repository`. `Queries` and `InMemoryQueries`
  satisfy both (#1293).
- `InsightsService.overview_detail()` returns the overview snapshot with the
  backlog ages and throughput buckets that it used (#1276).

### Deprecated

- `shutdown_on_listener_failure` and `pgq run --shutdown-on-listener-failure`.
  Use `ListenerMode.required` instead of `True`, and `ListenerMode.optional`
  instead of `False`. Do not pass it together with `listener_mode`. It will be
  removed in the next major release (#1289).
- The `driver` argument of `CompletionWatcher`. It now emits a
  `DeprecationWarning`. Pass only `queries=`. It will be removed in the next
  major release (#1249).
- Custom repositories whose `update_heartbeat` does not accept the
  `queue_manager_id` keyword argument. `QueueManager` and `HeartbeatBuffer`
  still call `update_heartbeat(job_ids)` without fencing and emit a
  `DeprecationWarning`. The next major release requires `queue_manager_id`
  (#1279).
- Custom repositories whose `set_schedule_queued` does not accept the
  `expected_updated` keyword argument. `SchedulerManager` still calls
  `set_schedule_queued(ids)` without fencing and emits a
  `DeprecationWarning`. The next major release requires `expected_updated`
  (#1281).

### Fixed

- `requeue_jobs` on `Queries` and `InMemoryQueries` raises `DuplicateJobError`
  when a newer job holds the dedupe key of a failed job, and moves no job.
  The dashboard answers `409` with a message. Before, `Queries` raised the
  driver's unique violation, `InMemoryQueries` its own `UniqueViolation`, and
  the dashboard answered `500` and showed nothing.
- A job heartbeat updates only a `picked` job of the worker that sends it.
  Before, a worker that lost a job still renewed the heartbeat of that job.
  The job then looked alive after the worker that took it over died (#1279).
- `requeue_jobs` on `Queries` and `InMemoryQueries` clears
  `cancel_requested`. Before, a requeued job kept an old cancel request, and
  the next worker logged it `canceled` and did not run it (#1280).
- `Queries.mark_job_as_cancelled` sends the NOTIFY after the cancel is written.
  Before, a worker could get the NOTIFY before the cancel was written (#1280).
- `log_statistics`, `throughput_summary` and `throughput_timeseries` on
  `Queries` take the aggregation lock. They wait for a running aggregation
  before they read (#1282).
- `JobStatusLogBuffer` and `HeartbeatBuffer` run one flush at a time. Before,
  a full buffer started a new flush while another flush ran (#1283).
- `QueueManager.run` raises `ValueError` for a `heartbeat_timeout` that is not
  positive. Before, every running job was stale at once, and another worker
  ran it again (#1254).
- `CompletionWatcher` removes a cancelled waiter, and sends no status query
  when no waiter is left (#1278).
- `SchedulerManager` releases a schedule only when its `updated` value is the
  one it fetched. Before, a scheduler could release a schedule that another
  scheduler had taken over (#1281).
- A schedule heartbeat no longer changes `updated` (#1281).
- `SchedulerManager` waits at most 10 seconds for a schedule release. Before,
  a release that did not end blocked the shutdown (#1284).
- `SchedulerManager` retries a failed schedule poll. Three failed polls in a
  row end the run (#1281).
- `SchedulerManager` with no registered schedules sends no schedule queries
  (#1281).
- The dashboard overview chart counts the jobs of its oldest time bucket. The
  overview and the entrypoint statistics read the throughput once (#1276).

### Changed

Upgrade notes. Read these before you upgrade:

- **Breaking:** the `pgqueuer[sentry]` extra requires `sentry-sdk>=3.0.0`.
  `SentryTracing` uses the v3 span API, and a failed job has the status
  `error`, not `internal_error` (#1296).
- **Breaking:** a sync schedule handler raises `TypeError` at registration.
  Define it with `async def`. Wrap blocking code in `asyncio.to_thread()`
  (#1281).
- **Breaking:** `pgq failed --json` prints compact UTF-8 JSON, as the other
  report commands do (#1275).
- `pgq upgrade` drops the unused indexes `pgqueuer_priority_id_id1_idx` and
  `pgqueuer_updated_id_id1_idx` (#1277).
- `pgq upgrade` rebuilds `pgqueuer_log_status` as an index of `exception` rows
  only. The build blocks writes to the log table, for a time that scales with
  row count. Prefer a maintenance window (#1277).
- The script from `pgq sql upgrade` folds split statistics buckets only when
  their unique index is missing or differs (#1277).
- Internal: LISTEN/NOTIFY handling moved from `QueueManager` to
  `pgqueuer.core.listeners.QueueListener`.
  `listeners.default_event_router` is removed (#1291).

---

## v2.3.0

### Added

- The single-job form of `enqueue()` on `Queries`, `SyncQueries` and
  `InMemoryQueries` accepts a pydantic model and stores its JSON as bytes.
  `Job.payload_as(Model)` decodes the payload in the handler. It raises
  `ValueError` when the payload is `None` or does not validate. The batch form
  and `QueueRepositoryPort` stay `bytes` (#1239).
- `pgqueuer` exports the names that the docs import:
  `AbstractEntrypointExecutor`, `CompletionWatcher`, `ConnectionSettings`,
  `Context`, `LogfireTracing`, `OpenTelemetryTracing`, `QueueExecutionMode`,
  `Schedule`, `ScheduleContext`, `SentryTracing`, `SyncPsycopgDriver`,
  `SyncQueries`, `connect_asyncpg`, `create_asyncpg_pool` and
  `create_psycopg_pool`. The old import paths still work (#1235).
- The wheel ships the agent guide as an agent skill,
  `pgqueuer/.agents/skills/pgqueuer/SKILL.md`. Run `uvx library-skills` in your
  project directory to install it (#1238).
- Docs: a FastAPI integration guide, with a worker in the app lifespan, and a
  transactional enqueue on a connection from an asyncpg pool (#1236, #1237,
  #1241).

### Fixed

- A cancel of a picked job is stored in the new column `cancel_requested`. A
  worker that takes over the job after a crash, or after a lost NOTIFY, logs it
  `canceled` and does not run it (#1088). `pgq upgrade` adds the column.
  Workers do not start until it exists.
- `PsycopgDriver` runs one `add_listener` or `remove_listener` call at a time.
  Before, two adds for a new channel at the same time kept only one callback.
  An add during the removal of the last callback of a channel left the new
  callback without notifications (#1224).
- `AsyncpgDriver`, `Queries.from_asyncpg_connection` and
  `PgQueuer.from_asyncpg_connection` accept a connection from `pool.acquire()`.
  Before, strict mypy rejected that connection. Only the type hint changes
  (#1240).

### Changed

- Within one priority, a dequeue now takes the job that became due first, then
  the lowest id. Before, it took the lowest id, so it read past every job in
  retry backoff (#1132). `pgq upgrade` rebuilds `pgqueuer_ep_prio_id_idx`; the
  build blocks writes to the queue table.
- Internal: the dequeue text is rendered by `dequeue_sql` and
  `dequeue_limited_sql`. `DequeueSql`, `DequeueShape`, `DequeueArgs`,
  `DequeueCacheKey`, `render_dequeue`, `dequeue_shape`,
  `composer.QueryTemplate` and `composer.TemplateComposer` are removed.
  `QueryQueueBuilder.dequeue_templates` is now `dequeue_texts`. SQL and
  arguments are unchanged.
- Internal: `QueryQueueBuilder.build_log_statistics_query`, reachable through
  `Queries.qbq`, returns one statement for every filter. Its rows are
  unchanged. `pgqueuer.adapters.persistence.composer` is removed;
  `ComposedQuery` now lives in `query_helpers` and `block` in `dequeue`.
- Internal: `statement()` writes the final SELECT itself, and `dequeue.FINAL` no longer
  exists. The SQL does not change.
- Internal: module constants in the in-memory adapter, persistence and schema code become
  functions or the `SqlState` enum: `timestamptz()`, `unique_count_key()`,
  `identifier_pattern()` and `SqlState`. The SQL and DDL do not change.
- Internal: the web dashboard and `pgqueuer.core.insights` drop their module constants. Use
  `user_env()`, `password_env()`, `page_size()` and `default_stale_threshold()`. Routes and
  responses do not change.
- Internal: `pgqueuer.adapters.cli.cli.create_app()` builds the `pgq` Typer app, and the
  module attribute `app` no longer exists. Commands and their output do not change.
- Re-export modules drop `__all__` and re-export each name as `from x import Name as Name`.
  Every public name still imports. `pgqueuer.__version__` still works, but `dir(pgqueuer)` no
  longer lists it. `from pgqueuer import *` now also binds submodule names.
- Internal: `has_logfire()`, `has_otel()` and `has_sentry()` replace the `HAS_LOGFIRE`,
  `HAS_OTEL` and `HAS_SENTRY` flags. `set_tracing_class()` and `TRACER` stay until the next
  major release.

---

## v2.2.1

### Fixed

- `QueueManager` retries a failed poll query. Before, one failed poll stopped
  new work until the last job ended. Three failed polls in a row still end
  the run (#1169).
- A job error text with a lone surrogate no longer fails the whole log write
  (#1171). `InMemoryQueries` serializes a record before it changes a row, as
  `Queries` does (#1172).
- Traces show a failed job as an error. Before, OpenTelemetry, Sentry and
  Logfire showed it as OK (#1173).
- The Prometheus service escapes label values. An entrypoint name with a double
  quote no longer fails the whole scrape (#1174). Its `/health` returns 500
  when the database connection is lost (#1189, #1196).
- `pgq requeue` says that only failed jobs move (#1177).
- The dashboard overview shows recent held failures in their own card (#1181).
- A dequeue without concurrency limits clears the slot that a retried, held or
  requeued job kept. Before, two picked jobs could share a slot (#1182).
- The in-memory adapter delivers retried and requeued jobs, and new jobs with a
  higher priority. Before, they could stay queued and a drain did not end (#1183).
- `pgq uninstall` and `pgq verify --expect absent` run the `search_path`
  guard. Before, uninstall could drop tables in a different schema (#1184).
- Jobs whose headers are not a JSON object run with `headers=None` (#1185,
  #1195). A log row whose traceback is not a JSON object reads with
  `traceback=None` (#1201).
- `pgq durability` changes one table at a time, so the queue table lock is not
  held while the log table is rewritten (#1186).
- `pgq upgrade` notes each index it builds on an installed table. That build
  blocks writes to the table (#1187).
- `pgq sql upgrade` runs a statement only when it changes something, so a rerun
  takes no locks on a current database (#1188).
- `pgq run --pg-dsn` gives the DSN to user factories through `PGQUEUER_DSN`
  (#1190).
- A `CancelledError` raised by job code fails the job when no cancel was
  requested. A retry request after a cancel ends the job canceled (#1191).
- A cancel of many jobs is split into several NOTIFYs, under the PostgreSQL
  payload limit, and logs each job once (#1192).
- Each cron tick runs once under clock skew and query latency (#1193).
- Deleting stale schedules no longer keeps every row when the keep list holds a
  NULL (#1199).

### Changed

- `next_deferred_eta` reads one index entry per entrypoint. It took 17.95 ms
  and now takes 0.30 ms with 100,000 deferred jobs (#1170).
- The web `/healthz` reads one row by primary key (#1176).

---

## v2.2.0

### Added

- Read-only CLI commands for queue inspection, each with `--json` for scripts
  and agents: `pgq size` (job counts per entrypoint, status and priority),
  `pgq throughput` (totals per status, optional `--period`), `pgq log`
  (recent status changes; `--exceptions` for failures with their error),
  `pgq jobs` (browse the queue table with `--limit`/`--offset`) and
  `pgq tables` (persistence, row estimate and size per table).
- `pgq schedules --json` and `pgq dashboard --json`. The dashboard prints
  once with `--json`; it rejects `--interval`.
- `PgQueuer(tracer=...)` and a `tracer` argument on its factory methods.
  The queue manager and the default queries use this tracer, so you do not
  need the global `set_tracing_class()`. With your own `queries`, give the
  same tracer to the queries and to `PgQueuer`: `PgQueuer` raises if they differ.
- `add_listener` and `remove_listener` on `Queries` and `InMemoryQueries`
  (see `pgqueuer.ports.repository.NotificationListener`). `QueueManager` and
  `CompletionWatcher` now listen through the repository, not its driver.
  `CompletionWatcher` uses the driver of its `queries`, not its `driver`
  argument, when the queries have these methods.

### Deprecated

- `set_tracing_class()`. It now emits a `DeprecationWarning` and still sets
  the global tracer. Pass `PgQueuer(tracer=...)` instead, or `tracer=` to
  `Queries` when you build your own queries. It will be removed in the next
  major release.
- A custom repository without `add_listener` and `remove_listener`. The
  queue manager and `CompletionWatcher` then listen through
  `repository.driver` and emit a `DeprecationWarning`. Add the two methods.
  The next major release removes this fallback.

### Removed

- **Breaking:** the MCP server, `pgqueuer.adapters.mcp` and the `pgqueuer[mcp]`
  extra. Every tool has a `pgq` command with `--json`; see
  [Migrating from the MCP server](docs/reference/cli.md#migrating-from-the-mcp-server).

### Changed

- `QueueManager.run`, `SchedulerManager.run` and `PgQueuer.run` no longer
  enter or exit the driver you give them (ADR-0026). Before, a stopped worker
  could drop the listeners of your application on a shared psycopg or pool
  driver. If your own driver needs `async with`, enter it yourself.
- `max_concurrent_tasks` must now be at least `batch_size`, not twice
  `batch_size`. `batch_size=1, max_concurrent_tasks=1` runs one job at a time
  per worker (#1150).
- A failed listener health check is now logged as an error. With
  `shutdown_on_listener_failure` off, the default, the worker used to keep
  running with no log line: no NOTIFY wake-ups, no job cancellations, only
  polling every `dequeue_timeout` (#1025). It still keeps running; restart it,
  or pass `shutdown_on_listener_failure=True` to make it exit.
- The listener health check reports a dead listener after three probes in a
  row go unanswered, instead of after the first. One late or dropped NOTIFY
  used to end the check: with `shutdown_on_listener_failure` off the worker
  never probed again, and with it on the worker stopped (#1120). A dead
  listener is now found after about 30 s instead of 10 s.
- `pgq` reads `PGQUEUER_DSN` before `PGDSN`. `PGDSN` used to win when both
  were set (#1126); if the two differ in your environment, `pgq` now connects
  with `PGQUEUER_DSN`.
- A second SIGINT or SIGTERM stops `pgq run` and `pgqueuer.run()` at once.
  The first signal still starts a graceful shutdown and waits for the running
  jobs; a second one used to do nothing, so a blocked job kept the process
  alive until SIGKILL (#1133). Jobs cut off this way stay `picked` and run
  again after `heartbeat_timeout`.

### Fixed

- `DBSettings` rejects a schema-qualified name such as `myschema.pgqueuer` and
  points to `db_schema`. Such names never worked: install failed and workers
  refused to start (#1134).
- The `web` extra installs `python-multipart`. The dashboard's requeue and
  cancel forms need it, and `pip install pgqueuer[web]` alone did not install
  it, so those actions failed.
- Drain mode stops as soon as its last job ends. Since #1092 it could miss the
  NOTIFY from that job's end and sit out the whole `dequeue_timeout`, 30 s by
  default, before exiting.
- With a per-entrypoint `concurrency_limit`, the dequeue's estimated cost no
  longer grows with the number of queued rows. A large backlog pushed it past
  `jit_above_cost`, and PostgreSQL then JIT-compiled the statement on every
  poll. The batch size is now written into the statement as an integer
  literal, so the plan PostgreSQL caches for the prepared dequeue sees it
  too (#1071).
- `QueueManager.run()` refuses to start when the notify function or the
  notify trigger is missing. A worker used to start without them, and
  enqueues then sent no NOTIFY. `pgq upgrade` recreates both.
- `QueueManager`, `SchedulerManager` and `pgq verify --expect present` check
  every table, column, index and enum label the schema declares, plus the
  notify function and trigger. They used to check a fixed list: the queue
  manager missed most indexes, the scheduler checked two tables, and `pgq
  verify` checked no columns. The error lists every missing object. A missing
  non-unique index only slows queries, so it is now logged as a warning and
  does not stop the start or fail `pgq verify`; before, the log table's
  `job_id_status` index did. Custom repositories keep the old check unless
  they add `verify_schema()` (see `pgqueuer.ports.repository.SchemaVerifier`).
- With `shutdown_on_listener_failure=True`, a healthy worker no longer stops
  about 10 seconds after it starts. Its first health probe could go out before
  LISTEN was in place, so nothing heard the NOTIFY and the check failed
  (#1118).
- `QueueManager.run()` removes its NOTIFY listener when it stops. Each run
  used to leave its callback behind, so a connection used for several runs
  collected one dead callback per run (#1122).
- A query on a listening `PsycopgDriver` connection no longer waits up to 1 s.
  The NOTIFY watcher held the connection lock for a second at a time; it now
  waits in 50 ms slices, so a query waits at most one slice (#1121).
- `AsyncpgPoolDriver.remove_listener` returns the listener connection to the
  pool with the last listener. The driver used to keep it until its last exit,
  so a caller that removed its listeners without exiting the driver held one
  pool connection, and `pool.close()` then waited for it forever.
- `pgqueuer.run()` removes its SIGINT and SIGTERM handlers when it returns.
  They used to stay in place, so a later SIGTERM only set an event that nobody
  read, and the process ran on until SIGKILL (#1133).
- The web dashboard's `/healthz` answers without credentials when Basic auth
  is on. It used to return 401, so an orchestrator's liveness probe failed
  (#1127).
- The web dashboard rejects a cross-site POST that arrives without a
  `Sec-Fetch-Site` header. It used to check only that header, so it accepted
  such a request. It now compares `Origin`, or else `Referer`, with the
  request's `Host`; a request with none of the three headers still passes, so
  curl and scripts keep working (#1128). Behind a reverse proxy, pass the
  original `Host` header through, or such a POST gets 403.
- An object name longer than 63 bytes raises `ValueError` with the name.
  PostgreSQL truncates such a name, so a long prefix made `pgq install` and
  `pgq upgrade` fail (#1134).
- `pgq install` and `pgq upgrade` stop when the queue table resolves to a
  schema other than `current_schema()`. With `db_schema` unset and a new
  schema first in `search_path`, `pgq install` found no tables, created a
  second queue there, and left the jobs in the old one unread (#1135). A
  worker and `pgq verify` stop with the same error, where they used to report
  missing tables. Set `db_schema`, or change `search_path`.
- In-memory `mark_job_as_cancelled` on a failed job keeps the dedupe key of a
  newer job, matching PostgreSQL. It released the key, so a later enqueue
  with that key was accepted as a duplicate (#1130).
- The in-memory adapter frees cancelled jobs, and jobs re-added at a higher
  priority, while a higher priority stays busy. Their entries, payload
  included, used to stay referenced until the dequeue reached them, which
  never happened while higher-priority work kept arriving (#1131).

---

## v2.1.0

### Changed

- `max_concurrent_tasks` has a finite default: `max(100, 2 * batch_size)` in
  `QueueManager.run`, `PgQueuer.run` and `pgq run --max-concurrent-tasks`.
  Unset used to mean unlimited, so one worker claimed a whole backlog, left
  nothing for the rest of the fleet, and stranded every claimed job until
  `heartbeat_timeout` if it died (#1090). A worker that ran more jobs at once
  now runs at most 100; pass a higher value, or `0` for the old unlimited
  behavior.
- `QueueRepositoryPort` gains `next_stale_eta(entrypoints, *, queue_manager_id,
  heartbeat_timeout)` and a `concurrency_limits` keyword on
  `eligible_queued_work`. A custom repository passed to `QueueManager` must add
  both (#1092).
- An idle worker wakes about every `heartbeat_timeout / 2` while other workers
  run jobs of its entrypoints, instead of once per `dequeue_timeout`, so a dead
  worker's job is re-picked once its heartbeat goes stale (#1092).

### Fixed

- A worker at `max_concurrent_tasks`, or whose entrypoints are all at their
  `concurrency_limit`, no longer re-polls the database every 100 ms. Each
  NOTIFY costs one dequeue instead of one per queued event (#1087).
- `pgq install`, `pgq upgrade`, `pgq sql install` and `pgq sql upgrade` fall
  back to `PGQUEUER_DURABILITY` and `PGQUEUER_WIDEN_ID` when `--durability` /
  `--widen-id` are not passed; a passed flag still wins (#1089).
- `pgq run` no longer crashes with `AttributeError: 'str' object has no
  attribute 'name'` on typer 0.29 with Python 3.14; `--log-level` is now a
  case-insensitive choice (#1097).
- Exception tracebacks on the web dashboard wrap long unbroken text instead of
  forcing horizontal scrolling.
- `AsyncpgPoolDriver` no longer raises on exit when its listener connection has
  died. asyncpg had returned that connection to the pool, so the `reset()` on
  exit raised `InterfaceError`; a connection that died during `reset()` raised
  `ConnectionDoesNotExistError`. With `shutdown_on_listener_failure=True`,
  `QueueManager.run` raised that error in place of `FailingListenerError`;
  after a plain `shutdown.set()` it raised it instead of returning. The driver
  now skips `reset()` for a connection that is closed or already back in the
  pool, and logs a warning when the connection is lost during `reset()`.

---

## v2.0.0

### Added

- `InsightsService.throughput_timeseries(bucket=...)` and the repository
  `throughput_timeseries` take a bucket size, a whole number of seconds; the
  default stays one minute. Buckets start from a fixed UTC origin, so an hour
  bucket is a UTC hour. Rows are still stored per second (#622). A custom
  repository passed to `InsightsService` needs the new `bucket` parameter only
  to serve a bucket other than the default.
- Index `pgqueuer_statistics_created` on `pgqueuer_statistics (created)`.
  `throughput_timeseries` filters on `created`, and the only other index on the
  table leads with `priority`, so the window read the whole table. `pgq upgrade`
  builds it with a plain `CREATE INDEX`, which blocks writes to
  `pgqueuer_statistics` for the build.

### Changed

- `Queries`, `SyncQueries`, `InMemoryQueries`, `PgQueuer` and `create_web_app`
  read their default `DBSettings` from the `PGQUEUER_*` env
  vars when they are built. v1.6 read them once per process and kept that
  value. Building `DBSettings()` takes a few hundred microseconds, so if you
  create queries per request, build the settings once and pass them in.

### Removed

- Python 3.10 support. PgQueuer now requires Python 3.11 or later.
- `--dry-run` on `pgq install`, `uninstall`, `upgrade`, `durability` and
  `autovac`. Use `pgq sql install` and its siblings, which print the same SQL.
- `pgq upgrade --durability` / `-d`. It was already ignored; use
  `pgq durability` to change durability.
- `pgqueuer.domain.settings.add_prefix()`. `DBSettings` applies
  `PGQUEUER_PREFIX` itself; use `DBSettings(prefix=...)` or the environment
  variable.
- `Driver.tm` property and `TaskManagerPort` protocol. Drivers manage background
  tasks privately without exposing a task manager port; `PsycopgDriver` uses an
  internal task set for its NOTIFY watcher (#892).

### Fixed

- Cancelling a picked job leaves its queue row in place until its worker records
  the end. It continues to occupy its concurrency slot and retain its dedupe
  key while its handler stops (#1031).
- In-memory `job_status` orders rows by `job_id`, matching PostgreSQL.
  Reverse log order put the later job first.
- In-memory `requeue_jobs` raises unique violation `23505` when a held job's
  dedupe key is already on a queued or picked job, matching PostgreSQL. The
  batch stays `failed`.
- In-memory `peek_schedule` orders rows by `last_run` ascending, nulls last,
  matching PostgreSQL. Insert order put a never-run schedule ahead of one
  that had already run.
- In-memory `enqueue` advances the job id when a dedupe conflict is skipped,
  updated, or raised, matching PostgreSQL `nextval`. The next insert gets the
  same id on both adapters.
- In-memory `queue_size` orders rows by count, entrypoint, priority, then
  status enum order, matching PostgreSQL.
- In-memory `queued_work` and `eligible_queued_work` return 1 when any matching
  job exists and 0 otherwise, matching the PostgreSQL existence probe.
- In-memory `requeue_jobs` keeps a held job's dedupe key, matching PostgreSQL.
  A later enqueue with that key raises `DuplicateJobError`.
- In-memory `throughput_summary` orders status in enum order, matching
  PostgreSQL. Text order put `picked` before `queued`.
- `pgq --prefix foo_ listen` now listens on `foo_ch_pgqueuer`. The default
  channel was read once at import, before `--prefix` was applied, so it
  stayed on the unprefixed channel.
- `retry_job()` and `requeue_jobs()` notify listeners after putting work back
  in the queue. Idle workers no longer wait for their next poll before taking
  it.
- A job whose `execute_after` equals the database's current time is eligible
  for dequeue, consistent with the queued-work probe.
- `clear_queue([])`, `clear_queue_log([])` and `clear_statistics_log([])` now
  delete nothing. An empty list used to truncate the table, because `[]` is
  falsy. Only `None`, the default, truncates. `""` is the empty-string
  entrypoint: `clear_queue("")` deletes those rows and no longer truncates.
- `InMemoryQueries.fetch_schedule()` now moves a picked schedule's `next_run`
  to now plus the delay, as PostgreSQL does. It stayed in the past, so the
  schedule was due again on every poll: under `PgQueuer.in_memory()`, a
  schedule ran each time `SchedulerManager` woke for any other schedule.
- `InMemoryQueries.log_jobs()` now writes nothing for a job that is no longer
  in the queue, as PostgreSQL does. A job cancelled or cleared while it ran got
  a second log row when its worker finished, so `job_status()` turned a
  cleared job's `deleted` into `successful`, and a cancelled job was counted
  as canceled twice.
- Statistics no longer count a log row twice when two aggregations overlap. A
  stats read (`log_statistics()`, `throughput_summary()`,
  `throughput_timeseries()`, so `pgq dashboard`, the web dashboard and
  Prometheus metrics) aggregates without the advisory lock, so it could run
  while a worker's periodic aggregation or another read was in flight, and
  both counted the same rows. Each aggregation now counts only the rows its
  own update flagged.
- A mixed-case prefix or object name (`--prefix Billing_`,
  `PGQUEUER_QUEUE_TABLE=AcmeJobs`) is now lowercased, as `db_schema` already
  was. PostgreSQL folds the unquoted names in the DDL to lowercase, but the
  catalog checks looked for the mixed-case spelling, so after `pgq install` a
  worker refused to start ("The required table 'Billing_pgqueuer' is missing"),
  `pgq verify --expect present` reported every object missing, and `pgq
  upgrade` or a second `pgq install` failed on the existing enum. The default
  channel follows the prefix and is lowercase too; an installation made with a
  mixed-case prefix needs one `pgq upgrade`, which rewrites the trigger
  function to notify on it. An explicitly set channel keeps its case.
- Log rows that carry a traceback now read back through `PsycopgDriver`.
  psycopg returns the `jsonb` traceback column as a parsed dict, which `Log`
  rejected, so `queue_log()`, `exception_logs()` and `job_log_history()`
  raised `TypeError` whenever a row they returned had a traceback (a job that
  failed, was held or was retried), and the web dashboard's failures and job
  pages returned 500 when its router was mounted on psycopg queries.
  `Job.headers` already accepted both forms.
- `DatabaseRetryEntrypointExecutor` caps a backoff too large for a
  `timedelta` at `max_delay`. The delay was multiplied out before the cap, so
  once `initial_delay * backoff_multiplier**attempts` passed timedelta's range
  (attempt 47 with the defaults, attempt 14 with a multiplier of 10) the
  executor raised `OverflowError`, and the job ended as `exception` (or
  `failed` under `on_failure="hold"`) with attempts left in `max_attempts`.
- The web dashboard's per-entrypoint throughput sparkline ends at the current
  time. It ended at that entrypoint's latest bucket, so an entrypoint that went
  quiet 40 minutes ago drew its last jobs in the newest slot, as if they had
  just run, and rows on the Entrypoints page did not share a time axis.
- `pgq failed`, `pgq stale`, `pgq workers` and `pgq backlog` print their
  times in the terminal's local zone with the offset, like `pgq dashboard` and
  `pgq schedules`. They printed the driver's wall clock with no zone: UTC on
  asyncpg, the session `TimeZone` on psycopg, so the same row read hours apart
  depending on the driver. `--json` output is unchanged.
- A failed `retry_job` write is retried while the worker keeps the job
  `picked` and heartbeating. Shutdown before the write lands leaves the row
  `picked` for stale recovery, and `attempts` stays where it was. One dropped
  statement no longer records the job as `exception` or `failed`.
- A NUL character in a failing job's exception message, traceback or
  `additional_context` is written as the text `\x00`. PostgreSQL's `jsonb`
  rejects `\u0000`, so one such job failed the whole `log_jobs` batch, leaving
  it and the other jobs in that flush `picked` until stale recovery ran them
  again, and a `RetryRequested` reason with a NUL kept its retry write failing
  until shutdown.
- An every-second schedule (`* * * * * *`) runs every second. `SchedulerManager`
  slept a full second past the next due time, so the following tick had already
  passed when it woke and was skipped: the schedule ran every two seconds. The
  wait past the due time is now 100 ms, under the one-second cron resolution.
- `SchedulerManager` checks for new schedules once a second when none are
  registered. It previously waited for the full dequeue timeout.
- Prometheus label values are escaped. An entrypoint name with a double quote,
  backslash or newline was written into the `entrypoint` label as is, so in the
  `/metrics` output a quote ended the value early, a backslash changed it, and a
  newline split the sample line so the response no longer parsed.

## v1.6.0

### Added

- Index `pgqueuer_picked_heartbeat_idx` on `pgqueuer (heartbeat) WHERE status =
  'picked'`. Dequeue's stale-job check used to read every picked row to find the
  few with a timed-out heartbeat; now it reads only those. `pgq upgrade` builds
  it with a plain `CREATE INDEX`, which blocks writes to `pgqueuer` for the
  build. Heartbeat updates now also write this index.
- `enqueue(..., on_conflict="update_priority")`: a duplicate `dedupe_key` raises
  the priority of the job that holds it, and never lowers it, instead of raising
  `DuplicateJobError`. It returns that job's id. See the reliability guide.

### Changed

- PgQueuer reads its `PGQUEUER_*` table and channel settings from the
  environment once per process and shares them, instead of on every use.
  The default channel of `QueueManager` and `PgQueuer` now follows a
  `PGQUEUER_PREFIX` set after `import pgqueuer`; it used to be fixed at import.

### Removed

- PostgreSQL 13 support. It reached end of life in November 2025, and CI now
  tests PostgreSQL 14 to 18. If you run PostgreSQL 13, stay on v1.5.0.
- Releases no longer publish the `ghcr.io/janbjorge/pgqueuer-web` and
  `ghcr.io/janbjorge/pgqueuer-prometheus` Docker images. The tags already
  pushed, `1.5.0` and `latest`, stay pullable but get no newer versions. Build
  from `tools/web/Dockerfile` and `tools/prometheus/Dockerfile` instead; see
  the Docker images guide.
- The `dev` and `docs` extras. They held PgQueuer's own test, lint, and docs
  tooling and are now uv dependency groups, which are not published. Install
  the runtime extras you use, such as `pgqueuer[asyncpg]`, instead.

## v1.5.0

### Changed: `pgq upgrade` computes what each database needs

- Reads the installed schema from `pg_catalog`, compares it with the schema
  this release declares, and runs only the difference (ADR-0016). A current
  database runs nothing: `PgQueuer schema is already up to date.` v1.4.0 re-ran
  a fixed script every time, which rewrote `pgqueuer_statistics` under
  `ACCESS EXCLUSIVE` and dropped and rebuilt `pgqueuer_log_not_aggregated`.
- Run `pgq upgrade --plan` first. It prints the statements and the `note:`
  lines (index rebuilds, table rewrites) and applies nothing. A plain
  `pgq upgrade` prints its notes only after it has applied.
- Every database coming from v1.4.0 gets:
  - `ALTER TABLE pgqueuer_statistics ALTER COLUMN created SET DEFAULT
    date_trunc('sec', now())`. Catalog only; stored rows are unchanged. The old
    default stored the wrong instant when an insert left out `created` and the
    session `TimeZone` was not UTC.
  - on PostgreSQL 14+, a one-time rebuild of
    `pgqueuer_statistics_unique_count`, because PostgreSQL stores v1.4.0's key
    as `created AT TIME ZONE 'UTC'` and the declaration says
    `timezone('UTC', created)`. It is preceded by a fold of duplicate
    statistics buckets, a full scan that changes nothing on a v1.4.0 table. The
    build holds a `SHARE` lock that blocks writes to `pgqueuer_statistics` for
    a time that scales with row count.
  - if it ever ran `pgq upgrade`, a drop of the retired
    `pgqueuer_heartbeat_id_id1_idx`, which every `pgq upgrade` up to v1.4.0
    created. Brief `ACCESS EXCLUSIVE` lock on `pgqueuer`.
- Depending on its history, a database can also get:
  - missing labels, tables, columns, indexes, the trigger function and the
    trigger, or everything in an empty database;
  - a rebuild of any other index whose definition differs from the declared
    one (`SHARE` lock, reported as a `note:`). The replacement is built beside
    the old index as `pgq_rebuild_*` and swapped in once the build succeeds, so
    a failed build leaves the old index in place. An upgrade interrupted before
    the swap is finished by the next one;
  - `int4` id columns and sequences widened to `BIGINT` (still gated by
    `--widen-id/--no-widen-id`) and statistics `status` moved off the pre-v0.27
    enum. Both rewrite the table under `ACCESS EXCLUSIVE` (reported as a
    `note:`). With `--no-widen-id`, each id column and sequence left narrow is
    a `note:`; v1.4.0 skipped them silently;
  - `NOT NULL` and `DEFAULT` reset on PgQueuer's own columns, reverting hand
    edits;
  - the retired `pgqueuer_statistics_status` enum dropped, and `NOT NULL`
    relaxed on the retired `time_in_queue` column (reported as a `note:`, never
    dropped).
- Notes also flag a missing primary key, or an id column whose kind (serial,
  identity, plain) differs from the declared one, e.g. after its `nextval`
  default was dropped. Nothing is planned for either, so the summary still
  reads `already up to date`.
- Never changes durability. A mismatch with `PGQUEUER_DURABILITY` is a `note:`
  that offers setting the variable to match, or `pgq durability` (which
  rewrites the table).
- A column type it has no conversion for stops it with exit code `1` and one
  line naming the column; alter it by hand and re-run. v1.4.0 ignored such a
  column.
- Upgrades of one installation serialize on an advisory lock, which
  `pgq upgrade` holds on its single connection. Over `AsyncpgPoolDriver` the
  lock is released as soon as it is taken, so it serializes nothing.
- `pgq sql upgrade` still prints a script for operators who apply DDL
  themselves. It can't see the database, so it re-states every object behind
  `IF NOT EXISTS` and covers less than the connected upgrade. Compared with
  v1.4.0's script:
  - it no longer rewrites `pgqueuer_statistics` on every apply, and drops a
    redefined index only when its definition differs;
  - it drops and recreates the `tg_pgqueuer_changed` trigger on every apply.
    Applied outside one transaction, changes made in between send no
    notification;
  - on PostgreSQL 14+, its first apply to a v1.4.0 database drops
    `pgqueuer_statistics_unique_count` and then rebuilds it, not beside the old
    one. Applied outside one transaction, log aggregation fails until the build
    finishes. Every apply also re-runs the statistics fold, a full scan.

### Added

- `pgq upgrade --plan` prints the statements this database needs, headed by a
  comment, and applies nothing. Notes and the summary go to stderr.
- `pgq stale`: picked jobs whose heartbeat is older than `--threshold` seconds
  (default 300).
- `pgq workers`: queue managers currently holding picked jobs.
- `pgq backlog`: count and age of `queued` jobs per entrypoint.
- `--json` on `pgq failed`, `pgq stale`, `pgq workers` and `pgq backlog`.
  `pgq failed --json` reports payloads by size (`payload_bytes`) only.
- `Queries.plan_upgrade()`, `Queries.apply_upgrade()`,
  `Queries.schema_is_installed()` and `Queries.schema_lock()` (the advisory
  lock above). `Queries.upgrade()` logs its notes as warnings.
- `SchemaDriftError` in `pgqueuer.domain.errors` (not re-exported from
  `pgqueuer.errors`): raised by `Queries.upgrade()`, `plan_upgrade()` and
  `apply_upgrade()` for a column type the planner can't convert.
- Docs: CLI exit codes, and an onboarding guide for coding agents.

### Changed

- `pgq upgrade` reports `Applied N statements.` or `PgQueuer schema is already
  up to date.` instead of `Upgraded PgQueuer schema.` Scripts matching the old
  line need updating.
- `pgq upgrade --durability` / `-d` is deprecated: hidden from `--help`, prints
  a warning, and is still ignored. It will be removed in v2.0; use
  `pgq durability`.
- `pgq install` refuses a database that already has this installation, even a
  partial one, and exits `1` naming the prefix and schema. Previously a raw
  `DuplicateObjectError` traceback. Use `pgq upgrade`, which also installs into
  an empty database.
- `pgq sql install` output starts with a comment line naming the release,
  prefix, schema and durability, so checked-in install SQL changes with every
  release.
- `pgq queue` prints the duplicate `dedupe_key` error on stderr, not stdout.
- `enqueue()` rejects one value next to a list of entrypoints, which v1.4.0
  accepted: `enqueue(["a", "b"], None, [0, 0])` now raises `ValueError` for
  `payload`. Pass one value per job, e.g. `[None, None]`.
- `InsightsService.stale_jobs(threshold=timedelta(0))` returns every picked
  job. Previously a zero threshold fell back to the 5-minute default.
- Workers flush queued heartbeats every eighth of `heartbeat_timeout`, not
  every quarter; each job still queues one every half. With latency under 0.2
  of the timeout, one failed heartbeat write no longer lets a worker re-pick a
  running job. About twice as many batched heartbeat `UPDATE`s; rows written
  per job unchanged. Reasoning in the heartbeat guide.

### Fixed

- Upgrading a v0.18 database with statistics history now leaves log
  aggregation working. Rows split on `time_in_queue` are folded into one per
  bucket, summing `count`, before `pgqueuer_statistics_unique_count` is
  rebuilt, and `NOT NULL` on `time_in_queue` is relaxed. v1.4.0 left the
  pre-v0.19 index and the `NOT NULL` in place. `pgq sql upgrade` does the same.
- `AsyncpgPoolDriver` accepts a one-connection pool. The two-connection minimum
  is checked when it starts listening (which holds one connection for good),
  not at construction.
- With `PGQUEUER_SCHEMA` set, the dashboard's overview, entrypoints, jobs, job
  detail and system pages read that schema's tables. Previously
  `UndefinedTableError` when the schema was not on `search_path`.
- A worker no longer starts a second copy of a job it is still running when the
  job's heartbeat reaches the database late. Its own next dequeue re-picked the
  job as stale.
- `enqueue()` raises `ValueError` naming the argument when batch lists differ in
  length, and inserts nothing. Previously PostgreSQL padded a short list with
  `NULL` (a short `payload` list queued jobs without a payload), and the
  in-memory adapter inserted the first jobs and then raised `IndexError`.

### Removed

- Internal `TTLCache` (`pgqueuer.core.cache`). Drain shutdown probes
  `queued_work` directly, without the 250ms TTL.
- `Queries.qbe.build_widen_id_column_query()` and
  `build_widen_id_sequence_query()`. `pgq upgrade` plans the widening.
- `QueryBuilderEnvironment.build_upgrade_queries()`. Use
  `Queries.plan_upgrade()` / `apply_upgrade()`, or `pgq sql upgrade` for the
  script.

## v1.4.0

### Schema change: capacity slots for `concurrency_limit`

- `concurrency_limit` is enforced by capacity slots instead of a row count,
  closing an overshoot when several workers dequeued concurrently (#761, #774,
  #777).
- Adds one column and one partial unique index:

  ```sql
  ALTER TABLE pgqueuer ADD COLUMN IF NOT EXISTS slot BIGINT;
  CREATE UNIQUE INDEX IF NOT EXISTS pgqueuer_picked_slot_idx
      ON pgqueuer (entrypoint, slot) WHERE (status = 'picked' AND slot IS NOT NULL);
  ```

- **Migrate before deploying workers.** `verify_structure()` requires both, so
  workers on an unmigrated database raise `RuntimeError` on boot.
- The index build holds a `SHARE` lock that blocks writes to the queue table;
  on a large table run it in a low-traffic window.
- Jobs already `picked` during the migration keep `slot IS NULL`, stay under
  the count gate, and drain out normally.
- Workers must agree on an entrypoint's limit. If they disagree the highest
  wins; nothing validates or rejects the mismatch.

### Fixed

- Dequeue no longer overshoots `concurrency_limit`: candidates are windowed
  before locking, so `SKIP LOCKED` can't slide down the backlog past the cap
  (#774).
- `--restart-on-failure` restarts. Each supervisor cycle owns its shutdown
  event, so a manager setting `shutdown` on exit no longer ends the loop.
  Workers that used to exit on failure now restart in place; review external
  restart or alerting that relied on the process dying.

### Added

- `Job.slot`: the capacity seat a picked job holds under `concurrency_limit`;
  `None` for unlimited entrypoints and unpicked rows. Typed as the new `Slot`;
  a plain `int` at runtime.
- Identity types, plain values at runtime:
  - `QueueEntrypoint` (`str`): entrypoint name on `Job`, `Log`, the statistics
    models and `QueueManager.entrypoint_registry`. Schedules keep
    `CronEntrypoint`.
  - `QueueManagerId` (`uuid.UUID`): worker id on `Job`, `StaleJob`,
    `ActiveWorker` and `QueueManager.queue_manager_id`.
  - `HealthCheckId` (`uuid.UUID`): `HealthCheckEvent.id`, distinct from
    `QueueManagerId` at type level.
- All four live in `pgqueuer.domain.types`, re-exported from `pgqueuer.types`
  and `pgqueuer.models`.

### Changed

- Type annotations only, no runtime change. Direct callers need the wrapper to
  pass mypy:
  - `dequeue()`, `queued_work()`, `eligible_queued_work()`,
    `next_deferred_eta()` and `QueryQueueBuilder.build_dequeue_query()` take
    `QueueEntrypoint` (`QueueEntrypoint("name")`), and
    `QueueManager.entrypoint_registry` is keyed by it. `enqueue()`,
    `clear_queue()` and `@entrypoint` still take `str`.
  - `dequeue()` and `build_dequeue_query()` take `queue_manager_id:
    QueueManagerId` (`QueueManagerId(uuid.uuid4())`).
  - `notify_health_check()` takes `HealthCheckId`.
- mypy runs in `strict` mode with `Any` banned in `pgqueuer/`. Tightened public
  signatures:
  - `Driver.fetch()` / `execute()` take `*args: object`; rows are
    `list[dict[str, object]]`;
  - `Job.headers` and `TracebackRecord.additional_context` are
    `dict[str, object]`;
  - `Context.resources` / `ScheduleContext.resources` are
    `MutableMapping[str, object]`, so readers narrow with `isinstance`;
  - `TracingProtocol.trace_publish()` yields `dict[str, object]`;
  - `load_factory()` returns a `Factory` protocol;
  - `EventRouter` takes three typed handlers instead of a `register()`
    decorator;
  - `ScheduleExecutorFactoryParameters` uses `CronEntrypoint` /
    `CronExpression`.
- `Job.headers` also accepts an already-parsed dict, not only JSON text.
- `load_factory()` raises `TypeError` for a non-callable `module:attr`, and
  `pgq` commands raise `TypeError` when a factory yields something other than
  `Queries`. Previously a later `AttributeError`.
- `QueryQueueBuilder.build_dequeue_query()` and `build_log_statistics_query()`
  are keyword-only and return a `ComposedQuery` (`.sql`, `.args`), not a SQL
  string. Internal, but reachable via `Queries.qbq`.
- Dequeue SQL is assembled per active gate by `SqlComposer`; unused concurrency
  gates no longer render (ADR-0024).
- `is_unique_violation()` classifies driver errors by SQLSTATE instead of
  importing asyncpg and psycopg. Drivers without `.sqlstate` are no longer
  recognised.
- `dequeue()` treats a lost slot race (SQLSTATE `23505` or `40P01`) as an empty
  batch; the poll loop retries.

---

## v1.3.2

- Pin published Docker images to the released PgQueuer version (#717).

## v1.3.1

- Publish multi-arch Docker images to GHCR (#716).

## v1.3.0

### Features

- Built-in web dashboard for queue insights and management (#691).
- First-class Postgres schema support. `prefix` is now a `DBSettings` field and
  `add_prefix()` is deprecated (#703, #704).
- `pgq sql` command group; `--dry-run` deprecated (#705).
- Periodic log→statistics aggregation, no cron required (#707).
- `connect_psycopg`, `ConnectionSettings`, and shared pool factories.
  Single-connection factories are now context managers.

### Fixes

- Dequeue caps picks to the remaining per-entrypoint and per-worker slots, and
  drops the batch cap to the tightest entrypoint limit (#696, #697).
- Shutdown dispatches the remaining batch instead of stranding picked rows
  (#693); `run()` tears down lifecycle tasks on failure (#694).
- Drain confirms an empty queue with an uncached count before exiting.
- Dequeue timeout probes eligible queued work before the deferred ETA (#695).
- Aggregation index rebuilt on upgrade (#670); the aggregation tick is skipped
  when the worker did no work (#713).
- In-memory adapter dequeues from priority heaps instead of a full scan.

## v1.2.0

- `enqueue(on_conflict=...)` to control dedupe-key conflicts (#681).
- Dequeue preserves priority when merging queued and stale jobs.

## v1.1.1

- **Schema change.** Ships the `BIGINT` `id` widening described under v1.0.0
  (#676), lifting the ~2.1B lifetime-enqueue ceiling on the queue, statistics
  and schedules tables.
- `pgq upgrade` rewrites each table under an `ACCESS EXCLUSIVE` lock. See the
  v1.0.0 warning, or run `pgq upgrade --no-widen-id` and widen out-of-band.

## v1.1.0

- Context injection is auto-detected from the handler signature (#635).
- `--heartbeat-timeout` exposed on `pgq run` (#675).
- **Schema change.** Dequeue rewritten around per-entrypoint `LATERAL` lookups,
  backed by new entrypoint-leading indexes (#668). Applied by `pgq upgrade`.
- Upgrade migration uses the configured status type rather than the default.
- Tracing: one header per entrypoint when the SDK is absent;
  `SentryTracing.trace_process` re-raises instead of swallowing.

## v1.0.2

- Stale-job recovery no longer blocked once an entrypoint is at its concurrency
  limit (#633).
- Jobs canceled by `SIGTERM` are recorded as `canceled` (#631).

## v1.0.1

- Use the selector event loop on Windows for psycopg (#629).

---

## v1.0.0

- First stable release: a smaller API surface, an enforced hexagonal
  architecture, and deprecated code paths removed.
- Upgrading from v0.26.x is a one-time migration. The
  [upgrade guide](docs/getting-started/upgrading.md) has before/after code for
  the common cases.
- Most breaks raise at decoration or startup, so a test run surfaces them.

### Breaking changes

1. **Handlers must be `async def`.** A plain `def` entrypoint raises
   `TypeError` at decoration. Wrap blocking or CPU-bound calls in
   `await asyncio.to_thread(fn, ...)`. Handlers always run in an async context,
   so sync handlers that used `anyio.from_thread.run()` to call async code can
   drop it.
   `SyncEntrypoint` and `SyncContextEntrypoint` are deleted; `Entrypoint` is
   `AsyncEntrypoint | AsyncContextEntrypoint`.
2. **Factories must be async context managers.** `pgq run` rejects plain
   `async def` factories and sync `@contextmanager` ones with a `TypeError`.
   Add `@asynccontextmanager`, `yield pgq` instead of `return`, and put cleanup
   after the `yield` (runs on graceful shutdown). `run_factory` is replaced by
   `validate_factory_result`, which validates but no longer converts.
3. **Removed exports.**

   | Removed                                    | Replacement                 |
   | ------------------------------------------ | --------------------------- |
   | `pgqueuer.executors.SyncEntrypoint`        | `AsyncEntrypoint`           |
   | `pgqueuer.executors.SyncContextEntrypoint` | `AsyncContextEntrypoint`    |
   | `pgqueuer.factories.run_factory()`         | `validate_factory_result()` |

4. **Schema.** Retry and hold need two additions, applied by `pgq install` and
   `pgq upgrade`. If you manage DDL yourself, apply them before starting
   upgraded workers:

   ```sql
   ALTER TABLE pgqueuer ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 0;
   ALTER TYPE pgqueuer_status ADD VALUE IF NOT EXISTS 'failed';
   ```

5. **`requests_per_second` removed.** Observed RPS diverged from real
   throughput under load, so throttling was unpredictable. Gone: the parameter
   on `@pgq.entrypoint()` / `QueueManager.entrypoint()`,
   `QueueManager.observed_requests_per_second()`, `RequestsPerSecondEvent` and
   the `requests_per_second_event` type, `RequestsPerSecondBuffer`,
   `notify_entrypoint_rps()`, and `EntrypointStatistics.samples`. Use
   `concurrency_limit`.
6. **Deprecated executor fields removed.** `channel`, `connection`, `queries`,
   `shutdown` on `EntrypointExecutorParameters`; `connection`, `queries`,
   `shutdown` on `ScheduleExecutorFactoryParameters`. Built-in executors never
   used them; passing them now raises `TypeError`.
7. **`PGChannel` removed** (it was `= Channel`) from `pgqueuer.domain.types`,
   `pgqueuer.models` and `pgqueuer.types`. Use `Channel`.
8. **`DBSettings.statistics_table_status_type` removed.** Only the
   `pgq uninstall` teardown used it; that now calls `add_prefix()`.
9. **`AbstractScheduleExecutor.execute()` takes
   `context: ScheduleContext`** as a second parameter. Ignore it if you don't
   need shared resources.
10. **Tracing singleton moved.** `TracingConfig`, `TRACER` and
    `set_tracing_class()` moved from `pgqueuer.adapters.tracing` to
    `pgqueuer.ports.tracing` (see 18).
11. **Package-root shim modules removed.** Import from the canonical location:

    | Removed module           | Canonical import                                                |
    | ------------------------ | --------------------------------------------------------------- |
    | `pgqueuer.buffers`       | `pgqueuer.core.buffers`                                         |
    | `pgqueuer.cache`         | `pgqueuer.core.cache`                                           |
    | `pgqueuer.cli`           | `pgqueuer.adapters.cli.cli`                                     |
    | `pgqueuer.completion`    | `pgqueuer.core.completion`                                      |
    | `pgqueuer.heartbeat`     | `pgqueuer.core.heartbeat`                                       |
    | `pgqueuer.helpers`       | Removed (see Other changes)                                     |
    | `pgqueuer.listeners`     | `pgqueuer.core.listeners`                                       |
    | `pgqueuer.logconfig`     | `pgqueuer.core.logconfig`                                       |
    | `pgqueuer.qb`            | `pgqueuer.domain.settings` / `pgqueuer.adapters.persistence.qb` |
    | `pgqueuer.query_helpers` | `pgqueuer.adapters.persistence.query_helpers`                   |
    | `pgqueuer.retries`       | Removed (see 14)                                                |
    | `pgqueuer.supervisor`    | `pgqueuer.adapters.cli.supervisor`                              |
    | `pgqueuer.tm`            | `pgqueuer.core.tm`                                              |
    | `pgqueuer.tracing`       | `pgqueuer.ports.tracing` + `pgqueuer.adapters.tracing.*`        |

    Public API shims are unchanged: `pgqueuer.models`, `pgqueuer.queries`,
    `pgqueuer.executors`, `pgqueuer.errors`, `pgqueuer.db`, `pgqueuer.qm`,
    `pgqueuer.sm`, `pgqueuer.applications`, `pgqueuer.factories`,
    `pgqueuer.types`.
12. **`serialized_dispatch` removed** from `@pgq.entrypoint()`,
    `QueueManager.entrypoint()`, `PgQueuer.entrypoint()` and
    `EntrypointExecutorParameters`. Use `concurrency_limit=1`, enforced by the
    database.
13. **`concurrency_limit` is global.** The dequeue query enforces it across
    all workers instead of per-process semaphores: `concurrency_limit=5` means
    5 jobs fleet-wide, not 5 per worker.
14. **`RetryManager` removed** (`pgqueuer.core.retries`, an internal buffer
    helper). `TimedOverflowBuffer` re-queues on flush failure itself.
15. **Buffer callbacks replaced by port injection.** `TimedOverflowBuffer` no
    longer takes `callback`; subclasses override `flush_items()` and inject a
    repository port. Only affects subclasses of `TimedOverflowBuffer`,
    `JobStatusLogBuffer` or `HeartbeatBuffer`.
16. **`retry_timer` replaced by a global `heartbeat_timeout`.** Removed from
    `@pgq.entrypoint()`, `QueueManager.entrypoint()`, `PgQueuer.entrypoint()`
    and `EntrypointExecutorParameters`. Pass `heartbeat_timeout` to
    `QueueManager.run()` / `PgQueuer.run()` (default 30 seconds); with
    different per-entrypoint timers, use the maximum. Heartbeats go out at half
    the timeout. Stale-job retry is always on; `retry_timer=0` used to disable
    it.
17. **`RetryWithBackoffEntrypointExecutor` removed**, with
    `MaxRetriesExceeded`, `MaxTimeExceeded` and the `async-timeout` dependency.
    Use `DatabaseRetryEntrypointExecutor`, which retries in the database and
    survives worker restarts.
18. **Tracing adapter re-exports removed.** Import `TracingConfig`, `TRACER`,
    `set_tracing_class()` and `TracingProtocol` from `pgqueuer.ports.tracing`,
    not `pgqueuer.adapters.tracing`.
19. **`log_statistics(tail=...)` renamed to `limit=...`.** Positional calls are
    unaffected.
20. **CLI connection options and `dsn()` removed.** Gone: `--pg-host`,
    `--pg-port`, `--pg-user`, `--pg-database`, `--pg-password`, `--pg-schema`,
    the matching `AppConfig` fields, and `dsn()` from
    `pgqueuer.adapters.drivers` and `pgqueuer.db`. asyncpg and psycopg read the
    libpq variables (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`,
    `PGDATABASE`) themselves; set a schema with
    `PGOPTIONS="-csearch_path=myschema"`, and in code call `asyncpg.connect()`
    or `psycopg.connect("")` without a DSN. Kept: `--pg-dsn` / `PGDSN` and
    `--prefix` /
    `PGQUEUER_PREFIX`.
21. **`QueueManager` and `SchedulerManager` take `queries`, not a
    connection.** Use `QueueManager(Queries(driver))`,
    `SchedulerManager(Queries(driver))` and
    `CompletionWatcher(driver, queries=Queries(driver))`. Replace
    `qm.connection` / `sm.connection` with `qm.queries.driver` /
    `sm.queries.driver`. `PgQueuer(driver)` is unchanged.
22. **`Driver.tm` returns `TaskManagerPort`** (`pgqueuer.ports.driver`), not
    `TaskManager`. Only matters if a custom driver annotated `tm` explicitly;
    change the annotation or drop it.
23. **Async `Driver`s must implement `notify(channel, payload)`.** `NOTIFY`
    moved from the queries layer to the drivers, which use their native,
    parameterized APIs; `pgqueuer.adapters.persistence.qb.build_notify_query()`
    is removed. Built-in async drivers are updated; `SyncPsycopgDriver` is
    unaffected. A psycopg implementation:

    ```python
    async def notify(self, channel: str, payload: str) -> None:
        async with self.connection.cursor() as cur:
            await cur.execute("SELECT pg_notify(%s, %s)", (channel, payload))
    ```

### New features

- **`RetryRequested`** (`from pgqueuer import RetryRequested`). Raise it from a
  handler to re-queue the job instead of failing it, e.g.
  `raise RetryRequested(delay=timedelta(seconds=30), reason="rate limited")`.
  The job keeps its row and id, `attempts` goes up by one, and it is eligible
  again after the optional delay. `job.attempts` (default `0`) lets handlers
  implement their own backoff or give-up logic.
- **`DatabaseRetryEntrypointExecutor`** (exported from `pgqueuer`).
  Automatic exponential backoff for any handler, attached with
  `executor_factory=lambda p: DatabaseRetryEntrypointExecutor(parameters=p, ...)`
  on the entrypoint. An unhandled exception becomes a `RetryRequested` with a
  computed delay (`RetryRequested` itself passes through), and after
  `max_attempts` consecutive failures the original exception is terminal.
  Defaults: `max_attempts=5`, `initial_delay=timedelta(seconds=1)`,
  `max_delay=timedelta(minutes=5)`, `backoff_multiplier=2.0`.
- **`on_failure="hold"`** on an entrypoint keeps terminally failed jobs in the
  queue table as `status='failed'` instead of deleting them; dequeue skips
  them. With the retry executor, a job is held only after its retries run out.
  Invalid values raise `ValueError` at decoration. Inspect and re-queue with
  `pgq failed` (25 by default, `-n 100` for more), `pgq requeue 42 43 44`, or
  `queries.list_failed_jobs(limit=25)` and `queries.requeue_jobs(ids)`.
- **Factory arguments.** `pgq run myapp:factory -- --region us-east-1` passes
  everything after `--` to the factory as `list[str]`. Factories without
  arguments still work.
- **`ScheduleContext`** (`pgqueuer.models`). A scheduled task registered with
  `accepts_context=True` is called as `(schedule, ctx: ScheduleContext)` and
  gets `ctx.resources`, like `Context.resources` for job handlers. Previously
  the only way was a closure over `pgq.resources`. Handlers without
  `accepts_context` still take just the schedule.

### Bug fixes

- Deferred (`execute_after`) jobs wake up within ~100ms of becoming eligible
  instead of waiting up to `dequeue_timeout` (default 30s); the manager
  shortens its wait to the next deferred job's ETA.
- A job becoming eligible between the dequeue attempt and the ETA query no
  longer causes a full-timeout sleep. With queued work but no future deferred
  jobs, the manager polls every 100ms.
- The in-memory adapter releases the `dedupe_key` of a job held as `failed`,
  and validates the `'failed'` enum value at startup.
- `Queries.peak_schedule()` and `ScheduleRepositoryPort.peak_schedule()` are
  renamed to `peek_schedule()`, fixing the misspelling.
- **`id` columns widened to `BIGINT`
  ([#671](https://github.com/janbjorge/pgqueuer/issues/671)).** The `int4
  SERIAL` keys on the queue, statistics and schedules tables cap at
  2,147,483,647, after which every `enqueue` fails. Fresh installs use
  `BIGSERIAL`; `pgq upgrade` widens existing columns and their legacy
  `AS INTEGER` sequences in place.
  - **This takes an `ACCESS EXCLUSIVE` lock.** Rewriting the table and
    rebuilding its indexes blocks **everything** on it, plain `SELECT`
    included; on a large or bloated table that is seconds to minutes. While the
    migration waits for the lock, new queries queue behind it, so one
    long-running transaction can freeze the queue for the whole wait. Run
    `pgq upgrade` in a maintenance window, or use
    `pgq upgrade --no-widen-id` and widen out-of-band. It is idempotent and a
    no-op once everything is `BIGINT`.

### Other changes

- `async-timeout` is no longer a runtime dependency (still a dev/test
  dependency until the tests move to `asyncio.timeout`).
- `pgqueuer/core/helpers.py` deleted; its functions moved to their modules
  (`listeners.py`, `executors.py`, `query_helpers.py`, etc.).
- Dead internals removed: `ExponentialBackoff`, `timer()`,
  `retry_timer_buffer_timeout()`, and `EntrypointStatistics` in
  `pgqueuer.domain.models`.
- Added `has_function()` and `has_trigger()` to `SchemaManagementPort`, and
  `OnFailure` to the `pgqueuer.types` re-exports.
- `utc_now()` lives in one place, `pgqueuer.domain.models`.
- Scheduler heartbeat updates are batched.
- `asyncio.Future` state transitions are guarded against races, and the
  `listener_healthy` timeout raises `FailingListenerError` directly.
- `PgQueuer.__post_init__` is the only place concrete adapters are built;
  `QueueManager` and `SchedulerManager` no longer create `Queries`.
- Import-linter checks the domain, ports, core and metrics layers separately.
  Within core, only `core.applications` (the composition root) keeps adapter
  import exceptions.
- Docs: OpenTelemetry section in the tracing guide; `examples/callable_factory/`
  removed (see `examples/consumer.py`).
- Repo: PR titles linted for Conventional Commits, agent guidance consolidated
  in `AGENTS.md`, test suite trimmed from 695 to 599 tests, SVG logo, ASCII
  diagrams instead of Mermaid, docs CI runner label fixed.
