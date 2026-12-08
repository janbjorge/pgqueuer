# Architecture Decision Records

Index and backlog for PgQueuer's ADRs. Each record captures exactly one
decision: a fork where a real alternative existed and reversing the choice
would cost something. Mechanisms, tool picks, and tunable values belong in
reference documentation or in a record's consequences section; they do not
get records of their own.

Conventions:

- One decision per record, filed as `ADR-NNNN-<slug>.md` in this directory.
- Format: MADR. Every record includes an **Alternatives considered** section
  (if none can be named, it is not a decision and the record should be
  deleted) and a **Not covered by this ADR** section listing the mechanisms
  it deliberately leaves free to change.
- Existing behavior is recorded with status `Accepted (retroactive)`.
- Records cite only merged ADRs. A decision still in the backlog is named
  in prose; add the number once its record merges.

## Index

- [ADR-0000: Record each design decision in one short ADR](ADR-0000-record-each-decision-in-one-short-adr.md)
- [ADR-0001: Job state lives in PostgreSQL](ADR-0001-job-state-lives-in-postgresql.md)
- [ADR-0002: Workers claim jobs by row-level lock contention, not assignment](ADR-0002-workers-claim-by-lock-contention.md)
- [ADR-0003: Notifications signal that something changed, never carry job data](ADR-0003-notifications-signal-not-carry.md)
- [ADR-0004: Delivery is at-least-once](ADR-0004-delivery-is-at-least-once.md)
- [ADR-0005: Worker liveness is an application-level signal, not DB session state](ADR-0005-worker-liveness-is-application-signal.md)
- [ADR-0016: Schema upgrades are computed from the live database](ADR-0016-schema-upgrades-are-computed-from-the-live-database.md)
- [ADR-0024: SQL statements are assembled by the composer](ADR-0024-sql-is-assembled-by-the-composer.md) (superseded by ADR-0027)
- [ADR-0025: The schema contract is a declared manifest](ADR-0025-the-schema-contract-is-a-declared-manifest.md)
- [ADR-0026: The code that makes a connection controls its lifecycle](ADR-0026-connection-creator-controls-its-lifecycle.md)
- [ADR-0027: SQL statements are fixed text](ADR-0027-sql-statements-are-fixed-text.md)
- [ADR-0028: Persistence internals can change in a minor release](ADR-0028-persistence-internals-may-change-in-a-minor-release.md)
- [ADR-0029: A cancel request for a picked job is stored in its row](ADR-0029-a-cancel-request-is-stored-in-the-row.md)
- [ADR-0030: Takeovers of a stale job are counted, and an entrypoint can limit them](ADR-0030-stale-takeovers-are-counted-and-limited.md) (rejected)
- [ADR-0031: Write project prose in Simplified Technical English](ADR-0031-project-prose-uses-simplified-technical-english.md)

## Backlog

Each entry carries enough context to draft the record without re-deriving
it from the codebase: the single decision, the fork it resolved, the
visible consequences, code pointers, and what the record deliberately
leaves open.

### Core model

- [x] **ADR-0001: Job state lives in PostgreSQL**
  - Decision: the queue's source of truth is a PostgreSQL database the user
    already operates; PgQueuer introduces no broker process.
  - Fork: dedicated broker (Redis/RabbitMQ/SQS) vs. the relational DB
    already in the stack.
  - Consequences: transactional enqueue with business data; ops burden is
    "your existing Postgres"; throughput ceiling is Postgres itself.
    Everything downstream (0002 through 0011) inherits this.
  - Not covered: table layout, SQL, driver choice.

- [x] **ADR-0002: Workers claim jobs by row-level lock contention, not assignment**
  - Decision: any worker may claim any eligible job by winning a row lock.
    There is no coordinator and no assignment of partitions or shards to
    particular workers.
  - Fork: contention (`FOR UPDATE SKIP LOCKED` family) vs. a scheduler that
    assigns work to named workers.
  - Consequences: workers are homogeneous and stateless; adding a worker
    needs no registration; no fairness guarantee between workers.
  - Pointers: claim query built in `pgqueuer/adapters/persistence/dequeue.py`.
  - Not covered: the claim query's shape (single-statement CTE is detail).

- [x] **ADR-0003: Notifications signal that something changed, never carry job data**
  - Decision: LISTEN/NOTIFY wakes workers up; the payload identifies the
    event kind only. Workers always re-query for actual work.
  - Fork: push job payloads through NOTIFY vs. wake-and-poll.
  - Consequences: lost or duplicated notifications are harmless because the
    poll safety net covers gaps; NOTIFY's 8k payload limit is irrelevant;
    extra round-trip per wake-up.
  - Pointers: event routing in `pgqueuer/core/listeners.py`; completion
    watching in `pgqueuer/core/completion.py` builds on this.
  - Not covered: channel naming, debounce/poll intervals, event JSON shape.

- [x] **ADR-0004: Delivery is at-least-once**
  - Decision: a job may run more than once; exactly-once is not attempted.
    User contract: entrypoints must be idempotent.
  - Fork: at-least-once vs. exactly-once machinery (fencing tokens,
    transactional outbox on the consumer side).
  - Consequences: a crash between claim and completion re-delivers; docs
    must state the idempotency requirement loudly.
  - Not covered: how a crashed worker is detected (ADR-0005), what happens
    to failed jobs (the `on_failure` disposition is a consequence, not a
    decision).

- [x] **ADR-0005: Worker liveness is an application-level signal, not DB session state**
  - Decision: workers periodically prove liveness in data (heartbeat
    timestamps); job ownership does not die with the DB connection.
  - Fork: application heartbeat vs. session-scoped locks or connection
    state that release on disconnect.
  - Consequences: survives connection churn and poolers; a job is "stale"
    when its heartbeat is older than the threshold; recovery latency is
    bounded by that threshold rather than being instant.
  - Pointers: heartbeat timeout plumbed through
    `pgqueuer/adapters/cli/supervisor.py` (`runit(..., heartbeat_timeout)`);
    stale re-pick lives in the claim query (`dequeue.py`).
  - Not covered: intervals, thresholds, batching of heartbeat updates.

- [ ] **ADR-0006: Concurrency limits are enforced globally at claim time, not per process**
  - Decision: per-entrypoint and per-worker concurrency caps are evaluated
    against cluster-wide state when a job is claimed.
  - Fork: DB-side gate visible to all workers vs. in-process semaphores
    (each process honest only about itself).
  - Consequences: limits hold across the whole fleet regardless of worker
    count; costs extra bookkeeping in the claim path.
  - Not covered: how the gate is computed (CTE mechanics), specific columns.

### Job semantics

- [ ] **ADR-0007: Retries re-queue the job with persisted attempt state**
  - Decision: canonical retry means the job returns to the queue with its
    attempt count stored in the database, visible to operators.
  - Fork: durable DB-level retry vs. in-process retry loops invisible to
    the queue (the in-process helper exists but is a convenience of the
    executor layer, not the retry model).
  - Consequences: retries survive worker death; backoff is schedulable;
    `attempts` is queryable for alerting.
  - Pointers: `DatabaseRetryEntrypointExecutor` in
    `pgqueuer/core/executors.py`; `Job.attempts` in domain models.
  - Not covered: backoff constants, max-attempt defaults, executor classes.

- [ ] **ADR-0008: Job outcomes are recorded as append-only events, aggregated later**
  - Decision: completions and failures append to an event log; statistics
    are derived by periodic aggregation instead of being maintained as
    inline counters.
  - Fork: event log plus rollup vs. incrementing shared counter rows on
    every completion, which contends across the fleet.
  - Consequences: the hot path stays insert-only; stats are eventually
    consistent; log table growth needs the aggregation to run.
  - Pointers: aggregation query in `pgqueuer/adapters/persistence/qb.py`
    (`build_aggregate_log_data_to_statistics_query`).
  - Not covered: advisory-lock serialization of the aggregation, schedules.

- [ ] **ADR-0009: Payload is bytes at the port and in storage**
  - Decision: `QueueRepositoryPort.enqueue` takes `bytes`, and the queue
    stores `bytes`. The single-job form of the shipped query classes also
    accepts a pydantic model and stores its JSON. The batch form takes
    `bytes` only. Decoding is an explicit call in the handler:
    `job.payload_as(Model)`.
  - Fork: bytes only vs. a library-owned format (pickle/msgpack) vs. bytes
    with opt-in pydantic JSON at the query classes.
  - Consequences: custom repositories keep a bytes port. PgQueuer runs no
    pickle-style decoding, and polyglot producers still work. A payload
    that does not validate raises in the handler. The executor applies its
    failure policy.
  - Pointers: `pgqueuer/domain/payload.py`; `Job.payload_as` in
    `pgqueuer/domain/models.py`.
  - Not covered: the `headers` side-channel used by tracing integrations
    (consequence of ADR-0018).

- [ ] **ADR-0010: Durability is an operator-selected level, per install**
  - Decision: users choose a named durability level at install time,
    trading crash-safety for throughput.
  - Fork: fixed full durability for everyone vs. an explicit knob.
  - Consequences: benchmark-friendly and ephemeral workloads are served;
    "volatile" data loss on crash is opt-in and documented.
  - Pointers: `Durability` levels in `pgqueuer/domain/settings.py`
    (volatile / balanced / durable map to per-table LOGGED/UNLOGGED
    policies).
  - Not covered: which tables map to which policy per level (detail that
    may shift as tables are added).

- [ ] **ADR-0011: Deduplication is enforced by the database, scoped to in-flight jobs**
  - Decision: duplicate suppression is a DB constraint, and "duplicate"
    means an in-flight (queued or running) job with the same key. The key
    becomes reusable once the job reaches a terminal state.
  - Fork: DB constraint vs. application-side check (racy between
    producers); permanent key uniqueness vs. in-flight window.
  - Consequences: dedupe survives producer races; recurring jobs can reuse
    keys; "already ran yesterday" dedupe is out of scope.
  - Pointers: partial unique index declared in
    `pgqueuer/domain/schema/queue.py` (`dedupe_predicate`) and reused as the
    enqueue `ON CONFLICT` arbiter in `pgqueuer/adapters/persistence/qb.py`;
    `OnConflict` in domain types.
  - Not covered: the index definition itself.

- [ ] **ADR-0012: Entrypoints must be async**
  - Decision: registering a non-`async def` entrypoint is rejected at
    registration time; there is one calling convention.
  - Fork: support both sync and async (thread-pool wrapping) vs. async
    only. This was a breaking change, so the record should note the
    migration story (wrap sync work explicitly).
  - Consequences: no hidden thread pools; blocking work is the user's
    explicit choice; sync-only codebases need a wrapper.
  - Pointers: enforcement in `pgqueuer/core/executors.py`
    (`is_async_callable` check raising `TypeError`).
  - Not covered: which executor runs the coroutine, task-group mechanics.

- [x] **ADR-0029: A cancel request for a picked job is stored in its row**
  - Decision: `mark_job_as_cancelled` sets `cancel_requested` on `picked`
    rows; a worker that claims a row with a request logs it `canceled`
    and does not run the handler.
  - Fork: a stored request vs. the NOTIFY as the only record vs. a
    `cancelling` status.
  - Consequences: a lost NOTIFY no longer runs a cancelled job again; one
    column and one `pgq upgrade`; a running handler still needs the NOTIFY.
  - Not covered: how often a running handler reads the request.

- [x] **ADR-0030: Takeovers of a stale job are counted, and an entrypoint can limit them** (rejected)
  - Decision: the claim adds one to `takeovers` when it takes over a stale
    row of a different worker; `entrypoint(..., max_takeovers=N)` ends a
    job over the limit as a failure under `on_failure`.
  - Fork: a separate counter vs. counting takeovers in `attempts` vs. no
    limit.
  - Consequences: a poison job runs at most `max_takeovers + 1` times; the
    retry budget does not change; one column and one `pgq upgrade`.
  - Not covered: a default limit, a reset on `pgq requeue`.

### Architecture

- [ ] **ADR-0013: Domain and business logic depend on interfaces, never on infrastructure**
  - Decision: ports-and-adapters layering; core logic sees protocols, not
    concrete drivers or SQL.
  - Fork: layered architecture vs. direct coupling to one client library.
  - Consequences: adapters are testable and replaceable; a composition root
    is the single sanctioned exception; indirection cost on every boundary.
  - Pointers: `pgqueuer/ports/driver.py` (`Driver` protocol); layering
    contracts in `pyproject.toml` (enforcement tooling is detail).
  - Not covered: which linter enforces it, directory names, module layout.

- [ ] **ADR-0014: Multiple Postgres client libraries are supported as first-class citizens**
  - Decision: users bring their preferred client library (async or sync);
    PgQueuer does not bless a single driver.
  - Fork: one blessed driver (simpler, richer API) vs. a driver port with
    several adapters.
  - Consequences: the driver port is a lowest common denominator of fetch,
    execute, notify, and listen (`pgqueuer/ports/driver.py`);
    driver-specific features such as pipelining and prepared statements are
    unusable; each adapter needs its own test coverage.
  - Cross-ref: the mechanism (the port) comes from ADR-0013; this record is
    about the user-facing commitment.
  - Not covered: the adapter list (asyncpg/psycopg/in-memory are detail).

- [ ] **ADR-0015: The library owns its own schema lifecycle**
  - Decision: PgQueuer ships install/upgrade/verify of its DB objects;
    users are not handed raw DDL to manage in their own migration tool.
  - Fork: built-in schema management vs. "here's the SQL, use Alembic".
  - Consequences: upgrades are a documented library operation; an escape
    hatch (print the SQL for DBA review) is still required; the library
    must never touch non-PgQueuer objects.
  - Not covered: CLI command names, migration style (ADR-0016).

- [x] **ADR-0016: Schema upgrades are computed from the live database**
  - Decision: one declarative model is the source of truth for the target
    schema; install renders it and upgrade applies the difference between
    it and the catalog. Forward-only, no down-migrations.
  - Fork: computed diff vs. a hand-written idempotent step stream vs.
    versioned up/down migrations with a recorded schema version.
  - Consequences (this is where "no version table" lives): no version
    bookkeeping, re-running upgrade is always safe, no downgrade path, and
    install and upgrade cannot drift because they are one artifact.
    Planning the exact upgrade needs a connection; the offline script is a
    weaker superset. Retirement is an explicit list, never inferred.
  - Pointers: model in `pgqueuer/domain/schema/`; inspection, rendering
    and planning in `pgqueuer/adapters/persistence/`; opt-out knob for the
    id widening (`widen_id` in `pgqueuer/domain/settings.py`).
  - Not covered: the model's field layout, the catalog queries, statement
    ordering, CLI flag spellings.

- [ ] **ADR-0017: Multiple independent installs may share one database**
  - Decision: all DB object names are namespaced (prefix and/or schema) so
    several PgQueuer instances coexist in one database.
  - Fork: namespacing vs. one-install-per-database.
  - Consequences: every object reference must go through the naming layer;
    NOTIFY channels are global to the database and need their own
    namespacing.
  - Pointers: `DBSettings` prefix/schema machinery in
    `pgqueuer/domain/settings.py`.
  - Not covered: env-var spellings, validation rules, default names.

- [ ] **ADR-0018: Optional integrations ship in-repo behind extras**
  - Decision: tracing, dashboard, metrics, and agent-facing integrations
    live in the main repo, activated by install extras.
  - Fork: in-repo extras vs. separate companion packages vs. no
    integrations at all.
  - Consequences: one repo, CI, and release train; the core install keeps
    its dependencies small; integration modules must degrade gracefully on
    import when the extra is absent (a consequence, not a decision).
  - Not covered: the integration list, header namespacing for trace
    context, degradation mechanics.

- [x] **ADR-0024: SQL statements are assembled by the composer** (superseded by ADR-0027)
  - Decision: statements are built from conditional fragments, binds
    auto-numbered, text and arguments emerging as one pair; unconfigured
    is absence, never a sentinel. Adoption is incremental; dequeue has
    migrated.
  - Fork: composer vs. hand-numbered text per statement vs. an external
    query builder.
  - Consequences: numbering cannot drift; unused gates render nothing;
    two styles coexist until migration completes.
  - Pointers: composer and query builder in
    `pgqueuer/adapters/persistence/`.
  - Not covered: migration order and mechanics (see the dequeue
    composition model).

- [x] **ADR-0025: The schema contract is a declared manifest**
  - Decision: the objects the library requires are declared, and startup
    verifies the installed schema against that declaration instead of
    probing for the shapes the code happens to use.
  - Fork: declared contract vs. accumulated probes vs. a recorded schema
    version number.
  - Consequences: drift is reported as named objects rather than as the
    first query to fail; the declaration must be maintained alongside the
    DDL; requiring an object commits the upgrade path to creating it.
  - Pointers: manifest and verdict in `pgqueuer/domain/`; the startup gate
    in `pgqueuer/core/`.
  - Not covered: how the declaration is expressed, how per-object versions
    are recorded, the severity vocabulary (see the schema manifest model).

- [x] **ADR-0027: SQL statements are fixed text**
  - Decision: a statement is fixed text with fixed `$n`, in a builder
    method in `qb.py`; a statement with variants is one plain function per
    variant family; no generic composer.
  - Fork: fixed text vs. the composer (ADR-0024) vs. one statement for
    every variant with neutral parameters.
  - Consequences: `$n` numbers are written by hand; the four dequeue texts
    stay until the worker budget leaves the SQL; the fixed `log_statistics`
    text is slower without a window.
  - Pointers: query builders in `pgqueuer/adapters/persistence/qb.py`;
    dequeue text in `pgqueuer/adapters/persistence/dequeue.py`.
  - Not covered: schema DDL (ADR-0016, ADR-0025), which statements get
    variants.

### Runtime & process

- [ ] **ADR-0019: The scaling unit is the process; the runner supervises one manager**
  - Decision: horizontal scale means running more processes; PgQueuer ships
    no forking or prefork worker pool.
  - Fork: built-in multi-process pool (celery-style) vs. delegating process
    multiplication to the platform (systemd, k8s, docker compose).
  - Consequences: simple lifecycle (one event loop per process); the
    platform owns restarts and placement; single-machine users must start N
    processes themselves.
  - Pointers: supervisor loop in `pgqueuer/adapters/cli/supervisor.py`.
  - Not covered: signal handling, restart-on-failure, cycle mechanics.

- [ ] **ADR-0022: Recurring schedules are stored in the database and run by the worker runtime**
  - Decision: cron-style schedules are rows in a PgQueuer table, dispatched
    by the same runtime that runs jobs, so no external scheduler is
    required.
  - Fork: built-in DB-backed scheduler vs. "use cron/celery-beat and just
    enqueue".
  - Consequences: schedules share the DB's durability and namespacing
    story; multiple runners must coordinate over schedule ownership;
    scheduling precision is bounded by the poll cadence.
  - Pointers: `SchedulerManager` in `pgqueuer/core/sm.py` (due-schedule
    poll loop, schedule heartbeats).
  - Not covered: poll cadence, heartbeat mechanics, cron parsing.

### Project policy

- [ ] **ADR-0020: Strict SemVer; the public surface is stable within a major**
  - Decision: breaking changes to the public API happen only on major
    versions.
  - Fork: strict SemVer vs. pragmatic breakage in minors.
  - Consequences: compat shims and deprecation cycles exist at all (the
    mechanisms are detail); what counts as "public surface" must be defined
    in the record.
  - Not covered: shim modules, deprecation sentinel pattern.

- [ ] **ADR-0021: Automated tests run against a real PostgreSQL instance**
  - Decision: queue semantics are verified against real Postgres, not
    mocks or fakes of the DB.
  - Fork: real DB in CI vs. mocked driver responses.
  - Consequences: locking, notify, and constraint behavior is exercised
    for real; contributors need Docker; the suite is slower. The in-memory
    adapter exists for users' tests, not as PgQueuer's own verification
    target.
  - Not covered: testcontainers, per-test database templating, xdist.

- [ ] **ADR-0023: Version support policy** (pending decision, not retroactive)
  - Decision to make: propose "support all non-EOL upstream versions" of
    Python and PostgreSQL. Matches today's CI matrix and gives a rule for
    when floors move instead of ad-hoc bumps.
  - Fork: EOL-tracking policy vs. fixed floors vs. chase-latest.
  - Consequences: floor bumps follow upstream EOL dates instead of being
    debated case by case; concrete versions live in README/CI, not in the
    record.
  - Note: this is the one record that makes a decision rather than
    documenting an existing one; it needs maintainer sign-off on the policy
    itself.

- [x] **ADR-0028: Persistence internals can change in a minor release**
  - Decision: code in `pgqueuer/adapters/persistence/`, with the query
    builders behind `Queries.qbe`, `qbq` and `qbs`, can change in a minor
    release that notes the change. Names that `pgqueuer/__init__.py` or a
    root shim exports stay public.
  - Fork: an exception for the persistence internals vs. every importable
    name public until a major release.
  - Consequences: the SQL simplification can go into minor releases of v2;
    user code that imports these internals can break in a minor release.
  - Cross-ref: a narrow exception to ADR-0020; fold it into that record
    once it defines the public surface.
  - Not covered: the database schema, the CLI, the protocols in
    `pgqueuer/ports/`, the other adapters.

## Explicitly not ADRs

Implementation detail; documented in AGENTS.md or reference docs and free to
change without touching a record:

- The claim query's CTE mechanics, index definitions, query-plan tests
  (the fixed-text *policy* is ADR-0027; the rendered shapes stay detail)
- Advisory locking in statistics aggregation; batching, jitter, debounce
- Tool picks: import-linter, testcontainers, pydantic-settings, htmx
- The in-memory adapter (consequence of 0014 + 0021)
- Graceful degradation when an optional package is missing (consequence of 0018)
- Deprecation sentinel pattern and shim modules (consequence of 0020)
- Header namespacing for trace context (consequence of 0018)
- Signal handling and restart-on-failure (consequence of 0019)
- Completion watching / awaiting job results (consequence of 0003)
- `on_failure` hold/delete disposition (consequence of 0004 + 0008)
- Scheduler heartbeat mechanics (implementation under 0022)
- Concrete timeouts, batch sizes, and other defaults
