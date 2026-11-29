# Dequeue composition model

How the dequeue statement is chosen from the concurrency gates in use.
This document describes the target design; the *why* lives in
[ADR-0027](../adr/ADR-0027-sql-statements-are-fixed-text.md). It is a
sub-model of the [system design](README.md).

## Flow

```
┌───────────────┐
│ Queue manager │ batch size, entrypoint limits, worker budget
└───────┬───────┘
        │
        ▼
┌───────────────┐
│ Query builder │ picks the variant, caches its text per batch size
└───────┬───────┘
        │
        ▼
┌───────────────┐
│ Dequeue text  │ dequeue_sql or dequeue_limited_sql
└───────┬───────┘
        │
        ▼
┌────────────────┐
│ Composed query │ immutable pair: rendered text + arguments
└───────┬────────┘
        │
        ▼
┌───────────────┐
│    Driver     │ sends the pair to PostgreSQL
└───────────────┘
```

`QueryQueueBuilder.build_dequeue_query` asks two questions: is any
entrypoint limit above 0 (`limited`), and is a worker budget set
(`budget`). `limited` picks the function; `budget` is its keyword
argument. The text depends only on `(limited, budget)`, the batch size
and the installation's table names; every other runtime value travels
as a bound argument.

## Variants

| Snapshot          | Function              | `budget` |
|-------------------|-----------------------|----------|
| `no_gates`        | `dequeue_sql`         | False    |
| `global_gate`     | `dequeue_sql`         | True     |
| `entrypoint_gate` | `dequeue_limited_sql` | False    |
| `both_gates`      | `dequeue_limited_sql` | True     |

Each variant's text is snapshotted as
`test/query_shapes/dequeue_<snapshot>.sql`.

Placeholder order, as the builder appends the arguments:

| Placeholder | `dequeue_sql`     | `dequeue_limited_sql` |
|-------------|-------------------|-----------------------|
| `$1`        | entrypoints       | entrypoints           |
| `$2`        | worker id         | worker id             |
| `$3`        | heartbeat timeout | heartbeat timeout     |
| `$4`        | worker budget     | entrypoint limits     |
| `$5`        | none              | worker budget         |

The worker budget placeholder exists only when `budget` is true. The
`$n` numbers are written by hand, in the text and in the builder.

## Components

| Component             | Type         | Description                                                    |
|-----------------------|--------------|----------------------------------------------------------------|
| `dequeue_sql`         | Function     | Text for a worker without entrypoint limits                    |
| `dequeue_limited_sql` | Function     | Text for a worker with at least one limited entrypoint         |
| Shared CTEs           | Function     | `worker_load`, `next_stale` and `log_pick`, used by both texts |
| `statement`           | Function     | Chains the CTE blocks into one `WITH` statement                |
| `DequeueTextKey`      | Value Object | The builder's cache key: `(limited, budget, batch_size)`       |
| Composed query        | Value Object | Rendered text paired with its arguments                        |

Code: `pgqueuer/adapters/persistence/dequeue.py` holds the texts;
`QueryQueueBuilder` and `DequeueTextKey` are in `qb.py`.

## Invariants

- An unconfigured gate is absent from the text, never a neutral value.
  Without a worker budget there is no `worker_load` CTE and no budget
  placeholder; without a limited entrypoint there is no `params` CTE.
  Inside the limited text, `remaining` is NULL for an entrypoint
  without a limit.
- One gate configuration and batch size always render identical text;
  arguments are bound fresh on every claim and never shared between
  claims.
- The batch size is a literal in the text, not a bound value: the
  generic plan PostgreSQL caches for a prepared statement cannot see a
  bound `LIMIT` and costs the whole backlog for it. So the builder
  rejects a batch size that is not a positive integer, and a `bool`,
  which would render as `True`. It also rejects entrypoint and limit
  lists of different lengths, because the limits are parallel to the
  entrypoints.
- An entrypoint's limit comes from the dequeuing worker's own
  registration, so the fleet has to agree on it. Workers that declare
  different limits for one entrypoint are unsupported; the highest one
  wins.
- `available` applies the entrypoint gate once per entrypoint, not per
  row, so a saturated entrypoint does not scan its queued backlog at
  all. `remaining` caps how many rows one dequeue may pick, so a single
  statement cannot exceed the entrypoint's `concurrency_limit`.
- In `worker_load`, `headroom`, not `total`, stops a batch from
  overshooting the worker budget: the total only says whether a dequeue
  may start, never how much it may take.
- `limited_claims` fixes its window before it locks. A lock node under
  a `LIMIT` lets `SKIP LOCKED` slide down the backlog and past the cap
  (#761). The planner cannot evaluate the `LEAST` cap and costs a share
  of the whole backlog for it; the constant `LIMIT` beneath bounds the
  estimate by the batch.
- The stale-job re-pick (`next_stale`) skips the entrypoint gate on
  purpose: it only transfers ownership of a row already counted in
  `picked`, so net live execution is unchanged. Gating it would
  deadlock recovery once leaked rows fill the seats.
- A limited entrypoint has numbered seats; a picked job holds one in
  `slot`. The partial unique index on `(entrypoint, slot)` enforces the
  limit across snapshots: a uniqueness check sees uncommitted rows, so
  the loser of a seat race fails with 23505 and retries rather than
  overshooting (#761).
- A stale re-pick keeps the seat it already holds; only fresh claims
  need one.
- `free_slots` generates `held + LEAST(batch, remaining)` seat numbers,
  where `held` is the entrypoint's count of picked jobs. At most `held`
  of them are taken, so the range always has enough free seats for one
  dequeue, and the lowest free ones are used.
- A row keeps its slot through retry, hold and requeue. `dequeue_sql`
  clears it on claim; otherwise two picked rows can share a slot and
  break the unique picked-slot index.

## Guards

`test/test_dequeue_shapes.py` compares each variant's text with its
snapshot, checks that every `$n` has exactly one argument, and checks
that a text is cached per variant and batch size while the arguments
are new on every call. Plan-regression tests in
`test/test_query_plan_regression.py` assert every variant stays on the
entrypoint-leading indexes and scans work proportional to
entrypoints × batch, not the backlog. `test/test_concurrency_limit.py`
and `test/test_slot_contention.py` run the limits and the seat race
against PostgreSQL.
