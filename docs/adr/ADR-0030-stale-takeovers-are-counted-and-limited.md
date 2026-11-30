# ADR-0030: Takeovers of a stale job are counted, and an entrypoint can limit them

## Status

Rejected

A takeover counter cannot tell the job that stopped a worker from the other
jobs that the worker held, because each of them gets a takeover. A low limit
then fails jobs that did nothing wrong. To find a job that is taken over again
and again, count its `picked` rows in `pgqueuer_log`.

## Summary

A stale takeover gives a `picked` job with an old heartbeat to a new worker
(ADR-0005). Nothing counts these takeovers. A job that kills its worker, for
example by memory exhaustion, is taken over again and again, and kills each
worker that takes it. We count takeovers in a new column, and let an
entrypoint set a limit. A job over its limit does not run, and ends as a
failure. We do not count takeovers in `attempts`. The cost is one column, one
`pgq upgrade` and one entrypoint option.

## Context

`attempts` counts the retries that a handler requests.
`DatabaseRetryEntrypointExecutor` in `pgqueuer/core/executors.py` compares it
with its own `max_attempts`, and sets the backoff from it. ADR-0004 states
that a stale takeover does not change `attempts`, so a second run has no
marker. `next_stale` in `pgqueuer/adapters/persistence/dequeue.py` takes over
a stale row with no limit.

## Decision

The queue table gets the column `takeovers integer NOT NULL DEFAULT 0`. The
dequeue statement adds one to it when it claims a stale row that a different
worker held. A worker that claims its own stale row does not add one.

`entrypoint(..., max_takeovers=N)` sets a limit. The default `None` sets no
limit. Before a worker runs a handler, it compares `takeovers` with the
limit. When `takeovers` is more than the limit, the worker does not run the
handler. The job ends as a failure under its `on_failure` setting, with a
traceback that gives the number of takeovers.

## Consequences

A job that kills each worker runs at most `max_takeovers + 1` times. A second
run now has a marker, `Job.takeovers`. This changes one consequence of
ADR-0004, not its decision. `attempts`, the retry backoff and the retry limit
do not change. The schema changes, so users run `pgq upgrade` before new
workers start. A worker that stalls, for example on a blocked event loop, also
uses a takeover (ADR-0005).

## Alternatives considered

We can count takeovers in `attempts`, and limit them with the same counter.
This needs no column. We did not choose it, because each crash then uses one
retry of `DatabaseRetryEntrypointExecutor` and moves its backoff one step,
also for users who set no limit.

We can set no limit, and let operators find poison jobs with the SQL in
`docs/guides/reliability.md`. This adds nothing. We did not choose it, because
a poison job can stop each worker of the fleet before an operator acts.

We can limit takeovers in the dequeue statement, and log the job there. We did
not choose it, because each dequeue text then needs the limits as a parameter,
and the SQL cannot apply `on_failure`.

## Not covered by this ADR

This record does not set a default limit. It does not control whether
`pgq requeue` resets the counter. It does not control how PgQueuer finds a
dead worker (ADR-0005).

## Revisit when

Examine this record again when users need a default limit, or when a major
release merges the two counters.

## References

[ADR-0000](ADR-0000-record-each-decision-in-one-short-adr.md) gives the rules.
The claim is in `pgqueuer/adapters/persistence/dequeue.py`. The entrypoint
options are in `QueueManager.entrypoint` in `pgqueuer/core/qm.py`.
