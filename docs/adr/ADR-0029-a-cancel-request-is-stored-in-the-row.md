# ADR-0029: A cancel request for a picked job is stored in its row

## Status

Proposed

## Summary

`mark_job_as_cancelled` keeps a `picked` row, so the job keeps its slot and
its dedupe key while the handler runs. The request itself goes only into a
NOTIFY. When the worker of the job is dead, or its listener is down, the NOTIFY
is lost, and stale recovery runs the job again. We store the request in the
row, in a new nullable column. A worker that claims a row with a request logs
the job `canceled` and does not run the handler. We do not keep the NOTIFY as
the only record. The cost is one column and one `pgq upgrade`.

## Context

`build_log_job_query` in `pgqueuer/adapters/persistence/qb.py` removes the
`queued` and `failed` rows of a cancel and keeps the `picked` rows. The
NOTIFY asks the worker that holds the job to stop it (ADR-0003). A worker that
does not listen at that time does not get the NOTIFY. A `picked` row whose
heartbeat stops becomes claimable again (ADR-0005). The next worker does not
know about the cancel, and runs the job to its end. A retry that the handler
writes after the cancel puts the row back to `queued`, with the same result.

## Decision

The queue table gets the nullable column `cancel_requested timestamptz`.
`mark_job_as_cancelled` sets it to `NOW()` on `picked` rows, in the same
statement that removes the `queued` and `failed` rows. A retry does not
clear the column.

Before a worker runs a handler, it reads the column of the claimed job. When
the column has a value, the worker logs the job `canceled` and does not run
the handler. This check covers each claim: a new job, a stale takeover and a
retried job. The NOTIFY stays, because it stops a handler that runs.

## Consequences

A cancelled job does not start again, also when its worker died or did not get
the NOTIFY. The log shows `canceled`. `Job` gets the field
`cancel_requested`. The schema changes, so users run `pgq upgrade` before
new workers start. A handler that runs on a live worker with a dead listener
still runs to its end.

## Alternatives considered

We can keep the NOTIFY as the only record. This adds nothing. We did not choose
it, because a lost NOTIFY then runs a cancelled job again.

We can add the status `cancelling`. We did not choose it, because the claim,
the slot index and the dedupe index read `picked`, and each of them then needs
a change.

We can delete a stale row with a request in the dequeue statement, and log it
there. We did not choose it, because each dequeue text then gets one more
write, and a retried row with a request still runs.

## Not covered by this ADR

This record does not control how often a running handler reads the column, for
example at each heartbeat. It does not control the NOTIFY payload (ADR-0003).

## Revisit when

Examine this record again when a running handler must stop without a NOTIFY,
for example when the listener of its worker is down.

## References

[ADR-0000](ADR-0000-record-each-decision-in-one-short-adr.md) gives the rules.
`mark_job_as_cancelled` is in `pgqueuer/adapters/persistence/queries.py`.
Stale recovery is `next_stale` in `pgqueuer/adapters/persistence/dequeue.py`.
