"""The dequeue statement: one text for workers without entrypoint limits, one for workers with."""

from __future__ import annotations

import textwrap

from pgqueuer.domain.settings import QualifiedNames


def due(alias: str = "") -> str:
    """The one predicate for a job whose ``execute_after`` has been reached."""
    column = f"{alias}.execute_after" if alias else "execute_after"
    return f"{column} <= NOW()"


def block(sql: str) -> str:
    """Dedent a SQL block and drop the lines an inapplicable clause left empty."""
    # dedent ignores whitespace-only lines when measuring the common prefix, so
    # the line an elided clause leaves behind cannot drag the whole block left.
    lines = textwrap.dedent(sql).splitlines()
    return "\n".join(line for line in lines if line.strip())


def statement(*ctes: str) -> str:
    """Chain the CTEs a call needs into one statement; an empty one is left out."""
    return (
        "WITH\n"
        + ",\n\n".join(block(cte) for cte in ctes if cte)
        + "\nSELECT * FROM claimed ORDER BY priority DESC, execute_after ASC, id ASC;"
    )


def worker_load(queue: str, batch: int, budget: str) -> str:
    # headroom, not the total, is what stops a batch overshooting: the total
    # only says whether a dequeue may start, never how much it may take.
    return f"""
        -- This worker's picked jobs, and how many more this batch may claim.
        worker_load AS (
            SELECT
                COUNT(*) AS total,
                GREATEST(LEAST({batch}, {budget} - COUNT(*)), 0) AS headroom
            FROM {queue}
            WHERE queue_manager_id = $2
              AND entrypoint = ANY($1)
        )
    """


def next_stale(queue: str, batch: int, budget: str) -> str:
    # No entrypoint gate: a stale re-pick moves a row already counted in picked, and
    # gating it would deadlock recovery once leaked rows fill every seat.
    under_budget = f"AND (SELECT total FROM worker_load) < {budget}" if budget else ""
    return f"""
        -- Stale picked jobs whose heartbeat timed out.
        next_stale AS (
            SELECT stale.id, stale.priority, stale.execute_after, stale.entrypoint
            FROM {queue} stale
            WHERE stale.status = 'picked'
              AND stale.entrypoint = ANY($1)
              AND stale.heartbeat < NOW() - $3::interval
              AND {due("stale")}
              {under_budget}
            ORDER BY stale.priority DESC, stale.execute_after ASC, stale.id ASC
            FOR UPDATE SKIP LOCKED
            LIMIT {batch}
        )
    """


def log_pick(log: str) -> str:
    return f"""
        -- Record the pick in the log table.
        log_pick AS (
            INSERT INTO {log} (job_id, status, entrypoint, priority)
            SELECT id, status, entrypoint, priority FROM claimed
        )
    """


def dequeue_sql(names: QualifiedNames, batch: int, *, budget: bool) -> str:
    """Dequeue text for a worker whose entrypoints carry no concurrency limit.

    $1 entrypoints, $2 worker, $3 heartbeat timeout, $4 worker budget (with *budget*).
    The batch is a literal: the generic plan PostgreSQL caches cannot see a bound LIMIT
    and costs the whole backlog for it.
    """
    queue = names.queue_table
    cap = "$4" if budget else ""
    under_budget = f"WHERE (SELECT total FROM worker_load) < {cap}" if budget else ""
    take = "(SELECT headroom FROM worker_load)" if budget else str(batch)
    return statement(
        """
        -- No entrypoint carries a concurrency limit; all are available.
        available AS (
            SELECT UNNEST($1::text[]) AS entrypoint
        )
        """,
        worker_load(queue, batch, cap) if budget else "",
        f"""
        -- New queued jobs; LATERAL hits the (entrypoint, priority, execute_after, id) index.
        next_queued AS (
            SELECT job.id, job.priority, job.execute_after
            FROM available
            CROSS JOIN LATERAL (
                SELECT candidate.id, candidate.priority, candidate.execute_after
                FROM {queue} candidate
                WHERE candidate.entrypoint = available.entrypoint
                  AND candidate.status = 'queued'
                  AND {due("candidate")}
                ORDER BY candidate.priority DESC, candidate.execute_after ASC, candidate.id ASC
                LIMIT {batch}
                FOR UPDATE SKIP LOCKED
            ) job
            {under_budget}
            ORDER BY job.priority DESC, job.execute_after ASC, job.id ASC
            LIMIT {batch}
        )
        """,
        next_stale(queue, batch, cap),
        f"""
        -- Merge both sets into one priority order so stale competes with fresh.
        eligible AS (
            SELECT id FROM (
                SELECT id, priority, execute_after FROM next_queued
                UNION ALL
                SELECT id, priority, execute_after FROM next_stale
            ) combined
            ORDER BY priority DESC, execute_after ASC, id ASC
            LIMIT {take}
        )
        """,
        # A row keeps its slot through retry, hold and requeue. Clear it here, or two
        # picked rows can share a slot and break the unique picked-slot index.
        f"""
        -- Claim every eligible job in one atomic UPDATE.
        claimed AS (
            UPDATE {queue}
            SET status = 'picked',
                updated   = NOW(),
                heartbeat = NOW(),
                takeovers = takeovers + CASE
                    WHEN status = 'picked' AND queue_manager_id IS DISTINCT FROM $2 THEN 1
                    ELSE 0
                END,
                queue_manager_id = $2,
                slot = NULL
            WHERE id IN (SELECT id FROM eligible)
            RETURNING *
        )
        """,
        log_pick(names.queue_table_log),
    )


def dequeue_limited_sql(names: QualifiedNames, batch: int, *, budget: bool) -> str:
    """Dequeue text for a worker with at least one limited entrypoint.

    $1 entrypoints, $2 worker, $3 heartbeat timeout, $4 limits parallel to $1
    (0 = unlimited), $5 worker budget (with *budget*).

    A limited entrypoint has numbered seats; a picked job holds one in ``slot``.
    The partial unique index on (entrypoint, slot) sees uncommitted rows, so the
    loser of a seat race fails with 23505 instead of overshooting.
    """
    queue = names.queue_table
    cap = "$5" if budget else ""
    under_budget = f"WHERE (SELECT total FROM worker_load) < {cap}" if budget else ""
    take = "(SELECT headroom FROM worker_load)" if budget else str(batch)
    return statement(
        # The limit comes from the dequeuing worker's own registration, so the fleet must
        # agree on it. Different limits for one entrypoint are unsupported; the highest wins.
        """
        -- Unpack per-entrypoint parameters; concurrency_limit 0 means unlimited.
        params AS (
            SELECT
                UNNEST($1::text[]) AS entrypoint,
                UNNEST($4::bigint[]) AS concurrency_limit
        )
        """,
        f"""
        -- Per-entrypoint count of picked jobs (global, all workers).
        picked AS (
            SELECT entrypoint, COUNT(*) AS total
            FROM {queue}
            WHERE queue_manager_id IS NOT NULL
              AND entrypoint = ANY($1)
            GROUP BY entrypoint
        )
        """,
        # Gating here, not per row, keeps a saturated entrypoint from scanning its backlog.
        # remaining (NULL = unlimited) caps one dequeue, so it cannot pass the limit.
        """
        -- Entrypoints with free capacity; remaining caps a single dequeue.
        available AS (
            SELECT
                params.entrypoint,
                CASE
                    WHEN params.concurrency_limit <= 0 THEN NULL
                    ELSE params.concurrency_limit - COALESCE(picked.total, 0)
                END AS remaining
            FROM params
            LEFT JOIN picked ON picked.entrypoint = params.entrypoint
            WHERE params.concurrency_limit <= 0
               OR COALESCE(picked.total, 0) < params.concurrency_limit
        )
        """,
        worker_load(queue, batch, cap) if budget else "",
        f"""
        -- Claims for entrypoints without a limit; lock straight down the backlog.
        unlimited_claims AS (
            SELECT job.id, job.priority, job.execute_after, available.entrypoint
            FROM available
            CROSS JOIN LATERAL (
                SELECT candidate.id, candidate.priority, candidate.execute_after
                FROM {queue} candidate
                WHERE candidate.entrypoint = available.entrypoint
                  AND candidate.status = 'queued'
                  AND {due("candidate")}
                ORDER BY candidate.priority DESC, candidate.execute_after ASC, candidate.id ASC
                LIMIT {batch}
                FOR UPDATE SKIP LOCKED
            ) job
            WHERE available.remaining IS NULL
        )
        """,
        # Windowing before the lock keeps SKIP LOCKED from sliding past the cap. The
        # planner cannot evaluate the LEAST cap; the constant LIMIT bounds its estimate.
        f"""
        -- Claims for limited entrypoints; the window is fixed before the lock.
        limited_claims AS (
            SELECT job.id, job.priority, job.execute_after, available.entrypoint
            FROM available
            CROSS JOIN LATERAL (
                SELECT locked.id, locked.priority, locked.execute_after
                FROM (
                    SELECT batched.id
                    FROM (
                        SELECT candidate.id, candidate.priority, candidate.execute_after
                        FROM {queue} candidate
                        WHERE candidate.entrypoint = available.entrypoint
                          AND candidate.status = 'queued'
                          AND {due("candidate")}
                        ORDER BY candidate.priority DESC, candidate.execute_after ASC,
                            candidate.id ASC
                        LIMIT {batch}
                    ) batched
                    ORDER BY batched.priority DESC, batched.execute_after ASC, batched.id ASC
                    LIMIT LEAST({batch}, available.remaining)
                ) capped
                CROSS JOIN LATERAL (
                    SELECT target.id, target.priority, target.execute_after
                    FROM {queue} target
                    WHERE target.id = capped.id
                      AND target.status = 'queued'
                      AND {due("target")}
                    FOR UPDATE OF target SKIP LOCKED
                ) locked
                ORDER BY locked.priority DESC, locked.execute_after ASC, locked.id ASC
                LIMIT LEAST({batch}, available.remaining)
            ) job
            WHERE available.remaining IS NOT NULL
        )
        """,
        f"""
        -- Both claim sets merged into one priority order.
        next_queued AS (
            SELECT job.id, job.priority, job.execute_after, job.entrypoint
            FROM (
                SELECT id, priority, execute_after, entrypoint FROM unlimited_claims
                UNION ALL
                SELECT id, priority, execute_after, entrypoint FROM limited_claims
            ) job
            {under_budget}
            ORDER BY job.priority DESC, job.execute_after ASC, job.id ASC
            LIMIT {batch}
        )
        """,
        next_stale(queue, batch, cap),
        # A stale re-pick keeps the slot it already holds; only fresh claims need one.
        f"""
        -- Merge both sets into one priority order so stale competes with fresh.
        eligible AS (
            SELECT id, priority, execute_after, entrypoint, fresh FROM (
                SELECT id, priority, execute_after, entrypoint, TRUE AS fresh FROM next_queued
                UNION ALL
                SELECT id, priority, execute_after, entrypoint, FALSE AS fresh FROM next_stale
            ) combined
            ORDER BY priority DESC, execute_after ASC, id ASC
            LIMIT {take}
        )
        """,
        # held + batch seats always contain enough free ones for one dequeue: at most held
        # of them are taken.
        f"""
        -- Free capacity slots, ranked; only as many seats as one dequeue uses.
        free_slots AS (
            SELECT
                available.entrypoint,
                slots.slot,
                ROW_NUMBER() OVER (
                    PARTITION BY available.entrypoint ORDER BY slots.slot
                ) AS slot_rank
            FROM available
            JOIN params ON params.entrypoint = available.entrypoint
            CROSS JOIN LATERAL GENERATE_SERIES(
                0,
                params.concurrency_limit - available.remaining
                    + LEAST({batch}, available.remaining) - 1
            ) AS slots(slot)
            WHERE available.remaining IS NOT NULL
              AND NOT EXISTS (
                  SELECT FROM {queue} holder
                  WHERE holder.entrypoint = available.entrypoint
                    AND holder.status = 'picked'
                    AND holder.slot = slots.slot
              )
        )
        """,
        """
        -- Pair each fresh claim with a free slot by rank; unpaired ones drop.
        slot_assignments AS (
            SELECT ranked.id, free_slots.slot
            FROM (
                SELECT
                    id,
                    entrypoint,
                    ROW_NUMBER() OVER (
                        PARTITION BY entrypoint ORDER BY priority DESC, execute_after ASC, id ASC
                    ) AS slot_rank
                FROM eligible
                WHERE fresh
            ) ranked
            JOIN free_slots
                ON free_slots.entrypoint = ranked.entrypoint
                AND free_slots.slot_rank = ranked.slot_rank
        )
        """,
        f"""
        -- Claim every eligible job in one atomic UPDATE.
        claimed AS (
            UPDATE {queue} job
            SET status = 'picked',
                updated   = NOW(),
                heartbeat = NOW(),
                takeovers = job.takeovers + CASE
                    WHEN job.status = 'picked' AND job.queue_manager_id IS DISTINCT FROM $2 THEN 1
                    ELSE 0
                END,
                queue_manager_id = $2,
                slot = CASE WHEN eligible.fresh THEN slot_assignments.slot ELSE job.slot END
            FROM eligible
            LEFT JOIN slot_assignments ON slot_assignments.id = eligible.id
            LEFT JOIN params ON params.entrypoint = eligible.entrypoint
            WHERE job.id = eligible.id
              AND (NOT eligible.fresh
                   OR params.concurrency_limit <= 0
                   OR slot_assignments.slot IS NOT NULL)
            RETURNING job.*
        )
        """,
        log_pick(names.queue_table_log),
    )
