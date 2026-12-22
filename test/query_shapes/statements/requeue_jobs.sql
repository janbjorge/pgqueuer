WITH locked AS (
    SELECT id, priority, entrypoint, status, dedupe_key
    FROM pgqueuer
    WHERE id = ANY($1::bigint[]) AND status = 'failed'
    ORDER BY id
    FOR UPDATE
), requeued AS (
    INSERT INTO pgqueuer (id, priority, entrypoint, status)
    SELECT id, priority, entrypoint, status FROM locked
    -- Same key order as enqueue: the two cannot deadlock on shared dedupe keys.
    ORDER BY dedupe_key, id
    ON CONFLICT (id) DO UPDATE
    SET status = 'queued', execute_after = NOW(), updated = NOW(),
        attempts = 0, queue_manager_id = NULL, cancel_requested = NULL
    RETURNING id, entrypoint, priority
)
INSERT INTO pgqueuer_log (job_id, status, entrypoint, priority)
SELECT id, 'queued', entrypoint, priority FROM requeued
RETURNING job_id
