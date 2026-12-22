WITH locked AS (
    SELECT id FROM pgqueuer
    WHERE id = ANY($1::bigint[]) AND status = 'failed'
    ORDER BY id
    FOR UPDATE
), requeued AS (
    UPDATE pgqueuer
    SET status = 'queued', execute_after = NOW(), updated = NOW(),
        attempts = 0, queue_manager_id = NULL, cancel_requested = NULL
    WHERE id IN (SELECT id FROM locked)
    RETURNING id, entrypoint, priority
)
INSERT INTO pgqueuer_log (job_id, status, entrypoint, priority)
SELECT id, 'queued', entrypoint, priority FROM requeued
RETURNING job_id
