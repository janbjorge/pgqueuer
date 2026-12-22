-- statement 1
WITH locked AS (
    SELECT id FROM pgqueuer
    WHERE id = ANY($1::bigint[])
    ORDER BY id
    FOR UPDATE
)
UPDATE pgqueuer
SET cancel_requested = NOW()
WHERE id IN (SELECT id FROM locked)

-- statement 2
WITH job_status AS (
    SELECT
        UNNEST($1::bigint[])                            AS id,
        UNNEST($2::pgqueuer_status[]) AS status,
        UNNEST($3::JSONB[])                             AS traceback,
        UNNEST($4::uuid[])                              AS queue_manager_id
), locked AS (
    SELECT q.id, js.status
    FROM pgqueuer q
    JOIN job_status js ON js.id = q.id
    WHERE q.queue_manager_id = js.queue_manager_id
        OR (
            js.queue_manager_id IS NULL
            AND (js.status = 'failed' OR q.status <> 'picked')
        )
    ORDER BY q.id
    FOR UPDATE OF q
), deleted AS (
    DELETE FROM pgqueuer q
    USING locked
    WHERE q.id = locked.id
        AND locked.status != 'failed'
    RETURNING q.id, q.entrypoint, q.priority
), held AS (
    UPDATE pgqueuer q
    SET status = 'failed', updated = NOW(), queue_manager_id = NULL
    FROM locked
    WHERE q.id = locked.id
        AND locked.status = 'failed'
    RETURNING q.id, q.entrypoint, q.priority
), all_resolved AS (
    SELECT id, entrypoint, priority FROM deleted
    UNION ALL
    SELECT id, entrypoint, priority FROM held
), merged AS (
    SELECT
        job_status.id           AS id,
        job_status.status       AS status,
        job_status.traceback    AS traceback,
        all_resolved.entrypoint AS entrypoint,
        all_resolved.priority   AS priority
    FROM job_status
    INNER JOIN all_resolved
        ON all_resolved.id = job_status.id
)
INSERT INTO pgqueuer_log (
    job_id,
    status,
    entrypoint,
    priority,
    traceback
)
SELECT id, status, entrypoint, priority, traceback FROM merged
