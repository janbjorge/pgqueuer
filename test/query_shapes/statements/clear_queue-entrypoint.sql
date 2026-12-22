WITH locked AS (
    SELECT id FROM pgqueuer
    WHERE entrypoint = ANY($1)
    ORDER BY id
    FOR UPDATE
), deleted AS (
    DELETE FROM pgqueuer
    WHERE id IN (SELECT id FROM locked)
    RETURNING id, entrypoint, priority
)
INSERT INTO pgqueuer_log (job_id, status, entrypoint, priority)
SELECT id, 'deleted'::pgqueuer_status AS status, entrypoint, priority
FROM deleted
