WITH locked AS (
    SELECT id FROM pgqueuer_schedules
    WHERE id = ANY($1)
    ORDER BY id
    FOR UPDATE
)
UPDATE pgqueuer_schedules
SET heartbeat = NOW()
WHERE id IN (SELECT id FROM locked);
