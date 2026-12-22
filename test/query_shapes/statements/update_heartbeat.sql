WITH locked AS (
    SELECT id FROM pgqueuer
    WHERE id = ANY($1::bigint[])
      AND status = 'picked'
      AND ($2::uuid IS NULL OR queue_manager_id = $2::uuid)
    ORDER BY id
    FOR UPDATE
)
UPDATE pgqueuer
SET heartbeat = NOW()
WHERE id IN (SELECT id FROM locked)
