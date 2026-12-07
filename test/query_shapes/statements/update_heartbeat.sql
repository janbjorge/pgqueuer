UPDATE pgqueuer
SET heartbeat = NOW()
WHERE id = ANY($1::bigint[])
  AND status = 'picked'
  AND ($2::uuid IS NULL OR queue_manager_id = $2::uuid)
