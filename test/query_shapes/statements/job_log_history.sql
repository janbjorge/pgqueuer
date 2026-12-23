SELECT * FROM (
    SELECT * FROM pgqueuer_log
    WHERE job_id = $1::bigint
    ORDER BY created DESC, id DESC
    LIMIT $2
) AS newest
ORDER BY created ASC, id ASC
