WITH expected AS (
    SELECT
        UNNEST($1::bigint[]) AS id,
        UNNEST($2::timestamptz[]) AS expected_updated
), locked AS (
    SELECT schedule.id
    FROM pgqueuer_schedules AS schedule
    JOIN expected ON expected.id = schedule.id
    WHERE expected.expected_updated IS NULL
       OR schedule.updated = expected.expected_updated
    ORDER BY schedule.id
    FOR UPDATE OF schedule
)
UPDATE pgqueuer_schedules
SET status = 'queued', last_run = NOW(), updated = NOW()
WHERE id IN (SELECT id FROM locked);
