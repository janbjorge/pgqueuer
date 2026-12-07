WITH expected AS (
    SELECT
        UNNEST($1::bigint[]) AS id,
        UNNEST($2::timestamptz[]) AS expected_updated
)
UPDATE pgqueuer_schedules AS schedule
SET status = 'queued', last_run = NOW(), updated = NOW()
FROM expected
WHERE schedule.id = expected.id
  AND (expected.expected_updated IS NULL OR schedule.updated = expected.expected_updated);
