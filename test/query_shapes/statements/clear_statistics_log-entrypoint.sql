WITH guard AS MATERIALIZED (
    SELECT pg_advisory_xact_lock(hashtext('pgqueuer_statistics')) IS NOT NULL AS proceed
)
DELETE FROM pgqueuer_statistics
WHERE (SELECT proceed FROM guard) AND entrypoint = ANY($1)
