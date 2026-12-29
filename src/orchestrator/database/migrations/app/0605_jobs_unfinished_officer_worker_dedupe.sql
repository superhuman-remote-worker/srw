-- migration:     0605_jobs_unfinished_officer_worker_dedupe.sql
-- description:   Before the index that allows one unfinished worker job per
--                officer is built: if a worker automation has two unfinished
--                jobs, the oldest stays the officer's worker job and every
--                later one loses its `officer_role`. Such a job runs on to
--                its end as an ordinary job of that automation; it is not
--                cancelled. It stays recognisable: a job whose automation is
--                an officer's worker and that has no role. Only that one
--                column is written; `context` and `status` are left alone on
--                purpose, so none of the workspace triggers on them runs
--                from a migration. No job has an officer role when this
--                first runs. The file is the reviewed replay step of 0607:
--                the runner runs it again right before each retry of that
--                build, so it must stay safe to repeat. The status list is
--                0607's.
-- depends-on:    0604_automations_officer_role_uniq.notx.sql
-- expected:      < 5s. `officer_role = 'worker'` has no index yet, so this is
--                one scan of jobs; no row to change.
-- locks:         RowExclusiveLock on jobs; only a later duplicate job is
--                locked by the UPDATE. Job reads and writes remain available.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout      = '2s';
SET LOCAL statement_timeout = '10min';

WITH ranked AS MATERIALIZED (
    SELECT
        id,
        row_number() OVER worker AS duplicate_rank
    FROM jobs
    WHERE officer_role = 'worker'
      AND status IN ('created', 'processing', 'paused', 'reviewing',
                     'waiting', 'waiting_for_reply')
    WINDOW worker AS (
        PARTITION BY automation_id
        ORDER BY created_at ASC NULLS LAST, id ASC
    )
), losers AS (
    SELECT id
    FROM ranked
    WHERE duplicate_rank > 1
)
UPDATE jobs AS job
SET officer_role = NULL,
    updated_at = CURRENT_TIMESTAMP
FROM losers
WHERE job.id = losers.id;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM jobs
        WHERE officer_role = 'worker'
          AND status IN ('created', 'processing', 'paused', 'reviewing',
                         'waiting', 'waiting_for_reply')
        GROUP BY automation_id
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION
            '0605 failed: two unfinished worker jobs of one officer remain';
    END IF;
END
$$;

COMMIT;
