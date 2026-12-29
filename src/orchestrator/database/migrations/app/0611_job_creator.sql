-- migration:     0611_job_creator.sql
-- description:   Record the job that launched independent project work.
-- depends-on:    0610_officer_memory_tasks.sql
-- expected:      < 1s, nullable column with no backfill.
-- locks:         ACCESS EXCLUSIVE on jobs briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- As for automation_id, keep the provenance even if the source is deleted.
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS creator_job_id uuid;
COMMENT ON COLUMN jobs.creator_job_id IS
    'Independent root work started by this job. Never a subjob or cancellation edge.';

COMMIT;
