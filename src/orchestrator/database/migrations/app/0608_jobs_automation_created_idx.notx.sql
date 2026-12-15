-- migration:     0608_jobs_automation_created_idx.notx.sql
-- description:   An automation's jobs, newest first: its run list, and the
--                officer loop's reads of an officer's jobs. Partial, so jobs
--                that no automation fired add nothing to it. It only makes
--                those reads faster, so it is registered as not required in
--                orchestrator.database.migration_recovery.NOTX_RECOVERIES.
-- depends-on:    0607_jobs_unfinished_officer_worker_uniq.notx.sql
-- expected:      short; no row has an automation_id yet
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_jobs_automation_created
    ON public.jobs (automation_id, created_at DESC)
    WHERE automation_id IS NOT NULL;
