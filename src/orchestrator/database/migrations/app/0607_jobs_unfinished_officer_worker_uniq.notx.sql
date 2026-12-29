-- migration:     0607_jobs_unfinished_officer_worker_uniq.notx.sql
-- description:   At most one unfinished worker job per officer. The officer
--                loop starts a worker and marks the wake job as read in one
--                transaction; this index is the second fence, for a start
--                from another path (Run now, the worker's own schedule) that
--                races it. The status list is the set of statuses in which a
--                job can still run; `pending_review` is left out on purpose:
--                a person will look at that job, and the officer does not
--                wait for it. It must stay textually in step with
--                orchestrator.services.officer_loop.UNFINISHED_STATUSES and
--                with 0605: a change to either needs a new index migration.
--                Registered in
--                orchestrator.database.migration_recovery.NOTX_RECOVERIES
--                with 0606 (clean-up) and 0605 (replay).
-- depends-on:    0606_drop_jobs_unfinished_officer_worker_uniq.notx.sql
-- expected:      short; no row has an officer role yet
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO

CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_jobs_unfinished_officer_worker
    ON public.jobs (automation_id)
    WHERE officer_role = 'worker'
      AND status IN ('created', 'processing', 'paused', 'reviewing',
                     'waiting', 'waiting_for_reply');
