-- migration:     0597_jobs_live_top_level_idx.notx.sql
-- description:   A partial covering index over the live top-level jobs, for
--                the legion read (GET /api/me/legion). Its counts read the
--                index only, and each project's units are an ordered scan
--                that stops after the units drawn, by state rank, then
--                newest. The rank expression, the status list and the
--                INCLUDE columns must stay textually in step with
--                orchestrator.database.repositories.legion: a change to
--                either needs a new index migration.
-- depends-on:    0596_models_color.sql
-- expected:      short; live rows only (about 1 MB at 6k live rows, 14 MB
--                at 106k)
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_jobs_live_top_level
    ON public.jobs (project_id,
                    (CASE WHEN status IN ('pending_review', 'waiting_for_reply') THEN 0
                          WHEN status IN ('processing', 'reviewing', 'waiting') THEN 1
                          WHEN status = 'created' THEN 2 ELSE 3 END),
                    created_at DESC, id DESC)
    INCLUDE (status, user_id, origin)
    WHERE parent_job_id IS NULL
      AND status IN ('created', 'processing', 'paused', 'pending_review',
                     'reviewing', 'waiting', 'waiting_for_reply');
