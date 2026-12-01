-- migration:     0585_jobs_idle_episode_holders_index.notx.sql
-- description:   A partial index over the jobs that hold an idle episode.
--                The lifecycle tick's episode-holder query reads it once a
--                minute (WorkspaceInstanceManager.reconcile_idle_waits); the
--                VM idle sweeper's due-jobs query has the same predicate.
--                Almost no row holds an episode, so the index stays tiny.
-- depends-on:    0584_job_suspended_workspace_terminal_projection.sql
-- expected:      short; partial index over episode-holding rows only
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO

CREATE INDEX CONCURRENTLY IF NOT EXISTS jobs_workspace_idle_episode_holders_idx ON public.jobs (id) WHERE workspace_idle_episode IS NOT NULL;
