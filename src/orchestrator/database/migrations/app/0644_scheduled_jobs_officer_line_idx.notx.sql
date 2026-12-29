-- migration:     0644_scheduled_jobs_officer_line_idx.notx.sql
-- description:   The officer's pass, its wake check and its page ask which runs
--                of one worker are due.
-- depends-on:    0643_scheduled_jobs_officer_line.sql
-- expected:      < 1s, small table.
-- locks:         SHARE UPDATE EXCLUSIVE on scheduled_jobs; no writes blocked.
-- transactional: no

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_scheduled_jobs_officer_line
    ON scheduled_jobs (automation_id, start_at)
    WHERE state = 'planned' AND automation_id IS NOT NULL;
