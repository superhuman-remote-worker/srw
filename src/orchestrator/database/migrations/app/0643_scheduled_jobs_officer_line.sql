-- migration:     0643_scheduled_jobs_officer_line.sql
-- description:   One line for the runs of an officer. A row with an
--                automation is a run of that officer's worker, due at start_at:
--                one it planned itself, or one asked for from outside while it
--                was busy. The officer's pass starts them one after another
--                (services/officer_loop.py). The one waiting run that was kept
--                in automations.officer_state moves here.
-- depends-on:    0642_jobs_memory.sql
-- expected:      < 1s; a nullable column on a small table, and a row for each
--                officer that has a run waiting right now.
-- locks:         ACCESS EXCLUSIVE on scheduled_jobs and SHARE ROW EXCLUSIVE on
--                automations, both briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE scheduled_jobs ADD COLUMN IF NOT EXISTS automation_id uuid;
COMMENT ON COLUMN scheduled_jobs.automation_id IS
    'The officer''s worker automation this is a run of. NULL: an ordinary job.';
ALTER TABLE scheduled_jobs DROP CONSTRAINT IF EXISTS scheduled_jobs_automation_id_fkey;
ALTER TABLE scheduled_jobs ADD CONSTRAINT scheduled_jobs_automation_id_fkey
    FOREIGN KEY (automation_id) REFERENCES automations (id) ON DELETE CASCADE NOT VALID;

INSERT INTO scheduled_jobs
    (user_id, project_id, automation_id, request, start_at, next_try_at,
     timezone, origin, request_digest)
SELECT COALESCE(u.id, a.owner_id), a.project_id, a.id,
       jsonb_strip_nulls(jsonb_build_object(
           'description', a.officer_state #>> '{waiting,prompt}')),
       now(), now(), COALESCE(a.timezone, 'UTC'), 'user', ''
FROM automations a
LEFT JOIN users u ON u.id::text = a.officer_state #>> '{waiting,fired_by}'
WHERE a.officer_role = 'worker' AND a.officer_state ? 'waiting';

UPDATE automations SET officer_state = officer_state - 'waiting'
WHERE officer_state ? 'waiting';

COMMIT;
