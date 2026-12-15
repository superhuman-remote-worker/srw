-- migration:     0600_jobs_automation_link.sql
-- description:   Two facts about a job that only the server writes:
--                `automation_id`, the automation that fired it, and
--                `officer_role` (`wake` or `worker`) when that automation is
--                one half of an officer. Both are written in the INSERT by
--                services.automations.create_job_from_automation and nowhere
--                else. `jobs.context.automation_id` stays for older rows and
--                for display, but a job's context can be set through the
--                create_job tool, so nothing that matters reads it: the
--                officer loop, the rule that keeps wake checks from running
--                beside a worker, and the officer's memory grant read these
--                columns. They also make an automation's run list exact.
--                Design: knowledge-base/knowledge/features/
--                officer_wake_gate_and_worker.md §2.4, §2.6, §2.7.
-- depends-on:    0599_automations_manual_trigger_and_officers.sql
-- expected:      < 5s. Two nullable columns without a default: catalog-only
--                since PG 11.
-- locks:         Brief ACCESS EXCLUSIVE on jobs for the ADD COLUMN.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '2s';
SET LOCAL statement_timeout                   = '10min';
SET LOCAL idle_in_transaction_session_timeout = '5min';

-- No foreign key: deleting an automation keeps its jobs and their link, as
-- the context key always did. App-validated role, deliberately no CHECK on
-- this hot table, following 0118 and 0172.
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS automation_id uuid;
ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS officer_role text;

COMMENT ON COLUMN jobs.automation_id IS
    'The automation that fired this job; NULL for every other job. Written '
    'only by the server when an automation fires.';
COMMENT ON COLUMN jobs.officer_role IS
    'Set when the firing automation is one half of an officer: ''wake'' or '
    '''worker''. Written only by the server; app-validated.';

COMMIT;
