-- migration:     0645_validate_scheduled_jobs_automation.sql
-- description:   Validate the foreign key 0643 added NOT VALID.
-- depends-on:    0643_scheduled_jobs_officer_line.sql
-- expected:      < 1s, small table.
-- locks:         SHARE UPDATE EXCLUSIVE on scheduled_jobs, ROW SHARE on
--                automations. No writes are blocked.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE scheduled_jobs VALIDATE CONSTRAINT scheduled_jobs_automation_id_fkey;

COMMIT;
