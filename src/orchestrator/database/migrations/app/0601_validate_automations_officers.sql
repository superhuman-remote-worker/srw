-- migration:     0601_validate_automations_officers.sql
-- description:   Validate the constraints 0599 added NOT VALID.
-- depends-on:    0600_jobs_automation_link.sql
-- expected:      < 1s; every existing row is cron, event or live without an
--                officer.
-- locks:         SHARE UPDATE EXCLUSIVE on automations. No writes are blocked.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE automations VALIDATE CONSTRAINT automations_trigger_type_check;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_role_check;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_pair_check;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_has_project;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_name_check;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_wake_is_cron;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_worker_trigger;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_settings_object;
ALTER TABLE automations VALIDATE CONSTRAINT automations_officer_state_object;

COMMIT;
