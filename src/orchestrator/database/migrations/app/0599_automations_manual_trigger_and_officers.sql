-- migration:     0599_automations_manual_trigger_and_officers.sql
-- description:   Two additions to automations. (1) Trigger type `manual`: an
--                automation without a schedule, fired only by Run now or by
--                the officer loop. (2) An officer of a project is a pair of
--                automations: `officer` holds the officer's name in its
--                project, `officer_role` says which half a row is (`wake`,
--                the scheduled check, or `worker`). `officer_settings` holds
--                the officer's own settings (its notices), `officer_state`
--                what the loop keeps (the last wake job it read, a trigger
--                that waits). Every ordinary automation keeps NULL, NULL and
--                two empty objects.
--                Design: knowledge-base/knowledge/features/
--                officer_wake_gate_and_worker.md §2.2, §2.4, §2.6.
-- depends-on:    0598_thread_events_turn_lifecycle_idx.notx.sql
-- expected:      < 1s. Small admin table; the jsonb defaults are constants
--                (no rewrite); every constraint lands NOT VALID and 0601
--                validates.
-- locks:         ACCESS EXCLUSIVE on automations for the swap and the new
--                columns.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- One transaction: no row can be written between the DROP and the ADD. The
-- new set is a strict superset of the old one.
ALTER TABLE automations
    DROP CONSTRAINT IF EXISTS automations_trigger_type_check;
ALTER TABLE automations
    ADD CONSTRAINT automations_trigger_type_check
    CHECK (trigger_type IN ('cron', 'event', 'live', 'manual')) NOT VALID;

ALTER TABLE automations
    ADD COLUMN IF NOT EXISTS officer text;
ALTER TABLE automations
    ADD COLUMN IF NOT EXISTS officer_role text;
ALTER TABLE automations
    ADD COLUMN IF NOT EXISTS officer_settings jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE automations
    ADD COLUMN IF NOT EXISTS officer_state jsonb NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE automations
    ADD CONSTRAINT automations_officer_role_check
    CHECK (officer_role IS NULL OR officer_role IN ('wake', 'worker')) NOT VALID;
-- Name and role are set together, or not at all.
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_pair_check
    CHECK ((officer IS NULL) = (officer_role IS NULL)) NOT VALID;
-- The name is unique in its project, so an officer needs one. It is also a
-- path segment (the officer's memory file), hence the plain label shape.
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_has_project
    CHECK (officer IS NULL OR project_id IS NOT NULL) NOT VALID;
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_name_check
    CHECK (officer IS NULL
           OR officer ~ '^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$') NOT VALID;
-- The wake check runs on a schedule. The worker has none of its own, or one
-- it also runs on (for example every morning).
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_wake_is_cron
    CHECK (officer_role IS DISTINCT FROM 'wake' OR trigger_type = 'cron') NOT VALID;
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_worker_trigger
    CHECK (officer_role IS DISTINCT FROM 'worker'
           OR trigger_type IN ('manual', 'cron')) NOT VALID;
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_settings_object
    CHECK (jsonb_typeof(officer_settings) = 'object') NOT VALID;
ALTER TABLE automations
    ADD CONSTRAINT automations_officer_state_object
    CHECK (jsonb_typeof(officer_state) = 'object') NOT VALID;

COMMENT ON COLUMN automations.officer IS
    'The name of the officer this automation is one half of, unique in its '
    'project; NULL for an ordinary automation.';
COMMENT ON COLUMN automations.officer_role IS
    'Which half: ''wake'' (the scheduled check) or ''worker''. NULL for an '
    'ordinary automation.';
COMMENT ON COLUMN automations.officer_settings IS
    'The officer''s own settings (its notices). Kept on the worker row.';
COMMENT ON COLUMN automations.officer_state IS
    'What the officer loop keeps: on the wake row the last wake job it read, '
    'on the worker row a trigger from outside that waits for the running job '
    'to end.';

COMMIT;
