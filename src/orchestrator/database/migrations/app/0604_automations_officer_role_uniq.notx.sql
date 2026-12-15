-- migration:     0604_automations_officer_role_uniq.notx.sql
-- description:   An officer is exactly one pair: at most one wake row and one
--                worker row per officer name in a project. Registered in
--                orchestrator.database.migration_recovery.NOTX_RECOVERIES
--                with 0603 (clean-up) and 0602 (replay).
-- depends-on:    0603_drop_automations_officer_role_uniq.notx.sql
-- expected:      short; a small admin table and no row has an officer yet
-- locks:         ShareUpdateExclusiveLock; writes remain available
-- transactional: NO

CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_automations_officer_role
    ON public.automations (project_id, officer, officer_role)
    WHERE officer IS NOT NULL;
