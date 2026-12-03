-- migration:     0590_validate_network_gate_startup_attention.sql
-- description:   Validate managed_workspace_startup_stage_shape_check_v3,
--                which 0589 added NOT VALID.
-- depends-on:    0589_network_gate_startup_attention.sql
-- expected:      Scans managed_repository_workspace_creation_reservations
--                (one row per workspace creation); every row satisfied v2,
--                which v3 only widens, and holds NULL in the new column.
-- locks:         SHARE UPDATE EXCLUSIVE on
--                managed_repository_workspace_creation_reservations when it
--                runs on its own; in the usual upgrade the runner applies
--                0589 and 0590 in one transaction and already holds ACCESS
--                EXCLUSIVE on it, as with 0550 and 0551.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '15min';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.managed_repository_workspace_creation_reservations
    VALIDATE CONSTRAINT managed_workspace_startup_stage_shape_check_v3;

COMMIT;
