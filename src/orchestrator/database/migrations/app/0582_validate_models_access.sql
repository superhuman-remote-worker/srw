-- migration:     0582_validate_models_access.sql
-- description:   Validate the models_access_check constraint 0581 added NOT
--                VALID.
-- depends-on:    0581_restricted_models.sql
-- expected:      < 1s. Scans the admin-curated models table (tens of rows);
--                every row holds the column default 'everyone'.
-- locks:         SHARE UPDATE EXCLUSIVE on models; no writes are blocked.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.models VALIDATE CONSTRAINT models_access_check;

COMMIT;
