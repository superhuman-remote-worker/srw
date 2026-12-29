-- migration:     0614_validate_cortecs_provider.sql
-- description:   Validate the system_api_keys provider constraint 0613 added
--                NOT VALID.
-- depends-on:    0613_add_cortecs_provider.sql
-- expected:      < 1s; every existing row names a provider of the old set.
-- locks:         SHARE UPDATE EXCLUSIVE on system_api_keys. No writes are
--                blocked.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE system_api_keys VALIDATE CONSTRAINT valid_system_api_key_provider;

COMMIT;
