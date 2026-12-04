-- migration:     0585_validate_datasource_tool_name.sql
-- description:   Validate the datasources_tool_name_check constraint 0584
--                added NOT VALID.
-- depends-on:    0584_datasource_tool_name.sql
-- expected:      < 1s. Scans datasources; every row holds NULL in the new
--                column.
-- locks:         SHARE UPDATE EXCLUSIVE on datasources; no writes are blocked.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.datasources VALIDATE CONSTRAINT datasources_tool_name_check;

COMMIT;
