-- migration:     0650_everybody_may_create_connectors.sql
-- description:   The capability grant create_datasources ("may create
--                connectors") is new and its built-in default is no. This one
--                global row allows it, so nothing changes for anybody on an
--                upgrade or a new installation.
--                * To limit the right, an administrator removes this row
--                  (Settings -> Grants, scope Global, "Inherit") and allows
--                  single people or projects. The migration runs once, so a
--                  removed row stays removed.
--                * A default of yes without a row could not be limited to
--                  some people: grants only narrow, so a global "no" also
--                  beats every "yes" below it.
--                * A global row that is already there is kept as it is.
-- depends-on:    0030_capability_grants.sql
-- expected:      < 1s, one row.
-- locks:         Row lock on the new capability_grants row.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

INSERT INTO public.capability_grants (scope_kind, scope_id, key, value_json, granted_by)
VALUES ('global', NULL, 'create_datasources', 'true'::jsonb, NULL)
ON CONFLICT (scope_kind, scope_id, key) DO NOTHING;

COMMIT;
