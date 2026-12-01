-- migration:     0580_drop_user_and_project_provider_keys.sql
-- description:   Users and projects no longer hold provider API keys
--                (knowledge-base/knowledge/features/restricted_models.md WP0,
--                owner 2026-11-29). SRW is organisation-based: admins add the
--                models (Admin → Models) and the provider keys (Admin →
--                Providers), and every catalog row runs on the deployment's
--                key for its provider or on its endpoint's own key. The
--                Settings → Provider keys page and the
--                /api/settings/api-keys* and /api/projects/{id}/api-keys*
--                routes are removed in the same change, and dispatch reads
--                system_api_keys only. Drop the two key tables, and delete
--                the user-owned llm_endpoints rows left from the retired
--                Settings → LLM Endpoints page: the catalog joins only
--                system endpoints (user_id IS NULL), so nothing reads them.
--                The llm_endpoints.user_id column and its indexes stay for a
--                later cleanup.
-- depends-on:    0579_user_retirements.sql
-- expected:      < 1s. k3d: 0 / 0 / 0 rows; dev: one user_api_keys row,
--                no project_api_keys rows.
-- locks:         ACCESS EXCLUSIVE on user_api_keys and project_api_keys
--                (dropped); row locks on the deleted llm_endpoints rows.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- No client reads either table any more: the routes, the store methods and
-- the dispatch read are removed in the same change, and an older image
-- refuses to boot on this ledger anyway (forward-only migrations).
-- squawk-ignore ban-drop-table
DROP TABLE IF EXISTS public.user_api_keys;
-- squawk-ignore ban-drop-table
DROP TABLE IF EXISTS public.project_api_keys;

DELETE FROM public.llm_endpoints WHERE user_id IS NOT NULL;

COMMIT;
