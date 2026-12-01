-- migration:     0581_restricted_models.sql
-- description:   Restricted models (knowledge-base/knowledge/features/
--                restricted_models.md, owner decisions 1–7, 2026-11-29). A
--                catalog row says who may use it:
--                * models.access: 'everyone' (the default, so this migration
--                  changes nothing) or 'restricted'. A restricted row is open
--                  only to the users and projects listed for it in
--                  model_access; admins always may. An explicit flag, not
--                  "has list rows": removing the last entry closes the model
--                  to everyone but admins (decision 1). The CHECK is added
--                  NOT VALID and validated by 0582 (squawk's split rule).
--                * model_access: one row per (model, user) or (model,
--                  project). Every FK cascades, so deleting a user, project
--                  or model removes its entries in the same transaction;
--                  granted_by is SET NULL so the granting admin can be
--                  deleted. No history: granted_by and created_at say who
--                  added an entry and when (as gate G1 decided for grants).
--                The access setting never widens model_selection: a
--                non-admin needs both (the rule in the design note).
-- depends-on:    0580_drop_user_and_project_provider_keys.sql
-- expected:      < 1s. A constant-default column on the small admin-curated
--                models table (no rewrite) and one new, empty table.
-- locks:         ACCESS EXCLUSIVE on models for the ADD COLUMN and the NOT
--                VALID CHECK (tens of rows, admin writes only); SHARE ROW
--                EXCLUSIVE on models, users and projects for the new FKs.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.models
    ADD COLUMN IF NOT EXISTS access TEXT NOT NULL DEFAULT 'everyone';

ALTER TABLE public.models
    ADD CONSTRAINT models_access_check
    CHECK (access IN ('everyone', 'restricted')) NOT VALID;

CREATE TABLE IF NOT EXISTS public.model_access (
    id            UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    model_row_id  UUID NOT NULL REFERENCES public.models(id) ON DELETE CASCADE,
    user_id       UUID REFERENCES public.users(id) ON DELETE CASCADE,
    project_id    UUID REFERENCES public.projects(id) ON DELETE CASCADE,
    granted_by    UUID REFERENCES public.users(id) ON DELETE SET NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT model_access_one_principal
        CHECK (num_nonnulls(user_id, project_id) = 1)
);

-- Led by the principal, so the user and project cascades and the per-user
-- deny query use an index; the plain model_row_id index serves the per-model
-- list and the model cascade. All on a table this file creates (empty).
CREATE UNIQUE INDEX IF NOT EXISTS uq_model_access_user
    ON public.model_access (user_id, model_row_id) WHERE user_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_model_access_project
    ON public.model_access (project_id, model_row_id) WHERE project_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_model_access_model
    ON public.model_access (model_row_id);

COMMIT;
