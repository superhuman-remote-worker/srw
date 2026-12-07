-- migration:     0596_models_color.sql
-- description:   A catalog model gets a colour of its own (the legion view,
--                owner decision D3). models.color is either the admin's own
--                colour as lower-case #rrggbb, drawn as it is in both themes,
--                or one of the eight default keys (copper, lapis, grey, ink,
--                teal, violet, mauve, olive) that each client renders per
--                theme. NULL means the default for the model's maker
--                (shared/model_makers.py). The admin API is the only writer
--                and validates the value, so there is no CHECK (one would
--                need the NOT VALID / VALIDATE split). Helm never declares
--                it, so the seed's reconcile leaves it alone, and a PATCH
--                that changes only the colour does not stamp source = 'ui'.
-- depends-on:    0595_stateless_suspended_workspace_terminal_projection.sql
-- expected:      < 1s (a nullable column without a default; no rewrite).
-- locks:         brief ACCESS EXCLUSIVE on models for the catalog-only
--                ADD COLUMN.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '2s';
SET LOCAL statement_timeout                   = '30s';
SET LOCAL idle_in_transaction_session_timeout = '5min';

ALTER TABLE public.models ADD COLUMN IF NOT EXISTS color TEXT;

COMMENT ON COLUMN public.models.color IS
    'The model''s colour in the legion view and the Admin catalog: the '
    'admin''s own colour as lower-case #rrggbb (used as it is in both '
    'themes), or a default key (copper, lapis, grey, ink, teal, violet, '
    'mauve, olive) that each client renders per theme. NULL means the '
    'default for the model''s maker (shared/model_makers.py). Written only '
    'by the admin API, which validates it; Helm never sets it.';

COMMIT;
