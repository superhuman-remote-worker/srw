-- migration:     0583_model_selection_helper_backfill.sql
-- description:   model_selection now covers helper models too, embedding and
--                rerank excepted (restricted_models.md, owner decisions 4 and
--                5). Before, a list named only the chat models it allowed and
--                every helper ran regardless. So that no list user loses a
--                helper on upgrade, widen every existing list once: append
--                each catalog row that has no `chat` capability and at least
--                one user-pickable helper capability (auxiliary, vision,
--                whisper, tts, search, fetch, image_generation, live_voice),
--                enabled or not, that the list does not already name.
--                * Rows: every capability_grants row with key
--                  'model_selection' whose value is a JSON array, at any
--                  scope, `[]` included (it allowed no chat model but every
--                  helper, and still does). A null value means "all" and is
--                  left alone; appending would narrow it.
--                * Chat models used as helpers can't carry over: the seed
--                  gives every chat row `auxiliary` (and `vision` when it is
--                  multimodal), so a list's auxiliary and vision slots move to
--                  the first chat model it allows, with a notice.
--                * Helper models added after this runs are on no list (owner
--                  D10): a list is an allow-list.
--                The ids appended per grant row are recorded in the
--                system_settings row 'models.selection_backfill', so a
--                superseding migration can undo exactly this.
-- depends-on:    0582_validate_models_access.sql
-- expected:      < 1s. capability_grants is small; dev has no
--                model_selection row (count prod before shipping).
--                Idempotent: a second run appends nothing, and the marker
--                row is kept.
-- locks:         Row locks on the updated capability_grants rows.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

WITH helpers AS (
    SELECT model_id
      FROM public.models
     WHERE NOT ('chat' = ANY (capabilities))
       AND capabilities && ARRAY[
           'auxiliary', 'vision', 'whisper', 'tts', 'search', 'fetch',
           'image_generation', 'live_voice'
       ]::TEXT[]
),
targets AS (
    SELECT g.id,
           (SELECT coalesce(jsonb_agg(h.model_id ORDER BY h.model_id), '[]'::jsonb)
              FROM helpers h
             WHERE NOT (g.value_json ? h.model_id)) AS missing
      FROM public.capability_grants g
     WHERE g.key = 'model_selection'
       AND jsonb_typeof(g.value_json) = 'array'
),
appended AS (
    UPDATE public.capability_grants g
       SET value_json = g.value_json || t.missing,
           updated_at = now()
      FROM targets t
     WHERE g.id = t.id
       AND jsonb_array_length(t.missing) > 0
    RETURNING g.id, t.missing
)
INSERT INTO public.system_settings (key, value, source, updated_by)
SELECT 'models.selection_backfill',
       jsonb_build_object(
           'migration', '0583_model_selection_helper_backfill.sql',
           'appended', coalesce(jsonb_object_agg(id::text, missing), '{}'::jsonb)
       ),
       'default',
       'migration'
  FROM appended
ON CONFLICT (key) DO NOTHING;

COMMIT;
