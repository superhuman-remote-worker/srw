-- migration:     0602_automations_officer_role_dedupe.sql
-- description:   Before the index that makes an officer exactly one pair is
--                built: if a project holds two rows for the same officer and
--                role, keep the oldest and turn every later one back into an
--                ordinary, switched-off automation. Nothing is deleted: what
--                was removed is kept under officer_state.officer_dedupe.
--                No row has an officer when this first runs. The file is the
--                reviewed replay step of 0604: the runner runs it again right
--                before each retry of that build, so it must stay safe to
--                repeat.
-- depends-on:    0601_validate_automations_officers.sql
-- expected:      < 1s. One scan of a small admin table; no row to change.
-- locks:         RowExclusiveLock on automations; only a later duplicate row
--                is locked by the UPDATE.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout      = '2s';
SET LOCAL statement_timeout = '1min';

WITH ranked AS MATERIALIZED (
    SELECT
        id,
        first_value(id) OVER officer_half AS winner_id,
        row_number() OVER officer_half AS duplicate_rank
    FROM automations
    WHERE officer IS NOT NULL
    WINDOW officer_half AS (
        PARTITION BY project_id, officer, officer_role
        ORDER BY created_at ASC, id ASC
    )
), losers AS (
    SELECT id, winner_id
    FROM ranked
    WHERE duplicate_rank > 1
)
UPDATE automations AS automation
SET officer_state = automation.officer_state || jsonb_build_object(
        'officer_dedupe', jsonb_build_object(
            'migration', '0602_automations_officer_role_dedupe',
            'officer', automation.officer,
            'officer_role', automation.officer_role,
            'winner_automation_id', losers.winner_id::text
        )
    ),
    officer = NULL,
    officer_role = NULL,
    enabled = false,
    next_run_at = NULL,
    last_status = 'switched off: a second row for the same officer and role',
    updated_at = now()
FROM losers
WHERE automation.id = losers.id;

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM automations
        WHERE officer IS NOT NULL
        GROUP BY project_id, officer, officer_role
        HAVING count(*) > 1
    ) THEN
        RAISE EXCEPTION
            '0602 failed: two rows for the same officer and role remain';
    END IF;
END
$$;

COMMIT;
