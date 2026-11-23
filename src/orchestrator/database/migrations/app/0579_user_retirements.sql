-- migration:     0579_user_retirements.sql
-- description:   Account retirement (knowledge-base/knowledge/features/
--                personal_memory.md §4.9). One row per account being retired:
--                what the later steps need (the Keycloak subject, the forge
--                login, the personal project), the step reached, the attempts
--                and the last error, who asked and when. The row is written
--                before anything is deleted and has no foreign key to users,
--                so it outlives the user row. A leader-gated sweeper repeats
--                each unfinished row's current step until it succeeds; every
--                step is safe to repeat.
-- depends-on:    0578_project_personal_memory.sql
-- expected:      < 1s. A new, empty table.
-- locks:         none on existing tables.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

CREATE TABLE IF NOT EXISTS public.user_retirements (
    user_id uuid PRIMARY KEY,
    keycloak_sub text,
    forge_login text,
    personal_project_id uuid,
    step text NOT NULL DEFAULT 'end_work',
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    requested_by uuid,
    requested_at timestamptz NOT NULL DEFAULT now(),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    CONSTRAINT user_retirements_step_check CHECK (
        step IN (
            'end_work',
            'delete_sessions',
            'forge_account',
            'user_row',
            'personal_project',
            'done'
        )
    ),
    CONSTRAINT user_retirements_done_check CHECK (
        (step = 'done') = (completed_at IS NOT NULL)
    )
);

CREATE INDEX IF NOT EXISTS user_retirements_due_idx
    ON public.user_retirements (next_attempt_at)
    WHERE completed_at IS NULL;

COMMENT ON TABLE public.user_retirements IS
    'Accounts being retired, one row each, kept after the user row is gone (personal_memory.md §4.9).';
COMMENT ON COLUMN public.user_retirements.step IS
    'The step to do next: end_work, delete_sessions, forge_account, user_row, personal_project, done.';

COMMIT;
