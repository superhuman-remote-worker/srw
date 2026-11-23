-- migration:     0578_project_personal_memory.sql
-- description:   A switch on every project that turns personal memory off for
--                the sessions of that project
--                (knowledge-base/knowledge/features/personal_memory.md §4.10).
--                On by default, set by a project owner. Off: a new session in
--                the project gets no note and no memory tools, and a running
--                one has its saves refused. Nothing is deleted.
-- depends-on:    0577_session_memory_grant.sql
-- expected:      < 1s. ADD COLUMN with a constant default is a catalog change
--                on PG 11+; no table rewrite.
-- locks:         ACCESS EXCLUSIVE on projects for the column add, briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.projects
    ADD COLUMN IF NOT EXISTS personal_memory_enabled boolean NOT NULL DEFAULT true;

COMMENT ON COLUMN public.projects.personal_memory_enabled IS
    'Whether sessions in this project keep their user''s personal memory note (personal_memory.md §4.10). Set by a project owner.';

COMMIT;
