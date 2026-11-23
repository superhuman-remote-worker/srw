-- migration:     0577_session_memory_grant.sql
-- description:   A session's personal memory grant, decided once and stored
--                (knowledge-base/knowledge/features/personal_memory.md §4.2).
--                The attach payload is assembled again for every stateless
--                turn and every pinned attach, so a grant decided at each
--                assembly could change a session's tool list mid-session and
--                break its cache prefix. The first attach after the feature
--                exists decides both grants from the database and stores them
--                here; every later attach reads them. NULL is "not decided
--                yet". memory_reviewed_seq is the review's watermark (§4.6):
--                the last message seq the memory review has read.
-- depends-on:    0576_user_memory.sql
-- expected:      < 1s. Nullable ADD COLUMN without a default is a catalog
--                change; no table rewrite.
-- locks:         ACCESS EXCLUSIVE on thread_session_runtime_state for the
--                column adds (one small row per persistent session).
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.thread_session_runtime_state
    ADD COLUMN IF NOT EXISTS personal_memory_granted boolean,
    ADD COLUMN IF NOT EXISTS past_sessions_granted boolean,
    ADD COLUMN IF NOT EXISTS memory_reviewed_seq bigint;

COMMENT ON COLUMN public.thread_session_runtime_state.personal_memory_granted IS
    'Whether this session sees and changes its user''s personal memory note; decided at its first attach, never changed (personal_memory.md §4.2). NULL: not decided yet.';
COMMENT ON COLUMN public.thread_session_runtime_state.past_sessions_granted IS
    'Whether this session may search its user''s earlier sessions; decided with personal_memory_granted.';
COMMENT ON COLUMN public.thread_session_runtime_state.memory_reviewed_seq IS
    'The last thread message seq the memory review has read (personal_memory.md §4.6).';

COMMIT;
