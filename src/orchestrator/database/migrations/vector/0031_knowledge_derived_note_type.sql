-- migration:     0031_knowledge_derived_note_type.sql
-- description:   The type a note's tag or folder names when its file has no
--                valid `type:` line. note_type keeps what the file says, or
--                `learning`: the backlog, loops, officers, lifetimes and the
--                gardening rules read that column alone, so a guessed type
--                never turns a note into work and never lets it expire.
--                derived_type is for people and searches: lists, filters and
--                answers show COALESCE(derived_type, note_type). NULL means
--                the file names its type, or the row was indexed before this
--                column existed.
--                types_derived_at on the watermark says when the rows that
--                were already indexed got theirs. While it is NULL the next
--                sweep of that knowledge base reads the files of its
--                learnings once and fills them in, without embedding anything
--                again.
-- depends-on:    0030_knowledge_index_description.sql
-- expected:      Instant ALTERs; nullable columns, no default, no rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on each table for its ALTER.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.knowledge_index
    ADD COLUMN IF NOT EXISTS derived_type TEXT;

ALTER TABLE public.kb_index_watermark
    ADD COLUMN IF NOT EXISTS types_derived_at TIMESTAMPTZ;

COMMIT;
