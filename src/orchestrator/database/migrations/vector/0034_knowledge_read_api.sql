-- migration:     0034_knowledge_read_api.sql
-- description:   What the knowledge API shows and the index did not know: when
--                a note's file last changed (changed_at), on which line of the
--                file its text begins (body_line), and which files of a
--                knowledge base could not be read as notes, with the reason.
-- depends-on:    0033_knowledge_text_before_embedding.sql
-- expected:      Instant ALTER; nullable columns, no default, no rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on knowledge_index for its ALTER.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.knowledge_index
    ADD COLUMN IF NOT EXISTS changed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS body_line INTEGER;

CREATE TABLE IF NOT EXISTS public.knowledge_skipped_files (
    kb_id UUID NOT NULL,
    path TEXT NOT NULL,
    blob_sha TEXT NOT NULL,
    reason TEXT NOT NULL,
    skipped_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (kb_id, path)
);

COMMIT;
