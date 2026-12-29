-- migration:     0033_knowledge_text_before_embedding.sql
-- description:   A note's text, words and links are stored with the write; its
--                vectors follow. blob_sha now says which file the text is
--                from, embedding_version that every chunk has its vector; a
--                row with the first and without the second waits for the
--                embedding worker. The three new columns are that worker's:
--                how often it tried, when it tries again (or until when a
--                worker holds the note), and why the last try failed.
-- depends-on:    0032_knowledge_note_properties.sql
-- expected:      Instant ALTER; nullable columns, no default, no rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on knowledge_index for its ALTER.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.knowledge_index
    ADD COLUMN IF NOT EXISTS embed_attempts INTEGER,
    ADD COLUMN IF NOT EXISTS embed_after TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS embed_error TEXT;

COMMIT;
