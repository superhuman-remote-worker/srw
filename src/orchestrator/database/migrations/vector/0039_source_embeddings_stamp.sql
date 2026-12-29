-- migration:     0039_source_embeddings_stamp.sql
-- description:   Identify the embedding model used for each citation chunk.
--                Rows from before this change keep a NULL stamp.
-- depends-on:    0037_knowledge_link_targets.sql
-- expected:      One nullable column, no table rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on source_embeddings.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.source_embeddings
    ADD COLUMN IF NOT EXISTS embedding_version TEXT;

COMMIT;
