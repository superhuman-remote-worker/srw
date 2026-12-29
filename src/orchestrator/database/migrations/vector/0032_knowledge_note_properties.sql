-- migration:     0032_knowledge_note_properties.sql
-- description:   The whole header of a note as JSON. SRW knows a dozen header
--                fields and keeps those in columns of their own; everything
--                else an author or an application wrote was in the file alone,
--                so nobody could read it or filter by it. NULL means the
--                header has not been read into this column yet, or is larger
--                than 64 KB.
--                headers_read_at on the watermark says when the rows that
--                were already indexed got theirs. While it is NULL the next
--                sweep of that knowledge base reads its files once, without
--                embedding anything again.
-- depends-on:    0031_knowledge_derived_note_type.sql
-- expected:      Instant ALTERs; nullable columns, no default, no rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on each table for its ALTER.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.knowledge_index
    ADD COLUMN IF NOT EXISTS properties JSONB;

ALTER TABLE public.kb_index_watermark
    ADD COLUMN IF NOT EXISTS headers_read_at TIMESTAMPTZ;

COMMIT;
