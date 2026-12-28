-- migration:     0036_knowledge_deleted_notes_index.notx.sql
-- description:   Find the latest deletion of each note in a knowledge base.
-- depends-on:    0035_knowledge_deleted_notes.sql
-- expected:      One concurrent build on the revision table.
-- locks:         SHARE UPDATE EXCLUSIVE, concurrent with writes.
-- transactional: no

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_knowledge_deleted_notes
    ON public.knowledge_note_revisions (kb_id, note_id, changed_at DESC, id DESC)
    WHERE action = 'delete' AND path IS NOT NULL;
