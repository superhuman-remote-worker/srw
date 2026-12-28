-- migration:     0037_knowledge_link_targets.sql
-- description:   Keep the spelling of a link when its target changes. A
--                Markdown destination can mean a different file than the
--                same text in a wikilink. A folded filename lets a write
--                select candidates without transferring every link.
--                Open links can name a whole path, longer than a note id.
-- depends-on:    0036_knowledge_deleted_notes_index.notx.sql
-- expected:      Widen varchar and add nullable columns, no table rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on knowledge_links.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.knowledge_links
    ADD COLUMN IF NOT EXISTS target_ref TEXT,
    ADD COLUMN IF NOT EXISTS target_markdown BOOLEAN,
    ADD COLUMN IF NOT EXISTS target_key TEXT,
    -- Removing a varchar length limit keeps the type, heap and index.
    -- squawk-ignore changing-column-type
    ALTER COLUMN target_id TYPE VARCHAR;

COMMIT;
