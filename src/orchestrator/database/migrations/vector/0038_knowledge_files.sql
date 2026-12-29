-- migration:     0038_knowledge_files.sql
-- description:   Index files beside notes. Keep the spelling of each link
--                even while its file is missing, and which text was read.
-- depends-on:    0037_knowledge_link_targets.sql
-- expected:      New tables, watermark columns and cleanup of skipped files.
-- locks:         ACCESS EXCLUSIVE on the watermark, SHARE ROW EXCLUSIVE on skips.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.kb_index_watermark
    ADD COLUMN files_commit VARCHAR(64),
    ADD COLUMN file_link_revision BIGINT NOT NULL DEFAULT 0;

CREATE TABLE public.knowledge_files (
    kb_id UUID NOT NULL REFERENCES public.kb_index_watermark(kb_id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    blob_sha TEXT NOT NULL,
    size BIGINT,
    words TEXT NOT NULL,
    target_key TEXT NOT NULL,
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    changed_at TIMESTAMPTZ,
    PRIMARY KEY (kb_id, path)
);
CREATE INDEX idx_knowledge_files_key ON public.knowledge_files (kb_id, target_key);

-- A hidden blob or symlink can win a name lookup, even though it cannot
-- receive a link. Keep only the names needed by the move resolver.
CREATE TABLE public.knowledge_file_exclusions (
    kb_id UUID NOT NULL REFERENCES public.kb_index_watermark(kb_id) ON DELETE CASCADE,
    path TEXT NOT NULL,
    target_key TEXT NOT NULL
);
CREATE INDEX idx_knowledge_file_exclusions_key ON public.knowledge_file_exclusions (kb_id, target_key);

CREATE TABLE public.knowledge_file_links (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    source_note_row UUID NOT NULL REFERENCES public.knowledge_index(id) ON DELETE CASCADE,
    kb_id UUID NOT NULL,
    target_ref TEXT NOT NULL,
    target_key TEXT NOT NULL,
    target_markdown BOOLEAN NOT NULL,
    label TEXT,
    words TEXT,
    file_path TEXT
);
CREATE INDEX idx_knowledge_file_links_source
    ON public.knowledge_file_links (source_note_row);
CREATE INDEX idx_knowledge_file_links_file
    ON public.knowledge_file_links (kb_id, file_path);
CREATE INDEX idx_knowledge_file_links_key ON public.knowledge_file_links (kb_id, target_key);

CREATE TABLE public.knowledge_file_link_notes (
    note_row UUID PRIMARY KEY REFERENCES public.knowledge_index(id) ON DELETE CASCADE,
    kb_id UUID NOT NULL,
    path TEXT NOT NULL,
    target_key TEXT NOT NULL,
    blob_sha TEXT NOT NULL
);
CREATE INDEX idx_knowledge_file_link_notes_key ON public.knowledge_file_link_notes (kb_id, target_key);

-- Earlier versions delete the notes and watermark only. Enforce the cascade
-- for new writes before clearing out the skips they left behind.
ALTER TABLE public.knowledge_skipped_files
    ADD CONSTRAINT knowledge_skipped_files_kb_id_fkey
    FOREIGN KEY (kb_id) REFERENCES public.kb_index_watermark(kb_id)
    ON DELETE CASCADE NOT VALID;
DELETE FROM public.knowledge_skipped_files s
WHERE NOT EXISTS (SELECT 1 FROM public.kb_index_watermark w WHERE w.kb_id = s.kb_id);

COMMIT;
