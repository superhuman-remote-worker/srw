-- migration:     0035_knowledge_deleted_notes.sql
-- description:   Keep the location of deleted notes. Git already keeps every
--                version of a file. Preserve the text of other notes here.
-- depends-on:    0034_knowledge_read_api.sql
-- expected:      Instant ALTER, no rewrite or backfill.
-- locks:         Brief ACCESS EXCLUSIVE on knowledge_note_revisions and
--                SHARE ROW EXCLUSIVE on knowledge_index.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

ALTER TABLE public.knowledge_note_revisions
    ADD COLUMN IF NOT EXISTS kb_id UUID,
    ADD COLUMN IF NOT EXISTS path TEXT,
    ADD COLUMN IF NOT EXISTS blob_sha TEXT,
    -- The revision reader accepts NULL. Git supplies the text for these rows.
    -- squawk-ignore ban-drop-not-null
    ALTER COLUMN content DROP NOT NULL;

CREATE OR REPLACE FUNCTION public.knowledge_index_capture_revision()
RETURNS TRIGGER AS $$
DECLARE
    in_git BOOLEAN := OLD.path IS NOT NULL AND OLD.blob_sha IS NOT NULL;
    action_taken TEXT := 'delete';
    replaced_by UUID;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        -- A writer without a file can overwrite a row the index adopted.
        -- Its new words do not belong to the blob left on the row.
        IF NEW.content IS DISTINCT FROM OLD.content AND NEW.blob_sha = OLD.blob_sha THEN
            NEW.blob_sha := NULL;
        END IF;
        -- Giving a file another id removes the old note even if the body stayed.
        IF NEW.note_id = OLD.note_id THEN
            IF in_git THEN
                RETURN NEW;
            END IF;
            action_taken := 'update';
            replaced_by := NEW.job_id;
        END IF;
    END IF;
    INSERT INTO public.knowledge_note_revisions (
        kb_id, path, blob_sha, project_id, note_id, title, note_type, status,
        confidence, tags, keywords, job_id, phase, content, created_at, modified_at,
        action, replaced_by_job_id
    ) VALUES (
        OLD.kb_id, OLD.path, OLD.blob_sha, OLD.project_id, OLD.note_id, OLD.title,
        COALESCE(OLD.derived_type, OLD.note_type), OLD.status, OLD.confidence,
        OLD.tags, OLD.keywords, OLD.job_id, OLD.phase,
        CASE WHEN NOT in_git THEN OLD.content END, OLD.created_at, OLD.modified_at,
        action_taken, replaced_by
    );
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE TRIGGER trg_knowledge_index_revision_update
    BEFORE UPDATE ON public.knowledge_index
    FOR EACH ROW
    WHEN (OLD.content IS DISTINCT FROM NEW.content
          OR OLD.title IS DISTINCT FROM NEW.title
          OR OLD.note_id IS DISTINCT FROM NEW.note_id)
    EXECUTE FUNCTION public.knowledge_index_capture_revision();

COMMIT;
