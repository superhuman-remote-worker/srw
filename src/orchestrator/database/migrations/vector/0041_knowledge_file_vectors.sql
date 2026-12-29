-- migration:     0041_knowledge_file_vectors.sql
-- description:   Vectors of pictures, by content and by the model that made
--                them. A row without a vector is waiting or has failed.
-- depends-on:    0040_knowledge_file_search.sql
-- expected:      One new table.
-- locks:         Brief SHARE ROW EXCLUSIVE on kb_index_watermark for its key.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

-- The column has no length: each model has its own. A search compares only
-- rows with one stamp, so it never meets two lengths.
CREATE TABLE public.knowledge_file_vectors (
    kb_id UUID NOT NULL REFERENCES public.kb_index_watermark(kb_id) ON DELETE CASCADE,
    blob_sha TEXT NOT NULL,
    part INTEGER NOT NULL DEFAULT 0,
    stamp TEXT NOT NULL,
    dimensions INTEGER,
    embedding halfvec,
    embed_attempts INTEGER NOT NULL DEFAULT 0,
    embed_after TIMESTAMPTZ,
    embed_result_at TIMESTAMPTZ,
    embed_error TEXT,
    final BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (kb_id, blob_sha, part, stamp),
    CHECK (embedding IS NULL OR vector_dims(embedding) = dimensions)
);

COMMIT;
