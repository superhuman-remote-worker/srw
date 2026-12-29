-- migration:     0040_knowledge_file_search.sql
-- description:   Search file names and link labels by English and German stems.
-- depends-on:    0039_source_embeddings_stamp.sql
-- expected:      Build two expression indexes without rewriting either table.
-- locks:         SHARE on knowledge_files and knowledge_file_links.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '5min';

-- Keep stems in their own language. An empty result from either dictionary
-- means a stop word. The same function prepares each word of a question.
CREATE FUNCTION public.knowledge_file_terms(words text) RETURNS text[]
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT ARRAY(
        SELECT DISTINCT form
        FROM string_to_table(words, ' ') AS word
        CROSS JOIN LATERAL ts_lexize('pg_catalog.english_stem', word) AS en
        CROSS JOIN LATERAL ts_lexize('pg_catalog.german_stem', word) AS de
        CROSS JOIN LATERAL unnest(ARRAY['=' || word, 'e:' || en[1], 'd:' || de[1]]) AS form
        WHERE word <> '' AND en[1] IS NOT NULL AND de[1] IS NOT NULL
    )
$$;

-- The sweep already split paths. For labels keep both loginFlow2 and its parts.
CREATE FUNCTION public.knowledge_label_terms(label text) RETURNS text[]
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT public.knowledge_file_terms(
        lower(regexp_replace(normalize(label) || ' ' || regexp_replace(normalize(label),
            '(?<=[[:lower:]])(?=[[:upper:]])|(?<=[[:alpha:]])(?=[[:digit:]])|(?<=[[:digit:]])(?=[[:alpha:]])',
            ' ', 'g'), '[^[:alnum:]]+', ' ', 'g'))
    )
$$;

-- Publish both expressions and their indexes together. Only the sweep and
-- link updates on the new file tables wait for the builds. Reads stay open.
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_knowledge_files_terms ON public.knowledge_files
    USING gin (public.knowledge_file_terms(words));
-- squawk-ignore require-concurrent-index-creation
CREATE INDEX idx_knowledge_file_links_terms ON public.knowledge_file_links
    USING gin (public.knowledge_label_terms(label)) WHERE file_path IS NOT NULL;

COMMIT;
