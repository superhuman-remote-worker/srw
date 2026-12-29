-- migration:     0647_media_embedding_capability.sql
-- description:   Allow picture search alone or with text embedding.
-- depends-on:    0646_peer_messages.sql
-- expected:      < 1s. Swap the check without scanning existing rows.
-- locks:         ACCESS EXCLUSIVE on models for the constraint swap.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE models
    DROP CONSTRAINT IF EXISTS models_capabilities_check;

ALTER TABLE models
    ADD CONSTRAINT models_capabilities_check CHECK (
        cardinality(capabilities) >= 1
        AND capabilities <@ ARRAY[
            'chat', 'auxiliary', 'embedding', 'vision', 'whisper', 'tts',
            'search', 'fetch', 'rerank', 'live_voice', 'image_generation', 'media_embedding'
        ]::TEXT[]
        AND ('media_embedding' <> ALL(capabilities)
             OR capabilities <@ ARRAY['embedding', 'media_embedding']::TEXT[])
    ) NOT VALID;

COMMIT;
