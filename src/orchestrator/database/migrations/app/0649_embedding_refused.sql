-- migration:     0649_embedding_refused.sql
-- description:   Remember an oversized embedding until a successful measurement.
--                Other capabilities on the same row stay available.
-- depends-on:    0648_validate_media_embedding_capability.sql
-- expected:      < 1s, constant default, no table rewrite.
-- locks:         Brief ACCESS EXCLUSIVE on models.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE models ADD COLUMN IF NOT EXISTS embedding_refused boolean NOT NULL DEFAULT false;

COMMIT;
