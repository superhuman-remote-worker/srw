-- migration:     0636_knowledge_ledger_version.sql
-- description:   What a repeated knowledge write may replace. The ledger
--                repeats a write that could not be done; until now it did so
--                without the version its caller had read and could put an old
--                text over a newer one. expected_blob_sha is the version the
--                first attempt was about, write_mode whether it created or
--                updated the note. Rows from before have neither: a repeat of
--                those only creates a note, it never replaces one.
-- depends-on:    0165_officer_correctness_state.sql
-- expected:      < 1s. Two nullable columns without a default.
-- locks:         AccessExclusiveLock on knowledge_materialization_intents,
--                for the catalog change only.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '2s';
SET LOCAL statement_timeout                   = '10min';
SET LOCAL idle_in_transaction_session_timeout = '5min';
SET LOCAL timezone                            = 'UTC';

ALTER TABLE knowledge_materialization_intents
    ADD COLUMN expected_blob_sha TEXT,
    ADD COLUMN write_mode TEXT;

COMMENT ON COLUMN knowledge_materialization_intents.expected_blob_sha IS
    'Git blob id the write may replace; NULL when the note did not exist or the version is unknown.';
COMMENT ON COLUMN knowledge_materialization_intents.write_mode IS
    'create or update; NULL when unknown. A repeat without a version never replaces a note.';

COMMIT;
