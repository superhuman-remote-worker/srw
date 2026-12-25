-- migration:     0637_knowledge_write_requests.sql
-- description:   Repeat a write to a knowledge base safely. One row per
--                idempotency key, stored before the commit: the commit names
--                the row's id, so a repeat can tell from Git whether a write
--                whose answer was lost took place. Rows are removed after 30
--                days by later writes.
-- depends-on:    0625_job_create_keys.sql
-- expected:      < 1s, new empty table.
-- locks:         none on existing tables.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

CREATE TABLE IF NOT EXISTS knowledge_write_requests (
    caller_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    request_digest text NOT NULL,
    request_id uuid NOT NULL,
    outcome jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    PRIMARY KEY (caller_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_knowledge_write_requests_started
    ON knowledge_write_requests (started_at);
COMMENT ON COLUMN knowledge_write_requests.request_id IS
    'Stands in the commit as SRW-Request.';
COMMENT ON COLUMN knowledge_write_requests.outcome IS
    'What the write is about to do, stored before its commit; with the commit once it is done.';
COMMENT ON COLUMN knowledge_write_requests.started_at IS
    'When the request that works on it began. A repeat takes over when that one can no longer be running.';

COMMIT;
