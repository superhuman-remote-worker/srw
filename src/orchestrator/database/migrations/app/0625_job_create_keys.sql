-- migration:     0625_job_create_keys.sql
-- description:   Remember which job an idempotency key of POST /api/jobs created.
-- depends-on:    0614_validate_cortecs_provider.sql
-- expected:      < 1s, new empty table.
-- locks:         none on existing tables.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- Written in the transaction that inserts the job, so a key exists exactly
-- when its job was created. There is no foreign key on purpose: the row
-- outlives the job, and a request repeated after the job was deleted is told
-- so instead of starting the work again.
CREATE TABLE IF NOT EXISTS job_create_keys (
    caller_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    request_digest text NOT NULL,
    request_id uuid NOT NULL,
    job_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (caller_id, idempotency_key)
);
COMMENT ON COLUMN job_create_keys.caller_id IS
    'The user the job belongs to; for a job without one, the session or job that started it.';
COMMENT ON COLUMN job_create_keys.request_id IS
    'The one HTTP request that created the job, told apart from its repeats.';

COMMIT;
