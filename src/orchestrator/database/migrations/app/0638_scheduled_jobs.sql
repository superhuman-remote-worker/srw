-- migration:     0638_scheduled_jobs.sql
-- description:   Jobs planned for later. One row per job request that starts
--                once at a set time: the request as sent, the time, and what
--                became of it. The orchestrator starts due rows through the
--                ordinary job admission (services/scheduled_jobs.py).
-- depends-on:    0625_job_create_keys.sql
-- expected:      < 1s, new empty table.
-- locks:         brief on users, projects, threads and jobs for the foreign keys.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

CREATE TABLE IF NOT EXISTS scheduled_jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES users (id) ON DELETE CASCADE,
    project_id uuid REFERENCES projects (id) ON DELETE CASCADE,
    request jsonb NOT NULL,
    start_at timestamptz NOT NULL,
    timezone text NOT NULL,
    -- squawk-ignore prefer-timestamp-tz
    start_local timestamp,
    planned_by_thread_id uuid REFERENCES threads (id) ON DELETE SET NULL,
    planned_by_job_id uuid REFERENCES jobs (id) ON DELETE SET NULL,
    origin text NOT NULL,
    network_ceiling text,
    chained boolean NOT NULL DEFAULT false,
    state text NOT NULL DEFAULT 'planned',
    next_try_at timestamptz NOT NULL,
    claimed_until timestamptz,
    attempts integer NOT NULL DEFAULT 0,
    first_try_at timestamptz,
    delay_notice_at timestamptz,
    status_text text,
    job_id uuid REFERENCES jobs (id) ON DELETE SET NULL,
    idempotency_key text,
    request_digest text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    settled_at timestamptz,
    CONSTRAINT scheduled_jobs_state_check
        CHECK (state IN ('planned', 'started', 'failed', 'cancelled')),
    CONSTRAINT scheduled_jobs_origin_check
        CHECK (origin IN ('user', 'session', 'job', 'officer')),
    CONSTRAINT scheduled_jobs_idempotency_key UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_due
    ON scheduled_jobs (next_try_at) WHERE state = 'planned';
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_project
    ON scheduled_jobs (project_id, start_at);
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_thread
    ON scheduled_jobs (planned_by_thread_id, settled_at)
    WHERE planned_by_thread_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_scheduled_jobs_job
    ON scheduled_jobs (job_id) WHERE job_id IS NOT NULL;

COMMENT ON TABLE scheduled_jobs IS
    'Job requests that start once at a set time. After the start the job is an ordinary one.';
COMMENT ON COLUMN scheduled_jobs.request IS
    'The job request as sent. Emptied after the start: the job holds it then.';
COMMENT ON COLUMN scheduled_jobs.start_local IS
    'The clock time that was asked for, in timezone. start_at follows from it and is worked out again when zone rules change. NULL for a delay.';
COMMENT ON COLUMN scheduled_jobs.origin IS
    'jobs.origin of the job, decided when it was planned.';
COMMENT ON COLUMN scheduled_jobs.network_ceiling IS
    'The network of the session or job that planned it. The job never gets a wider one.';
COMMENT ON COLUMN scheduled_jobs.chained IS
    'Planned by work that a planned job set off. Needs the grant for unattended work, also at the start.';
COMMENT ON COLUMN scheduled_jobs.claimed_until IS
    'A replica is starting it until then. After that another one may try.';
COMMENT ON COLUMN scheduled_jobs.attempts IS
    'Tries so far. Also the token of the current claim.';

COMMIT;
