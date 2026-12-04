-- migration:     0591_run_record_starts.sql
-- description:   Starts of the job run record. One row per start of a job
--                (first run, resume, re-dispatch, stateless batch) or of a
--                session (attach, stateless turn, a changed connector
--                delivery), written by the orchestrator after the start is
--                confirmed, in its own transaction: which agent and pods
--                ran it, the image digests Kubernetes reported, the
--                orchestrator that delivered it, the snapshot delivered,
--                the values the dispatcher added and the connectors as
--                delivered. A row is a fact observed at that moment, so it
--                is never updated; it goes only with its job or thread (the
--                owner chose cascade). No delete guard: PostgreSQL fires a
--                BEFORE DELETE trigger on a cascaded delete too, so one
--                would block deleting the job.
-- depends-on:    0590_validate_network_gate_startup_attention.sql
-- expected:      < 1s (one empty table and its indexes).
-- locks:         catalog locks; SHARE ROW EXCLUSIVE on jobs and threads for
--                the foreign keys.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '2s';
SET LOCAL statement_timeout                   = '15min';
SET LOCAL idle_in_transaction_session_timeout = '5min';
SET LOCAL timezone                            = 'UTC';

CREATE TABLE public.run_record_starts (
    id                    UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id                UUID REFERENCES public.jobs (id) ON DELETE CASCADE,
    thread_id             UUID REFERENCES public.threads (id) ON DELETE CASCADE,
    lane                  TEXT NOT NULL,
    start_kind            TEXT NOT NULL,
    start_key             TEXT NOT NULL,
    -- The database's clock when the row is written, not the transaction
    -- start: rows are ordered by it, and the writer's transaction is its own.
    started_at            TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    -- The snapshot delivered (srw_execution_specs.id and the generation
    -- and revision of it); NULL for a start without one. No foreign key:
    -- the row copies what was delivered and must not hold the spec back.
    execution_id          UUID,
    execution_generation  BIGINT,
    execution_revision    TEXT,
    delivery_path         TEXT,
    agent                 JSONB NOT NULL DEFAULT '{}'::jsonb,
    images                JSONB NOT NULL DEFAULT '[]'::jsonb,
    orchestrator          JSONB NOT NULL DEFAULT '{}'::jsonb,
    workspace             JSONB NOT NULL DEFAULT '{}'::jsonb,
    network               JSONB NOT NULL DEFAULT '{}'::jsonb,
    delivered             JSONB NOT NULL DEFAULT '{}'::jsonb,
    model_routes          JSONB NOT NULL DEFAULT '[]'::jsonb,
    connectors            JSONB NOT NULL DEFAULT '[]'::jsonb,
    capture_errors        JSONB NOT NULL DEFAULT '[]'::jsonb,
    CONSTRAINT run_record_starts_owner_check
        CHECK (num_nonnulls(job_id, thread_id) = 1),
    CONSTRAINT run_record_starts_lane_check
        CHECK (lane IN ('pinned', 'stateless',
                        'session_pinned', 'session_stateless')),
    -- A job's lanes belong to jobs, a session's to threads.
    CONSTRAINT run_record_starts_lane_owner_check
        CHECK ((job_id IS NOT NULL) = (lane IN ('pinned', 'stateless'))),
    CONSTRAINT run_record_starts_start_kind_check
        CHECK (start_kind IN ('start', 'resume', 'batch',
                              'attach', 'turn', 'delivery')),
    -- A SHA-256 of the claim's identity, never the identity itself: the
    -- identities are dispatch authorities, lease and attach tokens.
    CONSTRAINT run_record_starts_start_key_check
        CHECK (start_key ~ '^[0-9a-f]{64}$'),
    CONSTRAINT run_record_starts_delivery_path_check
        CHECK (delivery_path IS NULL
               OR delivery_path IN ('snapshot', 're_resolved', 'flat')),
    CONSTRAINT run_record_starts_execution_generation_check
        CHECK (execution_generation IS NULL OR execution_generation > 0),
    CONSTRAINT run_record_starts_object_parts_check
        CHECK (jsonb_typeof(agent) = 'object'
               AND jsonb_typeof(orchestrator) = 'object'
               AND jsonb_typeof(workspace) = 'object'
               AND jsonb_typeof(network) = 'object'
               AND jsonb_typeof(delivered) = 'object'),
    CONSTRAINT run_record_starts_array_parts_check
        CHECK (jsonb_typeof(images) = 'array'
               AND jsonb_typeof(model_routes) = 'array'
               AND jsonb_typeof(connectors) = 'array'
               AND jsonb_typeof(capture_errors) = 'array')
);

-- One row per claim: a retried write of the same start is ignored
-- (INSERT ... ON CONFLICT DO NOTHING).
CREATE UNIQUE INDEX uq_run_record_starts_job_key
    ON public.run_record_starts (job_id, start_key)
    WHERE job_id IS NOT NULL;
CREATE UNIQUE INDEX uq_run_record_starts_thread_key
    ON public.run_record_starts (thread_id, start_key)
    WHERE thread_id IS NOT NULL;
-- A record lists its work's starts in this order; the cascades use them too.
CREATE INDEX idx_run_record_starts_job
    ON public.run_record_starts (job_id, started_at, id)
    WHERE job_id IS NOT NULL;
CREATE INDEX idx_run_record_starts_thread
    ON public.run_record_starts (thread_id, started_at, id)
    WHERE thread_id IS NOT NULL;
-- The earliest start of all, from which a record says starts are recorded.
CREATE INDEX idx_run_record_starts_started_at
    ON public.run_record_starts (started_at);

CREATE FUNCTION public.enforce_run_record_start_immutable()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION 'a run record start is immutable'
        USING ERRCODE = '55000';
END;
$$;

CREATE TRIGGER run_record_starts_immutable
BEFORE UPDATE ON public.run_record_starts
FOR EACH ROW
EXECUTE FUNCTION public.enforce_run_record_start_immutable();

COMMENT ON TABLE public.run_record_starts IS
    'Starts of the job run record: one immutable row per start of a job or '
    'session, written after the start is confirmed. Deleted only with its '
    'job or thread.';
COMMENT ON COLUMN public.run_record_starts.start_key IS
    'SHA-256 (hex) of the claim''s identity; unique per job and per thread.';
COMMENT ON COLUMN public.run_record_starts.delivery_path IS
    'snapshot, re_resolved (a blob built at that dispatch) or flat (no '
    'blob); NULL when the writer could not tell.';

COMMIT;
