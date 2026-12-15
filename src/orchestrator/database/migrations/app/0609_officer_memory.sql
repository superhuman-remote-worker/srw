-- migration:     0609_officer_memory.sql
-- description:   Bind runtime credentials to jobs. Keep one mirror per officer,
--                identified by its worker automation across edits and holds.
-- depends-on:    0608_jobs_automation_created_idx.notx.sql
-- expected:      < 1s, metadata only, existing grants have no job authority.
-- locks:         SHARE ROW EXCLUSIVE on referenced tables, briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- A second delivery supersedes the first. Deleting a grant cannot cause
-- an older credential to become current again.
CREATE TABLE IF NOT EXISTS officer_job_grants (
    job_id uuid PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    grant_id uuid NOT NULL UNIQUE REFERENCES runtime_actor_grants(id) ON DELETE CASCADE,
    lease_token bigint
);

CREATE TABLE IF NOT EXISTS officer_memories (
    worker_id uuid PRIMARY KEY REFERENCES automations(id) ON DELETE CASCADE,
    content text NOT NULL DEFAULT '',
    blob_sha text,
    commit_sha text,
    repository_id uuid,
    branch text,
    last_writer text,
    updated_at timestamptz NOT NULL DEFAULT now()
);

COMMIT;
