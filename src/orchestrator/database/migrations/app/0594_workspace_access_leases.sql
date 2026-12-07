-- migration:     0594_workspace_access_leases.sql
-- description:   Access leases: a record that a person holds an IDE or SSH
--                (or SFTP) connection to a workspace. An idle release of the
--                workspace's Pod must not start while a lease is live
--                (closed_at IS NULL and expires_at in the future). The
--                gateway renews a lease while the connection is open and
--                closes it when the connection ends; the release reads the
--                leases under the owner's row lock. There is no foreign key
--                because the owner is a job or a thread; the store prunes
--                old rows (workspace_access_leases.prune_access_leases).
-- depends-on:    0593_jobs_idle_episode_holders_index.notx.sql
-- expected:      < 1s. New empty table.
-- locks:         none on existing tables
-- transactional: yes

BEGIN;

CREATE TABLE public.workspace_access_leases (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    owner_kind          TEXT NOT NULL CHECK (owner_kind IN ('job', 'thread')),
    owner_id            UUID NOT NULL,
    access_kind         TEXT NOT NULL CHECK (access_kind IN ('ide', 'ssh', 'sftp')),
    holder              TEXT NOT NULL CHECK (length(holder) BETWEEN 1 AND 200),
    runtime_incarnation UUID,
    acquired_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    renewed_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    expires_at          TIMESTAMPTZ NOT NULL,
    closed_at           TIMESTAMPTZ,
    UNIQUE (owner_kind, owner_id, access_kind, holder)
);

CREATE INDEX workspace_access_leases_owner_idx
    ON public.workspace_access_leases (owner_kind, owner_id, expires_at);

COMMIT;
