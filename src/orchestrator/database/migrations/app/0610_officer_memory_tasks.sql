-- migration:     0610_officer_memory_tasks.sql
-- description:   Durable post-commit vault provisioning and officer file deletion.
-- depends-on:    0609_officer_memory.sql
-- expected:      < 1s, metadata only, no backfill.
-- locks:         SHARE ROW EXCLUSIVE on referenced tables, briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- A provision request uses the project UUID. A removal uses the old worker
-- UUID, independent of the deleted automation and any reuse of its name.
-- Only managed repositories are eligible. Never queue the memory contents.
CREATE TABLE IF NOT EXISTS officer_memory_tasks (
    id uuid PRIMARY KEY,
    project_id uuid NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    repository_id uuid REFERENCES project_repositories(id) ON DELETE CASCADE,
    branch text,
    retry_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT officer_memory_task_target CHECK (
      (repository_id IS NULL AND branch IS NULL AND id=project_id)
      OR (repository_id IS NOT NULL AND branch IS NOT NULL AND id<>project_id)
    )
);

COMMIT;
