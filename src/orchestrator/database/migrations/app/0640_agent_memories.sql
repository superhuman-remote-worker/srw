-- migration:     0640_agent_memories.sql
-- description:   Named memories
--                (knowledge-base/knowledge/features/memory_connector.md §4.1).
--                One row per memory: who it is (id and name), the project it
--                belongs to, where its file is, and the mirror of the file.
--                Git is the source of truth, as it was for the two tables
--                this one replaces: a person's own memory (user_memories) and
--                an officer's (officer_memories). Both are copied here and
--                stay for at least one more release. No file moves: path says
--                where each one is.
--                A person's pause belongs to the person, not to a note, so it
--                moves to users. An automation (each half of an officer, too)
--                names the memory its jobs have.
-- depends-on:    0639_mcp_tool_selection.sql
-- expected:      < 1s. Copies one row per user note and per officer.
-- locks:         ACCESS EXCLUSIVE on users and automations, briefly, for the
--                new columns (no rewrite); SHARE ROW EXCLUSIVE on projects.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

CREATE TABLE IF NOT EXISTS agent_memories (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    user_id uuid UNIQUE REFERENCES users (id) ON DELETE CASCADE,
    name text NOT NULL CHECK (name <> '' AND length(name) <= 100),
    path text NOT NULL,
    content text NOT NULL DEFAULT '',
    blob_sha text,
    commit_sha text,
    repository_id uuid,
    branch text,
    last_writer text,
    created_by uuid REFERENCES users (id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    clear_file_at timestamptz,
    UNIQUE (project_id, path)
);

-- A person's own memory is found by the person, never by its name.
CREATE UNIQUE INDEX IF NOT EXISTS uq_agent_memories_name
    ON agent_memories (project_id, lower(name))
    WHERE deleted_at IS NULL AND user_id IS NULL;

CREATE INDEX IF NOT EXISTS idx_agent_memories_clear_file
    ON agent_memories (clear_file_at)
    WHERE clear_file_at IS NOT NULL;

COMMENT ON TABLE agent_memories IS
    'Named memories: the identity of an agent, and the mirror of its file in the project''s knowledge repository (git is the source of truth). See features/memory_connector.md §4.1.';
COMMENT ON COLUMN agent_memories.user_id IS
    'Set: this is that person''s own memory. It goes along into their own sessions in every project, and nobody else may read it.';
COMMENT ON COLUMN agent_memories.path IS
    'The file in the repository. Files never move: the forge lists a file''s history by its path.';
COMMENT ON COLUMN agent_memories.blob_sha IS
    'Git blob id of the file this content came from; every mirror write is conditional on it.';
COMMENT ON COLUMN agent_memories.commit_sha IS
    'Commit that last changed the file, as of this content. Recovery asks the forge whether it still exists.';
COMMENT ON COLUMN agent_memories.repository_id IS
    'project_repositories.id the content was written to or read from.';
COMMENT ON COLUMN agent_memories.last_writer IS
    'agent, review, user or system: who caused the last change.';
COMMENT ON COLUMN agent_memories.deleted_at IS
    'The memory is gone; the row keeps its name for the work that had it.';
COMMENT ON COLUMN agent_memories.clear_file_at IS
    'When to try next to remove the file of a deleted memory; NULL once it is gone.';

ALTER TABLE users
    ADD COLUMN IF NOT EXISTS personal_memory_paused boolean NOT NULL DEFAULT false;
COMMENT ON COLUMN users.personal_memory_paused IS
    'The person''s own switch: none of their sessions sees their memory or searches their earlier sessions.';

-- No foreign key, as for the provenance columns of jobs: the row stays after
-- a memory is deleted, and it goes with the project, as the automation does.
ALTER TABLE automations ADD COLUMN IF NOT EXISTS memory_id uuid;
COMMENT ON COLUMN automations.memory_id IS
    'The memory (agent_memories.id) the jobs of this automation have. Both halves of an officer name the same one.';

-- An officer's memory takes the id of its worker, which its folder carries.
INSERT INTO agent_memories (id, project_id, name, path, content, blob_sha, commit_sha,
                            repository_id, branch, last_writer, created_by, created_at, updated_at)
SELECT w.id, w.project_id, w.officer, 'memory/officers/' || w.id::text || '/MEMORY.md',
       coalesce(m.content, ''), m.blob_sha, m.commit_sha, m.repository_id, m.branch,
       m.last_writer, w.owner_id, w.created_at, coalesce(m.updated_at, w.created_at)
FROM automations w
LEFT JOIN officer_memories m ON m.worker_id = w.id
WHERE w.officer_role = 'worker' AND w.project_id IS NOT NULL
ON CONFLICT DO NOTHING;

UPDATE automations a
SET memory_id = w.id
FROM automations w
WHERE a.officer IS NOT NULL AND a.memory_id IS NULL
  AND w.officer_role = 'worker' AND w.project_id = a.project_id AND w.officer = a.officer;

-- A person without a personal project of their own has nowhere to keep a
-- file. Their row stays in the old table.
INSERT INTO agent_memories (project_id, user_id, name, path, content, blob_sha, commit_sha,
                            repository_id, branch, last_writer, created_by, updated_at)
SELECT p.id, u.id, 'Personal', 'memory/MEMORY.md', m.content, m.blob_sha, m.commit_sha,
       m.repository_id, m.branch, m.last_writer, u.id, m.updated_at
FROM user_memories m
JOIN users u ON u.id = m.user_id
JOIN projects p ON p.id = u.default_project_id AND p.is_default
WHERE m.content <> '' OR m.blob_sha IS NOT NULL
ON CONFLICT DO NOTHING;

UPDATE users u SET personal_memory_paused = true
FROM user_memories m
WHERE m.user_id = u.id AND m.paused AND NOT u.personal_memory_paused;

COMMIT;
