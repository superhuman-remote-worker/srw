-- migration:     0576_user_memory.sql
-- description:   The mirror of each user's personal memory note
--                (knowledge-base/knowledge/features/personal_memory.md §4.1).
--                The note itself is memory/MEMORY.md in the user's personal
--                vault, and git is its source of truth; this row is a
--                projection of the file for reading (sessions and the page
--                read it, no turn waits for the forge), plus the user's pause
--                switch. blob_sha is the version a page edit sends back and
--                the token every mirror write is conditional on; commit_sha
--                and repository_id/branch let recovery tell a file changed in
--                the forge (git wins) from a repository that lost history
--                (the mirror wins). No revisions table: the file's git log is
--                the history.
-- depends-on:    0575_vm_thread_end_after_idle_wake.sql
-- expected:      < 1s. Creates one empty table.
-- locks:         SHARE ROW EXCLUSIVE on users for the foreign key, briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

CREATE TABLE IF NOT EXISTS user_memories (
    user_id uuid PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    content text NOT NULL DEFAULT '',
    blob_sha text,
    commit_sha text,
    repository_id uuid,
    branch text,
    paused boolean NOT NULL DEFAULT false,
    last_writer text,
    updated_at timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE user_memories IS
    'Mirror of memory/MEMORY.md in each user''s personal vault (git is the source of truth), plus the user''s pause switch. See features/personal_memory.md §4.1.';
COMMENT ON COLUMN user_memories.blob_sha IS
    'Git blob id of the file this content came from; every mirror write is conditional on it.';
COMMENT ON COLUMN user_memories.commit_sha IS
    'Commit that last changed the file, as of this content. Recovery asks the forge whether it still exists.';
COMMENT ON COLUMN user_memories.repository_id IS
    'project_repositories.id of the vault the content was written to or read from.';
COMMENT ON COLUMN user_memories.last_writer IS
    'agent, review, user or system: who caused the last change.';

COMMIT;
