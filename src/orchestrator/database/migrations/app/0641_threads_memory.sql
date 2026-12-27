-- migration:     0641_threads_memory.sql
-- description:   The memory a session was started with
--                (knowledge-base/knowledge/features/memory_connector.md §4.3).
--                Written when the session is made, like its network, and at
--                most taken away later. A talk with an officer that exists
--                gets the officer's memory.
-- depends-on:    0640_agent_memories.sql
-- expected:      < 1s, nullable column; touches only talks with officers.
-- locks:         ACCESS EXCLUSIVE on threads briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE threads ADD COLUMN IF NOT EXISTS memory_id uuid;
COMMENT ON COLUMN threads.memory_id IS
    'The memory (agent_memories.id) this session was started with. NULL: none picked.';

UPDATE threads t
SET memory_id = m.id
FROM agent_memories m
WHERE t.memory_id IS NULL AND t.metadata ? 'officer_talk'
  AND m.project_id = t.project_id
  AND m.id::text = t.metadata #>> '{officer_talk,automation_id}';

COMMIT;
