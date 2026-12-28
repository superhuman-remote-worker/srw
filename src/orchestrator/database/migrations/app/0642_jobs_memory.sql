-- migration:     0642_jobs_memory.sql
-- description:   The memory a job was started with
--                (knowledge-base/knowledge/features/memory_connector.md §4.3).
--                Written when the job is made and never changed. Jobs of an
--                officer that can still run get the officer's memory: those
--                under way, and those that failed or were cancelled, which a
--                person may resume.
-- depends-on:    0641_threads_memory.sql
-- expected:      < 1s, nullable column; touches only officer jobs that are not completed.
-- locks:         ACCESS EXCLUSIVE on jobs briefly.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE jobs ADD COLUMN IF NOT EXISTS memory_id uuid;
COMMENT ON COLUMN jobs.memory_id IS
    'The memory (agent_memories.id) this job was started with. NULL: a nameless worker.';

UPDATE jobs j
SET memory_id = a.memory_id
FROM automations a
WHERE a.id = j.automation_id AND a.memory_id IS NOT NULL AND j.memory_id IS NULL
  AND j.officer_role IS NOT NULL
  AND j.status <> 'completed';

COMMIT;
