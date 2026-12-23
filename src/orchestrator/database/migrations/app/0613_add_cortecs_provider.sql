-- migration:     0613_add_cortecs_provider.sql
-- description:   Make 'cortecs' a system LLM provider (cortecs.ai, the European
--                LLM router; OpenAI-compatible API, see
--                shared.runtime.core.loader._create_cortecs_llm). Widens the
--                valid-provider CHECK on system_api_keys; until this lands an
--                INSERT of a cortecs key row is rejected.
-- depends-on:    0612_session_submissions.sql
-- expected:      < 1s. One constraint swap (DROP + ADD); the new constraint
--                lands NOT VALID and 0614 validates it. The new set is a strict
--                superset of the old one.
-- locks:         ACCESS EXCLUSIVE on system_api_keys briefly (a small table).
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '2s';
SET LOCAL statement_timeout                   = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

-- One transaction: no row can be written between the DROP and the ADD.
ALTER TABLE system_api_keys DROP CONSTRAINT IF EXISTS valid_system_api_key_provider;
ALTER TABLE system_api_keys ADD CONSTRAINT valid_system_api_key_provider
    CHECK (provider IN ('openai', 'anthropic', 'google', 'groq', 'openrouter', 'mistral', 'cortecs', 'vision')) NOT VALID;

COMMIT;
