-- migration:     0584_datasource_tool_name.sql
-- description:   A connector's name for the agent (knowledge-base/knowledge/
--                features/connector_names_per_project.md, owner decisions
--                2026-12-02). datasources.tool_name is optional and NOT
--                unique: the agent is told tool_name, else name, so one
--                account can hold graph-c01 … graph-c40 that each reach their
--                job as "graph" (mcp__graph__…). The account's own name and
--                its unique index (name, type, owner) are unchanged. NULL
--                for every existing row, so this migration changes nothing a
--                job sees. The CHECK (lower case, a letter first, single - or
--                _ between letters and digits, at most 16 characters, so the
--                MCP slug is the name with - shown as _) is added NOT VALID
--                and validated by 0585 (squawk's split rule).
-- depends-on:    0583_model_selection_helper_backfill.sql
-- expected:      < 1s. A nullable column without a default (no rewrite).
-- locks:         ACCESS EXCLUSIVE on datasources for the ADD COLUMN and the
--                NOT VALID CHECK (catalog-only changes).
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
SET LOCAL idle_in_transaction_session_timeout = '1min';

ALTER TABLE public.datasources
    ADD COLUMN IF NOT EXISTS tool_name TEXT;

ALTER TABLE public.datasources
    ADD CONSTRAINT datasources_tool_name_check
    CHECK (
        tool_name IS NULL
        OR (
            length(tool_name) <= 16
            AND tool_name ~ '^[a-z][a-z0-9]*([_-][a-z0-9]+)*$'
        )
    ) NOT VALID;

COMMENT ON COLUMN public.datasources.tool_name IS
    'Name the agent sees (optional, not unique): delivered instead of name, so it names the MCP tools and the README line. NULL = name.';

COMMIT;
