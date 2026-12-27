-- migration:     0639_mcp_tool_selection.sql
-- description:   Connector-wide MCP selection, independent of sharing and driver config.
-- depends-on:    0638_scheduled_jobs.sql
-- expected:      One pass over datasources.
-- locks:         SHARE ROW EXCLUSIVE on datasources while installing the trigger.
-- transactional: yes
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '15min';
SET LOCAL idle_in_transaction_session_timeout = '5min';
SET LOCAL timezone = 'UTC';

CREATE TABLE public.mcp_tool_selections (
    connector_id uuid PRIMARY KEY REFERENCES public.datasources(id) ON DELETE CASCADE,
    mode text NOT NULL DEFAULT 'all' CHECK (mode IN ('all', 'selected')),
    names text[] NOT NULL DEFAULT '{}',
    revision bigint NOT NULL DEFAULT 1 CHECK (revision BETWEEN 1 AND 9007199254740991),
    CHECK (mode = 'selected' OR cardinality(names) = 0),
    CHECK (array_position(names, NULL) IS NULL AND cardinality(names) <= 4096)
);

-- Include every insertion path, including seeds and connectors whose driver is
-- temporarily uninstalled. Only MCP drivers expose or consume this row.
CREATE FUNCTION public.create_mcp_tool_selection() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO public.mcp_tool_selections (connector_id) VALUES (NEW.id);
    RETURN NEW;
END $$;
CREATE TRIGGER create_mcp_tool_selection AFTER INSERT ON public.datasources
    FOR EACH ROW EXECUTE FUNCTION public.create_mcp_tool_selection();

INSERT INTO public.mcp_tool_selections (connector_id) SELECT id FROM public.datasources;

CREATE FUNCTION public.mcp_tool_selection(uuid) RETURNS jsonb
LANGUAGE sql STABLE STRICT AS $$
    SELECT jsonb_build_object('mode', mode, 'names', names, 'revision', revision)
      FROM public.mcp_tool_selections WHERE connector_id = $1
$$;
-- Neither a datasource nor an execution lease. The front must present both
-- independent tokens. A crashed editor request loses all authority on expiry.
CREATE TABLE public.mcp_catalog_grants (
    id uuid PRIMARY KEY,
    editor_id uuid NOT NULL REFERENCES public.users(id) ON DELETE CASCADE,
    identity_hash bytea NOT NULL UNIQUE,
    grant_hash bytea NOT NULL UNIQUE,
    driver text NOT NULL,
    image_digest text NOT NULL,
    snapshot text NOT NULL,
    credential text NOT NULL,
    expires_at timestamptz NOT NULL DEFAULT (now() + interval '120 seconds')
);
COMMIT;
