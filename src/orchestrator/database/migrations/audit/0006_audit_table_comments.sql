-- migration:     0006_audit_table_comments.sql
-- description:   Bring the llm_requests, agent_audit and chat_history comments
--                up to date. Nothing deletes audit rows automatically (owner
--                decision 2026-07-02: retention is manual and export-first,
--                services/audit_partitions.py::retire_partitions), so the
--                "90-day" / "365-day retention" claims go; the call_type,
--                step_type and agent_type lists follow today's writers; the
--                readers include the run record. The comments in 0001 are
--                frozen; COMMENT ON is the live record.
-- depends-on:    0005_usage_events_project_ts_idx.sql
-- expected:      < 1s. Catalog-only (COMMENT ON), no rewrite.
-- locks:         ShareUpdateExclusiveLock on the three parents, one at a
--                time. It does not conflict with the writers' INSERTs
--                (RowExclusiveLock), so waiting behind a partition attach or a
--                parent ANALYZE holds up nothing but this migration.
-- transactional: yes

BEGIN;
SET LOCAL lock_timeout                        = '1min';
SET LOCAL statement_timeout                   = '5min';
SET LOCAL idle_in_transaction_session_timeout = '5min';

COMMENT ON TABLE llm_requests IS
    'Full LLM request/response archive, one row per model call, under the '
    'job id (a session''s calls under its thread id). Written by the agent''s '
    'LLMArchiver only. Read by /api/requests/{id} and '
    '/api/jobs/{id}/llm-requests (AuditStore), the usage ledger '
    '(services/audit_usage.py), the bench (services/bench.py) and the run '
    'record (AuditStore.read_model_inputs_strict). Monthly partitions. '
    'Nothing deletes rows automatically: retention is manual and '
    'export-first (services/audit_partitions.py::retire_partitions).';
COMMENT ON COLUMN llm_requests.agent_type IS
    'Who made the call, not a pod identity: the agent''s config.agent_id '
    '(e.g. "universal") for a job''s own, auxiliary and subagent calls; '
    '"persistent" for a session''s calls (job_id is then the thread id); '
    '"vision" and "transcription" for the media helpers. There is no '
    'agent_id column because the writer has no such field.';
COMMENT ON COLUMN llm_requests.call_type IS
    'Open set. Written today: main (the job''s or session''s own model '
    'turns, every failed try and every reply a guard dropped included; see '
    'metadata), subagent (a delegate_agent child, under its parent''s job or '
    'thread id; auxiliary_metadata.subagent_id names the child), '
    'summarization, memory_extraction, knowledge_curation, '
    'knowledge_assembly, citation_verification, auxiliary (any other '
    'auxiliary task), vision, transcription, image_generation. '
    'memory_assembly appears on older rows only.';
COMMENT ON COLUMN llm_requests.request IS
    'Full untruncated request: {messages:[...], message_count, tools?, '
    'tool_count?, model_kwargs?, wire?}. messages[0] is the system message '
    'on main rows; tools are the provider-format schemas bound for the '
    'call; model_kwargs holds temperature, model_name and max_tokens; wire '
    'has one record per HTTP request sent (params as sent, body bytes and '
    'sha256, never a header), on OpenAI-compatible transports only. '
    'Dominates row size — LZ4 TOAST.';
COMMENT ON COLUMN llm_requests.metadata IS
    'status = error (a try that raised; error {type, message}, response '
    'empty) or rejected (a reply a guard dropped; rejected.reason). No '
    'status: the reply was used. Also the caller''s own fields.';

COMMENT ON TABLE agent_audit IS
    'Append-only agent step trace (tool calls, LLM calls, checks, errors, '
    'phase transitions, memory ops, audit receipts). Two-phase calls = two '
    'rows (pre/post) correlated by pre_id; one LOGICAL step per pre row. '
    'Read by /api/jobs/{id}/audit and the other AuditStore readers, and by '
    'the run record (audit_receipt rows). Monthly partitions. Nothing '
    'deletes rows automatically: retention is manual and export-first. '
    'NEVER UPDATE rows here and NEVER add a GIN index on payload (see the '
    'header of migration 0001).';
COMMENT ON COLUMN agent_audit.step_type IS
    'Open set. Written today: initialize, llm, tool, check, warning, error, '
    'toolcall_recovered, phase_transition, phase_complete, feedback_resume, '
    'memory_inject, memory_dedup, memory_store, memory_retrieve, '
    'memory_verdict, memory_prefetch, memory_pipeline_degraded, '
    'memory_unavailable, knowledge_inject, kb_unavailable, claim_timing (a '
    'stateless lease''s claim, written when the lease ends, stamped with the '
    'claim time), audit_receipt (one per process piece of a job: what the '
    'writer wrote, replayed and dropped; sessions write none, and no '
    'receipt means unknown).';
COMMENT ON COLUMN agent_audit.request_id IS
    'Soft reference to llm_requests.id (set on llm post rows; surfaced to '
    'the wire inside payload.llm.request_id). DELIBERATELY NOT A FOREIGN '
    'KEY: partitioned-to-partitioned FKs would keep one table''s old '
    'partitions from being detached while another still references them '
    '(retention is manual and need not match across tables), SHARE-lock the '
    'referencing tables during detach, and ride the same bug-ridden code '
    'path as pre_id above. NULL when the writer dropped that row; an id '
    'whose row was removed by hand dangles by design — treat as opaque '
    'correlation ids (GitLab loose-FK / TimescaleDB norm for log stores).';

COMMENT ON TABLE chat_history IS
    'Conversational delta per main-loop LLM turn: inputs since the last AI '
    'message + the response, with previews. Monthly partitions. Nothing '
    'deletes rows automatically: retention is manual and export-first.';
COMMENT ON COLUMN chat_history.request_id IS
    'Soft reference to llm_requests.id (no FK — see '
    'agent_audit.request_id). NULL when the writer dropped that row; '
    'dangles only when that row was removed by hand.';

COMMIT;
