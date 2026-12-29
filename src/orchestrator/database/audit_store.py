"""Async reader for the Postgres audit store (the cockpit-facing surface).

Counterpart to the agent's :class:`~agent.database.audit_writer.SyncAuditWriter`.
Emits the exact wire shape the audit endpoints and cockpit consume, so the read
path stays fixed and endpoint/cockpit code is unchanged.

Design: ``knowledge-base/knowledge/features/postgres_audit_store_implementation.md`` §5. The two
load-bearing translations:
- **Logical-row stitch (D3):** ``agent_audit`` is append-only (pre row at
  dispatch, post row at completion). Every read returns ONE row per ``pre`` row
  with the latest ``post`` merged in via ``LEFT JOIN LATERAL`` + a two-level
  ``jsonb`` merge, so counts / ``step_number`` / wire shape stay stable and the
  cockpit needs no collapse logic.
- **step_number (D10):** synthesized with ``ROW_NUMBER()`` over ALL pre rows of
  the job, *then* filtered — the wire contract exposes a global step_number
  under a filter (a set of ``AuditKind``, or one ``FilterCategory``), so
  numbering the filtered subset would be wrong.

Degraded behavior: ``is_available`` changes on connect/disconnect only (at
startup, or later through ``connect_when_reachable``), and an unavailable store
reads as empty. A query that fails on an available store raises
``AuditReadError`` (503 at the routes), except in the reads that only decorate
another answer: the counts, the time range, the claim timings, the graph tool
calls and the cache version.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Dict,
    List,
    Literal,
    Optional,
    Sequence,
    Tuple,
    Union,
)

import asyncpg

from shared.db_url import build_postgres_url
from orchestrator.security.config_redaction import redact_public_config_override
from shared.runtime_actor import audit_metadata_payload

if TYPE_CHECKING:
    from orchestrator.database.postgres import PostgresDB

logger = logging.getLogger(__name__)


def _to_iso_utc(timestamp: Any) -> str:
    """Datetime -> ISO string with a UTC 'Z' suffix.

    Naive datetimes are assumed UTC (isoformat + 'Z', microseconds); tz-aware
    values (what asyncpg returns) are converted to UTC and rendered to
    millisecond precision + 'Z' — matching the legacy reader's output.
    """
    if hasattr(timestamp, "isoformat"):
        if hasattr(timestamp, "tzinfo") and timestamp.tzinfo is None:
            return timestamp.isoformat() + "Z"
        elif hasattr(timestamp, "astimezone"):
            utc_dt = timestamp.astimezone(timezone.utc)
            return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        return timestamp.isoformat()
    return str(timestamp)


def _normalize_token_usage(token_usage: Any, usage_metadata: Any) -> Dict[str, Any]:
    """Token counts in Chat Completions keys, whichever home they were born in.

    Responses-API rows (codex/gpt-5.x) carry ``token_usage = {}`` — their counts
    live only in LangChain's normalized ``usage_metadata`` — so re-key that as
    the fallback; otherwise every codex request lists as ``tokens=[?/?/?]``.
    """
    if isinstance(token_usage, dict) and token_usage:
        return token_usage
    if isinstance(usage_metadata, dict) and usage_metadata:
        return {
            k: usage_metadata[src]
            for k, src in (
                ("prompt_tokens", "input_tokens"),
                ("completion_tokens", "output_tokens"),
                ("total_tokens", "total_tokens"),
            )
            if usage_metadata.get(src) is not None
        }
    return {}


# The kinds a job's audit rows are read by. A row's step type gives it one of
# them, and a tool call that failed is an "error" as well as a "tool":
#   llm     model calls
#   tool    tool calls
#   memory  what memory and the knowledge base did around a model call
#           (memory_* steps, knowledge_inject, kb_unavailable)
#   error   error and warning steps, and tool calls whose result says they failed
#   system  every other step: start, phase changes, checks, receipts
AuditKind = Literal["llm", "tool", "memory", "system", "error"]
AUDIT_KINDS: tuple[str, ...] = ("llm", "tool", "memory", "system", "error")

# The one-category filter of older callers (the MCP tools), as kinds.
FILTER_MAPPINGS: Dict[str, List[str]] = {
    "all": [],
    "messages": ["llm"],
    "tools": ["tool"],
    "errors": ["error"],
}
FilterCategory = Literal["all", "messages", "tools", "errors"]

# Step types by kind, as SQL over the pre row ``f``.
_MEMORY_STEP_SQL = (
    "(starts_with(f.step_type, 'memory_')"
    " OR f.step_type IN ('knowledge_inject', 'kb_unavailable'))"
)
_ERROR_STEP_SQL = "f.step_type IN ('error', 'warning')"
# A tool call writes its outcome in its post row; the newest one is the row
# the stitch shows. A call that still runs has none and has not failed.
_FAILED_TOOL_SQL = """(f.step_type = 'tool' AND (
    SELECT post.payload->'tool'->>'success' FROM agent_audit post
    WHERE post.pre_id = f.id AND post.event_phase = 'post'
    ORDER BY post.id DESC LIMIT 1) = 'false')"""
_SYSTEM_STEP_SQL = (
    "NOT (f.step_type IN ('llm', 'tool', 'error', 'warning') OR "
    + _MEMORY_STEP_SQL
    + ")"
)


def _audit_filter(
    args: List[Any],
    kinds: Optional[Sequence[str]],
    tool_names: Optional[Sequence[str]] = None,
    tool_names_except: Optional[Sequence[str]] = None,
) -> Optional[str]:
    """The WHERE term for a set of kinds; appends its values to ``args``.

    A row passes when it is of one of ``kinds`` (``None``: every kind).
    ``tool_names`` and ``tool_names_except`` narrow the ``tool`` kind to calls
    of the named tools, or of every tool but those. They do not narrow
    ``error``: a failed call is listed with the errors whatever its tool.
    Returns ``None`` when every row passes, so an unfiltered read stays the
    plain one.
    """
    wanted = set(AUDIT_KINDS if kinds is None else kinds)
    only = [str(name) for name in tool_names or []]
    never = [str(name) for name in tool_names_except or []]
    narrowed = tool_names is not None or bool(never)
    if wanted.issuperset(AUDIT_KINDS) and not narrowed:
        return None

    terms: List[str] = []
    if "llm" in wanted:
        terms.append("f.step_type = 'llm'")
    if "tool" in wanted:
        tool = "f.step_type = 'tool'"
        if tool_names is not None:
            args.append(only)
            tool += f" AND f.payload->'tool'->>'name' = ANY(${len(args)})"
        if never:
            args.append(never)
            tool += f" AND NOT (COALESCE(f.payload->'tool'->>'name', '') = ANY(${len(args)}))"
        terms.append(f"({tool})")
    if "memory" in wanted:
        terms.append(_MEMORY_STEP_SQL)
    if "error" in wanted:
        terms.append(_ERROR_STEP_SQL)
        # Every tool call is already in: no need to look at its outcome.
        if "tool" not in wanted or narrowed:
            terms.append(_FAILED_TOOL_SQL)
    if "system" in wanted:
        terms.append(_SYSTEM_STEP_SQL)
    return "(" + " OR ".join(terms) + ")" if terms else "FALSE"


# Cypher tool names that produce graph deltas (current + legacy).
GRAPH_TOOL_NAMES = ["cypher_query", "cypher_execute", "execute_cypher_query"]

# A job's last activity: the newest timestamp among its newest pre rows by id,
# never later than the database clock. The newest row by id is not always the
# newest step: a stateless lease's ``claim_timing`` row is written when the
# lease ends but stamped with the claim time, an ``audit_receipt`` row lands
# at batch end, and rows replayed after an audit-store outage arrive late.
# The window keeps the read on the ``(job_id, id)`` index; a whole-job maximum
# would read every pre row. The cap absorbs an agent clock ahead of the
# database (pre rows carry the agent's clock). No rows: no row, so NULL.
_AUDIT_TAIL_ROWS = 50
_LAST_ACTIVITY_SQL = f"""
    SELECT LEAST(max(tail.timestamp), now()) FROM (
        SELECT timestamp FROM agent_audit
        WHERE job_id=$1::uuid AND event_phase='pre'
        ORDER BY id DESC LIMIT {_AUDIT_TAIL_ROWS}
    ) AS tail
    HAVING count(*) > 0
"""


async def _init_connection(conn: asyncpg.Connection) -> None:
    """Text JSONB codec: payload/request/response/metrics come back as dicts."""
    await conn.set_type_codec(
        "jsonb",
        encoder=json.dumps,
        decoder=json.loads,
        schema="pg_catalog",
        format="text",
    )


# Logical-row SELECT building blocks. ``_STITCH_CORE`` numbers all pre rows (for
# step_number), overlays the latest post row, and merges payloads two levels deep
# (jsonb || is shallow, so the 'tool'/'llm' subobjects are re-merged explicitly).
# ``_STITCH_LEAN`` is the list/timeline projection: identical column shape (so the
# same ``_audit_row_to_doc`` handles both) but NULLs the boot-only ``metadata``
# blob (never rendered) and drops the expand-only heavy payload sub-keys (tool
# arguments, error traceback, state snapshot) so a page stays small even when a
# step wrote a big file or a long stack trace; the detail view fetches the full
# row via ``get_audit_step``. Composed from shared parts so the two can't drift.
# Callers append WHERE/ORDER/OFFSET/LIMIT referencing alias ``f``; $1 is job_id.
_STITCH_NUMBERED = """
WITH numbered AS (
    SELECT a.*, ROW_NUMBER() OVER (ORDER BY a.id) AS step_number
    FROM agent_audit a
    WHERE a.job_id = $1::uuid AND a.event_phase = 'pre'
)"""

_STITCH_MERGED_PAYLOAD = """(
         f.payload || COALESCE(p.payload, '{}'::jsonb)
         || CASE WHEN p.payload ? 'tool'
                 THEN jsonb_build_object(
                     'tool', COALESCE(f.payload->'tool', '{}'::jsonb) || (p.payload->'tool'))
                 ELSE '{}'::jsonb END
         || CASE WHEN p.payload ? 'llm'
                 THEN jsonb_build_object(
                     'llm', COALESCE(f.payload->'llm', '{}'::jsonb) || (p.payload->'llm'))
                 ELSE '{}'::jsonb END
       )"""

_STITCH_FROM = """
FROM numbered f
LEFT JOIN LATERAL (
    SELECT post.payload, post.latency_ms
    FROM agent_audit post
    WHERE post.pre_id = f.id AND post.event_phase = 'post'
    ORDER BY post.id DESC LIMIT 1
) p ON TRUE
"""

_STITCH_CORE = f"""{_STITCH_NUMBERED}
SELECT f.id, f.job_id, f.agent_type, f.iteration, f.step_type, f.node_name,
       f.phase, f.phase_number, f.timestamp, f.metadata, f.step_number,
       COALESCE(p.latency_ms, f.latency_ms) AS latency_ms,
       {_STITCH_MERGED_PAYLOAD} AS payload
{_STITCH_FROM}"""

# List/timeline projection: no metadata, heavy expand-only sub-keys removed.
_STITCH_LEAN = f"""{_STITCH_NUMBERED}
SELECT f.id, f.job_id, f.agent_type, f.iteration, f.step_type, f.node_name,
       f.phase, f.phase_number, f.timestamp, NULL::jsonb AS metadata, f.step_number,
       COALESCE(p.latency_ms, f.latency_ms) AS latency_ms,
       {_STITCH_MERGED_PAYLOAD} #- '{{state}}' #- '{{tool,arguments}}' #- '{{error,traceback}}' AS payload
{_STITCH_FROM}"""


def _public_metadata(metadata: Any) -> Optional[Dict[str, Any]]:
    """A row's metadata as a reader sees it. Rows written before the archiver
    left the job's configuration out carry a copy of it; that copy goes by the
    job API's policy."""
    metadata = audit_metadata_payload(metadata)
    if not metadata:
        return metadata
    return {
        key: redact_public_config_override(value)
        if key in ("config_override", "resolved_config")
        else value
        for key, value in metadata.items()
    }


def _audit_row_to_doc(r: asyncpg.Record) -> Dict[str, Any]:
    """Stitched agent_audit row -> wire doc.

    The merged ``payload`` is splatted over the row LAST (a dict ``update``) —
    including the documented ``phase_complete`` quirk where ``payload.phase``
    (an object) shadows the ``phase`` column.
    ``event_phase`` / ``pre_id`` / the hard ``request_id`` are never on the wire.

    One key the payload may not replace: ``id``. It is the row's id, an
    integer, which the id cursor (``after_id`` / ``before_id``) and
    ``get_audit_step`` are asked with. A ``memory_store`` step writes the
    stored memory's id under that name; such a row keeps its own id and
    carries the memory's as ``memory_id``.
    """
    doc: Dict[str, Any] = {
        "id": r["id"],
        "job_id": str(r["job_id"]),
        "agent_type": r["agent_type"],
        "iteration": r["iteration"],
        "step_type": r["step_type"],
        "node_name": r["node_name"],
        "step_number": r["step_number"],
        "timestamp": r["timestamp"],
    }
    if r["phase"] is not None:
        doc["phase"] = r["phase"]
    if r["phase_number"] is not None:
        doc["phase_number"] = r["phase_number"]
    if r["latency_ms"] is not None:
        doc["latency_ms"] = r["latency_ms"]
    if r["metadata"] is not None:
        doc["metadata"] = r["metadata"]
    payload = r["payload"]
    if isinstance(payload, dict):
        doc.update(payload)
        if "id" in payload:
            doc["id"] = r["id"]
            doc.setdefault("memory_id", payload["id"])
    # Keep payload-shadow precedence, then redact the final metadata projection.
    if "metadata" in doc:
        doc["metadata"] = _public_metadata(doc["metadata"])
    return doc


def _lean_chat_element(el: Any) -> Any:
    """Strip a full ``content`` body from one inputs/response/reasoning element.

    Keeps ``content_preview`` and marks the element ``truncated`` (+ ``chars``)
    so the UI knows a detail fetch has more. Elements whose content already
    equals the preview pass through unchanged.
    """
    if not isinstance(el, dict):
        return el
    content = el.get("content")
    preview = el.get("content_preview")
    if isinstance(content, str) and isinstance(preview, str) and content != preview:
        el = {k: v for k, v in el.items() if k != "content"}
        el["truncated"] = True
        el.setdefault("chars", len(content))
    return el


def _lean_chat_doc(doc: Dict[str, Any]) -> Dict[str, Any]:
    """chat_history doc -> lean listing projection (previews only).

    Drops full message bodies from ``inputs`` (including the full copies on
    ``context`` change turns), ``response.content``, per-tool-call ``args``,
    and ``reasoning.content``; :meth:`AuditStore.get_chat_entry` serves the
    complete doc on demand. Pure + non-mutating so it's unit-testable and safe
    on shared row dicts.
    """
    doc = dict(doc)
    inputs = doc.get("inputs")
    if isinstance(inputs, list):
        doc["inputs"] = [_lean_chat_element(el) for el in inputs]
    response = doc.get("response")
    if isinstance(response, dict):
        response = _lean_chat_element(response)
        tool_calls = response.get("tool_calls")
        if isinstance(tool_calls, list):
            lean_tcs = []
            for tc in tool_calls:
                if isinstance(tc, dict) and "args" in tc:
                    tc = {k: v for k, v in tc.items() if k != "args"}
                    tc["args_truncated"] = True
                lean_tcs.append(tc)
            response = dict(response)
            response["tool_calls"] = lean_tcs
        doc["response"] = response
    reasoning = doc.get("reasoning")
    if isinstance(reasoning, dict):
        doc["reasoning"] = _lean_chat_element(reasoning)
    return doc


def _keyset_bounds(
    column: str,
    args: List[Any],
    after_id: Optional[int],
    before_id: Optional[int],
) -> List[str]:
    """WHERE terms for the exclusive id bounds; appends their values to ``args``."""
    terms: List[str] = []
    if after_id is not None:
        args.append(int(after_id))
        terms.append(f"{column} > ${len(args)}")
    if before_id is not None:
        args.append(int(before_id))
        terms.append(f"{column} < ${len(args)}")
    return terms


# -- run record: what the model received, read strictly ------------------------
#
# The readers above turn every failure into "nothing there", which is right for
# the debug views and wrong for a record someone cites: a store that is down
# must not read as a job that made no calls. The ``*_strict`` family below
# tells three states apart. No store configured raises ``AuditStoreOff`` (the
# operator's choice: model inputs were never recorded). A configured store that
# is not connected, or a query that fails, raises ``AuditReadError`` (a passing
# state: serve nothing rather than a record that says less than the store
# holds). A store that answers returns what it holds, which may be no rows.


class AuditStoreOff(Exception):
    """No audit store is configured, so nothing about model calls was recorded."""


class AuditReadError(RuntimeError):
    """The audit store is configured but could not be read (down, or a query failed)."""


# What a failed read raises: server errors, a connection the client lost, the
# network, and the pool's command timeout. Anything else is a bug in this
# module and stays itself.
_STRICT_READ_FAILURES = (
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    OSError,
    asyncio.TimeoutError,
)


def _raise_failed_read(read: str, exc: Exception) -> None:
    """Raise ``AuditReadError`` for a read that failed.

    Returns for a value PostgreSQL cannot take, such as an id that is no UUID or
    an offset past bigint: it names no row, so the caller answers as for one that
    does not exist. asyncpg refuses it before the query is sent, so that
    ``DataError`` has no severity from the server.
    """
    logger.warning(f"{read} failed: {exc}")
    if not (isinstance(exc, asyncpg.DataError) and exc.severity is None):
        raise AuditReadError(f"audit store read failed: {exc}") from exc


#: The date line SRW puts in every system message starts with this
#: (``shared.runtime.core.loader.current_date_line``), and ``with_current_date``
#: rewrites the first line that starts with it. That line is the only text that
#: changes from day to day, so a reader masks it to see whether the rest changed.
CURRENT_DATE_PREFIX = "Current date:"
#: The masked date line.
CURRENT_DATE_MASK = "Current date: <date>"
#: How far before a work's creation its audit reads start. The bound lets the
#: planner skip the monthly partitions before the work; rows carry the agent's
#: clock, which may run behind the orchestrator's database, so the margin is
#: generous (with monthly partitions it costs nothing but at a month boundary).
AUDIT_READ_MARGIN = timedelta(hours=1)


def audit_read_since(created_at: datetime) -> datetime:
    """The ``since`` bound for the strict reads of a work created at ``created_at``."""
    if created_at.tzinfo is None:
        created_at = created_at.replace(tzinfo=timezone.utc)
    return created_at - AUDIT_READ_MARGIN


def mask_current_date(text: str) -> Tuple[str, Optional[str]]:
    """``text`` with its date line masked, and what that line said.

    Mirrors ``with_current_date``: the FIRST line that starts with
    ``Current date:`` is the date line (a session prompt has text after it).
    Returns the masked text and the line's text after the prefix (e.g.
    ``"2026-12-03 (Thursday, UTC)"``), or ``(text, None)`` without such a
    line. The SQL in ``_MAIN_VARIANTS_SQL`` masks the same way.
    """
    lines = text.split("\n")
    for index, line in enumerate(lines):
        if line.startswith(CURRENT_DATE_PREFIX):
            lines[index] = CURRENT_DATE_MASK
            return "\n".join(lines), line[len(CURRENT_DATE_PREFIX) :].strip()
    return text, None


def _system_content(message: Any) -> Any:
    """The content of an archived first message when it is the system message.

    The archiver stores LangChain messages as ``{type, role, content}``
    (``archiver._message_to_dict``) with the content joined to a string.
    """
    if not isinstance(message, dict):
        return None
    if message.get("role") != "system" and message.get("type") != "SystemMessage":
        return None
    return message.get("content")


def _call_status(status: Optional[str]) -> str:
    """``metadata.status`` of an ``llm_requests`` row: absent means the call
    was answered and used (``archive``); ``error`` and ``rejected`` are
    written by ``archive_error`` and ``archive(rejected=...)``."""
    return status if status else "ok"


def _work_uuid(work_id: Union[str, uuid.UUID]) -> uuid.UUID:
    """A job or thread id. Not a UUID is the caller's bug, not an empty work."""
    return work_id if isinstance(work_id, uuid.UUID) else uuid.UUID(str(work_id))


def _utc(since: Optional[datetime]) -> Optional[datetime]:
    if since is not None and since.tzinfo is None:
        return since.replace(tzinfo=timezone.utc)
    return since


def _since_sql(column: str, bounded: bool) -> str:
    """The lower time bound as SQL text, or nothing. Written into the query
    rather than as ``($2 IS NULL OR ...)`` so the bound prunes partitions
    whatever plan the statement gets."""
    return f" AND {column} >= $2::timestamptz" if bounded else ""


# Every ``request -> ...`` decompresses the whole stored request (the
# conversation so far), so each part is taken out once, in a lateral subquery
# that ``OFFSET 0`` keeps the planner from inlining, and every later operator
# works on that small value. Spelling ``request -> 'messages' -> 0`` in each
# operator would decompress the request once per operator, and
# ``jsonb_to_record`` copies the whole conversation; both measured slower.
_SYSTEM_TEXT_SQL = """CASE WHEN e.first_message ->> 'role' = 'system'
                     OR e.first_message ->> 'type' = 'SystemMessage'
                THEN e.first_message ->> 'content' END"""

# Every distinct (system message with its date line masked, tool list) pair of
# a work's main calls, in order of first appearance, with the number of calls
# that sent it and the date lines it was sent with. md5 only tells pairs apart
# and never leaves this query. With the flag ``n`` ``^`` matches after every
# newline and ``.`` never crosses one, and without ``g`` only the first match
# is replaced: ``mask_current_date`` in SQL.
_MAIN_VARIANTS_SQL = f"""
WITH keyed AS (
    SELECT r.id, r."timestamp" AS ts,
           md5(regexp_replace(s.system_text, '^Current date:.*',
                              'Current date: <date>', 'n')) AS system_key,
           (regexp_match(s.system_text, '^Current date:(.*)', 'n'))[1] AS date_text,
           md5(e.tools::text) AS tools_key
    FROM llm_requests r
    CROSS JOIN LATERAL (
        SELECT r.request -> 'messages' -> 0 AS first_message,
               r.request -> 'tools' AS tools
        OFFSET 0
    ) e
    CROSS JOIN LATERAL (SELECT {_SYSTEM_TEXT_SQL} AS system_text) s
    WHERE r.job_id = $1::uuid AND r.call_type = 'main'{{since}}
)
SELECT count(*) AS calls,
       (array_agg(id ORDER BY ts, id))[1] AS first_id,
       min(ts) AS first_at,
       max(ts) AS last_at,
       array_agg(date_text ORDER BY ts, id)
           FILTER (WHERE date_text IS NOT NULL) AS dates
FROM keyed
GROUP BY system_key, tools_key
ORDER BY first_at, first_id
"""

# The first subagent call of every subagent of a work (the child's own system
# message), with its number of calls. Rows without a subagent id group as one.
_SUBAGENT_FIRSTS_SQL = """
SELECT r.auxiliary_metadata ->> 'subagent_id' AS subagent_id,
       count(*) AS calls,
       (array_agg(r.id ORDER BY r."timestamp", r.id))[1] AS first_id,
       min(r."timestamp") AS first_at,
       max(r."timestamp") AS last_at
FROM llm_requests r
WHERE r.job_id = $1::uuid AND r.call_type = 'subagent'{since}
GROUP BY 1
ORDER BY first_at, first_id
"""

# The parts of chosen rows a record shows; ``first_message`` is
# ``request.messages[0]`` and ``wire_params`` is ``request.wire[0].params``.
# ``"timestamp" = ANY`` lets the planner skip the other partitions. These are
# a handful of rows (one per variant), so each part is read on its own.
_REQUEST_ROWS_SQL = """
SELECT r.id, r."timestamp" AS ts, r.model, r.agent_type,
       r.metadata ->> 'status' AS status,
       r.auxiliary_metadata ->> 'subagent_type' AS subagent_type,
       r.auxiliary_metadata ->> 'subagent_handle' AS subagent_handle,
       r.request -> 'messages' -> 0 AS first_message,
       r.request -> 'tools' AS tools,
       r.request -> 'model_kwargs' AS model_kwargs,
       r.request -> 'wire' -> 0 -> 'params' AS wire_params
FROM llm_requests r
WHERE r.job_id = $1::uuid
  AND r.id = ANY($2::bigint[])
  AND r."timestamp" = ANY($3::timestamptz[])
"""

# The model the provider says answered (``response.response_metadata
# .model_name``) per requested model, and the finish reasons, over the main
# calls that got a reply: a failed try (``status = 'error'``) has none, a
# rejected reply has one. One pass over the replies for both lists.
_RETURNED_MODELS_SQL = """
SELECT GROUPING(x.meta ->> 'finish_reason') = 1 AS is_model,
       r.model AS requested,
       x.meta ->> 'model_name' AS returned,
       x.meta ->> 'finish_reason' AS finish_reason,
       count(*) AS calls,
       min(r."timestamp") AS first_at
FROM llm_requests r
CROSS JOIN LATERAL (SELECT r.response -> 'response_metadata' AS meta OFFSET 0) x
WHERE r.job_id = $1::uuid AND r.call_type = 'main'{since}
  AND (r.metadata ->> 'status') IS DISTINCT FROM 'error'
GROUP BY GROUPING SETS ((r.model, x.meta ->> 'model_name'),
                        (x.meta ->> 'finish_reason'))
ORDER BY first_at, requested NULLS LAST, returned NULLS LAST,
         finish_reason NULLS LAST
"""

# Every row of the work by call type and status. A row written again after an
# outage (``metrics.audit_replayed``) may exist twice, so those are counted.
_CALL_COUNTS_SQL = """
SELECT r.call_type, r.metadata ->> 'status' AS status, count(*) AS calls,
       count(*) FILTER (WHERE r.metrics ->> 'audit_replayed' = 'true') AS replayed
FROM llm_requests r
WHERE r.job_id = $1::uuid{since}
GROUP BY 1, 2
ORDER BY 1, 2
"""

# One receipt per process piece of a job (``LLMArchiver.close_job_record``);
# on the ``(job_id, step_type, id)`` index of the pre rows.
_RECEIPTS_SQL = """
SELECT a.id, a."timestamp" AS ts, a.agent_type, a.payload
FROM agent_audit a
WHERE a.job_id = $1::uuid AND a.event_phase = 'pre'
  AND a.step_type = 'audit_receipt'{since}
ORDER BY a.id
"""


def _request_parts(row: asyncpg.Record) -> Dict[str, Any]:
    """The parts of a fetched row every model-input entry carries."""
    system, date = None, None
    content = _system_content(row["first_message"])
    if isinstance(content, str):
        system, date = mask_current_date(content)
    elif content is not None:
        # Not text: the SQL could not mask it either, so it is shown as stored.
        system = content
    return {
        "request_id": row["id"],
        "status": _call_status(row["status"]),
        "model": row["model"],
        "agent_type": row["agent_type"],
        "system_message": system,
        "date": date,
        "tools": row["tools"],
        "wire_params": row["wire_params"],
        "model_kwargs": row["model_kwargs"],
    }


async def _fetch_request_rows(
    conn: asyncpg.Connection,
    work: uuid.UUID,
    keys: Sequence[Tuple[int, datetime]],
) -> Dict[int, asyncpg.Record]:
    if not keys:
        return {}
    rows = await conn.fetch(
        _REQUEST_ROWS_SQL,
        work,
        [key[0] for key in keys],
        [key[1] for key in keys],
    )
    return {row["id"]: row for row in rows}


async def _read_main_variants(
    conn: asyncpg.Connection, work: uuid.UUID, since: Optional[datetime]
) -> List[Dict[str, Any]]:
    bound = [since] if since is not None else []
    groups = await conn.fetch(
        _MAIN_VARIANTS_SQL.format(since=_since_sql('r."timestamp"', since is not None)),
        work,
        *bound,
    )
    firsts = await _fetch_request_rows(
        conn, work, [(g["first_id"], g["first_at"]) for g in groups]
    )
    variants: List[Dict[str, Any]] = []
    for group in groups:
        row = firsts.get(group["first_id"])
        if row is None:  # pragma: no cover - same snapshot, same rows
            raise AuditReadError(
                f"llm_requests row {group['first_id']} vanished between two reads"
            )
        parts = _request_parts(row)
        parts.pop("date")
        dates: List[str] = []
        for raw in group["dates"] or []:
            date = raw.strip()
            if date not in dates:
                dates.append(date)
        variants.append(
            {
                **parts,
                "first_at": group["first_at"],
                "last_at": group["last_at"],
                "calls": group["calls"],
                "dates": dates,
            }
        )
    return variants


async def _read_subagents(
    conn: asyncpg.Connection, work: uuid.UUID, since: Optional[datetime]
) -> List[Dict[str, Any]]:
    bound = [since] if since is not None else []
    groups = await conn.fetch(
        _SUBAGENT_FIRSTS_SQL.format(
            since=_since_sql('r."timestamp"', since is not None)
        ),
        work,
        *bound,
    )
    firsts = await _fetch_request_rows(
        conn, work, [(g["first_id"], g["first_at"]) for g in groups]
    )
    subagents: List[Dict[str, Any]] = []
    for group in groups:
        row = firsts.get(group["first_id"])
        if row is None:  # pragma: no cover - same snapshot, same rows
            raise AuditReadError(
                f"llm_requests row {group['first_id']} vanished between two reads"
            )
        subagents.append(
            {
                "subagent_id": group["subagent_id"],
                "subagent_type": row["subagent_type"],
                "subagent_handle": row["subagent_handle"],
                **_request_parts(row),
                "first_at": group["first_at"],
                "last_at": group["last_at"],
                "calls": group["calls"],
            }
        )
    return subagents


async def _read_returned_models(
    conn: asyncpg.Connection, work: uuid.UUID, since: Optional[datetime]
) -> Dict[str, List[Dict[str, Any]]]:
    bound = [since] if since is not None else []
    rows = await conn.fetch(
        _RETURNED_MODELS_SQL.format(
            since=_since_sql('r."timestamp"', since is not None)
        ),
        work,
        *bound,
    )
    models: List[Dict[str, Any]] = []
    finish_reasons: List[Dict[str, Any]] = []
    for row in rows:
        if row["is_model"]:
            models.append(
                {
                    "requested": row["requested"],
                    "returned": row["returned"],
                    "calls": row["calls"],
                }
            )
        else:
            finish_reasons.append(
                {"finish_reason": row["finish_reason"], "calls": row["calls"]}
            )
    return {"models": models, "finish_reasons": finish_reasons}


async def _read_call_counts(
    conn: asyncpg.Connection, work: uuid.UUID, since: Optional[datetime]
) -> Dict[str, Any]:
    bound = [since] if since is not None else []
    rows = await conn.fetch(
        _CALL_COUNTS_SQL.format(since=_since_sql('r."timestamp"', since is not None)),
        work,
        *bound,
    )

    def _empty() -> Dict[str, int]:
        return {"total": 0, "ok": 0, "error": 0, "rejected": 0}

    by_call_type: Dict[str, Dict[str, int]] = {}
    by_status: Dict[str, int] = {"ok": 0, "error": 0, "rejected": 0}
    total = replayed = 0
    for row in rows:
        status = _call_status(row["status"])
        counts = by_call_type.setdefault(row["call_type"], _empty())
        counts["total"] += row["calls"]
        counts[status] = counts.get(status, 0) + row["calls"]
        by_status[status] = by_status.get(status, 0) + row["calls"]
        total += row["calls"]
        replayed += row["replayed"]
    return {
        "total": total,
        "by_call_type": by_call_type,
        "by_status": by_status,
        "replayed": replayed,
    }


def _sum_receipts(receipts: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """The pieces' counts added up (``SyncAuditWriter.job_stats`` shape)."""
    rows: Dict[str, Dict[str, int]] = {}
    totals: Dict[str, Any] = {"spooled": 0, "dropped": 0, "replayed": 0, "outages": 0}
    for receipt in receipts:
        for kind, counts in (receipt.get("rows") or {}).items():
            if not isinstance(counts, dict):
                continue
            summed = rows.setdefault(kind, {})
            for name, value in counts.items():
                if isinstance(value, int):
                    summed[name] = summed.get(name, 0) + value
        for name in totals:
            value = receipt.get(name)
            if isinstance(value, int):
                totals[name] += value
    return {"rows": rows, **totals}


async def _read_receipts(
    conn: asyncpg.Connection, work: uuid.UUID, since: Optional[datetime]
) -> Dict[str, Any]:
    bound = [since] if since is not None else []
    rows = await conn.fetch(
        _RECEIPTS_SQL.format(since=_since_sql('a."timestamp"', since is not None)),
        work,
        *bound,
    )
    pieces: List[Dict[str, Any]] = []
    for row in rows:
        payload = row["payload"] if isinstance(row["payload"], dict) else {}
        receipt = payload.get("audit_receipt")
        pieces.append(
            {
                "audit_id": row["id"],
                "timestamp": row["ts"],
                "agent_type": row["agent_type"],
                "closed_at": payload.get("closed_at"),
                "receipt": receipt if isinstance(receipt, dict) else None,
            }
        )
    states = [
        piece["receipt"].get("complete") if piece["receipt"] else None
        for piece in pieces
    ]
    # No receipt says nothing: the process may have died before writing one,
    # or the store came back too late. One incomplete piece makes the work
    # incomplete; a piece whose counts are missing leaves it unknown.
    if not pieces:
        complete: Optional[bool] = None
    elif any(state is False for state in states):
        complete = False
    elif all(state is True for state in states):
        complete = True
    else:
        complete = None
    return {
        "state": {True: "complete", False: "incomplete", None: "unknown"}[complete],
        "complete": complete,
        "pieces": pieces,
        "totals": (
            _sum_receipts([piece["receipt"] for piece in pieces if piece["receipt"]])
            if pieces
            else None
        ),
    }


class AuditStore:
    """Async reader over the audit Postgres read pool."""

    def __init__(self, dsn: Optional[str] = None):
        self._dsn = dsn or build_postgres_url(
            "AUDIT_POSTGRES", fallback_env="AUDIT_DB_URL"
        )
        self._pool: Optional[asyncpg.Pool] = None
        self._available = False

    @property
    def is_available(self) -> bool:
        """Changes on connect/disconnect only, never on a failed read."""
        return self._available

    @property
    def is_configured(self) -> bool:
        """Whether an audit store is configured at all.

        ``is_available`` is false both without a store and for a configured
        store that did not answer at startup; only the first means "the
        operator runs without an audit store".
        """
        return bool(self._dsn)

    @property
    def pool(self) -> Optional[asyncpg.Pool]:
        return self._pool

    async def connect(self) -> None:
        """Create the read pool + ping. Never raises (parity)."""
        if self._pool is not None:
            return
        if not self._dsn:
            self._available = False
            logger.info("Audit DB URL not configured. Read features disabled.")
            return
        try:
            self._pool = await asyncpg.create_pool(
                self._dsn,
                min_size=1,
                max_size=5,
                command_timeout=30,
                statement_cache_size=0,
                server_settings={"application_name": "srw-audit-read"},
                init=_init_connection,
            )
            async with self._pool.acquire() as conn:
                await conn.execute("SELECT 1")
            self._available = True
            logger.info("Audit store (read) connected")
        except Exception as e:
            logger.warning(f"Audit store connection failed: {e}")
            self._available = False
            if self._pool is not None:
                await self._pool.close()
            self._pool = None

    async def disconnect(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None
            self._available = False
            logger.info("Audit store connection closed")

    # -- agent_audit reads --------------------------------------------------

    async def get_job_audit(
        self,
        job_id: str,
        page: int = 1,
        page_size: int = 50,
        filter_category: FilterCategory = "all",
        offset: Optional[int] = None,
        limit: Optional[int] = None,
        order: Literal["asc", "desc"] = "asc",
        lean: bool = False,
        after_id: Optional[int] = None,
        before_id: Optional[int] = None,
        kinds: Optional[Sequence[str]] = None,
        tool_names: Optional[Sequence[str]] = None,
        tool_names_except: Optional[Sequence[str]] = None,
    ) -> Dict[str, Any]:
        """One page of a job's logical audit rows.

        ``kinds`` is the set of row kinds to read (see ``AuditKind``), with
        ``tool_names`` / ``tool_names_except`` narrowing the tool calls among
        them; without ``kinds`` the one category of ``filter_category``
        applies. ``total``, the pages and ``hasMore`` are all of the filtered
        list, and ``step_number`` stays the row's number in the whole job.

        ``after_id`` / ``before_id`` are exclusive bounds on the row id and
        switch the read to keyset paging: the page is the next ``limit`` rows
        inside the bounds in ``order``, and ``offset`` / ``page`` are ignored.
        A list that grows while it is read (a running job) cannot shift under
        a keyset page the way it shifts under an offset, so pages never repeat
        or skip a row. ``after_id=0`` reads from the start; with
        ``order="desc"`` that is the newest page. ``hasMore`` then says
        whether rows remain inside the bounds past this page, and ``total``
        is still the job's count for the filter.
        """
        effective_size = limit if limit is not None else page_size
        empty = {
            "entries": [],
            "total": 0,
            "page": max(1, page),
            "pageSize": effective_size,
            "offset": offset if offset is not None else 0,
            "limit": effective_size,
            "hasMore": False,
        }
        if not self._available or self._pool is None:
            return empty
        keyset = after_id is not None or before_id is not None
        if kinds is None:
            # The one-category filter; "all" is no filter.
            kinds = FILTER_MAPPINGS.get(filter_category) or None

        def row_filter(args: List[Any]) -> Optional[str]:
            return _audit_filter(args, kinds, tool_names, tool_names_except)

        try:
            async with self._pool.acquire() as conn:
                count_args: List[Any] = [job_id]
                counted = row_filter(count_args)
                total = await conn.fetchval(
                    "SELECT count(*) FROM agent_audit f WHERE f.job_id=$1::uuid "
                    "AND f.event_phase='pre'" + (f" AND {counted}" if counted else ""),
                    *count_args,
                )
                total = total or 0

                if keyset:
                    order_sql = "ASC" if order == "asc" else "DESC"
                    core = _STITCH_LEAN if lean else _STITCH_CORE
                    args: List[Any] = [job_id]
                    where: List[str] = []
                    filtered = row_filter(args)
                    if filtered:
                        where.append(filtered)
                    where.extend(_keyset_bounds("f.id", args, after_id, before_id))
                    # One row past the page answers hasMore without a count.
                    args.append(effective_size + 1)
                    rows = await conn.fetch(
                        core
                        + " WHERE "
                        + " AND ".join(where)
                        + f" ORDER BY f.id {order_sql} LIMIT ${len(args)}",
                        *args,
                    )
                    return {
                        "entries": [
                            _audit_row_to_doc(r) for r in rows[:effective_size]
                        ],
                        "total": total,
                        "page": 1,
                        "pageSize": effective_size,
                        "offset": 0,
                        "limit": effective_size,
                        "hasMore": len(rows) > effective_size,
                    }

                if offset is not None:
                    effective_skip = offset
                else:
                    effective_page = page
                    if effective_page == -1:
                        effective_page = (
                            max(1, math.ceil(total / effective_size))
                            if effective_size
                            else 1
                        )
                    effective_skip = (effective_page - 1) * effective_size

                has_more = (effective_skip + effective_size) < total
                order_sql = "ASC" if order == "asc" else "DESC"
                core = _STITCH_LEAN if lean else _STITCH_CORE

                page_args: List[Any] = [job_id]
                filtered = row_filter(page_args)
                page_args.extend([effective_skip, effective_size])
                rows = await conn.fetch(
                    core
                    + (f" WHERE {filtered}" if filtered else "")
                    + f" ORDER BY f.id {order_sql}"
                    + f" OFFSET ${len(page_args) - 1} LIMIT ${len(page_args)}",
                    *page_args,
                )

            entries = [_audit_row_to_doc(r) for r in rows]
            response_page = (
                (effective_skip // effective_size) + 1 if effective_size else 1
            )
            return {
                "entries": entries,
                "total": total,
                "page": response_page,
                "pageSize": effective_size,
                "offset": effective_skip,
                "limit": effective_size,
                "hasMore": has_more,
            }
        except _STRICT_READ_FAILURES as e:
            _raise_failed_read("get_job_audit", e)
            return empty

    async def get_audit_step(
        self, job_id: str, step_id: int
    ) -> Optional[Dict[str, Any]]:
        """Full stitched doc for one audit step (by ``agent_audit.id``).

        For the detail/expand view: includes the heavy payload + metadata that the
        lean list projection drops. One row, so the size is fine. Returns ``None``
        if the store is unavailable or ``step_id`` isn't a pre row of this job.
        """
        if not self._available or self._pool is None:
            return None
        try:
            async with self._pool.acquire() as conn:
                row = await conn.fetchrow(
                    _STITCH_CORE + " WHERE f.id = $2 LIMIT 1", job_id, int(step_id)
                )
            return _audit_row_to_doc(row) if row else None
        except _STRICT_READ_FAILURES as e:
            _raise_failed_read("get_audit_step", e)
            return None

    async def get_audit_count(self, job_id: str) -> int:
        if not self._available or self._pool is None:
            return 0
        try:
            async with self._pool.acquire() as conn:
                n = await conn.fetchval(
                    "SELECT count(*) FROM agent_audit WHERE job_id=$1::uuid "
                    "AND event_phase='pre'",
                    job_id,
                )
            return n or 0
        except Exception as e:
            logger.warning(f"get_audit_count failed: {e}")
            return 0

    async def get_audit_counts(self, job_ids: Sequence[str]) -> Dict[str, int]:
        """Per-job pre-row counts in one query (collapses the N+1 enrichers)."""
        result = {str(j): 0 for j in job_ids}
        if not self._available or self._pool is None or not job_ids:
            return result
        try:
            uuids: List[uuid.UUID] = []
            for j in job_ids:
                try:
                    uuids.append(uuid.UUID(str(j)))
                except (ValueError, AttributeError, TypeError):
                    pass  # non-UUID id -> stays 0 (parity with "no match")
            if not uuids:
                return result
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT job_id, count(*) AS n FROM agent_audit "
                    "WHERE job_id = ANY($1::uuid[]) AND event_phase='pre' "
                    "GROUP BY job_id",
                    uuids,
                )
            for r in rows:
                result[str(r["job_id"])] = r["n"]
            return result
        except Exception as e:
            logger.warning(f"get_audit_counts failed: {e}")
            return result

    async def get_audit_counts_strict(self, job_ids: Sequence[str]) -> Dict[str, int]:
        """Per-job audit counts without converting storage failure to zero.

        Liveness containment uses absence of count movement as authoritative
        evidence.  The ordinary Cockpit enricher intentionally degrades a read
        failure to zeros, but doing that here would make an audit outage look
        like real movement and reset the redispatch circuit.  Keep this narrow
        strict seam for recovery policy while preserving the existing UI/API
        behavior of :meth:`get_audit_counts`.
        """

        if not self._available or self._pool is None:
            raise RuntimeError("audit store is unavailable")
        result = {str(job_id): 0 for job_id in job_ids}
        if not job_ids:
            return result
        uuids: List[uuid.UUID] = []
        for job_id in job_ids:
            try:
                uuids.append(uuid.UUID(str(job_id)))
            except (ValueError, AttributeError, TypeError):
                pass
        if not uuids:
            return result
        async with self._pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT job_id, count(*) AS n FROM agent_audit "
                "WHERE job_id = ANY($1::uuid[]) AND event_phase='pre' "
                "GROUP BY job_id",
                uuids,
            )
        for row in rows:
            result[str(row["job_id"])] = row["n"]
        return result

    async def get_audit_time_range(self, job_id: str) -> Optional[Dict[str, str]]:
        """``start`` is the first-inserted pre row's timestamp; ``end`` is the
        job's last activity (``_LAST_ACTIVITY_SQL``). Liveness and elapsed time
        read ``end`` only."""
        if not self._available or self._pool is None:
            return None
        try:
            async with self._pool.acquire() as conn:
                first = await conn.fetchval(
                    "SELECT timestamp FROM agent_audit WHERE job_id=$1::uuid "
                    "AND event_phase='pre' ORDER BY id ASC LIMIT 1",
                    job_id,
                )
                last = await conn.fetchval(_LAST_ACTIVITY_SQL, job_id)
            if first is None or last is None:
                return None
            return {"start": _to_iso_utc(first), "end": _to_iso_utc(last)}
        except Exception as e:
            logger.warning(f"get_audit_time_range failed: {e}")
            return None

    async def iter_tool_calls(self, job_id: str) -> AsyncIterator[Dict[str, Any]]:
        """Stream stitched tool-step docs (replaces the raw graph_routes cursor).

        Keyset-chunked by id (1000/batch) so the previously unbounded scan can't
        pin a server-side cursor. Yields the same stitched+splatted docs the
        cypher regex parser already consumes.
        """
        if not self._available or self._pool is None:
            return
        sql = (
            _STITCH_CORE
            + " WHERE f.step_type = 'tool' AND f.id > $2 ORDER BY f.id ASC LIMIT 1000"
        )
        cursor_id = 0
        while True:
            try:
                async with self._pool.acquire() as conn:
                    rows = await conn.fetch(sql, job_id, cursor_id)
            except Exception as e:
                logger.warning(f"iter_tool_calls failed: {e}")
                return
            if not rows:
                return
            for r in rows:
                yield _audit_row_to_doc(r)
            cursor_id = rows[-1]["id"]
            if len(rows) < 1000:
                return

    # -- chat_history reads -------------------------------------------------

    async def get_chat_history(
        self,
        job_id: str,
        page: int = 1,
        page_size: int = 50,
        offset: Optional[int] = None,
        limit: Optional[int] = None,
        lean: bool = False,
        order: Literal["asc", "desc"] = "asc",
        after_id: Optional[int] = None,
        before_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Paginated chat turns.

        Supports offset/limit (REST-style) or page/pageSize (legacy); offset/limit
        wins when both are provided. Mirrors ``get_job_audit`` so a single endpoint
        can serve both styles and the response echoes both.

        ``after_id`` / ``before_id`` switch to keyset paging exactly as in
        :meth:`get_job_audit` (exclusive id bounds, ``after_id=0`` reads from
        the start, ``hasMore`` is about the bounds). Keyset pages are in id
        order, the order turns were written in, and each turn carries its
        ``turn_number`` in the job (1 = first), which a newest-first or a
        partly loaded list cannot work out from its own position.

        ``lean=True`` strips full message bodies from each entry (keeping the
        previews plus ``truncated``/``chars`` markers) so the debug chat panel
        can page cheaply and hydrate single turns on demand via
        :meth:`get_chat_entry` — same split as the audit lean projection +
        ``get_audit_step``.
        """
        effective_size = limit if limit is not None else page_size
        empty = {
            "entries": [],
            "total": 0,
            "page": max(1, page),
            "pageSize": effective_size,
            "offset": offset if offset is not None else 0,
            "limit": effective_size,
            "hasMore": False,
        }
        if not self._available or self._pool is None:
            return empty
        try:
            async with self._pool.acquire() as conn:
                total = await conn.fetchval(
                    "SELECT count(*) FROM chat_history WHERE job_id=$1::uuid", job_id
                )
                total = total or 0
                order_sql = "ASC" if order == "asc" else "DESC"
                if after_id is not None or before_id is not None:
                    args: List[Any] = [job_id]
                    where = ["job_id=$1::uuid"]
                    where.extend(_keyset_bounds("id", args, after_id, before_id))
                    args.append(effective_size + 1)
                    rows = await conn.fetch(
                        "SELECT * FROM chat_history WHERE "
                        + " AND ".join(where)
                        + f" ORDER BY id {order_sql} LIMIT ${len(args)}",
                        *args,
                    )
                    has_more = len(rows) > effective_size
                    rows = rows[:effective_size]
                    entries = [self._chat_row_to_doc(r) for r in rows]
                    if entries:
                        # A page is a run of consecutive turns, so the number
                        # of its oldest turn numbers them all.
                        oldest = min(r["id"] for r in rows)
                        first_number = await conn.fetchval(
                            "SELECT count(*) FROM chat_history "
                            "WHERE job_id=$1::uuid AND id <= $2",
                            job_id,
                            oldest,
                        )
                        by_age = sorted(entries, key=lambda d: d["id"])
                        for position, doc in enumerate(by_age):
                            doc["turn_number"] = (first_number or 1) + position
                    if lean:
                        entries = [_lean_chat_doc(d) for d in entries]
                    return {
                        "entries": entries,
                        "total": total,
                        "page": 1,
                        "pageSize": effective_size,
                        "offset": 0,
                        "limit": effective_size,
                        "hasMore": has_more,
                    }
                if offset is not None:
                    effective_skip = offset
                else:
                    if page == -1:
                        page = (
                            max(1, math.ceil(total / effective_size))
                            if effective_size
                            else 1
                        )
                    effective_skip = (page - 1) * effective_size
                rows = await conn.fetch(
                    "SELECT * FROM chat_history WHERE job_id=$1::uuid "
                    f"ORDER BY timestamp {order_sql}, id {order_sql} "
                    "OFFSET $2 LIMIT $3",
                    job_id,
                    effective_skip,
                    effective_size,
                )
            response_page = (
                (effective_skip // effective_size) + 1 if effective_size else 1
            )
            entries = [self._chat_row_to_doc(r) for r in rows]
            if lean:
                entries = [_lean_chat_doc(d) for d in entries]
            return {
                "entries": entries,
                "total": total,
                "page": response_page,
                "pageSize": effective_size,
                "offset": effective_skip,
                "limit": effective_size,
                "hasMore": (effective_skip + effective_size) < total,
            }
        except _STRICT_READ_FAILURES as e:
            _raise_failed_read("get_chat_history", e)
            return empty

    async def get_chat_entry(
        self, job_id: str, entry_id: Any
    ) -> Optional[Dict[str, Any]]:
        """Full doc for one chat turn (by ``chat_history.id``).

        Detail fetch behind the lean listing: returns the complete inputs /
        response / reasoning bodies the ``lean`` projection drops. ``entry_id``
        is int-parsed (non-numeric → ``None`` → the endpoint's 404-after-auth).
        Returns ``None`` when the store is unavailable or the row isn't part of
        this job.
        """
        if not self._available or self._pool is None:
            return None
        try:
            eid = int(entry_id)
        except (TypeError, ValueError):
            return None
        try:
            async with self._pool.acquire() as conn:
                row = await conn.fetchrow(
                    "SELECT * FROM chat_history WHERE job_id=$1::uuid AND id=$2 "
                    "LIMIT 1",
                    job_id,
                    eid,
                )
            return self._chat_row_to_doc(row) if row else None
        except _STRICT_READ_FAILURES as e:
            _raise_failed_read("get_chat_entry", e)
            return None

    @staticmethod
    def _chat_row_to_doc(r: asyncpg.Record) -> Dict[str, Any]:
        # The wire contract always includes iteration/latency_ms (even None); phase/phase_number/
        # reasoning are conditional.
        doc: Dict[str, Any] = {
            "id": r["id"],
            "job_id": str(r["job_id"]),
            "agent_type": r["agent_type"],
            "timestamp": r["timestamp"],
            "iteration": r["iteration"],
            "model": r["model"],
            "latency_ms": r["latency_ms"],
            "inputs": r["inputs"],
            "response": r["response"],
            "request_id": r["request_id"],
        }
        if r["phase"] is not None:
            doc["phase"] = r["phase"]
        if r["phase_number"] is not None:
            doc["phase_number"] = r["phase_number"]
        if r["reasoning"] is not None:
            doc["reasoning"] = r["reasoning"]
        return doc

    # -- llm_requests reads -------------------------------------------------

    async def get_request(self, doc_id: Any) -> Optional[Dict[str, Any]]:
        """Single llm_requests row by id. ``doc_id`` int-parsed (route stays str:
        non-numeric -> None -> the endpoint's 404-after-auth, not a 422)."""
        if not self._available or self._pool is None:
            return None
        try:
            rid = int(doc_id)
        except (TypeError, ValueError):
            return None
        try:
            async with self._pool.acquire() as conn:
                r = await conn.fetchrow(
                    "SELECT id, job_id, agent_type, call_type, model, iteration, "
                    "timestamp, latency_ms, request, response, metadata, "
                    "auxiliary_metadata, metrics FROM llm_requests WHERE id = $1",
                    rid,
                )
            if r is None:
                return None
            doc: Dict[str, Any] = {
                "id": r["id"],
                "job_id": str(r["job_id"]),
                "agent_type": r["agent_type"],
                "timestamp": r["timestamp"],
                "model": r["model"],
                "call_type": r["call_type"],
                "request": r["request"],
                "response": r["response"],
                "metrics": r["metrics"],
            }
            if r["latency_ms"] is not None:
                doc["latency_ms"] = r["latency_ms"]
            if r["iteration"] is not None:
                doc["iteration"] = r["iteration"]
            if r["metadata"] is not None:
                doc["metadata"] = _public_metadata(r["metadata"])
            if r["auxiliary_metadata"] is not None:
                doc["auxiliary_metadata"] = audit_metadata_payload(
                    r["auxiliary_metadata"]
                )
            return doc
        except _STRICT_READ_FAILURES as e:
            _raise_failed_read("get_request", e)
            return None

    async def list_llm_requests(
        self,
        job_id: str,
        limit: int = 20,
        offset: int = 0,
        call_type: Optional[str] = None,
        status: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Summary listing. ``token_usage`` now surfaced from its real nested home
        (metrics->'token_usage') — fixes the silently-absent field (D14). Error
        rows carry status/error in ``metadata`` (see archiver.archive_error), so
        the ``status`` filter and surfaced fields read from there."""
        limit = min(limit, 100)
        empty = {
            "entries": [],
            "total": 0,
            "offset": offset,
            "limit": limit,
            "hasMore": False,
        }
        if not self._available or self._pool is None:
            return empty
        try:
            clauses = ["job_id = $1::uuid"]
            params: List[Any] = [job_id]
            if call_type and call_type != "all":
                params.append(call_type)
                clauses.append(f"call_type = ${len(params)}")
            if status:
                params.append(status)
                clauses.append(f"metadata->>'status' = ${len(params)}")
            where = " AND ".join(clauses)

            async with self._pool.acquire() as conn:
                total = await conn.fetchval(
                    f"SELECT count(*) FROM llm_requests WHERE {where}", *params
                )
                total = total or 0
                off_n = len(params) + 1
                lim_n = len(params) + 2
                rows = await conn.fetch(
                    f"SELECT id, job_id, timestamp, model, iteration, latency_ms, response, "
                    f"metrics->'token_usage' AS token_usage, "
                    f"metrics->'usage_metadata' AS usage_metadata, call_type, "
                    f"metadata->>'status' AS status, metadata->'error' AS error "
                    f"FROM llm_requests WHERE {where} "
                    f"ORDER BY timestamp, id OFFSET ${off_n} LIMIT ${lim_n}",
                    *params,
                    offset,
                    limit,
                )
            entries = []
            for r in rows:
                doc: Dict[str, Any] = {
                    "id": r["id"],
                    "job_id": str(r["job_id"]),
                    "timestamp": _to_iso_utc(r["timestamp"]),
                    "model": r["model"],
                    "token_usage": _normalize_token_usage(
                        r["token_usage"], r["usage_metadata"]
                    ),
                    "call_type": r["call_type"] or "main",
                }
                if r["iteration"] is not None:
                    doc["iteration"] = r["iteration"]
                if r["latency_ms"] is not None:
                    doc["latency_ms"] = r["latency_ms"]
                if r["status"] is not None:
                    doc["status"] = r["status"]
                if r["error"] is not None:
                    doc["error"] = r["error"]
                response = r["response"] if isinstance(r["response"], dict) else {}
                doc["tool_calls"] = [
                    {"name": tc.get("name", "?")}
                    if isinstance(tc, dict)
                    else {"name": str(tc)}
                    for tc in (response.get("tool_calls") or [])
                ]
                entries.append(doc)
            return {
                "entries": entries,
                "total": total,
                "offset": offset,
                "limit": limit,
                "hasMore": (offset + limit) < total,
            }
        except _STRICT_READ_FAILURES as e:
            _raise_failed_read("list_llm_requests", e)
            return empty

    async def list_claim_timings(self, job_id: str) -> List[Dict[str, Any]]:
        """Return worker ``claim_timing`` payloads in claim timestamp order."""

        if not self._available or self._pool is None:
            return []
        try:
            async with self._pool.acquire() as conn:
                rows = await conn.fetch(
                    "SELECT timestamp, payload FROM agent_audit "
                    "WHERE job_id=$1::uuid AND event_phase='pre' "
                    "AND step_type='claim_timing' ORDER BY timestamp, id",
                    job_id,
                )
            return [
                {
                    "timestamp": _to_iso_utc(row["timestamp"]),
                    "payload": (
                        row["payload"] if isinstance(row["payload"], dict) else {}
                    ),
                }
                for row in rows
            ]
        except Exception as e:
            logger.warning(f"list_claim_timings failed: {e}")
            return []

    # -- cache-invalidation version ----------------------------------------

    async def get_job_version(self, job_id: str) -> Optional[Dict[str, Any]]:
        """Single race-free statement (replaces 4 sequential queries).

        Exposed counts are logical (pre rows); the hash gains a 4th component
        (raw row count incl. post rows) so in-place result arrivals invalidate
        the cockpit cache — closing an in-place-update staleness hole.
        """
        if not self._available or self._pool is None:
            return None
        try:
            async with self._pool.acquire() as conn:
                r = await conn.fetchrow(
                    f"""
                    SELECT
                      count(*) FILTER (WHERE event_phase='pre') AS audit_count,
                      count(*) FILTER (
                          WHERE event_phase='pre' AND step_type='tool'
                          AND payload->'tool'->>'name' = ANY($2)) AS graph_count,
                      count(*) AS row_count,
                      ({_LAST_ACTIVITY_SQL}) AS last_ts,
                      (SELECT count(*) FROM chat_history
                        WHERE job_id=$1::uuid) AS chat_count
                    FROM agent_audit WHERE job_id = $1::uuid
                    """,
                    job_id,
                    GRAPH_TOOL_NAMES,
                )
            audit_count = r["audit_count"] or 0
            if audit_count == 0:
                return None
            chat_count = r["chat_count"] or 0
            graph_count = r["graph_count"] or 0
            row_count = r["row_count"] or 0
            return {
                "version": hash((audit_count, chat_count, graph_count, row_count)),
                "auditEntryCount": audit_count,
                "chatEntryCount": chat_count,
                "graphDeltaCount": graph_count,
                "lastUpdate": _to_iso_utc(r["last_ts"]) if r["last_ts"] else None,
            }
        except Exception as e:
            logger.warning(f"get_job_version failed: {e}")
            return None

    # -- run record: what the model received (strict) ------------------------
    #
    # Every method takes the work's id: a job id, or a session's thread id
    # (a session's rows are archived with ``job_id = thread_id``). ``since``
    # is the lower bound on the rows' ``timestamp`` that keeps a read off the
    # partitions before the work: pass ``audit_read_since(created_at)``.
    # None reads every partition (still one index probe per partition).
    #
    # Raises ``AuditStoreOff`` without a configured store and
    # ``AuditReadError`` when a configured store cannot be read; a work
    # without rows reads as empty lists and zero counts. Ids are ints and
    # times timezone-aware datetimes; formatting is the caller's.

    @asynccontextmanager
    async def _strict_connection(self) -> AsyncIterator[asyncpg.Connection]:
        if not self.is_configured:
            raise AuditStoreOff("no audit store is configured")
        if not self._available or self._pool is None:
            raise AuditReadError(
                "the audit store is configured but was not reachable at startup"
            )
        try:
            async with self._pool.acquire() as conn:
                yield conn
        except _STRICT_READ_FAILURES as exc:
            raise AuditReadError(f"audit store read failed: {exc}") from exc

    async def list_main_input_variants_strict(
        self, work_id: Union[str, uuid.UUID], *, since: Optional[datetime]
    ) -> List[Dict[str, Any]]:
        """Every distinct (system message, tool list) the work's main calls sent.

        In order of first appearance; a return to an earlier pair counts
        toward that pair (A, B, A gives A with two calls and B with one). The
        system message is ``request.messages[0]`` when that is the system
        message, with its date line masked (``mask_current_date``); ``dates``
        are the date lines it was sent with, in order of first appearance. A
        system message stored as something other than text is shown as stored.
        ``tools`` is ``request.tools`` as stored (JSONB: key order is not the
        order sent), None when the row has none. From the variant's first row:
        ``request_id``, ``first_at``, ``status`` (``ok``, ``error``,
        ``rejected``), ``model`` (as requested), ``agent_type``,
        ``wire_params`` (``request.wire[0].params``, OpenAI-compatible
        transports only) and ``model_kwargs``; None where the row has none.
        """
        work, since = _work_uuid(work_id), _utc(since)
        async with self._strict_connection() as conn:
            return await _read_main_variants(conn, work, since)

    async def list_subagent_inputs_strict(
        self, work_id: Union[str, uuid.UUID], *, since: Optional[datetime]
    ) -> List[Dict[str, Any]]:
        """The first call of every subagent of the work (``call_type='subagent'``).

        One entry per ``auxiliary_metadata.subagent_id`` in order of first
        call: ``subagent_type``, ``subagent_handle``, ``calls``, ``last_at``,
        and from the first row the fields of a main variant, with ``date``
        (that row's date line) in place of ``dates``. ``tools`` is None on rows
        archived before subagent calls carried their tool schemas.
        """
        work, since = _work_uuid(work_id), _utc(since)
        async with self._strict_connection() as conn:
            return await _read_subagents(conn, work, since)

    async def list_returned_models_strict(
        self, work_id: Union[str, uuid.UUID], *, since: Optional[datetime]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Which model answered the work's main calls, and how they finished.

        ``models``: ``{requested, returned, calls}`` per requested model and
        ``response.response_metadata.model_name``; ``finish_reasons``:
        ``{finish_reason, calls}``. Both over the main calls that got a reply
        (failed tries have none), in order of first appearance; None where the
        provider sent no value.
        """
        work, since = _work_uuid(work_id), _utc(since)
        async with self._strict_connection() as conn:
            return await _read_returned_models(conn, work, since)

    async def count_llm_calls_strict(
        self, work_id: Union[str, uuid.UUID], *, since: Optional[datetime]
    ) -> Dict[str, Any]:
        """Every ``llm_requests`` row of the work, counted.

        ``total``; ``by_call_type``: per call type ``{total, ok, error,
        rejected}``; ``by_status``: ``{ok, error, rejected}`` (another status
        would be added under its own name); ``replayed``: rows written again
        after an outage, which may also exist once from the first try.
        """
        work, since = _work_uuid(work_id), _utc(since)
        async with self._strict_connection() as conn:
            return await _read_call_counts(conn, work, since)

    async def read_audit_receipts_strict(
        self, work_id: Union[str, uuid.UUID], *, since: Optional[datetime]
    ) -> Dict[str, Any]:
        """The work's audit receipts and whether its audit record is complete.

        A job leaves one ``audit_receipt`` row per process piece
        (``LLMArchiver.close_job_record``); sessions leave none. ``pieces``:
        ``{audit_id, timestamp, agent_type, closed_at, receipt}`` with the
        writer's counts as ``receipt``; ``totals``: their sum (None without
        pieces); ``complete``: True when every piece is complete, False when
        one is not, None when unknown (no receipt, or one without counts);
        ``state``: the same as ``complete`` / ``incomplete`` / ``unknown``.
        """
        work, since = _work_uuid(work_id), _utc(since)
        async with self._strict_connection() as conn:
            return await _read_receipts(conn, work, since)

    async def read_model_inputs_strict(
        self, work_id: Union[str, uuid.UUID], *, since: Optional[datetime]
    ) -> Dict[str, Any]:
        """All of the above for one work, from one consistent snapshot.

        One connection and one read-only REPEATABLE READ transaction, so a job
        still writing cannot make the counts and the variants disagree.
        Returns ``{has_rows, main, subagents, returned_models, finish_reasons,
        calls, receipts}``; ``has_rows`` is whether the work has any
        ``llm_requests`` row.
        """
        work, since = _work_uuid(work_id), _utc(since)
        async with self._strict_connection() as conn:
            async with conn.transaction(isolation="repeatable_read", readonly=True):
                calls = await _read_call_counts(conn, work, since)
                main = await _read_main_variants(conn, work, since)
                subagents = await _read_subagents(conn, work, since)
                returned = await _read_returned_models(conn, work, since)
                receipts = await _read_receipts(conn, work, since)
        return {
            "has_rows": calls["total"] > 0,
            "main": main,
            "subagents": subagents,
            "returned_models": returned["models"],
            "finish_reasons": returned["finish_reasons"],
            "calls": calls,
            "receipts": receipts,
        }


async def connect_when_reachable(
    shutdown_event: asyncio.Event,
    *,
    store: AuditStore,
    audit_db: PostgresDB,
    interval_seconds: float = 30.0,
) -> None:
    """Connect a store whose database did not answer at startup.

    Ends once the store is connected: from then on its pool reconnects by
    itself. The migrations startup had to skip run first, because the reader
    would otherwise meet a database without its tables or columns; like at
    startup, a failed migration does not keep the reads away.
    """
    while not store.is_available:
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=interval_seconds)
            return
        except asyncio.TimeoutError:
            pass
        try:
            # Bounded, so that shutdown never waits for a host that is gone.
            await asyncio.wait_for(audit_db.connect(), timeout=10)
        except Exception as exc:
            logger.debug("Audit database still unreachable: %s", exc)
            continue
        try:
            await audit_db.apply_migrations()
        except Exception:
            logger.exception("Audit DB migrations failed on a late connect")
        await store.connect()


__all__ = [
    "AUDIT_KINDS",
    "AUDIT_READ_MARGIN",
    "AuditKind",
    "AuditReadError",
    "AuditStore",
    "AuditStoreOff",
    "CURRENT_DATE_MASK",
    "CURRENT_DATE_PREFIX",
    "FILTER_MAPPINGS",
    "FilterCategory",
    "audit_read_since",
    "connect_when_reachable",
    "mask_current_date",
]
