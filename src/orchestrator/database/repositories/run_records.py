"""The rows a job run record is built from, read from the application database.

A record is rebuilt on every request from what SRW stored when it decided
each fact: the job or session row, its execution snapshot with every
generation of it (``srw_execution_specs`` and ``srw_execution_spec_revisions``),
and its start rows (``RunRecordStartsRepository``). Nothing here resolves a
configuration or reads a connector: the record says what was decided, never
what would be decided now.

Every method takes a connection the caller holds, so a record's rows come
from one read-only transaction, and a bulk page lists its works in one short
query without holding anything until the next page. JSON columns come back
decoded (the application pool has no JSON codec, so they arrive as text).
"""

from __future__ import annotations

import json
from datetime import datetime
from typing import Any
from uuid import UUID

#: ``jobs`` columns a record shows. ``resolved_config`` is read only when the
#: job has no snapshot: it is the record's fallback, and a large one.
_JOB_SELECT = """
SELECT j.id, j.status, j.origin, j.project_id, j.created_at, j.config_name,
       j.expert_id, j.config_override, j.description,
       CASE WHEN s.id IS NULL THEN j.resolved_config END AS resolved_config,
       s.id AS execution_id, s.harness_adapter
FROM jobs j
LEFT JOIN srw_execution_specs s ON s.work_kind = 'Job' AND s.work_id = j.id
"""

#: ``threads`` columns a record shows. A session's request is the part of its
#: metadata it was created with (its expert and configuration override).
_THREAD_SELECT = """
SELECT t.id, t.status, t.kind, t.project_id, t.created_at, t.config_name,
       t.metadata -> 'config_override' AS config_override,
       t.metadata ->> 'expert_id' AS expert_id,
       s.id AS execution_id, s.harness_adapter
FROM threads t
LEFT JOIN srw_execution_specs s ON s.work_kind = 'Session' AND s.work_id = t.id
"""

#: Every generation of one snapshot in order. The revision ledger holds each
#: generation published; the current row stands in for its own generation
#: should the ledger lack it.
_GENERATIONS = """
SELECT r.generation, r.document, r.resolved, r.dependencies, r.revision,
       r.created_at
FROM srw_execution_spec_revisions r
WHERE r.execution_id = $1
UNION ALL
SELECT s.generation, s.document, s.resolved, s.dependencies, s.revision,
       s.created_at
FROM srw_execution_specs s
WHERE s.id = $1
  AND NOT EXISTS (
      SELECT 1 FROM srw_execution_spec_revisions r
      WHERE r.execution_id = s.id AND r.generation = s.generation
  )
ORDER BY generation
"""

_JOB_JSON = ("config_override", "resolved_config")
_THREAD_JSON = ("config_override",)
_GENERATION_JSON = ("document", "resolved", "dependencies")


def _decoded(row: Any, columns: tuple[str, ...]) -> dict[str, Any]:
    out = dict(row)
    for column in columns:
        value = out.get(column)
        if isinstance(value, (str, bytes)):
            out[column] = json.loads(value)
    return out


def _uuid(value: Any) -> UUID:
    return value if isinstance(value, UUID) else UUID(str(value))


def _page_filter(alias: str, first: int) -> tuple[str, list[str]]:
    """The keyset predicate of a project page, with parameters numbered from
    ``first``: since (inclusive, optional), until (exclusive), and the
    position after which the page starts (optional)."""
    n = first
    where = [
        f"(${n}::timestamptz IS NULL OR {alias}.created_at >= ${n}::timestamptz)",
        f"{alias}.created_at < ${n + 1}::timestamptz",
        f"(${n + 2}::timestamptz IS NULL OR ({alias}.created_at, {alias}.id) > "
        f"(${n + 2}::timestamptz, ${n + 3}::uuid))",
    ]
    return " AND ".join(where), [f"{alias}.created_at", f"{alias}.id"]


def _maybe_uuid(value: Any) -> UUID | None:
    try:
        return _uuid(value)
    except (TypeError, ValueError, AttributeError):
        return None


async def read_job(conn: Any, job_id: Any) -> dict[str, Any] | None:
    """The job row a record shows, with its snapshot's id and harness;
    ``None`` for an unknown or malformed id."""
    key = _maybe_uuid(job_id)
    if key is None:
        return None
    row = await conn.fetchrow(f"{_JOB_SELECT} WHERE j.id = $1", key)
    return _decoded(row, _JOB_JSON) if row is not None else None


async def read_thread(conn: Any, thread_id: Any) -> dict[str, Any] | None:
    """The thread row a record shows, with its snapshot's id and harness;
    ``None`` for an unknown or malformed id."""
    key = _maybe_uuid(thread_id)
    if key is None:
        return None
    row = await conn.fetchrow(f"{_THREAD_SELECT} WHERE t.id = $1", key)
    return _decoded(row, _THREAD_JSON) if row is not None else None


async def read_generations(conn: Any, execution_id: Any) -> list[dict[str, Any]]:
    """Every generation of a snapshot, oldest first (a job has one)."""
    rows = await conn.fetch(_GENERATIONS, _uuid(execution_id))
    return [_decoded(row, _GENERATION_JSON) for row in rows]


async def list_project_jobs(
    conn: Any,
    project_id: Any,
    *,
    since: datetime | None,
    until: datetime,
    after: tuple[datetime, UUID] | None,
    limit: int,
) -> list[dict[str, Any]]:
    """One page of a project's jobs in ``(created_at, id)`` order: the ids and
    creation times only, so a page never holds a whole configuration."""
    predicate, order = _page_filter("j", 2)
    rows = await conn.fetch(
        f"SELECT j.id, j.created_at FROM jobs j WHERE j.project_id = $1 "
        f"AND {predicate} ORDER BY {', '.join(order)} LIMIT $6",
        _uuid(project_id),
        since,
        until,
        after[0] if after else None,
        after[1] if after else None,
        limit,
    )
    return [dict(row) for row in rows]


async def list_project_sessions(
    conn: Any,
    project_id: Any,
    *,
    since: datetime | None,
    until: datetime,
    after: tuple[datetime, UUID] | None,
    limit: int,
    owner_id: Any | None,
) -> list[dict[str, Any]]:
    """One page of a project's sessions (``threads.project_id``), like
    :func:`list_project_jobs`. A session is personal, so ``owner_id`` keeps
    one user's sessions; ``None`` (an admin) keeps everyone's. Subagent child
    threads are part of their parent's work, not sessions of the project."""
    predicate, order = _page_filter("t", 2)
    rows = await conn.fetch(
        f"SELECT t.id, t.created_at FROM threads t WHERE t.project_id = $1 "
        f"AND t.kind = 'session' AND {predicate} "
        f"AND ($7::uuid IS NULL OR t.user_id = $7::uuid) "
        f"ORDER BY {', '.join(order)} LIMIT $6",
        _uuid(project_id),
        since,
        until,
        after[0] if after else None,
        after[1] if after else None,
        limit,
        _uuid(owner_id) if owner_id is not None else None,
    )
    return [dict(row) for row in rows]


__all__ = [
    "list_project_jobs",
    "list_project_sessions",
    "read_generations",
    "read_job",
    "read_thread",
]
