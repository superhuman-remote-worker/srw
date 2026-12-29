"""The queries of past-session search: a user's earlier sessions, word for word.

knowledge-base/knowledge/features/personal_memory.md §4.5. The scope is bound
from the runtime actor, never from tool arguments: the user's own human
sessions in the same project (or, for a session without a project, their
other sessions without one), the current session included. Officer and
conference threads are not sessions of the user's: an officer is the
project's post (``project_officers.thread_id``, and every earlier thread in
its ``incarnations``), a conference is marked in the thread's
``metadata.config_override.officer``. Every human session carries that block
too, with both flags false, so the flags are read, not the block's presence.

Only what was said is searched: human and AI messages with text, not
rewound. Tool output (most of the bytes, and the main injection surface),
context entries, events and summaries are left out.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

#: A search counts its matching messages up to this many, then says "more".
COUNT_CAP = 1000


@dataclass(frozen=True)
class PastSessionScope:
    """Whose sessions, in which project: what the runtime actor binds."""

    user_id: str
    project_id: str | None


def _uuid(value: Any) -> UUID | None:
    try:
        return UUID(str(value))
    except (TypeError, ValueError):
        return None


# $1 user, $2 project (NULL: sessions without a project).
_SCOPE = """
    FROM thread_messages m
    JOIN threads t ON t.id = m.thread_id
    WHERE t.kind = 'session'
      AND t.user_id = $1::uuid
      AND t.project_id IS NOT DISTINCT FROM $2::uuid
      AND lower(coalesce(t.metadata #>> '{config_override,officer,enabled}', 'false'))
          NOT IN ('true', '1')
      AND lower(coalesce(t.metadata #>> '{config_override,officer,conference}', 'false'))
          NOT IN ('true', '1')
      AND t.metadata->'former_officer' IS DISTINCT FROM 'true'::jsonb
      AND NOT EXISTS (
          SELECT 1 FROM project_officers po
           WHERE po.thread_id = t.id
              OR po.incarnations @> jsonb_build_array(
                     jsonb_build_object('thread_id', t.id::text))
      )
      AND m.rewound_at IS NULL
      AND m.role IN ('human', 'user', 'ai')
      AND btrim(coalesce(m.content, '')) <> ''
"""


def _period(
    after: datetime | None, before: datetime | None, first: int
) -> tuple[str, list[Any]]:
    """SQL conditions on ``m.created_at`` and their values, numbered from
    ``first``."""
    sql, values = "", []
    if after is not None:
        values.append(after)
        sql += f" AND m.created_at >= ${first + len(values) - 1}"
    if before is not None:
        values.append(before)
        sql += f" AND m.created_at < ${first + len(values) - 1}"
    return sql, values


class PastSessionsRepository:
    """Read-only queries over ``thread_messages``; the facade owns the pool."""

    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire

    async def search_past_sessions(
        self,
        scope: PastSessionScope,
        regex: str,
        *,
        after: datetime | None,
        before: datetime | None,
        limit: int,
        timeout_ms: int,
    ) -> tuple[list[dict[str, Any]], int, int, list[dict[str, Any]]]:
        """``(hits, messages, sessions, info)`` for a Postgres regular
        expression matched case-insensitively per line.

        One statement does the matching, the count and the lines around a
        hit, so the statement timeout bounds the whole search (§4.5: ALC ran
        three, each with its own timeout). The count stops after
        ``COUNT_CAP`` + 1 messages. ``hits`` are the newest first, with the
        non-empty lines before and after each matching line; ``info`` names
        their sessions.
        """
        period, values = _period(after, before, 6)
        sql = f"""
            WITH matched AS MATERIALIZED (
                SELECT m.thread_id, m.seq, m.role, m.content, m.created_at
                {_SCOPE} AND m.content ~* $3{period}
                ORDER BY m.created_at DESC, m.seq DESC
                LIMIT $5
            ), totals AS (
                SELECT count(*) AS messages, count(DISTINCT thread_id) AS sessions
                FROM matched
            ), candidates AS (
                SELECT * FROM matched ORDER BY created_at DESC, seq DESC LIMIT $4
            ), lines AS (
                SELECT c.thread_id, c.seq, c.role, c.created_at, line.body, line.n,
                       row_number() OVER w AS k,
                       lag(line.body) OVER w AS line_before,
                       lead(line.body) OVER w AS line_after
                FROM candidates c,
                     regexp_split_to_table(c.content, E'\\n')
                         WITH ORDINALITY AS line(body, n)
                WHERE btrim(line.body) <> ''
                WINDOW w AS (PARTITION BY c.thread_id, c.seq ORDER BY line.n)
            )
            SELECT totals.messages, totals.sessions, hit.*
            FROM totals
            LEFT JOIN LATERAL (
                SELECT l.thread_id, l.seq, l.role, l.created_at, l.body, l.k,
                       l.line_before, l.line_after,
                       regexp_instr(l.body, $3, 1, 1, 0, 'i') AS position
                FROM lines l
                WHERE l.body ~* $3
                ORDER BY l.created_at DESC, l.seq DESC, l.n
                LIMIT $4
            ) hit ON TRUE
        """
        async with self.acquire() as conn:
            async with conn.transaction(readonly=True):
                await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
                rows = await conn.fetch(
                    sql,
                    scope.user_id,
                    scope.project_id,
                    regex,
                    int(limit),
                    COUNT_CAP + 1,
                    *values,
                )
                hits = [dict(row) for row in rows if row["thread_id"] is not None]
                ids = list(dict.fromkeys(hit["thread_id"] for hit in hits))
                info = await self._info(conn, scope, ids)
        messages = int(rows[0]["messages"]) if rows else 0
        sessions = int(rows[0]["sessions"]) if rows else 0
        return hits, messages, sessions, info

    async def _info(
        self, conn: Any, scope: PastSessionScope, ids: list[Any]
    ) -> list[dict[str, Any]]:
        if not ids:
            return []
        rows = await conn.fetch(
            f"""
            SELECT t.id, t.title, count(*) AS messages,
                   min(m.created_at) AS first_at, max(m.created_at) AS last_at
            {_SCOPE} AND t.id = ANY($3::uuid[])
            GROUP BY t.id
            """,
            scope.user_id,
            scope.project_id,
            [_uuid(value) for value in ids],
        )
        return [dict(row) for row in rows]

    async def list_past_sessions(
        self,
        scope: PastSessionScope,
        *,
        after: datetime | None,
        before: datetime | None,
        limit: int,
    ) -> tuple[list[dict[str, Any]], int]:
        """The sessions with messages in the period, most recent first, with
        their newest compaction summary and their first human message;
        and how many there are in all."""
        period, values = _period(after, before, 4)
        in_period = f"bool_or(TRUE{period})" if period else "TRUE"
        rows = await self._fetch(
            f"""
            SELECT t.id, t.title, count(*) AS messages,
                   min(m.created_at) AS first_at, max(m.created_at) AS last_at,
                   (SELECT s.content FROM thread_messages s
                     WHERE s.thread_id = t.id AND s.role = 'summary'
                       AND s.rewound_at IS NULL
                     ORDER BY s.seq DESC LIMIT 1) AS summary,
                   (SELECT f.content FROM thread_messages f
                     WHERE f.thread_id = t.id AND f.role IN ('human', 'user')
                       AND f.rewound_at IS NULL
                       AND btrim(coalesce(f.content, '')) <> ''
                     ORDER BY f.seq LIMIT 1) AS opening,
                   count(*) OVER () AS total
            {_SCOPE}
            GROUP BY t.id
            HAVING {in_period}
            ORDER BY max(m.created_at) DESC
            LIMIT $3
            """,
            scope.user_id,
            scope.project_id,
            int(limit),
            *values,
        )
        total = int(rows[0]["total"]) if rows else 0
        return [dict(row) for row in rows], total

    async def past_session_seqs(
        self, scope: PastSessionScope, session_id: str
    ) -> list[int]:
        """The seqs of a session's messages in scope, in order; empty for a
        session that is not among the caller's past sessions."""
        session = _uuid(session_id)
        if session is None:
            return []
        rows = await self._fetch(
            f"SELECT m.seq {_SCOPE} AND t.id = $3::uuid ORDER BY m.seq",
            scope.user_id,
            scope.project_id,
            session,
        )
        return [int(row["seq"]) for row in rows]

    async def past_session_messages(
        self, scope: PastSessionScope, session_id: str, seqs: list[int]
    ) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
        """The messages with these seqs, in order, and the session's info."""
        session = _uuid(session_id)
        if session is None or not seqs:
            return [], None
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT m.seq, m.role, m.content, m.created_at
                {_SCOPE} AND t.id = $3::uuid AND m.seq = ANY($4::bigint[])
                ORDER BY m.seq
                """,
                scope.user_id,
                scope.project_id,
                session,
                [int(seq) for seq in seqs],
            )
            info = await self._info(conn, scope, [session])
        return [dict(row) for row in rows], (info[0] if info else None)

    async def _fetch(self, sql: str, *args: Any) -> list[Any]:
        async with self.acquire() as conn:
            return await conn.fetch(sql, *args)
