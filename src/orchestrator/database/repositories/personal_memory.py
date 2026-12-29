"""Personal memory persistence: the eligibility facts, a session's stored
grant and the project's switch.

knowledge-base/knowledge/features/personal_memory.md §4.1, §4.2, §4.10. The
note is a memory like any other (``repositories/agent_memories.py``).
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import UUID


def _uuid(value: str) -> UUID | None:
    try:
        return UUID(str(value))
    except (TypeError, ValueError):
        return None


class PersonalMemoryRepository:
    """Eligibility, grant and switch queries; the facade owns the pool."""

    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire

    async def personal_memory_eligibility(self, user_id: str) -> dict[str, Any] | None:
        """The facts rules 2 and 3 of §4.1 decide on, for one user.

        ``members``: rows in the personal project; ``owner``: the user is one
        of them with the owner role; ``sharers``: other accounts whose default
        project it is (nothing in the schema makes that column unique).
        """
        uid = _uuid(user_id)
        if uid is None:
            return None
        async with self.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT u.id, u.default_project_id, u.is_approved,
                       p.id AS project_id, p.is_default,
                       (SELECT count(*) FROM project_members pm
                         WHERE pm.project_id = p.id) AS members,
                       EXISTS (SELECT 1 FROM project_members pm
                                WHERE pm.project_id = p.id AND pm.user_id = u.id
                                  AND pm.role = 'owner') AS owner,
                       (SELECT count(*) FROM users o
                         WHERE o.default_project_id = p.id AND o.id <> u.id) AS sharers
                FROM users u
                LEFT JOIN projects p ON p.id = u.default_project_id
                WHERE u.id = $1
                """,
                uid,
            )
        if row is None:
            return None
        return {
            "project_id": row["project_id"],
            "is_default": bool(row["is_default"]),
            "members": int(row["members"] or 0),
            "owner": bool(row["owner"]),
            "sharers": int(row["sharers"] or 0),
            "user": {
                "id": str(row["id"]),
                "default_project_id": row["default_project_id"],
                "is_approved": bool(row["is_approved"]),
            },
        }

    # -- The session's grant (§4.2) ------------------------------------------

    async def get_session_memory_grant(
        self, thread_id: str
    ) -> tuple[bool, bool] | None:
        """``(memory, past_sessions)`` once decided, else None."""
        tid = _uuid(thread_id)
        if tid is None:
            return None
        async with self.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT personal_memory_granted, past_sessions_granted
                FROM thread_session_runtime_state WHERE thread_id = $1
                """,
                tid,
            )
        if row is None or row["personal_memory_granted"] is None:
            return None
        return bool(row["personal_memory_granted"]), bool(row["past_sessions_granted"])

    async def store_session_memory_grant(
        self, thread_id: str, memory: bool, past_sessions: bool
    ) -> tuple[bool, bool]:
        """Store a decided grant unless one is stored already; return the
        stored one. Two attaches deciding at once keep the first."""
        tid = _uuid(thread_id)
        if tid is None:
            raise ValueError("thread id is not a UUID")
        async with self.acquire() as conn:
            row = await conn.fetchrow(
                """
                INSERT INTO thread_session_runtime_state
                    (thread_id, personal_memory_granted, past_sessions_granted)
                VALUES ($1, $2, $3)
                ON CONFLICT (thread_id) DO UPDATE
                   SET personal_memory_granted = EXCLUDED.personal_memory_granted,
                       past_sessions_granted = EXCLUDED.past_sessions_granted,
                       updated_at = now()
                 WHERE thread_session_runtime_state.personal_memory_granted IS NULL
                RETURNING personal_memory_granted, past_sessions_granted
                """,
                tid,
                bool(memory),
                bool(past_sessions),
            )
            if row is None:
                row = await conn.fetchrow(
                    """
                    SELECT personal_memory_granted, past_sessions_granted
                    FROM thread_session_runtime_state WHERE thread_id = $1
                    """,
                    tid,
                )
        return bool(row["personal_memory_granted"]), bool(row["past_sessions_granted"])

    async def newest_human_message_seq(self, thread_id: str) -> int | None:
        """The seq of the session's newest human message, for a commit's
        ``Seq:`` line (§4.11)."""
        tid = _uuid(thread_id)
        if tid is None:
            return None
        async with self.acquire() as conn:
            value = await conn.fetchval(
                """
                SELECT max(seq) FROM thread_messages
                WHERE thread_id = $1 AND role = 'human' AND rewound_at IS NULL
                """,
                tid,
            )
        return int(value) if value is not None else None

    # -- The project switch (§4.10) -------------------------------------------

    async def project_personal_memory_switches(
        self, project_ids: list[str]
    ) -> dict[str, bool]:
        """``{project_id: enabled}`` for the projects that exist."""
        ids = [uid for uid in (_uuid(p) for p in project_ids) if uid is not None]
        if not ids:
            return {}
        async with self.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id, personal_memory_enabled FROM projects WHERE id = ANY($1::uuid[])",
                ids,
            )
        return {str(r["id"]): bool(r["personal_memory_enabled"]) for r in rows}

    async def set_project_personal_memory(
        self, project_id: str, enabled: bool
    ) -> bool | None:
        """Set the switch; None when the project does not exist."""
        pid = _uuid(project_id)
        if pid is None:
            return None
        async with self.acquire() as conn:
            value = await conn.fetchval(
                """
                UPDATE projects SET personal_memory_enabled = $2, updated_at = now()
                WHERE id = $1 RETURNING personal_memory_enabled
                """,
                pid,
                bool(enabled),
            )
        return None if value is None else bool(value)
