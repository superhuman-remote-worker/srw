"""Named memories: the rows of ``agent_memories``.

knowledge-base/knowledge/features/memory_connector.md §4.1. A memory's text is
a file in its project's knowledge repository; the row mirrors it. Every write
of the mirror is conditional on the blob id it replaces, so a slower writer
never overwrites a newer one, and never touches a deleted memory.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import UUID
from shared.personal_memory import MemoryNotInProject

_COLUMNS = (
    "id, project_id, user_id, name, path, content, blob_sha, commit_sha, "
    "repository_id, branch, last_writer, created_by, created_at, updated_at, "
    "deleted_at, clear_file_at"
)


def _uuid(value: Any) -> UUID | None:
    try:
        return UUID(str(value))
    except (TypeError, ValueError):
        return None


def _row(row: Any) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    for key in ("id", "project_id", "user_id", "repository_id", "created_by"):
        if result.get(key) is not None:
            result[key] = str(result[key])
    return result


async def insert_memory(
    conn: Any,
    memory_id: str,
    *,
    project_id: str,
    name: str,
    path: str,
    created_by: str | None,
) -> dict[str, Any] | None:
    """A new memory in the caller's transaction; None when the name is taken."""
    return _row(
        await conn.fetchrow(
            f"""
            INSERT INTO agent_memories (id, project_id, name, path, created_by)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (project_id, lower(name))
                WHERE deleted_at IS NULL AND user_id IS NULL DO NOTHING
            RETURNING {_COLUMNS}
            """,
            UUID(str(memory_id)),
            UUID(str(project_id)),
            name,
            path,
            _uuid(created_by),
        )
    )


async def find_memory(conn: Any, project_id: str, ref: str) -> dict[str, Any] | None:
    """By ID or name in one project. Deleted ones are left out, and so is a
    person's own: it is never picked, it goes along."""
    pid = _uuid(project_id)
    if pid is None or not ref:
        return None
    return _row(
        await conn.fetchrow(
            f"""
            SELECT {_COLUMNS} FROM agent_memories
            WHERE project_id = $1 AND deleted_at IS NULL AND user_id IS NULL
              AND (id = $2 OR lower(name) = lower($3))
            """,
            pid,
            _uuid(ref),
            ref,
        )
    )


async def require_memory(conn: Any, memory_id: Any, project_id: Any) -> None:
    """In the transaction that writes the work: its memory is one of its
    project's, and is not deleted before the work is there."""
    if memory_id is None:
        return
    if not project_id or not await conn.fetchval(
        """
        SELECT true FROM agent_memories
         WHERE id = $1 AND project_id = $2 AND deleted_at IS NULL AND user_id IS NULL
           FOR SHARE
        """,
        UUID(str(memory_id)),
        UUID(str(project_id)),
    ):
        raise MemoryNotInProject("The project has no such memory (any more)")


class MemoryInUse(ValueError):
    """An officer or an automation has the memory."""


async def drop_older_copy(conn: Any, memory_id: str) -> None:
    """The text this memory was copied from (0640), once the copy moves on: a
    line that is removed here has to be gone there too. Goes with those
    tables."""
    mid = UUID(str(memory_id))
    await conn.execute("DELETE FROM officer_memories WHERE worker_id = $1", mid)
    await conn.execute(
        "DELETE FROM user_memories WHERE user_id = "
        "(SELECT user_id FROM agent_memories WHERE id = $1)",
        mid,
    )


async def delete_memory(conn: Any, memory_id: str) -> bool:
    """Empty the row and queue its file for removal; the name stays. False
    when there was nothing to delete, ``MemoryInUse`` while its jobs would
    start without what it knows.

    Runs in the caller's transaction. The lock comes first: whoever gives the
    memory to an automation holds a share of it (:func:`require_memory`) and is
    seen by the question that follows."""
    mid = UUID(str(memory_id))
    if not await conn.fetchval(
        "SELECT true FROM agent_memories WHERE id = $1 FOR UPDATE", mid
    ):
        return False
    if await conn.fetchval(
        "SELECT true FROM automations WHERE memory_id = $1 LIMIT 1", mid
    ):
        raise MemoryInUse(str(memory_id))
    await drop_older_copy(conn, memory_id)
    return bool(
        await conn.fetchval(
            """
            UPDATE agent_memories
               SET deleted_at = now(), clear_file_at = now(), content = '',
                   blob_sha = NULL, commit_sha = NULL, updated_at = now()
             WHERE id = $1 AND deleted_at IS NULL AND user_id IS NULL
            RETURNING true
            """,
            mid,
        )
    )


class AgentMemoryRepository:
    """Queries over named memories; the facade owns the pool."""

    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire

    async def get_memory(self, memory_id: str) -> dict[str, Any] | None:
        """The row, a deleted memory's too."""
        mid = _uuid(memory_id)
        if mid is None:
            return None
        async with self.acquire() as conn:
            return _row(
                await conn.fetchrow(
                    f"SELECT {_COLUMNS} FROM agent_memories WHERE id = $1", mid
                )
            )

    async def find_memory(self, project_id: str, ref: str) -> dict[str, Any] | None:
        async with self.acquire() as conn:
            return await find_memory(conn, project_id, ref)

    async def list_memories(self, project_id: str) -> list[dict[str, Any]]:
        """The project's memories by name, without people's own, each with
        the officers and automations that have it."""
        pid = _uuid(project_id)
        if pid is None:
            return []
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"""
                SELECT {_COLUMNS},
                       (SELECT coalesce(array_agg(DISTINCT a.officer ORDER BY a.officer)
                                        FILTER (WHERE a.officer IS NOT NULL), '{{}}')
                          FROM automations a WHERE a.memory_id = m.id) AS officers,
                       (SELECT coalesce(array_agg(a.name ORDER BY a.name)
                                        FILTER (WHERE a.officer IS NULL), '{{}}')
                          FROM automations a WHERE a.memory_id = m.id) AS automations
                FROM agent_memories m
                WHERE project_id = $1 AND deleted_at IS NULL AND user_id IS NULL
                ORDER BY lower(name), id
                """,
                pid,
            )
        return [row for row in map(_row, rows) if row is not None]

    async def memory_users(self, memory_id: str) -> dict[str, list[str]]:
        """The officers and automations whose jobs have this memory."""
        async with self.acquire() as conn:
            rows = await conn.fetch(
                "SELECT DISTINCT officer, CASE WHEN officer IS NULL THEN name END AS name "
                "FROM automations WHERE memory_id = $1 ORDER BY 1, 2",
                UUID(str(memory_id)),
            )
        return {
            "officers": [r["officer"] for r in rows if r["officer"]],
            "automations": [r["name"] for r in rows if not r["officer"]],
        }

    async def create_memory(
        self,
        memory_id: str,
        *,
        project_id: str,
        name: str,
        path: str,
        created_by: str | None,
    ) -> dict[str, Any] | None:
        async with self.acquire() as conn:
            return await insert_memory(
                conn,
                memory_id,
                project_id=project_id,
                name=name,
                path=path,
                created_by=created_by,
            )

    async def rename_memory(self, memory_id: str, name: str) -> dict[str, Any] | None:
        """The row with its new name. Raises ``asyncpg.UniqueViolationError``
        when another memory of the project has it."""
        async with self.acquire() as conn:
            return _row(
                await conn.fetchrow(
                    f"""
                    UPDATE agent_memories SET name = $2, updated_at = now()
                    WHERE id = $1 AND deleted_at IS NULL AND user_id IS NULL
                    RETURNING {_COLUMNS}
                    """,
                    UUID(str(memory_id)),
                    name,
                )
            )

    async def delete_memory(self, memory_id: str) -> bool:
        async with self.acquire() as conn, conn.transaction():
            return await delete_memory(conn, memory_id)

    async def write_memory(
        self,
        memory_id: str,
        *,
        expected_blob: str | None,
        content: str,
        blob_sha: str | None,
        commit_sha: str | None,
        repository_id: str | None,
        branch: str | None,
        last_writer: str | None,
    ) -> bool:
        """Write the mirror if it still holds ``expected_blob``.

        A row whose blob id differs is left alone: the newer writer, or the
        next repair, has it right.
        """
        async with self.acquire() as conn, conn.transaction():
            written = bool(
                await conn.fetchval(
                    """
                    UPDATE agent_memories
                       SET content = $3, blob_sha = $4, commit_sha = $5,
                           repository_id = $6, branch = $7,
                           last_writer = COALESCE($8, last_writer),
                           updated_at = now()
                     WHERE id = $1 AND blob_sha IS NOT DISTINCT FROM $2
                       AND deleted_at IS NULL
                    RETURNING true
                    """,
                    UUID(str(memory_id)),
                    expected_blob,
                    content,
                    blob_sha,
                    commit_sha,
                    _uuid(repository_id),
                    branch,
                    last_writer,
                )
            )
            if written:
                await drop_older_copy(conn, memory_id)
            return written

    # -- a person's own memory -------------------------------------------------

    async def get_own_memory(self, user_id: str) -> dict[str, Any] | None:
        uid = _uuid(user_id)
        if uid is None:
            return None
        async with self.acquire() as conn:
            return _row(
                await conn.fetchrow(
                    f"SELECT {_COLUMNS} FROM agent_memories WHERE user_id = $1", uid
                )
            )

    async def ensure_own_memory(
        self, user_id: str, project_id: str, path: str
    ) -> dict[str, Any] | None:
        """The person's row, made when it is first needed, in the personal
        project they have now. None when neither works out (another account's
        memory has the place)."""
        uid, pid = _uuid(user_id), _uuid(project_id)
        if uid is None or pid is None:
            return None
        async with self.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    f"SELECT {_COLUMNS} FROM agent_memories WHERE user_id = $1", uid
                )
                if row is not None and row["project_id"] == pid:
                    return _row(row)
                if row is not None:
                    return _row(
                        await conn.fetchrow(
                            f"UPDATE agent_memories SET project_id = $2 "
                            f"WHERE user_id = $1 RETURNING {_COLUMNS}",
                            uid,
                            pid,
                        )
                    )
                await conn.execute(
                    """
                    INSERT INTO agent_memories (project_id, user_id, name, path, created_by)
                    VALUES ($2, $1, 'Personal', $3, $1) ON CONFLICT DO NOTHING
                    """,
                    uid,
                    pid,
                    path,
                )
                return _row(
                    await conn.fetchrow(
                        f"SELECT {_COLUMNS} FROM agent_memories WHERE user_id = $1", uid
                    )
                )

    async def get_memory_paused(self, user_id: str) -> bool:
        uid = _uuid(user_id)
        if uid is None:
            return False
        async with self.acquire() as conn:
            return bool(
                await conn.fetchval(
                    "SELECT personal_memory_paused FROM users WHERE id = $1", uid
                )
            )

    async def set_memory_paused(self, user_id: str, paused: bool) -> bool:
        uid = _uuid(user_id)
        if uid is None:
            return False
        async with self.acquire() as conn:
            return bool(
                await conn.fetchval(
                    "UPDATE users SET personal_memory_paused = $2 WHERE id = $1 "
                    "RETURNING personal_memory_paused",
                    uid,
                    bool(paused),
                )
            )

    # -- files of deleted memories ----------------------------------------------

    async def clear_file_of_deleted_memory(self, memory_id: str) -> None:
        """A commit crossed the removal: remove the file (again)."""
        async with self.acquire() as conn:
            await conn.execute(
                "UPDATE agent_memories SET clear_file_at = now() "
                "WHERE id = $1 AND deleted_at IS NOT NULL",
                UUID(str(memory_id)),
            )

    async def claim_deleted_memory(self) -> dict[str, Any] | None:
        """One deleted memory whose file has to go. The next try is put off
        first, for a minute and then longer, so a crash or another replica
        does not repeat it at once."""
        async with self.acquire() as conn:
            return _row(
                await conn.fetchrow(
                    f"""
                    UPDATE agent_memories
                       SET clear_file_at = now() + greatest(
                           interval '1 minute',
                           least(now() - deleted_at, interval '1 hour'))
                     WHERE id = (SELECT id FROM agent_memories
                                  WHERE clear_file_at <= now()
                                  ORDER BY clear_file_at LIMIT 1
                                  FOR UPDATE SKIP LOCKED)
                    RETURNING {_COLUMNS}
                    """
                )
            )

    async def deleted_memory_file_is_gone(self, memory_id: str, claimed: Any) -> None:
        async with self.acquire() as conn:
            await conn.execute(
                "UPDATE agent_memories SET clear_file_at = NULL "
                "WHERE id = $1 AND clear_file_at = $2",
                UUID(str(memory_id)),
                claimed,
            )

    # -- the two old tables -----------------------------------------------------

    async def copy_older_memory_rows(self) -> int:
        """What an orchestrator of the version before still wrote to the old
        tables while this one was starting. Only rows newer than their copy;
        goes with those tables."""
        async with self.acquire() as conn:
            async with conn.transaction():
                changed = await conn.fetch(
                    """
                    UPDATE agent_memories a
                       SET content = m.content, blob_sha = m.blob_sha,
                           commit_sha = m.commit_sha, repository_id = m.repository_id,
                           branch = m.branch, last_writer = m.last_writer,
                           updated_at = m.updated_at
                      FROM (SELECT NULL::uuid AS worker_id, user_id, content, blob_sha,
                                   commit_sha, repository_id, branch, last_writer, updated_at
                              FROM user_memories
                            UNION ALL
                            SELECT worker_id, NULL, content, blob_sha, commit_sha,
                                   repository_id, branch, last_writer, updated_at
                              FROM officer_memories) m
                     WHERE (a.user_id = m.user_id OR a.id = m.worker_id)
                       AND a.deleted_at IS NULL AND m.updated_at > a.updated_at
                    RETURNING a.id
                    """
                )
        return len(changed)


__all__ = [
    "AgentMemoryRepository",
    "MemoryInUse",
    "MemoryNotInProject",
    "delete_memory",
    "find_memory",
    "insert_memory",
    "require_memory",
]
