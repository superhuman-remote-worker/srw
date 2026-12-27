"""Work an officer's set-up leaves for the forge: a repository to make.

``officer_memory_tasks`` also holds removals of files of officers that were
removed before memories had rows of their own (``agent_memories``); no new
ones are written.
"""

from __future__ import annotations

from uuid import UUID


async def request_vault(db, project_id):
    await db.execute(
        """INSERT INTO officer_memory_tasks (id, project_id)
           VALUES ($1,$1) ON CONFLICT DO NOTHING""",
        UUID(str(project_id)),
    )


async def vault_pending(conn, project_id):
    return await conn.fetchval(
        "SELECT true FROM officer_memory_tasks WHERE id=$1 AND repository_id IS NULL",
        UUID(str(project_id)),
    )


async def claim(db, project_id=None):
    """A short lease makes a crashed request recoverable on another replica."""
    return await db.fetchrow(
        """UPDATE officer_memory_tasks SET retry_at=now()+interval '1 minute'
           WHERE id=(
             SELECT id FROM officer_memory_tasks WHERE retry_at<=now()
             AND ($1::uuid IS NULL OR project_id=$1)
             ORDER BY retry_at, id LIMIT 1 FOR UPDATE SKIP LOCKED)
           RETURNING *""",
        UUID(str(project_id)) if project_id else None,
    )


async def finish(db, task):
    await db.execute(
        "DELETE FROM officer_memory_tasks WHERE id=$1 AND retry_at=$2",
        task["id"],
        task["retry_at"],
    )


async def vault_owner(db, project_id):
    return await db.fetchval(
        """SELECT user_id FROM project_members WHERE project_id=$1 AND role='owner'
           ORDER BY added_at, user_id LIMIT 1""",
        project_id,
    )
