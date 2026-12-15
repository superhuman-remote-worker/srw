"""Database steps after a commissioned officer has finished retiring.

The release pass must close commission and officer loop admission first.
This module is deliberately inert on application startup during rehearsal.
"""

from uuid import UUID

REASON = "officer_automation_transition"


async def finish_project(conn, project_id: str) -> tuple[int, int] | None:
    """Mark historical threads and pause running officer loops atomically.

    Return the numbers changed or None while a post is occupied or retiring.
    A historical thread may already have been deleted. Never use an entry in
    incarnation history as authority to modify another project's sessions.
    """
    project = UUID(project_id)
    async with conn.transaction():
        post = await conn.fetchrow(
            "SELECT thread_id FROM project_officers WHERE project_id=$1 FOR UPDATE",
            project,
        )
        if post and post["thread_id"] is not None:
            return None
        threads = await conn.fetch(
            """SELECT t.id, t.status, t.runtime_retirement_token
               FROM threads t
               JOIN project_officers p ON p.project_id=t.project_id
               WHERE p.project_id=$1 AND p.incarnations @> jsonb_build_array(
                   jsonb_build_object('thread_id', t.id::text))
               ORDER BY t.id FOR UPDATE OF t""",
            project,
        )
        if any(
            row["status"] != "ended" or row["runtime_retirement_token"] is not None
            for row in threads
        ):
            return None
        marked = await conn.fetch(
            """UPDATE threads
                  SET metadata=COALESCE(metadata,'{}'::jsonb) || '{"former_officer":true}'::jsonb
                WHERE id=ANY($1::uuid[]) AND metadata->'former_officer' IS DISTINCT FROM 'true'::jsonb
                RETURNING id""",
            [row["id"] for row in threads],
        )
        paused = await conn.fetch(
            """UPDATE project_loops
                  SET status='paused', stop_reason=$2, updated_at=now()
                WHERE project_id=$1 AND scheduling='officer' AND status='running'
                RETURNING id""",
            project,
            REASON,
        )
        return len(marked), len(paused)
