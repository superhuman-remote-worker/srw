"""Officer memory is separate from the knowledge index and personal notes."""

from __future__ import annotations

from uuid import UUID


async def job_binding(db, actor):
    """Match the server's current delivery, including the job and both halves."""
    if not actor.grant_id:
        return None
    async with db.acquire() as conn:
        return await conn.fetchrow(
            """SELECT w.id AS worker_id, w.officer, j.id AS job_id, j.officer_role
                 FROM officer_job_grants b
                 JOIN runtime_actor_grants g ON g.id=b.grant_id
                 JOIN jobs j ON j.id=b.job_id
                 JOIN automations a ON a.id=j.automation_id
                 JOIN automations w ON w.project_id=a.project_id AND w.officer=a.officer
                                   AND w.officer_role='worker'
                 JOIN projects p ON p.id=a.project_id
                WHERE g.id=$1 AND g.revoked_at IS NULL AND g.caller_kind='worker'
                  AND (b.lease_token IS NULL OR EXISTS (
                      SELECT 1 FROM run_queue q WHERE q.unit_id=j.id
                        AND q.unit_kind='worker_batch' AND q.state='leased'
                        AND q.lease_token=b.lease_token AND q.leased_until>now()))
                  AND j.status='processing' AND j.officer_role=a.officer_role
                  AND j.project_id=$2 AND a.project_id=$2 AND g.project_id=$2
                  AND j.user_id=$3 AND a.owner_id=$3 AND g.user_id=$3 AND w.owner_id=$3
                  AND p.status='active'""",
            UUID(actor.grant_id),
            UUID(actor.project_id),
            UUID(actor.user_id),
        )


async def talk_binding(db, thread_id, project_id, user_id):
    """Only session admission writes officer_talk. Never accept a name from a caller."""
    async with db.acquire() as conn:
        return await conn.fetchrow(
            """SELECT w.id AS worker_id, w.officer
                 FROM threads t
                 JOIN automations w ON w.project_id=t.project_id
                     AND w.id::text=t.metadata #>> '{officer_talk,automation_id}'
                     AND w.officer_role='worker'
                 JOIN projects p ON p.id=w.project_id
                WHERE t.id=$1 AND t.project_id=$2 AND t.user_id=$3
                  AND t.kind='session' AND t.status<>'ended' AND p.status='active'""",
            UUID(str(thread_id)),
            UUID(str(project_id)),
            UUID(str(user_id)),
        )


async def read(db, worker_id: str):
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT * FROM officer_memories WHERE worker_id=$1", UUID(worker_id)
        )
    return dict(row) if row else None


async def write(
    db,
    worker_id,
    *,
    expected_blob,
    content,
    blob_sha,
    commit_sha,
    repository_id,
    branch,
    last_writer,
):
    """Compare the previous blob even on first insert and during concurrent repair."""
    async with db.transaction_scope() as conn:
        # A removal can commit after Git acknowledged the write and before
        # this repair. Never insert an orphan or fail with a foreign key error.
        if not await conn.fetchval(
            "SELECT true FROM automations WHERE id=$1 FOR KEY SHARE", UUID(worker_id)
        ):
            return False
        return bool(
            await conn.fetchval(
                """INSERT INTO officer_memories
                  (worker_id, content, blob_sha, commit_sha, repository_id, branch, last_writer)
               SELECT $1, $3, $4, $5, $6, $7, $8
               WHERE $2::text IS NULL OR EXISTS (
                   SELECT 1 FROM officer_memories WHERE worker_id=$1 AND blob_sha=$2)
               ON CONFLICT (worker_id) DO UPDATE SET
                   content=EXCLUDED.content, blob_sha=EXCLUDED.blob_sha,
                   commit_sha=EXCLUDED.commit_sha, repository_id=EXCLUDED.repository_id,
                   branch=EXCLUDED.branch, last_writer=COALESCE(EXCLUDED.last_writer,officer_memories.last_writer),
                   updated_at=now()
               WHERE officer_memories.blob_sha IS NOT DISTINCT FROM $2
               RETURNING true""",
                UUID(worker_id),
                expected_blob,
                content,
                blob_sha,
                commit_sha,
                UUID(str(repository_id)),
                branch,
                last_writer,
            )
        )


async def lock_writer(conn, worker_id, project_id):
    """Keep the worker alive for one bounded Git commit, including a repair."""
    return await conn.fetchval(
        """SELECT true FROM automations
           WHERE id=$1 AND project_id=$2 AND officer_role='worker'
           FOR KEY SHARE""",
        UUID(worker_id),
        UUID(project_id),
    )


async def enqueue_removal(conn, project_id, worker_id):
    # A previous save may have landed just before a crash, without a mirror.
    # Capture the still-attached managed vault even in that case.
    await conn.execute(
        """INSERT INTO officer_memory_tasks (id, project_id, repository_id, branch)
           SELECT $1, r.project_id, r.id, coalesce(m.branch, r.branch, 'main')
           FROM project_repositories r
           LEFT JOIN officer_memories m ON m.worker_id=$1 AND m.repository_id=r.id
           WHERE r.project_id=$2 AND r.role='knowledge' AND r.is_managed
           ORDER BY r.created_at LIMIT 1""",
        worker_id,
        UUID(str(project_id)),
    )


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
