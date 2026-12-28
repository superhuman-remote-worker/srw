"""Attest a job's creator inside the transaction that admits new work."""

from __future__ import annotations


async def lock_creator(conn, grant_id, project_id, user_id):
    """Use only the current delivery. Keep its grant and job until INSERT.

    The grant-to-job mapping added for officer memory also covers ordinary
    workers. A stateless delivery additionally needs its exact live lease.
    """
    return await conn.fetchrow(
        """SELECT j.id, j.officer_role, j.automation_id
             FROM officer_job_grants b
             JOIN runtime_actor_grants g ON g.id=b.grant_id
             JOIN jobs j ON j.id=b.job_id
            WHERE g.id=$1 AND g.revoked_at IS NULL AND g.caller_kind='worker'
              AND g.refresh_expires_at>clock_timestamp()
              AND j.status='processing' AND j.project_id=$2 AND g.project_id=$2
              AND j.user_id=$3 AND g.user_id=$3
              AND (b.lease_token IS NULL OR EXISTS (
                  SELECT 1 FROM run_queue q WHERE q.unit_id=j.id
                    AND q.unit_kind='worker_batch' AND q.state='leased'
                    AND q.lease_token=b.lease_token AND q.leased_until>clock_timestamp()
                    FOR SHARE))
            FOR SHARE OF b, g, j""",
        grant_id,
        project_id,
        user_id,
    )
