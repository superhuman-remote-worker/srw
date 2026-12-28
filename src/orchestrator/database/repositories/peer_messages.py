"""Rows of ``peer_messages`` (agent_to_agent_messages.md §4.6)."""

from __future__ import annotations

from typing import Any, Iterable
from uuid import UUID

KEEP_DAYS = 30


async def lock_pair(conn: Any, one: str, other: str) -> None:
    """One writer at a time between two agents, in either direction: the
    count of the brake stays true, and two that write to each other at the
    same moment take their locks in one order."""
    await conn.execute(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
        "peer_messages:" + ":".join(sorted((one, other))),
    )


async def get(conn: Any, message_id: str) -> Any:
    return await conn.fetchrow(
        "SELECT * FROM peer_messages WHERE id = $1", UUID(message_id)
    )


async def between(conn: Any, one: str, other: str) -> int:
    """Messages of the last hour between two agents, both directions."""
    return await conn.fetchval(
        """SELECT count(*) FROM peer_messages
            WHERE kind = 'message' AND created_at > now() - interval '1 hour'
              AND ((sender_id = $1 AND recipient_id = $2)
                OR (sender_id = $2 AND recipient_id = $1))""",
        UUID(one),
        UUID(other),
    )


async def sent_already(conn: Any, sender: str, recipient: str, body: str) -> bool:
    """The same text to the same agent within the last hour."""
    return await conn.fetchval(
        """SELECT EXISTS (SELECT 1 FROM peer_messages
            WHERE kind = 'message' AND created_at > now() - interval '1 hour'
              AND sender_id = $1 AND recipient_id = $2 AND body = $3
              AND state <> 'not_delivered')""",
        UUID(sender),
        UUID(recipient),
        body,
    )


async def writers_to(conn: Any, recipient: str) -> list[tuple[str, str]]:
    """Who wrote to this agent: they can be answered, listed or not."""
    rows = await conn.fetch(
        "SELECT DISTINCT sender_kind, sender_id FROM peer_messages "
        "WHERE recipient_id = $1 AND kind = 'message'",
        UUID(recipient),
    )
    return [(row["sender_kind"], str(row["sender_id"])) for row in rows]


async def insert(
    conn: Any,
    message_id: str,
    *,
    project_id: str,
    sender: tuple[str, str, str],
    recipient: tuple[str, str, str],
    body: str,
    about_id: str | None = None,
    reason: str | None = None,
) -> Any:
    """A message, or with ``about_id`` the notice that one was not read; None
    when it exists. ``sender`` and ``recipient``: kind, ID, label."""
    return await conn.fetchrow(
        """INSERT INTO peer_messages
               (id, kind, about_id, project_id, sender_kind, sender_id,
                sender_label, recipient_kind, recipient_id, recipient_label,
                body, reason)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
           ON CONFLICT DO NOTHING RETURNING *""",
        UUID(message_id),
        "notice" if about_id else "message",
        UUID(about_id) if about_id else None,
        UUID(project_id),
        sender[0],
        UUID(sender[1]),
        sender[2],
        recipient[0],
        UUID(recipient[1]),
        recipient[2],
        body,
        reason,
    )


async def settle(
    conn: Any, message_id: Any, state: str, reason: str | None = None
) -> bool:
    """Close a waiting message; False when somebody else did."""
    return bool(
        await conn.fetchval(
            """UPDATE peer_messages
                  SET state = $2, settled_at = now(), reason = COALESCE($3, reason)
                WHERE id = $1 AND state = 'sent' RETURNING true""",
            UUID(str(message_id)),
            state,
            reason,
        )
    )


async def read_by_job(conn: Any, job_id: UUID, reply_keys: Iterable[str]) -> int:
    """The job confirmed these inbox entries; how many were messages."""
    ids = []
    for key in reply_keys:
        if key.startswith("id:"):
            try:
                ids.append(UUID(key[3:]))
            except ValueError:
                continue
    if not ids:
        return 0
    rows = await conn.fetch(
        """UPDATE peer_messages SET state = 'delivered', settled_at = now()
            WHERE id = ANY($1::uuid[]) AND recipient_kind = 'job'
              AND recipient_id = $2 AND state = 'sent' RETURNING 1""",
        ids,
        job_id,
    )
    return len(rows)


async def claim_waiting(conn: Any, *, limit: int) -> list[Any]:
    """The waiting messages that were not looked at for the longest time."""
    return await conn.fetch(
        """UPDATE peer_messages SET checked_at = now()
            WHERE id IN (
                SELECT id FROM peer_messages
                 WHERE state = 'sent' AND created_at < now() - interval '10 seconds'
                 ORDER BY checked_at NULLS FIRST, created_at
                 LIMIT $1 FOR UPDATE SKIP LOCKED)
        RETURNING *, created_at < now() - interval '7 days' AS too_old""",
        limit,
    )


async def delete_old(conn: Any) -> None:
    await conn.execute(
        "DELETE FROM peer_messages WHERE state <> 'sent' "
        f"AND settled_at < now() - interval '{KEEP_DAYS} days'"
    )
