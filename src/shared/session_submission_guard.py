"""Serialize legacy human input with the editable queue at the thread lock."""

#: A follow-up in one of these states goes before a new message. The rest
#: ('included', 'started', 'removed') is settled.
PENDING_STATES: tuple[str, ...] = (
    "waiting",
    "paused",
    "starting",
    "held",
    "preparing",
    "dispatching",
    "uncertain",
    "review",
)


async def pending_humans(conn, thread_id) -> bool:
    return (
        await conn.fetchval(
            """SELECT EXISTS(SELECT FROM thread_submissions WHERE thread_id=$1
            AND state = ANY($2::text[]))""",
            thread_id,
            list(PENDING_STATES),
        )
        is True
    )
