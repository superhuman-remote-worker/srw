"""Serialize legacy human input with the editable queue at the thread lock."""


async def pending_humans(conn, thread_id) -> bool:
    return (
        await conn.fetchval(
            """SELECT EXISTS(SELECT FROM thread_submissions WHERE thread_id=$1
            AND state IN ('waiting','paused','starting','held','preparing','dispatching','uncertain','review'))""",
            thread_id,
        )
        is True
    )
