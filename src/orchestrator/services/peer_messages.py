"""Messages between running agents (agent_to_agent_messages.md §4.4 to §4.8).

``message_peer``: one transaction checks the reach, the recipient's state and
the brake and writes the row. What cannot be read is not stored, and the sender
is told why at once. A message is no order and no approval; that stands in the
text around it (``shared.peer_messages``), and the tools and the permission
mode of the recipient are its own.

**A job** reads its rows with its heartbeat or lease renewal and confirms them
when the step that holds them is saved. **A session** gets the message as an
input delivery with the same ID, which starts a turn.

**The sweep** closes what is left: a session's message that was read, one whose
recipient ended before it read it, and one for a session that was asleep. The
sender of an unread message gets one notice; a notice never causes a notice.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from uuid import UUID, uuid4

from orchestrator.database.repositories import peer_messages as rows
from orchestrator.database.repositories import peers as peer_rows
from orchestrator.database.repositories.legion import PAUSED_SUDO, PAUSED_SYSTEM
from orchestrator.database.repositories.peers import Peer
from orchestrator.services import peers
from orchestrator.services.peers import Caller, Seen
from orchestrator.services.run_memories import WRITING_ROLES
from shared.peer_messages import MAX_CHARS, address_in, clean, render
from shared.persistent_input_delivery import (
    InputDeliveryAuthorityLost,
    persist_input_delivery,
)

logger = logging.getLogger(__name__)

SWEEP_SECONDS = 15.0
#: How long a job's end is left alone, so that a confirmation can still arrive.
SETTLE_AFTER_SECONDS = 30
_READ = frozenset({"admitted", "settled"})
_ENDED_JOB = {
    "completed": "it has finished",
    "failed": "it has failed",
    "cancelled": "it was cancelled",
    "pending_review": "it has finished and waits for a review",
    "paused": "it is paused",
}
GONE = "it does not exist any more"
ENDED_SESSION = "its session has ended"
ID_TAKEN = "this message ID is taken."


class Refused(Exception):
    """Nothing was stored. ``why`` completes "Not sent: "."""

    def __init__(self, why: str) -> None:
        super().__init__(why)
        self.why = why


async def send(
    actor: Any, store: Any, *, message_id: str, to: str, message: str, per_hour: int
) -> str:
    """The text ``message_peer`` returns. ``message_id`` is the caller's: the
    same request again sends nothing twice. ``per_hour``: 0 is no brake."""
    try:
        return await _send(
            actor,
            store,
            message_id=str(UUID(message_id)),
            to=to,
            body=clean(message),
            per_hour=per_hour,
        )
    except Refused as refused:
        return f"Not sent: {refused.why}"


async def _send(
    actor: Any, store: Any, *, message_id: str, to: str, body: str, per_hour: int
) -> str:
    if not body:
        raise Refused("the message is empty.")
    if len(body) > MAX_CHARS:
        raise Refused(
            f"the message has {len(body)} characters, {MAX_CHARS} is the most. Put "
            "the content where the other agent can read it, and say where it is."
        )
    caller = await peers.caller_of(actor, store)
    if caller is None or not caller.project_id:
        raise Refused(peers.NO_PROJECT)
    async with store.acquire() as conn:
        if stored := await rows.get(conn, message_id):
            return _again(caller, stored)
    role = await store.get_user_role_in_project(caller.project_id, caller.user_id)
    if not role:
        raise Refused(peers.NO_ACCESS)
    seen = await peers.seen_by(caller, store)
    target, wrote_first = await _recipient(caller, seen, to, store)
    me = caller.me
    mine = peers.short_label(me)
    label = peers.short_label(target)
    if not wrote_first:
        if not target.can_be_written:
            raise Refused(f"{label} takes no messages.")
        if role not in WRITING_ROLES and target.user_id != caller.user_id:
            raise Refused(
                f"the person you work for may only look at {label}, not steer it."
            )
    async with store.acquire() as conn, conn.transaction():
        await rows.lock_pair(conn, me.id, target.id)
        if stored := await rows.get(conn, message_id):
            return _again(caller, stored)
        if why := await _unreachable(conn, target.kind, target.id):
            raise Refused(f"{label}: {why}.")
        if per_hour:
            await _brake(conn, me, target, label, body, per_hour)
        row = await rows.insert(
            conn,
            message_id,
            project_id=caller.project_id,
            sender=(me.kind, me.id, _from(caller, target, seen, mine)),
            recipient=(target.kind, target.id, label),
            body=body,
        )
        if row is None:
            raise Refused(ID_TAKEN)
        asleep = target.kind == "session" and not await _into_session(conn, row)
    return _sent(caller, target, label, asleep=asleep)


def _again(caller: Caller, stored: Any) -> str:
    """The same request once more: it was sent, whatever happened since."""
    if str(stored["sender_id"]) != caller.me.id:
        raise Refused(ID_TAKEN)
    return f"Sent to {stored['recipient_label']}. Do not send it again."


async def _recipient(
    caller: Caller, seen: Seen, to: str, store: Any
) -> tuple[Peer, bool]:
    """The one agent ``to`` names, and whether it waits for an answer. A name
    finds only who can read it; an address also finds who cannot any more, so
    that the caller hears why."""
    async with store.acquire() as conn:
        waits = {
            row["id"]: row["kind"]
            for row in await rows.unanswered(conn, caller.me.id, caller.project_id)
        }
        address = address_in(to)
        reach = {peer.id: peer for peer in seen.peers}
        for key, kind in waits.items():
            if key in reach:
                continue
            if not address and await _unreachable(conn, kind, key):
                continue
            if peer := await _any(conn, kind, key):
                reach[key] = peer
        if address:
            found = [p for p in reach.values() if p.id.startswith(address[1])]
            if not found:
                found = [await _not_listed(conn, caller, address[1])]
        else:
            name = str(to or "").strip().casefold()
            found = [p for p in reach.values() if peers.name_of(p).casefold() == name]
    if not found:
        for officer in seen.officers:
            if officer.name.casefold() == name:
                raise Refused(
                    f"officer {peers.one_line(officer.name, 60)} is not running, and a "
                    "message does not start it."
                )
        raise Refused(
            f'no running agent of your project is called "{peers.one_line(to, 60)}". '
            "list_peers shows who is running, with addresses."
        )
    if len(found) > 1:
        which = ", ".join(sorted(f"{p.kind}:{p.id[:13]}" for p in found))
        raise Refused(f"more than one agent matches. Name one of: {which}.")
    return found[0], found[0].id in waits


async def _any(conn: Any, kind: str, key: str) -> Peer | None:
    if kind == "job":
        return await peer_rows.fetch_job(conn, key)
    return (await peer_rows.fetch_sessions(conn, [key], taking_part=False)).get(key)


async def _not_listed(conn: Any, caller: Caller, beginning: str) -> Peer:
    """An agent that the list does not show and that can still be written to: a
    session of the caller's person that rests or sleeps. Every other address
    is refused, with the reason for what the caller may know about: itself,
    the project's jobs and its person's sessions."""
    if caller.me.id.startswith(beginning):
        raise Refused("that is you.")
    known = await conn.fetch(
        """SELECT 'job' AS kind, id FROM jobs
            WHERE project_id = $1 AND id::text LIKE $3 || '%'
           UNION ALL
           SELECT 'session', id FROM threads
            WHERE project_id = $1 AND user_id = $2 AND kind = 'session'
              AND id::text LIKE $3 || '%'
            LIMIT 2""",
        UUID(caller.project_id),
        UUID(caller.user_id),
        beginning,
    )
    if len(known) == 1:
        kind, key = known[0]["kind"], str(known[0]["id"])
        why = await _unreachable(conn, kind, key)
        if why is None and kind == "session" and (peer := await _any(conn, kind, key)):
            return peer
        raise Refused(f"{kind}:{key[:8]}: {why or 'it takes no messages'}.")
    if await rows.wrote_to(conn, caller.me.id, beginning):
        raise Refused(
            f"you have answered {beginning}, and you can write to it again only "
            "after it writes to you."
        )
    raise Refused(
        f"no running agent of your project has the address {beginning}. "
        "list_peers shows who is running."
    )


async def _unreachable(conn: Any, kind: str, key: str) -> str | None:
    """Why an agent will not read a message, or None when it will."""
    if kind == "session":
        status = await conn.fetchval(
            "SELECT status FROM threads WHERE id = $1", UUID(key)
        )
        return GONE if status is None else ENDED_SESSION if status == "ended" else None
    job = await peer_rows.fetch_job(conn, key)
    if job is None:
        return GONE
    if job.paused_kind in (PAUSED_SYSTEM, PAUSED_SUDO):
        return None
    return _ENDED_JOB.get(job.status)


async def _brake(
    conn: Any, me: Peer, target: Peer, label: str, body: str, per_hour: int
) -> None:
    if await rows.sent_already(conn, me.id, target.id, body):
        raise Refused(
            f"{label} already has exactly this message from you. Do not send it again."
        )
    if await rows.between(conn, me.id, target.id) >= per_hour:
        raise Refused(
            f"you and {label} have exchanged {per_hour} messages in the last hour, "
            "which is the limit here. Do not try again now. Go on alone, or tell "
            "your user where it stands."
        )


async def _into_session(conn: Any, row: Any) -> bool:
    """Give a session its message; False when it takes none now (a session
    with a Pod of its own that is asleep)."""
    try:
        async with conn.transaction():
            await persist_input_delivery(
                conn,
                thread_id=row["recipient_id"],
                delivery_id=row["id"],
                role="event",
                content=render(row),
                # The one source of everything the server puts into a session.
                source="officer_wake",
                turn_number=None,
            )
    except InputDeliveryAuthorityLost:
        return False
    return True


def _from(caller: Caller, target: Peer, seen: Seen, label: str) -> str:
    """The "From" line: name, address, and what the sender is doing."""
    me = caller.me
    if peers.is_same(caller, target):
        label += ", you in another run"
    if me.on_call:
        line = peers.one_line(me.line, peers.NAME_CHARS)
        label += f", {peers.talk(me)}" + (f', line "{line}"' if line else "")
    return label


def _sent(caller: Caller, target: Peer, label: str, *, asleep: bool) -> str:
    if asleep:
        when = "It is asleep and reads it when its person opens it again."
    elif target.kind == "session":
        when = "It reads it as soon as it is free."
    elif target.status == "created":
        when = "It reads it once it has started."
    elif target.status != "processing":
        when = "It reads it when it goes on."
    else:
        when = "It reads it after its current step."
    while_ = " while you still work" if caller.is_job else ""
    return (
        f"Sent to {label}. {when} An answer would reach you as a message{while_}. Go "
        "on with what you would do without it, and do not check again."
    )


# --------------------------------------------------------------------------
# The sweep
# --------------------------------------------------------------------------


async def sweep(store: Any, *, limit: int = 200) -> int:
    """One pass; returns how many messages it closed."""
    async with store.acquire() as conn:
        await rows.delete_old(conn)
        waiting = await rows.claim_waiting(conn, limit=limit)
    closed = 0
    for row in waiting:
        try:
            async with store.acquire() as conn, conn.transaction():
                closed += await _close(conn, row)
        except Exception:
            logger.warning("peer message %s: sweep failed", row["id"], exc_info=True)
    return closed


async def _close(conn: Any, row: Any) -> bool:
    if row["recipient_kind"] == "session":
        delivery = await conn.fetchrow(
            """SELECT delivery.state, message.rewound_at
                 FROM thread_input_deliveries delivery
                 JOIN thread_messages message ON message.id = delivery.message_id
                WHERE delivery.delivery_id = $1""",
            row["id"],
        )
        if delivery and (delivery["state"] in _READ or delivery["rewound_at"]):
            return await rows.settle(conn, row["id"], "delivered")
    key = str(row["recipient_id"])
    why = await _unreachable(conn, row["recipient_kind"], key)
    if why is None and row["too_old"]:
        why = "it was asleep for a week"
    if why is None:
        if row["recipient_kind"] == "session" and delivery is None:
            await _into_session(conn, row)
        return False
    if row["recipient_kind"] == "job" and await conn.fetchval(
        "SELECT updated_at > now() - make_interval(secs => $2) FROM jobs WHERE id = $1",
        row["recipient_id"],
        SETTLE_AFTER_SECONDS,
    ):
        return False
    if row["recipient_kind"] == "session" and not await rows.withdraw_input(
        conn, row["id"]
    ):
        return False
    if not await rows.settle(conn, row["id"], "not_delivered", why):
        return False
    if row["kind"] == "message":
        await _tell_sender(conn, row, why)
    return True


async def _tell_sender(conn: Any, row: Any, why: str) -> None:
    if await _unreachable(conn, row["sender_kind"], str(row["sender_id"])):
        return
    notice = await rows.insert(
        conn,
        str(uuid4()),
        project_id=str(row["project_id"]),
        sender=(
            row["recipient_kind"],
            str(row["recipient_id"]),
            row["recipient_label"],
        ),
        recipient=(row["sender_kind"], str(row["sender_id"]), row["sender_label"]),
        body=row["body"],
        about_id=str(row["id"]),
        reason=why,
    )
    if notice is not None and notice["recipient_kind"] == "session":
        await _into_session(conn, notice)


async def sweep_loop(shutdown_event: asyncio.Event, store: Any) -> None:
    """Every replica runs it; the rows are claimed."""
    while not shutdown_event.is_set():
        try:
            await sweep(store)
        except Exception:
            logger.exception("peer message sweep failed")
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=SWEEP_SECONDS)
        except asyncio.TimeoutError:
            continue


__all__ = ["send", "sweep", "sweep_loop"]
