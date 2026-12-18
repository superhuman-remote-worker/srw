"""Durable user follow-ups. A submission owns no execution input until handoff."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from uuid import UUID

from fastapi import HTTPException

from orchestrator.schemas.session_submissions import (
    EditSubmission,
    NewSubmission,
    RemoveSubmission,
    SubmissionMutation,
)
from orchestrator.services.session_state_snapshot import TURN_LIFECYCLE_KINDS
from orchestrator.services.stateless_input_admission import (
    StatelessInputDependencies,
    admit_stateless_head,
)
from shared.persistent_input_delivery import persist_input_delivery
from shared.session_activation import activation_owner

logger = logging.getLogger(__name__)
_THREAD = """
    SELECT t.id, t.user_id, t.kind, t.execution_lane, t.metadata,
           t.status, t.total_turns, t.events_epoch, t.conversation_revision,
           t.agent_id, t.runtime_retirement_token, t.runtime_attach_token, t.runtime_generation,
           (SELECT pod_uid FROM agents a WHERE a.id=t.agent_id AND a.thread_id=t.id) AS pod_uid,
           (t.kind = 'session' AND
            lower(COALESCE(t.metadata #>> '{config_override,officer,conference}','false'))
                NOT IN ('true','1') AND
            lower(COALESCE(t.metadata #>> '{config_override,officer,enabled}','false'))
                NOT IN ('true','1') AND
            t.metadata->'former_officer' IS DISTINCT FROM 'true'::jsonb AND
            NOT EXISTS (SELECT FROM project_officers o WHERE o.thread_id=t.id
              OR o.incarnations @> jsonb_build_array(jsonb_build_object('thread_id', t.id::text))))
             AS regular
      FROM threads t WHERE t.id=$1
"""
_OPEN = """
    SELECT kind, payload->>'activation_owner' AS activation_owner,
           payload->>'activation_id' AS activation_id,
           payload->>'turn_id' AS turn_id, payload->>'input_id' AS input_id
      FROM thread_events WHERE thread_id=$1 AND epoch=$2 AND kind=ANY($3::text[])
     ORDER BY seq DESC LIMIT 1
"""
# Pickup locks the same row and reads its content as it moves held -> preparing.
_EDITABLE = {"waiting", "paused", "held"}
_CAN_REMOVE = _EDITABLE | {"review", "uncertain"}
_ACTIVE = ("created", "active", "awaiting_user")
_ITEM_KEYS = (
    "id",
    "request_id",
    "action",
    "content",
    "version",
    "ordinal",
    "conversation_revision",
    "activation_id",
    "turn_id",
    "state",
    "message_id",
    "created_at",
    "updated_at",
    "after_tool_id",
)


def _item(row):
    if not row:
        return None
    return {
        k: (
            str(row[k])
            if isinstance(row[k], UUID)
            else row[k].isoformat()
            if k.endswith("_at")
            else row[k]
        )
        for k in _ITEM_KEYS
    }


def _conflict(code, row=None):
    raise HTTPException(409, detail={"code": code, "item": _item(row)})


def _authorize(thread, user):
    if not thread:
        raise HTTPException(404, detail="Session not found")
    if not user.get("is_admin") and str(thread["user_id"]) != str(user["id"]):
        raise HTTPException(403, detail="Not your session")


async def _boundary(conn, thread):
    return await conn.fetchrow(
        _OPEN, thread["id"], thread["events_epoch"], list(TURN_LIFECYCLE_KINDS)
    )


def _pinned_owner(thread):
    try:
        return activation_owner(
            thread["id"],
            agent_id=thread["agent_id"],
            pod_uid=thread["pod_uid"],
            runtime_generation=thread["runtime_generation"],
            runtime_attach_token=thread["runtime_attach_token"],
        )
    except ValueError:
        return None


async def _capabilities(conn, thread, mode):
    tid = thread["id"]
    latest = await _boundary(conn, thread)
    active = (
        latest
        if latest
        and latest["kind"] == "turn.started"
        and latest["activation_id"]
        and latest["activation_owner"]
        and latest["input_id"]
        else None
    )
    eligible = (
        thread["regular"]
        and thread["status"] in _ACTIVE
        and thread["runtime_retirement_token"] is None
    )
    if active and thread["execution_lane"] == "stateless":
        lease = await conn.fetchval(
            """SELECT lease_token FROM run_queue WHERE unit_id=$1
               AND unit_kind='session_turn' AND state='leased' AND leased_until>now()
               AND interrupt_admission_lease_token=lease_token AND interrupt_admission_turn_id=$2""",
            tid,
            int(active["turn_id"]),
        )
        if (
            not lease
            or activation_owner(tid, lease_token=lease) != active["activation_owner"]
        ):
            active = None
    elif active:
        if _pinned_owner(thread) != active["activation_owner"]:
            active = None
    if active and await conn.fetchval(
        """SELECT EXISTS(SELECT FROM thread_interrupt_requests
              WHERE thread_id=$1 AND target_turn_id=$2 AND (outcome IS NULL OR outcome='applied'))""",
        tid,
        int(active["turn_id"]),
    ):
        active = None
    backlog = await conn.fetchval(
        """SELECT EXISTS (SELECT FROM thread_submissions WHERE thread_id=$1
           AND state IN ('waiting','paused','starting'))""",
        tid,
    )
    return {
        "queue_enabled": bool(thread["regular"] and mode in ("queue", "steer")),
        "can_queue": bool(
            eligible and mode in ("queue", "steer") and (active or backlog)
        ),
        "steer_enabled": bool(thread["regular"] and mode == "steer"),
        "can_steer": bool(eligible and mode == "steer" and active),
        "activation_id": active["activation_id"] if active else None,
        "turn_id": int(active["turn_id"]) if active else None,
    }, active


async def submissions(store, tid: UUID, user: dict, mode: str, after: int | None):
    """The projection and upper bound share a snapshot, even during handoff.

    Return latest versions, not a series of intermediate UI states. Keeping
    tombstones lets a disconnected reader repair from its applied cursor.
    """
    async with (
        store.acquire() as conn,
        conn.transaction(isolation="repeatable_read", readonly=True),
    ):
        thread = await conn.fetchrow(_THREAD, tid)
        _authorize(thread, user)
        cursor = (
            await conn.fetchval(
                "SELECT cursor FROM thread_submission_heads WHERE thread_id=$1", tid
            )
            or 0
        )
        caps, _ = await _capabilities(conn, thread, mode)
        reset = after is None or after == 0 or after > cursor
        rows = await conn.fetch(
            """SELECT * FROM thread_submissions WHERE thread_id=$1
               AND change_cursor > $2 AND ($2 > 0 OR state <> 'removed')
               ORDER BY ordinal""",
            tid,
            0 if reset else after,
        )
        return {
            **caps,
            "conversation_revision": thread["conversation_revision"],
            "cursor": cursor,
            "reset": reset,
            "items": [_item(row) for row in rows],
        }


async def mutate_submission(
    store,
    tid: UUID,
    user: dict,
    mode: str,
    body: SubmissionMutation,
    item_id: UUID | None = None,
):
    actor = UUID(str(user["id"]))
    signature = hashlib.sha256(
        json.dumps(
            [type(body).__name__, str(item_id), body.model_dump(mode="json")],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    async with store.acquire() as conn, conn.transaction():
        thread = await conn.fetchrow(_THREAD + " FOR UPDATE OF t", tid)
        _authorize(thread, user)
        receipt = await conn.fetchrow(
            """SELECT fingerprint, submission_id FROM thread_submission_receipts
               WHERE thread_id=$1 AND actor_id=$2 AND request_id=$3""",
            tid,
            actor,
            body.request_id,
        )
        if receipt:
            if receipt["fingerprint"] != signature:
                _conflict("request_id_reused")
            prior = await conn.fetchrow(
                "SELECT * FROM thread_submissions WHERE thread_id=$1 AND id=$2",
                tid,
                receipt["submission_id"],
            )
            return {"accepted": True, "item": _item(prior)}
        if body.expected_conversation_revision != thread["conversation_revision"]:
            _conflict("session_view_stale")
        if not thread["regular"]:
            _conflict("unsupported_session")
        if isinstance(body, NewSubmission):
            caps, active = await _capabilities(conn, thread, mode)
            if body.action == "steer":
                if not (
                    caps["can_steer"]
                    and str(body.activation_id) == caps["activation_id"]
                    and body.target_turn_id == caps["turn_id"]
                ):
                    _conflict("stale_target")
                state = "held"
            else:
                if not caps["can_queue"]:
                    _conflict("queue_unavailable")
                paused = await conn.fetchval(
                    "SELECT EXISTS(SELECT FROM thread_submissions WHERE thread_id=$1 AND state='paused')",
                    tid,
                )
                state = "paused" if paused else "waiting"
            row = await conn.fetchrow(
                """INSERT INTO thread_submissions(thread_id,actor_id,request_id,action,content,
                    conversation_revision,activation_id,turn_id,input_id,state)
                   VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING *""",
                tid,
                actor,
                body.request_id,
                body.action,
                body.content,
                body.expected_conversation_revision,
                UUID(caps["activation_id"]) if active else None,
                caps["turn_id"],
                UUID(active["input_id"]) if active else None,
                state,
            )
        elif isinstance(body, RemoveSubmission):
            current = await conn.fetchrow(
                "SELECT * FROM thread_submissions WHERE thread_id=$1 AND id=$2 FOR UPDATE",
                tid,
                item_id,
            )
            if not current:
                raise HTTPException(404, detail="Submission not found")
            edit = isinstance(body, EditSubmission)
            if current["version"] != body.expected_version or current["state"] not in (
                _EDITABLE if edit else _CAN_REMOVE
            ):
                _conflict("submission_changed", current)
            row = await conn.fetchrow(
                """UPDATE thread_submissions SET content=$3,state=$4 WHERE thread_id=$1 AND id=$2 RETURNING *""",
                tid,
                item_id,
                body.content if edit else "",
                current["state"] if edit else "removed",
            )
        else:
            if thread["status"] not in _ACTIVE or mode not in ("queue", "steer"):
                _conflict("queue_unavailable")
            await conn.execute(
                """UPDATE thread_submissions SET state='waiting',activation_id=NULL
                   WHERE thread_id=$1 AND state='paused'""",
                tid,
            )
            row = None
        await conn.execute(
            """INSERT INTO thread_submission_receipts(thread_id,actor_id,request_id,fingerprint,submission_id)
               VALUES($1,$2,$3,$4,$5)""",
            tid,
            actor,
            body.request_id,
            signature,
            row["id"] if row else None,
        )
        return {"accepted": True, "item": _item(row)}


async def _settle_pending(conn, thread, boundary, queue, pending):
    """Classify old openings exactly once. Missing terminal proof never promotes."""
    tid = thread["id"]
    active = (
        boundary["activation_id"]
        if boundary and boundary["kind"] == "turn.started"
        else None
    )
    if thread["status"] in ("ended", "ending"):
        await conn.execute(
            """UPDATE thread_submissions SET state=CASE WHEN state='dispatching'
                THEN 'uncertain' ELSE 'review' END WHERE thread_id=$1
                AND state IN ('held','preparing','dispatching','waiting','paused','starting')""",
            tid,
        )
        return True
    # Link the sole immutable head to the execution that actually consumed it.
    # This can run after a whole short turn has completed between polls.
    for item in pending:
        if item["state"] != "starting":
            continue
        opening = await conn.fetchrow(
            """SELECT payload->>'turn_id' AS turn_id,payload->>'activation_id' AS activation_id
                 FROM thread_events WHERE thread_id=$1 AND kind='turn.started'
                   AND payload->>'input_id'=$2 ORDER BY epoch DESC,seq DESC LIMIT 1""",
            tid,
            str(item["message_id"]),
        )
        if opening and opening["activation_id"]:
            await conn.execute(
                """UPDATE thread_submissions SET state='started',turn_id=$2,activation_id=$3
                    WHERE id=$1""",
                item["id"],
                int(opening["turn_id"]),
                UUID(opening["activation_id"]),
            )
            # Later waiting items must now observe Stop of this new turn.
            await conn.execute(
                """UPDATE thread_submissions SET activation_id=$2,turn_id=$3
                   WHERE thread_id=$1 AND state='waiting' AND activation_id IS DISTINCT FROM $2""",
                tid,
                UUID(opening["activation_id"]),
                int(opening["turn_id"]),
            )
        else:
            # An older executor can finish the immutable input without an
            # activation event. Never create it again. Without evidence of
            # a normal close the remainder needs an explicit Resume.
            if queue is not None:
                terminal = queue["state"] == "done" and await conn.fetchval(
                    """SELECT seq <= $3 FROM thread_messages
                       WHERE thread_id=$1 AND id=$2""",
                    tid,
                    item["message_id"],
                    queue["consumed_seq"],
                )
                state = "started"
            else:
                delivery = await conn.fetchval(
                    "SELECT state FROM thread_input_deliveries WHERE thread_id=$1 AND message_id=$2",
                    tid,
                    item["message_id"],
                )
                terminal = delivery in ("cancelled", "settled")
                state = "started" if delivery == "settled" else "review"
            if terminal:
                await conn.execute(
                    "UPDATE thread_submissions SET state=$2 WHERE id=$1",
                    item["id"],
                    state,
                )
                await conn.execute(
                    "UPDATE thread_submissions SET state='paused' WHERE thread_id=$1 AND state='waiting'",
                    tid,
                )
        return True

    # A stateless completion can precede physical closure of the interrupt
    # window. Wait for release so a concurrent Stop cannot race promotion.
    if queue and queue["state"] == "leased":
        return True
    targets = {item["activation_id"] for item in pending if item["activation_id"]}
    for activation in targets:
        if active == str(activation) and queue is None:
            if (
                boundary["activation_owner"]
                and _pinned_owner(thread) == boundary["activation_owner"]
            ):
                continue
        outcome = await conn.fetchval(
            """SELECT payload->>'composer_outcome' FROM thread_events
                WHERE thread_id=$1 AND kind='turn.completed' AND payload->>'activation_id'=$2
                ORDER BY epoch DESC,seq DESC LIMIT 1""",
            tid,
            str(activation),
        )
        if (
            outcome == "completed"
            and queue
            and await conn.fetchval(
                """SELECT EXISTS(SELECT FROM thread_interrupt_requests r
               JOIN thread_events e ON e.thread_id=r.thread_id
                 AND e.payload->>'turn_id'=r.target_turn_id::text
               WHERE r.thread_id=$1 AND r.outcome='applied' AND e.kind='turn.started'
                 AND e.payload->>'activation_id'=$2 AND r.requested_at >= e.created_at)""",
                tid,
                str(activation),
            )
        ):
            outcome = "interrupted"
        if outcome != "completed":
            # Never infer completion from an idle worker, park, End or lease loss.
            await conn.execute(
                """UPDATE thread_submissions SET state=CASE
                     WHEN state='waiting' THEN 'paused'
                     WHEN state='dispatching' THEN 'uncertain' ELSE 'review' END
                   WHERE thread_id=$1 AND activation_id=$2 AND state IN
                     ('held','preparing','dispatching','waiting')""",
                tid,
                activation,
            )
            return True
        await conn.execute(
            """UPDATE thread_submissions SET activation_id=NULL WHERE thread_id=$1
                 AND activation_id=$2 AND state='waiting'""",
            tid,
            activation,
        )
        for item in pending:
            if item["activation_id"] != activation or item["state"] == "waiting":
                continue
            if item["state"] == "held":
                await conn.execute(
                    """UPDATE thread_submissions SET state='waiting',ordinal=DEFAULT,
                          activation_id=NULL WHERE id=$1 AND state='held'""",
                    item["id"],
                )
            elif item["state"] in ("preparing", "dispatching"):
                await conn.execute(
                    """UPDATE thread_submissions SET state=CASE WHEN state='dispatching'
                          THEN 'uncertain' ELSE 'review' END WHERE id=$1""",
                    item["id"],
                )
        # Commit terminal classification separately from a later handoff.
        return True
    return False


async def reconcile_thread(deps: StatelessInputDependencies, tid: UUID):
    """Complete one transition under thread → lane → submission lock order."""
    ensure = False
    async with deps.store.acquire() as conn, conn.transaction():
        thread = await conn.fetchrow(_THREAD + " FOR UPDATE OF t SKIP LOCKED", tid)
        if not thread:
            return
        stateless = thread["execution_lane"] == "stateless"
        queue = (
            await conn.fetchrow(
                """SELECT state, input_seq, consumed_seq FROM run_queue
                WHERE unit_id=$1 AND unit_kind='session_turn' FOR UPDATE SKIP LOCKED""",
                tid,
            )
            if stateless
            else None
        )
        if stateless and not queue and thread["status"] not in ("ending", "ended"):
            return
        pending = await conn.fetch(
            """SELECT * FROM thread_submissions WHERE thread_id=$1
               AND state IN ('waiting','held','preparing','dispatching','starting')
               ORDER BY ordinal FOR UPDATE""",
            tid,
        )
        if not pending:
            return
        boundary = await _boundary(conn, thread)
        if await _settle_pending(conn, thread, boundary, queue, pending):
            return
        if (
            not thread["regular"]
            or thread["status"] not in _ACTIVE
            or thread["runtime_retirement_token"]
        ):
            return
        if boundary and boundary["kind"] == "turn.started":
            return
        if stateless and (
            not queue
            or queue["state"] != "done"
            or (queue["input_seq"] or 0) > (queue["consumed_seq"] or 0)
        ):
            return
        if not stateless and (
            not thread["agent_id"]
            or await conn.fetchval(
                """SELECT EXISTS(SELECT FROM thread_input_deliveries WHERE thread_id=$1
               AND state IN ('persisted','owned','queued','deferred'))""",
                tid,
            )
        ):
            return
        if await conn.fetchval(
            """SELECT EXISTS(SELECT FROM thread_submissions WHERE thread_id=$1
               AND state IN ('paused','uncertain'))""",
            tid,
        ):
            return
        item = pending[0]
        if item["state"] != "waiting" or item["activation_id"]:
            return
        if item["conversation_revision"] != thread["conversation_revision"]:
            await conn.execute(
                "UPDATE thread_submissions SET state='review' WHERE id=$1", item["id"]
            )
            return
        turn = int(thread["total_turns"] or 0) + 1
        if stateless:
            ensure = await admit_stateless_head(
                conn, dict(thread), item["id"], item["content"]
            )
            message_id = item["id"]
        else:
            delivery = await persist_input_delivery(
                conn,
                thread_id=tid,
                delivery_id=item["id"],
                role="human",
                content=item["content"],
                source="direct_human",
                turn_number=None,
                turn_number_hint=turn,
            )
            message_id = UUID(delivery["message_id"])
        await conn.execute(
            """UPDATE thread_submissions SET state='starting',turn_id=$2,message_id=$3
               WHERE id=$1""",
            item["id"],
            turn,
            message_id,
        )
    if ensure:
        deps.schedule_stateless_workspace_ensure(str(tid))


async def reconcile_submissions(
    deps: StatelessInputDependencies, shutdown: asyncio.Event
):
    """A committed waiting item is itself the wake obligation."""
    cursor = None
    while not shutdown.is_set():
        try:
            async with deps.store.acquire() as conn:
                ids = await conn.fetch(
                    """SELECT DISTINCT thread_id FROM thread_submissions
                       WHERE state IN ('waiting','held','preparing','dispatching','starting')
                         AND ($1::uuid IS NULL OR thread_id > $1)
                       ORDER BY thread_id LIMIT 64""",
                    cursor,
                )
            for record in ids:
                if shutdown.is_set():
                    return
                cursor = record["thread_id"]
                try:
                    await reconcile_thread(deps, cursor)
                except Exception:
                    logger.exception(
                        "Could not reconcile follow-ups on thread %s", cursor
                    )
            if len(ids) < 64:
                cursor = None
        except Exception:
            logger.exception("Could not scan session follow-ups")
        try:
            await asyncio.wait_for(
                shutdown.wait(), timeout=0.5 if cursor is None else 0.05
            )
        except TimeoutError:
            pass
