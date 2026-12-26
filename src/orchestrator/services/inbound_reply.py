"""Inbound replies: the one funnel every human answer to a worker passes.

Extracted verbatim from ``orchestrator.main`` (R1.B07 lane M, census group
``J_messaging``). Three callers share :func:`route_inbound_reply` — the cockpit
reply route, the IMAP poller and the officer reply lane — which is why the
resolver identity (``resolver_kind`` / ``resolver_id``) is a parameter rather
than three copies of the decision.

Ordering and fail-closed properties preserved literally:

* **The completion-control guard runs before anything is read or written**, and
  again before a conflict is reported, so a reply can never race a finalizing
  completion into a context mutation.
* **"Delivered" is recorded only after the selected context/resume mutation won
  its command-aware CAS.** A losing control stays a clean 409.
* **A blocking resume CAS carries the route generation** (OC-04), so a delayed
  actor for an OLD route cannot resume a job that has since refrozen on a new
  one. ``None`` (an unrouted freeze) keeps the status-only CAS.
* **Urgent is not resume** (P1-A): a live run gets the message as next-turn
  guidance through :func:`queue_supervisor_guidance`; only a job with no live
  run is resumed to deliver it.
* **A question is settled only after the write won**: its feed rows (D6: no
  deferred "nobody answered" mail after an answer) and an open route. A refused
  answer leaves both open, so the person can still find and answer it.

Collaborators arrive on :class:`InboundReplyDependencies` per invocation.
``guard_completion_control``, ``completion_dispatch_guard_kwargs`` (B08) and
``internal_resume_job`` (B09) are other batches' authorities, consumed and
never re-implemented here; ``store``, ``notifier`` and
``kick_officer_event_drain`` are names suites rebind on ``orchestrator.main``.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable
from uuid import UUID, NAMESPACE_URL, uuid4, uuid5

from fastapi import HTTPException

from shared.operator_pause_hold import operator_pause_hold_present

logger = logging.getLogger(__name__)


@dataclass
class InboundReplyDependencies:
    """Collaborators for one inbound-reply delivery, resolved per invocation."""

    store: Any
    notifier: Any
    guard_completion_control: Callable[..., Awaitable[None]]
    completion_dispatch_guard_kwargs: Callable[[], dict[str, Any]]
    internal_resume_job: Callable[..., Awaitable[bool]]
    kick_officer_event_drain: Callable[[Any], None]


URGENT_RESUME_REASON = (
    "An urgent operator message arrived while this job was not running; "
    "the job was resumed to deliver it."
)


async def queue_supervisor_guidance(
    job: dict[str, Any],
    thread_id: str,
    message: str,
    *,
    dependencies: InboundReplyDependencies,
) -> str | None:
    """Non-destructive urgent steer (P1-A): append to ``context.pending_guidance``.

    The entry rides the agent-heartbeat response into the worker's next LLM
    turn as a transient [SUPERVISOR GUIDANCE] block — no pause, no pod
    replacement, no context compaction, no forced re-plan (the old urgent arm
    was a hidden resume-with-feedback that destroyed the worker's in-flight
    tactical context). Worst-case delivery: one heartbeat interval (currently
    60s) + the time to the worker's next LLM turn. The agent acks via
    ``POST /api/jobs/{id}/guidance/ack``, which moves the entry to
    ``context.consumed_replies`` — senders confirm delivery there.

    Returns:
        The delivery strategy, or None when there is no live run to deliver
        into (job not ``processing``, or the row vanished) — callers fall
        back to the resume path.
    """
    if job.get("status") != "processing":
        return None
    entry = {
        "id": str(uuid4()),
        "text": message,
        "source": thread_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }
    if not await dependencies.store.append_pending_guidance(
        str(job["id"]), entry, **dependencies.completion_dispatch_guard_kwargs()
    ):
        return None
    logger.info(
        "Queued supervisor guidance %s for job %s (thread %s)",
        entry["id"][:8],
        str(job["id"])[:8],
        thread_id,
    )
    return "guidance_next_turn"


async def find_thread_route(
    job_id: str, thread_id: str, *, dependencies: InboundReplyDependencies
) -> dict[str, Any] | None:
    """Best-effort newest route row for a (job, thread). Never raises."""
    try:
        async with dependencies.store.transaction_scope():
            return await dependencies.store.find_message_route_for_thread(
                job_id, thread_id
            )
    except Exception:
        logger.debug(
            "route lookup failed for job %s thread %s",
            job_id[:8],
            thread_id,
            exc_info=True,
        )
        return None


async def record_route_reply_resolution(
    job_id: str,
    thread_id: str,
    *,
    actor_kind: str,
    actor_id: str | None = None,
    note: str | None = None,
    dependencies: InboundReplyDependencies,
) -> None:
    """Best-effort CAS of the thread's open route to its resolved state.

    The job-status CAS is what unblocks exactly once; this records WHO
    answered on the route ledger. A lost CAS (reconciler deadline or the
    other audience won) is a silent no-op by design.
    """
    try:
        from orchestrator.services import message_routing as routing_svc

        await routing_svc.record_reply_resolution(
            dependencies.store,
            job_id,
            thread_id,
            actor_kind=actor_kind,
            actor_id=actor_id,
            note=note,
        )
    except Exception:
        logger.debug(
            "route resolution recording failed for job %s thread %s",
            job_id[:8],
            thread_id,
            exc_info=True,
        )


async def _delivery_preferences(
    user_id: Any, *, dependencies: InboundReplyDependencies
) -> dict[str, Any]:
    """How the person wants replies delivered. Non-critical: {} on failure."""
    if not user_id:
        return {}
    try:
        async with dependencies.store.transaction_scope():
            settings = await dependencies.store.get_user_settings(str(user_id))
        return (settings or {}).get("communication", {}).get("delivery", {})
    except Exception:
        return {}


async def _triage_decision(
    job: dict[str, Any], message: str, *, dependencies: InboundReplyDependencies
) -> dict[str, Any]:
    """Ask the auxiliary model: tell the running job now, or queue."""
    from orchestrator.services.message_triage import triage_message

    try:
        return await triage_message(
            message=message,
            job_status=job.get("status", ""),
            job_description=job.get("description", ""),
            phase_number=job.get("phase_number"),
            db=dependencies.store,
        )
    except Exception as e:
        logger.warning("LLM triage failed, falling through to queue: %s", e)
        return {}


REPLY_DELIVERY_TEXT = {
    "starts_officer_run": "Your answer is saved. The officer will start a job when it is free and within its daily limit.",
    "officer_on_hold": "Your answer is saved. The officer is on hold and will read it after release.",
    "reply_already_recorded": "This answer was already saved.",
    "recorded_unverified_sender": "The reply was saved. Its sender does not match the officer's owner, so no job will start.",
}


def reply_delivery_text(strategy: str) -> str | None:
    """Plain status text shared by the inbox, reply API and email log."""
    return REPLY_DELIVERY_TEXT.get(strategy)


async def route_inbound_reply(
    job_id: str,
    thread_id: str,
    message: str,
    sender_email: str | None = None,
    email_message_id: str | None = None,
    urgent: bool = False,
    resolver_kind: str = "user",
    resolver_id: str | None = None,
    *,
    dependencies: InboundReplyDependencies,
) -> tuple[str, int]:
    """Deliver a reply, keeping an officer's unread answers across runs."""
    from hashlib import sha256

    from orchestrator.database.repositories import officers
    from orchestrator.services.manifest_execution_retirement import (
        lock_manifest_execution_catalog,
    )

    db = dependencies.store
    args = (
        job_id,
        thread_id,
        message,
        sender_email,
        email_message_id,
        urgent,
        resolver_kind,
        resolver_id,
    )
    job = await db.get_job(job_id)
    if (
        resolver_kind != "user"
        or not job
        or job.get("officer_role") != "worker"
        or not job.get("automation_id")
    ):
        return await _route_inbound_reply(*args, dependencies=dependencies)

    # Asked before any lock is taken: the model may need several seconds.
    triage_decision: dict[str, Any] = {}
    if job.get("status") == "processing":
        prefs = await _delivery_preferences(
            job.get("user_id"), dependencies=dependencies
        )
        if prefs.get("async_reply") == "llm_triage":
            triage_decision = await _triage_decision(
                job, message, dependencies=dependencies
            )

    # The worker row serializes the pass, other replies and manual starts.
    # Bind ordinary store helpers to this transaction, including email dedup.
    async with db.transaction_scope() as conn:
        # Lock order everywhere: catalog, automations, run queue, job. Deleting
        # a project takes the catalog first, then its jobs and automations.
        await lock_manifest_execution_catalog(conn)
        worker = await officers.lock_automation(conn, job["automation_id"])
        paired = (
            worker
            and worker.get("officer_role") == "worker"
            and await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM automations WHERE project_id = $1 "
                "AND officer = $2 AND officer_role = 'wake')",
                worker["project_id"],
                worker["officer"],
            )
        )
        locked = await officers.lock_reply_job(conn, job_id)
        if not locked:
            raise ValueError(f"Job '{job_id}' not found")
        if not paired:
            await dependencies.guard_completion_control(job_id, source="inbound_reply")
            if email_message_id and not await db.claim_inbound_email(email_message_id):
                return "reply_already_recorded", await db.get_message_sequence(
                    job_id, thread_id
                ) - 1
            return await _route_inbound_reply(
                *args, dependencies=dependencies, triage_decision=triage_decision
            )
        job = await db.get_job(job_id)
        await dependencies.guard_completion_control(job_id, source="inbound_reply")
        original = await conn.fetchrow(
            "SELECT id FROM message_log WHERE job_id = $1 AND thread_id = $2 "
            "AND direction = 'outbound' ORDER BY created_at DESC, id DESC LIMIT 1",
            UUID(job_id),
            thread_id,
        )
        if original is None:
            raise ValueError("The officer's original message was not found")
        # Equal submissions answer the same outbound message once. A new
        # outbound message, or another email, permits the same answer again.
        digest = sha256(message.encode()).hexdigest()
        generation = str(
            uuid5(
                NAMESPACE_URL,
                f"officer-reply:{job_id}:{original['id']}:{resolver_id or sender_email or job.get('user_id')}:{email_message_id or ''}:{digest}",
            )
        )
        duplicate_sequence = await conn.fetchval(
            "SELECT (SELECT count(*) FROM message_log history "
            "WHERE history.job_id = reply.job_id AND history.thread_id = reply.thread_id "
            "AND (history.created_at, history.id) <= (reply.created_at, reply.id)) "
            "FROM message_log reply WHERE reply.job_id = $1 "
            "AND reply.direction = 'inbound' AND (reply.routing_generation = $2 "
            "OR ($3::text IS NOT NULL AND reply.email_message_id = $3)) LIMIT 1",
            UUID(job_id),
            UUID(generation),
            email_message_id,
        )
        sequence = await db.get_message_sequence(job_id, thread_id)
        if duplicate_sequence is not None:
            return "reply_already_recorded", int(duplicate_sequence)
        if email_message_id and not await db.claim_inbound_email(email_message_id):
            return "reply_already_recorded", sequence - 1
        source = "session"
        # An email always names a sender here, "" when it had none.
        if sender_email is not None:
            owner = await db.get_user(str(job["user_id"]))
            if (
                not owner
                or not sender_email.strip()
                or (owner.get("email") or "").casefold()
                != sender_email.strip().casefold()
            ):
                await db.log_message(
                    job_id,
                    thread_id,
                    "inbound",
                    "(reply)",
                    message,
                    "delivered",
                    email_message_id=email_message_id,
                    routing_generation=generation,
                )
                return "recorded_unverified_sender", sequence
            # The private reply address and the owner's address make it the
            # owner's answer. Neither proves the sender, so the worker is told
            # that it came by email.
            source = "email"
        before = job.get("context") or {}
        if isinstance(before, str):
            before = json.loads(before)
        earlier_ids = {
            e.get("id")
            for key in ("queued_replies", "pending_guidance")
            for e in before.get(key, [])
            if isinstance(e, dict)
        }
        strategy, sequence = await _route_inbound_reply(
            *args,
            dependencies=dependencies,
            officer_worker=worker,
            reply_generation=generation,
            triage_decision=triage_decision,
        )
        context = (await db.get_job(job_id)).get("context") or {}
        if isinstance(context, str):
            context = json.loads(context)
        delivery_id = next(
            (
                e["id"]
                for key in ("queued_replies", "pending_guidance")
                for e in context.get(key, [])
                if isinstance(e, dict) and e.get("id") and e["id"] not in earlier_ids
            ),
            None,
        )
        resume_feedback = (
            strategy
            in ("immediate_resume", "immediate_interrupt", "queued_until_resume")
            and delivery_id is None
        )
        if resume_feedback:
            delivery_id = context.get("queued_feedback_delivery_id")
        if (
            delivery_id
            or resume_feedback
            or strategy in ("starts_officer_run", "officer_on_hold")
        ):
            logged = await conn.fetchrow(
                "SELECT id, created_at, clock_timestamp() AS recorded_at "
                "FROM message_log WHERE job_id = $1 "
                "AND direction = 'inbound' AND routing_generation = $2",
                UUID(job_id),
                UUID(generation),
            )
            pending = list(
                officers.officer_state(worker).get(officers.STATE_PENDING_REPLIES) or []
            )
            if resume_feedback:
                pending = await officers.settle_earlier_feedback(
                    conn, pending, job_id, context.get("queued_feedback") or ""
                )
            pending.append(
                {
                    "job_id": job_id,
                    "thread_id": thread_id,
                    "sequence": sequence,
                    "at": logged["created_at"].isoformat(),
                    "message_id": str(logged["id"]),
                    "outbound_id": str(original["id"]),
                    "delivery_id": delivery_id,
                    **(
                        {
                            "resume_feedback": True,
                            "resume_after": logged["recorded_at"].isoformat(),
                        }
                        if resume_feedback
                        else {}
                    ),
                    "source": source,
                }
            )
            await officers.set_pending_replies(conn, worker["id"], pending)
        return strategy, sequence


async def _route_inbound_reply(
    job_id: str,
    thread_id: str,
    message: str,
    sender_email: str | None = None,
    email_message_id: str | None = None,
    urgent: bool = False,
    resolver_kind: str = "user",
    resolver_id: str | None = None,
    *,
    dependencies: InboundReplyDependencies,
    officer_worker: dict | None = None,
    reply_generation: str | None = None,
    triage_decision: dict[str, Any] | None = None,
) -> tuple[str, int]:
    """Route an inbound reply to the correct job/thread.

    Shared by the cockpit reply endpoint, the IMAP poller, and the officer
    reply lane (M3 — which passes ``resolver_kind='officer'`` so the route
    ledger records the right actor).

    Args:
        job_id: Target job UUID
        thread_id: Target thread ID
        message: Reply body
        sender_email: Sender's email (for user resolution, IMAP only)
        email_message_id: RFC822 Message-ID for dedup (IMAP only)
        urgent: Deliver into the worker's next LLM turn via the guidance
            lane (non-destructive). Only when the job has no live run does
            urgent fall back to a resume-with-feedback.
        resolver_kind: 'user' (default) or 'officer' — recorded on a
            matching route's resolution transition.
        resolver_id: Actor id for the route audit (user id / officer thread).

    Returns:
        Tuple of (delivery_strategy, sequence_number).

    Raises:
        ValueError: If the job is not found.
    """
    job = await dependencies.store.get_job(job_id)
    if not job:
        raise ValueError(f"Job '{job_id}' not found")
    await dependencies.guard_completion_control(job_id, source="inbound_reply")

    async def _resume_reply_or_conflict(
        *, reason: str, route_id: str | None = None
    ) -> None:
        resumed = await dependencies.internal_resume_job(
            job_id,
            feedback=message,
            reason=reason,
            expected_status=str(job.get("status") or ""),
            # OC-04: reply and timeout race for the same freeze. Both now CAS
            # on the route generation, so exactly one wins and a delayed actor
            # for an OLD route cannot resume a job that has since refrozen on
            # a new one. None (an unrouted freeze) keeps the status-only CAS.
            expected_route_id=route_id,
        )
        if resumed:
            return
        # Distinguish a command winner when possible, but never report an
        # immediate delivery that did not win its status/queue mutation.
        await dependencies.guard_completion_control(job_id, source="inbound_reply")
        refreshed = await dependencies.store.get_job(job_id)
        raise HTTPException(
            status_code=409,
            detail=(
                "Job changed while the inbound reply was being delivered"
                + (f" (status: {refreshed.get('status')})" if refreshed else "")
            ),
        )

    async def _resumed_strategy(strategy: str) -> str:
        # An operator pause hold survives the internal resume: the message is
        # queued behind it and reaches the worker only after an explicit
        # resume, so report that instead of an immediate delivery.
        try:
            resumed = await dependencies.store.get_job(job_id)
        except Exception:
            logger.exception(
                "reply delivered, but job %s could not be read again", job_id[:8]
            )
            return strategy
        if resumed and operator_pause_hold_present(resumed.get("context")):
            return "queued_until_resume"
        return strategy

    # Resolve user_id from sender email or job owner
    user_id = None
    if sender_email:
        async with dependencies.store.acquire() as conn:
            user_row = await conn.fetchrow(
                "SELECT id FROM users WHERE email = $1",
                sender_email,
            )
        if user_row:
            user_id = str(user_row["id"])
    if not user_id:
        user_id = str(job.get("user_id", "")) if job.get("user_id") else None

    # Get sequence number
    sequence = await dependencies.store.get_message_sequence(job_id, thread_id)

    answers_open_route = False

    async def _settle_question() -> None:
        # Any answer — cockpit, mail, officer — settles the thread's feed rows
        # (D6): the deferred "nobody answered" mail must not go out after this.
        await dependencies.notifier.resolve_source(
            "message_thread",
            thread_id,
            resolved_by=(
                f"{resolver_kind}:{resolver_id}"
                if resolver_id
                else f"{resolver_kind}:reply"
            ),
        )
        if answers_open_route:
            await record_route_reply_resolution(
                job_id,
                thread_id,
                actor_kind="user",
                actor_id=resolver_id or user_id,
                note="user replied on open route",
                dependencies=dependencies,
            )

    async def _record() -> None:
        await dependencies.store.log_message(
            job_id=job_id,
            user_id=user_id,
            thread_id=thread_id,
            direction="inbound",
            subject="(reply)",
            message=message,
            status="delivered",
            email_message_id=email_message_id,
            **({"routing_generation": reply_generation} if reply_generation else {}),
        )

    async def _delivered(strategy: str) -> tuple[str, int]:
        # Record "delivered" only after the selected context/resume mutation
        # won its command-aware CAS. A losing control remains a clean 409. The
        # worker has the text from here on: an error now must not look like a
        # refusal, or the person sends it a second time.
        await _settle_question()
        try:
            await _record()
        except Exception:
            logger.exception(
                "reply delivered, but not recorded for job %s thread %s",
                job_id[:8],
                thread_id,
            )
        return strategy, sequence

    # Check if job is waiting for a reply on this thread
    job_status = job.get("status", "")
    freeze_data = job.get("freeze_data")
    if isinstance(freeze_data, str):
        try:
            freeze_data = json.loads(freeze_data)
        except json.JSONDecodeError:
            freeze_data = None

    is_blocking_reply = (
        job_status == "waiting_for_reply"
        and freeze_data
        and freeze_data.get("thread_id") == thread_id
    )

    if officer_worker is not None:
        from orchestrator.database.repositories.officers import UNFINISHED_STATUSES

        if job_status not in UNFINISHED_STATUSES:
            strategy = (
                "officer_on_hold"
                if not officer_worker.get("enabled")
                else "starts_officer_run"
            )
            return await _delivered(strategy)

    if is_blocking_reply:
        await _resume_reply_or_conflict(
            reason=(
                "This job froze waiting for a reply to its outbound message; "
                "the reply below answers it."
            ),
            route_id=(freeze_data or {}).get("route_id"),
        )
        # The resume CAS won — record who answered on the route ledger
        # (officer_message_routing.md §3). Best-effort: the worker is
        # already unblocked either way.
        await record_route_reply_resolution(
            job_id,
            thread_id,
            actor_kind=resolver_kind,
            actor_id=resolver_id or user_id,
            dependencies=dependencies,
        )
        return await _delivered(await _resumed_strategy("immediate_resume"))

    # Officer-aware follow-ups (officer_message_routing.md §5.3): consult the
    # thread's route ONCE. Threads without a route (all pre-officer traffic)
    # skip this entirely — behavior below stays byte-compatible for them.
    thread_route = await find_thread_route(job_id, thread_id, dependencies=dependencies)
    if thread_route is not None:
        route_state = str(thread_route.get("state") or "")
        if job_status in ("completed", "failed", "cancelled"):
            # After disposition: the reply is recorded and wakes the officer
            # rather than pretending a finished job can resume.
            if (
                resolver_kind == "user"
                and thread_route.get("project_id")
                and job.get("officer_role") != "worker"
            ):
                try:
                    from orchestrator.services.session_wake import notify_officer

                    await notify_officer(
                        dependencies.store,
                        str(thread_route["project_id"]),
                        source="worker_message",
                        dedup_key=(
                            f"late-reply:{thread_route.get('route_id')}:{sequence}"
                        ),
                        payload={
                            "summary": (
                                f"The user replied on thread {thread_id} of job "
                                f"{job_id[:8]} after it reached {job_status}: "
                                f"{message[:200]}"
                            ),
                            "job_id": job_id,
                            "thread_id": thread_id,
                        },
                    )
                    dependencies.kick_officer_event_drain(dependencies.store)
                except Exception:
                    logger.warning(
                        "late-reply officer wake failed for job %s",
                        job_id[:8],
                        exc_info=True,
                    )
            # No worker gets this text: the record is its delivery.
            await _record()
            await _settle_question()
            return "recorded_after_disposition", sequence
        if (
            resolver_kind == "user"
            and route_state == "resolved_by_officer"
            and job_status == "processing"
        ):
            # §5.3: the officer answered first; the later user reply is
            # higher authority — deliver it as a sourced steer through the
            # P1-A guidance lane instead of parking it for a phase boundary.
            strategy = await queue_supervisor_guidance(
                job,
                thread_id,
                (
                    f"[Reply from the job owner on thread {thread_id} — it "
                    "supersedes the project officer's earlier answer on this "
                    f"thread]\n{message}"
                ),
                dependencies=dependencies,
            )
            if strategy:
                return await _delivered(strategy)
        elif resolver_kind == "user" and route_state in (
            "pending_officer",
            "pending_both",
            "escalated_to_user",
            "delivery_failed",
        ):
            # A user answer on a still-open (async) route closes it.
            answers_open_route = True

    user_prefs = await _delivery_preferences(user_id, dependencies=dependencies)

    # Check urgent flag (explicit from cockpit, or user preference).
    # Urgent ≠ resume anymore (P1-A): a live run gets the message as
    # next-turn guidance; only a job with no live run is resumed to
    # deliver it.
    urgent_override = user_prefs.get("urgent_override", True)
    if urgent and urgent_override:
        strategy = await queue_supervisor_guidance(
            job, thread_id, message, dependencies=dependencies
        )
        if strategy:
            return await _delivered(strategy)
        await _resume_reply_or_conflict(reason=URGENT_RESUME_REASON)
        return await _delivered(await _resumed_strategy("immediate_interrupt"))

    # Check user's async reply preference (same semantics as urgent above).
    # ``next_strategic_phase`` is the stored name of the queued default; the
    # agent reads queued replies at its next break, not at a phase.
    async_pref = user_prefs.get("async_reply", "next_strategic_phase")
    if async_pref == "immediate_interrupt":
        strategy = await queue_supervisor_guidance(
            job, thread_id, message, dependencies=dependencies
        )
        if strategy:
            return await _delivered(strategy)
        await _resume_reply_or_conflict(reason=URGENT_RESUME_REASON)
        return await _delivered(await _resumed_strategy("immediate_interrupt"))

    # LLM triage: let auxiliary model decide guidance-now vs queue
    if async_pref == "llm_triage" and job.get("status") == "processing":
        decision = triage_decision
        if decision is None:
            decision = await _triage_decision(job, message, dependencies=dependencies)
        if decision.get("action") == "interrupt":
            strategy = await queue_supervisor_guidance(
                job, thread_id, message, dependencies=dependencies
            )
            if strategy:
                logger.info(
                    "LLM triage: next-turn guidance for job %s — %s",
                    job_id[:8],
                    decision.get("reason", ""),
                )
                return await _delivered("llm_triage_guidance")
            # No live run after all — fall through to the queued lane.

    if job_status == "completed":
        # A completed job never runs again, so nothing would read the queue:
        # the record is its delivery.
        await _record()
        await _settle_question()
        return "recorded_after_disposition", sequence

    # Default: queue for the agent's next break. Atomic array append so two
    # concurrent inbound replies both land — the old read-modify-write full-dict
    # rewrite lost one of a racing pair (its RMW window spans the LLM triage
    # call above).
    queued_reply = await dependencies.store.append_queued_reply(
        job_id,
        {
            "id": str(uuid4()),
            "thread_id": thread_id,
            "message": message,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        },
        **dependencies.completion_dispatch_guard_kwargs(),
    )
    if not queued_reply:
        await dependencies.guard_completion_control(job_id, source="inbound_reply")
        raise HTTPException(
            status_code=409,
            detail="Job changed while the inbound reply was being queued",
        )

    # Broadcast reply_delivered to cockpit SSE
    try:
        from orchestrator.services.notification_feed import notification_feed

        job_owner_id = str(job.get("user_id", "")) if job.get("user_id") else None
        if job_owner_id:
            notification_feed.broadcast(
                user_id=job_owner_id,
                event_type="reply_delivered",
                data={"job_id": job_id, "thread_id": thread_id},
            )
    except Exception:
        pass  # Non-critical

    if job_status in ("failed", "cancelled"):
        return await _delivered("queued_until_resume")
    return await _delivered("queued_until_next_break")


__all__ = [
    "URGENT_RESUME_REASON",
    "InboundReplyDependencies",
    "find_thread_route",
    "queue_supervisor_guidance",
    "record_route_reply_resolution",
    "route_inbound_reply",
]
