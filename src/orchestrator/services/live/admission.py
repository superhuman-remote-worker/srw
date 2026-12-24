"""Live-session admission; knowledge-base/knowledge/features/live_session_jobs.md §3, §4.2.

A live job starts inside a live session (a phone call): ``live_session: true``
plus ``execution.session {connector, id}`` naming one of the job's
connectors and the provider's session id. Admission refuses only the
contradictions (§2): a live job without a session, a session without
``live_session``, a session connector that is not among the job's
connectors or is no live connector, an expert with no live voice, and a
session another job already holds.

The stage runs after the job's connectors are resolved. It ensures the
session's row, puts the reserved ``context.live_session`` on the job and
binds the session to the job in the job's own INSERT transaction
(:meth:`LiveAdmission.on_created`). The voice is read there from the job's
frozen configuration, which that transaction has just written: the talk
speaks with what the job froze, a stored expert reached by reference
included (browser_live_talk.md §4.11 "One resolution instead of two"). After
creation :func:`hand_off` gives the session to the connector's pod, which
accepts it at the engine; a handoff that fails marks the session failed, and
the job, which starts tactical, sees it ended and handles it as a missed
call.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Awaitable, Callable, Mapping

from fastapi import HTTPException

from orchestrator.services.live.instructions import (
    NO_LIVE_VOICE,
    LiveVoice,
    LiveVoiceError,
    catalog_voice,
    find_live_entry,
    idle_instruction,
    live_voice_of,
    with_briefing,
    with_call_time,
    with_default_voice,
    with_engine_rules,
)
from orchestrator.services.live.pods import LivePodClient, LivePodError
from orchestrator.services.live.store import LiveSessionStore
from shared.connectors.builtin import spec_for_type
from shared.runtime.live.contract import SessionStatus

logger = logging.getLogger(__name__)

#: The reserved job context key the server writes (callers' copies are
#: stripped at ingress).
CONTEXT_KEY = "live_session"
#: SIP status the pod rejects a session SRW will not take with.
REJECT_STATUS = 480


@dataclass(frozen=True)
class LiveAdmissionDependencies:
    db: Any
    resolve_connector_refs: Callable[..., Awaitable[list[str]]]
    pods: LivePodClient
    #: Who names the session: ``api`` (a REST caller), ``manifest``, or
    #: ``webhook`` (SRW received it; the row exists already).
    session_origin: str = "api"
    #: What the page that starts the talk tells the voice; browser_live_talk.md
    #: §4.1. Empty for every other way in.
    briefing: str = ""


@dataclass
class LiveAdmission:
    session: dict[str, Any]
    connector: dict[str, Any]
    sessions: LiveSessionStore
    #: The voice the line's catalog row names, for an expert that names none.
    line_voice: str | None = None
    #: What the job froze; read when the job is created.
    voice: LiveVoice | None = None
    #: What the page that starts the talk tells the voice.
    briefing: str = ""

    @property
    def context_value(self) -> dict[str, Any]:
        return {
            "session_id": str(self.session["id"]),
            "connector_id": str(self.connector["id"]),
            "provider_session_id": self.session["provider_session_id"],
        }

    async def on_created(self, conn: Any, job_id: str) -> None:
        """In the job's INSERT transaction: reads the voice the job froze and
        binds the session (one session, one job). A job whose configuration
        cannot hold the talk is refused here and leaves no row."""
        from orchestrator.services.manifest_execution_snapshot import (
            read_execution,
            srw_snapshot_config,
        )

        snapshot = await read_execution(conn, "Job", job_id)
        blob, _policy = srw_snapshot_config(snapshot or {})
        try:
            voice = frozen_live_voice(blob["agent"], briefing=self.briefing)
        except LiveVoiceError as exc:
            raise HTTPException(422, str(exc)) from None
        self.voice = with_default_voice(voice, self.line_voice)
        if not await self.sessions.bind_job(conn, self.session["id"], job_id):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "live_session_bound",
                    "message": "This live session is already bound to a job",
                },
            )


def refuse_session_contradictions(command: Any) -> tuple[str, str] | None:
    """``(alias, provider session id)`` of a live job, ``None`` for any
    other job; 422 for a contradiction in the request itself."""
    execution = getattr(command, "execution", None)
    session = getattr(execution, "session", None) if execution else None
    live = bool(getattr(command, "live_session", False))
    if not live and session is None:
        return None
    if live and session is None:
        raise HTTPException(
            422,
            "A live-session job names its session: execution.session {connector, id}",
        )
    if not live:
        raise HTTPException(
            422, "execution.session names a live session: set live_session: true"
        )
    if session.connector not in execution.connectors:
        raise HTTPException(
            422,
            f"execution.session.connector {session.connector!r} is not a key of "
            "execution.connectors",
        )
    return session.connector, session.id


def frozen_live_voice(agent: Mapping[str, Any], *, briefing: str = "") -> LiveVoice:
    """The voice in a job's frozen ``agent`` configuration.

    Also refuses a configuration without phases: a live job has its own
    procedure and starts in a tactical phase, where ``job_complete`` is
    refused. Admission writes ``phases: true`` on every live-session job
    (``job_admission.stamp_job_phases``) and refuses an explicit ``false``
    (``job_admission.admit_job_phases``), so this is a backstop.
    """
    from shared.job_phases import plans_in_phases
    from shared.runtime.core.subagent_roster import ROSTER_WARNINGS_KEY

    if not plans_in_phases(agent):
        raise LiveVoiceError(
            "This job's configuration runs it without phases, which a "
            "live-session job cannot do: set phases to true for it."
        )
    if find_live_entry(agent) is None and agent.get(ROSTER_WARNINGS_KEY):
        # The voice may be one the resolver had to leave out (a reference to
        # an expert that is gone or private): say which.
        left_out = "; ".join(str(text) for text in agent[ROSTER_WARNINGS_KEY])
        raise LiveVoiceError(f"{NO_LIVE_VOICE}. While resolving it: {left_out}")
    return live_voice_of(agent, briefing=briefing)


async def line_default_voice(db: Any, connector: dict[str, Any]) -> str | None:
    """The voice the line's ``live_voice`` catalog row names, if any.

    Never fails admission: an unreadable row leaves the built-in default."""
    model = (connector.get("config") or {}).get("model")
    if not isinstance(model, str) or not model:
        return None
    try:
        row = await db.resolve_catalog_model(model, capability="live_voice")
    except Exception:
        logger.warning("Live admission: the catalog row of %s was not read", model)
        return None
    return catalog_voice(row)


async def prepare_live_session(
    *,
    command: Any,
    datasource_ids: list[str],
    effective_user_id: str | None,
    project_id: str | None,
    dependencies: LiveAdmissionDependencies,
) -> LiveAdmission | None:
    named = refuse_session_contradictions(command)
    if named is None:
        return None
    alias, provider_session_id = named
    from orchestrator.schemas.execution_selection import ExecutionSelection

    one = ExecutionSelection(connectors={alias: command.execution.connectors[alias]})
    ids = await dependencies.resolve_connector_refs(
        one,
        owner_id=str(effective_user_id) if effective_user_id else None,
        project_id=project_id,
    )
    connector_id = ids[0] if ids else None
    if connector_id is None or connector_id not in {str(i) for i in datasource_ids}:
        raise HTTPException(403, "One or more selected connectors are unavailable")
    return await admit_session(
        dependencies.db,
        connector_id=str(connector_id),
        alias=alias,
        provider_session_id=provider_session_id,
        origin=dependencies.session_origin,
        user_id=str(effective_user_id) if effective_user_id else None,
        project_id=str(project_id) if project_id else None,
        briefing=dependencies.briefing,
    )


async def admit_session(
    db: Any,
    *,
    connector_id: str,
    alias: str,
    provider_session_id: str,
    origin: str,
    user_id: str | None,
    project_id: str | None,
    briefing: str = "",
) -> LiveAdmission:
    """The session of a live job on one of its connectors, for a REST job and
    a Job manifest alike: the connector is a line whose model the job's user
    may use, and the session is free and still on."""
    connector = await db.get_datasource(connector_id)
    spec = spec_for_type((connector or {}).get("type"))
    if connector is None or spec is None or not spec.live:
        raise HTTPException(
            422,
            f"execution.session.connector {alias!r} is not a live connector "
            "(a phone line)",
        )
    # The line's live voice model must be one the live job's user may use in
    # its project (restricted models, decision 4): a line whose model was
    # restricted after it was set up refuses the call here.
    line_model = (connector.get("config") or {}).get("model")
    if isinstance(line_model, str) and line_model:
        from orchestrator.services.model_grants import resolve_model_grants
        from shared.runtime.core.model_access import model_allowed

        grants = await resolve_model_grants(
            db,
            user_id=user_id,
            project_ids=[project_id] if project_id else [],
        )
        if not model_allowed(line_model, grants):
            raise HTTPException(
                403,
                detail={
                    "code": "model.not_allowed",
                    "message": (
                        f"The phone line's live voice model {line_model!r} is "
                        "not available to this job's user"
                    ),
                },
            )
    line_voice = await line_default_voice(db, connector)
    sessions = LiveSessionStore(db)
    async with db.acquire() as conn:
        session = await sessions.ensure_session(
            conn,
            connector_id=connector_id,
            provider_session_id=provider_session_id,
            origin=origin,
        )
    if session.get("job_id") is not None:
        raise HTTPException(
            409,
            detail={
                "code": "live_session_bound",
                "message": "This live session is already bound to a job",
            },
        )
    if session["status"] not in (SessionStatus.RINGING, SessionStatus.ACTIVE):
        raise HTTPException(
            409,
            detail={
                "code": "live_session_over",
                "message": f"This live session is {session['status']}",
            },
        )
    return LiveAdmission(
        session=session,
        connector=connector,
        sessions=sessions,
        line_voice=line_voice,
        briefing=briefing,
    )


def handoff_body(
    admission: LiveAdmission, job_id: str, *, now: datetime | None = None
) -> dict[str, Any]:
    """What the line's pod accepts the session with; the instructions end
    with the engine's delegation rules, the page's briefing and the call's date
    and time (``now``, the handoff by default)."""
    config = admission.connector.get("config") or {}
    voice = admission.voice
    model = str(config.get("model") or "")
    return {
        "session_id": str(admission.session["id"]),
        "provider_session_id": admission.session["provider_session_id"],
        "job_id": str(job_id),
        "model": model,
        "accept": {
            "instructions": with_call_time(
                with_briefing(
                    with_engine_rules(voice.instructions, model), admission.briefing
                ),
                now,
            ),
            "voice": voice.voice,
        },
        "greeting_instruction": voice.greeting_instruction,
        "idle_instruction": idle_instruction(model),
        "texts": {"fallback": voice.fallback},
        "limits": {
            "max_duration_s": int(config.get("max_duration_s") or 900),
            "no_job_fallback_s": int(config.get("no_job_fallback_s") or 8),
        },
        "transfer_target": config.get("transfer_target"),
    }


async def hand_off(
    admission: LiveAdmission,
    job: dict[str, Any],
    pods: LivePodClient,
    *,
    automation_id: str | None = None,
) -> dict[str, Any]:
    """Give the admitted session to the connector's pod. Never raises: a
    failure marks the session failed (the job sees it ended)."""
    sessions = admission.sessions
    session_id = str(admission.session["id"])
    body = handoff_body(admission, str(job["id"]))
    if automation_id is None:
        context = job.get("context")
        if isinstance(context, str):
            # A row read back with get_job: its jsonb context is text. (The
            # row create_job returns has no context at all; the inbound
            # path notes its automation itself.)
            try:
                context = json.loads(context)
            except ValueError:
                context = None
        context = context if isinstance(context, dict) else {}
        automation_id = context.get("automation_id")
    await sessions.note_admission(
        session_id,
        automation_id=automation_id,
        project_id=job.get("project_id"),
        model=body["model"] or None,
        handoff=body,
    )
    try:
        await pods.handoff(str(admission.connector["id"]), body)
    except LivePodError as exc:
        logger.warning(
            "Live session %s not handed to its pod: %s (HTTP %s)",
            session_id,
            exc,
            exc.status,
        )
        _, row = await sessions.transition(
            session_id, SessionStatus.FAILED, error=f"handoff failed: {exc}"
        )
        return row or admission.session
    except Exception as exc:
        # Never raises: the job is created and bound by now, so any other
        # failure to reach the pod also ends the session (its job sees it).
        logger.exception("Live session %s not handed to its pod", session_id)
        _, row = await sessions.transition(
            session_id,
            SessionStatus.FAILED,
            error=f"handoff failed: {type(exc).__name__}",
        )
        return row or admission.session
    _, row = await sessions.transition(session_id, SessionStatus.ACTIVE)
    return row or admission.session
