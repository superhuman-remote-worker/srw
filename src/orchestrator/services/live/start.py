"""A page starts a live talk; knowledge-base/knowledge/features/browser_live_talk.md §4.1.

``POST /api/automations/{id}/live-sessions`` starts the talk a phone call starts
by ringing: the same automation, the same job, admitted as the same owner. What
differs is who rings. The page asks SRW, SRW asks the line's voice gateway for a
session that rings, records it and admits the automation's job
(:func:`~orchestrator.services.live.inbound.admit_session`, shared with the
webhook). The page gets the address and the ticket it connects its sound with.

Everything that can be known before a job exists is refused before one exists,
the voice the job would speak with included: somebody is there to read it. A
phone that rings gets a failed job instead (``admission.py``).
From the gateway's session to the handoff the work is a task of its own: a
request that is dropped does not stop it between the job and the handoff.

A line whose model is GPT-Live has no gateway: its page talks to OpenAI directly
and must send its connection's ``offer`` (§4.15). Nothing rings then. The talk is
recorded under an id of SRW's own, and the job's handoff asks the engine for it
(``services/live/direct.py``).
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from dataclasses import dataclass, field, replace
from functools import partial
from typing import Any, Mapping
from uuid import uuid4

from fastapi import HTTPException

from orchestrator.services.live import direct
from orchestrator.services.live.exchange import line_engine
from orchestrator.services.live.gateway import (
    BUSY_MESSAGE,
    VOICE_REASONS,
    TRANSPORT,
    GatewayRefused,
    OpenedSession,
    VoiceGatewayClient,
)
from orchestrator.services.live.inbound import (
    LiveInboundDependencies,
    admit_session,
    live_connector,
)
from orchestrator.services.live.admission import line_model_of
from orchestrator.services.live.instructions import is_gpt_live, talk_model
from orchestrator.services.live.pods import LivePodError, pod_endpoint
from orchestrator.services.live.saved_voice import (
    EXPERT_UNAVAILABLE,
    backup_of,
    voice_of,
)
from orchestrator.services.live.voices import VoiceRefused
from shared.runtime.live.contract import (
    SessionStatus,
    refused_as_busy,
    split_refusal,
)

logger = logging.getLogger(__name__)

MAX_PLACE_CHARS = 80
#: How long a repeated request waits for the first one with its key to be
#: decided: at the longest the provider's 10 s for a page's own talk, the pod's 14
#: for its handoff and 5 to end a talk no pod took.
REPEAT_WAIT_SECONDS = 30.0
REPEAT_POLL_SECONDS = 0.25

#: Why a gateway gives the voice of a talk no place, where another voice may have
#: one: its servers are full, or its configuration does not name it.
_ANOTHER_MAY = ("busy", "no_live_voice_model")

_NOT_READY = "The line's connector pod is not ready. Try again soon."


@dataclass(frozen=True)
class LiveStartDependencies:
    #: What the webhook admits a job with: the store, the pods, the tasks and
    #: ``admit_as_owner``, which here also takes ``briefing`` and ``attended``.
    inbound: LiveInboundDependencies
    gateway: VoiceGatewayClient
    #: The installation's voice gateway takes pages (``LIVE_AUDIO_SOCKET_ENABLED``,
    #: chart ``voiceGateway.audioSocket.enabled``).
    audio_socket_enabled: bool = False


@dataclass(frozen=True)
class PageStart:
    """What the page sends along; every part is optional."""

    place: str | None = None
    briefing: str = ""
    #: The page's WebRTC offer, for a line whose voice is GPT-Live. It holds the
    #: visitor's network addresses: it goes into no row, no log and no job.
    offer: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class _Line:
    connector: dict[str, Any]
    #: The gateway's address and key, which belong to the line's own model. A
    #: job's voice stands at the same gateway (``voices.check_engine``).
    engine: dict[str, Any] = field(repr=False)
    #: The voices whose place the gateway keeps while it rings, the first that
    #: has one: the job's own (what the pod's accept will name) and not the
    #: line's, then the backup. ``None`` for a voice of three own models, which
    #: is no installed one (``own_voices.py``).
    rings_for: tuple[str | None, ...] = ()
    #: The page talks to the engine itself; there is no gateway.
    direct: bool = False


def _refusal(status: int, code: str, message: str, **details: Any) -> HTTPException:
    return HTTPException(status, detail={"code": code, "message": message, **details})


async def live_start_view(
    automation: Mapping[str, Any], db: Any, *, audio_socket_enabled: bool
) -> dict[str, bool]:
    """What a page must know before it starts a talk on this live automation:
    whether its line takes pages at all, and whether the start needs an
    ``offer``. The line's own model answers both: whatever voice the job has, a
    talk on a GPT-Live line is GPT-Live and on a gateway's line it is not
    (``instructions.talk_model``, ``voices.check_engine``)."""
    model = line_model_of(
        await live_connector(db, automation.get("trigger_connector_id")) or {}
    )
    offer_required = is_gpt_live(model)
    if offer_required:
        engine, _problem = await line_engine(db, model)
        # Without a usable model the start says what is wrong with it.
        available = engine is None or direct.locks_pages_out(engine)
    else:
        available = bool(model) and audio_socket_enabled
    return {"available": available, "offer_required": offer_required}


async def _ready_line(
    automation: Mapping[str, Any], start: PageStart, dependencies: LiveStartDependencies
) -> _Line:
    """The line the talk runs on, or why it cannot start. Nothing is made."""
    if automation.get("trigger_type") != "live":
        raise _refusal(
            409,
            "not_live",
            "Only a live automation takes a talk; this one is started"
            " with Run now or by its schedule.",
        )
    if not automation.get("enabled"):
        raise _refusal(
            409,
            "automation_paused",
            "The automation is paused. Resume it to talk to it.",
        )
    db = dependencies.inbound.db
    connector = await live_connector(db, automation.get("trigger_connector_id"))
    if connector is None:
        raise _refusal(409, "no_line", "The automation's line does not exist any more")
    line_model = line_model_of(connector)
    broken: VoiceRefused | None = None
    voice = None
    asked = {"gateway": dependencies.gateway, "from_page": True}
    try:
        voice = await voice_of(db, automation, connector, **asked)
    except VoiceRefused as refusal:
        broken = refusal
    except EXPERT_UNAVAILABLE as reason:
        raise _refusal(409, "expert_unavailable", str(reason)) from None
    backup = await backup_of(db, automation, connector, **asked)
    if broken is not None and backup is None:
        raise broken.answer(409)
    # A GPT-Live line has no other voices.
    to_the_engine = is_gpt_live(line_model)
    if to_the_engine and not direct.is_offer(start.offer):
        raise _refusal(
            409,
            "offer_required",
            "This line's voice is GPT-Live: a page talks to it directly and "
            "sends its WebRTC offer, with sound in it, with the start (field offer).",
        )
    if not to_the_engine and not dependencies.audio_socket_enabled:
        raise _refusal(
            409,
            "audio_socket_off",
            "Talks from a page are off in this installation "
            "(voiceGateway.audioSocket.enabled).",
        )
    if await pod_endpoint(db, str(connector["id"])) is None:
        raise _refusal(503, "line_not_ready", _NOT_READY)
    engine, problem = await line_engine(db, line_model)
    if engine is None:
        raise _refusal(409, "no_live_voice_model", str(problem))
    if to_the_engine:
        await _refuse_without_webrtc(connector, engine, dependencies)
    rings_for: list[str | None] = []
    if broken is None:
        if voice is None:
            # The job's own admission says what is wrong with it.
            rings_for.append(line_model)
        else:
            rings_for.append(None if voice.own else talk_model(line_model, voice))
    if backup is not None:
        rings_for.append(backup.voice.engine.get("model"))
    return _Line(
        connector=connector,
        engine=engine,
        rings_for=tuple(rings_for),
        direct=to_the_engine,
    )


async def _refuse_without_webrtc(
    connector: Mapping[str, Any],
    engine: Mapping[str, Any],
    dependencies: LiveStartDependencies,
) -> None:
    """A page's own connection needs an engine that keeps the page out of the
    talk's settings, and a driver that joins a talk it did not accept."""
    if not direct.locks_pages_out(engine):
        raise _refusal(
            501,
            "webrtc_unavailable",
            "This line's voice cannot be talked to from a page: its provider would "
            "let the page read and change the voice's instructions. Use a model at "
            "OpenAI's own address, or call this line by phone.",
        )
    try:
        transports = await dependencies.inbound.pods.transports(str(connector["id"]))
    except LivePodError:
        raise _refusal(503, "line_not_ready", _NOT_READY) from None
    if direct.TRANSPORT not in transports:
        raise _refusal(
            501,
            "webrtc_unavailable",
            "The line's driver is from before talks from a page to GPT-Live. Update "
            "its image, or call this line by phone.",
        )


def _session_id_for(automation_id: str, caller_id: str, key: str) -> str:
    """The gateway's session id for an ``Idempotency-Key``: the same request
    names the same session, and the table's unique key makes it one row. The
    caller is part of it, so that a key somebody else happens to use does not
    hand out this talk's ticket."""
    text = "\n".join(("live-start", automation_id, caller_id, key))
    return "live_" + hashlib.sha256(text.encode()).hexdigest()[:32]


def _answer(
    job_id: Any, session_id: Any, connection: OpenedSession | str
) -> dict[str, Any]:
    """``connection`` is the gateway's session, or the engine's answer to the
    page's offer."""
    if isinstance(connection, str):
        transport: dict[str, Any] = {"type": direct.TRANSPORT, "sdp": connection}
    else:
        transport = {
            "type": TRANSPORT,
            "url": connection.url,
            "version": connection.version,
            "ticket": connection.ticket,
        }
    return {
        "job_id": str(job_id),
        "session_id": str(session_id),
        "transport": transport,
    }


#: How a talk with a job ends that never began. Which of the two depends on who
#: records it first: the handoff, or the pod's own report.
_NOT_TAKEN = frozenset({SessionStatus.FAILED, SessionStatus.REJECTED})


async def _not_taken(db: Any, session: Mapping[str, Any]) -> HTTPException:
    """The job exists, and the voice did not take the talk."""
    ids = {"job_id": str(session["job_id"]), "session_id": str(session["id"])}
    error = str(session.get("error") or "")
    if not error:
        # A talk SRW turned away itself: the reason is on its job.
        job = await db.get_job(ids["job_id"]) or {}
        error = str(job.get("error_message") or "")
    if refused_as_busy(error):
        # Another talk took the last place between the request and the accept.
        return _refusal(409, "busy", BUSY_MESSAGE, **ids)
    reason = re.sub(r"^(?:handoff|accept) failed:\s*", "", error)
    told, code = split_refusal(reason)
    if code in VOICE_REASONS:
        return _refusal(VOICE_REASONS[code][0], code, f"{told.rstrip('.')}.", **ids)
    return _refusal(
        502,
        "handoff_failed",
        f"The talk could not start: {reason or 'its line did not take it'}",
        **ids,
    )


async def _answer_again(
    session: dict[str, Any] | None,
    line: _Line,
    start: PageStart,
    dependencies: LiveStartDependencies,
) -> dict[str, Any]:
    """The first request's answer for a repeated one. That request may still be
    at work (in another copy of the orchestrator, or it was dropped)."""
    sessions = dependencies.inbound.sessions
    deadline = asyncio.get_running_loop().time() + REPEAT_WAIT_SECONDS
    while session is not None and session["status"] == SessionStatus.RINGING:
        if asyncio.get_running_loop().time() >= deadline:
            raise _refusal(
                409,
                "live_start_running",
                "The first request with this Idempotency-Key is still at work",
            )
        await asyncio.sleep(REPEAT_POLL_SECONDS)
        session = await sessions.get(session["id"])
    if session is None or session.get("job_id") is None:
        reason = (session or {}).get("error") or (session or {}).get("close_reason")
        raise _refusal(
            409,
            "idempotency_key_used",
            "The first request with this Idempotency-Key started no talk"
            + (f" ({reason})" if reason else "")
            + ". Send a new key to start one.",
        )
    if session["status"] in _NOT_TAKEN:
        raise await _not_taken(dependencies.inbound.db, session)
    if session["status"] != SessionStatus.ACTIVE:
        raise _refusal(409, "live_session_over", "The talk with this key is over")
    if line.direct:
        answer = dependencies.inbound.tasks.kept.get(
            direct.answer_key(session["id"], start.offer or "")
        )
        if answer is None:
            raise _refusal(
                409,
                "already_connected",
                "The talk with this Idempotency-Key runs already. Only the page "
                "that started it can be in it: send a new key to start another.",
            )
        return _answer(session["job_id"], session["id"], answer)
    try:
        opened = await _open(line, dependencies, session["provider_session_id"])
    except GatewayRefused as exc:
        raise _refusal(exc.status, exc.code, str(exc)) from None
    return _answer(session["job_id"], session["id"], opened)


class _DaySpent(Exception):
    """``max_fires_per_day`` is reached: undoes the session's row."""


async def _open(
    line: _Line, dependencies: LiveStartDependencies, session_id: str | None
) -> OpenedSession:
    """A place at the line's gateway: for the voice of the talk, or for its backup
    when that one has none."""
    refused: GatewayRefused | None = None
    for model in line.rings_for:
        try:
            return await dependencies.gateway.open_session(
                line.engine, model=model, session_id=session_id
            )
        except GatewayRefused as exc:
            # The first refusal is the one to repair.
            refused = refused or exc
            if exc.code not in _ANOTHER_MAY:
                break
    assert refused is not None  # a line always has a voice to ring for
    raise refused


async def _turn_away(
    line: _Line, opened: OpenedSession, dependencies: LiveStartDependencies
) -> None:
    """Free the session's place at once. When that fails, the gateway ends it
    itself: it lets nobody ring for long."""
    try:
        await dependencies.gateway.turn_away(line.engine, opened.session_id)
    except GatewayRefused as exc:
        logger.warning(
            "Live session %s not turned away at its gateway: %s", opened.session_id, exc
        )


async def _start(
    automation: Mapping[str, Any],
    line: _Line,
    start: PageStart,
    dependencies: LiveStartDependencies,
    *,
    caller_id: str,
    wanted_id: str | None,
) -> dict[str, Any]:
    inbound = dependencies.inbound
    db, sessions = inbound.db, inbound.sessions
    automation_id, connector_id = str(automation["id"]), str(line.connector["id"])
    # The engine names a page's own talk later than SRW records it.
    find = sessions.find_request if line.direct else sessions.find
    if wanted_id is not None:
        async with db.acquire() as conn:
            earlier = await find(conn, connector_id, wanted_id)
        if earlier is not None:
            return await _answer_again(earlier, line, start, dependencies)
    talk: direct.DirectTalk | None = None
    opened: OpenedSession | None = None
    if line.direct:
        talk = direct.DirectTalk(offer=start.offer or "", engine=line.engine)
        provider_session_id = wanted_id or f"live_{uuid4().hex}"
    else:
        try:
            opened = await _open(line, dependencies, wanted_id)
        except GatewayRefused as exc:
            await db.record_live_automation_fire(
                automation_id, job_id=None, status=f"refused: {exc}"
            )
            raise _refusal(exc.status, exc.code, str(exc)) from None
        provider_session_id = opened.session_id
    # After the gateway's answer: a start it refused is none of the day's runs.
    # The row says who was first with this session, and only the first claims a
    # run: both or neither, so a repeat never ends the talk of the request
    # before it.
    try:
        async with db.transaction_scope() as conn:
            session = await sessions.create_session(
                conn,
                connector_id=connector_id,
                provider_session_id=provider_session_id,
                origin="api",
                transport=direct.TRANSPORT if line.direct else TRANSPORT,
                metadata={"place": start.place, "started_by": caller_id},
                request_id=wanted_id if line.direct else None,
            )
            if session is None:
                earlier = await find(conn, connector_id, provider_session_id)
            elif not await db.claim_live_automation_fire(automation_id):
                raise _DaySpent
    except _DaySpent:
        if opened is not None:
            await _turn_away(line, opened, dependencies)
        await db.record_live_automation_fire(
            automation_id, job_id=None, status="refused: daily fire limit reached"
        )
        raise _refusal(
            409,
            "fire_limit",
            "The automation reached its daily limit of "
            f"{int(automation.get('max_fires_per_day') or 0)} runs. Raise the limit "
            "(max_fires_per_day) or try again tomorrow.",
        ) from None
    if session is None:
        return await _answer_again(earlier, line, start, dependencies)
    inbound = replace(
        inbound,
        admit_as_owner=partial(
            inbound.admit_as_owner,
            briefing=start.briefing,
            attended=True,
            direct=talk,
        ),
    )
    admitted = await admit_session(
        session, line.connector, automation, inbound, place=start.place
    )
    if admitted.job is None:
        raise admitted.refusal or HTTPException(500, "The talk could not be started")
    handed = admitted.job.get("live_session") or {}
    connection = opened if talk is None else talk.answer
    if connection is None or handed.get("status") in _NOT_TAKEN:
        raise await _not_taken(
            db,
            await sessions.get(session["id"])
            or {**session, "job_id": admitted.job["id"]},
        )
    if talk is not None and wanted_id is not None:
        inbound.tasks.keep(
            direct.answer_key(session["id"], talk.offer),
            connection,
            direct.ANSWER_KEPT_SECONDS,
        )
    return _answer(admitted.job["id"], session["id"], connection)


async def _outcome(*args: Any, **kwargs: Any) -> dict[str, Any] | HTTPException:
    """A refusal is an outcome of the task, not its crash."""
    try:
        return await _start(*args, **kwargs)
    except HTTPException as exc:
        return exc


async def start_talk(
    automation: Mapping[str, Any],
    start: PageStart,
    dependencies: LiveStartDependencies,
    *,
    caller_id: str,
    idempotency_key: str | None = None,
) -> dict[str, Any]:
    """Start a talk on a live automation the caller may run. Raises the HTTP
    answer when there is none."""
    line = await _ready_line(automation, start, dependencies)
    wanted_id = (
        _session_id_for(str(automation["id"]), caller_id, idempotency_key)
        if idempotency_key
        else None
    )
    # Two requests with one key at the same moment wait for one task.
    task = dependencies.inbound.tasks.start(
        f"live-start-{wanted_id or uuid4().hex}",
        _outcome(
            automation,
            line,
            start,
            dependencies,
            caller_id=caller_id,
            wanted_id=wanted_id,
        ),
    )
    stopping = _refusal(503, "stopping", "SRW is restarting. Try again in a moment.")
    if task is None:
        raise stopping
    try:
        outcome = await asyncio.shield(task)
    except asyncio.CancelledError:
        if task.cancelled():
            raise stopping from None
        raise
    if isinstance(outcome, HTTPException):
        raise outcome
    return outcome


__all__ = [
    "MAX_PLACE_CHARS",
    "LiveStartDependencies",
    "PageStart",
    "live_start_view",
    "start_talk",
]
