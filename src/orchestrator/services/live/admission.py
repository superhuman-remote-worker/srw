"""Live-session admission; knowledge-base/knowledge/features/live_session_jobs.md §3, §4.2.

A live job starts inside a live session (a phone call): ``live_session: true``
plus ``execution.session {connector, id}`` naming one of the job's
connectors and the provider's session id. Admission refuses only the
contradictions (§2): a live job without a session, a session or a ``voice``
without ``live_session``, a session connector that is not among the job's
connectors or is no live connector, an expert with no live voice, a named
voice that cannot be used, and a session another job already holds.

The stage runs after the job's connectors are resolved. It ensures the
session's row, puts the reserved ``context.live_session`` on the job and
binds the session to the job in the job's own INSERT transaction
(:meth:`LiveAdmission.on_created`). The voice is read there from the job's
frozen configuration, which that transaction has just written: the talk
speaks with what the job froze, a stored expert reached by reference
included (browser_live_talk.md §4.11 "One resolution instead of two"). After
creation :func:`hand_off` gives the session to the connector's pod, which
accepts it at the engine (a page's GPT-Live talk is made there first,
``services/live/direct.py``); a handoff that fails marks the session failed, and
the job, which starts tactical, reads that and ends as failed with the reason
(§4.11). An engine that no longer knows the session is a missed call instead:
the person hung up while it rang.

A named voice that cannot speak is refused in a request (:func:`settle_voice`).
One that broke since its automation was saved gives way to the installation's
backup voice (``backup.py``, browser_live_talk.md §4.11 "When a voice fails"). A
page's talk that GPT-Live cannot hold comes here with that decided already: it is
on a line where the backup can speak, and ``failed_voice`` says why
(``other_line.py``).
Without a backup a page's start is refused too. When a phone rings, nobody is
there to read a refusal: the job is made and already marked as failed, with the
reason, and the call is rejected.

A voice of three own models, and any backup voice, goes to the line's gateway in
:func:`hand_off`, before the pod accepts the session with its name
(``own_voices.py``).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any, Awaitable, Callable, Mapping
from uuid import UUID

from fastapi import HTTPException

from orchestrator.services.live.backup import (
    both_failed,
    same_voice,
    with_voice,
    without_backup,
)
from orchestrator.services.live.direct import (
    DirectTalk,
    TalkNotMade,
    hand_off_direct,
)
from orchestrator.services.live.gateway import VOICE_REASONS, VoiceGatewayClient
from orchestrator.services.live.instructions import (
    MAX_INSTRUCTION_CHARS,
    NO_LIVE_VOICE,
    WAITING_INSTRUCTION,
    LiveVoice,
    LiveVoiceError,
    another_model_speaks,
    catalog_voice,
    find_live_entry,
    greeting_instruction,
    idle_instruction,
    is_gpt_live,
    live_voice_of,
    own_voice_name,
    talk_model,
    with_briefing,
    with_call_time,
    with_default_voice,
    with_engine_rules,
)
from orchestrator.services.live.line_voices import (
    backup_voice,
    primary_voice,
    usable_voice,
)
from orchestrator.services.live.own_voices import (
    TalkVoice,
    give_voices,
    voice_warnings,
)
from orchestrator.services.live.pods import LivePodClient, LivePodError
from orchestrator.services.live.store import LiveSessionStore
from orchestrator.services.live.voices import (
    EXPERTS_VOICE,
    NamedVoice,
    VoiceRefused,
    check_engine,
    speaks_as,
)
from shared.connectors.builtin import spec_for_type
from shared.runtime.live.contract import SessionStatus
from shared.runtime.live.live_block import engine_models
from shared.runtime.live.say_now import say_now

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
    #: The line's voice gateway, for a voice of three own models.
    gateway: VoiceGatewayClient = field(default_factory=VoiceGatewayClient)
    #: Who names the session: ``api`` (a REST caller), ``manifest``, or
    #: ``webhook`` (SRW received it; the row exists already).
    session_origin: str = "api"
    #: What the page that starts the talk tells the voice; browser_live_talk.md
    #: §4.1. Empty for every other way in.
    briefing: str = ""
    #: A live automation fired. Only the server's own way in says so, never a
    #: request: the ``automation_id`` in a job's context may come from one.
    fired: bool = False
    #: A page waits for the answer of a live automation's start: a broken voice
    #: is refused, where a phone that rings gets a failed job.
    attended: bool = False
    #: The connection of a page that talks to GPT-Live itself (§4.15 there).
    direct: DirectTalk | None = None
    #: Why the voice of the talk failed on the automation's own line: the talk is
    #: on another line now and begins with the backup voice.
    failed_voice: str = ""


@dataclass
class LiveAdmission:
    session: dict[str, Any]
    connector: dict[str, Any]
    sessions: LiveSessionStore
    gateway: VoiceGatewayClient = field(default_factory=VoiceGatewayClient)
    #: The voice the line's catalog row names, for an expert that names none.
    line_voice: str | None = None
    #: What the job froze; read when the job is created.
    voice: LiveVoice | None = None
    #: What the page that starts the talk tells the voice.
    briefing: str = ""
    #: The voice the job or its automation names, looked up and checked.
    named: NamedVoice | None = None
    #: What the job adds to what the voice should know.
    voice_prompt: str = ""
    #: The user's model grants (``None``: an admin), for a voice's model.
    grants: Mapping[str, Any] | None = None
    #: A live automation fired. Texts that do not fit were refused when it was
    #: saved; what a later edit or a page's briefing pushes out is cut and noted.
    fired: bool = False
    #: It fired with nobody there to read a refusal: a broken voice fails the
    #: job instead.
    unattended: bool = False
    #: The installation's primary voice, for a job whose expert has none either.
    primary: NamedVoice | None = None
    #: Whose voice :attr:`voice` is, when it is a stored or a named one.
    speaker: NamedVoice | None = None
    #: The installation's backup voice, or why it cannot speak on this line.
    backup: NamedVoice | None = None
    no_backup: str | None = None
    #: The backup with this job's texts, until it is needed.
    spare: LiveVoice | None = None
    #: Why the talk begins with the backup.
    switched: str | None = None
    #: Why no talk can be held: the job is made and marked as failed.
    failure: str | None = None
    #: The page's own connection with the engine, when no line rings.
    direct: DirectTalk | None = None

    def talk_model(self, voice: LiveVoice) -> str:
        """The model this talk runs on when it has this voice."""
        line_model = line_model_of(self.connector)
        return talk_model(line_model, voice, from_page=self.direct is not None)

    @property
    def job_inputs(self) -> dict[str, Any]:
        """What the job's configuration is resolved with, and nothing for a
        job that has no voice but its expert's or its line's."""
        inputs: dict[str, Any] = {}
        if (chosen := self.named or self.primary) is not None:
            inputs["voice"] = chosen
        if self.voice_prompt:
            inputs["voice_prompt"] = self.voice_prompt
        return inputs

    async def spoken_voice(self, model: str) -> dict[str, Any]:
        """The voice of this talk for a person, as it is called now: a stored
        one may be renamed or deleted later. ``models``: the three of a voice
        of its own, whose ``model`` no catalog row has."""
        return await self._spoken(self.speaker, self.voice, model)

    async def spoken_spare(self) -> dict[str, Any] | None:
        """The same of the backup, for the case that it goes on in the talk."""
        if self.spare is None:
            return None
        return await self._spoken(self.backup, self.spare, self.talk_model(self.spare))

    async def _spoken(
        self, named: NamedVoice | None, voice: LiveVoice, model: str
    ) -> dict[str, Any]:
        spoken = {
            "id": named.expert_id if named else None,
            "name": (named.name if named else None)
            or await speaks_as(self.sessions.db, voice, model),
        }
        if voice.own is not None:
            spoken["models"] = list(engine_models({"engine": voice.own}))
        return spoken

    @property
    def voice_label(self) -> str:
        return self.speaker.label if self.speaker is not None else EXPERTS_VOICE

    @property
    def context_value(self) -> dict[str, Any]:
        return {
            "session_id": str(self.session["id"]),
            "connector_id": str(self.connector["id"]),
            "provider_session_id": self.session["provider_session_id"],
        }

    async def on_created(self, conn: Any, job_id: str) -> dict[str, Any] | None:
        """In the job's INSERT transaction: reads the voice the job froze and
        binds the session (one session, one job). A job whose configuration
        cannot hold the talk is refused here and leaves no row; an automation's
        whose voice broke is marked as failed. Returns the columns this
        changed on the job's row."""
        from orchestrator.services.manifest_execution_snapshot import (
            read_execution,
            srw_snapshot_config,
        )

        snapshot = await read_execution(conn, "Job", job_id)
        blob, _policy = srw_snapshot_config(snapshot or {})
        try:
            if self.failure is not None:
                raise VoiceRefused(self.failure)
            async with self.sessions.db.using_connection(conn):
                await self._choose_voices(blob["agent"])
            asked = self.named is not None or self.voice_prompt
            if self.voice.cut and asked and not self.fired:
                raise too_long(self.voice, self.voice_prompt)
        except LiveVoiceError as exc:
            raise HTTPException(422, str(exc)) from None
        except VoiceRefused as exc:
            if not self.unattended:
                raise exc.answer() from None
            self.failure = str(exc)
        if not await self.sessions.bind_job(conn, self.session["id"], job_id):
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "live_session_bound",
                    "message": "This live session is already bound to a job",
                },
            )
        if self.failure is not None:
            await conn.execute(_FAILED, UUID(str(job_id)), self.failure)
            return {"status": "failed", "error_message": self.failure}
        for voice, who in ((self.voice, "voice"), (self.spare, "backup voice")):
            if voice is not None and voice.cut:
                await self.sessions.note_on_job(conn, job_id, _cut_note(voice, who))
        return await self._say_who_speaks(conn, job_id)

    async def _say_who_speaks(self, conn: Any, job_id: str) -> dict[str, Any]:
        """On the job, and in the answer to whoever made it: the call has another
        model than its voice names. Nobody chose a default voice for this job."""
        if self.direct is not None or (self.speaker and self.speaker.default):
            return {}
        warning = another_model_speaks(
            self.voice_label, line_model_of(self.connector), self.voice
        )
        if warning is not None:
            await self.sessions.note_on_job(conn, job_id, warning)
        return voice_warnings([warning])

    async def _choose_voices(self, agent: Mapping[str, Any]) -> None:
        """Who speaks and who goes on when that voice fails. A talk that was set
        up earlier begins with the backup when its own voice broke since."""
        spare = await self._backup_for(agent)
        self.speaker = self.named or (
            self.primary
            if self.primary is not None and self.primary.speaks_in(agent)
            else None
        )
        try:
            self.voice = await self._settled(agent, self.speaker)
        except VoiceRefused as exc:
            if not self.fired:
                raise
            if spare is None:
                raise VoiceRefused(self.lost(str(exc))) from None
            self.spare = spare
            self.begin_with_backup(str(exc))
            return
        if spare is None:
            return
        line_model, from_page = line_model_of(self.connector), self.direct is not None
        if same_voice(line_model, self.voice, spare, from_page=from_page):
            self.no_backup = "it is the same voice"
        else:
            self.spare = spare

    async def _backup_for(self, agent: Mapping[str, Any]) -> LiveVoice | None:
        if self.backup is None:
            return None
        try:
            return await self._settled(
                with_voice(agent, self.backup.voice), self.backup
            )
        except (VoiceRefused, LiveVoiceError) as exc:
            self.no_backup = str(exc)
            return None

    async def _settled(
        self, agent: Mapping[str, Any], speaker: NamedVoice | None
    ) -> LiveVoice:
        return await settle_voice(
            self.sessions.db,
            agent,
            named=speaker,
            line_model=line_model_of(self.connector),
            line_voice=self.line_voice,
            grants=self.grants,
            briefing=self.briefing,
            from_page=self.direct is not None,
        )

    def begin_with_backup(self, problem: str) -> None:
        """The voice failed before the greeting: the backup has the talk."""
        self.switched = problem
        self.voice, self.speaker = self.spare, self.backup
        self.spare, self.no_backup = None, None

    def lost(self, problem: str, backup_problem: str | None = None) -> str:
        """Why there is no talk, once nobody is left to speak: ``problem`` of the
        voice that had it, ``backup_problem`` of one that was tried after it."""
        if self.switched is not None:
            return both_failed(self.switched, problem)
        if backup_problem is not None:
            return both_failed(problem, backup_problem)
        return without_backup(problem, self.no_backup)


#: The job never ran: no agent takes it, and there is nothing to clean up.
_FAILED = """
UPDATE jobs SET status = 'failed', error_message = $2,
       failed_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
 WHERE id = $1
"""


def _cut_note(voice: LiveVoice, who: str) -> str:
    return (
        f"The texts for the {who} are longer than it can take: the last "
        f"{voice.cut} characters of what it should know were left out."
    )


def too_long(voice: LiveVoice, voice_prompt: str | None) -> VoiceRefused:
    return VoiceRefused(
        f"The texts for the voice are {voice.cut} characters too long. The expert's "
        "persona and facts, what the voice should know (voice_prompt) and how it "
        f"speaks share {MAX_INSTRUCTION_CHARS} characters with SRW's own rules: "
        "shorten one of them.",
        field="voice_prompt" if voice_prompt else "voice",
    )


def line_model_of(connector: Mapping[str, Any]) -> str:
    """The live voice model a line is set up with."""
    return str((connector.get("config") or {}).get("model") or "")


async def settle_voice(
    db: Any,
    agent: Mapping[str, Any],
    *,
    named: NamedVoice | None,
    line_model: str,
    line_voice: str | None,
    grants: Mapping[str, Any] | None,
    briefing: str = "",
    from_page: bool = False,
) -> LiveVoice:
    """The voice a job with this resolved configuration speaks with on this
    line. :class:`LiveVoiceError`: the expert cannot hold a talk at all.
    :class:`VoiceRefused`: it could, and the voice that counts cannot."""
    try:
        voice = frozen_live_voice(agent, briefing=briefing)
    except LiveVoiceGone as exc:
        raise VoiceRefused(str(exc)) from None
    except LiveVoiceError as exc:
        if named is None:
            raise
        raise VoiceRefused(f"{named.label} cannot speak: {exc}") from None
    # A default voice is no choice of this job's: it hears no worse than the one
    # it stands in for.
    if named is not None and not named.default and not _hears_the_voice(agent):
        raise VoiceRefused(
            f"{named.label} cannot be used with this job's expert: the agent "
            "behind a voice hears its questions through the delegation tools, and "
            "this expert has them off. Switch on Delegation for it "
            "(delegation.enabled and tools.delegation), or choose another expert."
        )
    if voice.model is None:
        return with_default_voice(voice, line_voice)
    if named is not None:
        default = named.default_voice
    else:
        # The expert's own; a named one was checked before the job was made.
        usable = await check_engine(
            db,
            voice.own or {"model": voice.model},
            label=EXPERTS_VOICE,
            line_model=line_model,
            grants=grants,
            from_page=from_page,
        )
        default = usable.default_voice
    if voice.own is not None:
        # Its settings are whole, its voice's name included.
        called = named.name if named is not None else None
        return replace(voice, model=own_voice_name(called)) if called else voice
    speaks = talk_model(line_model, voice, from_page=from_page)
    if default is None and speaks == line_model:
        default = line_voice
    return with_default_voice(voice, default)


def _hears_the_voice(agent: Mapping[str, Any]) -> bool:
    delegation = agent.get("delegation")
    tools = agent.get("tools")
    return bool(
        isinstance(delegation, Mapping)
        and delegation.get("enabled") is True
        and isinstance(tools, Mapping)
        and tools.get("delegation")
    )


def refuse_session_contradictions(command: Any) -> tuple[str, str] | None:
    """``(alias, provider session id)`` of a live job, ``None`` for any
    other job; 422 for a contradiction in the request itself."""
    execution = getattr(command, "execution", None)
    session = getattr(execution, "session", None) if execution else None
    live = bool(getattr(command, "live_session", False))
    if not live:
        for field in ("voice", "voice_prompt"):
            if getattr(command, field, None):
                raise HTTPException(
                    422,
                    f"{field} belongs to a live job, the only one that speaks: set "
                    "live_session: true and name its session, or leave it out",
                )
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


class LiveVoiceGone(LiveVoiceError):
    """The expert had a live voice, and a reference to it leads nowhere now."""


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
        raise LiveVoiceGone(f"{NO_LIVE_VOICE}. While resolving it: {left_out}")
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
        voice=command.voice,
        voice_prompt=command.voice_prompt or "",
        fired=dependencies.fired,
        unattended=dependencies.fired and not dependencies.attended,
        gateway=dependencies.gateway,
        direct=dependencies.direct,
        failed_voice=dependencies.failed_voice,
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
    voice: Any = None,
    voice_prompt: str = "",
    fired: bool = False,
    unattended: bool = False,
    gateway: VoiceGatewayClient | None = None,
    direct: DirectTalk | None = None,
    failed_voice: str = "",
) -> LiveAdmission:
    """The session of a live job on one of its connectors, for a REST job and
    a Job manifest alike: the connector is a line whose model the job's user
    may use, the ``voice`` the job names can speak on it, and the session is
    free and still on."""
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
    grants = None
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
                        f"The line's live voice model {line_model!r} is "
                        "not available to this job's user"
                    ),
                },
            )
    gateway = gateway or VoiceGatewayClient()
    line = {
        "line_model": line_model_of(connector),
        "grants": grants,
        "gateway": gateway,
        "from_page": direct is not None,
    }
    backup, no_backup = await backup_voice(db, **line)
    if direct is not None and direct.no_backup:
        no_backup = direct.no_backup
    named, primary, failure, switched = None, None, None, None
    if failed_voice:
        if backup is None:
            told = without_backup(failed_voice, no_backup)
            raise VoiceRefused(told).answer() from None
        named, backup, switched = backup, None, failed_voice
    elif voice is None:
        primary = await primary_voice(db, **line)
    else:
        try:
            named = await usable_voice(
                db, voice, user_id=user_id, project_id=project_id, **line
            )
        except VoiceRefused as exc:
            if fired and backup is not None:
                # The job is made with the backup, as if it had been chosen.
                named, backup, switched = backup, None, str(exc)
            elif unattended:
                failure = without_backup(str(exc), no_backup)
            else:
                raise exc.answer() from None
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
        gateway=gateway,
        line_voice=line_voice,
        briefing=briefing,
        named=named,
        voice_prompt=voice_prompt.strip(),
        grants=grants,
        fired=fired,
        unattended=unattended,
        failure=failure,
        primary=primary,
        backup=backup,
        no_backup=no_backup,
        switched=switched,
        direct=direct,
    )


def _accepts(
    voice: LiveVoice, model: str, briefing: str, now: datetime | None
) -> dict[str, Any]:
    """What an engine accepts the session with, for the talk's voice or its
    backup; the instructions end with the engine's delegation rules, the page's
    briefing and the call's date and time (``now``, the handoff by default)."""
    accept: dict[str, Any] = {
        "instructions": with_call_time(
            with_briefing(with_engine_rules(voice.instructions, model), briefing),
            now,
        ),
        "voice": voice.voice,
    }
    if voice.speech_eagerness and is_gpt_live(model):
        accept["speech_eagerness"] = voice.speech_eagerness
    return {"model": model, "accept": accept}


def _begins_with(
    voice: LiveVoice, model: str, briefing: str, now: datetime | None
) -> dict[str, Any]:
    return {
        **_accepts(voice, model, briefing, now),
        "greeting_instruction": greeting_instruction(voice.greeting, model),
    }


def page_talk(
    voice: LiveVoice, line_model: str, briefing: str, now: datetime
) -> dict[str, Any]:
    """The part of :func:`handoff_body` that a page's own talk with the engine is
    made from, before there is a job: ``voice`` is what its job will freeze."""
    model = talk_model(line_model, voice, from_page=True)
    return _begins_with(voice, model, briefing, now)


def handoff_body(
    admission: LiveAdmission, job_id: str, *, now: datetime | None = None
) -> dict[str, Any]:
    """What the line's pod gets. ``backup``: what it accepts the session with when
    the engine refuses the first; only for a voice whose name the engine knows by
    itself (one of three own models is given to it, :func:`_voice_problem`)."""
    config = admission.connector.get("config") or {}
    voice, spare = admission.voice, admission.spare
    if now is None and admission.direct is not None:
        now = admission.direct.asked_at
    model = admission.talk_model(voice)
    body = {
        "session_id": str(admission.session["id"]),
        "provider_session_id": admission.session["provider_session_id"],
        "job_id": str(job_id),
        **_begins_with(voice, model, admission.briefing, now),
        "idle_instruction": idle_instruction(model),
        "waiting_instruction": say_now(WAITING_INSTRUCTION, model),
        "texts": {"fallback": say_now(voice.fallback, model)},
        "limits": {
            "max_duration_s": int(config.get("max_duration_s") or 900),
            "no_job_fallback_s": int(config.get("no_job_fallback_s") or 8),
        },
        "transfer_target": config.get("transfer_target"),
    }
    if spare is not None and spare.own is None and admission.direct is None:
        body["backup"] = _accepts(
            spare, admission.talk_model(spare), admission.briefing, now
        )
    return body


async def _voice_problem(
    admission: LiveAdmission, body: Mapping[str, Any]
) -> str | None:
    """Gives the talk its own voice and its backup, if it has them. Why it cannot
    have its voice, or ``None``. The keys of their models go to the gateway and
    nowhere else: an unexpected failure is told by its kind alone."""
    voice, spare = admission.voice, admission.spare
    line_model = line_model_of(admission.connector)
    if is_gpt_live(line_model) or voice is None or (voice.own is None and not spare):
        return None
    used = TalkVoice(
        model=body["model"],
        label=admission.voice_label,
        instructions=body["accept"]["instructions"],
        engine=voice.own,
    )
    backup = None
    if spare is not None:
        model = admission.talk_model(spare)
        accepts = _accepts(spare, model, admission.briefing, None)
        backup = TalkVoice(
            model=accepts["model"],
            label=admission.backup.label,
            instructions=accepts["accept"]["instructions"],
            engine=spare.own,
            voice=spare.voice,
        )
    try:
        await give_voices(
            admission.sessions.db,
            admission.gateway,
            used,
            backup,
            line_model=line_model,
            provider_session_id=body["provider_session_id"],
            grants=admission.grants,
        )
    except VoiceRefused as exc:
        # As a refused accept is told: the engine's status and code come last.
        return f"{exc}, HTTP {exc.status} {exc.code}" if exc.code else str(exc)
    except Exception as exc:
        kind = type(exc).__name__
        logger.error("Live session %s got no voice: %s", body["session_id"], kind)
        return f"{admission.voice_label} cannot speak: {kind}"
    return None


async def _turn_away(admission: LiveAdmission, pods: LivePodClient) -> dict[str, Any]:
    """The job failed before the talk began: the line ends the call."""
    session = admission.session
    try:
        await pods.reject(
            str(admission.connector["id"]),
            str(session["id"]),
            session["provider_session_id"],
            REJECT_STATUS,
        )
    except Exception as exc:
        # The driver's own no-job fallback answers a call nobody rejects.
        logger.warning(
            "Live session %s not rejected at its pod: %s", session["id"], exc
        )
    _, row = await admission.sessions.transition(
        str(session["id"]), SessionStatus.FAILED, error=admission.failure
    )
    return row or {**session, "status": SessionStatus.FAILED}


def _automation_of(job: Mapping[str, Any]) -> str | None:
    context = job.get("context")
    if isinstance(context, str):
        # A row read back with get_job: its jsonb context is text. (The row
        # create_job returns has no context at all; the inbound path notes its
        # automation itself.)
        try:
            context = json.loads(context)
        except ValueError:
            context = None
    return context.get("automation_id") if isinstance(context, dict) else None


async def _recorded(
    admission: LiveAdmission, job: Mapping[str, Any], automation_id: str | None
) -> dict[str, Any]:
    """The handoff with the voice the talk has now, kept in the session's row."""
    body = handoff_body(admission, str(job["id"]))
    await admission.sessions.note_admission(
        str(admission.session["id"]),
        automation_id=automation_id,
        project_id=job.get("project_id"),
        model=body["model"] or None,
        handoff=body,
        voice=await admission.spoken_voice(body["model"]),
        spare=await admission.spoken_spare(),
    )
    return body


async def hand_off(
    admission: LiveAdmission,
    job: dict[str, Any],
    pods: LivePodClient,
    *,
    automation_id: str | None = None,
) -> dict[str, Any]:
    """Give the admitted session to the connector's pod. A voice that cannot
    begin gives way to the backup. Never raises: a failure marks the session
    failed (the job sees it ended)."""
    if admission.failure is not None:
        return await _turn_away(admission, pods)
    sessions, session_id = admission.sessions, str(admission.session["id"])
    automation_id = automation_id or _automation_of(job)

    async def record() -> dict[str, Any]:
        return await _recorded(admission, job, automation_id)

    body = await record()
    problem = await _voice_problem(admission, body)
    if problem is not None and admission.spare is not None:
        admission.begin_with_backup(problem)
        body = await record()
        problem = await _voice_problem(admission, body)
    if problem is not None:
        admission.failure = admission.lost(problem)
        return await _turn_away(admission, pods)
    began: dict[str, Any] = {}
    try:
        if admission.direct is not None:
            began["accepted_at"] = await _begin_direct(admission, body, record, pods)
        else:
            answer = await pods.handoff(str(admission.connector["id"]), body)
            if admission.spare is not None and answer.get("backup"):
                admission.begin_with_backup(_refused_at_accept(answer["backup"]))
                await record()
    except LivePodError as exc:
        logger.warning(
            "Live session %s not handed to its pod: %s (HTTP %s)",
            session_id,
            exc,
            exc.status,
        )
        reason = _not_taken(admission, exc)
        _, row = await sessions.transition(
            session_id, SessionStatus.FAILED, error=f"handoff failed: {reason}"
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
    _, row = await sessions.transition(session_id, SessionStatus.ACTIVE, **began)
    if admission.switched is not None:
        row = await sessions.note_backup(session_id, reason=admission.switched) or row
    return row or admission.session


async def _begin_direct(
    admission: LiveAdmission,
    body: Mapping[str, Any],
    record: Callable[[], Awaitable[dict[str, Any]]],
    pods: LivePodClient,
) -> datetime:
    """A page's own talk with the engine, made once more with the backup when the
    engine did not make it."""
    connector_id, sessions = str(admission.connector["id"]), admission.sessions
    try:
        return await hand_off_direct(
            admission.direct, body, connector_id, sessions, pods
        )
    except TalkNotMade as exc:
        if admission.spare is None:
            raise
        admission.begin_with_backup(_told(admission, exc))
    return await hand_off_direct(
        admission.direct, await record(), connector_id, sessions, pods
    )


def _refused_at_accept(refusal: Any) -> str:
    """Why the pod accepted the call with the backup (``{status, code}``)."""
    refusal = refusal if isinstance(refusal, Mapping) else {}
    code = refusal.get("code")
    status = refusal.get("status") or 0
    return f"its engine refused the call, HTTP {status} {code or ''}".rstrip()


def _told(admission: LiveAdmission, exc: LivePodError) -> str:
    """Why the line did not take the talk, for a person. The job's error shows it,
    and the status tells a refused key from a caller who is gone (404)."""
    known = VOICE_REASONS.get(exc.code or "")
    own = admission.voice is not None and admission.voice.own is not None
    return refusal_text(exc, str(known[1]) if known and own else None)


def refusal_text(exc: LivePodError, reason: str | None = None) -> str:
    """A refusal with its status and its code."""
    reason = reason or str(exc)
    if exc.status and "HTTP" not in str(exc):
        reason += f", HTTP {exc.status}"
    if exc.code:
        reason += f" {exc.code}"
    return reason


def _not_taken(admission: LiveAdmission, exc: LivePodError) -> str:
    backup = _refused_at_accept(exc.backup) if exc.backup is not None else None
    return admission.lost(_told(admission, exc), backup)
