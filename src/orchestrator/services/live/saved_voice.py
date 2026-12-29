"""The voice a live automation's jobs speak with, before there is a job.

:func:`automation_voice` renders the job the automation would start, as its
owner, and asks the same functions the start asks (``line_voices.usable_voice``,
``settle_voice``): a voice that is gone, off, restricted or made for another kind
of line is refused by its name. It is asked when the automation is saved, which
also refuses texts that cannot fit together (:func:`checked_live_shape`), and
when a page starts a talk (``start.py``). A voice that breaks before a phone
rings fails the job of that call instead.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 step 2.
"""

from __future__ import annotations

import json
import logging
from typing import Any, Mapping
from uuid import uuid4

from fastapi import HTTPException

from orchestrator.services.config_overrides import deep_merge_dicts
from orchestrator.services.default_experts import (
    DefaultExpertUnavailable,
    ExpertSelectionError,
    resolve_root_expert,
)
from orchestrator.services.expert_unavailable import ExpertUnavailable
from orchestrator.services.live.admission import (
    line_default_voice,
    line_model_of,
    settle_voice,
    too_long,
)
from orchestrator.services.live.exchange import line_engine
from orchestrator.services.live.instructions import (
    LiveVoice,
    LiveVoiceError,
    another_model_speaks,
    talk_model,
)
from orchestrator.services.live.gateway import VoiceGatewayClient
from orchestrator.services.live.line_voices import (
    backup_voice,
    primary_voice,
    usable_voice,
)
from orchestrator.services.live.own_voices import (
    no_room_for,
    ready_gateway,
    voice_warnings,
)
from orchestrator.services.live.voices import (
    EXPERTS_VOICE,
    NamedVoice,
    VoiceRefused,
    check_engine,
    speaks_as,
)
from shared.job_phases import PHASES_KEY

logger = logging.getLogger(__name__)

#: The keys of ``job_shape`` a live automation's voice stands in.
VOICE = "voice"
VOICE_PROMPT = "voice_prompt"
#: Why a job would have no expert: it is not there, its owner may not use it, or
#: there is no default. ``str(exc)`` says which.
EXPERT_UNAVAILABLE = (ExpertUnavailable, ExpertSelectionError, DefaultExpertUnavailable)


def refuse_voice_outside_live(shape: Mapping[str, Any]) -> None:
    """422 for a scheduled or on-demand automation with a voice."""
    for key in (VOICE, VOICE_PROMPT):
        if key in shape:
            raise HTTPException(
                422,
                f"job_shape.{key} belongs to a live automation, the only one whose "
                "jobs speak",
            )


def live_jobs_project(owner: Mapping[str, Any] | None, project_id: Any) -> str | None:
    """The project a live automation's jobs run in: its own, else its owner's
    default one, where admission puts a job request that names none."""
    project = project_id or (owner or {}).get("default_project_id")
    return str(project) if project else None


async def automation_voice(
    db: Any,
    shape: Mapping[str, Any],
    *,
    owner_id: str,
    project_id: str | None,
    connector: Mapping[str, Any],
    expert: str,
    expert_id: str | None,
    config_override: Mapping[str, Any] | None,
    gateway: VoiceGatewayClient | None = None,
    from_page: bool = False,
    briefing: str = "",
) -> tuple[LiveVoice | None, NamedVoice | None]:
    """``(the voice its job would speak with, whose it is)``: the one it names,
    or the installation's primary voice (``voice.primary``), else ``None``: its
    expert's or its line's. With ``gateway`` a voice of its own must also be one
    that the line's gateway takes. :class:`VoiceRefused` for a voice that cannot speak, and one of
    :data:`EXPERT_UNAVAILABLE` when the job has no expert to begin with. An
    automation that names no voice is refused for nothing else: whatever more its
    job would be refused for is the job's admission to say, and the first is
    ``None``. ``briefing``: what a page tells the voice, which takes room."""
    from orchestrator.services.manifest_execution_snapshot import (
        prepare_srw_snapshot,
        srw_snapshot_config,
    )
    from orchestrator.services.model_grants import resolve_model_grants

    line_model = line_model_of(connector)
    project_ids = [project_id] if project_id else []
    grants = await resolve_model_grants(db, user_id=owner_id, project_ids=project_ids)
    line = {
        "line_model": line_model,
        "grants": grants,
        "gateway": gateway,
        "from_page": from_page,
    }
    inputs = {key: shape[key] for key in (VOICE, VOICE_PROMPT) if shape.get(key)}
    asked = bool(inputs)
    if VOICE in inputs:
        speaker = await usable_voice(
            db, shape[VOICE], user_id=owner_id, project_id=project_id, **line
        )
    else:
        speaker = await primary_voice(db, **line)
    if speaker is not None:
        inputs[VOICE] = speaker
    try:
        selection = await _job_configuration(
            db,
            owner_id=owner_id,
            project_id=project_id,
            expert=expert,
            expert_id=expert_id,
            config_override=config_override,
        )
        snapshot = await prepare_srw_snapshot(
            db,
            work_kind="Job",
            work_id=str(uuid4()),
            owner_id=owner_id,
            project_ids=project_ids,
            description="",
            datasource_ids=[],
            policy_revisions={},
            **selection,
            **inputs,
        )
        blob, _policy = srw_snapshot_config({"harness_adapter": "srw/v1", **snapshot})
        if speaker is not None and not speaker.speaks_in(blob["agent"]):
            speaker = None
        voice = await settle_voice(
            db,
            blob["agent"],
            named=speaker,
            line_model=line_model,
            line_voice=await line_default_voice(db, connector),
            grants=grants,
            briefing=briefing,
            from_page=from_page,
        )
    except LiveVoiceError as exc:
        if not asked:
            return None, None
        raise VoiceRefused(str(exc)) from None
    except ExpertUnavailable:
        raise
    except HTTPException:
        if not asked:
            return None, None
        raise
    if gateway is not None and speaker is None and voice.own is not None:
        # Every other voice of three models was asked for when it was looked up.
        await ready_gateway(db, gateway, line_model=line_model, label=EXPERTS_VOICE)
    return voice, speaker


async def voice_of(
    db: Any,
    automation: Mapping[str, Any],
    connector: Mapping[str, Any],
    shape: Mapping[str, Any] | None = None,
    *,
    gateway: VoiceGatewayClient | None = None,
    from_page: bool = False,
    briefing: str = "",
) -> LiveVoice | None:
    """The voice a talk on this stored automation speaks with, as
    :func:`automation_voice` says it; ``shape`` instead of its own."""
    voice, _speaker = await _stored_voice(
        db,
        automation,
        connector,
        shape,
        gateway=gateway,
        from_page=from_page,
        briefing=briefing,
    )
    return voice


async def backup_of(
    db: Any,
    automation: Mapping[str, Any],
    connector: Mapping[str, Any],
    *,
    gateway: VoiceGatewayClient,
    from_page: bool = False,
) -> NamedVoice | None:
    """The installation's backup voice, if it can speak on this automation's line
    for its owner."""
    from orchestrator.services.model_grants import resolve_model_grants

    owner_id = str(automation["owner_id"])
    project_id = live_jobs_project(
        await db.get_user(owner_id), automation.get("project_id")
    )
    grants = await resolve_model_grants(
        db, user_id=owner_id, project_ids=[project_id] if project_id else []
    )
    backup, _why = await backup_voice(
        db,
        line_model=line_model_of(connector),
        grants=grants,
        gateway=gateway,
        from_page=from_page,
    )
    return backup


async def _stored_voice(
    db: Any,
    automation: Mapping[str, Any],
    connector: Mapping[str, Any],
    shape: Mapping[str, Any] | None = None,
    **asked: Any,
) -> tuple[LiveVoice | None, NamedVoice | None]:
    """:func:`automation_voice` of a stored one; ``shape`` instead of its own."""
    owner_id = str(automation["owner_id"])
    return await automation_voice(
        db,
        (automation.get("job_shape") or {}) if shape is None else shape,
        owner_id=owner_id,
        project_id=live_jobs_project(
            await db.get_user(owner_id), automation.get("project_id")
        ),
        connector=connector,
        expert=str(automation.get("expert") or "worker_base"),
        expert_id=(
            str(automation["expert_id"]) if automation.get("expert_id") else None
        ),
        config_override=automation.get("config_override"),
        **asked,
    )


async def voice_if_none(
    db: Any, automation: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Who speaks when this automation names no voice, and why: ``from``
    ``expert`` (the voice its expert brings), ``default`` (the installation's
    primary voice) or ``line`` (the line's model).
    ``problem`` says why that one cannot speak, and then it has no name. ``None``
    when its job would be refused for another reason (its expert has no live
    entry) or the line is gone."""
    connector = await db.get_datasource(str(automation.get("trigger_connector_id")))
    if connector is None:
        return None
    try:
        voice, speaker = await _stored_voice(db, automation, connector, {})
    except (VoiceRefused, *EXPERT_UNAVAILABLE) as exc:
        return {"from": "expert", "name": None, "model": None, "problem": str(exc)}
    except Exception:
        # Reading an automation never fails for this line of its form.
        logger.warning(
            "The voice of automation %s was not read", automation["id"], exc_info=True
        )
        return None
    if voice is None:
        return None
    line_model = line_model_of(connector)
    speaks = "line" if voice.model is None else "expert"
    if speaker is not None:
        speaks = "default"
    _engine, problem = await line_engine(db, line_model)
    if problem is not None:
        return {"from": speaks, "name": None, "model": None, "problem": problem}
    model = talk_model(line_model, voice)
    return {
        "from": speaks,
        "name": (speaker.name if speaker is not None else None)
        or await speaks_as(db, voice, model),
        "model": model,
        "problem": None,
    }


async def read_voice(db: Any, automation: Mapping[str, Any]) -> dict[str, Any]:
    """What a read of a live automation says of its voice: ``voice_if_none``, and
    ``voice_warnings`` when its next talk could not be held for want of room, or
    would not have the model its voice names."""
    return {
        "voice_if_none": await voice_if_none(db, automation),
        **voice_warnings(await _warnings(db, automation)),
    }


async def _warnings(db: Any, automation: Mapping[str, Any]) -> list[str | None]:
    connector = await db.get_datasource(str(automation.get("trigger_connector_id")))
    try:
        voice, speaker = await _stored_voice(db, automation, connector or {})
    except Exception:
        # A voice that is gone is a refusal, which the start of a talk tells.
        return []
    if voice is None:
        return []
    label = speaker.label if speaker is not None else EXPERTS_VOICE
    found = [await no_room_for(db, voice.own, voice.instructions, label=label)]
    line_model = line_model_of(connector or {})
    call = another_model_speaks(label, line_model, voice)
    if call is None or (speaker is not None and speaker.default):
        return found
    found.append(call)
    try:
        await check_engine(
            db,
            {"model": voice.model},
            label=label,
            line_model=line_model,
            grants=None,
            from_page=True,
        )
    except VoiceRefused as exc:
        text = str(exc)
        found.append(
            f"A talk from a page cannot have it either: {text[:1].lower()}{text[1:]}"
        )
    return found


async def checked_live_shape(
    db: Any,
    shape: Mapping[str, Any],
    *,
    owner_id: str,
    project_id: str | None,
    connector_id: str,
    expert: str,
    expert_id: str | None,
    config_override: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """The ``job_shape`` to store: a stored voice by its id, which a rename does
    not break. 422 names what cannot run."""
    checked = dict(shape)
    try:
        voice, speaker = await automation_voice(
            db,
            shape,
            owner_id=owner_id,
            project_id=project_id,
            connector=await db.get_datasource(connector_id) or {},
            expert=expert,
            expert_id=expert_id,
            config_override=config_override,
        )
        asked = shape.get(VOICE) or shape.get(VOICE_PROMPT)
        if voice is not None and voice.cut and asked:
            raise too_long(voice, shape.get(VOICE_PROMPT))
    except VoiceRefused as exc:
        raise exc.answer() from None
    except EXPERT_UNAVAILABLE as exc:
        # Without a voice of its own only an expert that is not there is refused:
        # another one may be open to the owner, or a default be set, by then.
        named_one = VOICE in shape or VOICE_PROMPT in shape
        if named_one or isinstance(exc, ExpertUnavailable):
            raise HTTPException(422, str(exc)) from None
        return checked
    if shape.get(VOICE) is not None and speaker is not None:
        checked[VOICE] = speaker.expert_id or shape[VOICE]
    return checked


async def _job_configuration(
    db: Any,
    *,
    owner_id: str,
    project_id: str | None,
    expert: str,
    expert_id: str | None,
    config_override: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """The expert and the override the automation's job would be made with
    (``job_admission_config.prepare_job_admission_config``)."""
    override: dict[str, Any] = {}
    project = await db.get_project(project_id) if project_id else None
    composed = bool((project or {}).get("manifest_composed"))
    if project and not composed:
        override = _object(project.get("default_config_override"))
        override.pop("workspace", None)
    if expert == "worker_base":
        owner = await db.get_user(owner_id) or {}
        selected = await resolve_root_expert(
            db,
            expert_type="worker",
            user_id=owner_id,
            project_id=project_id,
            explicit_expert_id=expert_id,
            is_admin=bool(owner.get("is_admin")),
        )
        expert_id = str(selected.expert["id"])
        if selected.project_override and not composed:
            override = deep_merge_dicts(override, selected.project_override)
    override = deep_merge_dicts(override, dict(config_override or {}))
    # A live job always plans in phases (job_admission.stamp_job_phases).
    return {
        "config_name": expert,
        "expert_id": expert_id,
        "config_override": {**override, PHASES_KEY: True},
    }


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


__all__ = [
    "EXPERT_UNAVAILABLE",
    "VOICE",
    "VOICE_PROMPT",
    "automation_voice",
    "backup_of",
    "checked_live_shape",
    "live_jobs_project",
    "read_voice",
    "refuse_voice_outside_live",
    "voice_if_none",
    "voice_of",
]
