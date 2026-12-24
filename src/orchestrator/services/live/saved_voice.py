"""The check of a live automation's voice when the automation is saved.

It renders the job the automation would start, as its owner, and asks the same
functions the start asks (``admission.usable_voice``, ``settle_voice``): a voice
that is gone, off, restricted or made for another kind of line is refused by its
name, and so are texts that cannot fit together. A voice that breaks later fails
the job of that talk instead.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 step 2.
"""

from __future__ import annotations

import json
from typing import Any, Mapping
from uuid import uuid4

from fastapi import HTTPException

from orchestrator.services.config_overrides import deep_merge_dicts
from orchestrator.services.default_experts import (
    DefaultExpertUnavailable,
    ExpertSelectionError,
    resolve_root_expert,
)
from orchestrator.services.live.admission import (
    line_default_voice,
    line_model_of,
    settle_voice,
    too_long,
    usable_voice,
)
from orchestrator.services.live.instructions import LiveVoiceError
from orchestrator.services.live.voices import VoiceRefused
from shared.job_phases import PHASES_KEY

#: The keys of ``job_shape`` a live automation's voice stands in.
VOICE = "voice"
VOICE_PROMPT = "voice_prompt"


def refuse_voice_outside_live(shape: Mapping[str, Any]) -> None:
    """422 for a scheduled or on-demand automation with a voice."""
    for key in (VOICE, VOICE_PROMPT):
        if key in shape:
            raise HTTPException(
                422,
                f"job_shape.{key} belongs to a live automation, the only one whose "
                "jobs speak",
            )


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
    not break. 422 names what cannot run. An automation that names no voice is
    refused only for its expert's own one; whatever else its job would be
    refused for stays the start's to say, as before."""
    from orchestrator.services.manifest_execution_snapshot import (
        prepare_srw_snapshot,
        srw_snapshot_config,
    )
    from orchestrator.services.model_grants import resolve_model_grants

    connector = await db.get_datasource(connector_id) or {}
    line_model = line_model_of(connector)
    project_ids = [project_id] if project_id else []
    grants = await resolve_model_grants(db, user_id=owner_id, project_ids=project_ids)
    checked, inputs, named = dict(shape), {}, None
    try:
        if shape.get(VOICE) is not None:
            named = await usable_voice(
                db,
                shape[VOICE],
                user_id=owner_id,
                project_id=project_id,
                line_model=line_model,
                grants=grants,
            )
            inputs[VOICE] = named
            checked[VOICE] = named.expert_id or shape[VOICE]
        if shape.get(VOICE_PROMPT):
            inputs[VOICE_PROMPT] = shape[VOICE_PROMPT]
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
            blob, _policy = srw_snapshot_config(
                {"harness_adapter": "srw/v1", **snapshot}
            )
            voice = await settle_voice(
                db,
                blob["agent"],
                named=named,
                line_model=line_model,
                line_voice=await line_default_voice(db, connector),
                grants=grants,
            )
        except LiveVoiceError as exc:
            if not inputs:
                return checked
            raise VoiceRefused(str(exc)) from None
        except (
            HTTPException,
            ExpertSelectionError,
            DefaultExpertUnavailable,
        ) as exc:
            if not inputs:
                return checked
            if isinstance(exc, HTTPException):
                raise
            raise HTTPException(422, str(exc)) from None
        if voice.cut and inputs:
            raise VoiceRefused(too_long(voice))
    except VoiceRefused as exc:
        raise HTTPException(422, str(exc)) from None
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


__all__ = ["VOICE", "VOICE_PROMPT", "checked_live_shape", "refuse_voice_outside_live"]
