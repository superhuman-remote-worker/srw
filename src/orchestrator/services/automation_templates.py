"""The checks every stored automation passes, whichever door wrote it.

An automation's expert, ``config_override`` and job shape are stored and
replayed into a job at every fire, without crossing ``POST /api/jobs`` and
its validator. They are therefore checked where they are stored. Two doors
store them: ``/api/automations`` and an officer's set-up
(``services.officer_setup``, whose two halves are automations). Both call
:func:`validated_template`, so the second is never a way round the first.
"""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException

from orchestrator.services.automations import validate_automation_expert_selection
from orchestrator.services.config_overrides import (
    refuse_caller_network_key,
    refuse_caller_transport_keys,
    refuse_hidden_values,
    refuse_execution_owned_workspace_keys,
)
from orchestrator.services.default_experts import ExpertSelectionError
from orchestrator.services.session_tool_policy import with_validated_tool_overrides
from orchestrator.services.workspace_defaults_resolution import check_network_choice
from shared.job_phases import PHASES_KEY, normalize_phases

#: Where an automation keeps its jobs' network: in its job shape, which is
#: what its fires are built from, for every trigger type.
NETWORK_TIER_KEY = "network_tier"


def check_phases(override: dict[str, Any] | None, *, live: bool) -> None:
    """Check whether an automation's jobs plan in phases (``phases`` in its
    ``config_override``): true or false, and never false on a live automation,
    whose jobs start inside a live session. The value is stored normalized, so
    a fire never meets a value admission would refuse; a null value is dropped,
    so the automation's jobs follow their expert."""
    if not override or PHASES_KEY not in override:
        return
    if override[PHASES_KEY] in (None, ""):
        # Null means "what the expert says". Stored, it would delete the
        # expert's own value when the job's configuration is merged.
        del override[PHASES_KEY]
        return
    try:
        phases = normalize_phases(override[PHASES_KEY])
    except ValueError as exc:
        raise HTTPException(422, f"config_override.{exc}") from None
    if live and not phases:
        raise HTTPException(
            422,
            "A live automation starts its jobs inside a live session, and such "
            "a job always plans in phases. Remove phases or set it to true.",
        )
    override[PHASES_KEY] = phases


async def check_job_shape(
    db: Any,
    *,
    owner_id: str,
    project_id: str | None,
    shape: dict[str, Any],
    config_override: dict[str, Any] | None,
) -> None:
    """The connectors and workspace of a scheduled or on-demand automation,
    checked when it is saved: a connector the owner cannot name is a 422 now
    rather than a refused fire later. Each fire resolves and authorizes them
    again as the owner (``services.automations.create_job_from_automation``).
    """
    from orchestrator.schemas.execution_selection import ExecutionSelection
    from orchestrator.services.connector_refs import resolve_execution_connectors

    connectors = (shape.get("execution") or {}).get("connectors")
    if connectors:
        await resolve_execution_connectors(
            db,
            ExecutionSelection(connectors=connectors),
            owner_id=owner_id,
            project_id=project_id,
        )
    legacy = ((config_override or {}).get("workspace") or {}).get("backend")
    if "workspace" in shape and legacy is not None:
        raise HTTPException(
            422,
            "Select the workspace once: job_shape.workspace or "
            "config_override.workspace.backend, not both.",
        )


async def validated_template(
    db: Any,
    *,
    owner_id: str,
    project_id: str | None,
    expert: str,
    expert_id: str | None,
    config_override: dict[str, Any] | None,
    job_shape: dict[str, Any],
    network_tier: Any = None,
    caller_is_admin: bool,
    live: bool = False,
) -> tuple[str, dict[str, Any]]:
    """Check one automation template and return ``(expert, config_override)``
    as they are stored. Raises the HTTP answer for anything it refuses.

    Transport and credential keys, execution-owned workspace keys and a
    caller's network key are refused; ``phases`` and tool overrides are
    normalized; the expert must be one the owner may use in the project; a
    non-live automation's own connectors must resolve for the owner; a
    chosen network must be one the project allows.
    """
    refuse_caller_transport_keys(config_override)
    refuse_hidden_values(config_override)
    refuse_execution_owned_workspace_keys(config_override)
    refuse_caller_network_key(config_override)
    check_phases(config_override, live=live)
    validated = with_validated_tool_overrides(config_override)
    try:
        stored_expert = await validate_automation_expert_selection(
            db,
            owner_id=owner_id,
            project_id=project_id,
            expert=expert,
            expert_id=expert_id,
            caller_is_admin=caller_is_admin,
        )
    except ExpertSelectionError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if not live:
        await check_job_shape(
            db,
            owner_id=owner_id,
            project_id=project_id,
            shape=job_shape,
            config_override=validated,
        )
    if network_tier is not None:
        await check_network_choice(
            db,
            project_id=project_id,
            requested=network_tier,
            caller_is_admin=caller_is_admin,
        )
    return stored_expert, validated or {}
