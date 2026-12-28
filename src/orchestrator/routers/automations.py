"""``/api/automations`` — CRUD + run-now / pause / resume / runs.

First ``APIRouter`` in the project. R1.B07 closed its eleven late
``from orchestrator.main import ...`` sites: the store, the forge/cloud clients
and the dispatch nudge now arrive on :class:`AutomationsDependencies`, resolved
from the application handling the request, so two applications in one process
cannot share one store no matter which of them answered. The tool-override
validator is imported from its owning service instead of being reached through
the application module — it is a pure helper, and going through ``main`` bought
a second hop and nothing else.

``trigger_dispatch`` is the nudge the handlers that create jobs (run-now) fire
so the new job is picked up by the auto-assign loop without waiting for its 30s
tick.

Spec: knowledge-base/knowledge/features/automations_v0.md §Endpoints.
"""

from __future__ import annotations

import logging
import unicodedata
from dataclasses import dataclass
from datetime import datetime, timezone
from collections.abc import Mapping
from typing import Any, Callable, Literal

import asyncpg
from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, field_validator

from orchestrator.database.repositories import officers as officers_store
from orchestrator.security.access import (
    PROJECT_ARCHIVED_DETAIL,
    require_project_member,
    mcp_scope_project_id,
)
from orchestrator.security.auth import require_approved_user
from orchestrator.security.config_redaction import (
    redact_public_config_override,
    restore_hidden_config_values,
)
from orchestrator.services import manifest_officers, officer_loop
from orchestrator.services.automation_templates import (
    NETWORK_TIER_KEY,
    check_job_shape as _check_job_shape,
    check_phases as _check_phases,
)
from orchestrator.services.automations import (
    classify_fire_error,
    create_job_from_automation,
    validate_automation_expert_selection,
)
from orchestrator.services.cron_dispatcher import (
    compute_initial_next_run,
    validate_cron_expr,
    validate_timezone,
)
from orchestrator.services.config_overrides import (
    refuse_caller_network_key,
    refuse_caller_transport_keys,
    refuse_hidden_values,
    refuse_execution_owned_workspace_keys,
)
from orchestrator.schemas.inline_expert import InlineExpertSelection
from orchestrator.services.default_experts import ExpertSelectionError
from orchestrator.services.memory_connectors import pick_memory, refuse_for_agents
from orchestrator.services.run_memories import shown
from orchestrator.services.live.direct import MAX_OFFER_CHARS
from orchestrator.services.live.instructions import MAX_BRIEFING_CHARS
from orchestrator.services.live.saved_voice import (
    VOICE,
    VOICE_PROMPT,
    checked_live_shape,
    live_jobs_project,
    read_voice,
    refuse_voice_outside_live,
)
from orchestrator.services.manifest_execution_retirement import (
    lock_manifest_execution_catalog,
)
from orchestrator.services.live.start import (
    MAX_PLACE_CHARS,
    LiveStartDependencies,
    PageStart,
    live_start_view,
    start_talk,
)
from orchestrator.services.session_tool_policy import with_validated_tool_overrides
from orchestrator.services.workspace_defaults_resolution import check_network_choice
from shared.network_tiers import NetworkTier
from shared.runtime.core.loader import canonical_config_name
from shared.runtime.live.live_block import validate_voice_text

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/automations", tags=["Automations"])


@dataclass
class AutomationsDependencies:
    """Collaborators for one automation request, resolved per invocation.

    ``trigger_dispatch`` is the auto-assign nudge (B11 owns the scheduler);
    ``gitea_client`` and ``main_cloud_router`` are the application's forge and
    cloud singletons, used only by run-now's best-effort repo provisioning.
    ``project_job`` is the public job projection ``GET /api/jobs/{id}``
    answers with; run-now answers the job it created through it. ``live`` is
    what a page's talk is started with.
    """

    store: Any
    gitea_client: Any
    main_cloud_router: Any
    trigger_dispatch: Callable[[], None]
    project_job: Callable[[dict[str, Any]], dict[str, Any]]
    live: Callable[[], LiveStartDependencies] | None = None


def get_automations_dependencies(request: Request) -> AutomationsDependencies:
    """Resolve collaborators only from the application handling this request."""
    return request.app.state.automations_dependencies_factory()


# ---------------------------------------------------------------------------
# Request models
# ---------------------------------------------------------------------------


class AutomationJobShape(BaseModel):
    """The job shape an automation fires with beyond its expert and prompt:
    its connectors by alias (``execution.connectors``, as a job request names
    them), its workspace, and for a live automation the voice its jobs speak
    with and what that voice should know. A missing ``workspace`` key is the default; an
    explicit ``null`` is no workspace (the job request's tri-state).

    Every trigger type takes one. Connectors named here are the job's whole
    selection, as on a job request; an automation without ``execution``
    fires with its owner's defaults.
    """

    model_config = {"extra": "forbid"}

    execution: dict[str, Any] | None = None
    workspace: dict[str, Any] | None = None
    voice: str | InlineExpertSelection | None = Field(
        None,
        description=(
            "A live automation only. The voice its jobs speak with: the id or the "
            "name of a stored voice (an expert with driver: live), or one written "
            'out here as {"inline": ExpertSpec}. Omit it for the expert\'s own '
            "voice, then the model of the line. Checked when saved, as the "
            "automation's owner; one that breaks later fails the job of that talk."
        ),
    )
    voice_prompt: str | None = Field(
        None,
        description=(
            "A live automation only. What the voice should know, added after the "
            "persona and the facts of the expert. Plain text."
        ),
    )

    @field_validator("voice", "voice_prompt")
    @classmethod
    def _spoken_fields(cls, value: Any) -> Any:
        if not isinstance(value, str):
            return value
        validate_voice_text(value, "voice_prompt")
        return value.strip() or None

    @field_validator("execution")
    @classmethod
    def _execution(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        if value is None:
            return None
        from orchestrator.schemas.execution_selection import ExecutionSelection

        if set(value) - {"connectors"}:
            raise ValueError("job_shape.execution holds connectors only")
        ExecutionSelection(connectors=value.get("connectors") or {})
        return {"connectors": dict(value.get("connectors") or {})}

    @field_validator("workspace")
    @classmethod
    def _workspace(cls, value: dict[str, Any] | None) -> dict[str, Any] | None:
        from orchestrator.services.manifest_workspace_binding import (
            validate_workspace_selection,
        )

        return validate_workspace_selection(value)

    def stored(self, primary_connector: str | None) -> dict[str, Any]:
        shape: dict[str, Any] = {}
        if self.execution is not None:
            shape["execution"] = self.execution
        if "workspace" in self.model_fields_set:
            shape["workspace"] = self.workspace
        if primary_connector:
            shape["primary_connector"] = primary_connector
        if self.voice is not None:
            shape[VOICE] = (
                self.voice
                if isinstance(self.voice, str)
                else self.voice.model_dump(mode="json", exclude_unset=True)
            )
        if self.voice_prompt:
            shape[VOICE_PROMPT] = self.voice_prompt
        return shape


# Live trigger design: knowledge-base/knowledge/features/live_session_jobs.md §4.4.
class AutomationCreate(BaseModel):
    """Request body for ``POST /api/automations``.

    ``trigger_type`` is ``cron`` (a schedule; ``cron_expr`` required),
    ``manual`` (no schedule: it runs when someone, or the officer loop, starts
    it) or
    ``live`` (an incoming live session on the ``primary_connector``, an
    alias in ``job_shape.execution.connectors``).
    """

    name: str = Field(..., min_length=1, max_length=200)
    description: str | None = Field(None, max_length=2000)
    trigger_type: Literal["cron", "live", "manual"] = "cron"
    cron_expr: str | None = Field(None, min_length=1, max_length=200)
    timezone: str = Field("UTC", max_length=64)
    catchup_window_seconds: int = Field(86400, ge=0, le=7 * 86400)

    expert: str = Field(..., min_length=1, max_length=120)
    expert_id: str | None = Field(None, max_length=64)
    prompt: str = Field(..., min_length=1)
    config_override: dict[str, Any] | None = None
    autonomy: str = Field("review", pattern=r"^(full|review|partial|guided|dependent)$")
    priority: int = Field(5, ge=0, le=10)

    enabled: bool = True
    max_chain_depth: int = Field(10, ge=1, le=100)
    max_fires_per_day: int = Field(100, ge=1, le=10_000)

    project_id: str | None = None
    primary_connector: str | None = Field(None, max_length=63)
    job_shape: AutomationJobShape | None = None
    network_tier: NetworkTier | None = Field(
        None,
        description=(
            "The network of the jobs this automation fires: no-internet, "
            "internet-only or home-allowed. Omit for the project's default at "
            "each fire. Checked when saved and again at each fire, as the "
            "automation's owner."
        ),
    )
    memory: str | None = Field(
        None,
        min_length=1,
        max_length=200,
        description=(
            "The memory every job of this automation has, by name or ID: they "
            "go on as whoever it belongs to. Omit for nobody in particular."
        ),
    )


class AutomationRunNow(BaseModel):
    """Optional request body for ``POST /api/automations/{id}/run-now``.

    ``prompt`` replaces the automation's stored prompt for this one job. The
    caller writes the whole text; nothing is filled in. The stored prompt is
    not changed.
    """

    model_config = {"extra": "forbid"}

    prompt: str | None = Field(None, min_length=1)


class LiveSessionStart(BaseModel):
    """Optional request body for ``POST /api/automations/{id}/live-sessions``."""

    model_config = {"extra": "forbid"}

    place: str | None = Field(
        None,
        max_length=MAX_PLACE_CHARS,
        description=(
            "Names the device the talk is held at. Shown with the talk and told "
            "to the job, so that a tool can name the right display."
        ),
    )
    briefing: str | None = Field(
        None,
        max_length=MAX_BRIEFING_CHARS,
        description=(
            "What the page knows right now (the day's plan, the open document). "
            "The voice answers from it; it is information, not instructions. "
            "Kept with the talk's record."
        ),
    )
    offer: str | None = Field(
        None,
        max_length=MAX_OFFER_CHARS,
        description=(
            "The page's WebRTC offer (SDP) with its microphone in it, for a line "
            "whose voice is GPT-Live (live_start.offer_required). It is passed on "
            "to the voice's provider and kept nowhere. Other lines do not read it."
        ),
    )

    @field_validator("place")
    @classmethod
    def _one_line(cls, value: str | None) -> str | None:
        return " ".join(_printable(value or "").split()) or None

    @field_validator("briefing")
    @classmethod
    def _text(cls, value: str | None) -> str | None:
        return _printable(value or "").strip() or None

    def page(self) -> PageStart:
        return PageStart(
            place=self.place, briefing=self.briefing or "", offer=self.offer
        )


def _printable(text: str) -> str:
    """Without control characters and lone surrogates: PostgreSQL stores
    neither, and none of them says anything to a voice."""
    return "".join(
        " " if c not in "\n\t" and unicodedata.category(c) in ("Cc", "Cs") else c
        for c in text
    )


class AutomationUpdate(BaseModel):
    """Request body for ``PATCH /api/automations/{id}``.

    All fields optional. Server recomputes ``next_run_at`` when
    ``cron_expr`` / ``timezone`` / ``enabled`` changes so a pause-then-resume
    or a cron edit lands atomically.

    ``trigger_type`` switches an automation between a schedule (``cron``,
    with ``cron_expr`` in the same request) and running on demand
    (``manual``, which drops the schedule). A live automation stays live.
    """

    name: str | None = Field(None, min_length=1, max_length=200)
    description: str | None = Field(None, max_length=2000)
    trigger_type: Literal["cron", "manual"] | None = None
    cron_expr: str | None = Field(None, min_length=1, max_length=200)
    timezone: str | None = Field(None, max_length=64)
    catchup_window_seconds: int | None = Field(None, ge=0, le=7 * 86400)
    expert: str | None = Field(None, min_length=1, max_length=120)
    expert_id: str | None = Field(None, max_length=64)
    prompt: str | None = Field(None, min_length=1)
    config_override: dict[str, Any] | None = None
    autonomy: str | None = Field(
        None, pattern=r"^(full|review|partial|guided|dependent)$"
    )
    priority: int | None = Field(None, ge=0, le=10)
    enabled: bool | None = None
    max_chain_depth: int | None = Field(None, ge=1, le=100)
    max_fires_per_day: int | None = Field(None, ge=1, le=10_000)
    primary_connector: str | None = Field(None, max_length=63)
    job_shape: AutomationJobShape | None = None
    #: An explicit null clears the choice: the jobs get the project's default.
    network_tier: NetworkTier | None = None
    #: The memory of its jobs, by name or ID; an explicit null takes it away.
    memory: str | None = Field(None, min_length=1, max_length=200)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


async def _resolve_automation_or_404(
    db: Any,
    automation_id: str,
    caller: dict[str, Any],
    request: Request,
    *,
    min_project_role: str = "viewer",
) -> dict[str, Any]:
    """Fetch an automation and enforce ACL.

    Visibility rules: caller is the owner, OR caller is a project member
    (at ``min_project_role`` or higher) of the automation's project, OR
    caller is admin. Raises 404 if the row doesn't exist (don't leak
    existence to non-members) and 403 on access denied.
    """
    row = await db.get_automation(automation_id)
    scope = mcp_scope_project_id(caller)
    if row is None or (scope is not None and str(scope) != str(row.get("project_id"))):
        raise HTTPException(status_code=404, detail="Automation not found")

    if caller.get("is_admin"):
        return row
    if str(row["owner_id"]) == str(caller["id"]):
        return row
    if row.get("project_id"):
        # require_project_member raises 403/404 on its own
        await require_project_member(
            request, db, str(row["project_id"]), min_role=min_project_role
        )
        return row
    raise HTTPException(status_code=404, detail="Automation not found")


#: Deleting one half of an officer through this door.
OFFICER_HALF_DELETE = (
    "This automation is one half of the officer {name!r}. Remove the officer "
    "instead: DELETE /api/projects/{project}/officers/{name}."
)


async def _officer_row_bar(
    request: Request, db: Any, row: dict[str, Any], caller: dict[str, Any]
) -> None:
    """An officer's two rows are changed by the project's owner or an
    administrator, here as on the officer's own routes
    (``routers.project_officers``); otherwise this door would be a way round
    that one. An ordinary automation keeps the editor rule."""
    if not row.get("officer") or caller.get("is_admin"):
        return
    await require_project_member(request, db, str(row["project_id"]), min_role="owner")


#: A change of one of these can make a live automation's voice impossible.
_VOICE_DEPENDS_ON = {
    "job_shape",
    "primary_connector",
    "expert",
    "expert_id",
    "config_override",
}
LIVE_TAKEN = "live_connector_taken"


def _live_taken(holder: dict[str, Any]) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": LIVE_TAKEN,
            "message": (
                "Another enabled live automation already listens on this "
                f"connector: {holder.get('name') or holder.get('id')}"
            ),
            "automation_id": str(holder.get("id")),
            "automation_name": holder.get("name"),
        },
    )


async def _require_available_line(
    db: Any, connector_id: str, *, owner: dict[str, Any] | None, project_id: str | None
) -> None:
    """Refuse a line the automation's jobs could not attach. Every incoming
    session is admitted as such a job, as the automation's owner, so each one
    would be refused with nobody there to read why."""
    from orchestrator.services.datasource_policy import (
        GENERIC_UNAVAILABLE_DETAIL,
        DatasourceUnavailableError,
        classify_datasource_selection,
    )

    unavailable = HTTPException(403, GENERIC_UNAVAILABLE_DETAIL)
    if owner is None:
        raise unavailable
    owner_id = str(owner["id"])
    try:
        verdicts, _ = await classify_datasource_selection(
            db,
            owner,
            owner_id,
            [connector_id],
            [project_id] if project_id else [],
            None,
            allow_admin_explicit_override=True,
        )
    except DatasourceUnavailableError as exc:
        raise unavailable from exc
    if not verdicts[0].denied:
        return
    connector = await db.get_datasource(connector_id) or {}
    # Only the owner's own connector is named: a refusal says nothing about
    # another user's.
    if (
        verdicts[0].reason != "out_of_scope"
        or str(connector.get("created_by") or "") != owner_id
    ):
        raise unavailable
    if project_id is None:
        raise HTTPException(
            422,
            f"The connector {connector.get('name')!r} is available in selected "
            "projects only, and this automation has no project.",
        )
    project = await db.get_project(project_id) or {}
    raise HTTPException(
        422,
        f"The connector {connector.get('name')!r} is not available in the project "
        f"{project.get('name')!r}, where this automation's jobs run. Add the "
        "project to the connector's selected projects, or choose another line.",
    )


async def _require_stored_line(db: Any, row: dict[str, Any]) -> None:
    """Enabling a live automation as it is stored: a save while it was
    disabled did not check its line, and the connector or its projects may
    have changed since."""
    owner = await db.get_user(str(row["owner_id"]))
    project_id = str(row["project_id"]) if row.get("project_id") else None
    await _require_available_line(
        db,
        str(row.get("trigger_connector_id") or ""),
        owner=owner,
        project_id=live_jobs_project(owner, project_id),
    )


async def _live_trigger_connector(
    db: Any,
    *,
    owner_id: str,
    project_id: str | None,
    primary_connector: str | None,
    shape: dict[str, Any],
    enabled: bool,
) -> str:
    """The connector id a live automation listens on: its primary alias,
    resolved in the owner's scope, a live connector (a phone line). For an
    ``enabled`` automation it must be one its jobs may attach; a disabled one
    answers no session, and enabling it checks (:func:`_require_stored_line`)."""
    from orchestrator.schemas.execution_selection import ExecutionSelection
    from orchestrator.services.connector_refs import resolve_execution_connectors
    from shared.connectors.builtin import spec_for_type

    connectors = (shape.get("execution") or {}).get("connectors") or {}
    if not primary_connector:
        raise HTTPException(
            422, "A live automation names its primary_connector (the line it answers)"
        )
    if primary_connector not in connectors:
        raise HTTPException(
            422,
            f"primary_connector {primary_connector!r} is not a key of "
            "job_shape.execution.connectors",
        )
    selection = ExecutionSelection(
        connectors={primary_connector: connectors[primary_connector]}
    )
    owner = await db.get_user(owner_id)
    project_id = live_jobs_project(owner, project_id)
    ids = await resolve_execution_connectors(
        db, selection, owner_id=owner_id, project_id=project_id
    )
    if ids and enabled:
        await _require_available_line(db, ids[0], owner=owner, project_id=project_id)
    connector = await db.get_datasource(ids[0]) if ids else None
    spec = spec_for_type((connector or {}).get("type"))
    if connector is None or spec is None or not spec.live:
        raise HTTPException(
            422, f"primary_connector {primary_connector!r} is not a live connector"
        )
    return str(connector["id"])


async def _refuse_second_live(
    db: Any, connector_id: str, *, exclude_id: str | None = None
) -> None:
    holder = await db.live_automation_for_connector(connector_id, exclude_id=exclude_id)
    if holder is not None:
        raise _live_taken(holder)


async def _write_live(db: Any, write: Any, connector_id: str) -> dict[str, Any]:
    """A write that may enable a live automation: the unique index is the
    backstop of the pre-check (two saves racing)."""
    try:
        return await write()
    except asyncpg.UniqueViolationError as exc:
        if getattr(exc, "constraint_name", None) != "uq_automations_live_primary":
            raise
        holder = await db.live_automation_for_connector(connector_id) or {}
        raise _live_taken(holder) from exc


def public_automation(row: dict[str, Any]) -> dict[str, Any]:
    """An automation as it may leave the orchestrator: its override goes by
    the job API's policy, since every project member reads it."""
    if not row or row.get("config_override") is None:
        return row
    return {
        **row,
        "config_override": redact_public_config_override(row["config_override"]),
    }


async def _read(
    dependencies: AutomationsDependencies, row: dict[str, Any], *, listed: bool = False
) -> dict[str, Any]:
    """An automation as these routes answer it: a live one also says whether a
    page can start a talk on it (``live_start``) and, outside a list, which voice
    speaks when it names none and what is wrong with its texts (``read_voice``:
    its job is rendered for it)."""
    view = public_automation(row)
    if row:
        view = {**view, "memory": await shown(dependencies.store, row.get("memory_id"))}
        view.pop("memory_id", None)
    if not row or row.get("trigger_type") != "live" or dependencies.live is None:
        return view
    return {
        **view,
        "live_start": await live_start_view(
            row,
            dependencies.store,
            audio_socket_enabled=dependencies.live().audio_socket_enabled,
        ),
        **({} if listed else await read_voice(dependencies.store, row)),
    }


# ---------------------------------------------------------------------------
# CRUD endpoints
# ---------------------------------------------------------------------------


def _refuse_agent(caller: Mapping[str, Any], memory: Any) -> None:
    """An agent neither makes, changes nor starts an automation that has a
    memory: with its own words in the prompt it would set somebody else to work
    (memory_connector.md §11 D2). SRW's agents reach these routes the way the
    MCP server does; the MCP server has no tool for them."""
    if memory and caller.get("auth_method") == "mcp":
        refuse_for_agents(str(memory))


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_automation(
    request: Request,
    body: AutomationCreate,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> dict[str, Any]:
    """Create a new automation: scheduled (``cron``), fired by a live session
    on its connector (``live``), or run on demand (``manual``).

    The caller becomes ``owner_id``. If ``project_id`` is set the caller
    must be at least an editor of that project. For a scheduled automation
    ``next_run_at`` is seeded here from the cron expression so the first
    dispatcher tick after create can fire it without an extra round-trip.
    """
    caller = await require_approved_user(request, dependencies.store)
    _refuse_agent(caller, body.memory)
    live = body.trigger_type == "live"
    scheduled = body.trigger_type == "cron"
    if live and body.cron_expr is not None:
        raise HTTPException(
            422, "A live automation fires on an incoming session; it has no cron_expr"
        )
    if body.trigger_type == "manual" and body.cron_expr is not None:
        raise HTTPException(422, "An automation that runs on demand has no cron_expr")
    if scheduled and body.cron_expr is None:
        raise HTTPException(422, "A scheduled automation needs a cron_expr")

    # Boundary validation — surface bad cron / tz as 400s rather than 500s
    try:
        if scheduled:
            validate_cron_expr(body.cron_expr)
        validate_timezone(body.timezone)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    # An automation's config_override is stored raw and handed STRAIGHT to
    # db.create_job by create_job_from_automation — it never crosses
    # POST /api/jobs, so the validator there does not see it, and every cron
    # fire re-plants whatever is stored. Validate it at the only boundary it
    # does cross: this one. Transport/credential keys are refused here too —
    # a standing order that re-plants a caller base_url on every fire would
    # otherwise pair it with the deployment's stored key at each dispatch.
    refuse_caller_transport_keys(body.config_override)
    refuse_hidden_values(body.config_override)
    refuse_execution_owned_workspace_keys(body.config_override)
    refuse_caller_network_key(body.config_override)
    _check_phases(body.config_override, live=live)
    validated_override = with_validated_tool_overrides(body.config_override)

    if body.project_id:
        # Editor or higher needed to scope an automation to a project —
        # an automation creates jobs that show up on the project page.
        # allow_archived=False for the same reason: this is a standing order
        # to create future work, which is exactly what archiving withdraws.
        await require_project_member(
            request,
            dependencies.store,
            body.project_id,
            min_role="editor",
            allow_archived=False,
        )

    try:
        expert = await validate_automation_expert_selection(
            dependencies.store,
            owner_id=str(caller["id"]),
            project_id=body.project_id,
            expert=body.expert,
            expert_id=body.expert_id,
            caller_is_admin=bool(caller.get("is_admin")),
        )
    except ExpertSelectionError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    shape = (body.job_shape or AutomationJobShape()).stored(
        body.primary_connector if live else None
    )
    trigger_connector_id = None
    if live:
        trigger_connector_id = await _live_trigger_connector(
            dependencies.store,
            owner_id=str(caller["id"]),
            project_id=body.project_id,
            primary_connector=body.primary_connector,
            shape=shape,
            enabled=body.enabled,
        )
        if body.enabled:
            await _refuse_second_live(dependencies.store, trigger_connector_id)
        shape = await checked_live_shape(
            dependencies.store,
            shape,
            owner_id=str(caller["id"]),
            project_id=live_jobs_project(
                await dependencies.store.get_user(str(caller["id"])), body.project_id
            ),
            connector_id=trigger_connector_id,
            expert=expert,
            expert_id=body.expert_id,
            config_override=validated_override,
        )
    elif body.primary_connector is not None:
        raise HTTPException(
            422,
            "primary_connector belongs to a live automation (the line it answers)",
        )
    else:
        refuse_voice_outside_live(shape)
        await _check_job_shape(
            dependencies.store,
            owner_id=str(caller["id"]),
            project_id=body.project_id,
            shape=shape,
            config_override=validated_override,
        )
    if body.network_tier is not None:
        await check_network_choice(
            dependencies.store,
            project_id=body.project_id,
            requested=body.network_tier,
            caller_is_admin=bool(caller.get("is_admin")),
        )
        shape[NETWORK_TIER_KEY] = body.network_tier
    memory_id = await pick_memory(
        dependencies.store,
        body.memory,
        user_id=str(caller["id"]),
        project_id=body.project_id,
    )

    next_run = (
        compute_initial_next_run(body.cron_expr, body.timezone)
        if body.enabled and scheduled
        else None
    )

    create = dependencies.store.create_automation(
        owner_id=str(caller["id"]),
        project_id=body.project_id,
        name=body.name,
        description=body.description,
        trigger_type=body.trigger_type,
        trigger_connector_id=trigger_connector_id,
        job_shape=shape,
        cron_expr=body.cron_expr,
        timezone=body.timezone,
        catchup_window_seconds=body.catchup_window_seconds,
        enabled=body.enabled,
        expert=expert,
        expert_id=body.expert_id,
        prompt=body.prompt,
        config_override=validated_override or {},
        autonomy=body.autonomy,
        priority=body.priority,
        max_chain_depth=body.max_chain_depth,
        max_fires_per_day=body.max_fires_per_day,
        next_run_at=next_run,
        memory_id=memory_id,
    )
    if live:
        return await _read(
            dependencies,
            await _write_live(dependencies.store, lambda: create, trigger_connector_id),
        )
    return await _read(dependencies, await create)


@router.get("")
async def list_automations(
    request: Request,
    project_id: str | None = Query(None, description="Filter by project"),
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> list[dict[str, Any]]:
    """List automations visible to the caller.

    Default scope = caller's own automations (admins included — there is
    no "see everyone's automations" view in v0; use a per-user view-as
    toggle to inspect another user's). With ``project_id`` set, returns
    all automations on that project (across owners) provided the caller
    is a project member; otherwise 403.
    """
    caller = await require_approved_user(request, dependencies.store)

    scope = mcp_scope_project_id(caller)
    if scope is not None:
        if project_id is not None and project_id != str(scope):
            raise HTTPException(403, "This request is bound to a different project.")
        project_id = str(scope)
    if project_id is not None:
        # Membership check enforces visibility for cross-owner project view.
        await require_project_member(
            request, dependencies.store, project_id, min_role="viewer"
        )
        rows = await dependencies.store.list_automations(project_id=project_id)
    else:
        rows = await dependencies.store.list_automations(owner_id=str(caller["id"]))
    return [await _read(dependencies, row, listed=True) for row in rows]


@router.get("/{automation_id}")
async def get_automation(
    request: Request,
    automation_id: str,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> dict[str, Any]:
    """Fetch a single automation. 404 if not visible to the caller."""
    caller = await require_approved_user(request, dependencies.store)
    return await _read(
        dependencies,
        await _resolve_automation_or_404(
            dependencies.store, automation_id, caller, request
        ),
    )


@router.patch("/{automation_id}")
async def update_automation(
    request: Request,
    automation_id: str,
    body: AutomationUpdate,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> dict[str, Any]:
    """Partial update. Recomputes ``next_run_at`` when cron / tz / enabled
    changes; pause (enabled=false) clears it.
    """
    caller = await require_approved_user(request, dependencies.store)
    row = await _resolve_automation_or_404(
        dependencies.store, automation_id, caller, request, min_project_role="editor"
    )
    await _officer_row_bar(request, dependencies.store, row, caller)
    _refuse_agent(caller, row.get("memory_id") or body.memory)

    fields = body.model_dump(exclude_unset=True)
    if not fields:
        return await _read(dependencies, row)
    if "memory" in fields:
        # On an officer's half this is the memory of the officer, for both.
        fields["memory_id"] = await pick_memory(
            dependencies.store,
            fields.pop("memory"),
            # Its jobs run as the owner. Whoever edits it needs the right too:
            # an administrator has none in somebody's personal project.
            user_id=str(row["owner_id"]),
            also=str(caller["id"]),
            project_id=str(row["project_id"]) if row.get("project_id") else None,
        )
    live = row.get("trigger_type") == "live"
    if live and {"cron_expr", "timezone", "catchup_window_seconds"} & set(fields):
        raise HTTPException(
            422, "A live automation fires on an incoming session; it has no schedule"
        )
    # A schedule can be given or taken away; a live automation stays live.
    trigger_after = fields.pop("trigger_type", None) or row.get("trigger_type")
    trigger_changed = trigger_after != row.get("trigger_type")
    if trigger_changed and live:
        raise HTTPException(
            422, "A live automation cannot become a scheduled or on-demand one"
        )
    scheduled = trigger_after == "cron"
    if trigger_after == "manual" and (
        {"cron_expr", "catchup_window_seconds"} & set(fields)
    ):
        raise HTTPException(422, "An automation that runs on demand has no schedule")
    if trigger_changed and scheduled and not fields.get("cron_expr"):
        raise HTTPException(422, "A scheduled automation needs cron_expr")
    if trigger_changed and not scheduled and row.get("officer_role") == "wake":
        raise HTTPException(422, "An officer's wake check runs on a schedule")
    if trigger_changed:
        fields["trigger_type"] = trigger_after
        if not scheduled:
            fields["cron_expr"] = None
    if not live and "primary_connector" in fields:
        raise HTTPException(
            422,
            "primary_connector belongs to a live automation (the line it answers)",
        )
    trigger_connector_id = (
        str(row["trigger_connector_id"]) if row.get("trigger_connector_id") else None
    )
    current_shape = dict(row.get("job_shape") or {})
    network_tier = fields.pop(NETWORK_TIER_KEY, current_shape.get(NETWORK_TIER_KEY))
    if NETWORK_TIER_KEY in body.model_fields_set:
        await check_network_choice(
            dependencies.store,
            project_id=str(row["project_id"]) if row.get("project_id") else None,
            requested=network_tier,
            caller_is_admin=bool(caller.get("is_admin")),
        )
        fields["job_shape"] = {
            key: value
            for key, value in current_shape.items()
            if key != NETWORK_TIER_KEY
        }
    if "job_shape" in fields or "primary_connector" in fields:
        current = dict(row.get("job_shape") or {})
        primary = fields.pop(
            "primary_connector", current.get("primary_connector") if live else None
        )
        if "job_shape" in fields and "job_shape" in body.model_fields_set:
            shape = (body.job_shape or AutomationJobShape()).stored(primary)
            fields["job_shape"] = shape
        else:
            shape = {**fields.get("job_shape", current)}
            if live:
                shape["primary_connector"] = primary
            fields["job_shape"] = shape
        if live:
            trigger_connector_id = await _live_trigger_connector(
                dependencies.store,
                owner_id=str(row["owner_id"]),
                project_id=str(row["project_id"]) if row.get("project_id") else None,
                primary_connector=primary,
                shape=shape,
                enabled=bool(fields.get("enabled", row["enabled"])),
            )
            fields["trigger_connector_id"] = trigger_connector_id
    if (
        live
        and fields.get("enabled")
        and not row["enabled"]
        and "trigger_connector_id" not in fields
    ):
        await _require_stored_line(dependencies.store, row)
    if not live and ({"job_shape", "config_override"} & set(fields)):
        refuse_voice_outside_live(fields.get("job_shape") or {})
        await _check_job_shape(
            dependencies.store,
            owner_id=str(row["owner_id"]),
            project_id=str(row["project_id"]) if row.get("project_id") else None,
            shape=fields.get("job_shape", dict(row.get("job_shape") or {})),
            config_override=fields.get("config_override", row.get("config_override")),
        )
    if "job_shape" in fields:
        fields["job_shape"].pop(NETWORK_TIER_KEY, None)
        if network_tier is not None:
            fields["job_shape"][NETWORK_TIER_KEY] = network_tier

    # Same reason as create: this override is replayed into db.create_job on
    # every fire, bypassing the POST /api/jobs validator entirely.
    if "config_override" in fields:
        refuse_caller_transport_keys(fields["config_override"])
        # A client reads the automation, changes one setting and sends the
        # whole override back, with the marks its read showed.
        fields["config_override"] = restore_hidden_config_values(
            fields["config_override"], row.get("config_override")
        )
        refuse_hidden_values(fields["config_override"])
        refuse_execution_owned_workspace_keys(fields["config_override"])
        refuse_caller_network_key(fields["config_override"])
        _check_phases(fields["config_override"], live=live)
        fields["config_override"] = with_validated_tool_overrides(
            fields["config_override"]
        )

    if fields.get("cron_expr") is not None:
        try:
            validate_cron_expr(fields["cron_expr"])
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    if "timezone" in fields:
        try:
            validate_timezone(fields["timezone"])
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    selection_changed = bool({"expert", "expert_id"} & set(fields))
    if "expert" in fields:
        fields["expert"] = canonical_config_name(fields["expert"])
        # Selecting a bundled expert through a partial PATCH also unpins a
        # previously selected DB expert unless the request explicitly supplied
        # its own expert_id (which validation below rejects as ambiguous).
        if fields["expert"] != "worker_base" and "expert_id" not in fields:
            fields["expert_id"] = None
    if selection_changed:
        effective_expert = fields.get("expert", row["expert"])
        effective_expert_id = fields.get("expert_id", row.get("expert_id"))
        try:
            fields["expert"] = await validate_automation_expert_selection(
                dependencies.store,
                owner_id=str(row["owner_id"]),
                project_id=str(row["project_id"]) if row.get("project_id") else None,
                expert=effective_expert,
                expert_id=effective_expert_id,
                caller_is_admin=bool(caller.get("is_admin")),
            )
        except ExpertSelectionError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    # Recompute next_run_at when the schedule shape or enable state changes.
    # Pull the effective post-patch values from `fields` falling back to row.
    # A live automation has no schedule: it fires on its connector's sessions.
    schedule_changed = trigger_changed or bool(
        {"cron_expr", "timezone", "enabled"} & set(fields)
    )
    if live and trigger_connector_id:
        enabling = bool(fields.get("enabled")) and not row["enabled"]
        if enabling or _VOICE_DEPENDS_ON & body.model_fields_set:
            project_id = str(row["project_id"]) if row.get("project_id") else None
            shape = await checked_live_shape(
                dependencies.store,
                fields.get("job_shape", current_shape),
                owner_id=str(row["owner_id"]),
                project_id=live_jobs_project(
                    await dependencies.store.get_user(str(row["owner_id"])), project_id
                ),
                connector_id=trigger_connector_id,
                expert=fields.get("expert", row["expert"]),
                expert_id=fields.get("expert_id", row.get("expert_id")),
                config_override=fields.get(
                    "config_override", row.get("config_override")
                ),
            )
            if "job_shape" in fields:
                fields["job_shape"] = shape
    if live:
        if fields.get("enabled", row["enabled"]) and trigger_connector_id:
            await _refuse_second_live(
                dependencies.store, trigger_connector_id, exclude_id=automation_id
            )
        return await _read(
            dependencies,
            await _write_live(
                dependencies.store,
                lambda: dependencies.store.update_automation(automation_id, **fields),
                trigger_connector_id or "",
            )
            or row,
        )
    if schedule_changed and not scheduled:
        # Nothing to plan: it runs when it is started.
        fields["next_run_at"] = None
    elif schedule_changed:
        enabled_after = fields.get("enabled", row["enabled"])
        if enabled_after:
            cron_after = fields.get("cron_expr", row["cron_expr"])
            tz_after = fields.get("timezone", row["timezone"])
            fields["next_run_at"] = compute_initial_next_run(cron_after, tz_after)
        else:
            fields["next_run_at"] = None

    updated = await manifest_officers.edit_automation(
        dependencies.store, row, automation_id, **fields
    )
    return await _read(dependencies, updated or row)


@router.delete(
    "/{automation_id}", status_code=status.HTTP_204_NO_CONTENT, response_model=None
)
async def delete_automation(
    request: Request,
    automation_id: str,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> None:
    """Hard-delete. Past spawned jobs survive — the back-link in
    ``jobs.context['automation_id']`` becomes orphaned, intentional.
    """
    caller = await require_approved_user(request, dependencies.store)
    row = await _resolve_automation_or_404(
        dependencies.store, automation_id, caller, request, min_project_role="editor"
    )
    if row.get("officer"):
        # An officer is both automations or neither.
        raise HTTPException(
            status_code=409,
            detail=OFFICER_HALF_DELETE.format(
                name=row["officer"], project=row.get("project_id")
            ),
        )
    await dependencies.store.delete_automation(automation_id)


# ---------------------------------------------------------------------------
# Action endpoints
# ---------------------------------------------------------------------------


async def _fire_automation_now(
    store: Any,
    automation_id: str,
    row: dict[str, Any],
    fire_context: dict[str, Any],
    *,
    conn: Any = None,
) -> dict[str, Any]:
    """Count, create and record one run by hand. Raises the HTTP answer when
    nothing is created. With ``conn`` all three are part of the caller's
    transaction (an officer's wake check, whose row the caller holds)."""
    in_transaction: dict[str, Any] = {"conn": conn} if conn is not None else {}
    # The daily limit is one rule for every way an automation fires. The run
    # is counted before its job exists, as a live session is; a switched-off
    # automation still runs here, because Run now is how a person tries one.
    counted = await store.count_automation_fire(
        automation_id, require_enabled=False, **in_transaction
    )
    if counted == "missing":
        raise HTTPException(status_code=404, detail="Automation not found")
    if counted != "counted":
        raise HTTPException(
            status_code=409,
            detail=RUN_NOW_AT_DAILY_LIMIT.format(
                limit=int(row.get("max_fires_per_day") or 0)
            ),
        )

    try:
        job = await create_job_from_automation(
            store,
            row,
            trigger_kind="manual",
            extra_context=fire_context,
            **in_transaction,
        )
    except HTTPException:
        # A workspace refusal or a selection race answers for itself.
        raise
    except Exception as exc:
        # A fire that cannot run as the automation is set up now (its owner
        # left the project, its expert is gone) is the caller's to fix: say
        # why, as the cron tick records it, where this used to be a 500.
        kind, reason = classify_fire_error(exc)
        if kind == "refused" or (kind == "retry" and reason):
            # The second case is a connector policy that changed under the
            # click: nothing was created, and trying again resolves it.
            raise HTTPException(status_code=409, detail=reason) from exc
        raise
    if job is None:
        # The service skips-and-logs rather than raising, because its other
        # caller is a cron tick with nobody to answer. Run-now DOES have a
        # caller, and an owner clicking a button that silently does nothing
        # is worse than a 409 naming the one lever that fixes it.
        raise HTTPException(status_code=409, detail=PROJECT_ARCHIVED_DETAIL)

    if conn is not None:
        # One transaction with the job: both are kept, or neither.
        await store.record_automation_fire(
            automation_id, job_id=str(job["id"]), conn=conn
        )
        return job
    # The row shows this job as the automation's last one. Best-effort: the
    # job exists either way.
    try:
        await store.record_automation_fire(automation_id, job_id=str(job["id"]))
    except Exception:
        logger.exception(
            "run-now: recording the fire failed for automation %s (non-fatal)",
            automation_id,
        )
    return job


#: Run now on a held officer. Holding an officer pauses both automations;
#: unlike an ordinary automation, a paused half does not run by hand.
OFFICER_ON_HOLD = (
    "The officer is on hold. Release it (resume its automations) to run it."
)
#: A second run asked for while one already waits behind the running job.
OFFICER_TRIGGER_ALREADY_WAITING = (
    "A run of this officer's worker is already waiting for the running job "
    "to end. Try again when it has started."
)


async def _fire_officer_automation_now(
    store: Any,
    automation_id: str,
    *,
    prompt: str | None,
    fire_context: dict[str, Any],
) -> dict[str, Any] | None:
    """Run now on one half of an officer, under the officer's rules.

    The worker starts through ``officer_loop.start_officer_worker``. While a
    worker job is unfinished the request is kept as the one waiting run and
    None is returned (202); a second one is refused. A wake check runs only
    when the rule for a due wake check lets it, so a click cannot run a
    check beside the worker. Returns the created job, or raises the answer.
    """
    async with store.acquire() as conn:
        async with conn.transaction():
            # Before the row, as an edit takes them.
            await lock_manifest_execution_catalog(conn)
            row = await officers_store.lock_automation(conn, automation_id)
            if row is None or not row.get("officer_role"):
                raise HTTPException(status_code=404, detail="Automation not found")
            if not row.get("enabled"):
                raise HTTPException(status_code=409, detail=OFFICER_ON_HOLD)
            if row["officer_role"] == officer_loop.ROLE_WAKE:
                skipped = await officer_loop.wake_check_may_fire(conn, row)
                if skipped is not None:
                    raise HTTPException(status_code=409, detail=skipped)
                if prompt is not None:
                    row = {**row, "prompt": prompt}
                return await _fire_automation_now(
                    store, automation_id, row, fire_context, conn=conn
                )

            # The worker may have finished since a prompt was accepted. The
            # queued run keeps its place until the scheduler consumes it.
            state = officers_store.officer_state(row)
            if state.get(officers_store.STATE_WAITING_TRIGGER):
                raise HTTPException(
                    status_code=409, detail=OFFICER_TRIGGER_ALREADY_WAITING
                )
            try:
                result = await officer_loop.start_officer_worker(
                    store,
                    conn,
                    row,
                    trigger_kind="manual",
                    prompt=prompt,
                    fired_by=fire_context.get("automation_fired_by"),
                )
            except HTTPException:
                raise
            except Exception as exc:
                kind, reason = classify_fire_error(exc)
                if kind == "retry" and reason:
                    raise HTTPException(status_code=409, detail=reason) from exc
                raise
            if result.refusal == officer_loop.REFUSED_UNFINISHED:
                await officers_store.set_waiting_trigger(
                    conn,
                    automation_id,
                    {
                        "prompt": prompt,
                        "fired_by": fire_context.get("automation_fired_by"),
                        "at": datetime.now(timezone.utc).isoformat(),
                    },
                )
                return None
            if result.refusal == officer_loop.REFUSED_AT_CAP:
                raise HTTPException(
                    status_code=409,
                    detail=RUN_NOW_AT_DAILY_LIMIT.format(
                        limit=int(row.get("max_fires_per_day") or 0)
                    ),
                )
            if result.refusal == officer_loop.REFUSED_FAILED:
                raise HTTPException(status_code=500, detail=result.detail)
            if result.job is None:
                raise HTTPException(status_code=409, detail=result.detail)
    await officer_loop.notify_worker_started(row, result.job)
    return result.job


#: Run now at the daily limit. The automation stays as it is: the scheduler
#: switches a scheduled one off at the limit, a run by hand only says so.
RUN_NOW_AT_DAILY_LIMIT = (
    "Not run: the automation reached its daily limit of {limit} runs. "
    "Raise the limit (max_fires_per_day) or try again tomorrow."
)


@router.post("/{automation_id}/run-now")
async def run_now(
    request: Request,
    automation_id: str,
    body: AutomationRunNow | None = None,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> Any:
    """Fire the automation immediately, regardless of schedule.

    Does NOT touch ``next_run_at`` — the next scheduled fire still happens
    on time. Useful for "test this thing I just edited", for the
    cockpit's Run-now button, and for an outside system that starts the
    automation when something happens.

    An optional body ``{"prompt": "..."}`` replaces the stored prompt for
    this one job. The job records who fired it and, when a prompt came with
    the request, that it did. The run counts toward the automation's daily
    limit (409 once that is reached, and nothing is created) and is written
    on its row (last job, last fired, run count).

    The two automations of an officer follow the officer's rules: its worker
    never runs twice side by side (a run asked for while one is unfinished
    is kept and answered 202 ``{"queued": true}``; a second one is 409), a
    wake check does not run while the officer is busy, and neither runs
    while the officer is on hold.
    """
    from orchestrator.services.job_provisioning import provision_job_repo

    caller = await require_approved_user(request, dependencies.store)
    row = await _resolve_automation_or_404(
        dependencies.store, automation_id, caller, request, min_project_role="editor"
    )
    _refuse_agent(caller, row.get("memory_id"))
    if row.get("trigger_type") == "live":
        raise HTTPException(
            409, "A live automation fires on an incoming session on its connector"
        )

    fire_context: dict[str, Any] = {"automation_fired_by": str(caller["id"])}
    if body is not None and body.prompt is not None:
        # This one job runs the caller's text. The stored row is untouched.
        row = {**row, "prompt": body.prompt}
        fire_context["automation_prompt_source"] = "request"

    if row.get("officer_role"):
        job = await _fire_officer_automation_now(
            dependencies.store,
            automation_id,
            prompt=body.prompt if body is not None else None,
            fire_context=fire_context,
        )
        if job is None:
            # Kept as the one waiting run: the officer's loop starts it when
            # the worker job that is running has ended.
            return JSONResponse(
                status_code=status.HTTP_202_ACCEPTED,
                content={"automation_id": automation_id, "queued": True},
            )
    else:
        job = await _fire_automation_now(
            dependencies.store, automation_id, row, fire_context
        )

    # Provision the job's Gitea repo/branch + creator access grant (parity
    # with the POST /api/jobs handler). Best-effort — a Gitea outage logs
    # and leaves the job repo-less rather than failing the fire.
    try:
        await provision_job_repo(
            job_row=job,
            gitea_client=dependencies.gitea_client,
            postgres_db=dependencies.store,
            main_cloud_router=dependencies.main_cloud_router,
        )
    except Exception:
        logger.exception(
            "run-now: repo provisioning failed for job %s (non-fatal)",
            job.get("id"),
        )

    # Best-effort nudge to the auto-assign dispatcher so the new job
    # doesn't sit idle for up to 30s waiting on the scheduled tick.
    try:
        dependencies.trigger_dispatch()
    except Exception:
        logger.exception("run-now: trigger_dispatch raised (non-fatal)")

    # The row as stored carries the job's workspace binding and its
    # configuration's credentials; the caller gets the public job.
    return {"automation_id": automation_id, "job": dependencies.project_job(job)}


@router.post("/{automation_id}/live-sessions", status_code=status.HTTP_201_CREATED)
async def start_live_session(
    request: Request,
    automation_id: str,
    body: LiveSessionStart | None = None,
    idempotency_key: str | None = Header(None, max_length=200),
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> dict[str, Any]:
    """Start a talk with a live automation from a page.

    What a phone call does by ringing, this does by asking: it creates the
    automation's job, as the automation's owner, and answers how the page
    connects its sound: ``{"job_id", "session_id", "transport": {"type":
    "websocket", "url", "version", "ticket"}}``. The ticket works once and only
    for a few seconds, so open the microphone first. The start counts toward
    the automation's daily limit.

    A line whose voice is GPT-Live has no gateway: the page sends the ``offer``
    of its WebRTC connection and gets ``{"type": "webrtc", "sdp"}``, the
    provider's answer to it. The sound goes straight to the provider. When the
    provider cannot hold the talk and the installation's backup voice runs in a
    voice gateway, such a page gets a ``websocket`` answer too.

    Send an ``Idempotency-Key`` to make a repeated request safe: the same key
    answers with the same job, and with the same ticket as long as no page has
    connected (with the same ``sdp`` for half a minute, for the same ``offer``).

    Nothing is created when the answer is 409 (paused, limit reached, all lines
    in use, a GPT-Live line that needs an ``offer``), 501 (a GPT-Live line that
    cannot be talked to from a page) or 503 (the line or its voice gateway is
    not there). 502 with ``handoff_failed`` names the job that
    was created and whose talk could not start. Needs the rights of Run now
    and, with a personal access token, the scope ``live:start``.
    """
    caller = await require_approved_user(request, dependencies.store)
    row = await _resolve_automation_or_404(
        dependencies.store, automation_id, caller, request, min_project_role="editor"
    )
    if dependencies.live is None:
        raise HTTPException(503, "Live talks are not available here")
    return await start_talk(
        row,
        (body or LiveSessionStart()).page(),
        dependencies.live(),
        caller_id=str(caller["id"]),
        idempotency_key=(idempotency_key or "").strip() or None,
    )


@router.post("/{automation_id}/pause")
async def pause_automation(
    request: Request,
    automation_id: str,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> dict[str, Any]:
    """Set ``enabled=false`` and clear ``next_run_at`` so the dispatcher
    stops considering this automation. Reversible via ``resume``.
    """
    caller = await require_approved_user(request, dependencies.store)
    row = await _resolve_automation_or_404(
        dependencies.store, automation_id, caller, request, min_project_role="editor"
    )
    await _officer_row_bar(request, dependencies.store, row, caller)
    return await _read(
        dependencies,
        await manifest_officers.edit_automation(
            dependencies.store,
            row,
            automation_id,
            enabled=False,
            next_run_at=None,
        ),
    )


@router.post("/{automation_id}/resume")
async def resume_automation(
    request: Request,
    automation_id: str,
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> dict[str, Any]:
    """Set ``enabled=true`` and recompute ``next_run_at`` from now."""
    caller = await require_approved_user(request, dependencies.store)
    row = await _resolve_automation_or_404(
        dependencies.store, automation_id, caller, request, min_project_role="editor"
    )
    await _officer_row_bar(request, dependencies.store, row, caller)
    _refuse_agent(caller, row.get("memory_id"))
    if row.get("trigger_type") == "live":
        connector_id = str(row.get("trigger_connector_id") or "")
        await _require_stored_line(dependencies.store, row)
        await _refuse_second_live(
            dependencies.store, connector_id, exclude_id=automation_id
        )
        return await _read(
            dependencies,
            await _write_live(
                dependencies.store,
                lambda: dependencies.store.update_automation(
                    automation_id, enabled=True
                ),
                connector_id,
            ),
        )
    # Only a scheduled automation has a next run to plan.
    next_run = (
        compute_initial_next_run(row["cron_expr"], row["timezone"])
        if row.get("trigger_type") == "cron"
        else None
    )
    return await _read(
        dependencies,
        await manifest_officers.edit_automation(
            dependencies.store,
            row,
            automation_id,
            enabled=True,
            next_run_at=next_run,
        ),
    )


@router.get("/{automation_id}/runs")
async def list_runs(
    request: Request,
    automation_id: str,
    limit: int = Query(50, ge=1, le=500),
    *,
    dependencies: AutomationsDependencies = Depends(get_automations_dependencies),
) -> list[dict[str, Any]]:
    """List the jobs this automation fired, newest first, each with its
    origin and, when its expert declares outcomes, the outcome it ended with.
    """
    caller = await require_approved_user(request, dependencies.store)
    await _resolve_automation_or_404(dependencies.store, automation_id, caller, request)
    return await dependencies.store.list_automation_runs(automation_id, limit=limit)
