"""Live session configuration edits and live workspace-tier upgrades.

Extracted verbatim from ``orchestrator.main`` (R1.B06 lane B, census group
``S_CONFIG``). Five route operations share one commit core and one strict
protected-cloud marker; this module owns both so the internal agent PATCH and
the owner-facing PATCH cannot drift apart.

The properties that make these a credential and provisioning boundary move
unchanged:

* **The strict marker never coerces.** ``protected_cloud_mutation_marker``
  deliberately does *not* use ``thread_metadata_object``'s legacy best-effort
  parse: corrupt JSON or list metadata would otherwise become an ordinary row
  and bypass the protected fixed-runtime contract. Malformed is
  ``409 protected_cloud_malformed``, and ``require_unprotected_workspace_upgrade``
  turns a live marker into ``409 protected_cloud_workspace_fixed`` *before* any
  provisioning effect.
* **The commit is serialized and generation-fenced.**
  :func:`apply_thread_config_update` takes
  ``thread_configuration_transaction`` and re-reads the row ``FOR UPDATE``, so a
  mixed before/after selection can never be rendered; a managed runtime must
  additionally present the exact snapshot generation or get
  ``409``. Ordered permission/narration scalars are refused here and must use
  the durable control inbox.
* **Every upgrade authorizes before it provisions.** Both upgrade routes run
  ``enforce_workspace_upgrade_grants`` (the ``vm_workspaces`` kill switch,
  per-user ``can_use_vm`` and the ``vm_workspace`` PDP grant) ahead of any
  effect, and the VM path re-reads under the advisory lock so a concurrent End
  wins cleanly.
* **An unproven VM teardown is a 503, not an "aborted" stamp.** An
  accepted/absent control-plane response is not process-zero for a partitioned
  guest; marking it aborted would hide a credential-capable VM from the
  lifecycle owner and from migration 0189.

:func:`apply_thread_config_update_locked` is the commit core both PATCH routes
share (validate → authorize → enrich → persist → audit). R1.B12 moved it here
verbatim from the application module: its effectful collaborators (connector
authorization and provenance, the datasource tool flip, grant enforcement,
model-credential injection, the audit writer) arrive through
:class:`ThreadConfigUpdateDependencies`, and its pure policy helpers are
imported from their owners. The late imports inside the function bodies are
kept where they were written, because tests steer those paths by patching the
attribute on the owning module.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import AsyncIterator, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Literal, Protocol
from uuid import UUID

from fastapi import HTTPException, Request

from orchestrator.database.postgres import (
    DatasourceMaterializationAuthorizationError,
    DatasourcePolicyConflictError,
)
from orchestrator.schemas.thread_config import (
    AgentThreadConfigUpdateRequest,
    ThreadConfigPatchRequest,
    ThreadWorkspaceUpgradeRequest,
)
from orchestrator.security.access import redact_config_override
from orchestrator.security.config_redaction import strip_in_flight_only_keys
from orchestrator.services import connector_bind_time, connector_credential_leases
from orchestrator.services.cloud_connector_mounts import (
    ATTACHED_LIVE_KEY,
    attached_live_after_edit,
)
from orchestrator.services.config_overrides import deep_merge_dicts
from orchestrator.services.manifest_runtime_ownership import require_srw_runtime
from orchestrator.services.model_availability import (
    REASON_NOT_ALLOWED,
    WHERE_SESSION,
    ModelUnavailable,
    UnavailableModel,
)
from orchestrator.services.session_class_policy import (
    require_stateless_workspace,
    session_class_pinned_refusal,
)
from orchestrator.services.session_create_overrides import (
    validated_session_officer_override,
)
from orchestrator.services.session_tool_policy import validated_tool_overrides
from orchestrator.services.stateless_workspace_gate import thread_metadata_object
from orchestrator.services.stateless_workspace_upgrade import carried_file_count
from orchestrator.services.vm_workspace_config import vm_provisioning_options
from orchestrator.services.session_runtime_admission import (
    protected_cloud_marker_state,
    thread_runtime_authority,
)
from orchestrator.services.workspace_tier_policy import thread_workspace_backend
from orchestrator.services.vm_upgrade_abort_cleanup import release_aborted_upgrade_vm
from shared.backend_kinds import LITE_BACKENDS, VM_BACKENDS
from shared.connectors.builtin import IMAGE_DRIVER_SPEC, spec_for_row
from shared.hidden_credentials import (
    hide_transport_credentials,
    take_out_hidden_values,
)
from shared.run_queue import LANE_PINNED, LANE_STATELESS
from shared.runtime.core.loader import canonical_config_name
from shared.runtime.core.model_access import model_allowed
from shared.workspace_upgrade import (
    VM_UPGRADE_NOT_RECORDED,
    metadata_object,
    vm_upgrade_recorded,
)

logger = logging.getLogger(__name__)


def _live_detach_refused(row: Mapping[str, Any]) -> bool:
    """Whether the connector's driver refuses a live detach (credentials)."""
    spec = spec_for_row(row)
    return spec is not None and spec.live_detach == "refused"


def _protected_fixed(message: str) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={"code": "protected_cloud_fixed", "message": message},
    )


async def _live_selection_access(
    thread_row: Mapping[str, Any],
    selected_ds_ids: list[str],
    target_project_ids: list[str],
    *,
    requested: Mapping[str, str] | None,
    dependencies: ThreadConfigUpdateDependencies,
) -> tuple[dict[str, str | None] | None, dict[str, Any]]:
    """The session's connector levels after a live edit (main cloud slice
    5), or ``(None, {})`` for a session that never recorded them and is not
    asked to.

    A level it recorded stays unless ``requested`` changes it; a connector
    attached now gets its default, within what the session's tier offers;
    one detached loses its level. Protected is fixed for the session's life:
    no live edit sets it, changes it, or detaches the protected folder
    (``409 protected_cloud_fixed``). A level change applies at the next
    attach.
    """
    from orchestrator.services.connector_access import (
        PROTECTED,
        ConnectorAccessError,
        resolve_selection_access,
    )
    from shared.connectors.contract import AccessContext

    metadata = thread_metadata_object(thread_row)
    stored = metadata.get("datasource_access")
    current = (
        {str(cid): level for cid, level in stored.items()}
        if isinstance(stored, Mapping)
        else None
    )
    if current is None and not requested:
        return None, {}
    asked = {
        str(UUID(str(cid))): str(level) for cid, level in (requested or {}).items()
    }
    protected_marker = protected_cloud_mutation_marker(dict(thread_row))
    if current is None and protected_marker == "on":
        raise _protected_fixed(
            "A protected session created before connector access levels keeps "
            "its folders' levels"
        )
    current = current or {}
    for cid, level in current.items():
        if level == PROTECTED and cid not in selected_ds_ids:
            raise _protected_fixed(
                "A protected session keeps its protected folder attached"
            )
    for cid, level in asked.items():
        if (level == PROTECTED) != (current.get(cid) == PROTECTED):
            raise _protected_fixed(
                "Protected is chosen when the session is created and kept for its life"
            )
    owner_id = str(thread_row["user_id"]) if thread_row.get("user_id") else None
    ctx = AccessContext(
        workspace_backend=thread_workspace_backend(dict(thread_row)),
        protected_mode_enabled=False,
        execution="session",
    )
    keep = {cid: level for cid, level in current.items() if cid in selected_ds_ids}
    selection = metadata.get("datasource_selection")
    previous_origins = (
        selection.get("access") if isinstance(selection, Mapping) else None
    )
    try:
        resolved = await resolve_selection_access(
            dependencies.store,
            owner_id=owner_id,
            datasource_ids=selected_ds_ids,
            project_ids=target_project_ids,
            requested={
                cid: level for cid, level in asked.items() if level != PROTECTED
            },
            ctx=ctx,
            keep=keep,
            # A kept level keeps whether it was chosen or a default, which
            # each attach resolves again.
            keep_origins=(
                previous_origins if isinstance(previous_origins, Mapping) else None
            ),
        )
    except ConnectorAccessError as exc:
        raise HTTPException(status_code=422, detail=exc.detail) from exc
    return resolved.levels, resolved.origins


class ThreadConfigStore(Protocol):
    async def get_thread(self, thread_id: str) -> dict[str, Any] | None: ...

    def thread_configuration_transaction(self, thread_id: str) -> Any: ...

    def thread_advisory_lock(
        self, thread_id: str, *, wait_timeout_s: float | None = ...
    ) -> Any: ...

    async def refresh_session_execution(
        self, thread_id: str, *, conn: Any, config_override: dict[str, Any]
    ) -> dict[str, Any]: ...

    async def merge_thread_vm_context(
        self, thread_id: str, patch: dict[str, Any]
    ) -> Any: ...

    async def merge_thread_vm_context_if_provision_generation(
        self, thread_id: str, expected_generation: str, vm_updates: dict[str, Any]
    ) -> bool: ...

    async def undo_thread_vm_upgrade(
        self, thread_id: str, *, provision_generation: str
    ) -> bool: ...

    async def get_project_officer(self, project_id: str) -> dict[str, Any] | None: ...

    async def get_datasource_policy_rows(
        self, datasource_ids: list[str]
    ) -> list[dict[str, Any]]: ...

    async def get_user(self, user_id: str) -> dict[str, Any] | None: ...

    async def resolve_datasources_for_thread(
        self, *, datasource_ids: list[str], project_ids: list[str]
    ) -> list[dict[str, Any]]: ...

    async def resolve_system_api_keys(self) -> dict[str, Any]: ...

    async def merge_thread_config_override(
        self, thread_id: str, config_override: dict[str, Any]
    ) -> Any: ...

    async def set_thread_datasource_ids(
        self,
        thread_id: str,
        datasource_ids: list[str],
        *,
        datasource_policy_revisions: dict[str, int] | None = None,
        datasource_selection_provenance: dict[str, Any] | None = None,
        datasource_access: dict[str, str | None] | None = None,
    ) -> bool: ...


@dataclass(frozen=True)
class ThreadConfigUpdateDependencies:
    """Per-invocation collaborators for session config and upgrade routes.

    ``store`` is main's ``postgres_db``; ``vm_provisioner`` and
    ``container_provisioner`` are its provisioner singletons. The callables
    are owned elsewhere and reach this module only through here:

    * ``enforce_workspace_upgrade_grants`` — B05 grant enforcement, bound to
      main's dependency object;
    * ``require_internal`` / ``require_thread_owner`` — the two auth guards, so
      a test can steer them without reaching into the security package;
    * the commit core's effectful collaborators, each bound to main's own
      wrapper so a patch of the application attribute still steers it:
      ``thread_project_ids``, ``authorize_thread_datasource_selection``,
      ``build_datasource_tool_override`` and
      ``datasource_selection_provenance`` (live connector selection),
      ``enforce_session_create_grants`` (the owner's capability grants),
      ``inject_model_credentials`` (model-swap transport enrichment),
      ``log_security_event`` (the ``session_config_updated`` audit writer) and
      ``resolve_model_grants`` (which models the owner may use).
    """

    store: ThreadConfigStore
    vm_provisioner: Any
    container_provisioner: Any
    recovery_store: Any
    enforce_workspace_upgrade_grants: Callable[..., Awaitable[Any]]
    require_internal: Callable[[Request], Awaitable[Any]]
    require_thread_owner: Callable[..., Awaitable[Any]]
    thread_project_ids: Callable[[str], Awaitable[list[str]]]
    authorize_thread_datasource_selection: Callable[
        ..., Awaitable[tuple[list[str], dict[str, int]]]
    ]
    build_datasource_tool_override: Callable[..., Any]
    datasource_selection_provenance: Callable[..., Awaitable[dict[str, Any]]]
    enforce_session_create_grants: Callable[..., Awaitable[Any]]
    inject_model_credentials: Callable[..., Awaitable[Any]]
    log_security_event: Callable[..., Awaitable[Any]]
    resolve_model_grants: Callable[..., Awaitable[Any]] | None = None


def config_change_summary(
    config_override: dict[str, Any], datasource_ids: list[str] | None
) -> str:
    """One-line audit summary of a config change: dotted KEY paths only.

    Values are deliberately omitted — the fragment can carry transport
    secrets after enrichment, and the security_events table must never
    hold credential material.
    """
    keys: list[str] = []
    for k, v in sorted(config_override.items()):
        if isinstance(v, dict) and v:
            keys.extend(f"{k}.{sub}" for sub in sorted(v))
        else:
            keys.append(k)
    parts = []
    if keys:
        parts.append("keys=" + ",".join(keys))
    if datasource_ids is not None:
        parts.append(f"datasource_ids={len(datasource_ids)}")
    return " ".join(parts) or "empty"


async def _refuse_extra_body_on_network(
    conn: Any, thread_id: str, config_override: dict[str, Any]
) -> None:
    """422 when a settings change sets ``llm.extra_body`` on a session whose
    network's operator does not allow it (``allowCallerExtraBody``), as its
    creation would have been refused. The change is the caller's own layer;
    a new model's matrix values are the administrator's and pass."""
    from orchestrator.database.network_tiers import effective_network_tier
    from orchestrator.services.config_overrides import refuse_caller_extra_body
    from orchestrator.services.config_resolver import extra_body_paths
    from orchestrator.services.workspace_defaults_resolution import (
        installation_network,
    )
    from shared.network_tiers import NetworkTierRefused

    authored = extra_body_paths(config_override)
    if not authored:
        return
    settings = installation_network()
    tier = await effective_network_tier(
        conn, UUID(str(thread_id)), "thread", default=settings.default
    )
    try:
        refuse_caller_extra_body(tier or settings.default, authored, settings)
    except NetworkTierRefused as exc:
        raise HTTPException(422, str(exc)) from None


def _model_refused(slot: str, model: Any, reason: str) -> HTTPException:
    """An explicit pin is refused, never swapped for another model
    (unavailable_model_handling.md D2)."""
    refusal = ModelUnavailable(
        [UnavailableModel(slot=slot, model=str(model), reason=reason)]
    )
    return HTTPException(status_code=409, detail=refusal.detail(where=WHERE_SESSION))


#: A model swap must fully determine its transport. Any of these fields that
#: resolution didn't set becomes an explicit None so the agent-side deep_merge
#: CLEARS the previous model's value instead of inheriting it (e.g. swapping
#: off an endpoint-backed model must not keep its base_url). The old family's
#: matrix values (extra_body, top_p, ...) are cleared where the frozen llm
#: block is patched, which knows the old model:
#: manifest_execution_snapshot.previous_family_llm_resets.
_TRANSPORT_KEYS = ("provider", "base_url", "api_key")


async def _with_model_route(
    slot: str,
    section: dict[str, Any],
    thread_row: Mapping[str, Any],
    *,
    dependencies: ThreadConfigUpdateDependencies,
    **inject_options: Any,
) -> dict[str, Any]:
    """A copy of ``section`` with the transport of the model it names. 409 when
    that model has none."""
    section = dict(section)
    reason = await dependencies.inject_model_credentials(
        section=section,
        model_id=section["model"],
        user_id=str(thread_row["user_id"]) if thread_row.get("user_id") else None,
        resolved_keys=await dependencies.store.resolve_system_api_keys(),
        **inject_options,
    )
    if reason:
        raise _model_refused(slot, section["model"], reason)
    for transport_key in _TRANSPORT_KEYS:
        section.setdefault(transport_key, None)
    return section


async def _with_helper_route(
    thread_id: str,
    section: dict[str, Any],
    thread_row: Mapping[str, Any],
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> dict[str, Any]:
    """:func:`_with_model_route` for the auxiliary model.

    The grants check reads no auxiliary model, and a start replaces one that
    the owner may not use. A change names it, so it is refused here instead,
    by the same grants. Without a model the main model does this work, and the
    previous one's transport goes.
    """
    if not section["model"]:
        return {**dict.fromkeys(_TRANSPORT_KEYS), **section}
    grants = None
    if dependencies.resolve_model_grants is not None:
        grants = await dependencies.resolve_model_grants(
            str(thread_row["user_id"]) if thread_row.get("user_id") else None,
            [str(thread_row["project_id"])]
            if thread_row.get("project_id")
            else await dependencies.thread_project_ids(thread_id),
        )
    if not model_allowed(section["model"], grants):
        raise _model_refused("auxiliary", section["model"], REASON_NOT_ALLOWED)
    return await _with_model_route(
        "auxiliary",
        section,
        thread_row,
        dependencies=dependencies,
        capability="auxiliary",
        # Only an admin's session may name a route of its own.
        **({} if grants is None else {"allow_explicit_transport": False}),
    )


def _without_helper_route(
    config_override: dict[str, Any], own_section: Any
) -> dict[str, Any]:
    """``config_override`` as it is saved: the auxiliary section says what the
    change itself said (``own_section``).

    The rest is the route of its model. Every start looks that up again, so
    the saved settings name no address. Its keys stay as None, which clears
    the previous model's.
    """
    section = config_override.get("auxiliary")
    if not isinstance(section, dict) or not isinstance(own_section, dict):
        return config_override
    return {**config_override, "auxiliary": {**dict.fromkeys(section), **own_section}}


async def apply_thread_config_update(
    thread_id: str,
    thread_row: dict[str, Any] | None,
    config_override: dict[str, Any],
    datasource_ids: list[str] | None,
    *,
    request: Request,
    actor: dict[str, Any] | None,
    managed_runtime: bool = False,
    snapshot_patch_protocol: int | None = None,
    snapshot_generation: int | None = None,
    datasource_access: dict[str, str] | None = None,
    dependencies: ThreadConfigUpdateDependencies,
) -> tuple[dict[str, Any], list[str] | None]:
    """Commit accepted settings, connector selection and one spec generation."""
    # The fragment returns to the agent as its delivery override, so every pin
    # in it must come from an endpoint row (the model-swap enrichment below):
    # drop any the fragment brought before anything reads it.
    strip_in_flight_only_keys(config_override)
    # A client that read the settings sends the marks its read showed. The
    # fragment is merged over what is stored, so without them the stored
    # header or URL stays as it is.
    config_override, _ = take_out_hidden_values(config_override)
    if thread_row is not None:
        require_srw_runtime(thread_row)
    from shared.runtime.core.session_config_patch import validate_session_settings_patch

    try:
        validate_session_settings_patch(config_override)
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from exc
    interactive = config_override.get("interactive")
    if isinstance(interactive, dict) and {
        "permission_mode",
        "narration_mode",
    }.intersection(interactive):
        raise HTTPException(
            409,
            "permission_mode and narration_mode must use the ordered session control endpoint",
        )
    async with dependencies.store.thread_configuration_transaction(thread_id) as conn:
        # Serialize config updates; never render a mixed before/after selection.
        current = await conn.fetchrow(
            "SELECT * FROM threads WHERE id=$1 FOR UPDATE", UUID(str(thread_id))
        )
        if current is None:
            raise HTTPException(404, "Thread not found")
        await _refuse_extra_body_on_network(conn, thread_id, config_override)
        if managed_runtime:
            from orchestrator.services.manifest_execution_snapshot import read_execution

            execution = await read_execution(conn, "Session", thread_id)
            if execution is not None and (
                snapshot_patch_protocol != 1
                or snapshot_generation != execution["generation"]
            ):
                raise HTTPException(
                    409,
                    "Session configuration changed; reattach to load its current generation before editing settings.",
                )
        own_helper = config_override.get("auxiliary")
        result = await apply_thread_config_update_locked(
            thread_id,
            dict(current),
            config_override,
            datasource_ids,
            request=request,
            actor=actor,
            datasource_access=datasource_access,
            dependencies=dependencies,
        )
        try:
            saved = await dependencies.store.refresh_session_execution(
                thread_id,
                conn=conn,
                config_override=_without_helper_route(result[0], own_helper),
            )
        except DatasourceMaterializationAuthorizationError as exc:
            raise HTTPException(403, str(exc)) from exc
        delivery = saved["delivery_override"]
        if "auxiliary" in result[0]:
            delivery = {**delivery, "auxiliary": result[0]["auxiliary"]}
        return delivery, result[1]


async def apply_thread_config_update_locked(
    thread_id: str,
    thread_row: dict[str, Any] | None,
    config_override: dict[str, Any],
    datasource_ids: list[str] | None,
    *,
    request: Request,
    actor: dict[str, Any] | None,
    datasource_access: dict[str, str] | None = None,
    dependencies: ThreadConfigUpdateDependencies,
) -> tuple[dict[str, Any], list[str] | None]:
    """Validate → authorize → enrich → persist a thread config change.

    Shared core of the internal live-session PATCH
    (``agent_update_thread_config``) and the owner-facing
    disconnected-session PATCH (live_session_settings.md Slice C) — the two
    callers differ only in auth, connection gating, and response redaction.
    Authorization (datasource selection + capability grants) is keyed to the
    THREAD OWNER in both cases, so an API caller can never exceed what the
    live pane allows.

    Returns ``(config_override, selected_datasource_ids)`` where the fragment
    is enriched with resolved model transport (``base_url``/``api_key`` +
    explicit ``None`` sentinels) — the internal caller returns it verbatim to
    the agent; browser-facing callers MUST redact it. Persistence is always
    redacted. Emits a ``session_config_updated`` security event on success
    (``actor`` is the resolved caller for owner-facing requests, None for
    internal ones — the recorded path distinguishes the two).
    """
    protected_marker = protected_cloud_mutation_marker(thread_row)
    if protected_marker == "on" and {
        "workspace",
        "officer",
    }.intersection(config_override):
        # A protected session is safe only while its effective runtime remains
        # the supported Container/non-Officer class.  Generic live config
        # mutation is not an atomic protected-runtime transition protocol, so
        # reject both security-relevant blocks before grant resolution, audit,
        # or persistence.  Even a seemingly harmless partial/no-op block is
        # refused: defaults and expert inheritance make a fragment alone an
        # insufficient proof of the resulting class.
        raise HTTPException(
            status_code=409,
            detail={
                "code": "protected_cloud_runtime_class_fixed",
                "message": (
                    "Protected cloud sessions cannot change workspace tier or "
                    "Officer mode."
                ),
            },
        )
    if "officer" in config_override and thread_row and thread_row.get("project_id"):
        post = await dependencies.store.get_project_officer(
            str(thread_row["project_id"])
        )
        if post and str(post.get("thread_id") or "") == str(thread_id):
            raise HTTPException(
                status_code=409,
                detail=(
                    "The commissioned officer block is owned by the Officer "
                    "Post; use the project Officer Post endpoint so durable "
                    "and runtime configuration change atomically."
                ),
            )
    if thread_row and thread_row.get("execution_lane") == "stateless":
        # Generic config mutation is not the workspace-upgrade protocol. Refuse
        # an already-drifted row and allow only same-tier workspace tuning.
        current_backend = require_stateless_workspace(thread_row)
        if "officer" in config_override:
            # Runtime PATCH historically accepted this block without the
            # create-time validator. Normalize booleans and reject unknown
            # fields before evaluating the proposed immutable session class.
            normalized_officer = validated_session_officer_override(config_override)
            config_override["officer"] = normalized_officer or {}

        metadata = thread_metadata_object(thread_row)
        persisted_override = metadata.get("config_override") or {}
        if not isinstance(persisted_override, dict):
            persisted_override = {}
        proposed_override = deep_merge_dicts(
            persisted_override,
            config_override,
        )
        class_refusal = session_class_pinned_refusal(proposed_override)
        if class_refusal is not None:
            # Creation materializes the fully resolved class booleans into the
            # request layer, so this merge is authoritative even if the expert
            # or account default changes later. Never persist a fragment that
            # would move a live queue-served thread onto pinned-only wake
            # machinery without an atomic lane-transition protocol.
            raise HTTPException(
                status_code=409,
                detail=(
                    "A stateless session cannot enable pinned-only lifecycle "
                    f"behavior ({class_refusal})"
                ),
            )
        if "workspace" in config_override:
            workspace_patch = config_override.get("workspace")
            if not isinstance(workspace_patch, dict) or (
                "backend" in workspace_patch
                and workspace_patch.get("backend") != current_backend
            ):
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "A stateless session cannot change its workspace tier "
                        "through generic config mutation"
                    ),
                )

    if "tools" in config_override:
        # Runtime updates use the same registry vocabulary as session creation
        # and job creation.  A fragment this boundary will not honour is a 400
        # from here, not a silent discard: the previous closed-group filter
        # replaced `tools` with the four accepted groups and dropped the rest,
        # so a live "turn research off" was acknowledged and never applied.
        # The names are also checked against their own category, because the
        # loader resolves a name against the global registry rather than the
        # key it arrived under.
        accepted_tools = validated_tool_overrides(config_override)
        if accepted_tools:
            config_override["tools"] = accepted_tools
        else:
            # `tools: {}` only — it asks for nothing, so there is nothing to
            # honour and nothing to report as changed.
            config_override.pop("tools", None)

    if "delegation" in config_override:
        # The gate half of the Delegation toggle (see create_thread). Same
        # validator as create, so the two write paths cannot disagree about
        # what the block means; malformed is a 400, never a silent drop.
        from orchestrator.services.session_create_overrides import (
            SessionOverrideError,
            validate_delegation_override,
        )

        try:
            accepted_delegation = validate_delegation_override(
                config_override["delegation"]
            )
        except SessionOverrideError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if accepted_delegation:
            config_override["delegation"] = accepted_delegation
        else:
            config_override.pop("delegation", None)

    # Audit summary is computed PRE-enrichment so it names only the keys the
    # caller actually sent (enrichment adds llm.api_key/base_url internally).
    change_summary = config_change_summary(config_override, datasource_ids)

    # Live datasource change (live_session_settings.md Slice B): authorize
    # the requested full selection exactly like create does — including the
    # lite-tier/repository rule against the thread's CURRENT workspace
    # backend (a live add is create-like; only the attach-time
    # revalidation deliberately passes None) — then fold the resulting
    # datasource tool-category flip into the grant-checked fragment so a
    # datasource_tools-denied principal fails HERE at the PATCH, not at
    # the next attach.
    selected_ds_ids: list[str] | None = None
    selected_ds_revisions: dict[str, int] | None = None
    datasource_selection_provenance: dict[str, Any] | None = None
    detached_lease_ids: list[str] = []
    detached_bound_ids: list[str] = []
    previous_ds_ids: set[str] = set()
    grant_fragment = config_override
    live_access: dict[str, str | None] | None = None
    if datasource_access is not None and datasource_ids is None:
        # A level change alone keeps the selection it applies to.
        if thread_row is None:
            raise HTTPException(status_code=404, detail="Thread not found")
        datasource_ids = [
            str(value)
            for value in thread_metadata_object(thread_row).get("datasource_ids") or []
        ]
    if datasource_ids is not None:
        if thread_row is None:
            raise HTTPException(status_code=404, detail="Thread not found")
        requested_ids = [str(v) for v in datasource_ids]
        current_metadata = thread_metadata_object(thread_row)
        try:
            canonical_requested = {str(UUID(value)) for value in requested_ids}
        except (TypeError, ValueError) as exc:
            raise HTTPException(
                status_code=403,
                detail="One or more selected connectors are unavailable",
            ) from exc
        previous_ds_ids = {str(v) for v in current_metadata.get("datasource_ids") or []}
        removed_ids = previous_ds_ids - canonical_requested
        if removed_ids:
            removed_rows = await dependencies.store.get_datasource_policy_rows(
                list(removed_ids)
            )
            if any(_live_detach_refused(row) for row in removed_rows):
                raise HTTPException(
                    status_code=409,
                    detail="Credential connectors stay attached for the lifetime of the session",
                )
            # Every removed connector: whether one holds a lease is not a
            # property of its stored row (a token repository's lease is the
            # git swap driver's, decided at delivery), and revoking where no
            # lease exists does nothing.
            detached_lease_ids = [str(row["id"]) for row in removed_rows]
            # A registered image driver's binding is revoked too (D6): its
            # driver revokes what it minted.
            detached_bound_ids = [
                str(row["id"])
                for row in removed_rows
                if spec_for_row(row) is IMAGE_DRIVER_SPEC
            ]
        target_project_ids = await dependencies.thread_project_ids(thread_id)
        # A live edit is a session's selection, authorized as its creation
        # is (``execution_kind="session"``): a connector its driver serves to
        # jobs only (the project folder copy) is refused here as at create,
        # rather than attached and later inherited by a job the session
        # commissions.
        if thread_row.get("user_id"):
            owner = await dependencies.store.get_user(str(thread_row["user_id"]))
            if owner is None:
                # Same generic denial as create — no enumeration oracle.
                raise HTTPException(
                    status_code=403,
                    detail="One or more selected connectors are unavailable",
                )
            (
                selected_ds_ids,
                selected_ds_revisions,
            ) = await dependencies.authorize_thread_datasource_selection(
                owner,
                requested_ids,
                workspace_backend=thread_workspace_backend(thread_row),
                target_project_ids=target_project_ids,
                effective_work_owner_id=str(thread_row["user_id"]),
                execution_kind="session",
            )
        else:
            # Ownerless/system threads have no ambient authority. A live edit
            # may narrow or preserve the already-materialized set, but cannot
            # use the trusted-inheritance seam to add an arbitrary UUID.
            metadata = thread_row.get("metadata") or {}
            if isinstance(metadata, str):
                try:
                    metadata = json.loads(metadata)
                except (json.JSONDecodeError, TypeError):
                    metadata = {}
            persisted_ids = (
                metadata.get("datasource_ids") if isinstance(metadata, dict) else []
            ) or []
            try:
                requested_set = {str(UUID(str(value))) for value in requested_ids}
                persisted_set = {str(UUID(str(value))) for value in persisted_ids}
            except (TypeError, ValueError) as exc:
                raise HTTPException(
                    status_code=403,
                    detail="One or more selected connectors are unavailable",
                ) from exc
            if not requested_set.issubset(persisted_set):
                raise HTTPException(
                    status_code=403,
                    detail="One or more selected connectors are unavailable",
                )
            (
                selected_ds_ids,
                selected_ds_revisions,
            ) = await dependencies.authorize_thread_datasource_selection(
                None,
                requested_ids,
                workspace_backend=thread_workspace_backend(thread_row),
                target_project_ids=target_project_ids,
                trusted_system_inheritance=True,
                execution_kind="session",
            )

        resolved_ds = await dependencies.store.resolve_datasources_for_thread(
            datasource_ids=selected_ds_ids,
            project_ids=target_project_ids,
        )
        live_access, access_origins = await _live_selection_access(
            thread_row,
            selected_ds_ids,
            target_project_ids,
            requested=datasource_access,
            dependencies=dependencies,
        )
        flip = dependencies.build_datasource_tool_override(resolved_ds, None)
        # THE FLIP WINS, and the order is load-bearing. It used to be the other
        # way round, safe only because the request's tools were filtered down
        # to four non-connector groups first. Now that every category is
        # honoured, a request could send `tools.sql: []` and mask a
        # datasource_tools violation from the PDP below — while attach applies
        # the flip LAST anyway (_build_datasource_tool_override updates the
        # request's tools with the datasource categories), so the session would
        # get connector tools the grant check never saw. Modelling attach
        # exactly is what keeps this fragment honest.
        grant_fragment = {
            **config_override,
            "tools": {
                **(config_override.get("tools") or {}),
                **flip.get("tools", {}),
            },
        }
        datasource_selection_provenance = (
            await dependencies.datasource_selection_provenance(
                datasource_ids=selected_ds_ids,
                policy_revisions=selected_ds_revisions,
                origin="explicit",
                effective_work_owner_id=(
                    str(thread_row["user_id"]) if thread_row.get("user_id") else None
                ),
                actor=actor,
                project_ids=target_project_ids,
                creation_path=(
                    "live_thread_internal" if actor is None else "live_thread_rest"
                ),
            )
        )
        if access_origins:
            datasource_selection_provenance["access"] = access_origins
        # A cloud folder attaches nothing live (live_attach=False): one added
        # while the workspace runs is kept for the next one, never mounted
        # into the running workspace.
        attached_live = attached_live_after_edit(
            current_metadata,
            previous_ids=previous_ds_ids,
            selected_rows=resolved_ds,
        )
        if attached_live:
            datasource_selection_provenance[ATTACHED_LIVE_KEY] = attached_live

    # Layer 2 (fail loud): a runtime config change must also fit the owner's
    # grants — reject a denied permission_mode/model with 422 instead of
    # persisting a config the session can't run (an API-direct or stale-UI
    # escalation past the user's ceiling; the cockpit greys these out
    # client-side). Ownerless/standalone threads (user_id NULL) aren't
    # subject to a user's grants — skip. Admin owner bypasses.
    # knowledge-base/knowledge/issues/session_permission_mode_grant_denied_ready_timeout.md
    if thread_row and thread_row.get("user_id"):
        await dependencies.enforce_session_create_grants(
            grant_fragment,
            user_id=str(thread_row["user_id"]),
            project_ids=(
                [str(thread_row["project_id"])] if thread_row.get("project_id") else []
            ),
        )

    # Enrich endpoint-backed model swaps with base_url + api_key so the
    # persisted override is complete. Without this, a hot-swap to an
    # endpoint-backed model leaves the next session attach pointing at
    # the default OpenAI base.
    llm_section = config_override.get("llm")
    if llm_section and llm_section.get("model"):
        if thread_row:
            config_override["llm"] = await _with_model_route(
                "llm", llm_section, thread_row, dependencies=dependencies
            )
    helper_section = config_override.get("auxiliary")
    if thread_row and isinstance(helper_section, dict) and "model" in helper_section:
        config_override["auxiliary"] = await _with_helper_route(
            thread_id, helper_section, thread_row, dependencies=dependencies
        )

    # Persist WITHOUT secrets — the agent rebuilds its LLM from the enriched
    # dict returned below, and resume re-injects from source. The explicit
    # None transport sentinels stay in the stored copy so the deep-merge
    # clears the previous model's transport; resume re-injection treats them
    # as absent (see _inject_thread_dispatch_credentials).
    ok = await dependencies.store.merge_thread_config_override(
        thread_id,
        redact_config_override(_without_helper_route(config_override, helper_section)),
    )
    if not ok:
        raise HTTPException(status_code=404, detail="Thread not found")

    # Persist the accepted selection only after every check above passed.
    # The category flip is NOT merged into config_override — the closed
    # session tools vocabulary would drop it anyway; the agent re-fetches
    # GET /api/agents/threads/{id}/workspace and applies the categories
    # directly to its live session config, and every attach path re-derives
    # them from metadata.datasource_ids.
    if selected_ds_ids is not None:
        from shared.credential_connectors import CredentialConnectorAttachedError

        try:
            updated = await dependencies.store.set_thread_datasource_ids(
                thread_id,
                selected_ds_ids,
                datasource_policy_revisions=selected_ds_revisions,
                datasource_selection_provenance=datasource_selection_provenance,
                **(
                    {"datasource_access": live_access}
                    if live_access is not None
                    else {}
                ),
            )
        except CredentialConnectorAttachedError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except DatasourcePolicyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Connector policy changed while updating the session; "
                    "retry the request"
                ),
            ) from exc
        if not updated:
            raise HTTPException(status_code=404, detail="Thread not found")
        # A live detach revokes that connector's lease (connector drivers C2)
        # in this configuration transaction: any lease of any removed
        # connector (a git swap repository's included).
        detached = [cid for cid in detached_lease_ids if cid not in selected_ds_ids]
        unbound = [cid for cid in detached_bound_ids if cid not in selected_ds_ids]
        if detached or unbound:
            owner = connector_credential_leases.LeaseOwner.thread(thread_id)
            async with dependencies.store.acquire() as conn:
                if detached:
                    await connector_credential_leases.revoke_connector_leases(
                        conn, owner=owner, connector_ids=detached
                    )
                if unbound:
                    # Within one reconciler pass its driver's revoke runs.
                    await connector_bind_time.revoke_owner_bindings(
                        conn,
                        owner=owner,
                        connector_ids=unbound,
                        reason="connector_detached",
                    )
        # A registered driver's connector selected live binds now; the
        # agent's refetch of the workspace waits for it. Only the connectors
        # this update adds, and only the registered ones among them: an
        # update that adds none starts nothing.
        added_ids = [cid for cid in selected_ds_ids if cid not in previous_ds_ids]
        if added_ids:
            connector_bind_time.start_thread_bindings(thread_id, added_ids)

    # Config-change audit (live_session_settings.md Slice C): key paths only,
    # fired after every persist step succeeded. log_security_event never
    # raises, so a broken audit trail can't fail the update it documents.
    await dependencies.log_security_event(
        dependencies.store,
        resource_type="thread",
        event_type="session_config_updated",
        user=actor,
        resource_id=thread_id,
        detail=change_summary,
        request=request,
    )
    if selected_ds_ids is not None:
        # The snapshot policy and pinned merge use the same authorized derived
        # categories. Persisted author overrides still omit this live binding.
        config_override = {
            **config_override,
            "tools": grant_fragment.get("tools", {}),
        }
    return config_override, selected_ds_ids


def protected_cloud_mutation_marker(
    thread: dict[str, Any] | None,
) -> Literal["off", "on"]:
    """Strict protected marker for live runtime mutations.

    Runtime upgrade/config endpoints are credential and provisioning
    boundaries.  They must not use ``thread_metadata_object``'s legacy
    best-effort coercion: corrupt JSON/list metadata could otherwise become an
    ordinary row and bypass the protected fixed-runtime contract.
    """

    if thread is None:
        return "off"
    raw_metadata = thread.get("metadata")
    if raw_metadata is None:
        metadata: Any = {}
    elif isinstance(raw_metadata, str):
        try:
            metadata = json.loads(raw_metadata)
        except (json.JSONDecodeError, TypeError) as exc:
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "protected_cloud_malformed",
                    "message": "Protected cloud session state is invalid.",
                },
            ) from exc
    else:
        metadata = raw_metadata
    marker = protected_cloud_marker_state(metadata)
    if marker == "malformed":
        raise HTTPException(
            status_code=409,
            detail={
                "code": "protected_cloud_malformed",
                "message": "Protected cloud session state is invalid.",
            },
        )
    return marker


def require_unprotected_workspace_upgrade(
    thread: dict[str, Any],
) -> dict[str, Any]:
    """Refuse every protected/malformed live workspace upgrade pre-effect."""

    marker = protected_cloud_mutation_marker(thread)
    if marker == "on":
        raise HTTPException(
            status_code=409,
            detail={
                "code": "protected_cloud_workspace_fixed",
                "message": (
                    "Protected cloud sessions cannot upgrade or replace their "
                    "Container workspace."
                ),
            },
        )
    raw_metadata = thread.get("metadata")
    if raw_metadata is None:
        return {}
    if isinstance(raw_metadata, str):
        parsed = json.loads(raw_metadata)
        # The strict marker helper above has already proved this shape.
        assert isinstance(parsed, dict)
        return parsed
    assert isinstance(raw_metadata, dict)
    return raw_metadata


def _refuse_stateless_upgrade(thread: dict[str, Any]) -> None:
    if thread.get("execution_lane") != LANE_PINNED:
        raise HTTPException(
            status_code=409,
            detail="Workspace upgrades are not yet supported on the stateless lane",
        )


# A Session VM upgrade stamps the vm tier before its VM exists
# (begin_pinned_thread_vm_provisioning). When that VM failed or the agent
# aborted it (abort-vm-upgrade), the Session still runs below the vm tier and
# retrying must stay possible.
_RETRYABLE_VM_STATUSES = frozenset({"failed", "aborted"})

# A Session VM upgrade in one of these states is already under way: a second
# request is a no-op (agent_upgrade_thread_to_vm) and not worth offering.
_VM_UPGRADE_IN_PROGRESS_STATUSES = frozenset(
    {
        "provisioning",
        "created",
        "starting",
        "ssh_pending",
        "ready",
        "waiting_golden",
        "waiting_capacity",
        "waiting_headscale",
        "waiting_preparation",
    }
)


def _upgrade_current_backend(
    thread: dict[str, Any], metadata: Mapping[str, Any]
) -> str:
    """The tier a Session upgrades from, for the upgrade's tier check."""
    backend = thread_workspace_backend(thread) or "virtual"
    vm = metadata.get("vm")
    if (
        backend in VM_BACKENDS
        and isinstance(vm, Mapping)
        and vm.get("status") in _RETRYABLE_VM_STATUSES
    ):
        return "sandbox"
    return backend


def _thread_project_id(thread: dict[str, Any]) -> str | None:
    return str(thread["project_id"]) if thread.get("project_id") else None


async def agent_update_thread_config(
    request: Request,
    thread_id: str,
    body: AgentThreadConfigUpdateRequest,
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> dict[str, Any]:
    """Body of ``PATCH /api/agents/threads/{thread_id}/config``."""
    await dependencies.require_internal(request)
    try:
        thread_row = await dependencies.store.get_thread(thread_id)
        config_override, selected_ds_ids = await apply_thread_config_update(
            thread_id,
            thread_row,
            dict(body.config_override or {}),
            body.datasource_ids,
            request=request,
            actor=None,
            managed_runtime=True,
            snapshot_patch_protocol=body.snapshot_patch_protocol,
            snapshot_generation=body.snapshot_generation,
            datasource_access=body.datasource_access,
            dependencies=dependencies,
        )
        return {
            "status": "updated",
            "config_override": config_override,
            "datasource_ids": selected_ds_ids,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


# The re-read waits only briefly: the original failure may be the body's own
# lock wait, and the agent stops waiting for an answer long before 300 s.
_VM_UPGRADE_REREAD_LOCK_TIMEOUT_S = 5.0


def _vm_preparation_in_progress(thread: Mapping[str, Any]) -> bool:
    """A VM preparation stage of this Session's life that is still waiting.

    A VM template that declares a preparation commits this stage before the
    provision CAS (``_prepare_thread_workspace``); the readiness poller
    provisions the VM once the stage completes. Only that CAS removes a
    stage, so one the End sweep cancelled, or one an earlier life admitted,
    still reads ``waiting_preparation``, and nothing completes it for now.
    """
    stage = metadata_object(thread.get("metadata")).get("workspace_preparation")
    if not isinstance(stage, Mapping) or stage.get("status") != "waiting_preparation":
        return False
    request = stage.get("preparation_request")
    if not isinstance(request, Mapping):
        return False
    if stage.get("preparation_cancelled_revision") == request.get("revision"):
        return False
    try:
        return UUID(str(request.get("runtimeGeneration"))) == UUID(
            str(thread.get("runtime_generation"))
        )
    except ValueError:
        return False


async def _vm_upgrade_unrecorded(
    thread_id: str,
    control_request_id: str,
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> bool:
    """Whether the Session, re-read under its lifecycle lock, shows nothing
    recorded for the request; False when it does or the re-read fails.

    A waiting preparation stage of this life counts as recorded: its VM comes
    later, without another request. The agent's check doesn't see it, so the
    request stays pending until a later drain finds that VM in progress.
    """
    try:
        async with dependencies.store.thread_advisory_lock(
            thread_id, wait_timeout_s=_VM_UPGRADE_REREAD_LOCK_TIMEOUT_S
        ):
            thread = await dependencies.store.get_thread(thread_id)
    except Exception:
        logger.warning(
            "VM upgrade request %s failed and its Session can't be re-read",
            control_request_id,
            exc_info=True,
        )
        return False
    thread = thread or {}
    return not (
        vm_upgrade_recorded(thread.get("metadata"), control_request_id)
        or _vm_preparation_in_progress(thread)
    )


@asynccontextmanager
async def _refuse_unrecorded_vm_upgrade(
    thread_id: str,
    control_request_id: str | None,
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> AsyncIterator[None]:
    """C2: an unexpected error before the provision CAS refuses the request.

    The pinned agent leaves its request pending on an untyped 5xx and asks
    again at every drain, so a persistent error (a bug, a bad row) would keep
    the Session from ever settling. When nothing was recorded for the request
    (``vm_upgrade_recorded``, the agent's own check, and no waiting
    preparation stage of this life), the error answers the typed 503 the
    agent reads as a refusal. A recorded request, or a failed re-read, keeps
    the original error: the agent's check then finds the request accepted
    (or, for a stage, its VM in progress at a later drain), or the error
    stays transient. ``HTTPException``, cancellation and calls without a
    request id pass through unchanged.
    """
    if control_request_id is None:
        yield
        return
    try:
        yield
    except HTTPException:
        raise
    except Exception as exc:
        if not await _vm_upgrade_unrecorded(
            thread_id, control_request_id, dependencies=dependencies
        ):
            raise
        logger.error(
            "VM upgrade request %s failed before anything was recorded for it; "
            "refusing it",
            control_request_id,
            exc_info=exc,
        )
        raise HTTPException(status_code=503, detail=VM_UPGRADE_NOT_RECORDED) from exc


async def agent_upgrade_thread_to_vm(
    request: Request,
    thread_id: str,
    *,
    dependencies: ThreadConfigUpdateDependencies,
    template_name: str | None = None,
    control_request_id: str | None = None,
) -> dict[str, Any]:
    """Body of ``POST /api/agents/threads/{thread_id}/upgrade-to-vm``.

    The VM provisions ``template_name``, else the defaults chain's VM template,
    read as the Session's owner (Slice A2b). ``control_request_id`` names the
    stateless lane switch's request (C2); the record then carries the durable
    seed marker, and every other call records ``upgrade_seed: null``. An
    unexpected error before that request is recorded refuses it
    (``_refuse_unrecorded_vm_upgrade``).
    """
    await dependencies.require_internal(request)
    async with _refuse_unrecorded_vm_upgrade(
        thread_id, control_request_id, dependencies=dependencies
    ):
        return await _upgrade_thread_to_vm(
            thread_id,
            dependencies=dependencies,
            template_name=template_name,
            control_request_id=control_request_id,
        )


async def _upgrade_thread_to_vm(
    thread_id: str,
    *,
    dependencies: ThreadConfigUpdateDependencies,
    template_name: str | None,
    control_request_id: str | None,
) -> dict[str, Any]:
    vm_provisioner = dependencies.vm_provisioner
    thread = await dependencies.store.get_thread(thread_id)
    if not thread:
        raise HTTPException(status_code=404, detail="Thread not found")

    _refuse_stateless_upgrade(thread)

    metadata = require_unprotected_workspace_upgrade(thread)

    # Sec-1 — authorize BEFORE provisioning (fail-closed). This endpoint is the
    # target of both the sandbox→VM sudo path and the lite→vm delegation from
    # /upgrade-to-workspace; it previously ran ungated. The shared gate enforces
    # the global vm_workspaces kill-switch + per-user can_use_vm + the
    # vm_workspace PDP grant (workspace_tier_upgrade.md §4.4 Sec-1 / Phase 2).
    await dependencies.enforce_workspace_upgrade_grants(thread, target_tier="vm")

    if not vm_provisioner.is_available:
        from shared.workspace_upgrade import VM_PROVISIONING_NOT_AVAILABLE

        # The pinned agent reads only this 503 as a refusal (C2).
        raise HTTPException(status_code=503, detail=VM_PROVISIONING_NOT_AVAILABLE)

    # What the person waiting is told; listed before the lock, not under it.
    files = None
    if control_request_id is not None:
        files = await carried_file_count(
            thread_id,
            backend=thread_workspace_backend(thread) or "virtual",
            binding=metadata.get("_workspace_binding"),
        )

    # The capability read above is advisory.  Serialize with End/protected
    # lifecycle work, then re-read and install the provision generation under
    # the exact current T/G/actor tuple before dispatch.  If End won after the
    # route read, the DB transition returns False and no VM request is sent.
    async with dependencies.store.thread_advisory_lock(thread_id):
        thread = await dependencies.store.get_thread(thread_id)
        if not thread:
            raise HTTPException(status_code=404, detail="Thread not found")
        metadata = require_unprotected_workspace_upgrade(thread)
        runtime_authority = thread_runtime_authority(thread)
        if runtime_authority is None:
            raise HTTPException(
                status_code=409,
                detail={"code": "pinned_runtime_identity_mismatch"},
            )
        raw_vm_ctx = metadata.get("vm")
        if raw_vm_ctx is not None and not isinstance(raw_vm_ctx, Mapping):
            raise HTTPException(status_code=409, detail="VM authority is malformed")
        vm_ctx = dict(raw_vm_ctx) if raw_vm_ctx is not None else None
        if (vm_ctx or {}).get("status") in _VM_UPGRADE_IN_PROGRESS_STATUSES:
            return {
                "status": vm_ctx["status"],
                "thread_id": thread_id,
                "message": "VM already provisioned or in progress",
            }

        from orchestrator.services.workspace_defaults_resolution import (
            CONTAINER_UPGRADE_UNAVAILABLE,
            upgrade_record,
        )

        mode, upgrade = await upgrade_record(
            dependencies.store,
            thread.get("user_id"),
            role="session",
            project_id=_thread_project_id(thread),
            current_backend=_upgrade_current_backend(thread, metadata),
            requested_backend="vm",
            work_id=thread_id,
            template_name=template_name,
        )
        # A named template edited to another tier since it was looked up.
        if mode != "vm":
            raise HTTPException(409, CONTAINER_UPGRADE_UNAVAILABLE)
        from orchestrator.services.vm_upgrade_seed import vm_upgrade_seed_marker
        from shared.workspace_upgrade import VM_UPGRADE_SEED_KEY

        # C2 (D4 (a)): the seed marker rides the same pre-CAS merge as the
        # template record, so the provision CAS sees it, and a later
        # WebSocket retry (no request id) overwrites a stale one with null.
        upgrade = {
            **upgrade,
            VM_UPGRADE_SEED_KEY: await vm_upgrade_seed_marker(
                dependencies.store,
                thread,
                metadata,
                control_request_id=control_request_id,
                files=files,
            ),
        }
        # The provision CAS compares metadata.vm exactly: expect the record.
        vm_ctx = {**(vm_ctx or {}), **upgrade}
        thread = {**thread, "metadata": {**metadata, "vm": vm_ctx}}

        options = await vm_provisioning_options(
            dependencies.store,
            "Session",
            thread,
            fallback=metadata.get("config_override"),
        )
        # Recorded only once the options are settled, and before the VM
        # request: provisioning re-reads it, and so does every later
        # provisioning of this Session (retry, wake).
        await dependencies.store.merge_thread_vm_context(thread_id, upgrade)
        ok = await vm_provisioner.create_thread_vm(
            thread_id=thread_id,
            **options,
            agent_config=canonical_config_name(
                thread.get("config_name", "session_base")
            ),
            expected_runtime_generation=runtime_authority.generation,
            expected_agent_id=(
                str(thread["agent_id"]) if thread.get("agent_id") is not None else None
            ),
            expected_attach_token=(
                str(thread["runtime_attach_token"])
                if thread.get("runtime_attach_token") is not None
                else None
            ),
            expected_vm_context=vm_ctx,
        )
    if not ok:
        raise HTTPException(
            status_code=409,
            detail={"code": "vm_provision_authority_changed"},
        )

    return {
        "status": "provisioning",
        "thread_id": thread_id,
        "vm_provisioner_mode": vm_provisioner.mode,
    }


VM_PROVISIONING_UNAVAILABLE = "VM workspaces aren't available on this installation."
VM_UPGRADE_IN_PROGRESS = "A VM upgrade is already in progress."


def _refusal_text(exc: HTTPException) -> str:
    detail = exc.detail
    if isinstance(detail, Mapping):
        detail = detail.get("message") or detail.get("code")
    return str(detail or "This upgrade isn't available.")


async def _vm_upgrade_availability(
    thread: dict[str, Any], dependencies: ThreadConfigUpdateDependencies
) -> dict[str, Any]:
    """The VM upgrade's pre-effect refusals, in its order, with no effect."""

    def unavailable(reason: str) -> dict[str, Any]:
        return {"available": False, "reason": reason}

    if thread.get("execution_lane") == LANE_STATELESS:
        from orchestrator.services.stateless_workspace_upgrade import (
            check_stateless_vm_upgrade,
        )

        # C2: a stateless Session reaches a VM through the lane switch; the
        # owner control's own pre-checks decide whether to offer it.
        try:
            await check_stateless_vm_upgrade(
                dependencies.store,
                thread,
                template_name=None,
                vm_provisioner=dependencies.vm_provisioner,
                enforce_workspace_upgrade_grants=dependencies.enforce_workspace_upgrade_grants,
            )
        except HTTPException as exc:
            return unavailable(_refusal_text(exc))
        return {"available": True, "reason": None}
    try:
        _refuse_stateless_upgrade(thread)
        metadata = require_unprotected_workspace_upgrade(thread)
        await dependencies.enforce_workspace_upgrade_grants(thread, target_tier="vm")
    except HTTPException as exc:
        return unavailable(_refusal_text(exc))
    if not dependencies.vm_provisioner.is_available:
        return unavailable(VM_PROVISIONING_UNAVAILABLE)
    vm_ctx = metadata.get("vm")
    if vm_ctx is not None and not isinstance(vm_ctx, Mapping):
        return unavailable("VM authority is malformed")
    if (vm_ctx or {}).get("status") in _VM_UPGRADE_IN_PROGRESS_STATUSES:
        return unavailable(VM_UPGRADE_IN_PROGRESS)

    from orchestrator.services.workspace_defaults_resolution import (
        CONTAINER_UPGRADE_UNAVAILABLE,
        upgrade_record,
    )

    try:
        mode, _record = await upgrade_record(
            dependencies.store,
            thread.get("user_id"),
            role="session",
            project_id=_thread_project_id(thread),
            current_backend=_upgrade_current_backend(thread, metadata),
            requested_backend="vm",
            work_id=str(thread["id"]),
        )
    except HTTPException as exc:
        return unavailable(_refusal_text(exc))
    if mode != "vm":
        return unavailable(CONTAINER_UPGRADE_UNAVAILABLE)
    return {"available": True, "reason": None}


async def _container_upgrade_availability(
    thread: dict[str, Any], dependencies: ThreadConfigUpdateDependencies
) -> dict[str, Any]:
    """Whether a stateless container upgrade would be admitted now (C1)."""
    from orchestrator.services.stateless_workspace_upgrade import (
        prepare_stateless_container_upgrade,
    )

    if thread.get("execution_lane") != LANE_STATELESS:
        # The pinned lane never offers a container, so it gives no reason: the
        # agent's nothing-available reply names only the VM's.
        return {"available": False, "reason": None}
    try:
        await prepare_stateless_container_upgrade(
            dependencies.store,
            thread,
            container_provisioner=dependencies.container_provisioner,
            enforce_workspace_upgrade_grants=dependencies.enforce_workspace_upgrade_grants,
            template_name=None,
        )
    except HTTPException as exc:
        return {"available": False, "reason": _refusal_text(exc)}
    return {"available": True, "reason": None}


async def agent_thread_upgrade_availability(
    request: Request,
    thread_id: str,
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> dict[str, Any]:
    """Body of ``GET /api/agents/threads/{thread_id}/upgrade-availability``.

    Whether a VM or a container upgrade would be accepted right now, by each
    upgrade's own pre-effect refusals; nothing is provisioned or written. The pinned agent
    asks before it offers an upgrade, so the user never gets an offer that
    can only fail (stateless upgrade design, decision 1).
    """
    await dependencies.require_internal(request)
    thread = await dependencies.store.get_thread(thread_id)
    if not thread:
        raise HTTPException(status_code=404, detail="Thread not found")
    return {
        "vm": await _vm_upgrade_availability(thread, dependencies),
        "container": await _container_upgrade_availability(thread, dependencies),
    }


async def agent_abort_thread_vm_upgrade(
    request: Request,
    thread_id: str,
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> dict[str, Any]:
    """Body of ``POST /api/agents/threads/{thread_id}/abort-vm-upgrade``."""
    await dependencies.require_internal(request)
    vm_provisioner = dependencies.vm_provisioner
    thread = await dependencies.store.get_thread(thread_id)
    if not thread:
        raise HTTPException(status_code=404, detail="Thread not found")
    if _no_vm_installed(thread):
        # Nothing to release: no install happened, or a completed abort
        # already undid it. The agent retries an abort until it gets a 200.
        return {"status": "aborted", "thread_id": thread_id, "vm_deleted": False}
    if thread.get("runtime_retirement_token") is not None or (
        thread.get("status") == "ended"
    ):
        # End releases the VM itself and finishes an abort left open (E4b).
        # A late abort would purge the disk a soft End keeps and overwrite
        # End's record of the VM; the agent stops asking on a 409.
        raise HTTPException(
            status_code=409,
            detail={"code": "vm_upgrade_abort_after_end", "retryable": False},
        )

    deleted = False
    identity = None
    if vm_provisioner.lifecycle_available:
        try:
            identity = await vm_provisioner.capture_vm_teardown_identity(
                thread_id, entity_type="thread"
            )
            disposition = await release_aborted_upgrade_vm(
                dependencies.recovery_store, vm_provisioner, thread_id, identity
            )
            deleted = disposition == "completed"
        except Exception as e:
            logger.warning(
                "abort-vm-upgrade: delete_thread_vm failed for %s: %s", thread_id, e
            )
    if not deleted:
        # An accepted/absent control-plane response is not process-zero for a
        # partitioned guest. Preserve the exact generation and retry handle;
        # marking it aborted would hide a potentially credential-capable VM
        # from both the lifecycle owner and migration 0189.
        raise HTTPException(
            status_code=503,
            detail={
                "code": "vm_process_zero_unproven",
                "retryable": True,
            },
        )
    # E4: an upgrade from the virtual tier is undone, so the Session is the
    # virtual Session its agent still serves. Any other install keeps its
    # record, marked aborted while it still names the released VM.
    if not await dependencies.store.undo_thread_vm_upgrade(
        thread_id, provision_generation=identity.provision_generation
    ):
        await dependencies.store.merge_thread_vm_context_if_provision_generation(
            thread_id,
            identity.provision_generation,
            {"status": "aborted"},
            require_not_retiring=True,
        )
    return {"status": "aborted", "thread_id": thread_id, "vm_deleted": deleted}


def _no_vm_installed(thread: Mapping[str, Any]) -> bool:
    """Whether the row provably holds no VM install (E4).

    A VM install writes ``metadata.vm.provision_generation`` before any
    controller effect, and a completed abort of an upgrade from the virtual
    tier drops ``metadata.vm``. Metadata that doesn't parse is never read as
    "nothing installed".
    """
    metadata = thread.get("metadata")
    if metadata is None:
        return True
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (TypeError, ValueError):
            return False
    if not isinstance(metadata, Mapping):
        return False
    vm = metadata.get("vm")
    if vm is None:
        return True
    return isinstance(vm, Mapping) and not vm.get("provision_generation")


async def agent_upgrade_thread_to_workspace(
    request: Request,
    thread_id: str,
    body: ThreadWorkspaceUpgradeRequest | None = None,
    *,
    dependencies: ThreadConfigUpdateDependencies,
) -> dict[str, Any]:
    """Body of ``POST /api/agents/threads/{thread_id}/upgrade-to-workspace``."""
    await dependencies.require_internal(request)
    container_provisioner = dependencies.container_provisioner
    target_tier = body.target_tier if body else None
    template_name = body.template if body else None
    control_request_id = (
        str(body.control_request_id) if body and body.control_request_id else None
    )
    if target_tier == "container":
        target_tier = "sandbox"
    if target_tier not in (None, "sandbox", "vm"):
        raise HTTPException(
            status_code=400,
            detail=(
                f"upgrade-to-workspace supports target_tier 'sandbox' or 'vm'; "
                f"got {target_tier!r}"
            ),
        )
    if template_name or target_tier is None:
        # Reads a C2 request makes before the VM request's own guard.
        async with _refuse_unrecorded_vm_upgrade(
            thread_id, control_request_id, dependencies=dependencies
        ):
            thread = await dependencies.store.get_thread(thread_id)
            if not thread:
                raise HTTPException(status_code=404, detail="Thread not found")
            if template_name:
                # A running Session takes a template only as a VM: container
                # upgrades are refused inside the agent (Kubernetes hot workspace
                # upgrades need exact runtime authority). A read-only lookup of
                # the template's tier follows the lane and protection checks, so
                # a container template gets its own refusal; the VM path's guards
                # then run before the template is rendered or anything written.
                _refuse_stateless_upgrade(thread)
                metadata = require_unprotected_workspace_upgrade(thread)
                from orchestrator.services.workspace_defaults_resolution import (
                    CONTAINER_UPGRADE_UNAVAILABLE,
                    find_readable_template,
                    work_owner,
                )
                from shared.workspace_defaults import (
                    MODE_RANK,
                    UPGRADE_REFUSED,
                    backend_mode,
                )

                owner = await work_owner(dependencies.store, thread.get("user_id"))
                _, mode = await find_readable_template(
                    dependencies.store,
                    owner,
                    project_id=_thread_project_id(thread),
                    name=template_name,
                )
                if mode != "vm":
                    raise HTTPException(409, CONTAINER_UPGRADE_UNAVAILABLE)
                current = backend_mode(_upgrade_current_backend(thread, metadata))
                if MODE_RANK[mode] <= MODE_RANK[current]:
                    raise HTTPException(400, UPGRADE_REFUSED)
                target_tier = "vm"
            else:
                current = thread_workspace_backend(thread) or "virtual"
                target_tier = "sandbox" if current in LITE_BACKENDS else "vm"

    # vm targets reuse the operator-gated VM provisioning path: it runs the same
    # enforce_workspace_upgrade_grants gate, provisions the VM, and records
    # metadata.vm. The agent then polls vm readiness and hot-swaps in place
    # exactly like the sandbox path — the swap handler (_handle_workspace_upgrade)
    # is tier-agnostic and sets sudo_action="allow" for a vm backend
    # (workspace_tier_upgrade.md Phase 2). Keeping a single client method +
    # endpoint means the agent stays uniform across tiers.
    if control_request_id is not None and target_tier != "vm":
        raise HTTPException(
            status_code=400,
            detail="control_request_id is accepted only for a VM upgrade",
        )
    if target_tier == "vm":
        result = await agent_upgrade_thread_to_vm(
            request,
            thread_id,
            dependencies=dependencies,
            template_name=template_name,
            control_request_id=control_request_id,
        )
        # The caller may have left the tier to the chain: always name it.
        return {**result, "target_tier": "vm"}

    thread = await dependencies.store.get_thread(thread_id)
    if not thread:
        raise HTTPException(status_code=404, detail="Thread not found")

    _refuse_stateless_upgrade(thread)

    metadata = require_unprotected_workspace_upgrade(thread)

    # Sec-1 — authorize the upgrade against the owner's capability grants BEFORE
    # provisioning (fail-closed). sandbox passes by default; a shell-restricted
    # owner (or a vm target without vm_workspace) is refused with 403.
    await dependencies.enforce_workspace_upgrade_grants(thread, target_tier=target_tier)

    if not (container_provisioner.is_available and container_provisioner.in_cluster):
        raise HTTPException(
            status_code=503,
            detail="Workspace container provisioning not available (no in-cluster K8s)",
        )

    # Idempotency: short-circuit if a container is already in flight or ready.
    wc = metadata.get("workspace_container") or {}
    if wc.get("status") in ("pending", "creating", "created", "ready"):
        return {
            "status": wc["status"],
            "thread_id": thread_id,
            "target_tier": "sandbox",
            "message": "Workspace container already provisioned or in progress",
        }

    # The background owner installs the exact T/G/actor provision intent under
    # the lifecycle lock before its first Kubernetes effect.  Do not publish a
    # generic pending marker here: a stale route read must lose cleanly to End.
    from orchestrator.services.workspace_lifecycle import run_session_workspace_creation

    asyncio.create_task(
        run_session_workspace_creation(
            container_provisioner.create_pinned_thread_workspace(thread_id)
        )
    )

    return {
        "status": "provisioning",
        "thread_id": thread_id,
        "target_tier": "sandbox",
    }


async def update_thread_config(
    thread_id: str,
    body: ThreadConfigPatchRequest,
    request: Request,
    *,
    dependencies: ThreadConfigUpdateDependencies,
    owner: tuple[Any, Any] | None = None,
) -> dict[str, Any]:
    """Body of ``PATCH /api/persistent/threads/{thread_id}/config``.

    ``owner`` is the ``(user, thread)`` pair the route already proved. The route
    has to run the gate in its own body — ``scripts/check_endpoint_auth.py``
    reads the audited gate from the declaration and does not follow a call into
    a service — so accepting the result keeps this a single ownership read.
    """
    if owner is None:
        owner = await dependencies.require_thread_owner(
            request, dependencies.store, thread_id
        )
    user, thread = owner
    # Connected = an agent is bound AND the thread is in a live state. A
    # suspended/ended thread can carry a stale agent_id from a crash path
    # (drain-suspend clears it, a hard pod kill may not) — no live agent
    # serves those states, so they stay editable.
    if thread.get("agent_id") and thread.get("status") not in ("suspended", "ended"):
        raise HTTPException(
            status_code=409,
            detail=(
                "Session is connected to an agent — change settings from the "
                "session's settings pane; a server-side edit would not reach "
                "the running session until its next attach."
            ),
        )
    if (
        not body.config_override
        and body.datasource_ids is None
        and body.datasource_access is None
    ):
        raise HTTPException(status_code=400, detail="No changes provided")
    config_override, selected_ds_ids = await apply_thread_config_update(
        thread_id,
        thread,
        dict(body.config_override or {}),
        body.datasource_ids,
        request=request,
        actor=user,
        datasource_access=body.datasource_access,
        dependencies=dependencies,
    )
    return {
        "status": "updated",
        "config_override": hide_transport_credentials(
            redact_config_override(config_override)
        ),
        "datasource_ids": selected_ds_ids,
        "effective": (
            "next_turn"
            if thread.get("execution_lane") == "stateless"
            else "next_attach"
        ),
    }


__all__ = [
    "ThreadConfigStore",
    "ThreadConfigUpdateDependencies",
    "agent_abort_thread_vm_upgrade",
    "agent_thread_upgrade_availability",
    "agent_update_thread_config",
    "agent_upgrade_thread_to_vm",
    "agent_upgrade_thread_to_workspace",
    "apply_thread_config_update",
    "apply_thread_config_update_locked",
    "config_change_summary",
    "protected_cloud_mutation_marker",
    "require_unprotected_workspace_upgrade",
    "update_thread_config",
]
