"""Persistent-session admission: the create funnel and the session list.

Extracted verbatim from ``orchestrator.main`` (R1.B06 lane B, census group
``S_ADMISSION``). ``POST /api/persistent/threads`` is the only path that raises
a session — ordinary, Officer, conference, review and protected-cloud alike —
so every refusal in it is a contract and none of them is re-derived here.

The operation is split along the seams it already had, not into helpers:

* :func:`build_session_config_override` — the per-session override rebuild.
  Pure: request fragment in, validated fragment plus the "ignored keys" warn
  list out. It never reads the store, so the rule that a nested ``llm``/
  ``delegation``/``workspace``/``tools``/``officer`` block is carried (or named
  as dropped) is testable on its own.
* :func:`select_thread_datasources` — the three-way selection origin
  (``explicit`` / ``default`` / ``native_default``) plus its provenance stamp.
* :func:`resolve_thread_creation_plan` — every admission decision and every
  refusal, ending in the exact ``create_thread`` INSERT arguments. Nothing here
  has a side effect outside the request.
* :func:`commit_thread_creation` — the INSERT and the durable registrations
  that must not be observable before it (Officer post claim, conference hold,
  virtual binding, mounts, protected engage).
* :func:`provision_thread_workspace`, :func:`setup_thread_gitea`,
  :func:`setup_thread_main_cloud`, :func:`schedule_thread_agent` — the
  actuation forks, in their original order.

Ordering and fail-closed properties preserved literally:

* **Scope is authorized before anything else is read.** An invalid project
  request fails before any account, expert or connector work happens.
* **Physical state is materialized into the request layer once.** The resolved
  workspace backend and the resolved Officer/conference class are frozen into
  ``config_override`` at create, so a later expert or account edit cannot make
  the persisted runtime disagree with the workspace already provisioned or move
  a live thread onto a different wake plane.
* **Every protected-cloud incompatibility is a 422 with its own code** —
  ``protected_cloud_unsupported_workspace`` and
  ``protected_cloud_unsupported_session_class`` — and a protected session is
  pinned to the dedicated lane regardless of the stateless gate.
* **Officer authority is refused twice.** The pre-INSERT check avoids minting a
  thread that would immediately stand down; the atomic
  ``register_project_officer_thread`` claim after the INSERT is the authority,
  and a rival that slipped past the pre-check is stood down through the injected
  End funnel (B09) rather than a re-implemented retirement.
* **Gitea and main-cloud setup are awaited before the agent is assigned**, so
  the agent's workspace-readiness poll can never observe ``ready`` before
  ``git_remote_url`` exists.

Every collaborator arrives per invocation through
:class:`ThreadAdmissionDependencies`. That is not ceremony: ``postgres_db``, the
provisioner singletons, the feature gates and a dozen main-owned callables are
rebound by tests on ``orchestrator.main``, and several are owned by other
batches entirely (B09 End, B07 Officer conferences, B05 lane scheduling and
grants). Resolving any of them in this module's namespace would make a rebind on
main green but inert (port contract §P3).
"""

from __future__ import annotations

import asyncio
import time
import copy
import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Protocol
from uuid import uuid4

from fastapi import HTTPException, Request

from shared.permission_modes import DEFAULT_PERMISSION_MODE, normalize_permission_mode
from orchestrator.database.postgres import (
    DatasourceMaterializationAuthorizationError,
    DatasourcePolicyConflictError,
    SessionListCursorError,
)
from orchestrator.schemas.inline_expert import InlineExpertSelection
from orchestrator.schemas.thread_admission import ThreadCreateRequest
from orchestrator.security.access import (
    mcp_scope_project_id,
    redact_config_override,
)
from orchestrator.services.cloud_connector_mounts import (
    CLOUD_MOUNT_RULE_KEY,
    CLOUD_OUTBOX_KEY,
    CONNECTOR_RULE,
)
from orchestrator.services.config_overrides import validated_config_name
from orchestrator.services.connector_drivers.cloud_outbox import CloudOutboxDriver
from orchestrator.services.connector_access import (
    PROTECTED,
    ConnectorAccessError,
    SelectionAccess,
    resolve_selection_access,
    strict_selection_rows,
)
from orchestrator.services.connector_refs import (
    connector_access_requests,
    refuse_connector_selector_conflict,
    resolve_execution_connectors,
)
from orchestrator.services.config_resolver import resolve_config
from orchestrator.services.in_pod_mount import InPodPlaneSettings
from orchestrator.services.model_availability import render_fallback_notice
from orchestrator.services.default_experts import (
    DefaultExpertUnavailable,
    ExpertSelectionError,
    resolve_root_expert,
)
from orchestrator.services.job_datasource_selection import (
    datasource_selection_provenance,
)
from orchestrator.services.managed_repository_authority import (
    ManagedRepositoryAuthorityError,
    create_managed_repository,
    ensure_managed_repository_authority,
    revoke_and_delete_managed_repository,
)
from orchestrator.services.manifest_runtime_ownership import (
    require_srw_expert_configuration,
)
from orchestrator.services.session_class_policy import (
    materialized_session_class_override,
)
from orchestrator.services.session_create_overrides import (
    SessionOverrideError,
    bridge_nested_delegation_override,
    bridge_nested_llm_override,
    effective_officer_post_owned_refusal,
    ignored_override_paths,
    validated_reasoning_level,
    validated_session_officer_override,
)
from orchestrator.services.session_cloud_preparation import (
    create_session_outbox,
    outbox_selected,
)
from orchestrator.services.session_runtime_admission import thread_runtime_authority
from orchestrator.services.session_tool_policy import validated_tool_overrides
from orchestrator.services.session_workspace_policy import (
    validated_session_workspace_override,
)
from orchestrator.services.thread_project_authorization import (
    ThreadProjectAuthorizationDependencies,
    thread_creation_project_ids,
)
from orchestrator.services.workspace_binding import (
    ensure_virtual_thread_workspace_binding,
)
from orchestrator.services.workspace_defaults_resolution import network_http_error
from orchestrator.services.workspace_tier_policy import backend_from_override
from shared.connectors.contract import AccessContext
from shared.backend_kinds import LITE_BACKENDS
from shared.expert_reference import ExpertReferenceConflict, resolve_expert_selection
from shared.network_tiers import InvalidNetworkSettings, NetworkTierRefused
from shared.runtime.core.loader import canonical_config_name

logger = logging.getLogger(__name__)


class ThreadAdmissionStore(Protocol):
    async def get_user_settings(self, user_id: str) -> dict[str, Any] | None: ...

    async def get_thread(self, thread_id: str) -> dict[str, Any] | None: ...

    async def create_thread(self, **kwargs: Any) -> str: ...

    async def get_officer_thread_for_project(
        self, project_id: str
    ) -> dict[str, Any] | None: ...

    async def register_project_officer_thread(
        self, project_id: str, thread_id: str, **kwargs: Any
    ) -> dict[str, Any] | None: ...

    async def decommission_project_officer(
        self, project_id: str, thread_id: str, **kwargs: Any
    ) -> Any: ...

    async def list_protected_selection_rows(
        self, thread_id: str
    ) -> list[dict[str, Any]]: ...

    async def list_threads(self, **kwargs: Any) -> dict[str, Any]: ...

    async def merge_thread_workspace_context(
        self, thread_id: str, patch: dict[str, Any]
    ) -> Any: ...

    async def bind_thread_managed_repository(
        self, thread_id: str, *, repo_name: str, clean_url: str
    ) -> bool: ...

    async def update_thread_main_cloud(self, thread_id: str, **kwargs: Any) -> Any: ...

    def thread_advisory_lock(self, thread_id: str) -> Any: ...


@dataclass(frozen=True)
class ThreadAdmissionDependencies:
    """Collaborators for one session-admission request, resolved per invocation.

    ``store`` is main's ``postgres_db``; the six client/provisioner fields are
    its singletons. Everything else is a main-owned callable, grouped by why it
    cannot simply be imported here:

    *Feature gates* (§P1 — passed as callables so the live value is read):
    ``is_experts_db_enabled``, ``user_experts_enabled``,
    ``datasource_defaults_on_omission``, ``is_protected_cloud_mode_enabled``.

    *Other batches' authorities* (§P2/§P10 — consumed, never re-implemented):
    ``end_thread_flow`` (B09 retirement), ``can_manage_project_officer`` /
    ``find_open_conference_thread`` / ``inherit_conference_brain`` /
    ``hold_officer_for_conference`` / ``provision_commissioned_officer`` /
    ``validated_post_owned_officer_create_fragment`` /
    ``enforce_officer_auto_pull_release`` (B07 Officer),
    ``schedule_stateless_workspace_ensure`` (B05 request-path scheduling),
    ``schedule_protected_engage`` / ``record_protected_error`` (B04 cloud).

    *B05 policy reached through main's dependency objects* — the service needs
    a dependency argument this module has no business building:
    ``resolve_session_account_defaults``, ``prefetch_roster_refs``,
    ``resolve_thread_execution_lane``, ``enforce_session_create_grants``,
    ``check_vm_permission``, ``resolve_cloud_session_url``.

    *Sibling admission policy*, injected rather than called directly so a test
    that rebinds it on main still steers this path:
    ``authorize_thread_project_ids``, ``authorize_thread_datasource_selection``.

    *Guards and the rest of the funnel*: ``enforce_readiness_gate``,
    ``require_approved_user``, ``find_idle_persistent_agent``,
    ``send_session_attach``, ``redact_thread_metadata``.
    """

    store: ThreadAdmissionStore
    gitea_client: Any
    main_cloud_router: Any
    agent_provisioner: Any
    container_provisioner: Any
    docker_provisioner: Any
    persistent_provisioner: Any
    vm_provisioner: Any

    enforce_readiness_gate: Callable[[], Awaitable[None]]
    require_approved_user: Callable[..., Awaitable[dict[str, Any]]]

    is_experts_db_enabled: Callable[[], bool]
    user_experts_enabled: Callable[[], Awaitable[bool]]
    datasource_defaults_on_omission: Callable[[], bool]
    is_protected_cloud_mode_enabled: Callable[[], bool]

    authorize_thread_project_ids: Callable[..., Awaitable[list[str]]]
    authorize_thread_datasource_selection: Callable[
        ..., Awaitable[tuple[list[str], dict[str, int]]]
    ]

    resolve_session_account_defaults: Callable[..., Awaitable[dict[str, Any]]]
    prefetch_roster_refs: Callable[..., Awaitable[Any]]
    resolve_thread_execution_lane: Callable[..., str]
    enforce_session_create_grants: Callable[..., Awaitable[Any]]
    check_vm_permission: Callable[..., Awaitable[Any]]
    resolve_cloud_session_url: Callable[..., str | None]

    validated_post_owned_officer_create_fragment: Callable[[Any], dict[str, Any] | None]
    enforce_officer_auto_pull_release: Callable[[Any], None]
    can_manage_project_officer: Callable[..., Awaitable[bool]]
    find_open_conference_thread: Callable[[str], Awaitable[dict[str, Any] | None]]
    inherit_conference_brain: Callable[..., list[str]]
    hold_officer_for_conference: Callable[..., Awaitable[None]]
    provision_commissioned_officer: Callable[..., Awaitable[None]]
    end_thread_flow: Callable[..., Awaitable[dict[str, Any]]]

    schedule_stateless_workspace_ensure: Callable[[str], Any]
    schedule_protected_engage: Callable[..., Any]
    record_protected_error: Callable[..., Awaitable[None]]

    find_idle_persistent_agent: Callable[[], Awaitable[dict[str, Any] | None]]
    send_session_attach: Callable[..., Awaitable[bool]]
    provision_or_assign: Callable[..., Awaitable[None]]
    redact_thread_metadata: Callable[[dict[str, Any]], dict[str, Any]]

    # *Expert selection*: whether a bundled `expert` slug is in the catalogue,
    # and the installed SRW harness image an inline expert's explicit image
    # must equal (the image the execution snapshot records).
    bundled_expert_exists: Callable[[str], bool]
    srw_image: Callable[[], str]

    def project_dependencies(self) -> ThreadProjectAuthorizationDependencies:
        """Dependencies for the sibling project-policy module."""
        return ThreadProjectAuthorizationDependencies(store=self.store)


@dataclass(frozen=True)
class ThreadCreationPlan:
    """Everything admission decided, and nothing it did.

    Built by :func:`resolve_thread_creation_plan` and consumed by the commit and
    actuation steps. It is frozen because the INSERT arguments and the resolved
    physical class must not be re-derived downstream (port contract §P6).
    """

    config_name: str
    config_override: dict[str, Any]
    effective_create_config: dict[str, Any]
    effective_project_ids: list[str]
    primary_project_id: str | None
    selected_datasource_ids: list[str]
    execution_lane: str
    thread_backend: str | None
    lite_session: bool
    vm_session: bool
    use_k8s: bool
    create_kwargs: dict[str, Any]
    ignored_override_keys: list[str] = field(default_factory=list)
    # Account model preferences that could no longer run and were replaced by
    # the system default (unavailable_model_handling.md D2), rendered for the
    # owner. Additive in the create response.
    model_notices: list[str] = field(default_factory=list)
    officer_requested: bool = False
    explicit_officer_commission: bool = False
    # Whether one attached cloud folder is bound at ``protected`` (the
    # session's protected marker is derived from it), and every strict
    # connector's resolved level (``metadata.datasource_access``).
    protected: bool = False
    datasource_access: dict[str, str | None] = field(default_factory=dict)


def build_session_config_override(
    request_body: ThreadCreateRequest,
    *,
    user_id: str,
    dependencies: ThreadAdmissionDependencies,
) -> tuple[dict[str, Any], list[str]]:
    """Rebuild the explicit per-session override layer from one create request.

    Returns ``(config_override, ignored_override_keys)``. The warn list is
    computed BEFORE the server-owned Officer Post fragment is folded in, so a
    trusted commission never shows up as a key the caller sent.
    """
    config_override: dict[str, Any] = {}

    # Per-session overrides from request (take priority over user defaults)
    if request_body.model:
        config_override.setdefault("llm", {})["model"] = request_body.model
    if request_body.temperature is not None:
        config_override.setdefault("llm", {})["temperature"] = request_body.temperature
    if request_body.reasoning_level:
        # Same bridge as model/temperature — without it a requested effort
        # would be silently dropped by this validated-fragments rebuild
        # (the exact trap that once ate the officer block). Vocabulary
        # check here; the family capability still clamps at attach.
        config_override.setdefault("llm", {})["reasoning_level"] = (
            validated_reasoning_level(request_body.reasoning_level)
        )
    # The same three LLM keys may arrive NESTED under config_override.llm
    # — that is how the New Session form sends reasoning_level and
    # temperature (it lifts only model + permission_mode to top-level
    # fields), and how API/MCP callers naturally write them. The rebuild
    # above never read that shape, so a create-time "max" was dropped on
    # every ordinary session. Top-level fields keep winning; a malformed
    # nested value is a 400 here, never a silent drop.
    try:
        bridge_nested_llm_override(
            request_body.config_override,
            config_override,
            validate_reasoning_level=validated_reasoning_level,
        )
        # The Delegation toggle writes `tools.delegation` (names) AND
        # `delegation.enabled` (the explicit-grant gate); the tools half
        # is bridged below, this carries the gate — without it the agent
        # logs "configured tool(s) did not bind" for all five.
        bridge_nested_delegation_override(request_body.config_override, config_override)
    except SessionOverrideError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    # The agent reads its permission mode from config.interactive.permission_mode
    # (src/api/persistent_session.py), NOT from the threads.permission_mode
    # column — so a per-session choice only reaches the agent if it lands in
    # config_override, exactly like the model/temperature bridges above and the
    # runtime PATCH path (agent_update_thread_config). Without this, picking a
    # non-default mode in the New Session form was silently dropped and every
    # session booted "supervised". Field is str|None: omitted → keep the user
    # default applied above; present → it wins.
    if request_body.permission_mode:
        config_override.setdefault("interactive", {})["permission_mode"] = (
            request_body.permission_mode
        )

    # Per-session WORKSPACE TIER from the New Session "Backend" selector.
    # The cockpit sends it nested under request_body.config_override
    # ({"workspace": {"backend": ..., "max_read_words": ..., ...}}).
    # ThreadCreateRequest historically declared no config_override field, so
    # Pydantic dropped it and create_thread rebuilt the override only from
    # model/temperature/permission_mode — every session booted the default
    # (sandbox) regardless of the dropdown, because the provisioning fork
    # below keys off backend_from_override(config_override). Honor the
    # validated workspace sub-dict here (no creds); the backend must land in
    # config_override now because the workspace is provisioned synchronously
    # at create — unlike the other Advanced settings it can't be a runtime
    # PATCH. Tool groups are validated against the registry just below.
    req_workspace = validated_session_workspace_override(request_body.config_override)
    if req_workspace:
        config_override.setdefault("workspace", {}).update(req_workspace)
    # EVERY tool category the request names, not four of them. The form
    # renders twelve and writes `tools.<cat>: []` for each one unticked;
    # copying across only the four allowlisted groups meant the other eight
    # restrictions were shown to the user, accepted by the API, and thrown
    # away. Names are checked against their own registry category, so a
    # smuggled `tools.canvas: ["run_command"]` is a 400 rather than a shell
    # tool. Grants are still enforced below on the fully resolved config.
    req_tool_groups = validated_tool_overrides(request_body.config_override)
    if req_tool_groups:
        config_override.setdefault("tools", {}).update(req_tool_groups)
    # Officer (centurion) block — must be denormalized into thread
    # metadata for the orchestrator's SQL machinery (centurion.md §4).
    req_officer = validated_session_officer_override(request_body.config_override)
    if req_officer:
        config_override.setdefault("officer", {}).update(req_officer)
    # Warn phase of a strict contract (KEP-2885 shape: Ignore → Warn →
    # Strict): every nested key the rebuild above did not carry is named
    # in the log and echoed on the response, so the next dropped field is
    # visible on day one instead of found in a session weeks later.
    ignored_override_keys = ignored_override_paths(
        request_body.config_override, config_override
    )
    if ignored_override_keys:
        logger.warning(
            "Thread create ignored config_override keys for user %s: %s",
            user_id[:8],
            ", ".join(ignored_override_keys),
        )
    trusted_post_officer = dependencies.validated_post_owned_officer_create_fragment(
        request_body._officer_post_config_snapshot
    )
    if trusted_post_officer is not None:
        # The only bridge for unattended/spend authority into a runtime.
        # It is derived from the exact durable snapshot whose generation is
        # revalidated under the Post lock at registration below.
        config_override.setdefault("officer", {}).update(trusted_post_officer)
    return config_override, ignored_override_keys


async def select_thread_datasources(
    request_body: ThreadCreateRequest,
    user: dict[str, Any],
    *,
    thread_backend: str | None,
    effective_project_ids: list[str],
    dependencies: ThreadAdmissionDependencies,
) -> tuple[list[str], dict[str, int], dict[str, Any]]:
    """Materialize one complete selection with the thread row.

    An explicit list (the cockpit's reviewed array, ``execution`` refs) is
    exactly what attaches: ``[]`` attaches nothing, the project's own
    connectors included. Omission attaches the session's own connectors (its
    projects' knowledge base and cloud folder, ``native_default``), plus every
    other default when the caller asks (``use_datasource_defaults``) or the
    deployment attaches defaults on omission. Returns
    ``(ids, policy_revisions, provenance)``.
    """
    ids, revisions, provenance, _access = await _select_thread_datasources(
        request_body,
        user,
        thread_backend=thread_backend,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
    )
    return ids, revisions, provenance


async def _select_thread_datasources(
    request_body: ThreadCreateRequest,
    user: dict[str, Any],
    *,
    thread_backend: str | None,
    effective_project_ids: list[str],
    dependencies: ThreadAdmissionDependencies,
) -> tuple[list[str], dict[str, int], dict[str, Any], dict[str, str]]:
    """:func:`select_thread_datasources`, and the level each
    ``execution.connectors`` entry asks for, by connector id."""
    requested_ids = request_body.datasource_ids or []
    execution_access: dict[str, str] = {}
    if request_body.execution is not None:
        # Connector refs are an explicit selection of the ids they name: the
        # same branch, the same authorization, the same snapshot.
        requested_ids = await resolve_execution_connectors(
            dependencies.store,
            request_body.execution,
            owner_id=str(user["id"]),
            project_id=(
                effective_project_ids[0] if len(effective_project_ids) == 1 else None
            ),
            accepts_access=True,
        )
        execution_access = connector_access_requests(
            request_body.execution, requested_ids
        )
    if (
        "datasource_ids" in request_body.model_fields_set
        or request_body.execution is not None
    ):
        thread_selection_origin = "explicit"
        (
            selected_thread_datasource_ids,
            selected_thread_datasource_revisions,
        ) = await dependencies.authorize_thread_datasource_selection(
            user,
            requested_ids,
            workspace_backend=thread_backend,
            target_project_ids=effective_project_ids,
            effective_work_owner_id=str(user["id"]),
            execution_kind="session",
        )
    else:
        from orchestrator.services.datasource_policy import (
            DatasourceUnavailableError,
            default_datasource_selection,
        )

        every_default = bool(
            request_body.use_datasource_defaults
            or dependencies.datasource_defaults_on_omission()
        )
        thread_selection_origin = "default" if every_default else "native_default"
        try:
            (
                selected_thread_datasource_ids,
                selected_thread_datasource_revisions,
            ) = await default_datasource_selection(
                dependencies.store,
                str(user["id"]),
                effective_project_ids,
                thread_backend,
                execution_kind="session",
                native_only=not every_default,
            )
        except DatasourceUnavailableError as exc:
            raise HTTPException(
                status_code=403,
                detail="One or more selected connectors are unavailable",
            ) from exc

    thread_selection_provenance = await datasource_selection_provenance(
        datasource_ids=selected_thread_datasource_ids,
        policy_revisions=selected_thread_datasource_revisions,
        origin=thread_selection_origin,
        effective_work_owner_id=str(user["id"]),
        actor=user,
        project_ids=effective_project_ids,
        creation_path="persistent_thread_rest",
    )
    return (
        selected_thread_datasource_ids,
        selected_thread_datasource_revisions,
        thread_selection_provenance,
        execution_access,
    )


async def resolve_session_access(
    request_body: ThreadCreateRequest,
    user: dict[str, Any],
    *,
    selected_ids: list[str],
    execution_access: dict[str, str],
    effective_project_ids: list[str],
    primary_project_id: str | None,
    effective_backend: str | None,
    officer: bool,
    dependencies: ThreadAdmissionDependencies,
) -> tuple[SelectionAccess, list[dict[str, Any]]]:
    """The level of every attached connector with access levels (main cloud
    slice 5), from ``datasource_access``, ``execution.connectors.*.access``
    and the deprecated ``protected_cloud`` alias, or the request's 422; and
    those connectors' rows (``strict_selection_rows``).

    The alias asks for the session project's own cloud folder at
    ``protected``; it is refused when that folder is not selected
    (``protected_cloud_requires_folder``) or ``datasource_access`` gives it
    another level (``protected_cloud_conflict``), never ignored. A
    protected level needs the Container tier
    (``protected_cloud_unsupported_workspace``) and an ordinary session
    (``protected_cloud_unsupported_session_class``); then every level is
    resolved by the one rule (``connector_access.resolve_selection_access``).
    """
    from shared.connectors.platform import project_cloud_key

    requested: dict[str, str] = dict(request_body.datasource_access or {})
    for datasource_id, level in execution_access.items():
        if requested.get(datasource_id, level) != level:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "connector_access_conflict",
                    "message": (
                        "datasource_access and execution.connectors ask for "
                        "different levels of one connector"
                    ),
                    "datasource_id": datasource_id,
                },
            )
        requested[datasource_id] = level
    rows = await strict_selection_rows(
        dependencies.store, selected_ids, effective_project_ids
    )
    own_key = project_cloud_key(primary_project_id) if primary_project_id else None
    own_folder = next(
        (
            str(row["id"])
            for row in rows
            if own_key is not None and row.get("managed_key") == own_key
        ),
        None,
    )
    if request_body.protected_cloud:
        if own_folder is None or own_folder not in selected_ids:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "protected_cloud_requires_folder",
                    "message": (
                        "protected_cloud protects the session project's own "
                        "cloud folder, which this session does not attach"
                    ),
                },
            )
        if requested.get(own_folder, PROTECTED) != PROTECTED:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "protected_cloud_conflict",
                    "message": (
                        "protected_cloud asks for the project's cloud folder at "
                        f"protected, datasource_access for {requested[own_folder]!r}"
                    ),
                    "datasource_id": own_folder,
                },
            )
        requested[own_folder] = PROTECTED
    if PROTECTED in requested.values():
        if effective_backend != "sandbox":
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "protected_cloud_unsupported_workspace",
                    "message": (
                        "Protected cloud sessions require the Container workspace tier."
                    ),
                },
            )
        if officer:
            raise HTTPException(
                status_code=422,
                detail={
                    "code": "protected_cloud_unsupported_session_class",
                    "message": (
                        "Protected cloud sessions are not supported for the "
                        "background Officer runtime."
                    ),
                },
            )
    ctx = AccessContext(
        workspace_backend=effective_backend,
        officer=officer,
        protected_mode_enabled=dependencies.is_protected_cloud_mode_enabled(),
        execution="session",
    )
    try:
        resolved = await resolve_selection_access(
            dependencies.store,
            owner_id=str(user["id"]),
            datasource_ids=selected_ids,
            project_ids=effective_project_ids,
            requested=requested,
            ctx=ctx,
            rows=rows,
        )
    except ConnectorAccessError as exc:
        raise HTTPException(status_code=422, detail=exc.detail) from exc
    return resolved, rows


async def frozen_protected_source(
    connector_id: str,
    rows: list[dict[str, Any]],
    *,
    dependencies: ThreadAdmissionDependencies,
) -> dict[str, Any]:
    """The protected folder a new session records (``thread_protected_sources``),
    from the cloud_folder connector bound at protected, or a 422.

    Built from the connector's config, never looked up again: the project,
    its installation and the folder handle verbatim, and
    ``projects/<slug>`` from the project's name now, so a later rename or
    re-point never changes what a staged review applies to. A folder the
    protected reader cannot be made for (no project, a handle that is not a
    Nextcloud Group Folder's) is refused here, not at engage.
    """
    from orchestrator.services.cloud_staging.source_identity import (
        ProtectedMountSourceIdentity,
    )
    from orchestrator.services.thread_mount_rows import slugify_mount_name

    row = next((row for row in rows if str(row.get("id")) == connector_id), None)
    config = (row or {}).get("config") or {}
    project = (
        await dependencies.store.get_project(str(config["project_id"]))
        if config.get("project_id")
        else None
    )
    source = {
        "id": str(uuid4()),
        "datasource_id": connector_id,
        "mount_kind": "project",
        "source_kind": "project_folder",
        "source_ref": str(config.get("project_id") or ""),
        "target_path": f"projects/{slugify_mount_name(str((project or {}).get('name') or ''))}",
        "backend_id": config.get("backend_id"),
        "backend_instance_id": config.get("backend_instance_id"),
        "cloud_handle": config.get("folder_handle"),
    }
    if (
        config.get("folder_kind") != "project"
        or not project
        or ProtectedMountSourceIdentity.from_mount_row(source) is None
    ):
        raise HTTPException(
            status_code=422,
            detail={
                "code": "protected_cloud_source_invalid",
                "message": (
                    "This cloud folder cannot be protected: it is not a "
                    "project's Nextcloud Group Folder"
                ),
                "datasource_id": connector_id,
            },
        )
    return source


async def _cloud_rows_a_container_gets(
    request_body: ThreadCreateRequest,
    user: dict[str, Any],
    *,
    effective_project_ids: list[str],
    dependencies: ThreadAdmissionDependencies,
) -> list[dict[str, Any]]:
    """The cloud connectors this request's selection holds on a Container
    and not on a Virtual Session.

    A Virtual Session serves a cloud folder and the session outbox itself
    (features/cloud_folders_on_virtual_sessions.md), so the two tiers differ
    only where the requested level is not offered on Virtual: a ``protected``
    folder, or a provider the Virtual delivery does not serve yet. Only those
    rows make a defaulted Virtual a Container (owner 2026-10-28, ruling 8).
    """
    try:
        container_ids = (
            await _select_thread_datasources(
                request_body,
                user,
                thread_backend="sandbox",
                effective_project_ids=effective_project_ids,
                dependencies=dependencies,
            )
        )[0]
    except HTTPException:
        # A refused selection is refused again, on the tier it really gets.
        return []
    if not container_ids:
        return []
    try:
        virtual_ids = set(
            (
                await _select_thread_datasources(
                    request_body,
                    user,
                    thread_backend="virtual",
                    effective_project_ids=effective_project_ids,
                    dependencies=dependencies,
                )
            )[0]
        )
    except HTTPException:
        virtual_ids = set()
    from orchestrator.services.cloud_connector_mounts import cloud_mount_driver
    from shared.connectors.platform import project_cloud_key

    rows = await dependencies.store.resolve_datasources_for_thread(
        datasource_ids=container_ids
    )
    cloud_rows = [row for row in rows or [] if cloud_mount_driver(row) is not None]
    if not cloud_rows:
        return []
    # The level each connector is asked for: ``datasource_access``, the
    # execution's connector refs, and the legacy ``protected_cloud`` flag
    # (the project's own folder at protected), as the create resolves them.
    requested: dict[str, str] = dict(request_body.datasource_access or {})
    if request_body.execution is not None:
        requested.update(
            connector_access_requests(request_body.execution, container_ids)
        )
    own_key = (
        project_cloud_key(effective_project_ids[0])
        if request_body.protected_cloud and len(effective_project_ids) == 1
        else None
    )
    # The owner's main-cloud provider, when the deployment has one: an outbox
    # names no provider itself, and whether Virtual serves it is the
    # provider's cell in the matrix.
    router = dependencies.main_cloud_router
    provider: str | None = None
    if getattr(router, "active_instance_id", None) is not None:
        try:
            provider = getattr(router.for_owner(user), "backend_id", None) or None
        except Exception:
            provider = None
    virtual = AccessContext(
        workspace_backend="virtual",
        protected_mode_enabled=dependencies.is_protected_cloud_mode_enabled(),
        execution="session",
        main_cloud_backend=provider,
    )
    left_out: list[dict[str, Any]] = []
    for row in cloud_rows:
        connector_id = str(row.get("id"))
        if connector_id not in virtual_ids:
            left_out.append(row)  # the tier refuses the connector itself
            continue
        driver = cloud_mount_driver(row)
        offered = driver.offered_access(row, virtual) if driver is not None else ()
        wanted = requested.get(connector_id)
        if wanted is None and own_key is not None and row.get("managed_key") == own_key:
            wanted = PROTECTED
        if not offered or (wanted is not None and wanted not in offered):
            left_out.append(row)
    return left_out


async def _container_allowed(
    user: dict[str, Any],
    *,
    effective_project_ids: list[str],
    dependencies: ThreadAdmissionDependencies,
    shell_tools: list[str] | None = None,
) -> bool:
    """Whether this install runs containers and the owner may use one, with
    ``shell_tools`` in it when they are named."""
    provisioners = (dependencies.container_provisioner, dependencies.docker_provisioner)
    if not any(getattr(p, "is_available", False) for p in provisioners):
        return False
    fragment: dict[str, Any] = {"workspace": {"backend": "sandbox"}}
    if shell_tools:
        fragment["tools"] = {"shell": list(shell_tools)}
    try:
        await dependencies.enforce_session_create_grants(
            fragment,
            user_id=str(user["id"]),
            project_ids=effective_project_ids,
        )
    except HTTPException:
        return False
    return True


async def cloud_folders_need_a_container(
    user: dict[str, Any],
    *,
    project_id: str | None,
    datasource_ids: list[str] | None = None,
    datasource_access: dict[str, str] | None = None,
    dependencies: ThreadAdmissionDependencies,
) -> bool:
    """Whether a default Session in ``project_id`` gets a Container for its
    cloud connectors.

    The New Session form's prediction of the rule in
    ``resolve_thread_creation_plan``, for the connectors the form will
    submit: ``datasource_ids`` once its user changed them, else the
    defaults its picker starts from, and ``datasource_access`` the levels
    it asks for (a ``protected`` folder is what still needs a Container,
    features/cloud_folders_on_virtual_sessions.md).
    """
    request_body = (
        ThreadCreateRequest(
            project_id=project_id,
            use_datasource_defaults=True,
            datasource_access=datasource_access or None,
        )
        if datasource_ids is None
        else ThreadCreateRequest(
            project_id=project_id,
            datasource_ids=list(datasource_ids),
            datasource_access=datasource_access or None,
        )
    )
    try:
        effective_project_ids = await dependencies.authorize_thread_project_ids(
            user, thread_creation_project_ids(request_body, user)
        )
    except HTTPException:
        # The create is refused anyway; the form names no tier for it.
        return False
    return bool(
        await _cloud_rows_a_container_gets(
            request_body,
            user,
            effective_project_ids=effective_project_ids,
            dependencies=dependencies,
        )
    ) and await _container_allowed(
        user,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
    )


async def cloud_folders_can_take_a_container(
    user: dict[str, Any],
    *,
    project_id: str | None,
    dependencies: ThreadAdmissionDependencies,
) -> bool:
    """Whether a cloud folder would take a default Session in ``project_id``
    to a Container: the tier runs here and its owner may use it. The New
    Session form keeps its cloud folders selectable on a Virtual default
    then, since ticking one changes the tier rather than being refused."""
    request_body = ThreadCreateRequest(project_id=project_id)
    try:
        effective_project_ids = await dependencies.authorize_thread_project_ids(
            user, thread_creation_project_ids(request_body, user)
        )
    except HTTPException:
        return False
    return await _container_allowed(
        user,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
    )


def _shell_tool_names(config: dict[str, Any]) -> list[str]:
    """The shell tools a resolved config binds once its workspace has one."""
    from shared.runtime.core.loader import _has_shell_tools

    tools = config.get("tools")
    names = tools.get("shell") if isinstance(tools, dict) else None
    named = [str(name) for name in names] if isinstance(names, (list, tuple)) else []
    return named if _has_shell_tools(set(named)) else []


async def _expert_shell_takes_a_container(
    config: dict[str, Any],
    workspace_selection: dict[str, Any] | None,
    user: dict[str, Any],
    *,
    effective_project_ids: list[str],
    dependencies: ThreadAdmissionDependencies,
) -> bool:
    """Whether a Session on the installation's Virtual default gets a
    Container for its Expert's shell tools.

    Without it the first command waits for an upgrade in the middle of the
    answer. Only the installation's default moves: a request, a Project that
    set its Sessions to Virtual and an installation without any workspace
    keep what they chose, and so does an Officer, whose post names its own.
    """
    sources = (workspace_selection or {}).get("sources") or {}
    if sources.get("tier") != "installation":
        return False
    if backend_from_override(config) != "virtual":
        return False
    if materialized_session_class_override(config)["enabled"]:
        return False
    shell_tools = _shell_tool_names(config)
    return bool(shell_tools) and await _container_allowed(
        user,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
        shell_tools=shell_tools,
    )


async def expert_shell_takes_a_container(
    user: dict[str, Any],
    *,
    project_id: str | None,
    config: dict[str, Any],
    workspace_selection: dict[str, Any] | None,
    dependencies: ThreadAdmissionDependencies,
) -> bool:
    """The New Session form's prediction of
    :func:`_expert_shell_takes_a_container`, for its resolved config."""
    try:
        effective_project_ids = await dependencies.authorize_thread_project_ids(
            user,
            thread_creation_project_ids(
                ThreadCreateRequest(project_id=project_id), user
            ),
        )
    except HTTPException:
        # The create is refused anyway; the form names no tier for it.
        return False
    return await _expert_shell_takes_a_container(
        config,
        workspace_selection,
        user,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
    )


async def resolve_thread_creation_plan(
    request_body: ThreadCreateRequest,
    user: dict[str, Any],
    *,
    dependencies: ThreadAdmissionDependencies,
) -> ThreadCreationPlan:
    """Every admission decision for one create request, and no side effect.

    Raises the create path's refusals in their original order: project scope,
    expert selection, override validity, Officer release/post authority,
    conference single-writer, connector policy, the connectors' access
    levels with protected-cloud compatibility (protected is a connector's
    level, so it is known only once the selection is), VM availability and
    capability grants.
    """
    # Project scope is needed for both selection precedence and grant
    # resolution, so authorize it before choosing the expert. A new Session
    # has one project or none: thread_creation_project_ids refuses a second
    # one with 422 before any lookup.
    refuse_connector_selector_conflict(request_body)
    requested_project_ids = thread_creation_project_ids(request_body, user)
    effective_project_ids = await dependencies.authorize_thread_project_ids(
        user, requested_project_ids
    )
    # The Session's one project, if any, is its primary: threads.project_id
    # and the Project layer of the defaults chain (experts, workspace,
    # config). project_id and project_ids name the same project here.
    primary_project_id = (
        str(request_body.project_id)
        if request_body.project_id
        else (effective_project_ids[0] if len(effective_project_ids) == 1 else None)
    )

    # Account preferences are fallback values, not request overrides. Keep
    # them below the selected expert during both create-time provisioning
    # and every later attach. Fetch them only after scope authorization so
    # an invalid project request fails before any unrelated account work.
    all_user_settings = await dependencies.store.get_user_settings(str(user["id"]))
    account_notices: list[dict[str, Any]] = []
    account_defaults = await dependencies.resolve_session_account_defaults(
        str(user["id"]), all_user_settings or {}, notices=account_notices
    )
    model_notices = list(
        dict.fromkeys(render_fallback_notice(notice) for notice in account_notices)
    )

    # `expert` supersedes the deprecated aliases. A string goes through the
    # job funnel's resolver so every "two experts in one call" refusal reads
    # the same; an inline Expert is a complete definition that is never
    # combined with, or layered over, a catalogue selection.
    inline_expert = (
        request_body.expert.inline
        if isinstance(request_body.expert, InlineExpertSelection)
        else None
    )
    requested_config_name = request_body.config_name
    requested_expert_id = request_body.expert_id
    if request_body.expert is not None:
        try:
            expert_choice = resolve_expert_selection(
                expert=None if inline_expert is not None else request_body.expert,
                config_name=request_body.config_name,
                expert_id=request_body.expert_id,
                role="session",
            )
        except ExpertReferenceConflict as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if inline_expert is not None and expert_choice.kind != "default":
            raise HTTPException(
                status_code=400,
                detail=(
                    "An inline expert cannot be combined with config_name or "
                    "expert_id; select one expert source."
                ),
            )
        if (
            inline_expert is None
            and expert_choice.kind == "bundled"
            and not dependencies.bundled_expert_exists(expert_choice.config_name)
        ):
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Unknown expert '{expert_choice.config_name}'. Use "
                    "list_experts (GET /api/experts) to see the selectable "
                    "experts; pass a bundled expert id or a DB expert UUID."
                ),
            )
        requested_config_name = (
            expert_choice.config_name
            if expert_choice.kind == "bundled"
            else "session_base"
        )
        requested_expert_id = expert_choice.expert_id

    # Write boundary: threads.config_name is read back by /resume, by the
    # Officer recycler and by the magic-link wake, all of which provision
    # from a fire-and-forget task with no request left to answer. Refuse a
    # value none of them could ever boot, here, before the INSERT.
    config_name = canonical_config_name(
        validated_config_name(requested_config_name) or "session_base"
    )
    if requested_expert_id and config_name != "session_base":
        raise HTTPException(
            status_code=400,
            detail=(
                "expert_id cannot be combined with a bundled session "
                "config_name; select one expert source"
            ),
        )
    selected_expert_id = requested_expert_id
    selected_expert_row: dict[str, Any] | None = None
    project_expert_override: dict[str, Any] | None = None
    selection = None
    if inline_expert is not None:
        from orchestrator.services.inline_expert import admit_inline_expert
        from orchestrator.services.manifest_experts import approved_srw_images

        # Validated before the create-time policy resolve below, so that view
        # and the INSERT's snapshot read the same gated definition.
        selected_expert_row = admit_inline_expert(
            inline_expert,
            role="session",
            trusted_image=dependencies.srw_image(),
            approved_images=approved_srw_images(dependencies.store),
        )
    try:
        if (
            inline_expert is None
            and dependencies.is_experts_db_enabled()
            and await dependencies.user_experts_enabled()
            and (requested_expert_id or config_name == "session_base")
        ):
            selection = await resolve_root_expert(
                dependencies.store,
                expert_type="session",
                user_id=str(user["id"]),
                project_id=primary_project_id,
                explicit_expert_id=requested_expert_id,
                is_admin=bool(user.get("is_admin")),
            )
            selected_expert_row = selection.expert
            from orchestrator.services.manifest_experts import approved_srw_images

            # A saved Expert on an approved custom image runs jobs only.
            require_srw_expert_configuration(
                selected_expert_row,
                interactive=True,
                trusted_image=dependencies.srw_image(),
                approved_images=approved_srw_images(dependencies.store),
            )
            selected_expert_id = str(selection.expert["id"])
            project_expert_override = selection.project_override
            config_name = "session_base"
    except ExpertSelectionError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except DefaultExpertUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    config_override, ignored_override_keys = build_session_config_override(
        request_body, user_id=str(user["id"]), dependencies=dependencies
    )

    from orchestrator.services.manifest_workspace_selection import (
        select_execution_workspace,
    )
    from shared.runtime.core.workspace_selection import bind_execution_workspace

    selected_workspace, workspace_selection = await select_execution_workspace(
        dependencies.store,
        user,
        project_id=primary_project_id,
        role="session",
        workspace=request_body.workspace,
        supplied="workspace" in request_body.model_fields_set,
        config_override=config_override,
        account_defaults=account_defaults,
    )
    # What the request and its account chose, before a workspace is bound.
    unbound_override = config_override

    async def container_workspace(reason: str) -> tuple[dict, dict]:
        """The defaults' Container in place of their Virtual, and why."""
        from shared.workspace_defaults import Upgrade

        workspace, selection = await select_execution_workspace(
            dependencies.store,
            user,
            project_id=primary_project_id,
            role="session",
            workspace=None,
            supplied=False,
            config_override=unbound_override,
            account_defaults=account_defaults,
            upgrade=Upgrade(current="virtual", requested="container"),
        )
        selection["sources"] = {**selection["sources"], "tier": reason}
        return workspace, selection

    # A Session whose own cloud folders would attach only on a Container gets
    # one when its tier came from the defaults (owner 2026-10-21, narrowed
    # 2026-10-28): Virtual serves its folders itself now, so only a folder
    # requested at a level Virtual cannot serve (``protected``) upgrades it.
    # Kept Virtual, it records what it left out, so nothing goes silently.
    cloud_rows: list[dict[str, Any]] = []
    if (
        backend_from_override(
            bind_execution_workspace(config_override, selected_workspace)
        )
        == "virtual"
    ):
        # A Virtual the request chose leaves out its defaults' cloud folders
        # even when it lists its connectors: the cockpit always sends a list,
        # and greys out what a chosen Virtual can't serve. A list beside a
        # defaulted tier is the user's own choice (owner 2026-10-21).
        chosen_with_list = "workspace" in request_body.model_fields_set and (
            "datasource_ids" in request_body.model_fields_set
            or request_body.execution is not None
        )
        cloud_rows = await _cloud_rows_a_container_gets(
            ThreadCreateRequest(use_datasource_defaults=True)
            if chosen_with_list
            else request_body,
            user,
            effective_project_ids=effective_project_ids,
            dependencies=dependencies,
        )
    if (
        cloud_rows
        and workspace_selection is not None
        and "workspace" not in request_body.model_fields_set
        and await _container_allowed(
            user,
            effective_project_ids=effective_project_ids,
            dependencies=dependencies,
        )
    ):
        selected_workspace, workspace_selection = await container_workspace(
            "cloud_connectors"
        )
        cloud_rows = []

    # Resolve the complete create-time policy view.  This is also the source
    # for infrastructure-affecting values and grants, preventing the create
    # path from validating only a thin request fragment while attach sees a
    # broader expert/base config.
    config_override = bind_execution_workspace(unbound_override, selected_workspace)
    create_capture: dict[str, Any] = {}
    resolve_config(
        base_config_name=config_name,
        base_defaults=account_defaults,
        expert_row=selected_expert_row,
        project_overrides=project_expert_override,
        request_override=config_override or None,
        expert_type="session",
        capture=create_capture,
        db_refs=await dependencies.prefetch_roster_refs(
            expert_row=selected_expert_row,
            overrides=(project_expert_override, config_override),
            user_id=str(user["id"]),
            project_ids=[primary_project_id] if primary_project_id else [],
        ),
    )
    effective_create_config = create_capture["merged_fragment"]
    # Whether the Expert uses a shell is known only now, with every layer
    # merged: a Session the installation would start on Virtual then starts
    # on a Container instead of upgrading at its first command. Only the
    # workspace moves, so the resolved view is stamped, not resolved again.
    if await _expert_shell_takes_a_container(
        effective_create_config,
        workspace_selection,
        user,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
    ):
        selected_workspace, workspace_selection = await container_workspace(
            "expert_shell"
        )
        cloud_rows = []
        config_override = bind_execution_workspace(unbound_override, selected_workspace)
        effective_create_config = bind_execution_workspace(
            effective_create_config, selected_workspace
        )

    effective_class = materialized_session_class_override(effective_create_config)
    if effective_class["enabled"]:
        effective_officer = effective_create_config.get("officer") or {}
        effective_auto_pull = (
            effective_officer.get("auto_pull")
            if isinstance(effective_officer, dict)
            else None
        )
        if effective_auto_pull not in (None, False):
            # This check is intentionally on the fully resolved config, so
            # an account, expert, or project default cannot bypass the
            # deployment release fence.
            dependencies.enforce_officer_auto_pull_release(effective_auto_pull)
        if request_body._officer_post_config_snapshot is None:
            refusal = effective_officer_post_owned_refusal(effective_create_config)
            if refusal is not None:
                raise HTTPException(
                    status_code=400,
                    detail=(
                        f"officer.{refusal} is owned by the durable Officer "
                        "Post; use the project Officer endpoint"
                    ),
                )
            # Materialize the safe value in the request layer. This keeps
            # a later attach from acquiring a mutable inherited setting.
            config_override.setdefault("officer", {})["auto_pull"] = False

    # A workspace tier is physical session state. Materialize the resolved
    # choice once so later edits to an expert/account default cannot make the
    # persisted runtime disagree with the workspace already provisioned.
    effective_backend = backend_from_override(effective_create_config)
    if effective_backend:
        config_override.setdefault("workspace", {})["backend"] = effective_backend

    # Officer/conference selects pinned-only lifecycle machinery. Freeze
    # the fully resolved booleans into the highest-priority request layer
    # just like the physical workspace tier above. Later expert/account
    # edits can still update ordinary config, but cannot silently move an
    # existing stateless thread onto a different wake plane.
    materialized_session_class = materialized_session_class_override(
        effective_create_config
    )
    config_override.setdefault("officer", {}).update(materialized_session_class)
    # Agent attach requires one project for every enabled background Officer,
    # including an Officer selected by an account or Expert default. Check the
    # canonical authorized set; with a second project already refused above,
    # this catches the projectless Officer.
    _officer_requested = materialized_session_class["enabled"]
    if _officer_requested and len(effective_project_ids) != 1:
        raise HTTPException(
            status_code=400,
            detail="A background Officer needs exactly one project.",
        )

    # Conference embodiment (centurion.md §2/S9): validate the MATERIALIZED
    # effective class, not only the user's explicit fragment. An expert or
    # account default may select conference too, and must obey the same
    # single-project/single-writer rules.
    if (config_override.get("officer") or {}).get("conference") is True:
        if not primary_project_id:
            raise HTTPException(
                status_code=400,
                detail="A conference session needs exactly one project — "
                "the officer's identity is project-scoped.",
            )
        # A conference is an Officer-management mutation: opening it holds
        # the background Officer.  Project attachment alone admits viewers
        # and editors to ordinary sessions, so enforce the current
        # owner/admin authority again here before that side effect.  This
        # is the server fence for a stale card whose role was just revoked.
        if not await dependencies.can_manage_project_officer(user, primary_project_id):
            raise HTTPException(
                status_code=403,
                detail="Project owner role required to open an Officer conference",
            )
        _open_conf = await dependencies.find_open_conference_thread(primary_project_id)
        if _open_conf:
            raise HTTPException(
                status_code=409,
                detail=(
                    "conference_open: this project already has an open "
                    f"conference session ({_open_conf['id']}) — resume it "
                    "instead of opening a second one."
                ),
            )
        # His embodiment thinks with his brain (§3.1). Request keys were
        # bridged into config_override["llm"] above, so they win here.
        _standing_officer = await dependencies.store.get_officer_thread_for_project(
            primary_project_id
        )
        _inherited_brain = dependencies.inherit_conference_brain(
            config_override, _standing_officer
        )
        if _inherited_brain:
            logger.info(
                "conference on project %s inherits the officer's brain: %s",
                str(primary_project_id)[:8],
                ", ".join(_inherited_brain),
            )

    # Officer post admission (officer_post.md §4): the create funnel is
    # the only path that raises an officer, and the post admits one
    # incarnation at a time. Refuse BEFORE provisioning — the atomic
    # registration claim after the INSERT below is the authority; this
    # early check just avoids creating a thread we would immediately
    # have to stand down. The project gates above (one project at most, and
    # an Officer needs exactly one) exclude unbound and multi-project
    # Officers before any post lookup or provisioning.
    _explicit_officer_commission = (
        request_body._officer_post_config_snapshot is not None
    )
    if _officer_requested:
        if not await dependencies.can_manage_project_officer(user, primary_project_id):
            raise HTTPException(
                status_code=403,
                detail="Project owner or administrator access is required to set up an officer.",
            )
        if request_body._officer_post_config_snapshot is None:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Standing officer sessions have been retired. "
                    "Use the project's Officers tab to set up a named officer."
                ),
            )
        _standing = await dependencies.store.get_officer_thread_for_project(
            primary_project_id
        )
        if _standing:
            raise HTTPException(
                status_code=409,
                detail=(
                    "already commissioned: this project's post is held "
                    f"by thread {_standing['id']} — retire him before "
                    "raising another officer."
                ),
            )

    thread_backend = backend_from_override(config_override)
    (
        selected_thread_datasource_ids,
        selected_thread_datasource_revisions,
        thread_selection_provenance,
        execution_access,
    ) = await _select_thread_datasources(
        request_body,
        user,
        thread_backend=thread_backend,
        effective_project_ids=effective_project_ids,
        dependencies=dependencies,
    )
    # Each attached connector with access levels gets its level now, once
    # (main cloud slice 5); the session is protected exactly when one cloud
    # folder is bound at ``protected``. The protected refusals come here,
    # after the selection that says whether a folder is protected.
    selection_access, strict_rows = await resolve_session_access(
        request_body,
        user,
        selected_ids=selected_thread_datasource_ids,
        execution_access=execution_access,
        effective_project_ids=effective_project_ids,
        primary_project_id=primary_project_id,
        effective_backend=effective_backend,
        officer=bool(materialized_session_class["enabled"]),
        dependencies=dependencies,
    )
    protected = selection_access.protected is not None
    protected_source = (
        await frozen_protected_source(
            selection_access.protected, strict_rows, dependencies=dependencies
        )
        if selection_access.protected is not None
        else None
    )
    if selection_access.origins:
        thread_selection_provenance["access"] = selection_access.origins
    # VM tier is operator-gated on top of the ``vm_workspace`` PDP grant that
    # enforce_session_create_grants runs below: the global ``vm_workspaces``
    # kill-switch + per-user ``can_use_vm`` (admins bypass). Fail fast with a
    # clear 503 when no VM provisioner is wired (e.g. local k3d) instead of
    # accepting the session and hanging the attach until its ready timeout.
    # Mirrors the session→VM upgrade gate (agent_upgrade_thread_to_vm).
    if backend_from_override(config_override) == "vm":
        await dependencies.check_vm_permission(user, job_needs_vm=True)
        if not dependencies.vm_provisioner.is_available:
            raise HTTPException(
                status_code=503,
                detail="VM provisioning is not available on this deployment",
            )

    # Layer 2 (fail loud at create): the fully resolved config must fit the
    # owner's capability grants. Reject a never-startable session with 422
    # NOW — before persisting/provisioning — instead of accepting it and
    # letting the attach pre-flight fail it later (Phase 1). Validates the
    # user-chosen overrides (permission_mode, model, workspace.backend,
    # tools) against the owner's grants + the session's project scope; admins
    # bypass. knowledge-base/knowledge/issues/session_permission_mode_grant_denied_ready_timeout.md
    await dependencies.enforce_session_create_grants(
        effective_create_config,
        user_id=str(user["id"]),
        project_ids=effective_project_ids,
    )

    # Keep the threads.permission_mode column in sync with the mode the
    # fully resolved config will load (request > expert > account > base).
    effective_permission_mode = normalize_permission_mode(
        (effective_create_config.get("interactive") or {}).get("permission_mode")
        or DEFAULT_PERMISSION_MODE
    )
    effective_narration_mode = (effective_create_config.get("interactive") or {}).get(
        "narration_mode"
    ) or "auto"

    execution_lane = dependencies.resolve_thread_execution_lane(
        workspace_backend=thread_backend,
        effective_config=effective_create_config,
    )
    if protected:
        # Protected-cloud overlay staging is not yet lease/runtime fenced;
        # keep it on the dedicated plane even when ordinary sandbox
        # sessions are admitted to the stateless pool.
        execution_lane = "pinned"

    # Store config_override + datasource ids in thread metadata. Project
    # attachment is ``threads.project_id`` (single_project_sessions.md) — the
    # legacy ``metadata.project_ids`` JSONB key is no longer written, and
    # neither is a ``thread_mounts`` row (main cloud slice 8).
    metadata_patch = {}
    if config_override:
        # This is the explicit per-session layer only. Account fallback and
        # expert fields are re-resolved at attach; credentials are injected
        # into the delivery blob and never stored in the thread row.
        metadata_patch["config_override"] = redact_config_override(config_override)
    if selected_expert_id:
        # Persist the actual selected row, including application/personal/
        # project fallthroughs, so pointer changes affect only new sessions.
        metadata_patch["expert_id"] = selected_expert_id
        metadata_patch["expert_selection_source"] = (
            selection.source if selection else "explicit"
        )
    elif inline_expert is not None:
        # No identity to persist: the definition itself is frozen by the
        # INSERT's snapshot. The template it was copied from is display-only.
        metadata_patch["expert_selection_source"] = "inline"
        if request_body.expert_based_on:
            metadata_patch["expert_based_on"] = request_body.expert_based_on
    if protected:
        # Written by the server alone, from the connector's level.
        metadata_patch["protected_cloud"] = True
    if selection_access.levels:
        metadata_patch["datasource_access"] = dict(selection_access.levels)
    # Its cloud folders are its attached cloud connectors from birth (main
    # cloud slice 3): it never converts, and End rebuilds that rule.
    metadata_patch[CLOUD_MOUNT_RULE_KEY] = CONNECTOR_RULE
    if request_body.personal_memory is False:
        # Read once, when the session's grant is decided (services.personal_memory).
        metadata_patch["personal_memory"] = False
    trusted_seed = request_body._trusted_seed
    if trusted_seed is not None:
        # Keep this narrow and auditable. A future server-owned seed needs
        # an explicit design decision instead of acquiring an arbitrary
        # metadata write channel through this private attribute.
        if set(trusted_seed.metadata) not in ({"review_delivery"}, {"officer_talk"}):
            raise RuntimeError("Unsupported trusted thread seed")
        metadata_patch.update(copy.deepcopy(trusted_seed.metadata))

    # Decide physical actuation before the INSERT. Every stateless thread
    # commits its materialized class/tier in that transaction; a K8s thread
    # additionally commits its one-shot create nonce. A crash after INSERT
    # can then be reconciled safely instead of leaving an unclassified or
    # ambiguous markerless row.
    lite_session = thread_backend in LITE_BACKENDS
    vm_session = thread_backend == "vm"
    use_k8s = (
        not lite_session
        and not vm_session
        and dependencies.container_provisioner.is_available
        and (
            dependencies.container_provisioner.in_cluster
            or not dependencies.docker_provisioner.is_available
        )
    )
    stateless_initial_metadata = execution_lane == "stateless"
    if stateless_initial_metadata and use_k8s:
        metadata_patch["workspace_container"] = {
            "status": "pending",
            "provisioner": "k8s",
            "_runtime_creation": {
                "generation": str(uuid4()),
                "mode": "create",
                "attempted": False,
                "replaces_uid": None,
            },
        }

    from orchestrator.services import memory_connectors

    memory_id = await memory_connectors.pick_memory(
        dependencies.store,
        request_body.memory,
        user_id=str(user["id"]),
        project_id=primary_project_id,
    )
    (
        selected_thread_datasource_ids,
        selected_thread_datasource_revisions,
        thread_selection_provenance,
    ) = await memory_connectors.attach(
        dependencies.store,
        memory_id,
        project_id=primary_project_id,
        datasource_ids=selected_thread_datasource_ids,
        policy_revisions=selected_thread_datasource_revisions,
        provenance=thread_selection_provenance,
    )

    create_kwargs = dict(
        user_id=str(user["id"]),
        project_id=primary_project_id,
        config_name=config_name,
        permission_mode=effective_permission_mode,
        narration_mode=effective_narration_mode,
        title=request_body.title,
        datasource_ids=selected_thread_datasource_ids,
        datasource_selection_provenance=thread_selection_provenance,
        datasource_policy_revisions=selected_thread_datasource_revisions,
        authority_user_id=str(user["id"]),
        authority_project_ids=effective_project_ids,
        execution_lane=execution_lane,
    )
    if workspace_selection is not None:
        create_kwargs["workspace_selection"] = workspace_selection
    if memory_id is not None:
        create_kwargs["memory_id"] = memory_id
    if request_body.network_tier is not None:
        # Decided in the INSERT's transaction (PostgresDB.create_thread).
        create_kwargs["requested_network_tier"] = request_body.network_tier
        create_kwargs["caller_is_admin"] = bool(user.get("is_admin"))
    if inline_expert is not None:
        create_kwargs["expert_row"] = selected_expert_row
    if protected_source is not None:
        # Inserted with the thread: a protected session never exists
        # without its folder.
        create_kwargs["protected_source"] = protected_source
    if trusted_seed is not None:
        create_kwargs["initial_event"] = trusted_seed.opening_event
    # A review branch is attach authority, not decorative metadata. Commit
    # it in the thread INSERT transaction together with the opening event,
    # even on the pinned lane, so no reconciler can observe a created review
    # thread before its exact delivery constraint exists.
    left_out = [
        row
        for row in cloud_rows
        if str(row.get("id")) not in set(selected_thread_datasource_ids)
    ]
    if left_out:
        from orchestrator.services.cloud_connector_mounts import (
            virtual_workspace_exclusion,
        )
        from orchestrator.services.cloud_mount_status import STATUS_KEY, sync_status

        metadata_patch[STATUS_KEY] = sync_status(
            [virtual_workspace_exclusion(row) for row in left_out]
        )
    create_kwargs["initial_metadata"] = metadata_patch

    return ThreadCreationPlan(
        config_name=config_name,
        config_override=config_override,
        effective_create_config=effective_create_config,
        effective_project_ids=effective_project_ids,
        primary_project_id=primary_project_id,
        selected_datasource_ids=selected_thread_datasource_ids,
        execution_lane=execution_lane,
        thread_backend=thread_backend,
        lite_session=lite_session,
        vm_session=vm_session,
        use_k8s=use_k8s,
        create_kwargs=create_kwargs,
        ignored_override_keys=ignored_override_keys,
        model_notices=model_notices,
        officer_requested=_officer_requested,
        explicit_officer_commission=_explicit_officer_commission,
        protected=protected,
        datasource_access=dict(selection_access.levels),
    )


async def commit_thread_creation(
    plan: ThreadCreationPlan,
    request_body: ThreadCreateRequest,
    user: dict[str, Any],
    *,
    dependencies: ThreadAdmissionDependencies,
) -> tuple[str, Any]:
    """Insert the thread and commit every registration bound to that INSERT.

    Returns ``(thread_id, created_runtime_authority)``. The Officer post claim
    is the authority: a rival create that slipped past the pre-check loses here
    and the thread it minted is stood down through the injected End funnel, so
    the JSONB-predicate machinery never sees two live officers.
    """
    from orchestrator.database.repositories.agent_memories import MemoryNotInProject

    store = dependencies.store
    try:
        thread_id = await store.create_thread(**plan.create_kwargs)
    except MemoryNotInProject as exc:
        raise HTTPException(
            409, {"code": "memory_not_found", "message": "That memory was deleted."}
        ) from exc
    created_runtime_authority = thread_runtime_authority(
        await store.get_thread(str(thread_id))
    )
    if created_runtime_authority is None:
        raise HTTPException(
            status_code=409,
            detail="Thread runtime changed during create admission",
        )

    config_override = plan.config_override
    primary_project_id = plan.primary_project_id

    # Officer post registration (officer_post.md §4): link the new
    # incarnation on the project's post so the row can never disagree
    # with the threads table about who holds it. The claim is atomic — a
    # rival create that slipped past the pre-check loses here, and the
    # thread it minted is stood down so the JSONB-predicate machinery
    # (wake claim, watchdog) never sees two live officers.
    if plan.officer_requested and primary_project_id:
        _registered = await store.register_project_officer_thread(
            primary_project_id,
            str(thread_id),
            config_override=redact_config_override(config_override),
            expected_post_config_override=(request_body._officer_post_config_snapshot),
            commission_continuity=plan.explicit_officer_commission,
        )
        if _registered is None:
            try:
                race_loser = await store.get_thread(str(thread_id))
                if race_loser is not None:
                    await dependencies.end_thread_flow(
                        str(thread_id),
                        race_loser,
                        permanent=False,
                        force=True,
                        officer_retire_reason="commission_race_lost",
                    )
                else:
                    await store.decommission_project_officer(
                        primary_project_id,
                        str(thread_id),
                        reason="commission_race_lost",
                        force=True,
                        allow_orphan_retirement=True,
                    )
            except Exception:
                logger.warning(
                    "officer registration race: stand-down of thread %s failed",
                    thread_id,
                )
            raise HTTPException(
                status_code=409,
                detail="already commissioned: this project's post was "
                "claimed by a concurrent officer create.",
            )
        if plan.explicit_officer_commission:
            request_body._officer_commission_result = _registered.get(
                "commission_continuity"
            )

    # Conference open → hold the background officer (centurion.md §4):
    # events and timers queue durably until the brief wake at conference
    # end. No-op on officer-less projects.
    if (
        primary_project_id
        and (config_override.get("officer") or {}).get("conference") is True
    ):
        await dependencies.hold_officer_for_conference(primary_project_id, thread_id)

    # A durable virtual object-store namespace is itself the workspace
    # backing. Bind it once at thread creation and preserve that generation
    # across agent-pod restarts. Process-local memory is deliberately not
    # bound/advertised to Canvas because another orchestrator replica cannot
    # read it.
    if backend_from_override(config_override) == "virtual":
        await ensure_virtual_thread_workspace_binding(store, thread_id)

    # Engage protected cloud mode ONCE at create (design §3.3/§11.4), fire-
    # and-forget so create latency is unaffected — mirrors
    # ``provision_thread_workspace`` below. Fail-closed: a refusal or
    # provisioning error is recorded on the thread's metadata inside
    # ``_engage_protected_cloud_for_thread`` itself and never raises here;
    # the session simply boots with no cloud mount. Registered via
    # ``schedule_protected_engage`` (F-I1) so a concurrent attach that
    # lands before this task finishes can await it instead of racing it.
    if plan.protected:
        if dependencies.is_protected_cloud_mode_enabled():
            seeded_rows = await store.list_protected_selection_rows(thread_id)
            engage_thread = await store.get_thread(thread_id)
            engage_authority = thread_runtime_authority(engage_thread)
            if engage_authority is None:
                raise HTTPException(
                    status_code=409,
                    detail="Thread runtime changed before protected engage",
                )
            dependencies.schedule_protected_engage(
                thread_id,
                user_id=str(user["id"]),
                mount_rows=seeded_rows,
                runtime_generation=engage_authority.generation,
            )
        else:
            # F-M2: explain the degradation up front instead of leaving a
            # protected-marked, mount-less thread silent about why.
            engage_thread = await store.get_thread(thread_id)
            engage_authority = thread_runtime_authority(engage_thread)
            if engage_authority is not None:
                await dependencies.record_protected_error(
                    thread_id,
                    "protected cloud mode is disabled on this deployment",
                    code="feature_disabled",
                    expected_runtime_generation=engage_authority.generation,
                )

    return str(thread_id), created_runtime_authority


async def _provision_thread_workspace_container(
    tid: str, *, dependencies: ThreadAdmissionDependencies
) -> None:
    from orchestrator.services.workspace_lifecycle import (
        SessionWorkspaceObservationYielded,
        WorkspaceNetworkUnavailable,
    )

    try:
        ok = await dependencies.container_provisioner.create_pinned_thread_workspace(
            tid
        )
    except SessionWorkspaceObservationYielded:
        logger.info("Thread %s: workspace observation yielded to End", tid)
        return
    except WorkspaceNetworkUnavailable as exc:
        # Nothing was created; the session's next ensure (attach or wake)
        # reads its network again.
        logger.error("Thread %s: workspace container not created: %s", tid, exc)
        return
    if not ok:
        logger.error(
            "Thread %s: workspace container provisioning failed. "
            "Check image availability, RBAC, and node resources.",
            tid,
        )


async def _assign_thread_workspace(
    tid: str, *, dependencies: ThreadAdmissionDependencies
) -> None:
    result = await dependencies.docker_provisioner.assign_thread_workspace(tid)
    if not result:
        logger.warning(
            "Thread %s: no free workspace in Docker pool. All containers occupied.",
            tid,
        )


def sidecar_pod_planned_at_create(
    plan: ThreadCreationPlan, main_cloud_router: Any = None
) -> bool:
    """Whether a new session's container Pod plans its cloud mounts from the
    in-pod plane (connector drivers D7): a Kubernetes container session with
    the plane on, on an installation whose main cloud mounts with a static
    password. Lite and VM sessions have no such Pod; with no main cloud, or
    one whose mounts need bearer tokens (OpenCloud), no plan results, so the
    session folder need not come first."""
    if not (
        plan.use_k8s
        and not plan.lite_session
        and not plan.vm_session
        and InPodPlaneSettings.from_env() is not None
    ):
        return False
    if main_cloud_router is None:
        return True
    if getattr(main_cloud_router, "active_instance_id", None) is None:
        return False
    active = getattr(main_cloud_router, "active", None)
    return getattr(active, "static_mount_credentials", False) is True


async def provision_thread_workspace(
    plan: ThreadCreationPlan,
    thread_id: str,
    *,
    dependencies: ThreadAdmissionDependencies,
) -> None:
    """Start the workspace backing for a freshly created thread (non-blocking).

    Provision workspace container + agent pod FIRST (non-blocking).
    Start image pull / pod creation immediately so it runs in parallel
    with the Gitea + Nextcloud setup below.
    Same priority as dispatcher: in-cluster K8s → Docker Compose → kubeconfig K8s
    Lite (virtual/none) sessions run with no workspace pod — skip every
    provisioning path below (no_workspace_agent_mode.md §4). The session
    agent builds its lite backend from the mounts injected at attach.
    """
    if plan.lite_session:
        logger.info(
            "Thread %s: lite workspace backend — no workspace pod provisioned",
            thread_id,
        )
    elif plan.vm_session:
        # Its immutable creation source must name the protected agent/attach
        # tuple. Both warm and dedicated agents enter the same authenticated
        # workspace poll after binding, which admits and resumes fresh creates.
        logger.info("Thread %s: VM creation awaits pinned agent binding", thread_id)
    elif plan.use_k8s:
        if plan.execution_lane == "stateless":
            # Stateless create shares the same distributed lifecycle owner
            # as input, resume, attach-poll recovery, and terminal cleanup.
            # A direct provisioner task could otherwise outlive a public
            # End and recreate/publish a pod after retirement completed.
            dependencies.schedule_stateless_workspace_ensure(thread_id)
        else:
            asyncio.create_task(
                _provision_thread_workspace_container(
                    thread_id, dependencies=dependencies
                )
            )
    elif dependencies.docker_provisioner.is_available:
        await dependencies.store.merge_thread_workspace_context(
            thread_id, {"status": "pending"}
        )

        # Docker Compose mode: assign from static pool
        asyncio.create_task(
            _assign_thread_workspace(thread_id, dependencies=dependencies)
        )
    else:
        logger.warning(
            "Thread %s: workspace container not provisioned — "
            "no provisioner available. "
            "Start the agent manually: python -m agent --mode persistent "
            "--thread-id %s",
            thread_id,
            thread_id,
        )


async def setup_thread_gitea(
    thread_id: str,
    user: dict[str, Any],
    *,
    primary_project_id: str | None,
    lite_session: bool,
    dependencies: ThreadAdmissionDependencies,
) -> None:
    """Create and bind the thread's scoped managed repository."""
    gitea_client = dependencies.gitea_client
    store = dependencies.store
    if lite_session:
        return
    if not gitea_client.is_initialized and gitea_client.is_configured:
        await gitea_client.ensure_initialized()
    if not gitea_client.is_initialized:
        return
    repo_name = f"thread-{thread_id[:8]}"
    try:
        git_remote_url, creation_intent = await create_managed_repository(
            store,
            gitea_client,
            repo_name=repo_name,
            authority_kind="thread",
            authority_id=thread_id,
            project_id=primary_project_id,
            access_mode="write",
        )
        if git_remote_url:
            repository_authority = await ensure_managed_repository_authority(
                store,
                gitea_client,
                repo_name=repo_name,
                authority_kind="thread",
                authority_id=thread_id,
                project_id=primary_project_id,
                access_mode="write",
                creation_intent_id=str(creation_intent["id"]),
            )
        if not await store.bind_thread_managed_repository(
            thread_id,
            repo_name=repo_name,
            clean_url=str(repository_authority["clean_repo_url"]),
        ):
            await revoke_and_delete_managed_repository(store, gitea_client, repo_name)
            raise HTTPException(
                status_code=503,
                detail="Scoped workspace repository binding failed",
            )
        if user.get("email"):
            try:
                # Pass username + full_name + sub so grant_user_repo_access
                # can pre-provision the Gitea user if they haven't
                # visited Gitea directly yet. sub is used as login_name
                # so Gitea's OIDC matches this account on first direct
                # login instead of creating a duplicate.
                email_local = user["email"].split("@")[0]
                await gitea_client.grant_user_repo_access(
                    user["email"],
                    repo_name,
                    username=user.get("preferred_username") or email_local,
                    full_name=user.get("display_name"),
                    sub=user.get("keycloak_sub"),
                )
            except Exception as e:
                logger.warning(
                    "Failed to grant Gitea access for thread %s: %s",
                    thread_id,
                    e,
                )
    except ManagedRepositoryAuthorityError as exc:
        await revoke_and_delete_managed_repository(store, gitea_client, repo_name)
        raise HTTPException(
            status_code=503,
            detail="Scoped workspace repository authority unavailable",
        ) from exc


async def setup_thread_main_cloud(
    thread_id: str,
    user: dict[str, Any],
    *,
    datasource_ids: list[str] | None = None,
    workspace_backend: str | None = None,
    protected: bool = False,
    dependencies: ThreadAdmissionDependencies,
) -> None:
    """Create a new session's outbox folder, when its outbox is attached.

    The session folder is the outbox connector's (main cloud slice 6.1): a
    session without the owner's outbox in ``datasource_ids`` (an explicit
    ``[]`` included) gets no folder at all, and nothing else stands in. Nor
    does a tier the outbox is not offered on (a root VM), or a protected
    session, which mounts its protected folder alone: the folder would never
    be mounted. A failure is recorded on the session
    (``cloud_outbox.state: "unavailable"`` with a closed reason) and the
    session starts anyway; the share is retried before its next Pod.
    """
    # Fresh session folder for a new thread — resolve via the owner
    # seam (active today). The thread row is stamped with this
    # backend's id below, so resume/delete later dispatch via
    # for_thread. Issue 16, knowledge-base/knowledge/issues/main_cloud.md.
    # Main-cloud storage is optional.  ``for_owner`` deliberately
    # fails closed when no durable active-instance authority exists,
    # because callers that intend a cloud effect must never fall back
    # to an unattested adapter.  Thread creation itself is not such an
    # effect: in a no-cloud deployment it must continue without a
    # session folder.
    store = dependencies.store
    main_cloud_router = dependencies.main_cloud_router
    if main_cloud_router.active_instance_id is None or protected:
        return
    try:
        connector_id = await outbox_selected(store, user.get("id"), datasource_ids)
    except Exception as e:
        logger.warning(
            "Thread %s: could not read its outbox selection (%s); no session "
            "folder is created",
            thread_id,
            e,
        )
        return
    if connector_id is None:
        return
    backend = main_cloud_router.for_owner(user)
    tier = AccessContext(
        workspace_backend=workspace_backend,
        execution="session",
        main_cloud_backend=getattr(backend, "backend_id", None),
    )
    if not CloudOutboxDriver().offered_access({"config": {}}, tier):
        logger.info(
            "Thread %s: its outbox is not offered on the %s tier; no session "
            "folder is created",
            thread_id,
            workspace_backend,
        )
        return
    try:
        if not backend.is_initialized and backend.is_configured:
            await backend.ensure_initialized()
    except Exception as e:
        logger.warning(
            "Thread %s: the main cloud did not initialize for its outbox: %s",
            thread_id,
            e,
        )
    if not backend.is_initialized:
        try:
            await store.merge_thread_cloud_metadata(
                thread_id,
                {
                    CLOUD_OUTBOX_KEY: {
                        "connector_id": connector_id,
                        "state": "unavailable",
                        "reason": "backend_unavailable",
                    }
                },
            )
        except Exception:
            logger.warning(
                "Thread %s: its outbox state was not recorded", thread_id, exc_info=True
            )
        return
    await create_session_outbox(
        thread_id, user, connector_id=connector_id, backend=backend, store=store
    )


async def _assign_pool_agent(
    tid: str,
    co: dict,
    pids: list,
    _ds_ids: list[str] | None,
    cfg_name: str | None = None,
    *,
    dependencies: ThreadAdmissionDependencies,
) -> None:
    idle_agent = await dependencies.find_idle_persistent_agent()
    if idle_agent:
        # send_session_attach re-fetches the committed thread,
        # reauthorizes its current selection, and resolves secrets.
        # Do not pre-resolve a payload that can go stale while this
        # background task waits for a pool agent.
        await dependencies.send_session_attach(
            idle_agent,
            tid,
            co,
            pids,
            datasources=None,
            config_name=cfg_name,
        )
    else:
        logger.warning(
            "Thread %s: no idle agents in pool. "
            "Increase AGENT_REPLICAS or wait for a session to end.",
            tid,
        )


def schedule_thread_agent(
    plan: ThreadCreationPlan,
    thread_id: str,
    user: dict[str, Any],
    created_runtime_authority: Any,
    *,
    dependencies: ThreadAdmissionDependencies,
) -> None:
    """Provision the agent pod / assign one from the pool.

    Fires AFTER Gitea setup so the agent's workspace-readiness poll sees
    ``git_remote_url``. Priority: unified provisioner (K8s) → Docker Compose
    pool → manual.
    """
    use_k8s_agent = dependencies.agent_provisioner.is_available and (
        dependencies.agent_provisioner.in_cluster
        or not dependencies.docker_provisioner.is_available
    )
    if plan.execution_lane == "stateless":
        logger.info(
            "Thread %s: admitted to stateless session pool "
            "(workspace_backend=%s); dedicated agent provisioning skipped",
            thread_id,
            plan.thread_backend,
        )
    elif (
        plan.explicit_officer_commission
        and dependencies.persistent_provisioner.is_available
    ):
        # The interim Officer lifecycle owner deliberately manages only
        # finalizer-protected dedicated persistent Pods.  Sending an
        # explicit Post commission through ``provision_or_assign`` may
        # bind a generic warm-pool Pod instead; the Officer can run, but
        # the lifecycle scanner cannot observe/recycle that shape and
        # therefore installs a permanent ``unsupported_pod_authority``
        # hold on its next pass.  Commission directly onto the substrate
        # whose exact Pod/PVC UID and provision attempt the recycler owns.
        # Ordinary pinned sessions retain the warm-pool fast path below.
        asyncio.create_task(
            dependencies.provision_commissioned_officer(
                thread_id,
                user_id=str(user["id"]),
                config_name=plan.config_name,
                runtime_authority=created_runtime_authority,
            ),
            name=f"commission-officer-pod-{thread_id[:8]}",
        )
    elif use_k8s_agent:
        # Kubernetes mode: create agent pod on demand, with pool fallback
        effective_config = plan.config_name

        asyncio.create_task(
            dependencies.provision_or_assign(
                str(user["id"]),
                thread_id,
                effective_config,
                plan.config_override,
                plan.effective_project_ids,
                plan.selected_datasource_ids,
                runtime_generation=created_runtime_authority.generation,
            )
        )
    elif dependencies.docker_provisioner.is_available:
        # Docker Compose mode: find an idle pool agent and attach the thread
        asyncio.create_task(
            _assign_pool_agent(
                thread_id,
                plan.config_override,
                plan.effective_project_ids,
                plan.selected_datasource_ids,
                plan.config_name,
                dependencies=dependencies,
            )
        )
    else:
        logger.warning(
            "Thread %s: agent pod not provisioned — "
            "no provisioner available. Start the agent manually: "
            "python -m agent --mode persistent --thread-id %s",
            thread_id,
            thread_id,
        )


class _CreateTiming:
    """Step durations of one thread create, logged as one
    ``thread-create timing:`` line (like ``claim-bundle timing:``)."""

    def __init__(self) -> None:
        self._start = self._last = time.perf_counter()
        self._steps: list[tuple[str, float]] = []

    def mark(self, step: str) -> None:
        now = time.perf_counter()
        self._steps.append((step, now - self._last))
        self._last = now

    def log(self, thread_id: str) -> None:
        logger.info(
            "thread-create timing: thread=%s %s total=%.3fs",
            thread_id,
            " ".join(f"{step}={took:.3f}s" for step, took in self._steps),
            self._last - self._start,
        )


async def create_thread(
    request_body: ThreadCreateRequest,
    request: Request,
    *,
    dependencies: ThreadAdmissionDependencies,
    user: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Create a new persistent thread with a concrete resolved expert.

    ``user`` is the already-approved principal when the route resolved it. The
    route has to run the gate in its own body — ``scripts/check_endpoint_auth.py``
    reads the audited gate out of the declaration, and a handler that only
    delegates is reported ``unscoped`` — so passing the result down is what
    keeps this from becoming a second identical approval read.
    """
    marks = _CreateTiming()
    await dependencies.enforce_readiness_gate()
    marks.mark("gate")
    try:
        if user is None:
            user = await dependencies.require_approved_user(request, dependencies.store)
        marks.mark("user")

        plan = await resolve_thread_creation_plan(
            request_body, user, dependencies=dependencies
        )
        marks.mark("plan")
        thread_id, created_runtime_authority = await commit_thread_creation(
            plan, request_body, user, dependencies=dependencies
        )
        marks.mark("commit")

        main_cloud_first = sidecar_pod_planned_at_create(
            plan, dependencies.main_cloud_router
        )
        if main_cloud_first:
            # A sidecar Pod's cloud folders are fixed when the Pod is created
            # (connector drivers D7), so its session folder must exist
            # first; the Pod then starts a Nextcloud folder-create later.
            await setup_thread_main_cloud(
                thread_id,
                user,
                datasource_ids=plan.selected_datasource_ids,
                workspace_backend=plan.thread_backend,
                protected=plan.protected,
                dependencies=dependencies,
            )
            marks.mark("cloud_first")

        await provision_thread_workspace(plan, thread_id, dependencies=dependencies)
        marks.mark("workspace")

        # Run Gitea + Nextcloud setup in parallel, and AWAIT both before
        # assigning an agent. The workspace container is already provisioning
        # in the background above. If we fired the agent-attach first, the
        # agent could see `status=ready` on the workspace before setup_gitea
        # had written `git_remote_url`, so WorkspaceManager would init a
        # local-only repo with no origin — commits would accumulate but
        # never push. Blocking on gather here is cheap (Gitea create_repo is
        # ~50ms) and makes the workspace→remote wiring race-free.
        await asyncio.gather(
            setup_thread_gitea(
                thread_id,
                user,
                primary_project_id=plan.primary_project_id,
                lite_session=plan.lite_session,
                dependencies=dependencies,
            ),
            *(
                ()
                if main_cloud_first
                else (
                    setup_thread_main_cloud(
                        thread_id,
                        user,
                        datasource_ids=plan.selected_datasource_ids,
                        workspace_backend=plan.thread_backend,
                        protected=plan.protected,
                        dependencies=dependencies,
                    ),
                )
            ),
        )

        marks.mark("gitea_cloud")
        schedule_thread_agent(
            plan,
            thread_id,
            user,
            created_runtime_authority,
            dependencies=dependencies,
        )
        marks.mark("schedule")
        marks.log(thread_id)

        response: dict[str, Any] = {"thread_id": thread_id, "status": "created"}
        if plan.ignored_override_keys:
            # Warn phase: the caller learns which of its nested keys the
            # create rebuild did not carry. Additive — clients that do not
            # read it are unaffected; the Strict phase turns this into a 400.
            response["ignored_config_keys"] = plan.ignored_override_keys
        if plan.model_notices:
            response["notices"] = plan.model_notices
        return response
    except DatasourceMaterializationAuthorizationError as exc:
        raise HTTPException(
            status_code=403,
            detail="Work owner is no longer authorized",
        ) from exc
    except DatasourcePolicyConflictError as exc:
        raise HTTPException(
            status_code=409,
            detail="Connector policy changed while creating work; retry the request",
        ) from exc
    except (NetworkTierRefused, InvalidNetworkSettings) as exc:
        raise network_http_error(exc) from None
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def list_threads(
    request: Request,
    project_id: str | None = None,
    status: str | None = None,
    *,
    limit: int = 50,
    cursor: str | None = None,
    dependencies: ThreadAdmissionDependencies,
    user: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """One page of the caller's sessions; an admin's also of every other
    user's: ``{"threads": [...], "next_cursor": str | None}``.

    The same rule as the jobs list: an admin sees the whole installation's
    sessions, a regular user only their own. An admin who chose "Only my
    data" arrives here with ``is_admin`` already off (the view-as header),
    and a project-scoped MCP token never reaches another user's sessions. Of
    its owner's it gets the ones of its project.

    Order and paging are the store's (``PostgresDB.list_threads``).
    """
    try:
        if user is None:
            user = await dependencies.require_approved_user(request, dependencies.store)
        token_project = mcp_scope_project_id(user)
        page = await dependencies.store.list_threads(
            user_id=str(user["id"]),
            project_id=project_id,
            status=status,
            include_other_users=user.get("is_admin") is True and token_project is None,
            token_project_id=None if token_project is None else str(token_project),
            limit=limit,
            cursor=cursor,
        )
        threads = page["threads"]
        # The cloud button opens the session's outbox folder; no mount row
        # stands in for it (main cloud slices 3 and 4).
        for t in threads:
            t["cloud_session_url"] = dependencies.resolve_cloud_session_url(t)
        if getattr(dependencies.store, "supports_vm_creation_retry", False):
            from orchestrator.services.vm_creation_owner_view import (
                thread_creation_views,
            )

            progress = await thread_creation_views(
                dependencies.store,
                [str(t["id"]) for t in threads],
                viewer_user_id=str(user["id"]),
                admin=user.get("is_admin") is True,
            )
            for t in threads:
                t["vm_creation"] = progress.get(str(t["id"]))
        return {
            "threads": [dependencies.redact_thread_metadata(t) for t in threads],
            "next_cursor": page["next_cursor"],
        }
    except HTTPException:
        raise
    except SessionListCursorError as e:
        raise HTTPException(status_code=400, detail=str(e)) from e
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


__all__ = [
    "ThreadAdmissionDependencies",
    "ThreadAdmissionStore",
    "ThreadCreationPlan",
    "build_session_config_override",
    "cloud_folders_can_take_a_container",
    "cloud_folders_need_a_container",
    "commit_thread_creation",
    "create_thread",
    "expert_shell_takes_a_container",
    "list_threads",
    "provision_thread_workspace",
    "resolve_thread_creation_plan",
    "schedule_thread_agent",
    "select_thread_datasources",
    "setup_thread_gitea",
    "setup_thread_main_cloud",
]
