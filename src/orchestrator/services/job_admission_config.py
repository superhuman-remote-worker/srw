"""Prepare a job's project and expert configuration before write admission.

The caller supplies an authenticated/upload-authorized scope and a sanitized
command. This stage performs no writes or provisioning; all later Officer,
datasource, grant and transactional authority checks still apply. The application
owns the lazy catalogue cache, current feature gates and collaborator lifecycles.
HTTP exceptions remain the compatibility contract for this extraction.
"""

from dataclasses import dataclass
import json
import logging
from typing import Any, Awaitable, Callable, Literal, Protocol

from fastapi import HTTPException

from orchestrator.schemas.inline_expert import InlineExpertSelection
from orchestrator.schemas.job_create import JobCreate
from orchestrator.services.config_overrides import (
    deep_merge_dicts,
    validated_config_name,
)
from orchestrator.services.default_experts import (
    DefaultExpertUnavailable,
    ExpertSelection,
    ExpertSelectionError,
)
from orchestrator.services.job_admission_scope import (
    _INTERNAL_JOB_SCOPE_DENIED,
    JobAdmissionOrigin,
    JobAdmissionScope,
)
from orchestrator.services.project_status import (
    PROJECT_ARCHIVED_DETAIL,
    project_is_archived,
)
from shared.expert_reference import ExpertReferenceConflict, resolve_expert_selection
from shared.runtime.core.loader import canonical_config_name
from shared.workspace_contract import (
    WorkspaceContractError,
    configured_workspace_backend,
)

logger = logging.getLogger(__name__)


class JobConfigStore(Protocol):
    async def get_user(self, user_id: str) -> dict[str, Any] | None: ...

    async def get_project(self, project_id: str) -> dict[str, Any] | None: ...

    async def user_can_run_custom_harness_images(
        self, user: dict[str, Any], project_id: str | None
    ) -> bool: ...


class RequireJobProjectAccess(Protocol):
    async def __call__(
        self,
        principal: dict[str, Any] | None,
        project_id: str | None,
        *,
        denial_detail: str,
    ) -> None: ...


class ResolveWorkerExpert(Protocol):
    async def __call__(
        self,
        *,
        user_id: str,
        project_id: str | None,
        explicit_expert_id: str | None,
        is_admin: bool,
    ) -> ExpertSelection: ...


class PreviewExpertRefusals(Protocol):
    """Why creation would refuse this bundled expert for this owner ([] = none)."""

    async def __call__(
        self,
        *,
        config_name: str,
        owner_id: str | None,
        project_id: str | None,
        config_override: dict[str, Any] | None,
    ) -> list[str]: ...


@dataclass(frozen=True)
class JobAdmissionConfigDependencies:
    store: JobConfigStore
    require_project_access: RequireJobProjectAccess
    bundled_expert_exists: Callable[[str], bool]
    experts_db_enabled: Callable[[], bool]
    user_experts_enabled: Callable[[], Awaitable[bool]]
    resolve_worker_expert: ResolveWorkerExpert
    preview_expert_refusals: PreviewExpertRefusals
    # The installed SRW harness image an inline expert's explicit image must
    # equal: the one the execution snapshot records.
    srw_image: Callable[[], str]
    # The installation's approved harness images a saved Expert may name
    # (manifestHosting.approvedImages). Inline Experts never consult it.
    approved_images: Callable[[], tuple[dict[str, Any], ...]]


@dataclass(frozen=True)
class JobAdmissionConfig:
    """Prepared configuration, not permission to INSERT a job."""

    context: dict[str, Any]
    project_id: str | None
    config_name: str
    config_override: dict[str, Any] | None
    expert_id: str | None
    request_config_override: dict[str, Any] | None
    requested_workspace_backend: str | None
    root_creation: bool
    workspace_selection: dict[str, Any] | None = None
    # Who chose this worker, read by the work-default stage that runs after
    # the Officer stage (job_admission_work_expert): "caller" — named, or a
    # child's inherited selector — is never displaced; "scope" is a project or
    # personal default; "fallback" is the application default or bare base.
    expert_source: Literal["caller", "scope", "fallback"] = "caller"
    # config_override as it would be without the pre-selected default's
    # project_experts overlay. Set only when that overlay was merged, so a
    # work default that displaces the expert does not inherit its tuning.
    unselected_config_override: dict[str, Any] | None = None
    # A caller's complete inline Expert, validated, as the resolver row the
    # execution snapshot freezes. It has no catalogue identity: expert_id is
    # None and config_name is the worker base whenever this is set.
    expert_row: dict[str, Any] | None = None
    # The approved image a saved Expert names; None for the installed harness.
    # The job runs on its own pinned pod started from this image.
    harness_image: str | None = None
    # A project, personal or application default whose launch rule and grant
    # are still owed (admit_expert_harness). The work-default stage may
    # displace it, and a displaced default must never refuse the job, so the
    # coordinator checks it only once that stage has kept it.
    pending_harness_expert: dict[str, Any] | None = None


_CUSTOM_HARNESS_GRANT_REQUIRED = (
    "Running approved harness images requires the 'custom_harness_images' "
    "capability grant. Ask an administrator to grant it (Settings → Grants)."
)


def expert_harness_image(expert: dict[str, Any], *, trusted_image: str) -> str | None:
    """The custom image a saved Expert names; None for the installed harness."""
    from orchestrator.services.manifest_runtime_ownership import custom_srw_image

    manifest = expert.get("manifest")
    if not manifest:
        return None
    return custom_srw_image(manifest["spec"]["runtime"], trusted_image=trusted_image)


async def admit_expert_harness(
    expert: dict[str, Any],
    *,
    principal: dict[str, Any] | None,
    user_id: str | None,
    project_id: str | None,
    dependencies: JobAdmissionConfigDependencies,
) -> str | None:
    """Admit the harness of the saved Expert this job runs on.

    The SRW launch rule (an explicit image is the installed harness or on the
    approved list) and, for a custom image, the owner's
    ``custom_harness_images`` grant. Returns the custom image, None for the
    installed harness. A caller's Expert is checked in the config stage; a
    default only after the work-default stage kept it.
    """
    from orchestrator.services.manifest_runtime_ownership import (
        require_srw_expert_configuration,
    )

    trusted_image = dependencies.srw_image()
    require_srw_expert_configuration(
        expert,
        trusted_image=trusted_image,
        approved_images=dependencies.approved_images(),
    )
    harness_image = expert_harness_image(expert, trusted_image=trusted_image)
    if harness_image is None:
        return None
    owner = principal
    if owner is None and user_id:
        # The admin bypass reads is_admin, which only the user row carries.
        owner = await dependencies.store.get_user(str(user_id))
    if owner is None or not (
        await dependencies.store.user_can_run_custom_harness_images(owner, project_id)
    ):
        raise HTTPException(status_code=403, detail=_CUSTOM_HARNESS_GRANT_REQUIRED)
    return harness_image


async def prepare_job_admission_config(
    *,
    command: JobCreate,
    scope: JobAdmissionScope,
    origin: JobAdmissionOrigin,
    dependencies: JobAdmissionConfigDependencies,
) -> JobAdmissionConfig:
    if origin not in ("user_rest", "internal_rest"):
        raise ValueError(f"Unknown job admission origin: {origin}")
    job = command
    context = dict(scope.context)
    effective_user_id = scope.user_id
    # Resolve project_id: authoritative internal origin / public request,
    # then the user's default only when no thread/parent constrained scope.
    project_id = scope.project_id
    if not project_id and effective_user_id and not scope.origin_bound:
        try:
            user = await dependencies.store.get_user(effective_user_id)
            if user and user.get("default_project_id"):
                project_id = str(user["default_project_id"])
        except Exception as e:
            logger.warning(
                f"Failed to resolve default project for user {effective_user_id}: {e}"
            )

    await dependencies.require_project_access(
        scope.principal,
        project_id,
        denial_detail=(
            _INTERNAL_JOB_SCOPE_DENIED
            if origin == "internal_rest"
            else "Project role 'editor' or higher required"
        ),
    )

    # Resolve project config fallback plus the authoritative DB expert
    # selection.  Root jobs persist a concrete expert id; internal
    # children/specialists keep their explicit/inherited selector and never
    # silently acquire a user's current default.
    project = None
    # An inline Expert is a complete definition the caller owns for this job;
    # it is never layered over, or combined with, a catalogue selection.
    inline_expert = (
        job.expert.inline if isinstance(job.expert, InlineExpertSelection) else None
    )
    # One catalogue, one selector: `expert` takes a bundled slug or a DB
    # expert UUID and resolves to the (base config, DB overlay) pair this
    # funnel persists. The deprecated aliases go through the same helper,
    # so the "two experts in one call" refusal is stated once — see
    # knowledge-base/knowledge/issues/experts_one_catalogue_two_selection_paths.md.
    try:
        expert_choice = resolve_expert_selection(
            expert=None if inline_expert is not None else job.expert,
            config_name=job.config_name,
            expert_id=job.expert_id,
        )
    except ExpertReferenceConflict as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    expert_row: dict[str, Any] | None = None
    # Display-only provenance is server-recorded for inline experts only.
    context.pop("expert_based_on", None)
    if inline_expert is not None:
        if expert_choice.kind != "default":
            raise HTTPException(
                status_code=400,
                detail=(
                    "An inline expert cannot be combined with config_name or "
                    "expert_id; select one expert source."
                ),
            )
        from orchestrator.services.inline_expert import admit_inline_expert

        expert_row = admit_inline_expert(
            inline_expert,
            role="worker",
            trusted_image=dependencies.srw_image(),
            approved_images=dependencies.approved_images(),
        )
        context["expert_selection"] = {"source": "inline"}
        if job.expert_based_on:
            context["expert_based_on"] = job.expert_based_on
    if expert_choice.kind == "bundled" and job.expert:
        # `expert` means "an entry from the catalogue", so a slug that is
        # not in it is a typo, not a deployment config. Refuse now: the
        # alternative is a job that provisions and only fails when the
        # agent cannot load its config. `config_name` keeps accepting
        # non-catalogue deployment configs, unvalidated, as it always did.
        if not dependencies.bundled_expert_exists(expert_choice.config_name):
            raise HTTPException(
                status_code=400,
                detail=(
                    f"Unknown expert '{expert_choice.config_name}'. Use "
                    "list_experts (GET /api/experts) to see the selectable "
                    "experts; pass a bundled expert id or a DB expert UUID."
                ),
            )
    explicit_expert_id = expert_choice.expert_id
    # Write boundary for the pod entrypoint's one caller-controlled word.
    # `config_name` still accepts non-catalogue deployment configs (the
    # branch above only vets `expert`), so this is the only charset check
    # a job's stored selector ever gets — and jobs.config_name is read back
    # by dispatch, resume, subjob grafting and every recovery path.
    config_name = canonical_config_name(
        validated_config_name(expert_choice.config_name) or "worker_base"
    )
    # The resolver can never emit both halves; assert it rather than trust
    # it, because "a DB expert layered over someone else's bundled base"
    # is a config nobody reviewed.
    if explicit_expert_id and config_name != "worker_base":
        raise HTTPException(
            status_code=400,
            detail=(
                "expert_id cannot be combined with a bundled worker "
                "config_name; select one expert source"
            ),
        )
    request_config_override = job.config_override
    try:
        requested_workspace_backend = configured_workspace_backend(
            request_config_override
        )
    except WorkspaceContractError as exc:
        raise HTTPException(
            status_code=422,
            detail={"code": exc.code, "message": exc.detail},
        ) from exc
    project_default_override: dict[str, Any] | None = None
    if project_id:
        project = await dependencies.store.get_project(project_id)
        if not project:
            raise HTTPException(
                status_code=404, detail=f"Project '{project_id}' not found"
            )
        # Layer 2 of the archived-project refusal (§4.3 of
        # knowledge-base/knowledge/features/project_and_job_list_filtering.md).
        # It has to be HERE and not on the guard above: an X-Internal-Key
        # caller — all MCP traffic, all agent delegation, the bench
        # sweeper — skips require_project_member entirely, so the flag
        # would only ever cover the cockpit. This load is unconditional
        # across both paths. Critic/scholar/curator subjobs call
        # postgres_db.create_job directly and stay exempt by construction:
        # finishing in-flight work is not new work.
        if project_is_archived(project):
            raise HTTPException(status_code=409, detail=PROJECT_ARCHIVED_DETAIL)
        project_default_override = (
            None
            if project.get("manifest_composed")
            else project.get("default_config_override")
        )
        if project_default_override:
            # asyncpg may return JSONB as a string — parse it
            if isinstance(project_default_override, str):
                project_default_override = json.loads(project_default_override)
            if (
                isinstance(project_default_override, dict)
                and "workspace" in project_default_override
            ):
                # Slice A2b: the workspace defaults chain reads
                # project_workspace_defaults for the Project layer; a legacy
                # Project's stored backend no longer leaks through here.
                project_default_override = {
                    key: value
                    for key, value in project_default_override.items()
                    if key != "workspace"
                }

    config_override = project_default_override
    resolved_expert_id = explicit_expert_id
    # A worker launched from an interactive thread is still a user-level
    # root job (the thread supplies scope/datasources, not a worker parent).
    # Only actual worker children/specialists carry parent_job_id.
    root_creation = not job.parent_job_id
    should_resolve_default = (
        expert_row is None
        and root_creation
        and bool(effective_user_id)
        and config_name == "worker_base"
        and dependencies.experts_db_enabled()
        and await dependencies.user_experts_enabled()
    )
    should_validate_explicit = (
        bool(explicit_expert_id)
        and bool(effective_user_id)
        and dependencies.experts_db_enabled()
    )
    selection = None
    unselected_config_override: dict[str, Any] | None = None
    harness_image: str | None = None
    try:
        if should_resolve_default or should_validate_explicit:
            principal = scope.principal
            selection = await dependencies.resolve_worker_expert(
                user_id=str(effective_user_id),
                project_id=project_id,
                explicit_expert_id=explicit_expert_id,
                is_admin=bool((principal or {}).get("is_admin")),
            )
            from orchestrator.services.manifest_runtime_ownership import (
                require_srw_expert_configuration,
            )

            require_srw_expert_configuration(selection.expert)
            # Its launch rule and grant are admitted below, once it is known
            # whether this Expert is the caller's or a displaceable default.
            harness_image = expert_harness_image(
                selection.expert, trusted_image=dependencies.srw_image()
            )
            resolved_expert_id = str(selection.expert["id"])
            config_name = "worker_base"
            if selection.project_override and not (project or {}).get(
                "manifest_composed"
            ):
                unselected_config_override = dict(config_override or {})
                config_override = deep_merge_dicts(
                    config_override or {}, selection.project_override
                )
            context["expert_selection"] = {
                "source": selection.source,
                "expert_id": resolved_expert_id,
            }
        elif (
            expert_row is None
            and root_creation
            and config_name == "worker_base"
            and project
            and project.get("default_config_name")
            and not dependencies.experts_db_enabled()
        ):
            # Emergency compatibility mode only.  In normal operation the
            # typed project_experts pointer supersedes this legacy slug.
            config_name = canonical_config_name(project["default_config_name"])
    except ExpertSelectionError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except DefaultExpertUnavailable as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    if selection is None and expert_choice.kind == "bundled":
        # Same field the DB path stamps, so "who did this dispatcher pick,
        # and did it pick at all?" has one answer whichever store the
        # expert lives in. Reading exactly this key across eight jobs is
        # how the two-path defect was diagnosed.
        context["expert_selection"] = {
            "source": "bundled",
            "expert": expert_choice.reference,
        }
    expert_source: Literal["caller", "scope", "fallback"] = "caller"
    if root_creation and expert_choice.kind == "default" and expert_row is None:
        if selection is not None:
            expert_source = "fallback" if selection.source == "application" else "scope"
        else:
            # Only the legacy project slug above can have moved config_name.
            expert_source = "fallback" if config_name == "worker_base" else "scope"
    pending_harness_expert: dict[str, Any] | None = None
    if selection is not None:
        if expert_source == "caller":
            harness_image = await admit_expert_harness(
                selection.expert,
                principal=scope.principal,
                user_id=effective_user_id,
                project_id=project_id,
                dependencies=dependencies,
            )
        else:
            pending_harness_expert = selection.expert

    if request_config_override:
        config_override = deep_merge_dicts(
            config_override or {}, request_config_override
        )
        if unselected_config_override is not None:
            unselected_config_override = deep_merge_dicts(
                unselected_config_override, request_config_override
            )

    workspace_selection = None
    workspace_supplied = "workspace" in job.model_fields_set
    if workspace_supplied and not root_creation:
        raise HTTPException(
            422,
            "Child jobs inherit their parent workspace; select it on the root execution.",
        )
    # Every root Job with an owner resolves the workspace defaults chain; a
    # supplied workspace without an owner still gets the 422 below.
    if root_creation and (workspace_supplied or effective_user_id):
        from orchestrator.services.manifest_workspace_selection import (
            select_execution_workspace,
        )
        from shared.runtime.core.workspace_selection import bind_execution_workspace

        if not effective_user_id:
            raise HTTPException(422, "Workspace selection requires an execution owner.")
        workspace_config, workspace_selection = await select_execution_workspace(
            dependencies.store,
            scope.principal or {"id": str(effective_user_id)},
            project_id=project_id,
            role="worker",
            workspace=job.workspace,
            supplied=workspace_supplied,
            # Duplicate-selection validation concerns authored request fields;
            # an inherited legacy Project backend must yield to this choice.
            config_override=request_config_override
            if workspace_supplied
            else config_override,
        )
        config_override = bind_execution_workspace(
            config_override or {}, workspace_config
        )
        if unselected_config_override is not None:
            unselected_config_override = bind_execution_workspace(
                unselected_config_override, workspace_config
            )
        if workspace_supplied:
            requested_workspace_backend = workspace_config["backend"]

    return JobAdmissionConfig(
        context=context,
        project_id=project_id,
        config_name=config_name,
        config_override=config_override,
        expert_id=resolved_expert_id,
        request_config_override=request_config_override,
        requested_workspace_backend=requested_workspace_backend,
        root_creation=root_creation,
        workspace_selection=workspace_selection,
        expert_source=expert_source,
        unselected_config_override=unselected_config_override,
        expert_row=expert_row,
        harness_image=harness_image,
        pending_harness_expert=pending_harness_expert,
    )
