"""Public documentation for GET /api/jobs, not a runtime response filter.

The route keeps its dict[str, Any] response serializer. These models are used
only in FastAPI's additional response documentation and in contract tests.
Changing them must not drop existing extension fields, coerce JSONB text, or
replace the route/store's authorization and private-field redaction.
"""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class WorkspaceRecoveryView(BaseModel):
    """Coordinate-free public recovery contract shared by list/detail/progress."""

    operation_id: UUID
    state: str
    reason_code: str
    message: str
    started_at: datetime
    deadline_at: datetime
    next_check_at: datetime | None
    retryable: bool
    cleanup_pending: bool


class VMCreationView(BaseModel):
    """Bounded provisioning progress; Resume advice is not execution authority."""

    request_id: UUID
    state: str
    stage: str
    reason_code: str
    message: str
    resumable: bool


class WorkspaceLifecycleView(BaseModel):
    """Safe workspace compute state (a VM's, or a job container's), separate
    from the human wait or Job status."""

    state: str = Field(
        description=(
            "What the workspace is doing. unsaved: the job is finished, but "
            "its files could not be saved, so its workspace is kept."
        )
    )
    idle_expires_at: datetime | None = None
    reason_code: str | None = None
    next_retry_at: datetime | None = None
    kept_until: datetime | None = Field(
        default=None,
        description=(
            "Only with state unsaved: when the workspace is deleted, saved or "
            "not. Null keeps it until the job is deleted."
        ),
    )
    since: datetime | None = Field(
        default=None,
        description="When a container workspace entered this state, if known.",
    )


class WorkspaceCreationView(BaseModel):
    """Read-only container startup stage for the current exact receipt."""

    stage: str
    state: str
    reason_code: str = Field(
        description=(
            "Why the startup is where it is. With state attention: "
            "invalid_image, invalid_configuration, pull_deadline, "
            "readiness_deadline, ssh_deadline, container_exited (the "
            "workspace container stopped before it was ready), "
            "network_policy_unenforced (the cluster did not enforce the "
            "workspace's network policy in time, so the workspace was not "
            "started) or network_gate_unreachable (the workspace's network "
            "check could not reach the start-up probe on its node)."
        )
    )
    readiness_deadline_at: datetime | None
    exit_code: int | None = Field(
        description="Workspace container exit code; set only for readiness/attention/container_exited."
    )
    automatic_retries: int = Field(
        default=0,
        description=(
            "How often SRW has already started this workspace again by itself "
            "because it ran out of time (pull_deadline, readiness_deadline, "
            "ssh_deadline). Counted per start of the job."
        ),
    )
    automatic_retries_left: int = Field(
        default=0,
        description=(
            "How often it still will. 0 with state attention means the job "
            "waits for a person: resume it (after one of the three "
            "deadlines) or cancel it."
        ),
    )


class PublicJobListItem(BaseModel):
    """Current list-row projection; additional public fields remain compatible."""

    model_config = ConfigDict(extra="allow")

    id: UUID
    description: str
    title: str | None = Field(
        description=(
            "Display name a person gave the job (PATCH /api/jobs/{id}); null "
            "when it was never named. Show the description then."
        )
    )
    status: str
    completion_outcome_kind: str | None
    origin: str
    config_name: str | None
    expert_id: UUID | None = Field(
        description="The account/global Expert the job ran; null for bundled experts."
    )
    expert_display_name: str | None = Field(
        description=(
            "The display name of the Expert the job runs as: the stored "
            "Expert, the Expert an inline copy started from, or the bundled "
            "Expert named by config_name. Such jobs often store config_name "
            "'worker_base', so label the expert from this when it is set. "
            "Null for an inline Expert that only names itself; GET "
            "/api/jobs/{id} names that one too."
        )
    )
    assigned_agent_id: UUID | None
    user_id: UUID | None
    project_id: UUID | None
    parent_job_id: UUID | None
    priority: int
    repo_name: str | None
    branch_name: str | None
    gitea_url: str | None = Field(
        description=(
            "Browser URL of the job's Gitea repository under the installation's "
            "real repository owner; null without a repository or a public Gitea URL."
        )
    )
    merge_status: str | None
    diff_status: str | None
    cloud_diff_baseline_commit: str | None
    exported_at: datetime | None
    exported_folder_handle: str | None
    error_message: str | None
    created_at: datetime
    created_by_thread_id: UUID | None
    snapshot_status: str | None
    snapshot_kept_until: datetime | None = Field(
        description=(
            "Until when the saved files of a finished job are kept "
            "(s3.snapshotRetentionDays after its end). Null for a job that is "
            "not finished, whose files are kept, and for one without saved "
            "files."
        ),
    )
    project_name: str | None
    pending_approval: bool
    pending_approval_request_id: UUID | None
    held_by: str | None = Field(
        description=(
            "Who or what holds a paused job; null when nobody does, and for "
            "every other job. completion_report_parked and "
            "worker_execution_outcome_unknown: a Resume is refused. "
            "Anything else, such as public_pause, waits for a Resume."
        )
    )
    held_by_job_id: UUID | None = Field(
        description=(
            "The job above this one that is paused, failed or cancelled, and that "
            "a created or paused job waits for. Null while held_by says something."
        )
    )
    freeze_type: str | None = Field(
        description=(
            "Why the job stopped at a point of its own, for example "
            "project_archived; null when it did not."
        )
    )
    display_root_id: UUID
    is_display_root: bool
    subjob_count: int = Field(
        description="Unfiltered descendant count, independent of visible child rows."
    )
    workspace_contract: dict[str, Any] = Field(
        description="Safe workspace tier/state projection; no private lease identity or endpoints."
    )
    workspace_recovery: WorkspaceRecoveryView | None = Field(
        description="Safe unresolved VM workspace recovery state; no controller coordinates or diagnostics."
    )
    vm_creation: VMCreationView | None = Field(
        description="Safe VM creation progress and advisory Resume availability."
    )
    workspace_lifecycle: WorkspaceLifecycleView | None = Field(
        description="Safe VM or container workspace state; no runtime identities, coordinates or other users' leases."
    )
    workspace_creation: WorkspaceCreationView | None = Field(
        description="Current container startup stage; null without an exact active receipt."
    )
    audit_count: int | None = Field(
        description="Null when the optional audit service is unavailable; zero when available with no entries."
    )
    cloud_review_mode: str
    exported_folder_url: str | None
    phases: bool | None = Field(
        description=(
            "Whether the job plans in phases: true (the planned procedure in "
            "phases, for long work) or false (the job works on its task "
            "directly and ends with job_complete). Decided when the job was "
            "created, from its own override, the project default or its "
            "expert. Null for a job from before this setting and for one on a "
            "custom harness."
        )
    )


class PublicJobListFilters(BaseModel):
    """Applied filters, including defaults and deduplicated repeated values."""

    model_config = ConfigDict(extra="allow")

    status: list[str]
    origin: list[str] = Field(
        description="Empty means every origin; the API has no default origin filter."
    )
    project_id: list[str]
    has_project: bool | None
    include_archived_projects: bool
    search: str | None = Field(
        description="Preserves omitted (null) versus explicitly empty search text."
    )
    user_id: str | None = Field(
        description="Admin-only owner filter; a non-admin self-query is echoed as null."
    )


class PublicJobListPage(BaseModel):
    """A page of display roots with their matching children, not a row-count page."""

    model_config = ConfigDict(extra="allow")

    jobs: list[PublicJobListItem] = Field(
        description="Roots and matching children; the number of rows can exceed limit."
    )
    total: int | None = Field(
        description="Display-root count, capped at 10,000; null when include_total=false."
    )
    total_is_capped: bool = Field(
        description="True means total is a lower bound; false when counting was skipped."
    )
    has_more: bool = Field(
        description="Whether another display root exists, independent of total."
    )
    limit: int = Field(description="Requested number of display roots (1–500).")
    offset: int = Field(description="Number of display roots skipped.")
    as_of: str = Field(
        description=(
            "Creation-time watermark; pass back on later pages to exclude newer inserts. "
            "Not a snapshot of status changes or deletions. Generated UTC uses Z; accepted "
            "offset and naive input timestamps retain their existing serialization."
        )
    )
    filters: PublicJobListFilters


class JobListFailure(BaseModel):
    detail: str


class JobListValidationIssue(BaseModel):
    model_config = ConfigDict(extra="allow")

    loc: list[str | int]
    msg: str
    type: str


class JobListValidationFailure(BaseModel):
    detail: str | list[JobListValidationIssue]


# `responses`, rather than `response_model`, documents the existing payload
# without replacing the dictionary response field and its serializer.
JOB_LIST_RESPONSES = {
    200: {"model": PublicJobListPage},
    400: {
        "model": JobListFailure,
        "description": "Offset exceeds the supported window.",
    },
    401: {"model": JobListFailure, "description": "Authentication required."},
    403: {
        "model": JobListFailure,
        "description": "Approval, visibility or token scope refused.",
    },
    422: {
        "model": JobListValidationFailure,
        "description": "Invalid query or unsupported filter combination.",
    },
    500: {
        "model": JobListFailure,
        "description": "Existing storage/audit failure detail.",
    },
}
