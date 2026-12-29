"""Existing public job projections with explicit application collaborators.

The projection preserves extension fields and the original JSONB representation.
Workspace lifecycle and cloud backend selection remain application-owned; these
helpers neither construct provisioners nor perform network or database I/O.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any, Callable, Mapping, Protocol
from uuid import UUID

from orchestrator.security.config_redaction import (
    redact_public_config_override,
    strip_url_userinfo,
)
from orchestrator.services.cloud.handles import SessionFolderHandle
from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_KEY,
    LAST_IDLE_RELEASE_KEY,
)
from orchestrator.database.unsaved_workspace import UNSAVED_WORKSPACE_KEY
from orchestrator.database.workspace_start_retry import WORKSPACE_START_RETRY_KEY
from orchestrator.services.container_lifecycle_view import (
    container_job_lifecycle_view,
)
from orchestrator.services.job_canceller import CANCELLER_CONTEXT_KEY
from orchestrator.services.job_final_save import CONTAINER_SNAPSHOT_KEY, FINAL_SAVE_KEY
from orchestrator.services.job_workspace_restore_record import (
    IDE_RESTORE_KEY,
    RESTORE_KEY,
    old_files_are_saved,
    workspace_restored_from,
)
from orchestrator.services.snapshot_retention import (
    SETTING_COLUMN,
    ended_job_days,
    snapshot_kept_until,
)
from orchestrator.services.vm_creation_progress import vm_creation_projection
from shared.content_redaction import sanitize_data, sanitize_text
from shared.hidden_credentials import hide_transport_credentials
from shared.workspace_contract import (
    WORKSPACE_CONTRACT_CONTEXT_KEY,
    WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    WORKSPACE_RUNTIME_CONTEXT_KEY,
    workspace_contract_projection,
)


# A capture's token and its start (SnapshotService.capture_vm_snapshot) are
# for the capture's own writes and for people reading the database; the public
# job and Session answers drop them from a copy of the snapshot record.
SNAPSHOT_CAPTURE_KEYS = ("capture_token", "capture_started_at")


def public_snapshot_record(snapshot: Any) -> Any:
    """The snapshot record without the capture's own keys: a new dict when
    one is there, the value itself otherwise (the row is never changed)."""
    if not isinstance(snapshot, dict) or not any(
        key in snapshot for key in SNAPSHOT_CAPTURE_KEYS
    ):
        return snapshot
    return {
        key: value
        for key, value in snapshot.items()
        if key not in SNAPSHOT_CAPTURE_KEYS
    }


#: The ``context`` records in which the server keeps the text of a failure it
#: also wrote to ``error_message``: the retried infrastructure failure, the
#: hold of a pause, the last tripped recovery, the freeze before the last
#: resume and the delivery of the job's files.
_FAILURE_RECORD_KEYS = (
    "infra_transient",
    "_operator_pause_hold",
    "_lease_recovery_last_trip",
    "last_freeze_data",
    "job_outbox",
)


def shown_error(error: Any) -> Any:
    """The error of a job as people and agents see it: a failed push or a
    provider's answer can quote a credential. The row keeps the text as it is;
    ``None`` stays ``None``."""
    return sanitize_text(error) if isinstance(error, str) else error


def shown_error_record(record: Any) -> Any:
    """:func:`shown_error` for a structured record, in its JSONB form."""
    if not isinstance(record, str):
        return sanitize_data(record).value
    try:
        parsed = json.loads(record)
    except (json.JSONDecodeError, TypeError):
        return sanitize_text(record)
    clean = sanitize_data(parsed)
    return json.dumps(clean.value) if clean.redacted else record


class JobCloudBackend(Protocol):
    @property
    def backend_id(self) -> str: ...

    @property
    def is_initialized(self) -> bool: ...

    def get_session_folder_browser_url(
        self, handle: SessionFolderHandle
    ) -> str | None: ...


_WORKSPACE_RECOVERY_MESSAGES = {
    "workspace_runtime_not_ready": "Recovering workspace — waiting for guest networking.",
    "workspace_transport_unavailable": "Recovering workspace — transport is temporarily unavailable.",
    "workspace_replacement_observed": "Recovering workspace — validating the replacement runtime.",
    "workspace_identity_conflict": "Recovery paused — workspace identity changed unexpectedly.",
    "prior_runtime_unfenced": "Previous workspace execution could not be proven stopped.",
    "shared_workspace_writers_unfenced": "Recovery paused — another workspace writer could not be proven stopped.",
    "tool_outcome_unknown": "Recovery paused — an interrupted command may have completed remotely.",
    "checkpoint_unavailable": "Recovery paused — the durable checkpoint is unavailable.",
    "workspace_recovery_deadline_exceeded": "Recovery paused — the recovery deadline elapsed.",
}
_WORKSPACE_RECOVERY_STATES = {
    "recovering",
    "observing",
    "waiting_runtime",
    "verifying_stop",
    "attesting",
    "reconciling_outcome",
    "paused_attention",
}

_VM_PHASE_ATTENTION_MESSAGES = {
    "vm_rootdisk_stalled": "VM disk preparation needs attention because progress has stopped.",
    "vm_runtime_changed": "VM startup needs attention because its runtime changed unexpectedly.",
    "vm_phase_identity_conflict": "VM startup needs attention because its workspace identity could not be verified.",
}


def _vm_phase_attention_message(vm: Mapping[str, Any]) -> str | None:
    from orchestrator.services.dispatch_guards import vm_phase_decision

    if vm.get("status") == "query_failed":
        return "VM startup needs attention because its progress could not be verified. The workspace disk is retained."
    if vm.get("status") == "ready" and (
        vm.get("provisioning_attention_reason") is None
        and vm.get("provisioning") is None
    ):
        return None
    # Existing cleanup, dependency and initialization handlers own their
    # diagnostics. Only initial VM startup uses the new phase policy.
    if vm.get("status") not in {
        "creating",
        "created",
        "provisioning",
        "starting",
        "ssh_pending",
        "running",
        "query_failed",
        "ready",
    }:
        return None
    if vm.get("initialization_started_at") is not None and vm.get("status") != "ready":
        return None
    decision = vm_phase_decision(
        vm,
        now=time.time(),
        timeout_s=int(os.environ.get("VM_PROVISION_TIMEOUT_S", "600")),
        rootdisk_stall_timeout_s=int(
            os.environ.get("VM_ROOTDISK_STALL_TIMEOUT_S", "2700")
        ),
    )
    if decision.action != "attention":
        return None
    return (
        _VM_PHASE_ATTENTION_MESSAGES.get(
            decision.reason,
            "VM startup needs attention because its progress could not be verified.",
        )
        + " The workspace disk is retained."
    )


def vm_provisioning_message(vm: Any) -> str | None:
    """Same safe startup/cleanup diagnostic for list and detail reads."""
    if not isinstance(vm, dict):
        return None
    if (
        vm.get("status") == "retiring_process_zero"
        or vm.get("retirement_cleanup_pending") is True
    ):
        reason = (
            "VM cleanup is waiting to verify that previous workspace processes have stopped. "
            if vm.get("status") == "retiring_process_zero"
            else "VM cleanup is waiting for the previous workspace release to finish. "
        )
        return reason + "The workspace disk is retained; cleanup retries automatically."
    if not isinstance(vm.get("status"), str):
        return None
    observation = vm.get("creation_observation")
    if (
        vm["status"] in {"waiting_capacity", "waiting_golden", "waiting_headscale"}
        and isinstance(observation, dict)
        and observation.get("outcome") == "transport_unknown"
    ):
        return (
            "The VM controller cannot be reached. The job keeps waiting and "
            "tries again."
        )
    return _vm_phase_attention_message(vm)


# The coordinate-free slice of a controller's live VM status reply. The rest of
# it — pod IP, VM name and namespace, VM/pod UIDs, provision generation — is
# the transport and generation authority redact_job_config_override keeps off
# the job API; the controller's raw error text is dropped with it.
_PUBLIC_LIVE_VM_KEYS = ("status", "ready", "phase", "vmi_phase", "created")


def public_vm_status(vm: Any) -> dict[str, Any]:
    """What the job API shows of a job's ``context.vm`` branch: its lifecycle
    status and the same safe diagnostic ``redact_job_config_override`` turns
    into ``error_message``. SSH host/port, host-key pin and identities stay
    server-side."""
    vm = vm if isinstance(vm, Mapping) else {}
    public: dict[str, Any] = {"status": vm.get("status")}
    message = vm_provisioning_message(dict(vm))
    if message:
        public["message"] = message
    return public


def public_live_vm_status(live: Mapping[str, Any]) -> dict[str, Any]:
    """The coordinate-free fields of a live VM controller status reply."""
    return {key: live.get(key) for key in _PUBLIC_LIVE_VM_KEYS}


def workspace_recovery_projection(job: Mapping[str, Any]) -> dict[str, Any] | None:
    """Return the coordinate-free public view of one unresolved recovery."""

    raw = job.get("_workspace_recovery", job.get("workspace_recovery"))
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except (TypeError, ValueError):
            return None
    if not isinstance(raw, Mapping):
        return None
    try:
        operation_id = str(UUID(str(raw.get("operation_id"))))
    except (TypeError, ValueError, AttributeError):
        return None
    state = str(raw.get("state") or "")
    reason_code = str(raw.get("reason_code") or "")
    if (
        state not in _WORKSPACE_RECOVERY_STATES
        or reason_code not in _WORKSPACE_RECOVERY_MESSAGES
    ):
        return None
    return {
        "operation_id": operation_id,
        "state": state,
        "reason_code": reason_code,
        "message": _WORKSPACE_RECOVERY_MESSAGES[reason_code],
        "started_at": raw.get("started_at"),
        "deadline_at": raw.get("deadline_at"),
        "next_check_at": raw.get("next_check_at"),
        # Shared workspace participants see the same coordinate-free recovery
        # state, but only the canonical job owner may create its successor.
        # Missing ownership evidence fails closed for rolling-upgrade rows.
        "retryable": state == "paused_attention" and raw.get("canonical_owner") is True,
        "cleanup_pending": raw.get("cleanup_pending") is True,
    }


def redact_job_config_override(
    job: dict[str, Any],
    *,
    vm_mode: Callable[[], str],
    runtime_incarnation_key: str,
    redact_config_override: Callable[..., Any],
) -> dict[str, Any]:
    """Strip credentials and private workspace lease identity from a job."""

    job = dict(job)
    if "error_message" in job:
        job["error_message"] = shown_error(job["error_message"])
    if job.get("error_details"):
        job["error_details"] = shown_error_record(job["error_details"])
    if job.get("freeze_data"):
        job["freeze_data"] = shown_error_record(job["freeze_data"])
    # Read before anything is stripped: the view compares the Pod a release
    # record names with the workspace's, both of which go below. It holds
    # only its state, a time and a fixed reason code. A list row carries no
    # context: query_jobs computed its view before it dropped the context.
    lifecycle = (
        container_job_lifecycle_view(job)
        if "context" in job
        else job.get("workspace_lifecycle")
    )
    # Where the workspace last came from (a snapshot or the Git repository),
    # read from the restore record that is stripped below; a list row keeps
    # what query_jobs read.
    restored_from, restored_at = (
        workspace_restored_from(job.get("context"))
        if "context" in job
        else (job.get("workspace_restored_from"), job.get("workspace_restored_at"))
    )
    kept_until = (
        snapshot_kept_until(job, ended_job_days(job))
        if "context" in job
        else job.get("snapshot_kept_until")
    )
    job.pop(SETTING_COLUMN, None)
    # get_job loads native idle authority for approval's route-load fence; it
    # is not part of the public Job projection.
    job.pop("workspace_idle_episode", None)
    job.pop("workspace_idle_revision", None)
    # Read by the view above and by the job's progress, which says who holds it.
    job.pop("_stopped_ancestor_id", None)
    if (
        not isinstance(job.get("workspace_contract"), dict)
        or "state" not in job["workspace_contract"]
    ):
        job["workspace_contract"] = workspace_contract_projection(
            job, vm_mode=vm_mode()
        )
    recovery = workspace_recovery_projection(job)
    job.pop("_workspace_recovery", None)
    job["workspace_recovery"] = recovery
    creation = vm_creation_projection(job)
    job.pop("_vm_creation", None)
    job["vm_creation"] = creation
    job["workspace_lifecycle"] = lifecycle
    job["workspace_restored_from"] = restored_from
    job["workspace_restored_at"] = restored_at
    job["snapshot_kept_until"] = kept_until
    if "context" in job:
        # Not in a list row, which has no context.
        job["workspace_saved_copy"] = old_files_are_saved(job["context"])
    job = redact_nested_workspace_state(
        job, field="context", runtime_incarnation_key=runtime_incarnation_key
    )
    context = job.get("context")
    context_was_str = isinstance(context, str)
    if context_was_str:
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, TypeError):
            context = None
    if isinstance(context, dict):
        vm = context.get("vm")
        if (
            job.get("status") in {"created", "paused"}
            and not job.get("error_message")
            and isinstance(vm, dict)
        ):
            message = vm_provisioning_message(vm)
            if message:
                job["error_message"] = message
        # The coordinate-free workspace_contract projection above is the
        # public contract. Provisioner branches contain SSH hosts, pod/service
        # coordinates and generation authority needed only by server and
        # worker paths; never return them from the user-facing job API. The
        # binding and the idle release records carry the Pod UID and its host
        # key; the restore record is shown as workspace_lifecycle. The IDE's
        # record names its Pod, its host key and its address, and the IDE's
        # own restore record is internal: the IDE status
        # (GET /api/jobs/{id}/ide) says what the IDE is doing. The records of
        # the last save name the volume claim and an object in the store.
        public_context = dict(context)
        # Read before the records below go: a job moved from Virtual to its own
        # machine may keep the Virtual request, but its files come from Git.
        virtual = job["workspace_contract"].get("assigned_backend") == "virtual"
        upgraded = context.get("workspace_container") or context.get("vm")
        job["file_source"] = "storage" if virtual and not upgraded else "git"
        for key in (
            "vm",
            "last_vm",
            "_vm_creation_pending",
            "workspace_container",
            "last_workspace_container",
            "_workspace_binding",
            WORKSPACE_CONTRACT_CONTEXT_KEY,
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
            WORKSPACE_RUNTIME_CONTEXT_KEY,
            "workspace_backend",
            IDLE_RELEASE_KEY,
            LAST_IDLE_RELEASE_KEY,
            RESTORE_KEY,
            "ide_session",
            IDE_RESTORE_KEY,
            FINAL_SAVE_KEY,
            CONTAINER_SNAPSHOT_KEY,
            # Shown as workspace_creation and workspace_lifecycle; both name
            # internal identities.
            WORKSPACE_START_RETRY_KEY,
            UNSAVED_WORKSPACE_KEY,
            # Shown as cancelled_by (services.job_reads).
            CANCELLER_CONTEXT_KEY,
        ):
            public_context.pop(key, None)
        if "snapshot" in public_context:
            public_context["snapshot"] = public_snapshot_record(
                public_context["snapshot"]
            )
        for key in _FAILURE_RECORD_KEYS:
            if key in public_context:
                public_context[key] = shown_error_record(public_context[key])
        # A row from before managed repositories had credential-free URLs
        # holds the Git server's password in ``git_remote_url``.
        public_context = strip_url_userinfo(public_context)
        job["context"] = (
            json.dumps(public_context) if context_was_str else public_context
        )
    if (
        creation is not None
        and job.get("status") in {"created", "paused", "failed"}
        and not job.get("error_message")
        and recovery is None
    ):
        job["error_message"] = creation["message"]
    # A configuration the agent froze itself holds the keys the dispatch
    # delivered. The agent reads the stored row, never this projection.
    frozen = job.get("resolved_config")
    if frozen is not None:
        cleaned = redact_public_config_override(frozen)
        # The catalog row's request fields stay: they say what the job sends.
        cleaned = strip_url_userinfo(
            redact_config_override(cleaned, keep_request_fields=True)
        )
        if isinstance(frozen, str) and cleaned is not None:
            cleaned = json.dumps(cleaned)
        job["resolved_config"] = cleaned
    co = job.get("config_override")
    if co is None:
        return job
    was_str = isinstance(co, str)
    if was_str:
        try:
            co = json.loads(co)
        except (json.JSONDecodeError, TypeError):
            # Opaque/garbage — drop it rather than risk returning a raw secret.
            job = dict(job)
            job["config_override"] = None
            return job
    job = dict(job)
    cleaned = hide_transport_credentials(strip_url_userinfo(redact_config_override(co)))
    if isinstance(cleaned, dict) and isinstance(cleaned.get("workspace"), dict):
        workspace = dict(cleaned["workspace"])
        workspace.pop("remote", None)
        cleaned = {**cleaned, "workspace": workspace}
    job["config_override"] = json.dumps(cleaned) if was_str else cleaned
    return job


def redact_nested_workspace_state(
    record: dict[str, Any], *, field: str, runtime_incarnation_key: str
) -> dict[str, Any]:
    """Remove provisioner-only lease fields while preserving JSONB shape."""

    value = record.get(field)
    was_str = isinstance(value, str)
    if was_str:
        try:
            value = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return record
    if not isinstance(value, dict):
        return record

    cleaned = value
    changed = False
    for context_key in ("workspace_container", "vm"):
        context = cleaned.get(context_key)
        if not isinstance(context, dict) or not any(
            key in context
            for key in (
                "_canvas_workspace_generation",
                runtime_incarnation_key,
                "_docker_workspace_lease_id",
                "_docker_workspace_trust_mode",
                "_docker_workspace_attested",
                "_docker_workspace_host_key_fingerprint",
                "quarantine_reason",
                "initial_runtime",
            )
        ):
            continue
        if not changed:
            cleaned = dict(cleaned)
            changed = True
        context = dict(context)
        context.pop("_canvas_workspace_generation", None)
        context.pop(runtime_incarnation_key, None)
        context.pop("_docker_workspace_lease_id", None)
        context.pop("_docker_workspace_trust_mode", None)
        context.pop("_docker_workspace_attested", None)
        context.pop("_docker_workspace_host_key_fingerprint", None)
        context.pop("quarantine_reason", None)
        context.pop("initial_runtime", None)
        cleaned[context_key] = context
    if not changed:
        return record
    result = dict(record)
    result[field] = json.dumps(cleaned) if was_str else cleaned
    return result


def resolve_exported_folder_url(
    handle_str: str | None,
    *,
    resolve_backend: Callable[[str | None], JobCloudBackend],
) -> str | None:
    """Browser URL for a job's Mode B export folder, or None.

    The job row stores only the opaque handle, so without this the cockpit has
    no way to re-open the folder after the export response is gone (a reload,
    or a popup the browser blocked). Jobs carry no per-row backend column —
    unlike threads, which is why this doesn't reuse
    :func:`_resolve_cloud_session_url` — so the discriminator comes from the
    serialized handle itself, falling back to the active backend for the bare
    legacy form. Pure URL construction, no I/O.
    """
    if not handle_str:
        return None
    backend = resolve_backend(None)
    if not backend.is_initialized:
        return None
    try:
        handle = SessionFolderHandle.from_db(handle_str, backend=backend.backend_id)
        if handle.backend != backend.backend_id:
            backend = resolve_backend(handle.backend)
            if not backend.is_initialized:
                return None
        return backend.get_session_folder_browser_url(handle)
    except Exception:
        return None


def _review_context(job: Mapping[str, Any]) -> dict[str, Any] | None:
    """The job's context when the read carried it, else ``None``."""
    context = job.get("context")
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, TypeError):
            return None
    return context if isinstance(context, dict) else None


def cloud_review_mode(job: Mapping[str, Any], *, has_cloud_folder: bool) -> str:
    """``diff`` when the job has a project-folder diff to review, or one may
    still come; ``open_folder`` otherwise.

    A diff to review: ``diff_status`` is set. One that may still come: the
    job's checkout is at ``reviewed_write_back`` (``context.cloud_checkout``,
    or a read's ``cloud_checkout`` column), or the job is an older one whose
    copy was implicit (no checkout key, a baseline, a project with a
    folder). A read-only copy, a job without one and a loose job get the
    folder affordance: their deliverables are what the outbox delivers. A
    read that carries neither the context nor the column can only answer
    from ``diff_status``; both job lists carry the column.
    """
    if job.get("diff_status"):
        return "diff"
    context = _review_context(job)
    if context is not None:
        known, checkout = True, context.get("cloud_checkout")
    elif "cloud_checkout" in job:
        known, checkout = True, job.get("cloud_checkout")
        if isinstance(checkout, str):
            try:
                checkout = json.loads(checkout)
            except (json.JSONDecodeError, TypeError):
                checkout = None
    else:
        known, checkout = False, None
    if isinstance(checkout, dict):
        return (
            "diff" if checkout.get("access") == "reviewed_write_back" else "open_folder"
        )
    if (
        known
        and checkout is None
        and job.get("cloud_diff_baseline_commit")
        and has_cloud_folder
    ):
        return "diff"
    return "open_folder"


def with_cloud_review_mode(
    job: dict[str, Any], *, resolve_folder_url: Callable[[str | None], str | None]
) -> dict[str, Any]:
    """Attach the computed ``cloud_review_mode`` and drop the raw join column.

    Routing signal for the cockpit's job-review UI (:func:`cloud_review_mode`):
    a job with a project-folder diff to review, or one that may still come,
    goes through the diff-review flow (``'diff'``); everything else gets the
    "Open cloud folder" affordance (``'open_folder'``), whose export is the
    job's outbox re-synced. ``project_has_cloud_folder`` is computed by the
    ``LEFT JOIN projects`` in the postgres read queries, and a list read may
    carry ``cloud_checkout`` as a column; both are popped so neither raw
    column leaves over REST.

    Also resolves ``exported_folder_handle`` into a ready-to-open
    ``exported_folder_url`` for the same reason: handles are opaque to
    everything outside the owning backend, so the cockpit can't derive it.
    """
    job = dict(job)
    has_folder = bool(job.pop("project_has_cloud_folder", False))
    job["cloud_review_mode"] = cloud_review_mode(job, has_cloud_folder=has_folder)
    job.pop("cloud_checkout", None)
    job["exported_folder_url"] = resolve_folder_url(job.get("exported_folder_handle"))
    return job


def _json_mapping(value: Any) -> Mapping[str, Any] | None:
    """``value`` as a mapping, decoding JSONB text; ``None`` for anything else."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (json.JSONDecodeError, TypeError):
            return None
    return value if isinstance(value, Mapping) else None


def effective_phases(job: Mapping[str, Any]) -> bool | None:
    """Whether a job plans in phases (``shared.job_phases``), ``None`` when unknown.

    The frozen configuration (``resolved_config.agent.phases``) is what the
    job runs with, so it is read first; then ``config_override.phases``, which
    admission writes on every job of SRW's own worker. A row without either is
    a job from before the setting or one on a custom harness: ``None``.
    """
    from shared.job_phases import PHASES_KEY, is_phases_value, plans_in_phases

    resolved = _json_mapping(job.get("resolved_config"))
    agent = _json_mapping(resolved.get("agent")) if resolved is not None else None
    for source in (agent, _json_mapping(job.get("config_override"))):
        if source is not None and is_phases_value(source.get(PHASES_KEY)):
            return plans_in_phases(source)
    return None


def review_skipped(job: Mapping[str, Any]) -> bool:
    """Whether a completed job never got the review its configuration asks for.

    The mark is written when the job completes
    (``PostgresDB.mark_verification_skipped``). A job that went back to work
    and was reviewed then has a recorded round, which counts for more.
    """
    context = _json_mapping(job.get("context")) or {}
    return bool(
        job.get("status") == "completed"
        and context.get("verification_skipped")
        and not context.get("verification_rounds")
    )


# What a job runs as: its Expert's name and its model. Both are read from
# what the job already stores (its row, its frozen configuration); neither is
# resolved again, so a later change to an Expert or a default cannot rewrite
# what a finished job says it ran.

#: Where a job's model came from, as the job read answers it.
MODEL_SOURCES = frozenset({"job", "expert", "account_default", "system_default"})


def _frozen_agent(job: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """The ``agent`` block of the job's frozen configuration, if it has one."""
    resolved = _json_mapping(job.get("resolved_config"))
    return _json_mapping(resolved.get("agent")) if resolved is not None else None


def _text(value: Any) -> str | None:
    return value.strip() or None if isinstance(value, str) else None


def is_expert_id(value: Any) -> bool:
    """True for a stored Expert's id (a UUID); a bundled Expert is a slug."""
    try:
        UUID(str(value))
    except (ValueError, AttributeError, TypeError):
        return False
    return True


def expert_template_reference(job: Mapping[str, Any]) -> str | None:
    """The Expert an inline definition was copied from (``expert_based_on``).

    The create form sends a changed Expert as a complete inline copy and names
    the Expert it started from; admission records that name on the job. A
    stored Expert's id or a bundled Expert's slug; ``None`` for every other job.
    """
    context = _json_mapping(job.get("context"))
    return _text(context.get("expert_based_on")) if context is not None else None


def bundled_expert_slug(job: Mapping[str, Any]) -> str | None:
    """The bundled Expert a job names by slug, if any.

    Its own ``config_name``, else the template of an inline copy. A role base
    (``worker_base``) is the framework's root, not an Expert, and a stored
    Expert's id is not a slug.
    """
    from shared.runtime.core.loader import ROOT_NAMES, canonical_config_name

    for value in (expert_template_reference(job), _text(job.get("config_name"))):
        if (
            value
            and not is_expert_id(value)
            and canonical_config_name(value) not in ROOT_NAMES
            and value not in ("default", "defaults")
        ):
            return value
    return None


def job_expert_display_name(
    job: Mapping[str, Any],
    *,
    saved_name: str | None = None,
    template_name: str | None = None,
    bundled_name: Callable[[str], str | None] | None = None,
    base_names: frozenset[str] = frozenset(),
) -> str | None:
    """The name of the Expert a job runs as; ``None`` when nothing names it.

    A job stores ``config_name='worker_base'`` whenever its Expert is not a
    bundled one, so the name comes from, in order:

    * ``saved_name``: the stored Expert the job selected (``expert_id``);
    * ``template_name``: the stored Expert an inline copy started from;
    * the bundled Expert named by slug (``bundled_name`` looks it up);
    * the frozen configuration's own ``display_name``, for an inline Expert
      that names itself. ``base_names`` are the role bases' own names: a
      definition that sets none inherits one of those, which names nothing.

    The list has no frozen configuration at hand and stops before the last
    step; the single-job read passes it.
    """
    for name in (_text(saved_name), _text(template_name)):
        if name:
            return name
    slug = bundled_expert_slug(job)
    if slug and bundled_name is not None:
        name = _text(bundled_name(slug))
        if name:
            return name
    agent = _frozen_agent(job)
    frozen = _text(agent.get("display_name")) if agent is not None else None
    return frozen if frozen and frozen not in base_names else None


def admission_model_notices(job: Mapping[str, Any]) -> list[dict[str, Any]]:
    """Which default models the job's creation skipped, and what it used.

    Admission freezes them with the configuration
    (``manifest_execution_snapshot.MODEL_NOTICES_KEY``). What a dispatch
    skipped later is in the job's ``context.model_notices``.
    """
    from orchestrator.services.manifest_execution_snapshot import MODEL_NOTICES_KEY

    agent = _frozen_agent(job)
    notices = agent.get(MODEL_NOTICES_KEY) if agent is not None else None
    if not isinstance(notices, list):
        return []
    return [dict(notice) for notice in notices if isinstance(notice, Mapping)]


def job_model(job: Mapping[str, Any]) -> tuple[str | None, str | None]:
    """``(model, source)``: the model a job runs on and where it came from.

    The model is the frozen configuration's ``llm.model``: admission resolves
    and freezes it, so it is known before the first dispatch and is what every
    dispatch delivers. A job from before frozen configurations has only the
    model its own override names, if any.

    The source is one of :data:`MODEL_SOURCES`, as admission recorded it
    (``manifest_execution_snapshot.job_model_source``). An inline Expert is
    the job's own definition, so a model it names was set for this job. Jobs
    admitted before the record say ``job`` when their override names the
    model and ``None`` otherwise: nothing is inferred from an Expert or a
    default as they are today.
    """
    from orchestrator.services.manifest_execution_snapshot import MODEL_SOURCE_KEY

    override = _json_mapping(job.get("config_override"))
    override_llm = _json_mapping(override.get("llm")) if override is not None else None
    override_model = _text(override_llm.get("model")) if override_llm else None

    agent = _frozen_agent(job)
    llm = _json_mapping(agent.get("llm")) if agent is not None else None
    model = _text(llm.get("model")) if llm is not None else None
    if model is None:
        return override_model, "job" if override_model else None

    source = agent.get(MODEL_SOURCE_KEY) if agent is not None else None
    if source not in MODEL_SOURCES:
        return model, "job" if override_model else None
    if source == "expert":
        context = _json_mapping(job.get("context"))
        selection = _json_mapping(context.get("expert_selection")) if context else None
        if selection is not None and selection.get("source") == "inline":
            source = "job"
    return model, source
