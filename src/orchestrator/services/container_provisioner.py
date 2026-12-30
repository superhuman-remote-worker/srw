"""Container Provisioner — Per-job workspace container lifecycle management.

Creates lightweight workspace containers as an alternative to KubeVirt VMs.
Workspace containers run on the same cluster as the orchestrator and provide:
  - SSH server (for RemoteBackend file/shell operations)
  - tmux (for persistent shell sessions)
  - code-server (for IDE access)
  - Dev tools (git, build-essential, node, python, etc.)

The agent connects to workspace containers via SSH, identical to VMs.
From the agent's perspective, there is no difference.

Selection logic:
  - kubernetes client available → container provisioning enabled
  - No kubernetes client → disabled (falls back to local backend)
"""

import asyncio
import hashlib
import inspect
import json
import logging
import math
import os
import re
from collections.abc import Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from http.client import RemoteDisconnected
from types import MappingProxyType
from typing import Any, Awaitable, Callable, Literal, Optional
from uuid import UUID, uuid4
from urllib3.exceptions import (
    ConnectTimeoutError,
    MaxRetryError,
    ProtocolError,
    ReadTimeoutError,
)
from shared.container_recovery import ContainerRecoveryCleanup
from shared.image_identity import ImageObservation
from shared.kubernetes_quantities import normalize_byte_quantity
from shared.workspace_disk import (
    WorkspaceTermination,
    WorkspaceVolumeGrowth,
    format_bytes,
    volume_from_backing,
)
from shared.workspace_recovery import WorkspaceRecoveryCode
from shared.tls_trust import TrustCaSource

from orchestrator.database.container_startup_stage import (
    JOB_STARTUP_OBSERVABLE_OWNER_STATUSES,
    BoundPodObserved,
    ReadyObservedAt,
    ScheduledAt,
    StageBudgets,
    StartupAttention,
    Unknown,
    classify_exact_pod_schedule,
    scheduled_stage_deadlines,
)
from orchestrator.database.session_creation_candidates import SessionCreationCandidate
from orchestrator.database.session_end_snapshot_hold import (
    pod_has_the_only_copy,
    session_end_snapshot_generation,
    session_end_snapshot_name,
)
from orchestrator.services.container_startup_config import (
    startup_stage_activation_enabled,
)
from orchestrator.services.session_creation_observation import (
    SessionCreationObservationBudget,
)
from orchestrator.services import (
    connector_credential_leases,
    resolve_ssh_key_path,
    workspace_metering,
)
from orchestrator.services.blocking_effect import joined_blocking_call
from orchestrator.services.container_idle_settings import (
    container_restore_start_deadline_seconds,
)
from orchestrator.services.pod_image_observations import pod_image_observations
from orchestrator.services.ssh_helpers import (
    EXTRACT_HOME_REMOTE_CMD,
    SSHPrivateKeyError,
    wait_for_agent_ssh,
    workspace_private_key_fingerprint,
)
from orchestrator.services.workspace_binding import CANVAS_WORKSPACE_GENERATION_KEY
from orchestrator.services.ide_credentials import IDE_CREDENTIAL_ENV, ide_credential
from orchestrator.services import cloud_mount_status
from orchestrator.services.cloud_mount_plan import CloudMountPlan, plan_annotation
from orchestrator.services.cloud_mount_sidecar import (
    PLAN_ANNOTATION,
    PLAN_CONTEXT_KEY,
    PLANLESS_CONTEXT_KEY,
    planless_record,
    recorded_plan_from_annotations,
)
from orchestrator.database.unsaved_workspace import (
    UnsavedWorkspaces,
    SNAPSHOT_FAILED,
    SNAPSHOT_STORE_UNAVAILABLE,
    WORKSPACE_UNREACHABLE,
)
from orchestrator.services.in_pod_mount import (
    CREDENTIAL_KEY,
    PLAN_KEY,
    SIDECAR_DELETE_GRACE_SECONDS,
    InPodPlaneSettings,
    add_cloud_mount_sidecars,
    objects_name_for,
    objects_name_from_pod,
    pod_has_cloud_mount_sidecars,
)
from orchestrator.services.workspace_lifecycle import (
    SessionWorkspaceObservationYielded,
    WorkspaceNetworkUnavailable,
    WorkspaceOwner,
    WorkspaceVolumeInUse,
    workspace_network_tier,
)
from orchestrator.services.workspace_startup_gate import (
    CONTAINER_NAME as NETWORK_GATE_CONTAINER,
    InvalidWorkspaceStartupGate,
    WorkspaceNetworkGateError,
    WorkspaceStartupGate,
    WorkspaceStartupGateUnavailable,
    canary_wait_container,
    log_network_gate_failure,
    network_gate_failure,
    network_gate_passed_at,
    startup_gate_from_env,
)
from orchestrator.services.snapshot_service import (
    CaptureReport,
    SnapshotStoreUnreachable,
    _terminal_generation_name,
    snapshot_store_unreachable,
)
from orchestrator.services.stateless_workspace_gate import thread_metadata_object
from orchestrator.services.managed_repository_process_retirement import (
    retire_managed_repository_processes,
)
from orchestrator.services.job_end_snapshot_hold import JobEndSnapshotHold
from orchestrator.services.job_final_save import (
    claim_was_never_used,
    drop_final_save,
    final_save_begins,
    final_save_from_context,
    forget_final_save,
    json_object,
    last_pod_on_claim,
    lock_job,
    prove_and_record_final_save,
    saved_archive_is_there,
    volume_delete_allowed,
    volume_waited_too_long,
)
from orchestrator.services.job_vm_final_save import store_is_configured
from orchestrator.services.pinned_saved_files import (
    FilesNotSaved,
    SavedFilesLost,
    saved_files,
)
from orchestrator.services.job_workspace_quiesce import quiesce_job_workspace
from orchestrator.services.job_workspace_restore_record import (
    VOLUME_REPLACED_MESSAGE,
    accepted_volume_loss,
    arm_git_rebuild_notice,
    claim_restored_from,
    drop_accepted_volume_loss,
    end_wait_for_last_volume,
    note_wait_for_last_volume,
)
from orchestrator.services.sandbox_workspace_settings import (
    SandboxImagePolicy,
    SandboxPodProfile,
    SandboxSettings,
    admission_refusal_reason,
    apply_memory_growth,
    classify_image_pull,
    definite_admission_refusal_status,
    image_repository,
    pod_admission_rejection,
    resolve_memory_growth,
    resolve_sandbox_settings,
    sandbox_pod_profile,
)

logger = logging.getLogger(__name__)

try:
    from kubernetes import client as k8s_client, config as k8s_config
    from kubernetes.stream import stream as k8s_stream

    K8S_AVAILABLE = True
except ImportError:
    k8s_client = None
    k8s_config = None
    k8s_stream = None
    K8S_AVAILABLE = False


def _isolated_pod_exec(*args: Any, **kwargs: Any) -> Any:
    """Run one pod exec without mutating the provisioner's shared API client.

    ``kubernetes.stream.stream`` temporarily replaces ``ApiClient.request``
    with its websocket transport.  Reusing the provisioner's client therefore
    lets concurrent ordinary Kubernetes calls observe the websocket request
    function.  A dedicated client confines that mutation to this exec call.
    """

    if k8s_client is None or k8s_stream is None:
        raise RuntimeError("Kubernetes exec transport is unavailable")
    api_client = k8s_client.ApiClient()
    try:
        api = k8s_client.CoreV1Api(api_client)
        return k8s_stream(api.connect_get_namespaced_pod_exec, *args, **kwargs)
    finally:
        api_client.close()


# Private control-plane attestation paired with the stable workspace backing
# generation. Unlike the PVC-backed generation, this value changes whenever
# Kubernetes replaces the workspace pod.
WORKSPACE_RUNTIME_INCARNATION_KEY = "_runtime_incarnation"
WORKSPACE_RUNTIME_CREATION_KEY = "_runtime_creation"
# The count of restore creations given back after the cluster refused their
# Pod, for one released Pod (written by the database's give-back).
WORKSPACE_RESTORE_REFUSALS_KEY = "restore_refusals"
# The count of restore creations given back after their new Pod did not
# become ready within the restore start deadline or stopped before it was
# ready, for one released Pod (written by the database's give-back).
WORKSPACE_RESTORE_START_TIMEOUTS_KEY = "restore_start_timeouts"
# How long a give-back of a Session's unstarted restore Pod waits for that
# Pod's retirement within one ensure pass; a retirement still waiting for the
# Pod's process zero then continues on a later pass or in the cleanup sweep.
UNSTARTED_RESTORE_RETIREMENT_TIMEOUT_SECONDS = 20
WORKSPACE_RUNTIME_CREATION_ANNOTATION = "srw.io/runtime-creation-generation"
WORKSPACE_CREATION_RESERVATION_ANNOTATION = "srw.io/workspace-creation-reservation"
WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY = "_creation_reservation_id"
WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY = "_creation_claim_token"
WORKSPACE_PROVISION_ATTEMPT_LABEL = "srw.io/workspace-provision-attempt"
WORKSPACE_PROVISION_GENERATION_LABEL = "srw.io/runtime-generation"
WORKSPACE_PROVISION_FENCE_LABEL = "srw.io/workspace-provision-fence"
PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS = int(
    os.getenv("PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS", "30")
)
PINNED_K8S_CREATE_FENCE_HORIZON_SECONDS = int(
    os.getenv("PINNED_K8S_CREATE_FENCE_HORIZON_SECONDS", "600")
)
# Bump when a change to a rendered pinned PVC/ConfigMap/Pod/Service field must
# refuse the replay of a create planned before it. Not every rendered field is
# in the contract (the start-up gate's init container resources and the
# trust-CA additions are not): a field nothing reads back needs no bump.
# The durable fingerprint makes cross-process replay fail closed unless the
# complete create contract is byte-for-byte equivalent; it is not a loose
# config checksum.
PINNED_WORKSPACE_PROVISION_RENDER_CONTRACT_VERSION = 2
if PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS < 1:
    raise RuntimeError("PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS must be positive")
if PINNED_K8S_CREATE_FENCE_HORIZON_SECONDS < (
    PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS + 60
):
    raise RuntimeError(
        "PINNED_K8S_CREATE_FENCE_HORIZON_SECONDS must exceed the bounded "
        "Kubernetes mutation timeout by at least 60 seconds"
    )
STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER = "lifecycle.srw.dev/stateless-process-zero"
_UNSPECIFIED_RESOURCE_BINDING = object()
#: Keys a Job's new Pod from a `create` drops from the record it merges into:
#: a restore marker and its time are left over from the retired runtime, and
#: an error from an earlier try.
_FRESH_JOB_WORKSPACE_LEFTOVER_KEYS = (
    "_snapshot_restore_required",
    "suspended_at",
    "error",
)
# How long the start-up probe's ClusterIP is reused before it is read again.
_STARTUP_GATE_ADDRESS_TTL_SECONDS = 300.0


class WorkspaceSSHAuthenticationError(RuntimeError):
    """A K8s-ready workspace rejected the configured SSH identity."""


class WorkspaceStillRuns(RuntimeError):
    """A workspace could not be released, and a container of its Pod still runs."""


class WorkspaceRuntimeAuthorityError(RuntimeError):
    """A deterministic Pod name no longer identifies the authorized runtime."""


class WorkspaceImagePullError(RuntimeError):
    """A custom workspace image could not be pulled within its budget."""


class InstallationImagePullError(WorkspaceImagePullError):
    """It is the installation's own workspace image: whoever needs it waits."""


class WorkspaceContainerExitedError(RuntimeError):
    """A fresh Job's workspace container exited before its Pod became Ready.

    The message names the workspace container itself, so a Job's error shows
    it as is (``MESSAGE_PREFIX``).
    """

    MESSAGE_PREFIX = "Workspace container exited with code "
    # The cluster stopped the container; the image advice would misdirect.
    INFRASTRUCTURE_REASONS = frozenset(
        {"OOMKilled", "Evicted", "ContainerStatusUnknown"}
    )

    def __init__(self, exit_code: int, reason: str | None = None) -> None:
        self.exit_code = exit_code
        self.reason = str(reason or "").strip()
        detail = f" ({self.reason})" if self.reason else ""
        advice = (
            ""
            if self.reason in self.INFRASTRUCTURE_REASONS
            else " A workspace image must keep running SRW's SSH server: build it "
            "FROM an SRW base image and don't override its ENTRYPOINT or USER."
        )
        super().__init__(
            f"{self.MESSAGE_PREFIX}{exit_code}{detail} before it became ready.{advice}"
        )


class _WorkspaceCreationAuthorityLost(WorkspaceRuntimeAuthorityError):
    """Readiness observation outlived its exact durable creation claim."""


@dataclass(frozen=True)
class _PreparedWorkspaceCreation:
    """Joined and UID-published preparation; grants no continuation authority."""

    owner: WorkspaceOwner
    _creation_reservation: Mapping[str, Any]
    strict_stateless: bool
    stateless_creation_generation: str | None
    pod_name: str
    runtime_incarnation: str
    network_tier: str
    pvc_name: str | None
    seed_cm: str | None
    pvc_reattach: bool
    seed_needs_state: bool
    mutation_authority: Callable[[], Awaitable[bool]]
    namespace: str
    pull_image: str | None


class WorkspaceRuntimeRecoveryRequired(WorkspaceRuntimeAuthorityError):
    """An explicitly observed, allowlisted runtime recovery condition."""

    def __init__(self, detail: str, *, recovery_code: WorkspaceRecoveryCode) -> None:
        self.recovery_code = WorkspaceRecoveryCode(recovery_code)
        if self.recovery_code not in {
            WorkspaceRecoveryCode.RUNTIME_NOT_READY,
            WorkspaceRecoveryCode.TRANSPORT_UNAVAILABLE,
            WorkspaceRecoveryCode.REPLACEMENT_OBSERVED,
        }:
            raise ValueError("Unsupported runtime recovery condition")
        super().__init__(detail)


def _canonical_manifest_digest(payload: dict[str, Any]) -> str:
    """Hash the complete server-resolved physical creation plan."""

    encoded = json.dumps(
        payload, sort_keys=True, separators=(",", ":"), default=str
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _add_network_gate(plan: dict[str, Any], entry: Mapping[str, Any] | None) -> None:
    """Record the start-up gate in a creation plan, so its digest covers it.

    Present only while the gate is on: every other plan's digest stays
    byte-identical, and a creation recorded without it replays without it.
    """
    if entry is not None:
        plan["runtime_policy"]["network_gate"] = dict(entry)


def _plan_network_gate(plan: Mapping[str, Any]) -> Mapping[str, Any] | None:
    """The gate a recorded plan builds its Pod with (``None``: none)."""
    policy = plan.get("runtime_policy")
    entry = policy.get("network_gate") if isinstance(policy, Mapping) else None
    return entry if isinstance(entry, Mapping) else None


@dataclass(frozen=True)
class RuntimeDeletionOutcome:
    state: Literal["current_deleted", "stale_target_settled", "refused"]
    # How the deleted runtime's workspace container ended, when the delete's
    # own read of the exact Pod found it stopped. Legibility only: settlement
    # projects it onto the job row; it grants nothing.
    termination: WorkspaceTermination | None = field(default=None, compare=False)

    @property
    def current_deleted(self) -> bool:
        return self.state == "current_deleted"

    @property
    def stale_target_settled(self) -> bool:
        return self.state == "stale_target_settled"

    def __bool__(self) -> bool:
        raise TypeError("RuntimeDeletionOutcome.state must be inspected explicitly")


_CURRENT_RUNTIME_DELETED = RuntimeDeletionOutcome("current_deleted")
_STALE_RUNTIME_SETTLED = RuntimeDeletionOutcome("stale_target_settled")
_RUNTIME_DELETION_REFUSED = RuntimeDeletionOutcome("refused")


@dataclass(frozen=True)
class SharedResourceDeletionOutcome:
    state: Literal["captured_absent", "replacement_present", "refused"]

    @property
    def captured_absent(self) -> bool:
        return self.state == "captured_absent"

    @property
    def replacement_present(self) -> bool:
        return self.state == "replacement_present"

    def __bool__(self) -> bool:
        raise TypeError(
            "SharedResourceDeletionOutcome.state must be inspected explicitly"
        )


_SHARED_RESOURCE_ABSENT = SharedResourceDeletionOutcome("captured_absent")
_SHARED_RESOURCE_REPLACED = SharedResourceDeletionOutcome("replacement_present")
_SHARED_RESOURCE_REFUSED = SharedResourceDeletionOutcome("refused")

# A terminal reclaim waits this long for the claim it has just deleted to be
# gone; the cluster's protection finalizer keeps it a moment after its delete.
# Owner decision; k3d: claim gone < 1 s after its delete.
_TERMINAL_PVC_ABSENCE_WAIT_SECONDS: float = 10.0
_TERMINAL_PVC_ABSENCE_POLL_SECONDS: float = 0.5
# The Pod that saves the volume of an ended job. It has this label, whose value
# is the job's id, and not the ``srw/job-id`` of the job's own workspace.
JOB_SAVE_POD_LABEL = "srw/save-for-job"
# It reads files and packs them; it runs nothing of the job.
_SAVE_POD_RESOURCES = {
    "cpu": "250m",
    "memory": "512Mi",
    "cpu_limit": "2",
    "memory_limit": "2Gi",
}
_SAVE_POD_GRACE_SECONDS = 10
_SAVE_POD_ABSENCE_WAIT_SECONDS: float = 60.0
_SAVE_POD_POLL_SECONDS: float = 0.5


@dataclass(frozen=True)
class WorkspaceCleanupOutcome:
    state: Literal["settled", "superseded", "retryable"]
    intent_generation: int | None = None

    @property
    def settled(self) -> bool:
        return self.state == "settled"

    @property
    def superseded(self) -> bool:
        return self.state == "superseded"

    @property
    def retryable(self) -> bool:
        return self.state == "retryable"

    def __bool__(self) -> bool:
        raise TypeError("WorkspaceCleanupOutcome.state must be inspected explicitly")


_WORKSPACE_CLEANUP_SETTLED = WorkspaceCleanupOutcome("settled")
_WORKSPACE_CLEANUP_SUPERSEDED = WorkspaceCleanupOutcome("superseded")
_WORKSPACE_CLEANUP_RETRYABLE = WorkspaceCleanupOutcome("retryable")


@dataclass(frozen=True)
class WorkspacePodObservation:
    """One read of a workspace owner's Pod by name; grants no authority.

    ``stopped``: the cluster reports the Pod as finished and none of its
    containers runs. Its emptyDir is gone then, the object may still be there.
    ``still_stopping``: it is being deleted, and nothing shows yet that all
    its containers have ended. ``node`` is where it runs, ``created_at`` when
    the cluster made it.
    """

    runtime_incarnation: str
    phase: str | None
    terminating: bool
    stopped: bool = False
    still_stopping: bool = False
    node: str | None = None
    created_at: datetime | None = None


@dataclass(frozen=True)
class WorkspaceRuntimeAttestation:
    """Exact control-plane identity for one live workspace SSH endpoint."""

    backing_id: str
    workspace_generation: str
    runtime_incarnation: str
    ssh_host_key_fingerprint: str
    host: str
    pod_ip: str
    port: int = 30022
    # VM-only identities. Kubernetes container callers leave both unset; VM
    # remote-operation leases require them in addition to the provision and
    # launcher generations so a same-endpoint replacement cannot inherit I/O.
    vm_uid: str | None = None
    launcher_pod_uid: str | None = None
    vmi_uid: str | None = None
    rootdisk_pvc_uid: str | None = None
    # What the Pod read reported about each container's image (init
    # containers included), for the run record. Not part of the identity:
    # ``pinned_k8s_job_workspace_authority_is_current`` compares two
    # attestations by equality, and an image observation must neither make
    # nor break that match.
    image_observations: tuple[ImageObservation, ...] = field(default=(), compare=False)


@dataclass(frozen=True)
class WorkspaceTeardownIdentity:
    """Immutable Kubernetes identities captured before terminal teardown.

    A deterministic resource name is not authority: Kubernetes may recreate a
    Pod, PVC, or Service with the same name after a finalizer crash.  S36 keeps
    this fixed-cardinality record in the completion effect intent and every
    destructive call later carries the corresponding UID precondition.

    ``pvc_made_by`` is no identity: the creation the volume claim says it was
    made by, for ``job_workspace_claim_is_foreign``. Neither is ``pvc_on_pod``:
    the Pod was there and mounts the claim, which was not only found by name.
    """

    pod_uid: str | None
    pvc_uid: str | None
    service_uid: str | None
    seed_configmap_uid: str | None = None
    pod_ip: str | None = None
    ssh_host_key_fingerprint: str | None = None
    ssh_port: int = 30022
    pvc_made_by: str | None = field(default=None, compare=False)
    pvc_on_pod: bool = field(default=False, compare=False)


def _canonical_runtime_uuid(value: Any, *, label: str) -> str:
    if isinstance(value, bool) or not isinstance(value, str):
        raise ValueError(f"{label} is invalid")
    try:
        parsed = UUID(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{label} is invalid") from exc
    canonical = str(parsed)
    if value != canonical:
        raise ValueError(f"{label} is invalid")
    return canonical


def _resource_field(resource: Any, *names: str) -> Any:
    """Read one Kubernetes model/dict field without MagicMock coercion."""

    for name in names:
        if isinstance(resource, dict):
            if name in resource:
                return resource[name]
        elif resource is not None and hasattr(resource, name):
            return getattr(resource, name)
    return None


def _all_pod_container_statuses_terminated(pod: Any) -> bool:
    """Prove every declared/observed Pod container has terminated.

    Kubernetes reports regular, restartable-init, and ephemeral/debug
    containers in separate status arrays. Looking only at
    ``container_statuses`` can therefore declare a Pod quiescent while an init
    sidecar or injected debug container is still running. Missing status for a
    declared container is equally ambiguous. Only a non-empty, complete set of
    exact terminated states is positive proof.
    """

    status_obj = getattr(pod, "status", None)
    spec_obj = getattr(pod, "spec", None)
    observed_any = False
    for status_field, spec_field in (
        ("container_statuses", "containers"),
        ("init_container_statuses", "init_containers"),
        ("ephemeral_container_statuses", "ephemeral_containers"),
    ):
        raw_statuses = getattr(status_obj, status_field, None)
        if raw_statuses is None:
            statuses: list[Any] = []
        elif isinstance(raw_statuses, (list, tuple)):
            statuses = list(raw_statuses)
        else:
            return False

        raw_declared = getattr(spec_obj, spec_field, None)
        if isinstance(raw_declared, (list, tuple)) and raw_declared:
            declared_names = {
                str(getattr(container, "name", "") or "") for container in raw_declared
            }
            observed_names = {
                str(getattr(container, "name", "") or "") for container in statuses
            }
            if "" in declared_names or declared_names != observed_names:
                return False

        if statuses:
            observed_any = True
        if any(
            getattr(getattr(container, "state", None), "terminated", None) is None
            for container in statuses
        ):
            return False
    return observed_any


def _deleting_pod_was_never_scheduled(pod: Any) -> bool:
    """Prove an exact deleting unscheduled Pod never gained process authority.

    A finalizer is installed before scheduling, so a Pod deleted while the
    scheduler has not assigned ``spec.nodeName`` can never acquire a kubelet
    sandbox or container process: the binding subresource refuses a Pod that
    is being deleted. Keep the exception deliberately narrow — deleting, no
    node, and any contradictory observed running state makes the result
    ambiguous — but do not require phase ``Pending``: PodGC's
    unscheduled-terminating sweep flips exactly these Pods to ``Failed``
    before its force delete, and a phase gate would then retain them forever.
    """

    metadata = getattr(pod, "metadata", None)
    spec = getattr(pod, "spec", None)
    status = getattr(pod, "status", None)
    if getattr(metadata, "deletion_timestamp", None) is None:
        return False
    if _resource_field(spec, "node_name", "nodeName") not in (None, ""):
        return False
    for status_field in (
        "container_statuses",
        "init_container_statuses",
        "ephemeral_container_statuses",
    ):
        raw_statuses = getattr(status, status_field, None)
        if raw_statuses is None:
            continue
        if not isinstance(raw_statuses, (list, tuple)):
            return False
        for container in raw_statuses:
            state = getattr(container, "state", None)
            if state is None:
                return False
            if (
                getattr(state, "running", None) is not None
                or getattr(container, "ready", None) is True
                or getattr(container, "started", None) is True
            ):
                return False
            if (
                _resource_field(container, "container_id", "containerID")
                and getattr(state, "terminated", None) is None
            ):
                return False
    return True


def _deleted_pod_stopped_before_its_containers_started(pod: Any) -> bool:
    """Prove a deleted Pod that its kubelet stopped mid-start runs nothing.

    A Pod deleted while it starts (an End seconds after the create, while a
    cloud-mount sidecar still comes up) is stopped by its kubelet with some
    containers never created: they stay ``waiting`` in the final status, so
    "every container terminated" never comes and the finalizer would hold
    the Pod forever.  What proves them done instead:

    - the Pod is being deleted and reports a terminal phase.  The kubelet
      reports one only after its pod worker stopped every container, and it
      starts none afterwards; PodGC, which marks Pods terminal without a
      kubelet (a node that is gone), records ``DisruptionTarget`` with
      reason ``DeletionByPodGC``, and such a Pod is refused here;
    - its status names every declared container, as the terminated proof
      requires;
    - an init container (SRW's cloud-mount opener and supervisor) is
      terminated or provably never created: no container ID, never running,
      terminated, started or ready, no restart and no ``lastState``;
    - a regular container (the tenant's workspace) is terminated, or never
      created *and* the Pod never initialized: the ``Initialized`` condition
      is False and an init container was never created, so the kubelet could
      not have started any regular container.  A Pod without init
      containers gets no such exception (a Pod stopped by its failed
      start-up check has its own proof, :func:`_pod_stopped_by_its_network_gate`);
    - an ephemeral (debug) container is terminated.
    """

    metadata = getattr(pod, "metadata", None)
    spec = getattr(pod, "spec", None)
    status = getattr(pod, "status", None)
    if getattr(metadata, "deletion_timestamp", None) is None:
        return False
    if getattr(status, "phase", None) not in {"Failed", "Succeeded"}:
        return False
    if _resource_field(spec, "node_name", "nodeName") in (None, ""):
        return False
    conditions = getattr(status, "conditions", None) or ()
    if not isinstance(conditions, (list, tuple)):
        return False
    initialized = None
    for condition in conditions:
        kind = getattr(condition, "type", None)
        if (
            kind == "DisruptionTarget"
            and getattr(condition, "reason", None) == "DeletionByPodGC"
        ):
            return False
        if kind == "Initialized":
            initialized = getattr(condition, "status", None)

    arrays: dict[str, list[Any]] = {}
    for status_field, spec_field in (
        ("container_statuses", "containers"),
        ("init_container_statuses", "init_containers"),
        ("ephemeral_container_statuses", "ephemeral_containers"),
    ):
        raw_statuses = getattr(status, status_field, None)
        if raw_statuses is None:
            statuses: list[Any] = []
        elif isinstance(raw_statuses, (list, tuple)):
            statuses = list(raw_statuses)
        else:
            return False
        raw_declared = getattr(spec, spec_field, None)
        declared = list(raw_declared) if isinstance(raw_declared, (list, tuple)) else []
        declared_names = {str(getattr(item, "name", "") or "") for item in declared}
        observed_names = {str(getattr(item, "name", "") or "") for item in statuses}
        if "" in declared_names or declared_names != observed_names:
            return False
        arrays[spec_field] = statuses

    def terminated(container: Any) -> bool:
        return (
            getattr(getattr(container, "state", None), "terminated", None) is not None
        )

    if not arrays["containers"]:
        return False
    if not all(terminated(item) for item in arrays["ephemeral_containers"]):
        return False
    init_never_created = False
    for item in arrays["init_containers"]:
        if terminated(item):
            continue
        if not _container_never_started(item):
            return False
        init_never_created = True
    for item in arrays["containers"]:
        if terminated(item):
            continue
        if not (
            _container_never_started(item)
            and initialized == "False"
            and init_never_created
        ):
            return False
    return True


def _network_gate_stopped_initialization(pod: Any) -> bool:
    """The Pod's first init container, the start-up check ``canary-wait``,
    stopped non-zero under ``restartPolicy: Never``, so the Pod can never
    initialize: Kubernetes treats it as failed, retries no init container
    and starts no later container. Its own verdict (exit 1, 2 or 3) or a
    kill (the Pod deleted while it checked) count alike."""

    spec = getattr(pod, "spec", None)
    if getattr(spec, "restart_policy", None) != "Never":
        return False
    declared = getattr(spec, "init_containers", None)
    if (
        not isinstance(declared, (list, tuple))
        or not declared
        or _resource_field(declared[0], "name") != NETWORK_GATE_CONTAINER
        or _resource_field(declared[0], "restart_policy", "restartPolicy") is not None
    ):
        return False
    statuses = [
        item
        for item in (
            getattr(getattr(pod, "status", None), "init_container_statuses", None) or ()
        )
        if _resource_field(item, "name") == NETWORK_GATE_CONTAINER
    ]
    if len(statuses) != 1:
        return False
    terminated = getattr(getattr(statuses[0], "state", None), "terminated", None)
    exit_code = getattr(terminated, "exit_code", None)
    return (
        terminated is not None
        and type(exit_code) is int
        and exit_code != 0
        and getattr(statuses[0], "restart_count", None) == 0
    )


def _pod_stopped_by_its_network_gate(pod: Any) -> bool:
    """Prove a Pod that failed its start-up check runs nothing, deleted or not.

    The shape measured on k3s v1.31 for a ``restartPolicy: Never`` Pod whose
    first init container exited non-zero, identical before and after its
    deletion: phase ``Failed`` with ``Initialized`` False, ``canary-wait``
    terminated, and every later init container and every regular container
    waiting (``PodInitializing``) with no container ID, never started.
    Without this a gated Pod with nothing after its check but the workspace
    would have no process-zero proof: not every container terminates, and no
    init container stays uncreated.  Native sidecar init containers (the
    cloud-mount pair, ``restartPolicy: Always``) come after the check, so the
    kubelet, which starts init containers in order and none after a failed
    one, never creates them either (the init-container and sidecar
    documentation; not part of the measurement).  PodGC's terminal marking of
    a Pod without a kubelet is refused, as in the deleted-Pod proof.
    """

    spec = getattr(pod, "spec", None)
    status = getattr(pod, "status", None)
    if (
        getattr(status, "phase", None) != "Failed"
        or _resource_field(spec, "node_name", "nodeName") in (None, "")
        or not _network_gate_stopped_initialization(pod)
    ):
        return False
    conditions = getattr(status, "conditions", None) or ()
    if not isinstance(conditions, (list, tuple)):
        return False
    initialized = None
    for condition in conditions:
        kind = getattr(condition, "type", None)
        if (
            kind == "DisruptionTarget"
            and getattr(condition, "reason", None) == "DeletionByPodGC"
        ):
            return False
        if kind == "Initialized":
            initialized = getattr(condition, "status", None)
    if initialized != "False":
        return False
    for status_field, spec_field in (
        ("container_statuses", "containers"),
        ("init_container_statuses", "init_containers"),
        ("ephemeral_container_statuses", "ephemeral_containers"),
    ):
        raw_statuses = getattr(status, status_field, None)
        if raw_statuses is None:
            statuses: list[Any] = []
        elif isinstance(raw_statuses, (list, tuple)):
            statuses = list(raw_statuses)
        else:
            return False
        raw_declared = getattr(spec, spec_field, None)
        declared = list(raw_declared) if isinstance(raw_declared, (list, tuple)) else []
        declared_names = {str(_resource_field(item, "name") or "") for item in declared}
        observed_names = {str(_resource_field(item, "name") or "") for item in statuses}
        if "" in declared_names or declared_names != observed_names:
            return False
        if spec_field == "containers" and not statuses:
            return False
        for item in statuses:
            if spec_field == "ephemeral_containers":
                if getattr(getattr(item, "state", None), "terminated", None) is None:
                    return False
            elif spec_field == "containers" or (
                _resource_field(item, "name") != NETWORK_GATE_CONTAINER
            ):
                if not _container_never_started(item):
                    return False
    return True


def _is_given_back_restore_creation(reservation: Mapping[str, Any]) -> bool:
    """A Session's restore creation cancelled as a deletion that keeps the
    storage, with the restore still required, and bound to a Pod: the shape
    only the give-back of a restore Pod that did not start writes
    (``give_back_unstarted_stateless_restore``). Its cleanup record is
    written with the Pod's location, as a record prepared directly for that
    Pod captures it."""

    return (
        reservation.get("owner_kind") == "thread"
        and reservation.get("operation_kind") == "restore"
        and reservation.get("scope") == "workspace_container"
        and reservation.get("cancel_target_disposition") == "deleted"
        and reservation.get("cancel_resource_policy") == "preserve"
        and reservation.get("cancel_snapshot_restore_required") is True
        and reservation.get("runtime_incarnation") is not None
    )


def _is_given_back_start(reservation: Mapping[str, Any]) -> bool:
    """A Session's first or later start that never got ready, cancelled as a
    deletion that keeps the storage: it missed its time or its Pod stopped, and
    another Pod takes its place. Its cleanup record needs the Pod's location as
    well: the next start finds the kept volume by it, and a Delete the end of
    this Pod. (The record of an End is there already and gets its location at
    the capture.)"""

    return (
        reservation.get("owner_kind") == "thread"
        and reservation.get("operation_kind") == "create"
        and reservation.get("scope") == "workspace_container"
        and reservation.get("cancel_target_disposition") == "deleted"
        and reservation.get("cancel_resource_policy") == "preserve"
        and reservation.get("runtime_incarnation") is not None
    )


def _pod_has_exact_process_zero(pod: Any) -> bool:
    return (
        _all_pod_container_statuses_terminated(pod)
        or _deleting_pod_was_never_scheduled(pod)
        or _deleted_pod_stopped_before_its_containers_started(pod)
        or _pod_stopped_by_its_network_gate(pod)
    )


def _iso_instant(value: Any) -> str | None:
    if isinstance(value, datetime):
        return (
            value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        ).isoformat()
    return value if isinstance(value, str) and value else None


def workspace_termination_from_pod(pod: Any) -> WorkspaceTermination | None:
    """How the ``workspace`` container of this exact Pod ended, or None.

    Pure over a Pod object. Only a terminated ``state`` counts: under
    ``restartPolicy: Never`` that is final for the container, even while the
    sidecars are still stopping. The memory limit comes from the Pod's own
    spec, so a raised limit is the one reported. The record keeps the Pod's
    deletion timestamp; the classifier never calls a container SRW stopped a
    memory kill.
    knowledge-base/knowledge/issues/workspace_out_of_memory_is_reported_as_transport_lost.md
    """
    metadata = getattr(pod, "metadata", None)
    status = getattr(pod, "status", None)
    pod_uid = getattr(metadata, "uid", None)
    if not isinstance(pod_uid, str) or not pod_uid:
        return None
    terminated = None
    for item in getattr(status, "container_statuses", None) or ():
        if getattr(item, "name", None) == "workspace":
            terminated = getattr(getattr(item, "state", None), "terminated", None)
            break
    if terminated is None:
        return None
    limit_bytes: int | None = None
    for container in getattr(getattr(pod, "spec", None), "containers", None) or ():
        if getattr(container, "name", None) != "workspace":
            continue
        limits = getattr(getattr(container, "resources", None), "limits", None)
        raw = limits.get("memory") if isinstance(limits, dict) else None
        if raw is not None:
            try:
                limit_bytes = normalize_byte_quantity(str(raw)).normalized_value
            except ValueError:
                limit_bytes = None
        break
    return WorkspaceTermination.from_dict(
        {
            "pod_uid": pod_uid,
            "container_reason": getattr(terminated, "reason", None),
            "exit_code": getattr(terminated, "exit_code", None),
            "finished_at": _iso_instant(getattr(terminated, "finished_at", None)),
            "pod_reason": getattr(status, "reason", None),
            "pod_message": getattr(status, "message", None),
            "deletion_timestamp": _iso_instant(
                getattr(metadata, "deletion_timestamp", None)
            ),
            "memory_limit_bytes": limit_bytes,
        }
    )


@dataclass(frozen=True, slots=True)
class _WorkspaceContainerExit:
    """Exact proof that a scheduled ``restartPolicy: Never`` Pod's workspace
    container ran and stopped before its first Ready.

    ``reason`` is the container's termination reason, or ``Evicted`` when the
    Pod itself reports eviction.
    """

    exit_code: int
    reason: str

    @property
    def stopped_by_cluster(self) -> bool:
        return self.reason in WorkspaceContainerExitedError.INFRASTRUCTURE_REASONS


def _workspace_container_exit_before_first_ready(
    pod: Any,
) -> _WorkspaceContainerExit | None:
    """The one exit classifier: the flag-off error and the flag-on observer.

    It requires phase Failed/Succeeded, ``restartPolicy: Never``, a node, every
    container terminated, no ``Ready=True`` condition, and exactly one
    terminated ``workspace`` container with an integer exit code,
    ``restartCount`` 0 and a container ID (the runtime really started it).
    """

    spec = getattr(pod, "spec", None)
    status = getattr(pod, "status", None)
    if (
        getattr(status, "phase", None) not in {"Failed", "Succeeded"}
        or getattr(spec, "restart_policy", None) != "Never"
        or not getattr(spec, "node_name", None)
        or not _all_pod_container_statuses_terminated(pod)
        or any(
            getattr(condition, "type", None) == "Ready"
            and getattr(condition, "status", None) == "True"
            for condition in (getattr(status, "conditions", None) or ())
        )
    ):
        return None
    workspaces = [
        item
        for item in (getattr(status, "container_statuses", None) or ())
        if getattr(item, "name", None) == "workspace"
    ]
    if len(workspaces) != 1:
        return None
    workspace = workspaces[0]
    terminated = getattr(getattr(workspace, "state", None), "terminated", None)
    exit_code = getattr(terminated, "exit_code", None)
    if (
        terminated is None
        or type(exit_code) is not int
        or getattr(workspace, "restart_count", None) != 0
        or not getattr(workspace, "container_id", None)
    ):
        return None
    reason = str(getattr(terminated, "reason", None) or "").strip()
    if getattr(status, "reason", None) == "Evicted":
        # Eviction is reported on the Pod, not on its terminated container.
        reason = "Evicted"
    return _WorkspaceContainerExit(exit_code, reason)


def _pod_is_terminal_before_first_ready(pod: Any) -> bool:
    """A scheduled Never Pod ran its workspace container and then stopped."""

    return _workspace_container_exit_before_first_ready(pod) is not None


def _pod_stopped_before_first_ready(pod: Any) -> bool:
    """A scheduled Never Pod that can never become Ready: its workspace
    container ran and stopped, or its start-up check failed first."""

    return _pod_is_terminal_before_first_ready(pod) or _pod_stopped_by_its_network_gate(
        pod
    )


def _workspace_container_exited_error(pod: Any) -> WorkspaceContainerExitedError:
    """Describe the exit that ``_pod_is_terminal_before_first_ready`` proved."""

    exited = _workspace_container_exit_before_first_ready(pod)
    if exited is None:
        raise ValueError("the workspace container exit is not proven")
    return WorkspaceContainerExitedError(exited.exit_code, exited.reason)


def _image_exit_code_before_first_ready(pod: Any) -> int | None:
    """The exit code when the image's own process stopped before Ready.

    ``None`` without exact proof, or when the cluster stopped the container
    (``WorkspaceContainerExitedError.INFRASTRUCTURE_REASONS``): that keeps the
    readiness-deadline path, whose copy names a cluster stop.
    """

    exited = _workspace_container_exit_before_first_ready(pod)
    if exited is None or exited.stopped_by_cluster:
        return None
    return exited.exit_code


def _container_never_started(container: Any) -> bool:
    state = getattr(container, "state", None)
    last_state = getattr(container, "last_state", None)
    return not (
        getattr(state, "running", None) is not None
        or getattr(state, "terminated", None) is not None
        or getattr(container, "restart_count", 0) not in (0, None)
        or any(
            getattr(last_state, field, None) is not None
            for field in ("waiting", "running", "terminated")
        )
        or getattr(container, "started", None) is True
        or getattr(container, "ready", None) is True
        # The runtime assigns an ID once it creates the container; a pull or
        # config failure never gets that far.
        or _resource_field(container, "container_id", "containerID")
    )


def _pod_never_started_a_container(pod: Any) -> bool:
    """Prove from Pod status that no container of this Pod has run a process.

    Narrower than process-zero: it is a point-in-time fact about a *Pending*
    Pod.  It only decides that a pull-failed Job creation may settle on that
    Pod, and that the Job's terminal cleanup needs no SSH attestation (there
    is no endpoint and nothing to snapshot); the finalizer protocol still
    proves every container terminated before release.  Every reported
    container (regular, init and ephemeral/debug) must never have been
    running or terminated, never restarted, carry no ``lastState`` and no
    container ID, and not report started or ready.  A Pod
    with no container status yet qualifies; any other phase, or unreadable
    status arrays, does not.  Terminated states are rejected even when they
    look synthetic (``ContainerStatusUnknown`` after deletion): terminal
    evidence belongs to the finalizer protocol, not to this shortcut.
    """

    status = getattr(pod, "status", None)
    if getattr(status, "phase", None) != "Pending":
        return False
    for status_field in (
        "container_statuses",
        "init_container_statuses",
        "ephemeral_container_statuses",
    ):
        statuses = getattr(status, status_field, None)
        if statuses is None:
            continue
        if not isinstance(statuses, (list, tuple)):
            return False
        if not all(_container_never_started(container) for container in statuses):
            return False
    return True


def _env_flag(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


def _job_save_pod_name(owner: WorkspaceOwner) -> str:
    """The Pod that saves the volume of the ended job ``owner``."""
    return f"workspace-save-{owner.id[:12]}"


def _pvc_name_for(owner: WorkspaceOwner) -> str:
    """Deterministic PVC name for an owner's workspace volume.

    The SINGLE source of truth for both the create side (``create_workspace``)
    and the reclaim side (``delete_workspace_pvc``, and through it the lifecycle
    GC). Neither side may spell the name itself: a create/delete drift is the
    worst failure mode in this file — it silently leaks volumes until the
    storage quota rejects new PVCs with a 403 and provisioning fails closed, or
    it deletes some other owner's data.

    Jobs keep the historical ``pvc-workspace-<id[:12]>``; sessions get
    ``pvc-ws-thread-<id[:12]>``, mirroring the pod-name split in
    ``WorkspaceOwner.pod_name``. Truncation matches the pod name so the two
    stay legible side by side in ``kubectl get pod,pvc``.
    """
    prefix = "pvc-workspace" if owner.kind == "job" else "pvc-ws-thread"
    return f"{prefix}-{owner.id[:12]}"


def _log_session_restore_refused_for_volume_kind(
    session_id: str, *, volumes_on: bool
) -> None:
    """Say why a Session's restore is refused: its saved workspace's kind of
    storage is not the one the creation was planned with.

    The plan takes the saved workspace's kind, so this happens only when the
    saved workspace changed while the creation was being planned.
    ``volumes_on`` is the creation plan's ``pvc.enabled``; the saved
    workspace has the other kind.
    """
    if volumes_on:
        logger.error(
            "Restore of Session %s refused before anything was created: its "
            "saved workspace has no volume, but this creation was planned "
            "with one. The saved workspace changed while the creation was "
            "being planned.",
            session_id,
        )
    else:
        logger.error(
            "Restore of Session %s refused before anything was created: its "
            "saved workspace has a volume, but this creation was planned "
            "without one. The saved workspace changed while the creation was "
            "being planned.",
            session_id,
        )


def _log_recovery_refused_for_volume_kind(
    owner: WorkspaceOwner, *, volumes_on: bool
) -> None:
    """Say why a held workspace's recovery creation is refused: its last
    Pod's kind of storage is not the one the creation was planned with.

    The plan takes the retained storage's kind, so this happens only when
    the saved workspace changed while the creation was being planned.
    ``volumes_on`` is the creation plan's ``pvc.enabled``; the last Pod had
    the other kind.
    """
    if volumes_on:
        logger.error(
            "Recovery of the workspace of %s %s refused before anything was "
            "created: its last Pod had no volume, but this creation was "
            "planned with one. The saved workspace changed while the creation "
            "was being planned.",
            owner.kind,
            owner.id,
        )
    else:
        logger.error(
            "Recovery of the workspace of %s %s refused before anything was "
            "created: its last Pod had a volume, but this creation was "
            "planned without one. The saved workspace changed while the "
            "creation was being planned.",
            owner.kind,
            owner.id,
        )


def _saved_volume_of_cleanup(intent: Any) -> bool | None:
    """Whether the Pod a cleanup let go had a volume claim, or None.

    Only a cleanup that counts answers: a settled ``preserve``, which kept
    the workspace for its next Pod. A ``terminal_reclaim`` (the workspace is
    gone, so what comes next is new), an unsettled or a superseded cleanup,
    or none at all answers None.
    """
    if (
        not isinstance(intent, Mapping)
        or intent.get("resource_policy") != "preserve"
        or intent.get("result_kind") != "settled"
        or intent.get("settled_at") is None
    ):
        return None
    return intent.get("pvc_uid") is not None


# A workspace PVC grown because its disk was full records the size it had. A
# retried completion effect recognizes its own growth by this annotation.
_PVC_GROWN_FROM_ANNOTATION = "srw.io/workspace-disk-grown-from"
_PVC_GROW_POLL_SECONDS = 2.0


class ContainerProvisioner:
    """Workspace container provisioner using Kubernetes CoreV1Api.

    Creates per-owner pods (job or session) with SSH server + code-server.
    Workspace storage is ``emptyDir`` by default (dies with the pod). When
    ``WORKSPACE_PVC_ENABLED`` is set, BOTH kinds are PVC-backed (Branch a): the
    volume is named after the owner UUID (``_pvc_name_for``), survives pod
    crashes, and reattaches by that deterministic name on recreate. PVCs are
    reclaimed when the owning work reaches a terminal state (completed/failed/
    cancelled job; a session only once its thread is genuinely done, since an
    ``ended`` thread is still resumable) and retained across idle reaps,
    suspend/restore and crash recovery.
    See knowledge-base/knowledge/features/workspace_pvc_branch_a_implementation.md.
    """

    def __init__(self):
        self._db: Optional[Any] = None
        self._snapshot_service: Optional[Any] = None
        self._core_api: Optional[Any] = None
        self._k8s_available: bool = False
        # The last logged reason a cleanup's capture was refused, per owner.
        self._refused_cleanup_captures: dict[WorkspaceOwner, str] = {}
        self._in_cluster: bool = False
        self._namespace: str = os.environ.get(
            "WORKSPACE_NAMESPACE", "superhuman-remote-worker"
        )
        self._workspace_image: str = os.environ.get(
            "WORKSPACE_IMAGE",
            "ghcr.io/superhuman-remote-worker/srw-workspace:latest",
        )
        self._ssh_secret_name: str = os.environ.get(
            "WORKSPACE_SSH_SECRET", "vm-ssh-key"
        )
        # The operator's extra CA (chart trust.*), mounted into workspace pods.
        self._trust_ca = TrustCaSource.from_env()
        self._ssh_auth_ready_timeout: float = float(
            os.environ.get("WORKSPACE_SSH_AUTH_READY_TIMEOUT_S", "30")
        )
        self._ssh_auth_connect_timeout: int = int(
            os.environ.get("WORKSPACE_SSH_AUTH_CONNECT_TIMEOUT_S", "5")
        )
        self._ssh_auth_poll_interval: float = float(
            os.environ.get("WORKSPACE_SSH_AUTH_POLL_INTERVAL_S", "2")
        )
        self._storage_class: str = os.environ.get(
            "WORKSPACE_STORAGE_CLASS", "longhorn-ephemeral"
        )
        # Branch (a): PVC-backed workspaces. Default off → emptyDir (today's
        # behavior). Covers BOTH owner kinds. Sessions were scoped out in v1 on
        # the theory that they rehydrate from Postgres — but Postgres only holds
        # the conversation, not the working tree, and a session's pod is reaped
        # when it goes idle while the thread stays resumable. On emptyDir the
        # user reopens a session whose files silently vanished. The PVC name is
        # deterministic on the owner UUID (``_pvc_name_for``), so a recreated pod
        # reattaches the same volume; GC happens when the owning work is
        # terminal. See knowledge-base/knowledge/features/workspace_pvc_branch_a_implementation.md.
        self._pvc_enabled: bool = _env_flag("WORKSPACE_PVC_ENABLED", False)
        self._pvc_size: str = os.environ.get("WORKSPACE_PVC_SIZE", "10Gi")
        # A job whose volume fills grows it once, to this size, and resumes
        # (empty or 0 turns growth off). The online resize is awaited inside
        # the completion effect, so the wait stays well under its 90 s lease.
        self._pvc_grow_size: str = os.environ.get(
            "WORKSPACE_PVC_GROW_SIZE", "20Gi"
        ).strip()
        self._pvc_grow_wait_seconds: float = float(
            os.environ.get("WORKSPACE_PVC_GROW_WAIT_SECONDS", "40")
        )
        # Single-replica node-loss fallback (Phase 3b). A REATTACH gets this
        # longer ready-wait so a transient node reboot (the replica's node coming
        # back) recovers without discarding data; past it, a still-wedged reattach
        # whose holdup is a volume-attach failure means the lone replica's node is
        # gone — discard the PVC and recover onto a fresh volume (the agent then
        # clones from Gitea + resumes the checkpoint; unpushed files are lost).
        # `_fresh_fallback_enabled` is the kill-switch (the discard is the only
        # data-destructive recovery path, so keep it disablable).
        self._reattach_ready_timeout: int = int(
            os.environ.get("WORKSPACE_REATTACH_READY_TIMEOUT", "180")
        )
        self._fresh_fallback_enabled: bool = _env_flag(
            "WORKSPACE_REATTACH_FRESH_FALLBACK", False
        )
        self._workspace_cleanup_reconciliation_enabled: bool = _env_flag(
            "WORKSPACE_CLEANUP_RECONCILIATION_ENABLED", False
        )
        # Where the clean-up's next look at the held Session Ends starts.
        self._held_session_end_page: int = 0
        # Stopped Pods that wait for an answer of the snapshot store: named once.
        self._stopped_pods_without_an_answer: set[str] = set()
        # The store did not answer in this pass of the clean-up.
        self._store_is_silent: bool = False
        # rclone-backed cloud workspaces are the default container path. They
        # need FUSE inside the workspace pod because the agent shell runs there.
        self._fuse_enabled: bool = _env_flag("WORKSPACE_FUSE_ENABLED", True)
        # In k3d/containerd and many managed clusters, /dev/fuse + SYS_ADMIN is
        # still not enough because the default runtime profile blocks FUSE
        # mounts. Keep this explicit so restricted deployments can opt out.
        self._fuse_privileged: bool = self._fuse_enabled and _env_flag(
            "WORKSPACE_FUSE_PRIVILEGED", True
        )
        # Slice A1: which images keep the privileged FUSE profile and how long a
        # custom image may take to pull. See sandbox_workspace_settings.
        self._custom_image_policy = SandboxImagePolicy.from_env()
        self._image_pull_timeout: int = self._custom_image_policy.pull_timeout_seconds
        # Connector drivers D7: the in-pod plane's settings (None unless
        # connectors.inPodPlane is on) and the application's planner of a
        # session Pod's cloud mounts (bound at connect).
        self._in_pod_plane = InPodPlaneSettings.from_env()
        self._cloud_mount_planner: (
            Callable[..., Awaitable[CloudMountPlan | None]] | None
        ) = None
        self._cloud_mount_grant_waiter: Callable[[str], Awaitable[None]] | None = None
        # Sessions whose latest planning raised, so the Pod created without a
        # plan records why (``plan_failed``) when it is published. Only the
        # detail rides on it: attach withholds the sidecars' credentials from
        # any planless Pod's workspace whatever it says.
        self._cloud_plan_failed: set[str] = set()
        # The workspace start-up gate (chart workspace.networkPolicy
        # .startupGate), None while it is off. A value that can't be read
        # keeps its reason, and every creation then fails closed rather than
        # start a Pod without the check.
        self._startup_gate: WorkspaceStartupGate | None = None
        self._startup_gate_error: str | None = None
        try:
            self._startup_gate = startup_gate_from_env()
        except InvalidWorkspaceStartupGate as exc:
            self._startup_gate_error = str(exc)
            logger.error("%s No container workspace is created until it is fixed.", exc)
        # (service name, ClusterIP, loop time it is trusted until).
        self._startup_gate_address: tuple[str, str, float] | None = None

    @property
    def is_available(self) -> bool:
        """True if container provisioning is available."""
        return self._k8s_available

    @property
    def in_cluster(self) -> bool:
        """True if connected via in-cluster config (running inside K8s)."""
        return self._in_cluster

    def _image_policy(self) -> SandboxImagePolicy:
        """The installation policy bound to this provisioner's live settings."""
        return replace(
            self._custom_image_policy,
            default_image=self._workspace_image,
            trusted_repositories=self._custom_image_policy.trusted_repositories
            | {image_repository(self._workspace_image)},
            fuse_enabled=self._fuse_enabled,
            fuse_privileged=self._fuse_privileged,
        )

    async def _sandbox_profile(
        self,
        owner: WorkspaceOwner,
        *,
        cpu: str,
        memory: str,
        cpu_limit: str,
        memory_limit: str,
        image: str | None,
    ) -> SandboxPodProfile:
        """Resolve the owner's frozen template settings into pod inputs.

        The snapshot is immutable, so every create, restore, give-up and
        stateless generation of this owner computes the same profile.
        """
        settings = SandboxSettings()
        growth: dict[str, Any] | None = None
        if self._db is not None and callable(getattr(type(self._db), "fetchrow", None)):
            settings = await resolve_sandbox_settings(self._db, owner.kind, owner.id)
            # A memory-killed Job's next Pods run with its one larger limit.
            growth = await resolve_memory_growth(self._db, owner.kind, owner.id)
        return apply_memory_growth(
            sandbox_pod_profile(
                settings,
                self._image_policy(),
                cpu=cpu,
                memory=memory,
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                image=image,
            ),
            growth,
        )

    async def _cloud_mount_plan_for(
        self, owner: WorkspaceOwner, *, wait_for_grant: bool = True
    ) -> CloudMountPlan | None:
        """A new session Pod's cloud mounts from the in-pod plane, or ``None``
        for a Pod without a plan (the plane off, a job, an opted-out session,
        or a planning error).

        A planning error fails closed for the cloud folders the sidecars
        would have mounted: the Pod records ``plan_failed``
        (:meth:`_publish_cloud_mount_plan`) and attach never delivers their
        credentials into its workspace (``agent_cloud_mounts``); the next Pod
        plans them again.

        ``wait_for_grant`` is False under the thread's advisory lock: a
        protected session's engage takes that lock, so the plan then only
        reads the grant (:meth:`await_cloud_mount_grant` waited before)."""
        if (
            owner.kind != "session"
            or self._in_pod_plane is None
            or self._cloud_mount_planner is None
        ):
            return None
        try:
            plan = await self._cloud_mount_planner(
                owner.id, wait_for_grant=wait_for_grant
            )
        except Exception:
            logger.exception(
                "Could not plan the cloud mounts of session %s; its Pod gets "
                "none of them",
                owner.id,
            )
            self._cloud_plan_failed.add(owner.id)
            return None
        self._cloud_plan_failed.discard(owner.id)
        return plan

    async def await_cloud_mount_grant(self, thread_id: str) -> None:
        """Let a protected session's in-flight reader grant land before a
        caller takes the thread's advisory lock (connector drivers D7). Never
        raises; a no-op without the plane."""
        if self._in_pod_plane is None or self._cloud_mount_grant_waiter is None:
            return
        try:
            await self._cloud_mount_grant_waiter(thread_id)
        except Exception:
            logger.warning(
                "Session %s: waiting for its protected reader grant failed",
                thread_id,
                exc_info=True,
            )

    async def _in_flight_creation_digest(
        self, owner: WorkspaceOwner, *, pinned: bool
    ) -> str | None:
        """The digest (or pinned fingerprint) an unfinished creation of this
        session was admitted with, if there is one."""
        if owner.kind != "session" or self._db is None:
            return None
        reader = getattr(
            type(self._db), "get_in_flight_workspace_creation_digest", None
        )
        if not callable(reader):
            return None
        try:
            return await reader(self._db, owner.id, pinned=pinned)
        except Exception:
            logger.warning(
                "Could not read the in-flight creation of session %s",
                owner.id,
                exc_info=True,
            )
            return None

    async def _pod_recorded_cloud_plan(self, owner: WorkspaceOwner) -> dict | None:
        """The plan the session's existing Pod recorded, if one exists."""
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception:
            return None
        return recorded_plan_from_annotations(
            getattr(getattr(pod, "metadata", None), "annotations", None)
        )

    async def _replay_cloud_plan(
        self,
        owner: WorkspaceOwner,
        plan: CloudMountPlan | None,
        base_profile: SandboxPodProfile,
        *,
        pinned: bool,
        digest_of: Callable[
            [CloudMountPlan | None, SandboxPodProfile], Awaitable[tuple[str, Any]]
        ],
    ) -> tuple[CloudMountPlan | None, SandboxPodProfile, Any]:
        """The plan, profile and digest payload a creation goes on with.

        An unfinished creation replays the plan it was admitted with: the
        admission compares the digest (a pinned intent its fingerprint), and
        a plan whose inputs moved meanwhile (a protected grant that landed,
        an admission from before the plane) would hold it forever. Today's
        plan wins unless one of :meth:`_cloud_plan_candidates` reproduces the
        in-flight digest exactly."""
        profile = self._profile_for_cloud_plan(base_profile, plan)
        digest, payload = await digest_of(plan, profile)
        in_flight = await self._in_flight_creation_digest(owner, pinned=pinned)
        if in_flight and in_flight != digest:
            for candidate in await self._cloud_plan_candidates(owner, plan):
                candidate_profile = self._profile_for_cloud_plan(
                    base_profile, candidate
                )
                candidate_digest, candidate_payload = await digest_of(
                    candidate, candidate_profile
                )
                if candidate_digest == in_flight:
                    logger.info(
                        "Session %s: an unfinished workspace creation replays the "
                        "cloud mount plan it was admitted with",
                        owner.id,
                    )
                    return candidate, candidate_profile, candidate_payload
        return plan, profile, payload

    async def _cloud_plan_candidates(
        self, owner: WorkspaceOwner, plan: CloudMountPlan | None
    ) -> list[CloudMountPlan | None]:
        """Plans an unfinished creation may have been admitted with, besides
        today's: the in-workspace path (an admission from before the plane,
        or from before a protected grant was active) and the plan its Pod
        recorded (rebuilt with today's passwords, keyed by mount id)."""
        candidates: list[CloudMountPlan | None] = []
        recorded = await self._pod_recorded_cloud_plan(owner)
        if recorded is not None and plan is not None:
            rebuilt = CloudMountPlan.from_recorded(
                recorded, plan.passwords_by_mount_id()
            )
            if rebuilt is not None and rebuilt != plan:
                candidates.append(rebuilt)
        if plan is not None:
            candidates.append(None)
        return candidates

    @staticmethod
    def _profile_for_cloud_plan(
        profile: SandboxPodProfile, plan: CloudMountPlan | None
    ) -> SandboxPodProfile:
        """A Pod whose cloud mounts all come from the sidecars needs no FUSE in
        its workspace. A protected Pod keeps it for its capture overlay, and a
        Pod that gets no sidecar mount at all (a plan of exclusions only: an
        unbuildable session folder, say) keeps today's profile, FUSE and
        seccomp included (decision 43)."""
        if plan is None or plan.protected or not plan.mounts:
            return profile
        return replace(profile, fuse_enabled=False, fuse_privileged=False)

    def _cloud_plan_digest_input(
        self, plan: CloudMountPlan | None
    ) -> dict[str, Any] | None:
        if plan is None or self._in_pod_plane is None:
            return None
        return plan.digest_input()

    async def _ensure_cloud_mount_objects(
        self,
        pod: Any,
        plan: CloudMountPlan | None,
        *,
        owner: WorkspaceOwner,
    ) -> bool:
        """Create the plan ConfigMap and the credential Secret, owned by the
        Pod from birth, so they never outlive it and need no cleanup.

        The Pod references both (not optional): the kubelet retries the
        volumes until they exist, a second or so. Only ``create`` on Secrets
        is needed; a 409 is an earlier create of the same objects. The
        credential is never logged.

        The objects follow the plan the Pod recorded. A Pod adopted from
        another plan gets its own plan's objects, rebuilt with today's
        passwords keyed by mount id; when that cannot be done (a password is
        gone) and its plan ConfigMap does not exist either, the objects were
        never made and the Pod would wait for them forever: refused.
        """
        metadata = getattr(pod, "metadata", None)
        recorded = recorded_plan_from_annotations(
            getattr(metadata, "annotations", None)
        )
        if recorded is None or not recorded.get("mounts"):
            return True
        if plan is None or recorded.get("fingerprint") != plan.recorded().get(
            "fingerprint"
        ):
            rebuilt = CloudMountPlan.from_recorded(
                recorded, plan.passwords_by_mount_id() if plan is not None else {}
            )
            if rebuilt is None:
                return await self._cloud_mount_objects_exist(pod, owner=owner)
            plan = rebuilt
        name = objects_name_from_pod(pod)
        pod_uid = str(getattr(metadata, "uid", "") or "")
        if not name or not pod_uid:
            return False
        object_metadata = {
            "name": name,
            "namespace": self._namespace,
            "labels": {
                "app": "srw-workspace",
                "srw.io/component": "cloud-mount",
                owner.label_key: owner.id,
            },
            "ownerReferences": [
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": str(getattr(metadata, "name", "") or owner.pod_name),
                    "uid": pod_uid,
                    "controller": False,
                    "blockOwnerDeletion": False,
                }
            ],
        }
        objects = (
            (
                "ConfigMap",
                self._core_api.create_namespaced_config_map,
                {
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": object_metadata,
                    "data": {
                        PLAN_KEY: json.dumps(plan.supervisor_plan(), sort_keys=True)
                    },
                },
            ),
            (
                "Secret",
                self._core_api.create_namespaced_secret,
                {
                    "apiVersion": "v1",
                    "kind": "Secret",
                    "type": "Opaque",
                    "immutable": True,
                    "metadata": object_metadata,
                    "stringData": {CREDENTIAL_KEY: plan.rclone_config()},
                },
            ),
        )
        for kind, create, body in objects:
            try:
                await self._bounded_kubernetes_mutation(
                    create, namespace=self._namespace, body=body
                )
            except Exception as exc:
                if getattr(exc, "status", None) == 409:
                    continue
                logger.error(
                    "Could not create the cloud mount %s %s for %s %s (%s %s)",
                    kind,
                    name,
                    owner.kind,
                    owner.id,
                    type(exc).__name__,
                    getattr(exc, "status", ""),
                )
                return False
        return True

    async def _cloud_mount_objects_exist(
        self, pod: Any, *, owner: WorkspaceOwner
    ) -> bool:
        """Whether an adopted sidecar Pod's objects were made: its plan
        ConfigMap is created first, in the same step as its Secret."""
        name = objects_name_from_pod(pod)
        if name:
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=name,
                    namespace=self._namespace,
                )
                return True
            except Exception:
                pass
        logger.error(
            "Session %s: adopted workspace Pod %s waits for cloud mount objects "
            "this orchestrator cannot rebuild; refusing it",
            owner.id,
            getattr(getattr(pod, "metadata", None), "name", owner.pod_name),
        )
        return False

    async def recover_cloud_mount_plan(
        self, owner: WorkspaceOwner, runtime_incarnation: str
    ) -> bool | None:
        """Record a ready Pod's plan from its annotation when the thread has
        no record of it (a crash between creating the Pod and publishing its
        plan): attach reads the record. True when one was recovered, False
        when that exact Pod records none (a Pod from before the plane, say),
        None when it could not tell."""
        if owner.kind != "session" or not self._k8s_available:
            return None
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception:
            return None
        metadata = getattr(pod, "metadata", None)
        if str(getattr(metadata, "uid", "") or "") != str(runtime_incarnation):
            return None
        if (
            recorded_plan_from_annotations(getattr(metadata, "annotations", None))
            is None
        ):
            return False
        if not await self._settle_cloud_mount_plan(owner, pod, runtime_incarnation):
            return None
        return True

    async def _settle_cloud_mount_plan(
        self, owner: WorkspaceOwner, pod: Any, runtime_incarnation: str
    ) -> bool:
        """The cloud mount objects and the thread's plan record of a Pod this
        orchestrator did not finish creating (a continuation, a recovery).
        Plans only for a Pod whose recorded plan has mounts: their passwords
        come from today's plan."""
        recorded = recorded_plan_from_annotations(
            getattr(getattr(pod, "metadata", None), "annotations", None)
        )
        plan = None
        if recorded is not None and recorded.get("mounts"):
            plan = await self._cloud_mount_plan_for(owner, wait_for_grant=False)
        if not await self._ensure_cloud_mount_objects(pod, plan, owner=owner):
            return False
        return await self._publish_cloud_mount_plan(owner, pod, runtime_incarnation)

    async def _publish_cloud_mount_plan(
        self, owner: WorkspaceOwner, pod: Any, runtime_incarnation: str
    ) -> bool:
        """Record the Pod's own plan (its annotation) on the session, tied to
        the Pod's UID, before it is published Ready; a Pod without one clears
        any earlier Pod's plan, so attach never mistakes the delivery, and
        records why it has none (``planless_record``)."""
        if owner.kind != "session":
            return True
        recorded = recorded_plan_from_annotations(
            getattr(getattr(pod, "metadata", None), "annotations", None)
        )
        plan_failed = owner.id in self._cloud_plan_failed
        self._cloud_plan_failed.discard(owner.id)
        if recorded is None and self._in_pod_plane is None:
            # The plane is off: nothing to record, nothing earlier to clear
            # (a stale plan never matches this Pod's UID anyway).
            return True
        value = (
            {**recorded, "runtime_incarnation": runtime_incarnation}
            if recorded is not None
            else None
        )
        planless = (
            planless_record(runtime_incarnation, plan_failed=plan_failed)
            if recorded is None
            else None
        )
        if not await self._set_context(
            owner, {PLAN_CONTEXT_KEY: value, PLANLESS_CONTEXT_KEY: planless}
        ):
            return False
        try:
            # Every planned mount starts pending, every row the plan left out
            # is named; an in-workspace Pod clears an earlier Pod's record.
            await cloud_mount_status.record_pod(
                self._db, owner.id, recorded, runtime_incarnation
            )
        except Exception:
            logger.warning(
                "Could not record the cloud mount state of session %s",
                owner.id,
                exc_info=True,
            )
        return True

    # =========================================================================
    # Lifecycle
    # =========================================================================

    async def _network_gate_entry(self) -> dict[str, Any] | None:
        """The start-up gate a new workspace Pod is created with, as its
        creation plan records it, or ``None`` while the gate is off.

        Raises :class:`WorkspaceStartupGateUnavailable` (a
        ``WorkspaceNetworkUnavailable``) when the gate is on but its value or
        its probe Service can't be read: nothing is created then, and the
        caller's own retry tries again.
        """
        if self._startup_gate_error is not None:
            raise WorkspaceStartupGateUnavailable(
                "The workspace start-up check is misconfigured: "
                f"{self._startup_gate_error}"
            )
        gate = self._startup_gate
        if gate is None:
            return None
        return gate.plan_entry(await self._startup_gate_cluster_ip(gate))

    async def _startup_gate_cluster_ip(self, gate: WorkspaceStartupGate) -> str:
        """The probe Service's ClusterIP, read from the API: a literal address
        keeps the cluster resolver and the workspace's search list out of
        every start. Kept for a while, since it changes only when the Service
        is replaced."""
        now = asyncio.get_running_loop().time()
        cached = self._startup_gate_address
        if cached is not None and cached[0] == gate.service and cached[2] > now:
            return cached[1]
        try:
            service = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_service,
                name=gate.service,
                namespace=self._namespace,
            )
        except Exception as exc:
            raise WorkspaceStartupGateUnavailable(
                f"The start-up probe Service {self._namespace}/{gate.service} "
                f"can't be read ({type(exc).__name__} "
                f"{getattr(exc, 'status', '') or ''})".rstrip()
            ) from exc
        address = _resource_field(
            _resource_field(service, "spec"), "cluster_ip", "clusterIP"
        )
        if not isinstance(address, str) or not address or address == "None":
            raise WorkspaceStartupGateUnavailable(
                f"The start-up probe Service {self._namespace}/{gate.service} "
                "has no ClusterIP"
            )
        self._startup_gate_address = (
            gate.service,
            address,
            now + _STARTUP_GATE_ADDRESS_TTL_SECONDS,
        )
        return address

    async def _workspace_creation_plan(
        self,
        owner: WorkspaceOwner,
        *,
        profile: SandboxPodProfile,
        stateless_creation_generation: str | None,
        cloud_plan: CloudMountPlan | None = None,
        pvc_enabled: bool | None = None,
    ) -> dict[str, Any]:
        """Resolve every physical input before reserving a generation.

        ``pvc_enabled`` is the kind of storage of a workspace that is brought
        back (:meth:`_recreated_workspace_volume`); ``None`` lets
        workspace.pvcEnabled decide, for a new workspace. A plan with a
        volume is the same under either setting, so a creation continued
        after the setting changed keeps its reservation's digest.
        """

        volume = self._pvc_enabled if pvc_enabled is None else pvc_enabled
        strict_stateless = stateless_creation_generation is not None
        seed_files = await self._resolve_ide_seed_files(owner)
        seed_exts = await self._resolve_ide_extensions(owner)
        seed_needs_state = (
            False
            if strict_stateless
            else await self._resolve_ide_needs_state(owner, seed_exts)
        )
        plan: dict[str, Any] = {
            "version": 1,
            "scope": "workspace_container",
            "owner_kind": owner.kind,
            "image": profile.image,
            "cpu": profile.cpu,
            "memory": profile.memory,
            "cpu_limit": profile.cpu_limit,
            "memory_limit": profile.memory_limit,
            "network_tier": await self._resolve_network_tier(
                owner.id, kind=owner.network_tier_kind
            ),
            "pvc": {
                "enabled": volume,
                "size": (profile.storage or self._pvc_size) if volume else None,
                "storage_class": self._storage_class if volume else None,
            },
            "seed_files": seed_files,
            "seed_extensions": seed_exts,
            "seed_needs_state": seed_needs_state,
            "stateless_generation": stateless_creation_generation,
            "runtime_policy": {
                "ssh_secret_name": self._ssh_secret_name,
                "fuse_enabled": profile.fuse_enabled,
                "fuse_privileged": profile.fuse_privileged,
            },
        }
        _add_network_gate(plan, await self._network_gate_entry())
        extension = profile.plan_extension()
        if extension is not None:
            plan["sandbox"] = extension
        # Present only for a Pod with the in-pod plane, so every other Pod's
        # digest stays byte-identical (as plan_extension does for A1).
        cloud_mounts = self._cloud_plan_digest_input(cloud_plan)
        if cloud_mounts is not None:
            plan["cloud_mounts"] = cloud_mounts
        plan["digest"] = _canonical_manifest_digest(plan)
        return plan

    async def _recreated_workspace_volume(
        self,
        owner: WorkspaceOwner,
        *,
        operation_kind: str,
        stateless_creation_generation: str | None,
        operation_id: str | None,
    ) -> bool | None:
        """Did the workspace this creation brings back have a volume claim?

        True: it had one. False: it had none (its home is in the snapshot
        store, or died with its Pod). None: there is no saved workspace whose
        storage is known, so this is a new workspace and workspace.pvcEnabled
        decides. Read only from durable records that stay the same while the
        creation is open, so a re-entry computes the same plan digest, with one
        exception: a Session's restore predecessor answers None once the
        restore's attempt is claimed, and the setting decides. Nothing may
        re-enter a Session's restore after that claim.

        A Session's restore reads its predecessor; a Session's create reads
        its binding, or without one its retained initial creation.

        A job's restore reads the settled suspension its ``operation_id``
        names. A job's create reads, for a held job (``recovery_cleanup``),
        the retained storage its Resume checked, and otherwise the cleanup
        of the Pod its record still names (an idle release, the 24-hour Pod
        release, a lifecycle give-up). Only a cleanup that counts (a settled
        ``preserve``) answers: after a ``terminal_reclaim`` the workspace is
        gone and what comes next is new. A job's record names a new Pod from
        the creation's ``created`` write on, so its own cleanup no longer
        answers there; nothing re-enters a job's create in that window (the
        dispatcher waits on ``created``; a v1 startup is continued by
        :meth:`continue_job_workspace_creation` from its receipt).

        Every other creation answers None. A read that raises is not caught:
        nothing is reserved yet.
        """
        if owner.kind == "job":
            return await self._recreated_job_workspace_volume(
                owner, operation_kind=operation_kind, operation_id=operation_id
            )
        del operation_id  # A Session's generation names what it brings back.
        if owner.kind != "session" or stateless_creation_generation is None:
            return None
        if operation_kind == "restore":
            read_predecessor = getattr(
                self._db, "get_stateless_thread_workspace_restore_predecessor", None
            )
            if not callable(read_predecessor):
                return None
            predecessor = await read_predecessor(
                owner.id, generation=stateless_creation_generation
            )
            if predecessor is None:
                return None
            return predecessor["pvc_uid"] is not None
        if operation_kind != "create":
            return None
        read_thread = getattr(self._db, "get_thread", None)
        if not callable(read_thread):
            return None
        metadata = thread_metadata_object(await read_thread(owner.id))
        binding = metadata.get("_workspace_binding")
        if binding:
            backing_id = (
                str(binding.get("backing_id") or "")
                if isinstance(binding, Mapping)
                else ""
            )
            if backing_id.startswith("k8s-pvc:"):
                return True
            if backing_id.startswith("k8s-pod:"):
                return False
            return None
        workspace = metadata.get("workspace_container")
        if (
            not isinstance(workspace, Mapping)
            or workspace.get("status") != "deleted"
            or not workspace.get("_creation_reservation_id")
        ):
            return None
        read_retained = getattr(
            self._db, "get_retained_initial_workspace_storage", None
        )
        if not callable(read_retained):
            return None
        retained = await read_retained(owner.id)
        if retained is None:
            return None
        return retained["pvc_uid"] is not None

    async def _recreated_job_workspace_volume(
        self,
        owner: WorkspaceOwner,
        *,
        operation_kind: str,
        operation_id: str | None,
    ) -> bool | None:
        """The job rules of :meth:`_recreated_workspace_volume`."""
        if operation_kind == "restore":
            if operation_id is None:
                return None
            read_intent = getattr(
                self._db, "get_managed_repository_workspace_cleanup_intent_by_id", None
            )
            if not callable(read_intent):
                return None
            return _saved_volume_of_cleanup(
                await read_intent(
                    operation_id,
                    owner_id=owner.id,
                    owner_kind="job",
                    scope="workspace_container",
                )
            )
        if operation_kind != "create":
            return None
        read_job = getattr(self._db, "get_job", None)
        if not callable(read_job):
            return None
        context = (await read_job(owner.id) or {}).get("context") or {}
        if isinstance(context, str):
            context = json.loads(context)
        workspace = (
            context.get("workspace_container") if isinstance(context, Mapping) else None
        )
        if not isinstance(workspace, Mapping):
            return None
        if "recovery_cleanup" in workspace:
            read_storage = getattr(self._db, "get_workspace_recovery_storage", None)
            if not callable(read_storage):
                return None
            storage = await read_storage(owner.id)
            if storage is None:
                return None
            return storage["pvc_uid"] is not None
        runtime = workspace.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
        if not runtime:
            return None
        read_intent = getattr(
            self._db, "get_managed_repository_workspace_cleanup_intent", None
        )
        if not callable(read_intent):
            return None
        intent = await read_intent(
            owner.id,
            owner_kind="job",
            scope="workspace_container",
            runtime_incarnation=str(runtime),
        )
        volume = _saved_volume_of_cleanup(intent)
        if (
            volume is None
            and not self._pvc_enabled
            and isinstance(intent, Mapping)
            and intent.get("result_kind") == "settled"
            and intent.get("pvc_uid") is not None
        ):
            # The job ended, and its claim was kept because its files are not
            # saved: the job goes on with them, whatever the setting says now.
            state, _ = await self.read_volume_claim(
                owner, pvc_uid=str(intent["pvc_uid"])
            )
            if state == "unknown":
                raise WorkspaceRuntimeAuthorityError(
                    "the job's kept volume claim could not be read"
                )
            return True if state == "present" else None
        return volume

    async def _ide_creation_plan(
        self,
        job_id: str,
        *,
        cpu: str,
        memory: str,
        cpu_limit: str,
        memory_limit: str,
    ) -> dict[str, Any]:
        owner = WorkspaceOwner.job(job_id)
        seed_files = await self._resolve_ide_seed_files(owner)
        seed_exts = await self._resolve_ide_extensions(owner)
        plan: dict[str, Any] = {
            "version": 1,
            "scope": "ide",
            "owner_kind": "job",
            "image": self._workspace_image,
            "cpu": cpu,
            "memory": memory,
            "cpu_limit": cpu_limit,
            "memory_limit": memory_limit,
            "network_tier": await self._resolve_network_tier(job_id, kind="job"),
            "pvc": {"enabled": False},
            "seed_files": seed_files,
            "seed_extensions": seed_exts,
            "seed_needs_state": await self._resolve_ide_needs_state(owner, seed_exts),
            "runtime_policy": {
                "ssh_secret_name": self._ssh_secret_name,
                "fuse_enabled": self._fuse_enabled,
                "fuse_privileged": self._fuse_privileged,
            },
        }
        _add_network_gate(plan, await self._network_gate_entry())
        plan["digest"] = _canonical_manifest_digest(plan)
        return plan

    def connect(
        self,
        db: Any,
        snapshot_service: Optional[Any] = None,
        cloud_mount_planner: (
            Callable[..., Awaitable[CloudMountPlan | None]] | None
        ) = None,
        cloud_mount_grant_waiter: Callable[[str], Awaitable[None]] | None = None,
        extract_snapshot: Callable[..., Awaitable[bool]] | None = None,
    ) -> None:
        """Initialize the provisioner.

        Args:
            db: PostgresDB instance for job context updates.
            snapshot_service: Optional SnapshotService for archival before deletion.
            cloud_mount_planner: Resolves a session's cloud mounts for a new
                Pod (connector drivers D7); ``None`` keeps every Pod on the
                in-workspace mount path.
            cloud_mount_grant_waiter: Awaits a protected session's in-flight
                reader grant, outside the thread's advisory lock (the engage
                that mints it takes the same lock).
            extract_snapshot: Unpacks an archive of the snapshot store into a Pod
                (``WorkspaceSuspensionService``), for a pinned Session whose files
                are only there.
        """
        self._extract_snapshot = extract_snapshot
        self._db = db
        self._snapshot_service = snapshot_service
        self._cloud_mount_planner = cloud_mount_planner
        self._cloud_mount_grant_waiter = cloud_mount_grant_waiter
        self._init_k8s()

        if self._k8s_available:
            logger.info(
                "Container provisioner ready (namespace=%s, image=%s, in_cluster=%s)",
                self._namespace,
                self._workspace_image,
                self._in_cluster,
            )
        else:
            logger.info(
                "Container provisioner: not available (kubernetes client unavailable)"
            )

    def _init_k8s(self) -> None:
        """Try to initialize the Kubernetes client.

        Important: ``load_kube_config()`` can succeed even when pointing at a
        dead cluster (stale kubeconfig).  We follow up with an actual API call
        (list namespaces) to confirm connectivity.
        """
        if not K8S_AVAILABLE:
            return

        try:
            in_cluster = False
            try:
                k8s_config.load_incluster_config()
                in_cluster = True
            except k8s_config.ConfigException:
                try:
                    k8s_config.load_kube_config()
                except k8s_config.ConfigException:
                    logger.debug(
                        "Kubernetes not available (no in-cluster or kubeconfig)"
                    )
                    return

            api = k8s_client.CoreV1Api()

            # Verify connectivity with a namespace-scoped call (works with
            # Role-based RBAC; the old list_namespace required ClusterRole)
            api.list_namespaced_pod(self._namespace, limit=1, _request_timeout=5)

            self._core_api = api
            self._k8s_available = True
            self._in_cluster = in_cluster
        except Exception as e:
            logger.debug("Container provisioning not available: %s", e)
            self._core_api = None
            self._k8s_available = False

    # =========================================================================
    # Public API
    # =========================================================================

    async def attest_workspace_runtime(
        self, owner: WorkspaceOwner
    ) -> WorkspaceRuntimeAttestation:
        """Attest the exact live backing, Pod, endpoint, and SSH host identity.

        This is deliberately a fresh control-plane read, not a projection of
        ``jobs.context``.  The immutable Pod/PVC/Service/seed ownership checks
        and the host-key exec are performed by ``_trusted_pod_ssh_identity``;
        its post-exec re-reads close deterministic-name replacement races.
        """

        if not self._k8s_available or self._core_api is None:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Kubernetes authority is unavailable"
            )

        try:
            expected_network_tier = await self._resolve_network_tier(
                owner.id, kind=owner.network_tier_kind
            )
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except WorkspaceNetworkUnavailable as exc:
            raise WorkspaceRuntimeAuthorityError(
                f"workspace network is unavailable: {exc}"
            ) from exc
        except Exception as exc:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod authority probe failed"
            ) from exc

        runtime_incarnation = self._require_workspace_pod_owner(
            pod,
            owner=owner,
            allow_owner_unlabeled=False,
            expected_network_tier=expected_network_tier,
        )
        status = getattr(pod, "status", None)
        pod_ip = str(getattr(status, "pod_ip", "") or "")
        container_statuses = getattr(status, "container_statuses", None)
        if (
            getattr(status, "phase", None) != "Running"
            or not pod_ip
            or not isinstance(container_statuses, (list, tuple))
            or not container_statuses
            or any(
                getattr(item, "ready", None) is not True for item in container_statuses
            )
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod is not exactly Kubernetes-ready"
            )

        pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
        try:
            (
                backing_id,
                fingerprint,
                confirmed_runtime,
            ) = await self._trusted_pod_ssh_identity(
                owner.pod_name,
                pvc_name=pvc_name,
                expected_owner=owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_network_tier=expected_network_tier,
            )
        except WorkspaceRuntimeAuthorityError:
            raise
        except Exception as exc:
            raise WorkspaceRuntimeAuthorityError(
                "workspace SSH identity attestation failed"
            ) from exc

        if confirmed_runtime != runtime_incarnation:
            raise WorkspaceRuntimeAuthorityError("workspace Pod UID changed")
        expected_backing_kind = "pvc" if pvc_name else "pod"
        expected_prefix = f"k8s-{expected_backing_kind}:{self._namespace}:"
        if not backing_id.startswith(expected_prefix):
            raise WorkspaceRuntimeAuthorityError(
                "workspace backing identity is malformed"
            )
        try:
            workspace_generation = _canonical_runtime_uuid(
                backing_id.removeprefix(expected_prefix),
                label="workspace backing UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc
        if re.fullmatch(r"SHA256:[A-Za-z0-9+/]{43}", fingerprint) is None:
            raise WorkspaceRuntimeAuthorityError(
                "workspace SSH host-key fingerprint is malformed"
            )

        return WorkspaceRuntimeAttestation(
            backing_id=backing_id,
            workspace_generation=workspace_generation,
            runtime_incarnation=runtime_incarnation,
            ssh_host_key_fingerprint=fingerprint,
            host=self._workspace_dns(owner) if pvc_name else pod_ip,
            pod_ip=pod_ip,
            image_observations=pod_image_observations(pod, role="workspace"),
        )

    async def _session_observation_checkpoint(
        self,
        owner: WorkspaceOwner,
        generation: str | None,
        observation_check: SessionCreationObservationBudget | None = None,
    ) -> None:
        """Scheduling only: never abandon a begun effect or change its source."""
        if observation_check is not None:
            observation_check()
        if owner.kind != "session" or generation is None:
            return
        check = getattr(
            type(self._db), "session_workspace_observation_yield_requested", None
        )
        if not callable(check):
            return
        try:
            requested = await check(self._db, owner.id, runtime_generation=generation)
        except Exception as exc:
            logger.warning(
                "Session %s gets its workspace later: SRW could not check whether it "
                "is being ended: %r",
                owner.id,
                exc,
            )
            raise SessionWorkspaceObservationYielded(
                "workspace observation scheduling unavailable"
            ) from exc
        if requested:
            raise SessionWorkspaceObservationYielded(
                "workspace observation yielded to lifecycle request"
            )

    async def create_pinned_thread_workspace(
        self,
        thread_id: str,
        *,
        cpu: str = "500m",
        memory: str = "1Gi",
        cpu_limit: str = "2000m",
        memory_limit: str = "4Gi",
        image: Optional[str] = None,
        runtime_lock_held: bool = False,
        expected_creation: SessionCreationCandidate | None = None,
        observation_check: SessionCreationObservationBudget | None = None,
    ) -> bool:
        """Create one pinned workspace under its cross-replica lifecycle lock.

        Route reads are not effect authority.  This wrapper refreshes the
        exact ``(T, G, agent, attach, workspace, binding)`` snapshot while the
        same advisory lock used by End/Resume is held, then delegates to the
        row-locked provision-intent admission in :meth:`create_workspace`.
        """

        if self._db is None:
            return False
        if not runtime_lock_held:
            lock_impl = getattr(type(self._db), "thread_advisory_lock", None)
            if not callable(lock_impl):
                return False
            # The engage minting a protected reader grant takes the same lock:
            # wait for it first, and only read it under the lock.
            await self.await_cloud_mount_grant(thread_id)
            async with lock_impl(self._db, thread_id) as lock_owner:
                if not lock_owner:
                    return False
                return await self.create_pinned_thread_workspace(
                    thread_id,
                    cpu=cpu,
                    memory=memory,
                    cpu_limit=cpu_limit,
                    memory_limit=memory_limit,
                    image=image,
                    runtime_lock_held=True,
                    expected_creation=expected_creation,
                    observation_check=observation_check,
                )

        if expected_creation is not None and (
            expected_creation.thread_id != thread_id
            or expected_creation.lane != "pinned"
            or expected_creation.namespace != self._namespace
            or not await self._db.current_session_creation_candidate_is_exact(
                expected_creation
            )
        ):
            return False
        current = await self._db.get_thread(thread_id)
        if (
            not isinstance(current, Mapping)
            or current.get("execution_lane") != "pinned"
        ):
            return False
        try:
            runtime_generation = _canonical_runtime_uuid(
                str(current.get("runtime_generation") or ""),
                label="pinned workspace runtime generation",
            )
        except ValueError:
            return False
        if current.get("runtime_retirement_token") is not None or str(
            current.get("status") or ""
        ) not in {"created", "active", "awaiting_user", "suspended"}:
            return False
        agent_id = current.get("agent_id")
        attach_token = current.get("runtime_attach_token")
        if (agent_id is None) != (attach_token is None):
            return False

        metadata = current.get("metadata")
        metadata = {} if metadata is None else metadata
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except (TypeError, ValueError):
                return False
        if not isinstance(metadata, Mapping):
            return False
        raw_workspace = metadata.get("workspace_container")
        raw_binding = metadata.get("_workspace_binding")
        if not all(
            value is None or isinstance(value, Mapping)
            for value in (raw_workspace, raw_binding)
        ):
            return False
        await self._session_observation_checkpoint(
            WorkspaceOwner.session(thread_id), runtime_generation, observation_check
        )
        return await self._create_pinned_workspace_legacy(
            WorkspaceOwner.session(thread_id),
            cpu=cpu,
            memory=memory,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
            image=image,
            pinned_runtime_generation=runtime_generation,
            pinned_agent_id=str(agent_id) if agent_id is not None else None,
            pinned_attach_token=(
                str(attach_token) if attach_token is not None else None
            ),
            expected_workspace_context=(
                dict(raw_workspace) if raw_workspace is not None else None
            ),
            expected_binding_context=(
                dict(raw_binding) if raw_binding is not None else None
            ),
            pinned_runtime_lock_held=True,
            expected_creation=expected_creation,
            observation_check=observation_check,
        )

    async def create_workspace(
        self,
        owner: WorkspaceOwner,
        cpu: str = "500m",
        memory: str = "1Gi",
        cpu_limit: str = "2000m",
        memory_limit: str = "4Gi",
        image: Optional[str] = None,
        fresh: bool = False,
        stateless_creation_generation: str | None = None,
        allow_stateless_create: bool = False,
        operation_kind: Literal["create", "restore", "reattach", "adopt"] = "create",
        operation_id: str | None = None,
        fail_on_exited_container: bool = False,
    ) -> bool:
        """Create under one durable DB reservation held across Kubernetes I/O.

        ``fail_on_exited_container`` is for a caller that fails the Job when
        this returns False (the dispatcher): a fresh Job create whose container
        exits before Ready then returns False at once and leaves its creation
        open for the Job's terminal cleanup. Every other caller keeps the
        legacy readiness timeout, which settles the creation.
        """

        if not self._k8s_available or self._db is None:
            return False
        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        # The former node-loss fallback deleted a deterministic PVC without
        # process-zero or exact-volume recovery authority.  Keep this callable
        # surface fail closed until a distinct fresh-recovery protocol exists.
        if fresh:
            return False
        await self._session_observation_checkpoint(owner, stateless_creation_generation)
        if owner.kind == "job" and operation_kind == "create":
            await self._wait_for_the_save_of(owner)
            current = await self.get_current_workspace_creation_result(
                owner, operation_kind="create"
            )
            if (
                isinstance(current, dict)
                and current.get("startup_protocol_version") == 1
                and current.get("phase") == "runtime_bound"
                and current.get("settled_at") is None
                and current.get("cancel_requested_at") is None
                and current.get("pod_uid") is not None
                and current.get("pod_uid") == current.get("runtime_incarnation")
            ):
                # A capable gate-off replica may see v1 work admitted by an
                # activated peer. Its existing exact owner/receipt projection
                # is accepted pending work, never a fresh create or failure.
                return True
        reserve = getattr(
            type(self._db),
            "reserve_managed_repository_workspace_creation",
            None,
        )
        settle = getattr(
            type(self._db),
            "settle_managed_repository_workspace_creation_reservation",
            None,
        )
        if not callable(reserve) or not callable(settle):
            return False
        # The stateless generation is already the durable, one-shot operation
        # identity.  Reuse it as the reservation claimant so a lost create
        # response can re-enter the same generation instead of waiting for a
        # random claimant's lease to expire.
        if operation_id is None and stateless_creation_generation is not None:
            operation_id = stateless_creation_generation
        if operation_id is not None:
            try:
                operation_id = _canonical_runtime_uuid(
                    operation_id, label="workspace creation operation"
                )
            except ValueError:
                return False
        claimant = (
            f"container-{operation_kind}:{operation_id}"
            if operation_id is not None
            else f"container-{operation_kind}:{uuid4()}"
        )
        try:
            profile = await self._sandbox_profile(
                owner,
                cpu=cpu,
                memory=memory,
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                image=image,
            )
        except Exception:
            logger.exception(
                "Could not read the frozen workspace settings for %s %s",
                owner.kind,
                owner.id,
            )
            return False
        # A workspace that is brought back gets the kind of storage it was
        # saved with; workspace.pvcEnabled decides only for a new one.
        recreated_volume = await self._recreated_workspace_volume(
            owner,
            operation_kind=operation_kind,
            stateless_creation_generation=stateless_creation_generation,
            operation_id=operation_id,
        )

        async def creation_digest(
            plan: CloudMountPlan | None, plan_profile: SandboxPodProfile
        ) -> tuple[str, dict[str, Any]]:
            built = await self._workspace_creation_plan(
                owner,
                profile=plan_profile,
                stateless_creation_generation=stateless_creation_generation,
                cloud_plan=plan,
                pvc_enabled=recreated_volume,
            )
            return str(built["digest"]), built

        cloud_plan, profile, creation_plan = await self._replay_cloud_plan(
            owner,
            await self._cloud_mount_plan_for(owner),
            profile,
            pinned=False,
            digest_of=creation_digest,
        )
        reservation = await reserve(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            claimant=claimant,
            lease_seconds=1800,
            operation_kind=operation_kind,
            desired_manifest_digest=str(creation_plan["digest"]),
        )
        if not isinstance(reservation, dict):
            return False
        if owner.kind == "job":
            created = await self._create_job_workspace_reserved(
                owner,
                cpu=cpu,
                memory=memory,
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                image=image,
                fresh=fresh,
                stateless_creation_generation=stateless_creation_generation,
                allow_stateless_create=allow_stateless_create,
                _creation_reservation=reservation,
                _creation_plan=creation_plan,
                _creation_profile=profile,
                _recreated_volume=recreated_volume,
                fail_on_exited_container=fail_on_exited_container,
            )
        else:
            # The reservation is durable before any Kubernetes side effect.  The
            # dedicated session-level advisory guard then stays held until every
            # accepted UID has been persisted, so cleanup/cancellation cannot
            # observe a half-published generation while a client thread is still
            # completing an ambiguous API call.
            async with self._workspace_mutation_guard(
                owner, scope="workspace_container"
            ) as mutation_owned:
                if not mutation_owned:
                    return False
                created = await self._create_workspace_reserved(
                    owner,
                    cpu=cpu,
                    memory=memory,
                    cpu_limit=cpu_limit,
                    memory_limit=memory_limit,
                    image=image,
                    fresh=fresh,
                    stateless_creation_generation=stateless_creation_generation,
                    allow_stateless_create=allow_stateless_create,
                    _creation_reservation=reservation,
                    _creation_plan=creation_plan,
                    _creation_profile=profile,
                    _creation_cloud_plan=cloud_plan,
                    _recreated_volume=recreated_volume,
                )
                if (
                    created
                    and owner.kind == "session"
                    and stateless_creation_generation is not None
                ):
                    current = await self._db.get_thread(owner.id)
                    workspace = thread_metadata_object(current).get(
                        "workspace_container"
                    )
                    if (
                        not isinstance(workspace, Mapping)
                        or str((current or {}).get("runtime_generation") or "")
                        != stateless_creation_generation
                        or workspace.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
                        != str(reservation.get("runtime_incarnation") or "")
                        or workspace.get(WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY)
                        != str(reservation["id"])
                        or workspace.get(WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY)
                        != str(reservation["claim_token"])
                    ):
                        return False
                    if (
                        workspace.get("status") not in {"ready", "restoring"}
                        or WORKSPACE_RUNTIME_CREATION_KEY in workspace
                    ):
                        # True means the Pod was accepted, even when its first
                        # waiter timed out. Keep that pending-success contract and
                        # the reservation open for the exact existing continuation.
                        return True
                    return await self._stateless_workspace_creation_is_settled(
                        owner,
                        generation=stateless_creation_generation,
                        reservation=reservation,
                    )
        if not created:
            if owner.kind == "job" and operation_kind == "create":
                current = await self.get_current_workspace_creation_result(
                    owner, operation_kind="create"
                )
                if (
                    isinstance(current, dict)
                    and str(current.get("id")) == str(reservation["id"])
                    and current.get("claim_token") == reservation["claim_token"]
                    and current.get("startup_protocol_version") == 1
                    and current.get("phase") == "runtime_bound"
                    and current.get("settled_at") is None
                    and current.get("cancel_requested_at") is None
                    and current.get("pod_uid") == current.get("runtime_incarnation")
                ):
                    return True
            if reservation.get("external_mutation_started_at") is None:
                abort = getattr(
                    type(self._db),
                    "abort_managed_repository_workspace_creation_reservation",
                    None,
                )
                if callable(abort):
                    await abort(
                        self._db,
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope="workspace_container",
                        reservation_generation=int(
                            reservation["reservation_generation"]
                        ),
                        claimant=str(reservation["claimed_by"]),
                        claim_token=int(reservation["claim_token"]),
                    )
            return False
        runtime = reservation.get("runtime_incarnation")
        if runtime is None:
            return False
        if owner.kind == "job" and operation_kind == "create":
            current = await self.get_current_workspace_creation_result(
                owner, operation_kind="create"
            )
            if (
                isinstance(current, dict)
                and str(current.get("id")) == str(reservation["id"])
                and current.get("claim_token") == reservation["claim_token"]
                and current.get("startup_protocol_version") == 1
                and current.get("cancel_requested_at") is None
                and current.get("pod_uid") == current.get("runtime_incarnation")
            ):
                if (
                    current.get("phase") == "runtime_bound"
                    and current.get("settled_at") is None
                ):
                    return True
                if (
                    current.get("phase") == "settled"
                    and current.get("settled_at") is not None
                ):
                    return True
        return bool(
            await settle(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope="workspace_container",
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
                runtime_incarnation=str(runtime),
            )
        )

    async def get_workspace_creation_result(
        self,
        owner: WorkspaceOwner,
        *,
        operation_kind: Literal["create", "restore", "reattach", "adopt"],
        operation_id: str,
    ) -> dict[str, Any] | None:
        """Read the exact durable generation used by a retrying operation."""

        if self._db is None:
            return None
        try:
            operation_id = _canonical_runtime_uuid(
                operation_id, label="workspace creation operation"
            )
        except ValueError:
            return None
        read = getattr(
            type(self._db),
            "get_managed_repository_workspace_creation_result",
            None,
        )
        if not callable(read):
            return None
        return await read(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            claimant=f"container-{operation_kind}:{operation_id}",
            operation_kind=operation_kind,
        )

    async def get_current_workspace_creation_result(
        self,
        owner: WorkspaceOwner,
        *,
        operation_kind: Literal["create", "restore", "reattach", "adopt"],
    ) -> dict[str, Any] | None:
        """Read only the creation row named by the current runtime markers."""

        if self._db is None:
            return None
        read = getattr(
            type(self._db),
            "get_current_managed_repository_workspace_creation_result",
            None,
        )
        if not callable(read):
            return None
        return await read(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            operation_kind=operation_kind,
        )

    async def claim_workspace_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        claimant: str,
        lease_seconds: int = 300,
        expected_runtime_incarnation: str | None = None,
    ) -> dict[str, Any] | None:
        """Lease exact-B workspace extraction work across replicas."""

        return await self._claim_restore_work(
            owner,
            scope="workspace_container",
            claimant=claimant,
            lease_seconds=lease_seconds,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )

    async def claim_ide_restore_work(
        self,
        job_id: str,
        *,
        claimant: str,
        lease_seconds: int = 300,
        expected_runtime_incarnation: str | None = None,
    ) -> dict[str, Any] | None:
        """Lease exact-B IDE repository/profile work across replicas."""

        return await self._claim_restore_work(
            WorkspaceOwner.job(job_id),
            scope="ide",
            claimant=claimant,
            lease_seconds=lease_seconds,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )

    async def _claim_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        scope: Literal["workspace_container", "ide"],
        claimant: str,
        lease_seconds: int,
        expected_runtime_incarnation: str | None = None,
    ) -> dict[str, Any] | None:
        if self._db is None or (owner.kind == "session" and scope == "ide"):
            return None
        claim = getattr(
            type(self._db),
            "claim_current_managed_repository_workspace_restore_work",
            None,
        )
        if not callable(claim):
            return None
        return await claim(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            claimant=claimant,
            lease_seconds=lease_seconds,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )

    async def release_workspace_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        retry_seconds: int = 30,
    ) -> bool:
        return await self._release_restore_work(
            owner,
            scope="workspace_container",
            restore_work=restore_work,
            claimant=claimant,
            retry_seconds=retry_seconds,
        )

    async def renew_workspace_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        lease_seconds: int = 300,
    ) -> dict[str, Any] | None:
        return await self._renew_restore_work(
            owner,
            scope="workspace_container",
            restore_work=restore_work,
            claimant=claimant,
            lease_seconds=lease_seconds,
        )

    async def renew_ide_restore_work(
        self,
        job_id: str,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        lease_seconds: int = 300,
    ) -> dict[str, Any] | None:
        return await self._renew_restore_work(
            WorkspaceOwner.job(job_id),
            scope="ide",
            restore_work=restore_work,
            claimant=claimant,
            lease_seconds=lease_seconds,
        )

    async def _renew_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        scope: Literal["workspace_container", "ide"],
        restore_work: dict[str, Any],
        claimant: str,
        lease_seconds: int,
    ) -> dict[str, Any] | None:
        renew = getattr(
            type(self._db),
            "renew_managed_repository_workspace_restore_work",
            None,
        )
        if not callable(renew):
            return None
        try:
            runtime = str(restore_work["runtime_incarnation"])
            reservation_id = str(restore_work["id"])
            work_claim_token = int(restore_work["restore_work_claim_token"])
        except (KeyError, TypeError, ValueError):
            return None
        return await renew(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            reservation_id=reservation_id,
            runtime_incarnation=runtime,
            claimant=claimant,
            work_claim_token=work_claim_token,
            lease_seconds=lease_seconds,
        )

    async def release_ide_restore_work(
        self,
        job_id: str,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        retry_seconds: int = 30,
    ) -> bool:
        return await self._release_restore_work(
            WorkspaceOwner.job(job_id),
            scope="ide",
            restore_work=restore_work,
            claimant=claimant,
            retry_seconds=retry_seconds,
        )

    async def _release_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        scope: Literal["workspace_container", "ide"],
        restore_work: dict[str, Any],
        claimant: str,
        retry_seconds: int,
    ) -> bool:
        release = getattr(
            type(self._db),
            "release_managed_repository_workspace_restore_work",
            None,
        )
        if not callable(release):
            return False
        try:
            runtime = str(restore_work["runtime_incarnation"])
            reservation_id = str(restore_work["id"])
            work_claim_token = int(restore_work["restore_work_claim_token"])
        except (KeyError, TypeError, ValueError):
            return False
        return bool(
            await release(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_id=reservation_id,
                runtime_incarnation=runtime,
                claimant=claimant,
                work_claim_token=work_claim_token,
                retry_seconds=retry_seconds,
            )
        )

    async def complete_workspace_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        success: bool,
        error: str | None = None,
    ) -> bool:
        return await self._complete_restore_work(
            owner,
            scope="workspace_container",
            restore_work=restore_work,
            claimant=claimant,
            result_kind="ready" if success else "failed",
            error=error,
        )

    async def complete_strict_thread_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        workspace_generation: str,
        endpoint_generation: str,
        backing_id: str,
        host_key_fingerprint: str,
        pod_ip: str,
        port: int,
        expected_workspace_status: str,
    ) -> bool:
        """Settle restore work with the complete strict thread authority tuple."""

        if owner.kind != "session":
            return False
        complete = getattr(
            type(self._db),
            "complete_stateless_thread_workspace_restore_work",
            None,
        )
        if not callable(complete):
            return False
        try:
            runtime = str(restore_work["runtime_incarnation"])
            reservation_id = str(restore_work["id"])
            work_claim_token = int(restore_work["restore_work_claim_token"])
        except (KeyError, TypeError, ValueError):
            return False
        return bool(
            await complete(
                self._db,
                owner.id,
                reservation_id=reservation_id,
                runtime_incarnation=runtime,
                claimant=claimant,
                work_claim_token=work_claim_token,
                workspace_generation=workspace_generation,
                endpoint_generation=endpoint_generation,
                backing_id=backing_id,
                host_key_fingerprint=host_key_fingerprint,
                pod_ip=pod_ip,
                port=port,
                expected_workspace_status=expected_workspace_status,
            )
        )

    async def complete_ide_restore_work(
        self,
        job_id: str,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        success: bool,
        code_server_url: str | None = None,
        last_activity: str | None = None,
        error: str | None = None,
    ) -> bool:
        return await self._complete_restore_work(
            WorkspaceOwner.job(job_id),
            scope="ide",
            restore_work=restore_work,
            claimant=claimant,
            result_kind="active" if success else "failed",
            code_server_url=code_server_url,
            last_activity=last_activity,
            error=error,
        )

    async def _complete_restore_work(
        self,
        owner: WorkspaceOwner,
        *,
        scope: Literal["workspace_container", "ide"],
        restore_work: dict[str, Any],
        claimant: str,
        result_kind: Literal["ready", "active", "failed"],
        code_server_url: str | None = None,
        last_activity: str | None = None,
        error: str | None = None,
    ) -> bool:
        complete = getattr(
            type(self._db),
            "complete_managed_repository_workspace_restore_work",
            None,
        )
        if not callable(complete):
            return False
        try:
            runtime = str(restore_work["runtime_incarnation"])
            reservation_id = str(restore_work["id"])
            work_claim_token = int(restore_work["restore_work_claim_token"])
        except (KeyError, TypeError, ValueError):
            return False
        return bool(
            await complete(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_id=reservation_id,
                runtime_incarnation=runtime,
                claimant=claimant,
                work_claim_token=work_claim_token,
                result_kind=result_kind,
                code_server_url=code_server_url,
                last_activity=last_activity,
                error=error,
            )
        )

    async def _start_workspace_creation_reservation(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
    ) -> bool:
        start = getattr(
            type(self._db),
            "mark_managed_repository_workspace_creation_started",
            None,
        )
        if not callable(start):
            return False
        started = await start(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
        )
        if not isinstance(started, dict):
            return False
        reservation.update(started)
        return True

    @asynccontextmanager
    async def _workspace_mutation_guard(
        self,
        owner: WorkspaceOwner,
        *,
        scope: Literal["workspace_container", "ide"],
        wait: bool = True,
    ):
        """Own the cross-replica physical-mutation domain for one scope."""

        lock = getattr(type(self._db), "workspace_runtime_mutation_lock", None)
        if not callable(lock):
            yield False
            return
        async with lock(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            wait=wait,
            wait_timeout_s=120.0,
        ) as acquired:
            yield bool(acquired)

    async def _begin_workspace_creation_effect(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        resource_kind: Literal["pod", "seed", "pvc", "service"],
    ) -> bool:
        begin = getattr(
            type(self._db),
            "begin_managed_repository_workspace_creation_effect",
            None,
        )
        if not callable(begin):
            return False
        row = await begin(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
            resource_kind=resource_kind,
            ambiguity_seconds=90,
        )
        if not isinstance(row, dict):
            return False
        reservation.update(row)
        return True

    async def _workspace_cleanup_automatic_admission_is_safe(
        self,
        owner: WorkspaceOwner | None = None,
        *,
        scope: Literal["workspace_container", "ide"] = "workspace_container",
    ) -> bool:
        """Require the rollout flag and exact creation authority.

        A clean server-owned inventory admits every owner. Otherwise an owner
        is admitted only when no issued creation effect is ambiguous anywhere
        and its own runtime carries a settled creation reservation. A legacy
        unannotated runtime therefore blocks automatic cleanup of itself, not of
        every annotated workspace; its explicit lifecycle owner settles it.
        Owner-less callers and a database without the per-owner query keep the
        all-or-nothing inventory.
        """

        if not self._workspace_cleanup_reconciliation_enabled or self._db is None:
            return False
        inventory = getattr(
            type(self._db),
            "managed_repository_workspace_cleanup_activation_inventory",
            None,
        )
        if not callable(inventory):
            return False
        observed = await inventory(self._db)
        if not isinstance(observed, dict):
            return False
        if observed.get("safe") is True:
            return True
        unannotated = getattr(
            type(self._db),
            "managed_repository_workspace_runtime_is_unannotated",
            None,
        )
        if (
            owner is None
            or not callable(unannotated)
            or observed.get("ambiguous_effect_count") != 0
        ):
            return False
        return (
            await unannotated(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
            )
            is False
        )

    @asynccontextmanager
    async def _workspace_creation_effect(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        resource_kind: Literal["pod", "seed", "pvc", "service"],
    ):
        # The public creation entry points hold the owner/scope guard for the
        # complete generation.  This small context records the particular
        # external edge immediately before it is crossed; reacquiring the same
        # session advisory lock on another connection here would deadlock.
        if not await self._begin_workspace_creation_effect(
            owner,
            reservation,
            scope=scope,
            resource_kind=resource_kind,
        ):
            yield False
            return
        yield True

    @staticmethod
    async def _bounded_kubernetes_call(
        call: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        """Bound and join one authority-sensitive Kubernetes client call.

        ``asyncio.to_thread`` does not stop its worker when the waiter is
        cancelled.  The shared join helper absorbs repeated cancellation until
        the worker is terminal, so an advisory owner/scope guard cannot be
        released while the external effect is still able to commit.
        """

        kwargs.setdefault("_request_timeout", (5, 30))
        return await joined_blocking_call(call, *args, **kwargs)

    @staticmethod
    async def _bounded_kubernetes_mutation(
        call: Callable[..., Any], /, *args: Any, **kwargs: Any
    ) -> Any:
        """Semantic mutation alias for the bounded, joined call runner."""

        return await ContainerProvisioner._bounded_kubernetes_call(
            call, *args, **kwargs
        )

    async def _workspace_creation_reservation_is_current(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
    ) -> bool:
        check = getattr(
            type(self._db),
            "managed_repository_workspace_creation_claim_is_current",
            None,
        )
        return bool(
            callable(check)
            and await check(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
            )
        )

    async def _authorize_workspace_creation_runtime(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        runtime_incarnation: str,
    ) -> bool:
        authorize = getattr(
            type(self._db),
            "authorize_managed_repository_workspace_creation_runtime",
            None,
        )
        authorized = bool(
            callable(authorize)
            and await authorize(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
                runtime_incarnation=runtime_incarnation,
            )
        )
        if authorized:
            reservation["runtime_incarnation"] = runtime_incarnation
            reservation["pod_uid"] = runtime_incarnation
            reservation["phase"] = "runtime_bound"
        return authorized

    async def _authorize_cancelled_creation_runtime(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        runtime_incarnation: str,
    ) -> bool:
        authorize = getattr(
            type(self._db),
            "authorize_cancelled_workspace_creation_runtime_for_reconciliation",
            None,
        )
        authorized = bool(
            callable(authorize)
            and await authorize(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
                runtime_incarnation=runtime_incarnation,
            )
        )
        if authorized:
            reservation["runtime_incarnation"] = runtime_incarnation
            reservation["pod_uid"] = runtime_incarnation
            reservation["phase"] = "runtime_bound"
        return authorized

    async def _record_workspace_creation_resources(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        runtime_incarnation: str,
        pod_name: str,
        seed_configmap: str | None,
        pvc_name: str | None,
    ) -> bool:
        if not await self._workspace_creation_reservation_is_current(
            owner, reservation, scope=scope
        ):
            return False
        try:
            seed_uid = None
            if seed_configmap is not None:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_configmap,
                    namespace=self._namespace,
                )
                seed_uid = self._require_stateless_seed_configmap_identity(
                    seed,
                    owner=owner,
                    pod_name=pod_name,
                    creation_reservation_id=str(reservation["id"]),
                )
                self._require_seed_configmap_pod_owner_reference(
                    seed,
                    pod_name=pod_name,
                    runtime_incarnation=runtime_incarnation,
                )
            pvc_uid = None
            service_uid = None
            if pvc_name is not None:
                claim = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                pvc_uid = self._require_stateless_pvc_identity(
                    claim,
                    owner=owner,
                    pvc_name=pvc_name,
                    # The exact Pod is the immutable storage-plan authority.
                    # A retry may run after the configured StorageClass
                    # changes; recording its already-bound PVC must not
                    # reinterpret that rollout drift as foreign ownership.
                    allow_any_storage_class=True,
                )
                if (
                    reservation.get("pvc_uid") is not None
                    and str(reservation["pvc_uid"]) != pvc_uid
                ):
                    return False
                service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                service_uid = self._require_stateless_service_identity(
                    service,
                    owner=owner,
                )
        except Exception:
            return False
        record = getattr(
            type(self._db),
            "record_managed_repository_workspace_creation_resources",
            None,
        )
        if not callable(record):
            return False
        recorded = await record(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
            runtime_incarnation=runtime_incarnation,
            seed_configmap_uid=seed_uid,
            pvc_uid=pvc_uid,
            service_uid=service_uid,
        )
        if recorded:
            reservation.update(
                {
                    "seed_configmap_uid": seed_uid,
                    "pvc_uid": pvc_uid,
                    "service_uid": service_uid,
                }
            )
        return bool(recorded)

    async def _record_workspace_creation_resource(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        resource_kind: Literal["pod", "seed", "pvc", "service"],
        resource_uid: str,
    ) -> bool:
        record = getattr(
            type(self._db),
            "record_managed_repository_workspace_creation_resource",
            None,
        )
        if not callable(record):
            return False
        recorded = await record(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope=scope,
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
            resource_kind=resource_kind,
            resource_uid=resource_uid,
        )
        if recorded:
            reservation[
                {
                    "pod": "pod_uid",
                    "seed": "seed_configmap_uid",
                    "pvc": "pvc_uid",
                    "service": "service_uid",
                }[resource_kind]
            ] = resource_uid
            if resource_kind == "pod":
                reservation["runtime_incarnation"] = resource_uid
        return bool(recorded)

    async def _cancelled_creation_claim_is_current(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
    ) -> bool:
        check = getattr(
            type(self._db),
            "managed_repository_workspace_creation_reconciliation_claim_is_current",
            None,
        )
        return bool(
            callable(check)
            and await check(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
            )
        )

    async def _terminal_cancelled_creation_claim_is_current(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
    ) -> bool:
        check = getattr(
            type(self._db),
            "terminal_cancelled_workspace_creation_claim_is_current",
            None,
        )
        return bool(
            callable(check)
            and await check(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope="workspace_container",
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
            )
        )

    async def _record_cancelled_creation_resource(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        scope: Literal["workspace_container", "ide"],
        resource_kind: Literal["pod", "seed", "pvc", "service"],
        resource_uid: str,
    ) -> bool:
        record = getattr(
            type(self._db),
            "record_cancelled_workspace_creation_resource_for_reconciliation",
            None,
        )
        recorded = bool(
            callable(record)
            and await record(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
                resource_kind=resource_kind,
                resource_uid=resource_uid,
            )
        )
        if recorded:
            reservation[
                {
                    "pod": "pod_uid",
                    "seed": "seed_configmap_uid",
                    "pvc": "pvc_uid",
                    "service": "service_uid",
                }[resource_kind]
            ] = resource_uid
            if resource_kind == "pod":
                reservation["runtime_incarnation"] = resource_uid
        return recorded

    async def _prepared_workspace_authority_is_current(
        self,
        prepared: _PreparedWorkspaceCreation,
        *,
        observed_pod_ip: str | None = None,
    ) -> bool:
        """Re-attest exact issued resources after reacquiring the Job guard."""
        owner = prepared.owner
        reservation = prepared._creation_reservation
        try:
            if (
                prepared.namespace != self._namespace
                or not await self._workspace_creation_reservation_is_current(
                    owner, reservation, scope="workspace_container"
                )
            ):
                return False
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=prepared.pod_name,
                namespace=prepared.namespace,
            )
            self._require_workspace_pod_connection_identity(
                pod,
                owner=owner,
                expected_runtime_incarnation=prepared.runtime_incarnation,
                expected_creation_generation=prepared.stateless_creation_generation,
                expected_network_tier=prepared.network_tier,
                expected_pvc_name=prepared.pvc_name,
                expected_seed_configmap=prepared.seed_cm,
            )
            self._require_workspace_creation_reservation_annotation(
                pod, reservation_id=str(reservation["id"])
            )
            if observed_pod_ip is not None and (
                pod.status.phase != "Running"
                or pod.status.pod_ip != observed_pod_ip
                or not pod.status.container_statuses
                or not all(status.ready for status in pod.status.container_statuses)
            ):
                return False
            if prepared.seed_cm is not None:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=prepared.seed_cm,
                    namespace=prepared.namespace,
                )
                seed_uid = self._require_stateless_seed_configmap_identity(
                    seed,
                    owner=owner,
                    pod_name=prepared.pod_name,
                    creation_reservation_id=str(reservation["id"]),
                )
                self._require_seed_configmap_pod_owner_reference(
                    seed,
                    pod_name=prepared.pod_name,
                    runtime_incarnation=prepared.runtime_incarnation,
                )
                if seed_uid != str(reservation.get("seed_configmap_uid") or ""):
                    return False
            if prepared.pvc_name is not None:
                pvc = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=prepared.pvc_name,
                    namespace=prepared.namespace,
                )
                pvc_uid = self._require_stateless_pvc_identity(
                    pvc,
                    owner=owner,
                    pvc_name=prepared.pvc_name,
                    allow_any_storage_class=True,
                )
                service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=prepared.pod_name,
                    namespace=prepared.namespace,
                )
                service_uid = self._require_stateless_service_identity(
                    service, owner=owner
                )
                if pvc_uid != str(
                    reservation.get("pvc_uid") or ""
                ) or service_uid != str(reservation.get("service_uid") or ""):
                    return False
            return await self._workspace_creation_reservation_is_current(
                owner, reservation, scope="workspace_container"
            )
        except Exception:
            return False

    async def _create_workspace_reserved(
        self, owner: WorkspaceOwner, **kwargs: Any
    ) -> bool:
        """Session caller retains its encompassing mutation guard."""
        prepared = await self._prepare_workspace_reserved(owner, **kwargs)
        if not isinstance(prepared, _PreparedWorkspaceCreation):
            return prepared
        observation_started = asyncio.get_running_loop().time()
        try:
            pod_ip = await self._observe_prepared_workspace(prepared)
        except SessionWorkspaceObservationYielded:
            raise
        except Exception as exc:
            return await self._complete_prepared_workspace(
                prepared, readiness_error=exc
            )
        return await self._complete_prepared_workspace(
            prepared,
            pod_ip=pod_ip,
            observed_for=asyncio.get_running_loop().time() - observation_started,
        )

    async def _create_job_workspace_reserved(
        self,
        owner: WorkspaceOwner,
        *,
        fail_on_exited_container: bool = False,
        **kwargs: Any,
    ) -> bool:
        """Keep real writes joined, allowing owner Cancel during observation."""
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned:
                return False
            prepared = await self._prepare_workspace_reserved(owner, **kwargs)
        if not isinstance(prepared, _PreparedWorkspaceCreation):
            return prepared
        pod_ip = None
        readiness_error = None
        observation_started = asyncio.get_running_loop().time()
        try:
            pod_ip = await self._observe_prepared_workspace(
                prepared, fail_on_exited_container=fail_on_exited_container
            )
        except _WorkspaceCreationAuthorityLost:
            return False
        except Exception as exc:
            readiness_error = exc
        observed_for = asyncio.get_running_loop().time() - observation_started
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned or not await self._prepared_workspace_authority_is_current(
                prepared, observed_pod_ip=pod_ip
            ):
                return False
            return await self._complete_prepared_workspace(
                prepared,
                pod_ip=pod_ip,
                readiness_error=readiness_error,
                observed_for=observed_for,
            )

    async def continue_job_workspace_creation(
        self,
        job_id: str,
        reservation_id: str,
        claim_token: int,
        pod_uid: str,
        observation_check: SessionCreationObservationBudget | None = None,
    ) -> bool:
        """Observe an already-bound v1 Job Pod without issuing a create effect."""

        owner = WorkspaceOwner.job(job_id)
        if not self._k8s_available or self._db is None:
            return False
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container", wait=False
        ) as owned:
            if not owned:
                return False
            receipt = await self.get_current_workspace_creation_result(
                owner, operation_kind="create"
            )
            if not isinstance(receipt, dict) or any(
                (
                    str(receipt.get("id")) != reservation_id,
                    receipt.get("claim_token") != claim_token,
                    str(receipt.get("pod_uid") or "") != pod_uid,
                    str(receipt.get("runtime_incarnation") or "") != pod_uid,
                    receipt.get("phase") != "runtime_bound",
                    receipt.get("startup_protocol_version") != 1,
                    receipt.get("settled_at") is not None,
                    receipt.get("cancel_requested_at") is not None,
                    receipt.get("startup_state") == "attention",
                )
            ):
                return False
            job = await self._db.get_job(owner.id)
            if (
                not job
                or str(job.get("status") or "")
                not in JOB_STARTUP_OBSERVABLE_OWNER_STATUSES
            ):
                return False
            now_db = await self._db.fetchval("SELECT clock_timestamp()")
            if receipt["expires_at"] <= now_db:
                rotated = await self._db.reserve_managed_repository_workspace_creation(
                    owner.id,
                    owner_kind="job",
                    scope="workspace_container",
                    claimant=f"container-continue:{uuid4()}",
                    lease_seconds=1800,
                    operation_kind="create",
                    desired_manifest_digest=receipt["desired_manifest_digest"],
                    expected_existing_reservation_id=reservation_id,
                    expected_existing_claim_token=claim_token,
                )
                if not isinstance(rotated, dict):
                    return False
                receipt = await self.get_current_workspace_creation_result(
                    owner, operation_kind="create"
                )
                if (
                    not isinstance(receipt, dict)
                    or receipt.get("claim_token") != rotated.get("claim_token")
                    or str(receipt.get("id")) != reservation_id
                    or str(receipt.get("pod_uid")) != pod_uid
                ):
                    return False
            network_tier = await self._resolve_network_tier(
                owner.id, kind=owner.network_tier_kind
            )
            pvc_name = _pvc_name_for(owner) if receipt.get("pvc_uid") else None
            seed_cm = (
                self._seed_configmap_name(owner.pod_name)
                if receipt.get("seed_configmap_uid")
                else None
            )
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
            self._require_workspace_pod_connection_identity(
                pod,
                owner=owner,
                expected_runtime_incarnation=pod_uid,
                expected_creation_generation=None,
                expected_network_tier=network_tier,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=seed_cm,
            )
            self._require_workspace_creation_reservation_annotation(
                pod, reservation_id=reservation_id
            )
            seed_needs_state = False
            if seed_cm:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_cm,
                    namespace=self._namespace,
                )
                if self._require_stateless_seed_configmap_identity(
                    seed,
                    owner=owner,
                    pod_name=owner.pod_name,
                    creation_reservation_id=reservation_id,
                ) != str(receipt["seed_configmap_uid"]):
                    return False
                self._require_seed_configmap_pod_owner_reference(
                    seed, pod_name=owner.pod_name, runtime_incarnation=pod_uid
                )
                seed_needs_state = (getattr(seed, "data", None) or {}).get(
                    "expect-state"
                ) == "1"
            if receipt.get("scheduled_at") is None:
                profile = await self._sandbox_profile(
                    owner,
                    cpu="500m",
                    memory="1Gi",
                    cpu_limit="2000m",
                    memory_limit="4Gi",
                    image=None,
                )
                # The claim is recorded before the Pod is created, so the
                # receipt says whether the plan had one, whatever
                # workspace.pvcEnabled says now.
                plan = await self._workspace_creation_plan(
                    owner,
                    profile=profile,
                    stateless_creation_generation=None,
                    pvc_enabled=receipt.get("pvc_uid") is not None,
                )
                if plan["digest"] != receipt["desired_manifest_digest"]:
                    return False
                pull_image = (
                    profile.image if profile.image != self._workspace_image else None
                )
            else:
                workspace_containers = [
                    item
                    for item in (getattr(pod.spec, "containers", None) or ())
                    if _resource_field(item, "name") == "workspace"
                ]
                if len(workspace_containers) != 1:
                    return False
                pull_image = (
                    _resource_field(workspace_containers[0], "image")
                    if receipt.get("pull_budget_seconds") is not None
                    else None
                )

            async def mutation_authority() -> bool:
                return await self._workspace_creation_reservation_is_current(
                    owner, receipt, scope="workspace_container"
                )

            prepared = _PreparedWorkspaceCreation(
                owner=owner,
                _creation_reservation=MappingProxyType(dict(receipt)),
                strict_stateless=False,
                stateless_creation_generation=None,
                pod_name=owner.pod_name,
                runtime_incarnation=pod_uid,
                network_tier=network_tier,
                pvc_name=pvc_name,
                seed_cm=seed_cm,
                pvc_reattach=False,
                seed_needs_state=seed_needs_state,
                mutation_authority=mutation_authority,
                namespace=self._namespace,
                pull_image=pull_image,
            )
        observation_started = asyncio.get_running_loop().time()
        pod_ip = await self._observe_prepared_workspace(
            prepared, observation_check=observation_check
        )
        observed_for = asyncio.get_running_loop().time() - observation_started
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container", wait=False
        ) as owned:
            if not owned or not await self._prepared_workspace_authority_is_current(
                prepared, observed_pod_ip=pod_ip
            ):
                return False
            return await self._complete_prepared_workspace(
                prepared, pod_ip=pod_ip, observed_for=observed_for
            )

    async def _prepare_workspace_reserved(
        self,
        owner: WorkspaceOwner,
        cpu: str = "500m",
        memory: str = "1Gi",
        cpu_limit: str = "2000m",
        memory_limit: str = "4Gi",
        image: Optional[str] = None,
        fresh: bool = False,
        stateless_creation_generation: str | None = None,
        allow_stateless_create: bool = False,
        _creation_reservation: dict[str, Any] | None = None,
        _creation_plan: dict[str, Any] | None = None,
        _creation_profile: SandboxPodProfile | None = None,
        _creation_cloud_plan: CloudMountPlan | None = None,
        _recreated_volume: bool | None = None,
    ) -> _PreparedWorkspaceCreation | bool:
        """Create a workspace container for a job or persistent thread.

        Args:
            owner: WorkspaceOwner identifying the job or session.
            cpu: CPU request.
            memory: Memory request.
            cpu_limit: CPU limit.
            memory_limit: Memory limit.
            image: Workspace image override (defaults to WORKSPACE_IMAGE env).
            fresh: Reserved for a future exact fresh-recovery authority.  It is
                rejected by the public entry point.
            _recreated_volume: :meth:`_recreated_workspace_volume`'s answer,
                which the plan was built with.

        Returns:
            True if pod creation succeeded, False otherwise.
        """
        if not self._k8s_available:
            return False
        if not isinstance(_creation_reservation, dict):
            return False
        if not isinstance(_creation_plan, dict) or str(
            _creation_plan.get("digest") or ""
        ) != str(_creation_reservation.get("desired_manifest_digest") or ""):
            return False

        expected_retained_pvc_uid = None
        claim_must_be_new = False
        if owner.kind == "job":
            previous = await self._db.get_job(owner.id)
            previous_context = (previous or {}).get("context") or {}
            if isinstance(previous_context, str):
                previous_context = json.loads(previous_context)
            previous_workspace = previous_context.get("workspace_container") or {}
            if final_save_from_context(
                previous_context
            ) is not None and not await self._remove_job_save_pod_guarded(owner):
                # The Pod that saves the volume is on it: a resumed job goes first.
                return False
            if previous_workspace.get("error") is not None:
                # It says why an earlier try failed, not why this one does.
                await self._set_context(owner, {}, remove_keys=("error",))
            if "recovery_cleanup" in previous_workspace:
                retained = await self._db.get_workspace_recovery_storage(owner.id)
                # A runtime with a claim gets it back exactly; one that never
                # had a claim (an emptyDir home) gets a new Pod without one,
                # whatever workspace.pvcEnabled says now.
                if retained is None or "_operator_pause_hold" in previous_context:
                    return False
                # The plan took the retained storage's kind
                # (_recreated_workspace_volume), so this comparison is a race
                # check: it fails only when the retained storage changed
                # between the plan and this guarded re-read.
                volumes_on = bool((_creation_plan.get("pvc") or {}).get("enabled"))
                if volumes_on != (retained["pvc_uid"] is not None):
                    _log_recovery_refused_for_volume_kind(owner, volumes_on=volumes_on)
                    return False
                if not await self.validate_workspace_recovery_storage(owner.id):
                    return False
                if retained["pvc_uid"] is not None:
                    expected_retained_pvc_uid = str(retained["pvc_uid"])
            if _creation_reservation.get("operation_kind") == "restore":
                # The files of a job that slept on a volume are only there: its
                # restore takes back exactly that claim, or makes no Pod. Only
                # a person's Resume accepts the loss of that claim, and then a
                # new one is made only while no other claim has the name.
                saved_claim = await claim_restored_from(
                    self._db, job_id=owner.id, creation=_creation_reservation
                )
                if saved_claim is not None:
                    if expected_retained_pvc_uid not in {None, saved_claim}:
                        return False
                    accepted = saved_claim == accepted_volume_loss(previous_context)
                    # Asked before the first write, so that a claim which is
                    # gone leaves a reservation that is given back at once.
                    claim_state, claim_there = await self.read_volume_claim(
                        owner, pvc_uid=saved_claim
                    )
                    if claim_state == "present" and (
                        accepted or claim_there == saved_claim
                    ):
                        expected_retained_pvc_uid = claim_there
                    elif accepted and claim_state == "gone":
                        claim_must_be_new = True
                    else:
                        return False
            elif accepted_volume_loss(previous_context) is not None:
                await drop_accepted_volume_loss(self._db, job_id=owner.id)
            # Re-entry after publishing B retains its captured volume authority
            # in the exact reservation, even after A's receipt moved to history.
            captured_pvc = _creation_reservation.get("pvc_uid")
            if captured_pvc is not None:
                if expected_retained_pvc_uid not in {None, str(captured_pvc)}:
                    return False
                expected_retained_pvc_uid = str(captured_pvc)
        if (
            owner.kind == "session"
            and stateless_creation_generation is not None
            and _creation_reservation.get("operation_kind") == "restore"
        ):
            predecessor = (
                await self._db.get_stateless_thread_workspace_restore_predecessor(
                    owner.id, generation=stateless_creation_generation
                )
            )
            if (
                predecessor is None
                or _creation_reservation.get("claimed_by")
                != f"container-restore:{predecessor['id']}"
                or predecessor["resource_location"].get("namespace") != self._namespace
            ):
                return False
            # The plan took its predecessor's kind of storage
            # (_recreated_workspace_volume), so this comparison is a race
            # check: it fails only when the predecessor changed between the
            # plan and this guarded re-read.
            volumes_on = bool((_creation_plan.get("pvc") or {}).get("enabled"))
            if volumes_on != (predecessor["pvc_uid"] is not None):
                _log_session_restore_refused_for_volume_kind(
                    owner.id, volumes_on=volumes_on
                )
                return False
            # A restore with a volume takes back its predecessor's exact claim:
            # the retained-PVC path performs GET-only validation before any
            # CREATE; missing/replaced storage never becomes fresh.
            expected_retained_pvc_uid = (
                str(predecessor["pvc_uid"]) if predecessor["pvc_uid"] else None
            )
        if owner.kind == "session" and stateless_creation_generation is not None:
            previous = await self._db.get_thread(owner.id)
            previous_metadata = thread_metadata_object(previous)
            previous_workspace = previous_metadata.get("workspace_container") or {}
            if (
                previous_workspace.get("status") == "deleted"
                and previous_workspace.get("_creation_reservation_id")
                and not previous_metadata.get("_workspace_binding")
            ):
                retained = await self._db.get_retained_initial_workspace_storage(
                    owner.id
                )
                if (
                    retained is None
                    or retained["pvc_uid"] is not None
                    and not (_creation_plan.get("pvc") or {}).get("enabled")
                    or not await self.validate_retained_initial_workspace_storage(
                        owner, _mutation_guard_held=True
                    )
                ):
                    return False
                expected_retained_pvc_uid = retained["pvc_uid"]

        strict_stateless = stateless_creation_generation is not None
        cpu = str(_creation_plan["cpu"])
        memory = str(_creation_plan["memory"])
        cpu_limit = str(_creation_plan["cpu_limit"])
        memory_limit = str(_creation_plan["memory_limit"])
        if not strict_stateless and owner.kind == "session":
            lane_impl = (
                getattr(
                    type(self._db),
                    "stateless_thread_workspace_creation_requires_authority",
                    None,
                )
                if self._db is not None
                else None
            )
            try:
                requires_authority = (
                    await lane_impl(self._db, owner.id) if callable(lane_impl) else None
                )
            except Exception:
                requires_authority = None
            if requires_authority is not False:
                logger.error(
                    "Direct workspace create refused without stateless nonce "
                    "authority for thread %s",
                    owner.id,
                )
                return False
        if strict_stateless:
            if owner.kind != "session" or self._db is None:
                return False
            if fresh:
                return False
            try:
                stateless_creation_generation = _canonical_runtime_uuid(
                    stateless_creation_generation,
                    label="stateless workspace creation generation",
                )
            except ValueError:
                return False
            if type(allow_stateless_create) is not bool:
                return False
            if not allow_stateless_create:
                if not await self._start_workspace_creation_reservation(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                ):
                    return False
                return await self.continue_stateless_workspace_creation(
                    owner,
                    generation=stateless_creation_generation,
                    expected_runtime_incarnation=None,
                    cpu=cpu,
                    memory=memory,
                    cpu_limit=cpu_limit,
                    memory_limit=memory_limit,
                    image=image,
                    _creation_reservation=_creation_reservation,
                )
            validate_impl = getattr(
                type(self._db),
                "validate_stateless_thread_workspace_creation_attempt",
                None,
            )
            if not callable(validate_impl) or not await validate_impl(
                self._db,
                owner.id,
                generation=stateless_creation_generation,
                attempted=False,
            ):
                return False

        if not await self._start_workspace_creation_reservation(
            owner,
            _creation_reservation,
            scope="workspace_container",
        ):
            return False

        async def mutation_authority() -> bool:
            return await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="workspace_container",
            )

        pod_name = owner.pod_name
        workspace_image = str(_creation_plan["image"])
        network_tier = str(_creation_plan["network_tier"])

        # Workspace storage (Branch a): PVC-backed for BOTH owner kinds when
        # the plan says so (WORKSPACE_PVC_ENABLED for a new workspace; a
        # Session or job brought back keeps the kind it was saved with) — the volume
        # is named by the owner UUID, survives pod crashes, and reattaches by
        # that deterministic name on recreate
        # (drift recovery, suspend/restore, give_up all funnel back through
        # create_workspace, so 409-reuse here IS the resume path). Sessions need
        # this at least as much as jobs: their pod is reaped on idle while the
        # thread stays resumable, so emptyDir destroys the working tree of state
        # a user can still reopen. Otherwise emptyDir — storage dies with the
        # pod; isolation is the pod boundary. Created BEFORE the seed ConfigMap
        # so a PVC failure leaves nothing to clean up — it is the provisioning
        # prerequisite (and it fails closed: never silently downgrade to
        # emptyDir, that would trade a visible failure for silent data loss).
        pvc_name: Optional[str] = None
        pvc_reattach = False
        pvc_plan = _creation_plan.get("pvc") or {}
        if pvc_plan.get("enabled") is True:
            pvc_name = _pvc_name_for(owner)
            async with self._workspace_creation_effect(
                owner,
                _creation_reservation,
                scope="workspace_container",
                resource_kind="pvc",
            ) as effect_owned:
                if not effect_owned:
                    return False
                pvc_status = await self._create_pvc(
                    pvc_name,
                    size=str(pvc_plan["size"]),
                    storage_class=str(pvc_plan["storage_class"]),
                    labels={owner.label_key: owner.id},
                    expected_owner=owner,
                    creation_reservation_id=str(_creation_reservation["id"]),
                    mutation_authority=mutation_authority,
                    expected_retained_pvc_uid=expected_retained_pvc_uid,
                )
                if not pvc_status:
                    return False
                if pvc_status == "reused" and claim_must_be_new:
                    # The new claim of a job that goes on without its own was
                    # to be made; another one got the name first.
                    logger.warning(
                        "The restore of job %s does not take volume claim %s: "
                        "it did not make it",
                        owner.id,
                        pvc_name,
                    )
                    return False
                if pvc_status == "created" and _recreated_volume is True:
                    logger.warning(
                        "The volume claim %s of %s %s was gone when its "
                        "workspace was brought back; a new, empty claim was "
                        "made. Files that were only on the old claim are not "
                        "in the workspace.",
                        pvc_name,
                        owner.kind,
                        owner.id,
                    )
                    # A job's first creation on the new, empty claim: its
                    # agent clones the repository again, and is told so
                    # once. A restore arms its own notice; a Session has
                    # none.
                    if (
                        owner.kind == "job"
                        and _creation_reservation.get("operation_kind") == "create"
                    ):
                        await arm_git_rebuild_notice(
                            self._db,
                            job={**(previous or {}), "id": owner.id},
                            path="ContainerProvisioner._prepare_workspace_reserved",
                            volume_lost=True,
                        )
                try:
                    reservation_claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    reservation_pvc_uid = self._require_stateless_pvc_identity(
                        reservation_claim,
                        owner=owner,
                        pvc_name=pvc_name,
                        allow_any_storage_class=True,
                    )
                except Exception:
                    return False
                if (
                    expected_retained_pvc_uid is not None
                    and reservation_pvc_uid != expected_retained_pvc_uid
                ):
                    return False
                if (
                    owner.kind == "job"
                    and pvc_status == "reused"
                    and expected_retained_pvc_uid is None
                    and await self._claim_is_foreign(owner, reservation_claim)
                ):
                    # Taken by its name only. Recorded, it would count as the
                    # job's own, and go with the job's next end.
                    logger.warning(
                        "The workspace of job %s is not made on volume claim "
                        "%s: it is not the one this job used. After a restore "
                        "from a backup the job's files may be in it.",
                        owner.id,
                        pvc_name,
                    )
                    if _creation_reservation.get("operation_kind") == "create":
                        await self._set_context(
                            owner, {"error": VOLUME_REPLACED_MESSAGE}
                        )
                    return False
                if not await self._record_workspace_creation_resource(
                    owner=owner,
                    reservation=_creation_reservation,
                    scope="workspace_container",
                    resource_kind="pvc",
                    resource_uid=reservation_pvc_uid,
                ):
                    return False
            # "reused" (409) = an EXISTING volume reattached — the only case where
            # the single-replica node-loss wedge can occur. `fresh` recreates a NEW
            # volume, so it is never itself a reattach (prevents the fallback below
            # from re-firing → no recursion).
            pvc_reattach = pvc_status == "reused" and not fresh

        # Seed the user's saved code-server config (theme/keybindings/snippets)
        # into the pod before it starts. Best-effort — never blocks provisioning.
        seed_files = _creation_plan.get("seed_files") or {}
        seed_exts = _creation_plan.get("seed_extensions") or {}
        seed_needs_state = bool(_creation_plan.get("seed_needs_state"))
        if not await self._workspace_creation_reservation_is_current(
            owner,
            _creation_reservation,
            scope="workspace_container",
        ):
            return False
        if seed_files or seed_exts:
            if not await self._begin_workspace_creation_effect(
                owner,
                _creation_reservation,
                scope="workspace_container",
                resource_kind="seed",
            ):
                return False
        try:
            seed_cm = await self._create_seed_configmap(
                pod_name,
                seed_files,
                seed_exts,
                needs_state=seed_needs_state,
                expected_owner=owner,
                expected_creation_generation=(
                    stateless_creation_generation if strict_stateless else None
                ),
                creation_reservation_id=str(_creation_reservation["id"]),
                mutation_authority=mutation_authority,
            )
        except WorkspaceRuntimeAuthorityError as error:
            logger.error(
                "Stateless seed ConfigMap preparation failed for %s: %s",
                owner.id,
                error,
            )
            return False
        if seed_cm is not None:
            try:
                reservation_seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_cm,
                    namespace=self._namespace,
                )
                reservation_seed_uid = self._require_stateless_seed_configmap_identity(
                    reservation_seed,
                    owner=owner,
                    pod_name=pod_name,
                    creation_reservation_id=str(_creation_reservation["id"]),
                )
            except Exception:
                return False
            if not await self._record_workspace_creation_resource(
                owner,
                _creation_reservation,
                scope="workspace_container",
                resource_kind="seed",
                resource_uid=reservation_seed_uid,
            ):
                return False

        pod_manifest = self._build_pod_manifest(
            pod_name=pod_name,
            owner=owner,
            image=workspace_image,
            cpu=cpu,
            memory=memory,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
            network_tier=network_tier,
            pvc_name=pvc_name,
            seed_configmap=seed_cm,
            stateless_creation_generation=stateless_creation_generation,
            creation_reservation_id=str(_creation_reservation["id"]),
            profile=_creation_profile,
            cloud_plan=_creation_cloud_plan,
            network_gate=_plan_network_gate(_creation_plan),
        )

        # Once the durable false->true attempt CAS is submitted, its outcome is
        # the authority boundary for the one permitted Kubernetes create. A
        # timeout/cancellation/non-409 error can occur after the apiserver has
        # accepted an exact Pod that already references this ConfigMap. Never
        # delete the seed on that ambiguous side of the edge: all retries are
        # read/adopt-only and cannot recreate it. Exact terminal workspace
        # cleanup owns the deterministic ConfigMap thereafter.
        reused_existing_pod = False
        metered_cpu, metered_memory = cpu, memory
        try:
            if not await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="workspace_container",
            ):
                return False
            if not await self._begin_workspace_creation_effect(
                owner,
                _creation_reservation,
                scope="workspace_container",
                resource_kind="pod",
            ):
                return False
            if strict_stateless:
                claim_impl = getattr(
                    type(self._db),
                    "claim_stateless_thread_workspace_creation_attempt",
                    None,
                )
                if not callable(claim_impl):
                    return False
                if not await claim_impl(
                    self._db,
                    owner.id,
                    generation=stateless_creation_generation,
                ):
                    return False
                created_pod = await self._create_stateless_pod_once(
                    owner,
                    pod_manifest,
                    generation=stateless_creation_generation,
                    expected_network_tier=network_tier,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=seed_cm,
                    mutation_authority=mutation_authority,
                )
                if created_pod is None:
                    return False
                runtime_incarnation = self._require_stateless_pod_identity(
                    created_pod,
                    owner=owner,
                    generation=stateless_creation_generation,
                    expected_network_tier=network_tier,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=seed_cm,
                )
                self._require_workspace_creation_reservation_annotation(
                    created_pod,
                    reservation_id=str(_creation_reservation["id"]),
                )
                metered_cpu, metered_memory = (
                    self._workspace_resource_requests_from_pod(created_pod)
                )
                if not await self._authorize_workspace_creation_runtime(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                    runtime_incarnation=runtime_incarnation,
                ):
                    return False
                publish_impl = getattr(
                    type(self._db),
                    "publish_stateless_thread_workspace_runtime",
                    None,
                )
                if not callable(publish_impl) or not await publish_impl(
                    self._db,
                    owner.id,
                    generation=stateless_creation_generation,
                    runtime_incarnation=runtime_incarnation,
                    pod_name=pod_name,
                    namespace=self._namespace,
                    creation_reservation_id=str(_creation_reservation["id"]),
                    creation_claim_token=int(_creation_reservation["claim_token"]),
                ):
                    logger.error(
                        "Lost stateless runtime publication authority for thread %s",
                        owner.id,
                    )
                    return False
            else:
                try:
                    (
                        created_pod,
                        reused_existing_pod,
                    ) = await self._create_pod_resolving_teardown(
                        pod_manifest,
                        pod_name,
                        owner=owner,
                        mutation_authority=mutation_authority,
                    )
                except (
                    TimeoutError,
                    ConnectionError,
                    RemoteDisconnected,
                    ConnectTimeoutError,
                    ReadTimeoutError,
                    MaxRetryError,
                    ProtocolError,
                ):
                    if (
                        owner.kind != "job"
                        or stateless_creation_generation is not None
                        or _creation_reservation.get("operation_kind") != "create"
                    ):
                        raise
                    # An ordinary Job's accepted CREATE can lose only its
                    # response.  This is a read of that exact issued effect,
                    # not a second create or a deterministic-name adoption.
                    created_pod = await self._read_ambiguous_job_create_pod(
                        owner,
                        _creation_reservation,
                        _creation_plan,
                        pod_name=pod_name,
                        network_tier=network_tier,
                        workspace_image=workspace_image,
                        pvc_name=pvc_name,
                        seed_cm=seed_cm,
                    )
                    if created_pod is None:
                        return False
                    reused_existing_pod = False
                if created_pod is None:
                    return False
                runtime_incarnation = self._require_workspace_pod_owner(
                    created_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    expected_network_tier=network_tier,
                )
                self._require_workspace_creation_reservation_annotation(
                    created_pod,
                    reservation_id=str(_creation_reservation["id"]),
                )
                if not await self._authorize_workspace_creation_runtime(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                    runtime_incarnation=runtime_incarnation,
                ):
                    return False
                observed_seed = self._require_stateless_pod_storage_binding(
                    created_pod,
                    owner=owner,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=(
                        _UNSPECIFIED_RESOURCE_BINDING
                        if reused_existing_pod
                        else seed_cm
                    ),
                )
                if reused_existing_pod:
                    if observed_seed is not None:
                        seed_configmap = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_config_map,
                            name=observed_seed,
                            namespace=self._namespace,
                        )
                        self._require_stateless_seed_configmap_identity(
                            seed_configmap,
                            owner=owner,
                            pod_name=pod_name,
                            creation_reservation_id=str(_creation_reservation["id"]),
                        )
                        seed_cm = observed_seed
                    elif seed_cm is not None:
                        return False
            # Make the pod own the seed ConfigMap so K8s GCs it on teardown.
            # created_pod is None only for the idempotent live-pod case, where
            # the existing pod already owns its (same-named) ConfigMap.
            if created_pod is not None:
                if not await self._workspace_creation_reservation_is_current(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                ):
                    return False
                adopted_seed = await self._adopt_configmap(
                    seed_cm,
                    created_pod,
                    expected_owner=owner,
                    expected_creation_generation=(
                        stateless_creation_generation if strict_stateless else None
                    ),
                    creation_reservation_id=str(_creation_reservation["id"]),
                    mutation_authority=mutation_authority,
                )
                if (
                    adopted_seed is True
                    and owner.kind == "session"
                    and (
                        not await self._ensure_cloud_mount_objects(
                            created_pod, _creation_cloud_plan, owner=owner
                        )
                        or not await self._publish_cloud_mount_plan(
                            owner, created_pod, runtime_incarnation
                        )
                    )
                ):
                    return False
                if adopted_seed is not True:
                    return False
            # PVC-backed workspaces (jobs AND sessions) get a stable headless
            # Service so the agent dials a constant DNS name that survives pod
            # recreates (reattach/recovery) instead of an ephemeral pod IP. Same
            # gate as the PVC; kept across idle reaps, dropped on release.
            if pvc_name:
                if not await self._workspace_creation_reservation_is_current(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                ):
                    return False
                if not await self._begin_workspace_creation_effect(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                    resource_kind="service",
                ):
                    return False
                service_created = await self._create_service(
                    owner,
                    require_exact_owner=True,
                    creation_reservation_id=str(_creation_reservation["id"]),
                    mutation_authority=mutation_authority,
                )
                if not service_created:
                    # Ready publishes this stable DNS name. Preserve the exact
                    # UID+attempt marker until the idempotent Service exists;
                    # continuation retries it without another Pod create.
                    return False
                reservation_service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                reservation_service_uid = self._require_stateless_service_identity(
                    reservation_service, owner=owner
                )
                if not await self._record_workspace_creation_resource(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                    resource_kind="service",
                    resource_uid=reservation_service_uid,
                ):
                    return False
            if not await self._record_workspace_creation_resources(
                owner,
                _creation_reservation,
                scope="workspace_container",
                runtime_incarnation=runtime_incarnation,
                pod_name=pod_name,
                seed_configmap=seed_cm,
                pvc_name=pvc_name,
            ):
                return False
            logger.info(
                "Workspace container created: %s (%s %s)",
                pod_name,
                owner.kind,
                owner.id,
            )
            if not strict_stateless:
                # The first write of the new runtime's record: from here on it
                # carries no restore marker left by the retired runtime.
                if not await self._workspace_creation_reservation_is_current(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                ) or not await self._set_context(
                    owner,
                    {
                        "status": "created",
                        "provisioner": "k8s",
                        "pod_name": pod_name,
                        "namespace": self._namespace,
                        WORKSPACE_RUNTIME_INCARNATION_KEY: runtime_incarnation,
                        WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY: str(
                            _creation_reservation["id"]
                        ),
                        WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY: str(
                            _creation_reservation["claim_token"]
                        ),
                        **(
                            {
                                CANVAS_WORKSPACE_GENERATION_KEY: None,
                            }
                            if owner.kind == "session"
                            else {}
                        ),
                    },
                    **self._fresh_job_pod_leftovers(owner, _creation_reservation),
                ):
                    return False

            # Open a compute-metering interval (Slice 4b) — best-effort, billed on
            # the accepted Pod's immutable requests for strict stateless
            # runtimes. Admission may mutate those values, and a later retry
            # must not bill using caller/config drift. Pinned/job behavior keeps
            # its legacy requested-value semantics.
            await workspace_metering.open_interval(
                self._db,
                owner,
                tier="sandbox",
                cpu=metered_cpu,
                memory=metered_memory,
            )

            return _PreparedWorkspaceCreation(
                owner=owner,
                _creation_reservation=MappingProxyType(dict(_creation_reservation)),
                strict_stateless=strict_stateless,
                stateless_creation_generation=stateless_creation_generation,
                pod_name=pod_name,
                runtime_incarnation=runtime_incarnation,
                network_tier=network_tier,
                pvc_name=pvc_name,
                seed_cm=seed_cm,
                pvc_reattach=pvc_reattach,
                seed_needs_state=seed_needs_state,
                mutation_authority=mutation_authority,
                namespace=self._namespace,
                pull_image=(
                    _creation_profile.image
                    if _creation_profile is not None
                    and _creation_profile.image != self._workspace_image
                    else None
                ),
            )
        except Exception as e:
            await self._record_creation_diagnostic(
                owner,
                _creation_reservation,
                e,
                strict_stateless=strict_stateless,
            )
            refusal_recorded = await self._record_refused_pod_create(
                owner, _creation_reservation, e
            )
            # A Session's restore Pod whose refusal was recorded is asked for
            # again after a pause, and that give-back logs it.
            refused_restore = (
                owner.kind == "session"
                and _creation_reservation.get("operation_kind") == "restore"
                and refusal_recorded is True
            )
            logger.log(
                logging.INFO if refused_restore else logging.ERROR,
                "Failed to create workspace container for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            # Once the durable reservation crosses its external-effect edge,
            # every response is potentially ambiguous.  Do not perform
            # name-based rollback or publish a failure projection here; the
            # reservation reconciler owns the exact observed resources. The
            # one exception is a Job's classified pull failure on a Pod that
            # never ran: that outcome is exact, so the generation settles on it
            # before the Job's terminal transition can wedge the reservation.
            await self._settle_failed_job_creation(
                owner,
                _creation_reservation,
                e,
                strict_stateless=strict_stateless,
                fresh_storage=not pvc_reattach,
            )
            return False

    def _prepared_ready_timeout(self, prepared: _PreparedWorkspaceCreation) -> int:
        """How long a prepared creation's readiness wait may take."""
        return self._reattach_ready_timeout if prepared.pvc_reattach else 120

    async def _observe_prepared_workspace(
        self,
        prepared: _PreparedWorkspaceCreation,
        observation_check: SessionCreationObservationBudget | None = None,
        *,
        fail_on_exited_container: bool = False,
    ) -> str | None:
        owner = prepared.owner
        _creation_reservation = prepared._creation_reservation
        strict_stateless = prepared.strict_stateless
        stateless_creation_generation = prepared.stateless_creation_generation
        pod_name = prepared.pod_name
        runtime_incarnation = prepared.runtime_incarnation
        network_tier = prepared.network_tier
        pvc_name = prepared.pvc_name
        seed_cm = prepared.seed_cm
        pvc_reattach = prepared.pvc_reattach

        async def check_authority() -> None:
            if owner.kind == "session":
                await self._session_observation_checkpoint(
                    owner, stateless_creation_generation
                )
                return
            try:
                current = await self._workspace_creation_reservation_is_current(
                    owner, _creation_reservation, scope="workspace_container"
                )
            except Exception as exc:
                raise _WorkspaceCreationAuthorityLost(
                    "workspace creation authority unavailable"
                ) from exc
            if not current:
                raise _WorkspaceCreationAuthorityLost(
                    "workspace creation authority revoked"
                )

        # Wait for pod IP. A reattach gets the longer window so a transient
        # node reboot recovers without discarding data; a fresh create keeps
        # the standard 120s.
        ready_timeout = self._prepared_ready_timeout(prepared)
        return await self._wait_for_ready(
            pod_name,
            timeout=ready_timeout,
            expected_owner=owner,
            expected_runtime_incarnation=runtime_incarnation,
            expected_creation_generation=(
                stateless_creation_generation if strict_stateless else None
            ),
            expected_network_tier=network_tier,
            expected_pvc_name=pvc_name,
            expected_seed_configmap=seed_cm,
            pull_image=prepared.pull_image,
            observation_check=observation_check,
            authority_check=check_authority,
            startup_reservation=(
                _creation_reservation
                if _creation_reservation.get("operation_kind") == "create"
                and (strict_stateless or owner.kind == "job")
                else None
            ),
            # Only a fresh Job create whose caller fails the Job on False (the
            # dispatcher) fails on an exited container. Sessions, restores,
            # reattaches over a kept volume, and creators that leave the Job
            # running (tier upgrade, a scholar's parent) keep today's wait.
            fail_on_exited_container=(
                fail_on_exited_container
                and owner.kind == "job"
                and _creation_reservation.get("operation_kind") == "create"
                and not pvc_reattach
            ),
        )

    async def _complete_prepared_workspace(
        self,
        prepared: _PreparedWorkspaceCreation,
        *,
        pod_ip: str | None = None,
        readiness_error: Exception | None = None,
        observed_for: float | None = None,
    ) -> bool:
        """Publish what the readiness observation found.

        ``observed_for`` is how long that observation took, in seconds. With
        startup tracking it is one look at the Pod right after its create, so
        "not Ready" there is the normal answer and the start is followed in
        the background; only a wait that used its whole budget is late.
        """
        owner = prepared.owner
        _creation_reservation = prepared._creation_reservation
        strict_stateless = prepared.strict_stateless
        stateless_creation_generation = prepared.stateless_creation_generation
        pod_name = prepared.pod_name
        runtime_incarnation = prepared.runtime_incarnation
        network_tier = prepared.network_tier
        pvc_name = prepared.pvc_name
        seed_cm = prepared.seed_cm
        pvc_reattach = prepared.pvc_reattach
        seed_needs_state = prepared.seed_needs_state
        mutation_authority = prepared.mutation_authority
        try:
            if readiness_error is not None:
                raise readiness_error
            if pod_ip:
                if seed_cm is not None:
                    ready_seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=seed_cm,
                        namespace=self._namespace,
                    )
                    self._require_stateless_seed_configmap_identity(
                        ready_seed,
                        owner=owner,
                        generation=(
                            stateless_creation_generation if strict_stateless else None
                        ),
                        pod_name=pod_name,
                    )
                    self._require_seed_configmap_pod_owner_reference(
                        ready_seed,
                        pod_name=pod_name,
                        runtime_incarnation=runtime_incarnation,
                    )
                if pvc_name is not None:
                    ready_claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    ready_claim_uid = self._require_stateless_pvc_identity(
                        ready_claim,
                        owner=owner,
                        pvc_name=pvc_name,
                        # Recovery may retain a PVC from an older storage
                        # class. The immutable captured UID is the authority.
                        allow_any_storage_class=True,
                    )
                    if ready_claim_uid != str(
                        _creation_reservation.get("pvc_uid") or ""
                    ):
                        raise WorkspaceRuntimeAuthorityError(
                            "workspace PVC UID changed"
                        )
                    ready_service = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_service,
                        name=owner.pod_name,
                        namespace=self._namespace,
                    )
                    self._require_stateless_service_identity(
                        ready_service,
                        owner=owner,
                    )
                canvas_generation = None
                if owner.kind == "session" and self._db:
                    try:
                        # Now that sessions can be PVC-backed, this resolves the
                        # trusted identity to the VOLUME (`k8s-pvc:…`) rather
                        # than the pod — which is the point: the backing_id (and
                        # so the Canvas workspace_generation) stops churning on
                        # every pod recreate. A session that predates the PVC
                        # switch re-binds once, from pod UID to PVC UID.
                        (
                            backing_id,
                            fingerprint,
                            trusted_runtime_incarnation,
                        ) = await self._trusted_pod_ssh_identity(
                            pod_name,
                            pvc_name=pvc_name,
                            expected_owner=owner,
                            expected_runtime_incarnation=runtime_incarnation,
                            expected_creation_generation=(
                                stateless_creation_generation
                                if strict_stateless
                                else None
                            ),
                            expected_network_tier=network_tier,
                            expected_seed_configmap=seed_cm,
                            expected_pvc_uid=(
                                str(_creation_reservation["pvc_uid"])
                                if _creation_reservation.get("pvc_uid")
                                else None
                            ),
                        )
                        if strict_stateless:
                            complete_impl = getattr(
                                type(self._db),
                                "complete_stateless_thread_workspace_creation",
                                None,
                            )
                            completed = (
                                await complete_impl(
                                    self._db,
                                    owner.id,
                                    generation=stateless_creation_generation,
                                    runtime_incarnation=(trusted_runtime_incarnation),
                                    backing_id=backing_id,
                                    ssh_host_key_fingerprint=fingerprint,
                                    pod_ip=pod_ip,
                                    port=30022,
                                    creation_reservation_id=str(
                                        _creation_reservation["id"]
                                    ),
                                    creation_claim_token=int(
                                        _creation_reservation["claim_token"]
                                    ),
                                    host=(
                                        self._workspace_dns(owner) if pvc_name else None
                                    ),
                                )
                                if callable(complete_impl)
                                else None
                            )
                            if not completed:
                                logger.error(
                                    "Lost exact Ready publication authority for "
                                    "stateless thread %s",
                                    owner.id,
                                )
                                return False
                            canvas_generation = completed.get("workspace_generation")
                            runtime_incarnation = trusted_runtime_incarnation
                        else:
                            binding = await self._db.bind_thread_workspace_backing(
                                owner.id,
                                backing_kind="remote",
                                backing_id=backing_id,
                                ssh_host_key_fingerprint=fingerprint,
                            )
                            if binding:
                                canvas_generation = binding.get("workspace_generation")
                                if canvas_generation:
                                    runtime_incarnation = trusted_runtime_incarnation
                    except Exception:
                        # The workspace remains usable by its agent, but Canvas
                        # file serving fails closed until a trusted binding is
                        # available. Never substitute SSH TOFU here.
                        logger.exception(
                            "Failed to bind trusted Canvas SSH identity for session %s",
                            owner.id,
                        )
                ready_ctx = {
                    "status": "ready",
                    "provisioner": "k8s",
                    "pod_ip": pod_ip,
                    "port": 30022,
                    WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY: str(
                        _creation_reservation["id"]
                    ),
                    WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY: str(
                        _creation_reservation["claim_token"]
                    ),
                }
                if owner.kind == "job":
                    # Jobs do not use the Canvas backing bind, but their worker
                    # bundle still needs immutable endpoint provenance.  This
                    # is the exact Pod UID already verified above and used by
                    # deletion/reattach fencing.
                    ready_ctx[WORKSPACE_RUNTIME_INCARNATION_KEY] = runtime_incarnation
                if owner.kind == "session":
                    # Pair this endpoint with the exact binding minted above.
                    # A failed/missing bind publishes null and Canvas fails closed.
                    ready_ctx[CANVAS_WORKSPACE_GENERATION_KEY] = canvas_generation
                    ready_ctx[WORKSPACE_RUNTIME_INCARNATION_KEY] = runtime_incarnation
                # Hand the agent the STABLE Service DNS (not the ephemeral IP) so
                # a reattached/recovered pod is reachable at the same address.
                # The dispatch + resume paths prefer this `host` over `pod_ip`.
                if pvc_name:
                    ready_ctx["host"] = self._workspace_dns(owner)
                if not strict_stateless:
                    # Phase-B state is part of this exact creation generation.
                    # The old detached raw-IP task could deliver profile bytes
                    # into a same-name successor after this request returned.
                    # Attest B, re-lock the reservation, run the pinned seed
                    # synchronously, then post-attest before publishing Ready.
                    if seed_needs_state:
                        seed_attestation = await self.attest_workspace_runtime(owner)
                        if (
                            seed_attestation.runtime_incarnation != runtime_incarnation
                            or seed_attestation.pod_ip != pod_ip
                            or not await self._workspace_creation_reservation_is_current(
                                owner,
                                _creation_reservation,
                                scope="workspace_container",
                            )
                        ):
                            return False
                        if not await self._seed_workspace_state(
                            owner,
                            seed_attestation,
                            scope="workspace_container",
                            mutation_authority=mutation_authority,
                        ):
                            return False
                    if owner.kind == "job":
                        current = await self.get_current_workspace_creation_result(
                            owner, operation_kind="create"
                        )
                        if (
                            isinstance(current, dict)
                            and str(current.get("id"))
                            == str(_creation_reservation["id"])
                            and current.get("claim_token")
                            == _creation_reservation["claim_token"]
                            and current.get("startup_protocol_version") == 1
                        ):
                            (
                                backing_id,
                                fingerprint,
                                trusted_uid,
                            ) = await self._trusted_pod_ssh_identity(
                                pod_name,
                                pvc_name=pvc_name,
                                expected_owner=owner,
                                expected_runtime_incarnation=runtime_incarnation,
                                expected_network_tier=network_tier,
                                expected_seed_configmap=seed_cm,
                                expected_pvc_uid=(
                                    str(_creation_reservation["pvc_uid"])
                                    if _creation_reservation.get("pvc_uid")
                                    else None
                                ),
                            )
                            complete_job = getattr(
                                type(self._db), "complete_job_workspace_creation", None
                            )
                            published = bool(
                                callable(complete_job)
                                and await complete_job(
                                    self._db,
                                    owner.id,
                                    runtime_incarnation=trusted_uid,
                                    backing_id=backing_id,
                                    ssh_host_key_fingerprint=fingerprint,
                                    pod_ip=pod_ip,
                                    port=30022,
                                    creation_reservation_id=str(
                                        _creation_reservation["id"]
                                    ),
                                    creation_claim_token=int(
                                        _creation_reservation["claim_token"]
                                    ),
                                    host=self._workspace_dns(owner)
                                    if pvc_name
                                    else None,
                                )
                            )
                            if not published:
                                # The Ready writer refuses silently (owner status,
                                # hold, receipt, SSH window, execution deadline).
                                logger.warning(
                                    "Workspace %s of job %s is Ready and attested, "
                                    "but publishing Ready was refused "
                                    "(creation reservation %s)",
                                    pod_name,
                                    owner.id,
                                    _creation_reservation["id"],
                                )
                            return published
                    # A Job Pod made by a `create` that is not on the v1
                    # startup protocol (``CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED``
                    # off) publishes Ready here; as in
                    # ``complete_job_workspace_creation``, a restore marker
                    # merged from the retired runtime's record is a leftover
                    # on a new, empty Pod (one whose ``created`` write predates
                    # the drop there may still carry it). A restore keeps its
                    # marker until its restore work has finished.
                    if not await self._workspace_creation_reservation_is_current(
                        owner,
                        _creation_reservation,
                        scope="workspace_container",
                    ) or not await self._set_context(
                        owner,
                        ready_ctx,
                        **self._fresh_job_pod_leftovers(owner, _creation_reservation),
                    ):
                        return False
                logger.info(
                    "Workspace container ready: %s @ %s (%s %s)",
                    pod_name,
                    pod_ip,
                    owner.kind,
                    owner.id,
                )
            elif (
                not strict_stateless
                and pvc_reattach
                and self._fresh_fallback_enabled
                and await self._pod_volume_attach_failing(pod_name)
            ):
                # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
                # Git. The S3 snapshot is the primary way a workspace is saved and
                # restored; this path stays until Git restore is reviewed again. See
                # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
                # Single-replica node-loss fallback (Phase 3b): the reattached
                # volume can't attach here and won't until the dead node holding
                # its lone replica returns. Discard the wedged PVC and recover onto
                # a FRESH empty volume — the agent then clones from Gitea and
                # resumes the Postgres checkpoint (unpushed working-tree files are
                # lost: the accepted cost of single-replica + node loss). Recurses
                # once with fresh=True, which creates a NEW volume (not a reattach),
                # so this branch cannot re-fire.
                logger.warning(
                    "Workspace %s reattach wedged — volume unattachable (likely a "
                    "dead node holding the single replica). Discarding the PVC and "
                    "recovering onto a fresh volume; unpushed files are lost (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
                # The original create reservation still owns this Pod and its
                # stable names. A destructive fresh fallback needs a separate
                # cleanup intent followed by a new reservation; never overlap
                # those two authorities inside one request.
                logger.warning(
                    "Deferring fresh workspace fallback until the current "
                    "creation reservation is reconciled (%s %s)",
                    owner.kind,
                    owner.id,
                )
                return False
            else:
                if (
                    observed_for is not None
                    and observed_for < self._prepared_ready_timeout(prepared)
                ):
                    # One look at a Pod that was just created: its start is
                    # followed in the background, and a start that is late is
                    # reported by the tracked startup stage.
                    logger.info(
                        "Workspace container created, not Ready yet; its start "
                        "is followed in the background: %s (%s %s)",
                        pod_name,
                        owner.kind,
                        owner.id,
                    )
                else:
                    logger.warning(
                        "Workspace container created but not ready within "
                        "timeout: %s (%s %s)",
                        pod_name,
                        owner.kind,
                        owner.id,
                    )
                if not strict_stateless:
                    if not await self._workspace_creation_reservation_is_current(
                        owner,
                        _creation_reservation,
                        scope="workspace_container",
                    ) or not await self._set_context(owner, {"status": "creating"}):
                        return False

            return True
        except Exception as e:
            logger.error(
                "Failed to create workspace container for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            await self._record_creation_diagnostic(
                owner,
                _creation_reservation,
                e,
                strict_stateless=strict_stateless,
            )
            await self._record_refused_pod_create(owner, _creation_reservation, e)
            # Once the durable reservation crosses its external-effect edge,
            # every response is potentially ambiguous.  Do not perform
            # name-based rollback or publish a failure projection here; the
            # reservation reconciler owns the exact observed resources. The
            # one exception is a Job's classified pull failure on a Pod that
            # never ran: that outcome is exact, so the generation settles on it
            # before the Job's terminal transition can wedge the reservation.
            await self._settle_failed_job_creation(
                owner,
                _creation_reservation,
                e,
                strict_stateless=strict_stateless,
                fresh_storage=not pvc_reattach,
            )
            return False

    async def saved_session_files(
        self, thread_id: str, *, read_it: bool = True
    ) -> dict[str, Any] | None:
        """The archive that the next Pod of this pinned Session has to get, proven in
        the store (:func:`pinned_saved_files.saved_files`), or None."""
        return await saved_files(
            self._db, self._snapshot_service, thread_id, read_it=read_it
        )

    async def _bring_the_files_back(
        self,
        owner: WorkspaceOwner,
        files: Mapping[str, Any],
        *,
        pod_ip: str,
        host_key_fingerprint: str,
    ) -> bool:
        """Unpack them into a Pod that nobody knows yet. A failed try leaves it so,
        and the next one unpacks over what is there."""
        if self._extract_snapshot is None:
            logger.warning(
                "Nothing here can unpack the files of session %s, so it gets no "
                "workspace",
                owner.id,
            )
            return False
        if not await self._extract_snapshot(
            owner.id,
            pod_ip,
            ssh_port=30022,
            entity_type="threads",
            expected_host_key_fingerprint=host_key_fingerprint,
            remote_cmd=EXTRACT_HOME_REMOTE_CMD,
            require_pipefail=files["terminal_generation"] is not None,
            expected_checksum_sha256=files["checksum_sha256"],
        ):
            logger.warning(
                "The files of session %s are not in its new workspace yet; the next "
                "try unpacks them again",
                owner.id,
            )
            return False
        logger.info("The files of session %s are back in its workspace", owner.id)
        return True

    async def _create_pinned_workspace_legacy(
        self,
        owner: WorkspaceOwner,
        cpu: str = "500m",
        memory: str = "1Gi",
        cpu_limit: str = "2000m",
        memory_limit: str = "4Gi",
        image: Optional[str] = None,
        fresh: bool = False,
        stateless_creation_generation: str | None = None,
        allow_stateless_create: bool = False,
        pinned_runtime_generation: str | None = None,
        pinned_agent_id: str | None = None,
        pinned_attach_token: str | None = None,
        expected_workspace_context: dict[str, Any] | None = None,
        expected_binding_context: dict[str, Any] | None = None,
        pinned_runtime_lock_held: bool = False,
        expected_creation: SessionCreationCandidate | None = None,
        observation_check: SessionCreationObservationBudget | None = None,
    ) -> bool:
        """Create a workspace container for a job or persistent thread.

        Args:
            owner: WorkspaceOwner identifying the job or session.
            cpu: CPU request.
            memory: Memory request.
            cpu_limit: CPU limit.
            memory_limit: Memory limit.
            image: Workspace image override (defaults to WORKSPACE_IMAGE env).
            fresh: Single-replica node-loss recovery (Phase 3b) — force a clean
                empty PVC by deleting any existing (wedged) one first, instead of
                reattaching it. Set only by the internal fallback below.

        Returns:
            True if pod creation succeeded, False otherwise.
        """
        if not self._k8s_available:
            return False

        strict_stateless = stateless_creation_generation is not None
        strict_pinned = pinned_runtime_generation is not None
        if strict_stateless and strict_pinned:
            return False
        if not strict_stateless and owner.kind == "session":
            lane_impl = (
                getattr(
                    type(self._db),
                    "stateless_thread_workspace_creation_requires_authority",
                    None,
                )
                if self._db is not None
                else None
            )
            try:
                requires_authority = (
                    await lane_impl(self._db, owner.id) if callable(lane_impl) else None
                )
            except Exception:
                requires_authority = None
            if requires_authority is not False or not strict_pinned:
                logger.error(
                    "Direct workspace create refused without exact lane "
                    "authority for thread %s",
                    owner.id,
                )
                return False
            if (
                self._db is None
                or not pinned_runtime_lock_held
                or fresh
                or (pinned_agent_id is None) != (pinned_attach_token is None)
            ):
                return False
            try:
                pinned_runtime_generation = _canonical_runtime_uuid(
                    pinned_runtime_generation,
                    label="pinned workspace runtime generation",
                )
                if pinned_agent_id is not None:
                    pinned_agent_id = _canonical_runtime_uuid(
                        pinned_agent_id,
                        label="pinned workspace agent",
                    )
                    pinned_attach_token = _canonical_runtime_uuid(
                        pinned_attach_token,
                        label="pinned workspace attach token",
                    )
            except ValueError:
                return False
        if strict_stateless:
            if owner.kind != "session" or self._db is None:
                return False
            if fresh:
                return False
            try:
                stateless_creation_generation = _canonical_runtime_uuid(
                    stateless_creation_generation,
                    label="stateless workspace creation generation",
                )
            except ValueError:
                return False
            if type(allow_stateless_create) is not bool:
                return False
            if not allow_stateless_create:
                return await self.continue_stateless_workspace_creation(
                    owner,
                    generation=stateless_creation_generation,
                    expected_runtime_incarnation=None,
                    cpu=cpu,
                    memory=memory,
                    cpu_limit=cpu_limit,
                    memory_limit=memory_limit,
                    image=image,
                )
            validate_impl = getattr(
                type(self._db),
                "validate_stateless_thread_workspace_creation_attempt",
                None,
            )
            if not callable(validate_impl) or not await validate_impl(
                self._db,
                owner.id,
                generation=stateless_creation_generation,
                attempted=False,
            ):
                return False

        pod_name = owner.pod_name
        try:
            profile = await self._sandbox_profile(
                owner,
                cpu=cpu,
                memory=memory,
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                image=image,
            )
        except Exception:
            logger.exception(
                "Could not read the frozen workspace settings for %s %s",
                owner.kind,
                owner.id,
            )
            return False
        base_profile = profile
        # Under the thread's advisory lock the plan only reads a protected
        # grant: the engage minting it needs that lock (create_pinned_thread_
        # workspace awaited it before taking the lock).
        cloud_plan = await self._cloud_mount_plan_for(
            owner, wait_for_grant=not pinned_runtime_lock_held
        )
        profile = self._profile_for_cloud_plan(base_profile, cloud_plan)
        workspace_image = profile.image
        cpu, memory = profile.cpu, profile.memory
        cpu_limit, memory_limit = profile.cpu_limit, profile.memory_limit
        network_tier = await self._resolve_network_tier(
            owner.id, kind=owner.network_tier_kind
        )
        network_gate = await self._network_gate_entry()

        # Resolve every deterministic Kubernetes name before the first create.
        # Reads/config rendering are side-effect free; the row-locked pinned
        # intent below is the effect admission boundary for PVC, ConfigMap,
        # Pod, and Service alike.
        seed_files = await self._resolve_ide_seed_files(owner)
        seed_exts = await self._resolve_ide_extensions(owner)
        seed_needs_state = (
            False
            if strict_stateless
            else await self._resolve_ide_needs_state(owner, seed_exts)
        )
        pvc_name: Optional[str] = _pvc_name_for(owner) if self._pvc_enabled else None
        files: dict[str, Any] | None = None
        if strict_pinned and pod_has_the_only_copy(
            {"_workspace_binding": expected_binding_context}
        ):
            try:
                files = await self.saved_session_files(owner.id)
            except (SavedFilesLost, SnapshotStoreUnreachable) as exc:
                logger.warning(
                    "Session %s gets no workspace, because its files can't be "
                    "brought back: %s",
                    owner.id,
                    exc,
                )
                return False
            if files is not None:
                # As it was before: files from a Pod come back into a Pod.
                pvc_name = None
        seed_cm_name = (
            self._seed_configmap_name(pod_name) if seed_files or seed_exts else None
        )
        service_name = owner.pod_name if pvc_name is not None else None

        def fingerprint_for(
            plan: CloudMountPlan | None, plan_profile: SandboxPodProfile
        ) -> str:
            return self._pinned_workspace_provision_fingerprint(
                owner=owner,
                pod_name=pod_name,
                pvc_name=pvc_name,
                seed_configmap_name=seed_cm_name,
                service_name=service_name,
                network_tier=network_tier,
                workspace_image=workspace_image,
                cpu=cpu,
                memory=memory,
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                seed_files=seed_files,
                seed_extensions=seed_exts,
                seed_needs_state=seed_needs_state,
                profile=plan_profile,
                cloud_plan=plan,
                network_gate=network_gate,
                files=files,
            )

        async def intent_fingerprint(
            plan: CloudMountPlan | None, plan_profile: SandboxPodProfile
        ) -> tuple[str, str]:
            value = fingerprint_for(plan, plan_profile)
            return value, value

        cloud_plan, profile, manifest_fingerprint = await self._replay_cloud_plan(
            owner,
            cloud_plan,
            base_profile,
            pinned=True,
            digest_of=intent_fingerprint,
        )
        pinned_intent: dict[str, Any] | None = None
        pinned_attempt_id: str | None = None
        pinned_pod_uid: str | None = None
        pinned_pvc_uid: str | None = None
        pinned_seed_configmap_uid: str | None = None
        pinned_service_uid: str | None = None
        retained_service_uid: str | None = None
        if strict_pinned:
            captured_attempt_id: str | None = None
            if isinstance(expected_workspace_context, Mapping):
                raw_attempt = expected_workspace_context.get(
                    "_workspace_provision_attempt"
                )
                raw_generation = expected_workspace_context.get(
                    "_workspace_provision_generation"
                )
                if raw_attempt is not None or raw_generation is not None:
                    try:
                        captured_attempt_id = _canonical_runtime_uuid(
                            raw_attempt,
                            label="pinned workspace provision attempt",
                        )
                        captured_generation = _canonical_runtime_uuid(
                            raw_generation,
                            label="pinned workspace provision generation",
                        )
                    except ValueError:
                        return False
                    if captured_generation != pinned_runtime_generation:
                        return False
            if service_name is not None:
                try:
                    existing_service = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_service,
                        name=service_name,
                        namespace=self._namespace,
                    )
                except Exception as exc:
                    if getattr(exc, "status", None) != 404:
                        return False
                else:
                    if captured_attempt_id is not None:
                        try:
                            self._require_pinned_workspace_resource_identity(
                                existing_service,
                                resource="service",
                                owner=owner,
                                expected_name=service_name,
                                expected_runtime_generation=(pinned_runtime_generation),
                                expected_attempt_id=captured_attempt_id,
                            )
                        except WorkspaceRuntimeAuthorityError:
                            try:
                                retained_service_uid = (
                                    self._require_stateless_service_identity(
                                        existing_service,
                                        owner=owner,
                                    )
                                )
                            except WorkspaceRuntimeAuthorityError:
                                return False
                    else:
                        try:
                            retained_service_uid = (
                                self._require_stateless_service_identity(
                                    existing_service,
                                    owner=owner,
                                )
                            )
                        except WorkspaceRuntimeAuthorityError:
                            return False
            reserve_impl = getattr(
                type(self._db),
                "reserve_pinned_thread_workspace_provision_intent",
                None,
            )
            if not callable(reserve_impl):
                return False
            proposed_attempt = str(uuid4())
            pinned_intent = await reserve_impl(
                self._db,
                owner.id,
                expected_runtime_generation=pinned_runtime_generation,
                expected_agent_id=pinned_agent_id,
                expected_attach_token=pinned_attach_token,
                expected_workspace_context=expected_workspace_context,
                expected_binding_context=expected_binding_context,
                attempt_id=proposed_attempt,
                namespace=self._namespace,
                pod_name=pod_name,
                pvc_name=pvc_name,
                seed_configmap_name=seed_cm_name,
                service_name=service_name,
                retained_service_uid=retained_service_uid,
                network_tier=network_tier,
                manifest_fingerprint=manifest_fingerprint,
                **({} if files is None else {"files": files}),
                **(
                    {"expected_existing_attempt_id": expected_creation.source_id}
                    if expected_creation is not None
                    else {}
                ),
            )
            if not isinstance(pinned_intent, dict):
                return False
            pinned_attempt_id = str(pinned_intent.get("attempt_id") or "")
            if not (
                pinned_attempt_id
                and str(pinned_intent.get("runtime_generation") or "")
                == pinned_runtime_generation
                and str(pinned_intent.get("pod_name") or "") == pod_name
                and (pinned_intent.get("pvc_name") or None) == pvc_name
                and (pinned_intent.get("seed_configmap_name") or None) == seed_cm_name
                and (pinned_intent.get("service_name") or None) == service_name
            ):
                return False

            if pinned_intent.get("retained_source_attempt_id") is not None:
                if not await self._db.admit_retained_pinned_workspace_creation_effects(
                    owner.id,
                    runtime_generation=pinned_runtime_generation,
                    attempt_id=pinned_attempt_id,
                ):
                    return False

        # Workspace storage (Branch a): PVC-backed for BOTH owner kinds when
        # WORKSPACE_PVC_ENABLED — the volume is named by the owner UUID, survives
        # pod crashes, and reattaches by that deterministic name on recreate
        # (drift recovery, suspend/restore, give_up all funnel back through
        # create_workspace, so 409-reuse here IS the resume path). Sessions need
        # this at least as much as jobs: their pod is reaped on idle while the
        # thread stays resumable, so emptyDir destroys the working tree of state
        # a user can still reopen. Otherwise emptyDir — storage dies with the
        # pod; isolation is the pod boundary. Created BEFORE the seed ConfigMap
        # so a PVC failure leaves nothing to clean up — it is the provisioning
        # prerequisite (and it fails closed: never silently downgrade to
        # emptyDir, that would trade a visible failure for silent data loss).
        pvc_reattach = False
        if pvc_name is not None:
            # Fresh recovery (Phase 3b single-replica fallback): the prior reattach
            # was wedged because the PVC's only replica is on a dead node. Delete
            # the stuck PVC (and wait for it to release) so the create below makes
            # a brand-new empty volume under the same deterministic name.
            if fresh:
                if not await self._delete_pvc_and_wait(
                    pvc_name,
                    expected_owner=owner,
                ):
                    return False
            retained_pvc_uid = (
                str((pinned_intent or {}).get("retained_pvc_uid") or "") or None
            )
            recorded_pvc_uid = (pinned_intent or {}).get("pvc_uid")
            if strict_pinned and (retained_pvc_uid or recorded_pvc_uid):
                try:
                    retained_claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    observed_retained_uid = self._require_stateless_pvc_identity(
                        retained_claim,
                        owner=owner,
                        pvc_name=pvc_name,
                    )
                except Exception:
                    return False
                pvc_status = (
                    "reused"
                    if observed_retained_uid
                    == str(recorded_pvc_uid or retained_pvc_uid)
                    else None
                )
            else:
                pvc_labels = {owner.label_key: owner.id}
                create_receipt = {}
                if strict_pinned:
                    pvc_labels.update(
                        {
                            WORKSPACE_PROVISION_ATTEMPT_LABEL: pinned_attempt_id,
                            WORKSPACE_PROVISION_GENERATION_LABEL: (
                                pinned_runtime_generation
                            ),
                        }
                    )

                    async def record_created_pvc(uid: str) -> bool:
                        return await self._db.record_pinned_workspace_provision_create_receipt(
                            owner.id,
                            runtime_generation=pinned_runtime_generation,
                            attempt_id=pinned_attempt_id,
                            resource_uid=uid,
                        )

                    create_receipt["created_receipt"] = record_created_pvc
                pvc_status = await self._create_pvc(
                    pvc_name,
                    size=profile.storage or self._pvc_size,
                    # Owner label lets the backstop reaper resolve PVC → owner.
                    labels=pvc_labels,
                    expected_owner=owner,
                    **create_receipt,
                )
            if not pvc_status:
                logger.error(
                    "Workspace PVC create failed for %s %s — aborting provision",
                    owner.kind,
                    owner.id,
                )
                if not strict_stateless and not strict_pinned:
                    await self._set_context(
                        owner, {"status": "failed", "error": "PVC creation failed"}
                    )
                return False
            if strict_pinned:
                try:
                    pinned_claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    pvc_uid = self._require_pinned_workspace_resource_identity(
                        pinned_claim,
                        resource="pvc",
                        owner=owner,
                        expected_name=pvc_name,
                        expected_runtime_generation=pinned_runtime_generation,
                        expected_attempt_id=pinned_attempt_id,
                        retained_uid=retained_pvc_uid,
                        recorded_uid=recorded_pvc_uid,
                    )
                except Exception:
                    return False
                publish_impl = getattr(
                    type(self._db),
                    "publish_pinned_thread_workspace_provision_resource",
                    None,
                )
                if not callable(publish_impl) or not await publish_impl(
                    self._db,
                    owner.id,
                    expected_runtime_generation=pinned_runtime_generation,
                    attempt_id=pinned_attempt_id,
                    resource="pvc",
                    resource_uid=pvc_uid,
                ):
                    return False
                pinned_pvc_uid = pvc_uid
            # "reused" (409) = an EXISTING volume reattached — the only case where
            # the single-replica node-loss wedge can occur. `fresh` recreates a NEW
            # volume, so it is never itself a reattach (prevents the fallback below
            # from re-firing → no recursion).
            pvc_reattach = pvc_status == "reused" and not fresh

        try:
            if strict_pinned and (pinned_intent or {}).get("seed_configmap_uid"):
                seed_cm = seed_cm_name
            else:
                seed_cm = await self._create_seed_configmap(
                    pod_name,
                    seed_files,
                    seed_exts,
                    needs_state=seed_needs_state,
                    expected_owner=owner,
                    expected_creation_generation=(
                        stateless_creation_generation if strict_stateless else None
                    ),
                    expected_provision_attempt=(
                        pinned_attempt_id if strict_pinned else None
                    ),
                    expected_runtime_generation=(
                        pinned_runtime_generation if strict_pinned else None
                    ),
                )
        except WorkspaceRuntimeAuthorityError as error:
            logger.error(
                "Stateless seed ConfigMap preparation failed for %s: %s",
                owner.id,
                error,
            )
            return False
        if strict_pinned and seed_cm_name is not None:
            if seed_cm != seed_cm_name:
                return False
            try:
                pinned_seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_cm_name,
                    namespace=self._namespace,
                )
                seed_uid = self._require_pinned_workspace_resource_identity(
                    pinned_seed,
                    resource="seed_configmap",
                    owner=owner,
                    expected_name=seed_cm_name,
                    expected_runtime_generation=pinned_runtime_generation,
                    expected_attempt_id=pinned_attempt_id,
                    recorded_uid=(pinned_intent or {}).get("seed_configmap_uid"),
                )
            except Exception:
                return False
            publish_impl = getattr(
                type(self._db),
                "publish_pinned_thread_workspace_provision_resource",
                None,
            )
            if not callable(publish_impl) or not await publish_impl(
                self._db,
                owner.id,
                expected_runtime_generation=pinned_runtime_generation,
                attempt_id=pinned_attempt_id,
                resource="seed_configmap",
                resource_uid=seed_uid,
            ):
                return False
            pinned_seed_configmap_uid = seed_uid

        pod_manifest = self._build_pod_manifest(
            pod_name=pod_name,
            owner=owner,
            image=workspace_image,
            cpu=cpu,
            memory=memory,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
            network_tier=network_tier,
            pvc_name=pvc_name,
            seed_configmap=seed_cm,
            stateless_creation_generation=stateless_creation_generation,
            pinned_runtime_generation=(
                pinned_runtime_generation if strict_pinned else None
            ),
            pinned_provision_attempt=(pinned_attempt_id if strict_pinned else None),
            profile=profile,
            cloud_plan=cloud_plan,
            network_gate=network_gate,
        )

        # Once the durable false->true attempt CAS is submitted, its outcome is
        # the authority boundary for the one permitted Kubernetes create. A
        # timeout/cancellation/non-409 error can occur after the apiserver has
        # accepted an exact Pod that already references this ConfigMap. Never
        # delete the seed on that ambiguous side of the edge: all retries are
        # read/adopt-only and cannot recreate it. Exact terminal workspace
        # cleanup owns the deterministic ConfigMap thereafter.
        stateless_attempt_may_have_committed = False
        existing_seed_bound = False
        reused_existing_pod = False
        metered_cpu, metered_memory = cpu, memory
        try:
            if strict_stateless:
                claim_impl = getattr(
                    type(self._db),
                    "claim_stateless_thread_workspace_creation_attempt",
                    None,
                )
                if not callable(claim_impl):
                    return False
                stateless_attempt_may_have_committed = True
                if not await claim_impl(
                    self._db,
                    owner.id,
                    generation=stateless_creation_generation,
                ):
                    return False
                created_pod = await self._create_stateless_pod_once(
                    owner,
                    pod_manifest,
                    generation=stateless_creation_generation,
                    expected_network_tier=network_tier,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=seed_cm,
                )
                if created_pod is None:
                    return False
                runtime_incarnation = self._require_stateless_pod_identity(
                    created_pod,
                    owner=owner,
                    generation=stateless_creation_generation,
                    expected_network_tier=network_tier,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=seed_cm,
                )
                metered_cpu, metered_memory = (
                    self._workspace_resource_requests_from_pod(created_pod)
                )
                publish_impl = getattr(
                    type(self._db),
                    "publish_stateless_thread_workspace_runtime",
                    None,
                )
                if not callable(publish_impl) or not await publish_impl(
                    self._db,
                    owner.id,
                    generation=stateless_creation_generation,
                    runtime_incarnation=runtime_incarnation,
                    pod_name=pod_name,
                    namespace=self._namespace,
                ):
                    logger.error(
                        "Lost stateless runtime publication authority for thread %s",
                        owner.id,
                    )
                    return False
            else:
                recorded_pod_uid = (pinned_intent or {}).get("pod_uid")
                if strict_pinned and recorded_pod_uid:
                    # An immutable issued UID never authorizes another POST,
                    # even if the API currently reports the name absent.
                    created_pod = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_pod,
                        name=pod_name,
                        namespace=self._namespace,
                    )
                    reused_existing_pod = True
                else:
                    (
                        created_pod,
                        reused_existing_pod,
                    ) = await self._create_pod_resolving_teardown(
                        pod_manifest,
                        pod_name,
                        owner=owner,
                        expected_provision_attempt=(
                            pinned_attempt_id if strict_pinned else None
                        ),
                        expected_runtime_generation=(
                            pinned_runtime_generation if strict_pinned else None
                        ),
                    )
                if created_pod is None:
                    return False
                runtime_incarnation = self._require_workspace_pod_owner(
                    created_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    expected_network_tier=network_tier,
                )
                if strict_pinned:
                    runtime_incarnation = (
                        self._require_pinned_workspace_resource_identity(
                            created_pod,
                            resource="pod",
                            owner=owner,
                            expected_name=pod_name,
                            expected_runtime_generation=pinned_runtime_generation,
                            expected_attempt_id=pinned_attempt_id,
                            recorded_uid=recorded_pod_uid,
                        )
                    )
                    publish_impl = getattr(
                        type(self._db),
                        "publish_pinned_thread_workspace_provision_resource",
                        None,
                    )
                    if not callable(publish_impl) or not await publish_impl(
                        self._db,
                        owner.id,
                        expected_runtime_generation=pinned_runtime_generation,
                        attempt_id=pinned_attempt_id,
                        resource="pod",
                        resource_uid=runtime_incarnation,
                    ):
                        return False
                    pinned_pod_uid = runtime_incarnation
                observed_seed = self._require_stateless_pod_storage_binding(
                    created_pod,
                    owner=owner,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=(
                        _UNSPECIFIED_RESOURCE_BINDING
                        if reused_existing_pod and not strict_pinned
                        else seed_cm
                    ),
                )
                if reused_existing_pod and not strict_pinned:
                    if observed_seed is not None:
                        existing_seed_bound = True
                        seed_configmap = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_config_map,
                            name=observed_seed,
                            namespace=self._namespace,
                        )
                        try:
                            self._require_stateless_seed_configmap_identity(
                                seed_configmap,
                                owner=owner,
                                pod_name=pod_name,
                            )
                        except WorkspaceRuntimeAuthorityError:
                            await self._require_legacy_seed_configmap_migration(
                                seed_configmap,
                                owner=owner,
                                pod_name=pod_name,
                            )
                        seed_cm = observed_seed
                    elif seed_cm is not None:
                        if not await self._delete_seed_configmap(
                            pod_name,
                            expected_owner=owner,
                        ):
                            return False
                        seed_cm = None
            # Make the pod own the seed ConfigMap so K8s GCs it on teardown.
            # created_pod is None only for the idempotent live-pod case, where
            # the existing pod already owns its (same-named) ConfigMap.
            if created_pod is not None:
                adopted_seed = await self._adopt_configmap(
                    seed_cm,
                    created_pod,
                    expected_owner=owner,
                    expected_configmap_uid=pinned_seed_configmap_uid,
                    expected_creation_generation=(
                        stateless_creation_generation if strict_stateless else None
                    ),
                    expected_provision_attempt=(
                        pinned_attempt_id if strict_pinned else None
                    ),
                    expected_runtime_generation=(
                        pinned_runtime_generation if strict_pinned else None
                    ),
                )
                if adopted_seed is not True:
                    return False
                if not await self._ensure_cloud_mount_objects(
                    created_pod, cloud_plan, owner=owner
                ) or not await self._publish_cloud_mount_plan(
                    owner, created_pod, runtime_incarnation
                ):
                    return False
            # PVC-backed workspaces (jobs AND sessions) get a stable headless
            # Service so the agent dials a constant DNS name that survives pod
            # recreates (reattach/recovery) instead of an ephemeral pod IP. Same
            # gate as the PVC; kept across idle reaps, dropped on release.
            if pvc_name:
                retained_service = (
                    str((pinned_intent or {}).get("retained_service_uid") or "") or None
                )
                service_created = (
                    bool(retained_service or (pinned_intent or {}).get("service_uid"))
                    if strict_pinned
                    else False
                )
                if not service_created:
                    service_created = await self._create_service(
                        owner,
                        require_exact_owner=True,
                        expected_provision_attempt=(
                            pinned_attempt_id if strict_pinned else None
                        ),
                        expected_runtime_generation=(
                            pinned_runtime_generation if strict_pinned else None
                        ),
                    )
                if not service_created:
                    # Ready publishes this stable DNS name. Preserve the exact
                    # UID+attempt marker until the idempotent Service exists;
                    # continuation retries it without another Pod create.
                    return False
                if strict_pinned:
                    try:
                        pinned_service = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_service,
                            name=owner.pod_name,
                            namespace=self._namespace,
                        )
                        service_uid = self._require_pinned_workspace_resource_identity(
                            pinned_service,
                            resource="service",
                            owner=owner,
                            expected_name=owner.pod_name,
                            expected_runtime_generation=(pinned_runtime_generation),
                            expected_attempt_id=pinned_attempt_id,
                            recorded_uid=(pinned_intent or {}).get("service_uid"),
                            retained_uid=(
                                str(
                                    (pinned_intent or {}).get("retained_service_uid")
                                    or ""
                                )
                                or None
                            ),
                        )
                    except Exception:
                        return False
                    publish_impl = getattr(
                        type(self._db),
                        "publish_pinned_thread_workspace_provision_resource",
                        None,
                    )
                    if not callable(publish_impl) or not await publish_impl(
                        self._db,
                        owner.id,
                        expected_runtime_generation=pinned_runtime_generation,
                        attempt_id=pinned_attempt_id,
                        resource="service",
                        resource_uid=service_uid,
                    ):
                        return False
                    pinned_service_uid = service_uid
            logger.info(
                "Workspace container created: %s (%s %s)",
                pod_name,
                owner.kind,
                owner.id,
            )
            if not strict_stateless and not strict_pinned:
                await self._set_context(
                    owner,
                    {
                        "status": "created",
                        "provisioner": "k8s",
                        "pod_name": pod_name,
                        "namespace": self._namespace,
                        WORKSPACE_RUNTIME_INCARNATION_KEY: runtime_incarnation,
                        **(
                            {
                                CANVAS_WORKSPACE_GENERATION_KEY: None,
                            }
                            if owner.kind == "session"
                            else {}
                        ),
                    },
                )

            # Open a compute-metering interval (Slice 4b) — best-effort, billed on
            # the accepted Pod's immutable requests for strict stateless
            # runtimes. Admission may mutate those values, and a later retry
            # must not bill using caller/config drift. Pinned/job behavior keeps
            # its legacy requested-value semantics.
            await workspace_metering.open_interval(
                self._db,
                owner,
                tier="sandbox",
                cpu=metered_cpu,
                memory=metered_memory,
            )

            # Wait for pod IP. A reattach gets the longer window so a transient
            # node reboot recovers without discarding data; a fresh create keeps
            # the standard 120s.
            ready_timeout = self._reattach_ready_timeout if pvc_reattach else 120
            pod_ip = await self._wait_for_ready(
                pod_name,
                timeout=ready_timeout,
                expected_owner=owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_creation_generation=(
                    stateless_creation_generation if strict_stateless else None
                ),
                expected_network_tier=network_tier,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=seed_cm,
                pull_image=(
                    profile.image if profile.image != self._workspace_image else None
                ),
                **(
                    {
                        "readiness_started_at": self._background_pod_clock(created_pod),
                        "pull_started_at": self._background_pod_clock(created_pod),
                    }
                    if expected_creation is not None
                    else {}
                ),
                authority_check=(
                    lambda: self._session_observation_checkpoint(
                        owner, pinned_runtime_generation
                    )
                )
                if strict_pinned
                else None,
                observation_check=observation_check,
            )
            if pod_ip:
                if seed_cm is not None:
                    ready_seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=seed_cm,
                        namespace=self._namespace,
                    )
                    self._require_stateless_seed_configmap_identity(
                        ready_seed,
                        owner=owner,
                        generation=(
                            stateless_creation_generation if strict_stateless else None
                        ),
                        pod_name=pod_name,
                    )
                    self._require_seed_configmap_pod_owner_reference(
                        ready_seed,
                        pod_name=pod_name,
                        runtime_incarnation=runtime_incarnation,
                    )
                if pvc_name is not None:
                    ready_claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    self._require_stateless_pvc_identity(
                        ready_claim,
                        owner=owner,
                        pvc_name=pvc_name,
                    )
                    ready_service = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_service,
                        name=owner.pod_name,
                        namespace=self._namespace,
                    )
                    self._require_stateless_service_identity(
                        ready_service,
                        owner=owner,
                    )
                canvas_generation = None
                if owner.kind == "session" and self._db:
                    try:
                        # Now that sessions can be PVC-backed, this resolves the
                        # trusted identity to the VOLUME (`k8s-pvc:…`) rather
                        # than the pod — which is the point: the backing_id (and
                        # so the Canvas workspace_generation) stops churning on
                        # every pod recreate. A session that predates the PVC
                        # switch re-binds once, from pod UID to PVC UID.
                        (
                            backing_id,
                            fingerprint,
                            trusted_runtime_incarnation,
                        ) = await self._trusted_pod_ssh_identity(
                            pod_name,
                            pvc_name=pvc_name,
                            expected_owner=owner,
                            expected_runtime_incarnation=(
                                pinned_pod_uid if strict_pinned else runtime_incarnation
                            ),
                            expected_creation_generation=(
                                stateless_creation_generation
                                if strict_stateless
                                else None
                            ),
                            expected_network_tier=network_tier,
                            expected_seed_configmap=seed_cm,
                            expected_pvc_uid=(
                                pinned_pvc_uid if strict_pinned else None
                            ),
                            expected_provision_attempt=(
                                pinned_attempt_id if strict_pinned else None
                            ),
                            expected_runtime_generation=(
                                pinned_runtime_generation if strict_pinned else None
                            ),
                            expected_seed_configmap_uid=(
                                pinned_seed_configmap_uid if strict_pinned else None
                            ),
                            expected_service_uid=(
                                pinned_service_uid if strict_pinned else None
                            ),
                            expected_retained_pvc_uid=(
                                str((pinned_intent or {}).get("retained_pvc_uid") or "")
                                or None
                                if strict_pinned
                                else None
                            ),
                            expected_retained_service_uid=(
                                str(
                                    (pinned_intent or {}).get("retained_service_uid")
                                    or ""
                                )
                                or None
                                if strict_pinned
                                else None
                            ),
                        )
                        if strict_stateless:
                            complete_impl = getattr(
                                type(self._db),
                                "complete_stateless_thread_workspace_creation",
                                None,
                            )
                            completed = (
                                await complete_impl(
                                    self._db,
                                    owner.id,
                                    generation=stateless_creation_generation,
                                    runtime_incarnation=(trusted_runtime_incarnation),
                                    backing_id=backing_id,
                                    ssh_host_key_fingerprint=fingerprint,
                                    pod_ip=pod_ip,
                                    port=30022,
                                    host=(
                                        self._workspace_dns(owner) if pvc_name else None
                                    ),
                                )
                                if callable(complete_impl)
                                else None
                            )
                            if not completed:
                                logger.error(
                                    "Lost exact Ready publication authority for "
                                    "stateless thread %s",
                                    owner.id,
                                )
                                return False
                            canvas_generation = completed.get("workspace_generation")
                            runtime_incarnation = trusted_runtime_incarnation
                        elif strict_pinned:
                            if files is not None and not (
                                await self._bring_the_files_back(
                                    owner,
                                    files,
                                    pod_ip=pod_ip,
                                    host_key_fingerprint=fingerprint,
                                )
                            ):
                                return False
                            complete_impl = getattr(
                                type(self._db),
                                "complete_pinned_thread_workspace_provision_intent",
                                None,
                            )
                            completed = (
                                await complete_impl(
                                    self._db,
                                    owner.id,
                                    expected_runtime_generation=(
                                        pinned_runtime_generation
                                    ),
                                    attempt_id=pinned_attempt_id,
                                    expected_pod_uid=pinned_pod_uid,
                                    expected_pvc_uid=pinned_pvc_uid,
                                    expected_seed_configmap_uid=(
                                        pinned_seed_configmap_uid
                                    ),
                                    expected_service_uid=pinned_service_uid,
                                    pod_ip=pod_ip,
                                    ssh_host_key_fingerprint=fingerprint,
                                    port=30022,
                                    **({} if files is None else {"files": files}),
                                )
                                if callable(complete_impl)
                                else None
                            )
                            if not isinstance(completed, dict):
                                logger.error(
                                    "Lost exact Ready publication authority for "
                                    "pinned thread %s",
                                    owner.id,
                                )
                                return False
                            if (
                                str(completed.get("runtime_incarnation") or "")
                                != trusted_runtime_incarnation
                                or str(completed.get("backing_id") or "") != backing_id
                            ):
                                return False
                            canvas_generation = completed.get("workspace_generation")
                            runtime_incarnation = trusted_runtime_incarnation
                        else:
                            binding = await self._db.bind_thread_workspace_backing(
                                owner.id,
                                backing_kind="remote",
                                backing_id=backing_id,
                                ssh_host_key_fingerprint=fingerprint,
                            )
                            if binding:
                                canvas_generation = binding.get("workspace_generation")
                                if canvas_generation:
                                    runtime_incarnation = trusted_runtime_incarnation
                    except Exception:
                        # Legacy workspaces may remain usable while Canvas fails
                        # closed.  A strict attempt has not published Ready yet:
                        # treating this as success strands its durable planned
                        # intent and lets callers skip the only continuation path.
                        logger.exception(
                            "Failed to bind trusted Canvas SSH identity for session %s",
                            owner.id,
                        )
                        if strict_stateless or strict_pinned:
                            return False
                ready_ctx = {
                    "status": "ready",
                    "provisioner": "k8s",
                    "pod_ip": pod_ip,
                    "port": 30022,
                }
                if owner.kind == "job":
                    # Jobs do not use the Canvas backing bind, but their worker
                    # bundle still needs immutable endpoint provenance.  This
                    # is the exact Pod UID already verified above and used by
                    # deletion/reattach fencing.
                    ready_ctx[WORKSPACE_RUNTIME_INCARNATION_KEY] = runtime_incarnation
                if owner.kind == "session":
                    # Pair this endpoint with the exact binding minted above.
                    # A failed/missing bind publishes null and Canvas fails closed.
                    ready_ctx[CANVAS_WORKSPACE_GENERATION_KEY] = canvas_generation
                    ready_ctx[WORKSPACE_RUNTIME_INCARNATION_KEY] = runtime_incarnation
                # Hand the agent the STABLE Service DNS (not the ephemeral IP) so
                # a reattached/recovered pod is reachable at the same address.
                # The dispatch + resume paths prefer this `host` over `pod_ip`.
                if pvc_name:
                    ready_ctx["host"] = self._workspace_dns(owner)
                if not strict_stateless and not strict_pinned:
                    await self._set_context(owner, ready_ctx)
                logger.info(
                    "Workspace container ready: %s @ %s (%s %s)",
                    pod_name,
                    pod_ip,
                    owner.kind,
                    owner.id,
                )
                # The legacy Phase-B SFTP task is name-based and detached from
                # lifecycle authority. Do not let it outlive a stateless Ready
                # CAS and race a replacement or terminal retirement.
                if not strict_stateless and not strict_pinned:
                    asyncio.create_task(self._seed_workspace_state(owner, pod_ip))
            elif (
                not strict_stateless
                and not strict_pinned
                and pvc_reattach
                and self._fresh_fallback_enabled
                and await self._pod_volume_attach_failing(pod_name)
            ):
                # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
                # Git. The S3 snapshot is the primary way a workspace is saved and
                # restored; this path stays until Git restore is reviewed again. See
                # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
                # Single-replica node-loss fallback (Phase 3b): the reattached
                # volume can't attach here and won't until the dead node holding
                # its lone replica returns. Discard the wedged PVC and recover onto
                # a FRESH empty volume — the agent then clones from Gitea and
                # resumes the Postgres checkpoint (unpushed working-tree files are
                # lost: the accepted cost of single-replica + node loss). Recurses
                # once with fresh=True, which creates a NEW volume (not a reattach),
                # so this branch cannot re-fire.
                logger.warning(
                    "Workspace %s reattach wedged — volume unattachable (likely a "
                    "dead node holding the single replica). Discarding the PVC and "
                    "recovering onto a fresh volume; unpushed files are lost (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
                try:
                    await self.delete_workspace(owner)
                except Exception:
                    logger.exception(
                        "Error deleting wedged pod before fresh recovery (%s)",
                        pod_name,
                    )
                fresh_ok = await self.create_workspace(
                    owner,
                    cpu=cpu,
                    memory=memory,
                    cpu_limit=cpu_limit,
                    memory_limit=memory_limit,
                    image=image,
                    fresh=True,
                )
                # Record that the working tree was reset (observability for the
                # dispatch/UI: this resume starts from the last push, not the disk).
                await self._set_context(owner, {"workspace_reset": True})
                return fresh_ok
            else:
                logger.warning(
                    "Workspace container created but not ready within timeout: %s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
                if not strict_stateless and not strict_pinned:
                    await self._set_context(owner, {"status": "creating"})
                else:
                    return False

            return True
        except SessionWorkspaceObservationYielded:
            raise
        except Exception as e:
            logger.error(
                "Failed to create workspace container for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            # Legacy/job failures can discard an unreferenced seed. For a
            # submitted stateless attempt, API acceptance is ambiguous and the
            # exact Pod may already depend on it; preserve it for read/adopt
            # continuation and let terminal workspace cleanup remove it.
            if not (
                existing_seed_bound
                or reused_existing_pod
                or (strict_stateless and stateless_attempt_may_have_committed)
                or strict_pinned
            ):
                await self._delete_seed_configmap(
                    pod_name,
                    expected_owner=owner,
                )
            if not strict_stateless and not strict_pinned:
                await self._set_context(
                    owner,
                    {"status": "failed", "error": str(e)},
                )
            return False

    async def prepare_stateless_workspace_recreation(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        mode: str,
    ) -> str | None:
        """Rotate create authority only after the caller proves exact-terminal.

        The marker is persisted before the UID-preconditioned delete.  Its
        attempt bit remains false until create_workspace has completed all
        non-Pod preparation, so a crash before Pod actuation remains safely
        recoverable by a later lifecycle owner.
        """

        if owner.kind != "session" or not self._k8s_available or self._db is None:
            return None
        try:
            expected_runtime_incarnation = _canonical_runtime_uuid(
                expected_runtime_incarnation,
                label="stateless workspace runtime incarnation",
            )
        except ValueError:
            return None
        if mode not in {"create", "restore"}:
            return None
        if (
            await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
            )
            != "exact_terminal"
        ):
            return None
        generation = await self._arm_stateless_creation(
            owner, expected_runtime_incarnation, mode
        )
        if generation is None:
            return None
        deleted = await self._delete_prepared_terminal_workspace_runtime(
            owner,
            generation=generation,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )
        return generation if deleted is True else None

    async def missed_stateless_start_is_due(
        self, owner: WorkspaceOwner, *, expected_runtime_incarnation: str
    ) -> bool:
        """See :meth:`PostgresDB.missed_stateless_start_is_due`."""

        read = getattr(type(self._db), "missed_stateless_start_is_due", None)
        return (
            owner.kind == "session"
            and callable(read)
            and await read(
                self._db, owner.id, runtime_incarnation=expected_runtime_incarnation
            )
        )

    async def give_back_missed_stateless_start(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
    ) -> str | None:
        """Take back the live Pod of a Session's start that missed its time.

        The database keeps a missed deadline for good, so this Pod can never
        become the Session's workspace, also when it is healthy by now. Nobody
        has worked in it. It is retired as an ended Pod is before its
        replacement: the next creation is armed first, then the clean-up
        deletes exactly this Pod and keeps the volume. Returns the generation
        for the new Pod, or None while the Pod still stops: a later pass goes
        on.

        The caller holds the Session's ensure lock, has seen the Pod live and
        :meth:`missed_stateless_start_is_due`.
        """

        generation = await self._arm_stateless_creation(
            owner, expected_runtime_incarnation, "create"
        )
        if generation is None:
            return None
        logger.warning(
            "The start of Session %s missed its time; its Pod %s is deleted, "
            "its volume is kept, and a new Pod is asked for.",
            owner.id,
            expected_runtime_incarnation,
        )
        deleted = await self._delete_prepared_terminal_workspace_runtime(
            owner,
            generation=generation,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )
        return generation if deleted is True else None

    async def prepare_stateless_workspace_restore_after_release(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
    ) -> str | None:
        """Arm the restore of a Session whose Pod an idle release retired.

        The release's settle deleted the Pod and kept its UID with the restore
        marker. Once the Session was woken, this arms a
        ``restore`` creation that replaces exactly that UID, only when the Pod
        is proven absent and the cleanup protocol settled that Pod's
        suspension. The caller then clears the old runtime with
        :meth:`finalize_stateless_workspace_recreation_deletion` and restores.
        None otherwise, without any effect: an asleep (``suspended``) Session
        is refused by the creation context and stays asleep.

        A Session on a volume is armed only while its claim is there. A
        missing claim is recorded and logged once
        (:meth:`restore_volume_is_present`).
        """

        if owner.kind != "session" or not self._k8s_available or self._db is None:
            return None
        try:
            expected_runtime_incarnation = _canonical_runtime_uuid(
                expected_runtime_incarnation,
                label="stateless workspace runtime incarnation",
            )
        except ValueError:
            return None
        if (
            await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
            )
            != "exact_absent"
        ):
            return None
        if not isinstance(
            await self.get_settled_workspace_suspension(
                owner, expected_runtime_incarnation=expected_runtime_incarnation
            ),
            dict,
        ):
            return None
        if not await self.restore_volume_is_present(
            owner, expected_runtime_incarnation
        ):
            return None
        return await self._arm_stateless_creation(
            owner, expected_runtime_incarnation, "restore"
        )

    async def restore_volume_is_present(
        self, owner: WorkspaceOwner, released_uid: str
    ) -> bool:
        """The claim the restored Session is bound to is there, or it needs none.

        Asked before a restore is armed, and again by each pass that would
        create its Pod. A missing claim is recorded on the woken Session's
        record and logged, once for the released Pod; End and Delete need no
        restore then. Another claim under that name is logged by itself: after
        a restore from a backup it holds the files, and Delete is refused
        while it is there. An API that does not answer is not a missing claim:
        nothing is written, and a later pass asks again.
        """

        metadata = thread_metadata_object(await self._db.get_thread(owner.id))
        binding = metadata.get("_workspace_binding")
        volume = volume_from_backing(
            binding.get("backing_id") if isinstance(binding, dict) else None
        )
        if volume is None:
            return True
        namespace, pvc_uid = volume
        state, other_claim = await self.read_saved_volume(
            owner, pvc_uid=pvc_uid, namespace=namespace
        )
        if state == "missing":
            if not await self._db.record_stateless_restore_volume_missing(
                owner.id, replaces_uid=released_uid, other_claim_uid=other_claim
            ):
                return False
            if other_claim is not None:
                logger.warning(
                    "Session %s cannot wake on claim %s (UID %s): a claim with "
                    "this name but another UID (%s) is there; after a restore "
                    "from a backup the files may be in it: copy them out before "
                    "that claim is deleted. Until then the Session cannot be "
                    "deleted.",
                    owner.id,
                    _pvc_name_for(owner),
                    pvc_uid,
                    other_claim,
                )
            else:
                logger.warning(
                    "Session %s cannot wake: its volume is gone (claim %s, UID %s). "
                    "End or delete the Session; if that claim comes back, the "
                    "next wake uses it.",
                    owner.id,
                    _pvc_name_for(owner),
                    pvc_uid,
                )
        elif state == "unknown":
            logger.info(
                "The volume of Session %s could not be checked (claim %s); its "
                "wake waits for the next try",
                owner.id,
                _pvc_name_for(owner),
            )
        return state == "present"

    async def saved_volume_state(
        self,
        owner: WorkspaceOwner,
        *,
        pvc_uid: str | None,
        namespace: str | None = None,
    ) -> Literal["present", "missing", "unknown"]:
        """Whether the claim ``pvc_uid`` that keeps the owner's files is there.

        One read of the owner's claim; it writes nothing. ``missing``: there
        is no such claim, it has another UID, or it is being deleted.
        ``present``: it has that UID and is the owner's, unchanged.
        ``unknown``: anything else, also an API that does not answer.

        ``pvc_uid=None`` takes the owner's claim whatever its UID, as after a
        restore from a backup: only for a workspace that starts on its claim
        with nothing to prove. ``namespace`` is the one the claim was bound
        in; a claim of another namespace than this one's is ``unknown``.
        """

        state, _ = await self.read_saved_volume(
            owner, pvc_uid=pvc_uid, namespace=namespace
        )
        return state

    async def read_saved_volume(
        self,
        owner: WorkspaceOwner,
        *,
        pvc_uid: str | None,
        namespace: str | None = None,
    ) -> tuple[Literal["present", "missing", "unknown"], str | None]:
        """:meth:`saved_volume_state`, and the UID of the claim that has the
        owner's name instead of the missing ``pvc_uid``, or None."""

        state, observed = await self.read_volume_claim(
            owner, pvc_uid=pvc_uid, namespace=namespace
        )
        if state in ("present", "unknown"):
            return state, None
        return "missing", observed if state == "replaced" else None

    async def read_volume_claim(
        self,
        owner: WorkspaceOwner,
        *,
        pvc_uid: str | None,
        namespace: str | None = None,
    ) -> tuple[
        Literal["present", "gone", "deleting", "replaced", "unknown"], str | None
    ]:
        """What is there under the name of the owner's claim ``pvc_uid``, and
        its UID (None when that was not read).

        One read; it writes nothing. ``gone``: no claim has the name.
        ``replaced``: another claim has it. ``deleting``: it is that claim,
        and it is being deleted. ``present`` and ``unknown``, ``pvc_uid=None``
        and ``namespace`` are as in :meth:`saved_volume_state`. The new claim
        of a job that goes on without ``pvc_uid`` is ``present``, or
        ``deleting``, too: the job's own creation made it.
        """

        if not self._k8s_available or namespace not in (None, self._namespace):
            return "unknown", None
        pvc_name = _pvc_name_for(owner)
        try:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=pvc_name,
                namespace=self._namespace,
            )
            observed = str(claim.metadata.uid or "")
            if (
                observed
                and pvc_uid not in (None, observed)
                # Only a job makes a new claim in the place of a lost one, and
                # its records name it. A Session wakes on exactly its claim.
                and (
                    owner.kind == "session"
                    or await self._claim_is_foreign(owner, claim)
                )
            ):
                return "replaced", observed
            if observed and claim.metadata.deletion_timestamp is not None:
                return "deleting", observed
            self._require_stateless_pvc_identity(
                claim, owner=owner, pvc_name=pvc_name, allow_any_storage_class=True
            )
        except Exception as exc:
            status = getattr(exc, "status", None)
            if status == 404:
                return "gone", None
            logger.info(
                "Claim %s of %s %s could not be checked: %s (status %s)",
                pvc_name,
                owner.kind,
                owner.id,
                type(exc).__name__,
                status,
            )
            return "unknown", None
        return "present", observed

    async def _claim_is_foreign(self, owner: WorkspaceOwner, claim: Any) -> bool:
        """Whether a volume claim that has the owner's name is another one than
        the owner's: the records of its workspace name others only."""
        kind = "thread" if owner.kind == "session" else "job"
        check = getattr(type(self._db), f"{kind}_workspace_claim_is_foreign", None)
        if not callable(check):
            return owner.kind == "job"
        annotations = getattr(claim.metadata, "annotations", None) or {}
        return await check(
            self._db,
            owner.id,
            pvc_uid=str(claim.metadata.uid),
            made_by=annotations.get(WORKSPACE_CREATION_RESERVATION_ANNOTATION),
        )

    async def another_claim(self, owner: WorkspaceOwner) -> str | None:
        """The UID of the claim that has the owner's name but is not its own,
        as after a restore from a backup. None without one, and when the
        cluster does not say."""

        if not self._k8s_available:
            return None
        try:
            claim_uid, foreign = await self._claim_by_name(owner)
        except Exception as error:
            logger.info(
                "The claim of %s %s could not be read: %s",
                owner.kind,
                owner.id,
                type(error).__name__,
            )
            return None
        return claim_uid if foreign else None

    async def _claim_by_name(self, owner: WorkspaceOwner) -> tuple[str | None, bool]:
        """The UID of the volume claim that has the owner's name, and whether
        it is another one than the owner's (:meth:`_claim_is_foreign`). It is
        the owner's as well when no record names the claim of the owner's Pod,
        and that Pod is there and mounts it. Raises when the cluster does not
        say."""

        name = _pvc_name_for(owner)
        try:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=name,
                namespace=self._namespace,
            )
        except Exception as error:
            if getattr(error, "status", None) != 404:
                raise
            return None, False
        claim_uid = str(claim.metadata.uid)
        if not await self._claim_is_foreign(owner, claim):
            return claim_uid, False
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as error:
            if getattr(error, "status", None) != 404:
                raise
            return claim_uid, True
        pod_uid = self._require_workspace_pod_owner(
            pod, owner=owner, allow_owner_unlabeled=False, allow_terminating=True
        )
        kind = "thread" if owner.kind == "session" else "job"
        read_claim = getattr(self._db, f"get_{kind}_workspace_claim")
        return claim_uid, (
            self._workspace_pvc_name_from_pod(pod, owner=owner) != name
            or await read_claim(owner.id, runtime_incarnation=pod_uid) is not None
        )

    async def _arm_stateless_creation(
        self, owner: WorkspaceOwner, expected_uid: str, mode: str
    ) -> str | None:
        """Arm one unattempted creation that replaces exactly ``expected_uid``.

        The caller has proven what the old runtime is (terminal, or absent
        with a settled suspension). Returns the creation's canonical
        generation, or None when the database did not arm exactly that.
        """

        prepare_impl = getattr(
            type(self._db), "prepare_stateless_thread_workspace_creation", None
        )
        if not callable(prepare_impl):
            return None
        plan = await prepare_impl(
            self._db,
            owner.id,
            proposed_generation=str(uuid4()),
            mode=mode,
            expected_runtime_incarnation=expected_uid,
        )
        if (
            not isinstance(plan, dict)
            or plan.get("state") != "prepared"
            or not isinstance(plan.get("creation"), dict)
            or plan["creation"].get("attempted") is not False
        ):
            return None
        try:
            return _canonical_runtime_uuid(
                plan["creation"].get("generation"),
                label="stateless thread runtime generation",
            )
        except ValueError:
            return None

    async def finalize_stateless_workspace_recreation_deletion(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        expected_runtime_incarnation: str,
    ) -> bool:
        """Recover the DB edge after a proven-terminal delete reached 404."""

        if owner.kind != "session" or self._db is None:
            return False
        try:
            generation = _canonical_runtime_uuid(
                generation,
                label="stateless workspace creation generation",
            )
            expected_runtime_incarnation = _canonical_runtime_uuid(
                expected_runtime_incarnation,
                label="stateless workspace runtime incarnation",
            )
        except ValueError:
            return False
        if (
            await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
            )
            != "exact_absent"
        ):
            return False
        return await self._clear_prepared_terminal_workspace_runtime(
            owner,
            generation=generation,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )

    async def _delete_prepared_terminal_workspace_runtime(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        expected_runtime_incarnation: str,
    ) -> bool:
        """UID-delete and observe 404 before clearing durable runtime identity."""

        validate_impl = getattr(
            type(self._db),
            "validate_stateless_thread_workspace_creation_attempt",
            None,
        )
        valid_creation = bool(
            callable(validate_impl)
            and await validate_impl(
                self._db,
                owner.id,
                generation=generation,
                attempted=False,
                expected_runtime_incarnation=expected_runtime_incarnation,
            )
        )
        if not valid_creation:
            replay_authority = (
                await self._managed_repository_process_zero_replay_authority(
                    owner,
                    scope="workspace_container",
                    runtime_incarnation=expected_runtime_incarnation,
                )
            )
            if replay_authority != "stale":
                return False
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as exc:
                return getattr(exc, "status", None) == 404
            return False
        # The typed cleanup reconciler owns every external mutation and checks
        # the exact claim immediately before Pod/finalizer/seed operations.
        # Keeping terminal recreation on that one path prevents a second,
        # subtly weaker delete protocol from bypassing migration 0197.
        return await self._clear_prepared_terminal_workspace_runtime(
            owner,
            generation=generation,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )

    @staticmethod
    def _has_stateless_process_zero_finalizer(pod: Any) -> bool:
        finalizers = getattr(getattr(pod, "metadata", None), "finalizers", None)
        return isinstance(finalizers, (list, tuple)) and (
            STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER in finalizers
        )

    async def _wait_for_exact_workspace_pod_terminal(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        timeout: float,
    ) -> bool:
        """Wait for positive process-zero evidence on one retained Pod UID."""

        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            authority = await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
            )
            if authority == "exact_terminal":
                return True
            if authority in {"exact_absent", "replacement"}:
                return False
            await asyncio.sleep(1)
        return False

    async def release_stateless_workspace_process_zero_finalizer(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        _mutation_guard_held: bool = False,
    ) -> bool:
        """Release the workspace finalizer after exact terminal proof.

        The public name is retained for compatibility with the original
        stateless-only lifecycle owner.  New pinned job/session workspace and
        IDE Pods use the same exact-UID protocol through the private helper.
        """

        return await self._release_process_zero_finalizer(
            owner,
            pod_name=owner.pod_name,
            expected_runtime_incarnation=expected_runtime_incarnation,
            scope="workspace_container",
            _mutation_guard_held=_mutation_guard_held,
        )

    async def _release_process_zero_finalizer(
        self,
        owner: WorkspaceOwner,
        *,
        pod_name: str,
        expected_runtime_incarnation: str,
        scope: str,
        expected_component: str | None = None,
        admission_source: Literal["automatic", "explicit"] = "explicit",
        _mutation_guard_held: bool = False,
    ) -> bool:
        """Remove only our finalizer after exact terminal-container proof.

        The JSON Patch tests both immutable Pod UID and the selected finalizer
        slot.  A reordered list, a same-name replacement, API absence, or a
        non-terminal Pod is a retryable refusal rather than deletion authority.
        """

        if not self._k8s_available or self._db is None:
            return False
        if scope not in {"workspace_container", "ide"}:
            return False
        non_pinned = True
        if owner.kind == "session":
            lane_probe = getattr(
                type(self._db),
                "stateless_thread_workspace_creation_requires_authority",
                None,
            )
            if not callable(lane_probe):
                return False
            non_pinned = await lane_probe(self._db, owner.id)
            if non_pinned is None:
                return False
        if non_pinned and not _mutation_guard_held:
            async with self._workspace_mutation_guard(owner, scope=scope) as owned:
                if not owned:
                    return False
                return await self._release_process_zero_finalizer(
                    owner,
                    pod_name=pod_name,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    scope=scope,
                    expected_component=expected_component,
                    admission_source=admission_source,
                    _mutation_guard_held=True,
                )
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            observed = self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
                expected_pod_name=pod_name,
                expected_component=expected_component,
            )
            if observed != expected_runtime_incarnation:
                return False
            if not _pod_has_exact_process_zero(pod):
                return False
            recorded = await self._db.record_managed_repository_workspace_process_zero(
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                provisioner="k8s",
                runtime_incarnation=expected_runtime_incarnation,
            )
            if non_pinned and not recorded:
                record_orphan = getattr(
                    type(self._db),
                    "record_orphan_managed_repository_workspace_process_zero",
                    None,
                )
                if callable(record_orphan):
                    recorded = await record_orphan(
                        self._db,
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope=scope,
                        provisioner="k8s",
                        runtime_incarnation=expected_runtime_incarnation,
                    )
            if non_pinned and not recorded:
                record_stale = getattr(
                    type(self._db),
                    "record_stale_managed_repository_workspace_process_zero",
                    None,
                )
                if callable(record_stale):
                    recorded = await record_stale(
                        self._db,
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope=scope,
                        provisioner="k8s",
                        runtime_incarnation=expected_runtime_incarnation,
                    )
            if not recorded:
                return False

            captured: dict[str, Any] | None = None
            if non_pinned and scope == "workspace_container":
                read_intent = getattr(
                    type(self._db),
                    "get_managed_repository_workspace_cleanup_intent",
                    None,
                )
                intent = (
                    await read_intent(
                        self._db,
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope=scope,
                        runtime_incarnation=expected_runtime_incarnation,
                    )
                    if callable(read_intent)
                    else None
                )
                target = (
                    str(intent.get("target_disposition"))
                    if isinstance(intent, dict)
                    and intent.get("target_disposition") in {"deleted", "suspended"}
                    else "deleted"
                )
                reclaim = bool(
                    isinstance(intent, dict)
                    and intent.get("reclaim_shared_resources") is True
                )
                captured = await self.prepare_workspace_cleanup_intent(
                    owner,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    target_disposition=target,
                    reclaim_shared_resources=reclaim,
                    suspended_at=(
                        intent.get("suspended_at")
                        if isinstance(intent, dict)
                        and isinstance(intent.get("suspended_at"), str)
                        else None
                    ),
                    admission_source=admission_source,
                    _mutation_guard_held=True,
                )
                if captured is None:
                    captured = await self.prepare_workspace_cleanup_intent(
                        owner,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                        target_disposition="deleted",
                        reclaim_shared_resources=False,
                        allow_stale_predecessor=True,
                        admission_source=admission_source,
                        _mutation_guard_held=True,
                    )
                if captured is None:
                    captured = await self.prepare_workspace_cleanup_intent(
                        owner,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                        target_disposition="deleted",
                        reclaim_shared_resources=False,
                        allow_orphan=True,
                        admission_source=admission_source,
                        _mutation_guard_held=True,
                    )
            elif non_pinned:
                captured = await self.prepare_ide_cleanup_intent(
                    owner.id,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    target_disposition="expired",
                    admission_source=admission_source,
                )
                if captured is None:
                    captured = await self.prepare_ide_cleanup_intent(
                        owner.id,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                        target_disposition="expired",
                        allow_stale_predecessor=True,
                        admission_source=admission_source,
                    )
                if captured is None:
                    captured = await self.prepare_ide_cleanup_intent(
                        owner.id,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                        target_disposition="expired",
                        allow_orphan=True,
                        admission_source=admission_source,
                    )
            if non_pinned and (
                not isinstance(captured, dict)
                or captured.get("resources_captured_at") is None
            ):
                return False
            # Preserve the original stateless convenience receipt used to
            # settle a committed finalizer-patch whose response is lost.  A
            # pinned session simply declines this optional second projection.
            if owner.kind == "session" and scope == "workspace_container":
                record_terminal = getattr(
                    type(self._db),
                    "record_stateless_thread_workspace_process_zero",
                    None,
                )
                if callable(record_terminal):
                    await record_terminal(
                        self._db,
                        owner.id,
                        runtime_incarnation=expected_runtime_incarnation,
                    )
            finalizers = getattr(getattr(pod, "metadata", None), "finalizers", None)
            if finalizers is None:
                return True
            if not isinstance(finalizers, (list, tuple)):
                return False
            matching = [
                index
                for index, value in enumerate(finalizers)
                if value == STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER
            ]
            if not matching:
                return True
            if len(matching) != 1:
                return False
            if non_pinned:
                claimant = str(captured.get("claimed_by") or "")
                if not claimant or not await self._cleanup_claim_is_current(
                    captured,
                    claimant=claimant,
                ):
                    return False
            index = matching[0]
            patch = [
                {
                    "op": "test",
                    "path": "/metadata/uid",
                    "value": expected_runtime_incarnation,
                },
                {
                    "op": "test",
                    "path": f"/metadata/finalizers/{index}",
                    "value": STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER,
                },
                {
                    "op": "remove",
                    "path": f"/metadata/finalizers/{index}",
                },
            ]
            if non_pinned:
                await self._bounded_kubernetes_mutation(
                    self._core_api.patch_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                    body=patch,
                )
            else:
                await self._bounded_kubernetes_call(
                    self._core_api.patch_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                    body=patch,
                )
            return True
        except Exception as exc:
            if getattr(exc, "status", None) != 404:
                logger.warning(
                    "SRW could not let go of the stopped Pod %s of %s %s: %r",
                    pod_name,
                    owner.kind,
                    owner.id,
                    exc,
                )
            return False

    async def _wait_for_exact_workspace_pod_absent(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        timeout: float,
    ) -> bool:
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as exc:
                if getattr(exc, "status", None) == 404:
                    return True
                logger.warning(
                    "SRW could not check whether the deleted Pod of %s %s is gone: %r",
                    owner.kind,
                    owner.id,
                    exc,
                )
                return False
            observed = str(getattr(getattr(pod, "metadata", None), "uid", "") or "")
            if observed != expected_runtime_incarnation:
                return False
            await asyncio.sleep(1)
        return False

    async def _clear_prepared_terminal_workspace_runtime(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        expected_runtime_incarnation: str,
    ) -> bool:
        current = await self._db.get_thread(owner.id)
        workspace = thread_metadata_object(current).get("workspace_container") or {}
        marker = workspace.get(WORKSPACE_RUNTIME_CREATION_KEY) or {}
        if isinstance(marker, Mapping) and marker.get("mode") == "restore":
            # A settled suspended predecessor cannot re-enter retirement. Its
            # exact process-zero/suspension receipt authorizes only clearing A.
            async with self._workspace_mutation_guard(
                owner, scope="workspace_container"
            ) as owned:
                if (
                    not owned
                    or await self.workspace_pod_authority(
                        owner, expected_runtime_incarnation=expected_runtime_incarnation
                    )
                    != "exact_absent"
                ):
                    return False
                return await self._db.clear_stateless_thread_workspace_runtime_for_recreation(
                    owner.id,
                    generation=generation,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                )
        prepared = await self.prepare_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            target_disposition="deleted",
            reclaim_shared_resources=False,
            admission_source="explicit",
        )
        if not isinstance(prepared, dict):
            return False
        cleanup = await self.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            intent_generation=int(prepared["intent_generation"]),
        )
        if not cleanup.settled:
            return False
        clear_impl = getattr(
            type(self._db),
            "clear_stateless_thread_workspace_runtime_for_recreation",
            None,
        )
        if not callable(clear_impl) or not await clear_impl(
            self._db,
            owner.id,
            generation=generation,
            expected_runtime_incarnation=expected_runtime_incarnation,
        ):
            return False
        await workspace_metering.close_interval(self._db, owner)
        return True

    async def _continue_stateless_workspace_creation_reservation(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        expected_runtime_incarnation: str,
        expected_creation: SessionCreationCandidate | None = None,
        observation_check: SessionCreationObservationBudget | None = None,
    ) -> bool:
        """Resume only the creation row already bound to the caller's exact UID."""

        async with self._workspace_mutation_guard(
            owner, scope="workspace_container", wait=expected_creation is None
        ) as owned:
            if not owned:
                return False
            if expected_creation is not None and (
                expected_creation.thread_id != owner.id
                or expected_creation.lane != "stateless"
                or expected_creation.namespace != self._namespace
                or not await self._db.current_session_creation_candidate_is_exact(
                    expected_creation
                )
            ):
                return False
            await self._session_observation_checkpoint(
                owner, generation, observation_check
            )
            validate = getattr(
                type(self._db),
                "validate_stateless_thread_workspace_creation_attempt",
                None,
            )
            if not callable(validate) or not await validate(
                self._db,
                owner.id,
                generation=generation,
                attempted=True,
                expected_runtime_incarnation=expected_runtime_incarnation,
            ):
                return False
            current = await self._db.get_thread(owner.id)
            metadata = current.get("metadata") if current else None
            if isinstance(metadata, str):
                metadata = json.loads(metadata)
            workspace = (metadata or {}).get("workspace_container") or {}
            operation_kind = (workspace.get("_runtime_creation") or {}).get("mode")
            if operation_kind not in {"create", "restore"}:
                return False
            captured = await self.get_current_workspace_creation_result(
                owner, operation_kind=operation_kind
            )
            if (
                not isinstance(captured, dict)
                or str(captured.get("thread_runtime_generation") or "") != generation
                or str(captured.get("runtime_incarnation") or "")
                != expected_runtime_incarnation
                or captured.get("phase") != "runtime_bound"
                or captured.get("settled_at") is not None
                or captured.get("cancel_requested_at") is not None
            ):
                return False
            # The guard prevents retirement or a successor from changing the
            # captured row between this read and same-row lease reacquisition.
            # Preserve restore's suspension-derived claimant and manifest too.
            reservation = await self._db.reserve_managed_repository_workspace_creation(
                owner.id,
                owner_kind="thread",
                scope="workspace_container",
                claimant=str(captured["claimed_by"]),
                lease_seconds=1800,
                operation_kind=operation_kind,
                desired_manifest_digest=str(captured["desired_manifest_digest"]),
                **(
                    {
                        "expected_existing_reservation_id": expected_creation.source_id,
                        "expected_existing_claim_token": expected_creation.claim_token,
                    }
                    if expected_creation is not None
                    else {}
                ),
            )
            if (
                not isinstance(reservation, dict)
                or reservation.get("id") != captured["id"]
                or reservation.get("reservation_generation")
                != captured["reservation_generation"]
                or str(reservation.get("runtime_incarnation") or "")
                != expected_runtime_incarnation
                or not await self._start_workspace_creation_reservation(
                    owner, reservation, scope="workspace_container"
                )
            ):
                return False
            if not await self.continue_stateless_workspace_creation(
                owner,
                generation=generation,
                expected_runtime_incarnation=expected_runtime_incarnation,
                _creation_reservation=reservation,
                expected_creation=expected_creation,
                observation_check=observation_check,
            ):
                return False
            return await self._stateless_workspace_creation_is_settled(
                owner, generation=generation, reservation=reservation
            )

    async def _stateless_workspace_creation_is_settled(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        reservation: dict[str, Any],
    ) -> bool:
        """Verify atomic endpoint publication's receipt while the caller holds the mutation guard.

        This is deliberately read-only: a failed/lost verification cannot undo
        a committed Ready publication or settle a historical markerless row.
        """

        current = await self._db.get_thread(owner.id)
        workspace = thread_metadata_object(current).get("workspace_container")
        if (
            owner.kind != "session"
            or not isinstance(current, Mapping)
            or current.get("execution_lane") != "stateless"
            or current.get("status") == "ended"
            or str(current.get("runtime_generation") or "") != generation
            or not isinstance(workspace, Mapping)
            or WORKSPACE_RUNTIME_CREATION_KEY in workspace
            or workspace.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
            != str(reservation.get("runtime_incarnation") or "")
            or workspace.get(WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY)
            != str(reservation["id"])
            or workspace.get(WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY)
            != str(reservation["claim_token"])
            or reservation.get("operation_kind") not in {"create", "restore"}
        ):
            return False
        settled = await self.get_current_workspace_creation_result(
            owner, operation_kind=reservation["operation_kind"]
        )
        restore_debt = workspace.get("_snapshot_restore_required", False)
        if reservation["operation_kind"] == "restore":
            publication_matches = isinstance(settled, dict) and (
                (
                    workspace.get("status") == "restoring"
                    and restore_debt is True
                    and settled.get("restore_work_completed_at") is None
                )
                or (
                    workspace.get("status") == "ready"
                    and restore_debt is False
                    and settled.get("restore_work_completed_at") is not None
                    and settled.get("restore_work_result_kind") == "ready"
                )
            )
        else:
            publication_matches = (
                workspace.get("status") == "ready" and restore_debt is False
            )
        return bool(
            publication_matches
            and isinstance(settled, dict)
            and settled.get("owner_kind") == "thread"
            and str(settled.get("owner_id") or "") == owner.id
            and settled.get("scope") == "workspace_container"
            and str(settled.get("thread_runtime_generation") or "") == generation
            and settled.get("phase") == "settled"
            and settled.get("result_kind") == "settled"
            and settled.get("settled_at") is not None
            and settled.get("cancel_requested_at") is None
            and all(
                settled.get(key) is not None
                and str(settled[key]) == str(reservation.get(key))
                for key in (
                    "id",
                    "reservation_generation",
                    "claim_token",
                    "claimed_by",
                    "operation_kind",
                    "desired_manifest_digest",
                    "runtime_incarnation",
                )
            )
        )

    async def continue_stateless_workspace_creation(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        expected_runtime_incarnation: str | None,
        cpu: str = "500m",
        memory: str = "1Gi",
        cpu_limit: str = "2000m",
        memory_limit: str = "4Gi",
        image: Optional[str] = None,
        _creation_reservation: dict[str, Any] | None = None,
        expected_creation: SessionCreationCandidate | None = None,
        observation_check: SessionCreationObservationBudget | None = None,
    ) -> bool:
        """Resume one attempted create without ever issuing create-by-name."""

        del cpu_limit, memory_limit, image
        if owner.kind != "session" or not self._k8s_available or self._db is None:
            return False
        try:
            generation = _canonical_runtime_uuid(
                generation,
                label="stateless workspace creation generation",
            )
            expected_runtime = (
                _canonical_runtime_uuid(
                    expected_runtime_incarnation,
                    label="stateless workspace runtime incarnation",
                )
                if expected_runtime_incarnation is not None
                else None
            )
        except ValueError:
            return False
        if not isinstance(_creation_reservation, dict):
            if expected_runtime is None:
                return False
            return await self._continue_stateless_workspace_creation_reservation(
                owner,
                generation=generation,
                expected_runtime_incarnation=expected_runtime,
                expected_creation=expected_creation,
                observation_check=observation_check,
            )
        validate_impl = getattr(
            type(self._db),
            "validate_stateless_thread_workspace_creation_attempt",
            None,
        )
        if not callable(validate_impl) or not await validate_impl(
            self._db,
            owner.id,
            generation=generation,
            attempted=True,
            expected_runtime_incarnation=expected_runtime,
        ):
            return False
        try:
            network_tier = await self._resolve_network_tier(
                owner.id,
                kind=owner.network_tier_kind,
            )
            pod = await self._read_stateless_creation_pod(
                owner,
                generation=generation,
                expected_runtime_incarnation=expected_runtime,
                expected_network_tier=network_tier,
                expected_pvc_name=_UNSPECIFIED_RESOURCE_BINDING,
                expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
                allow_terminal_observation=(
                    expected_creation is not None
                    and expected_creation.route == "initial"
                    and _creation_reservation.get("startup_protocol_version") == 1
                ),
            )
            if pod is None:
                # Once attempted, Kubernetes absence is an absorbing safe hold:
                # the original API call might have reached a partitioned node.
                return False
            if _pod_has_exact_process_zero(pod):
                # A failed initial Pod cannot publish an endpoint. Observe its
                # frozen startup clock on this exact source without entering
                # adoption, resource writes, SSH, or replacement creation.
                if (
                    expected_creation is None
                    or expected_creation.route != "initial"
                    or _creation_reservation.get("startup_protocol_version") != 1
                    or _creation_reservation.get("startup_state") != "starting"
                    or _creation_reservation.get("startup_first_ready_at") is not None
                    or _creation_reservation.get("claim_token")
                    != expected_creation.claim_token
                    or not _pod_stopped_before_first_ready(pod)
                ):
                    return False
                pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
                seed_name = self._require_stateless_pod_storage_binding(
                    pod,
                    owner=owner,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
                )
                if (pvc_name is None) != (expected_creation.pvc_uid is None) or (
                    seed_name is None
                ) != (expected_creation.seed_configmap_uid is None):
                    return False
                if pvc_name is not None:
                    claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    if (
                        self._require_stateless_pvc_identity(
                            claim,
                            owner=owner,
                            pvc_name=pvc_name,
                            allow_any_storage_class=True,
                        )
                        != expected_creation.pvc_uid
                    ):
                        return False
                    service = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_service,
                        name=owner.pod_name,
                        namespace=self._namespace,
                    )
                    if (
                        self._require_stateless_service_identity(service, owner=owner)
                        != expected_creation.service_uid
                    ):
                        return False
                elif expected_creation.service_uid is not None:
                    return False
                if seed_name is not None:
                    seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=seed_name,
                        namespace=self._namespace,
                    )
                    if (
                        self._require_stateless_seed_configmap_identity(
                            seed,
                            owner=owner,
                            generation=generation,
                            pod_name=owner.pod_name,
                            creation_reservation_id=str(_creation_reservation["id"]),
                        )
                        != expected_creation.seed_configmap_uid
                    ):
                        return False
                self._require_workspace_creation_reservation_annotation(
                    pod, reservation_id=str(_creation_reservation["id"])
                )
                if not await self._workspace_creation_reservation_is_current(
                    owner, _creation_reservation, scope="workspace_container"
                ):
                    return False
                await self._observe_container_startup_stage(
                    owner.pod_name,
                    owner=owner,
                    reservation=_creation_reservation,
                    expected_runtime_incarnation=expected_runtime,
                    expected_creation_generation=generation,
                    expected_network_tier=network_tier,
                    expected_pvc_name=pvc_name,
                    expected_seed_configmap=seed_name,
                    timeout=self._reattach_ready_timeout if pvc_name else 120,
                    pull_image=None,  # A terminated container was pulled.
                    observation_check=observation_check,
                    authority_check=lambda: self._session_observation_checkpoint(
                        owner, generation
                    ),
                    terminal_observation_only=True,
                )
                return False
            runtime_incarnation = self._require_stateless_pod_identity(
                pod,
                owner=owner,
                generation=generation,
                expected_runtime_incarnation=expected_runtime,
                expected_network_tier=network_tier,
                expected_pvc_name=_UNSPECIFIED_RESOURCE_BINDING,
                expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
            )
            self._require_workspace_creation_reservation_annotation(
                pod,
                reservation_id=str(_creation_reservation["id"]),
            )
            if not await self._authorize_workspace_creation_runtime(
                owner,
                _creation_reservation,
                scope="workspace_container",
                runtime_incarnation=runtime_incarnation,
            ):
                return False
            pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
            actual_cpu, actual_memory = self._workspace_resource_requests_from_pod(pod)
            pvc_uid: str | None = None
            pvc_storage_class: str | None = None
            if pvc_name is not None:
                claim = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                pvc_uid = self._require_stateless_pvc_identity(
                    claim,
                    owner=owner,
                    pvc_name=pvc_name,
                    allow_any_storage_class=True,
                )
                pvc_storage_class = str(
                    getattr(getattr(claim, "spec", None), "storage_class_name", "")
                    or ""
                )
            if expected_creation is not None and (
                pvc_uid != expected_creation.pvc_uid
                or runtime_incarnation != expected_creation.pod_uid
            ):
                return False
            seed_configmap = self._require_stateless_pod_storage_binding(
                pod,
                owner=owner,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
            )
            if expected_creation is not None:
                if (seed_configmap is None) != (
                    expected_creation.seed_configmap_uid is None
                ):
                    return False
                if seed_configmap is not None:
                    seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=seed_configmap,
                        namespace=self._namespace,
                    )
                    if (
                        self._require_stateless_seed_configmap_identity(
                            seed,
                            owner=owner,
                            generation=generation,
                            pod_name=owner.pod_name,
                            creation_reservation_id=str(_creation_reservation["id"]),
                        )
                        != expected_creation.seed_configmap_uid
                    ):
                        return False
                    if expected_creation.route == "retained_create":
                        # This route observes only already-bound resources.
                        # A missing or ambiguous controller is not authority
                        # to mutate the seed ConfigMap into compliance.
                        if (
                            self._exact_seed_configmap_pod_owner_reference(
                                seed,
                                pod_name=owner.pod_name,
                                runtime_incarnation=runtime_incarnation,
                            )
                            is None
                        ):
                            return False
            publish_impl = getattr(
                type(self._db),
                "publish_stateless_thread_workspace_runtime",
                None,
            )
            if not callable(publish_impl) or not await publish_impl(
                self._db,
                owner.id,
                generation=generation,
                runtime_incarnation=runtime_incarnation,
                pod_name=owner.pod_name,
                namespace=self._namespace,
                creation_reservation_id=str(_creation_reservation["id"]),
                creation_claim_token=int(_creation_reservation["claim_token"]),
            ):
                return False

            if not await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="workspace_container",
            ):
                return False
            if (
                expected_creation is None
                or expected_creation.route != "retained_create"
            ):
                if (
                    await self._adopt_configmap(
                        seed_configmap,
                        pod,
                        expected_owner=owner,
                        expected_creation_generation=generation,
                        creation_reservation_id=str(_creation_reservation["id"]),
                        expected_configmap_uid=(
                            expected_creation.seed_configmap_uid
                            if expected_creation
                            else None
                        ),
                        mutation_authority=lambda: self._workspace_creation_reservation_is_current(
                            owner,
                            _creation_reservation,
                            scope="workspace_container",
                        ),
                    )
                    is not True
                ):
                    return False
            # A Pod created with the in-pod plane before a crash: its objects
            # and its plan record, before it can be published Ready.
            if not await self._settle_cloud_mount_plan(owner, pod, runtime_incarnation):
                return False

            if pvc_name:
                if expected_creation is None and (
                    not await self._workspace_creation_reservation_is_current(
                        owner,
                        _creation_reservation,
                        scope="workspace_container",
                    )
                    or not await self._begin_workspace_creation_effect(
                        owner,
                        _creation_reservation,
                        scope="workspace_container",
                        resource_kind="service",
                    )
                    or not await self._create_service(
                        owner,
                        require_exact_owner=True,
                        creation_reservation_id=str(_creation_reservation["id"]),
                        mutation_authority=lambda: self._workspace_creation_reservation_is_current(
                            owner,
                            _creation_reservation,
                            scope="workspace_container",
                        ),
                    )
                ):
                    return False
                reservation_service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                reservation_service_uid = self._require_stateless_service_identity(
                    reservation_service, owner=owner
                )
                if (
                    expected_creation is not None
                    and reservation_service_uid != expected_creation.service_uid
                ):
                    return False
                if not await self._record_workspace_creation_resource(
                    owner,
                    _creation_reservation,
                    scope="workspace_container",
                    resource_kind="service",
                    resource_uid=reservation_service_uid,
                ):
                    return False
            if not await self._record_workspace_creation_resources(
                owner,
                _creation_reservation,
                scope="workspace_container",
                runtime_incarnation=runtime_incarnation,
                pod_name=owner.pod_name,
                seed_configmap=seed_configmap,
                pvc_name=pvc_name,
            ):
                return False
            await workspace_metering.open_interval(
                self._db,
                owner,
                tier="sandbox",
                cpu=actual_cpu,
                memory=actual_memory,
            )
            ready_timeout = self._reattach_ready_timeout if pvc_name else 120
            settings = SandboxSettings()
            if callable(getattr(type(self._db), "fetchrow", None)):
                settings = await resolve_sandbox_settings(
                    self._db, owner.kind, owner.id
                )
            pod_ip = await self._wait_for_ready(
                owner.pod_name,
                timeout=ready_timeout,
                expected_owner=owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_creation_generation=generation,
                expected_network_tier=network_tier,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=seed_configmap,
                pull_image=(
                    settings.image if settings.image != self._workspace_image else None
                ),
                pull_started_at=getattr(pod.metadata, "creation_timestamp", None),
                **(
                    {"readiness_started_at": self._background_pod_clock(pod)}
                    if expected_creation is not None
                    and _creation_reservation.get("startup_protocol_version") != 1
                    and not startup_stage_activation_enabled()
                    else {}
                ),
                authority_check=lambda: self._session_observation_checkpoint(
                    owner, generation
                ),
                observation_check=observation_check,
                startup_reservation=(
                    _creation_reservation
                    if _creation_reservation.get("operation_kind") == "create"
                    else None
                ),
                **(
                    {"retained_creation": expected_creation}
                    if expected_creation is not None
                    and expected_creation.route == "retained_create"
                    else {}
                ),
            )
            if not pod_ip:
                return True
            (
                backing_id,
                fingerprint,
                trusted_runtime,
            ) = await self._trusted_pod_ssh_identity(
                owner.pod_name,
                pvc_name=pvc_name,
                expected_owner=owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_creation_generation=generation,
                expected_network_tier=network_tier,
                expected_seed_configmap=seed_configmap,
                expected_pvc_uid=pvc_uid,
                expected_pvc_storage_class=pvc_storage_class,
                **(
                    {"retained_creation": expected_creation}
                    if expected_creation is not None
                    and expected_creation.route == "retained_create"
                    else {}
                ),
            )
            complete_impl = getattr(
                type(self._db),
                "complete_stateless_thread_workspace_creation",
                None,
            )
            completed = (
                await complete_impl(
                    self._db,
                    owner.id,
                    generation=generation,
                    runtime_incarnation=trusted_runtime,
                    backing_id=backing_id,
                    ssh_host_key_fingerprint=fingerprint,
                    pod_ip=pod_ip,
                    port=30022,
                    creation_reservation_id=str(_creation_reservation["id"]),
                    creation_claim_token=int(_creation_reservation["claim_token"]),
                    host=self._workspace_dns(owner) if pvc_name else None,
                )
                if callable(complete_impl)
                else None
            )
            if not completed:
                return False
            logger.info(
                "Stateless workspace create continued to Ready: %s (%s)",
                owner.pod_name,
                owner.id,
            )
            # Phase-B seeding is intentionally skipped for stateless sessions:
            # its legacy SFTP task is name-based, unpinned, and detached from
            # lifecycle authority. Pinned/job behavior remains unchanged.
            return True
        except SessionWorkspaceObservationYielded:
            raise
        except (WorkspaceRuntimeAuthorityError, WorkspaceSSHAuthenticationError):
            return False
        except Exception:
            logger.exception(
                "Failed to continue exact stateless workspace %s", owner.id
            )
            return False

    async def _read_stateless_creation_pod(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        expected_runtime_incarnation: str | None,
        expected_network_tier: str,
        expected_pvc_name: str | None,
        expected_seed_configmap: str | None | object,
        allow_terminal_observation: bool = False,
    ) -> Any | None:
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return None
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod authority probe failed"
            ) from exc
        self._require_stateless_pod_identity(
            pod,
            owner=owner,
            generation=generation,
            expected_runtime_incarnation=expected_runtime_incarnation,
            expected_network_tier=expected_network_tier,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
        )
        seed_configmap = self._require_stateless_pod_storage_binding(
            pod,
            owner=owner,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
        )
        if seed_configmap is not None:
            try:
                configmap = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_configmap,
                    namespace=self._namespace,
                )
                self._require_stateless_seed_configmap_identity(
                    configmap,
                    owner=owner,
                    generation=generation,
                )
            except Exception as error:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace seed ConfigMap authority changed"
                ) from error
        if _pod_has_exact_process_zero(pod) and not allow_terminal_observation:
            raise WorkspaceRuntimeAuthorityError("authorized workspace Pod is terminal")
        return pod

    async def _create_stateless_pod_once(
        self,
        owner: WorkspaceOwner,
        pod_manifest: dict,
        *,
        generation: str,
        expected_network_tier: str,
        expected_pvc_name: str | None,
        expected_seed_configmap: str | None,
        mutation_authority: Callable[[], Awaitable[bool]] | None = None,
    ) -> Any | None:
        """Issue the one authorized create, adopting only its exact response."""

        try:
            if mutation_authority is not None and not await mutation_authority():
                raise WorkspaceRuntimeAuthorityError(
                    "workspace creation authority expired before stateless Pod create"
                )
            pod = await self._bounded_kubernetes_mutation(
                self._core_api.create_namespaced_pod,
                namespace=self._namespace,
                body=pod_manifest,
            )
        except Exception as exc:
            if getattr(exc, "status", None) != 409:
                raise
            # A client-side retry may surface 409 after the original create
            # reached the apiserver.  Adopt only the exact annotated object;
            # never wait out or replace an unrelated deterministic-name Pod.
            return await self._read_stateless_creation_pod(
                owner,
                generation=generation,
                expected_runtime_incarnation=None,
                expected_network_tier=expected_network_tier,
                expected_pvc_name=expected_pvc_name,
                expected_seed_configmap=expected_seed_configmap,
            )
        if pod is None:
            # Some Kubernetes mocks/clients omit the response body. Re-read the
            # object, still under the exact annotation/owner fence.
            return await self._read_stateless_creation_pod(
                owner,
                generation=generation,
                expected_runtime_incarnation=None,
                expected_network_tier=expected_network_tier,
                expected_pvc_name=expected_pvc_name,
                expected_seed_configmap=expected_seed_configmap,
            )
        self._require_stateless_pod_identity(
            pod,
            owner=owner,
            generation=generation,
            expected_network_tier=expected_network_tier,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
        )
        return pod

    def _require_stateless_pod_identity(
        self,
        pod: Any,
        *,
        owner: WorkspaceOwner,
        generation: str,
        expected_runtime_incarnation: str | None = None,
        expected_network_tier: str | None = None,
        expected_pvc_name: str | None | object = _UNSPECIFIED_RESOURCE_BINDING,
        expected_seed_configmap: str | None | object = (_UNSPECIFIED_RESOURCE_BINDING),
    ) -> str:
        metadata = getattr(pod, "metadata", None)
        labels = getattr(metadata, "labels", None)
        annotations = getattr(metadata, "annotations", None)
        opposite_owner_label = (
            "srw/job-id" if owner.kind == "session" else "srw/thread-id"
        )
        if not isinstance(labels, dict) or not isinstance(annotations, dict):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod identity metadata is malformed"
            )
        if (
            str(getattr(metadata, "name", "") or "") != owner.pod_name
            or str(getattr(metadata, "namespace", "") or "") != self._namespace
            or labels.get(owner.label_key) != owner.id
            or labels.get("app") != "srw-workspace"
            or labels.get("srw/component") != owner.component_label
            or labels.get("srw.io/component") != "agent-workspace"
            or WORKSPACE_PROVISION_FENCE_LABEL in labels
            or opposite_owner_label in labels
            or (
                expected_network_tier is not None
                and labels.get("srw.io/network-tier") != expected_network_tier
            )
            or annotations.get(WORKSPACE_RUNTIME_CREATION_ANNOTATION) != generation
            or getattr(metadata, "deletion_timestamp", None) is not None
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod owner or creation authority changed"
            )
        self._require_stateless_pod_storage_binding(
            pod,
            owner=owner,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
        )
        try:
            runtime_incarnation = _canonical_runtime_uuid(
                str(getattr(metadata, "uid", "") or ""),
                label="workspace Pod UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc
        if (
            expected_runtime_incarnation is not None
            and runtime_incarnation != expected_runtime_incarnation
        ):
            raise WorkspaceRuntimeAuthorityError("workspace Pod UID changed")
        return runtime_incarnation

    @staticmethod
    def _require_workspace_creation_reservation_annotation(
        pod: Any,
        *,
        reservation_id: str,
    ) -> None:
        """Require the exact durable creation reservation on an observed Pod."""

        try:
            expected = str(UUID(str(reservation_id)))
        except (TypeError, ValueError) as exc:
            raise WorkspaceRuntimeAuthorityError(
                "workspace creation reservation is malformed"
            ) from exc
        annotations = getattr(getattr(pod, "metadata", None), "annotations", None)
        if (
            not isinstance(annotations, dict)
            or annotations.get(WORKSPACE_CREATION_RESERVATION_ANNOTATION) != expected
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod creation reservation changed"
            )

    def _require_workspace_pod_owner(
        self,
        pod: Any,
        *,
        owner: WorkspaceOwner,
        allow_owner_unlabeled: bool,
        allow_terminating: bool = False,
        expected_network_tier: str | None = None,
        expected_pod_name: str | None = None,
        expected_component: str | None = None,
    ) -> str:
        """Fence deterministic-name Pod reuse/deletion across owner prefixes."""

        metadata = getattr(pod, "metadata", None)
        labels = getattr(metadata, "labels", None)
        observed_namespace = getattr(metadata, "namespace", None)
        if (
            str(getattr(metadata, "name", "") or "")
            != (expected_pod_name or owner.pod_name)
            or (
                isinstance(observed_namespace, str)
                and observed_namespace
                and observed_namespace != self._namespace
            )
            or (not allow_owner_unlabeled and observed_namespace != self._namespace)
            or (
                not allow_terminating
                and getattr(metadata, "deletion_timestamp", None) is not None
            )
        ):
            raise WorkspaceRuntimeAuthorityError("workspace Pod identity changed")
        if not isinstance(labels, dict):
            if labels is not None or not allow_owner_unlabeled:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod owner labels are malformed"
                )
        else:
            owner_labels_present = any(
                key in labels for key in ("srw/job-id", "srw/thread-id")
            )
            if not owner_labels_present:
                if not allow_owner_unlabeled:
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace Pod owner labels are missing"
                    )
            elif (
                labels.get(owner.label_key) != owner.id
                or ("srw/job-id" if owner.kind == "session" else "srw/thread-id")
                in labels
                or labels.get("app") != "srw-workspace"
                or labels.get("srw/component")
                != (expected_component or owner.component_label)
                or labels.get("srw.io/component") != "agent-workspace"
                or WORKSPACE_PROVISION_FENCE_LABEL in labels
                or (
                    expected_network_tier is not None
                    and labels.get("srw.io/network-tier") != expected_network_tier
                )
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod belongs to another owner"
                )
        try:
            return _canonical_runtime_uuid(
                str(getattr(metadata, "uid", "") or ""),
                label="workspace Pod UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc

    def _require_stateless_pod_storage_binding(
        self,
        pod: Any,
        *,
        owner: WorkspaceOwner,
        expected_pvc_name: str | None | object,
        expected_seed_configmap: str | None | object,
        expected_pod_name: str | None = None,
    ) -> str | None:
        spec = getattr(pod, "spec", None)
        volumes = getattr(spec, "volumes", None)
        containers = getattr(spec, "containers", None)
        if not isinstance(volumes, (list, tuple)) or not isinstance(
            containers, (list, tuple)
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod storage declaration is malformed"
            )
        workspace_volumes = [
            volume
            for volume in volumes
            if _resource_field(volume, "name") == "workspace-data"
        ]
        workspace_containers = [
            container
            for container in containers
            if _resource_field(container, "name") == "workspace"
        ]
        if len(workspace_volumes) != 1 or len(workspace_containers) != 1:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod storage identity changed"
            )
        workspace_volume = workspace_volumes[0]
        pvc_source = _resource_field(
            workspace_volume,
            "persistent_volume_claim",
            "persistentVolumeClaim",
        )
        empty_dir_source = _resource_field(
            workspace_volume,
            "empty_dir",
            "emptyDir",
        )
        if expected_pvc_name is _UNSPECIFIED_RESOURCE_BINDING:
            observed_claim_name = (
                _resource_field(pvc_source, "claim_name", "claimName")
                if pvc_source is not None
                else None
            )
            if (pvc_source is None) == (empty_dir_source is None) or (
                pvc_source is not None
                and (
                    observed_claim_name != _pvc_name_for(owner)
                    or _resource_field(pvc_source, "read_only", "readOnly")
                    not in {None, False}
                )
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod storage source changed"
                )
        else:
            if expected_pvc_name is None:
                if empty_dir_source is None or pvc_source is not None:
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace Pod emptyDir binding changed"
                    )
            elif (
                pvc_source is None
                or empty_dir_source is not None
                or _resource_field(pvc_source, "claim_name", "claimName")
                != expected_pvc_name
                or _resource_field(pvc_source, "read_only", "readOnly")
                not in {None, False}
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod PVC binding changed"
                )

        # Volume names are only aliases; the source is the storage authority.
        # Admission or a sidecar must not add a second name for the same PVC and
        # consume it outside the workspace container.
        observed_claim_name = (
            _resource_field(pvc_source, "claim_name", "claimName")
            if pvc_source is not None
            else None
        )
        workspace_source_names = {
            str(_resource_field(volume, "name") or "")
            for volume in volumes
            if observed_claim_name is not None
            and _resource_field(
                _resource_field(
                    volume,
                    "persistent_volume_claim",
                    "persistentVolumeClaim",
                ),
                "claim_name",
                "claimName",
            )
            == observed_claim_name
        }
        if observed_claim_name is not None and workspace_source_names != {
            "workspace-data"
        }:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod PVC source has an alias"
            )
        mounts = _resource_field(
            workspace_containers[0],
            "volume_mounts",
            "volumeMounts",
        )
        if not isinstance(mounts, (list, tuple)):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod volume mounts are malformed"
            )
        workspace_mounts = [
            mount
            for mount in mounts
            if _resource_field(mount, "name") == "workspace-data"
        ]
        if (
            len(workspace_mounts) != 1
            or _resource_field(workspace_mounts[0], "mount_path", "mountPath")
            != "/home/agent-host"
            or _resource_field(workspace_mounts[0], "sub_path", "subPath")
            not in {None, ""}
            or _resource_field(
                workspace_mounts[0],
                "sub_path_expr",
                "subPathExpr",
            )
            not in {None, ""}
            or _resource_field(workspace_mounts[0], "read_only", "readOnly")
            not in {None, False}
            or _resource_field(
                workspace_mounts[0],
                "mount_propagation",
                "mountPropagation",
            )
            is not None
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod workspace mount changed"
            )

        workspace_devices = (
            _resource_field(
                workspace_containers[0],
                "volume_devices",
                "volumeDevices",
            )
            or []
        )
        if not isinstance(workspace_devices, (list, tuple)) or any(
            _resource_field(device, "name") in workspace_source_names
            or _resource_field(device, "name") == "workspace-data"
            for device in workspace_devices
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod workspace volume device changed"
            )

        seed_volumes = [
            volume
            for volume in volumes
            if _resource_field(volume, "name") == "code-server-config"
        ]
        seed_mounts = [
            mount
            for mount in mounts
            if _resource_field(mount, "name") == "code-server-config"
        ]
        deterministic_seed_name = self._seed_configmap_name(
            expected_pod_name or owner.pod_name
        )
        seed_source_names = {
            str(_resource_field(volume, "name") or "")
            for volume in volumes
            if _resource_field(
                _resource_field(volume, "config_map", "configMap"),
                "name",
            )
            == deterministic_seed_name
        }
        if seed_source_names and seed_source_names != {"code-server-config"}:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod seed ConfigMap source has an alias"
            )
        sensitive_volume_names = {
            "workspace-data",
            "code-server-config",
            *workspace_source_names,
            *seed_source_names,
        }
        for container_field in (
            "containers",
            "init_containers",
            "ephemeral_containers",
        ):
            raw_containers = getattr(spec, container_field, None) or []
            if not isinstance(raw_containers, (list, tuple)):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod container declaration is malformed"
                )
            for container in raw_containers:
                if container is workspace_containers[0]:
                    continue
                for mount in (
                    _resource_field(
                        container,
                        "volume_mounts",
                        "volumeMounts",
                    )
                    or []
                ):
                    if _resource_field(mount, "name") in sensitive_volume_names:
                        raise WorkspaceRuntimeAuthorityError(
                            "workspace Pod storage has another consumer"
                        )
                for device in (
                    _resource_field(
                        container,
                        "volume_devices",
                        "volumeDevices",
                    )
                    or []
                ):
                    if _resource_field(device, "name") in sensitive_volume_names:
                        raise WorkspaceRuntimeAuthorityError(
                            "workspace Pod storage has another consumer"
                        )
        if not seed_volumes and not seed_mounts:
            if (
                expected_seed_configmap is not _UNSPECIFIED_RESOURCE_BINDING
                and expected_seed_configmap is not None
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod seed ConfigMap binding disappeared"
                )
            return None
        if len(seed_volumes) != 1 or len(seed_mounts) != 1:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod seed ConfigMap binding changed"
            )
        config_map_source = _resource_field(
            seed_volumes[0],
            "config_map",
            "configMap",
        )
        seed_name = _resource_field(config_map_source, "name")
        deterministic_name = deterministic_seed_name
        if (
            config_map_source is None
            or seed_name != deterministic_name
            or _resource_field(seed_mounts[0], "mount_path", "mountPath")
            != "/mnt/code-server-config"
            or _resource_field(seed_mounts[0], "read_only", "readOnly") is not True
            or _resource_field(seed_mounts[0], "sub_path", "subPath") not in {None, ""}
            or _resource_field(seed_mounts[0], "sub_path_expr", "subPathExpr")
            not in {None, ""}
            or (
                expected_seed_configmap is not _UNSPECIFIED_RESOURCE_BINDING
                and expected_seed_configmap != seed_name
            )
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod seed ConfigMap binding changed"
            )

        return str(seed_name)

    async def grow_job_workspace_volume(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
    ) -> WorkspaceVolumeGrowth:
        """Grow the exact runtime's full workspace PVC to the growth size.

        The Pod must still carry the reported runtime UID, so a replacement's
        volume is never touched; its storage plan names the claim. The JSON
        Patch tests the claim's UID, resourceVersion and current request, and
        records the old size in an annotation. The wait for the filesystem to
        show the new size is bounded: Longhorn grows a mounted volume online.
        A claim already at or above the size is left alone, unless that
        annotation says this growth put it there (a retried effect).
        knowledge-base/knowledge/issues/workspace_disk_full_pauses_job_as_transport_lost.md
        """
        if self._pvc_grow_size in {"", "0"}:
            return WorkspaceVolumeGrowth("unsupported", detail="volume growth is off")
        try:
            target = normalize_byte_quantity(
                self._pvc_grow_size, resource="storage"
            ).normalized_value
        except ValueError:
            return WorkspaceVolumeGrowth(
                "unsupported", detail="WORKSPACE_PVC_GROW_SIZE is invalid"
            )

        async def read_claim(name: str) -> Any:
            return await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=name,
                namespace=self._namespace,
            )

        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
            observed_uid = str(getattr(pod.metadata, "uid", "") or "").lower()
            if observed_uid != expected_runtime_incarnation.lower():
                return WorkspaceVolumeGrowth(
                    "unsupported", target, "the workspace Pod was replaced"
                )
            pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
            if pvc_name is None:
                return WorkspaceVolumeGrowth(
                    "unsupported", target, "the workspace has no volume to grow"
                )
            claim = await read_claim(pvc_name)
            self._require_stateless_pvc_identity(
                claim, owner=owner, pvc_name=pvc_name, allow_any_storage_class=True
            )
            requested_text = str(
                (getattr(claim.spec.resources, "requests", None) or {}).get(
                    "storage", ""
                )
            )
            requested = normalize_byte_quantity(
                requested_text, resource="storage"
            ).normalized_value
        except WorkspaceRuntimeAuthorityError as exc:
            return WorkspaceVolumeGrowth("unsupported", target, str(exc))
        except ValueError:
            return WorkspaceVolumeGrowth(
                "unsupported", target, "the volume's size is unreadable"
            )
        except Exception as exc:
            status = getattr(exc, "status", None)
            if status is None:
                raise
            return WorkspaceVolumeGrowth(
                "refused", target, f"reading the workspace failed (HTTP {status})"
            )

        annotations = dict(getattr(claim.metadata, "annotations", None) or {})
        if requested < target:
            annotation = {_PVC_GROWN_FROM_ANNOTATION: requested_text}
            patch: list[dict[str, Any]] = [
                {"op": "test", "path": "/metadata/uid", "value": claim.metadata.uid},
                {
                    "op": "test",
                    "path": "/metadata/resourceVersion",
                    "value": claim.metadata.resource_version,
                },
                {
                    "op": "test",
                    "path": "/spec/resources/requests/storage",
                    "value": requested_text,
                },
                (
                    {
                        "op": "add",
                        "path": "/metadata/annotations/"
                        + _PVC_GROWN_FROM_ANNOTATION.replace("/", "~1"),
                        "value": requested_text,
                    }
                    if annotations
                    else {
                        "op": "add",
                        "path": "/metadata/annotations",
                        "value": annotation,
                    }
                ),
                {
                    "op": "replace",
                    "path": "/spec/resources/requests/storage",
                    "value": self._pvc_grow_size,
                },
            ]
            try:
                await self._bounded_kubernetes_mutation(
                    self._core_api.patch_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                    body=patch,
                )
            except Exception as exc:
                status = getattr(exc, "status", None)
                if status is None:
                    raise
                reason = str(getattr(exc, "reason", "") or "")[:80]
                return WorkspaceVolumeGrowth(
                    "refused",
                    target,
                    f"the cluster refused it (HTTP {status}"
                    + (f" {reason}" if reason else "")
                    + ")",
                )
            logger.warning(
                "Workspace volume %s of %s %s was full: growing it from %s to %s",
                pvc_name,
                owner.kind,
                owner.id,
                requested_text,
                self._pvc_grow_size,
            )
        elif _PVC_GROWN_FROM_ANNOTATION not in annotations:
            return WorkspaceVolumeGrowth(
                "unsupported",
                target,
                f"the volume already requests {format_bytes(requested)}",
            )

        deadline = asyncio.get_running_loop().time() + self._pvc_grow_wait_seconds
        while True:
            try:
                claim = await read_claim(pvc_name)
                capacity_text = (getattr(claim.status, "capacity", None) or {}).get(
                    "storage"
                )
                capacity = (
                    normalize_byte_quantity(
                        capacity_text, resource="storage"
                    ).normalized_value
                    if capacity_text
                    else 0
                )
            except Exception as exc:
                if getattr(exc, "status", None) is None and not isinstance(
                    exc, ValueError
                ):
                    raise
                capacity = 0
            if capacity >= target:
                return WorkspaceVolumeGrowth("resized", target)
            if asyncio.get_running_loop().time() >= deadline:
                return WorkspaceVolumeGrowth("pending", target)
            await asyncio.sleep(_PVC_GROW_POLL_SECONDS)

    def _workspace_pvc_name_from_pod(
        self,
        pod: Any,
        *,
        owner: WorkspaceOwner,
    ) -> str | None:
        """Return an exact Pod's immutable storage plan after validating it."""

        self._require_stateless_pod_storage_binding(
            pod,
            owner=owner,
            expected_pvc_name=_UNSPECIFIED_RESOURCE_BINDING,
            expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
        )
        spec = getattr(pod, "spec", None)
        volumes = getattr(spec, "volumes", None) or []
        workspace_volume = next(
            volume
            for volume in volumes
            if _resource_field(volume, "name") == "workspace-data"
        )
        pvc_source = _resource_field(
            workspace_volume,
            "persistent_volume_claim",
            "persistentVolumeClaim",
        )
        if pvc_source is None:
            return None
        return str(_resource_field(pvc_source, "claim_name", "claimName"))

    def _workspace_resource_requests_from_pod(self, pod: Any) -> tuple[str, str]:
        containers = getattr(getattr(pod, "spec", None), "containers", None)
        if not isinstance(containers, (list, tuple)):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod resource declaration is malformed"
            )
        workspaces = [
            container
            for container in containers
            if _resource_field(container, "name") == "workspace"
        ]
        if len(workspaces) != 1:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod resource identity changed"
            )
        requests = _resource_field(
            _resource_field(workspaces[0], "resources"),
            "requests",
        )
        if not isinstance(requests, dict):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod resource requests are malformed"
            )
        cpu = requests.get("cpu")
        memory = requests.get("memory")
        if not all(
            isinstance(value, str) and value and "\x00" not in value
            for value in (cpu, memory)
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod resource requests are malformed"
            )
        return cpu, memory

    def _require_workspace_pod_connection_identity(
        self,
        pod: Any,
        *,
        owner: WorkspaceOwner,
        expected_runtime_incarnation: str,
        expected_creation_generation: str | None,
        expected_network_tier: str | None,
        expected_pvc_name: str | None | object,
        expected_seed_configmap: str | None | object,
        expected_pod_name: str | None = None,
        expected_component: str | None = None,
    ) -> str:
        if expected_creation_generation is not None:
            return self._require_stateless_pod_identity(
                pod,
                owner=owner,
                generation=expected_creation_generation,
                expected_runtime_incarnation=expected_runtime_incarnation,
                expected_network_tier=expected_network_tier,
                expected_pvc_name=expected_pvc_name,
                expected_seed_configmap=expected_seed_configmap,
            )
        observed_runtime = self._require_workspace_pod_owner(
            pod,
            owner=owner,
            allow_owner_unlabeled=False,
            expected_network_tier=expected_network_tier,
            expected_pod_name=expected_pod_name,
            expected_component=expected_component,
        )
        if observed_runtime != expected_runtime_incarnation:
            raise WorkspaceRuntimeAuthorityError("workspace Pod UID changed")
        self._require_stateless_pod_storage_binding(
            pod,
            owner=owner,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
            expected_pod_name=expected_pod_name,
        )
        return observed_runtime

    async def _managed_repository_process_zero_replay_authority(
        self,
        owner: WorkspaceOwner,
        *,
        scope: str,
        runtime_incarnation: str,
    ) -> str | None:
        """Classify one exact normal or stale Kubernetes process-zero receipt.

        A committed finalizer patch can lose its response and leave a later
        cleanup attempt observing only Pod 404. Normal receipts remain valid
        while the owner points at that runtime. Migration 0197 additionally
        permits an exact stale receipt while the locked owner points at a
        different, structurally valid Kubernetes runtime. Do not probe a
        dynamically fabricated stale method on test doubles: production
        fallback authority must be implemented on the database class itself.
        """

        if self._db is None or scope not in {"workspace_container", "ide"}:
            return None
        arguments = {
            "owner_kind": ("thread" if owner.kind == "session" else "job"),
            "scope": scope,
            "provisioner": "k8s",
            "runtime_incarnation": runtime_incarnation,
        }
        current = getattr(
            self._db,
            "managed_repository_workspace_process_zero_is_current",
            None,
        )
        if callable(current):
            current_result = current(owner.id, **arguments)
            if inspect.isawaitable(current_result) and await current_result:
                return "current"
        stale = getattr(
            type(self._db),
            "stale_managed_repository_workspace_process_zero_is_current",
            None,
        )
        if callable(stale):
            stale_result = stale(self._db, owner.id, **arguments)
            if inspect.isawaitable(stale_result) and await stale_result:
                return "stale"
        orphan = getattr(
            type(self._db),
            "orphan_managed_repository_workspace_process_zero_is_current",
            None,
        )
        if callable(orphan):
            orphan_result = orphan(self._db, owner.id, **arguments)
            if inspect.isawaitable(orphan_result) and await orphan_result:
                return "orphan"
        return None

    async def _managed_repository_process_zero_replay_is_current(
        self,
        owner: WorkspaceOwner,
        *,
        scope: str,
        runtime_incarnation: str,
    ) -> bool:
        return (
            await self._managed_repository_process_zero_replay_authority(
                owner,
                scope=scope,
                runtime_incarnation=runtime_incarnation,
            )
            is not None
        )

    async def _settle_current_workspace_context_after_process_zero(
        self,
        owner: WorkspaceOwner,
        *,
        runtime_incarnation: str,
    ) -> bool:
        """CAS the exact current runtime to deleted after process-zero proof."""

        settle_current = getattr(
            type(self._db),
            "settle_managed_repository_workspace_after_process_zero",
            None,
        )
        if not callable(settle_current):
            return False
        return bool(
            await settle_current(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                runtime_incarnation=runtime_incarnation,
            )
        )

    async def _workspace_process_zero_cleanup_state(
        self,
        owner: WorkspaceOwner,
        *,
        runtime_incarnation: str,
    ) -> (
        Literal["capture_pending", "current", "pending", "settled", "superseded"] | None
    ):
        """Read exact cleanup-fence state without accepting permissive mocks."""

        read_state = getattr(
            type(self._db),
            "managed_repository_workspace_process_zero_cleanup_state",
            None,
        )
        if not callable(read_state):
            return None
        state = await read_state(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            runtime_incarnation=runtime_incarnation,
        )
        return (
            state
            if state
            in {"capture_pending", "current", "pending", "settled", "superseded"}
            else None
        )

    def workspace_cleanup_location(self, owner: WorkspaceOwner) -> dict[str, str]:
        """The exact names this provisioner observes during cleanup capture."""

        return {
            "namespace": self._namespace,
            "pod": owner.pod_name,
            "seedConfigMap": self._seed_configmap_name(owner.pod_name),
            "pvc": _pvc_name_for(owner),
            "service": owner.pod_name,
        }

    async def prepare_workspace_cleanup_intent(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        target_disposition: Literal["deleted", "suspended"],
        reclaim_shared_resources: bool,
        suspended_at: str | None = None,
        identity: WorkspaceTeardownIdentity | None = None,
        snapshot_restore_required: bool = False,
        allow_orphan: bool = False,
        allow_stale_predecessor: bool = False,
        admission_source: Literal["automatic", "explicit"] = "explicit",
        require_idle_owner: bool = False,
        expected_idle_release: tuple[str, int] | None = None,
        _mutation_guard_held: bool = False,
    ) -> dict[str, Any] | None:
        """Capture and persist exact cleanup authority before Kubernetes I/O.

        ``expected_idle_release`` (the settle of a job's idle release) is
        checked by the database under the owner row lock; with it, nothing
        is answered or cancelled here before that check.
        """

        if self._db is None or not self._k8s_available:
            return None
        if type(require_idle_owner) is not bool:
            return None
        try:
            runtime = _canonical_runtime_uuid(
                expected_runtime_incarnation,
                label="workspace cleanup runtime",
            )
        except ValueError:
            return None
        get_intent = getattr(
            type(self._db),
            "get_managed_repository_workspace_cleanup_intent",
            None,
        )
        # A release's settle is answered by the database's fence only, never
        # by an earlier intent read here.
        if callable(get_intent) and expected_idle_release is None:
            existing = await get_intent(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope="workspace_container",
                runtime_incarnation=runtime,
            )
            if (
                isinstance(existing, dict)
                and existing.get("resources_captured_at") is not None
                and str(existing.get("target_disposition") or "") == target_disposition
                and bool(existing.get("reclaim_shared_resources"))
                is reclaim_shared_resources
            ):
                return existing
        automatic_admission_enabled = False
        if admission_source == "automatic":
            automatic_admission_enabled = (
                await self._workspace_cleanup_automatic_admission_is_safe(owner)
            )
            if not automatic_admission_enabled:
                return None
        # Idle admission must check the current owner before cancelling any
        # creation. Its database transaction performs that check before the
        # normal creation-settlement handoff; non-idle callers keep this path.
        if (
            not allow_stale_predecessor
            and not require_idle_owner
            and expected_idle_release is None
        ):
            # Reconciliation, finalizer release and exact deletion already own
            # this physical mutation domain on a dedicated DB connection.
            # Re-entering the public wrapper would wait on that same owner.
            cancel_creation = (
                self._request_workspace_creation_cancellation_guarded
                if _mutation_guard_held
                else self.request_workspace_creation_cancellation
            )
            cancellation = await cancel_creation(
                owner,
                target_disposition=target_disposition,
                reclaim_shared_resources=reclaim_shared_resources,
                suspended_at=suspended_at,
                snapshot_restore_required=snapshot_restore_required,
            )
            if isinstance(cancellation, dict):
                outcome = str(cancellation.get("reconciliation_outcome") or "")
                if outcome == "retryable":
                    return None
                if outcome == "handed_off" and callable(get_intent):
                    handed_off = await get_intent(
                        self._db,
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope="workspace_container",
                        runtime_incarnation=runtime,
                    )
                    if (
                        isinstance(handed_off, dict)
                        and handed_off.get("resources_captured_at") is not None
                    ):
                        return handed_off
        prepare = getattr(
            type(self._db),
            "prepare_managed_repository_workspace_cleanup_intent",
            None,
        )
        if not callable(prepare):
            return None
        prepared = await prepare(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            runtime_incarnation=runtime,
            target_disposition=target_disposition,
            reclaim_shared_resources=reclaim_shared_resources,
            pod_uid=runtime,
            resources_captured=False,
            suspended_at=suspended_at,
            snapshot_restore_required=snapshot_restore_required,
            allow_orphan=allow_orphan,
            allow_stale_predecessor=allow_stale_predecessor,
            admission_source=admission_source,
            automatic_admission_enabled=automatic_admission_enabled,
            **({"require_idle_owner": True} if require_idle_owner else {}),
            **(
                {"expected_idle_release": expected_idle_release}
                if expected_idle_release is not None
                else {}
            ),
        )
        if not isinstance(prepared, dict):
            return None
        claim = getattr(
            type(self._db),
            "claim_managed_repository_workspace_cleanup_intent",
            None,
        )
        record_resources = getattr(
            type(self._db),
            "record_managed_repository_workspace_cleanup_resources",
            None,
        )
        if not callable(claim) or not callable(record_resources):
            return prepared
        claimant = str(prepared.get("claimed_by") or f"cleanup-capture:{uuid4()}")
        claimed = await claim(
            self._db,
            str(prepared["id"]),
            claimant=claimant,
            lease_seconds=300,
        )
        if not isinstance(claimed, dict):
            return prepared
        if allow_stale_predecessor:
            # A replacement B may already own every deterministic name.  The
            # stale generation records only A's immutable Pod UID and gains no
            # deletion authority over seed/PVC/Service objects.
            captured = await record_resources(
                self._db,
                str(prepared["id"]),
                claimant=claimant,
                claim_token=int(claimed["claim_token"]),
                pod_uid=runtime,
                seed_configmap_uid=None,
                pvc_uid=None,
                service_uid=None,
            )
            return captured if isinstance(captured, dict) else claimed
        if identity is None:
            try:
                identity = await self.capture_workspace_teardown_identity(
                    owner,
                    expected_runtime_incarnation=runtime,
                )
            except (WorkspaceRuntimeAuthorityError, ValueError) as exc:
                # The next pass tries again. Say why once per reason: a
                # refusal that does not heal would otherwise leave no trace.
                if self._refused_cleanup_captures.get(owner) != str(exc):
                    self._refused_cleanup_captures[owner] = str(exc)
                    logger.warning(
                        "Workspace cleanup of %s %s cannot start: %s",
                        owner.kind,
                        owner.id,
                        exc,
                    )
                return claimed
            self._refused_cleanup_captures.pop(owner, None)
        kind = "thread" if owner.kind == "session" else "job"
        read_claim = getattr(type(self._db), f"get_{kind}_workspace_claim", None)
        if callable(read_claim):
            # The capture reads the claim by its name. What the job or Session
            # sleeps on, or what its end deletes, is the claim this Pod was
            # made on. When no record names that one, the Pod itself does
            # while it is there.
            recorded_claim = await read_claim(
                self._db, owner.id, runtime_incarnation=runtime
            )
            is_foreign = getattr(self._db, f"{kind}_workspace_claim_is_foreign")
            named_by_pod = recorded_claim is None and identity.pvc_on_pod
            if (
                recorded_claim != identity.pvc_uid
                and not named_by_pod
                and (
                    identity.pvc_uid is None
                    or await is_foreign(
                        owner.id,
                        pvc_uid=identity.pvc_uid,
                        made_by=identity.pvc_made_by,
                    )
                )
            ):
                identity = replace(identity, pvc_uid=recorded_claim)
        if owner.kind == "session":
            read_initial = getattr(
                type(self._db), "get_stateless_initial_creation_retirement", None
            )
            initial = (
                await read_initial(self._db, owner.id)
                if callable(read_initial)
                else None
            )
            current = await self._db.get_thread(owner.id)
            current_metadata = thread_metadata_object(current)
            retirement = current_metadata.get(
                "_stateless_claim_retirement"
            ) or current_metadata.get("_stateless_workspace_retirement_settled")
            if (
                isinstance(retirement, dict)
                and "initial_creation" in retirement
                and initial is None
            ):
                return claimed
            initial_upgrade = False
            if initial is not None:
                settled = current_metadata.get(
                    "_stateless_workspace_retirement_settled"
                )
                initial_upgrade = bool(
                    isinstance(settled, dict)
                    and settled.get("permanent") is True
                    and await self.workspace_pod_authority(
                        owner, expected_runtime_incarnation=runtime
                    )
                    == "exact_absent"
                )
            if initial is not None and (
                initial["namespace"] != self._namespace
                or initial["runtime_incarnation"] != runtime
                or any(
                    getattr(identity, field) != initial[field]
                    and not (initial_upgrade and getattr(identity, field) is None)
                    for field in ("pvc_uid", "service_uid", "seed_configmap_uid")
                )
            ):
                return claimed
        if identity.pod_uid not in {None, runtime}:
            return claimed
        captured = await record_resources(
            self._db,
            str(prepared["id"]),
            claimant=claimant,
            claim_token=int(claimed["claim_token"]),
            pod_uid=runtime,
            seed_configmap_uid=identity.seed_configmap_uid,
            pvc_uid=identity.pvc_uid,
            service_uid=identity.service_uid,
            resource_location=self.workspace_cleanup_location(owner),
        )
        return captured if isinstance(captured, dict) else claimed

    async def validate_retained_initial_workspace_storage(
        self,
        owner: WorkspaceOwner,
        *,
        _mutation_guard_held: bool = False,
    ) -> bool:
        """Require the preserved PVC's UID before Resume and again before create."""
        if not _mutation_guard_held:
            async with self._workspace_mutation_guard(
                owner, scope="workspace_container"
            ) as owned:
                return bool(
                    owned
                    and await self.validate_retained_initial_workspace_storage(
                        owner,
                        _mutation_guard_held=True,
                    )
                )
        retained = await self._db.get_retained_initial_workspace_storage(owner.id)
        if retained is None or retained["namespace"] != self._namespace:
            return False
        if (
            await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=retained["runtime_incarnation"],
            )
            != "exact_absent"
        ):
            return False
        try:
            pvc = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=_pvc_name_for(owner),
                namespace=self._namespace,
            )
        except Exception as exc:
            return getattr(exc, "status", None) == 404 and retained["pvc_uid"] is None
        try:
            observed = self._require_stateless_pvc_identity(
                pvc,
                owner=owner,
                pvc_name=_pvc_name_for(owner),
                allow_any_storage_class=True,
            )
        except WorkspaceRuntimeAuthorityError:
            return False
        # The annotation names the start that made it, which may be an earlier
        # one that was given up as well.
        return observed == retained["pvc_uid"]

    async def capture_initial_stateless_creation_retirement(
        self,
        owner: WorkspaceOwner,
    ) -> dict[str, Any] | None:
        """Observe an exact fresh initial Pod without requiring it to become Ready.

        Release the physical mutation guard before Begin: its terminal trigger
        acquires that same domain on its own transaction connection.
        """
        if owner.kind != "session" or self._db is None or not self._k8s_available:
            return None
        if thread_metadata_object(await self._db.get_thread(owner.id)).get(
            "_workspace_binding"
        ):
            # It had a Ready workspace before: Begin takes no such start as the
            # Session's first one, and without a volume the storage is new too.
            return None
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned:
                return None
            reservation = (
                await self._db.get_current_managed_repository_workspace_creation_result(
                    owner.id,
                    owner_kind="thread",
                    scope="workspace_container",
                    operation_kind="create",
                )
            )
            if not isinstance(reservation, dict) or (
                reservation.get("settled_at") is not None
                or reservation.get("cancel_requested_at") is not None
                or reservation.get("phase") != "runtime_bound"
            ):
                return None
            reservation = await self._db.reserve_managed_repository_workspace_creation(
                owner.id,
                owner_kind="thread",
                scope="workspace_container",
                claimant=str(reservation["claimed_by"]),
                operation_kind="create",
                desired_manifest_digest=str(reservation["desired_manifest_digest"]),
            )
            if not isinstance(reservation, dict):
                return None
            runtime = str(reservation.get("runtime_incarnation") or "")
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                if (
                    self._require_workspace_pod_owner(
                        pod,
                        owner=owner,
                        allow_owner_unlabeled=False,
                    )
                    != runtime
                ):
                    return None
                self._require_workspace_creation_reservation_annotation(
                    pod,
                    reservation_id=str(reservation["id"]),
                )
                if not await self._creation_has_fresh_owned_storage(
                    owner,
                    reservation,
                    pod=pod,
                ):
                    return None
                identity = await self.capture_workspace_teardown_identity(
                    owner,
                    expected_runtime_incarnation=runtime,
                )
                for field in (
                    "pod_uid",
                    "pvc_uid",
                    "service_uid",
                    "seed_configmap_uid",
                ):
                    expected = reservation.get(field)
                    if getattr(identity, field) != (
                        str(expected) if expected is not None else None
                    ):
                        return None
                if not await self._workspace_creation_reservation_is_current(
                    owner,
                    reservation,
                    scope="workspace_container",
                ):
                    return None
            except Exception:
                return None
            return {
                "generation": str(reservation["thread_runtime_generation"]),
                "reservation_id": str(reservation["id"]),
                "reservation_generation": int(reservation["reservation_generation"]),
                "claim_token": int(reservation["claim_token"]),
                "runtime_incarnation": runtime,
                "namespace": self._namespace,
                **{
                    field: getattr(identity, field)
                    for field in (
                        "pvc_uid",
                        "service_uid",
                        "seed_configmap_uid",
                    )
                },
            }

    async def capture_unpublished_stateless_creation_retirement(
        self,
        owner: WorkspaceOwner,
    ) -> dict[str, Any] | None:
        """Observe a creation the cluster refused before any Pod existed.

        The ledger must show no runtime or Pod UID, a Pod effect never
        observed and no create that can still land; the Pod name must read
        404. Any Pod refuses. Release the physical mutation guard before
        Begin: its terminal trigger acquires that same domain.
        """
        if owner.kind != "session" or self._db is None or not self._k8s_available:
            return None
        candidate = getattr(
            type(self._db), "get_stateless_unpublished_creation_candidate", None
        )
        if not callable(candidate):
            return None
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned:
                return None
            unpublished = await candidate(self._db, owner.id, namespace=self._namespace)
            if unpublished is None:
                return None
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as error:
                if getattr(error, "status", None) != 404:
                    return None
            else:
                return None
            if (
                await candidate(self._db, owner.id, namespace=self._namespace)
                != unpublished
            ):
                return None
            return unpublished

    async def reclaim_unpublished_creation_storage(
        self,
        owner: WorkspaceOwner,
        unpublished: dict[str, Any],
    ) -> bool:
        """Remove the storage a soft End kept for a refused creation.

        Permanent End after soft End: the aborted reservation still names the
        exact PVC and Service it created. With no Pod by name, delete each by
        UID, then record the reclaim on that reservation. Anything else that
        answers to these names refuses, and the call stays retryable.
        """
        if owner.kind != "session" or self._db is None or not self._k8s_available:
            return False
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned:
                return False
            storage = await self._db.get_stateless_unpublished_creation_storage(
                owner.id
            )
            if (
                storage is None
                or storage["unpublished_creation"] != unpublished
                or unpublished["namespace"] != self._namespace
            ):
                return False
            if storage["resource_policy"] == "terminal_reclaim":
                return True
            reservation_id = unpublished["reservation_id"]
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as error:
                if getattr(error, "status", None) != 404:
                    return False
            else:
                return False
            seed_name = self._seed_configmap_name(owner.pod_name)
            try:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_name,
                    namespace=self._namespace,
                )
            except Exception as error:
                if getattr(error, "status", None) != 404:
                    return False
                seed = None
            if seed is not None:
                try:
                    seed_uid = self._require_stateless_seed_configmap_identity(
                        seed,
                        owner=owner,
                        pod_name=owner.pod_name,
                        creation_reservation_id=reservation_id,
                    )
                except WorkspaceRuntimeAuthorityError:
                    return False
                if storage["seed_configmap_uid"] not in {None, seed_uid}:
                    return False
                if not await self._delete_seed_configmap(
                    owner.pod_name,
                    expected_owner=owner,
                    expected_creation_reservation_id=reservation_id,
                    expected_configmap_uid=seed_uid,
                ):
                    return False
            pvc_name = _pvc_name_for(owner)
            try:
                pvc = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
            except Exception as error:
                if getattr(error, "status", None) != 404:
                    return False
                pvc = None
            if pvc is not None and await self._claim_is_foreign(owner, pvc):
                self._log_other_claim_left(owner)
                pvc = None
            if pvc is not None:
                try:
                    pvc_uid = self._require_stateless_pvc_identity(
                        pvc,
                        owner=owner,
                        pvc_name=pvc_name,
                        allow_any_storage_class=True,
                    )
                    # The annotation names the creation that made the PVC. One
                    # that this creation only went on with, as after a Resume,
                    # has another name there: its recorded UID says it is it.
                    if storage["pvc_uid"] is None:
                        self._require_workspace_creation_reservation_annotation(
                            pvc, reservation_id=reservation_id
                        )
                except WorkspaceRuntimeAuthorityError:
                    return False
                if storage["pvc_uid"] not in {None, pvc_uid} or (
                    "retained" in unpublished and storage["pvc_uid"] != pvc_uid
                ):
                    return False
                outcome = await self._delete_pvc_outcome(
                    pvc_name, expected_owner=owner, expected_uid=pvc_uid
                )
                if not outcome.captured_absent:
                    return False
            try:
                service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as error:
                if getattr(error, "status", None) != 404:
                    return False
                service = None
            if service is not None:
                try:
                    service_uid = self._require_stateless_service_identity(
                        service, owner=owner
                    )
                except WorkspaceRuntimeAuthorityError:
                    return False
                if storage["service_uid"] not in {None, service_uid}:
                    return False
                outcome = await self._delete_service_outcome(
                    owner, require_exact_owner=True, expected_uid=service_uid
                )
                if not outcome.captured_absent:
                    return False
            return await self._db.record_unpublished_creation_storage_reclaimed(
                owner.id, unpublished=unpublished
            )

    async def capture_retained_stateless_startup_attention_retirement(
        self, owner: WorkspaceOwner
    ) -> dict[str, Any] | None:
        """Bracket exact G2 and G1-retained PVC identity before normal End."""
        if owner.kind != "session" or self._db is None or not self._k8s_available:
            return None
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned:
                return None
            source = await self._db.get_current_retained_startup_attention_source(
                owner.id
            )
            if source is None or source["namespace"] != self._namespace:
                return None
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                if (
                    self._require_workspace_pod_owner(
                        pod, owner=owner, allow_owner_unlabeled=False
                    )
                    != source["runtime_incarnation"]
                ):
                    return None
                if not self._has_stateless_process_zero_finalizer(pod):
                    return None
                self._require_workspace_creation_reservation_annotation(
                    pod, reservation_id=source["reservation_id"]
                )
                identity = await self.capture_workspace_teardown_identity(
                    owner,
                    expected_runtime_incarnation=source["runtime_incarnation"],
                )
                if identity.pod_uid != source["runtime_incarnation"] or any(
                    getattr(identity, field) != source[field]
                    for field in ("pvc_uid", "service_uid", "seed_configmap_uid")
                ):
                    return None
                pvc = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=self._workspace_pvc_name_from_pod(pod, owner=owner),
                    namespace=self._namespace,
                )
                if (
                    self._require_stateless_pvc_identity(
                        pvc,
                        owner=owner,
                        pvc_name=self._workspace_pvc_name_from_pod(pod, owner=owner),
                        allow_any_storage_class=True,
                    )
                    != source["pvc_uid"]
                ):
                    return None
                # Its annotation names the creation that made it, which is not
                # G1 once the Session was resumed before. The UID, recorded at
                # G1, at its cleanup and at G2, says that it is the Session's.
            except Exception:
                return None
            if (
                await self._db.get_current_retained_startup_attention_source(owner.id)
                != source
            ):
                return None
            return source

    async def retained_startup_attention_stop_is_exact(
        self,
        owner: WorkspaceOwner,
        retained: dict[str, Any],
        *,
        _mutation_guard_held: bool = False,
    ) -> bool:
        """Keep G1's exact PVC after G2's proven stop and guarded cleanup."""
        if not _mutation_guard_held:
            async with self._workspace_mutation_guard(
                owner, scope="workspace_container"
            ) as owned:
                return bool(
                    owned
                    and await self.retained_startup_attention_stop_is_exact(
                        owner, retained, _mutation_guard_held=True
                    )
                )
        if (
            owner.kind != "session"
            or self._db is None
            or retained["namespace"] != self._namespace
            or await self._db.get_stateless_retained_startup_attention_retirement(
                owner.id, require_settled=True
            )
            != retained
            or await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=retained["runtime_incarnation"],
            )
            != "exact_absent"
        ):
            return False
        try:
            identity = await self.capture_workspace_teardown_identity(
                owner,
                expected_runtime_incarnation=retained["runtime_incarnation"],
            )
            if (
                identity.pvc_uid != retained["pvc_uid"]
                or identity.service_uid is not None
                or identity.seed_configmap_uid is not None
            ):
                return False
            pvc = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=_pvc_name_for(owner),
                namespace=self._namespace,
            )
            if (
                self._require_stateless_pvc_identity(
                    pvc,
                    owner=owner,
                    pvc_name=_pvc_name_for(owner),
                    allow_any_storage_class=True,
                )
                != retained["pvc_uid"]
            ):
                return False
        except Exception:
            return False
        return (
            await self._db.get_stateless_retained_startup_attention_retirement(
                owner.id, require_settled=True
            )
            == retained
        )

    async def request_workspace_creation_cancellation(
        self,
        owner: WorkspaceOwner,
        *,
        target_disposition: Literal["deleted", "suspended"],
        reclaim_shared_resources: bool,
        suspended_at: str | None = None,
        snapshot_restore_required: bool = False,
    ) -> dict[str, Any] | None:
        """Fence a pre-Pod generation for same-generation reconciliation."""

        if self._db is None:
            return None
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as mutation_owned:
            if not mutation_owned:
                return None
            return await self._request_workspace_creation_cancellation_guarded(
                owner,
                target_disposition=target_disposition,
                reclaim_shared_resources=reclaim_shared_resources,
                suspended_at=suspended_at,
                snapshot_restore_required=snapshot_restore_required,
            )

    async def give_back_refused_stateless_restore(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
    ) -> Literal["given_back", "waiting", "none"]:
        """Give a Session's restore creation back once the cluster refused its Pod.

        Asked by an ensure pass whose restore creation of ``generation`` is
        attempted. ``"none"``: no definite refusal is recorded (a create that
        may have stored its Pod keeps holding, as before). ``"waiting"``: the
        refusal's pause has not passed, or its reservation is not yet cancelled
        or given back; the pass creates nothing. ``"given_back"``: the refused
        reservation is cancelled (``aborted``) and the creation's ``attempted``
        reset, so the same pass asks for the Pod again.

        The caller holds the Session's ensure lock (an advisory lock on its own
        connection) and no lock of the thread row; the read and the give-back
        each lock the row in their own transaction, and the cancel takes the
        workspace mutation guard, as a create does after it.
        """

        if owner.kind != "session" or self._db is None:
            return "none"
        read = getattr(type(self._db), "get_refused_stateless_restore_creation", None)
        give_back = getattr(
            type(self._db), "give_back_refused_stateless_restore_creation", None
        )
        if not callable(read) or not callable(give_back):
            return "none"
        refused = await read(self._db, owner.id, generation=generation)
        if not isinstance(refused, dict):
            return "none"
        if refused.get("due") is not True:
            return "waiting"
        if refused.get("settled") is not True:
            cancelled = await self.request_workspace_creation_cancellation(
                owner,
                target_disposition="deleted",
                reclaim_shared_resources=False,
                snapshot_restore_required=True,
            )
            if (
                not isinstance(cancelled, dict)
                or cancelled.get("reconciliation_outcome") != "aborted"
            ):
                return "waiting"
        given_back = await give_back(
            self._db,
            owner.id,
            generation=generation,
            reservation_id=str(refused["reservation_id"]),
        )
        if not isinstance(given_back, dict):
            return "waiting"
        count = int(given_back["count"])
        if count == 1:
            logger.warning(
                "The cluster refused the restore Pod of Session %s (HTTP %d: %s; "
                "refusal %d); asking for it again now. While the cluster keeps "
                "refusing, each new try waits longer, up to 5 minutes, and is "
                "logged at INFO.",
                owner.id,
                given_back["status"],
                given_back["reason"],
                count,
            )
        else:
            logger.info(
                "The cluster refused the restore Pod of Session %s again (HTTP %d: "
                "%s; refusal %d); asking for it again now.",
                owner.id,
                given_back["status"],
                given_back["reason"],
                count,
            )
        return "given_back"

    async def give_back_unstarted_stateless_restore(
        self,
        owner: WorkspaceOwner,
        *,
        generation: str,
        runtime_incarnation: str | None,
    ) -> Literal["given_back", "waiting", "none"]:
        """Give a Session's restore Pod back when it does not start in time.

        Asked by an ensure pass whose restore creation of ``generation``
        created and published its new Pod B (``runtime_incarnation``; None
        lets the database name B once B's record no longer does, after its
        retirement settled). The owner's latest reservation must be that
        restore, bound to B (:meth:`PostgresDB.get_unstarted_stateless_restore_creation`).

        ``"none"``: B is live and its restore start deadline has not passed,
        the Kubernetes API could not be asked about B (nothing is decided or
        written on that pass), or the shape differs. ``"waiting"``: B's
        retirement is in flight (it waits for B's process zero). ``"given_back"``:
        B stopped for good (at once, without the deadline) or is live, or in
        phase ``Unknown``, past its deadline (counted from its reservation's
        record in database time, :meth:`PostgresDB.restore_start_overdue`);
        under the workspace mutation guard B was retired as a deletion that
        keeps the restore source, within
        :data:`UNSTARTED_RESTORE_RETIREMENT_TIMEOUT_SECONDS`, and the creation
        was reset for the released Pod, so the same pass asks for a new Pod.

        The caller holds the Session's ensure lock and no lock of the thread
        row; each read and write locks the row in its own transaction.
        """

        if owner.kind != "session" or self._db is None or not self._k8s_available:
            return "none"
        read = getattr(type(self._db), "get_unstarted_stateless_restore_creation", None)
        give_back = getattr(
            type(self._db), "give_back_unstarted_stateless_restore_creation", None
        )
        if not callable(read) or not callable(give_back):
            return "none"
        found = await read(self._db, owner.id, generation=generation)
        if not isinstance(found, dict):
            return "none"
        restore_pod = str(found["runtime_incarnation"])
        if runtime_incarnation is not None and str(runtime_incarnation) != restore_pod:
            return "none"
        if (
            found["stage"] == "published"
            and not found["cancel_requested"]
            and not await self._unstarted_restore_pod_is_given_back(
                owner,
                runtime_incarnation=restore_pod,
                reservation_id=str(found["reservation_id"]),
            )
        ):
            return "none"
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as mutation_owned:
            if not mutation_owned:
                return "waiting"
            if found["stage"] != "retired":
                retired = await self._retire_unstarted_restore_pod(
                    owner, runtime_incarnation=restore_pod
                )
                if not retired:
                    return "waiting"
            if not await give_back(
                self._db,
                owner.id,
                generation=generation,
                reservation_id=str(found["reservation_id"]),
                runtime_incarnation=restore_pod,
            ):
                return "waiting"
        thread = await self._db.get_thread(owner.id)
        workspace = thread_metadata_object(thread).get("workspace_container")
        record = (
            workspace.get(WORKSPACE_RESTORE_START_TIMEOUTS_KEY)
            if isinstance(workspace, Mapping)
            else None
        )
        record = record if isinstance(record, Mapping) else {}
        logger.log(
            logging.WARNING if record.get("count") == 1 else logging.INFO,
            "The restore Pod %s of Session %s did not become ready within %d "
            "seconds (%s); it is deleted and a new Pod is asked for.",
            restore_pod,
            owner.id,
            container_restore_start_deadline_seconds(),
            record.get("last_reason"),
        )
        return "given_back"

    async def _unstarted_restore_pod_is_given_back(
        self,
        owner: WorkspaceOwner,
        *,
        runtime_incarnation: str,
        reservation_id: str,
    ) -> bool:
        """Whether a Session's published restore Pod B is to be given back:
        B stopped for good (its process zero is proven), or B is live and not
        Ready, or in phase ``Unknown``, and its restore start deadline has
        passed. A Pod the Kubernetes API could not be asked about, one that is
        gone or being deleted without its proof, another Pod, or a live Pod
        that is Ready at this read, however old its clock: False (the pass
        goes on and the ensure takes the Ready Pod as before)."""

        authority = await self.workspace_pod_authority(
            owner, expected_runtime_incarnation=runtime_incarnation
        )
        if authority == "exact_terminal":
            return True
        if authority == "unknown":
            # The authority read answers "unknown" for an API error too; only
            # B's own object in phase Unknown (a lost node) is counted.
            try:
                observed = await self.read_workspace_pod(owner)
            except Exception:
                return False
            if (
                observed is None
                or observed.runtime_incarnation != runtime_incarnation
                or observed.terminating
                or observed.phase != "Unknown"
            ):
                return False
        elif authority != "exact_live":
            return False
        else:
            # Ready (ruling P2-R20): the Kubernetes readiness the ensure's
            # ready wait checks before its SSH proof (``Running``, a Pod IP,
            # every container ready), read once without waiting; the SSH
            # proof itself cannot be had in one read. A read that fails, or
            # one of another Pod, gives nothing back.
            status = await self.get_workspace_status(owner)
            if (
                not isinstance(status, Mapping)
                or status.get("runtime_incarnation") != runtime_incarnation
            ):
                return False
            if (
                status.get("phase") == "Running"
                and bool(status.get("pod_ip"))
                and status.get("ready") is True
            ):
                return False
        return (
            await self._db.restore_start_overdue(
                owner.id,
                owner_kind="thread",
                reservation_id=reservation_id,
                deadline_seconds=container_restore_start_deadline_seconds(),
            )
            is True
        )

    async def _retire_unstarted_restore_pod(
        self,
        owner: WorkspaceOwner,
        *,
        runtime_incarnation: str,
    ) -> bool:
        """Retire a Session's restore Pod B as a deletion that keeps the
        restore source, with the workspace mutation guard held.

        Its open restore creation is cancelled and handed to the cleanup
        (or the cleanup it was handed to is taken up again), which deletes B
        by its UID, proves its process zero and settles. True once settled;
        False while it waits (for B's process zero, beyond
        :data:`UNSTARTED_RESTORE_RETIREMENT_TIMEOUT_SECONDS`) or was refused:
        a later pass or the cleanup sweep finishes it.
        """

        prepared = await self.prepare_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime_incarnation,
            target_disposition="deleted",
            reclaim_shared_resources=False,
            snapshot_restore_required=True,
            admission_source="explicit",
            _mutation_guard_held=True,
        )
        if not isinstance(prepared, dict):
            return False
        try:
            async with asyncio.timeout(UNSTARTED_RESTORE_RETIREMENT_TIMEOUT_SECONDS):
                cleanup = await self._reconcile_workspace_cleanup_intent_guarded(
                    owner,
                    expected_runtime_incarnation=runtime_incarnation,
                    intent_generation=int(prepared["intent_generation"]),
                )
        except TimeoutError:
            return False
        return bool(cleanup.settled)

    async def cancel_ide_restore_attempt(
        self,
        job_id: str,
        *,
        attempt_id: str,
        reservation_id: str,
        claim_token: int,
    ) -> dict[str, Any] | None:
        """Fence one UID-less IDE restore before attempting physical cleanup."""

        if self._db is None:
            return None
        owner = WorkspaceOwner.job(job_id)
        async with self._workspace_mutation_guard(owner, scope="ide") as owned:
            if not owned:
                return None
            reservation = await self._db.cancel_managed_ide_restore_attempt(
                job_id,
                attempt_id=attempt_id,
                reservation_id=reservation_id,
                claim_token=claim_token,
                claimant=f"ide-cancellation:{uuid4()}",
            )
            if not isinstance(reservation, dict):
                return None
            if reservation.get("settled_at") is not None:
                return {**reservation, "reconciliation_outcome": "aborted"}
            outcome = await self._reconcile_claimed_workspace_creation_reservation(
                reservation, _mutation_guard_held=True
            )
            return {**reservation, "reconciliation_outcome": outcome}

    async def _request_workspace_creation_cancellation_guarded(
        self,
        owner: WorkspaceOwner,
        *,
        target_disposition: Literal["deleted", "suspended"],
        reclaim_shared_resources: bool,
        suspended_at: str | None = None,
        snapshot_restore_required: bool = False,
    ) -> dict[str, Any] | None:
        """Cancel while the physical owner/scope mutation guard is held."""

        cancel = getattr(
            type(self._db),
            "request_managed_repository_workspace_creation_cancellation",
            None,
        )
        if not callable(cancel):
            return None
        claimant = f"creation-cancellation:{uuid4()}"
        reservation = await cancel(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            target_disposition=target_disposition,
            reclaim_shared_resources=reclaim_shared_resources,
            claimant=claimant,
            suspended_at=suspended_at,
            snapshot_restore_required=snapshot_restore_required,
        )
        if not isinstance(reservation, dict):
            return None
        if reservation.get("settled_at") is not None:
            return {**reservation, "reconciliation_outcome": "aborted"}
        outcome = await self._reconcile_claimed_workspace_creation_reservation(
            reservation, _mutation_guard_held=True
        )
        return {**reservation, "reconciliation_outcome": outcome}

    async def get_settled_workspace_suspension(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
    ) -> dict[str, Any] | None:
        """Return only an exact settled preserve suspension generation."""

        if self._db is None:
            return None
        try:
            runtime = _canonical_runtime_uuid(
                expected_runtime_incarnation, label="suspended workspace runtime"
            )
        except ValueError:
            return None
        read = getattr(
            type(self._db),
            "get_managed_repository_workspace_cleanup_intent",
            None,
        )
        if not callable(read):
            return None
        intent = await read(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            runtime_incarnation=runtime,
        )
        if not isinstance(intent, dict) or (
            str(intent.get("target_disposition") or "") != "suspended"
            or str(intent.get("resource_policy") or "") != "preserve"
            or str(intent.get("result_kind") or "") != "settled"
            or intent.get("cleanup_completed_at") is None
            or intent.get("settled_at") is None
        ):
            return None
        return intent

    async def _cleanup_claim_is_current(
        self,
        intent: dict[str, Any],
        *,
        claimant: str,
    ) -> bool:
        if "_recovery_receipt" in intent:
            # The same intent can be promoted by Cancel without rotating its
            # claim token. Recovery is constrained to its original preserve
            # policy and held owner at every existing external effect fence.
            return await self._db.workspace_recovery_cleanup_is_current(
                intent["_recovery_receipt"],
                claimant=claimant,
                claim_token=int(intent["claim_token"]),
            )
        check = getattr(
            type(self._db),
            "managed_repository_workspace_cleanup_claim_is_current",
            None,
        )
        return bool(
            callable(check)
            and await check(
                self._db,
                str(intent["id"]),
                claimant=claimant,
                claim_token=int(intent["claim_token"]),
            )
        )

    async def _terminal_cleanup_claim_is_current(
        self,
        intent: dict[str, Any],
        *,
        claimant: str,
    ) -> bool:
        check = getattr(
            type(self._db),
            "terminal_workspace_cleanup_claim_is_current",
            None,
        )
        return bool(
            callable(check)
            and await check(
                self._db,
                str(intent["id"]),
                claimant=claimant,
                claim_token=int(intent["claim_token"]),
            )
        )

    async def _captured_workspace_resource_is_absent(
        self,
        owner: WorkspaceOwner,
        *,
        resource: Literal["pvc", "service"],
    ) -> bool:
        try:
            if resource == "pvc":
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=_pvc_name_for(owner),
                    namespace=self._namespace,
                )
            else:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
        except Exception as error:
            return getattr(error, "status", None) == 404
        return False

    @staticmethod
    def _log_other_claim_left(owner: WorkspaceOwner) -> None:
        """The owner's own claim is gone, and another one has its name."""
        logger.warning(
            "The clean-up of %s %s leaves volume claim %s: it is not the one "
            "this %s used. After a restore from a backup the %s's files may "
            "be in it; delete it by hand when nobody needs them.",
            owner.kind,
            owner.id,
            _pvc_name_for(owner),
            owner.kind,
            owner.kind,
        )

    async def _earlier_runtime_claim_is_absent(self, owner: WorkspaceOwner) -> bool:
        """Whether no claim with the workspace's name is left, for a terminal
        reclaim whose Pod ran without one.

        An older version resumed some workspaces on a Pod without their claim,
        while the claim an earlier Pod used kept the workspace's name. Such a
        claim is deleted here, by its UID, only when a settled ``preserve``
        intent of an earlier Pod of this workspace recorded it
        (``get_preserved_workspace_pvc_uids``); any other claim is kept, and
        the reclaim stays retryable. A claim that is not the owner's, by its
        records, stays as well, but the reclaim goes on.
        """

        name = _pvc_name_for(owner)
        try:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=name,
                namespace=self._namespace,
            )
        except Exception as error:
            return getattr(error, "status", None) == 404
        if await self._claim_is_foreign(owner, claim):
            self._log_other_claim_left(owner)
            return True
        try:
            uid: str | None = self._require_stateless_pvc_identity(
                claim,
                owner=owner,
                pvc_name=name,
                allow_any_storage_class=True,
            )
        except WorkspaceRuntimeAuthorityError:
            uid = None
        read_recorded = getattr(self._db, "get_preserved_workspace_pvc_uids", None)
        recorded = (
            await read_recorded(
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                namespace=self._namespace,
            )
            if callable(read_recorded)
            else frozenset()
        )
        metadata = getattr(claim, "metadata", None)
        observed_uid = getattr(metadata, "uid", None)
        if uid is None and (
            getattr(metadata, "deletion_timestamp", None) is not None
            and str(observed_uid) in recorded
        ):
            # An earlier pass deleted it and its wait ran out: it is going.
            logger.info(
                "Workspace PVC %s (UID %s) is already being deleted; "
                "its clean-up is checked again later",
                name,
                observed_uid,
            )
            return False
        if (
            owner.kind == "job"
            and uid is not None
            and uid not in recorded
            and await last_pod_on_claim(self._db, job_id=owner.id, pvc_uid=uid)
        ):
            # Kept by an earlier end of the job, for its save.
            recorded = recorded | {uid}
        if uid is None or uid not in recorded:
            logger.warning(
                "The workspace of %s %s is not removed yet: a volume claim %s "
                "(UID %s) exists that no recorded Pod of this workspace used. "
                "Check what it holds and delete it by hand.",
                owner.kind,
                owner.id,
                name,
                observed_uid,
            )
            return False
        decision = await self._job_volume_decision(owner, pvc_uid=uid)
        if decision != "delete":
            return decision == "keep"
        outcome = await self._delete_pvc_outcome(
            name,
            expected_owner=owner,
            expected_uid=uid,
            wait_for_absence_seconds=_TERMINAL_PVC_ABSENCE_WAIT_SECONDS,
        )
        if not outcome.captured_absent:
            return False
        if owner.kind == "job":
            await drop_final_save(self._db, job_id=owner.id, pvc_uid=uid)
        logger.warning(
            "Deleted the volume claim %s (UID %s) of %s %s with its workspace: "
            "an earlier Pod of this workspace used it, and the last Pod ran "
            "without it.",
            name,
            uid,
            owner.kind,
            owner.id,
        )
        return True

    async def _job_volume_decision(
        self,
        owner: WorkspaceOwner,
        *,
        pvc_uid: str,
        runtime_incarnation: str | None = None,
    ) -> Literal["delete", "keep", "retry"]:
        """Whether a clean-up may delete the volume claim of an ended job.

        ``delete`` says only that no file on it is missing in the store, or
        that there is no such claim; the delete itself still checks the claim.
        Without ``runtime_incarnation`` it is about the last Pod that the
        job's records name with the claim. The claim of a session is not
        asked about here.
        """

        if owner.kind != "job" or self._db is None:
            return "delete"
        try:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=_pvc_name_for(owner),
                namespace=self._namespace,
            )
        except Exception as error:
            return "delete" if getattr(error, "status", None) == 404 else "retry"
        metadata = claim.metadata
        if str(metadata.uid) != pvc_uid or metadata.deletion_timestamp is not None:
            return "delete"
        annotations = getattr(metadata, "annotations", None) or {}
        if await claim_was_never_used(
            self._db,
            job_id=owner.id,
            pvc_uid=pvc_uid,
            made_by=annotations.get(WORKSPACE_CREATION_RESERVATION_ANNOTATION),
        ):
            return "delete"
        decision = await volume_delete_allowed(
            self._db,
            job_id=owner.id,
            pvc_uid=pvc_uid,
            runtime_incarnation=runtime_incarnation
            or await last_pod_on_claim(self._db, job_id=owner.id, pvc_uid=pvc_uid),
            store_configured=store_is_configured(self._snapshot_service),
        )
        if decision == "saved":
            decision = (
                "delete"
                if await saved_archive_is_there(
                    self._db, self._snapshot_service, job_id=owner.id
                )
                else "keep"
            )
        if decision == "keep":
            logger.info(
                "Volume claim %s (UID %s) of ended job %s stays until its files "
                "are saved",
                _pvc_name_for(owner),
                pvc_uid,
                owner.id,
            )
        return decision

    async def note_unsaved_job_volume(self, owner: WorkspaceOwner, claim: Any) -> bool:
        """For the sweep that finds the volume claim of an ended job without a
        record about its save: its save is ``due`` from now on.

        False, and nothing is written, while a Pod, a clean-up or a creation
        of the job's workspace is there, and for a claim that is another
        one's, was never used, or has no store to be saved to.
        """

        if (
            owner.kind != "job"
            or self._db is None
            or not store_is_configured(self._snapshot_service)
            or await self._claim_is_foreign(owner, claim)
        ):
            return False
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container", wait=False
        ) as owned:
            if not owned:
                return False
            async with self._db.acquire() as conn:
                if not await self._job_workspace_is_quiet(conn, owner):
                    return False
            return (
                await self._job_volume_decision(owner, pvc_uid=str(claim.metadata.uid))
                == "keep"
            )

    async def reclaim_kept_job_volume(
        self,
        owner: WorkspaceOwner,
        *,
        without_save: bool = False,
        only_ended: bool = False,
    ) -> bool:
        """Delete the volume claim that the end of a job kept, once it may go.

        True: no claim of the job is left, and neither is the record about it.
        The claim goes when the save on record is of exactly this claim and
        the store still has it, or with ``without_save``: a person deletes the
        job for good, and its files with it. ``only_ended`` with it: the volume
        has waited too long, and a job that went on meanwhile keeps it. False,
        and nothing is done, for a claim that may not go, and while a Pod, a
        clean-up or a creation of the job's workspace is there: the running
        clean-up deletes the claim itself. Raises for a claim that was changed
        by hand: it stays.
        """

        if owner.kind != "job":
            return False
        if self._db is None:
            logger.warning(
                "Nobody can tell whether a volume of job %s was kept: the "
                "container provisioner was not connected at the start",
                owner.id,
            )
            return False
        if not self._k8s_available:
            job = await self._db.get_job(owner.id)
            return final_save_from_context((job or {}).get("context")) is None
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            return owned and await self._reclaim_kept_job_volume_guarded(
                owner,
                without_save=without_save,
                only_ended=only_ended or not without_save,
            )

    async def _reclaim_kept_job_volume_guarded(
        self, owner: WorkspaceOwner, *, without_save: bool, only_ended: bool
    ) -> bool:
        name = _pvc_name_for(owner)
        pvc_uid: str | None = None
        going = False
        try:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=name,
                namespace=self._namespace,
            )
            if await self._claim_is_foreign(owner, claim):
                self._log_other_claim_left(owner)
            else:
                pvc_uid = str(claim.metadata.uid)
                going = claim.metadata.deletion_timestamp is not None
        except Exception as error:
            if getattr(error, "status", None) != 404:
                return False
        if pvc_uid is not None and not going:
            try:
                self._require_stateless_pvc_identity(
                    claim, owner=owner, pvc_name=name, allow_any_storage_class=True
                )
            except WorkspaceRuntimeAuthorityError as error:
                raise WorkspaceRuntimeAuthorityError(
                    f"the labels or the specification of its volume claim {name} "
                    "are not the ones it was made with"
                ) from error
            async with self._db.acquire() as conn, conn.transaction():
                if not await self._kept_job_volume_may_go(
                    conn,
                    owner,
                    pvc_uid=pvc_uid,
                    without_save=without_save,
                    only_ended=only_ended,
                ):
                    return False
            if not without_save and not await saved_archive_is_there(
                self._db, self._snapshot_service, job_id=owner.id
            ):
                return False
        if not await self._remove_job_save_pod_guarded(owner):
            return False
        if pvc_uid is not None and not going:
            # The job's row stays locked until the cluster took the delete: a
            # Resume comes before it, and the claim stays, or after it.
            async with self._db.acquire() as conn, conn.transaction():
                if not await self._kept_job_volume_may_go(
                    conn,
                    owner,
                    pvc_uid=pvc_uid,
                    without_save=without_save,
                    only_ended=only_ended,
                ):
                    return False
                try:
                    await self._bounded_kubernetes_mutation(
                        self._core_api.delete_namespaced_persistent_volume_claim,
                        name=name,
                        namespace=self._namespace,
                        body={"preconditions": {"uid": pvc_uid}},
                    )
                except Exception as error:
                    if getattr(error, "status", None) != 404:
                        logger.info(
                            "Volume claim %s of ended job %s could not be deleted "
                            "(%s); it is tried again",
                            name,
                            owner.id,
                            type(error).__name__,
                        )
                        return False
        if pvc_uid is not None and not await self._job_claim_is_gone(owner, pvc_uid):
            return False
        await drop_final_save(self._db, job_id=owner.id, only_ended=only_ended)
        job = await self._db.get_job(owner.id)
        if final_save_from_context((job or {}).get("context")) is not None:
            # Resumed meanwhile: its next start tells that the claim is gone
            # (:meth:`_wait_for_the_save_of`).
            return False
        if pvc_uid is not None:
            logger.info(
                "Volume claim %s of ended job %s deleted: %s",
                name,
                owner.id,
                "its files are given up" if without_save else "its files are saved",
            )
        return True

    async def _kept_job_volume_may_go(
        self,
        conn: Any,
        owner: WorkspaceOwner,
        *,
        pvc_uid: str,
        without_save: bool,
        only_ended: bool,
    ) -> bool:
        """Asked with the job's row locked by the transaction of ``conn``."""

        job = await lock_job(conn, owner.id)
        if job is None:
            return False
        save = job.final_save
        if only_ended and not (
            job.ended
            and save is not None
            and (volume_waited_too_long(job) if without_save else save.state == "saved")
            and save.pvc_uid == pvc_uid
        ):
            return False
        return await self._job_workspace_is_quiet(conn, owner)

    async def _job_workspace_is_quiet(self, conn: Any, owner: WorkspaceOwner) -> bool:
        """No Pod of the job's workspace is there, and no clean-up or creation
        of it is open."""

        if await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
            "AND settled_at IS NULL) OR EXISTS(SELECT 1 "
            "FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
            "AND settled_at IS NULL)",
            UUID(owner.id),
        ):
            return False
        try:
            await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as error:
            return getattr(error, "status", None) == 404
        return False

    async def _job_claim_is_gone(self, owner: WorkspaceOwner, pvc_uid: str) -> bool:
        """Whether the deleted claim is gone, within a short wait."""

        polls = math.ceil(
            _TERMINAL_PVC_ABSENCE_WAIT_SECONDS / _TERMINAL_PVC_ABSENCE_POLL_SECONDS
        )
        for poll in range(polls + 1):
            if poll:
                await asyncio.sleep(_TERMINAL_PVC_ABSENCE_POLL_SECONDS)
            state, _ = await self.read_volume_claim(owner, pvc_uid=pvc_uid)
            if state in ("gone", "replaced"):
                return True
        return False

    async def start_job_save_pod(
        self, owner: WorkspaceOwner, *, pvc_uid: str, own_image: bool = False
    ) -> WorkspaceTeardownIdentity | None:
        """Start a small Pod on the volume claim that the end of a job kept,
        so that its files can be saved. Its attested identity once it takes
        the SSH key, or None when there is nothing to save from: the job goes
        on, its workspace is not finished yet, or the claim is not this one.
        Raises when the Pod does not start. Whoever starts it removes it.

        It has the job's network, and none of the rest: no process-zero
        finalizer (the job's processes ended with its last Pod), no FUSE, cloud
        folder, IDE or start-up check, and not the label of the job's
        workspace. Its image is the installation's workspace image, which is
        there also when the job's own is not any more. The workspace contract
        gives the files of every image to the same user (1000); for an image
        that has another one there is ``own_image``, the job's own.
        """

        if owner.kind != "job" or self._db is None or not self._k8s_available:
            return None
        name, claim_name = _job_save_pod_name(owner), _pvc_name_for(owner)
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            if not owned or not await self._remove_job_save_pod_guarded(owner):
                return None
            state, claim_uid = await self.read_volume_claim(owner, pvc_uid=pvc_uid)
            if state != "present" or claim_uid != pvc_uid:
                return None
            async with self._db.acquire() as conn, conn.transaction():
                job = await lock_job(conn, owner.id)
                save = job.final_save if job is not None and job.ended else None
                if (
                    save is None
                    or (save.state, save.pvc_uid) != ("due", pvc_uid)
                    or not await self._job_workspace_is_quiet(conn, owner)
                ):
                    return None
            profile = (
                await self._sandbox_profile(owner, **_SAVE_POD_RESOURCES, image=None)
                if own_image
                else sandbox_pod_profile(
                    SandboxSettings(), self._image_policy(), **_SAVE_POD_RESOURCES
                )
            )
            created = await self._bounded_kubernetes_mutation(
                self._core_api.create_namespaced_pod,
                namespace=self._namespace,
                body=self._build_job_save_pod_manifest(
                    owner,
                    profile,
                    network_tier=await self._resolve_network_tier(
                        owner.id, kind=owner.network_tier_kind
                    ),
                ),
            )
            pod_uid = str(created.metadata.uid)
        try:
            pod_ip = await self._wait_for_ready(
                name,
                pull_image=profile.image,
                fail_on_exited_container=True,
                stop_when_gone=True,
            )
        except WorkspaceImagePullError as error:
            if profile.image == self._workspace_image:
                raise InstallationImagePullError(str(error)) from error
            raise
        if not pod_ip:
            raise WorkspaceRuntimeAuthorityError(
                "its Pod did not become ready or was removed"
            )
        backing, host_key, runtime = await self._trusted_pod_ssh_identity(
            name, pvc_name=claim_name
        )
        if (backing, runtime) != (f"k8s-pvc:{self._namespace}:{pvc_uid}", pod_uid):
            raise WorkspaceRuntimeAuthorityError("its Pod was replaced")
        return WorkspaceTeardownIdentity(
            pod_uid=pod_uid,
            pvc_uid=pvc_uid,
            service_uid=None,
            pod_ip=pod_ip,
            ssh_host_key_fingerprint=host_key,
        )

    def _build_job_save_pod_manifest(
        self, owner: WorkspaceOwner, profile: SandboxPodProfile, *, network_tier: str
    ) -> dict:
        """The Pod of :meth:`start_job_save_pod`."""

        manifest = self._build_pod_manifest(
            pod_name=_job_save_pod_name(owner),
            owner=owner,
            image=profile.image,
            **_SAVE_POD_RESOURCES,
            network_tier=network_tier,
            pvc_name=_pvc_name_for(owner),
            profile=replace(profile, fuse_enabled=False, fuse_privileged=False),
        )
        labels = manifest["metadata"]["labels"]
        # The network policies select by the first three.
        manifest["metadata"]["labels"] = {
            **{
                key: labels[key]
                for key in ("app", "srw.io/component", "srw.io/network-tier")
            },
            JOB_SAVE_POD_LABEL: owner.id,
        }
        manifest["metadata"]["annotations"] = {}
        manifest["metadata"]["finalizers"] = []
        manifest["spec"]["terminationGracePeriodSeconds"] = _SAVE_POD_GRACE_SECONDS
        container = manifest["spec"]["containers"][0]
        container["env"] = [
            entry for entry in container["env"] if entry["name"] != IDE_CREDENTIAL_ENV
        ]
        return manifest

    async def list_job_save_pods(self) -> list[str]:
        """The ids of the jobs whose volume a Pod is there to save."""

        if not self._k8s_available:
            return []
        listed = await self._bounded_kubernetes_call(
            self._core_api.list_namespaced_pod,
            namespace=self._namespace,
            label_selector=JOB_SAVE_POD_LABEL,
        )
        return [
            pod.metadata.labels[JOB_SAVE_POD_LABEL]
            for pod in listed.items
            if (pod.metadata.labels or {}).get(JOB_SAVE_POD_LABEL)
        ]

    async def remove_job_save_pod(self, owner: WorkspaceOwner) -> bool:
        """Remove the Pod that saves the volume of an ended job. True: no such
        Pod is left."""

        if owner.kind != "job" or not self._k8s_available:
            return False
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as owned:
            return owned and await self._remove_job_save_pod_guarded(owner)

    async def _wait_for_the_save_of(self, owner: WorkspaceOwner) -> None:
        """Before the first Pod of a job that was resumed: the Pod that saves
        its volume leaves it. No other can come, because the job goes on. While
        it is there the job waits (``WorkspaceVolumeInUse``), and also while
        its volume is being deleted. Once that is gone, the job starts with an
        empty home, and its agent is told."""

        job = await self._db.get_job(owner.id)
        save = final_save_from_context((job or {}).get("context"))
        if save is None:
            return
        if not await self.remove_job_save_pod(owner):
            raise await self._volume_not_free(
                owner,
                f"Pod {_job_save_pod_name(owner)}, which saved the files on its "
                "volume, is not gone yet",
            )
        name = _pvc_name_for(owner)
        try:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=name,
                namespace=self._namespace,
            )
            if claim.metadata.deletion_timestamp is None:
                await end_wait_for_last_volume(self._db, job_id=owner.id)
                return
            why = "is being deleted"
        except Exception as error:
            why = f"could not be read ({type(error).__name__})"
            if getattr(error, "status", None) == 404:
                why = None
        if why is not None:
            raise await self._volume_not_free(owner, f"volume claim {name} {why}")
        logger.warning(
            "Volume claim %s of job %s is gone, its files were %s; the job starts "
            "with an empty home",
            name,
            owner.id,
            "saved" if save.state == "saved" else "not saved",
        )
        # The Resume did not know that, and put the record of the old Pod aside.
        context = json_object(job.get("context"))
        await arm_git_rebuild_notice(
            self._db,
            job={
                **job,
                "id": owner.id,
                "context": {
                    "workspace_container": context.get("last_workspace_container"),
                    **context,
                },
            },
            path="ContainerProvisioner._wait_for_the_save_of",
            volume_lost=True,
        )
        await drop_final_save(self._db, job_id=owner.id, pvc_uid=save.pvc_uid)

    async def _volume_not_free(
        self, owner: WorkspaceOwner, why: str
    ) -> WorkspaceVolumeInUse:
        """What the job that waits for its volume is answered. Its page shows it,
        and an administrator is told when the wait begins, and once an hour."""

        told = await note_wait_for_last_volume(self._db, job_id=owner.id)
        logger.log(
            logging.WARNING if told else logging.INFO,
            "Job %s waits for its workspace: %s. It goes on by itself, and can be "
            "cancelled until then",
            owner.id,
            why,
        )
        return WorkspaceVolumeInUse(why)

    async def _remove_job_save_pod_guarded(self, owner: WorkspaceOwner) -> bool:
        """:meth:`remove_job_save_pod` for who holds the owner's guard."""

        name = _job_save_pod_name(owner)
        polls = math.ceil(_SAVE_POD_ABSENCE_WAIT_SECONDS / _SAVE_POD_POLL_SECONDS)
        for poll in range(polls + 1):
            if poll:
                await asyncio.sleep(_SAVE_POD_POLL_SECONDS)
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=name,
                    namespace=self._namespace,
                )
                labels = pod.metadata.labels or {}
                if labels.get(JOB_SAVE_POD_LABEL) != owner.id:
                    logger.warning(
                        "Pod %s has the name of the Pod that saves job %s, but is "
                        "another one; it stays",
                        name,
                        owner.id,
                    )
                    return False
                if pod.metadata.deletion_timestamp is None:
                    await self._bounded_kubernetes_mutation(
                        self._core_api.delete_namespaced_pod,
                        name=name,
                        namespace=self._namespace,
                        grace_period_seconds=_SAVE_POD_GRACE_SECONDS,
                        body={
                            "preconditions": {"uid": str(pod.metadata.uid)},
                            "gracePeriodSeconds": _SAVE_POD_GRACE_SECONDS,
                        },
                    )
            except Exception as error:
                if getattr(error, "status", None) == 404:
                    return True
                logger.info(
                    "The Pod that saves job %s could not be removed (%s)",
                    owner.id,
                    type(error).__name__,
                )
                return False
        return False

    async def _exact_workspace_pod_never_started(
        self,
        owner: WorkspaceOwner,
        *,
        runtime_incarnation: str,
    ) -> bool:
        """Whether the exact, retained, non-deleting Pod never ran a container."""

        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
            observed = self._require_workspace_pod_owner(
                pod, owner=owner, allow_owner_unlabeled=False
            )
        except Exception:
            return False
        return bool(
            observed == runtime_incarnation
            and self._has_stateless_process_zero_finalizer(pod)
            and _pod_never_started_a_container(pod)
        )

    async def replay_terminal_workspace_cleanup(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
    ) -> WorkspaceCleanupOutcome | None:
        """Retry a captured job cleanup after its exact Pod has disappeared.

        A fresh/live cleanup still uses terminal identity and SSH capture.
        An absent Pod may instead replay the existing terminal-reclaim tuple,
        but only with its exact current process-zero receipt. No new intent or
        resource identity is admitted for an absent Pod.

        One live case needs no SSH either: the exact Pod never started a
        container (a custom image that could not be pulled). It has no endpoint
        to attest and nothing to snapshot, so the terminal-reclaim intent is
        reconciled as the lifecycle sweep would: live identity capture, then
        the finalizer protocol, which still waits for every container to be
        observed terminated before the receipt and the finalizer release.
        A vanished Pod of a wake that never finished has nothing to read
        either (``_close_vanished_wake_pod``).
        """

        read = getattr(
            type(self._db), "get_managed_repository_workspace_cleanup_intent", None
        )
        if owner.kind != "job" or not callable(read) or not self._k8s_available:
            return None
        intent = await read(
            self._db,
            owner.id,
            owner_kind="job",
            scope="workspace_container",
            runtime_incarnation=expected_runtime_incarnation,
        )
        if not isinstance(intent, dict) or (
            intent.get("target_disposition") != "deleted"
            or intent.get("resource_policy") != "terminal_reclaim"
            or intent.get("reclaim_shared_resources") is not True
        ):
            return None
        authority = await self.workspace_pod_authority(
            owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )
        if (
            authority == "exact_live"
            and await self._exact_workspace_pod_never_started(
                owner, runtime_incarnation=expected_runtime_incarnation
            )
        ) or (
            authority == "exact_absent"
            and await self._close_vanished_wake_pod(owner, expected_runtime_incarnation)
        ):
            return await self.reconcile_workspace_cleanup_intent(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
                intent_generation=int(intent["intent_generation"]),
            )
        if (
            intent.get("capture_complete") is not True
            or intent.get("resources_captured_at") is None
        ):
            return None
        if authority in {"exact_live", "exact_terminal"}:
            return None
        if authority != "exact_absent" or (
            await self._managed_repository_process_zero_replay_authority(
                owner,
                scope="workspace_container",
                runtime_incarnation=expected_runtime_incarnation,
            )
            != "current"
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        return await self.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            intent_generation=int(intent["intent_generation"]),
        )

    async def validate_workspace_recovery_storage(self, job_id: str) -> bool:
        """GET-only validation before Resume and again before successor effects."""
        source = await self._db.get_workspace_recovery_storage(job_id)
        if source is None or not self._k8s_available:
            return False
        location = source.get("resource_location") or {}
        if isinstance(location, str):
            location = json.loads(location)
        if location.get("namespace") != self._namespace:
            return False
        if source["pvc_uid"] is None:
            # The runtime never had a claim: its home went with its Pod. The
            # recovery creation follows it (_recreated_workspace_volume): the
            # next Pod has no claim either, whatever workspace.pvcEnabled
            # says now, so there is nothing more to check.
            return True
        owner = WorkspaceOwner.job(job_id)
        try:
            pvc = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=_pvc_name_for(owner),
                namespace=self._namespace,
            )
            uid = self._require_stateless_pvc_identity(
                pvc,
                owner=owner,
                pvc_name=_pvc_name_for(owner),
                allow_any_storage_class=True,
            )
        except Exception:
            return False
        return uid == str(source["pvc_uid"])

    async def reconcile_workspace_recovery_cleanup(
        self,
        value: dict[str, Any],
    ) -> WorkspaceCleanupOutcome:
        """Continue one admitted preserve intent, never create recovery authority."""
        receipt = ContainerRecoveryCleanup.parse(value)
        if receipt is None:
            return _WORKSPACE_CLEANUP_RETRYABLE
        return await self.reconcile_workspace_cleanup_intent(
            WorkspaceOwner.job(receipt.job_id),
            expected_runtime_incarnation=receipt.runtime_incarnation,
            intent_generation=receipt.intent_generation,
            _recovery_receipt=receipt,
        )

    async def reconcile_workspace_cleanup_intent(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        intent_generation: int | None = None,
        _recovery_receipt: ContainerRecoveryCleanup | None = None,
        respect_end_snapshot_hold: bool = False,
    ) -> WorkspaceCleanupOutcome:
        """Idempotently reconcile one durable cleanup intent to settlement.

        ``respect_end_snapshot_hold`` is the background clean-up's: it leaves a
        finished job's intent to the request that ended the job while that
        request holds it for its snapshot read, and an ending Session's to
        its End until that has its snapshot or the Pod has stopped. It also
        keeps the workspace of a job whose save was cut off. The request
        itself, and every other explicit owner, reconciles without it.
        """

        if self._db is None or not self._k8s_available:
            return _WORKSPACE_CLEANUP_RETRYABLE
        async with self._workspace_mutation_guard(
            owner, scope="workspace_container"
        ) as mutation_owned:
            if not mutation_owned:
                return _WORKSPACE_CLEANUP_RETRYABLE
            return await self._reconcile_workspace_cleanup_intent_guarded(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
                intent_generation=intent_generation,
                _recovery_receipt=_recovery_receipt,
                respect_end_snapshot_hold=respect_end_snapshot_hold,
            )

    async def _end_snapshot_hold_blocks(
        self,
        owner: WorkspaceOwner,
        intent: Mapping[str, Any],
    ) -> bool:
        """Whether the End of the job or Session still holds its workspace.

        Read under the mutation guard, so a clean-up that listed the intent
        before the End took its hold still leaves it. An answer that cannot be
        read leaves the intent for a later pass. A Session's hold ends with
        its Pod: a stopped one has nothing left to save. An End at work may
        have read the home folder before that and still has to record the
        archive, so its hold lasts as long as it does. One that was cut off
        there left the archive in the store: the hold lasts until the store
        says that there is none.
        """

        is_held = getattr(
            type(self._db),
            (
                "session_end_workspace_cleanup_is_held"
                if owner.kind == "session"
                else "job_end_workspace_cleanup_is_held"
            ),
            None,
        )
        if not callable(is_held):
            return False
        runtime = intent.get("runtime_incarnation")
        generation = intent.get("intent_generation")
        try:
            held = await is_held(self._db, str(intent.get("id")))
        except Exception:
            logger.warning(
                "Workspace cleanup of %s %s (runtime %s, generation %s) waits "
                "for a later pass: whether the request that ended the %s still "
                "holds the workspace could not be read",
                owner.kind,
                owner.id,
                runtime,
                generation,
                owner.kind,
                exc_info=True,
            )
            return True
        if (
            held is True
            and owner.kind == "session"
            and await self._workspace_pod_has_stopped(owner, runtime)
            and await self._no_end_is_at_work(owner)
            and await self._no_snapshot_waits_in_the_store(owner, str(runtime))
        ):
            logger.info(
                "Workspace cleanup of session %s (runtime %s, generation %s) goes "
                "on before its End: its Pod has stopped",
                owner.id,
                runtime,
                generation,
            )
            return False
        if held is True:
            logger.info(
                "Workspace cleanup of %s %s (runtime %s, generation %s) is left "
                "to the request that ended the %s: it still holds the workspace "
                "for its snapshot",
                owner.kind,
                owner.id,
                runtime,
                generation,
                owner.kind,
            )
            return True
        if held is False:
            return False
        logger.warning(
            "Workspace cleanup of %s %s (runtime %s, generation %s) waits for a "
            "later pass: whether the request that ended the %s still holds the "
            "workspace could not be read",
            owner.kind,
            owner.id,
            runtime,
            generation,
            owner.kind,
        )
        return True

    async def _cut_off_job_end_is_kept(
        self, owner: WorkspaceOwner, runtime: str
    ) -> bool:
        """Whether the clean-up leaves the Pod of a finished job, because a
        restart cut the job's end off before its files were saved.

        The workspace is then kept like one whose save failed: it is tried
        again and deleted once it is saved or its time has passed
        (:mod:`orchestrator.services.unsaved_workspace`). A Pod that has
        stopped, or whose deletion somebody has asked for, has nothing to read.
        What cannot be read leaves the Pod for a later pass.
        """

        if owner.kind != "job" or not self.snapshot_store_configured:
            return False
        workspaces = UnsavedWorkspaces(self._db)
        try:
            if not await workspaces.save_was_cut_off(owner.id, runtime):
                return False
            pod = await self.read_workspace_pod(owner)
            if (
                pod is None
                or pod.runtime_incarnation != runtime
                or pod.stopped
                or pod.terminating
                or not await workspaces.keep(owner.id, runtime, SNAPSHOT_FAILED)
            ):
                return False
        except Exception:
            logger.warning(
                "Workspace cleanup of job %s waits for a later pass: whether its "
                "files were saved could not be read",
                owner.id,
                exc_info=True,
            )
            return True
        logger.warning(
            "The end of job %s was cut off before its files were saved; its "
            "workspace is kept and saved later",
            owner.id,
        )
        return True

    async def _no_end_is_at_work(self, owner: WorkspaceOwner) -> bool:
        """Whether nobody holds the Session's workspace lifecycle, as every
        End does from its start to its finish. Never waits for it: the caller
        holds the mutation guard, which that End takes last."""

        try:
            async with self._db.stateless_session_workspace_ensure_lock(
                owner.id
            ) as free:
                return free is True
        except Exception:
            logger.warning(
                "Workspace cleanup of session %s waits for a later pass: whether "
                "its End is at work could not be read",
                owner.id,
                exc_info=True,
            )
            return False

    async def _no_snapshot_waits_in_the_store(
        self, owner: WorkspaceOwner, runtime: str
    ) -> bool:
        """Whether the End of a Session whose Pod has stopped left no snapshot
        in the store: once the Pod is settled, nothing can record it. True
        without a store; False while the store gives no answer. A store that
        cannot be reached is asked once in a pass: the wait for each further
        Pod would hold up the clean-up and what comes after it."""

        try:
            generation = session_end_snapshot_generation(
                owner.id, thread_metadata_object(await self._db.get_thread(owner.id))
            )
            stored = False
            if generation is not None and self._snapshot_service is not None:
                if self._store_is_silent:
                    raise SnapshotStoreUnreachable("no answer for a Pod before it")
                stored = await self._snapshot_service.terminal_snapshot_is_stored(
                    owner.id, entity_type="threads", terminal_generation=generation
                )
        except Exception as exc:
            if snapshot_store_unreachable(exc):
                self._store_is_silent = True
            if runtime not in self._stopped_pods_without_an_answer:
                self._stopped_pods_without_an_answer.add(runtime)
                logger.warning(
                    "The stopped workspace Pod of session %s stays, and can hold "
                    "up a drain of its node: whether the snapshot of its home "
                    "folder is in the store could not be asked (%s)",
                    owner.id,
                    str(exc) or type(exc).__name__,
                )
            return False
        self._stopped_pods_without_an_answer.discard(runtime)
        return not stored

    async def _reconcile_workspace_cleanup_intent_guarded(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str,
        intent_generation: int | None = None,
        _recovery_receipt: ContainerRecoveryCleanup | None = None,
        respect_end_snapshot_hold: bool = False,
    ) -> WorkspaceCleanupOutcome:
        """Reconcile after taking the dedicated cross-replica mutation guard."""

        get_intent = getattr(
            type(self._db),
            "get_managed_repository_workspace_cleanup_intent",
            None,
        )
        claim_intent = getattr(
            type(self._db),
            "claim_managed_repository_workspace_cleanup_intent",
            None,
        )
        settle_intent = getattr(
            type(self._db),
            "settle_managed_repository_workspace_cleanup_intent",
            None,
        )
        supersede_intent = getattr(
            type(self._db),
            "supersede_managed_repository_workspace_cleanup_intent",
            None,
        )
        if not all(
            callable(method)
            for method in (get_intent, claim_intent, settle_intent, supersede_intent)
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        intent = await get_intent(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            runtime_incarnation=expected_runtime_incarnation,
            intent_generation=intent_generation,
        )
        if not isinstance(intent, dict):
            return _WORKSPACE_CLEANUP_RETRYABLE
        if _recovery_receipt is not None and not _recovery_receipt.matches_intent(
            intent
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        if intent.get("result_kind") == "settled":
            if (
                owner.kind == "session"
                and intent.get("resource_policy") == "terminal_reclaim"
            ):
                if not await self._db.restore_settled_thread_workspace_cleanup_projection(
                    owner.id,
                    runtime_incarnation=expected_runtime_incarnation,
                    intent_generation=int(intent["intent_generation"]),
                ):
                    return _WORKSPACE_CLEANUP_RETRYABLE
            return WorkspaceCleanupOutcome("settled", int(intent["intent_generation"]))
        if intent.get("result_kind") == "superseded":
            return WorkspaceCleanupOutcome(
                "superseded", int(intent["intent_generation"])
            )
        if str(intent.get("target_disposition") or "") == "ambiguous":
            return _WORKSPACE_CLEANUP_RETRYABLE
        if respect_end_snapshot_hold and (
            await self._end_snapshot_hold_blocks(owner, intent)
            or await self._cut_off_job_end_is_kept(owner, expected_runtime_incarnation)
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE

        if (
            _recovery_receipt is not None
            and not await self._db.workspace_recovery_cleanup_is_current(
                _recovery_receipt.as_dict()
            )
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        if intent.get("resources_captured_at") is None:
            suspended_value = intent.get("suspended_at")
            intent = await self.prepare_workspace_cleanup_intent(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
                target_disposition=str(intent["target_disposition"]),
                reclaim_shared_resources=bool(intent.get("reclaim_shared_resources")),
                suspended_at=(
                    suspended_value.isoformat()
                    if hasattr(suspended_value, "isoformat")
                    else suspended_value
                ),
                snapshot_restore_required=bool(intent.get("snapshot_restore_required")),
                allow_orphan=(str(intent.get("intent_source")) == "orphan"),
                _mutation_guard_held=True,
            )
            if (
                not isinstance(intent, dict)
                or intent.get("resources_captured_at") is None
            ):
                return _WORKSPACE_CLEANUP_RETRYABLE

        if _recovery_receipt is not None and not _recovery_receipt.matches_intent(
            intent
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        claimant = str(intent.get("claimed_by") or f"container-provisioner:{uuid4()}")
        claimed = await claim_intent(
            self._db,
            str(intent["id"]),
            claimant=claimant,
            lease_seconds=300,
        )
        if not isinstance(claimed, dict):
            return _WORKSPACE_CLEANUP_RETRYABLE
        intent = claimed
        if _recovery_receipt is not None:
            if not _recovery_receipt.matches_intent(intent):
                return _WORKSPACE_CLEANUP_RETRYABLE
            intent = {**intent, "_recovery_receipt": _recovery_receipt.as_dict()}
            if not await self._cleanup_claim_is_current(intent, claimant=claimant):
                return _WORKSPACE_CLEANUP_RETRYABLE
        captured_pod_uid = intent.get("pod_uid")
        if captured_pod_uid is not None and str(captured_pod_uid) != str(
            expected_runtime_incarnation
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        deletion = await self.delete_workspace_with_outcome(
            owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            wait_for_exact_absence=True,
            **(
                {"captured_teardown_uid": str(captured_pod_uid)}
                if captured_pod_uid is not None
                else {}
            ),
            cleanup_intent=intent,
            _mutation_guard_held=True,
        )
        if deletion.stale_target_settled:
            if await supersede_intent(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope="workspace_container",
                runtime_incarnation=expected_runtime_incarnation,
                claimant=claimant,
                claim_token=int(intent["claim_token"]),
            ):
                return WorkspaceCleanupOutcome(
                    "superseded", int(intent["intent_generation"])
                )
            return _WORKSPACE_CLEANUP_RETRYABLE
        if not deletion.current_deleted or not await self._cleanup_claim_is_current(
            intent, claimant=claimant
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE

        if bool(intent.get("reclaim_shared_resources")):
            # A terminal reclaim waits for every pre-intent create request to
            # cross its bounded Kubernetes call, then checks the stable name
            # before each irreversible delete. New create paths are fenced by
            # the pending DB intent; a surviving same-name Pod fails closed.
            if (
                not await self._terminal_cleanup_claim_is_current(
                    intent, claimant=claimant
                )
                or await self.workspace_pod_authority(
                    owner,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                )
                != "exact_absent"
            ):
                return _WORKSPACE_CLEANUP_RETRYABLE
            pvc_uid = intent.get("pvc_uid")
            volume_decision = (
                "delete"
                if pvc_uid is None
                else await self._job_volume_decision(
                    owner,
                    pvc_uid=str(pvc_uid),
                    runtime_incarnation=expected_runtime_incarnation,
                )
            )
            if pvc_uid is None:
                pvc_absent = await self._earlier_runtime_claim_is_absent(owner)
            elif volume_decision != "delete":
                # Kept: the clean-up ends without the claim, and whoever saves
                # its files deletes it (``reclaim_kept_job_volume``).
                pvc_absent = volume_decision == "keep"
            else:
                pvc_outcome = await self._delete_pvc_outcome(
                    _pvc_name_for(owner),
                    expected_owner=owner,
                    expected_uid=str(pvc_uid),
                    wait_for_absence_seconds=_TERMINAL_PVC_ABSENCE_WAIT_SECONDS,
                )
                pvc_absent = pvc_outcome.captured_absent
                if pvc_outcome.replacement_present:
                    self._log_other_claim_left(owner)
                    pvc_absent = True
                if pvc_absent and owner.kind == "job":
                    await drop_final_save(
                        self._db, job_id=owner.id, pvc_uid=str(pvc_uid)
                    )
            if not pvc_absent or not await self._cleanup_claim_is_current(
                intent, claimant=claimant
            ):
                return _WORKSPACE_CLEANUP_RETRYABLE
            if (
                not await self._terminal_cleanup_claim_is_current(
                    intent, claimant=claimant
                )
                or await self.workspace_pod_authority(
                    owner,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                )
                != "exact_absent"
            ):
                return _WORKSPACE_CLEANUP_RETRYABLE
            service_uid = intent.get("service_uid")
            if service_uid is None:
                service_absent = await self._captured_workspace_resource_is_absent(
                    owner, resource="service"
                )
            else:
                service_outcome = await self._delete_service_outcome(
                    owner,
                    require_exact_owner=True,
                    expected_uid=str(service_uid),
                )
                service_absent = service_outcome.captured_absent
            if not service_absent:
                return _WORKSPACE_CLEANUP_RETRYABLE
        else:
            # The headless Service goes on EVERY settled cleanup, not only a
            # terminal reclaim. ``release_workspace`` rules on this in its own
            # docstring — it is 409-idempotent to recreate on the next
            # ``create_workspace``, so unlike the volume it costs nothing to
            # lose — and both sibling teardown paths already honour it
            # (``release_absent_workspace`` unconditionally,
            # ``_release_pinned_retirement_workspace`` on the captured uid
            # alone). Keeping it only here left a Service outliving its Pod
            # after every non-permanent End, and a Service that survives its
            # Pod is a stale selector waiting to name a successor.
            #
            # The volume is the opposite case and stays gated: an ``ended``
            # thread is resumable, so its PVC is reclaimed only once the thread
            # row itself is gone (``workspace_manager._is_volume_reclaimable``).
            #
            # Fences, in order: the Pod for this exact incarnation is already
            # proven gone (``deletion.current_deleted`` above came from a
            # ``wait_for_exact_absence`` delete), the mutation guard is held,
            # and the delete names the captured Service uid so a successor's
            # Service is never touched. ``_delete_service`` — not the stricter
            # ``captured_absent`` the terminal branch needs — is deliberate and
            # matches ``_release_pinned_retirement_workspace``: a same-name
            # replacement means our captured Service is already gone, which is
            # success here, while a refused API call still fails closed. The
            # terminal branch must instead prove exact absence, because settling
            # a reclaim is irreversible.
            service_uid = intent.get("service_uid")
            if service_uid is not None and not await self._delete_service(
                owner,
                require_exact_owner=True,
                expected_uid=str(service_uid),
            ):
                return _WORKSPACE_CLEANUP_RETRYABLE

        if not await self._cleanup_claim_is_current(intent, claimant=claimant):
            return _WORKSPACE_CLEANUP_RETRYABLE
        settled = await settle_intent(
            self._db,
            owner.id,
            owner_kind=("thread" if owner.kind == "session" else "job"),
            scope="workspace_container",
            runtime_incarnation=expected_runtime_incarnation,
            intent_generation=int(intent["intent_generation"]),
            claimant=claimant,
            claim_token=int(intent["claim_token"]),
            **(
                {"recovery_receipt": _recovery_receipt.as_dict()}
                if _recovery_receipt is not None
                else {}
            ),
            # How the retired runtime ended, read before its delete.
            **(
                {"termination": deletion.termination.as_dict()}
                if deletion.termination is not None
                and owner.kind == "job"
                and deletion.termination.pod_uid == str(expected_runtime_incarnation)
                else {}
            ),
        )
        if not settled:
            return _WORKSPACE_CLEANUP_RETRYABLE
        await workspace_metering.close_interval(self._db, owner)
        return WorkspaceCleanupOutcome("settled", int(intent["intent_generation"]))

    async def prepare_ide_cleanup_intent(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str,
        target_disposition: Literal["expired", "deleted"] = "expired",
        allow_orphan: bool = False,
        allow_stale_predecessor: bool = False,
        admission_source: Literal["automatic", "explicit"] = "explicit",
        claimant: str | None = None,
    ) -> dict[str, Any] | None:
        """Persist and capture one exact IDE cleanup generation DB-first.

        ``claimant`` claims and captures under the caller's own live lease,
        as the reconciler does for an intent it holds; without it a fresh
        capture claimant is used.
        """

        if self._db is None or not self._k8s_available:
            return None
        try:
            runtime = _canonical_runtime_uuid(
                expected_runtime_incarnation, label="IDE cleanup runtime"
            )
        except ValueError:
            return None
        owner = WorkspaceOwner.job(job_id)
        get_intent = getattr(
            type(self._db),
            "get_managed_repository_workspace_cleanup_intent",
            None,
        )
        prepare = getattr(
            type(self._db),
            "prepare_managed_repository_workspace_cleanup_intent",
            None,
        )
        claim = getattr(
            type(self._db),
            "claim_managed_repository_workspace_cleanup_intent",
            None,
        )
        capture = getattr(
            type(self._db),
            "record_managed_repository_workspace_cleanup_resources",
            None,
        )
        if not all(callable(method) for method in (prepare, claim, capture)):
            return None
        existing = (
            await get_intent(
                self._db,
                job_id,
                owner_kind="job",
                scope="ide",
                runtime_incarnation=runtime,
            )
            if callable(get_intent)
            else None
        )
        automatic_admission_enabled = False
        if not isinstance(existing, dict) and admission_source == "automatic":
            automatic_admission_enabled = (
                await self._workspace_cleanup_automatic_admission_is_safe(
                    owner, scope="ide"
                )
            )
            if not automatic_admission_enabled:
                return None
        prepared = existing
        if not isinstance(prepared, dict):
            prepared = await prepare(
                self._db,
                job_id,
                owner_kind="job",
                scope="ide",
                runtime_incarnation=runtime,
                target_disposition=target_disposition,
                reclaim_shared_resources=False,
                pod_uid=runtime,
                resources_captured=False,
                allow_orphan=allow_orphan,
                allow_stale_predecessor=allow_stale_predecessor,
                admission_source=admission_source,
                automatic_admission_enabled=automatic_admission_enabled,
            )
        if not isinstance(prepared, dict):
            return None
        if (
            prepared.get("resources_captured_at") is not None
            and isinstance(prepared.get("claimed_by"), str)
            and prepared.get("claimed_by")
            and await self._cleanup_claim_is_current(
                prepared, claimant=str(prepared["claimed_by"])
            )
        ):
            return prepared
        if claimant is None:
            claimant = f"ide-cleanup-capture:{uuid4()}"
        claimed = await claim(
            self._db,
            str(prepared["id"]),
            claimant=claimant,
            lease_seconds=300,
        )
        if not isinstance(claimed, dict):
            return None
        if allow_stale_predecessor:
            captured = await capture(
                self._db,
                str(prepared["id"]),
                claimant=claimant,
                claim_token=int(claimed["claim_token"]),
                pod_uid=runtime,
                seed_configmap_uid=None,
                pvc_uid=None,
                service_uid=None,
            )
            return captured if isinstance(captured, dict) else None
        pod_name = f"ide-{job_id[:12]}"
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            observed = self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
                expected_pod_name=pod_name,
                expected_component="ide-session",
            )
            if observed != runtime:
                return None
            seed_name = self._require_stateless_pod_storage_binding(
                pod,
                owner=owner,
                expected_pvc_name=None,
                expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
                expected_pod_name=pod_name,
            )
            seed_uid = None
            if seed_name is not None:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_name,
                    namespace=self._namespace,
                )
                seed_uid = self._require_stateless_seed_configmap_identity(
                    seed, owner=owner, pod_name=pod_name
                )
                self._require_seed_configmap_pod_owner_reference(
                    seed,
                    pod_name=pod_name,
                    runtime_incarnation=runtime,
                )
        except Exception:
            return None
        captured = await capture(
            self._db,
            str(prepared["id"]),
            claimant=claimant,
            claim_token=int(claimed["claim_token"]),
            pod_uid=runtime,
            seed_configmap_uid=seed_uid,
            pvc_uid=None,
            service_uid=None,
        )
        return captured if isinstance(captured, dict) else None

    async def reconcile_ide_cleanup_intent(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str,
        intent_generation: int | None = None,
    ) -> WorkspaceCleanupOutcome:
        """Delete and atomically settle one exact IDE cleanup generation."""

        if self._db is None or not self._k8s_available:
            return _WORKSPACE_CLEANUP_RETRYABLE
        owner = WorkspaceOwner.job(job_id)
        async with self._workspace_mutation_guard(owner, scope="ide") as mutation_owned:
            if not mutation_owned:
                return _WORKSPACE_CLEANUP_RETRYABLE
            return await self._reconcile_ide_cleanup_intent_guarded(
                job_id,
                expected_runtime_incarnation=expected_runtime_incarnation,
                intent_generation=intent_generation,
            )

    async def _reconcile_ide_cleanup_intent_guarded(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str,
        intent_generation: int | None = None,
    ) -> WorkspaceCleanupOutcome:
        """Reconcile IDE deletion with the owner/scope guard held."""

        get_intent = getattr(
            type(self._db),
            "get_managed_repository_workspace_cleanup_intent",
            None,
        )
        claim = getattr(
            type(self._db),
            "claim_managed_repository_workspace_cleanup_intent",
            None,
        )
        settle = getattr(
            type(self._db),
            "settle_managed_repository_workspace_cleanup_intent",
            None,
        )
        supersede = getattr(
            type(self._db),
            "supersede_managed_repository_workspace_cleanup_intent",
            None,
        )
        if not all(
            callable(method) for method in (get_intent, claim, settle, supersede)
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        intent = await get_intent(
            self._db,
            job_id,
            owner_kind="job",
            scope="ide",
            runtime_incarnation=expected_runtime_incarnation,
            intent_generation=intent_generation,
        )
        if not isinstance(intent, dict):
            return _WORKSPACE_CLEANUP_RETRYABLE
        if intent.get("result_kind") in {"settled", "superseded"}:
            return WorkspaceCleanupOutcome(
                str(intent["result_kind"]), int(intent["intent_generation"])
            )
        claimant = str(intent.get("claimed_by") or f"ide-cleanup:{uuid4()}")
        claimed = await claim(
            self._db,
            str(intent["id"]),
            claimant=claimant,
            lease_seconds=300,
        )
        if not isinstance(claimed, dict):
            return _WORKSPACE_CLEANUP_RETRYABLE
        if claimed.get("resources_captured_at") is None:
            # The terminal trigger admits the IDE intent uncaptured, and the
            # deletion refuses an uncaptured intent. Capture it first under
            # this pass's own claim, as the workspace reconciler does. The
            # capture re-claims with the same claimant under its live lease,
            # which keeps the claim token; ``claimed`` is the captured row.
            claimed = await self.prepare_ide_cleanup_intent(
                job_id,
                expected_runtime_incarnation=expected_runtime_incarnation,
                target_disposition=str(intent["target_disposition"]),
                claimant=claimant,
            )
            if (
                not isinstance(claimed, dict)
                or claimed.get("resources_captured_at") is None
            ):
                return _WORKSPACE_CLEANUP_RETRYABLE
        deletion = await self.delete_ide_pod_with_outcome(
            job_id,
            expected_runtime_incarnation=expected_runtime_incarnation,
            cleanup_intent=claimed,
            _mutation_guard_held=True,
        )
        if deletion.stale_target_settled:
            if await supersede(
                self._db,
                job_id,
                owner_kind="job",
                scope="ide",
                runtime_incarnation=expected_runtime_incarnation,
                claimant=claimant,
                claim_token=int(claimed["claim_token"]),
            ):
                return WorkspaceCleanupOutcome(
                    "superseded", int(claimed["intent_generation"])
                )
            return _WORKSPACE_CLEANUP_RETRYABLE
        if not deletion.current_deleted or not await self._cleanup_claim_is_current(
            claimed, claimant=claimant
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        if not await settle(
            self._db,
            job_id,
            owner_kind="job",
            scope="ide",
            runtime_incarnation=expected_runtime_incarnation,
            intent_generation=int(claimed["intent_generation"]),
            claimant=claimant,
            claim_token=int(claimed["claim_token"]),
        ):
            return _WORKSPACE_CLEANUP_RETRYABLE
        return WorkspaceCleanupOutcome("settled", int(claimed["intent_generation"]))

    async def reconcile_pending_workspace_cleanup_intents(
        self,
        *,
        limit: int = 25,
    ) -> dict[str, int]:
        """Boundedly retry durable cleanup intents after process restart."""

        self._store_is_silent = False
        # The rollout flag controls discovery/start of autonomous historical
        # work.  It must not strand a generation that an explicit lifecycle
        # request already committed before its process crashed.
        await self.reconcile_pending_workspace_creation_reservations(limit=limit)
        if await self._workspace_cleanup_automatic_admission_is_safe():
            await self._reconcile_stale_or_orphan_workspace_finalizers(limit=limit)
        list_pending = getattr(
            type(self._db),
            "list_pending_managed_repository_workspace_cleanup_intents",
            None,
        )
        if not callable(list_pending):
            return {"settled": 0, "superseded": 0, "retryable": 0}
        rows = [
            *await list_pending(self._db, limit=limit),
            *await self._held_session_ends_whose_pod_has_stopped(limit=limit),
        ]
        counts = {"settled": 0, "superseded": 0, "retryable": 0}
        for intent in rows:
            # A durable generation owns cleanup independently of the current
            # rollout flag and source classification. Dark mode prevents new
            # automatic admission/discovery above; it must never strand an
            # already-committed historical or orphan generation mid-delete.
            owner = (
                WorkspaceOwner.session(str(intent["owner_id"]))
                if intent["owner_kind"] == "thread"
                else WorkspaceOwner.job(str(intent["owner_id"]))
            )
            try:
                if intent["scope"] == "workspace_container":
                    outcome = await self.reconcile_workspace_cleanup_intent(
                        owner,
                        expected_runtime_incarnation=str(intent["runtime_incarnation"]),
                        intent_generation=int(intent["intent_generation"]),
                        respect_end_snapshot_hold=True,
                    )
                else:
                    outcome = await self.reconcile_ide_cleanup_intent(
                        str(intent["owner_id"]),
                        expected_runtime_incarnation=str(intent["runtime_incarnation"]),
                        intent_generation=int(intent["intent_generation"]),
                    )
            except TimeoutError:
                # A request held the owner's guard longer than this pass
                # waits for it: that owner waits for the next pass, the
                # intents listed after it do not.
                logger.info(
                    "Workspace cleanup of %s %s timed out; it is retried on the "
                    "next pass",
                    owner.kind,
                    owner.id,
                )
                counts["retryable"] += 1
                continue
            counts[outcome.state] += 1
        return counts

    async def _held_session_ends_whose_pod_has_stopped(
        self, *, limit: int
    ) -> list[dict[str, Any]]:
        """The next page of the intents that ending Sessions hold, without
        those whose Pod still has the home folder or cannot be read."""

        list_held = getattr(
            type(self._db), "list_session_end_held_workspace_cleanup_intents", None
        )
        if not callable(list_held):
            return []
        held = await list_held(
            self._db, limit=limit, after_generation=self._held_session_end_page
        )
        self._held_session_end_page = (
            int(held[-1]["intent_generation"]) if len(held) == limit else 0
        )
        return [
            intent
            for intent in held
            if await self._workspace_pod_has_stopped(
                WorkspaceOwner.session(str(intent["owner_id"])),
                intent["runtime_incarnation"],
            )
        ]

    async def _reconcile_stale_or_orphan_workspace_finalizers(
        self,
        *,
        limit: int,
    ) -> None:
        """Discover retained exact terminal Pods missing a 0197 intent.

        Only an absent owner or an owner already naming a different valid
        runtime is eligible.  Current runtimes—including unresolved terminal
        thread retirement—remain fail-closed for their explicit lifecycle
        owner instead of being guessed clean by the historical sweeper.
        """

        if self._db is None or not self._k8s_available or limit < 1:
            return
        owner_exists = getattr(
            type(self._db), "managed_repository_workspace_owner_exists", None
        )
        stale = getattr(
            type(self._db),
            "managed_repository_workspace_runtime_is_different_valid",
            None,
        )
        if not callable(owner_exists) or not callable(stale):
            return
        try:
            listed = await self._bounded_kubernetes_call(
                self._core_api.list_namespaced_pod,
                namespace=self._namespace,
                label_selector="srw.io/component=agent-workspace",
            )
        except Exception:
            return
        considered = 0
        for pod in getattr(listed, "items", None) or []:
            if considered >= limit:
                break
            finalizers = getattr(getattr(pod, "metadata", None), "finalizers", None)
            if not isinstance(finalizers, (list, tuple)) or (
                STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER not in finalizers
            ):
                continue
            labels = getattr(getattr(pod, "metadata", None), "labels", None)
            if not isinstance(labels, dict):
                continue
            job_id = labels.get("srw/job-id")
            thread_id = labels.get("srw/thread-id")
            if bool(job_id) is bool(thread_id):
                continue
            owner = (
                WorkspaceOwner.session(str(thread_id))
                if thread_id
                else WorkspaceOwner.job(str(job_id))
            )
            try:
                owner_id = str(UUID(owner.id))
                runtime = _canonical_runtime_uuid(
                    str(getattr(getattr(pod, "metadata", None), "uid", "") or ""),
                    label="retained workspace Pod UID",
                )
            except (TypeError, ValueError):
                continue
            component = str(labels.get("srw/component") or "")
            if component == "ide-session" and owner.kind != "job":
                continue
            scope = "ide" if component == "ide-session" else "workspace_container"
            expected_name = f"ide-{owner_id[:12]}" if scope == "ide" else owner.pod_name
            if str(getattr(getattr(pod, "metadata", None), "name", "") or "") != (
                expected_name
            ):
                continue
            exists = await owner_exists(
                self._db,
                owner_id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
            )
            eligible = exists is False
            if exists is True:
                eligible = bool(
                    await stale(
                        self._db,
                        owner_id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope=scope,
                        runtime_incarnation=runtime,
                    )
                )
            if not eligible:
                continue
            considered += 1
            await self._release_process_zero_finalizer(
                owner,
                pod_name=expected_name,
                expected_runtime_incarnation=runtime,
                scope=scope,
                expected_component=("ide-session" if scope == "ide" else None),
                admission_source="automatic",
            )

    async def _reconcile_claimed_workspace_creation_reservation(
        self,
        reservation: dict[str, Any],
        *,
        _mutation_guard_held: bool = False,
    ) -> Literal["handed_off", "aborted", "retryable"]:
        """Reconcile one freshly claimed cancellation, independent of sweeps.

        The cleanup record that a Job's creation, or a Session's given-back
        start or restore, is handed to carries the Pod's names, whichever path
        converts it (:func:`_is_given_back_start`,
        :func:`_is_given_back_restore_creation`, ruling P2-R21).
        """

        if self._db is None:
            return "retryable"
        owner = (
            WorkspaceOwner.session(str(reservation["owner_id"]))
            if reservation["owner_kind"] == "thread"
            else WorkspaceOwner.job(str(reservation["owner_id"]))
        )
        if not _mutation_guard_held:
            scope = str(reservation.get("scope") or "")
            if scope not in {"workspace_container", "ide"}:
                return "retryable"
            async with self._workspace_mutation_guard(owner, scope=scope) as owned:
                if not owned:
                    return "retryable"
                return await self._reconcile_claimed_workspace_creation_reservation(
                    reservation, _mutation_guard_held=True
                )
        quiescent = getattr(
            type(self._db),
            "managed_repository_workspace_creation_effects_are_quiescent",
            None,
        )
        if not callable(quiescent) or not await quiescent(
            self._db,
            owner.id,
            owner_kind=str(reservation["owner_kind"]),
            scope=str(reservation["scope"]),
            reservation_generation=int(reservation["reservation_generation"]),
        ):
            return "retryable"
        if (
            str(reservation.get("phase") or "") == "reserved"
            and reservation.get("external_mutation_started_at") is None
        ):
            if reservation.get("settled_at") is not None:
                return "aborted"
            abort = getattr(
                type(self._db),
                "abort_managed_repository_workspace_creation_reservation",
                None,
            )
            return (
                "aborted"
                if callable(abort)
                and await abort(
                    self._db,
                    owner.id,
                    owner_kind=str(reservation["owner_kind"]),
                    scope=str(reservation["scope"]),
                    reservation_generation=int(reservation["reservation_generation"]),
                    claimant=str(reservation["claimed_by"]),
                    claim_token=int(reservation["claim_token"]),
                )
                else "retryable"
            )

        pod_name = (
            f"ide-{owner.id[:12]}" if reservation["scope"] == "ide" else owner.pod_name
        )
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            runtime = self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
                expected_pod_name=pod_name,
                expected_component=(
                    "ide-session" if reservation["scope"] == "ide" else None
                ),
            )
            self._require_workspace_creation_reservation_annotation(
                pod,
                reservation_id=str(reservation["id"]),
            )
        except Exception as error:
            if getattr(error, "status", None) != 404:
                return "retryable"
            if await self._reconcile_cancelled_pre_pod_creation(owner, reservation):
                return "aborted"
            if (
                owner.kind != "job"
                or reservation.get("operation_kind") != "restore"
                or reservation.get("runtime_incarnation") is None
            ):
                return "retryable"
            # The Job's record names the wake's Pod, and that Pod is gone: its
            # clean-up record takes over what the creation recorded of it.
            pod, runtime = None, str(reservation["runtime_incarnation"])
        if not await self._authorize_cancelled_creation_runtime(
            owner,
            reservation,
            scope=str(reservation["scope"]),
            runtime_incarnation=runtime,
        ):
            return "retryable"
        if await self._cancelled_pod_was_never_published(owner, reservation):
            if pod is None:
                # The Pod is gone; its volume, seed or Service is still going.
                return "retryable"
            removed = await self._remove_unpublished_cancelled_pod(
                owner, reservation, pod=pod, runtime_incarnation=runtime
            ) and await self._reconcile_cancelled_pre_pod_creation(owner, reservation)
            return "aborted" if removed else "retryable"
        if pod is not None and not await self._capture_cancelled_runtime_resources(
            owner,
            reservation,
            pod=pod,
            runtime_incarnation=runtime,
        ):
            return "retryable"
        convert = getattr(
            type(self._db),
            "convert_cancelled_workspace_creation_to_cleanup_intent",
            None,
        )
        if not callable(convert):
            return "retryable"
        # B may not be the owner's last runtime: a permanent Delete later
        # proves its names absent by this location
        # (reclaim_job_workspace_history, reclaim_stateless_workspace_history).
        resource_location = (
            self.workspace_cleanup_location(owner)
            if _is_given_back_restore_creation(reservation)
            or _is_given_back_start(reservation)
            or (
                owner.kind == "job"
                and reservation.get("scope") == "workspace_container"
            )
            else None
        )
        intent = await convert(
            self._db,
            owner.id,
            owner_kind=str(reservation["owner_kind"]),
            scope=str(reservation["scope"]),
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
            runtime_incarnation=runtime,
            allow_existing_terminal_intent=(
                await self._cancelled_creation_may_reuse_terminal_intent(
                    owner, reservation, pod=pod
                )
            ),
            **(
                {"resource_location": resource_location}
                if resource_location is not None
                else {}
            ),
        )
        return "handed_off" if isinstance(intent, dict) else "retryable"

    async def _cancelled_pod_was_never_published(
        self, owner: WorkspaceOwner, reservation: dict[str, Any]
    ) -> bool:
        """Whether a Job's cancelled creation bound a Pod its record never named.

        The record still names the Pod before it: the answer to the new Pod's
        create was lost, or a restart came between its bind and its publish.
        No clean-up record can name such a Pod, so the creation removes it.
        """

        runtime = reservation.get("runtime_incarnation")
        return bool(
            owner.kind == "job"
            and reservation.get("scope") == "workspace_container"
            and runtime is not None
            and await self._db.managed_repository_workspace_runtime_is_different_valid(
                owner.id,
                owner_kind="job",
                scope="workspace_container",
                runtime_incarnation=str(runtime),
            )
        )

    async def _remove_unpublished_cancelled_pod(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        pod: Any,
        runtime_incarnation: str,
    ) -> bool:
        """Remove the exact Pod of :meth:`_cancelled_pod_was_never_published`.

        Under the cancelled creation's own claim, as its seed is. The Pod
        keeps its finalizer until all its containers have stopped, so its
        absence proves that nothing of it uses the volume. True once it is
        gone; each step can be repeated after a restart.
        """

        if not await self._cancelled_creation_claim_is_current(
            owner, reservation, scope="workspace_container"
        ):
            return False
        try:
            if pod.metadata.deletion_timestamp is None:
                await self._bounded_kubernetes_mutation(
                    self._core_api.delete_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                    grace_period_seconds=10,
                    body={
                        "preconditions": {"uid": runtime_incarnation},
                        "gracePeriodSeconds": 10,
                    },
                )
            if await self._wait_for_exact_workspace_pod_terminal(
                owner,
                expected_runtime_incarnation=runtime_incarnation,
                timeout=30,
            ):
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                finalizers = list(pod.metadata.finalizers or [])
                if (
                    STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER in finalizers
                    and await self._cancelled_creation_claim_is_current(
                        owner, reservation, scope="workspace_container"
                    )
                ):
                    slot = "/metadata/finalizers/" + str(
                        finalizers.index(STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER)
                    )
                    await self._bounded_kubernetes_mutation(
                        self._core_api.patch_namespaced_pod,
                        name=owner.pod_name,
                        namespace=self._namespace,
                        body=[
                            {
                                "op": "test",
                                "path": "/metadata/uid",
                                "value": runtime_incarnation,
                            },
                            {
                                "op": "test",
                                "path": slot,
                                "value": STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER,
                            },
                            {"op": "remove", "path": slot},
                        ],
                    )
            else:
                # Gone, or still running: a later pass asks again. Waiting on
                # here would keep the guard that Cancel of the job needs.
                authority = await self.workspace_pod_authority(
                    owner, expected_runtime_incarnation=runtime_incarnation
                )
                return authority == "exact_absent"
        except Exception as error:
            if getattr(error, "status", None) != 404:
                logger.warning(
                    "Pod %s of a cancelled creation of job %s is not removed yet: %s",
                    runtime_incarnation,
                    owner.id,
                    type(error).__name__,
                )
                return False
        return await self._wait_for_exact_workspace_pod_absent(
            owner, expected_runtime_incarnation=runtime_incarnation, timeout=30
        )

    async def _cancelled_creation_may_reuse_terminal_intent(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        pod: Any,
    ) -> bool:
        if owner.kind == "session":
            initial = await self._db.get_stateless_initial_creation_retirement(owner.id)
            if bool(
                initial is not None
                and initial["reservation_id"] == str(reservation["id"])
                and initial["namespace"] == self._namespace
                and initial["runtime_incarnation"]
                == str(reservation["runtime_incarnation"])
                and self._has_stateless_process_zero_finalizer(pod)
            ):
                return True
            retained = (
                await self._db.get_stateless_retained_startup_attention_retirement(
                    owner.id
                )
            )
            if (
                retained is None
                or retained["reservation_id"] != str(reservation["id"])
                or retained["namespace"] != self._namespace
                or retained["runtime_incarnation"]
                != str(reservation["runtime_incarnation"])
                or not self._has_stateless_process_zero_finalizer(pod)
            ):
                return False
            try:
                self._require_workspace_creation_reservation_annotation(
                    pod, reservation_id=retained["reservation_id"]
                )
                identity = await self.capture_workspace_teardown_identity(
                    owner,
                    expected_runtime_incarnation=retained["runtime_incarnation"],
                )
                if identity.pod_uid != retained["runtime_incarnation"] or any(
                    getattr(identity, field) != retained[field]
                    for field in ("pvc_uid", "service_uid", "seed_configmap_uid")
                ):
                    return False
                pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
                pvc = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                if (
                    self._require_stateless_pvc_identity(
                        pvc,
                        owner=owner,
                        pvc_name=pvc_name,
                        allow_any_storage_class=True,
                    )
                    != retained["pvc_uid"]
                ):
                    return False
            except Exception:
                return False
            return (
                await self._db.get_stateless_retained_startup_attention_retirement(
                    owner.id
                )
                == retained
            )
        if reservation.get("operation_kind") == "restore":
            # A wake cut off after its Pod was published: nobody worked in
            # that Pod, and what the Job saved is in the archive of its sleep.
            # The clean-up still stops the Pod before it takes the volume.
            return (
                reservation.get("cancel_target_disposition") == "deleted"
                and reservation.get("cancel_resource_policy") == "terminal_reclaim"
                and (pod is None or self._has_stateless_process_zero_finalizer(pod))
            )
        container_statuses = getattr(
            getattr(pod, "status", None), "container_statuses", None
        )
        phase = getattr(getattr(pod, "status", None), "phase", None)
        running_job = (
            phase == "Running"
            and isinstance(container_statuses, (list, tuple))
            and any(
                getattr(getattr(status, "state", None), "running", None) is not None
                for status in container_statuses
            )
        )
        stopped_job = phase in {"Failed", "Succeeded"} and _pod_has_exact_process_zero(
            pod
        )
        if owner.kind == "job" and not stopped_job:
            # The Pod of a failed Job goes like that of a cancelled one when
            # nobody can have worked in it. Otherwise it has files that are not
            # saved, and stays until it stops or a person decides: a stateless
            # Job that is being deleted cannot be resumed any more.
            try:
                job = await self._db.get_job(owner.id)
                if not job:
                    return False
                context = json_object(job.get("context"))
                if (
                    str(job.get("status") or "") == "failed"
                    and context.get("_stateless_delete_pending") is not True
                    and await UnsavedWorkspaces(self._db).may_hold_files(
                        owner.id,
                        context,
                        str(reservation["runtime_incarnation"]),
                        pod.metadata.creation_timestamp,
                    )
                ):
                    return False
            except Exception:
                return False
        if (
            owner.kind == "job"
            and reservation.get("cancel_target_disposition") == "deleted"
            and reservation.get("cancel_resource_policy") == "terminal_reclaim"
            and (running_job or stopped_job)
        ):
            # A Job may have started before its creation reservation settled,
            # then still be running or have exact Pod process-zero evidence.
            # The owner-locked conversion reuses only its exact unclaimed
            # terminal intent; cleanup retains the finalizer and SQL fences.
            return await self._creation_has_fresh_owned_storage(
                owner, reservation, pod=pod
            )
        return await self._cancelled_creation_has_fresh_unstarted_runtime(
            owner,
            reservation,
            pod=pod,
        )

    async def _cancelled_creation_has_fresh_unstarted_runtime(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        pod: Any,
    ) -> bool:
        """Gate terminal-intent reuse without bypassing a kept volume's archive.

        Called under the creation reconciler's mutation guard after exact Pod
        and reservation checks. Never-started status is not process-zero: the
        ordinary cleanup finalizer still proves termination before deletion.
        """

        return _pod_never_started_a_container(
            pod
        ) and await self._creation_has_fresh_owned_storage(owner, reservation, pod=pod)

    async def _creation_has_fresh_owned_storage(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        pod: Any,
    ) -> bool:
        """Verify fresh attempt storage without claiming that its processes stopped.

        The claim of a Job counts whichever of its starts made it: its clean-up
        deletes no claim before the files on it are saved.

        Initial Session End additionally proves the unused first-generation
        authority at SQL. It may retire an unpublished Running Pod, but still
        needs the exact all-container stop receipt before finalizer release.
        Other terminal-intent reuse retains the never-started check above.
        """
        if (
            owner.kind not in {"job", "session"}
            or reservation.get("scope") != "workspace_container"
            or reservation.get("operation_kind") != "create"
            or not self._has_stateless_process_zero_finalizer(pod)
        ):
            return False
        try:
            pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
            if pvc_name is None:
                return reservation.get("pvc_uid") is None
            pvc = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=pvc_name,
                namespace=self._namespace,
            )
            pvc_uid = self._require_stateless_pvc_identity(
                pvc, owner=owner, pvc_name=pvc_name, allow_any_storage_class=True
            )
            if str(reservation.get("pvc_uid") or "") != pvc_uid:
                return False
            if owner.kind == "job":
                return not await self._claim_is_foreign(owner, pvc)
            if await self._db.starts_before_were_given_up(
                owner.id, reservation_id=str(reservation["id"])
            ):
                # The first of them made the claim.
                return True
            self._require_workspace_creation_reservation_annotation(
                pvc, reservation_id=str(reservation["id"])
            )
            return True
        except Exception:
            return False

    async def reconcile_pending_workspace_creation_reservations(
        self,
        *,
        limit: int = 25,
    ) -> dict[str, int]:
        """Reclaim cancelled post-effect generations without minting a new one.

        Only explicitly cancelled generations are eligible.  The rollout flag
        gates discovery of historical work, not completion of a cancellation
        already committed by a supported lifecycle request.
        """

        counts = {"handed_off": 0, "aborted": 0, "retryable": 0}
        if self._db is None or not self._k8s_available:
            return counts
        list_pending = getattr(
            type(self._db),
            "list_pending_managed_repository_workspace_creation_reservations",
            None,
        )
        claim = getattr(
            type(self._db),
            "claim_managed_repository_workspace_creation_reconciliation",
            None,
        )
        if not all(callable(method) for method in (list_pending, claim)):
            return counts
        rows = await list_pending(self._db, limit=limit)
        for observed in rows:
            if observed.get("cancel_requested_at") is None:
                continue
            claimant = f"creation-reconciler:{uuid4()}"
            reservation = await claim(
                self._db,
                str(observed["id"]),
                claimant=claimant,
                lease_seconds=300,
            )
            if not isinstance(reservation, dict):
                counts["retryable"] += 1
                continue
            try:
                outcome = await self._reconcile_claimed_workspace_creation_reservation(
                    reservation
                )
            except Exception:
                # Its claim lapses and a later sweep retries it. Raising here
                # would also skip every other generation and all cleanup
                # intents behind them.
                logger.exception(
                    "Workspace creation reconciliation failed for reservation %s",
                    observed.get("id"),
                )
                outcome = "retryable"
            counts[outcome] += 1
        return counts

    async def _reconcile_cancelled_pre_pod_creation(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
    ) -> bool:
        """Clean exact partial resources for a generation with no accepted Pod,
        or whose Pod is gone and was never published.

        Pod absence is not treated as no-effect.  The deterministic seed,
        PVC, and Service are each inspected and their immutable UID is written
        to the still-claimed reservation before deletion.  Preserve-mode
        cleanup removes only the reservation-owned seed; terminal reclaim may
        additionally remove the captured shared resources.  The database then
        closes the cancellation and publishes its no-runtime projection in one
        owner-locked transaction.
        """

        if self._db is None:
            return False
        scope = str(reservation.get("scope") or "")
        if scope not in {"workspace_container", "ide"}:
            return False
        if (
            reservation.get("runtime_incarnation") is not None
            or reservation.get("pod_uid") is not None
        ) and not await self._cancelled_pod_was_never_published(owner, reservation):
            return False
        if not await self._cancelled_creation_claim_is_current(
            owner, reservation, scope=scope
        ):
            return False

        pod_name = f"ide-{owner.id[:12]}" if scope == "ide" else owner.pod_name
        seed_name = self._seed_configmap_name(pod_name)
        seed_uid = reservation.get("seed_configmap_uid")
        try:
            seed = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_config_map,
                name=seed_name,
                namespace=self._namespace,
            )
        except Exception as error:
            if getattr(error, "status", None) != 404:
                return False
            seed = None
        if seed is not None:
            try:
                observed_seed_uid = self._require_stateless_seed_configmap_identity(
                    seed,
                    owner=owner,
                    pod_name=pod_name,
                    creation_reservation_id=str(reservation["id"]),
                )
            except WorkspaceRuntimeAuthorityError:
                return False
            if seed_uid is not None and str(seed_uid) != observed_seed_uid:
                return False
            if seed_uid is None and not await self._record_cancelled_creation_resource(
                owner,
                reservation,
                scope=scope,
                resource_kind="seed",
                resource_uid=observed_seed_uid,
            ):
                return False
            seed_uid = observed_seed_uid
        elif seed_uid is not None:
            # Exact captured absence is sufficient; a same-name replacement
            # would have been visible above and refused by UID/annotation.
            seed_uid = str(seed_uid)

        if seed is not None:
            if not await self._cancelled_creation_claim_is_current(
                owner, reservation, scope=scope
            ) or not await self._delete_seed_configmap(
                pod_name,
                expected_owner=owner,
                expected_creation_reservation_id=str(reservation["id"]),
                expected_configmap_uid=str(seed_uid),
            ):
                return False

        policy = str(reservation.get("cancel_resource_policy") or "")
        if policy not in {"preserve", "terminal_reclaim"}:
            return False
        if scope == "workspace_container" and policy == "terminal_reclaim":
            # Use the deterministic resource identity, not today's PVC feature
            # flag: a successor may reconcile a generation created under a
            # different rollout/config value.
            pvc_name = _pvc_name_for(owner)
            if pvc_name:
                try:
                    pvc = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                except Exception as error:
                    if getattr(error, "status", None) != 404:
                        return False
                    pvc = None
                if pvc is not None and await self._claim_is_foreign(owner, pvc):
                    self._log_other_claim_left(owner)
                    pvc = None
                if pvc is not None:
                    try:
                        observed_pvc_uid = self._require_stateless_pvc_identity(
                            pvc,
                            owner=owner,
                            pvc_name=pvc_name,
                            allow_any_storage_class=True,
                        )
                    except WorkspaceRuntimeAuthorityError:
                        return False
                    recorded_pvc = reservation.get("pvc_uid")
                    if recorded_pvc is not None and str(recorded_pvc) != (
                        observed_pvc_uid
                    ):
                        return False
                    if (
                        recorded_pvc is None
                        and not await self._record_cancelled_creation_resource(
                            owner,
                            reservation,
                            scope=scope,
                            resource_kind="pvc",
                            resource_uid=observed_pvc_uid,
                        )
                    ):
                        return False
                    if not await self._terminal_cancelled_creation_claim_is_current(
                        owner, reservation
                    ):
                        return False
                    decision = await self._job_volume_decision(
                        owner, pvc_uid=observed_pvc_uid
                    )
                    if decision == "retry":
                        return False
                    if decision == "delete":
                        pvc_outcome = await self._delete_pvc_outcome(
                            pvc_name,
                            expected_owner=owner,
                            expected_uid=observed_pvc_uid,
                        )
                        if not pvc_outcome.captured_absent:
                            return False
                        if owner.kind == "job":
                            await drop_final_save(
                                self._db, job_id=owner.id, pvc_uid=observed_pvc_uid
                            )

            try:
                service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as error:
                if getattr(error, "status", None) != 404:
                    return False
                service = None
            if service is not None:
                try:
                    observed_service_uid = self._require_stateless_service_identity(
                        service, owner=owner
                    )
                except WorkspaceRuntimeAuthorityError:
                    return False
                recorded_service = reservation.get("service_uid")
                if recorded_service is not None and str(recorded_service) != (
                    observed_service_uid
                ):
                    return False
                if (
                    recorded_service is None
                    and not await self._record_cancelled_creation_resource(
                        owner,
                        reservation,
                        scope=scope,
                        resource_kind="service",
                        resource_uid=observed_service_uid,
                    )
                ):
                    return False
                if not await self._terminal_cancelled_creation_claim_is_current(
                    owner, reservation
                ):
                    return False
                service_outcome = await self._delete_service_outcome(
                    owner,
                    require_exact_owner=True,
                    expected_uid=observed_service_uid,
                )
                if not service_outcome.captured_absent:
                    return False

        settle_partial = getattr(
            type(self._db),
            "settle_cancelled_partial_workspace_creation_reservation",
            None,
        )
        return bool(
            callable(settle_partial)
            and await settle_partial(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope=scope,
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
            )
        )

    async def _capture_cancelled_runtime_resources(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        *,
        pod: Any,
        runtime_incarnation: str,
    ) -> bool:
        """Capture the immutable resource plan of a cancelled accepted Pod."""

        scope = str(reservation.get("scope") or "")
        pod_name = f"ide-{owner.id[:12]}" if scope == "ide" else owner.pod_name
        try:
            seed_name = self._require_stateless_pod_storage_binding(
                pod,
                owner=owner,
                expected_pvc_name=(
                    None if scope == "ide" else _UNSPECIFIED_RESOURCE_BINDING
                ),
                expected_seed_configmap=_UNSPECIFIED_RESOURCE_BINDING,
                expected_pod_name=pod_name,
            )
            if seed_name is not None:
                try:
                    seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=seed_name,
                        namespace=self._namespace,
                    )
                except Exception as error:
                    if getattr(error, "status", None) != 404:
                        raise
                else:
                    seed_uid = self._require_stateless_seed_configmap_identity(
                        seed,
                        owner=owner,
                        pod_name=pod_name,
                        creation_reservation_id=str(reservation["id"]),
                    )
                    self._require_seed_configmap_pod_owner_reference(
                        seed,
                        pod_name=pod_name,
                        runtime_incarnation=runtime_incarnation,
                    )
                    if not await self._record_cancelled_creation_resource(
                        owner,
                        reservation,
                        scope=scope,
                        resource_kind="seed",
                        resource_uid=seed_uid,
                    ):
                        return False
            if scope == "workspace_container":
                pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)
                if pvc_name is not None:
                    try:
                        pvc = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_persistent_volume_claim,
                            name=pvc_name,
                            namespace=self._namespace,
                        )
                    except Exception as error:
                        if getattr(error, "status", None) != 404:
                            raise
                    else:
                        # The creation recorded this exact claim before it
                        # made the Pod. Somebody deletes it now, and it goes
                        # only once the Pod is gone: nothing more to record.
                        # So is it when another claim has its name.
                        recorded = reservation.get("pvc_uid")
                        same = str(pvc.metadata.uid) == str(recorded)
                        if recorded is None or (
                            same and pvc.metadata.deletion_timestamp is None
                        ):
                            pvc_uid = self._require_stateless_pvc_identity(
                                pvc,
                                owner=owner,
                                pvc_name=pvc_name,
                                allow_any_storage_class=True,
                            )
                            if not await self._record_cancelled_creation_resource(
                                owner,
                                reservation,
                                scope=scope,
                                resource_kind="pvc",
                                resource_uid=pvc_uid,
                            ):
                                return False
                    try:
                        service = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_service,
                            name=owner.pod_name,
                            namespace=self._namespace,
                        )
                    except Exception as error:
                        if getattr(error, "status", None) != 404:
                            raise
                    else:
                        service_uid = self._require_stateless_service_identity(
                            service, owner=owner
                        )
                        if not await self._record_cancelled_creation_resource(
                            owner,
                            reservation,
                            scope=scope,
                            resource_kind="service",
                            resource_uid=service_uid,
                        ):
                            return False
        except Exception:
            return False
        return await self._cancelled_creation_claim_is_current(
            owner, reservation, scope=scope
        )

    async def delete_workspace_with_outcome(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str | None = None,
        wait_for_exact_absence: bool = False,
        exact_absence_timeout_seconds: float = 30.0,
        captured_teardown_uid: str | None = None,
        target_disposition: Literal["deleted", "suspended"] = "deleted",
        reclaim_shared_resources: bool = False,
        suspended_at: str | None = None,
        cleanup_intent: dict[str, Any] | None = None,
        _mutation_guard_held: bool = False,
    ) -> RuntimeDeletionOutcome:
        """Delete one exact workspace runtime and preserve stale successors."""
        if not self._k8s_available:
            return _RUNTIME_DELETION_REFUSED
        if not _mutation_guard_held:
            async with self._workspace_mutation_guard(
                owner, scope="workspace_container"
            ) as mutation_owned:
                if not mutation_owned:
                    return _RUNTIME_DELETION_REFUSED
                return await self.delete_workspace_with_outcome(
                    owner,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    wait_for_exact_absence=wait_for_exact_absence,
                    exact_absence_timeout_seconds=exact_absence_timeout_seconds,
                    captured_teardown_uid=captured_teardown_uid,
                    target_disposition=target_disposition,
                    reclaim_shared_resources=reclaim_shared_resources,
                    suspended_at=suspended_at,
                    cleanup_intent=cleanup_intent,
                    _mutation_guard_held=True,
                )
        if wait_for_exact_absence and expected_runtime_incarnation is None:
            return _RUNTIME_DELETION_REFUSED
        if captured_teardown_uid is not None and (
            expected_runtime_incarnation != captured_teardown_uid
        ):
            return _RUNTIME_DELETION_REFUSED
        if (
            cleanup_intent is None
            and expected_runtime_incarnation is not None
            and self._db is not None
        ):
            read_intent = getattr(
                type(self._db),
                "get_managed_repository_workspace_cleanup_intent",
                None,
            )
            if callable(read_intent):
                cleanup_intent = await read_intent(
                    self._db,
                    owner.id,
                    owner_kind=("thread" if owner.kind == "session" else "job"),
                    scope="workspace_container",
                    runtime_incarnation=str(expected_runtime_incarnation),
                )

        pod_name = owner.pod_name
        already_absent = False
        retained_for_process_zero = False
        observed_runtime_uid: str | None = None
        termination: WorkspaceTermination | None = None
        try:
            observed_pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            observed_runtime_uid = self._require_workspace_pod_owner(
                observed_pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
            retained_for_process_zero = self._has_stateless_process_zero_finalizer(
                observed_pod
            )
            if owner.kind == "job":
                termination = workspace_termination_from_pod(observed_pod)
            if expected_runtime_incarnation is not None and observed_runtime_uid != str(
                expected_runtime_incarnation
            ):
                if (
                    isinstance(cleanup_intent, dict)
                    and str(cleanup_intent.get("runtime_incarnation") or "")
                    == str(expected_runtime_incarnation)
                    and str(cleanup_intent.get("resource_policy") or "") == "preserve"
                    and cleanup_intent.get("resources_captured_at") is not None
                    and isinstance(cleanup_intent.get("claimed_by"), str)
                    and cleanup_intent.get("claimed_by")
                    and await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                    and await self._managed_repository_process_zero_replay_authority(
                        owner,
                        scope="workspace_container",
                        runtime_incarnation=str(expected_runtime_incarnation),
                    )
                    == "stale"
                ):
                    return _STALE_RUNTIME_SETTLED
                return _RUNTIME_DELETION_REFUSED
            if cleanup_intent is None and self._db is not None:
                cleanup_intent = await self.prepare_workspace_cleanup_intent(
                    owner,
                    expected_runtime_incarnation=observed_runtime_uid,
                    target_disposition=target_disposition,
                    reclaim_shared_resources=reclaim_shared_resources,
                    suspended_at=suspended_at,
                    _mutation_guard_held=True,
                )
                if cleanup_intent is None:
                    cleanup_intent = await self.prepare_workspace_cleanup_intent(
                        owner,
                        expected_runtime_incarnation=observed_runtime_uid,
                        target_disposition="deleted",
                        reclaim_shared_resources=False,
                        allow_stale_predecessor=True,
                        _mutation_guard_held=True,
                    )
                if (
                    not isinstance(cleanup_intent, dict)
                    or cleanup_intent.get("resources_captured_at") is None
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
            if self._db is not None and (
                not isinstance(cleanup_intent, dict)
                or cleanup_intent.get("resources_captured_at") is None
                or not isinstance(cleanup_intent.get("claimed_by"), str)
                or not cleanup_intent.get("claimed_by")
                or not await self._cleanup_claim_is_current(
                    cleanup_intent,
                    claimant=str(cleanup_intent["claimed_by"]),
                )
            ):
                return _RUNTIME_DELETION_REFUSED
            if (
                not retained_for_process_zero
                and not await self._ensure_managed_repository_process_zero_before_delete(
                    owner,
                    observed_pod,
                    observed_runtime_uid,
                )
            ):
                return _RUNTIME_DELETION_REFUSED
        except Exception as error:
            if getattr(error, "status", None) == 404:
                if self._db is not None and (
                    not isinstance(cleanup_intent, dict)
                    or cleanup_intent.get("resources_captured_at") is None
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                process_zero_uid: str | None = None
                if owner.kind == "session":
                    read_terminal = getattr(
                        type(self._db),
                        "get_stateless_thread_workspace_process_zero",
                        None,
                    )
                    if callable(read_terminal):
                        process_zero_uid = await read_terminal(
                            self._db,
                            owner.id,
                            expected_runtime_incarnation=(
                                str(expected_runtime_incarnation)
                                if expected_runtime_incarnation is not None
                                else None
                            ),
                        )
                if process_zero_uid is not None:
                    observed_runtime_uid = process_zero_uid
                elif (
                    owner.kind == "session"
                    and expected_runtime_incarnation is not None
                    and isinstance(cleanup_intent, dict)
                    and callable(
                        reclaim_receipt := getattr(
                            type(self._db),
                            "terminal_workspace_cleanup_process_zero_is_current",
                            None,
                        )
                    )
                    and await reclaim_receipt(
                        self._db,
                        owner.id,
                        runtime_incarnation=str(expected_runtime_incarnation),
                        intent_id=str(cleanup_intent["id"]),
                        claimant=str(cleanup_intent["claimed_by"]),
                        claim_token=int(cleanup_intent["claim_token"]),
                    )
                ):
                    # Soft End cleared the live UID. Only the locked permanent
                    # reclaim generation may consume its settled predecessor's
                    # exact receipt; ordinary current/stale callers gain nothing.
                    observed_runtime_uid = str(expected_runtime_incarnation)
                elif expected_runtime_incarnation is not None and self._db:
                    replay_authority = (
                        await self._managed_repository_process_zero_replay_authority(
                            owner,
                            scope="workspace_container",
                            runtime_incarnation=str(expected_runtime_incarnation),
                        )
                    )
                    if replay_authority == "stale":
                        # The exact predecessor is already absent and the owner
                        # now names a different protected runtime. Settle the
                        # lost response without clearing successor context or
                        # deleting its deterministic seed ConfigMap.
                        return _STALE_RUNTIME_SETTLED
                    if replay_authority == "current" or (
                        replay_authority is None
                        and await self._close_vanished_wake_pod(
                            owner, str(expected_runtime_incarnation)
                        )
                    ):
                        observed_runtime_uid = str(expected_runtime_incarnation)
                    else:
                        return _RUNTIME_DELETION_REFUSED
                else:
                    return _RUNTIME_DELETION_REFUSED
                already_absent = True
            else:
                logger.error(
                    "Refusing workspace Pod cleanup for %s %s: %s",
                    owner.kind,
                    owner.id,
                    error,
                )
                return _RUNTIME_DELETION_REFUSED
        try:
            if not already_absent:
                if (
                    not isinstance(cleanup_intent, dict)
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                delete_body: dict[str, Any] = {
                    "preconditions": {"uid": observed_runtime_uid}
                }
                if captured_teardown_uid is not None:
                    # Some apiservers do not honor the query parameter alone.
                    # Carry the same bound in DeleteOptions for durable S36 so
                    # it cannot inherit the Pod's ordinary 120-second grace
                    # and outlive the pinned agent's 60-second report timeout.
                    # Legacy/default-off callers retain their exact body.
                    delete_body["gracePeriodSeconds"] = 10
                await self._bounded_kubernetes_mutation(
                    self._core_api.delete_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                    grace_period_seconds=10,
                    body=delete_body,
                )
                logger.info(
                    "Workspace container deletion accepted: %s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
        except Exception as e:
            if hasattr(e, "status") and e.status == 404:
                already_absent = True
                logger.debug(
                    "Workspace container already deleted: %s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
            elif (
                hasattr(e, "status")
                and e.status == 409
                and captured_teardown_uid is not None
            ):
                # The apiserver applied the UID precondition atomically. A
                # conflict means the captured Pod is gone and a same-name
                # replacement now owns the name; never mutate that replacement
                # or its durable endpoint context.
                logger.debug(
                    "Captured workspace Pod already gone; preserving replacement: "
                    "%s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
                # The captured Pod is gone, but this grouped teardown must not
                # interpret that as authority over the captured PVC/Service:
                # the replacement may already be using those same objects.
                # Returning False makes S36 preserve the entire resource set.
                return _RUNTIME_DELETION_REFUSED
            else:
                logger.error(
                    "Failed to delete workspace container for %s %s: %s",
                    owner.kind,
                    owner.id,
                    e,
                )
                return _RUNTIME_DELETION_REFUSED

        if retained_for_process_zero and not already_absent:
            assert observed_runtime_uid is not None
            if not await self._wait_for_exact_workspace_pod_terminal(
                owner,
                expected_runtime_incarnation=observed_runtime_uid,
                timeout=exact_absence_timeout_seconds,
            ):
                return _RUNTIME_DELETION_REFUSED
            if (
                not isinstance(cleanup_intent, dict)
                or not isinstance(cleanup_intent.get("claimed_by"), str)
                or not cleanup_intent.get("claimed_by")
                or not await self._cleanup_claim_is_current(
                    cleanup_intent,
                    claimant=str(cleanup_intent["claimed_by"]),
                )
            ):
                return _RUNTIME_DELETION_REFUSED
            released_finalizer = (
                await self.release_stateless_workspace_process_zero_finalizer(
                    owner,
                    expected_runtime_incarnation=observed_runtime_uid,
                    _mutation_guard_held=True,
                )
            )
            if not released_finalizer:
                # A committed JSON Patch may lose its response. Re-probe only
                # the exact UID and its durable receipt before deciding.
                if (
                    await self.workspace_pod_authority(
                        owner,
                        expected_runtime_incarnation=observed_runtime_uid,
                    )
                    != "exact_absent"
                ):
                    return _RUNTIME_DELETION_REFUSED
                replay_authority = (
                    await self._managed_repository_process_zero_replay_authority(
                        owner,
                        scope="workspace_container",
                        runtime_incarnation=observed_runtime_uid,
                    )
                )
                if replay_authority == "stale":
                    return _STALE_RUNTIME_SETTLED
                if replay_authority != "current":
                    return _RUNTIME_DELETION_REFUSED
                already_absent = True
            # A finalizer is a deliberate process-zero retention boundary, so
            # even historical non-strict callers must not publish deletion
            # before its exact object has actually disappeared.
            wait_for_exact_absence = True

        if wait_for_exact_absence and not already_absent:
            absence_runtime_uid = (
                str(expected_runtime_incarnation)
                if expected_runtime_incarnation is not None
                else str(observed_runtime_uid or "")
            )
            if not absence_runtime_uid:
                return _RUNTIME_DELETION_REFUSED
            if not await self._wait_for_exact_workspace_pod_absent(
                owner,
                expected_runtime_incarnation=absence_runtime_uid,
                timeout=exact_absence_timeout_seconds,
            ):
                # DELETE acceptance is not runtime absence. Keep the immutable
                # UID and endpoint durable so terminal retirement cannot settle
                # or Resume consume a new one-shot create against a terminating
                # same-name object.
                return _RUNTIME_DELETION_REFUSED

        if observed_runtime_uid is not None:
            replay_authority = (
                await self._managed_repository_process_zero_replay_authority(
                    owner,
                    scope="workspace_container",
                    runtime_incarnation=observed_runtime_uid,
                )
            )
            if replay_authority == "stale":
                return _STALE_RUNTIME_SETTLED

        if (
            not isinstance(cleanup_intent, dict)
            or not isinstance(cleanup_intent.get("claimed_by"), str)
            or not cleanup_intent.get("claimed_by")
            or not await self._cleanup_claim_is_current(
                cleanup_intent,
                claimant=str(cleanup_intent["claimed_by"]),
            )
        ):
            return _RUNTIME_DELETION_REFUSED
        seed_deleted = await self._delete_seed_configmap(
            pod_name,
            expected_owner=owner,
            expected_pod_uid=observed_runtime_uid,
            expected_configmap_uid=(
                cleanup_intent.get("seed_configmap_uid")
                if isinstance(cleanup_intent, dict)
                else _UNSPECIFIED_RESOURCE_BINDING
            ),
        )
        if not seed_deleted:
            return _RUNTIME_DELETION_REFUSED
        # This operation owns only the exact Pod and its Pod-owned seed. Durable
        # context and shared PVC/Service settlement belong to the caller's
        # lifecycle-authorized release step. Keeping ``retiring_process_zero``
        # here lets migration 0197 fence every replacement bind until that step
        # has succeeded.
        if termination is not None and termination.pod_uid == observed_runtime_uid:
            return RuntimeDeletionOutcome("current_deleted", termination=termination)
        return _CURRENT_RUNTIME_DELETED

    async def delete_workspace(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str | None = None,
        wait_for_exact_absence: bool = False,
        exact_absence_timeout_seconds: float = 30.0,
        captured_teardown_uid: str | None = None,
        defer_context_clear: bool = False,
    ) -> bool:
        """Legacy wrapper; exact deletion now requires an explicit settlement.

        Pod/seed cleanup deliberately leaves the owner in
        ``retiring_process_zero``. A boolean caller cannot express the required
        shared-resource cleanup plus exact context CAS, so it must fail closed.
        """

        if owner.kind == "session" and self._db is not None:
            lane_probe = getattr(
                type(self._db),
                "stateless_thread_workspace_creation_requires_authority",
                None,
            )
            if callable(lane_probe):
                stateless = await lane_probe(self._db, owner.id)
                if stateless is False:
                    return await self._delete_pinned_workspace_legacy(
                        owner,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                        wait_for_exact_absence=wait_for_exact_absence,
                        exact_absence_timeout_seconds=exact_absence_timeout_seconds,
                        captured_teardown_uid=captured_teardown_uid,
                        defer_context_clear=defer_context_clear,
                    )
                if stateless is None:
                    return False
        del (
            expected_runtime_incarnation,
            wait_for_exact_absence,
            exact_absence_timeout_seconds,
            captured_teardown_uid,
            defer_context_clear,
        )
        logger.warning(
            "Refusing legacy boolean workspace deletion for %s %s; callers "
            "must use the typed deletion and exact settlement protocol",
            owner.kind,
            owner.id,
        )
        return False

    async def _delete_pinned_workspace_legacy(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str | None = None,
        wait_for_exact_absence: bool = False,
        exact_absence_timeout_seconds: float = 30.0,
        captured_teardown_uid: str | None = None,
        defer_context_clear: bool = False,
    ) -> bool:
        """Delete the workspace container for a job or persistent thread.

        Returns:
            True if deleted, False otherwise.
        """
        if not self._k8s_available:
            return False
        if wait_for_exact_absence and expected_runtime_incarnation is None:
            return False
        if captured_teardown_uid is not None and (
            expected_runtime_incarnation != captured_teardown_uid
        ):
            return False

        pod_name = owner.pod_name
        already_absent = False
        retained_for_process_zero = False
        observed_runtime_uid: str | None = None
        try:
            observed_pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            observed_runtime_uid = self._require_workspace_pod_owner(
                observed_pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
            retained_for_process_zero = self._has_stateless_process_zero_finalizer(
                observed_pod
            )
            if expected_runtime_incarnation is not None and observed_runtime_uid != str(
                expected_runtime_incarnation
            ):
                return False
            if (
                not retained_for_process_zero
                and not await self._ensure_managed_repository_process_zero_before_delete(
                    owner,
                    observed_pod,
                    observed_runtime_uid,
                )
            ):
                return False
        except Exception as error:
            if getattr(error, "status", None) == 404:
                process_zero_uid: str | None = None
                if owner.kind == "session":
                    read_terminal = getattr(
                        type(self._db),
                        "get_stateless_thread_workspace_process_zero",
                        None,
                    )
                    if callable(read_terminal):
                        process_zero_uid = await read_terminal(
                            self._db,
                            owner.id,
                            expected_runtime_incarnation=(
                                str(expected_runtime_incarnation)
                                if expected_runtime_incarnation is not None
                                else None
                            ),
                        )
                if process_zero_uid is not None:
                    observed_runtime_uid = process_zero_uid
                elif expected_runtime_incarnation is not None and self._db:
                    generic_zero = await self._db.managed_repository_workspace_process_zero_is_current(
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope="workspace_container",
                        provisioner="k8s",
                        runtime_incarnation=str(expected_runtime_incarnation),
                    )
                    if generic_zero:
                        observed_runtime_uid = str(expected_runtime_incarnation)
                    else:
                        return False
                else:
                    return False
                already_absent = True
            else:
                logger.error(
                    "Refusing workspace Pod cleanup for %s %s: %s",
                    owner.kind,
                    owner.id,
                    error,
                )
                return False
        try:
            if not already_absent:
                delete_body: dict[str, Any] = {
                    "preconditions": {"uid": observed_runtime_uid}
                }
                if captured_teardown_uid is not None:
                    # Some apiservers do not honor the query parameter alone.
                    # Carry the same bound in DeleteOptions for durable S36 so
                    # it cannot inherit the Pod's ordinary 120-second grace
                    # and outlive the pinned agent's 60-second report timeout.
                    # Legacy/default-off callers retain their exact body.
                    delete_body["gracePeriodSeconds"] = 10
                await self._bounded_kubernetes_call(
                    self._core_api.delete_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                    grace_period_seconds=10,
                    body=delete_body,
                )
                logger.info(
                    "Workspace container deletion accepted: %s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
        except Exception as e:
            if hasattr(e, "status") and e.status == 404:
                already_absent = True
                logger.debug(
                    "Workspace container already deleted: %s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
            elif (
                hasattr(e, "status")
                and e.status == 409
                and captured_teardown_uid is not None
            ):
                # The apiserver applied the UID precondition atomically. A
                # conflict means the captured Pod is gone and a same-name
                # replacement now owns the name; never mutate that replacement
                # or its durable endpoint context.
                logger.debug(
                    "Captured workspace Pod already gone; preserving replacement: "
                    "%s (%s %s)",
                    pod_name,
                    owner.kind,
                    owner.id,
                )
                # The captured Pod is gone, but this grouped teardown must not
                # interpret that as authority over the captured PVC/Service:
                # the replacement may already be using those same objects.
                # Returning False makes S36 preserve the entire resource set.
                return False
            else:
                logger.error(
                    "Failed to delete workspace container for %s %s: %s",
                    owner.kind,
                    owner.id,
                    e,
                )
                return False

        if retained_for_process_zero and not already_absent:
            assert observed_runtime_uid is not None
            if not await self._wait_for_exact_workspace_pod_terminal(
                owner,
                expected_runtime_incarnation=observed_runtime_uid,
                timeout=exact_absence_timeout_seconds,
            ):
                return False
            if not await self.release_stateless_workspace_process_zero_finalizer(
                owner,
                expected_runtime_incarnation=observed_runtime_uid,
            ):
                return False
            # A finalizer is a deliberate process-zero retention boundary, so
            # even historical non-strict callers must not publish deletion
            # before its exact object has actually disappeared.
            wait_for_exact_absence = True

        if wait_for_exact_absence and not already_absent:
            absence_runtime_uid = (
                str(expected_runtime_incarnation)
                if expected_runtime_incarnation is not None
                else str(observed_runtime_uid or "")
            )
            if not absence_runtime_uid:
                return False
            if not await self._wait_for_exact_workspace_pod_absent(
                owner,
                expected_runtime_incarnation=absence_runtime_uid,
                timeout=exact_absence_timeout_seconds,
            ):
                # DELETE acceptance is not runtime absence. Keep the immutable
                # UID and endpoint durable so terminal retirement cannot settle
                # or Resume consume a new one-shot create against a terminating
                # same-name object.
                return False

        seed_deleted = await self._delete_seed_configmap(
            pod_name,
            expected_owner=owner,
            expected_pod_uid=observed_runtime_uid,
        )
        if wait_for_exact_absence and not seed_deleted:
            return False
        # A 404 (or the exact wait above) is now authoritative. Clear any stale
        # ready endpoint only after the object is gone; otherwise immediate
        # Resume can race the terminating old name and consume its one attempt.
        if not defer_context_clear:
            await self._set_context(
                owner,
                {
                    "status": "deleted",
                    "pod_ip": None,
                    **(
                        {WORKSPACE_RUNTIME_INCARNATION_KEY: None}
                        if owner.kind == "session"
                        else {}
                    ),
                },
            )
        await workspace_metering.close_interval(self._db, owner)
        return True

    async def _close_vanished_wake_pod(
        self, owner: WorkspaceOwner, runtime_incarnation: str
    ) -> bool:
        """Record the end of a Job's wake Pod whose object is gone.

        Somebody removed its finalizer, so nothing can show any more that its
        containers stopped: this process-zero receipt says only that the Pod
        is gone, and on a node that is cut off they may still run. A wake that
        did not finish never handed its Pod out: nobody worked in it, and its
        absence is enough. For every other Pod it is not. The log names the
        Pod once, when the receipt is written.
        """

        never_handed_out = getattr(
            type(self._db), "job_wake_pod_was_never_handed_out", None
        )
        if (
            owner.kind != "job"
            or not callable(never_handed_out)
            or not await never_handed_out(
                self._db, owner.id, runtime_incarnation=runtime_incarnation
            )
        ):
            return False
        exact = {
            "owner_kind": "job",
            "scope": "workspace_container",
            "provisioner": "k8s",
            "runtime_incarnation": runtime_incarnation,
        }
        if await self._db.managed_repository_workspace_process_zero_is_current(
            owner.id, **exact
        ):
            return True
        if not await self._db.record_managed_repository_workspace_process_zero(
            owner.id, **exact
        ):
            return False
        logger.info(
            "Pod %s of job %s is gone, and nothing showed that its containers "
            "stopped. Its wake never finished and nobody was let into it, so it "
            "counts as ended",
            runtime_incarnation,
            owner.id,
        )
        return True

    async def _ensure_managed_repository_process_zero_before_delete(
        self,
        owner: WorkspaceOwner,
        pod: Any,
        runtime_incarnation: str,
    ) -> bool:
        """Enforce credential-process containment at the lowest Pod boundary."""

        if not self._db:
            return False
        # Credential leases (connector drivers C2): an idempotent backstop
        # only. A pod delete is not an execution event (an idle session's
        # workspace may go while the session lives), so this revokes only
        # leases whose execution durable state already shows as terminal.
        await connector_credential_leases.revoke_terminal_execution_leases_with(
            self._db, owner=connector_credential_leases.LeaseOwner.of_workspace(owner)
        )
        owner_kind = "thread" if owner.kind == "session" else "job"
        if await self._db.managed_repository_workspace_process_zero_is_current(
            owner.id,
            owner_kind=owner_kind,
            scope="workspace_container",
            provisioner="k8s",
            runtime_incarnation=runtime_incarnation,
        ):
            return True

        process_zero = _pod_has_exact_process_zero(pod)
        if not process_zero:
            if not await self._db.claim_managed_repository_workspace_retirement(
                owner.id,
                owner_kind=owner_kind,
                scope="workspace_container",
                provisioner="k8s",
                runtime_incarnation=runtime_incarnation,
            ):
                return False
            try:
                attestation = await self.attest_workspace_runtime(owner)
            except Exception:
                logger.warning(
                    "Workspace delete refused without an exact repository-agent "
                    "retirement endpoint for %s %s",
                    owner.kind,
                    owner.id,
                )
                return False
            if attestation.runtime_incarnation != runtime_incarnation:
                return False
            process_zero = await self._retire_managed_repository_agents(
                WorkspaceTeardownIdentity(
                    pod_uid=runtime_incarnation,
                    pvc_uid=None,
                    service_uid=None,
                    pod_ip=attestation.pod_ip,
                    ssh_host_key_fingerprint=(attestation.ssh_host_key_fingerprint),
                    ssh_port=attestation.port,
                )
            )
            if process_zero:
                process_zero = await self.workspace_pod_authority(
                    owner,
                    expected_runtime_incarnation=runtime_incarnation,
                ) in {"exact_live", "exact_terminal"}
        if not process_zero:
            return False
        return bool(
            await self._db.record_managed_repository_workspace_process_zero(
                owner.id,
                owner_kind=owner_kind,
                scope="workspace_container",
                provisioner="k8s",
                runtime_incarnation=runtime_incarnation,
            )
        )

    async def delete_workspace_pvc(
        self,
        owner: WorkspaceOwner,
        *,
        require_exact_owner: bool = False,
        expected_uid: str | None = None,
    ) -> bool:
        """Reclaim the PVC backing a job or session workspace, if one exists.

        Both names are LIVE under ``WORKSPACE_PVC_ENABLED`` — jobs are
        ``pvc-workspace-*`` and sessions ``pvc-ws-thread-*`` — so this is the
        reclaim half of provisioning, not legacy cleanup. The name comes from
        ``_pvc_name_for``, the same helper ``create_workspace`` uses, so the
        create and delete sides cannot drift onto different volumes.

        Destructive and irreversible: call it only when the owning work is
        genuinely finished. An emptyDir workspace has no PVC, and a PVC already
        gone is a 404 — both are idempotent successes. So is a claim that has
        the name but is not the owner's (:meth:`another_claim`): it stays.
        """
        if expected_uid is None and self._k8s_available:
            try:
                own_uid, foreign = await self._claim_by_name(owner)
            except Exception:
                logger.exception("The claim of %s %s is unknown", owner.kind, owner.id)
                return False
            if foreign:
                self._log_other_claim_left(owner)
                return True
            outcome = await self._delete_pvc_outcome(
                _pvc_name_for(owner),
                expected_owner=owner if require_exact_owner else None,
                expected_uid=own_uid,
            )
            # Replaced since: the next try asks again whose it is.
            return outcome.captured_absent
        delete_kwargs: dict[str, Any] = {
            "expected_owner": owner if require_exact_owner else None,
        }
        if expected_uid is not None:
            delete_kwargs["expected_uid"] = expected_uid
        return await self._delete_pvc(_pvc_name_for(owner), **delete_kwargs)

    async def capture_workspace_teardown_identity(
        self,
        owner: WorkspaceOwner,
        *,
        expected_runtime_incarnation: str | None = None,
    ) -> WorkspaceTeardownIdentity:
        """Capture S36's exact Pod/PVC/Service identities without SSH.

        A Pod 404 does not imply that its PVC and Service are gone. In that
        case ``pod_uid`` is ``None`` and the residual deterministic resources
        are captured independently under their full owner/spec authority. The
        Pod name is re-read after those captures so a concurrent replacement
        cannot donate its PVC or Service identity to this teardown intent.
        Every ambiguous API failure raises rather than granting cleanup.
        """

        if not self._k8s_available:
            raise WorkspaceRuntimeAuthorityError(
                "Kubernetes workspace identity capture is unavailable"
            )
        expected_runtime = (
            _canonical_runtime_uuid(
                expected_runtime_incarnation,
                label="workspace cleanup runtime",
            )
            if expected_runtime_incarnation is not None
            else None
        )
        pod_absent = False
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                pod_absent = True
                pod_uid = None
                pvc_name = _pvc_name_for(owner)
            else:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod identity capture failed"
                ) from exc
        else:
            pod_uid = self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
            if expected_runtime is not None and pod_uid != expected_runtime:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod changed before cleanup intent capture"
                )
            pvc_name = self._workspace_pvc_name_from_pod(pod, owner=owner)

        seed_configmap_uid: str | None = None
        try:
            configmap = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_config_map,
                name=self._seed_configmap_name(owner.pod_name),
                namespace=self._namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) != 404:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace seed ConfigMap identity capture failed"
                ) from exc
        else:
            seed_configmap_uid = self._require_stateless_seed_configmap_identity(
                configmap,
                owner=owner,
                pod_name=owner.pod_name,
            )
            seed_owner_runtime = pod_uid or expected_runtime
            if seed_owner_runtime is None:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace seed ConfigMap lacks captured Pod authority"
                )
            self._require_seed_configmap_pod_owner_reference(
                configmap,
                pod_name=owner.pod_name,
                runtime_incarnation=seed_owner_runtime,
            )

        pvc_uid: str | None = None
        pvc_made_by: str | None = None
        if pvc_name is not None:
            try:
                claim = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
            except Exception as exc:
                if not (pod_absent and getattr(exc, "status", None) == 404):
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace PVC identity capture failed"
                    ) from exc
            else:
                try:
                    pvc_uid = self._require_stateless_pvc_identity(
                        claim,
                        owner=owner,
                        pvc_name=pvc_name,
                        allow_any_storage_class=True,
                    )
                except WorkspaceRuntimeAuthorityError as exc:
                    # Another one than the owner's need not look like one of
                    # ours (a claim made from a snapshot has a data source).
                    metadata = getattr(claim, "metadata", None)
                    if metadata is None or not await self._claim_is_foreign(
                        owner, claim
                    ):
                        if getattr(metadata, "deletion_timestamp", None) is not None:
                            raise WorkspaceRuntimeAuthorityError(
                                f"workspace volume claim {pvc_name} is being deleted"
                            ) from exc
                        raise
                    pvc_uid = str(claim.metadata.uid)
                annotations = getattr(claim.metadata, "annotations", None) or {}
                pvc_made_by = annotations.get(WORKSPACE_CREATION_RESERVATION_ANNOTATION)

        service_uid: str | None
        try:
            service = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_service,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                service_uid = None
            else:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Service identity capture failed"
                ) from exc
        else:
            service_uid = self._require_stateless_service_identity(service, owner=owner)

        if pod_absent:
            # The first 404 and this final 404 bracket the residual captures.
            # Any same-name Pod observed here may already consume those
            # resources, so its appearance makes the whole capture ambiguous.
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
            except Exception as exc:
                if getattr(exc, "status", None) != 404:
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace Pod absence recheck failed"
                    ) from exc
            else:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod appeared during teardown identity capture"
                )
        else:
            # Bracket the PVC/Service reads with the exact Pod UID. Without
            # this second read, a same-name replacement could donate its
            # freshly-created named resources to the old teardown intent.
            try:
                confirmed_pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=owner.pod_name,
                    namespace=self._namespace,
                )
                confirmed_uid = self._require_workspace_pod_owner(
                    confirmed_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    allow_terminating=True,
                )
            except Exception as exc:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod identity recheck failed"
                ) from exc
            if confirmed_uid != pod_uid:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace Pod changed during teardown identity capture"
                )

        return WorkspaceTeardownIdentity(
            pod_uid=pod_uid or expected_runtime,
            pvc_uid=pvc_uid,
            service_uid=service_uid,
            seed_configmap_uid=seed_configmap_uid,
            pvc_made_by=pvc_made_by,
            pvc_on_pod=pvc_uid is not None and not pod_absent,
        )

    @property
    def snapshot_store_configured(self) -> bool:
        """Whether workspaces are saved here at all: a snapshot store is
        configured, also while it does not answer."""

        return store_is_configured(self._snapshot_service)

    async def capture_terminal_workspace_identity(
        self,
        owner: WorkspaceOwner,
    ) -> WorkspaceTeardownIdentity:
        """Capture S36's UID tuple plus the exact SSH snapshot authority."""

        identity = await self.capture_workspace_teardown_identity(owner)
        if identity.pod_uid is None:
            return identity
        authority = await self.workspace_pod_authority(
            owner,
            expected_runtime_incarnation=identity.pod_uid,
        )
        if authority == "exact_terminal":
            return identity
        if authority != "exact_live":
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod is not available for terminal authority capture"
            )
        attestation = await self.attest_workspace_runtime(owner)
        if identity.pod_uid != attestation.runtime_incarnation:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Pod changed between SSH and teardown attestation"
            )
        return WorkspaceTeardownIdentity(
            pod_uid=identity.pod_uid,
            pvc_uid=identity.pvc_uid,
            service_uid=identity.service_uid,
            pod_ip=attestation.pod_ip,
            ssh_host_key_fingerprint=attestation.ssh_host_key_fingerprint,
            ssh_port=attestation.port,
            pvc_made_by=identity.pvc_made_by,
            pvc_on_pod=identity.pvc_on_pod,
        )

    async def classify_workspace_teardown_identity(
        self,
        owner: WorkspaceOwner,
        identity: WorkspaceTeardownIdentity,
    ) -> str:
        """Classify a failed captured release without adopting stable names.

        ``identity_superseded`` is reserved for a proven Pod/PVC/Service UID
        replacement.  API ambiguity remains ``unknown`` so the S36 journal
        retries; exact captured or absent resources remain ``matched``.
        """

        if not self._k8s_available:
            return "unknown"
        if identity.pod_uid is None:
            pod_authority = (
                "exact_absent"
                if await self._captured_teardown_pod_is_absent(owner)
                else "unknown"
            )
        else:
            pod_authority = await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=identity.pod_uid,
            )
        if pod_authority == "replacement":
            return "identity_superseded"
        if pod_authority == "unknown":
            return "unknown"

        async def _resource_matches(
            *,
            expected_uid: str | None,
            read: Callable[[], Awaitable[Any]],
            authenticate: Callable[[Any], str],
        ) -> str:
            try:
                resource = await read()
            except Exception as exc:
                return "matched" if getattr(exc, "status", None) == 404 else "unknown"
            try:
                observed_uid = authenticate(resource)
            except WorkspaceRuntimeAuthorityError:
                return "identity_superseded"
            if expected_uid is None or observed_uid != expected_uid:
                return "identity_superseded"
            return "matched"

        async def _read_pvc() -> Any:
            return await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=_pvc_name_for(owner),
                namespace=self._namespace,
            )

        async def _read_service() -> Any:
            return await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_service,
                name=owner.pod_name,
                namespace=self._namespace,
            )

        pvc = await _resource_matches(
            expected_uid=identity.pvc_uid,
            read=_read_pvc,
            authenticate=lambda resource: self._require_stateless_pvc_identity(
                resource,
                owner=owner,
                pvc_name=_pvc_name_for(owner),
                allow_any_storage_class=True,
            ),
        )
        if pvc != "matched":
            return pvc
        return await _resource_matches(
            expected_uid=identity.service_uid,
            read=_read_service,
            authenticate=lambda resource: self._require_stateless_service_identity(
                resource,
                owner=owner,
            ),
        )

    def _job_end_snapshot_hold(
        self,
        owner: WorkspaceOwner,
        identity: WorkspaceTeardownIdentity,
    ) -> JobEndSnapshotHold | None:
        """The hold of a job's captured teardown on its cleanup intent.

        None for a Session, for a teardown without an exact Pod UID, or
        without a database: those take no hold.
        """

        if owner.kind != "job" or identity.pod_uid is None or self._db is None:
            return None
        return JobEndSnapshotHold(
            self._db, job_id=owner.id, runtime_incarnation=str(identity.pod_uid)
        )

    async def release_workspace(
        self,
        owner: "WorkspaceOwner",
        *,
        reclaim_volume: bool = True,
        require_snapshot: bool = False,
        expected_runtime_incarnation: str | None = None,
        expected_host_key_fingerprint: str | None = None,
        on_snapshot_captured: Callable[[], Awaitable[bool]] | None = None,
        capture_snapshot: bool = True,
        strict_terminal_snapshot: bool = False,
        non_strict_retry: bool = False,
        history_only: bool = False,
        terminal_snapshot_generation: str | None = None,
        terminal_snapshot_created_at: str | None = None,
        strict: bool = False,
        teardown_identity: WorkspaceTeardownIdentity | None = None,
        exact_absence_timeout_seconds: float = 30.0,
        pinned_retirement: Mapping[str, Any] | None = None,
        keep_unsaved: Callable[[str], Awaitable[bool]] | None = None,
    ) -> bool:
        """Snapshot a workspace to S3, then delete the pod (and, by default, its PVC).

        Owner-keyed: serves both jobs and sessions. On an emptyDir workspace the
        data dies with the pod, so snapshotting first is what enables resume (a
        fresh pod restores from S3). Snapshot failure is non-fatal.

        Args:
            reclaim_volume: When False, keep the PVC — snapshot and delete the
                pod (and its Service), but leave the volume so a later recreate
                reattaches the real working tree instead of an S3 approximation.
                Required for a PVC-backed session: an ``ended`` thread is still
                RESUMABLE, so unconditionally deleting its volume is data
                destruction on live state a user can legitimately reopen. Pass
                True (the default) only when the owning work is truly terminal.
            strict_terminal_snapshot: Take the strict capture, which keeps
                ``.git/objects`` and ``repos/``. For a job's own end (a captured
                identity, no ``terminal_snapshot_generation``) the job's
                processes are stopped first, and the capture is strict only
                when that finished; otherwise it is taken once non-strict.
            non_strict_retry: With a captured identity, after a finished stop
                of a job's processes, take one non-strict capture when the
                strict one fails and no snapshot is required.
            require_snapshot: Release nothing without a snapshot. For a Job on a
                volume it asks for one and goes on without it: the volume stays
                until its files are saved.
            history_only: With a captured identity: the snapshot goes beside the
                current one, which is of another workspace of the same owner.
                When it is tried and fails, nothing is released, except for a
                Job on a volume.
            exact_absence_timeout_seconds: Maximum time to prove the exact Pod
                UID absent after Kubernetes accepts a strict delete. Existing
                callers retain the historical 30-second bound; captured S36
                supplies 45 seconds around its explicit 10-second grace.
            pinned_retirement: Exact Begin context and G/T for the pinned End
                flow, which holds the thread advisory lock through settlement.
                Uses pinned process-zero cleanup. The snapshot is best-effort,
                except for a soft End of a Pod without a volume: that raises
                ``FilesNotSaved`` and keeps the Pod.
            keep_unsaved: With a captured identity of a live Pod, asked with
                the reason when the snapshot this release was to take does not
                exist in the end. True keeps the workspace: nothing is
                deleted and the answer is False. Without it, or when it
                answers False, a failed snapshot does not stop the release.
                Never asked without a configured snapshot store, nor for a
                workspace on a volume: that one keeps the files without the Pod.

        The headless Service is dropped either way: it is 409-idempotent to
        recreate on the next ``create_workspace``, so unlike the volume it costs
        nothing to lose.

        Returns:
            True if pod deletion succeeded.
        """
        if not self._k8s_available:
            return False

        if pinned_retirement is not None:
            if teardown_identity is None or not strict or require_snapshot:
                return False
            return await self._release_pinned_retirement_workspace(
                owner,
                teardown_identity,
                retirement=pinned_retirement,
                reclaim_volume=reclaim_volume,
                capture_snapshot=capture_snapshot,
                exact_absence_timeout_seconds=exact_absence_timeout_seconds,
            )

        if teardown_identity is not None:
            # A finished job's request holds its workspace from the clean-up
            # while it reads the snapshot, and puts the hold back on return.
            job_end_hold = self._job_end_snapshot_hold(owner, teardown_identity)
            try:
                return await self._release_captured_workspace(
                    owner,
                    teardown_identity,
                    reclaim_volume=reclaim_volume,
                    require_snapshot=require_snapshot,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    expected_host_key_fingerprint=expected_host_key_fingerprint,
                    on_snapshot_captured=on_snapshot_captured,
                    capture_snapshot=capture_snapshot,
                    strict_terminal_snapshot=strict_terminal_snapshot,
                    terminal_snapshot_generation=terminal_snapshot_generation,
                    terminal_snapshot_created_at=terminal_snapshot_created_at,
                    strict=strict,
                    exact_absence_timeout_seconds=exact_absence_timeout_seconds,
                    non_strict_retry=non_strict_retry,
                    history_only=history_only,
                    job_end_hold=job_end_hold,
                    keep_unsaved=keep_unsaved,
                )
            finally:
                if job_end_hold is not None:
                    await job_end_hold.close()

        if expected_runtime_incarnation is not None:
            # Shell retirement and archive are two separate network effects.
            # Re-prove the exact Pod UID at their handoff so a replacement at
            # the stable Service name is never captured or deleted as the old
            # runtime.
            exact_live = await self.workspace_pod_live(
                owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
            )
            if exact_live is not True:
                logger.warning(
                    "Workspace runtime changed before strict release for %s %s",
                    owner.kind,
                    owner.id,
                )
                return False

        status = await self.get_workspace_status(owner)
        if expected_runtime_incarnation is not None and (
            status is None
            or str(status.get("runtime_incarnation") or "")
            != str(expected_runtime_incarnation)
        ):
            return False
        effective_runtime_incarnation = (
            str(expected_runtime_incarnation)
            if expected_runtime_incarnation is not None
            else str((status or {}).get("runtime_incarnation") or "")
        )
        if not effective_runtime_incarnation:
            return False
        if (
            await self.workspace_pod_live(
                owner,
                expected_runtime_incarnation=effective_runtime_incarnation,
            )
            is not True
        ):
            return False
        pod_ip = status.get("pod_ip") if status else None
        ready = status.get("ready") if status else False

        if (
            capture_snapshot
            and self._snapshot_service
            and self._snapshot_service.is_available
            and pod_ip
            and ready
        ):
            try:
                capture_kwargs: dict[str, Any] = {
                    "job_id": owner.id,
                    "ssh_host": pod_ip,
                    "ssh_port": 30022,
                    "source_type": "pod",
                    "entity_type": ("threads" if owner.kind == "session" else "jobs"),
                    "expected_host_key_fingerprint": expected_host_key_fingerprint,
                }
                if strict_terminal_snapshot:
                    capture_kwargs["strict_terminal"] = True
                captured = bool(
                    await self._snapshot_service.capture_vm_snapshot(**capture_kwargs)
                )
                if captured:
                    if (
                        on_snapshot_captured is not None
                        and not await on_snapshot_captured()
                    ):
                        logger.error(
                            "Snapshot acknowledgement lost lifecycle authority "
                            "for %s %s",
                            owner.kind,
                            owner.id,
                        )
                        return False
                    logger.info(
                        "Workspace snapshot captured for %s %s before release",
                        owner.kind,
                        owner.id,
                    )
                elif require_snapshot:
                    logger.error(
                        "Required workspace snapshot was not captured for %s %s",
                        owner.kind,
                        owner.id,
                    )
                    return False
            except Exception:
                if require_snapshot:
                    logger.exception(
                        "Required workspace snapshot failed for %s %s",
                        owner.kind,
                        owner.id,
                    )
                    return False
                logger.exception(
                    "Workspace snapshot failed for %s %s — deleting anyway",
                    owner.kind,
                    owner.id,
                )
        elif require_snapshot:
            logger.error(
                "Required workspace snapshot is unavailable for %s %s",
                owner.kind,
                owner.id,
            )
            return False

        if (
            await self.workspace_pod_live(
                owner,
                expected_runtime_incarnation=effective_runtime_incarnation,
            )
            is not True
        ):
            return False
        delete_kwargs = {
            "expected_runtime_incarnation": effective_runtime_incarnation,
            **(
                {
                    "wait_for_exact_absence": True,
                    "exact_absence_timeout_seconds": exact_absence_timeout_seconds,
                }
                if strict
                else {}
            ),
        }
        deletion = await self.delete_workspace_with_outcome(owner, **delete_kwargs)
        if not deletion.current_deleted:
            return False
        return await self.release_absent_workspace(
            owner,
            reclaim_volume=reclaim_volume,
            expected_runtime_incarnation=effective_runtime_incarnation,
            strict=strict,
        )

    async def _release_pinned_retirement_workspace(
        self,
        owner: WorkspaceOwner,
        identity: WorkspaceTeardownIdentity,
        *,
        retirement: Mapping[str, Any],
        reclaim_volume: bool,
        capture_snapshot: bool,
        exact_absence_timeout_seconds: float,
    ) -> bool:
        """Release a pinned sandbox under its existing immutable G/T authority.

        The End flow holds the thread advisory lock, validates the captured
        backing, and settles only after this grouped release. Keep the pinned
        Pod finalizer/process-zero actuator; S36 intents serve non-pinned work.
        """

        if owner.kind != "session" or self._db is None:
            return False

        async def current() -> dict[str, Any] | None:
            authority = await self._db.get_pinned_workspace_cleanup_authority(
                owner.id,
                runtime_generation=str(retirement.get("generation") or ""),
                retirement_token=str(retirement.get("token") or ""),
            )
            if (
                authority is None
                or authority["context"] != retirement.get("context")
                or authority["permanent"] != reclaim_volume
                or bool(retirement.get("permanent")) != reclaim_volume
            ):
                return None
            return authority

        authority = await current()
        if authority is None:
            return False
        context = authority["context"]
        workspace = context.get("workspace_container") or {}
        binding = context.get("workspace_binding") or {}
        runtime = workspace.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
        retained = context.get("retained_soft_workspace") or {}
        if (
            workspace.get("provisioner") != "k8s"
            or workspace.get("namespace") != self._namespace
        ):
            return False
        if identity.pod_uid not in (None, runtime):
            return False
        if identity.pvc_uid is not None and binding.get("backing_id") != (
            f"k8s-pvc:{self._namespace}:{identity.pvc_uid}"
        ):
            return False
        if runtime is None:
            # A same-generation soft outcome is the only authority for a
            # retained PVC or settled ephemeral Pod. Never infer zero from 404.
            ephemeral = retained.get("backing_kind") == "pod"
            if (
                not reclaim_volume
                or not retained
                or context.get("entry_status") != "ended"
                or retained.get("pod_uid" if ephemeral else "pvc_uid")
                != binding.get("backing_id", "").rsplit(":", 1)[-1]
                or ephemeral
                and (
                    not authority["process_zero"]
                    or identity.pvc_uid is not None
                    or identity.seed_configmap_uid is not None
                )
                or identity.service_uid is not None
                or not await self._captured_teardown_pod_is_absent(owner)
            ):
                return False
        else:
            pod_authority = await self.workspace_pod_authority(
                owner, expected_runtime_incarnation=runtime
            )
            if pod_authority in {"unknown", "replacement"}:
                return False
            if pod_authority == "exact_absent":
                if not authority["process_zero"]:
                    return False
                if not await self._delete_seed_configmap(
                    owner.pod_name, expected_owner=owner, expected_pod_uid=runtime
                ):
                    return False
            else:
                holds_the_files = not reclaim_volume and str(
                    binding.get("backing_id") or ""
                ).startswith("k8s-pod:")
                if holds_the_files and self.snapshot_store_configured:
                    if (
                        capture_snapshot
                        and pod_authority == "exact_live"
                        and not await self._save_pinned_pod_before_it_goes(
                            owner,
                            runtime_incarnation=runtime,
                            host_key_fingerprint=binding.get(
                                "ssh_host_key_fingerprint"
                            ),
                            retirement_token=str(retirement["token"]),
                            retirement_started_at=authority["started_at"],
                        )
                    ):
                        raise FilesNotSaved(owner.id)
                elif (
                    capture_snapshot
                    and self._snapshot_service
                    and self._snapshot_service.is_available
                    and pod_authority == "exact_live"
                    and binding.get("ssh_host_key_fingerprint")
                ):
                    status = await self.get_workspace_status(owner)
                    if not status or status.get("runtime_incarnation") != runtime:
                        return False
                    if status.get("ready") and status.get("pod_ip"):
                        try:
                            await self._snapshot_service.capture_vm_snapshot(
                                job_id=owner.id,
                                ssh_host=status["pod_ip"],
                                ssh_port=30022,
                                source_type="pod",
                                entity_type="threads",
                                expected_host_key_fingerprint=binding.get(
                                    "ssh_host_key_fingerprint"
                                ),
                            )
                        except Exception:
                            logger.exception(
                                "Pinned workspace snapshot failed for %s", owner.id
                            )
                if (
                    not await current()
                    or not await self._delete_pinned_workspace_legacy(
                        owner,
                        expected_runtime_incarnation=runtime,
                        captured_teardown_uid=runtime,
                        wait_for_exact_absence=True,
                        exact_absence_timeout_seconds=exact_absence_timeout_seconds,
                        defer_context_clear=True,
                    )
                ):
                    return False

        # Recheck the whole group after Pod deletion and before each shared
        # effect. Same-name successors and a changed G/T always retain it.
        if not await current() or not await self._captured_teardown_pod_is_absent(
            owner
        ):
            return False
        if reclaim_volume and identity.pvc_uid is not None:
            if not await self.delete_workspace_pvc(
                owner, require_exact_owner=True, expected_uid=identity.pvc_uid
            ):
                return False
        if not await current() or not await self._captured_teardown_pod_is_absent(
            owner
        ):
            return False
        if identity.service_uid is not None:
            if not await self._delete_service(
                owner, require_exact_owner=True, expected_uid=identity.service_uid
            ):
                return False
        if not await current():
            return False
        # Leave the original endpoint durable on every partial failure. This
        # last projection is retryable from the same G/T and saved zero receipt.
        cleared = await self._set_context(
            owner,
            {
                "status": "deleted",
                "pod_ip": None,
                WORKSPACE_RUNTIME_INCARNATION_KEY: None,
            },
        )
        await workspace_metering.close_interval(self._db, owner)
        return cleared

    async def _save_pinned_pod_before_it_goes(
        self,
        owner: WorkspaceOwner,
        *,
        runtime_incarnation: str,
        host_key_fingerprint: Any,
        retirement_token: str,
        retirement_started_at: datetime,
    ) -> bool:
        """Whether the files of a Pod without a volume are in the snapshot store.

        The archive is their only copy once the Pod is gone, so it is the strict
        one, as at the End of a Session of the shared pool. Its name is made of
        this End and this Pod: each new try finds what an earlier one stored, and
        Resume finds the archive of exactly this End. False keeps the Pod, and
        the End is tried again.
        """

        status = await self.get_workspace_status(owner)
        if (
            not status
            or status.get("runtime_incarnation") != runtime_incarnation
            or not status.get("ready")
            or not status.get("pod_ip")
        ):
            logger.warning(
                "The workspace of session %s can't be read, so its End waits: its "
                "Pod has the only copy of the files",
                owner.id,
            )
            return False
        try:
            saved = await self._snapshot_service.capture_vm_snapshot(
                job_id=owner.id,
                ssh_host=status["pod_ip"],
                ssh_port=30022,
                source_type="pod",
                entity_type="threads",
                expected_host_key_fingerprint=host_key_fingerprint,
                strict_terminal=True,
                terminal_generation=session_end_snapshot_name(
                    UUID(owner.id),
                    terminal_token=retirement_token,
                    runtime_incarnation=runtime_incarnation,
                ),
                terminal_created_at=retirement_started_at.isoformat(),
                expected_runtime_incarnation=runtime_incarnation,
            )
        except Exception:
            logger.exception("Saving the files of session %s failed", owner.id)
            return False
        if not saved:
            logger.warning(
                "The files of session %s are not saved, so its End waits and its "
                "Pod is kept",
                owner.id,
            )
        return bool(saved)

    async def _release_captured_workspace(
        self,
        owner: WorkspaceOwner,
        identity: WorkspaceTeardownIdentity,
        *,
        reclaim_volume: bool,
        require_snapshot: bool,
        expected_runtime_incarnation: str | None,
        expected_host_key_fingerprint: str | None,
        on_snapshot_captured: Callable[[], Awaitable[bool]] | None,
        capture_snapshot: bool,
        strict_terminal_snapshot: bool,
        terminal_snapshot_generation: str | None,
        terminal_snapshot_created_at: str | None,
        strict: bool,
        exact_absence_timeout_seconds: float,
        non_strict_retry: bool = False,
        history_only: bool = False,
        job_end_hold: JobEndSnapshotHold | None = None,
        keep_unsaved: Callable[[str], Awaitable[bool]] | None = None,
    ) -> bool:
        """Release only the Kubernetes objects captured in an S36 intent."""

        # The volume of a Job keeps the files until they are saved, without the
        # Pod (``job_final_save``): a snapshot that fails stops nothing.
        on_a_volume = owner.kind == "job" and identity.pvc_uid is not None
        if identity.pvc_uid is not None:
            keep_unsaved = None

        async def kept(reason: str) -> bool:
            if keep_unsaved is None or not self.snapshot_store_configured:
                return False
            try:
                return await keep_unsaved(reason)
            except Exception:
                # Whether the files may go could not be asked: they may not.
                logger.exception(
                    "The workspace of %s %s could not be marked as kept (%s); "
                    "this release leaves it alone",
                    owner.kind,
                    owner.id,
                    reason,
                )
                return True

        if (
            expected_runtime_incarnation is not None
            and expected_runtime_incarnation != identity.pod_uid
        ):
            return False
        if expected_host_key_fingerprint is not None and (
            expected_host_key_fingerprint != identity.ssh_host_key_fingerprint
        ):
            return False

        snapshot_captured = False
        # A strict capture of a job's volume frees it, once it was read back.
        files_saved = False
        saved_generation: str | None = None
        saves_a_volume = (
            owner.kind == "job"
            and identity.pvc_uid is not None
            and strict_terminal_snapshot
            and self._db is not None
        )
        began = await final_save_begins(self._db, owner.id) if saves_a_volume else None
        if require_snapshot:
            if (
                not strict_terminal_snapshot
                or identity.pod_uid is None
                or not identity.pod_ip
                or not identity.ssh_host_key_fingerprint
                or terminal_snapshot_generation is None
                or terminal_snapshot_created_at is None
            ):
                return False
            if self._snapshot_service and self._snapshot_service.is_available:
                if job_end_hold is not None:
                    await job_end_hold.start()
                (
                    snapshot_captured,
                    _,
                ) = await self._snapshot_service.reconcile_terminal_snapshot_generation(
                    owner.id,
                    terminal_generation=terminal_snapshot_generation,
                    entity_type=("threads" if owner.kind == "session" else "jobs"),
                    expected_runtime_incarnation=identity.pod_uid,
                    expected_host_key_fingerprint=(identity.ssh_host_key_fingerprint),
                    **({"history_only": True} if history_only else {}),
                )
            elif not on_a_volume:
                await kept(SNAPSHOT_STORE_UNAVAILABLE)
                return False
            require_snapshot = not on_a_volume
            # The archive of an earlier try frees no volume by being there: the
            # try that stopped the job's processes and read it back has written
            # that in the job's record.
            if history_only:
                saved_generation = _terminal_generation_name(
                    terminal_snapshot_generation
                )
        if identity.pod_uid is None:
            if (
                require_snapshot and not snapshot_captured
            ) or not await self._captured_teardown_pod_is_absent(owner):
                return False
            # A Pod 404 cannot prove that a partitioned node stopped the
            # workspace's repo-key ssh-agent, and this intent has no exact UID
            # with which to validate a prior receipt. Never turn absence into
            # credential-process authority.
            return False
        else:
            authority = await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=identity.pod_uid,
            )
            if authority == "unknown":
                return False
            if authority == "replacement":
                # A same-name successor may legitimately reuse the captured
                # PVC and Service.  Preserve the entire resource set; proving
                # only that the old Pod UID is gone is not teardown authority
                # over resources attached to its replacement.
                return False

            if authority == "exact_live":
                status = await self.get_workspace_status(owner)
                if (
                    status is None
                    or str(status.get("runtime_incarnation") or "") != identity.pod_uid
                ):
                    return False
                pod_ip = status.get("pod_ip")
                ready = status.get("ready")
                if identity.pod_ip is not None and pod_ip != identity.pod_ip:
                    return False
                store_available = bool(
                    self._snapshot_service and self._snapshot_service.is_available
                )
                # A job's end does not read a whole home folder twice for a
                # store that refuses it: the workspace is kept and tried again.
                store_refuses = (
                    store_available
                    and keep_unsaved is not None
                    and not snapshot_captured
                    and capture_snapshot
                    and not await self._snapshot_service.store_accepts_writes(
                        must_delete=False
                    )
                )
                if store_refuses and await kept(SNAPSHOT_STORE_UNAVAILABLE):
                    return False
                if (
                    not snapshot_captured
                    and capture_snapshot
                    and store_available
                    and pod_ip
                    and ready
                ):
                    capture_kwargs: dict[str, Any] = {
                        "job_id": owner.id,
                        "ssh_host": identity.pod_ip or pod_ip,
                        "ssh_port": identity.ssh_port,
                        "source_type": "pod",
                        "entity_type": (
                            "threads" if owner.kind == "session" else "jobs"
                        ),
                        "expected_host_key_fingerprint": (
                            identity.ssh_host_key_fingerprint
                        ),
                    }
                    if strict_terminal_snapshot:
                        capture_kwargs["strict_terminal"] = True
                    if history_only:
                        capture_kwargs["history_only"] = True
                    report = CaptureReport()
                    if saves_a_volume:
                        capture_kwargs["report"] = report
                        await forget_final_save(
                            self._db, job_id=owner.id, pvc_uid=str(identity.pvc_uid)
                        )
                    if terminal_snapshot_generation is not None:
                        capture_kwargs.update(
                            {
                                "terminal_generation": terminal_snapshot_generation,
                                "terminal_created_at": terminal_snapshot_created_at,
                                "expected_runtime_incarnation": identity.pod_uid,
                            }
                        )
                    # A job's own end (not S36) stops the job's processes
                    # first: that strips the tokens SRW's clones wrote into
                    # the remotes under repos/, which a strict archive keeps,
                    # and leaves nothing writing while it is read. Strict only
                    # after a stop that finished (ruling X5). A capture that
                    # frees a volume comes after a stop as well, with a
                    # completion command (S36) too: the command came after the
                    # agent's last step, and a process the agent left behind
                    # could still write a file that is only on the volume.
                    job_end_capture = (
                        owner.kind == "job"
                        and strict_terminal_snapshot
                        and terminal_snapshot_generation is None
                    )
                    quiesced = False
                    if (
                        (job_end_capture or saves_a_volume)
                        and identity.pod_ip
                        and isinstance(identity.ssh_host_key_fingerprint, str)
                        and identity.ssh_host_key_fingerprint.startswith("SHA256:")
                    ):
                        # The stop talks to the Pod: hold the clean-up off first.
                        if job_end_hold is not None:
                            await job_end_hold.start()
                        quiesce = await quiesce_job_workspace(
                            host=identity.pod_ip,
                            port=identity.ssh_port,
                            host_key_fingerprint=identity.ssh_host_key_fingerprint,
                        )
                        quiesced = quiesce.ok
                        if not quiesced:
                            logger.warning(
                                "Job-end quiesce of job %s did not finish (%s); "
                                "the snapshot is taken %s",
                                owner.id,
                                quiesce.reason,
                                "without the repositories"
                                if job_end_capture
                                else "all the same, and its volume is kept until "
                                "its files are saved once more",
                            )
                    if job_end_capture and not quiesced:
                        capture_kwargs.pop("strict_terminal", None)
                    # Ruling W1: one non-strict second try after a failed
                    # strict capture, without a second stop.
                    second_try = quiesced and non_strict_retry and not require_snapshot
                    if job_end_hold is not None:
                        await job_end_hold.start()
                    while True:
                        try:
                            captured = bool(
                                await self._snapshot_service.capture_vm_snapshot(
                                    **capture_kwargs
                                )
                            )
                        except Exception:
                            if require_snapshot:
                                logger.exception(
                                    "Required captured workspace snapshot failed for %s %s",
                                    owner.kind,
                                    owner.id,
                                )
                                await kept(SNAPSHOT_FAILED)
                                return False
                            logger.exception(
                                "Captured workspace snapshot failed for %s %s",
                                owner.kind,
                                owner.id,
                            )
                            captured = False
                        if captured or not second_try:
                            break
                        second_try = False
                        capture_kwargs.pop("strict_terminal", None)
                        logger.info(
                            "Job-end strict snapshot of job %s failed; trying "
                            "once without the repositories",
                            owner.id,
                        )
                    if not captured and history_only:
                        logger.warning(
                            "The container that job %s had before its VM could not "
                            "be saved. Without a volume it is kept and tried again; "
                            "a volume keeps its files until they are saved",
                            owner.id,
                        )
                    if not captured and (
                        await kept(SNAPSHOT_FAILED)
                        or require_snapshot
                        or (history_only and not on_a_volume)
                    ):
                        return False
                    snapshot_captured = snapshot_captured or captured
                    files_saved = (
                        captured
                        and quiesced
                        and "strict_terminal" in capture_kwargs
                        and not report.was_there_already
                    )
                    if report.generation is not None:
                        saved_generation = report.generation
                elif (
                    not snapshot_captured
                    and (capture_snapshot or require_snapshot)
                    and (
                        await kept(
                            WORKSPACE_UNREACHABLE
                            if store_available
                            else SNAPSHOT_STORE_UNAVAILABLE
                        )
                        or require_snapshot
                    )
                ):
                    return False
            elif require_snapshot and not snapshot_captured:
                # A terminal/absent/replacement Pod can no longer produce the
                # required final snapshot. Never call SSH through the stable name.
                return False

        if require_snapshot and not snapshot_captured:
            return False
        if snapshot_captured and on_snapshot_captured is not None:
            try:
                if not await on_snapshot_captured():
                    return False
            except Exception:
                logger.exception(
                    "Captured workspace snapshot acknowledgement failed for %s %s",
                    owner.kind,
                    owner.id,
                )
                return False

        # Persist the exact cleanup generation, disposition, and captured
        # resource tuple before retiring any credential process or mutating a
        # Kubernetes object. A crash after the SSH acknowledgement therefore
        # replays this same generation instead of leaving an unowned effect.
        intent = await self.prepare_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=identity.pod_uid,
            target_disposition="deleted",
            reclaim_shared_resources=reclaim_volume,
            identity=identity,
            admission_source="explicit",
        )
        if (
            not isinstance(intent, dict)
            or intent.get("resources_captured_at") is None
            or intent.get("reclaim_shared_resources") is not reclaim_volume
        ):
            return False

        if began and files_saved and intent.get("pvc_uid") is not None:
            # The intent names the claim this Pod ran on, which need not be
            # the one that has its name now.
            why = await prove_and_record_final_save(
                self._db,
                self._snapshot_service,
                job_id=owner.id,
                pvc_uid=str(intent["pvc_uid"]),
                runtime_incarnation=str(identity.pod_uid),
                began=began,
                beside=history_only,
                generation=saved_generation,
            )
            if why is not None:
                logger.info(
                    "The snapshot at the end of job %s does not free its volume: %s",
                    owner.id,
                    why,
                )

        # Snapshot first, then contain the exact credential-bearing process
        # namespace before asking Kubernetes to delete it. API acceptance or
        # 404 is not process-zero under a partitioned node. The receipt commits
        # before DELETE so a lost response can be reconciled only against this
        # same Pod UID.
        process_zero = False
        replay_process_zero_authority: str | None = None
        if identity.pod_uid is not None:
            replay_process_zero_authority = (
                await self._managed_repository_process_zero_replay_authority(
                    owner,
                    scope="workspace_container",
                    runtime_incarnation=identity.pod_uid,
                )
            )
            process_zero = replay_process_zero_authority is not None
            authority = await self.workspace_pod_authority(
                owner,
                expected_runtime_incarnation=identity.pod_uid,
            )
            if not process_zero and authority == "exact_terminal":
                process_zero = True
            elif not process_zero and authority == "exact_live":
                if not identity.pod_ip or not identity.ssh_host_key_fingerprint:
                    return False
                process_zero = await self._retire_managed_repository_agents(identity)
                if process_zero:
                    authority = await self.workspace_pod_authority(
                        owner,
                        expected_runtime_incarnation=identity.pod_uid,
                    )
                    process_zero = authority in {"exact_live", "exact_terminal"}
            elif authority == "exact_absent":
                replay_process_zero_authority = (
                    await self._managed_repository_process_zero_replay_authority(
                        owner,
                        scope="workspace_container",
                        runtime_incarnation=identity.pod_uid,
                    )
                )
                process_zero = replay_process_zero_authority is not None
            if process_zero and authority != "exact_absent":
                process_zero = bool(
                    self._db
                    and await self._db.record_managed_repository_workspace_process_zero(
                        owner.id,
                        owner_kind=("thread" if owner.kind == "session" else "job"),
                        scope="workspace_container",
                        provisioner="k8s",
                        runtime_incarnation=identity.pod_uid,
                    )
                )
        if not process_zero:
            logger.warning(
                "Refusing Kubernetes teardown without exact managed-repository "
                "process-zero for %s %s",
                owner.kind,
                owner.id,
            )
            return False

        outcome = await self.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=identity.pod_uid,
            intent_generation=int(intent["intent_generation"]),
        )
        # Superseded means A is durably gone while B owns the stable names;
        # the typed reconciler deliberately performed no shared cleanup.
        return outcome.settled or outcome.superseded

    async def _retire_managed_repository_agents(
        self,
        identity: WorkspaceTeardownIdentity,
    ) -> bool:
        """Retire the exact credential-agent namespace on a captured Pod."""

        if not identity.pod_ip or not identity.ssh_host_key_fingerprint:
            return False
        return await retire_managed_repository_processes(
            host=identity.pod_ip,
            port=identity.ssh_port,
            host_key_fingerprint=identity.ssh_host_key_fingerprint,
            operation="Kubernetes managed repository process retirement",
        )

    async def _captured_teardown_pod_is_absent(
        self,
        owner: WorkspaceOwner,
    ) -> bool:
        """Re-prove a Pod-less S36 intent without adopting a same-name Pod."""

        try:
            await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as exc:
            return getattr(exc, "status", None) == 404
        return False

    async def release_absent_workspace(
        self,
        owner: "WorkspaceOwner",
        *,
        reclaim_volume: bool = False,
        expected_runtime_incarnation: str | None = None,
        strict: bool = False,
    ) -> bool:
        """Finish cleanup only after Kubernetes proves the Pod exactly absent.

        The caller must already hold terminal lifecycle authority preventing a
        same-name successor from being admitted.  This method independently
        requires an ``exact_absent`` Pod-authority result (a Kubernetes 404)
        before it clears stale context or mutates the Service/PVC.  A live or
        terminal object, a replacement UID, and an ambiguous API result all
        fail closed without effects.
        """

        if not self._k8s_available:
            return False
        authority = await self.workspace_pod_authority(
            owner,
            expected_runtime_incarnation=str(expected_runtime_incarnation or ""),
        )
        if authority != "exact_absent":
            logger.warning(
                "Refusing absent-workspace cleanup for %s %s: Pod authority "
                "is %s for retired runtime %r",
                owner.kind,
                owner.id,
                authority,
                expected_runtime_incarnation,
            )
            return False

        # A lost Pod DELETE response can arrive while its durable cleanup is
        # still pending. Settle that exact intent before changing the guarded
        # projection; the legacy context merge cannot publish this authority.
        get_intent = getattr(
            type(self._db), "get_managed_repository_workspace_cleanup_intent", None
        )
        if expected_runtime_incarnation and callable(get_intent):
            intent = await get_intent(
                self._db,
                owner.id,
                owner_kind="thread" if owner.kind == "session" else "job",
                scope="workspace_container",
                runtime_incarnation=expected_runtime_incarnation,
            )
            if isinstance(intent, dict):
                if (
                    intent.get("target_disposition") != "deleted"
                    or bool(intent.get("reclaim_shared_resources")) != reclaim_volume
                ):
                    return False
                outcome = await self.reconcile_workspace_cleanup_intent(
                    owner,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    intent_generation=int(intent["intent_generation"]),
                )
                return outcome.settled

        # Mirror delete_workspace's 404 branch: absence still needs to clear a
        # stale ready endpoint and close its metering interval.  This happens
        # only after the tri-state probe above has distinguished 404 from API
        # failure; get_workspace_status() deliberately cannot make that claim.
        seed_deleted = await self._delete_seed_configmap(
            owner.pod_name,
            expected_owner=owner,
            expected_pod_uid=expected_runtime_incarnation,
        )
        if strict and not seed_deleted:
            return False

        await self._set_context(
            owner,
            {
                "status": "deleted",
                "pod_ip": None,
                **(
                    {WORKSPACE_RUNTIME_INCARNATION_KEY: None}
                    if owner.kind == "session"
                    else {}
                ),
            },
        )
        await workspace_metering.close_interval(self._db, owner)

        volume_deleted = True
        if reclaim_volume:
            volume_deleted = await self.delete_workspace_pvc(
                owner,
                require_exact_owner=True,
            )
        service_deleted = await self._delete_service(
            owner,
            require_exact_owner=True,
        )
        if strict:
            return bool(seed_deleted and volume_deleted and service_deleted)
        return True

    def _workspace_provision_fence_labels(
        self,
        *,
        owner: WorkspaceOwner,
        runtime_generation: str,
        attempt_id: str,
        resource: str,
    ) -> dict[str, str]:
        component = {
            "pod": "workspace-provision-fence-pod",
            "pvc": "workspace-provision-fence-pvc",
            "seed_configmap": "workspace-provision-fence-seed",
            "service": "workspace-provision-fence-svc",
        }[resource]
        return {
            # Fence objects deliberately do not satisfy any ordinary workspace,
            # lifecycle-reaper, adoption, or routing selector.  The exact
            # post-horizon UID GC below is their sole deletion owner.
            "app": "srw-workspace-fence",
            "srw/component": component,
            "srw.io/component": "workspace-provision-fence",
            owner.label_key: owner.id,
            WORKSPACE_PROVISION_ATTEMPT_LABEL: attempt_id,
            WORKSPACE_PROVISION_GENERATION_LABEL: runtime_generation,
            WORKSPACE_PROVISION_FENCE_LABEL: "true",
        }

    async def _workspace_provision_resource_authority(
        self,
        *,
        owner: WorkspaceOwner,
        resource: str,
        name: str,
        namespace: str,
        runtime_generation: str,
        attempt_id: str,
        network_tier: str,
    ) -> dict[str, str | None]:
        readers = {
            "pod": self._core_api.read_namespaced_pod,
            "pvc": self._core_api.read_namespaced_persistent_volume_claim,
            "seed_configmap": self._core_api.read_namespaced_config_map,
            "service": self._core_api.read_namespaced_service,
        }
        reader = readers.get(resource)
        if reader is None or not self._k8s_available:
            return {"state": "unknown", "uid": None}
        try:
            observed = await self._bounded_kubernetes_call(
                reader,
                name=name,
                namespace=namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return {"state": "exact_absent", "uid": None}
            return {"state": "unknown", "uid": None}
        metadata = getattr(observed, "metadata", None)
        labels = dict(getattr(metadata, "labels", None) or {})
        uid = str(getattr(metadata, "uid", "") or "")
        exact = bool(
            uid
            and str(getattr(metadata, "name", "") or "") == name
            and str(getattr(metadata, "namespace", "") or "") == namespace
            and labels.get(owner.label_key) == owner.id
            and labels.get(WORKSPACE_PROVISION_ATTEMPT_LABEL) == attempt_id
            and labels.get(WORKSPACE_PROVISION_GENERATION_LABEL) == runtime_generation
        )
        if not exact:
            return {"state": "replacement", "uid": None}
        opposite_owner = "srw/job-id" if owner.kind == "session" else "srw/thread-id"
        fence_labels = self._workspace_provision_fence_labels(
            owner=owner,
            runtime_generation=runtime_generation,
            attempt_id=attempt_id,
            resource=resource,
        )
        normal_component = {
            "pod": owner.component_label,
            "pvc": "workspace-pvc",
            "seed_configmap": "workspace-seed",
            "service": "workspace-svc",
        }[resource]
        fence = labels.get(WORKSPACE_PROVISION_FENCE_LABEL) == "true"
        if (
            opposite_owner in labels
            or (
                fence
                and any(labels.get(key) != value for key, value in fence_labels.items())
            )
            or (
                not fence
                and (
                    WORKSPACE_PROVISION_FENCE_LABEL in labels
                    or labels.get("app") != "srw-workspace"
                    or labels.get("srw/component") != normal_component
                    or labels.get("srw.io/component") != "agent-workspace"
                    or (
                        resource == "pod"
                        and labels.get("srw.io/network-tier") != network_tier
                    )
                )
            )
        ):
            return {"state": "replacement", "uid": None}
        if getattr(metadata, "deletion_timestamp", None) is not None:
            return {"state": "exact_deleting", "uid": uid}
        return {"state": "exact_fence" if fence else "exact_original", "uid": uid}

    async def _fence_delete_grace(self, name: str, namespace: str) -> int:
        """Grace for an exact fence delete of a workspace Pod: none, unless the
        Pod runs the cloud mount sidecars, whose opener must detach its mounts
        first (connector drivers D7)."""
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod, name=name, namespace=namespace
            )
        except Exception as exc:
            # Gone: nothing to detach. Unknown: assume it may run the opener.
            if getattr(exc, "status", None) == 404:
                return 0
            return SIDECAR_DELETE_GRACE_SECONDS
        return SIDECAR_DELETE_GRACE_SECONDS if pod_has_cloud_mount_sidecars(pod) else 0

    async def _delete_workspace_provision_resource_exact(
        self, *, resource: str, name: str, namespace: str, uid: str
    ) -> bool:
        deleters = {
            "pod": self._core_api.delete_namespaced_pod,
            "pvc": self._core_api.delete_namespaced_persistent_volume_claim,
            "seed_configmap": self._core_api.delete_namespaced_config_map,
            "service": self._core_api.delete_namespaced_service,
        }
        deleter = deleters.get(resource)
        if deleter is None or not name or not uid:
            return False
        kwargs: dict[str, Any] = {
            "name": name,
            "namespace": namespace,
            "body": {"preconditions": {"uid": uid}},
        }
        if resource == "pod":
            kwargs["grace_period_seconds"] = await self._fence_delete_grace(
                name, namespace
            )
        try:
            await self._bounded_kubernetes_call(deleter, **kwargs)
            return True
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return True
            # A 409 is an exact-UID precondition refusal.  The caller observes
            # the name again and must classify the replacement before proceeding.
            return False

    async def _wait_workspace_provision_resource_absent(
        self,
        *,
        resource: str,
        name: str,
        namespace: str,
        expected_uid: str,
    ) -> bool:
        """Wait for exact deletion without accepting a same-name replacement."""

        readers = {
            "pod": self._core_api.read_namespaced_pod,
            "pvc": self._core_api.read_namespaced_persistent_volume_claim,
            "seed_configmap": self._core_api.read_namespaced_config_map,
            "service": self._core_api.read_namespaced_service,
        }
        reader = readers.get(resource)
        if reader is None or not name or not expected_uid:
            return False
        for _ in range(40):
            try:
                observed = await self._bounded_kubernetes_call(
                    reader,
                    name=name,
                    namespace=namespace,
                )
            except Exception as exc:
                if getattr(exc, "status", None) == 404:
                    return True
                return False
            observed_uid = str(
                getattr(getattr(observed, "metadata", None), "uid", "") or ""
            )
            if observed_uid != expected_uid:
                return False
            await asyncio.sleep(0.25)
        return False

    def _workspace_provision_fence_manifest(
        self,
        *,
        owner: WorkspaceOwner,
        resource: str,
        name: str,
        namespace: str,
        runtime_generation: str,
        attempt_id: str,
    ) -> dict[str, Any]:
        labels = self._workspace_provision_fence_labels(
            owner=owner,
            runtime_generation=runtime_generation,
            attempt_id=attempt_id,
            resource=resource,
        )
        metadata = {
            "name": name,
            "namespace": namespace,
            "labels": labels,
        }
        if resource == "pod":
            return {
                "apiVersion": "v1",
                "kind": "Pod",
                "metadata": metadata,
                "spec": {
                    "automountServiceAccountToken": False,
                    "restartPolicy": "Never",
                    "schedulerName": "srw-retirement-fence",
                    "containers": [
                        {
                            "name": "fence",
                            "image": self._workspace_image,
                            "command": ["/bin/sh", "-c", "exit 0"],
                        }
                    ],
                },
            }
        if resource == "pvc":
            return {
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaim",
                "metadata": metadata,
                "spec": {
                    "accessModes": ["ReadWriteOnce"],
                    "storageClassName": "",
                    "resources": {"requests": {"storage": "1Mi"}},
                },
            }
        if resource == "seed_configmap":
            return {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": metadata,
                "data": {},
            }
        if resource == "service":
            return {
                "apiVersion": "v1",
                "kind": "Service",
                "metadata": metadata,
                "spec": {
                    "clusterIP": "None",
                    "selector": {
                        "srw.io/workspace-fence-never": attempt_id,
                    },
                },
            }
        raise WorkspaceRuntimeAuthorityError(
            "workspace provision fence kind is invalid"
        )

    async def _fence_workspace_provision_resource(
        self,
        *,
        owner: WorkspaceOwner,
        resource: str,
        name: str,
        namespace: str,
        runtime_generation: str,
        attempt_id: str,
        network_tier: str,
        refuse_original: bool = False,
    ) -> str | None:
        creators = {
            "pod": self._core_api.create_namespaced_pod,
            "pvc": self._core_api.create_namespaced_persistent_volume_claim,
            "seed_configmap": self._core_api.create_namespaced_config_map,
            "service": self._core_api.create_namespaced_service,
        }
        creator = creators.get(resource)
        if creator is None:
            return None
        manifest = self._workspace_provision_fence_manifest(
            owner=owner,
            resource=resource,
            name=name,
            namespace=namespace,
            runtime_generation=runtime_generation,
            attempt_id=attempt_id,
        )
        # Each pass either wins the name with the fence or deletes the exact
        # original UID.  A foreign replacement, ambiguous observation, or a
        # deletion that does not become visible fails closed for leader retry.
        for _ in range(4):
            try:
                created = await self._bounded_kubernetes_call(
                    creator,
                    namespace=namespace,
                    body=manifest,
                    _request_timeout=(
                        5,
                        PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS,
                    ),
                )
                uid = str(getattr(getattr(created, "metadata", None), "uid", "") or "")
                if not uid:
                    observed = await self._workspace_provision_resource_authority(
                        owner=owner,
                        resource=resource,
                        name=name,
                        namespace=namespace,
                        runtime_generation=runtime_generation,
                        attempt_id=attempt_id,
                        network_tier=network_tier,
                    )
                    return (
                        str(observed.get("uid") or "") or None
                        if observed.get("state") == "exact_fence"
                        else None
                    )
                observed = await self._workspace_provision_resource_authority(
                    owner=owner,
                    resource=resource,
                    name=name,
                    namespace=namespace,
                    runtime_generation=runtime_generation,
                    attempt_id=attempt_id,
                    network_tier=network_tier,
                )
                return (
                    uid
                    if observed.get("state") == "exact_fence"
                    and str(observed.get("uid") or "") == uid
                    else None
                )
            except Exception:
                observed = await self._workspace_provision_resource_authority(
                    owner=owner,
                    resource=resource,
                    name=name,
                    namespace=namespace,
                    runtime_generation=runtime_generation,
                    attempt_id=attempt_id,
                    network_tier=network_tier,
                )
                state = observed.get("state")
                observed_uid = str(observed.get("uid") or "")
                if state == "exact_fence" and observed_uid:
                    return observed_uid
                if refuse_original or state != "exact_original" or not observed_uid:
                    return None
                if not await self._delete_workspace_provision_resource_exact(
                    resource=resource,
                    name=name,
                    namespace=namespace,
                    uid=observed_uid,
                ):
                    return None
                for _wait in range(20):
                    after = await self._workspace_provision_resource_authority(
                        owner=owner,
                        resource=resource,
                        name=name,
                        namespace=namespace,
                        runtime_generation=runtime_generation,
                        attempt_id=attempt_id,
                        network_tier=network_tier,
                    )
                    if after.get("state") == "exact_absent":
                        break
                    if after.get("state") in {"replacement", "unknown"}:
                        return None
                    await asyncio.sleep(0.25)
                else:
                    return None
        return None

    async def fence_pinned_workspace_provision_intent(
        self,
        intent: Mapping[str, Any],
        *,
        permanent: bool,
        expected_retirement_token: str | None = None,
        expected_retirement_generation: str | None = None,
    ) -> dict[str, str | None] | None:
        """Close every potential create from one revoked pinned attempt."""

        try:
            thread_id = str(UUID(str(intent.get("thread_id") or "")))
            runtime_generation = str(UUID(str(intent.get("runtime_generation") or "")))
            attempt_id = str(UUID(str(intent.get("attempt_id") or "")))
        except (TypeError, ValueError):
            return None
        namespace = str(intent.get("namespace") or "").strip()
        retirement_generation = expected_retirement_generation or runtime_generation
        network_tier = str(intent.get("network_tier") or "").strip()
        if not namespace or not network_tier:
            return None
        owner = WorkspaceOwner.session(thread_id)
        names = {
            "pod": str(intent.get("pod_name") or "") or None,
            "pvc": str(intent.get("pvc_name") or "") or None,
            "seed_configmap": (str(intent.get("seed_configmap_name") or "") or None),
            "service": str(intent.get("service_name") or "") or None,
        }
        retained = {
            "pvc": str(intent.get("retained_pvc_uid") or "") or None,
            "service": str(intent.get("retained_service_uid") or "") or None,
        }
        status = str(intent.get("status") or "")
        if status not in {"revoking", "fenced", "retired"}:
            return None
        if not names["pod"]:
            return None
        if self._db is not None or intent.get("cleanup_disposition") is not None:
            if self._db is None or not expected_retirement_token:
                return None
            current = await self._db.revoke_pinned_thread_workspace_provision_intent(
                thread_id,
                expected_runtime_generation=retirement_generation,
                expected_retirement_token=expected_retirement_token,
                expected_attempt_id=attempt_id,
            )
            if not isinstance(current, Mapping) or any(
                str(current.get(key) or "") != str(intent.get(key) or "")
                for key in (
                    "status",
                    "pod_name",
                    "pod_uid",
                    "pvc_name",
                    "pvc_uid",
                    "seed_configmap_name",
                    "seed_configmap_uid",
                    "fence_pod_uid",
                    "fence_pvc_uid",
                    "fence_configmap_uid",
                    "fence_service_uid",
                    "service_name",
                    "service_uid",
                    "namespace",
                    "network_tier",
                    "cleanup_disposition",
                    "cleanup_retirement_token",
                    "retained_pvc_uid",
                    "retained_service_uid",
                    "retained_source_attempt_id",
                    "creation_effects_admitted_at",
                )
            ):
                return None
        if intent.get("cleanup_disposition") is not None:
            if intent.get("cleanup_disposition") != (
                "purge" if permanent else "retain"
            ):
                return None
            if intent.get(
                "pod_uid"
            ) and not await self._stop_pinned_workspace_provision_pod(
                intent, expected_retirement_token=expected_retirement_token
            ):
                return None
            partial_create = not intent.get("pod_uid") and not (
                intent.get("retained_source_attempt_id") is not None
                and intent.get("creation_effects_admitted_at") is None
            )
            if partial_create:
                # Atomic inert-name ownership closes any late CREATE. Missing
                # publication alone proves nothing: refuse a present unknown
                # original (possible writer), foreign UID or unreadable state.
                # An ordinary partial create may purge only; soft retention
                # needs durable issued storage authority.
                if not permanent:
                    return None
                create_receipt = (
                    await self._db.get_pinned_workspace_provision_create_receipt(
                        thread_id,
                        runtime_generation=runtime_generation,
                        attempt_id=attempt_id,
                    )
                )
                if create_receipt:
                    issued = str(intent.get("pvc_uid") or "")
                    observed = str(create_receipt.get("resource_uid") or "")
                    if issued and issued != observed:
                        return None
                    retained["pvc"] = observed
                # The abort lineage identifies the old request, not an
                # unpublished resource. Never turn matching names and labels
                # into authority over a present PVC, Service or ConfigMap.
                for resource in ("pvc", "service", "seed_configmap"):
                    if not names[resource]:
                        continue
                    observed = await self._workspace_provision_resource_authority(
                        owner=owner,
                        resource=resource,
                        name=names[resource],
                        namespace=namespace,
                        runtime_generation=runtime_generation,
                        attempt_id=attempt_id,
                        network_tier=network_tier,
                    )
                    recorded_uid = str(
                        intent.get(f"{resource}_uid") or retained.get(resource) or ""
                    )
                    if observed.get("state") == "exact_original":
                        if not recorded_uid or observed.get("uid") != recorded_uid:
                            return None
                    elif observed.get("state") not in {"exact_absent", "exact_fence"}:
                        return None
                fence_uid = await self._fence_workspace_provision_resource(
                    owner=owner,
                    resource="pod",
                    name=names["pod"],
                    namespace=namespace,
                    runtime_generation=runtime_generation,
                    attempt_id=attempt_id,
                    network_tier=network_tier,
                    refuse_original=True,
                )
                if not fence_uid or not await self._inert_workspace_fence_is_exact(
                    namespace=namespace,
                    name=names["pod"],
                    uid=fence_uid,
                ):
                    return None
                if not await self._db.record_pinned_workspace_inert_fence(
                    thread_id,
                    retirement_generation=retirement_generation,
                    retirement_token=expected_retirement_token,
                    attempt_id=attempt_id,
                    fence_pod_uid=fence_uid,
                ):
                    return None
            if not permanent:
                # Issued storage UIDs are durable authority even though this
                # failed-start attempt never published an authenticated binding.
                for resource in ("pvc", "service"):
                    uid = str(
                        intent.get(f"{resource}_uid") or retained.get(resource) or ""
                    )
                    if names[resource] and not uid:
                        return None
                    if not uid:
                        continue
                    observed = await self._workspace_provision_resource_authority(
                        owner=owner,
                        resource=resource,
                        name=names[resource],
                        namespace=namespace,
                        runtime_generation=runtime_generation,
                        attempt_id=attempt_id,
                        network_tier=network_tier,
                    )
                    if (
                        observed.get("state") != "exact_original"
                        or observed.get("uid") != uid
                    ):
                        # A restored retained object carries its source's labels.
                        if uid != retained.get(
                            resource
                        ) or not await self._retained_pinned_resource_is_exact(
                            owner,
                            resource=resource,
                            name=names[resource],
                            namespace=namespace,
                            uid=uid,
                        ):
                            return None
                    retained[resource] = uid
            else:
                for resource in ("pvc", "service"):
                    retained[resource] = str(
                        intent.get(f"{resource}_uid") or ""
                    ) or retained.get(resource)
        fences: dict[str, str | None] = {
            "fence_pod_uid": str(intent.get("fence_pod_uid") or "") or None,
            "fence_pvc_uid": str(intent.get("fence_pvc_uid") or "") or None,
            "fence_configmap_uid": (
                str(intent.get("fence_configmap_uid") or "") or None
            ),
            "fence_service_uid": (str(intent.get("fence_service_uid") or "") or None),
        }
        fence_fields = {
            "pod": "fence_pod_uid",
            "pvc": "fence_pvc_uid",
            "seed_configmap": "fence_configmap_uid",
            "service": "fence_service_uid",
        }
        for resource, name in names.items():
            if name is None:
                continue
            fence_field = fence_fields[resource]
            existing_fence_uid = fences.get(fence_field)
            if status != "retired" and existing_fence_uid is not None:
                observed = await self._workspace_provision_resource_authority(
                    owner=owner,
                    resource=resource,
                    name=name,
                    namespace=namespace,
                    runtime_generation=runtime_generation,
                    attempt_id=attempt_id,
                    network_tier=network_tier,
                )
                if not (
                    observed.get("state") == "exact_fence"
                    and str(observed.get("uid") or "") == existing_fence_uid
                ):
                    return None
                continue
            retained_uid = retained.get(resource)
            if retained_uid is not None:
                if not permanent:
                    continue
                # The namespace is immutable provision authority captured before
                # the first create.  Never redirect a retirement to today's
                # configured namespace (``_delete_pvc``/``_delete_service`` use
                # ``self._namespace``); an operator namespace change must not
                # leave the captured PVC/Service live or delete a same-name
                # replacement elsewhere.
                deleted = await self._delete_workspace_provision_resource_exact(
                    resource=resource,
                    name=name,
                    namespace=namespace,
                    uid=retained_uid,
                )
                if (
                    not deleted
                    or not await self._wait_workspace_provision_resource_absent(
                        resource=resource,
                        name=name,
                        namespace=namespace,
                        expected_uid=retained_uid,
                    )
                ):
                    return None
                # This attempt never submitted CREATE for a retained object.
                # Once its other fences have survived the request horizon, an
                # exact UID delete followed by observed absence is causal proof
                # for a permanent follow-up; do not create an unrecorded fence
                # after the intent is terminal.
                if status == "retired":
                    continue
            if status == "retired":
                continue
            fence_uid = await self._fence_workspace_provision_resource(
                owner=owner,
                resource=resource,
                name=name,
                namespace=namespace,
                runtime_generation=runtime_generation,
                attempt_id=attempt_id,
                network_tier=network_tier,
            )
            if not fence_uid:
                return None
            fences[fence_field] = fence_uid
        return fences

    async def _inert_workspace_fence_is_exact(
        self, *, namespace: str, name: str, uid: str
    ) -> bool:
        """Attest an unschedulable, mount-free Pod; labels alone are not zero."""
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=name,
                namespace=namespace,
            )
            spec = pod.spec
            containers = list(spec.containers or [])
            return bool(
                pod.metadata.uid == uid
                and pod.metadata.name == name
                and pod.metadata.namespace == namespace
                and pod.metadata.deletion_timestamp is None
                and spec.scheduler_name == "srw-retirement-fence"
                and spec.node_name is None
                and spec.restart_policy == "Never"
                and spec.automount_service_account_token is False
                and not spec.volumes
                and not spec.init_containers
                and not spec.ephemeral_containers
                and len(containers) == 1
                and containers[0].name == "fence"
                and containers[0].command == ["/bin/sh", "-c", "exit 0"]
                and not containers[0].volume_mounts
            )
        except Exception:
            return False

    async def _retained_pinned_resource_is_exact(
        self,
        owner: WorkspaceOwner,
        *,
        resource: str,
        name: str,
        namespace: str,
        uid: str,
    ) -> bool:
        reader = {
            "pvc": self._core_api.read_namespaced_persistent_volume_claim,
            "service": self._core_api.read_namespaced_service,
        }.get(resource)
        if reader is None:
            return False
        try:
            observed = await self._bounded_kubernetes_call(
                reader, name=name, namespace=namespace
            )
            metadata = observed.metadata
            return bool(
                metadata.uid == uid
                and metadata.name == name
                and metadata.namespace == namespace
                and metadata.deletion_timestamp is None
                and metadata.labels.get(owner.label_key) == owner.id
                and metadata.labels.get("srw/component")
                == f"workspace-{'pvc' if resource == 'pvc' else 'svc'}"
            )
        except Exception:
            return False

    async def _stop_pinned_workspace_provision_pod(
        self, intent: Mapping[str, Any], *, expected_retirement_token: str
    ) -> bool:
        """Retain stop evidence for an unpublished Pod before releasing its finalizer."""
        owner = WorkspaceOwner.session(str(intent["thread_id"]))
        namespace, pod_name, uid = (
            str(intent[key]) for key in ("namespace", "pod_name", "pod_uid")
        )
        authority = dict(
            expected_runtime_generation=str(intent["runtime_generation"]),
            expected_retirement_token=expected_retirement_token,
            expected_attempt_id=str(intent["attempt_id"]),
            namespace=namespace,
            pod_name=pod_name,
            pod_uid=uid,
        )
        proven = await self._db.pinned_workspace_provision_stop_is_current(
            owner.id, **authority
        )
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod, name=pod_name, namespace=namespace
            )
        except Exception as exc:
            return bool(getattr(exc, "status", None) == 404 and proven)
        observed = await self._workspace_provision_resource_authority(
            owner=owner,
            resource="pod",
            name=pod_name,
            namespace=namespace,
            runtime_generation=authority["expected_runtime_generation"],
            attempt_id=authority["expected_attempt_id"],
            network_tier=str(intent["network_tier"]),
        )
        if observed.get("state") == "exact_fence":
            return bool(proven)
        if (
            observed.get("state") not in {"exact_original", "exact_deleting"}
            or observed.get("uid") != uid
        ):
            return False
        if not proven and not self._has_stateless_process_zero_finalizer(pod):
            return False
        if not await self._delete_workspace_provision_resource_exact(
            resource="pod", name=pod_name, namespace=namespace, uid=uid
        ):
            return False
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod, name=pod_name, namespace=namespace
            )
        except Exception as exc:
            return bool(getattr(exc, "status", None) == 404 and proven)
        if str(pod.metadata.uid) != uid or not _pod_has_exact_process_zero(pod):
            return False
        if not await self._db.pinned_workspace_provision_stop_is_current(
            owner.id, **authority, record=True
        ):
            return False
        finalizers = list(pod.metadata.finalizers or [])
        if STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER not in finalizers:
            return True
        index = finalizers.index(STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER)
        try:
            await self._bounded_kubernetes_call(
                self._core_api.patch_namespaced_pod,
                name=pod_name,
                namespace=namespace,
                body=[
                    {"op": "test", "path": "/metadata/uid", "value": uid},
                    {
                        "op": "test",
                        "path": f"/metadata/finalizers/{index}",
                        "value": STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER,
                    },
                    {"op": "remove", "path": f"/metadata/finalizers/{index}"},
                ],
            )
            return True
        except Exception:
            return False

    async def delete_pinned_workspace_provision_fences_exact(
        self, intent: Mapping[str, Any]
    ) -> bool:
        """GC only the recorded post-horizon fence UIDs."""

        names = {
            "pod": str(intent.get("pod_name") or "") or None,
            "pvc": str(intent.get("pvc_name") or "") or None,
            "seed_configmap": (str(intent.get("seed_configmap_name") or "") or None),
            "service": str(intent.get("service_name") or "") or None,
        }
        namespace = str(intent.get("namespace") or "").strip()
        if not namespace:
            return False
        fence_fields = {
            "pod": "fence_pod_uid",
            "pvc": "fence_pvc_uid",
            "seed_configmap": "fence_configmap_uid",
            "service": "fence_service_uid",
        }
        for resource, name in names.items():
            uid = str(intent.get(fence_fields[resource]) or "") or None
            if name is None or uid is None:
                continue
            if not await self._delete_workspace_provision_resource_exact(
                resource=resource,
                name=name,
                namespace=namespace,
                uid=uid,
            ):
                return False
            if not await self._wait_workspace_provision_resource_absent(
                resource=resource,
                name=name,
                namespace=namespace,
                expected_uid=uid,
            ):
                return False
        return True

    async def get_workspace_status(self, owner: WorkspaceOwner) -> Optional[dict]:
        """Query the workspace container status.

        Returns:
            Status dict or None if not found.
        """
        if not self._k8s_available:
            return None

        pod_name = owner.pod_name

        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
            phase = pod.status.phase  # Pending, Running, Succeeded, Failed
            pod_ip = pod.status.pod_ip

            ready = False
            if pod.status.container_statuses:
                ready = all(cs.ready for cs in pod.status.container_statuses)

            return {
                "owner_id": owner.id,
                "pod_name": pod_name,
                "phase": phase,
                "pod_ip": pod_ip,
                "ready": ready,
                "runtime_incarnation": str(
                    getattr(getattr(pod, "metadata", None), "uid", "") or ""
                ),
            }
        except Exception as e:
            if hasattr(e, "status") and e.status == 404:
                return None
            logger.debug(
                "Workspace status query failed for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            return None

    async def read_workspace_termination(
        self, owner: WorkspaceOwner, *, expected_runtime_incarnation: str
    ) -> WorkspaceTermination | None:
        """Read how this exact runtime's workspace container ended, or None.

        The recovery arm calls it once after a failed probe, before the
        cleanup deletes the Pod, so the hold can name a memory kill at once.
        A missing Pod, another Pod under the same name, or a container that
        has not stopped yet returns None; the cleanup's own read records the
        termination later (``delete_workspace_with_outcome``).
        """
        if not self._k8s_available:
            return None
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
            observed = self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
        except Exception as e:  # noqa: BLE001 - legibility only, never authority
            logger.debug(
                "Termination read failed for %s %s: %s", owner.kind, owner.id, e
            )
            return None
        if observed != str(expected_runtime_incarnation):
            return None
        return workspace_termination_from_pod(pod)

    async def workspace_pod_live(
        self,
        owner: "WorkspaceOwner",
        *,
        expected_runtime_incarnation: str | None = None,
    ) -> Optional[bool]:
        """Drift probe: is the owner's exact workspace pod actually alive?

        Returns:
            ``True``  — pod exists and is ``Running``/``Pending`` (usable or
                        still coming up), and its Kubernetes UID matches
                        ``expected_runtime_incarnation`` when supplied.
            ``False`` — pod is confirmed gone (404), or a terminal tombstone
                        whose containers are all terminated. A same-name
                        replacement is also not the requested incarnation.
            ``None``  — can't tell: no k8s client, or a transient API error.

        Mutation callers MUST treat ``None`` as "assume live" so a probe blip
        (or a non-k8s backend) never triggers a false recreate of a healthy
        workspace. Credential-delivery callers may instead fail closed without
        mutating durable state.
        """
        if not self._k8s_available:
            return None
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as e:
            if getattr(e, "status", None) == 404:
                return False
            logger.debug(
                "workspace_pod_live probe failed for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            return None
        try:
            self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
        except WorkspaceRuntimeAuthorityError:
            return False
        if (
            getattr(getattr(pod, "metadata", None), "deletion_timestamp", None)
            is not None
        ):
            # A terminating Pod may retain running containers throughout its
            # grace period. It is neither stable-live nor quiescence proof.
            return None
        phase = getattr(pod.status, "phase", None)
        if expected_runtime_incarnation is not None:
            runtime_incarnation = str(getattr(pod.metadata, "uid", "") or "")
            if runtime_incarnation != str(expected_runtime_incarnation):
                return False
        if phase in ("Running", "Pending"):
            return True
        if phase in ("Failed", "Succeeded"):
            statuses = getattr(pod.status, "container_statuses", None) or []
            if statuses and all(
                getattr(getattr(status, "state", None), "terminated", None) is not None
                for status in statuses
            ):
                return False
        # Unknown, missing status, or a terminal-looking Pod without complete
        # container termination evidence remains ambiguous under partitions.
        return None

    async def workspace_pod_authority(
        self,
        owner: "WorkspaceOwner",
        *,
        expected_runtime_incarnation: str,
    ) -> str:
        """Classify one exact terminal Pod authority without conflating drift.

        Returns ``exact_live``, ``exact_terminal``, ``exact_absent``,
        ``replacement``, or ``unknown``.  API-object absence is distinct from
        an observed exact UID whose containers are all terminated: only the
        latter proves resident processes have stopped.
        """

        if not self._k8s_available:
            return "unknown"
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return "exact_absent"
            return "unknown"
        observed = str(getattr(getattr(pod, "metadata", None), "uid", "") or "")
        try:
            self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )
        except WorkspaceRuntimeAuthorityError:
            return "replacement"
        if observed != str(expected_runtime_incarnation):
            return "replacement"
        phase = getattr(pod.status, "phase", None)
        if _pod_has_exact_process_zero(pod):
            return "exact_terminal"
        if getattr(pod.metadata, "deletion_timestamp", None) is not None:
            return "unknown"
        if phase in ("Running", "Pending"):
            return "exact_live"
        return "unknown"

    async def workspace_still_runs(
        self, owner: "WorkspaceOwner", *, runtime_incarnation: str
    ) -> bool:
        """Whether the cluster shows a container of this exact Pod at work, a
        sidecar or a Pod that is being deleted too. Only for what a person is
        told: no answer of the cluster is a False here as well.
        """
        if not self._k8s_available:
            return False
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
                _request_timeout=(3, 5),
            )
        except Exception:
            return False
        if str(getattr(pod.metadata, "uid", None) or "") != runtime_incarnation:
            return False
        return any(
            getattr(getattr(container, "state", None), "running", None) is not None
            for field in (
                "container_statuses",
                "init_container_statuses",
                "ephemeral_container_statuses",
            )
            for container in getattr(pod.status, field, None) or ()
        )

    async def workspace_has_ended(
        self, owner: "WorkspaceOwner", record: Mapping[str, Any]
    ) -> bool | None:
        """Whether one read proves that the workspace of this record is over.

        True: no Pod has its name in its namespace (404), another Pod has the
        name, or its ``workspace`` container or all its containers have ended.
        False: the cluster shows its Pod, and nothing of that; Ready or not.
        None: no answer (a time-out, any other API error), or a record that
        does not name this Pod exactly. Only True allows a deletion: without a
        volume the home folder goes with the Pod.
        """
        runtime = record.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
        if (
            not self._k8s_available
            or not runtime
            or record.get("namespace") != self._namespace
            or record.get("pod_name") != owner.pod_name
        ):
            return None
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
                _request_timeout=(3, 5),
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return True
            logger.warning(
                "The Pod of %s %s could not be read and is kept: %s",
                owner.kind,
                owner.id,
                type(exc).__name__,
            )
            return None
        observed = getattr(getattr(pod, "metadata", None), "uid", None)
        if not observed:
            return None
        return (
            str(observed) != str(runtime)
            or workspace_termination_from_pod(pod) is not None
            or _pod_has_exact_process_zero(pod)
        )

    async def retire_ended_workspace(
        self, owner: "WorkspaceOwner", record: Mapping[str, Any]
    ) -> bool | None:
        """Clean up the Pod of this record when it is there and proven over.

        The exact preserve clean-up of the recovery arm and the lifecycle tick,
        for a Resume: a volume stays, and the record becomes ``deleted``.

        True: done, read the record again. False: still open, and the
        lifecycle loop finishes it. None: nothing was done, because the Pod still
        runs, the cluster did not answer, or it has no Pod of this record any
        more. The clean-up of a Pod that is gone could not settle: nobody can
        prove any more that its processes stopped.
        """
        if await self.workspace_has_ended(owner, record) is not True:
            return None
        runtime = str(record[WORKSPACE_RUNTIME_INCARNATION_KEY])
        try:
            pod = await self.read_workspace_pod(owner)
        except Exception:
            return None
        if pod is None or pod.runtime_incarnation != runtime:
            return None
        intent = await self.prepare_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            target_disposition="deleted",
            reclaim_shared_resources=False,
        )
        if not isinstance(intent, dict):
            return False
        cleanup = await self.reconcile_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation=runtime,
            intent_generation=int(intent["intent_generation"]),
        )
        return not cleanup.retryable

    async def read_workspace_pod(
        self, owner: "WorkspaceOwner"
    ) -> WorkspacePodObservation | None:
        """Read the owner's workspace Pod once, as its attestation reads it.

        The same client call as :meth:`attest_workspace_runtime`: the Pod by
        the owner's deterministic name in this namespace. Returns its UID, its
        phase and whether it is being deleted; ``None`` when no Pod has that
        name (404). Any other API error, a time-out or a connection error is
        raised. No owner, endpoint or SSH check is made: the caller compares
        the UID with the runtime it expects.
        """

        if not self._k8s_available or self._core_api is None:
            raise WorkspaceRuntimeAuthorityError(
                "workspace Kubernetes authority is unavailable"
            )
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
        except Exception as exc:
            if getattr(exc, "status", None) == 404:
                return None
            raise
        metadata = getattr(pod, "metadata", None)
        phase = getattr(getattr(pod, "status", None), "phase", None)
        terminating = getattr(metadata, "deletion_timestamp", None) is not None
        ended = _pod_has_exact_process_zero(pod)
        return WorkspacePodObservation(
            runtime_incarnation=str(getattr(metadata, "uid", "") or ""),
            phase=phase,
            terminating=terminating,
            stopped=phase in ("Failed", "Succeeded") and ended,
            still_stopping=terminating and not ended,
            node=_resource_field(getattr(pod, "spec", None), "node_name", "nodeName"),
            created_at=getattr(metadata, "creation_timestamp", None),
        )

    async def _workspace_pod_has_stopped(
        self, owner: "WorkspaceOwner", runtime_incarnation: Any
    ) -> bool:
        """Whether the cluster reports the Pod of exactly this runtime as
        stopped. No answer, no Pod or another Pod is not such a report."""
        try:
            pod = await self.read_workspace_pod(owner)
        except Exception:
            logger.info(
                "Workspace Pod of %s %s could not be read", owner.kind, owner.id
            )
            return False
        return (
            pod is not None
            and pod.stopped
            and pod.runtime_incarnation == str(runtime_incarnation)
        )

    async def wait_for_workspace_code_server(
        self,
        owner: "WorkspaceOwner",
        *,
        expected_runtime_incarnation: str,
        timeout: float = 45.0,
    ) -> bool:
        """Prove code-server answers from one exact workspace Pod UID.

        Kubernetes readiness currently attests SSH.  A delivered warm-attach
        abort's all-UID zero proof also kills code-server, so successor
        recovery has the stronger obligation to recreate the Pod and verify
        the IDE listener before publishing G2 provisioning.  The Pod identity
        is checked both before and after the HTTP probe; replacement, absence,
        or an ambiguous control-plane read fails closed.
        """

        if not self._k8s_available:
            return False
        try:
            expected_runtime_incarnation = str(UUID(str(expected_runtime_incarnation)))
        except (TypeError, ValueError):
            return False

        import httpx

        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, float(timeout))
        async with httpx.AsyncClient(timeout=3.0) as client:
            while loop.time() < deadline:
                try:
                    if (
                        await self.workspace_pod_authority(
                            owner,
                            expected_runtime_incarnation=(expected_runtime_incarnation),
                        )
                        != "exact_live"
                    ):
                        return False
                    pod = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_pod,
                        name=owner.pod_name,
                        namespace=self._namespace,
                    )
                    observed = self._require_workspace_pod_owner(
                        pod,
                        owner=owner,
                        allow_owner_unlabeled=False,
                    )
                    if observed != expected_runtime_incarnation:
                        return False
                    pod_ip = str(getattr(pod.status, "pod_ip", "") or "")
                    if not pod_ip:
                        return False
                    response = await client.get(f"http://{pod_ip}:38080/healthz")
                    if response.status_code < 500:
                        return (
                            await self.workspace_pod_authority(
                                owner,
                                expected_runtime_incarnation=(
                                    expected_runtime_incarnation
                                ),
                            )
                            == "exact_live"
                        )
                except Exception:
                    pass
                await asyncio.sleep(1)
        return False

    # =========================================================================
    # IDE session pods (on-demand code-server for workspace browsing)
    # =========================================================================

    async def create_ide_pod(
        self,
        job_id: str,
        cpu: str = "250m",
        memory: str = "512Mi",
        cpu_limit: str = "1000m",
        memory_limit: str = "2Gi",
        *,
        operation_id: str | None = None,
        creation_reservation: dict[str, Any] | None = None,
        replacement_restore_context: dict[str, Any] | None = None,
    ) -> Optional[str]:
        """Create an IDE only under one durable owner/scope reservation."""

        if not self._k8s_available or self._db is None:
            return None
        reserve = getattr(
            type(self._db),
            "reserve_managed_repository_workspace_creation",
            None,
        )
        settle = getattr(
            type(self._db),
            "settle_managed_repository_workspace_creation_reservation",
            None,
        )
        if not callable(reserve) or not callable(settle):
            return None
        if operation_id is not None:
            try:
                operation_id = _canonical_runtime_uuid(
                    operation_id, label="IDE creation operation"
                )
            except ValueError:
                return None
        if replacement_restore_context is not None and (
            operation_id is None
            or not isinstance(replacement_restore_context, dict)
            or set(replacement_restore_context)
            - {
                "status",
                "source",
                "snapshot_type",
                "started_at",
                "code_server_url",
                "last_activity",
                "idle_timeout_minutes",
                "max_lifetime_minutes",
                "estimated_seconds",
                "cpu_cores",
                "memory",
            }
            or replacement_restore_context.get("status") != "restoring"
            or (
                replacement_restore_context.get("source"),
                replacement_restore_context.get("snapshot_type"),
            )
            not in {("gitea", "gitea"), ("snapshot", "pod")}
            or replacement_restore_context.get("code_server_url") is not None
            or replacement_restore_context.get("last_activity") is not None
            or (
                "started_at" in replacement_restore_context
                and (
                    not isinstance(replacement_restore_context["started_at"], str)
                    or not replacement_restore_context["started_at"]
                )
            )
        ):
            return None
        claimant = f"ide-restore:{operation_id or uuid4()}"
        creation_plan = await self._ide_creation_plan(
            job_id,
            cpu=cpu,
            memory=memory,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
        )
        if creation_reservation is None:
            reservation = await reserve(
                self._db,
                job_id,
                owner_kind="job",
                scope="ide",
                claimant=claimant,
                lease_seconds=1800,
                operation_kind="restore",
                desired_manifest_digest=str(creation_plan["digest"]),
            )
        else:
            reservation = creation_reservation
            if (
                reservation.get("owner_kind") != "job"
                or str(reservation.get("owner_id")) != job_id
                or reservation.get("scope") != "ide"
                or reservation.get("operation_kind") != "restore"
                or reservation.get("desired_manifest_digest") != creation_plan["digest"]
                or not isinstance(reservation.get("claimed_by"), str)
                or type(reservation.get("claim_token")) is not int
                or type(reservation.get("reservation_generation")) is not int
            ):
                return None
        if not isinstance(reservation, dict):
            return None
        owner = WorkspaceOwner.job(job_id)
        async with self._workspace_mutation_guard(owner, scope="ide") as mutation_owned:
            if not mutation_owned:
                return None
            pod_ip = await self._create_ide_pod_reserved(
                job_id,
                cpu=cpu,
                memory=memory,
                cpu_limit=cpu_limit,
                memory_limit=memory_limit,
                _creation_reservation=reservation,
                _creation_plan=creation_plan,
                _replacement_restore=operation_id is not None,
                _replacement_restore_context=replacement_restore_context,
            )
        if pod_ip is None:
            fingerprint = reservation.get("lifecycle_fingerprint")
            if isinstance(fingerprint, str):
                try:
                    fingerprint = json.loads(fingerprint)
                except (TypeError, ValueError):
                    fingerprint = None
            attempt_id = (
                fingerprint.get("restore_attempt_id")
                if isinstance(fingerprint, dict)
                else None
            )
            if attempt_id is not None:
                # This first-create projection already names the reservation.
                # Generic abort would close only the row and strand restoring;
                # the exact cancellation closes both in the 0198 transaction.
                await self.cancel_ide_restore_attempt(
                    job_id,
                    attempt_id=str(attempt_id),
                    reservation_id=str(reservation["id"]),
                    claim_token=int(reservation["claim_token"]),
                )
                return None
            if reservation.get("external_mutation_started_at") is None:
                abort = getattr(
                    type(self._db),
                    "abort_managed_repository_workspace_creation_reservation",
                    None,
                )
                if callable(abort):
                    await abort(
                        self._db,
                        job_id,
                        owner_kind="job",
                        scope="ide",
                        reservation_generation=int(
                            reservation["reservation_generation"]
                        ),
                        claimant=str(reservation["claimed_by"]),
                        claim_token=int(reservation["claim_token"]),
                    )
            return None
        runtime = reservation.get("runtime_incarnation")
        if runtime is None or not await settle(
            self._db,
            job_id,
            owner_kind="job",
            scope="ide",
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
            runtime_incarnation=str(runtime),
        ):
            return None
        return pod_ip

    async def get_ide_creation_result(
        self,
        job_id: str,
        *,
        operation_id: str,
    ) -> dict[str, Any] | None:
        """Read one exact caller-owned IDE restore generation."""

        if self._db is None:
            return None
        try:
            operation_id = _canonical_runtime_uuid(
                operation_id, label="IDE creation operation"
            )
        except ValueError:
            return None
        read = getattr(
            type(self._db),
            "get_managed_repository_workspace_creation_result",
            None,
        )
        if not callable(read):
            return None
        return await read(
            self._db,
            job_id,
            owner_kind="job",
            scope="ide",
            claimant=f"ide-restore:{operation_id}",
            operation_kind="restore",
        )

    async def get_current_ide_creation_result(
        self,
        job_id: str,
    ) -> dict[str, Any] | None:
        """Read only the restore reservation named by current IDE runtime B."""

        if self._db is None:
            return None
        read = getattr(
            type(self._db),
            "get_current_managed_repository_workspace_creation_result",
            None,
        )
        if not callable(read):
            return None
        return await read(
            self._db,
            job_id,
            owner_kind="job",
            scope="ide",
            operation_kind="restore",
        )

    async def _create_ide_pod_reserved(
        self,
        job_id: str,
        cpu: str = "250m",
        memory: str = "512Mi",
        cpu_limit: str = "1000m",
        memory_limit: str = "2Gi",
        *,
        _creation_reservation: dict[str, Any] | None = None,
        _creation_plan: dict[str, Any] | None = None,
        _replacement_restore: bool = False,
        _replacement_restore_context: dict[str, Any] | None = None,
    ) -> Optional[str]:
        """Create a lightweight IDE pod for browsing a job's workspace.

        Unlike ``create_workspace`` (which provisions the agent's execution
        environment), this creates a short-lived pod purely for code-server
        access. The Gitea repo is cloned after the pod is ready via SSH.

        Args:
            job_id: Job UUID.
            cpu/memory: Resource requests (lower than workspace defaults).
            cpu_limit/memory_limit: Resource limits.

        Returns:
            Pod IP if the pod became ready, None on failure.
        """
        if not self._k8s_available:
            return None
        if self._db is None or not isinstance(_creation_reservation, dict):
            return None
        if not isinstance(_creation_plan, dict) or str(
            _creation_plan.get("digest") or ""
        ) != str(_creation_reservation.get("desired_manifest_digest") or ""):
            return None

        pod_name = f"ide-{job_id[:12]}"
        network_tier = str(_creation_plan["network_tier"])
        replacement_projection = (
            {
                "status": "restoring",
                "_restore_attempt_id": None,
                "started_at": datetime.now(timezone.utc).isoformat(),
                "last_activity": None,
                "code_server_url": None,
                **(_replacement_restore_context or {}),
            }
            if _replacement_restore
            else {}
        )

        owner = WorkspaceOwner.job(job_id)
        if not await self._start_workspace_creation_reservation(
            owner,
            _creation_reservation,
            scope="ide",
        ):
            return None

        async def mutation_authority() -> bool:
            return await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="ide",
            )

        cpu = str(_creation_plan["cpu"])
        memory = str(_creation_plan["memory"])
        cpu_limit = str(_creation_plan["cpu_limit"])
        memory_limit = str(_creation_plan["memory_limit"])
        seed_files = _creation_plan.get("seed_files") or {}
        seed_exts = _creation_plan.get("seed_extensions") or {}
        seed_needs_state = bool(_creation_plan.get("seed_needs_state"))
        if not await self._workspace_creation_reservation_is_current(
            owner,
            _creation_reservation,
            scope="ide",
        ):
            return None
        if seed_files or seed_exts:
            if not await self._begin_workspace_creation_effect(
                owner,
                _creation_reservation,
                scope="ide",
                resource_kind="seed",
            ):
                return None
        seed_cm = await self._create_seed_configmap(
            pod_name,
            seed_files,
            seed_exts,
            needs_state=seed_needs_state,
            expected_owner=owner,
            creation_reservation_id=str(_creation_reservation["id"]),
            mutation_authority=mutation_authority,
        )
        if seed_cm is not None:
            try:
                reservation_seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_cm,
                    namespace=self._namespace,
                )
                reservation_seed_uid = self._require_stateless_seed_configmap_identity(
                    reservation_seed,
                    owner=owner,
                    pod_name=pod_name,
                    creation_reservation_id=str(_creation_reservation["id"]),
                )
            except Exception:
                return None
            if not await self._record_workspace_creation_resource(
                owner,
                _creation_reservation,
                scope="ide",
                resource_kind="seed",
                resource_uid=reservation_seed_uid,
            ):
                return None

        pod_manifest = self._build_pod_manifest(
            pod_name=pod_name,
            owner=owner,
            image=str(_creation_plan["image"]),
            cpu=cpu,
            memory=memory,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
            network_tier=network_tier,
            seed_configmap=seed_cm,
            creation_reservation_id=str(_creation_reservation["id"]),
            network_gate=_plan_network_gate(_creation_plan),
        )

        # Override labels to distinguish IDE pods from workspace pods
        pod_manifest["metadata"]["labels"]["srw/component"] = "ide-session"

        try:
            if not await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="ide",
            ):
                return None
            if not await self._begin_workspace_creation_effect(
                owner,
                _creation_reservation,
                scope="ide",
                resource_kind="pod",
            ):
                return None
            reused_existing_pod = False
            try:
                created_pod = await self._bounded_kubernetes_mutation(
                    self._core_api.create_namespaced_pod,
                    namespace=self._namespace,
                    body=pod_manifest,
                )
                if created_pod is None:
                    created_pod = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_pod,
                        name=pod_name,
                        namespace=self._namespace,
                    )
                runtime_incarnation = self._require_workspace_pod_owner(
                    created_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    expected_network_tier=network_tier,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
            except Exception as create_error:
                if getattr(create_error, "status", None) != 409:
                    raise
                reused_existing_pod = True
                created_pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
                runtime_incarnation = self._require_workspace_pod_owner(
                    created_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    expected_network_tier=network_tier,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
            self._require_workspace_creation_reservation_annotation(
                created_pod,
                reservation_id=str(_creation_reservation["id"]),
            )
            if not await self._authorize_workspace_creation_runtime(
                owner,
                _creation_reservation,
                scope="ide",
                runtime_incarnation=runtime_incarnation,
            ):
                return None
            if not await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="ide",
            ) or not await self._db.merge_ide_session_context(
                job_id,
                {
                    **replacement_projection,
                    WORKSPACE_RUNTIME_INCARNATION_KEY: runtime_incarnation,
                    WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY: str(
                        _creation_reservation["id"]
                    ),
                    WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY: str(
                        _creation_reservation["claim_token"]
                    ),
                    "container_name": pod_name,
                    "restore_type": "k8s_container",
                },
            ):
                return None
            observed_seed = self._require_stateless_pod_storage_binding(
                created_pod,
                owner=owner,
                expected_pvc_name=None,
                expected_seed_configmap=(
                    _UNSPECIFIED_RESOURCE_BINDING if reused_existing_pod else seed_cm
                ),
                expected_pod_name=pod_name,
            )
            if reused_existing_pod:
                # Settings can drift while an exact-owner IDE Pod remains
                # live. Its immutable mount plan, not today's desired seed,
                # remains authoritative. Never delete an incumbent-bound CM.
                if observed_seed is not None:
                    existing_seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=observed_seed,
                        namespace=self._namespace,
                    )
                    existing_seed_uid = self._require_stateless_seed_configmap_identity(
                        existing_seed,
                        owner=owner,
                        pod_name=pod_name,
                        creation_reservation_id=str(_creation_reservation["id"]),
                    )
                    try:
                        seed_owner_reference = (
                            self._exact_seed_configmap_pod_owner_reference(
                                existing_seed,
                                pod_name=pod_name,
                                runtime_incarnation=runtime_incarnation,
                            )
                        )
                    except WorkspaceRuntimeAuthorityError:
                        return None
                    if seed_owner_reference is None:
                        if not await self._begin_workspace_creation_effect(
                            owner,
                            _creation_reservation,
                            scope="ide",
                            resource_kind="seed",
                        ) or not await self._adopt_configmap(
                            observed_seed,
                            created_pod,
                            expected_owner=owner,
                            expected_configmap_uid=existing_seed_uid,
                            creation_reservation_id=str(_creation_reservation["id"]),
                            mutation_authority=mutation_authority,
                        ):
                            return None
                elif seed_cm is not None:
                    # A response may be ambiguous after seed creation. Leave
                    # the exact reservation-owned ConfigMap for reconciliation
                    # instead of deleting by deterministic name.
                    return None
                seed_cm = observed_seed
            elif not await self._workspace_creation_reservation_is_current(
                owner,
                _creation_reservation,
                scope="ide",
            ) or (
                await self._adopt_configmap(
                    seed_cm,
                    created_pod,
                    expected_owner=owner,
                    creation_reservation_id=str(_creation_reservation["id"]),
                    mutation_authority=mutation_authority,
                )
                is not True
            ):
                return None
            if not await self._record_workspace_creation_resources(
                owner,
                _creation_reservation,
                scope="ide",
                runtime_incarnation=runtime_incarnation,
                pod_name=pod_name,
                seed_configmap=seed_cm,
                pvc_name=None,
            ):
                return None
            logger.info("IDE pod created: %s (job %s)", pod_name, job_id)

            pod_ip = await self._wait_for_ready(
                pod_name,
                timeout=90,
                expected_owner=owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_network_tier=network_tier,
                expected_pvc_name=None,
                expected_seed_configmap=seed_cm,
                expected_pod_name=pod_name,
                expected_component="ide-session",
            )
            if pod_ip:
                if self._db is None:
                    return None
                (
                    backing_id,
                    host_fingerprint,
                    confirmed_runtime,
                ) = await self._trusted_pod_ssh_identity(
                    pod_name,
                    expected_owner=owner,
                    expected_runtime_incarnation=runtime_incarnation,
                    expected_network_tier=network_tier,
                    expected_seed_configmap=seed_cm,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
                if (
                    confirmed_runtime != runtime_incarnation
                    or not backing_id.startswith("k8s-pod:")
                ):
                    return None
                if seed_needs_state:
                    seed_attestation = await self.attest_ide_runtime(
                        job_id,
                        expected_runtime_incarnation=runtime_incarnation,
                    )
                    if not (
                        seed_attestation.runtime_incarnation == runtime_incarnation
                        and seed_attestation.pod_ip == pod_ip
                        and seed_attestation.backing_id == backing_id
                        and seed_attestation.ssh_host_key_fingerprint
                        == host_fingerprint
                        and await self._workspace_creation_reservation_is_current(
                            owner,
                            _creation_reservation,
                            scope="ide",
                        )
                    ):
                        return None
                    if not await self._seed_workspace_state(
                        owner,
                        seed_attestation,
                        scope="ide",
                        mutation_authority=mutation_authority,
                    ):
                        return None
                if not await self._workspace_creation_reservation_is_current(
                    owner,
                    _creation_reservation,
                    scope="ide",
                ) or not await self._db.merge_ide_session_context(
                    job_id,
                    {
                        **replacement_projection,
                        WORKSPACE_RUNTIME_INCARNATION_KEY: runtime_incarnation,
                        WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY: str(
                            _creation_reservation["id"]
                        ),
                        WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY: str(
                            _creation_reservation["claim_token"]
                        ),
                        "ssh_host_key_fingerprint": host_fingerprint,
                        "pod_ip": pod_ip,
                    },
                ):
                    return None
                logger.info("IDE pod ready: %s @ %s (job %s)", pod_name, pod_ip, job_id)
                return pod_ip

            logger.warning(
                "IDE pod created but not ready within timeout: %s (job %s)",
                pod_name,
                job_id,
            )
            return None
        except Exception as e:
            logger.error("Failed to create IDE pod for job %s: %s", job_id, e)
            return None

    async def delete_ide_pod_with_outcome(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str | None = None,
        cleanup_intent: dict[str, Any] | None = None,
        _mutation_guard_held: bool = False,
    ) -> RuntimeDeletionOutcome:
        """Delete an IDE Pod only after exact repository-agent process-zero."""
        if not self._k8s_available:
            return _RUNTIME_DELETION_REFUSED

        pod_name = f"ide-{job_id[:12]}"
        owner = WorkspaceOwner.job(job_id)
        if not _mutation_guard_held:
            async with self._workspace_mutation_guard(owner, scope="ide") as owned:
                if not owned:
                    return _RUNTIME_DELETION_REFUSED
                return await self.delete_ide_pod_with_outcome(
                    job_id,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    cleanup_intent=cleanup_intent,
                    _mutation_guard_held=True,
                )
        if (
            cleanup_intent is None
            and expected_runtime_incarnation is not None
            and self._db is not None
        ):
            read_intent = getattr(
                type(self._db),
                "get_managed_repository_workspace_cleanup_intent",
                None,
            )
            if callable(read_intent):
                cleanup_intent = await read_intent(
                    self._db,
                    job_id,
                    owner_kind="job",
                    scope="ide",
                    runtime_incarnation=expected_runtime_incarnation,
                )
        runtime_uid: str | None = None
        already_absent = False
        retained_for_process_zero = False

        try:
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
                runtime_uid = self._require_workspace_pod_owner(
                    pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    allow_terminating=True,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
                if expected_runtime_incarnation is not None and runtime_uid != str(
                    expected_runtime_incarnation
                ):
                    if (
                        isinstance(cleanup_intent, dict)
                        and str(cleanup_intent.get("runtime_incarnation") or "")
                        == str(expected_runtime_incarnation)
                        and str(cleanup_intent.get("resource_policy") or "")
                        == "preserve"
                        and cleanup_intent.get("resources_captured_at") is not None
                        and isinstance(cleanup_intent.get("claimed_by"), str)
                        and cleanup_intent.get("claimed_by")
                        and await self._cleanup_claim_is_current(
                            cleanup_intent,
                            claimant=str(cleanup_intent["claimed_by"]),
                        )
                        and await self._managed_repository_process_zero_replay_authority(
                            owner,
                            scope="ide",
                            runtime_incarnation=str(expected_runtime_incarnation),
                        )
                        == "stale"
                    ):
                        return _STALE_RUNTIME_SETTLED
                    return _RUNTIME_DELETION_REFUSED
                if cleanup_intent is None:
                    cleanup_intent = await self.prepare_ide_cleanup_intent(
                        job_id,
                        expected_runtime_incarnation=runtime_uid,
                        target_disposition="expired",
                    )
                if cleanup_intent is None:
                    cleanup_intent = await self.prepare_ide_cleanup_intent(
                        job_id,
                        expected_runtime_incarnation=runtime_uid,
                        target_disposition="expired",
                        allow_stale_predecessor=True,
                    )
                if (
                    not isinstance(cleanup_intent, dict)
                    or cleanup_intent.get("resources_captured_at") is None
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                retained_for_process_zero = self._has_stateless_process_zero_finalizer(
                    pod
                )
                authority = self._classify_exact_ide_pod(pod, runtime_uid)
                if retained_for_process_zero:
                    # The finalizer makes Kubernetes termination—not an SSH
                    # race—the process-zero boundary for all newly created IDE
                    # Pods.  Persist the receipt only after this exact UID is
                    # terminal below.
                    process_zero = False
                elif authority == "exact_terminal":
                    process_zero = True
                elif authority == "exact_live":
                    if (
                        self._db is None
                        or not await self._db.claim_managed_repository_workspace_retirement(
                            job_id,
                            owner_kind="job",
                            scope="ide",
                            provisioner="k8s",
                            runtime_incarnation=runtime_uid,
                        )
                    ):
                        return _RUNTIME_DELETION_REFUSED
                    attestation = await self.attest_ide_runtime(
                        job_id,
                        expected_runtime_incarnation=runtime_uid,
                    )
                    process_zero = await retire_managed_repository_processes(
                        host=attestation.pod_ip,
                        port=attestation.port,
                        host_key_fingerprint=(attestation.ssh_host_key_fingerprint),
                        operation="IDE managed repository process retirement",
                    )
                    if process_zero:
                        process_zero = await self._ide_pod_authority(
                            job_id,
                            expected_runtime_incarnation=runtime_uid,
                        ) in {"exact_live", "exact_terminal"}
                else:
                    return _RUNTIME_DELETION_REFUSED
                if not retained_for_process_zero:
                    if (
                        not process_zero
                        or self._db is None
                        or not await self._db.record_managed_repository_workspace_process_zero(
                            job_id,
                            owner_kind="job",
                            scope="ide",
                            provisioner="k8s",
                            runtime_incarnation=runtime_uid,
                        )
                    ):
                        return _RUNTIME_DELETION_REFUSED
            except Exception as read_error:
                if getattr(read_error, "status", None) != 404:
                    raise
                if self._db is None:
                    return _RUNTIME_DELETION_REFUSED
                if (
                    not isinstance(cleanup_intent, dict)
                    or cleanup_intent.get("resources_captured_at") is None
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                job = await self._db.get_job(job_id)
                context = job.get("context") if isinstance(job, dict) else None
                if isinstance(context, str):
                    context = json.loads(context)
                ide = context.get("ide_session") if isinstance(context, dict) else None
                current_runtime_uid = (
                    str(ide.get(WORKSPACE_RUNTIME_INCARNATION_KEY) or "")
                    if isinstance(ide, dict)
                    else ""
                )
                runtime_uid = str(
                    expected_runtime_incarnation or current_runtime_uid or ""
                )
                if not runtime_uid:
                    return _RUNTIME_DELETION_REFUSED
                replay_authority = (
                    await self._managed_repository_process_zero_replay_authority(
                        owner,
                        scope="ide",
                        runtime_incarnation=runtime_uid,
                    )
                )
                if replay_authority is None:
                    return _RUNTIME_DELETION_REFUSED
                if replay_authority == "stale":
                    # The replacement IDE owns the deterministic seed name;
                    # settle only the predecessor replay.
                    return _STALE_RUNTIME_SETTLED
                already_absent = True
            if not already_absent:
                if (
                    not isinstance(cleanup_intent, dict)
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                await self._bounded_kubernetes_mutation(
                    self._core_api.delete_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                    grace_period_seconds=5,
                    body={"preconditions": {"uid": runtime_uid}},
                )
            if retained_for_process_zero and not already_absent:
                deadline = asyncio.get_event_loop().time() + 30
                while asyncio.get_event_loop().time() < deadline:
                    authority = await self._ide_pod_authority(
                        job_id,
                        expected_runtime_incarnation=runtime_uid,
                    )
                    if authority == "exact_terminal":
                        break
                    if authority in {"replacement", "exact_absent"}:
                        return _RUNTIME_DELETION_REFUSED
                    await asyncio.sleep(1)
                else:
                    return _RUNTIME_DELETION_REFUSED
                if (
                    not isinstance(cleanup_intent, dict)
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                released_finalizer = await self._release_process_zero_finalizer(
                    owner,
                    pod_name=pod_name,
                    expected_runtime_incarnation=runtime_uid,
                    scope="ide",
                    expected_component="ide-session",
                    _mutation_guard_held=True,
                )
                if not released_finalizer:
                    if (
                        await self._ide_pod_authority(
                            job_id,
                            expected_runtime_incarnation=runtime_uid,
                        )
                        != "exact_absent"
                    ):
                        return _RUNTIME_DELETION_REFUSED
                    replay_authority = (
                        await self._managed_repository_process_zero_replay_authority(
                            owner,
                            scope="ide",
                            runtime_incarnation=runtime_uid,
                        )
                    )
                    if replay_authority == "stale":
                        return _STALE_RUNTIME_SETTLED
                    if replay_authority != "current":
                        return _RUNTIME_DELETION_REFUSED
                    already_absent = True
                if not already_absent:
                    deadline = asyncio.get_event_loop().time() + 30
                    while asyncio.get_event_loop().time() < deadline:
                        if (
                            await self._ide_pod_authority(
                                job_id,
                                expected_runtime_incarnation=runtime_uid,
                            )
                            == "exact_absent"
                        ):
                            break
                        await asyncio.sleep(1)
                    else:
                        return _RUNTIME_DELETION_REFUSED
            replay_authority = (
                await self._managed_repository_process_zero_replay_authority(
                    owner,
                    scope="ide",
                    runtime_incarnation=str(runtime_uid or ""),
                )
            )
            if replay_authority == "stale":
                return _STALE_RUNTIME_SETTLED
            logger.info("IDE pod deleted: %s (job %s)", pod_name, job_id)
            if (
                not isinstance(cleanup_intent, dict)
                or not isinstance(cleanup_intent.get("claimed_by"), str)
                or not cleanup_intent.get("claimed_by")
                or not await self._cleanup_claim_is_current(
                    cleanup_intent,
                    claimant=str(cleanup_intent["claimed_by"]),
                )
            ):
                return _RUNTIME_DELETION_REFUSED
            return (
                _CURRENT_RUNTIME_DELETED
                if await self._delete_seed_configmap(
                    pod_name,
                    expected_owner=owner,
                    expected_pod_uid=runtime_uid,
                    expected_configmap_uid=(
                        cleanup_intent.get("seed_configmap_uid")
                        if isinstance(cleanup_intent, dict)
                        else _UNSPECIFIED_RESOURCE_BINDING
                    ),
                )
                else _RUNTIME_DELETION_REFUSED
            )
        except Exception as e:
            if hasattr(e, "status") and e.status == 404:
                replay_authority = (
                    await self._managed_repository_process_zero_replay_authority(
                        owner,
                        scope="ide",
                        runtime_incarnation=str(runtime_uid or ""),
                    )
                )
                if replay_authority == "stale":
                    return _STALE_RUNTIME_SETTLED
                if replay_authority != "current":
                    return _RUNTIME_DELETION_REFUSED
                if (
                    not isinstance(cleanup_intent, dict)
                    or not isinstance(cleanup_intent.get("claimed_by"), str)
                    or not cleanup_intent.get("claimed_by")
                    or not await self._cleanup_claim_is_current(
                        cleanup_intent,
                        claimant=str(cleanup_intent["claimed_by"]),
                    )
                ):
                    return _RUNTIME_DELETION_REFUSED
                return (
                    _CURRENT_RUNTIME_DELETED
                    if await self._delete_seed_configmap(
                        pod_name,
                        expected_owner=owner,
                        expected_pod_uid=runtime_uid,
                        expected_configmap_uid=(
                            cleanup_intent.get("seed_configmap_uid")
                            if isinstance(cleanup_intent, dict)
                            else _UNSPECIFIED_RESOURCE_BINDING
                        ),
                    )
                    else _RUNTIME_DELETION_REFUSED
                )
            logger.error("Failed to delete IDE pod for job %s: %s", job_id, e)
            return _RUNTIME_DELETION_REFUSED

    async def delete_ide_pod(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str | None = None,
    ) -> bool:
        """Compatibility wrapper that completes the durable IDE intent."""

        runtime = expected_runtime_incarnation
        if runtime is None:
            if not self._k8s_available:
                return False
            pod_name = f"ide-{job_id[:12]}"
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
                runtime = self._require_workspace_pod_owner(
                    pod,
                    owner=WorkspaceOwner.job(job_id),
                    allow_owner_unlabeled=False,
                    allow_terminating=True,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
            except Exception:
                return False
        intent = await self.prepare_ide_cleanup_intent(
            job_id,
            expected_runtime_incarnation=str(runtime),
            target_disposition="expired",
        )
        if not isinstance(intent, dict):
            return False
        outcome = await self.reconcile_ide_cleanup_intent(
            job_id,
            expected_runtime_incarnation=str(runtime),
            intent_generation=int(intent["intent_generation"]),
        )
        return outcome.state == "settled"

    @staticmethod
    async def _create_ide_pod_legacy(
        self,
        job_id: str,
        cpu: str = "250m",
        memory: str = "512Mi",
        cpu_limit: str = "1000m",
        memory_limit: str = "2Gi",
    ) -> Optional[str]:
        """Create a lightweight IDE pod for browsing a job's workspace.

        Unlike ``create_workspace`` (which provisions the agent's execution
        environment), this creates a short-lived pod purely for code-server
        access. The Gitea repo is cloned after the pod is ready via SSH.

        Args:
            job_id: Job UUID.
            cpu/memory: Resource requests (lower than workspace defaults).
            cpu_limit/memory_limit: Resource limits.

        Returns:
            Pod IP if the pod became ready, None on failure.
        """
        if not self._k8s_available:
            return None

        pod_name = f"ide-{job_id[:12]}"
        network_tier = await self._resolve_network_tier(job_id, kind="job")
        network_gate = await self._network_gate_entry()

        owner = WorkspaceOwner.job(job_id)
        seed_files = await self._resolve_ide_seed_files(owner)
        seed_exts = await self._resolve_ide_extensions(owner)
        seed_needs_state = await self._resolve_ide_needs_state(owner, seed_exts)
        seed_cm = await self._create_seed_configmap(
            pod_name,
            seed_files,
            seed_exts,
            needs_state=seed_needs_state,
            expected_owner=owner,
        )

        pod_manifest = self._build_pod_manifest(
            pod_name=pod_name,
            owner=owner,
            image=self._workspace_image,
            cpu=cpu,
            memory=memory,
            cpu_limit=cpu_limit,
            memory_limit=memory_limit,
            network_tier=network_tier,
            seed_configmap=seed_cm,
            network_gate=network_gate,
        )

        # Override labels to distinguish IDE pods from workspace pods
        pod_manifest["metadata"]["labels"]["srw/component"] = "ide-session"

        try:
            reused_existing_pod = False
            try:
                created_pod = await self._bounded_kubernetes_call(
                    self._core_api.create_namespaced_pod,
                    namespace=self._namespace,
                    body=pod_manifest,
                )
                if created_pod is None:
                    created_pod = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_pod,
                        name=pod_name,
                        namespace=self._namespace,
                    )
                runtime_incarnation = self._require_workspace_pod_owner(
                    created_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    expected_network_tier=network_tier,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
            except Exception as create_error:
                if getattr(create_error, "status", None) != 409:
                    raise
                reused_existing_pod = True
                created_pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
                runtime_incarnation = self._require_workspace_pod_owner(
                    created_pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    expected_network_tier=network_tier,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
            if self._db is None or not await self._db.merge_ide_session_context(
                job_id,
                {
                    WORKSPACE_RUNTIME_INCARNATION_KEY: runtime_incarnation,
                    "container_name": pod_name,
                    "restore_type": "k8s_container",
                },
            ):
                return None
            observed_seed = self._require_stateless_pod_storage_binding(
                created_pod,
                owner=owner,
                expected_pvc_name=None,
                expected_seed_configmap=(
                    _UNSPECIFIED_RESOURCE_BINDING if reused_existing_pod else seed_cm
                ),
                expected_pod_name=pod_name,
            )
            if reused_existing_pod:
                # Settings can drift while an exact-owner IDE Pod remains
                # live. Its immutable mount plan, not today's desired seed,
                # remains authoritative. Never delete an incumbent-bound CM.
                if observed_seed is not None:
                    existing_seed = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=observed_seed,
                        namespace=self._namespace,
                    )
                    try:
                        self._require_stateless_seed_configmap_identity(
                            existing_seed,
                            owner=owner,
                            pod_name=pod_name,
                        )
                    except WorkspaceRuntimeAuthorityError:
                        await self._require_legacy_seed_configmap_migration(
                            existing_seed,
                            owner=owner,
                            pod_name=pod_name,
                        )
                elif seed_cm is not None:
                    if not await self._delete_seed_configmap(
                        pod_name,
                        expected_owner=owner,
                    ):
                        return None
                seed_cm = observed_seed
            elif (
                await self._adopt_configmap(
                    seed_cm,
                    created_pod,
                    expected_owner=owner,
                )
                is not True
            ):
                return None
            logger.info("IDE pod created: %s (job %s)", pod_name, job_id)

            pod_ip = await self._wait_for_ready(
                pod_name,
                timeout=90,
                expected_owner=owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_network_tier=network_tier,
                expected_pvc_name=None,
                expected_seed_configmap=seed_cm,
                expected_pod_name=pod_name,
                expected_component="ide-session",
            )
            if pod_ip:
                if self._db is None:
                    return None
                (
                    backing_id,
                    host_fingerprint,
                    confirmed_runtime,
                ) = await self._trusted_pod_ssh_identity(
                    pod_name,
                    expected_owner=owner,
                    expected_runtime_incarnation=runtime_incarnation,
                    expected_network_tier=network_tier,
                    expected_seed_configmap=seed_cm,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
                if (
                    confirmed_runtime != runtime_incarnation
                    or not backing_id.startswith("k8s-pod:")
                ):
                    return None
                await self._db.merge_ide_session_context(
                    job_id,
                    {
                        WORKSPACE_RUNTIME_INCARNATION_KEY: runtime_incarnation,
                        "ssh_host_key_fingerprint": host_fingerprint,
                        "pod_ip": pod_ip,
                    },
                )
                logger.info("IDE pod ready: %s @ %s (job %s)", pod_name, pod_ip, job_id)
                # Stream license/globalStorage state in (Phase B); fire-and-forget.
                asyncio.create_task(self._seed_workspace_state(owner, pod_ip))
                return pod_ip

            logger.warning(
                "IDE pod created but not ready within timeout: %s (job %s)",
                pod_name,
                job_id,
            )
            return None
        except Exception as e:
            logger.error("Failed to create IDE pod for job %s: %s", job_id, e)
            return None

    async def _delete_ide_pod_legacy(self, job_id: str) -> bool:
        """Delete an IDE Pod only after exact repository-agent process-zero."""
        if not self._k8s_available:
            return False

        pod_name = f"ide-{job_id[:12]}"
        owner = WorkspaceOwner.job(job_id)
        runtime_uid: str | None = None
        already_absent = False
        retained_for_process_zero = False

        try:
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
                runtime_uid = self._require_workspace_pod_owner(
                    pod,
                    owner=owner,
                    allow_owner_unlabeled=False,
                    allow_terminating=True,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )
                retained_for_process_zero = self._has_stateless_process_zero_finalizer(
                    pod
                )
                authority = self._classify_exact_ide_pod(pod, runtime_uid)
                if retained_for_process_zero:
                    # The finalizer makes Kubernetes termination—not an SSH
                    # race—the process-zero boundary for all newly created IDE
                    # Pods.  Persist the receipt only after this exact UID is
                    # terminal below.
                    process_zero = False
                elif authority == "exact_terminal":
                    process_zero = True
                elif authority == "exact_live":
                    if (
                        self._db is None
                        or not await self._db.claim_managed_repository_workspace_retirement(
                            job_id,
                            owner_kind="job",
                            scope="ide",
                            provisioner="k8s",
                            runtime_incarnation=runtime_uid,
                        )
                    ):
                        return False
                    attestation = await self.attest_ide_runtime(
                        job_id,
                        expected_runtime_incarnation=runtime_uid,
                    )
                    process_zero = await retire_managed_repository_processes(
                        host=attestation.pod_ip,
                        port=attestation.port,
                        host_key_fingerprint=(attestation.ssh_host_key_fingerprint),
                        operation="IDE managed repository process retirement",
                    )
                    if process_zero:
                        process_zero = await self._ide_pod_authority(
                            job_id,
                            expected_runtime_incarnation=runtime_uid,
                        ) in {"exact_live", "exact_terminal"}
                else:
                    return False
                if not retained_for_process_zero:
                    if (
                        not process_zero
                        or self._db is None
                        or not await self._db.record_managed_repository_workspace_process_zero(
                            job_id,
                            owner_kind="job",
                            scope="ide",
                            provisioner="k8s",
                            runtime_incarnation=runtime_uid,
                        )
                    ):
                        return False
            except Exception as read_error:
                if getattr(read_error, "status", None) != 404:
                    raise
                if self._db is None:
                    return False
                job = await self._db.get_job(job_id)
                context = job.get("context") if isinstance(job, dict) else None
                if isinstance(context, str):
                    context = json.loads(context)
                ide = context.get("ide_session") if isinstance(context, dict) else None
                runtime_uid = (
                    str(ide.get(WORKSPACE_RUNTIME_INCARNATION_KEY) or "")
                    if isinstance(ide, dict)
                    else ""
                )
                if (
                    not runtime_uid
                    or not await self._db.managed_repository_workspace_process_zero_is_current(
                        job_id,
                        owner_kind="job",
                        scope="ide",
                        provisioner="k8s",
                        runtime_incarnation=runtime_uid,
                    )
                ):
                    return False
                already_absent = True
            if not already_absent:
                await self._bounded_kubernetes_call(
                    self._core_api.delete_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                    grace_period_seconds=5,
                    body={"preconditions": {"uid": runtime_uid}},
                )
            if retained_for_process_zero and not already_absent:
                deadline = asyncio.get_event_loop().time() + 30
                while asyncio.get_event_loop().time() < deadline:
                    authority = await self._ide_pod_authority(
                        job_id,
                        expected_runtime_incarnation=runtime_uid,
                    )
                    if authority == "exact_terminal":
                        break
                    if authority in {"replacement", "exact_absent"}:
                        return False
                    await asyncio.sleep(1)
                else:
                    return False
                if not await self._release_process_zero_finalizer(
                    owner,
                    pod_name=pod_name,
                    expected_runtime_incarnation=runtime_uid,
                    scope="ide",
                    expected_component="ide-session",
                ):
                    return False
                deadline = asyncio.get_event_loop().time() + 30
                while asyncio.get_event_loop().time() < deadline:
                    if (
                        await self._ide_pod_authority(
                            job_id,
                            expected_runtime_incarnation=runtime_uid,
                        )
                        == "exact_absent"
                    ):
                        break
                    await asyncio.sleep(1)
                else:
                    return False
            logger.info("IDE pod deleted: %s (job %s)", pod_name, job_id)
            return await self._delete_seed_configmap(
                pod_name,
                expected_owner=owner,
                expected_pod_uid=runtime_uid,
            )
        except Exception as e:
            if hasattr(e, "status") and e.status == 404:
                return await self._delete_seed_configmap(
                    pod_name,
                    expected_owner=owner,
                    expected_pod_uid=runtime_uid,
                )
            logger.error("Failed to delete IDE pod for job %s: %s", job_id, e)
            return False

    @staticmethod
    def _classify_exact_ide_pod(pod: Any, runtime_uid: str) -> str:
        if str(getattr(getattr(pod, "metadata", None), "uid", "") or "") != str(
            runtime_uid
        ):
            return "replacement"
        if _pod_has_exact_process_zero(pod):
            return "exact_terminal"
        if getattr(getattr(pod, "metadata", None), "deletion_timestamp", None):
            return "unknown"
        if getattr(getattr(pod, "status", None), "phase", None) in {
            "Running",
            "Pending",
        }:
            return "exact_live"
        return "unknown"

    async def _ide_pod_authority(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str,
    ) -> str:
        if not self._k8s_available:
            return "unknown"
        pod_name = f"ide-{job_id[:12]}"
        owner = WorkspaceOwner.job(job_id)
        try:
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            observed = self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
                expected_pod_name=pod_name,
                expected_component="ide-session",
            )
        except Exception as exc:
            return "exact_absent" if getattr(exc, "status", None) == 404 else "unknown"
        if observed != expected_runtime_incarnation:
            return "replacement"
        return self._classify_exact_ide_pod(pod, observed)

    async def ide_pod_live(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str,
    ) -> bool | None:
        """Probe the exact IDE Pod without treating uncertainty as absence."""

        authority = await self._ide_pod_authority(
            job_id,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )
        if authority == "exact_live":
            return True
        if authority in {"exact_absent", "exact_terminal", "replacement"}:
            return False
        return None

    async def attest_ide_runtime(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str,
    ) -> WorkspaceRuntimeAttestation:
        """Attest one live IDE Pod and its pinned SSH identity."""

        pod_name = f"ide-{job_id[:12]}"
        owner = WorkspaceOwner.job(job_id)
        try:
            network_tier = await self._resolve_network_tier(job_id, kind="job")
        except WorkspaceNetworkUnavailable as exc:
            raise WorkspaceRuntimeAuthorityError(
                f"IDE network is unavailable: {exc}"
            ) from exc
        pod = await self._bounded_kubernetes_call(
            self._core_api.read_namespaced_pod,
            name=pod_name,
            namespace=self._namespace,
        )
        observed = self._require_workspace_pod_owner(
            pod,
            owner=owner,
            allow_owner_unlabeled=False,
            expected_network_tier=network_tier,
            expected_pod_name=pod_name,
            expected_component="ide-session",
        )
        if observed != expected_runtime_incarnation:
            raise WorkspaceRuntimeAuthorityError("IDE Pod UID changed")
        status = getattr(pod, "status", None)
        pod_ip = str(getattr(status, "pod_ip", "") or "")
        statuses = getattr(status, "container_statuses", None)
        if (
            getattr(status, "phase", None) != "Running"
            or not pod_ip
            or not statuses
            or any(getattr(item, "ready", None) is not True for item in statuses)
        ):
            raise WorkspaceRuntimeAuthorityError("IDE Pod is not ready")
        backing_id, fingerprint, confirmed = await self._trusted_pod_ssh_identity(
            pod_name,
            expected_owner=owner,
            expected_runtime_incarnation=observed,
            expected_network_tier=network_tier,
            pvc_name=None,
            expected_pod_name=pod_name,
            expected_component="ide-session",
        )
        if confirmed != observed or not backing_id.startswith("k8s-pod:"):
            raise WorkspaceRuntimeAuthorityError("IDE Pod identity changed")
        return WorkspaceRuntimeAttestation(
            backing_id=backing_id,
            workspace_generation=observed,
            runtime_incarnation=observed,
            ssh_host_key_fingerprint=fingerprint,
            host=pod_ip,
            pod_ip=pod_ip,
        )

    # =========================================================================
    # Internal helpers
    # =========================================================================

    async def _create_pvc(
        self,
        pvc_name: str,
        size: str = "10Gi",
        labels: Optional[dict] = None,
        *,
        storage_class: str | None = None,
        expected_owner: WorkspaceOwner | None = None,
        creation_reservation_id: str | None = None,
        mutation_authority: Callable[[], Awaitable[bool]] | None = None,
        expected_retained_pvc_uid: str | None = None,
        created_receipt: Callable[[str], Awaitable[bool]] | None = None,
    ) -> Optional[str]:
        """Create a PVC for workspace data. Idempotent.

        Returns ``"created"`` for a new volume, ``"reused"`` if the PVC already
        existed (409, or 403 on a full quota — i.e. a reattach), or ``None`` on
        failure.
        """
        if not self._k8s_available:
            return None
        resolved_storage_class = storage_class or self._storage_class

        if expected_retained_pvc_uid is not None:
            try:
                if expected_owner is None or (
                    mutation_authority is not None and not await mutation_authority()
                ):
                    return None
                retained = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                observed_uid = self._require_stateless_pvc_identity(
                    retained,
                    owner=expected_owner,
                    pvc_name=pvc_name,
                    allow_any_storage_class=True,
                )
                return "reused" if observed_uid == expected_retained_pvc_uid else None
            except Exception:
                return None

        pvc_labels = {
            "app": "srw-workspace",
            "srw/component": "workspace-pvc",
            "srw.io/component": "agent-workspace",
        }
        if labels:
            pvc_labels.update(labels)

        pvc_manifest = {
            "apiVersion": "v1",
            "kind": "PersistentVolumeClaim",
            "metadata": {
                "name": pvc_name,
                "namespace": self._namespace,
                "labels": pvc_labels,
                **(
                    {
                        "annotations": {
                            WORKSPACE_CREATION_RESERVATION_ANNOTATION: str(
                                UUID(creation_reservation_id)
                            )
                        }
                    }
                    if creation_reservation_id is not None
                    else {}
                ),
            },
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": resolved_storage_class,
                "resources": {"requests": {"storage": size}},
            },
        }

        try:
            if mutation_authority is not None and not await mutation_authority():
                raise WorkspaceRuntimeAuthorityError(
                    "workspace creation authority expired before PVC create"
                )
            created = await self._bounded_kubernetes_mutation(
                self._core_api.create_namespaced_persistent_volume_claim,
                namespace=self._namespace,
                body=pvc_manifest,
            )
            if expected_owner is not None:
                try:
                    claim = created or await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                    self._require_stateless_pvc_identity(
                        claim,
                        owner=expected_owner,
                        pvc_name=pvc_name,
                        expected_storage_class=resolved_storage_class,
                    )
                    if created is not None and creation_reservation_id is not None:
                        self._require_workspace_creation_reservation_annotation(
                            claim,
                            reservation_id=creation_reservation_id,
                        )
                except Exception as authority_error:
                    logger.error(
                        "Stateless workspace PVC authority failed for %s %s: %s",
                        expected_owner.kind,
                        expected_owner.id,
                        authority_error,
                    )
                    return None
            if created_receipt is not None:
                metadata = getattr(created, "metadata", None)
                uid = str(getattr(metadata, "uid", "") or "")
                if (
                    not uid
                    or getattr(metadata, "name", None) != pvc_name
                    or getattr(metadata, "namespace", None) != self._namespace
                    or not await created_receipt(uid)
                ):
                    return None
            logger.info(
                "PVC created: %s (storageClass=%s)", pvc_name, resolved_storage_class
            )
            return "created"
        except Exception as e:
            exists = hasattr(e, "status") and e.status == 409
            if hasattr(e, "status") and e.status == 403:
                # Kubernetes checks the quota before the name. When it is full, the
                # answer is 403 also for a claim that is there.
                exists = await self._pvc_exists(pvc_name)
            if exists:
                if expected_owner is not None:
                    try:
                        existing = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_persistent_volume_claim,
                            name=pvc_name,
                            namespace=self._namespace,
                        )
                        self._require_stateless_pvc_identity(
                            existing,
                            owner=expected_owner,
                            pvc_name=pvc_name,
                            expected_storage_class=resolved_storage_class,
                        )
                        if (
                            mutation_authority is not None
                            and not await mutation_authority()
                        ):
                            raise WorkspaceRuntimeAuthorityError(
                                "workspace creation authority expired before PVC reuse"
                            )
                    except Exception as authority_error:
                        logger.error(
                            "Refusing stateless PVC reuse for %s %s: %s",
                            expected_owner.kind,
                            expected_owner.id,
                            authority_error,
                        )
                        return None
                    # Advisory only: computed after the authority try/except so a
                    # problem here can never turn a legitimate reuse into a
                    # "Refusing stateless PVC reuse" abort.
                    requests = (
                        getattr(
                            getattr(getattr(existing, "spec", None), "resources", None),
                            "requests",
                            None,
                        )
                        or {}
                    )
                    existing_size = requests.get("storage")
                    if existing_size is not None and existing_size != size:
                        logger.warning(
                            "Reusing PVC %s at %s although %s was requested; "
                            "existing workspace volumes are never resized.",
                            pvc_name,
                            existing_size,
                            size,
                        )
                logger.debug("PVC already exists: %s", pvc_name)
                return "reused"
            # A 403 here is the workspace capacity guard (Phase 3a) for a claim
            # that is not there, or that could not be read: the orchestrator SA
            # is allowed to create PVCs, so the only Forbidden it hits is a
            # ResourceQuota "exceeded quota" rejection. Surface it
            # distinctly so an operator/alert can tell "fleet at capacity" from a
            # genuine infra failure. The caller still fails closed (no emptyDir
            # fallback) — capacity exhaustion must not silently drop durability.
            if hasattr(e, "status") and e.status == 403:
                logger.error(
                    "Workspace capacity quota exceeded — PVC %s rejected by "
                    "ResourceQuota; raise workspace.resourceQuota.maxStorage/"
                    "maxCount or wait for jobs to free PVCs: %s",
                    pvc_name,
                    getattr(e, "body", e),
                )
                return None
            logger.error("Failed to create PVC %s: %s", pvc_name, e)
            return None

    async def _pvc_exists(self, pvc_name: str) -> bool:
        """Whether a claim has this name. False also when that can't be read."""
        try:
            await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=pvc_name,
                namespace=self._namespace,
            )
        except Exception as error:
            if getattr(error, "status", None) != 404:
                logger.warning(
                    "Could not read whether PVC %s exists: %s", pvc_name, error
                )
            return False
        return True

    def _require_stateless_pvc_identity(
        self,
        claim: Any,
        *,
        owner: WorkspaceOwner,
        pvc_name: str,
        expected_storage_class: str | None = None,
        allow_any_storage_class: bool = False,
    ) -> str:
        """Bind a reused PVC to the full stateless owner, not its name prefix."""

        metadata = getattr(claim, "metadata", None)
        labels = getattr(metadata, "labels", None)
        opposite_owner_label = (
            "srw/job-id" if owner.kind == "session" else "srw/thread-id"
        )
        agent_claim = pvc_name.startswith("pvc-agent-s-")
        expected_app = "srw-agent" if agent_claim else "srw-workspace"
        expected_component = "agent-workspace-pvc" if agent_claim else "workspace-pvc"
        if (
            str(getattr(metadata, "name", "") or "") != pvc_name
            or str(getattr(metadata, "namespace", "") or "") != self._namespace
            or getattr(metadata, "deletion_timestamp", None) is not None
            or not isinstance(labels, dict)
            or labels.get(owner.label_key) != owner.id
            or labels.get("app") != expected_app
            or labels.get("srw/component") != expected_component
            or labels.get("srw.io/component") != "agent-workspace"
            or WORKSPACE_PROVISION_FENCE_LABEL in labels
            or opposite_owner_label in labels
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace PVC owner authority changed"
            )
        spec = getattr(claim, "spec", None)
        access_modes = getattr(spec, "access_modes", None)
        observed_storage_class = getattr(spec, "storage_class_name", None)
        required_storage_class = expected_storage_class or self._storage_class
        if (
            not isinstance(access_modes, (list, tuple))
            or list(access_modes) != ["ReadWriteOnce"]
            or (
                not allow_any_storage_class
                and observed_storage_class != required_storage_class
            )
            or (
                allow_any_storage_class
                and (
                    not isinstance(observed_storage_class, str)
                    or not observed_storage_class
                    or "\x00" in observed_storage_class
                )
            )
            or getattr(spec, "volume_mode", None) not in {None, "Filesystem"}
            or getattr(spec, "selector", None) is not None
            or getattr(spec, "data_source", None) is not None
            or getattr(spec, "data_source_ref", None) is not None
        ):
            raise WorkspaceRuntimeAuthorityError("workspace PVC spec changed")
        try:
            return _canonical_runtime_uuid(
                str(getattr(metadata, "uid", "") or ""),
                label="workspace PVC UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc

    async def _delete_pvc_outcome(
        self,
        pvc_name: str,
        *,
        expected_owner: WorkspaceOwner | None = None,
        expected_uid: str | None = None,
        wait_for_absence_seconds: float = 0.0,
    ) -> SharedResourceDeletionOutcome:
        """Delete an exact PVC without equating replacement with absence.

        With ``wait_for_absence_seconds`` and an owner, a claim this call has
        just deleted that is still terminating (the same UID with a deletion
        timestamp) is read again every ``_TERMINAL_PVC_ABSENCE_POLL_SECONDS``,
        a counted number of times and no longer than the wait, until it is
        gone. Only a 404 counts as absent: a terminating claim may still be
        mounted.
        """
        if not self._k8s_available:
            return _SHARED_RESOURCE_REFUSED

        claim_uid: str | None = None
        if expected_owner is not None:
            claim = None
            try:
                claim = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                observed = getattr(claim, "metadata", None)
                observed_uid = getattr(observed, "uid", None)
                if (
                    expected_uid is not None
                    and observed_uid not in (None, expected_uid)
                    and getattr(observed, "deletion_timestamp", None) is None
                ):
                    # Whatever else it is: one from a backup need not look like
                    # the claims this provisioner makes.
                    logger.info(
                        "Captured workspace PVC %s is already gone; refusing "
                        "same-name replacement UID %s",
                        expected_uid,
                        observed_uid,
                    )
                    return _SHARED_RESOURCE_REPLACED
                claim_uid = self._require_stateless_pvc_identity(
                    claim,
                    owner=expected_owner,
                    pvc_name=pvc_name,
                )
            except Exception as error:
                if getattr(error, "status", None) == 404:
                    return _SHARED_RESOURCE_ABSENT
                metadata = getattr(claim, "metadata", None)
                if (
                    expected_uid is not None
                    and getattr(metadata, "uid", None) == expected_uid
                    and getattr(metadata, "deletion_timestamp", None) is not None
                ):
                    logger.info(
                        "Workspace PVC %s (UID %s) is already being deleted; "
                        "its clean-up is checked again later",
                        pvc_name,
                        expected_uid,
                    )
                    return _SHARED_RESOURCE_REFUSED
                logger.error(
                    "Refusing stateless PVC cleanup for %s %s: %s",
                    expected_owner.kind,
                    expected_owner.id,
                    error,
                )
                return _SHARED_RESOURCE_REFUSED

        try:
            await self._bounded_kubernetes_mutation(
                self._core_api.delete_namespaced_persistent_volume_claim,
                name=pvc_name,
                namespace=self._namespace,
                **(
                    {"body": {"preconditions": {"uid": claim_uid}}}
                    if claim_uid is not None
                    else {}
                ),
            )
            if expected_owner is not None:
                try:
                    current_claim = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_persistent_volume_claim,
                        name=pvc_name,
                        namespace=self._namespace,
                    )
                except Exception as error:
                    if getattr(error, "status", None) == 404:
                        logger.info("PVC deleted: %s", pvc_name)
                        return _SHARED_RESOURCE_ABSENT
                else:
                    current = getattr(current_claim, "metadata", None)
                    if (
                        wait_for_absence_seconds > 0
                        and getattr(current, "uid", None) == claim_uid
                        and getattr(current, "deletion_timestamp", None) is not None
                    ):
                        # Counted polls, and a deadline that can only end the
                        # wait earlier (slow reads): the caller holds the
                        # owner's guard and its connection meanwhile.
                        polls = math.ceil(
                            wait_for_absence_seconds
                            / _TERMINAL_PVC_ABSENCE_POLL_SECONDS
                        )
                        loop = asyncio.get_running_loop()
                        deadline = loop.time() + wait_for_absence_seconds
                        for _poll in range(polls):
                            await asyncio.sleep(_TERMINAL_PVC_ABSENCE_POLL_SECONDS)
                            try:
                                current = getattr(
                                    await self._bounded_kubernetes_call(
                                        self._core_api.read_namespaced_persistent_volume_claim,
                                        name=pvc_name,
                                        namespace=self._namespace,
                                    ),
                                    "metadata",
                                    None,
                                )
                            except Exception as error:
                                if getattr(error, "status", None) == 404:
                                    logger.info("PVC deleted: %s", pvc_name)
                                    return _SHARED_RESOURCE_ABSENT
                                logger.warning(
                                    "Workspace PVC %s (UID %s) could not be "
                                    "read while its delete was awaited (%s); "
                                    "its clean-up is checked again later",
                                    pvc_name,
                                    claim_uid,
                                    type(error).__name__,
                                )
                                return _SHARED_RESOURCE_REFUSED
                            if getattr(current, "uid", None) != claim_uid:
                                return _SHARED_RESOURCE_REPLACED
                            if getattr(current, "deletion_timestamp", None) is None:
                                return _SHARED_RESOURCE_REFUSED
                            if loop.time() >= deadline:
                                break
                        logger.warning(
                            "Workspace PVC %s (UID %s) is still being deleted "
                            "%.0f seconds after its delete; its clean-up "
                            "finishes later",
                            pvc_name,
                            claim_uid,
                            wait_for_absence_seconds,
                        )
                        return _SHARED_RESOURCE_REFUSED
                    try:
                        current_uid = self._require_stateless_pvc_identity(
                            current_claim,
                            owner=expected_owner,
                            pvc_name=pvc_name,
                        )
                    except Exception:
                        current_uid = None
                    if expected_uid is not None and current_uid != expected_uid:
                        return _SHARED_RESOURCE_REPLACED
                return _SHARED_RESOURCE_REFUSED
            logger.info("PVC deleted: %s", pvc_name)
            return _SHARED_RESOURCE_ABSENT
        except Exception as e:
            if getattr(e, "status", None) == 404:
                logger.debug("PVC already deleted: %s", pvc_name)
                return _SHARED_RESOURCE_ABSENT
            if getattr(e, "status", None) == 409 and expected_uid is not None:
                return _SHARED_RESOURCE_REPLACED
            logger.error("Failed to delete PVC %s: %s", pvc_name, e)
            return _SHARED_RESOURCE_REFUSED

    async def _delete_pvc(
        self,
        pvc_name: str,
        *,
        expected_owner: WorkspaceOwner | None = None,
        expected_uid: str | None = None,
    ) -> bool:
        """Compatibility wrapper; callers needing settlement inspect outcome."""

        outcome = await self._delete_pvc_outcome(
            pvc_name,
            expected_owner=expected_owner,
            expected_uid=expected_uid,
        )
        return outcome.state in {"captured_absent", "replacement_present"}

    async def _delete_pvc_and_wait(
        self,
        pvc_name: str,
        timeout: int = 90,
        *,
        expected_owner: WorkspaceOwner | None = None,
    ) -> bool:
        """Delete a PVC and wait (bounded) for it to fully release.

        The single-replica fallback recreates a fresh PVC under the SAME
        deterministic name, so the old (wedged) one must be gone first — else the
        create 409-reuses the dead volume. Best-effort: on timeout we proceed
        anyway (the recreate's 409 path is still safe, just not fresh).
        """
        if not self._k8s_available:
            return False
        if not await self._delete_pvc(pvc_name, expected_owner=expected_owner):
            return False
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
            except Exception as e:
                if hasattr(e, "status") and e.status == 404:
                    return True  # fully released
            await asyncio.sleep(2)
        logger.warning(
            "PVC %s still present after %ss — refusing fresh recovery",
            pvc_name,
            timeout,
        )
        return False

    async def _pod_volume_attach_failing(self, pod_name: str) -> bool:
        """True if the pod is wedged on a PVC volume that won't attach/mount.

        The single-replica node-loss fallback uses this to CONFIRM — before
        discarding a PVC (the only data-destructive recovery path) — that the
        holdup really is the volume (its lone replica on a dead node), not an
        unrelated stall (image pull, resource pressure, scheduling). Substrate-
        generic: matches the Kubernetes attach/mount failure events rather than
        any Longhorn-specific state, so it also covers Ceph / EBS / etc.
        """
        if not self._k8s_available:
            return False
        try:
            events = await self._bounded_kubernetes_call(
                self._core_api.list_namespaced_event,
                namespace=self._namespace,
                field_selector=f"involvedObject.name={pod_name}",
            )
        except Exception:
            logger.exception("Could not read events for pod %s", pod_name)
            return False
        for ev in getattr(events, "items", None) or []:
            reason = getattr(ev, "reason", "") or ""
            message = (getattr(ev, "message", "") or "").lower()
            if (
                reason in ("FailedAttachVolume", "FailedMount")
                or "multi-attach" in message
            ):
                return True
        return False

    async def _create_service(
        self,
        owner: WorkspaceOwner,
        *,
        require_exact_owner: bool = False,
        expected_provision_attempt: str | None = None,
        expected_runtime_generation: str | None = None,
        retained_uid: str | None = None,
        creation_reservation_id: str | None = None,
        mutation_authority: Callable[[], Awaitable[bool]] | None = None,
    ) -> bool:
        """Create a headless Service giving the workspace a STABLE DNS name.

        The pod IP changes on every recreate; the agent caches its SSH dial
        target, so a recreated pod (PVC reattach / crash recovery) leaves the
        agent dialing a dead IP and the work churns to fail-loud (see
        knowledge-base/knowledge/issues/workspace_reattach_ephemeral_ip_reconnect_churn.md). A
        headless Service named after the pod gives a stable address
        ``<pod_name>.<ns>.svc:30022`` that always resolves (selector-matched) to
        the *current* pod — so reattach/recovery reconnects with no IP
        propagation. Headless (clusterIP=None) keeps traffic pod->pod (no DNAT),
        so workspace NetworkPolicies are unaffected, and DNS only resolves to a
        Ready pod (closes the sshd-readiness gap). Idempotent — 409 = success.
        Created with the PVC (both owner kinds) and kept across idle reaps;
        dropped on release/terminal. Cheap to lose — the next create_workspace
        recreates it — which is why ``release_workspace`` may drop the Service
        while KEEPING a still-resumable owner's PVC.
        """
        if not self._k8s_available:
            return False
        if (
            (expected_provision_attempt is None)
            != (expected_runtime_generation is None)
            or retained_uid is not None
            and expected_provision_attempt is None
            or creation_reservation_id is not None
            and expected_provision_attempt is not None
        ):
            return False
        svc_name = owner.pod_name  # DNS: <svc_name>.<ns>.svc.cluster.local
        manifest = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {
                "name": svc_name,
                "namespace": self._namespace,
                "labels": {
                    "app": "srw-workspace",
                    "srw/component": "workspace-svc",
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner.id,
                    **(
                        {
                            WORKSPACE_PROVISION_ATTEMPT_LABEL: (
                                expected_provision_attempt
                            ),
                            WORKSPACE_PROVISION_GENERATION_LABEL: (
                                expected_runtime_generation
                            ),
                        }
                        if expected_provision_attempt is not None
                        else {}
                    ),
                },
                **(
                    {
                        "annotations": {
                            WORKSPACE_CREATION_RESERVATION_ANNOTATION: str(
                                UUID(creation_reservation_id)
                            )
                        }
                    }
                    if creation_reservation_id is not None
                    else {}
                ),
            },
            "spec": {
                "clusterIP": "None",  # headless → A-record to the current pod IP
                "selector": {"app": "srw-workspace", owner.label_key: owner.id},
                "ports": [
                    {
                        "name": "ssh",
                        "port": 30022,
                        "targetPort": 30022,
                        "protocol": "TCP",
                    },
                    {
                        "name": "code-server",
                        "port": 38080,
                        "targetPort": 38080,
                        "protocol": "TCP",
                    },
                    {
                        "name": "cdp",
                        "port": 9222,
                        "targetPort": 9222,
                        "protocol": "TCP",
                    },
                ],
            },
        }
        try:
            if mutation_authority is not None and not await mutation_authority():
                raise WorkspaceRuntimeAuthorityError(
                    "workspace creation authority expired before Service create"
                )
            created = await self._bounded_kubernetes_mutation(
                self._core_api.create_namespaced_service,
                namespace=self._namespace,
                body=manifest,
            )
            if require_exact_owner:
                try:
                    service = created or await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_service,
                        name=svc_name,
                        namespace=self._namespace,
                    )
                    if expected_provision_attempt is not None:
                        self._require_pinned_workspace_resource_identity(
                            service,
                            resource="service",
                            owner=owner,
                            expected_name=svc_name,
                            expected_runtime_generation=expected_runtime_generation,
                            expected_attempt_id=expected_provision_attempt,
                            retained_uid=retained_uid,
                        )
                    else:
                        self._require_stateless_service_identity(service, owner=owner)
                        if created is not None and creation_reservation_id is not None:
                            self._require_workspace_creation_reservation_annotation(
                                service,
                                reservation_id=creation_reservation_id,
                            )
                except Exception as authority_error:
                    logger.error(
                        "Stateless workspace Service authority failed for %s: %s",
                        owner.id,
                        authority_error,
                    )
                    return False
            logger.info("Workspace Service created: %s", svc_name)
            return True
        except Exception as e:
            if hasattr(e, "status") and e.status == 409:
                if require_exact_owner:
                    try:
                        service = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_service,
                            name=svc_name,
                            namespace=self._namespace,
                        )
                        if expected_provision_attempt is not None:
                            self._require_pinned_workspace_resource_identity(
                                service,
                                resource="service",
                                owner=owner,
                                expected_name=svc_name,
                                expected_runtime_generation=(
                                    expected_runtime_generation
                                ),
                                expected_attempt_id=expected_provision_attempt,
                                retained_uid=retained_uid,
                            )
                        else:
                            self._require_stateless_service_identity(
                                service, owner=owner
                            )
                            if (
                                mutation_authority is not None
                                and not await mutation_authority()
                            ):
                                raise WorkspaceRuntimeAuthorityError(
                                    "workspace creation authority expired before Service reuse"
                                )
                    except Exception as authority_error:
                        logger.error(
                            "Refusing stateless Service reuse for %s: %s",
                            owner.id,
                            authority_error,
                        )
                        return False
                logger.debug("Workspace Service already exists: %s", svc_name)
                return True
            logger.error("Failed to create workspace Service %s: %s", svc_name, e)
            return False

    async def _delete_service_outcome(
        self,
        owner: WorkspaceOwner,
        *,
        require_exact_owner: bool = False,
        expected_uid: str | None = None,
    ) -> SharedResourceDeletionOutcome:
        """Delete an exact Service without treating replacement as absence."""
        if not self._k8s_available:
            return _SHARED_RESOURCE_REFUSED
        svc_name = owner.pod_name
        service_uid: str | None = None
        if require_exact_owner:
            try:
                service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=svc_name,
                    namespace=self._namespace,
                )
                service_uid = self._require_stateless_service_identity(
                    service, owner=owner
                )
                if expected_uid is not None and service_uid != expected_uid:
                    logger.info(
                        "Captured workspace Service %s is already gone; refusing "
                        "same-name replacement UID %s",
                        expected_uid,
                        service_uid,
                    )
                    return _SHARED_RESOURCE_REPLACED
            except Exception as e:
                if getattr(e, "status", None) == 404:
                    return _SHARED_RESOURCE_ABSENT
                logger.error(
                    "Refusing stateless Service cleanup for %s: %s", owner.id, e
                )
                return _SHARED_RESOURCE_REFUSED
        try:
            await self._bounded_kubernetes_mutation(
                self._core_api.delete_namespaced_service,
                name=svc_name,
                namespace=self._namespace,
                **(
                    {"body": {"preconditions": {"uid": service_uid}}}
                    if service_uid is not None
                    else {}
                ),
            )
            if require_exact_owner:
                try:
                    current_service = await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_service,
                        name=svc_name,
                        namespace=self._namespace,
                    )
                except Exception as e:
                    if getattr(e, "status", None) == 404:
                        logger.info("Workspace Service deleted: %s", svc_name)
                        return _SHARED_RESOURCE_ABSENT
                else:
                    try:
                        current_uid = self._require_stateless_service_identity(
                            current_service, owner=owner
                        )
                    except Exception:
                        current_uid = None
                    if expected_uid is not None and current_uid != expected_uid:
                        return _SHARED_RESOURCE_REPLACED
                return _SHARED_RESOURCE_REFUSED
            logger.info("Workspace Service deleted: %s", svc_name)
            return _SHARED_RESOURCE_ABSENT
        except Exception as e:
            if getattr(e, "status", None) == 404:
                logger.debug("Workspace Service already deleted: %s", svc_name)
                return _SHARED_RESOURCE_ABSENT
            if getattr(e, "status", None) == 409 and expected_uid is not None:
                return _SHARED_RESOURCE_REPLACED
            logger.error("Failed to delete workspace Service %s: %s", svc_name, e)
            return _SHARED_RESOURCE_REFUSED

    async def _delete_service(
        self,
        owner: WorkspaceOwner,
        *,
        require_exact_owner: bool = False,
        expected_uid: str | None = None,
    ) -> bool:
        """Compatibility wrapper; authoritative settlement uses typed outcome."""

        outcome = await self._delete_service_outcome(
            owner,
            require_exact_owner=require_exact_owner,
            expected_uid=expected_uid,
        )
        return outcome.state in {"captured_absent", "replacement_present"}

    def _require_stateless_service_identity(
        self,
        service: Any,
        *,
        owner: WorkspaceOwner,
    ) -> str:
        metadata = getattr(service, "metadata", None)
        labels = getattr(metadata, "labels", None)
        opposite_owner_label = (
            "srw/job-id" if owner.kind == "session" else "srw/thread-id"
        )
        if (
            str(getattr(metadata, "name", "") or "") != owner.pod_name
            or str(getattr(metadata, "namespace", "") or "") != self._namespace
            or getattr(metadata, "deletion_timestamp", None) is not None
            or not isinstance(labels, dict)
            or labels.get(owner.label_key) != owner.id
            or labels.get("app") != "srw-workspace"
            or labels.get("srw/component") != "workspace-svc"
            or labels.get("srw.io/component") != "agent-workspace"
            or WORKSPACE_PROVISION_FENCE_LABEL in labels
            or opposite_owner_label in labels
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace Service owner authority changed"
            )
        spec = getattr(service, "spec", None)
        selector = getattr(spec, "selector", None)
        ports = getattr(spec, "ports", None)
        if not isinstance(ports, (list, tuple)):
            raise WorkspaceRuntimeAuthorityError("workspace Service spec changed")
        observed_ports = {
            (
                str(getattr(port, "name", "") or ""),
                getattr(port, "port", None),
                getattr(port, "target_port", None),
                getattr(port, "protocol", None),
            )
            for port in ports
        }
        expected_ports = {
            ("ssh", 30022, 30022, "TCP"),
            ("code-server", 38080, 38080, "TCP"),
            ("cdp", 9222, 9222, "TCP"),
        }
        if (
            getattr(spec, "cluster_ip", None) != "None"
            or selector != {"app": "srw-workspace", owner.label_key: owner.id}
            or observed_ports != expected_ports
            or getattr(spec, "type", None) not in {None, "ClusterIP"}
        ):
            raise WorkspaceRuntimeAuthorityError("workspace Service spec changed")
        try:
            return _canonical_runtime_uuid(
                str(getattr(metadata, "uid", "") or ""),
                label="workspace Service UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc

    def _require_pinned_workspace_resource_identity(
        self,
        resource_object: Any,
        *,
        resource: str,
        owner: WorkspaceOwner,
        expected_name: str,
        expected_runtime_generation: str,
        expected_attempt_id: str,
        retained_uid: str | None = None,
        recorded_uid: str | None = None,
    ) -> str:
        """Prove one pinned create result belongs to its durable attempt.

        A retained PVC/Service predates the attempt and is admitted only by its
        already-captured immutable UID.  Every newly creatable object must carry
        the exact T/G/attempt labels written before the API call.
        """

        if resource == "pod":
            uid = self._require_workspace_pod_owner(
                resource_object,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=False,
                expected_pod_name=expected_name,
            )
        elif resource == "pvc":
            uid = self._require_stateless_pvc_identity(
                resource_object,
                owner=owner,
                pvc_name=expected_name,
            )
        elif resource == "seed_configmap":
            uid = self._require_stateless_seed_configmap_identity(
                resource_object,
                owner=owner,
                pod_name=owner.pod_name,
            )
        elif resource == "service":
            uid = self._require_stateless_service_identity(
                resource_object,
                owner=owner,
            )
        else:
            raise WorkspaceRuntimeAuthorityError(
                "workspace provision resource kind is invalid"
            )
        if (
            str(getattr(getattr(resource_object, "metadata", None), "name", "") or "")
            != expected_name
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace provision resource name changed"
            )
        if recorded_uid is not None and uid != str(recorded_uid):
            raise WorkspaceRuntimeAuthorityError(
                "recorded workspace resource identity changed"
            )
        if retained_uid is not None:
            if uid != str(retained_uid):
                raise WorkspaceRuntimeAuthorityError(
                    "retained workspace resource identity changed"
                )
            return uid
        labels = dict(
            getattr(getattr(resource_object, "metadata", None), "labels", None) or {}
        )
        if (
            labels.get(WORKSPACE_PROVISION_ATTEMPT_LABEL) != str(expected_attempt_id)
            or labels.get(WORKSPACE_PROVISION_GENERATION_LABEL)
            != str(expected_runtime_generation)
            or labels.get(owner.label_key) != owner.id
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace provision attempt identity changed"
            )
        return uid

    def _workspace_dns(self, owner: WorkspaceOwner) -> str:
        """Stable in-cluster DNS for the workspace's headless Service."""
        return f"{owner.pod_name}.{self._namespace}.svc.cluster.local"

    def _build_workspace_labels(
        self,
        owner: WorkspaceOwner,
        network_tier: str,
        image: str | None = None,
    ) -> dict[str, str]:
        labels = {
            "app": "srw-workspace",
            owner.label_key: owner.id,
            "srw/component": owner.component_label,
            # Fleet-wide selector shared with KubeVirt VM workspaces.
            # See knowledge-base/knowledge/features/workspace_network_policy_unification.md
            "srw.io/component": "agent-workspace",
            # The job's or session's own network: selected by one
            # NetworkPolicy per rendered tier in helm.
            "srw.io/network-tier": network_tier,
        }
        # Phase 2a: build SHA label parity with agent pods. Lets the
        # lifecycle reconciler enumerate stale workspaces by selector
        # without joining to the jobs table. Only the installation image
        # carries it: a template's own image is not replaced on rollouts.
        if ":sha-" in self._workspace_image and image in (None, self._workspace_image):
            labels["srw/build-sha"] = self._workspace_image.rsplit(":sha-", 1)[-1]
        return labels

    def _pinned_workspace_provision_fingerprint(
        self,
        *,
        owner: WorkspaceOwner,
        pod_name: str,
        pvc_name: str | None,
        seed_configmap_name: str | None,
        service_name: str | None,
        network_tier: str,
        workspace_image: str,
        cpu: str,
        memory: str,
        cpu_limit: str,
        memory_limit: str,
        seed_files: Mapping[str, Any],
        seed_extensions: Mapping[str, Any],
        seed_needs_state: bool,
        profile: SandboxPodProfile | None = None,
        cloud_plan: CloudMountPlan | None = None,
        network_gate: Mapping[str, Any] | None = None,
        files: Mapping[str, Any] | None = None,
    ) -> str:
        """Digest the complete deterministic pinned create rendering contract.

        The intent stores only this digest, so a retry may replay an unresolved
        attempt only while every manifest-affecting input is still exact.  A
        deployment/config drift returns no admission from the DB and leaves the
        old attempt for the retirement/fence reconciler; it must never silently
        render a different object under the old attempt identity.
        """

        contract = {
            "render_contract_version": (
                PINNED_WORKSPACE_PROVISION_RENDER_CONTRACT_VERSION
            ),
            "owner_kind": owner.kind,
            "owner_id": owner.id,
            "namespace": self._namespace,
            "pod_name": pod_name,
            "pvc_name": pvc_name,
            "seed_configmap_name": seed_configmap_name,
            "service_name": service_name,
            "network_tier": network_tier,
            "workspace_image": workspace_image,
            # _build_workspace_labels derives srw/build-sha from the configured
            # default image, and only emits it when the pod's actual image
            # matches that default — a template's own custom image never
            # carries the label. Track the default image here regardless, so
            # a same-namespace image rollout still invalidates a stale
            # pinned digest.
            "workspace_label_image": self._workspace_image,
            "cpu": cpu,
            "memory": memory,
            "cpu_limit": cpu_limit,
            "memory_limit": memory_limit,
            "pvc_size": (
                ((profile.storage if profile else None) or self._pvc_size)
                if pvc_name is not None
                else None
            ),
            "storage_class": self._storage_class if pvc_name is not None else None,
            "fuse_enabled": profile.fuse_enabled if profile else self._fuse_enabled,
            "fuse_privileged": (
                profile.fuse_privileged if profile else self._fuse_privileged
            ),
            "workspace_capabilities": self._workspace_capabilities(
                profile.fuse_enabled if profile else None
            ),
            "ssh_secret_name": self._ssh_secret_name,
            "seed_files": seed_files,
            "seed_extensions": seed_extensions,
            "seed_needs_state": seed_needs_state,
            # These manifests are static today, but explicit versions make a
            # future field change review-visible even when its inputs do not.
            "pvc_manifest_contract": 1,
            "seed_configmap_manifest_contract": 1,
            "pod_manifest_contract": 1,
            "service_manifest_contract": 1,
        }
        extension = profile.plan_extension() if profile else None
        if extension is not None:
            contract["sandbox"] = extension
        # Present only for a Pod with the in-pod plane: every other pinned
        # fingerprint stays byte-identical and in-flight creations replay.
        cloud_mounts = self._cloud_plan_digest_input(cloud_plan)
        if cloud_mounts is not None:
            contract["cloud_mounts"] = cloud_mounts
        # Likewise only while the start-up gate is on.
        if network_gate is not None:
            contract["network_gate"] = dict(network_gate)
        # And only for a Pod that gets saved files: an older version, which would
        # publish it without them, then takes the attempt for a changed one.
        if files is not None:
            contract["files"] = dict(files)
        return hashlib.sha256(
            json.dumps(
                contract,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            ).encode("utf-8")
        ).hexdigest()

    async def _resolve_network_tier(self, work_id: str, kind: str) -> str:
        """The network tier a job's or thread's Pod is labelled and attested
        with. Never a guess: raises ``WorkspaceNetworkUnavailable`` when it
        can't be read or the installation renders no policy for it."""
        return await workspace_network_tier(self._db, work_id, kind)

    # =========================================================================
    # code-server settings seeding
    # =========================================================================

    async def _resolve_ide_seed_files(self, owner: WorkspaceOwner) -> dict:
        """Fetch the owner-user's stored code-server config. ``{}`` on any miss."""
        if not self._db:
            return {}
        try:
            if owner.kind == "job":
                row = await self._db.get_job(owner.id)
            else:
                row = await self._db.get_thread(owner.id)
            if not isinstance(row, dict):
                return {}
            user_id = row.get("user_id")
            if not user_id:
                return {}
            from orchestrator.services.ide_settings import IdeSettingsStore

            return await IdeSettingsStore(self._db).get_ide_files(str(user_id))
        except Exception as e:
            logger.warning(
                "ide seed: failed to resolve config for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            return {}

    async def _resolve_ide_extensions(self, owner: WorkspaceOwner) -> dict:
        """Fetch the owner-user's stored extension manifest items. ``{}`` on miss."""
        if not self._db:
            return {}
        try:
            if owner.kind == "job":
                row = await self._db.get_job(owner.id)
            else:
                row = await self._db.get_thread(owner.id)
            if not isinstance(row, dict):
                return {}
            user_id = row.get("user_id")
            if not user_id:
                return {}
            from orchestrator.services.ide_settings import IdeSettingsStore

            return await IdeSettingsStore(self._db).get_extensions(str(user_id))
        except Exception as e:
            logger.warning(
                "ide seed: failed to resolve extensions for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            return {}

    async def _owner_user_id(self, owner: WorkspaceOwner) -> Optional[str]:
        """Resolve the owning user_id for a job/thread workspace. None on miss."""
        if not self._db:
            return None
        try:
            if owner.kind == "job":
                row = await self._db.get_job(owner.id)
            else:
                row = await self._db.get_thread(owner.id)
            user_id = row.get("user_id") if isinstance(row, dict) else None
            return str(user_id) if user_id else None
        except Exception as e:
            logger.warning(
                "ide seed: failed to resolve user for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            return None

    async def _resolve_ide_needs_state(
        self, owner: WorkspaceOwner, extensions: dict
    ) -> bool:
        """True when the orchestrator should stream license/globalStorage state
        into this pod once Ready (and thus the entrypoint should wait on the
        sentinel). True if any extension needs byte-copy, or the user has a
        captured globalStorage signature (e.g. a paid theme's license)."""
        if not extensions:
            return False
        if any(v.get("source") == "bytes" for v in extensions.values()):
            return True
        user_id = await self._owner_user_id(owner)
        if not user_id:
            return False
        try:
            from orchestrator.services.ide_settings import IdeSettingsStore

            return bool(await IdeSettingsStore(self._db).get_ext_signature(user_id))
        except Exception as e:
            logger.warning(
                "ide seed: needs-state resolve failed for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
            return False

    async def _seed_workspace_state(
        self,
        owner: WorkspaceOwner,
        attestation: WorkspaceRuntimeAttestation,
        *,
        scope: Literal["workspace_container", "ide"],
        mutation_authority: Callable[[], Awaitable[bool]],
    ) -> bool:
        """Seed Phase-B state under one exact, freshly attested authority."""

        if not self._db or not attestation.pod_ip:
            return False

        async def current_mutation_target() -> tuple[str, int, str] | None:
            try:
                current = (
                    await self.attest_ide_runtime(
                        owner.id,
                        expected_runtime_incarnation=(attestation.runtime_incarnation),
                    )
                    if scope == "ide"
                    else await self.attest_workspace_runtime(owner)
                )
            except Exception:
                return None
            if current != attestation or not await mutation_authority():
                return None
            return (
                current.pod_ip,
                current.port,
                current.ssh_host_key_fingerprint,
            )

        snap = self._snapshot_service
        if not snap or not snap.is_available:
            return True
        user_id = await self._owner_user_id(owner)
        if not user_id:
            return True
        try:
            from orchestrator.services.ide_profile_store import IdeProfileStore
            from orchestrator.services.ide_settings import (
                IdeSettingsStore,
                seed_ide_profile,
            )

            settings_store = IdeSettingsStore(self._db)
            items = await settings_store.get_extensions(user_id)
            profile_pointers = await settings_store.get_profile_pointers(user_id)
            profile = IdeProfileStore(snap._s3, snap._bucket)
            await seed_ide_profile(
                user_id=user_id,
                ssh_host=attestation.pod_ip,
                ssh_port=attestation.port,
                profile_store=profile,
                ext_items=items,
                profile_pointers=profile_pointers,
                expected_host_key_fingerprint=(attestation.ssh_host_key_fingerprint),
                mutation_authority=current_mutation_target,
            )
        except Exception as e:
            logger.warning(
                "ide seed: stream state failed for %s %s: %s",
                owner.kind,
                owner.id,
                e,
            )
        # Profile bytes are best-effort, but authority is mandatory even when
        # no optional payload existed or its transfer failed.
        return await current_mutation_target() is not None

    def _seed_configmap_name(self, pod_name: str) -> str:
        return f"code-server-config-{pod_name}"

    async def _create_seed_configmap(
        self,
        pod_name: str,
        files: dict,
        extensions: Optional[dict] = None,
        needs_state: bool = False,
        *,
        expected_owner: WorkspaceOwner | None = None,
        expected_creation_generation: str | None = None,
        expected_provision_attempt: str | None = None,
        expected_runtime_generation: str | None = None,
        creation_reservation_id: str | None = None,
        mutation_authority: Callable[[], Awaitable[bool]] | None = None,
    ) -> Optional[str]:
        """Create a ConfigMap carrying a self-contained ``seed.sh`` for the pod.

        ``seed.sh`` writes the user's config files and installs their Open-VSX
        extensions (theme-first). When ``needs_state`` is set, an ``expect-state``
        marker is added so the entrypoint waits (bounded) for the orchestrator to
        stream license/globalStorage state in (Phase B). Returns the ConfigMap
        name, or None when there is nothing to seed (or on failure — seeding is
        best-effort and must never block provisioning).
        """
        if (not files and not extensions) or not self._core_api:
            return None
        if expected_owner is None and expected_creation_generation is not None:
            raise WorkspaceRuntimeAuthorityError(
                "stateless seed ConfigMap authority is incomplete"
            )
        if expected_owner is None and creation_reservation_id is not None:
            raise WorkspaceRuntimeAuthorityError(
                "workspace seed ConfigMap reservation authority is incomplete"
            )
        if creation_reservation_id is not None:
            try:
                creation_reservation_id = str(UUID(str(creation_reservation_id)))
            except (TypeError, ValueError) as exc:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace creation reservation is malformed"
                ) from exc
        if (
            (expected_provision_attempt is None)
            != (expected_runtime_generation is None)
            or expected_provision_attempt is not None
            and expected_owner is None
        ):
            raise WorkspaceRuntimeAuthorityError(
                "pinned seed ConfigMap authority is incomplete"
            )
        if expected_creation_generation is not None:
            try:
                expected_creation_generation = _canonical_runtime_uuid(
                    expected_creation_generation,
                    label="stateless workspace creation generation",
                )
            except ValueError as exc:
                raise WorkspaceRuntimeAuthorityError(str(exc)) from exc
        from orchestrator.services.ide_settings import (
            build_extension_install_script,
            build_seed_script,
        )

        cm_name = self._seed_configmap_name(pod_name)
        seed_sh = (
            build_seed_script(files)
            + "\n"
            + build_extension_install_script(extensions or {})
        )
        data = {"seed.sh": seed_sh}
        if needs_state:
            data["expect-state"] = "1"
        body = {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": {
                "name": cm_name,
                "namespace": self._namespace,
                **(
                    {
                        "labels": {
                            "app": "srw-workspace",
                            "srw/component": "workspace-seed",
                            "srw.io/component": "agent-workspace",
                            expected_owner.label_key: expected_owner.id,
                            **(
                                {
                                    WORKSPACE_PROVISION_ATTEMPT_LABEL: (
                                        expected_provision_attempt
                                    ),
                                    WORKSPACE_PROVISION_GENERATION_LABEL: (
                                        expected_runtime_generation
                                    ),
                                }
                                if expected_provision_attempt is not None
                                else {}
                            ),
                        },
                        **(
                            {
                                "annotations": {
                                    **(
                                        {
                                            WORKSPACE_RUNTIME_CREATION_ANNOTATION: (
                                                expected_creation_generation
                                            )
                                        }
                                        if expected_creation_generation is not None
                                        else {}
                                    ),
                                    **(
                                        {
                                            WORKSPACE_CREATION_RESERVATION_ANNOTATION: (
                                                creation_reservation_id
                                            )
                                        }
                                        if creation_reservation_id is not None
                                        else {}
                                    ),
                                }
                            }
                            if expected_creation_generation is not None
                            or creation_reservation_id is not None
                            else {}
                        ),
                    }
                    if expected_owner is not None
                    else {}
                ),
            },
            "data": data,
        }
        try:
            if mutation_authority is not None and not await mutation_authority():
                raise WorkspaceRuntimeAuthorityError(
                    "workspace creation authority expired before seed create"
                )
            created = await self._bounded_kubernetes_mutation(
                self._core_api.create_namespaced_config_map,
                namespace=self._namespace,
                body=body,
            )
            if expected_owner is not None:
                observed = created or await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=cm_name,
                    namespace=self._namespace,
                )
                self._require_stateless_seed_configmap_identity(
                    observed,
                    owner=expected_owner,
                    generation=expected_creation_generation,
                    pod_name=pod_name,
                    creation_reservation_id=creation_reservation_id,
                )
                if expected_provision_attempt is not None:
                    self._require_pinned_workspace_resource_identity(
                        observed,
                        resource="seed_configmap",
                        owner=expected_owner,
                        expected_name=cm_name,
                        expected_runtime_generation=expected_runtime_generation,
                        expected_attempt_id=expected_provision_attempt,
                    )
            return cm_name
        except Exception as e:
            if getattr(e, "status", None) == 409:
                # Stale ConfigMap from a prior attempt — refresh its contents.
                try:
                    if expected_owner is not None:
                        existing = await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_config_map,
                            name=cm_name,
                            namespace=self._namespace,
                        )
                        try:
                            self._require_stateless_seed_configmap_identity(
                                existing,
                                owner=expected_owner,
                                generation=expected_creation_generation,
                                pod_name=pod_name,
                                creation_reservation_id=creation_reservation_id,
                            )
                        except WorkspaceRuntimeAuthorityError:
                            if expected_creation_generation is not None:
                                raise
                            await self._require_legacy_seed_configmap_migration(
                                existing,
                                owner=expected_owner,
                                pod_name=pod_name,
                            )
                        if expected_provision_attempt is not None:
                            self._require_pinned_workspace_resource_identity(
                                existing,
                                resource="seed_configmap",
                                owner=expected_owner,
                                expected_name=cm_name,
                                expected_runtime_generation=(
                                    expected_runtime_generation
                                ),
                                expected_attempt_id=expected_provision_attempt,
                            )
                        resource_version = str(
                            getattr(
                                getattr(existing, "metadata", None),
                                "resource_version",
                                "",
                            )
                            or ""
                        )
                        if not resource_version:
                            raise WorkspaceRuntimeAuthorityError(
                                "workspace seed ConfigMap resource version is missing"
                            )
                        body["metadata"]["resourceVersion"] = resource_version
                        references = getattr(
                            getattr(existing, "metadata", None),
                            "owner_references",
                            None,
                        )
                        if references:
                            pod = await self._bounded_kubernetes_call(
                                self._core_api.read_namespaced_pod,
                                name=pod_name,
                                namespace=self._namespace,
                            )
                            pod_uid = self._require_workspace_pod_owner(
                                pod,
                                owner=expected_owner,
                                allow_owner_unlabeled=False,
                                expected_pod_name=pod_name,
                                expected_component=(
                                    "ide-session"
                                    if pod_name.startswith("ide-")
                                    else None
                                ),
                            )
                            if creation_reservation_id is not None:
                                self._require_workspace_creation_reservation_annotation(
                                    pod, reservation_id=creation_reservation_id
                                )
                            pod_metadata = getattr(pod, "metadata", None)
                            pod_annotations = getattr(pod_metadata, "annotations", None)
                            pod_labels = getattr(pod_metadata, "labels", None)
                            if (
                                expected_creation_generation is not None
                                and (
                                    not isinstance(pod_annotations, dict)
                                    or pod_annotations.get(
                                        WORKSPACE_RUNTIME_CREATION_ANNOTATION
                                    )
                                    != expected_creation_generation
                                )
                            ) or (
                                expected_provision_attempt is not None
                                and (
                                    not isinstance(pod_labels, dict)
                                    or pod_labels.get(WORKSPACE_PROVISION_ATTEMPT_LABEL)
                                    != expected_provision_attempt
                                    or pod_labels.get(
                                        WORKSPACE_PROVISION_GENERATION_LABEL
                                    )
                                    != expected_runtime_generation
                                )
                            ):
                                raise WorkspaceRuntimeAuthorityError(
                                    "workspace seed ConfigMap Pod generation changed"
                                )
                            body["metadata"]["ownerReferences"] = [
                                self._exact_seed_configmap_pod_owner_reference(
                                    existing,
                                    pod_name=pod_name,
                                    runtime_incarnation=pod_uid,
                                )
                            ]
                    if (
                        mutation_authority is not None
                        and not await mutation_authority()
                    ):
                        raise WorkspaceRuntimeAuthorityError(
                            "workspace creation authority expired before seed replace"
                        )
                    replaced = await self._bounded_kubernetes_mutation(
                        self._core_api.replace_namespaced_config_map,
                        name=cm_name,
                        namespace=self._namespace,
                        body=body,
                    )
                    if expected_owner is not None:
                        observed = replaced or await self._bounded_kubernetes_call(
                            self._core_api.read_namespaced_config_map,
                            name=cm_name,
                            namespace=self._namespace,
                        )
                        self._require_stateless_seed_configmap_identity(
                            observed,
                            owner=expected_owner,
                            generation=expected_creation_generation,
                            pod_name=pod_name,
                            creation_reservation_id=creation_reservation_id,
                        )
                        if body["metadata"].get("ownerReferences"):
                            preserved_reference = body["metadata"]["ownerReferences"][0]
                            if (
                                self._exact_seed_configmap_pod_owner_reference(
                                    observed,
                                    pod_name=pod_name,
                                    runtime_incarnation=preserved_reference["uid"],
                                )
                                != preserved_reference
                            ):
                                raise WorkspaceRuntimeAuthorityError(
                                    "workspace seed ConfigMap Pod ownership changed"
                                )
                            current_pod = await self._bounded_kubernetes_call(
                                self._core_api.read_namespaced_pod,
                                name=pod_name,
                                namespace=self._namespace,
                            )
                            current_uid = self._require_workspace_pod_owner(
                                current_pod,
                                owner=expected_owner,
                                allow_owner_unlabeled=False,
                                expected_pod_name=pod_name,
                                expected_component=(
                                    "ide-session"
                                    if pod_name.startswith("ide-")
                                    else None
                                ),
                            )
                            if current_uid != preserved_reference["uid"]:
                                raise WorkspaceRuntimeAuthorityError(
                                    "workspace seed ConfigMap Pod UID changed during replace"
                                )
                            if creation_reservation_id is not None:
                                self._require_workspace_creation_reservation_annotation(
                                    current_pod, reservation_id=creation_reservation_id
                                )
                            current_metadata = getattr(current_pod, "metadata", None)
                            current_annotations = getattr(
                                current_metadata, "annotations", None
                            )
                            current_labels = getattr(current_metadata, "labels", None)
                            if (
                                expected_creation_generation is not None
                                and (
                                    not isinstance(current_annotations, dict)
                                    or current_annotations.get(
                                        WORKSPACE_RUNTIME_CREATION_ANNOTATION
                                    )
                                    != expected_creation_generation
                                )
                            ) or (
                                expected_provision_attempt is not None
                                and (
                                    not isinstance(current_labels, dict)
                                    or current_labels.get(
                                        WORKSPACE_PROVISION_ATTEMPT_LABEL
                                    )
                                    != expected_provision_attempt
                                    or current_labels.get(
                                        WORKSPACE_PROVISION_GENERATION_LABEL
                                    )
                                    != expected_runtime_generation
                                )
                            ):
                                raise WorkspaceRuntimeAuthorityError(
                                    "workspace seed ConfigMap Pod generation changed"
                                )
                        if expected_provision_attempt is not None:
                            self._require_pinned_workspace_resource_identity(
                                observed,
                                resource="seed_configmap",
                                owner=expected_owner,
                                expected_name=cm_name,
                                expected_runtime_generation=(
                                    expected_runtime_generation
                                ),
                                expected_attempt_id=expected_provision_attempt,
                            )
                    return cm_name
                except Exception as e2:
                    if expected_owner is not None:
                        raise WorkspaceRuntimeAuthorityError(
                            "workspace seed ConfigMap authority changed"
                        ) from e2
                    logger.warning(
                        "ide seed: replace configmap %s failed: %s", cm_name, e2
                    )
                    return None
            if isinstance(e, WorkspaceRuntimeAuthorityError):
                raise
            if (
                expected_creation_generation is not None
                or expected_provision_attempt is not None
                or creation_reservation_id is not None
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace seed ConfigMap create failed"
                ) from e
            logger.warning("ide seed: create configmap %s failed: %s", cm_name, e)
            return None

    async def _adopt_configmap(
        self,
        cm_name: Optional[str],
        pod_obj: Any,
        *,
        expected_owner: WorkspaceOwner | None = None,
        expected_configmap_uid: str | None = None,
        expected_creation_generation: str | None = None,
        expected_provision_attempt: str | None = None,
        expected_runtime_generation: str | None = None,
        creation_reservation_id: str | None = None,
        mutation_authority: Callable[[], Awaitable[bool]] | None = None,
    ) -> bool:
        """Set the pod as the ConfigMap's owner so K8s GCs it on teardown.

        Best-effort: a failure here just means we fall back to the explicit
        delete in ``delete_workspace``/``delete_ide_pod``.
        """
        if not cm_name:
            return True
        if (expected_provision_attempt is None) != (
            expected_runtime_generation is None
        ):
            return False
        if not self._core_api or pod_obj is None:
            return False
        try:
            uid = pod_obj.metadata.uid
            name = pod_obj.metadata.name
        except Exception:
            return False
        if not uid:
            return False
        configmap_uid: str | None = None
        resource_version: str | None = None
        if expected_owner is not None:
            try:
                pod_labels = getattr(getattr(pod_obj, "metadata", None), "labels", None)
                opposite_owner_label = (
                    "srw/job-id"
                    if expected_owner.kind == "session"
                    else "srw/thread-id"
                )
                if (
                    str(name or "")
                    not in {expected_owner.pod_name, f"ide-{expected_owner.id[:12]}"}
                    or not isinstance(pod_labels, dict)
                    or pod_labels.get(expected_owner.label_key) != expected_owner.id
                    or opposite_owner_label in pod_labels
                    or expected_provision_attempt is not None
                    and (
                        pod_labels.get(WORKSPACE_PROVISION_ATTEMPT_LABEL)
                        != expected_provision_attempt
                        or pod_labels.get(WORKSPACE_PROVISION_GENERATION_LABEL)
                        != expected_runtime_generation
                    )
                ):
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace Pod owner changed before ConfigMap adoption"
                    )
                configmap = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=cm_name,
                    namespace=self._namespace,
                )
                try:
                    configmap_uid = self._require_stateless_seed_configmap_identity(
                        configmap,
                        owner=expected_owner,
                        generation=expected_creation_generation,
                        pod_name=str(name),
                        creation_reservation_id=creation_reservation_id,
                    )
                except WorkspaceRuntimeAuthorityError:
                    if (
                        expected_creation_generation is not None
                        or creation_reservation_id is not None
                    ):
                        raise
                    await self._require_legacy_seed_configmap_migration(
                        configmap,
                        owner=expected_owner,
                        pod_name=str(name),
                    )
                    configmap_uid = _canonical_runtime_uuid(
                        str(
                            getattr(
                                getattr(configmap, "metadata", None),
                                "uid",
                                "",
                            )
                            or ""
                        ),
                        label="workspace seed ConfigMap UID",
                    )
                if (
                    expected_configmap_uid is not None
                    and configmap_uid != expected_configmap_uid
                ):
                    return False
                if expected_provision_attempt is not None:
                    configmap_uid = self._require_pinned_workspace_resource_identity(
                        configmap,
                        resource="seed_configmap",
                        owner=expected_owner,
                        expected_name=cm_name,
                        expected_runtime_generation=(expected_runtime_generation),
                        expected_attempt_id=expected_provision_attempt,
                        recorded_uid=expected_configmap_uid,
                    )
                resource_version = str(
                    getattr(
                        getattr(configmap, "metadata", None),
                        "resource_version",
                        "",
                    )
                    or ""
                )
                if not resource_version:
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace seed ConfigMap resource version is missing"
                    )
            except Exception as error:
                logger.error(
                    "Refusing workspace seed ConfigMap adoption for %s: %s",
                    expected_owner.id,
                    error,
                )
                return False
        patch = {
            "metadata": {
                **(
                    {"resourceVersion": resource_version}
                    if resource_version is not None
                    else {}
                ),
                **(
                    {
                        "labels": {
                            "app": "srw-workspace",
                            "srw/component": "workspace-seed",
                            "srw.io/component": "agent-workspace",
                            expected_owner.label_key: expected_owner.id,
                            **(
                                {
                                    WORKSPACE_PROVISION_ATTEMPT_LABEL: (
                                        expected_provision_attempt
                                    ),
                                    WORKSPACE_PROVISION_GENERATION_LABEL: (
                                        expected_runtime_generation
                                    ),
                                }
                                if expected_provision_attempt is not None
                                else {}
                            ),
                        }
                    }
                    if expected_owner is not None
                    else {}
                ),
                "ownerReferences": [
                    {
                        "apiVersion": "v1",
                        "kind": "Pod",
                        "name": name,
                        "uid": uid,
                        "controller": True,
                        "blockOwnerDeletion": False,
                    }
                ],
            }
        }
        try:
            if mutation_authority is not None and not await mutation_authority():
                return False
            if mutation_authority is not None:
                await self._bounded_kubernetes_mutation(
                    self._core_api.patch_namespaced_config_map,
                    name=cm_name,
                    namespace=self._namespace,
                    body=patch,
                )
            else:
                await self._bounded_kubernetes_call(
                    self._core_api.patch_namespaced_config_map,
                    name=cm_name,
                    namespace=self._namespace,
                    body=patch,
                )
            if expected_owner is not None:
                confirmed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=cm_name,
                    namespace=self._namespace,
                )
                if (
                    self._require_stateless_seed_configmap_identity(
                        confirmed,
                        owner=expected_owner,
                        generation=expected_creation_generation,
                        pod_name=str(name),
                        creation_reservation_id=creation_reservation_id,
                    )
                    != configmap_uid
                ):
                    return False
                if expected_provision_attempt is not None:
                    if (
                        self._require_pinned_workspace_resource_identity(
                            confirmed,
                            resource="seed_configmap",
                            owner=expected_owner,
                            expected_name=cm_name,
                            expected_runtime_generation=(expected_runtime_generation),
                            expected_attempt_id=expected_provision_attempt,
                        )
                        != configmap_uid
                    ):
                        return False
                owner_references = getattr(
                    getattr(confirmed, "metadata", None),
                    "owner_references",
                    None,
                )
                if not isinstance(owner_references, (list, tuple)) or not any(
                    str(_resource_field(reference, "uid") or "") == str(uid)
                    and str(_resource_field(reference, "name") or "") == str(name)
                    and _resource_field(reference, "controller") is True
                    for reference in owner_references
                ):
                    return False
            return True
        except Exception as e:
            logger.debug("ide seed: adopt configmap %s failed: %s", cm_name, e)
            return False

    async def _delete_seed_configmap(
        self,
        pod_name: str,
        *,
        expected_owner: WorkspaceOwner | None = None,
        expected_pod_uid: str | None = None,
        expected_creation_reservation_id: str | None = None,
        expected_configmap_uid: str | None | object = _UNSPECIFIED_RESOURCE_BINDING,
    ) -> bool:
        """Delete a pod's seed ConfigMap with an explicit residue result."""
        if not self._core_api:
            return False
        cm_name = self._seed_configmap_name(pod_name)
        configmap_uid: str | None = None
        if expected_owner is not None:
            try:
                configmap = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=cm_name,
                    namespace=self._namespace,
                )
                try:
                    configmap_uid = self._require_stateless_seed_configmap_identity(
                        configmap,
                        owner=expected_owner,
                        pod_name=pod_name,
                        creation_reservation_id=(expected_creation_reservation_id),
                    )
                    if expected_pod_uid is not None:
                        self._require_seed_configmap_pod_owner_reference(
                            configmap,
                            pod_name=pod_name,
                            runtime_incarnation=expected_pod_uid,
                        )
                except WorkspaceRuntimeAuthorityError:
                    if expected_pod_uid is None:
                        raise
                    configmap_uid = (
                        self._require_legacy_seed_configmap_delete_authority(
                            configmap,
                            pod_name=pod_name,
                            expected_pod_uid=expected_pod_uid,
                        )
                    )
                if expected_configmap_uid is None:
                    # A durable cleanup intent captured absence. Never adopt a
                    # same-name ConfigMap that appeared after that snapshot.
                    return False
                if expected_configmap_uid is not _UNSPECIFIED_RESOURCE_BINDING and (
                    configmap_uid != str(expected_configmap_uid)
                ):
                    return False
            except Exception as error:
                if getattr(error, "status", None) == 404:
                    return True
                logger.error(
                    "Refusing stateless seed ConfigMap cleanup for %s: %s",
                    expected_owner.id,
                    error,
                )
                return False
        try:
            await self._bounded_kubernetes_mutation(
                self._core_api.delete_namespaced_config_map,
                name=cm_name,
                namespace=self._namespace,
                **(
                    {"body": {"preconditions": {"uid": configmap_uid}}}
                    if configmap_uid is not None
                    else {}
                ),
            )
            if expected_owner is not None:
                try:
                    await self._bounded_kubernetes_call(
                        self._core_api.read_namespaced_config_map,
                        name=cm_name,
                        namespace=self._namespace,
                    )
                except Exception as error:
                    if getattr(error, "status", None) == 404:
                        return True
                return False
            return True
        except Exception as e:
            if getattr(e, "status", None) == 404:
                return True
            logger.debug("ide seed: delete configmap %s failed: %s", cm_name, e)
            return False

    def _require_stateless_seed_configmap_identity(
        self,
        configmap: Any,
        *,
        owner: WorkspaceOwner,
        generation: str | None = None,
        pod_name: str | None = None,
        creation_reservation_id: str | None = None,
    ) -> str:
        metadata = getattr(configmap, "metadata", None)
        labels = getattr(metadata, "labels", None)
        annotations = getattr(metadata, "annotations", None)
        opposite_owner_label = (
            "srw/job-id" if owner.kind == "session" else "srw/thread-id"
        )
        observed_generation: Any = (
            annotations.get(WORKSPACE_RUNTIME_CREATION_ANNOTATION)
            if isinstance(annotations, dict)
            else None
        )
        observed_reservation: Any = (
            annotations.get(WORKSPACE_CREATION_RESERVATION_ANNOTATION)
            if isinstance(annotations, dict)
            else None
        )
        if observed_generation is not None or generation is not None:
            try:
                observed_generation = _canonical_runtime_uuid(
                    observed_generation,
                    label="workspace seed ConfigMap creation generation",
                )
            except ValueError as exc:
                raise WorkspaceRuntimeAuthorityError(str(exc)) from exc
        if observed_reservation is not None or creation_reservation_id is not None:
            try:
                observed_reservation = (
                    str(UUID(str(observed_reservation)))
                    if observed_reservation is not None
                    else None
                )
                expected_reservation = (
                    str(UUID(str(creation_reservation_id)))
                    if creation_reservation_id is not None
                    else None
                )
            except (TypeError, ValueError) as exc:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace seed ConfigMap reservation is malformed"
                ) from exc
        else:
            expected_reservation = None
        if (
            str(getattr(metadata, "name", "") or "")
            != self._seed_configmap_name(pod_name or owner.pod_name)
            or str(getattr(metadata, "namespace", "") or "") != self._namespace
            or getattr(metadata, "deletion_timestamp", None) is not None
            or not isinstance(labels, dict)
            or labels.get(owner.label_key) != owner.id
            or labels.get("app") != "srw-workspace"
            or labels.get("srw/component") != "workspace-seed"
            or labels.get("srw.io/component") != "agent-workspace"
            or WORKSPACE_PROVISION_FENCE_LABEL in labels
            or opposite_owner_label in labels
            or (generation is not None and observed_generation != generation)
            or (
                creation_reservation_id is not None
                and observed_reservation != expected_reservation
            )
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace seed ConfigMap owner authority changed"
            )
        try:
            return _canonical_runtime_uuid(
                str(getattr(metadata, "uid", "") or ""),
                label="workspace seed ConfigMap UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc

    async def _require_legacy_seed_configmap_migration(
        self,
        configmap: Any,
        *,
        owner: WorkspaceOwner,
        pod_name: str,
    ) -> None:
        """Prove the one supported unlabeled HEAD seed before relabeling it."""

        metadata = getattr(configmap, "metadata", None)
        labels = getattr(metadata, "labels", None)
        annotations = getattr(metadata, "annotations", None)
        if labels not in (None, {}) or annotations not in (None, {}):
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap is not migration-safe"
            )
        expected_pod_uid = self._legacy_seed_configmap_controller_uid(
            configmap,
            pod_name=pod_name,
        )
        pod = await self._bounded_kubernetes_call(
            self._core_api.read_namespaced_pod,
            name=pod_name,
            namespace=self._namespace,
        )
        component = "ide-session" if pod_name.startswith("ide-") else None
        observed_pod_uid = self._require_workspace_pod_owner(
            pod,
            owner=owner,
            allow_owner_unlabeled=False,
            expected_pod_name=pod_name,
            expected_component=component,
        )
        if observed_pod_uid != expected_pod_uid:
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap Pod UID changed"
            )
        if not str(getattr(metadata, "resource_version", "") or ""):
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap resource version is missing"
            )

    def _require_legacy_seed_configmap_delete_authority(
        self,
        configmap: Any,
        *,
        pod_name: str,
        expected_pod_uid: str,
    ) -> str:
        metadata = getattr(configmap, "metadata", None)
        labels = getattr(metadata, "labels", None)
        annotations = getattr(metadata, "annotations", None)
        if labels not in (None, {}) or annotations not in (None, {}):
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap is not deletion-safe"
            )
        if (
            self._legacy_seed_configmap_controller_uid(
                configmap,
                pod_name=pod_name,
            )
            != expected_pod_uid
        ):
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap Pod UID changed"
            )
        try:
            return _canonical_runtime_uuid(
                str(getattr(metadata, "uid", "") or ""),
                label="workspace seed ConfigMap UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc

    def _legacy_seed_configmap_controller_uid(
        self,
        configmap: Any,
        *,
        pod_name: str,
    ) -> str:
        metadata = getattr(configmap, "metadata", None)
        if (
            str(getattr(metadata, "name", "") or "")
            != self._seed_configmap_name(pod_name)
            or str(getattr(metadata, "namespace", "") or "") != self._namespace
            or getattr(metadata, "deletion_timestamp", None) is not None
        ):
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap identity changed"
            )
        references = getattr(metadata, "owner_references", None)
        matching = [
            reference
            for reference in references or []
            if str(_resource_field(reference, "name") or "") == pod_name
            and _resource_field(reference, "controller") is True
        ]
        if len(matching) != 1:
            raise WorkspaceRuntimeAuthorityError(
                "legacy workspace seed ConfigMap owner reference is invalid"
            )
        try:
            return _canonical_runtime_uuid(
                str(_resource_field(matching[0], "uid") or ""),
                label="workspace seed ConfigMap Pod UID",
            )
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError(str(exc)) from exc

    def _require_seed_configmap_pod_owner_reference(
        self,
        configmap: Any,
        *,
        pod_name: str,
        runtime_incarnation: str,
    ) -> None:
        references = getattr(
            getattr(configmap, "metadata", None),
            "owner_references",
            None,
        )
        if not isinstance(references, (list, tuple)) or not any(
            str(_resource_field(reference, "uid") or "") == runtime_incarnation
            and str(_resource_field(reference, "name") or "") == pod_name
            and _resource_field(reference, "controller") is True
            for reference in references
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace seed ConfigMap Pod ownership changed"
            )

    @staticmethod
    def _exact_seed_configmap_pod_owner_reference(
        configmap: Any,
        *,
        pod_name: str,
        runtime_incarnation: str,
    ) -> dict[str, Any] | None:
        """Preserve only one owner reference to the attested Pod."""

        references = getattr(
            getattr(configmap, "metadata", None), "owner_references", None
        )
        if references in (None, []):
            return None
        if not isinstance(references, (list, tuple)) or len(references) != 1:
            raise WorkspaceRuntimeAuthorityError(
                "workspace seed ConfigMap Pod ownership changed"
            )
        reference = references[0]
        if (
            _resource_field(reference, "api_version", "apiVersion") != "v1"
            or _resource_field(reference, "kind") != "Pod"
            or _resource_field(reference, "name") != pod_name
            or str(_resource_field(reference, "uid") or "") != runtime_incarnation
            or _resource_field(reference, "controller") is not True
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace seed ConfigMap Pod ownership changed"
            )
        return {
            "apiVersion": "v1",
            "kind": "Pod",
            "name": pod_name,
            "uid": runtime_incarnation,
            "controller": True,
            "blockOwnerDeletion": _resource_field(
                reference, "block_owner_deletion", "blockOwnerDeletion"
            )
            is True,
        }

    def _build_pod_manifest(
        self,
        pod_name: str,
        owner: WorkspaceOwner,
        image: str,
        cpu: str,
        memory: str,
        cpu_limit: str,
        memory_limit: str,
        network_tier: str,
        pvc_name: Optional[str] = None,
        seed_configmap: Optional[str] = None,
        stateless_creation_generation: str | None = None,
        creation_reservation_id: str | None = None,
        pinned_runtime_generation: str | None = None,
        pinned_provision_attempt: str | None = None,
        profile: SandboxPodProfile | None = None,
        cloud_plan: CloudMountPlan | None = None,
        network_gate: Mapping[str, Any] | None = None,
    ) -> dict:
        """Build the Kubernetes Pod manifest for a workspace container.

        When ``seed_configmap`` is given, the named ConfigMap (carrying a
        ``seed.sh`` that writes the user's code-server config) is mounted at
        ``/mnt/code-server-config`` so the entrypoint can apply it before
        code-server starts.

        ``cloud_plan`` (connector drivers D7) annotates the Pod with its
        recorded cloud mount plan and, when it has mounts, adds the in-pod
        plane's mount sidecars; the caller passes a profile without FUSE.

        ``network_gate`` (a creation plan's ``runtime_policy.network_gate``)
        makes the start-up check ``canary-wait`` the Pod's first init
        container; ``None`` (the gate off) adds nothing.
        """
        code_server_credential = ide_credential(
            namespace=self._namespace,
            owner_kind=owner.kind,
            owner_id=owner.id,
            pod_name=pod_name,
        )
        fuse_enabled = self._fuse_enabled if profile is None else profile.fuse_enabled
        fuse_privileged = (
            self._fuse_privileged if profile is None else profile.fuse_privileged
        )
        manifest = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": pod_name,
                "namespace": self._namespace,
                "labels": self._build_workspace_labels(
                    owner, network_tier, image=image
                ),
                # GC backstop hook: marks the pod as owned by the lifecycle
                # reconciler so a future K8s TTL/GC controller (or an age
                # sweep) can reclaim a tail the reconciler missed. Bare pods
                # have no ownerReference, so without this nothing external can
                # ever clean them up.
                "annotations": {
                    "srw.io/managed-by": "lifecycle-reconciler",
                    **(
                        {
                            WORKSPACE_RUNTIME_CREATION_ANNOTATION: (
                                stateless_creation_generation
                            )
                        }
                        if stateless_creation_generation is not None
                        else {}
                    ),
                    **(
                        {
                            WORKSPACE_CREATION_RESERVATION_ANNOTATION: (
                                creation_reservation_id
                            )
                        }
                        if creation_reservation_id is not None
                        else {}
                    ),
                },
                # Every credential-capable workspace Pod retains its exact API
                # object until this controller has observed every container
                # terminal and persisted process-zero for the immutable UID.
                # Stateless Pods were the first users of this finalizer; the
                # literal stays stable for rolling compatibility.
                "finalizers": [STATELESS_WORKSPACE_PROCESS_ZERO_FINALIZER],
            },
            "spec": {
                "restartPolicy": "Never",
                # The workspace shell is agent-controlled and talks to no
                # Kubernetes API: without this the namespace's default
                # ServiceAccount token is mounted, and kubectl (or any client)
                # with no kubeconfig falls back to it. Retirement fence Pods
                # and manifest workspace Pods already opt out.
                "automountServiceAccountToken": False,
                # Grace period for agent to checkpoint and push artifacts
                # before the pod is killed on deletion.
                "terminationGracePeriodSeconds": 120,
                # Explicit ClusterFirst DNS so workspace pods can resolve
                # in-cluster services (e.g. srw-gitea) even if
                # WORKSPACE_NAMESPACE differs from the service namespace.
                "dnsPolicy": "ClusterFirst",
                "dnsConfig": {
                    "searches": [
                        "superhuman-remote-worker.svc.cluster.local",
                    ],
                },
                # Pod-level security: run SSHD as root for user session
                # management (su to agent-host), but restrict everything else.
                "securityContext": {
                    "seccompProfile": {
                        "type": "Unconfined" if fuse_privileged else "RuntimeDefault"
                    },
                },
                "containers": [
                    {
                        "name": "workspace",
                        "image": image,
                        "ports": [
                            {"containerPort": 30022, "name": "ssh"},
                            {"containerPort": 38080, "name": "code-server"},
                            {"containerPort": 9222, "name": "cdp"},
                        ],
                        "env": [
                            {
                                "name": "SRW_WORKSPACE_OWNER_KIND",
                                "value": owner.kind,
                            },
                            {
                                "name": "SRW_WORKSPACE_OWNER_ID",
                                "value": owner.id,
                            },
                            {
                                "name": "SRW_WORKSPACE_RUNTIME_UID",
                                "valueFrom": {
                                    "fieldRef": {
                                        "fieldPath": "metadata.uid",
                                    }
                                },
                            },
                            # code-server's recipient binding. Absent, the
                            # entrypoint refuses to start code-server at all
                            # rather than serving an `auth: none` IDE that any
                            # caller reaching the Pod IP could read — including
                            # a proxy that dialled a reused address. See
                            # services/ide_credentials.py.
                            *(
                                [
                                    {
                                        "name": IDE_CREDENTIAL_ENV,
                                        "value": code_server_credential,
                                    }
                                ]
                                if code_server_credential
                                else []
                            ),
                        ],
                        "resources": {
                            "requests": {"cpu": cpu, "memory": memory},
                            "limits": {
                                "cpu": cpu_limit,
                                "memory": memory_limit,
                            },
                        },
                        # Container security profile:
                        # - Drop all capabilities, add back only what SSHD needs
                        #   plus SYS_ADMIN for rclone/FUSE mounts when enabled.
                        # - SETUID/SETGID: user session switching
                        # - NET_BIND_SERVICE: bind to privileged ports (<1024)
                        # - CHOWN/DAC_OVERRIDE/FOWNER: file ownership for sessions
                        # - SYS_CHROOT: SSHD privilege separation
                        # - SYS_ADMIN: required for container FUSE mounts
                        # - KILL: signal management
                        # - AUDIT_WRITE: PAM audit logging
                        # - allowPrivilegeEscalation: true (required for SSHD setuid)
                        # - sudo is NOT installed — agent-host cannot escalate
                        "securityContext": {
                            "capabilities": {
                                "drop": ["ALL"],
                                "add": self._workspace_capabilities(fuse_enabled),
                            },
                            "allowPrivilegeEscalation": True,
                        },
                        "volumeMounts": [
                            {
                                "name": "workspace-data",
                                "mountPath": "/home/agent-host",
                            },
                            {
                                "name": "ssh-pubkey",
                                "mountPath": "/tmp/ssh-pubkey",
                                "readOnly": True,
                            },
                            {
                                "name": "workspace-identity",
                                "mountPath": "/var/lib/srw-system",
                            },
                        ],
                        # sshd listens about a second after the container
                        # starts. The startup probe looks every second, so
                        # the Pod is Ready within about 2 s of the start; a
                        # readiness probe alone found the port only on its
                        # 5 s beat. It gives a slow start 120 s, which is the
                        # budget a create has, and then hands over: readiness
                        # runs only after it has passed, so it needs no start
                        # delay of its own.
                        # There is no liveness probe: this Pod never restarts,
                        # so one could only kill a workspace for good, also
                        # when just its node or network stalls. A dead sshd ends
                        # the container by itself
                        # (docker/workspace-entrypoint.sh).
                        "startupProbe": {
                            "tcpSocket": {"port": 30022},
                            "periodSeconds": 1,
                            "failureThreshold": 120,
                        },
                        "readinessProbe": {
                            "tcpSocket": {"port": 30022},
                            "periodSeconds": 5,
                        },
                    }
                ],
                "volumes": [
                    {
                        "name": "workspace-data",
                        "persistentVolumeClaim": {"claimName": pvc_name},
                    }
                    if pvc_name
                    else {
                        "name": "workspace-data",
                        "emptyDir": {"sizeLimit": "10Gi"},
                    },
                    {
                        "name": "ssh-pubkey",
                        "secret": {
                            "secretName": self._ssh_secret_name,
                            "items": [
                                {
                                    "key": "ssh-publickey",
                                    "path": "ssh-publickey",
                                    "mode": 0o600,
                                },
                                {
                                    "key": "user-ca.pub",
                                    "path": "user-ca.pub",
                                    "mode": 0o644,
                                },
                            ],
                            # A deployment whose ssh-gateway secret predates
                            # the CA key (or has no ssh-gateway at all) must
                            # still start: the projected CA key is additive,
                            # not required. The entrypoint already treats
                            # its absence as "certificate auth unavailable",
                            # not fatal.
                            # Kubernetes has no per-item "optional": this
                            # also relaxes the pre-existing "ssh-publickey"
                            # item, which predates this feature and used to
                            # be required. A genuinely missing/deleted
                            # Secret (not just a missing key within it) no
                            # longer produces a named kubelet
                            # CreateContainerConfigError; the pod instead
                            # starts with an empty ssh-pubkey volume and
                            # whatever consumes it (sshd's AuthorizedKeysFile)
                            # times out ssh-auth-readiness after ~30s
                            # instead. If you're debugging one of those
                            # timeouts, check whether the secret itself
                            # still exists before looking anywhere else.
                            "optional": True,
                            "defaultMode": 0o600,
                        },
                    },
                    {
                        "name": "workspace-identity",
                        "emptyDir": {},
                    },
                ],
            },
        }
        if pinned_provision_attempt is not None:
            if pinned_runtime_generation is None:
                raise WorkspaceRuntimeAuthorityError(
                    "pinned workspace Pod authority is incomplete"
                )
            manifest["metadata"]["labels"].update(
                {
                    WORKSPACE_PROVISION_ATTEMPT_LABEL: pinned_provision_attempt,
                    WORKSPACE_PROVISION_GENERATION_LABEL: pinned_runtime_generation,
                }
            )
        if fuse_enabled:
            if fuse_privileged:
                manifest["spec"]["containers"][0]["securityContext"]["privileged"] = (
                    True
                )
            manifest["spec"]["containers"][0]["volumeMounts"].append(
                {
                    "name": "dev-fuse",
                    "mountPath": "/dev/fuse",
                }
            )
            manifest["spec"]["volumes"].append(
                {
                    "name": "dev-fuse",
                    "hostPath": {"path": "/dev/fuse", "type": "CharDevice"},
                }
            )
        if seed_configmap:
            manifest["spec"]["containers"][0]["volumeMounts"].append(
                {
                    "name": "code-server-config",
                    "mountPath": "/mnt/code-server-config",
                    "readOnly": True,
                }
            )
            manifest["spec"]["volumes"].append(
                {
                    "name": "code-server-config",
                    "configMap": {"name": seed_configmap, "defaultMode": 0o644},
                }
            )
        trust_ca = getattr(self, "_trust_ca", None)
        if trust_ca is not None:
            # The workspace entrypoint adds the operator's CA to the system
            # store, so the agent's curl, git and OpenSSL calls trust it too.
            manifest["spec"]["containers"][0]["env"].append(trust_ca.env())
            manifest["spec"]["containers"][0]["volumeMounts"].append(
                trust_ca.volume_mount()
            )
            manifest["spec"]["volumes"].append(trust_ca.volume())
        if network_gate is not None:
            # First of all, before the cloud-mount sidecars (which reach
            # Nextcloud, OpenCloud or a provider) and the workspace: nothing
            # of this Pod runs until its NetworkPolicy is seen in force.
            manifest["spec"]["initContainers"] = [canary_wait_container(network_gate)]
        workspace_container = manifest["spec"]["containers"][0]
        if profile is not None and profile.pull_policy:
            workspace_container["imagePullPolicy"] = profile.pull_policy
        if profile is not None and profile.storage and not pvc_name:
            manifest["spec"]["volumes"][0]["emptyDir"]["sizeLimit"] = profile.storage
            workspace_container["resources"]["requests"]["ephemeral-storage"] = (
                profile.storage
            )
        if cloud_plan is not None:
            if self._in_pod_plane is None:
                raise ValueError(
                    "a cloud mount sidecar needs connectors.inPodPlane enabled"
                )
            manifest["metadata"]["annotations"][PLAN_ANNOTATION] = plan_annotation(
                cloud_plan
            )
            if cloud_plan.mounts:
                attempt = (
                    pinned_provision_attempt
                    or creation_reservation_id
                    or stateless_creation_generation
                )
                add_cloud_mount_sidecars(
                    manifest,
                    cloud_plan.sidecar_spec(objects_name_for(pod_name, attempt)),
                    self._in_pod_plane,
                )
        return manifest

    def _workspace_capabilities(self, fuse_enabled: bool | None = None) -> list[str]:
        capabilities = [
            "CHOWN",
            "DAC_OVERRIDE",
            "FOWNER",
            "SETGID",
            "SETUID",
            "NET_BIND_SERVICE",
            "SYS_CHROOT",
            "KILL",
            "AUDIT_WRITE",
        ]
        if self._fuse_enabled if fuse_enabled is None else fuse_enabled:
            capabilities.append("SYS_ADMIN")
        return capabilities

    async def _read_ambiguous_job_create_pod(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        plan: dict[str, Any],
        *,
        pod_name: str,
        network_tier: str,
        workspace_image: str,
        pvc_name: str | None,
        seed_cm: str | None,
    ) -> Any | None:
        """Read one issued ordinary Job CREATE after an ambiguous transport loss.

        The owner/scope mutation guard is still held by the caller. A returned
        Pod is not published here: the existing database UID authorization CAS
        must still win against Cancel, expiry and claim rotation.
        """

        if owner.kind != "job" or not isinstance(plan, dict):
            return None
        generation = reservation.get("reservation_generation")
        token = reservation.get("claim_token")
        effects = reservation.get("external_effects")
        # The default asyncpg jsonb codec returns text in the live row.
        if isinstance(effects, str):
            try:
                effects = json.loads(effects)
            except json.JSONDecodeError:
                return None
        pod_effect = effects.get("pod") if isinstance(effects, dict) else None
        if (
            reservation.get("owner_kind") != "job"
            or str(reservation.get("owner_id")) != owner.id
            or reservation.get("scope") != "workspace_container"
            or reservation.get("operation_kind") != "create"
            or reservation.get("phase") != "mutating"
            or reservation.get("settled_at") is not None
            or reservation.get("cancel_requested_at") is not None
            or reservation.get("external_mutation_started_at") is None
            or reservation.get("runtime_incarnation") is not None
            or reservation.get("pod_uid") is not None
            or reservation.get("service_uid") is not None
            or type(generation) is not int
            or generation <= 0
            or type(token) is not int
            or token <= 0
            or not isinstance(pod_effect, dict)
            or not pod_effect.get("issued_at")
            or type(pod_effect.get("claim_token")) is not int
            or pod_effect["claim_token"] != token
            or pod_effect.get("observed_uid") is not None
            or plan.get("digest") != reservation.get("desired_manifest_digest")
            or not isinstance(workspace_image, str)
            or workspace_image != plan.get("image")
            or network_tier != plan.get("network_tier")
            or pod_name != owner.pod_name
            or (pvc_name is None) != (reservation.get("pvc_uid") is None)
            or (seed_cm is None) != (reservation.get("seed_configmap_uid") is None)
        ):
            return None

        try:
            # No read by name is useful after the current claimant is lost.
            if not await self._workspace_creation_reservation_is_current(
                owner, reservation, scope="workspace_container"
            ):
                return None
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                expected_network_tier=network_tier,
            )
            self._require_workspace_creation_reservation_annotation(
                pod, reservation_id=str(reservation["id"])
            )
            annotations = getattr(getattr(pod, "metadata", None), "annotations", None)
            if (
                not isinstance(annotations, dict)
                or annotations.get(WORKSPACE_RUNTIME_CREATION_ANNOTATION) is not None
            ):
                return None
            self._require_stateless_pod_storage_binding(
                pod,
                owner=owner,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=seed_cm,
            )
            containers = getattr(getattr(pod, "spec", None), "containers", None)
            if (
                not isinstance(containers, (list, tuple))
                or len(
                    [
                        container
                        for container in containers
                        if _resource_field(container, "name") == "workspace"
                        and _resource_field(container, "image") == workspace_image
                    ]
                )
                != 1
            ):
                return None
            if pvc_name is not None:
                claim = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                pvc_uid = self._require_stateless_pvc_identity(
                    claim,
                    owner=owner,
                    pvc_name=pvc_name,
                    # A retained recovery PVC can have a historical class;
                    # its captured immutable UID, not current config, binds it.
                    allow_any_storage_class=True,
                )
                if pvc_uid != str(reservation["pvc_uid"]):
                    return None
            if seed_cm is not None:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_cm,
                    namespace=self._namespace,
                )
                seed_uid = self._require_stateless_seed_configmap_identity(
                    seed,
                    owner=owner,
                    pod_name=pod_name,
                    creation_reservation_id=str(reservation["id"]),
                )
                if seed_uid != str(reservation["seed_configmap_uid"]):
                    return None
            if not await self._workspace_creation_reservation_is_current(
                owner, reservation, scope="workspace_container"
            ):
                return None
            return pod
        except Exception:
            return None

    async def _create_pod_resolving_teardown(
        self,
        pod_manifest: dict,
        pod_name: str,
        *,
        owner: WorkspaceOwner,
        expected_provision_attempt: str | None = None,
        expected_runtime_generation: str | None = None,
        mutation_authority: Callable[[], Awaitable[bool]] | None = None,
    ) -> tuple[Any, bool]:
        """Create the workspace pod, resolving a suspend/resume teardown race.

        Returns ``(pod, reused_existing)`` so the caller retains the incumbent
        UID and its actual seed-volume binding across a 409 retry.

        The race this fixes (issue
        ``session_agent_drift_drain_kills_idle_sessions``, option c): a
        just-suspended session leaves its old workspace pod — same
        deterministic name (``ws-thread-<tid>``) — ``Terminating`` inside its
        delete grace window. A fast resume (drift-drain → suspend → user
        sends a message seconds later) then 409s on create, which previously
        bubbled to the dispatcher as a failed restore and surfaced to the
        user as a 503 "session ended". We distinguish:

          * incumbent pod ``Terminating`` (``deletion_timestamp`` set, or
            already 404 by the time we look) → wait for it to fully
            disappear, then create the fresh pod;
          * incumbent pod live (no deletion timestamp) → genuine idempotent
            hit, adopt it (mirrors the IDE-pod path).
        """
        if (expected_provision_attempt is None) != (
            expected_runtime_generation is None
        ):
            raise WorkspaceRuntimeAuthorityError(
                "pinned workspace Pod authority is incomplete"
            )

        def _require_created_identity(pod: Any) -> str:
            if expected_provision_attempt is not None:
                return self._require_pinned_workspace_resource_identity(
                    pod,
                    resource="pod",
                    owner=owner,
                    expected_name=pod_name,
                    expected_runtime_generation=expected_runtime_generation,
                    expected_attempt_id=expected_provision_attempt,
                )
            return self._require_workspace_pod_owner(
                pod,
                owner=owner,
                allow_owner_unlabeled=False,
                expected_network_tier=(
                    pod_manifest.get("metadata", {})
                    .get("labels", {})
                    .get("srw.io/network-tier")
                ),
            )

        try:
            if mutation_authority is not None and not await mutation_authority():
                raise WorkspaceRuntimeAuthorityError(
                    "workspace creation authority expired before Pod create"
                )
            if mutation_authority is not None:
                created = await self._bounded_kubernetes_mutation(
                    self._core_api.create_namespaced_pod,
                    namespace=self._namespace,
                    body=pod_manifest,
                )
            else:
                created = await self._bounded_kubernetes_call(
                    self._core_api.create_namespaced_pod,
                    namespace=self._namespace,
                    body=pod_manifest,
                    _request_timeout=(
                        5,
                        PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS,
                    ),
                )
            if created is None:
                created = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
            _require_created_identity(created)
            return created, False
        except Exception as e:
            if getattr(e, "status", None) != 409:
                raise

        # 409 — inspect the incumbent pod sharing this deterministic name.
        try:
            existing = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
        except Exception as e:
            if getattr(e, "status", None) != 404:
                raise
            existing = None  # vanished between create and read — recreate below

        if existing is not None:
            self._require_workspace_pod_owner(
                existing,
                owner=owner,
                allow_owner_unlabeled=False,
                allow_terminating=True,
            )

        terminating = (
            existing is None or existing.metadata.deletion_timestamp is not None
        )
        if not terminating:
            _require_created_identity(existing)
            # Live pod already present (two creates raced for one owner) —
            # treat as idempotent; the existing pod owns its ConfigMap.
            logger.info(
                "Workspace pod %s already exists and is live — adopting", pod_name
            )
            return existing, True

        # Old pod still draining its delete grace (suspend→resume race).
        # Wait it out, then create the fresh pod on the freed name.
        logger.info(
            "Workspace pod %s is terminating (suspend/resume race) — waiting "
            "for teardown before recreate",
            pod_name,
        )
        if not await self._wait_for_pod_gone(pod_name, timeout=30):
            raise RuntimeError(
                f"workspace pod {pod_name} still terminating after 30s; "
                "cannot recreate for resume"
            )
        if mutation_authority is not None and not await mutation_authority():
            raise WorkspaceRuntimeAuthorityError(
                "workspace creation authority expired before Pod recreate"
            )
        if mutation_authority is not None:
            created = await self._bounded_kubernetes_mutation(
                self._core_api.create_namespaced_pod,
                namespace=self._namespace,
                body=pod_manifest,
            )
        else:
            created = await self._bounded_kubernetes_call(
                self._core_api.create_namespaced_pod,
                namespace=self._namespace,
                body=pod_manifest,
                _request_timeout=(
                    5,
                    PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS,
                ),
            )
        if created is None:
            created = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
        _require_created_identity(created)
        return created, False

    async def _wait_for_pod_gone(self, pod_name: str, timeout: int = 30) -> bool:
        """Poll until the named pod no longer exists (404). True if gone."""
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            try:
                await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
            except Exception as e:
                if getattr(e, "status", None) == 404:
                    return True
                # Transient read error — keep polling until the deadline.
            await asyncio.sleep(1)
        return False

    @staticmethod
    def _background_pod_clock(pod: Any) -> datetime:
        started = getattr(getattr(pod, "metadata", None), "creation_timestamp", None)
        if (
            not isinstance(started, datetime)
            or started.tzinfo is None
            or started > datetime.now(timezone.utc)
        ):
            raise WorkspaceRuntimeAuthorityError(
                "exact workspace Pod observation clock unavailable"
            )
        return started

    @staticmethod
    def _background_ready_clock(pod: Any, created_at: datetime) -> datetime:
        ready = [
            condition
            for condition in (getattr(pod.status, "conditions", None) or ())
            if getattr(condition, "type", None) == "Ready"
            and getattr(condition, "status", None) == "True"
        ]
        started = (
            getattr(ready[0], "last_transition_time", None) if len(ready) == 1 else None
        )
        if (
            not isinstance(started, datetime)
            or started.tzinfo is None
            or not created_at <= started <= datetime.now(timezone.utc)
        ):
            raise WorkspaceRuntimeAuthorityError(
                "exact workspace Pod Ready clock unavailable"
            )
        return started

    async def _observe_container_startup_stage(
        self,
        pod_name: str,
        *,
        owner: WorkspaceOwner,
        reservation: Mapping[str, Any],
        expected_runtime_incarnation: str,
        expected_creation_generation: str | None,
        expected_network_tier: str | None,
        expected_pvc_name: str | None | object,
        expected_seed_configmap: str | None | object,
        timeout: int,
        pull_image: str | None,
        observation_check: SessionCreationObservationBudget | None,
        authority_check: Callable[[], Awaitable[None]] | None,
        retained_creation: SessionCreationCandidate | None = None,
        terminal_observation_only: bool = False,
    ) -> str | None:
        """Observe one exact Pod and its frozen stage; never create or replace it.

        This single-observation adapter is also suitable for a bounded Job
        continuation pass. The database owns every durable stage transition.
        """

        async def refresh() -> dict[str, Any] | None:
            current = await self.get_current_workspace_creation_result(
                owner, operation_kind="create"
            )
            if not isinstance(current, dict) or (
                str(current.get("id")) != str(reservation["id"])
                or int(current.get("claim_token") or 0)
                != int(reservation["claim_token"])
                or str(current.get("runtime_incarnation") or "")
                != expected_runtime_incarnation
                or current.get("phase") != "runtime_bound"
                or current.get("settled_at") is not None
                or current.get("cancel_requested_at") is not None
            ):
                return None
            return current

        async def record(
            observation: Any, *, budgets: StageBudgets | None = None
        ) -> bool:
            observe = getattr(type(self._db), "observe_container_startup", None)
            return bool(
                callable(observe)
                and await observe(
                    self._db,
                    "thread" if owner.kind == "session" else "job",
                    owner.id,
                    str(reservation["id"]),
                    int(reservation["claim_token"]),
                    expected_runtime_incarnation,
                    observation,
                    budgets=budgets,
                    adopt_if_unmarked=startup_stage_activation_enabled(),
                )
            )

        if observation_check is not None:
            observation_check()
        if authority_check is not None:
            await authority_check()
        pod = await self._bounded_kubernetes_call(
            self._core_api.read_namespaced_pod,
            name=pod_name,
            namespace=self._namespace,
        )
        self._require_workspace_pod_connection_identity(
            pod,
            owner=owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            expected_creation_generation=expected_creation_generation,
            expected_network_tier=expected_network_tier,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
        )
        self._require_workspace_creation_reservation_annotation(
            pod, reservation_id=str(reservation["id"])
        )
        if terminal_observation_only and not _pod_stopped_before_first_ready(pod):
            return None
        if observation_check is not None:
            observation_check.start()
        current = await refresh()
        if current is None:
            return None
        if (
            terminal_observation_only
            and current.get("startup_first_ready_at") is not None
        ):
            return None
        if current.get("startup_protocol_version") != 1:
            if not await record(BoundPodObserved()):
                return None
            current = await refresh()
            if current is None or current.get("startup_protocol_version") != 1:
                return None

        now = datetime.now(timezone.utc)
        schedule = classify_exact_pod_schedule(pod, expected_runtime_incarnation, now)
        if isinstance(schedule, Unknown):
            return None
        if isinstance(schedule, ScheduledAt):
            budgets = (
                StageBudgets(
                    timeout,
                    self._image_pull_timeout if pull_image is not None else None,
                    self._ssh_auth_ready_timeout,
                )
                if current.get("scheduled_at") is None
                else None
            )
            if not await record(schedule, budgets=budgets):
                return None
        else:
            if not await record(schedule):
                return None
            return None
        current = await refresh()
        if (
            current is None
            or current.get("startup_protocol_version") != 1
            or current.get("startup_state") == "attention"
            or current.get("scheduled_at") is None
        ):
            return None
        frozen = StageBudgets(
            current["ready_budget_seconds"],
            current.get("pull_budget_seconds"),
            current["ssh_budget_seconds"],
        )
        bounds = scheduled_stage_deadlines(current["scheduled_at"], frozen)

        ready_conditions = [
            condition
            for condition in (getattr(pod.status, "conditions", None) or ())
            if getattr(condition, "type", None) == "Ready"
        ]
        if len(ready_conditions) > 1:
            return None
        ready_condition = ready_conditions[0] if ready_conditions else None
        workspace_status = next(
            (
                status
                for status in (getattr(pod.status, "container_statuses", None) or ())
                if getattr(status, "name", None) == "workspace"
            ),
            None,
        )
        if getattr(
            getattr(workspace_status, "state", None), "waiting", None
        ) is not None and (
            getattr(workspace_status, "ready", False)
            or ready_condition is not None
            and getattr(ready_condition, "status", None) == "True"
        ):
            # A waiting container and Ready evidence cannot jointly prove an
            # invalid image or grant an SSH attempt from this observation.
            return None
        verdict = None
        if pull_image is not None:
            verdict = classify_image_pull(
                pod,
                image=pull_image,
                now=now,
                pull_timeout_seconds=max(
                    frozen.ready_seconds, frozen.pull_seconds or 0
                ),
                started_at=bounds.scheduled_at,
            )
            if verdict.state == "failed" and verdict.failure_reason_code in {
                "invalid_image",
                "invalid_configuration",
            }:
                await record(StartupAttention(verdict.failure_reason_code))
                return None

        if (
            current.get("startup_first_ready_at") is None
            and current.get("scheduled_at") is not None
        ):
            # Positive evidence for jobs and sessions alike: the Pod's
            # start-up check stopped it before anything of the workspace ran,
            # so it can never become Ready. Not the workspace's own fault, so
            # unlike an exited container it carries no exit code.
            gate_failure = network_gate_failure(pod)
            if gate_failure is not None:
                log_network_gate_failure(pod_name, gate_failure)
                await record(StartupAttention(gate_failure.reason_code))
                return None

        if (
            owner.kind == "job"
            and current.get("startup_first_ready_at") is None
            and current.get("scheduled_at") is not None
        ):
            # Positive physical evidence, like an invalid image: this exact
            # restartPolicy Never Pod's own process stopped before its first
            # Ready, so it can never become Ready. A cluster stop keeps the
            # deadline path, and so do Sessions (Jobs only, owner decision
            # 2026-10-06).
            exit_code = _image_exit_code_before_first_ready(pod)
            if exit_code is not None:
                await record(StartupAttention("container_exited", exit_code=exit_code))
                return None

        if (
            ready_condition is not None
            and getattr(ready_condition, "status", None) == "True"
        ):
            ready_at = getattr(ready_condition, "last_transition_time", None)
            if (
                not isinstance(ready_at, datetime)
                or ready_at.tzinfo is None
                or ready_at.utcoffset() is None
                or not bounds.scheduled_at <= ready_at.astimezone(timezone.utc) <= now
            ):
                return None
            if current.get("startup_first_ready_at") is None:
                ready_utc = ready_at.astimezone(timezone.utc)
                verified_at = network_gate_passed_at(pod)
                if verified_at is not None:
                    verified_at = verified_at.astimezone(timezone.utc)
                    if verified_at > ready_utc:
                        # The check finishes before the workspace starts; a
                        # later finish is a clock this record cannot trust.
                        verified_at = None
                    else:
                        logger.info(
                            "Workspace Pod %s passed its network start-up check at %s",
                            pod_name,
                            verified_at.isoformat(),
                        )
                if not await record(
                    ReadyObservedAt(ready_utc, network_verified_at=verified_at)
                ):
                    return None
                current = await refresh()
                if current is None or current.get("startup_state") == "attention":
                    return None
        elif now > bounds.readiness_deadline_at:
            await record(
                StartupAttention(
                    "pull_deadline"
                    if verdict is not None
                    and verdict.failure_reason_code == "pull_deadline"
                    else "readiness_deadline"
                )
            )
            return None
        else:
            return None

        first_ready_at = current.get("startup_first_ready_at")
        ssh_deadline = (
            bounds.ssh_deadline_for_ready(
                first_ready_at, now=datetime.now(timezone.utc)
            )
            if first_ready_at is not None
            else None
        )
        if ssh_deadline is None:
            await record(StartupAttention("ssh_deadline"))
            return None
        if (
            pod.status.phase != "Running"
            or not pod.status.pod_ip
            or not pod.status.container_statuses
            or not all(status.ready for status in pod.status.container_statuses)
        ):
            return None

        key_path = resolve_ssh_key_path()
        try:
            fingerprint = workspace_private_key_fingerprint(key_path)
        except SSHPrivateKeyError as exc:
            raise WorkspaceSSHAuthenticationError(str(exc)) from exc

        async def check_current() -> None:
            if authority_check is not None:
                await authority_check()
            if await refresh() is None:
                raise _WorkspaceCreationAuthorityLost(
                    "container startup reservation authority revoked"
                )

        if (
            expected_pvc_name is _UNSPECIFIED_RESOURCE_BINDING
            or expected_seed_configmap is _UNSPECIFIED_RESOURCE_BINDING
        ):
            raise WorkspaceRuntimeAuthorityError(
                "container startup storage authority is incomplete"
            )
        await check_current()
        (
            _,
            expected_host_key_fingerprint,
            confirmed_uid,
        ) = await self._trusted_pod_ssh_identity(
            pod_name,
            pvc_name=expected_pvc_name,
            expected_owner=owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            expected_creation_generation=expected_creation_generation,
            expected_network_tier=expected_network_tier,
            expected_seed_configmap=expected_seed_configmap,
            **(
                {"retained_creation": retained_creation}
                if retained_creation is not None
                else {}
            ),
        )
        if confirmed_uid != expected_runtime_incarnation:
            raise WorkspaceRuntimeAuthorityError("workspace Pod UID changed")
        await check_current()
        remaining = (ssh_deadline - datetime.now(timezone.utc)).total_seconds()
        if remaining <= 0:
            await record(StartupAttention("ssh_deadline"))
            return None
        ready, attempts, last_error = await wait_for_agent_ssh(
            pod.status.pod_ip,
            30022,
            deadline_s=remaining,
            **(
                {"observation_check": observation_check}
                if observation_check is not None
                else {}
            ),
            connect_timeout_s=self._ssh_auth_connect_timeout,
            interval_s=self._ssh_auth_poll_interval,
            key_path=key_path,
            expected_host_key_fingerprint=expected_host_key_fingerprint,
            authority_check=check_current,
        )
        if not ready:
            if datetime.now(timezone.utc) > ssh_deadline:
                await record(StartupAttention("ssh_deadline"))
            return None
        confirmed = await self._bounded_kubernetes_call(
            self._core_api.read_namespaced_pod,
            name=pod_name,
            namespace=self._namespace,
        )
        self._require_workspace_pod_connection_identity(
            confirmed,
            owner=owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            expected_creation_generation=expected_creation_generation,
            expected_network_tier=expected_network_tier,
            expected_pvc_name=expected_pvc_name,
            expected_seed_configmap=expected_seed_configmap,
        )
        self._require_workspace_creation_reservation_annotation(
            confirmed, reservation_id=str(reservation["id"])
        )
        if (
            confirmed.status.phase != "Running"
            or confirmed.status.pod_ip != pod.status.pod_ip
            or not confirmed.status.container_statuses
            or not all(status.ready for status in confirmed.status.container_statuses)
        ):
            return None
        await check_current()
        logger.info(
            "Workspace SSH authenticated: %s @ %s:30022 (attempts=%d, key=%s)",
            pod_name,
            pod.status.pod_ip,
            attempts,
            fingerprint,
        )
        return pod.status.pod_ip

    async def _wait_for_ready(
        self,
        pod_name: str,
        timeout: int = 120,
        *,
        expected_owner: WorkspaceOwner | None = None,
        expected_runtime_incarnation: str | None = None,
        expected_creation_generation: str | None = None,
        expected_network_tier: str | None = None,
        expected_pvc_name: str | None | object = _UNSPECIFIED_RESOURCE_BINDING,
        expected_seed_configmap: str | None | object = (_UNSPECIFIED_RESOURCE_BINDING),
        expected_pod_name: str | None = None,
        expected_component: str | None = None,
        pull_image: str | None = None,
        pull_started_at: datetime | None = None,
        readiness_started_at: datetime | None = None,
        observation_check: SessionCreationObservationBudget | None = None,
        authority_check: Callable[[], Awaitable[None]] | None = None,
        startup_reservation: Mapping[str, Any] | None = None,
        retained_creation: SessionCreationCandidate | None = None,
        fail_on_exited_container: bool = False,
        stop_when_gone: bool = False,
    ) -> Optional[str]:
        """Poll until the pod is ready and accepts the configured SSH key.

        Returns:
            Pod IP after authenticated readiness, None on Kubernetes timeout
            and, with ``stop_when_gone``, as soon as there is no such Pod.

        Raises:
            WorkspaceSSHAuthenticationError: the pod is Kubernetes-ready but
                the configured private key is unusable or authentication does
                not succeed within its bounded readiness window.
            WorkspaceImagePullError: ``pull_image`` (a custom image) cannot be
                pulled: at once for an invalid reference, otherwise once the
                pull budget is spent. While it is still pulling, the wait
                extends up to that budget.
            WorkspaceContainerExitedError: only with
                ``fail_on_exited_container`` and only on the legacy
                (unmarked, gate-off) wait: the exact Pod's workspace container
                ran and stopped before the first Ready, so it can never become
                Ready. The version-1 observer never raises it.
            WorkspaceNetworkGateError: on the legacy wait, for every caller:
                the exact Pod stopped in its start-up check ``canary-wait``.
                The version-1 observer records it as start-up attention
                instead.
        """
        if (
            startup_reservation is not None
            and expected_owner is not None
            and expected_runtime_incarnation is not None
            and self._db is not None
        ):
            receipt = await self.get_current_workspace_creation_result(
                expected_owner, operation_kind="create"
            )
            if not isinstance(receipt, dict) or (
                str(receipt.get("id")) != str(startup_reservation.get("id"))
                or int(receipt.get("claim_token") or 0)
                != int(startup_reservation.get("claim_token") or 0)
            ):
                return None
            if (
                receipt.get("startup_protocol_version") == 1
                or startup_stage_activation_enabled()
            ):
                return await self._observe_container_startup_stage(
                    pod_name,
                    owner=expected_owner,
                    reservation=receipt,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                    expected_creation_generation=expected_creation_generation,
                    expected_network_tier=expected_network_tier,
                    expected_pvc_name=expected_pvc_name,
                    expected_seed_configmap=expected_seed_configmap,
                    timeout=timeout,
                    pull_image=pull_image,
                    observation_check=observation_check,
                    authority_check=authority_check,
                    **(
                        {"retained_creation": retained_creation}
                        if retained_creation is not None
                        else {}
                    ),
                )
        loop = asyncio.get_event_loop()
        elapsed = (
            max(0, (datetime.now(timezone.utc) - readiness_started_at).total_seconds())
            if readiness_started_at is not None
            else 0
        )
        physical_budget = (
            max(timeout, self._image_pull_timeout if pull_image is not None else 0)
            if readiness_started_at is not None
            else timeout
        )
        # Preserve a negative remainder: clamping it would renew the global
        # SSH cap on every discovery after the physical deadline expired.
        deadline = loop.time() + physical_budget - elapsed
        pull_remaining = self._image_pull_timeout
        if pull_started_at is not None:
            pull_remaining = max(
                0,
                pull_remaining
                - max(
                    0, (datetime.now(timezone.utc) - pull_started_at).total_seconds()
                ),
            )
        pull_deadline = loop.time() + pull_remaining if pull_image is not None else None
        pull_observation: Any = None

        # Even an expired resumed observation reads the exact Pod once, so
        # image-pull failure is diagnosed against its original physical clock.
        first_observation = readiness_started_at is not None
        while first_observation or loop.time() < deadline:
            first_observation = False
            if observation_check is not None:
                observation_check()
            if authority_check is not None:
                await authority_check()
            try:
                pod = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_pod,
                    name=pod_name,
                    namespace=self._namespace,
                )
                if expected_owner is not None:
                    if expected_runtime_incarnation is None:
                        raise WorkspaceRuntimeAuthorityError(
                            "workspace runtime incarnation is missing"
                        )
                    self._require_workspace_pod_connection_identity(
                        pod,
                        owner=expected_owner,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                        expected_creation_generation=expected_creation_generation,
                        expected_network_tier=expected_network_tier,
                        expected_pvc_name=expected_pvc_name,
                        expected_seed_configmap=expected_seed_configmap,
                        expected_pod_name=expected_pod_name,
                        expected_component=expected_component,
                    )
                if observation_check is not None:
                    # The first exact Pod read is still preparation. Start is
                    # one-shot, so later polls cannot renew this quantum.
                    observation_check.start()
                if pull_image is not None:
                    # Classified only after the identity fence above, so a pod
                    # that is not this runtime stays an authority error.
                    pull_observation = pod
                    verdict = classify_image_pull(
                        pod,
                        image=pull_image,
                        now=datetime.now(timezone.utc),
                        pull_timeout_seconds=self._image_pull_timeout,
                    )
                    if verdict.state == "failed":
                        raise WorkspaceImagePullError(verdict.message)
                    if verdict.state == "pulling" and pull_deadline is not None:
                        deadline = max(deadline, pull_deadline)
                gate_failure = network_gate_failure(pod)
                if gate_failure is not None:
                    # Whoever waits: the Pod stopped in its start-up check,
                    # before anything of the workspace ran, and can never
                    # become Ready. Its Pod is exact process zero, so its
                    # cleanup needs no SSH.
                    log_network_gate_failure(pod_name, gate_failure)
                    raise WorkspaceNetworkGateError(pod_name, gate_failure)
                if fail_on_exited_container and _pod_is_terminal_before_first_ready(
                    pod
                ):
                    # restartPolicy Never: this exact Pod (identity fenced
                    # above) ran its workspace container and stopped before
                    # its first Ready, so waiting longer cannot help.
                    raise _workspace_container_exited_error(pod)
                if pod.status.phase == "Running" and pod.status.pod_ip:
                    # Check container readiness
                    if pod.status.container_statuses and all(
                        cs.ready for cs in pod.status.container_statuses
                    ):
                        ssh_budget = self._ssh_auth_ready_timeout
                        if readiness_started_at is not None:
                            ready_at = self._background_ready_clock(
                                pod, readiness_started_at
                            )
                            ssh_budget = min(
                                self._ssh_auth_ready_timeout
                                - max(
                                    0,
                                    (
                                        datetime.now(timezone.utc) - ready_at
                                    ).total_seconds(),
                                ),
                                deadline + self._ssh_auth_ready_timeout - loop.time(),
                            )
                            if ssh_budget <= 0:
                                raise WorkspaceSSHAuthenticationError(
                                    "Workspace background SSH readiness budget expired"
                                )
                        key_path = resolve_ssh_key_path()
                        try:
                            fingerprint = workspace_private_key_fingerprint(key_path)
                        except SSHPrivateKeyError as exc:
                            raise WorkspaceSSHAuthenticationError(str(exc)) from exc

                        ready, attempts, last_error = await wait_for_agent_ssh(
                            pod.status.pod_ip,
                            30022,
                            deadline_s=ssh_budget,
                            **(
                                {"observation_check": observation_check}
                                if observation_check is not None
                                else {}
                            ),
                            connect_timeout_s=self._ssh_auth_connect_timeout,
                            interval_s=self._ssh_auth_poll_interval,
                            key_path=key_path,
                            **(
                                {"authority_check": authority_check}
                                if authority_check is not None
                                else {}
                            ),
                        )
                        if ready:
                            if expected_owner is not None:
                                confirmed = await self._bounded_kubernetes_call(
                                    self._core_api.read_namespaced_pod,
                                    name=pod_name,
                                    namespace=self._namespace,
                                )
                                self._require_workspace_pod_connection_identity(
                                    confirmed,
                                    owner=expected_owner,
                                    expected_runtime_incarnation=(
                                        expected_runtime_incarnation
                                    ),
                                    expected_creation_generation=(
                                        expected_creation_generation
                                    ),
                                    expected_network_tier=expected_network_tier,
                                    expected_pvc_name=expected_pvc_name,
                                    expected_seed_configmap=(expected_seed_configmap),
                                    expected_pod_name=expected_pod_name,
                                    expected_component=expected_component,
                                )
                            if authority_check is not None:
                                await authority_check()
                            logger.info(
                                "Workspace SSH authenticated: %s @ %s:30022 "
                                "(attempts=%d, key=%s)",
                                pod_name,
                                pod.status.pod_ip,
                                attempts,
                                fingerprint,
                            )
                            return pod.status.pod_ip
                        raise WorkspaceSSHAuthenticationError(
                            "Workspace pod became Kubernetes-ready but rejected "
                            f"the configured SSH key after {attempts} attempt(s) "
                            f"(key={fingerprint}): {last_error or 'authentication failed'}"
                        )
            except SessionWorkspaceObservationYielded:
                raise
            except WorkspaceSSHAuthenticationError:
                raise
            except WorkspaceRuntimeAuthorityError:
                raise
            except WorkspaceImagePullError:
                raise
            except WorkspaceContainerExitedError:
                raise
            except WorkspaceNetworkGateError:
                raise
            except Exception as error:
                if stop_when_gone and getattr(error, "status", None) == 404:
                    return None

            if readiness_started_at is not None and loop.time() >= deadline:
                break
            await asyncio.sleep(2)

        if (
            pull_image is not None
            and pull_deadline is not None
            and pull_observation is not None
            and loop.time() >= pull_deadline
        ):
            # The pull budget is spent, yet the pod's age (stamped by the API
            # server just before this wait began) can read a poll short of it.
            # Judge the last observation as out of budget so a pod stuck in
            # ImagePullBackOff fails instead of being reported "not ready yet".
            verdict = classify_image_pull(
                pull_observation,
                image=pull_image,
                now=datetime.now(timezone.utc),
                pull_timeout_seconds=0,
            )
            if verdict.state == "failed":
                raise WorkspaceImagePullError(verdict.message)
        return None

    async def _trusted_pod_ssh_identity(
        self,
        pod_name: str,
        *,
        pvc_name: str | None = None,
        expected_owner: WorkspaceOwner | None = None,
        expected_runtime_incarnation: str | None = None,
        expected_creation_generation: str | None = None,
        expected_network_tier: str | None = None,
        expected_seed_configmap: str | None | object = (_UNSPECIFIED_RESOURCE_BINDING),
        expected_pvc_uid: str | None = None,
        expected_pvc_storage_class: str | None = None,
        expected_provision_attempt: str | None = None,
        expected_runtime_generation: str | None = None,
        expected_seed_configmap_uid: str | None = None,
        expected_service_uid: str | None = None,
        expected_retained_pvc_uid: str | None = None,
        expected_retained_service_uid: str | None = None,
        expected_pod_name: str | None = None,
        expected_component: str | None = None,
        retained_creation: SessionCreationCandidate | None = None,
    ) -> tuple[str, str, str]:
        """Read backing identity, host key, and Pod UID from the control plane."""

        if self._core_api is None or k8s_stream is None:
            raise RuntimeError("Kubernetes exec transport is unavailable")
        pinned_attempt = expected_provision_attempt is not None
        if pinned_attempt != (expected_runtime_generation is not None) or (
            not pinned_attempt
            and any(
                value is not None
                for value in (
                    expected_seed_configmap_uid,
                    expected_service_uid,
                    expected_retained_pvc_uid,
                    expected_retained_service_uid,
                )
            )
        ):
            raise WorkspaceRuntimeAuthorityError(
                "workspace provision attestation authority is incomplete"
            )
        if pinned_attempt:
            if expected_owner is None or expected_runtime_incarnation is None:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace provision attestation owner is incomplete"
                )
            if expected_seed_configmap is _UNSPECIFIED_RESOURCE_BINDING or not (
                expected_seed_configmap is None
                or isinstance(expected_seed_configmap, str)
                and bool(expected_seed_configmap)
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace provision ConfigMap authority is incomplete"
                )
            if (
                (pvc_name is None) != (expected_pvc_uid is None)
                or (pvc_name is None) != (expected_service_uid is None)
                or (expected_seed_configmap is None)
                != (expected_seed_configmap_uid is None)
                or pvc_name is None
                and (
                    expected_retained_pvc_uid is not None
                    or expected_retained_service_uid is not None
                )
            ):
                raise WorkspaceRuntimeAuthorityError(
                    "workspace provision resource UID authority is incomplete"
                )
            try:
                expected_provision_attempt = _canonical_runtime_uuid(
                    expected_provision_attempt,
                    label="workspace provision attempt",
                )
                expected_runtime_generation = _canonical_runtime_uuid(
                    expected_runtime_generation,
                    label="workspace provision runtime generation",
                )
                expected_runtime_incarnation = _canonical_runtime_uuid(
                    expected_runtime_incarnation,
                    label="workspace provision Pod UID",
                )
                for label, value in (
                    ("workspace provision PVC UID", expected_pvc_uid),
                    (
                        "workspace provision seed ConfigMap UID",
                        expected_seed_configmap_uid,
                    ),
                    ("workspace provision Service UID", expected_service_uid),
                    ("retained workspace PVC UID", expected_retained_pvc_uid),
                    (
                        "retained workspace Service UID",
                        expected_retained_service_uid,
                    ),
                ):
                    if value is not None:
                        _canonical_runtime_uuid(value, label=label)
            except ValueError as exc:
                raise WorkspaceRuntimeAuthorityError(str(exc)) from exc
        if retained_creation is not None and (
            retained_creation.route != "retained_create"
            or pinned_attempt
            or expected_owner is None
            or expected_owner.kind != "session"
            or retained_creation.thread_id != expected_owner.id
            or retained_creation.namespace != self._namespace
            or expected_runtime_incarnation != retained_creation.pod_uid
            or expected_creation_generation != retained_creation.runtime_generation
            # Without a volume, and so without a Service, only a Session that
            # was never ready is here.
            or (not pvc_name) != (retained_creation.pvc_uid is None)
            or (not pvc_name) != (retained_creation.service_uid is None)
            or expected_pvc_uid not in (None, retained_creation.pvc_uid)
            or expected_seed_configmap is _UNSPECIFIED_RESOURCE_BINDING
            or (expected_seed_configmap is None)
            != (retained_creation.seed_configmap_uid is None)
        ):
            raise WorkspaceRuntimeAuthorityError(
                "retained workspace attestation authority is incomplete"
            )
        pod = await self._bounded_kubernetes_call(
            self._core_api.read_namespaced_pod,
            name=pod_name,
            namespace=self._namespace,
        )
        if expected_owner is not None:
            if expected_runtime_incarnation is None:
                raise WorkspaceRuntimeAuthorityError(
                    "workspace runtime incarnation is missing"
                )
            runtime_incarnation = self._require_workspace_pod_connection_identity(
                pod,
                owner=expected_owner,
                expected_runtime_incarnation=expected_runtime_incarnation,
                expected_creation_generation=expected_creation_generation,
                expected_network_tier=expected_network_tier,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=expected_seed_configmap,
                expected_pod_name=expected_pod_name,
                expected_component=expected_component,
            )
            if pinned_attempt and (
                self._require_pinned_workspace_resource_identity(
                    pod,
                    resource="pod",
                    owner=expected_owner,
                    expected_name=pod_name,
                    expected_runtime_generation=str(expected_runtime_generation),
                    expected_attempt_id=str(expected_provision_attempt),
                )
                != runtime_incarnation
            ):
                raise WorkspaceRuntimeAuthorityError("workspace Pod UID changed")
        else:
            runtime_incarnation = str(getattr(pod.metadata, "uid", "") or "")
        if not runtime_incarnation:
            raise RuntimeError("workspace pod has no Kubernetes UID")
        trusted_seed_uid: str | None = None
        seed_configmap = None
        if expected_owner is not None:
            seed_configmap = self._require_stateless_pod_storage_binding(
                pod,
                owner=expected_owner,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=expected_seed_configmap,
                expected_pod_name=expected_pod_name,
            )
            if seed_configmap is not None:
                seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_configmap,
                    namespace=self._namespace,
                )
                trusted_seed_uid = (
                    self._require_pinned_workspace_resource_identity(
                        seed,
                        resource="seed_configmap",
                        owner=expected_owner,
                        expected_name=seed_configmap,
                        expected_runtime_generation=str(expected_runtime_generation),
                        expected_attempt_id=str(expected_provision_attempt),
                    )
                    if pinned_attempt
                    else self._require_stateless_seed_configmap_identity(
                        seed,
                        owner=expected_owner,
                        generation=expected_creation_generation,
                        pod_name=pod_name,
                        creation_reservation_id=(
                            retained_creation.source_id
                            if retained_creation is not None
                            else None
                        ),
                    )
                )
                if pinned_attempt and (
                    expected_seed_configmap_uid is None
                    or trusted_seed_uid != expected_seed_configmap_uid
                ):
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace seed ConfigMap UID changed"
                    )
                if retained_creation is not None:
                    if (
                        trusted_seed_uid != retained_creation.seed_configmap_uid
                        or self._exact_seed_configmap_pod_owner_reference(
                            seed,
                            pod_name=pod_name,
                            runtime_incarnation=runtime_incarnation,
                        )
                        is None
                    ):
                        raise WorkspaceRuntimeAuthorityError(
                            "retained workspace seed identity changed"
                        )
                else:
                    self._require_seed_configmap_pod_owner_reference(
                        seed,
                        pod_name=pod_name,
                        runtime_incarnation=runtime_incarnation,
                    )
        backing_kind = "pod"
        backing_uid = runtime_incarnation
        trusted_claim_uid: str | None = None
        trusted_service_uid: str | None = None
        if pvc_name:
            claim = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_persistent_volume_claim,
                name=pvc_name,
                namespace=self._namespace,
            )
            backing_kind = "pvc"
            if expected_owner is not None:
                trusted_claim_uid = (
                    self._require_pinned_workspace_resource_identity(
                        claim,
                        resource="pvc",
                        owner=expected_owner,
                        expected_name=pvc_name,
                        expected_runtime_generation=str(expected_runtime_generation),
                        expected_attempt_id=str(expected_provision_attempt),
                        retained_uid=expected_retained_pvc_uid,
                    )
                    if pinned_attempt
                    else self._require_stateless_pvc_identity(
                        claim,
                        owner=expected_owner,
                        pvc_name=pvc_name,
                        expected_storage_class=expected_pvc_storage_class,
                    )
                )
                if (
                    expected_pvc_uid is not None
                    and trusted_claim_uid != expected_pvc_uid
                ):
                    raise WorkspaceRuntimeAuthorityError("workspace PVC UID changed")
                if (
                    retained_creation is not None
                    and trusted_claim_uid != retained_creation.pvc_uid
                ):
                    raise WorkspaceRuntimeAuthorityError(
                        "retained workspace PVC UID changed"
                    )
                backing_uid = trusted_claim_uid
            else:
                backing_uid = str(getattr(claim.metadata, "uid", "") or "")
            if expected_owner is not None:
                service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=expected_owner.pod_name,
                    namespace=self._namespace,
                )
                trusted_service_uid = (
                    self._require_pinned_workspace_resource_identity(
                        service,
                        resource="service",
                        owner=expected_owner,
                        expected_name=expected_owner.pod_name,
                        expected_runtime_generation=str(expected_runtime_generation),
                        expected_attempt_id=str(expected_provision_attempt),
                        retained_uid=expected_retained_service_uid,
                    )
                    if pinned_attempt
                    else self._require_stateless_service_identity(
                        service,
                        owner=expected_owner,
                    )
                )
                if pinned_attempt and (
                    expected_service_uid is None
                    or trusted_service_uid != expected_service_uid
                ):
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace Service UID changed"
                    )
                if (
                    retained_creation is not None
                    and trusted_service_uid != retained_creation.service_uid
                ):
                    raise WorkspaceRuntimeAuthorityError(
                        "retained workspace Service UID changed"
                    )
        if not backing_uid:
            raise RuntimeError("workspace pod has no Kubernetes UID")
        output = await self._bounded_kubernetes_call(
            _isolated_pod_exec,
            pod_name,
            self._namespace,
            # As root, and exec searches the image's PATH, which starts with
            # the agent's own folder: only the image's program may answer.
            command=[
                "/usr/bin/ssh-keygen",
                "-lf",
                "/var/lib/srw-system/ssh/ssh_host_ed25519_key.pub",
                "-E",
                "sha256",
            ],
            stderr=True,
            stdin=False,
            stdout=True,
            tty=False,
            _request_timeout=10,
        )
        fields = str(output).strip().split()
        fingerprint = next(
            (field for field in fields if field.startswith("SHA256:")), None
        )
        if not fingerprint:
            raise RuntimeError("workspace host-key fingerprint was not reported")
        if expected_owner is not None:
            confirmed = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=pod_name,
                namespace=self._namespace,
            )
            self._require_workspace_pod_connection_identity(
                confirmed,
                owner=expected_owner,
                expected_runtime_incarnation=runtime_incarnation,
                expected_creation_generation=expected_creation_generation,
                expected_network_tier=expected_network_tier,
                expected_pvc_name=pvc_name,
                expected_seed_configmap=expected_seed_configmap,
                expected_pod_name=expected_pod_name,
                expected_component=expected_component,
            )
            if pinned_attempt and (
                self._require_pinned_workspace_resource_identity(
                    confirmed,
                    resource="pod",
                    owner=expected_owner,
                    expected_name=pod_name,
                    expected_runtime_generation=str(expected_runtime_generation),
                    expected_attempt_id=str(expected_provision_attempt),
                )
                != runtime_incarnation
            ):
                raise WorkspaceRuntimeAuthorityError("workspace Pod UID changed")
            if pvc_name:
                confirmed_claim = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_persistent_volume_claim,
                    name=pvc_name,
                    namespace=self._namespace,
                )
                confirmed_claim_uid = (
                    self._require_pinned_workspace_resource_identity(
                        confirmed_claim,
                        resource="pvc",
                        owner=expected_owner,
                        expected_name=pvc_name,
                        expected_runtime_generation=str(expected_runtime_generation),
                        expected_attempt_id=str(expected_provision_attempt),
                        retained_uid=expected_retained_pvc_uid,
                    )
                    if pinned_attempt
                    else self._require_stateless_pvc_identity(
                        confirmed_claim,
                        owner=expected_owner,
                        pvc_name=pvc_name,
                        expected_storage_class=expected_pvc_storage_class,
                    )
                )
                if confirmed_claim_uid != trusted_claim_uid:
                    raise WorkspaceRuntimeAuthorityError("workspace PVC UID changed")
                confirmed_service = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_service,
                    name=expected_owner.pod_name,
                    namespace=self._namespace,
                )
                confirmed_service_uid = (
                    self._require_pinned_workspace_resource_identity(
                        confirmed_service,
                        resource="service",
                        owner=expected_owner,
                        expected_name=expected_owner.pod_name,
                        expected_runtime_generation=str(expected_runtime_generation),
                        expected_attempt_id=str(expected_provision_attempt),
                        retained_uid=expected_retained_service_uid,
                    )
                    if pinned_attempt
                    else self._require_stateless_service_identity(
                        confirmed_service,
                        owner=expected_owner,
                    )
                )
                if confirmed_service_uid != trusted_service_uid:
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace Service UID changed"
                    )
            if seed_configmap is not None:
                confirmed_seed = await self._bounded_kubernetes_call(
                    self._core_api.read_namespaced_config_map,
                    name=seed_configmap,
                    namespace=self._namespace,
                )
                confirmed_seed_uid = (
                    self._require_pinned_workspace_resource_identity(
                        confirmed_seed,
                        resource="seed_configmap",
                        owner=expected_owner,
                        expected_name=seed_configmap,
                        expected_runtime_generation=str(expected_runtime_generation),
                        expected_attempt_id=str(expected_provision_attempt),
                    )
                    if pinned_attempt
                    else self._require_stateless_seed_configmap_identity(
                        confirmed_seed,
                        owner=expected_owner,
                        generation=expected_creation_generation,
                        pod_name=pod_name,
                        creation_reservation_id=(
                            retained_creation.source_id
                            if retained_creation is not None
                            else None
                        ),
                    )
                )
                if confirmed_seed_uid != trusted_seed_uid:
                    raise WorkspaceRuntimeAuthorityError(
                        "workspace seed ConfigMap UID changed"
                    )
                if retained_creation is not None:
                    if (
                        confirmed_seed_uid != retained_creation.seed_configmap_uid
                        or self._exact_seed_configmap_pod_owner_reference(
                            confirmed_seed,
                            pod_name=pod_name,
                            runtime_incarnation=runtime_incarnation,
                        )
                        is None
                    ):
                        raise WorkspaceRuntimeAuthorityError(
                            "retained workspace seed identity changed"
                        )
                else:
                    self._require_seed_configmap_pod_owner_reference(
                        confirmed_seed,
                        pod_name=pod_name,
                        runtime_incarnation=runtime_incarnation,
                    )
        return (
            f"k8s-{backing_kind}:{self._namespace}:{backing_uid}",
            fingerprint,
            runtime_incarnation,
        )

    async def _record_creation_diagnostic(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        exc: BaseException,
        *,
        strict_stateless: bool,
    ) -> None:
        """Give a Job its pull, exit, start-up check or admission error; never a
        lifecycle projection.

        Only ``error`` is written, and only while this reservation is current.
        Sessions log only (A1 refinement 1), and strict stateless creations
        keep their ambiguity rules. Best effort: it runs inside the creation's
        failure handler, so it never raises there.
        """
        if owner.kind != "job" or strict_stateless:
            return
        message = (
            str(exc)
            if isinstance(
                exc,
                (
                    WorkspaceImagePullError,
                    WorkspaceContainerExitedError,
                    WorkspaceNetworkGateError,
                ),
            )
            else pod_admission_rejection(exc)
        )
        if message is None:
            return
        try:
            current = await self._workspace_creation_reservation_is_current(
                owner, reservation, scope="workspace_container"
            )
        except Exception:
            logger.exception(
                "Could not record the workspace creation error for %s %s",
                owner.kind,
                owner.id,
            )
            return
        if current:
            await self._set_context(owner, {"error": message})

    async def _retire_refused_memory_growth(
        self, owner: WorkspaceOwner, exc: BaseException
    ) -> None:
        """A cluster that refuses the larger limit gets the frozen one next time.

        The refused Pod stored nothing. Marking the growth refused makes the
        next creation use the Job's frozen limit, and a later memory kill's
        hold point to a new job instead of promising more. Best effort.
        """
        try:
            growth = await resolve_memory_growth(self._db, owner.kind, owner.id)
            if growth is None:
                return
            await self._set_context(
                owner,
                {
                    "memory_growth": {
                        **growth,
                        "refused_at": datetime.now(timezone.utc).isoformat(),
                        "refusal": (pod_admission_rejection(exc) or str(exc))[:300],
                    }
                },
            )
        except Exception:
            logger.exception(
                "Could not retire the refused memory growth of %s %s",
                owner.kind,
                owner.id,
            )

    async def _record_refused_pod_create(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        exc: BaseException,
    ) -> bool:
        """End the wait for a late Pod create once the cluster refused it.

        A 403/422 Status answer means the create stored nothing, so cleanup
        need not wait out the ambiguity window; the refusal and the cluster's
        own reason are recorded on the Pod effect. True only when the refusal
        was recorded (as ``pod.refused``). Best effort: it runs inside the
        creation's failure handler, so it never raises there.
        """
        status = definite_admission_refusal_status(exc)
        if status is not None and owner.kind == "job":
            await self._retire_refused_memory_growth(owner, exc)
        record = getattr(
            type(self._db), "record_refused_workspace_creation_pod_effect", None
        )
        if status is None or not callable(record):
            return False
        try:
            recorded = await record(
                self._db,
                owner.id,
                owner_kind=("thread" if owner.kind == "session" else "job"),
                scope="workspace_container",
                reservation_generation=int(reservation["reservation_generation"]),
                claimant=str(reservation["claimed_by"]),
                claim_token=int(reservation["claim_token"]),
                refused_status=status,
                refused_reason=admission_refusal_reason(exc),
            )
        except Exception:
            logger.exception(
                "Could not record the refused workspace Pod for %s %s",
                owner.kind,
                owner.id,
            )
            return False
        return recorded is True

    async def _settle_failed_job_creation(
        self,
        owner: WorkspaceOwner,
        reservation: dict[str, Any],
        exc: BaseException,
        *,
        strict_stateless: bool,
        fresh_storage: bool,
    ) -> bool:
        """Settle a pull-failed Job's reservation on its never-started Pod.

        The dispatcher fails the Job once this creation returns False. If the
        reservation were still open, that terminal transition would cancel it
        *and* admit a cleanup intent for the same runtime, and the two refuse
        each other forever: a cancelled reservation is handed to cleanup only
        while no cleanup intent is open, and the intent captures resources only
        once the reservation is handed off. The Pod, its Service, its PVC and
        its finalizer would stay, and the Job could not be deleted.

        The reservation stays open on failure because a failed response is
        normally ambiguous. Here it is not: the waiter just observed the exact
        Pod, and its UID is already bound in the Job's context. So settle the
        generation on that exact runtime, as the not-ready-timeout path already
        does, while this creation still holds the owner/scope mutation guard and
        the reservation. The Job's terminal transition then admits an ordinary
        terminal cleanup, which retires the Pod through the finalizer protocol
        (UID-preconditioned delete, every container observed terminated,
        process-zero receipt, finalizer release) and reclaims its PVC and
        Service.

        Only a fresh ``create`` whose volume was made by this same attempt (or
        an emptyDir workspace) is settled, and only on a Pod that never started
        a container. That terminal reclaim deletes the volume, so a restore,
        reattach or recreate over a kept claim, which may hold user data that
        still needs its archive, keeps today's data-preserving behaviour, as
        does any other failure. Best effort and never raises: it runs inside
        the creation's failure handler, which returns False either way.
        """

        if (
            owner.kind != "job"
            or strict_stateless
            or not isinstance(exc, WorkspaceImagePullError)
            or str(reservation.get("operation_kind") or "") != "create"
            or fresh_storage is not True
        ):
            return False
        settle = getattr(
            type(self._db),
            "settle_managed_repository_workspace_creation_reservation",
            None,
        )
        if not callable(settle):
            return False
        try:
            # The reservation row may carry the UID as a uuid.UUID.
            runtime = _canonical_runtime_uuid(
                str(reservation.get("runtime_incarnation") or ""),
                label="failed workspace creation runtime",
            )
            if not await self._workspace_creation_reservation_is_current(
                owner, reservation, scope="workspace_container"
            ):
                return False
            pod = await self._bounded_kubernetes_call(
                self._core_api.read_namespaced_pod,
                name=owner.pod_name,
                namespace=self._namespace,
            )
            if (
                self._require_workspace_pod_owner(
                    pod, owner=owner, allow_owner_unlabeled=False
                )
                != runtime
            ):
                return False
            self._require_workspace_creation_reservation_annotation(
                pod, reservation_id=str(reservation["id"])
            )
            if not _pod_never_started_a_container(pod):
                logger.warning(
                    "Leaving the pull-failed workspace creation open: Pod %s "
                    "may have run a container (%s %s)",
                    owner.pod_name,
                    owner.kind,
                    owner.id,
                )
                return False
            settled = bool(
                await settle(
                    self._db,
                    owner.id,
                    owner_kind="job",
                    scope="workspace_container",
                    reservation_generation=int(reservation["reservation_generation"]),
                    claimant=str(reservation["claimed_by"]),
                    claim_token=int(reservation["claim_token"]),
                    runtime_incarnation=runtime,
                )
            )
        except Exception:
            logger.exception(
                "Could not settle the pull-failed workspace creation for %s %s",
                owner.kind,
                owner.id,
            )
            return False
        if settled:
            logger.info(
                "Settled the pull-failed workspace creation on never-started "
                "Pod %s; the Job's terminal cleanup retires it (%s %s)",
                owner.pod_name,
                owner.kind,
                owner.id,
            )
        return settled

    @staticmethod
    def _fresh_job_pod_leftovers(
        owner: WorkspaceOwner, reservation: Mapping[str, Any]
    ) -> dict[str, Any]:
        """``_set_context`` keywords for a write of a creation's record.

        A Job Pod made by a `create` is new and empty: its record drops the
        restore marker and its time left by the retired runtime. A restore
        keeps its marker, and a Session's record is not touched. Empty when
        there is nothing to drop, so the other writes call ``_set_context``
        exactly as before.
        """
        if owner.kind == "job" and reservation.get("operation_kind") == "create":
            return {"remove_keys": _FRESH_JOB_WORKSPACE_LEFTOVER_KEYS}
        return {}

    async def _set_context(
        self,
        owner: WorkspaceOwner,
        updates: dict,
        *,
        remove_keys: tuple[str, ...] = (),
    ) -> bool:
        """Atomically merge updates into the workspace context for a job or session.

        ``remove_keys`` (a job's only) are removed from the merged record in
        the same write.
        """
        if not self._db:
            return False

        try:
            if owner.kind == "job":
                return bool(
                    await self._db.merge_workspace_container_context(
                        owner.id,
                        updates,
                        **({"remove_keys": remove_keys} if remove_keys else {}),
                    )
                )
            return bool(
                await self._db.merge_thread_workspace_context(owner.id, updates)
            )
        except Exception:
            logger.exception(
                "Failed to update workspace container context for %s %s",
                owner.kind,
                owner.id,
            )
            return False


# Module-level singleton
container_provisioner = ContainerProvisioner()
