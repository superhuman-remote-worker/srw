"""Short PostgreSQL transactions for durable VM workspace recovery."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Mapping
from uuid import UUID, uuid4, uuid5, NAMESPACE_URL

import asyncpg

from orchestrator.services.vm_workspace_recovery_telemetry import (
    VMWorkspaceRecoveryTelemetry,
    workspace_recovery_telemetry,
)
from shared.pinned_vm_creation_retirement import RESERVATION_UNKNOWN
from shared.vm_resource_admission import ResourceAdmissionError
from shared.vm_provisioning_phases import rebind_recovered_provisioning
from shared.worker_queue import (
    get_worker_attempt_disposition,
    park_worker_batch_for_workspace_recovery,
    record_worker_bundle_authorized,
    release_worker_batch_from_workspace_recovery,
)
from shared.workspace_recovery import (
    RecoveryAttemptDisposition,
    WorkspaceRecoveryCode,
    WorkspaceRecoveryDisposition,
)


logger = logging.getLogger(__name__)


def _json(value: Any) -> Any:
    if isinstance(value, str):
        return json.loads(value)
    return value


def _job_workspace_owner(job_id: UUID, job: Any) -> tuple[UUID, bool]:
    """Resolve the supported direct-parent contract without guessing malformed flags."""
    if job is None:
        return job_id, True
    context = _json(job["context"]) if job["context"] is not None else {}
    if not isinstance(context, dict):
        return job_id, True
    inherits = context.get("inherits_parent_workspace", False)
    if inherits is False:
        return job_id, False
    parent_id = job["parent_job_id"]
    if (inherits is True or inherits == "true") and parent_id is not None:
        return parent_id, False
    # Conservatively contain the possible parent workspace as attention-only.
    return parent_id or job_id, True


def _participant_continuation_safe(participant: Mapping[str, Any]) -> bool:
    if (
        participant.get("checkpoint_id") is not None
        and participant.get("checkpoint_namespace") is not None
    ):
        return True
    reference = _json(participant.get("prior_control_reference"))
    if not isinstance(reference, Mapping):
        return False
    if reference.get("never_started") is True:
        return True
    attempt = reference.get("attempt")
    return bool(
        isinstance(attempt, Mapping) and attempt.get("bundle_authorized_at") is None
    )


def _required_text(value: object) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _canonical_hex_identity(value: object, *, reject_zero: bool = False) -> bool:
    if (
        not isinstance(value, str)
        or len(value) != 32
        or value != value.lower()
        or any(character not in "0123456789abcdef" for character in value)
    ):
        return False
    if reject_zero and value == "0" * 32:
        return False
    return True


def _valid_successor_guest_attestation(successor: Mapping[str, Any]) -> bool:
    try:
        boot_id = str(UUID(str(successor.get("guest_boot_id"))))
    except (TypeError, ValueError, AttributeError):
        return False
    machine_id = successor.get("guest_machine_id")
    registration_id = successor.get("ssh_registration_id")
    network = successor.get("guest_network")
    if (
        boot_id != successor.get("guest_boot_id")
        or not _canonical_hex_identity(machine_id, reject_zero=True)
        or not _canonical_hex_identity(registration_id)
        or not isinstance(network, Mapping)
        or "registration_id" in network
        or not _required_text(network.get("challenge"))
        or network.get("boot_id") != boot_id
        or network.get("machine_id") != machine_id
    ):
        return False
    interfaces = network.get("interfaces")
    routes = network.get("routes")
    default_route = network.get("default_route")
    expected_mac = successor.get("interface_mac")
    netplan = network.get("netplan_sha256")
    networkd = network.get("networkd_sha256")
    if (
        not _required_text(expected_mac)
        or not isinstance(interfaces, list)
        or not interfaces
        or not any(
            isinstance(interface, Mapping)
            and interface.get("mac") == expected_mac
            and _required_text(interface.get("address"))
            for interface in interfaces
        )
        or not _required_text(network.get("address"))
        or not isinstance(routes, list)
        or not routes
        or not isinstance(default_route, Mapping)
        or default_route.get("dst") not in {"default", "0.0.0.0/0", "::/0"}
        or not _required_text(network.get("dns"))
        or not isinstance(netplan, Mapping)
        or not isinstance(networkd, Mapping)
        or not (netplan or networkd)
        or not _required_text(network.get("cloud_init_instance_id"))
        or not _required_text(network.get("cloud_init_cache_identity"))
        or network.get("cloud_init_cache_cleaned") is not False
    ):
        return False
    return all(
        _required_text(path) and _required_text(digest)
        for mapping in (netplan, networkd)
        for path, digest in mapping.items()
    )


def _stable_guest_network_key(successor: Mapping[str, Any]) -> str:
    network = successor.get("guest_network")
    if not isinstance(network, Mapping):
        return ""
    stable = {
        str(key): value
        for key, value in network.items()
        if key not in {"challenge", "registration_id"}
    }
    return json.dumps(stable, sort_keys=True, separators=(",", ":"), default=str)


def _valid_stop_container_evidence(evidence: Mapping[str, Any]) -> bool:
    containers = evidence.get("containers")
    declared = evidence.get("declared_containers")
    terminal = evidence.get("pod_terminal")
    if (
        not isinstance(containers, list)
        or not containers
        or not isinstance(declared, Mapping)
        or set(declared) != {"regular", "init"}
        or not isinstance(terminal, Mapping)
        or terminal.get("phase") not in {"Succeeded", "Failed"}
        or terminal.get("restart_policy") != "Never"
    ):
        return False
    expected: set[tuple[str, str]] = set()
    all_names: set[str] = set()
    for kind in ("regular", "init"):
        names = declared.get(kind)
        if not isinstance(names, list) or any(
            not _required_text(name) for name in names
        ):
            return False
        if len(set(names)) != len(names) or all_names.intersection(names):
            return False
        all_names.update(names)
        expected.update((kind, str(name)) for name in names)
    if ("regular", "compute") not in expected or len(containers) != len(expected):
        return False
    observed: set[tuple[str, str]] = set()
    compute_id = None
    for item in containers:
        if not isinstance(item, Mapping):
            return False
        name = item.get("name")
        kind = item.get("kind")
        container_id = item.get("container_id")
        terminated_container_id = item.get("terminated_container_id")
        restart_count = item.get("restart_count")
        finished_at = item.get("finished_at")
        reason = item.get("reason")
        identity = (str(kind), str(name))
        if (
            kind not in {"regular", "init"}
            or not _required_text(name)
            or identity in observed
            or identity not in expected
            or not _required_text(container_id)
            or not _required_text(terminated_container_id)
            or terminated_container_id != container_id
            or type(restart_count) is not int
            or restart_count != 0
            or item.get("state") != "terminated"
            or item.get("last_state") is not None
            or not _required_text(finished_at)
            or not _required_text(reason)
            or reason == "ContainerStatusUnknown"
        ):
            return False
        try:
            finished = datetime.fromisoformat(str(finished_at).replace("Z", "+00:00"))
        except ValueError:
            return False
        if finished.tzinfo is None:
            return False
        observed.add(identity)
        if identity == ("regular", "compute"):
            compute_id = container_id
    return observed == expected and evidence.get("container_id") == compute_id


def _observation_authority_error(
    operation: Mapping[str, Any], observation: object
) -> str | None:
    if not isinstance(observation, Mapping):
        return "attestation_missing"
    for key in (
        "owner_kind",
        "owner_id",
        "provision_generation",
        "vm_uid",
        "root_pvc_uid",
    ):
        if str(observation.get(key) or "") != str(operation.get(key) or ""):
            return f"attestation_{key}_mismatch"
    if observation.get("ambiguous") is not False:
        return "attestation_ambiguous"
    prior_runtime = observation.get("prior_runtime")
    if prior_runtime not in {"stopped", "same_runtime"}:
        return "prior_runtime_not_fenced"
    if observation.get("ready") is not True:
        return "successor_not_ready"
    if observation.get("authenticated") is not True:
        return "successor_not_authenticated"
    if observation.get("continuation") not in {"safe", "not_started"}:
        return "continuation_not_safe"
    if observation.get("remote_operations") != "settled":
        return "remote_operations_unsettled"
    successor = observation.get("successor")
    if not isinstance(successor, Mapping):
        return "successor_authority_missing"
    for key in (
        "vmi_uid",
        "launcher_uid",
        "node_uid",
        "pod_ip",
        "ssh_registration_id",
        "guest_boot_id",
        "guest_machine_id",
        "interface_mac",
    ):
        if not _required_text(successor.get(key)):
            return f"successor_{key}_missing"
    for key in ("vmi_uid", "launcher_uid"):
        try:
            UUID(str(successor[key]))
        except (TypeError, ValueError, AttributeError):
            return f"successor_{key}_malformed"
    if not _valid_successor_guest_attestation(successor):
        return "successor_guest_attestation_malformed"
    replacing = str(successor["launcher_uid"]) != str(
        operation.get("prior_launcher_uid") or ""
    )
    if replacing:
        if prior_runtime != "stopped":
            return "replacement_prior_runtime_not_stopped"
        if not _required_text(observation.get("stop_receipt_digest")):
            return "replacement_stop_receipt_missing"
    return None


def _attestation_authority_key(observation: Mapping[str, Any]) -> tuple[str, ...]:
    successor = observation["successor"]
    assert isinstance(successor, Mapping)
    return tuple(
        str(value or "")
        for value in (
            observation.get("owner_kind"),
            observation.get("owner_id"),
            observation.get("provision_generation"),
            observation.get("vm_uid"),
            observation.get("root_pvc_uid"),
            observation.get("prior_runtime"),
            observation.get("stop_receipt_digest"),
            successor.get("vmi_uid"),
            successor.get("launcher_uid"),
            successor.get("node_uid"),
            successor.get("pod_ip"),
            successor.get("guest_boot_id"),
            successor.get("guest_machine_id"),
            _stable_guest_network_key(successor),
        )
    )


def _attestation_error_code(error: str) -> WorkspaceRecoveryCode:
    if error.startswith(("prior_runtime", "replacement_")):
        return WorkspaceRecoveryCode.PRIOR_RUNTIME_UNFENCED
    if error.startswith(("continuation_", "remote_operations_")):
        return WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
    if error.startswith("successor_not_"):
        return WorkspaceRecoveryCode.RUNTIME_NOT_READY
    return WorkspaceRecoveryCode.IDENTITY_CONFLICT


@dataclass(frozen=True, slots=True)
class RecoveryClaim:
    operation_id: UUID
    version: int
    claim_token: int
    deadline_at: datetime
    remaining_seconds: float
    captured_identity: Mapping[str, Any]
    attempt: int = 1
    global_slot: int | None = None
    node_key: str | None = None


# A lifecycle clean-up may take the VM of a Job that waits or has ended, and
# its disk only once the Job has ended.
_ENDED_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
_REAPABLE_JOB_STATUSES = _ENDED_JOB_STATUSES | {
    "paused",
    "pending_review",
    "reviewing",
    "waiting_for_reply",
}
# No agent works on it. A person can delete such a Job without cancelling it first.
WAITING_JOB_STATUSES = frozenset(
    {"created", "paused", "pending_review", "reviewing", "waiting_for_reply"}
)
#: None of this Job's VMs was ever charged, for a SELECT from ``jobs``. Its records
#: say so, not the setting. A creation that is still on its way to a charge, and
#: the disk of a workspace of its own, count as one.
JOB_WITHOUT_CHARGE_SQL = """(
    NOT EXISTS(SELECT 1 FROM vm_job_creation_owners o WHERE o.job_id=jobs.id)
    AND NOT EXISTS(SELECT 1 FROM vm_creation_retries r WHERE r.job_id=jobs.id)
    AND NOT COALESCE(jobs.context,'{}'::jsonb)
        ?| ARRAY['_vm_creation_pending','_vm_job_retained_resume']
    AND COALESCE(jobs.context #>> '{vm,creation_request_id}',
                 jobs.context #>> '{last_vm,creation_request_id}',
                 jobs.context #>> '{vm,workspace_storage}',
                 jobs.context #>> '{last_vm,workspace_storage}') IS NULL)"""
#: A pinned agent works on the Job, for a SELECT from ``jobs``. One that died keeps
#: its row for days, with the Job in it.
_AGENT_WORKS_SQL = (
    "EXISTS(SELECT 1 FROM agents a WHERE a.current_job_id={0}.id "
    "AND a.status NOT IN ('offline','failed'))"
)
AGENT_WORKS_SQL = _AGENT_WORKS_SQL.format("jobs")
_VM_NAME_SQL = (
    "COALESCE({0}.context->'vm'->>'vm_name',{0}.context->'vm'->>'name',"
    "{0}.context->'vm'->>'ssh_host')"
)
#: ``child`` works in the VM of ``jobs``, as in ``OTHER_WRITERS_SQL``.
CHILD_IN_JOB_VM_SQL = f"""child.parent_job_id=jobs.id
      AND (child.context->>'inherits_parent_workspace'='true'
           OR {_VM_NAME_SQL.format("child")}={_VM_NAME_SQL.format("jobs")})"""
#: An ended Job without a charge in whose VM somebody still works whose Job was
#: cancelled, for a SELECT from ``jobs``: its own pinned agent, or who has a child
#: that shares the VM. With a charge the clean-up of a Cancel stops the agent itself.
CANCELLED_AGENT_WORKS_SQL = f"""(jobs.status IN ('completed','failed','cancelled')
    AND ((jobs.status='cancelled' AND {AGENT_WORKS_SQL})
        OR EXISTS(SELECT 1 FROM jobs child WHERE {CHILD_IN_JOB_VM_SQL}
            AND child.status='cancelled' AND ({_AGENT_WORKS_SQL.format("child")}
                OR EXISTS(SELECT 1 FROM run_queue q WHERE q.unit_id=child.id
                    AND q.unit_kind='worker_batch' AND q.state='leased'))))
    AND {JOB_WITHOUT_CHARGE_SQL})"""
#: The Job of ``jobs`` works in a VM, its own or that of its parent.
WORKS_IN_A_VM_SQL = (
    "EXISTS(SELECT 1 FROM jobs owner WHERE owner.id=CASE "
    "WHEN jobs.context->>'inherits_parent_workspace'='true' "
    "THEN jobs.parent_job_id ELSE jobs.id END "
    "AND jsonb_typeof(owner.context->'vm')='object')"
)
#: Why the VM of an ended Job may not go: a child that runs works in it, or an
#: agent whose Job was cancelled has not stopped yet.
CHILD_USES_VM = "child_uses_vm"
AGENT_USES_VM = "agent_uses_vm"
# The process stop of a clean-up has begun. It is claimed under the owner's row
# lock before anything is sent, so another status proves that nothing was.
RETIRING_VM_STATUSES = frozenset({"retiring_process_zero", "deleting", "deleted"})
# The clean-ups that give a VM back so that its Job gets a new one on the same
# disk. The second is from the recovery of an older version: PostgreSQL does not
# let a Delete purge a disk that was kept under it.
VM_RECYCLE_SOURCES = ("dispatcher_vm_recycle", "legacy_vm_recovery_release")
# During an update an orchestrator of that older version may still be at it, and it
# ends what it began. So its clean-up is only taken over or back when it is older
# than this. {0} is the row of the clean-up.
_RECYCLE_WAS_LEFT_SQL = (
    f"({{0}}.source<>'{VM_RECYCLE_SOURCES[1]}' "
    "OR {0}.admitted_at<clock_timestamp()-interval '15 minutes')"
)
# PostgreSQL lets the Delete of a Job purge a disk only when each clean-up that
# kept it had one of these sources (vm_job_disk_keep_sources).
KEEPS_THAT_DELETE_ACCEPTS = (
    "dispatcher_vm_recycle",
    "legacy_vm_recovery_release",
    "lifecycle_vm_reap",
    "lifecycle_vm_delete",
    "job_terminal_vm_release",
    "public_vm_delete",
)
# The dispatcher does not repeat a recycle any more: its Job has ended, the VM's
# record says that it is done, or an older version put that record aside.
_RECYCLE_LEFT_OPEN_SQL = (
    "({0}.status::text=ANY({1}::text[]) OR ({0}.context->'vm'->>'status'='deleted' "
    "AND {0}.context->'vm'->>'retirement_cleanup_pending' IS DISTINCT FROM 'true') "
    "OR ({0}.id IS NOT NULL "
    "AND {0}.context->'vm'->>'provision_generation' IS NULL))"
)


_JOB_VM_IS_CHARGED_SQL = (
    "EXISTS(SELECT 1 FROM vm_resource_reservations r "
    "JOIN vm_creation_retries c USING(request_id) "
    "WHERE c.job_id=jobs.id AND r.state<>'released')"
)


def _lifecycle_owner_refusal(
    owner_kind: str, owner: Any, *, ended_only: bool
) -> str | None:
    """Why a lifecycle clean-up may not take this locked owner's VM now.

    A Session is only cleaned up once it has ended: a resumed one is active,
    and then waits for the person after every turn. ``ended_only`` is a purge.
    """
    if owner_kind == "thread":
        return None if owner["status"] == "ended" else "thread_not_reapable"
    # Paused, unassigned and not frozen: the dispatcher owns it.
    dispatchable = (
        owner["status"] == "paused"
        and owner["assigned_agent_id"] is None
        and owner["freeze_data"] is None
    )
    if owner["status"] not in _REAPABLE_JOB_STATUSES or dispatchable:
        return "job_not_reapable"
    if ended_only and owner["status"] not in _ENDED_JOB_STATUSES:
        return "job_not_ended"
    return None


@dataclass(frozen=True, slots=True)
class CleanupPermit:
    allowed: bool
    admission_id: UUID | None = None
    recovery_id: UUID | None = None
    reason: str | None = None
    completed_outcome: str | None = None
    parent_cleanup: Mapping[str, Any] | None = None
    creation_disposition: Mapping[str, Any] | None = None
    # Set when admission used a reviewed successor instead of the asked ID.
    request_id: UUID | None = None
    # An older version's open clean-up refuses this one, and why it stays.
    held_by: str | None = None


@dataclass(frozen=True, slots=True)
class RetentionPinCommand:
    recovery_id: UUID
    pvc_uid: UUID
    provision_generation: UUID
    desired_state: str
    owner_kind: str
    owner_id: UUID
    namespace: str
    controller_pin_uid: str | None = None
    controller_pin_resource_version: str | None = None


class WorkspaceRecoveryControlConflict(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class _RecoveryClaimLost(RuntimeError):
    """Abort a final transaction whose durable claim expired mid-commit."""


def _cleanup_uuid(value: Any, *, namespace: str) -> UUID:
    try:
        return UUID(str(value))
    except (TypeError, ValueError, AttributeError):
        return uuid5(NAMESPACE_URL, f"{namespace}:{value}")


def cleanup_intent_digest(intent: Mapping[str, Any]) -> str:
    """Return a stable digest for the complete destructive resource intent."""

    encoded = json.dumps(
        intent,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        default=str,
    ).encode("utf-8")
    return f"sha256:{hashlib.sha256(encoded).hexdigest()}"


def lifecycle_vm_cleanup_identity(
    *,
    owner_kind: str,
    owner_id: str,
    identity: Any,
    source: str,
    purge_disk: bool,
) -> tuple[UUID, UUID | None, UUID, dict[str, Any]]:
    """The historical lifecycle request and its complete resource intent."""
    try:
        parsed_owner_id = UUID(str(owner_id))
    except (TypeError, ValueError, AttributeError):
        parsed_owner_id = uuid5(
            NAMESPACE_URL, f"workspace-cleanup-owner:{owner_kind}:{owner_id}"
        )
    try:
        parsed_pvc_uid = (
            UUID(str(identity.rootdisk_pvc_uid))
            if identity.rootdisk_pvc_uid is not None
            else None
        )
    except (TypeError, ValueError, AttributeError):
        parsed_pvc_uid = None
    request_id = uuid5(
        NAMESPACE_URL,
        "workspace-cleanup:"
        f"{source}:{owner_kind}:{owner_id}:{identity.provision_generation}:"
        f"{identity.vm_uid}:{identity.rootdisk_pvc_uid}",
    )
    resource_intent = {
        "owner_kind": owner_kind,
        "owner_id": str(parsed_owner_id),
        "provision_generation": identity.provision_generation,
        "vm_uid": identity.vm_uid or "",
        "pvc_uid": str(parsed_pvc_uid or ""),
        "purge_disk": bool(purge_disk),
        "resource": "vm_workspace",
        "source": f"lifecycle_vm_{source}"[:64],
    }
    return parsed_owner_id, parsed_pvc_uid, request_id, resource_intent


def completed_cleanup_outcome(permit: Any) -> str | None:
    """Read a durable replay outcome without trusting loose test doubles."""

    value = getattr(permit, "completed_outcome", None)
    return value if isinstance(value, str) and value else None


def bind_vm_cleanup_permit(
    permit: Any, *, request_id: UUID, intent: Mapping[str, Any]
) -> Any:
    """Carry the admitted exact intent across the authenticated controller hop."""
    if not isinstance(permit, CleanupPermit) or not permit.allowed:
        return permit
    return replace(
        permit,
        parent_cleanup={
            "admission_id": str(permit.admission_id),
            "request_id": str(request_id),
            "intent_digest": cleanup_intent_digest(intent),
            "intent": dict(intent),
        },
    )


def vm_cleanup_kwargs(permit: Any) -> dict[str, Any]:
    proof = getattr(permit, "parent_cleanup", None)
    return {"parent_cleanup": dict(proof)} if isinstance(proof, Mapping) else {}


def _parent_cleanup_identity(
    proof: Mapping[str, Any],
    *,
    owner_kind: str,
    owner_id: UUID,
    pvc_uid: UUID | None,
    provision_generation: str | None,
    expected_vm_uid: str | None,
) -> tuple[UUID, UUID, str, str] | None:
    try:
        if proof.get("kind") == "creation_disposition":
            from orchestrator.services.vm_creation_disposition_cleanup import (
                disposition_parent_identity,
            )

            return disposition_parent_identity(proof)
        intent = proof["intent"]
        if (
            not isinstance(intent, Mapping)
            or intent.get("owner_kind") != owner_kind
            or intent.get("owner_id") != str(owner_id)
            or intent.get("pvc_uid") != str(pvc_uid)
            or not provision_generation
            or intent.get("provision_generation") != provision_generation
            or intent.get("vm_uid") != (expected_vm_uid or "")
            or intent.get("purge_disk") is not True
            or intent.get("resource") not in {"vm", "vm_workspace"}
            or cleanup_intent_digest(intent) != proof["intent_digest"]
        ):
            return None
        return (
            UUID(str(proof["admission_id"])),
            UUID(str(proof["request_id"])),
            str(proof["intent_digest"]),
            str(intent["source"]),
        )
    except (KeyError, TypeError, ValueError):
        return None


async def acquire_vm_cleanup_permit(
    recovery_store: Any,
    *,
    owner_kind: str,
    owner_id: str | UUID,
    identity: Any,
    source: str,
    purge_disk: bool,
    ended_owner_only: bool = False,
    purges_job_disk: bool = False,
    store_configured: bool = True,
    _conn: Any = None,
    _purge_successor: tuple[str, UUID] | None = None,
) -> CleanupPermit:
    """Admit one exact VM/PVC cleanup intent through recovery authority.

    ``_purge_successor`` is only for ``acquire_pinned_thread_retirement_cleanup_permit``.
    The other arguments are those of ``acquire_cleanup_permit_on_conn``.
    """

    canonical_owner, pvc_uid, request_id, intent_digest, resource_intent = (
        vm_cleanup_request_identity(
            owner_kind=owner_kind,
            owner_id=owner_id,
            identity=identity,
            source=source,
            purge_disk=purge_disk,
        )
    )
    arguments = dict(
        owner_kind=owner_kind,
        owner_id=canonical_owner,
        pvc_uid=pvc_uid,
        request_id=request_id,
        source=source,
        intent_digest=intent_digest,
    )
    if _purge_successor is not None:
        arguments["purge_successor"] = _purge_successor
    if ended_owner_only:
        arguments["ended_owner_only"] = True
    if purges_job_disk:
        arguments |= {"purges_job_disk": True, "store_configured": store_configured}
    if _conn is None:
        permit = await recovery_store.acquire_cleanup_permit(**arguments)
    else:
        permit = await recovery_store.acquire_cleanup_permit_on_conn(_conn, **arguments)
    if (
        _conn is None
        and owner_kind == "job"
        and source == "job_terminal_vm_release"
        and not permit.allowed
        and permit.reason == "workspace_cleanup_already_admitted"
    ):
        from orchestrator.services.vm_legacy_completion_cleanup import (
            supersede_unissued_legacy_completion,
        )

        try:
            return await supersede_unissued_legacy_completion(
                recovery_store,
                owner_id=canonical_owner,
                identity=identity,
                purge_disk=purge_disk,
                ended_owner_only=ended_owner_only,
                purges_job_disk=purges_job_disk,
                store_configured=store_configured,
            )
        except (ResourceAdmissionError, ValueError, TypeError) as exc:
            return replace(permit, held_by=getattr(exc, "held_by", None))
    bound = bind_vm_cleanup_permit(
        permit,
        request_id=getattr(permit, "request_id", None) or request_id,
        intent=resource_intent,
    )
    if (
        bound.allowed
        and owner_kind in {"job", "thread"}
        and source != "vm_idle_release"
    ):
        await prepare_vm_cleanup_resource(recovery_store, bound, _conn=_conn)
    return bound


PINNED_THREAD_RETIREMENT_CLEANUP_SOURCE = "pinned_thread_retirement"


def pinned_thread_purge_successor_request_id(keep_request_id: UUID) -> UUID:
    """The purge's own request ID after a keep admission holds the shared one."""

    return uuid5(
        NAMESPACE_URL, f"vm-workspace-cleanup-purge-after-keep:{keep_request_id}"
    )


async def acquire_pinned_thread_retirement_cleanup_permit(
    recovery_store: Any,
    *,
    thread_id: str | UUID,
    identity: Any,
    purge_disk: bool,
) -> CleanupPermit:
    """Admit a legacy (non-v3) pinned thread VM cleanup for its disposition.

    A soft End keeps the root disk and a later permanent Delete purges it: two
    retirement operations on one VM identity. The ordinary derivation gives both
    one request ID (the disposition is only in the intent digest), so the Delete
    after a soft End met the keep's completed admission and was refused for
    ever. The keep, and a purge with no keep before it (Delete of a live
    session), keep that historical ID. A purge whose historical ID already holds
    exactly this identity's keep admission is admitted under a deterministic
    successor ID, decided under the admission's own locks: the same for every
    retry of the Delete, never minted per attempt, and the keep row stays as
    recorded. Any other intent under the historical ID still raises
    ``cleanup_request_id_reused``; every exact owner/PVC/generation check of the
    admission is unchanged.
    """

    source = PINNED_THREAD_RETIREMENT_CLEANUP_SOURCE
    purge_successor = None
    if purge_disk:
        _, _, shared_request_id, keep_digest, _ = vm_cleanup_request_identity(
            owner_kind="thread",
            owner_id=thread_id,
            identity=identity,
            source=source,
            purge_disk=False,
        )
        purge_successor = (
            keep_digest,
            pinned_thread_purge_successor_request_id(shared_request_id),
        )
    return await acquire_vm_cleanup_permit(
        recovery_store,
        owner_kind="thread",
        owner_id=thread_id,
        identity=identity,
        source=source,
        purge_disk=purge_disk,
        _purge_successor=purge_successor,
    )


def vm_cleanup_request_identity(
    *,
    owner_kind: str,
    owner_id: str | UUID,
    identity: Any,
    source: str,
    purge_disk: bool,
) -> tuple[UUID, UUID | None, UUID, str, dict[str, Any]]:
    """Derive the same immutable request/intent used by cleanup admission."""

    canonical_owner = _cleanup_uuid(owner_id, namespace=f"{owner_kind}-owner")
    raw_pvc_uid = getattr(identity, "rootdisk_pvc_uid", None)
    pvc_uid = (
        _cleanup_uuid(raw_pvc_uid, namespace="rootdisk-pvc")
        if raw_pvc_uid is not None
        else None
    )
    intent = ":".join(
        (
            source,
            owner_kind,
            str(canonical_owner),
            str(getattr(identity, "provision_generation", "")),
            str(getattr(identity, "vm_uid", "")),
            str(pvc_uid or ""),
        )
    )
    resource_intent = {
        "owner_kind": owner_kind,
        "owner_id": str(canonical_owner),
        "provision_generation": str(getattr(identity, "provision_generation", "")),
        "vm_uid": str(getattr(identity, "vm_uid", "") or ""),
        "pvc_uid": str(pvc_uid or ""),
        "purge_disk": bool(purge_disk),
        "resource": "vm_workspace",
        "source": source,
    }
    request_id = uuid5(NAMESPACE_URL, f"vm-workspace-cleanup:{intent}")
    return (
        canonical_owner,
        pvc_uid,
        request_id,
        cleanup_intent_digest(resource_intent),
        resource_intent,
    )


def _old_vm_recovery(
    job_id: str, identity: Any
) -> tuple[UUID, UUID | None, UUID, str, dict[str, Any]]:
    """What an older version admitted to replace the silent VM of a Job."""
    return vm_cleanup_request_identity(
        owner_kind="job",
        owner_id=job_id,
        identity=identity,
        source="legacy_vm_recovery_release",
        purge_disk=False,
    )


async def _vm_cleanup_resource_scope(conn, recovery_store, permit):
    """Lock the genuine owner/source before selecting its installed resource policy."""
    proof = getattr(permit, "parent_cleanup", None)
    if not isinstance(proof, Mapping) or not isinstance(proof.get("intent"), Mapping):
        return None
    intent = proof["intent"]
    if (
        intent.get("owner_kind") not in {"job", "thread"}
        or intent.get("source") == "vm_idle_release"
    ):
        return None
    if (
        proof.get("admission_id") != str(permit.admission_id)
        or cleanup_intent_digest(intent) != proof.get("intent_digest")
        or intent.get("purge_disk") not in {True, False}
    ):
        raise ResourceAdmissionError("resource_cleanup_identity_unproven")
    if intent["owner_kind"] == "thread":
        if intent.get("source") != "pinned_thread_retirement":
            return None
        from orchestrator.services.vm_resource_thread_cleanup import (
            thread_cleanup_scope,
        )

        return await thread_cleanup_scope(conn, recovery_store, permit, proof)
    try:
        owner_id = UUID(intent["owner_id"])
        generation = UUID(intent["provision_generation"])
    except (KeyError, TypeError, ValueError, AttributeError):
        raise ResourceAdmissionError("resource_cleanup_identity_unproven") from None
    preliminary = await conn.fetchrow(
        "SELECT request_id,controller_configuration FROM vm_creation_retries "
        "WHERE job_id=$1 AND provision_generation=$2",
        owner_id,
        generation,
    )
    if preliminary is None:
        return None
    configuration = _json(preliminary["controller_configuration"])
    if not isinstance(configuration, dict) or configuration.get("version") != 3:
        return None
    try:
        # A clean-up that kept no disk, or found none, names none.
        pvc_uid = UUID(intent["pvc_uid"])
    except (KeyError, TypeError, ValueError, AttributeError):
        raise ResourceAdmissionError("resource_cleanup_identity_unproven") from None
    from orchestrator.services.vm_creation_retry_store import VMCreationRetryStore
    from orchestrator.services.vm_resource_job_runtime import (
        installed_job_resource_store,
    )

    creation = VMCreationRetryStore(recovery_store.db)
    job = await creation._scope(
        conn,
        owner_id,
        pvc_uid,
        own_admission=permit.admission_id,
        hold_queue=False,
    )
    retry = await conn.fetchrow(
        "SELECT * FROM vm_creation_retries WHERE request_id=$1 FOR UPDATE",
        preliminary["request_id"],
    )
    cleanup = await conn.fetchrow(
        "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
        permit.admission_id,
    )
    if retry is None or cleanup is None:
        raise ResourceAdmissionError("resource_cleanup_identity_unproven")
    charge = await conn.fetchrow(
        "SELECT state FROM vm_resource_reservations WHERE request_id=$1 "
        "ORDER BY revision DESC LIMIT 1",
        retry["request_id"],
    )
    if charge is None:
        raise ResourceAdmissionError("resource_cleanup_charge_unproven")
    if charge["state"] == "released":
        return None
    resource = await installed_job_resource_store(
        conn,
        recovery_store.db,
        retry["controller_configuration"],
        fresh=False,
    )
    if resource is None:
        raise ResourceAdmissionError("resource_cleanup_policy_unproven")
    return resource, retry, job, cleanup, proof


_NAME_THE_VM_SQL = (
    "UPDATE {0} SET {1}=jsonb_set({1},'{{vm}}',{1}->'vm'||jsonb_build_object("
    "'vm_uid',$3::text,'rootdisk_pvc_uid',$4::text,'identity_authenticated',TRUE,"
    "'identity_provision_generation',$2::text)) "
    "WHERE id=$1 AND {2} AND {1}->'vm'->>'provision_generation'=$2 AND ("
    "{1}->'vm'->>'identity_authenticated' IS DISTINCT FROM 'true' "
    "OR {1}->'vm'->>'identity_provision_generation' IS DISTINCT FROM $2 "
    "OR (({1}->'vm'->>'vm_uid' IS NULL OR {1}->'vm'->>'rootdisk_pvc_uid' IS NULL) "
    "AND COALESCE({1}->'vm'->>'vm_uid',$3)=$3 "
    "AND COALESCE({1}->'vm'->>'rootdisk_pvc_uid',$4)=$4))"
)


async def _name_the_vm(conn: Any, permit: Any, intent: Mapping[str, Any]) -> None:
    """Write into the owner's record which VM and disk an admitted clean-up is for.

    The record does not say it when the answer to the create was lost. Once the VM is
    gone nobody can say it any more, and a clean-up goes on only for exactly the VM
    that it was admitted for. A record that names them, or is of another creation,
    stays as it is.

    So does that of a Session that is being ended. Its End goes by what it captured
    when it began, and PostgreSQL refuses it once the record differs from that.

    And so does one that still calls the VM alive although its processes are proven
    gone: PostgreSQL refuses the names there.
    """
    names = (intent.get("vm_uid"), intent.get("pvc_uid"))
    record = {
        "job": ("jobs", "context", "TRUE"),
        "thread": ("threads", "metadata", "runtime_retirement_token IS NULL"),
    }.get(intent.get("owner_kind"))
    if not all(names) or record is None or completed_cleanup_outcome(permit):
        return
    try:
        # A savepoint: the refusal would end the caller's transaction as well.
        async with conn.transaction():
            await conn.execute(
                _NAME_THE_VM_SQL.format(*record),
                UUID(intent["owner_id"]),
                intent["provision_generation"],
                *names,
            )
    except asyncpg.CheckViolationError as refusal:
        if refusal.constraint_name != "managed_repository_vm_retirement_is_absorbing":
            raise


async def prepare_vm_cleanup_resource(recovery_store, permit, *, _conn=None):
    """What an admitted clean-up needs before its external delete effect: the owner's
    record names the VM, and a charged one is fenced."""
    proof = getattr(permit, "parent_cleanup", None)
    if not isinstance(proof, Mapping) or not isinstance(proof.get("intent"), Mapping):
        return None
    if _conn is not None:
        await _name_the_vm(_conn, permit, proof["intent"])
        return await _fence_vm_cleanup_charge(_conn, recovery_store, permit)
    async with recovery_store.db.acquire() as conn:
        # Not in one transaction: the fence takes the owner's locks before its row.
        await _name_the_vm(conn, permit, proof["intent"])
        async with conn.transaction():
            return await _fence_vm_cleanup_charge(conn, recovery_store, permit)


async def _fence_vm_cleanup_charge(conn, recovery_store, permit):
    scope = await _vm_cleanup_resource_scope(conn, recovery_store, permit)
    if scope is None:
        return None
    resource, retry, job, cleanup, intent = scope
    return await resource.mark_cleanup_teardown_on_conn(
        conn,
        retry=retry,
        job=job,
        cleanup=cleanup,
        intent=intent,
    )


async def complete_vm_cleanup_permit(
    recovery_store: Any,
    permit: CleanupPermit | Any,
    *,
    outcome: str,
    provisioner: Any = None,
    claim_current: Callable[[], Awaitable[bool]] | None = None,
) -> None:
    admission_id = getattr(permit, "admission_id", None)
    if admission_id is None:
        return
    proof = getattr(permit, "parent_cleanup", None)
    if (
        isinstance(proof, Mapping)
        and isinstance(proof.get("intent"), Mapping)
        and proof["intent"].get("source") == "pinned_thread_retained_disk_purge"
    ):
        from orchestrator.services.vm_thread_retained_disk_purge import (
            complete_retained_disk_purge,
        )

        await complete_retained_disk_purge(
            recovery_store, permit, outcome=outcome, provisioner=provisioner
        )
        return
    if (
        isinstance(proof, Mapping)
        and isinstance(proof.get("intent"), Mapping)
        and proof["intent"].get("source") == "public_vm_delete"
    ):
        from orchestrator.services.vm_job_retained_disk_purge import (
            complete_job_retained_disk_purge,
            has_job_retained_disk_purge_authority,
        )

        if await has_job_retained_disk_purge_authority(recovery_store, admission_id):
            await complete_job_retained_disk_purge(
                recovery_store, permit, outcome=outcome, provisioner=provisioner
            )
            return
    if outcome != "completed":
        if await prepare_vm_cleanup_resource(recovery_store, permit) is not None:
            raise ResourceAdmissionError("resource_cleanup_stop_unproven")
        await recovery_store.complete_cleanup_permit(admission_id, outcome=outcome)
        return
    candidate = await prepare_vm_cleanup_resource(recovery_store, permit)
    if candidate is None:
        # A caller's completed-outcome hint is not durable source authority.
        # The store refuses retained-disk parents unless the bound dedicated
        # path above validated their purge receipt; ordinary replay is a no-op.
        if claim_current is not None and not await claim_current():
            raise ResourceAdmissionError("lifecycle_claim_changed")
        await recovery_store.complete_cleanup_permit(admission_id, outcome=outcome)
        return
    if provisioner is None:
        raise ResourceAdmissionError("resource_cleanup_stop_unproven")
    # The authenticated controller probe happens outside the owner/policy row
    # locks. The final transaction rechecks every identity and the permit.
    evidence = await provisioner.attest_vm_cleanup_stop(candidate)
    if evidence is None:
        raise ResourceAdmissionError("resource_cleanup_stop_unproven")
    if claim_current is not None and not await claim_current():
        raise ResourceAdmissionError("lifecycle_claim_changed")
    async with recovery_store.db.acquire() as conn, conn.transaction():
        scope = await _vm_cleanup_resource_scope(conn, recovery_store, permit)
        if scope is None:
            # A concurrent completion may have released this exact receipt
            # while our probe ran. Missing source/policy is not replay proof.
            if await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_resource_thread_cleanup_authorities a "
                "JOIN vm_resource_thread_cleanup_stops s USING(cleanup_admission_id) "
                "LEFT JOIN vm_resource_reservations r ON r.id=a.reservation_id "
                "JOIN vm_creation_retries source ON source.request_id=a.request_id "
                "WHERE a.cleanup_admission_id=$1 AND (r.state='released' OR "
                "public.valid_vm_thread_nonquota_cleanup_source(a,source))) "
                "OR EXISTS(SELECT 1 FROM vm_resource_cleanup_stop_receipts s "
                "JOIN vm_resource_reservations r ON r.id=s.reservation_id "
                "WHERE s.cleanup_admission_id=$1 AND r.state='released') "
                # The charge of a VM that never had a machine has no receipt.
                "OR EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions c "
                "JOIN vm_creation_retries n ON n.owner_kind='job' "
                "AND n.job_id=c.owner_id "
                "JOIN vm_resource_reservations r ON r.request_id=n.request_id "
                "WHERE c.id=$1 AND c.owner_kind='job' AND r.state='released' "
                "AND r.release_evidence->>'kind'='exact_cleanup_unbound_absent' "
                "AND r.release_evidence->>'cleanup_admission_id'=c.id::text)",
                admission_id,
            ):
                return
            raise ResourceAdmissionError("resource_cleanup_identity_unproven")
        resource, retry, job, cleanup, intent = scope
        await resource.release_cleanup_compute_on_conn(
            conn,
            retry=retry,
            job=job,
            cleanup=cleanup,
            intent=intent,
            proof=evidence,
        )


class VMWorkspaceRecoveryStore:
    def __init__(
        self,
        db: Any,
        *,
        worker_id: str | None = None,
        telemetry: VMWorkspaceRecoveryTelemetry | Any | None = None,
    ) -> None:
        self.db = db
        self.worker_id = worker_id or os.getenv("HOSTNAME", "vm-workspace-recovery")
        self.telemetry = telemetry or workspace_recovery_telemetry

    def _emit(
        self,
        *,
        event: str,
        state: str,
        phase: str,
        code: WorkspaceRecoveryCode | str,
        result: str,
        reason: str | None = None,
        cleanup_blocker: str | None = None,
        operation_id: object | None = None,
        job_id: object | None = None,
        vm_uid: object | None = None,
        pvc_uid: object | None = None,
        accepted_lease_token: int | None = None,
        hold_lease_token: int | None = None,
    ) -> None:
        try:
            self.telemetry.emit(
                event=event,
                state=state,
                phase=phase,
                code=code,
                result=result,
                reason=reason,
                cleanup_blocker=cleanup_blocker,
                operation_id=operation_id,
                job_id=job_id,
                vm_uid=vm_uid,
                pvc_uid=pvc_uid,
                accepted_lease_token=accepted_lease_token,
                hold_lease_token=hold_lease_token,
            )
        except Exception:
            logger.exception("VM workspace recovery telemetry emission failed")

    @asynccontextmanager
    async def _connection(self, conn: Any | None):
        if conn is not None:
            yield conn
        else:
            async with self.db.acquire() as acquired:
                yield acquired

    @staticmethod
    async def _accepted_request(
        conn: Any,
        *,
        job_id: UUID,
        request_id: UUID,
        intent_digest: str,
    ) -> WorkspaceRecoveryDisposition | None:
        prior = await conn.fetchrow(
            """
            SELECT intent_digest, accepted_result
              FROM vm_workspace_recovery_requests
             WHERE scope_kind='job' AND scope_id=$1 AND request_id=$2
            """,
            job_id,
            request_id,
        )
        if prior is None:
            return None
        if prior["intent_digest"] != intent_digest:
            raise RuntimeError(
                "workspace recovery request ID reused with different intent"
            )
        result = _json(prior["accepted_result"])
        return WorkspaceRecoveryDisposition(
            code=WorkspaceRecoveryCode(result["code"]),
            action=result["action"],
            operation_id=UUID(result["operation_id"]),
            accepted_lease_token=int(result["accepted_lease_token"]),
            hold_lease_token=int(result["hold_lease_token"]),
        )

    @staticmethod
    async def _pause_locked(
        conn: Any,
        *,
        operation_id: UUID,
        code: WorkspaceRecoveryCode,
        diagnostic: Mapping[str, Any],
    ) -> None:
        await conn.execute(
            """
            UPDATE vm_workspace_recoveries
               SET phase='paused_attention', reason_code=$2,
                   latest_diagnostic=$3::jsonb,
                   claimed_by=NULL, claimed_until=NULL,
                   version=version+1
             WHERE id=$1 AND phase IN (
                 'recovering','observing','waiting_runtime','verifying_stop',
                 'attesting','reconciling_outcome'
             ) AND resolved_at IS NULL
            """,
            operation_id,
            code.value,
            json.dumps(dict(diagnostic)),
        )
        await conn.execute(
            """
            UPDATE vm_workspace_recovery_jobs
               SET participation='attention'
             WHERE recovery_id=$1 AND resolved_at IS NULL
            """,
            operation_id,
        )
        await conn.execute(
            "DELETE FROM vm_workspace_recovery_probe_slots WHERE recovery_id=$1",
            operation_id,
        )

    @staticmethod
    async def _pause_expired_claim_locked(
        conn: Any,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        worker_id: str,
    ) -> bool:
        changed = await conn.fetchval(
            """
            UPDATE vm_workspace_recoveries
               SET phase='paused_attention',
                   reason_code='workspace_recovery_deadline_exceeded',
                   latest_diagnostic=jsonb_build_object(
                       'reason','deadline_elapsed_before_probe_result',
                       'observed_at',clock_timestamp()),
                   claimed_by=NULL,claimed_until=NULL,version=version+1
             WHERE id=$1 AND version=$2 AND claim_token=$3
               AND phase IN (
                   'recovering','observing','waiting_runtime','verifying_stop',
                   'attesting','reconciling_outcome'
               ) AND resolved_at IS NULL
               AND deadline_at <= clock_timestamp()
               AND claimed_by=$4 AND claimed_until > clock_timestamp()
               AND EXISTS (
                   SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                    WHERE slot.recovery_id=vm_workspace_recoveries.id
                      AND slot.claim_token=$3
                      AND slot.leased_until > clock_timestamp()
               )
            RETURNING 1
            """,
            operation_id,
            version,
            claim_token,
            worker_id,
        )
        if changed is None:
            return False
        await conn.execute(
            "UPDATE vm_workspace_recovery_jobs SET participation='attention' "
            "WHERE recovery_id=$1 AND resolved_at IS NULL",
            operation_id,
        )
        await conn.execute(
            "DELETE FROM vm_workspace_recovery_probe_slots "
            "WHERE recovery_id=$1 AND claim_token=$2",
            operation_id,
            claim_token,
        )
        return True

    @staticmethod
    async def _pause_claim_locked(
        conn: Any,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        worker_id: str,
        code: WorkspaceRecoveryCode,
        diagnostic: Mapping[str, Any],
    ) -> bool:
        """Pause only while the exact row and durable probe slot remain live."""

        changed = await conn.fetchval(
            """
            UPDATE vm_workspace_recoveries
               SET phase='paused_attention', reason_code=$5,
                   latest_diagnostic=$6::jsonb,
                   claimed_by=NULL, claimed_until=NULL,
                   version=version+1
             WHERE id=$1 AND version=$2 AND claim_token=$3
               AND claimed_by=$4 AND claimed_until > clock_timestamp()
               AND phase IN (
                   'recovering','observing','waiting_runtime','verifying_stop',
                   'attesting','reconciling_outcome'
               ) AND resolved_at IS NULL
               AND EXISTS (
                   SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                    WHERE slot.recovery_id=vm_workspace_recoveries.id
                      AND slot.claim_token=$3
                      AND slot.leased_until > clock_timestamp()
               )
            RETURNING 1
            """,
            operation_id,
            version,
            claim_token,
            worker_id,
            code.value,
            json.dumps(dict(diagnostic)),
        )
        if changed is None:
            return False
        await conn.execute(
            "UPDATE vm_workspace_recovery_jobs SET participation='attention' "
            "WHERE recovery_id=$1 AND resolved_at IS NULL",
            operation_id,
        )
        await conn.execute(
            "DELETE FROM vm_workspace_recovery_probe_slots "
            "WHERE recovery_id=$1 AND claim_token=$2",
            operation_id,
            claim_token,
        )
        return True

    async def admit_hold(
        self,
        *,
        job_id: UUID,
        accepted_lease_token: int,
        owner_kind: str,
        owner_id: UUID,
        workspace_contract_digest: str,
        provision_generation: UUID | None,
        cluster_name: str,
        namespace: str | None,
        vm_uid: UUID | None,
        prior_vmi_uid: UUID | None,
        prior_launcher_uid: UUID | None,
        root_pvc_uid: UUID | None,
        code: WorkspaceRecoveryCode,
        request_id: UUID,
        actor_kind: str,
        actor_id: str,
        intent_digest: str,
        original_cause: Mapping[str, Any] | None = None,
        checkpoint_id: str | None = None,
        checkpoint_namespace: str | None = None,
        _conn: Any | None = None,
        expired_grace_seconds: float | None = None,
    ) -> WorkspaceRecoveryDisposition:
        """Fence the reporter and all current members under the workspace lock."""

        async with self._connection(_conn) as conn:
            async with conn.transaction():
                prior = await self._accepted_request(
                    conn,
                    job_id=job_id,
                    request_id=request_id,
                    intent_digest=intent_digest,
                )
                if prior is not None:
                    return prior

                selected_owner = (owner_kind, owner_id)
                membership = await conn.fetchrow(
                    "SELECT parent_job_id, context FROM jobs WHERE id=$1", job_id
                )
                # Both sides of an inheritance toggle must be locked before
                # any queue/job row. A caller's pre-network owner selection is
                # not authoritative after waiting for the membership writer.
                owner_locks = {selected_owner, ("job", job_id)}
                if membership is not None and membership["parent_job_id"] is not None:
                    owner_locks.add(("job", membership["parent_job_id"]))
                for kind, identifier in sorted(owner_locks):
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        f"workspace-recovery:{kind}:{identifier}",
                    )
                if root_pvc_uid is not None:
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        f"workspace-recovery-pvc:{root_pvc_uid}",
                    )
                membership = await conn.fetchrow(
                    "SELECT parent_job_id, context FROM jobs WHERE id=$1", job_id
                )
                current_owner, owner_ambiguous = _job_workspace_owner(
                    job_id, membership
                )
                if ("job", current_owner) not in owner_locks:
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_owner_changed",
                        "Canonical workspace ownership changed during recovery admission.",
                    )
                elif current_owner != job_id:
                    parent = await conn.fetchrow(
                        "SELECT parent_job_id, context FROM jobs WHERE id=$1",
                        current_owner,
                    )
                    parent_owner, parent_ambiguous = _job_workspace_owner(
                        current_owner, parent
                    )
                    owner_ambiguous |= parent_ambiguous or parent_owner != current_owner
                owner_conflict = owner_ambiguous or selected_owner != (
                    "job",
                    current_owner,
                )
                owner_kind, owner_id = "job", current_owner
                cleanup = await conn.fetchrow(
                    "SELECT id FROM vm_workspace_cleanup_admissions "
                    "WHERE ((owner_kind=$1 AND owner_id=$2) "
                    "OR ($3::uuid IS NOT NULL AND pvc_uid=$3)) "
                    "AND completed_at IS NULL FOR UPDATE",
                    owner_kind,
                    owner_id,
                    root_pvc_uid,
                )
                if cleanup is not None:
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_cleanup_already_admitted",
                        "Workspace cleanup crossed its admission boundary before recovery.",
                    )
                prior = await self._accepted_request(
                    conn,
                    job_id=job_id,
                    request_id=request_id,
                    intent_digest=intent_digest,
                )
                if prior is not None:
                    return prior
                members = await conn.fetch(
                    "SELECT id, execution_lane FROM jobs WHERE id=$1 OR ("
                    "$2='job' "
                    "AND status NOT IN ('completed','failed','cancelled') AND ("
                    "id=$3 OR (parent_job_id=$3 AND "
                    "context->>'inherits_parent_workspace'='true'))) ORDER BY id",
                    job_id,
                    owner_kind,
                    owner_id,
                )
                queues: dict[UUID, Any] = {}
                missing_queues: set[UUID] = set()
                # Insert inert rows and lock existing queues in the same UUID
                # order. No jobs-row lock is taken until every queue is held.
                for member in members:
                    member_id = member["id"]
                    if member["execution_lane"] == "stateless":
                        inserted = await conn.fetchval(
                            "INSERT INTO run_queue (unit_id, unit_kind, state, run_after) "
                            "VALUES ($1, 'worker_batch', 'parked', 'infinity') "
                            "ON CONFLICT (unit_id) DO NOTHING RETURNING 1",
                            member_id,
                        )
                        if inserted:
                            missing_queues.add(member_id)
                    queues[member_id] = await conn.fetchrow(
                        "SELECT * FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                        member_id,
                    )
                jobs: dict[UUID, Any] = {}
                for member in members:
                    jobs[member["id"]] = await conn.fetchrow(
                        "SELECT status, freeze_data, context, execution_lane, parent_job_id "
                        "FROM jobs WHERE id=$1 FOR UPDATE",
                        member["id"],
                    )
                queue = queues.get(job_id)
                if (
                    queue is None
                    or queue["unit_kind"] != "worker_batch"
                    or queue["state"] != "leased"
                    or queue["lease_token"] != accepted_lease_token
                ):
                    raise RuntimeError("worker batch lease is no longer current")
                job = jobs.get(job_id)
                if job is None:
                    raise RuntimeError("recovery job does not exist")
                if expired_grace_seconds is not None:
                    expired = await conn.fetchval(
                        "SELECT leased_until < clock_timestamp() - "
                        "make_interval(secs => $3::float8) FROM run_queue "
                        "WHERE unit_id=$1 AND lease_token=$2 AND state='leased'",
                        job_id,
                        accepted_lease_token,
                        expired_grace_seconds,
                    )
                    if expired is not True:
                        raise RuntimeError(
                            "worker lease renewed before recovery admission"
                        )
                    # Initial scans are hints; authorization can commit while
                    # this transaction waits for the workspace/queue locks.
                    exact = await self.get_attempt_disposition(
                        conn, job_id=job_id, lease_token=accepted_lease_token
                    )
                    if exact is None or exact.bundle_authorized:
                        code = WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
                locked_owner, locked_ambiguous = _job_workspace_owner(job_id, job)
                owner_conflict |= locked_ambiguous or locked_owner != owner_id
                attempts: dict[UUID, Any] = {}
                references: dict[UUID, Any] = {}
                uncertain_members: list[str] = []
                for member in members:
                    member_id = member["id"]
                    if jobs[member_id]["execution_lane"] != "stateless":
                        continue
                    if queues[member_id]["unit_kind"] != "worker_batch":
                        raise RuntimeError("workspace recovery queue kind changed")
                    member_queue = queues[member_id]
                    exact_attempt = await conn.fetchrow(
                        "SELECT * FROM worker_batch_attempts "
                        "WHERE job_id=$1 AND lease_token=$2 FOR UPDATE",
                        member_id,
                        member_queue["lease_token"],
                    )
                    latest_attempt = await conn.fetchrow(
                        "SELECT * FROM worker_batch_attempts WHERE job_id=$1 "
                        "ORDER BY lease_token DESC LIMIT 1 FOR UPDATE",
                        member_id,
                    )
                    context = _json(jobs[member_id]["context"]) or {}
                    never_started = bool(
                        jobs[member_id]["status"] == "created"
                        and latest_attempt is None
                        and member_queue["lease_token"] == 0
                        and member_queue["attempts_since_completion"] == 0
                        and member_queue["park_reason"] is None
                        and (
                            member_id in missing_queues
                            or member_queue["state"] == "queued"
                        )
                        and isinstance(context, dict)
                        and "_workspace_dispatch_authority" not in context
                    )
                    references[member_id] = {
                        "queue": dict(member_queue)
                        if member_id not in missing_queues
                        else {"state": "absent"},
                        "attempt": dict(exact_attempt)
                        if exact_attempt is not None
                        else None,
                        "latest_attempt": dict(latest_attempt)
                        if latest_attempt is not None
                        else None,
                        "never_started": never_started,
                    }
                    if member_queue["state"] == "leased":
                        attempts[member_id] = exact_attempt
                    elif not never_started:
                        # A queued/parked row does not prove execution safety.
                        # Missing rows/history or an operator park retain debt.
                        uncertain_members.append(str(member_id))
                attention_required = bool(uncertain_members) or any(
                    value is None for value in attempts.values()
                )
                # A pre-existing user/completion freeze is independent intent;
                # preserve its reference and keep the entire workspace held.
                frozen_members = [
                    str(member_id)
                    for member_id, member_job in jobs.items()
                    if member_job["freeze_data"] is not None
                    or member_job["status"] not in {"created", "processing", "paused"}
                ]
                attention_required = attention_required or bool(frozen_members)
                unsupported_writers = [
                    str(member_id)
                    for member_id, member_job in jobs.items()
                    if member_job["execution_lane"] != "stateless"
                ]
                missing_identity_fields = [
                    key
                    for key, value in {
                        "prior_vmi_uid": prior_vmi_uid,
                        "prior_launcher_uid": prior_launcher_uid,
                        "provision_generation": provision_generation,
                        "namespace": namespace,
                        "vm_uid": vm_uid,
                        "root_pvc_uid": root_pvc_uid,
                    }.items()
                    if value is None
                ]
                missing_runtime_identity = bool(missing_identity_fields)
                reported_attention = code in {
                    WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                    WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN,
                    WorkspaceRecoveryCode.CHECKPOINT_UNAVAILABLE,
                }
                attention_required = (
                    attention_required
                    or bool(unsupported_writers)
                    or owner_conflict
                    or missing_runtime_identity
                    or reported_attention
                )
                disposition_code = (
                    WorkspaceRecoveryCode.IDENTITY_CONFLICT
                    if owner_conflict or missing_runtime_identity
                    else WorkspaceRecoveryCode.SHARED_WRITERS_UNFENCED
                    if unsupported_writers
                    else WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
                    if attention_required and not reported_attention
                    else code
                )
                if (
                    expired_grace_seconds is not None
                    and code == WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
                ):
                    # Missing identity remains diagnostic debt, but it must
                    # not hide the reaper's stronger unknown-execution hold.
                    disposition_code = WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
                phase = "paused_attention" if attention_required else "recovering"
                diagnostic = (
                    {
                        "reason": "canonical_workspace_owner_changed_or_ambiguous",
                        "selected_owner": {
                            "kind": selected_owner[0],
                            "id": str(selected_owner[1]),
                        },
                        "observed_owner": {"kind": owner_kind, "id": str(owner_id)},
                        "ambiguous": owner_ambiguous or locked_ambiguous,
                    }
                    if owner_conflict
                    else {
                        "reason": "captured_runtime_identity_incomplete",
                        "missing_identity_fields": missing_identity_fields,
                    }
                    if missing_runtime_identity
                    else {
                        "reason": "shared_workspace_writers_unfenced",
                        "job_ids": unsupported_writers,
                    }
                    if unsupported_writers
                    else {
                        "reason": "dependent_execution_evidence_unresolved",
                        "job_ids": uncertain_members,
                    }
                    if uncertain_members
                    else {
                        "reason": "participant_control_requires_attention",
                        "job_ids": frozen_members,
                    }
                    if frozen_members
                    else {"reason": code.value}
                    if reported_attention
                    else {"reason": "worker_batch_attempt_missing"}
                    if attention_required
                    else None
                )
                if missing_runtime_identity:
                    diagnostic = {
                        **(diagnostic or {}),
                        "missing_identity_fields": missing_identity_fields,
                    }
                if (
                    expired_grace_seconds is not None
                    and code == WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
                ):
                    recovery_codes = [WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN.value]
                    if owner_conflict or missing_runtime_identity:
                        recovery_codes.append(
                            WorkspaceRecoveryCode.IDENTITY_CONFLICT.value
                        )
                    if unsupported_writers:
                        recovery_codes.append(
                            WorkspaceRecoveryCode.SHARED_WRITERS_UNFENCED.value
                        )
                    diagnostic = {
                        **(diagnostic or {}),
                        "recovery_codes": recovery_codes,
                        "attempt_ledger_present": exact is not None,
                        "bundle_authorized": exact.bundle_authorized if exact else None,
                        "unsupported_writer_job_ids": unsupported_writers,
                        "unresolved_member_job_ids": uncertain_members,
                        "control_blocked_job_ids": frozen_members,
                    }

                recovery_id = uuid4()
                await conn.execute(
                    """
                    INSERT INTO vm_workspace_recoveries (
                        id, owner_kind, owner_id, workspace_contract_digest,
                        provision_generation, cluster_name, namespace, vm_uid,
                        prior_vmi_uid, prior_launcher_uid, root_pvc_uid,
                        phase, reason_code, original_cause, latest_diagnostic
                    ) VALUES (
                        $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,
                        $15::jsonb
                    )
                    """,
                    recovery_id,
                    owner_kind,
                    owner_id,
                    workspace_contract_digest,
                    provision_generation,
                    cluster_name,
                    namespace,
                    vm_uid,
                    prior_vmi_uid,
                    prior_launcher_uid,
                    root_pvc_uid,
                    phase,
                    disposition_code.value,
                    json.dumps(dict(original_cause or {})),
                    json.dumps(diagnostic),
                )
                if provision_generation is not None and root_pvc_uid is not None:
                    await conn.execute(
                        "INSERT INTO vm_workspace_recovery_retention_pins "
                        "(recovery_id,pvc_uid,provision_generation) VALUES ($1,$2,$3)",
                        recovery_id,
                        root_pvc_uid,
                        provision_generation,
                    )
                hold_tokens: dict[UUID, int] = {}
                for member in members:
                    member_id = member["id"]
                    member_queue = queues[member_id]
                    if jobs[member_id]["execution_lane"] != "stateless":
                        # Unsupported writers have no worker hold authority.
                        # Never fabricate a token or alter their job projection.
                        await conn.execute(
                            "INSERT INTO vm_workspace_recovery_jobs ("
                            "recovery_id, job_id, accepted_lease_token, hold_lease_token, "
                            "prior_queue_state, prior_job_status, prior_freeze_reference, "
                            "participation, outcome) VALUES ($1,$2,NULL,NULL,'non_worker',$3,$4::jsonb, "
                            "'attention','{\"reason\":\"shared_workspace_writers_unfenced\"}'::jsonb)",
                            recovery_id,
                            member_id,
                            jobs[member_id]["status"],
                            json.dumps(_json(jobs[member_id]["freeze_data"])),
                        )
                        continue
                    if member_queue["state"] == "leased":
                        held = await park_worker_batch_for_workspace_recovery(
                            conn,
                            job_id=member_id,
                            accepted_lease_token=member_queue["lease_token"],
                            recovery_id=recovery_id,
                        )
                        if held is None:
                            raise RuntimeError(
                                "worker batch lease is no longer current"
                            )
                        hold_tokens[member_id] = held.hold_lease_token
                    else:
                        hold_tokens[member_id] = await conn.fetchval(
                            "UPDATE run_queue SET state='parked', lease_token=lease_token+1, "
                            "leased_by=NULL, last_leased_by=NULL, leased_until=NULL, "
                            "interrupt_admission_lease_token=NULL, interrupt_admission_turn_id=NULL, "
                            "run_after='infinity', park_reason=COALESCE(park_reason,'workspace_recovery'), "
                            "parked_at=COALESCE(parked_at,clock_timestamp()) WHERE unit_id=$1 RETURNING lease_token",
                            member_id,
                        )
                    await conn.execute(
                        """
                    UPDATE jobs SET status='paused', assigned_agent_id=NULL,
                        freeze_data=jsonb_build_object(
                            'freeze_type','workspace_recovery',
                            'recovery_id',$2::text,
                            'hold_lease_token',$3::bigint)
                    WHERE id=$1
                    """,
                        member_id,
                        str(recovery_id),
                        hold_tokens[member_id],
                    )
                    await conn.execute(
                        """
                    INSERT INTO vm_workspace_recovery_jobs (
                        recovery_id, job_id, accepted_lease_token, hold_lease_token,
                        prior_queue_state, prior_job_status, prior_freeze_reference,
                        checkpoint_id, checkpoint_namespace, participation, prior_control_reference
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$11::jsonb)
                    """,
                        recovery_id,
                        member_id,
                        member_queue["lease_token"]
                        if member_queue["lease_token"] > 0
                        else None,
                        hold_tokens[member_id],
                        "absent"
                        if member_id in missing_queues
                        else member_queue["state"],
                        jobs[member_id]["status"],
                        json.dumps(_json(jobs[member_id]["freeze_data"])),
                        checkpoint_id if member_id == job_id else None,
                        checkpoint_namespace if member_id == job_id else None,
                        "attention" if attention_required else "held",
                        json.dumps(references[member_id], default=str),
                    )
                hold_token = hold_tokens[job_id]
                disposition_factory = (
                    WorkspaceRecoveryDisposition.paused_attention
                    if attention_required
                    else WorkspaceRecoveryDisposition.hold_committed
                )
                disposition = disposition_factory(
                    operation_id=recovery_id,
                    accepted_lease_token=accepted_lease_token,
                    hold_lease_token=hold_token,
                    code=disposition_code,
                )
                receipt = {
                    "code": disposition.code.value,
                    "action": disposition.action,
                    "operation_id": str(disposition.operation_id),
                    "accepted_lease_token": disposition.accepted_lease_token,
                    "hold_lease_token": disposition.hold_lease_token,
                }
                # Every active participant needs its own immutable accepted
                # token receipt when renewal is fenced, including a sibling
                # that never made the reporting request itself.
                for member_id, member_attempt in attempts.items():
                    member_receipt = {
                        **receipt,
                        "accepted_lease_token": queues[member_id]["lease_token"],
                        "hold_lease_token": hold_tokens[member_id],
                    }
                    await conn.execute(
                        "UPDATE vm_workspace_recovery_jobs SET outcome=$3::jsonb "
                        "WHERE recovery_id=$1 AND job_id=$2",
                        recovery_id,
                        member_id,
                        json.dumps({"disposition": member_receipt}),
                    )
                    if member_attempt is None:
                        continue
                    updated = await conn.execute(
                        """
                        UPDATE worker_batch_attempts
                           SET disposition=$3::jsonb, recovery_id=$4
                         WHERE job_id=$1 AND lease_token=$2
                        """,
                        member_id,
                        queues[member_id]["lease_token"],
                        json.dumps(member_receipt),
                        recovery_id,
                    )
                    if updated != "UPDATE 1":
                        raise RuntimeError("worker batch attempt evidence changed")
                await conn.execute(
                    """
                    INSERT INTO vm_workspace_recovery_requests (
                        scope_kind, scope_id, request_id, actor_kind, actor_id,
                        intent_digest, recovery_id, accepted_result
                    ) VALUES ('job',$1,$2,$3,$4,$5,$6,$7::jsonb)
                    """,
                    job_id,
                    request_id,
                    actor_kind,
                    actor_id,
                    intent_digest,
                    recovery_id,
                    json.dumps(receipt),
                )
                accepted = disposition

        state = (
            "paused_attention"
            if accepted.action == "paused_attention"
            else "recovering_workspace"
        )
        phase = (
            "paused_attention"
            if accepted.action == "paused_attention"
            else "recovering"
        )
        self._emit(
            event="hold",
            state=state,
            phase=phase,
            code=accepted.code,
            result="accepted",
            reason="workspace_hold_committed",
            operation_id=accepted.operation_id,
            job_id=job_id,
            vm_uid=vm_uid,
            pvc_uid=root_pvc_uid,
        )
        self._emit(
            event="queue_fenced",
            state=state,
            phase=phase,
            code=accepted.code,
            result="accepted",
            reason="queue_lease_token_advanced",
            operation_id=accepted.operation_id,
            job_id=job_id,
            vm_uid=vm_uid,
            pvc_uid=root_pvc_uid,
            accepted_lease_token=accepted.accepted_lease_token,
            hold_lease_token=accepted.hold_lease_token,
        )
        if accepted.action == "paused_attention":
            self._emit(
                event="pause",
                state=state,
                phase=phase,
                code=accepted.code,
                result="accepted",
                reason="admission_requires_attention",
                operation_id=accepted.operation_id,
                job_id=job_id,
                vm_uid=vm_uid,
                pvc_uid=root_pvc_uid,
            )
        return accepted

    async def unresolved_participation(self, job_id: UUID) -> dict[str, Any] | None:
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT r.id AS operation_id, r.owner_kind, r.owner_id, r.phase, "
                "r.deadline_at, rj.participation FROM vm_workspace_recovery_jobs rj "
                "JOIN vm_workspace_recoveries r ON r.id=rj.recovery_id "
                "WHERE rj.job_id=$1 AND rj.resolved_at IS NULL AND r.resolved_at IS NULL",
                job_id,
            )
        return dict(row) if row is not None else None

    async def acquire_cleanup_permit(
        self,
        *,
        owner_kind: str,
        owner_id: UUID,
        pvc_uid: UUID | None,
        request_id: UUID,
        source: str,
        intent_digest: str,
        revalidate_completed: bool = False,
        parent_cleanup: Mapping[str, Any] | None = None,
        parent_provision_generation: str | None = None,
        expected_vm_uid: str | None = None,
        purge_successor: tuple[str, UUID] | None = None,
        ended_owner_only: bool = False,
        purges_job_disk: bool = False,
        store_configured: bool = True,
    ) -> CleanupPermit:
        """Serialize destructive admission with recovery and its exact disk pin."""
        async with self.db.acquire() as conn:
            async with conn.transaction():
                return await self.acquire_cleanup_permit_on_conn(
                    conn,
                    owner_kind=owner_kind,
                    owner_id=owner_id,
                    pvc_uid=pvc_uid,
                    request_id=request_id,
                    source=source,
                    intent_digest=intent_digest,
                    revalidate_completed=revalidate_completed,
                    parent_cleanup=parent_cleanup,
                    parent_provision_generation=parent_provision_generation,
                    expected_vm_uid=expected_vm_uid,
                    purge_successor=purge_successor,
                    ended_owner_only=ended_owner_only,
                    purges_job_disk=purges_job_disk,
                    store_configured=store_configured,
                )

    async def resume_open_lifecycle_vm_delete(
        self,
        *,
        owner_id: UUID,
        identity: Any,
        request_id: UUID,
        intent_digest: str,
    ) -> CleanupPermit | None:
        """Reacquire an existing, exact Job VM purge; never issue a new admission.

        A later ordinary reaper may otherwise try to keep the same disk under
        the purge's deterministic request ID.  Select and lock the open parent
        first so this path cannot turn an absent or changed parent into a grant.
        """
        canonical_owner, expected_pvc_uid, expected_request_id, expected_intent = (
            lifecycle_vm_cleanup_identity(
                owner_kind="job",
                owner_id=str(owner_id),
                identity=identity,
                source="delete",
                purge_disk=True,
            )
        )
        if (
            canonical_owner != owner_id
            or expected_pvc_uid is None
            or expected_request_id != request_id
            or cleanup_intent_digest(expected_intent) != intent_digest
        ):
            return CleanupPermit(
                allowed=False, reason="cleanup_parent_identity_changed"
            )
        async with self.db.acquire() as conn, conn.transaction():
            # Match ordinary admission's owner/PVC advisory and owner-row lock
            # order before taking the admission row lock.
            for lock_key in (
                f"workspace-recovery:job:{owner_id}",
                f"workspace-recovery-pvc:{expected_pvc_uid}",
            ):
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    lock_key,
                )
            job = await conn.fetchrow(
                "SELECT parent_job_id,context FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            rows = await conn.fetch(
                "SELECT id,request_id,pvc_uid,source,intent_digest,"
                "parent_admission_id FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind='job' AND owner_id=$1 AND completed_at IS NULL "
                "FOR UPDATE",
                owner_id,
            )
            if not rows:
                return None
            if len(rows) != 1:
                return CleanupPermit(allowed=False, reason="cleanup_parent_ambiguous")
            row = rows[0]
            try:
                generation = str(UUID(str(identity.provision_generation)))
                vm_uid = str(UUID(str(identity.vm_uid)))
                pvc_uid = UUID(str(identity.rootdisk_pvc_uid))
            except (AttributeError, TypeError, ValueError):
                return CleanupPermit(allowed=False, reason="cleanup_identity_unproven")
            if (
                row["source"] != "lifecycle_vm_delete"
                or row["request_id"] != request_id
                or row["pvc_uid"] != pvc_uid
                or row["pvc_uid"] != expected_pvc_uid
                or row["intent_digest"] != intent_digest
                or row["parent_admission_id"] is not None
            ):
                return CleanupPermit(
                    allowed=False, reason="cleanup_parent_identity_changed"
                )
            canonical_owner, ambiguous = _job_workspace_owner(owner_id, job)
            context = _json(job["context"]) if job is not None else None
            vm = context.get("vm") if isinstance(context, dict) else None
            if (
                ambiguous
                or canonical_owner != owner_id
                or not isinstance(vm, dict)
                or vm.get("identity_authenticated") is not True
                or vm.get("identity_provision_generation") != generation
                or vm.get("provision_generation") != generation
                or vm.get("vm_uid") != vm_uid
                or vm.get("rootdisk_pvc_uid") != str(pvc_uid)
            ):
                return CleanupPermit(allowed=False, reason="cleanup_identity_unproven")
            # The normal admission method rechecks recovery, IDE leases and
            # owner locks inside this transaction.  It can only return the
            # selected row, which remains locked until the transaction ends.
            return await self.acquire_cleanup_permit_on_conn(
                conn,
                owner_kind="job",
                owner_id=owner_id,
                pvc_uid=pvc_uid,
                request_id=request_id,
                source="lifecycle_vm_delete",
                intent_digest=intent_digest,
                ended_owner_only=True,
            )

    async def has_open_lifecycle_vm_delete(
        self, owner_id: UUID, *, owner_kind: str = "job"
    ) -> bool:
        """Read-only selector before an authenticated external identity capture."""
        async with self.db.acquire() as conn:
            return bool(
                await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                    "WHERE owner_kind=$2 AND owner_id=$1 "
                    "AND source='lifecycle_vm_delete' AND completed_at IS NULL)",
                    owner_id,
                    owner_kind,
                )
            )

    async def open_lifecycle_vm_deletes(self) -> list[Any]:
        """Every unfinished lifecycle delete with its owner's present state.

        And every unfinished recycle that the dispatcher does not repeat: of a Job
        that has ended or has no record of a VM, or of a VM whose record says already
        that it is gone.

        Without an owner row nothing can be proven any more; the orphan sweep
        takes such a VM.
        """
        async with self.db.acquire() as conn:
            return await conn.fetch(
                "SELECT a.id,a.source,a.owner_kind,a.owner_id::text AS owner_id,"
                "a.pvc_uid::text AS pvc_uid,"
                "COALESCE(j.status::text,t.status::text) AS owner_status,"
                "COALESCE(j.context->'vm',t.metadata->'vm')->>'status' AS vm_status,"
                "j.context->'vm'->>'provision_generation' AS job_vm_generation,"
                "j.context->'vm'->>'retirement_last_result' AS job_vm_result,"
                "a.admitted_at<clock_timestamp()-interval '1 hour' AS lasts "
                "FROM vm_workspace_cleanup_admissions a "
                "LEFT JOIN jobs j ON a.owner_kind='job' AND j.id=a.owner_id "
                "LEFT JOIN threads t ON a.owner_kind='thread' AND t.id=a.owner_id "
                "WHERE (a.source='lifecycle_vm_delete' OR (a.source=ANY($1::text[]) "
                f"AND {_RECYCLE_LEFT_OPEN_SQL.format('j', '$2')})) "
                "AND a.completed_at IS NULL AND a.parent_admission_id IS NULL "
                "AND COALESCE(j.id,t.id) IS NOT NULL "
                "ORDER BY a.admitted_at LIMIT 100",
                list(VM_RECYCLE_SOURCES),
                sorted(_ENDED_JOB_STATUSES),
            )

    async def job_vm_processes_stopped(self, job_id: str, generation: str) -> bool:
        """Whether there is a receipt that the processes in this VM have stopped.

        That does not say that the VM is gone: its delete is sent after the receipt.
        """
        async with self.db.acquire() as conn:
            return (
                await conn.fetchval(
                    "SELECT public.managed_repository_process_zero_receipt_exists("
                    "'job',$1,'vm','vm',$2)",
                    UUID(job_id),
                    generation,
                )
                is True
            )

    async def job_vm_is_charged(self, job_id: str) -> bool:
        """Whether CPU and memory are still reserved for a VM of this Job."""
        async with self.db.acquire() as conn:
            return await conn.fetchval(
                f"SELECT {_JOB_VM_IS_CHARGED_SQL} FROM jobs WHERE id=$1", UUID(job_id)
            )

    async def open_job_vm_recycle(self, job_id: str) -> Any | None:
        async with self.db.acquire() as conn:
            return await conn.fetchrow(
                "SELECT id,source,pvc_uid::text AS pvc_uid "
                "FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
                "AND owner_id=$1 AND source=ANY($2::text[]) "
                "AND completed_at IS NULL AND parent_admission_id IS NULL",
                UUID(job_id),
                list(VM_RECYCLE_SOURCES),
            )

    async def recycle_kept_disk(self, job_id: str, pvc_uid: Any) -> bool:
        """Whether the last clean-up of this Job's disk was a finished recycle.

        An older version did not say in the VM's record that the disk is kept.
        """
        async with self.db.acquire() as conn:
            return (
                await conn.fetchval(
                    "SELECT source='dispatcher_vm_recycle' "
                    "FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
                    "AND owner_id=$1 AND pvc_uid::text=$2 AND outcome='completed' "
                    "AND parent_admission_id IS NULL "
                    "ORDER BY completed_at DESC LIMIT 1",
                    UUID(job_id),
                    pvc_uid,
                )
                is True
            )

    async def delete_vm_left_open(self, job_id: str, pvc_uid: Any) -> bool:
        """Whether "delete VM" of this disk died before its clean-up was closed."""
        async with self.db.acquire() as conn:
            return await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind='job' AND owner_id=$1 AND pvc_uid::text=$2 "
                "AND source='public_vm_delete' AND parent_admission_id IS NULL "
                "AND completed_at IS NULL)",
                UUID(job_id),
                pvc_uid,
            )

    async def take_over_job_vm_recycle(
        self,
        admission_id: UUID,
        job_id: str,
        identity: Any,
        *,
        any_vm: bool = False,
        current: bool = False,
    ) -> CleanupPermit | None:
        """The open recycle of exactly this VM, when the dispatcher has left it.

        One from the recovery of an older version becomes the dispatcher's in the
        same transaction, so that a Delete may purge the disk later. None when it
        is of another VM or is done, when its Job goes on, or when that older version
        may still be at it. Raises with the reason when it may not go on now.

        ``any_vm``: the Job's record does not say which VM it is of, and the caller
        has proven that none is left. Not while a charge of the Job is open: only the
        exact clean-up gives that back.

        ``current``: it is of the Job's current VM, so the dispatcher may go on with it
        too.
        """
        async with self.db.acquire() as conn, conn.transaction():
            # The lock order of admission: owner, disk, owner row, admission.
            for lock_key in (
                f"workspace-recovery:job:{job_id}",
                f"workspace-recovery-pvc:{identity.rootdisk_pvc_uid}",
            ):
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lock_key
                )
            if not await conn.fetchval(
                f"SELECT ({_RECYCLE_LEFT_OPEN_SQL.format('jobs', '$2')} "
                "OR $4::text=jobs.context->'vm'->>'provision_generation') "
                f"AND (NOT $3 OR NOT {_JOB_VM_IS_CHARGED_SQL}) "
                "FROM jobs WHERE id=$1 FOR UPDATE",
                UUID(job_id),
                sorted(_ENDED_JOB_STATUSES),
                any_vm,
                identity.provision_generation if current else None,
            ):
                return None
            asked = {
                source: vm_cleanup_request_identity(
                    owner_kind="job",
                    owner_id=job_id,
                    identity=identity,
                    source=source,
                    purge_disk=False,
                )
                for source in VM_RECYCLE_SOURCES
            }
            source = await conn.fetchval(
                "SELECT a.source FROM vm_workspace_cleanup_admissions a "
                "JOIN unnest($2::text[],$3::uuid[],$4::text[]) AS r(source,request_id,"
                "digest) ON a.source=r.source AND ($5 OR a.request_id=r.request_id "
                "AND a.intent_digest=r.digest) WHERE a.id=$1 AND a.completed_at IS NULL "
                f"AND {_RECYCLE_WAS_LEFT_SQL.format('a')} FOR UPDATE OF a",
                admission_id,
                list(asked),
                [identities[2] for identities in asked.values()],
                [identities[3] for identities in asked.values()],
                any_vm,
            )
            if source is None:
                return None
            if any_vm or source != VM_RECYCLE_SOURCES[0]:
                await conn.execute(
                    "DELETE FROM vm_workspace_cleanup_admissions WHERE id=$1",
                    admission_id,
                )
            permit = await acquire_vm_cleanup_permit(
                self,
                owner_kind="job",
                owner_id=job_id,
                identity=identity,
                source=VM_RECYCLE_SOURCES[0],
                purge_disk=False,
                _conn=conn,
            )
            if not permit.allowed:
                # Nothing changes: without an open one nobody remembers the disk.
                raise WorkspaceRecoveryControlConflict(
                    "vm_recycle_refused", str(permit.reason)
                )
            return permit

    async def has_old_vm_recovery(self, job_id: str, identity: Any) -> bool:
        """See :meth:`take_over_old_vm_recovery`. Not one that may still go on."""
        owner_id, _pvc_uid, request_id, _digest, _intent = _old_vm_recovery(
            job_id, identity
        )
        async with self.db.acquire() as conn:
            return await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions a "
                "WHERE owner_kind='job' AND owner_id=$1 AND request_id=$2 "
                f"AND completed_at IS NULL AND {_RECYCLE_WAS_LEFT_SQL.format('a')})",
                owner_id,
                request_id,
            )

    async def take_over_old_vm_recovery(
        self, job_id: str, identity: Any, *, vm_updates: Mapping[str, Any], reason: str
    ) -> bool:
        """Take back the recovery that an older version left open for this VM.

        That version replaced the silent VM of a Job under a source that no pass
        finishes, so the Job stood still. The caller goes on with it under its own
        source; ``vm_updates`` and the ``reason`` on the Job's page are written in
        the same transaction.

        False when there is none, when the Job does not wait any more or has
        another VM, or when a child or a proof refers to it.
        """
        owner_id, pvc_uid, request_id, intent_digest, _intent = _old_vm_recovery(
            job_id, identity
        )
        try:
            async with self.db.acquire() as conn, conn.transaction():
                # The lock order of admission: owner, disk, owner row, admission.
                for lock_key in (
                    f"workspace-recovery:job:{owner_id}",
                    f"workspace-recovery-pvc:{pvc_uid}",
                ):
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        lock_key,
                    )
                if not await conn.fetchval(
                    "SELECT TRUE FROM jobs WHERE id=$1 AND status='paused' "
                    "AND context->'vm'->>'provision_generation'=$2 "
                    "AND context->'vm'->>'vm_uid'=$3 FOR UPDATE",
                    owner_id,
                    identity.provision_generation,
                    identity.vm_uid,
                ) or not await conn.fetchval(
                    "DELETE FROM vm_workspace_cleanup_admissions a "
                    "WHERE owner_kind='job' AND owner_id=$1 AND request_id=$2 "
                    "AND intent_digest=$3 AND parent_admission_id IS NULL "
                    "AND completed_at IS NULL AND NOT EXISTS(SELECT 1 "
                    "FROM vm_workspace_cleanup_admissions WHERE parent_admission_id=a.id) "
                    "RETURNING TRUE",
                    owner_id,
                    request_id,
                    intent_digest,
                ):
                    return False
                await conn.execute(
                    "UPDATE jobs SET context=jsonb_set(context,'{vm}',"
                    "context->'vm'||$2::jsonb),error_message=$3,"
                    "updated_at=clock_timestamp() WHERE id=$1",
                    owner_id,
                    json.dumps(dict(vm_updates)),
                    reason,
                )
                return True
        except asyncpg.IntegrityConstraintViolationError:
            return False

    async def only_other_vms_are_silent(
        self, job_id: str, since: float, *, tried_since: float
    ) -> bool:
        """Whether the VM of another Job is silent too, and none has answered.

        Then the fault may be the network and not the VM. Only what is recorded
        counts. Another VM is silent when its last try was, and that was after
        ``tried_since``: its next one may only be due later. One that was already
        stopped from outside is not asked any more. An answer counts since
        ``since``, and so does a VM that became ready over SSH.
        """
        async with self.db.acquire() as conn:
            return await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM jobs WHERE id<>$1 AND status='paused' "
                "AND (context->'vm'->'guest_silence'->>'last')::float8>=$4::float8 "
                "AND context->'vm'->'stop_without_guest'->>'generation' "
                "IS DISTINCT FROM context->'vm'->>'provision_generation') "
                "AND NOT EXISTS(SELECT 1 FROM jobs WHERE id<>$1 "
                "AND ((context->'vm'->>'guest_answered_at')::float8>$2::float8 "
                "OR context->'vm'->>'ssh_verified_at' COLLATE \"C\">$3)) "
                "AND NOT EXISTS(SELECT 1 FROM threads "
                "WHERE metadata->'vm'->>'ssh_verified_at' COLLATE \"C\">$3)",
                UUID(str(job_id)),
                since,
                datetime.fromtimestamp(since, timezone.utc).isoformat(),
                tried_since,
            )

    async def withdraw_unsent_job_vm_delete(self, job_id: str, identity: Any) -> bool:
        """Take back the unsent lifecycle delete of exactly this VM of a Job.

        For whoever decides anew about the VM: a person who deletes it, and the
        reaper that gives it up. So nobody asks whether it may still go on.
        """
        for purge_disk in (False, True):
            cleanup = await self.open_lifecycle_vm_delete(
                owner_kind="job",
                owner_id=UUID(str(job_id)),
                identity=identity,
                purge_disk=purge_disk,
            )
            if cleanup is not None:
                return await self.withdraw_unsent_lifecycle_vm_delete(
                    cleanup.admission_id, purge_disk=purge_disk, decided_anew=True
                )
        return False

    async def withdraw_unsent_lifecycle_vm_delete(
        self,
        admission_id: UUID,
        *,
        purge_disk: bool,
        store_configured: bool = True,
        decided_anew: bool = False,
    ) -> bool:
        """Take back an admitted lifecycle delete that was never sent. Or the
        purge at the end of a Job (``job_terminal_vm_release``) under the same
        conditions, unless a person's Delete of this end asked for it.

        Its owner went on: it runs again, or it only waits while the record is
        a purge. An open record blocks access to the VM and every other
        clean-up of the owner, and a purge would later take newer work. The row
        is removed, not completed, because the same VM's next clean-up has the
        same request ID and would read a completed row as already done.

        Or its owner is a Job that has ended. Then a purge is taken back while
        the files are not proven saved, because it would never go on, and a keep
        always: it is from when the Job waited, and a Delete of the Job does not
        accept a disk that was kept under this source.

        A purge of a Session's disk is always taken back: only a person's Delete
        takes that, and it does not come this way.

        False when the clean-up may still go on, or when something was sent or
        recorded for it: the VM retires, it was stopped from outside, or the
        controller holds a child of it. For an owner that has not ended also
        when its compute charge was given back. An ended one gives it back
        with every admission, before anything is sent.
        """
        async with self.db.acquire() as conn, conn.transaction():
            selected = await conn.fetchrow(
                "SELECT owner_kind,owner_id,pvc_uid,source FROM "
                "vm_workspace_cleanup_admissions WHERE id=$1 AND source IN "
                "('lifecycle_vm_delete','job_terminal_vm_release') "
                "AND parent_admission_id IS NULL AND completed_at IS NULL",
                admission_id,
            )
            if selected is None:
                return False
            end_of_job = selected["source"] == "job_terminal_vm_release"
            owner_kind, owner_id = selected["owner_kind"], selected["owner_id"]
            # The lock order of admission: owner, disk, owner row, admission.
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                f"workspace-recovery:{owner_kind}:{owner_id}",
            )
            if selected["pvc_uid"] is not None:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    f"workspace-recovery-pvc:{selected['pvc_uid']}",
                )
            owner = await conn.fetchrow(
                "SELECT status::text AS status,assigned_agent_id,freeze_data,"
                "context->'vm' AS vm,context FROM jobs WHERE id=$1 FOR UPDATE"
                if owner_kind == "job"
                else "SELECT status::text AS status,metadata->'vm' AS vm "
                "FROM threads WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if owner is None:
                return False
            ended_job = owner_kind == "job" and owner["status"] in _ENDED_JOB_STATUSES
            if decided_anew or (owner_kind == "thread" and purge_disk):
                may_go_on = False
            elif ended_job:
                may_go_on = purge_disk and (
                    await self._unsaved_job_disk(
                        conn, owner_id, store_configured=store_configured
                    )
                    is None
                )
            else:
                may_go_on = (
                    _lifecycle_owner_refusal(owner_kind, owner, ended_only=purge_disk)
                    is None
                )
            if may_go_on:
                return False
            vm = _json(owner["vm"])
            if not isinstance(vm, dict) or vm.get("status") in RETIRING_VM_STATUSES:
                return False
            outside = vm.get("stop_without_guest")
            if end_of_job:
                from orchestrator.services.job_vm_final_save import given_up_by_person

                if given_up_by_person(_json(owner["context"]) or {}):
                    return False
            elif (
                (ended_job or decided_anew)
                and isinstance(outside, dict)
                and outside.get("generation") == vm.get("provision_generation")
            ):
                return False
            if await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                "WHERE parent_admission_id=$1) OR (NOT $3::bool AND EXISTS(SELECT 1 "
                "FROM vm_resource_reservations WHERE vm_uid::text=$2 "
                "AND state='teardown'))",
                admission_id,
                vm.get("vm_uid"),
                ended_job or decided_anew,
            ):
                return False
            if end_of_job:
                # The next clean-up of this end is bound to the marker anew.
                await conn.execute(
                    "UPDATE jobs SET context=context "
                    "#- '{_job_terminal_vm_cleanup,admission_id}' WHERE id=$1 AND "
                    "context->'_job_terminal_vm_cleanup'->>'admission_id'=$2",
                    owner_id,
                    str(admission_id),
                )
            return bool(
                await conn.fetchval(
                    "DELETE FROM vm_workspace_cleanup_admissions "
                    "WHERE id=$1 AND completed_at IS NULL RETURNING TRUE",
                    admission_id,
                )
            )

    async def take_back_session_vm_cleanup(
        self, admission_id: UUID, *, keep_for: Any = None
    ) -> bool:
        """Take back the reaper's open clean-up of a Session's VM that may retire.

        For a person who deletes the Session: what was done so far is in the
        VM's own record and in the receipt of its stop, and the Delete goes on
        from there. And for a purge from an older version, which no person asked
        for. ``keep_for`` is the identity of its VM: the keep of that VM then
        takes the purge's place in the same transaction. The two share their
        request ID, and without either nobody would remember the disk.

        False when nothing is open, or when the controller asked for its part of
        a purge: it has the order for the disk, so the purge is finished first.
        """
        async with self.db.acquire() as conn, conn.transaction():
            selected = await conn.fetchrow(
                "SELECT owner_id,pvc_uid FROM vm_workspace_cleanup_admissions "
                "WHERE id=$1 AND owner_kind='thread' AND source='lifecycle_vm_delete' "
                "AND parent_admission_id IS NULL AND completed_at IS NULL",
                admission_id,
            )
            if selected is None:
                return False
            # The lock order of admission: owner, disk, owner row, admission.
            lock_keys = [f"workspace-recovery:thread:{selected['owner_id']}"]
            if selected["pvc_uid"] is not None:
                lock_keys.append(f"workspace-recovery-pvc:{selected['pvc_uid']}")
            for lock_key in lock_keys:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lock_key
                )
            await conn.fetchrow(
                "SELECT id FROM threads WHERE id=$1 FOR UPDATE", selected["owner_id"]
            )
            if not await conn.fetchval(
                "DELETE FROM vm_workspace_cleanup_admissions a "
                "WHERE id=$1 AND completed_at IS NULL AND NOT EXISTS(SELECT 1 "
                "FROM vm_workspace_cleanup_admissions WHERE parent_admission_id=a.id) "
                "RETURNING TRUE",
                admission_id,
            ):
                return False
            if keep_for is not None:
                owner_id, pvc_uid, request_id, intent = lifecycle_vm_cleanup_identity(
                    owner_kind="thread",
                    owner_id=str(selected["owner_id"]),
                    identity=keep_for,
                    source="delete",
                    purge_disk=False,
                )
                permit = await self.acquire_cleanup_permit_on_conn(
                    conn,
                    owner_kind="thread",
                    owner_id=owner_id,
                    pvc_uid=pvc_uid,
                    request_id=request_id,
                    source="lifecycle_vm_delete",
                    intent_digest=cleanup_intent_digest(intent),
                )
                if not permit.allowed:
                    # Nothing changes, and the purge is not sent either.
                    raise WorkspaceRecoveryControlConflict(
                        "session_keep_refused",
                        f"The disk of this session cannot be kept now: {permit.reason}",
                    )
            return True

    async def take_back_job_vm_cleanup(
        self, job_id: str, identity: Any, *, _conn: Any = None
    ) -> bool:
        """Take back what the dispatcher, the reaper, the minute pass or "delete
        VM" has open for this VM.

        For a person who deletes the Job for good, and also when it has begun.
        What was done so far is in the VM's own record and in the receipt of its
        stop, and the person's clean-up goes on from there. PostgreSQL does not
        let a Delete purge a disk that the reaper's own clean-up kept.

        A Job that only waits has not ended, but the person has decided about it.
        It can still be resumed or started until the person's clean-up is
        admitted. Its VM is retiring by then, so it gets no farther than a new
        recycle, and the next Delete takes that back too.

        False when nothing is open, when a child of the controller or a proof
        refers to it, or when an older version may still be at it. Also for a
        cancelled Job of the shared pool with a charge: PostgreSQL admits no new
        clean-up there but the one that keeps the disk, so the open one is
        finished first.
        """
        if _conn is None:
            async with self.db.acquire() as conn:
                return await self.take_back_job_vm_cleanup(job_id, identity, _conn=conn)
        conn, owner_id = _conn, UUID(str(job_id))
        requests = []
        for purge_disk in (False, True):
            _owner, pvc_uid, request_id, intent = lifecycle_vm_cleanup_identity(
                owner_kind="job",
                owner_id=str(owner_id),
                identity=identity,
                source="delete",
                purge_disk=purge_disk,
            )
            requests.append((request_id, cleanup_intent_digest(intent)))
        # A Job that has ended is kept under the source of its own clean-up.
        requests += [
            vm_cleanup_request_identity(
                owner_kind="job",
                owner_id=job_id,
                identity=identity,
                source=source,
                purge_disk=False,
            )[2:4]
            for source in ("job_terminal_vm_release", *VM_RECYCLE_SOURCES)
        ]
        # "Delete VM" on a guest that does not answer. The Delete of the Job stops
        # such a VM from outside.
        requests.append(
            vm_cleanup_request_identity(
                owner_kind="job",
                owner_id=job_id,
                identity=identity,
                source="public_vm_delete",
                purge_disk=True,
            )[2:4]
        )
        try:
            async with conn.transaction():
                # The lock order of admission: owner, disk, owner row, admission.
                for lock_key in (
                    f"workspace-recovery:job:{owner_id}",
                    f"workspace-recovery-pvc:{pvc_uid}",
                ):
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        lock_key,
                    )
                may_go = await conn.fetchval(
                    "SELECT status::text=ANY($2) AND NOT "
                    "(status::text='cancelled' AND execution_lane='stateless' "
                    f"AND NOT {JOB_WITHOUT_CHARGE_SQL}) "
                    "FROM jobs WHERE id=$1 FOR UPDATE",
                    owner_id,
                    sorted(_ENDED_JOB_STATUSES | WAITING_JOB_STATUSES),
                )
                if may_go is not True:
                    return False
                admission_id = await conn.fetchval(
                    "SELECT a.id FROM vm_workspace_cleanup_admissions a "
                    "JOIN unnest($2::uuid[],$3::text[]) AS r(request_id,digest) "
                    "ON a.request_id=r.request_id AND a.intent_digest=r.digest "
                    "WHERE a.owner_kind='job' AND a.owner_id=$1 "
                    "AND a.parent_admission_id IS NULL AND a.completed_at IS NULL "
                    f"AND {_RECYCLE_WAS_LEFT_SQL.format('a')} FOR UPDATE OF a",
                    owner_id,
                    [request_id for request_id, _digest in requests],
                    [digest for _request_id, digest in requests],
                )
                if admission_id is None:
                    return False
                # The person's clean-up is bound to the marker anew.
                await conn.execute(
                    "UPDATE jobs SET context=context "
                    "#- '{_job_terminal_vm_cleanup,admission_id}' WHERE id=$1 AND "
                    "context->'_job_terminal_vm_cleanup'->>'admission_id'=$2",
                    owner_id,
                    str(admission_id),
                )
                await conn.execute(
                    "DELETE FROM vm_workspace_cleanup_admissions WHERE id=$1",
                    admission_id,
                )
                return True
        except asyncpg.IntegrityConstraintViolationError:
            # A child or a proof refers to it.
            return False

    async def take_back_job_vm_keep(
        self, job_id: str, identity: Any, *, store_configured: bool
    ) -> bool:
        """Take back the keep that SRW itself planned for exactly this VM and disk of
        an ended Job, also when it has begun, once the disk may go.

        Whether it may is read here, under the lock of the Job's row. Under the source
        of the reaper a keep can be from when the Job still waited. So that one is
        only taken back when the files are saved or nobody ever worked in the VM, and
        not because no store is configured.

        Never for a Job that a person deletes, or that is held for its disk, and never
        the keep of a sleep or of a Cancel that keeps the disk for a Resume.
        """
        from orchestrator.services.job_vm_final_save import given_up_by_person
        from orchestrator.services.job_workspace_restore_record import vm_disk_hold

        owner_id, pvc_uid, reapers, reapers_intent = lifecycle_vm_cleanup_identity(
            owner_kind="job",
            owner_id=str(job_id),
            identity=identity,
            source="delete",
            purge_disk=False,
        )
        _owner, _pvc_uid, ends, ends_digest, _intent = vm_cleanup_request_identity(
            owner_kind="job",
            owner_id=job_id,
            identity=identity,
            source="job_terminal_vm_release",
            purge_disk=False,
        )
        try:
            async with self.db.acquire() as conn, conn.transaction():
                # The lock order of admission: owner, disk, owner row, admission.
                for lock_key in (
                    f"workspace-recovery:job:{owner_id}",
                    f"workspace-recovery-pvc:{pvc_uid}",
                ):
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        lock_key,
                    )
                context = _json(
                    await conn.fetchval(
                        "SELECT context FROM jobs WHERE id=$1 "
                        "AND context #>> '{vm,provision_generation}'=$2 "
                        "AND context #>> '{vm,vm_uid}'=$3 "
                        "AND context #>> '{vm,rootdisk_pvc_uid}'=$4 FOR UPDATE",
                        owner_id,
                        identity.provision_generation,
                        identity.vm_uid,
                        identity.rootdisk_pvc_uid,
                    )
                )
                if not context or given_up_by_person(context) or vm_disk_hold(context):
                    return False
                keep = await conn.fetchrow(
                    "SELECT a.id,a.source FROM vm_workspace_cleanup_admissions a "
                    "WHERE a.owner_kind='job' AND a.owner_id=$1 AND a.pvc_uid=$2 "
                    "AND ((a.request_id=$3 AND a.intent_digest=$4) "
                    "OR (a.request_id=$5 AND a.intent_digest=$6)) "
                    "AND a.parent_admission_id IS NULL AND a.completed_at IS NULL "
                    "AND NOT EXISTS(SELECT 1 FROM vm_job_cancel_retention_authorities "
                    "WHERE cleanup_admission_id=a.id) FOR UPDATE OF a",
                    owner_id,
                    pvc_uid,
                    reapers,
                    cleanup_intent_digest(reapers_intent),
                    ends,
                    ends_digest,
                )
                if keep is None or await self._unsaved_job_disk(
                    conn,
                    owner_id,
                    store_configured=store_configured
                    or keep["source"] == "lifecycle_vm_delete",
                ):
                    return False
                # The purge is bound to the marker anew.
                await conn.execute(
                    "UPDATE jobs SET context=context "
                    "#- '{_job_terminal_vm_cleanup,admission_id}' WHERE id=$1 AND "
                    "context->'_job_terminal_vm_cleanup'->>'admission_id'=$2",
                    owner_id,
                    str(keep["id"]),
                )
                await conn.execute(
                    "DELETE FROM vm_workspace_cleanup_admissions WHERE id=$1",
                    keep["id"],
                )
                return True
        except asyncpg.IntegrityConstraintViolationError:
            # A child or a proof refers to it.
            return False

    async def open_lifecycle_vm_delete(
        self, *, owner_kind: str, owner_id: UUID, identity: Any, purge_disk: bool
    ) -> CleanupPermit | None:
        """The open keep or purge of exactly this VM, if there is one.

        A keep and a purge of one VM share their request ID; only the recorded
        intent tells them apart. Never issues an admission.
        """
        parsed_owner, pvc_uid, request_id, intent = lifecycle_vm_cleanup_identity(
            owner_kind=owner_kind,
            owner_id=str(owner_id),
            identity=identity,
            source="delete",
            purge_disk=purge_disk,
        )
        async with self.db.acquire() as conn:
            admission_id = await conn.fetchval(
                "SELECT id FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind=$1 AND owner_id=$2 AND request_id=$3 "
                "AND source='lifecycle_vm_delete' AND intent_digest=$4 "
                "AND pvc_uid IS NOT DISTINCT FROM $5 "
                "AND parent_admission_id IS NULL AND completed_at IS NULL",
                owner_kind,
                parsed_owner,
                request_id,
                cleanup_intent_digest(intent),
                pvc_uid,
            )
        if admission_id is None:
            return None
        return bind_vm_cleanup_permit(
            CleanupPermit(allowed=True, admission_id=admission_id),
            request_id=request_id,
            intent=intent,
        )

    async def acquire_cancelled_container_completion_replay(
        self, replay: Any
    ) -> CleanupPermit:
        """Reacquire only the selected original S36 after current queue proof."""
        from orchestrator.services.completion_teardown_replay import (
            CancelledContainerCompletionReplay,
            lock_completion_replay_owner,
            select_cancelled_container_completion_replay,
        )

        if not isinstance(replay, CancelledContainerCompletionReplay):
            return CleanupPermit(
                allowed=False, reason="completion_replay_identity_changed"
            )
        async with self.db.acquire() as conn, conn.transaction():
            await lock_completion_replay_owner(conn, replay)
            if (
                await select_cancelled_container_completion_replay(
                    conn, replay.job_id, expected=replay, allow_completed=True
                )
                is None
            ):
                return CleanupPermit(
                    allowed=False, reason="completion_replay_identity_changed"
                )
            permit = await self.acquire_cleanup_permit_on_conn(
                conn,
                owner_kind="job",
                owner_id=replay.job_id,
                pvc_uid=None,
                request_id=replay.request_id,
                source="completion_workspace_teardown",
                intent_digest=replay.intent_digest,
                revalidate_completed=True,
            )
            if permit.admission_id != replay.admission_id:
                return CleanupPermit(
                    allowed=False, reason="completion_replay_identity_changed"
                )
            return permit

    async def complete_cancelled_container_completion_replay(self, replay: Any) -> bool:
        """Acknowledge the original S36 only after archive and current proof."""
        from orchestrator.services.completion_teardown_replay import (
            CancelledContainerCompletionReplay,
            lock_completion_replay_owner,
            select_cancelled_container_completion_replay,
        )

        if not isinstance(replay, CancelledContainerCompletionReplay):
            return False
        async with self.db.acquire() as conn, conn.transaction():
            await lock_completion_replay_owner(conn, replay)
            if (
                await select_cancelled_container_completion_replay(
                    conn, replay.job_id, expected=replay, allow_completed=True
                )
                is None
            ):
                return False
            row = await conn.fetchrow(
                "SELECT completed_at,outcome FROM vm_workspace_cleanup_admissions "
                "WHERE id=$1 AND owner_kind='job' AND owner_id=$2 "
                "AND source='completion_workspace_teardown' AND request_id=$3 "
                "AND intent_digest=$4 AND pvc_uid IS NULL AND parent_admission_id IS NULL FOR UPDATE",
                replay.admission_id,
                replay.job_id,
                replay.request_id,
                replay.intent_digest,
            )
            if row is None:
                return False
            if row["completed_at"] is not None:
                return row["outcome"] == "completed"
            await conn.execute(
                "UPDATE vm_workspace_cleanup_admissions "
                "SET completed_at=clock_timestamp(),outcome='completed' WHERE id=$1",
                replay.admission_id,
            )
            return True

    async def complete_settled_container_completion_leftover(
        self, job_id: UUID, refusing_admission_id: UUID
    ) -> bool:
        """Complete the job's leftover legacy completion admission once its
        workspace is proven released. True only when this call completed it.

        ``refusing_admission_id`` is the open admission that refused the
        caller. A lock-free read first asks whether it can be the leftover at
        all: this job's, open, the legacy identity with no claim UID and no
        parent, on a job without a VM whose cleanup is not the cancel replay's.
        When it cannot, the answer is False before any lock is taken, so VM
        Deletes and the cancel settle loop take no lock here. That read is an
        early exit and never a grant: everything is proven again under locks.

        One transaction, in the lock order of ``acquire_cleanup_permit_on_conn``
        and the queue-before-jobs order: owner advisory locks, the queue row,
        the jobs row, then the proof. It never admits and never calls the
        cluster; ``outcome='completed'`` is what a replay of the legacy
        teardown writes.
        """
        from orchestrator.services.completion_teardown_replay import (
            legacy_completion_cleanup_identity,
            select_settled_container_completion_leftover,
        )

        request_id, intent_digest = legacy_completion_cleanup_identity(job_id)
        async with self.db.acquire() as conn:
            could_be_leftover = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions a "
                "JOIN jobs j ON j.id=a.owner_id "
                "WHERE a.id=$1 AND a.owner_kind='job' AND a.owner_id=$2 "
                "AND a.completed_at IS NULL "
                "AND a.source='completion_workspace_teardown' "
                "AND a.request_id=$3 AND a.intent_digest=$4 "
                "AND a.pvc_uid IS NULL AND a.parent_admission_id IS NULL "
                "AND COALESCE(j.context->'vm','{}'::jsonb)='{}'::jsonb "
                "AND NOT (j.context ? '_stateless_cancel_cleanup_pending'))",
                refusing_admission_id,
                job_id,
                request_id,
                intent_digest,
            )
            if not could_be_leftover:
                return False
            async with conn.transaction():
                membership = await conn.fetchrow(
                    "SELECT parent_job_id FROM jobs WHERE id=$1", job_id
                )
                if membership is None:
                    return False
                owner_locks = {("job", job_id)}
                if membership["parent_job_id"] is not None:
                    owner_locks.add(("job", membership["parent_job_id"]))
                for kind, identifier in sorted(owner_locks):
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                        f"workspace-recovery:{kind}:{identifier}",
                    )
                await conn.fetchrow(
                    "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                    job_id,
                )
                locked = await conn.fetchrow(
                    "SELECT parent_job_id FROM jobs WHERE id=$1 FOR UPDATE", job_id
                )
                if (
                    locked is None
                    or locked["parent_job_id"] != membership["parent_job_id"]
                ):
                    return False
                admission_id = await select_settled_container_completion_leftover(
                    conn, job_id
                )
                if admission_id is None:
                    return False
                completed = await conn.fetchval(
                    "UPDATE vm_workspace_cleanup_admissions "
                    "SET completed_at=clock_timestamp(),outcome='completed' "
                    "WHERE id=$1 AND completed_at IS NULL RETURNING id",
                    admission_id,
                )
        if completed is None:
            return False
        logger.info(
            "Job %s: the cleanup admission %s of its completion teardown stayed "
            "open after its workspace was released; it is completed now",
            job_id,
            admission_id,
        )
        return True

    async def cleanup_was_admitted(
        self, *, owner_kind: str, owner_id: UUID, request_id: UUID
    ) -> bool:
        """Whether this request was admitted before, open or completed."""
        async with self.db.acquire() as conn:
            return await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind=$1 AND owner_id=$2 AND request_id=$3)",
                owner_kind,
                owner_id,
                request_id,
            )

    async def open_job_terminal_keep(self, job_id: str, identity: Any) -> bool:
        """An open ``job_terminal_vm_release`` of exactly this VM keeps its disk.

        A keep and a purge have the same request ID; only the recorded intent
        tells them apart. Asking for the other one is refused.
        """
        return (
            await self._open_job_terminal_release(job_id, identity, purge_disk=False)
            is not None
        )

    async def open_job_terminal_purge(self, job_id: str, identity: Any) -> UUID | None:
        """The open ``job_terminal_vm_release`` that takes the disk of this VM."""
        return await self._open_job_terminal_release(job_id, identity, purge_disk=True)

    async def _open_job_terminal_release(
        self, job_id: str, identity: Any, *, purge_disk: bool
    ) -> UUID | None:
        owner_id, _pvc_uid, request_id, intent_digest, _ = vm_cleanup_request_identity(
            owner_kind="job",
            owner_id=job_id,
            identity=identity,
            source="job_terminal_vm_release",
            purge_disk=purge_disk,
        )
        async with self.db.acquire() as conn:
            return await conn.fetchval(
                "SELECT id FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind='job' AND owner_id=$1 AND request_id=$2 "
                "AND intent_digest=$3 AND completed_at IS NULL",
                owner_id,
                request_id,
                intent_digest,
            )

    async def withdraw_unsent_job_terminal_purge(
        self,
        job_id: str,
        identity: Any,
        *,
        store_configured: bool,
        decided_anew: bool = False,
    ) -> bool:
        """Take back the open purge of the end of this Job when it may not go on.

        It was granted before the Job went on, by a Delete that was refused, or by
        a version that did not ask for the proof.
        """
        admission_id = await self.open_job_terminal_purge(job_id, identity)
        if admission_id is None:
            return False
        try:
            return await self.withdraw_unsent_lifecycle_vm_delete(
                admission_id,
                purge_disk=True,
                store_configured=store_configured,
                decided_anew=decided_anew,
            )
        except asyncpg.ForeignKeyViolationError:
            # The stop of the VM is recorded for it, so it was sent.
            return False

    @staticmethod
    async def _child_uses_job_vm(conn: Any, job_id: UUID) -> bool:
        """Whether a child that has not ended works in the VM of this locked Job."""
        from orchestrator.services.job_vm_final_save import OTHER_WRITERS_SQL

        others = await conn.fetchval(
            f"SELECT {OTHER_WRITERS_SQL} FROM jobs WHERE id=$1", job_id
        )
        return bool((_json(others) or {}).get("running"))

    @staticmethod
    async def _unsaved_job_disk(
        conn: Any, job_id: UUID, *, store_configured: bool
    ) -> str | None:
        """Why the disk of this locked Job may not go. Without a Job it may."""
        from orchestrator.services.job_vm_final_save import (
            OTHER_WRITERS_SQL,
            job_disk_decision,
        )

        job = await conn.fetchrow(
            f"SELECT status::text AS status,context,{OTHER_WRITERS_SQL} AS others "
            "FROM jobs WHERE id=$1",
            job_id,
        )
        if job is None:
            return None
        if job["status"] not in _ENDED_JOB_STATUSES:
            return "job_not_ended"
        decision = job_disk_decision(
            _json(job["context"]) or {},
            store_configured=store_configured,
            others=job["others"],
        )
        return None if decision == "purge" else "disk_not_saved"

    @staticmethod
    async def _only_a_delete_takes_the_disk(
        conn: Any, job_id: UUID, pvc_uid: UUID | None
    ) -> bool:
        """Whether this Job ended while its VM slept, or its final review was
        approved, and the creation of no other VM has begun since.

        Its disk was kept then, saved or not, and with or without a snapshot store.
        A sleep that is still open counts too: the background pass has yet to close
        it.
        """
        if not await conn.fetchval(
            "SELECT to_regclass('public.vm_idle_operations') IS NOT NULL"
        ):
            return False
        return bool(
            await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_idle_operations o "
                "JOIN jobs j ON j.id=o.owner_id "
                "AND j.status IN ('completed','failed','cancelled') "
                "WHERE o.owner_kind='job' AND o.owner_id=$1 "
                "AND ($2::uuid IS NULL OR o.pvc_uid=$2) AND (o.closed_at IS NULL "
                "OR o.provision_generation::text="
                "j.context #>> '{vm,provision_generation}' "
                "AND (o.storage_disposition='retention_unknown' "
                "OR o.phase='superseded') "
                # This VM was never stopped by the sleep: its disk was not kept.
                "AND NOT (o.phase='superseded' "
                "AND o.reason IS NOT DISTINCT FROM 'disk_goes_with_vm')))",
                job_id,
                pvc_uid,
            )
        )

    @staticmethod
    async def _disk_delete_was_asked_for(
        conn: Any, job_id: UUID, pvc_uid: UUID | None
    ) -> bool:
        """Whether somebody ordered the controller to delete exactly this disk.

        Such an order has no clean-up of its own and looks like the controller's
        own sweep: a person deletes a retained workspace, or the operator's VM
        gate deletes its test Job. Both are recorded before they are sent.
        """
        return bool(
            await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM srw_workspace_instances "
                "WHERE pvc_uid=$2 AND status='Deleting') OR EXISTS(SELECT 1 "
                "FROM jobs WHERE id=$1 AND context->"
                "'vm_workspace_recovery_gate_purge'->'uids'->>'pvc'=$2)",
                job_id,
                str(pvc_uid),
            )
        )

    async def acquire_cleanup_permit_on_conn(
        self,
        conn: Any,
        *,
        owner_kind: str,
        owner_id: UUID,
        pvc_uid: UUID | None,
        request_id: UUID,
        source: str,
        intent_digest: str,
        revalidate_completed: bool = False,
        parent_cleanup: Mapping[str, Any] | None = None,
        parent_provision_generation: str | None = None,
        expected_vm_uid: str | None = None,
        purge_successor: tuple[str, UUID] | None = None,
        ended_owner_only: bool = False,
        purges_job_disk: bool = False,
        store_configured: bool = True,
        _retained_purge_bootstrap: Any = None,
    ) -> CleanupPermit:
        """Serialize destructive admission with recovery and its exact disk pin.

        A ``lifecycle_vm_*`` source acts on a listing that is minutes old once a
        save has run, so the locked owner is read again: a Job that runs or is
        about to, and a Session that has not ended, keep their VM. With
        ``ended_owner_only`` (the end of a Job, or a purge of its disk) the Job
        must have ended, and no child may work in its VM any more; that is asked
        for every source.

        ``purges_job_disk``: this clean-up deletes the disk of a Job and is not
        a person's delete. A new one is refused until the files are proven
        saved (``job_vm_final_save``); an open one was granted under this rule
        and is only repeated. ``store_configured`` is False when there is no
        snapshot store at all.

        The controller's own sweep never takes the disk of a Session that still
        exists, ended or asleep: only a person's Delete does, and that comes
        with its parent. An open one from before this rule is only repeated.
        The same holds for the disk of a Job that ended while its VM slept, for
        that sweep and for ours (``_only_a_delete_takes_the_disk``).

        ``purge_successor`` is ``(keep_digest, successor_request_id)``: when
        ``request_id`` already holds exactly that keep admission for this owner,
        PVC and source, the purge is admitted under the successor ID instead
        (``acquire_pinned_thread_retirement_cleanup_permit``).
        """

        if not isinstance(intent_digest, str) or not intent_digest:
            raise ValueError("cleanup intent digest must be nonempty")
        if source == "controller_creation_rootdisk_delete" and (
            not isinstance(parent_cleanup, Mapping)
            or parent_cleanup.get("kind") != "creation_disposition"
        ):
            return CleanupPermit(
                allowed=False, reason="parent_cleanup_identity_changed"
            )
        parent_identity = None
        if parent_cleanup is not None:
            parent_identity = _parent_cleanup_identity(
                parent_cleanup,
                owner_kind=owner_kind,
                owner_id=owner_id,
                pvc_uid=pvc_uid,
                provision_generation=parent_provision_generation,
                expected_vm_uid=expected_vm_uid,
            )
            expected_source = (
                "controller_creation_rootdisk_delete"
                if parent_cleanup.get("kind") == "creation_disposition"
                else "controller_rootdisk_delete"
            )
            if source != expected_source or parent_identity is None:
                return CleanupPermit(
                    allowed=False, reason="parent_cleanup_identity_changed"
                )
        parent_id = parent_identity[0] if parent_identity is not None else None

        owner_locks = {(owner_kind, owner_id)}
        if owner_kind == "job":
            membership = await conn.fetchrow(
                "SELECT parent_job_id,context FROM jobs WHERE id=$1",
                owner_id,
            )
            owner_locks.add(("job", owner_id))
            if membership is not None and membership["parent_job_id"] is not None:
                owner_locks.add(("job", membership["parent_job_id"]))
        for kind, identifier in sorted(owner_locks):
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                f"workspace-recovery:{kind}:{identifier}",
            )
        if pvc_uid is not None:
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                f"workspace-recovery-pvc:{pvc_uid}",
            )
        if owner_kind == "job":
            membership = await conn.fetchrow(
                "SELECT parent_job_id,context FROM jobs WHERE id=$1",
                owner_id,
            )
            if membership is not None:
                canonical_owner, ambiguous = _job_workspace_owner(owner_id, membership)
                if ambiguous or ("job", canonical_owner) not in owner_locks:
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_owner_changed",
                        "Canonical workspace ownership changed during cleanup admission.",
                    )
                owner_id = canonical_owner
        if owner_kind == "job" and (
            source.startswith("lifecycle_vm_") or ended_owner_only
        ):
            # The idle releaser owns the exact agent-first, then VM-stop path.
            # Share its Job row lock so a cleanup admitted first is seen by
            # nomination, and nomination first makes ordinary cleanup stand
            # down even when it is replaying an earlier request ID.
            current = await conn.fetchrow(
                "SELECT status::text AS status,assigned_agent_id,freeze_data "
                "FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if current is not None:
                refusal = _lifecycle_owner_refusal(
                    "job", current, ended_only=ended_owner_only
                )
                if refusal is not None:
                    return CleanupPermit(allowed=False, reason=refusal)
            if (
                await conn.fetchval(
                    "SELECT to_regclass('public.pinned_job_deliveries') IS NOT NULL"
                )
                and await conn.fetchval(
                    "SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' "
                    "AND owner_id=$1 AND release_kind='pinned_job' "
                    "AND closed_at IS NULL LIMIT 1",
                    owner_id,
                )
                is not None
            ):
                return CleanupPermit(allowed=False, reason="pinned_job_idle_owned")
        if source != "vm_idle_release":
            # Operation leases are admitted under the owner row lock.  Take
            # that same lock before issuing a physical cleanup permit; an
            # edit already in flight wins with a bounded hold, and a cleanup
            # permit that won first is seen by new IDE operation admission.
            if owner_kind == "job":
                await conn.fetchrow(
                    "SELECT id FROM jobs WHERE id=$1 FOR UPDATE", owner_id
                )
            elif owner_kind == "thread":
                session = await conn.fetchrow(
                    "SELECT status::text AS status FROM threads WHERE id=$1 FOR UPDATE",
                    owner_id,
                )
                if source.startswith("lifecycle_vm_") and session is not None:
                    refusal = _lifecycle_owner_refusal(
                        "thread", session, ended_only=ended_owner_only
                    )
                    if refusal is not None:
                        return CleanupPermit(allowed=False, reason=refusal)
            if await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_idle_access_leases "
                "WHERE owner_kind=$1 AND owner_id=$2 AND closed_at IS NULL "
                "AND expires_at>clock_timestamp())",
                owner_kind,
                owner_id,
            ):
                wake_scope = None
                if (
                    owner_kind in {"job", "thread"}
                    and source == "controller_vm_create"
                    and parent_id is None
                ):
                    from orchestrator.services.vm_creation_retry_store import (
                        VMCreationRetryStore,
                    )

                    retries = VMCreationRetryStore(self.db)
                    # Access waiting for the one successor of an idle wake
                    # cannot use the stopped VM; only that successor may
                    # ignore it (a Job's and a VM Session's wake alike).
                    scope_of = (
                        retries.idle_wake_access_scope_on_conn
                        if owner_kind == "job"
                        else retries.thread_idle_wake_access_scope_on_conn
                    )
                    wake_scope = await scope_of(
                        conn,
                        owner_id=owner_id,
                        pvc_uid=pvc_uid,
                        reservation_request_id=request_id,
                        intent_digest=intent_digest,
                    )
                if wake_scope is None or await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_idle_access_leases "
                    "WHERE owner_kind=$1 AND owner_id=$2 AND closed_at IS NULL "
                    "AND expires_at>clock_timestamp() AND (wake_id IS DISTINCT FROM $3 "
                    "OR provision_generation IS DISTINCT FROM $4 OR vm_uid IS DISTINCT FROM $5))",
                    owner_kind,
                    owner_id,
                    wake_scope["wake_id"],
                    wake_scope["provision_generation"],
                    wake_scope["vm_uid"],
                ):
                    return CleanupPermit(
                        allowed=False, reason="active_workspace_access"
                    )
        if (
            owner_kind == "job"
            and source == "completion_workspace_teardown"
            and await conn.fetchval(
                "SELECT to_regclass('public.vm_idle_operations') IS NOT NULL"
            )
            and await conn.fetchval(
                "SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' "
                "AND owner_id=$1 AND ($2::uuid IS NULL OR pvc_uid=$2) "
                "AND (storage_disposition='retention_unknown' "
                # The Job ended in its sleep, and has had no VM since.
                "OR phase='superseded' AND reason IS DISTINCT FROM 'disk_goes_with_vm' "
                "AND provision_generation::text=(SELECT context #>> "
                "'{vm,provision_generation}' FROM jobs WHERE id=$1)) LIMIT 1",
                owner_id,
                pvc_uid,
            )
            is not None
        ):
            return CleanupPermit(allowed=False, reason="terminal_retention_unknown")
        if (
            parent_id is not None
            and await conn.fetchval(
                "SELECT source FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent_id,
            )
            == "pinned_thread_retained_disk_purge"
        ):
            from orchestrator.services.vm_thread_retained_disk_purge import (
                validate_retained_disk_parent,
            )

            await validate_retained_disk_parent(conn, parent_id)
        if (
            parent_id is not None
            and await conn.fetchval(
                "SELECT source FROM vm_workspace_cleanup_admissions WHERE id=$1",
                parent_id,
            )
            == "public_vm_delete"
            and await conn.fetchval(
                "SELECT to_regclass('public.vm_job_retained_disk_purge_authorities') "
                "IS NOT NULL"
            )
            and await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_job_retained_disk_purge_authorities "
                "WHERE cleanup_admission_id=$1)",
                parent_id,
            )
        ):
            from orchestrator.services.vm_job_retained_disk_purge import (
                validate_job_retained_disk_parent,
            )

            await validate_job_retained_disk_parent(conn, parent_id)
        from orchestrator.services.vm_job_cancel_retention import (
            guard_retention_cleanup_on_conn,
        )

        try:
            await guard_retention_cleanup_on_conn(
                conn,
                owner_kind=owner_kind,
                owner_id=owner_id,
                pvc_uid=pvc_uid,
                source=source,
                request_id=request_id,
                intent_digest=intent_digest,
                parent_admission_id=parent_id,
                bootstrap=_retained_purge_bootstrap,
            )
        except ResourceAdmissionError as exc:
            return CleanupPermit(allowed=False, reason=str(exc))
        prior = await conn.fetchrow(
            "SELECT id,completed_at,pvc_uid,source,intent_digest,outcome,parent_admission_id "
            "FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind=$1 AND owner_id=$2 AND request_id=$3 FOR UPDATE",
            owner_kind,
            owner_id,
            request_id,
        )
        admitted_request_id = None
        if (
            purge_successor is not None
            and parent_cleanup is None
            and prior is not None
            and prior["intent_digest"] == purge_successor[0]
            and prior["source"] == source
            and prior["pvc_uid"] == pvc_uid
            and prior["parent_admission_id"] is None
        ):
            # The shared ID recorded this identity's keep; the purge is the
            # distinct later operation and owns its own deterministic ID.
            request_id = admitted_request_id = purge_successor[1]
            prior = await conn.fetchrow(
                "SELECT id,completed_at,pvc_uid,source,intent_digest,outcome,"
                "parent_admission_id FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind=$1 AND owner_id=$2 AND request_id=$3 FOR UPDATE",
                owner_kind,
                owner_id,
                request_id,
            )
        if parent_identity is not None:
            parent = await conn.fetchrow(
                "SELECT owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,completed_at,parent_admission_id "
                "FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
                parent_id,
            )
            if (
                parent is None
                or (parent["completed_at"] is not None and prior is None)
                or parent["parent_admission_id"] is not None
                or parent["owner_kind"] != owner_kind
                or parent["owner_id"] != owner_id
                or parent["pvc_uid"] != pvc_uid
                or parent["request_id"] != parent_identity[1]
                or parent["intent_digest"] != parent_identity[2]
                or parent["source"] != parent_identity[3]
            ):
                return CleanupPermit(
                    allowed=False, reason="parent_cleanup_identity_changed"
                )
        if (
            parent_cleanup is not None
            and parent_cleanup.get("kind") == "creation_disposition"
        ):
            from orchestrator.services.vm_creation_disposition_cleanup import (
                validate_disposition_child,
            )

            if not await validate_disposition_child(
                conn,
                parent_cleanup,
                owner_kind=owner_kind,
                owner_id=owner_id,
                pvc_uid=pvc_uid,
                request_id=request_id,
                source=source,
                intent_digest=intent_digest,
                provision_generation=parent_provision_generation,
                expected_vm_uid=expected_vm_uid,
            ):
                return CleanupPermit(
                    allowed=False, reason="parent_cleanup_identity_changed"
                )
        if prior is not None:
            if (
                prior["pvc_uid"] != pvc_uid
                or prior["source"] != source
                or prior["intent_digest"] != intent_digest
                or prior["parent_admission_id"] != parent_id
            ):
                raise WorkspaceRecoveryControlConflict(
                    "cleanup_request_id_reused",
                    "Cleanup request ID was already used with different resource intent.",
                )
            if prior["completed_at"] is not None and revalidate_completed:
                later_recovery = await conn.fetchrow(
                    "SELECT r.id FROM vm_workspace_recoveries r "
                    "LEFT JOIN vm_workspace_recovery_retention_pins pin "
                    "ON pin.recovery_id=r.id AND pin.released_at IS NULL "
                    "WHERE r.resolved_at IS NULL AND ((r.owner_kind=$1 AND r.owner_id=$2) "
                    "OR ($3::uuid IS NOT NULL AND pin.pvc_uid=$3)) FOR UPDATE OF r",
                    owner_kind,
                    owner_id,
                    pvc_uid,
                )
                if later_recovery is not None:
                    return CleanupPermit(
                        allowed=False,
                        recovery_id=later_recovery["id"],
                        reason="workspace_recovery_unresolved",
                    )
                later_cleanup = await conn.fetchrow(
                    "SELECT id FROM vm_workspace_cleanup_admissions "
                    "WHERE id<>$1 AND ((owner_kind=$2 AND owner_id=$3) "
                    "OR ($4::uuid IS NOT NULL AND pvc_uid=$4)) "
                    "AND completed_at IS NULL AND ($5::uuid IS NULL OR id<>$5) FOR UPDATE",
                    prior["id"],
                    owner_kind,
                    owner_id,
                    pvc_uid,
                    parent_id
                    if parent_cleanup is not None
                    and parent_cleanup.get("kind") == "creation_disposition"
                    else None,
                )
                if later_cleanup is not None:
                    return CleanupPermit(
                        allowed=False,
                        admission_id=later_cleanup["id"],
                        reason="workspace_cleanup_already_admitted",
                    )
            return CleanupPermit(
                allowed=True,
                admission_id=prior["id"],
                reason=(
                    None
                    if prior["completed_at"] is None
                    else "cleanup_request_already_completed"
                ),
                completed_outcome=(
                    prior["outcome"] if prior["completed_at"] is not None else None
                ),
                request_id=admitted_request_id,
            )
        # Two sweeps look for kept disks: the orchestrator's, and the controller's
        # own. Asked after the replay, because one that has begun must come to its
        # end: open, it holds Resume and Delete.
        controllers_sweep = source == "controller_rootdisk_delete" and parent_id is None
        if (
            owner_kind == "job"
            and (controllers_sweep or source == "lifecycle_vm_kept_disk")
            and await self._only_a_delete_takes_the_disk(conn, owner_id, pvc_uid)
            and not (
                controllers_sweep
                and await self._disk_delete_was_asked_for(conn, owner_id, pvc_uid)
            )
        ):
            return CleanupPermit(allowed=False, reason="terminal_retention_unknown")
        if (
            owner_kind == "job"
            and ended_owner_only
            and await self._child_uses_job_vm(conn, owner_id)
        ):
            return CleanupPermit(allowed=False, reason=CHILD_USES_VM)
        if (
            owner_kind == "job"
            and ended_owner_only
            and await conn.fetchval(
                f"SELECT {CANCELLED_AGENT_WORKS_SQL} FROM jobs WHERE id=$1", owner_id
            )
        ):
            return CleanupPermit(allowed=False, reason=AGENT_USES_VM)
        active_cleanup = await conn.fetchrow(
            "SELECT id FROM vm_workspace_cleanup_admissions "
            "WHERE ((owner_kind=$1 AND owner_id=$2) "
            "OR ($3::uuid IS NOT NULL AND pvc_uid=$3)) "
            "AND completed_at IS NULL AND ($4::uuid IS NULL OR id<>$4) FOR UPDATE",
            owner_kind,
            owner_id,
            pvc_uid,
            parent_id,
        )
        if active_cleanup is not None:
            permit = CleanupPermit(
                allowed=False,
                admission_id=active_cleanup["id"],
                reason="workspace_cleanup_already_admitted",
            )
            self._emit(
                event="cleanup_blocked",
                state="recovering_workspace",
                phase="reconciling_outcome",
                code="none",
                result="blocked",
                reason=permit.reason,
                cleanup_blocker=permit.reason,
                job_id=owner_id if owner_kind == "job" else None,
                pvc_uid=pvc_uid,
            )
            return permit
        recovery = await conn.fetchrow(
            "SELECT r.id FROM vm_workspace_recoveries r "
            "LEFT JOIN vm_workspace_recovery_retention_pins pin "
            "ON pin.recovery_id=r.id AND pin.released_at IS NULL "
            "WHERE r.resolved_at IS NULL AND ((r.owner_kind=$1 AND r.owner_id=$2) "
            "OR ($3::uuid IS NOT NULL AND pin.pvc_uid=$3)) FOR UPDATE OF r",
            owner_kind,
            owner_id,
            pvc_uid,
        )
        if recovery is not None:
            permit = CleanupPermit(
                allowed=False,
                recovery_id=recovery["id"],
                reason="workspace_recovery_unresolved",
            )
            self._emit(
                event="cleanup_blocked",
                state="recovering_workspace",
                phase="reconciling_outcome",
                code="none",
                result="blocked",
                reason=permit.reason,
                cleanup_blocker=permit.reason,
                operation_id=permit.recovery_id,
                job_id=owner_id if owner_kind == "job" else None,
                pvc_uid=pvc_uid,
            )
            return permit
        if owner_kind == "job" and purges_job_disk:
            refusal = await self._unsaved_job_disk(
                conn, owner_id, store_configured=store_configured
            )
            if refusal is not None and not (
                source == "controller_rootdisk_delete"
                and await self._disk_delete_was_asked_for(conn, owner_id, pvc_uid)
            ):
                return CleanupPermit(allowed=False, reason=refusal)
        if (
            owner_kind == "thread"
            and source == "controller_rootdisk_delete"
            and parent_id is None
            and session is not None
        ):
            return CleanupPermit(allowed=False, reason="session_not_deleted")
        admission_id = uuid4()
        await conn.execute(
            "INSERT INTO vm_workspace_cleanup_admissions "
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,parent_admission_id) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            admission_id,
            owner_kind,
            owner_id,
            pvc_uid,
            source,
            request_id,
            intent_digest,
            parent_id,
        )
        return CleanupPermit(
            allowed=True, admission_id=admission_id, request_id=admitted_request_id
        )

    async def complete_cleanup_permit(
        self,
        admission_id: UUID,
        *,
        outcome: str,
        request_id: UUID | None = None,
        intent_digest: str | None = None,
    ) -> bool:
        if not outcome:
            raise ValueError("cleanup outcome must be nonempty")
        if (request_id is None) != (intent_digest is None):
            raise ValueError(
                "cleanup request ID and intent digest must be supplied together"
            )
        async with self.db.acquire() as conn:
            async with conn.transaction():
                # Cleanup writes now share the retention guard's owner/PVC
                # locks. Take them before the child row, matching admission and
                # parent validation; row-first completion can deadlock with a
                # validator that already owns those advisory locks.
                identity = await conn.fetchrow(
                    "SELECT owner_kind,owner_id,pvc_uid,source,request_id,"
                    "intent_digest,parent_admission_id "
                    "FROM vm_workspace_cleanup_admissions WHERE id=$1",
                    admission_id,
                )
                if identity is None:
                    return False
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                    f"workspace-recovery:{identity['owner_kind']}:{identity['owner_id']}",
                )
                if identity["pvc_uid"] is not None:
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                        f"workspace-recovery-pvc:{identity['pvc_uid']}",
                    )
                row = await conn.fetchrow(
                    "SELECT owner_kind,owner_id,pvc_uid,source,request_id,"
                    "intent_digest,parent_admission_id,completed_at,outcome "
                    "FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
                    admission_id,
                )
                if row is None or any(
                    row[key] != identity[key] for key in identity.keys()
                ):
                    return False
                if (
                    row is not None
                    and row.get("source") == "pinned_thread_retained_disk_purge"
                ):
                    raise ResourceAdmissionError("retained_disk_binding_required")
                if (
                    row is not None
                    and row.get("source") == "public_vm_delete"
                    and await conn.fetchval(
                        "SELECT to_regclass('public.vm_job_retained_disk_purge_authorities') "
                        "IS NOT NULL"
                    )
                    and await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM vm_job_retained_disk_purge_authorities "
                        "WHERE cleanup_admission_id=$1)",
                        admission_id,
                    )
                ):
                    raise ResourceAdmissionError("retained_disk_binding_required")
                # VM create adoption/non-issuance is settled atomically with
                # its retry ledger, never through generic cleanup completion.
                if row is not None and row.get("source") == "controller_vm_create":
                    return False
                if row is None or (
                    request_id is not None
                    and (
                        row["request_id"] != request_id
                        or row["intent_digest"] != intent_digest
                    )
                ):
                    return False
                if row["completed_at"] is not None:
                    return row["outcome"] == outcome
                await conn.execute(
                    "UPDATE vm_workspace_cleanup_admissions "
                    "SET completed_at=clock_timestamp(),outcome=$2 WHERE id=$1",
                    admission_id,
                    outcome,
                )
                return True

    async def settle_never_issued_job_terminal(
        self,
        job_id: str,
        *,
        provision_generation: str,
    ) -> UUID:
        """Settle one cancelled Job's exact never-issued VM parent and projection.

        This is logical non-issuance, not physical stop attestation. The normal
        caller still owns checkpoint pruning, archive order and Cancel marker
        clearing. A failed source check rolls back even a fresh parent admit.
        """
        from types import SimpleNamespace
        from orchestrator.services.vm_creation_preflight import (
            _execution_binding,
            _preflight,
        )
        from shared.vm_creation_retry import canonical_request_digest
        from shared.vm_creation_issuance import canonical_configuration_digest

        try:
            owner_id = UUID(job_id)
            generation = UUID(provision_generation)
            if str(owner_id) != job_id or str(generation) != provision_generation:
                raise ValueError
        except (TypeError, ValueError, AttributeError):
            raise ResourceAdmissionError(
                "job_vm_never_issued_source_unproven"
            ) from None
        _, _, request_id, digest, _ = vm_cleanup_request_identity(
            owner_kind="job",
            owner_id=owner_id,
            identity=SimpleNamespace(
                provision_generation=str(generation),
                vm_uid=None,
                rootdisk_pvc_uid=None,
            ),
            source="job_terminal_vm_release",
            purge_disk=True,
        )
        async with self.db.acquire() as conn, conn.transaction():
            # The established recovery admission takes owner advisory/row
            # locks before the parent, then retry and waiter locks follow.
            permit = await self.acquire_cleanup_permit_on_conn(
                conn,
                owner_kind="job",
                owner_id=owner_id,
                pvc_uid=None,
                request_id=request_id,
                source="job_terminal_vm_release",
                intent_digest=digest,
            )
            if not permit.allowed or permit.admission_id is None:
                raise ResourceAdmissionError("job_vm_never_issued_parent_unproven")
            parent = await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
                permit.admission_id,
            )
            job = await conn.fetchrow(
                "SELECT * FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            retry = await conn.fetchrow(
                "SELECT * FROM vm_creation_retries WHERE owner_kind='job' "
                "AND job_id=$1 AND provision_generation=$2 FOR UPDATE",
                owner_id,
                generation,
            )
            if retry is None:
                raise ResourceAdmissionError("job_vm_never_issued_source_unproven")
            waiter = await conn.fetchrow(
                "SELECT * FROM vm_resource_waiters WHERE request_id=$1 FOR UPDATE",
                retry["request_id"],
            )
            queue = await conn.fetchrow(
                "SELECT state FROM run_queue WHERE unit_id=$1 "
                "AND unit_kind='worker_batch'",
                owner_id,
            )
            execution = await conn.fetchrow(
                "SELECT *, CASE WHEN resolved->'spec'->>'timeoutSeconds' IS NULL "
                "THEN NULL ELSE created_at+((resolved->'spec'->>'timeoutSeconds')::double precision "
                "* interval '1 second') END AS deadline "
                "FROM srw_execution_specs WHERE work_kind='Job' AND work_id=$1 "
                "FOR SHARE",
                owner_id,
            )
            # The source predicate below is about every generation. Block
            # mutations of existing child evidence while it is evaluated;
            # 0327's INSERT guards serialize rows without a Job FK with the
            # locked owner, including repository and execution writers.
            await conn.fetch(
                "SELECT lease_token FROM worker_batch_attempts WHERE job_id=$1 "
                "ORDER BY lease_token FOR SHARE",
                owner_id,
            )
            await conn.fetch(
                "SELECT id FROM managed_repository_creation_intents "
                "WHERE authority_kind='job' AND authority_id=$1 "
                "ORDER BY id FOR SHARE",
                owner_id,
            )
            await conn.fetch(
                "SELECT id FROM managed_repository_authorities "
                "WHERE authority_kind='job' AND authority_id=$1 "
                "ORDER BY id FOR SHARE",
                owner_id,
            )
            for table in (
                "managed_repository_process_zero_receipts",
                "managed_repository_workspace_creation_reservations",
                "managed_repository_workspace_cleanup_intents",
            ):
                await conn.fetch(
                    f"SELECT id FROM {table} WHERE owner_kind='job' AND owner_id=$1 "
                    "ORDER BY id FOR SHARE",
                    owner_id,
                )
            await conn.fetch(
                "SELECT a.execution_id,a.attempt FROM srw_execution_attempts a "
                "JOIN srw_execution_specs x ON x.id=a.execution_id "
                "WHERE x.work_kind='Job' AND x.work_id=$1 "
                "ORDER BY a.execution_id,a.attempt FOR SHARE OF a",
                owner_id,
            )
            await conn.fetch(
                "SELECT b.execution_id,b.instance_id FROM srw_execution_workspace_bindings b "
                "JOIN srw_execution_specs x ON x.id=b.execution_id "
                "WHERE x.work_kind='Job' AND x.work_id=$1 "
                "ORDER BY b.execution_id,b.instance_id FOR SHARE OF b",
                owner_id,
            )
            await conn.fetch(
                "SELECT id FROM srw_workspace_instances WHERE owner_id=$1 "
                "OR execution_id IN (SELECT id FROM srw_execution_specs "
                "WHERE work_kind='Job' AND work_id=$1) ORDER BY id FOR SHARE",
                owner_id,
            )
            context = _json(job["context"]) if job is not None else None
            vm = context.get("vm") if isinstance(context, dict) else None
            try:
                preflight = _preflight(vm) if isinstance(vm, dict) else None
                preflight_request = preflight.get("request") if preflight else None
                captured = vm.get("creation_request") if isinstance(vm, dict) else None
                # Historical retry, waiter and parent writers take this owner lock.
                source_valid = bool(
                    parent is not None
                    and parent["owner_kind"] == "job"
                    and parent["owner_id"] == owner_id
                    and parent["pvc_uid"] is None
                    and parent["source"] == "job_terminal_vm_release"
                    and parent["parent_admission_id"] is None
                    and parent["request_id"] == request_id
                    and parent["intent_digest"] == digest
                    and (
                        parent["completed_at"] is None
                        or parent["outcome"] == "completed"
                    )
                    and job["status"] == "cancelled"
                    and job["execution_lane"] == "stateless"
                    and job["parent_job_id"] is None
                    and job["assigned_agent_id"] is None
                    and context.get("_stateless_cancel_cleanup_pending") is True
                    and context.get("_vm_creation_pending") == str(retry["request_id"])
                    and vm.get("status") == "waiting_creation_configuration"
                    and vm.get("provision_generation") == str(generation)
                    and await conn.fetchval(
                        "SELECT public.job_vm_creation_never_issued_predecessors($1,$2)",
                        owner_id,
                        str(generation),
                    )
                    is True
                    and queue is not None
                    and queue["state"] == "done"
                    and preflight is not None
                    and preflight.get("state") == "admitted"
                    and preflight["request_id"] == str(retry["request_id"])
                    and preflight.get("expected_pvc_uid") is None
                    and retry["expected_pvc_uid"] is None
                    and preflight.get("predecessor_cleanup_admission_id") is None
                    and retry["predecessor_cleanup_admission_id"] is None
                    and preflight.get("predecessor_evidence") in (None, {})
                    and _json(retry["predecessor_evidence"]) == {}
                    and isinstance(preflight_request, dict)
                    and preflight_request.get("entity_type") == "job"
                    and preflight_request.get("job_id") == str(owner_id)
                    and preflight_request.get("provision_generation") == str(generation)
                    and preflight_request.get("preparation") is None
                    and preflight_request.get("workspace_storage") is None
                    and canonical_request_digest(preflight_request)
                    == preflight["request_digest"]
                    and isinstance(captured, dict)
                    and captured.get("version") == 1
                    and captured.get("provision_generation") == str(generation)
                    and captured.get("initial_request") is True
                    and captured.get("issuance_authority_bound") is False
                    and captured.get("controller_configuration_authenticated") is True
                    and captured.get("request") == _json(retry["canonical_request"])
                    and captured.get("request_digest") == retry["request_digest"]
                    and captured.get("controller_configuration")
                    == _json(retry["controller_configuration"])
                    and captured.get("controller_configuration_digest")
                    == retry["controller_configuration_digest"]
                    and canonical_request_digest(_json(retry["canonical_request"]))
                    == retry["request_digest"]
                    and canonical_configuration_digest(
                        _json(retry["controller_configuration"])
                    )
                    == retry["controller_configuration_digest"]
                    and _execution_binding(preflight)
                    == {
                        key: retry[key]
                        for key in (
                            "execution_id",
                            "execution_revision",
                            "execution_generation",
                            "admission_deadline",
                        )
                    }
                    and execution is not None
                    and execution["harness_adapter"] == "srw/v1"
                    and all(
                        execution[key] == retry[other]
                        for key, other in (
                            ("id", "execution_id"),
                            ("revision", "execution_revision"),
                            ("generation", "execution_generation"),
                            ("deadline", "admission_deadline"),
                        )
                    )
                    and waiter is not None
                    and waiter["request_id"] == retry["request_id"]
                    and waiter["state"] == "cancelled"
                    and waiter["reason"] == "job_cancelled"
                    and await conn.fetchval(
                        "SELECT public.job_vm_creation_never_issued_source($1,$2)",
                        owner_id,
                        str(generation),
                    )
                    is True
                    and not await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                        "WHERE owner_kind='job' AND owner_id=$1 AND id<>$2 "
                        "AND completed_at IS NULL)",
                        owner_id,
                        parent["id"],
                    )
                )
            except (KeyError, TypeError, ValueError, AttributeError):
                source_valid = False
            if not source_valid:
                raise ResourceAdmissionError("job_vm_never_issued_source_unproven")
            # Freeze the exact non-secret repository pair (or explicit absence)
            # before completing this logical parent. Normal final Delete later
            # revokes the key and creation intent, so those mutable ledgers
            # cannot serve as the settlement-time audit on their own.
            pair_raw = await conn.fetchval(
                "SELECT public.job_vm_repository_pair_evidence($1)",
                owner_id,
            )
            pair = _json(pair_raw) if pair_raw is not None else None
            receipt = await conn.fetchrow(
                "SELECT * FROM vm_job_repository_settlement_receipts "
                "WHERE cleanup_admission_id=$1 FOR SHARE",
                parent["id"],
            )
            if receipt is None:
                await conn.execute(
                    "INSERT INTO vm_job_repository_settlement_receipts "
                    "(cleanup_admission_id,request_id,job_id,provision_generation,"
                    "authority_id,creation_intent_id,repository_owner,repo_name,"
                    "project_id,forge_key_id,key_generation,intent_generation,"
                    "clean_repo_url) "
                    "VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
                    parent["id"],
                    retry["request_id"],
                    owner_id,
                    generation,
                    (UUID(pair["authority_id"]) if pair else None),
                    (UUID(pair["creation_intent_id"]) if pair else None),
                    (pair["repository_owner"] if pair else None),
                    (pair["repo_name"] if pair else None),
                    (UUID(pair["project_id"]) if pair and pair["project_id"] else None),
                    (pair["forge_key_id"] if pair else None),
                    (pair["key_generation"] if pair else None),
                    (pair["intent_generation"] if pair else None),
                    (pair["clean_repo_url"] if pair else None),
                )
            elif (
                receipt["request_id"] != retry["request_id"]
                or receipt["job_id"] != owner_id
                or receipt["provision_generation"] != generation
                or _json(
                    await conn.fetchval(
                        "SELECT public.vm_job_repository_receipt_pair(r) "
                        "FROM vm_job_repository_settlement_receipts r "
                        "WHERE cleanup_admission_id=$1",
                        parent["id"],
                    )
                )
                != pair
            ):
                raise ResourceAdmissionError(
                    "job_vm_repository_settlement_receipt_changed"
                )
            if parent["completed_at"] is None:
                settled = await conn.execute(
                    "UPDATE vm_workspace_cleanup_admissions SET "
                    "completed_at=clock_timestamp(),outcome='completed' "
                    "WHERE id=$1 AND owner_kind='job' AND owner_id=$2 "
                    "AND source='job_terminal_vm_release' AND request_id=$3 "
                    "AND intent_digest=$4 AND pvc_uid IS NULL "
                    "AND parent_admission_id IS NULL AND completed_at IS NULL",
                    parent["id"],
                    owner_id,
                    request_id,
                    digest,
                )
                if settled != "UPDATE 1":
                    raise ResourceAdmissionError("job_vm_never_issued_parent_unproven")
            projected = await conn.execute(
                "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
                "'\"deleted\"'::jsonb,true),updated_at=clock_timestamp() "
                "WHERE id=$1 AND status='cancelled' AND execution_lane='stateless' "
                "AND assigned_agent_id IS NULL "
                "AND context->'_stateless_cancel_cleanup_pending'='true'::jsonb "
                "AND context->'vm'->>'provision_generation'=$2 "
                "AND context->'vm'->>'status'='waiting_creation_configuration' "
                "AND public.job_vm_creation_never_issued_terminal_source($1,$2)",
                owner_id,
                str(generation),
            )
            if projected != "UPDATE 1":
                raise ResourceAdmissionError("job_vm_never_issued_projection_unproven")
            return parent["id"]

    async def resume_cleanup_permit(
        self,
        admission_id: UUID,
        *,
        owner_kind: str,
        owner_id: UUID,
        source: str,
        request_id: UUID,
        intent_digest: str,
    ) -> CleanupPermit:
        """Validate a controller reservation recovered from Kubernetes state."""

        async with self.db.acquire() as conn, conn.transaction():
            row = await conn.fetchrow(
                "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1",
                admission_id,
            )
            if row is not None:
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                    f"workspace-recovery:{row['owner_kind']}:{row['owner_id']}",
                )
                if row["pvc_uid"] is not None:
                    await conn.execute(
                        "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
                        f"workspace-recovery-pvc:{row['pvc_uid']}",
                    )
                row = await conn.fetchrow(
                    "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
                    admission_id,
                )
                if row is None:
                    return CleanupPermit(
                        allowed=False, reason="cleanup_reservation_changed"
                    )
                from orchestrator.services.vm_job_cancel_retention import (
                    guard_retention_cleanup_on_conn,
                )

                try:
                    await guard_retention_cleanup_on_conn(
                        conn,
                        owner_kind=row["owner_kind"],
                        owner_id=row["owner_id"],
                        pvc_uid=row["pvc_uid"],
                        source=row["source"],
                        request_id=row["request_id"],
                        intent_digest=row["intent_digest"],
                        parent_admission_id=row["parent_admission_id"],
                    )
                except ResourceAdmissionError as exc:
                    return CleanupPermit(allowed=False, reason=str(exc))
            from orchestrator.services.vm_creation_disposition_cleanup import (
                child_disposition_identity,
            )

            disposition = await child_disposition_identity(conn, row) if row else None
        if (
            row is None
            or row["owner_kind"] != owner_kind
            or row["owner_id"] != owner_id
            or row["source"] != source
            or row["request_id"] != request_id
            or row["intent_digest"] != intent_digest
        ):
            return CleanupPermit(
                allowed=False,
                reason=RESERVATION_UNKNOWN
                if row is None
                else "cleanup_reservation_changed",
            )
        if row["completed_at"] is not None:
            return CleanupPermit(
                allowed=False,
                admission_id=admission_id,
                reason="cleanup_request_already_completed",
                completed_outcome=row["outcome"],
                creation_disposition=disposition,
            )
        if row["parent_admission_id"] is not None:
            async with self.db.acquire() as conn, conn.transaction():
                if (
                    await conn.fetchval(
                        "SELECT source FROM vm_workspace_cleanup_admissions WHERE id=$1",
                        row["parent_admission_id"],
                    )
                    == "pinned_thread_retained_disk_purge"
                ):
                    from orchestrator.services.vm_thread_retained_disk_purge import (
                        validate_retained_disk_parent,
                    )

                    await validate_retained_disk_parent(
                        conn, row["parent_admission_id"]
                    )
                    # The child may have completed while parent validation
                    # waited for the owner. A durable completion acknowledges
                    # its outcome; it must not authorize another disk effect.
                    current = await conn.fetchrow(
                        "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
                        admission_id,
                    )
                    if current is None or any(
                        current[key] != row[key]
                        for key in (
                            "owner_kind",
                            "owner_id",
                            "pvc_uid",
                            "source",
                            "request_id",
                            "intent_digest",
                            "parent_admission_id",
                        )
                    ):
                        return CleanupPermit(
                            allowed=False, reason="cleanup_reservation_changed"
                        )
                    if current["completed_at"] is not None:
                        return CleanupPermit(
                            allowed=False,
                            admission_id=admission_id,
                            reason="cleanup_request_already_completed",
                            completed_outcome=current["outcome"],
                        )
                if (
                    await conn.fetchval(
                        "SELECT source FROM vm_workspace_cleanup_admissions WHERE id=$1",
                        row["parent_admission_id"],
                    )
                    == "public_vm_delete"
                    and await conn.fetchval(
                        "SELECT to_regclass('public.vm_job_retained_disk_purge_authorities') "
                        "IS NOT NULL"
                    )
                    and await conn.fetchval(
                        "SELECT EXISTS(SELECT 1 FROM vm_job_retained_disk_purge_authorities "
                        "WHERE cleanup_admission_id=$1)",
                        row["parent_admission_id"],
                    )
                ):
                    from orchestrator.services.vm_job_retained_disk_purge import (
                        validate_job_retained_disk_parent,
                    )

                    await validate_job_retained_disk_parent(
                        conn, row["parent_admission_id"]
                    )
                    current = await conn.fetchrow(
                        "SELECT * FROM vm_workspace_cleanup_admissions WHERE id=$1 FOR UPDATE",
                        admission_id,
                    )
                    if current is None or any(
                        current[key] != row[key]
                        for key in (
                            "owner_kind",
                            "owner_id",
                            "pvc_uid",
                            "source",
                            "request_id",
                            "intent_digest",
                            "parent_admission_id",
                        )
                    ):
                        return CleanupPermit(
                            allowed=False, reason="cleanup_reservation_changed"
                        )
                    if current["completed_at"] is not None:
                        return CleanupPermit(
                            allowed=False,
                            admission_id=admission_id,
                            reason="cleanup_request_already_completed",
                            completed_outcome=current["outcome"],
                        )
        if disposition is not None:
            # Older controllers must stop even if they ignore the new typed
            # disposition field. Only the dedicated actuator has consumer fences.
            return CleanupPermit(
                allowed=False,
                admission_id=admission_id,
                reason="creation_disposition_required",
                creation_disposition=disposition,
            )
        return CleanupPermit(allowed=True, admission_id=admission_id)

    async def retry_paused(
        self,
        *,
        job_id: UUID,
        operation_id: UUID,
        request_id: UUID,
        actor_kind: str,
        actor_id: str,
    ) -> dict[str, Any]:
        """Atomically supersede a paused owner recovery without releasing holds."""

        digest = hashlib.sha256(f"retry:{job_id}:{operation_id}".encode()).hexdigest()
        async with self.db.acquire() as conn:
            async with conn.transaction():
                prior = await conn.fetchrow(
                    "SELECT intent_digest,accepted_result FROM vm_workspace_recovery_requests "
                    "WHERE scope_kind='recovery' AND scope_id=$1 AND request_id=$2",
                    operation_id,
                    request_id,
                )
                if prior is not None:
                    if prior["intent_digest"] != digest:
                        raise WorkspaceRecoveryControlConflict(
                            "request_id_reused",
                            "Recovery request ID was already used with different intent.",
                        )
                    return dict(_json(prior["accepted_result"]))
                observed = await conn.fetchrow(
                    "SELECT owner_kind,owner_id FROM vm_workspace_recoveries WHERE id=$1",
                    operation_id,
                )
                if observed is None:
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_recovery_not_found",
                        "Workspace recovery was not found.",
                    )
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    f"workspace-recovery:{observed['owner_kind']}:{observed['owner_id']}",
                )
                prior = await conn.fetchrow(
                    "SELECT intent_digest,accepted_result FROM vm_workspace_recovery_requests "
                    "WHERE scope_kind='recovery' AND scope_id=$1 AND request_id=$2",
                    operation_id,
                    request_id,
                )
                if prior is not None:
                    if prior["intent_digest"] != digest:
                        raise WorkspaceRecoveryControlConflict(
                            "request_id_reused",
                            "Recovery request ID was already used with different intent.",
                        )
                    return dict(_json(prior["accepted_result"]))
                roster = await conn.fetch(
                    "SELECT job_id FROM vm_workspace_recovery_jobs "
                    "WHERE recovery_id=$1 AND resolved_at IS NULL ORDER BY job_id",
                    operation_id,
                )
                for participant in roster:
                    await conn.fetchrow(
                        "SELECT state FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                        participant["job_id"],
                    )
                for participant in roster:
                    await conn.fetchrow(
                        "SELECT status FROM jobs WHERE id=$1 FOR UPDATE",
                        participant["job_id"],
                    )
                recovery = await conn.fetchrow(
                    "SELECT * FROM vm_workspace_recoveries WHERE id=$1 FOR UPDATE",
                    operation_id,
                )
                if recovery is None or recovery["resolved_at"] is not None:
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_recovery_resolved",
                        "Workspace recovery is already resolved.",
                    )
                if recovery["phase"] != "paused_attention":
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_recovery_not_paused",
                        "Workspace recovery is already running.",
                    )
                if recovery["owner_kind"] != "job" or recovery["owner_id"] != job_id:
                    raise WorkspaceRecoveryControlConflict(
                        "workspace_recovery_owner_required",
                        "Only the canonical workspace owner can retry recovery.",
                    )
                participants = await conn.fetch(
                    "SELECT * FROM vm_workspace_recovery_jobs WHERE recovery_id=$1 "
                    "AND resolved_at IS NULL ORDER BY job_id FOR UPDATE",
                    operation_id,
                )
                successor_id = uuid4()
                await conn.execute(
                    "UPDATE vm_workspace_recovery_jobs SET participation='transferred', "
                    "resolved_at=clock_timestamp(),outcome=COALESCE(outcome,'{}'::jsonb) "
                    "|| jsonb_build_object('successor_operation_id',$2::text) "
                    "WHERE recovery_id=$1 AND resolved_at IS NULL",
                    operation_id,
                    str(successor_id),
                )
                await conn.execute(
                    "UPDATE vm_workspace_recoveries SET phase='cancelled', "
                    "resolved_at=clock_timestamp(),claimed_by=NULL,claimed_until=NULL, "
                    "version=version+1 WHERE id=$1",
                    operation_id,
                )
                unresolved_attention = any(
                    participant["hold_lease_token"] is None
                    for participant in participants
                )
                successor_phase = (
                    "paused_attention" if unresolved_attention else "recovering"
                )
                await conn.execute(
                    "INSERT INTO vm_workspace_recoveries (id,protocol_version,owner_kind,owner_id,"
                    "workspace_contract_digest,provision_generation,cluster_name,namespace,vm_uid,"
                    "prior_vmi_uid,prior_launcher_uid,root_pvc_uid,phase,reason_code,original_cause,"
                    "latest_diagnostic) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,"
                    "$14,$15,$16)",
                    successor_id,
                    recovery["protocol_version"],
                    recovery["owner_kind"],
                    recovery["owner_id"],
                    recovery["workspace_contract_digest"],
                    recovery["provision_generation"],
                    recovery["cluster_name"],
                    recovery["namespace"],
                    recovery["vm_uid"],
                    recovery["prior_vmi_uid"],
                    recovery["prior_launcher_uid"],
                    recovery["root_pvc_uid"],
                    successor_phase,
                    recovery["reason_code"],
                    recovery["original_cause"],
                    recovery["latest_diagnostic"],
                )
                await conn.execute(
                    "UPDATE vm_workspace_recoveries SET phase='superseded',superseded_by=$2 "
                    "WHERE id=$1",
                    operation_id,
                    successor_id,
                )
                for participant in participants:
                    await conn.execute(
                        "INSERT INTO vm_workspace_recovery_jobs (recovery_id,job_id,"
                        "accepted_lease_token,hold_lease_token,prior_queue_state,prior_job_status,"
                        "prior_control_reference,prior_freeze_reference,checkpoint_id,checkpoint_namespace,"
                        "participation,outcome,resume_receipt) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)",
                        successor_id,
                        participant["job_id"],
                        participant["accepted_lease_token"],
                        participant["hold_lease_token"],
                        participant["prior_queue_state"],
                        participant["prior_job_status"],
                        participant["prior_control_reference"],
                        participant["prior_freeze_reference"],
                        participant["checkpoint_id"],
                        participant["checkpoint_namespace"],
                        "held"
                        if participant["hold_lease_token"] is not None
                        else "attention",
                        participant["outcome"],
                        participant["resume_receipt"],
                    )
                    if participant["hold_lease_token"] is not None:
                        await conn.execute(
                            "UPDATE jobs SET freeze_data=jsonb_set(freeze_data,'{recovery_id}',"
                            "to_jsonb($2::text),false) WHERE id=$1 AND status='paused' "
                            "AND freeze_data->>'recovery_id'=$3",
                            participant["job_id"],
                            str(successor_id),
                            str(operation_id),
                        )
                await conn.execute(
                    "UPDATE vm_workspace_recovery_retention_pins SET released_at=clock_timestamp() "
                    "WHERE recovery_id=$1 AND released_at IS NULL",
                    operation_id,
                )
                if (
                    recovery["root_pvc_uid"] is not None
                    and recovery["provision_generation"] is not None
                ):
                    await conn.execute(
                        "INSERT INTO vm_workspace_recovery_retention_pins "
                        "(recovery_id,pvc_uid,provision_generation) VALUES ($1,$2,$3)",
                        successor_id,
                        recovery["root_pvc_uid"],
                        recovery["provision_generation"],
                    )
                deadline_at = await conn.fetchval(
                    "SELECT deadline_at FROM vm_workspace_recoveries WHERE id=$1",
                    successor_id,
                )
                result = {
                    "status": "recovering_workspace",
                    "operation_id": str(successor_id),
                    "supersedes_operation_id": str(operation_id),
                    "deadline_at": deadline_at.isoformat(),
                }
                await conn.execute(
                    "INSERT INTO vm_workspace_recovery_requests (scope_kind,scope_id,request_id,"
                    "actor_kind,actor_id,intent_digest,recovery_id,accepted_result) "
                    "VALUES ('recovery',$1,$2,$3,$4,$5,$6,$7::jsonb)",
                    operation_id,
                    request_id,
                    actor_kind,
                    actor_id,
                    digest,
                    successor_id,
                    json.dumps(result),
                )
                accepted = result

        self._emit(
            event="retry",
            state=str(accepted["status"]),
            phase=(
                "paused_attention"
                if accepted["status"] == "paused_attention"
                else "recovering"
            ),
            code=recovery["reason_code"] or "none",
            result="accepted",
            reason="operator_retry_accepted",
            operation_id=successor_id,
            job_id=job_id,
            vm_uid=recovery["vm_uid"],
            pvc_uid=recovery["root_pvc_uid"],
        )
        return accepted

    async def admit_hold_from_reaper(
        self,
        conn: Any,
        *,
        disposition: RecoveryAttemptDisposition | None,
        job_id: UUID,
        lease_token: int,
        grace_seconds: float,
    ) -> bool:
        """Contain expired VM claims before generic retry/exhaustion.

        No missing/post-authorization receipt establishes replay safety.
        Local death or lease expiry also says nothing about remote commands.
        """
        if disposition is not None:
            if disposition.job_id != job_id or disposition.lease_token != lease_token:
                raise RuntimeError("reaper attempt identity mismatch")
            if disposition.requires_recovery_hold:
                return True
        from shared.workspace_contract import resolve_workspace_contract

        job = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1", job_id)
        if job is None or job["execution_lane"] != "stateless":
            return False
        contract = resolve_workspace_contract(dict(job))
        if contract.assigned_backend != "vm":
            return False
        owner_id, _ = _job_workspace_owner(job_id, job)
        owner = (
            job
            if owner_id == job_id
            else await conn.fetchrow("SELECT * FROM jobs WHERE id=$1", owner_id)
        )
        context = _json(owner["context"]) if owner else {}
        vm = context.get("vm", {}) if isinstance(context, dict) else {}
        if not isinstance(vm, dict):
            vm = {}

        def identifier(key: str) -> UUID | None:
            try:
                return UUID(str(vm.get(key)))
            except (ValueError, TypeError):
                return None

        request_id = uuid5(NAMESPACE_URL, f"workspace-reaper:{job_id}:{lease_token}")
        digest = hashlib.sha256(
            json.dumps(
                contract.to_context(), sort_keys=True, separators=(",", ":")
            ).encode()
        ).hexdigest()
        await self.admit_hold(
            job_id=job_id,
            accepted_lease_token=lease_token,
            owner_kind="job",
            owner_id=owner_id,
            workspace_contract_digest=digest,
            provision_generation=identifier("provision_generation"),
            cluster_name=os.getenv("VM_CLUSTER_NAME", "local").strip() or "local",
            namespace=vm.get("namespace"),
            vm_uid=identifier("vm_uid"),
            prior_vmi_uid=identifier("vmi_uid"),
            prior_launcher_uid=identifier("active_pod_uid"),
            root_pvc_uid=identifier("rootdisk_pvc_uid"),
            code=(
                WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN
                if disposition is None or disposition.bundle_authorized
                else WorkspaceRecoveryCode.RUNTIME_NOT_READY
            ),
            request_id=request_id,
            actor_kind="reaper",
            actor_id=self.worker_id,
            intent_digest=str(request_id),
            _conn=conn,
            expired_grace_seconds=grace_seconds,
        )
        return True

    async def get_attempt_disposition(
        self, conn: Any, *, job_id: UUID, lease_token: int
    ) -> RecoveryAttemptDisposition | None:
        return await get_worker_attempt_disposition(
            conn,
            job_id=job_id,
            lease_token=lease_token,
        )

    async def record_bundle_authorized(
        self,
        conn: Any,
        *,
        job_id: UUID,
        lease_token: int,
        authority_digest: str,
        vm_mode: str | None = None,
        vm_binding_required: bool | None = None,
    ) -> bool:
        return await record_worker_bundle_authorized(
            conn,
            job_id=job_id,
            lease_token=lease_token,
            authority_digest=authority_digest,
            vm_mode=vm_mode,
            vm_binding_required=vm_binding_required,
        )

    async def list_retention_pin_commands(
        self, *, limit: int = 32
    ) -> list[RetentionPinCommand]:
        """Return durable controller pin work without claiming it as completed."""

        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT pin.recovery_id,pin.pvc_uid,pin.provision_generation,
                       pin.released_at,pin.controller_pinned_at,
                       pin.controller_pin_uid,pin.controller_pin_resource_version,
                       recovery.owner_kind,recovery.owner_id,recovery.namespace
                  FROM vm_workspace_recovery_retention_pins pin
                  JOIN vm_workspace_recoveries recovery ON recovery.id=pin.recovery_id
                 WHERE pin.controller_sync_after <= clock_timestamp()
                   AND ((pin.released_at IS NULL
                         AND pin.controller_pinned_at IS NULL)
                        OR (pin.released_at IS NOT NULL
                            AND pin.controller_pinned_at IS NOT NULL
                            AND pin.controller_released_at IS NULL
                            AND (
                                recovery.superseded_by IS NULL
                                OR EXISTS (
                                    SELECT 1
                                      FROM vm_workspace_recovery_retention_pins successor_pin
                                     WHERE successor_pin.recovery_id=recovery.superseded_by
                                       AND successor_pin.pvc_uid=pin.pvc_uid
                                       AND successor_pin.provision_generation=pin.provision_generation
                                       AND successor_pin.released_at IS NULL
                                       AND successor_pin.controller_pinned_at IS NOT NULL
                                       AND successor_pin.controller_released_at IS NULL
                                )
                            )))
                 ORDER BY pin.controller_sync_after,pin.pinned_at
                 LIMIT $1
                """,
                max(1, limit),
            )
        return [
            RetentionPinCommand(
                recovery_id=row["recovery_id"],
                pvc_uid=row["pvc_uid"],
                provision_generation=row["provision_generation"],
                desired_state="released" if row["released_at"] else "active",
                owner_kind=row["owner_kind"],
                owner_id=row["owner_id"],
                namespace=row["namespace"],
                controller_pin_uid=row["controller_pin_uid"],
                controller_pin_resource_version=row["controller_pin_resource_version"],
            )
            for row in rows
        ]

    async def retention_pin_command(
        self, claim: RecoveryClaim
    ) -> RetentionPinCommand | None:
        """Return the exact active-pin command for one current recovery claim."""

        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT pin.recovery_id,pin.pvc_uid,pin.provision_generation,
                       pin.controller_pinned_at,pin.controller_pin_uid,
                       pin.controller_pin_resource_version,
                       recovery.owner_kind,recovery.owner_id,recovery.namespace
                  FROM vm_workspace_recovery_retention_pins pin
                  JOIN vm_workspace_recoveries recovery ON recovery.id=pin.recovery_id
                  JOIN vm_workspace_recovery_probe_slots slot
                    ON slot.recovery_id=recovery.id
                   AND slot.claim_token=recovery.claim_token
                 WHERE recovery.id=$1 AND recovery.version=$2
                   AND recovery.claim_token=$3 AND recovery.claimed_by=$4
                   AND recovery.claimed_until > clock_timestamp()
                   AND slot.leased_until > clock_timestamp()
                   AND recovery.resolved_at IS NULL
                   AND pin.released_at IS NULL
                   AND pin.pvc_uid=$5 AND pin.provision_generation=$6
                """,
                claim.operation_id,
                claim.version,
                claim.claim_token,
                self.worker_id,
                claim.captured_identity.get("root_pvc_uid"),
                claim.captured_identity.get("provision_generation"),
            )
        if row is None:
            return None
        return RetentionPinCommand(
            recovery_id=row["recovery_id"],
            pvc_uid=row["pvc_uid"],
            provision_generation=row["provision_generation"],
            desired_state="active",
            owner_kind=row["owner_kind"],
            owner_id=row["owner_id"],
            namespace=row["namespace"],
            controller_pin_uid=row["controller_pin_uid"],
            controller_pin_resource_version=row["controller_pin_resource_version"],
        )

    async def acknowledge_retention_pin(
        self, command: RetentionPinCommand, result: Mapping[str, Any]
    ) -> bool:
        """Persist only an exact controller acknowledgement of the desired state."""

        if result.get("state") != command.desired_state:
            return False
        if str(result.get("recovery_id") or "") != str(command.recovery_id):
            return False
        if str(result.get("pvc_uid") or "") != str(command.pvc_uid):
            return False
        if str(result.get("provision_generation") or "") != str(
            command.provision_generation
        ):
            return False
        pin_uid = result.get("pin_uid")
        resource_version = result.get("resource_version")
        if not isinstance(pin_uid, str) or not pin_uid:
            return False
        if not isinstance(resource_version, str) or not resource_version:
            return False
        async with self.db.acquire() as conn:
            if command.desired_state == "active":
                changed = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recovery_retention_pins
                       SET controller_pinned_at=COALESCE(controller_pinned_at,
                                                        clock_timestamp()),
                           controller_pin_uid=$4,
                           controller_pin_resource_version=$5,
                           controller_sync_attempts=controller_sync_attempts+1,
                           controller_sync_error=NULL,
                           controller_sync_after=clock_timestamp()
                     WHERE recovery_id=$1 AND pvc_uid=$2
                       AND provision_generation=$3 AND released_at IS NULL
                    RETURNING 1
                    """,
                    command.recovery_id,
                    command.pvc_uid,
                    command.provision_generation,
                    pin_uid,
                    resource_version,
                )
            else:
                changed = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recovery_retention_pins
                       SET controller_release_requested_at=COALESCE(
                               controller_release_requested_at,clock_timestamp()),
                           controller_released_at=clock_timestamp(),
                           controller_sync_attempts=controller_sync_attempts+1,
                           controller_sync_error=NULL,
                           controller_sync_after=clock_timestamp()
                     WHERE recovery_id=$1 AND pvc_uid=$2
                       AND provision_generation=$3 AND released_at IS NOT NULL
                       AND controller_released_at IS NULL
                       AND controller_pin_uid=$4
                    RETURNING 1
                    """,
                    command.recovery_id,
                    command.pvc_uid,
                    command.provision_generation,
                    pin_uid,
                )
        return changed is not None

    async def defer_retention_pin_command(
        self, command: RetentionPinCommand, *, error: str
    ) -> None:
        async with self.db.acquire() as conn:
            await conn.execute(
                """
                UPDATE vm_workspace_recovery_retention_pins
                   SET controller_sync_attempts=controller_sync_attempts+1,
                       controller_sync_error=$4,
                       controller_sync_after=clock_timestamp()+interval '10 seconds'
                 WHERE recovery_id=$1 AND pvc_uid=$2 AND provision_generation=$3
                   AND controller_released_at IS NULL
                """,
                command.recovery_id,
                command.pvc_uid,
                command.provision_generation,
                error[:500],
            )

    async def retention_pin_is_acknowledged(self, claim: RecoveryClaim) -> bool:
        async with self.db.acquire() as conn:
            return bool(
                await conn.fetchval(
                    """
                    SELECT EXISTS(
                        SELECT 1
                          FROM vm_workspace_recovery_retention_pins pin
                          JOIN vm_workspace_recoveries recovery
                            ON recovery.id=pin.recovery_id
                          JOIN vm_workspace_recovery_probe_slots slot
                            ON slot.recovery_id=recovery.id
                           AND slot.claim_token=recovery.claim_token
                         WHERE recovery.id=$1 AND recovery.version=$2
                           AND recovery.claim_token=$3
                           AND recovery.claimed_by=$4
                           AND recovery.claimed_until > clock_timestamp()
                           AND slot.leased_until > clock_timestamp()
                           AND recovery.resolved_at IS NULL
                           AND pin.pvc_uid=$5 AND pin.provision_generation=$6
                           AND pin.released_at IS NULL
                           AND pin.controller_pinned_at IS NOT NULL
                           AND pin.controller_released_at IS NULL
                    )
                    """,
                    claim.operation_id,
                    claim.version,
                    claim.claim_token,
                    self.worker_id,
                    claim.captured_identity.get("root_pvc_uid"),
                    claim.captured_identity.get("provision_generation"),
                )
            )

    async def accept_stop_evidence(
        self, claim: RecoveryClaim, evidence: Mapping[str, Any]
    ) -> str | None:
        """Append exact controller evidence while the accepting term is live."""

        required = (
            "vm_uid",
            "vmi_uid",
            "launcher_uid",
            "container_id",
            "root_pvc_uid",
            "controller_identity",
            "observed_at",
        )
        if evidence.get("protocol_version") != 1 or any(
            not isinstance(evidence.get(key), str) or not evidence.get(key)
            for key in required
        ):
            return None
        if not _valid_stop_container_evidence(evidence):
            return None
        if any(
            str(evidence.get(key)) != str(claim.captured_identity.get(captured))
            for key, captured in (
                ("vm_uid", "vm_uid"),
                ("vmi_uid", "prior_vmi_uid"),
                ("launcher_uid", "prior_launcher_uid"),
                ("root_pvc_uid", "root_pvc_uid"),
            )
        ):
            return None
        canonical = dict(evidence)
        supplied_digest = canonical.pop("evidence_digest", None)
        digest = (
            "sha256:"
            + hashlib.sha256(
                json.dumps(
                    canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=True
                ).encode("utf-8")
            ).hexdigest()
        )
        if supplied_digest not in {None, digest}:
            return None
        try:
            observed_at = datetime.fromisoformat(
                str(evidence["observed_at"]).replace("Z", "+00:00")
            )
        except ValueError:
            return None
        async with self.db.acquire() as conn:
            inserted = await conn.fetchval(
                """
                INSERT INTO vm_workspace_recovery_stop_receipts (
                    recovery_id,accepted_claim_token,vm_uid,vmi_uid,launcher_uid,
                    container_id,root_pvc_uid,controller_identity,observed_at,
                    evidence,evidence_digest
                )
                SELECT recovery.id,$3,recovery.vm_uid,recovery.prior_vmi_uid,
                       recovery.prior_launcher_uid,$5,recovery.root_pvc_uid,$6,$7,
                       $8::jsonb,$9
                  FROM vm_workspace_recoveries recovery
                  JOIN vm_workspace_recovery_probe_slots slot
                    ON slot.recovery_id=recovery.id
                   AND slot.claim_token=recovery.claim_token
                 WHERE recovery.id=$1 AND recovery.version=$2
                   AND recovery.claim_token=$3 AND recovery.claimed_by=$4
                   AND recovery.claimed_until > clock_timestamp()
                   AND slot.leased_until > clock_timestamp()
                   AND recovery.resolved_at IS NULL
                   AND recovery.vm_uid=$10 AND recovery.prior_vmi_uid=$11
                   AND recovery.prior_launcher_uid=$12
                   AND recovery.root_pvc_uid=$13
                ON CONFLICT (recovery_id,evidence_digest) DO NOTHING
                RETURNING evidence_digest
                """,
                claim.operation_id,
                claim.version,
                claim.claim_token,
                self.worker_id,
                evidence["container_id"],
                evidence["controller_identity"],
                observed_at,
                json.dumps(canonical),
                digest,
                claim.captured_identity.get("vm_uid"),
                claim.captured_identity.get("prior_vmi_uid"),
                claim.captured_identity.get("prior_launcher_uid"),
                claim.captured_identity.get("root_pvc_uid"),
            )
            if inserted is not None:
                return str(inserted)
            return await conn.fetchval(
                """
                SELECT receipt.evidence_digest
                  FROM vm_workspace_recovery_stop_receipts receipt
                  JOIN vm_workspace_recoveries recovery
                    ON recovery.id=receipt.recovery_id
                  JOIN vm_workspace_recovery_probe_slots slot
                    ON slot.recovery_id=recovery.id
                   AND slot.claim_token=recovery.claim_token
                 WHERE recovery.id=$1 AND recovery.version=$3
                   AND recovery.claim_token=$4 AND recovery.claimed_by=$5
                   AND recovery.claimed_until > clock_timestamp()
                   AND slot.leased_until > clock_timestamp()
                   AND recovery.resolved_at IS NULL
                   AND receipt.evidence_digest=$2
                   AND receipt.vm_uid=recovery.vm_uid
                   AND receipt.vmi_uid=recovery.prior_vmi_uid
                   AND receipt.launcher_uid=recovery.prior_launcher_uid
                   AND receipt.root_pvc_uid=recovery.root_pvc_uid
                """,
                claim.operation_id,
                digest,
                claim.version,
                claim.claim_token,
                self.worker_id,
            )

    async def trusted_stop_receipt(self, claim: RecoveryClaim) -> str | None:
        """Read historical positive evidence for the exact captured incarnation."""

        async with self.db.acquire() as conn:
            return await conn.fetchval(
                """
                SELECT receipt.evidence_digest
                  FROM vm_workspace_recovery_stop_receipts receipt
                  JOIN vm_workspace_recoveries recovery
                    ON recovery.id=receipt.recovery_id
                  JOIN vm_workspace_recovery_probe_slots slot
                    ON slot.recovery_id=recovery.id
                   AND slot.claim_token=recovery.claim_token
                 WHERE recovery.id=$1 AND recovery.version=$2
                   AND recovery.claim_token=$3 AND recovery.claimed_by=$4
                   AND recovery.claimed_until > clock_timestamp()
                   AND slot.leased_until > clock_timestamp()
                   AND recovery.resolved_at IS NULL
                   AND receipt.vm_uid=recovery.vm_uid
                   AND receipt.vmi_uid=recovery.prior_vmi_uid
                   AND receipt.launcher_uid=recovery.prior_launcher_uid
                   AND receipt.root_pvc_uid=recovery.root_pvc_uid
                 ORDER BY receipt.accepted_at
                 LIMIT 1
                """,
                claim.operation_id,
                claim.version,
                claim.claim_token,
                self.worker_id,
            )

    async def claim_due(
        self,
        operation_id: UUID,
        *,
        ttl_seconds: float = 30,
        permit_ttl_seconds: float = 30,
        max_global_probes: int = 4,
        max_probes_per_node: int = 1,
    ) -> RecoveryClaim | None:
        if max_probes_per_node != 1:
            raise ValueError("recovery protocol v1 supports one probe per node")
        async with self.db.acquire() as conn:
            async with conn.transaction():
                expired = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recoveries
                       SET phase='paused_attention',
                           reason_code='workspace_recovery_deadline_exceeded',
                           latest_diagnostic=jsonb_build_object(
                               'reason', 'deadline_elapsed_before_claim',
                               'observed_at', clock_timestamp()),
                           claimed_by=NULL, claimed_until=NULL,
                           version=version+1
                     WHERE id=$1 AND phase IN (
                         'recovering','observing','waiting_runtime','verifying_stop',
                         'attesting','reconciling_outcome'
                     ) AND resolved_at IS NULL
                       AND deadline_at <= clock_timestamp()
                    RETURNING id
                    """,
                    operation_id,
                )
                if expired is not None:
                    await conn.execute(
                        """
                        UPDATE vm_workspace_recovery_jobs
                           SET participation='attention'
                         WHERE recovery_id=$1 AND resolved_at IS NULL
                        """,
                        operation_id,
                    )
                    return None
                # Slot selection spans two UNIQUE dimensions. Serialize only
                # this tiny database allocation section so overlapping leaders
                # cannot both choose the same free integer before either insert.
                await conn.execute(
                    "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                    "vm-workspace-recovery-probe-slots",
                )
                await conn.execute(
                    "DELETE FROM vm_workspace_recovery_probe_slots "
                    "WHERE leased_until <= clock_timestamp()"
                )
                candidate = await conn.fetchrow(
                    """
                    SELECT id,
                           COALESCE(
                               latest_observation->'successor'->>'node_uid',
                               latest_observation->>'node_uid',
                               'unknown'
                           ) AS node_key
                      FROM vm_workspace_recoveries
                     WHERE id=$1 AND phase IN (
                         'recovering','observing','waiting_runtime','verifying_stop',
                         'attesting','reconciling_outcome'
                     ) AND resolved_at IS NULL
                       AND next_check_at <= clock_timestamp()
                       AND deadline_at > clock_timestamp()
                       AND (claimed_until IS NULL OR claimed_until <= clock_timestamp())
                       AND NOT EXISTS (
                           SELECT 1 FROM vm_workspace_recovery_jobs participant
                            WHERE participant.recovery_id=vm_workspace_recoveries.id
                              AND participant.resolved_at IS NULL
                              AND participant.participation='attention'
                       )
                     FOR UPDATE
                    """,
                    operation_id,
                )
                if candidate is None:
                    return None
                node_busy = await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_workspace_recovery_probe_slots "
                    "WHERE node_key=$1 AND leased_until > clock_timestamp())",
                    candidate["node_key"],
                )
                if node_busy:
                    return None
                global_slot = await conn.fetchval(
                    """
                    SELECT slot
                      FROM generate_series(0, $1::integer - 1) AS slots(slot)
                     WHERE NOT EXISTS (
                         SELECT 1 FROM vm_workspace_recovery_probe_slots active
                          WHERE active.global_slot=slot
                            AND active.leased_until > clock_timestamp()
                     )
                     ORDER BY slot
                     LIMIT 1
                    """,
                    max(1, max_global_probes),
                )
                if global_slot is None:
                    return None
                row = await conn.fetchrow(
                    """
                    UPDATE vm_workspace_recoveries
                       SET phase='observing', claimed_by=$2,
                           claimed_until=clock_timestamp()
                               + make_interval(secs => $3::double precision),
                           claim_token=claim_token+1,
                           recovery_attempts=recovery_attempts+1,
                           version=version+1
                     WHERE id=$1 AND resolved_at IS NULL
                    RETURNING id, version, claim_token, deadline_at,
                              extract(epoch FROM
                                  (deadline_at-clock_timestamp()))::float8
                                  AS remaining_seconds,
                              recovery_attempts,
                              owner_kind, owner_id,
                              provision_generation, cluster_name, namespace,
                              vm_uid, prior_vmi_uid, prior_launcher_uid, root_pvc_uid
                    """,
                    operation_id,
                    self.worker_id,
                    ttl_seconds,
                )
                if row is not None:
                    await conn.execute(
                        "INSERT INTO vm_workspace_recovery_probe_slots "
                        "(recovery_id,global_slot,node_key,claim_token,leased_until) "
                        "VALUES ($1,$2,$3,$4,clock_timestamp() "
                        "+ make_interval(secs => $5::double precision))",
                        operation_id,
                        global_slot,
                        candidate["node_key"],
                        row["claim_token"],
                        permit_ttl_seconds,
                    )
        if row is None:
            return None
        return RecoveryClaim(
            operation_id=row["id"],
            version=int(row["version"]),
            claim_token=int(row["claim_token"]),
            deadline_at=row["deadline_at"],
            remaining_seconds=max(0.0, float(row["remaining_seconds"])),
            captured_identity={
                "owner_kind": row["owner_kind"],
                "owner_id": row["owner_id"],
                "provision_generation": row["provision_generation"],
                "cluster_name": row["cluster_name"],
                "namespace": row["namespace"],
                "vm_uid": row["vm_uid"],
                "prior_vmi_uid": row["prior_vmi_uid"],
                "prior_launcher_uid": row["prior_launcher_uid"],
                "root_pvc_uid": row["root_pvc_uid"],
            },
            attempt=int(row["recovery_attempts"]),
            global_slot=int(global_slot),
            node_key=str(candidate["node_key"]),
        )

    async def list_due_operation_ids(self, *, limit: int = 32) -> list[UUID]:
        """Return hints for due automatic work; claims remain authoritative."""

        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                """
                SELECT id
                  FROM vm_workspace_recoveries
                 WHERE phase IN (
                     'recovering','observing','waiting_runtime','verifying_stop',
                     'attesting','reconciling_outcome'
                 ) AND resolved_at IS NULL
                   AND next_check_at <= clock_timestamp()
                 ORDER BY next_check_at, deadline_at, id
                 LIMIT $1
                """,
                max(1, limit),
            )
        return [row["id"] for row in rows]

    async def claim_is_current(self, claim: RecoveryClaim) -> bool:
        async with self.db.acquire() as conn:
            return bool(
                await conn.fetchval(
                    """
                    SELECT EXISTS(
                        SELECT 1
                          FROM vm_workspace_recoveries r
                          JOIN vm_workspace_recovery_probe_slots slot
                            ON slot.recovery_id=r.id
                         WHERE r.id=$1 AND r.version=$2 AND r.claim_token=$3
                           AND r.claimed_by=$4
                           AND r.claimed_until > clock_timestamp()
                           AND r.resolved_at IS NULL
                           AND slot.claim_token=$3
                           AND slot.leased_until > clock_timestamp()
                    )
                    """,
                    claim.operation_id,
                    claim.version,
                    claim.claim_token,
                    self.worker_id,
                )
            )

    async def renew_claim(
        self,
        claim: RecoveryClaim,
        *,
        ttl_seconds: float = 30,
        permit_ttl_seconds: float = 30,
    ) -> RecoveryClaim | None:
        """Extend one live row+slot claim without changing its fencing term."""

        async with self.db.acquire() as conn:
            async with conn.transaction():
                current = await conn.fetchrow(
                    """
                    SELECT r.deadline_at,
                           extract(epoch FROM
                               (r.deadline_at-clock_timestamp()))::float8
                               AS remaining_seconds
                      FROM vm_workspace_recoveries r
                      JOIN vm_workspace_recovery_probe_slots slot
                        ON slot.recovery_id=r.id AND slot.claim_token=r.claim_token
                     WHERE r.id=$1 AND r.version=$2 AND r.claim_token=$3
                       AND r.claimed_by=$4
                       AND r.claimed_until > clock_timestamp()
                       AND slot.leased_until > clock_timestamp()
                       AND r.deadline_at > clock_timestamp()
                       AND r.resolved_at IS NULL
                     FOR UPDATE OF r,slot
                    """,
                    claim.operation_id,
                    claim.version,
                    claim.claim_token,
                    self.worker_id,
                )
                if current is None:
                    return None
                remaining = max(0.0, float(current["remaining_seconds"]))
                claim_extension = min(max(0.1, ttl_seconds), remaining)
                permit_extension = min(max(0.1, permit_ttl_seconds), remaining)
                await conn.execute(
                    "UPDATE vm_workspace_recoveries "
                    "SET claimed_until=clock_timestamp()+make_interval(secs=>$2::float8) "
                    "WHERE id=$1",
                    claim.operation_id,
                    claim_extension,
                )
                await conn.execute(
                    "UPDATE vm_workspace_recovery_probe_slots "
                    "SET leased_until=clock_timestamp()+make_interval(secs=>$2::float8) "
                    "WHERE recovery_id=$1 AND claim_token=$3",
                    claim.operation_id,
                    permit_extension,
                    claim.claim_token,
                )
        return RecoveryClaim(
            operation_id=claim.operation_id,
            version=claim.version,
            claim_token=claim.claim_token,
            deadline_at=current["deadline_at"],
            remaining_seconds=remaining,
            captured_identity=claim.captured_identity,
            attempt=claim.attempt,
            global_slot=claim.global_slot,
            node_key=claim.node_key,
        )

    async def recovery_preconditions(
        self, claim: RecoveryClaim
    ) -> Mapping[str, str] | None:
        """Read DB-owned continuation evidence for one still-current claim."""

        async with self.db.acquire() as conn:
            current = await conn.fetchrow(
                """
                SELECT owner_kind,owner_id
                  FROM vm_workspace_recoveries
                 WHERE id=$1 AND version=$2 AND claim_token=$3
                   AND claimed_by=$4 AND claimed_until > clock_timestamp()
                   AND resolved_at IS NULL AND deadline_at > clock_timestamp()
                   AND EXISTS (
                       SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                        WHERE slot.recovery_id=vm_workspace_recoveries.id
                          AND slot.claim_token=$3
                          AND slot.leased_until > clock_timestamp()
                   )
                """,
                claim.operation_id,
                claim.version,
                claim.claim_token,
                self.worker_id,
            )
            if current is None:
                return None
            participants = await conn.fetch(
                "SELECT participation,checkpoint_id,checkpoint_namespace,"
                "prior_control_reference FROM vm_workspace_recovery_jobs "
                "WHERE recovery_id=$1 AND resolved_at IS NULL",
                claim.operation_id,
            )
            unsettled_remote = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_remote_operation_leases "
                "WHERE owner_kind=$1 AND owner_id=$2 AND settled_at IS NULL)",
                current["owner_kind"],
                current["owner_id"],
            )
        continuation_safe = bool(participants) and all(
            participant["participation"] == "held"
            and _participant_continuation_safe(participant)
            for participant in participants
        )
        return {
            "continuation": "safe" if continuation_safe else "unknown",
            "remote_operations": "pending" if unsettled_remote else "settled",
        }

    async def _finish_claim(
        self,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        phase: str,
        observation: Mapping[str, Any] | None,
        diagnostic: Mapping[str, Any] | None,
        next_check_seconds: float,
        retain_claim: bool,
    ) -> RecoveryClaim | bool | None:
        async with self.db.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    """
                    UPDATE vm_workspace_recoveries
                       SET phase=$4,
                           latest_observation=COALESCE($5::jsonb, latest_observation),
                           latest_diagnostic=COALESCE($6::jsonb, latest_diagnostic),
                           last_progress_at=clock_timestamp(),
                           next_check_at=clock_timestamp()
                               + make_interval(secs => $7::double precision),
                           claimed_by=CASE WHEN $8 THEN claimed_by ELSE NULL END,
                           claimed_until=CASE WHEN $8 THEN claimed_until ELSE NULL END,
                           version=version+1
                     WHERE id=$1 AND version=$2 AND claim_token=$3
                       AND resolved_at IS NULL
                       AND deadline_at > clock_timestamp()
                       AND claimed_by=$9
                       AND claimed_until > clock_timestamp()
                       AND EXISTS (
                           SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                            WHERE slot.recovery_id=vm_workspace_recoveries.id
                              AND slot.claim_token=$3
                              AND slot.leased_until > clock_timestamp()
                       )
                    RETURNING id,version,claim_token,deadline_at,
                              extract(epoch FROM
                                  (deadline_at-clock_timestamp()))::float8
                                  AS remaining_seconds,
                              recovery_attempts,owner_kind,owner_id,
                              provision_generation,cluster_name,namespace,vm_uid,
                              prior_vmi_uid,prior_launcher_uid,root_pvc_uid
                    """,
                    operation_id,
                    version,
                    claim_token,
                    phase,
                    json.dumps(dict(observation)) if observation is not None else None,
                    json.dumps(dict(diagnostic)) if diagnostic is not None else None,
                    max(0.0, next_check_seconds),
                    retain_claim,
                    self.worker_id,
                )
                if row is None:
                    await self._pause_expired_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                    )
                    return None if retain_claim else False
                if not retain_claim:
                    await conn.execute(
                        "DELETE FROM vm_workspace_recovery_probe_slots "
                        "WHERE recovery_id=$1 AND claim_token=$2",
                        operation_id,
                        claim_token,
                    )
                    return True
                slot = await conn.fetchrow(
                    "SELECT global_slot,node_key FROM vm_workspace_recovery_probe_slots "
                    "WHERE recovery_id=$1 AND claim_token=$2",
                    operation_id,
                    claim_token,
                )
        if slot is None:
            return None
        return RecoveryClaim(
            operation_id=row["id"],
            version=int(row["version"]),
            claim_token=int(row["claim_token"]),
            deadline_at=row["deadline_at"],
            remaining_seconds=max(0.0, float(row["remaining_seconds"])),
            captured_identity={
                "owner_kind": row["owner_kind"],
                "owner_id": row["owner_id"],
                "provision_generation": row["provision_generation"],
                "cluster_name": row["cluster_name"],
                "namespace": row["namespace"],
                "vm_uid": row["vm_uid"],
                "prior_vmi_uid": row["prior_vmi_uid"],
                "prior_launcher_uid": row["prior_launcher_uid"],
                "root_pvc_uid": row["root_pvc_uid"],
            },
            attempt=int(row["recovery_attempts"]),
            global_slot=int(slot["global_slot"]),
            node_key=str(slot["node_key"]),
        )

    async def defer_claim(
        self,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        phase: str,
        observation: Mapping[str, Any] | None = None,
        diagnostic: Mapping[str, Any] | None = None,
        next_check_seconds: float,
    ) -> bool:
        changed = await self._finish_claim(
            operation_id=operation_id,
            version=version,
            claim_token=claim_token,
            phase=phase,
            observation=observation,
            diagnostic=diagnostic,
            next_check_seconds=next_check_seconds,
            retain_claim=False,
        )
        return changed is True

    async def stage_observation(
        self,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        phase: str,
        observation: Mapping[str, Any],
    ) -> RecoveryClaim | None:
        changed = await self._finish_claim(
            operation_id=operation_id,
            version=version,
            claim_token=claim_token,
            phase=phase,
            observation=observation,
            diagnostic=None,
            next_check_seconds=0,
            retain_claim=True,
        )
        return changed if isinstance(changed, RecoveryClaim) else None

    async def pause_automatic_disabled(self) -> int:
        """Make feature-off behavior visible while preserving every hold."""

        async with self.db.acquire() as conn:
            async with conn.transaction():
                rows = await conn.fetch(
                    """
                    UPDATE vm_workspace_recoveries
                       SET phase='paused_attention',
                           latest_diagnostic=jsonb_build_object(
                               'reason','automatic_recovery_disabled',
                               'observed_at',clock_timestamp()),
                           claimed_by=NULL,claimed_until=NULL,version=version+1
                     WHERE phase IN (
                         'recovering','observing','waiting_runtime','verifying_stop',
                         'attesting','reconciling_outcome'
                     ) AND resolved_at IS NULL
                    RETURNING id
                    """
                )
                if rows:
                    await conn.execute(
                        "UPDATE vm_workspace_recovery_jobs SET participation='attention' "
                        "WHERE recovery_id=ANY($1::uuid[]) AND resolved_at IS NULL",
                        [row["id"] for row in rows],
                    )
                    await conn.execute(
                        "DELETE FROM vm_workspace_recovery_probe_slots "
                        "WHERE recovery_id=ANY($1::uuid[])",
                        [row["id"] for row in rows],
                    )
        return len(rows)

    async def apply_observation(
        self,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        observation: Mapping[str, Any],
        next_check_seconds: float = 5,
    ) -> bool:
        async with self.db.acquire() as conn:
            async with conn.transaction():
                changed = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recoveries
                       SET latest_observation=$4::jsonb,
                           last_progress_at=clock_timestamp(),
                           next_check_at=clock_timestamp()
                               + make_interval(secs => $5::double precision),
                           claimed_by=NULL, claimed_until=NULL,
                           version=version+1
                     WHERE id=$1 AND version=$2 AND claim_token=$3
                       AND phase IN (
                           'recovering','observing','waiting_runtime','verifying_stop',
                           'attesting','reconciling_outcome'
                       ) AND resolved_at IS NULL
                       AND deadline_at > clock_timestamp()
                       AND claimed_by=$6 AND claimed_until > clock_timestamp()
                       AND EXISTS (
                           SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                            WHERE slot.recovery_id=vm_workspace_recoveries.id
                              AND slot.claim_token=$3
                              AND slot.leased_until > clock_timestamp()
                       )
                    RETURNING 1
                    """,
                    operation_id,
                    version,
                    claim_token,
                    json.dumps(dict(observation)),
                    next_check_seconds,
                    self.worker_id,
                )
                if changed is not None:
                    await conn.execute(
                        "DELETE FROM vm_workspace_recovery_probe_slots "
                        "WHERE recovery_id=$1 AND claim_token=$2",
                        operation_id,
                        claim_token,
                    )
                else:
                    await self._pause_expired_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                    )
        return changed is not None

    async def pause_for_attention(
        self,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        code: WorkspaceRecoveryCode,
        diagnostic: Mapping[str, Any],
    ) -> bool:
        async with self.db.acquire() as conn:
            async with conn.transaction():
                changed = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recoveries
                       SET phase='paused_attention', reason_code=$4,
                           latest_diagnostic=$5::jsonb,
                           claimed_by=NULL, claimed_until=NULL,
                           version=version+1
                    WHERE id=$1 AND version=$2 AND claim_token=$3
                       AND phase IN (
                           'recovering','observing','waiting_runtime','verifying_stop',
                           'attesting','reconciling_outcome'
                       ) AND resolved_at IS NULL
                       AND deadline_at > clock_timestamp()
                       AND claimed_by=$6 AND claimed_until > clock_timestamp()
                       AND EXISTS (
                           SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                            WHERE slot.recovery_id=vm_workspace_recoveries.id
                              AND slot.claim_token=$3
                              AND slot.leased_until > clock_timestamp()
                       )
                    RETURNING 1
                    """,
                    operation_id,
                    version,
                    claim_token,
                    code.value,
                    json.dumps(dict(diagnostic)),
                    self.worker_id,
                )
                if changed is not None:
                    await conn.execute(
                        "UPDATE vm_workspace_recovery_jobs SET participation='attention' "
                        "WHERE recovery_id=$1 AND resolved_at IS NULL",
                        operation_id,
                    )
                    await conn.execute(
                        "DELETE FROM vm_workspace_recovery_probe_slots "
                        "WHERE recovery_id=$1 AND claim_token=$2",
                        operation_id,
                        claim_token,
                    )
                else:
                    await self._pause_expired_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                    )
        return changed is not None

    async def release_recovered(
        self,
        *,
        operation_id: UUID,
        version: int,
        claim_token: int,
        resume_receipt: Mapping[str, Any],
        initial_observation: Mapping[str, Any],
        final_observation: Mapping[str, Any],
    ) -> bool:
        """Release exact participant holds with queue-before-job lock ordering."""

        try:
            async with self.db.acquire() as conn, conn.transaction():
                participants = await conn.fetch(
                    "SELECT job_id,hold_lease_token,prior_job_status,participation,"
                    "checkpoint_id,checkpoint_namespace,prior_control_reference "
                    "FROM vm_workspace_recovery_jobs "
                    "WHERE recovery_id=$1 AND resolved_at IS NULL ORDER BY job_id",
                    operation_id,
                )
                queues: dict[UUID, Any] = {}
                for participant in participants:
                    queues[participant["job_id"]] = await conn.fetchrow(
                        "SELECT state, lease_token, park_reason FROM run_queue "
                        "WHERE unit_id=$1 FOR UPDATE",
                        participant["job_id"],
                    )
                jobs: dict[UUID, Any] = {}
                for participant in participants:
                    jobs[participant["job_id"]] = await conn.fetchrow(
                        "SELECT status, freeze_data, context FROM jobs "
                        "WHERE id=$1 FOR UPDATE",
                        participant["job_id"],
                    )
                operation = await conn.fetchrow(
                    "SELECT *, deadline_at <= clock_timestamp() AS deadline_expired "
                    "FROM vm_workspace_recoveries "
                    "WHERE id=$1 AND version=$2 AND claim_token=$3 "
                    "AND claimed_by=$4 AND claimed_until > clock_timestamp() "
                    "AND phase IN ('recovering','observing','waiting_runtime',"
                    "'verifying_stop','attesting','reconciling_outcome') "
                    "AND resolved_at IS NULL AND EXISTS ("
                    "SELECT 1 FROM vm_workspace_recovery_probe_slots slot "
                    "WHERE slot.recovery_id=vm_workspace_recoveries.id "
                    "AND slot.claim_token=$3 "
                    "AND slot.leased_until > clock_timestamp()) FOR UPDATE",
                    operation_id,
                    version,
                    claim_token,
                    self.worker_id,
                )
                if operation is None:
                    return False
                if operation["deadline_expired"]:
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=WorkspaceRecoveryCode.DEADLINE_EXCEEDED,
                        diagnostic={"reason": "deadline_elapsed_before_release"},
                    )
                    return False
                participants = await conn.fetch(
                    "SELECT job_id,hold_lease_token,prior_job_status,participation,"
                    "checkpoint_id,checkpoint_namespace,prior_control_reference "
                    "FROM vm_workspace_recovery_jobs "
                    "WHERE recovery_id=$1 AND resolved_at IS NULL "
                    "ORDER BY job_id FOR UPDATE",
                    operation_id,
                )
                if not participants or not all(
                    participant["participation"] == "held"
                    and _participant_continuation_safe(participant)
                    for participant in participants
                ):
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN,
                        diagnostic={
                            "reason": "continuation_evidence_changed_or_unknown"
                        },
                    )
                    return False
                initial_error = _observation_authority_error(
                    operation, initial_observation
                )
                final_error = _observation_authority_error(operation, final_observation)
                evidence_error = initial_error or final_error
                if evidence_error is not None:
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=_attestation_error_code(evidence_error),
                        diagnostic={"reason": evidence_error},
                    )
                    return False
                initial = dict(initial_observation)
                final = dict(final_observation)
                if _attestation_authority_key(initial) != _attestation_authority_key(
                    final
                ):
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                        diagnostic={
                            "reason": "final_re_attestation_or_identity_changed"
                        },
                    )
                    return False
                successor = final["successor"]
                assert isinstance(successor, Mapping)
                replacing = str(successor["launcher_uid"]) != str(
                    operation["prior_launcher_uid"] or ""
                )
                if replacing:
                    receipt = await conn.fetchval(
                        """
                        SELECT EXISTS(
                            SELECT 1 FROM vm_workspace_recovery_stop_receipts
                             WHERE recovery_id=$1 AND accepted_claim_token <= $2
                               AND vm_uid=$3 AND vmi_uid=$4
                               AND launcher_uid=$5 AND root_pvc_uid=$6
                               AND evidence_digest=$7
                        )
                        """,
                        operation_id,
                        claim_token,
                        operation["vm_uid"],
                        operation["prior_vmi_uid"],
                        operation["prior_launcher_uid"],
                        operation["root_pvc_uid"],
                        final["stop_receipt_digest"],
                    )
                    if not receipt:
                        await self._pause_claim_locked(
                            conn,
                            operation_id=operation_id,
                            version=version,
                            claim_token=claim_token,
                            worker_id=self.worker_id,
                            code=WorkspaceRecoveryCode.PRIOR_RUNTIME_UNFENCED,
                            diagnostic={"reason": "exact_stop_receipt_not_committed"},
                        )
                        return False
                unsettled_remote = await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_remote_operation_leases "
                    "WHERE owner_kind=$1 AND owner_id=$2 AND settled_at IS NULL)",
                    operation["owner_kind"],
                    operation["owner_id"],
                )
                if unsettled_remote:
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=WorkspaceRecoveryCode.TOOL_OUTCOME_UNKNOWN,
                        diagnostic={"reason": "remote_operation_unsettled_at_release"},
                    )
                    return False
                if operation["owner_kind"] == "job":
                    owner_job = jobs.get(operation["owner_id"])
                    owner_context = (
                        _json(owner_job["context"]) if owner_job is not None else None
                    )
                    owner_vm = (
                        owner_context.get("vm")
                        if isinstance(owner_context, Mapping)
                        else None
                    )
                    projection_current = bool(
                        isinstance(owner_vm, Mapping)
                        and str(owner_vm.get("provision_generation") or "")
                        == str(operation["provision_generation"])
                        and str(owner_vm.get("vm_uid") or "")
                        == str(operation["vm_uid"])
                        and str(owner_vm.get("rootdisk_pvc_uid") or "")
                        == str(operation["root_pvc_uid"])
                        and owner_vm.get("vmi_uid")
                        in (None, str(operation["prior_vmi_uid"]))
                    )
                    if not projection_current:
                        await self._pause_claim_locked(
                            conn,
                            operation_id=operation_id,
                            version=version,
                            claim_token=claim_token,
                            worker_id=self.worker_id,
                            code=WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                            diagnostic={"reason": "owner_vm_projection_changed"},
                        )
                        return False
                retention_pin = await conn.fetchrow(
                    "SELECT pvc_uid,provision_generation "
                    "FROM vm_workspace_recovery_retention_pins "
                    "WHERE recovery_id=$1 AND pvc_uid=$2 "
                    "AND provision_generation=$3 AND released_at IS NULL FOR UPDATE",
                    operation_id,
                    operation["root_pvc_uid"],
                    operation["provision_generation"],
                )
                if retention_pin is None:
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                        diagnostic={
                            "reason": "exact_retention_pin_missing_or_released"
                        },
                    )
                    return False
                projection_errors: list[dict[str, str]] = []
                if not participants:
                    projection_errors.append(
                        {"reason": "recovery_participants_missing"}
                    )
                for participant in participants:
                    job_id = participant["job_id"]
                    hold_token = int(participant["hold_lease_token"])
                    queue = queues[job_id]
                    job = jobs[job_id]
                    queue_valid = bool(
                        queue is not None
                        and queue["state"] == "parked"
                        and queue["park_reason"] == "workspace_recovery"
                        and int(queue["lease_token"]) == hold_token
                    )
                    freeze = _json(job["freeze_data"]) if job is not None else None
                    job_valid = bool(
                        job is not None
                        and job["status"] == "paused"
                        and isinstance(freeze, dict)
                        and freeze.get("freeze_type") == "workspace_recovery"
                        and freeze.get("recovery_id") == str(operation_id)
                        and type(freeze.get("hold_lease_token")) is int
                        and freeze["hold_lease_token"] == hold_token
                    )
                    if not queue_valid or not job_valid:
                        projection_errors.append(
                            {
                                "reason": "participant_projection_mismatch",
                                "job_id": str(job_id),
                                "queue_valid": str(queue_valid).lower(),
                                "job_valid": str(job_valid).lower(),
                            }
                        )
                if projection_errors:
                    await self._pause_claim_locked(
                        conn,
                        operation_id=operation_id,
                        version=version,
                        claim_token=claim_token,
                        worker_id=self.worker_id,
                        code=WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                        diagnostic={"projection_errors": projection_errors},
                    )
                    return False
                if operation["owner_kind"] == "job":
                    revision = owner_vm.get("provisioning_revision", 0)
                    if type(revision) is not int or not 0 <= revision < 2**63 - 2:
                        await self._pause_claim_locked(
                            conn,
                            operation_id=operation_id,
                            version=version,
                            claim_token=claim_token,
                            worker_id=self.worker_id,
                            code=WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                            diagnostic={"reason": "owner_vm_phase_revision_invalid"},
                        )
                        return False
                    successor_phase = None
                    if "provisioning" in owner_vm:
                        phase_now = await conn.fetchval(
                            "SELECT extract(epoch FROM clock_timestamp())::double precision"
                        )
                        try:
                            successor_phase = rebind_recovered_provisioning(
                                owner_vm["provisioning"],
                                expected_identity={
                                    "owner_kind": "job",
                                    "owner_id": str(operation["owner_id"]),
                                    "namespace": operation["namespace"],
                                    "provision_generation": str(
                                        operation["provision_generation"]
                                    ),
                                    "vm_uid": str(operation["vm_uid"]),
                                    "vmi_uid": str(operation["prior_vmi_uid"]),
                                    "rootdisk_pvc_uid": str(operation["root_pvc_uid"]),
                                },
                                successor_vmi_uid=str(successor["vmi_uid"]),
                                now=phase_now,
                            )
                        except (ValueError, TypeError, KeyError):
                            await self._pause_claim_locked(
                                conn,
                                operation_id=operation_id,
                                version=version,
                                claim_token=claim_token,
                                worker_id=self.worker_id,
                                code=WorkspaceRecoveryCode.IDENTITY_CONFLICT,
                                diagnostic={
                                    "reason": "owner_vm_phase_changed_or_invalid"
                                },
                            )
                            return False
                for participant in participants:
                    changed = await release_worker_batch_from_workspace_recovery(
                        conn,
                        job_id=participant["job_id"],
                        recovery_id=operation_id,
                        hold_lease_token=participant["hold_lease_token"],
                        version=version,
                        claim_token=claim_token,
                        claimed_by=self.worker_id,
                        resume_receipt=dict(resume_receipt),
                    )
                    if not changed:
                        raise _RecoveryClaimLost
                    job_changed = await conn.fetchval(
                        "UPDATE jobs SET freeze_data=NULL, "
                        "status=CASE WHEN $4::text='created' THEN 'created' "
                        "ELSE status END "
                        "WHERE id=$1 AND status='paused' "
                        "AND freeze_data->>'freeze_type'='workspace_recovery' "
                        "AND freeze_data->>'recovery_id'=$2 "
                        "AND freeze_data->>'hold_lease_token'=$3 "
                        "RETURNING 1",
                        participant["job_id"],
                        str(operation_id),
                        str(participant["hold_lease_token"]),
                        participant["prior_job_status"],
                    )
                    if job_changed is None:
                        raise RuntimeError("workspace recovery job projection changed")
                if operation["owner_kind"] == "job":
                    projected = {
                        "status": "ready",
                        "provision_generation": str(operation["provision_generation"]),
                        "vm_uid": str(operation["vm_uid"]),
                        "rootdisk_pvc_uid": str(operation["root_pvc_uid"]),
                        "vmi_uid": str(successor.get("vmi_uid") or ""),
                        "active_pod_uid": str(successor.get("launcher_uid") or ""),
                        "pod_ip": successor.get("pod_ip"),
                        "ssh_host": successor.get("pod_ip"),
                        "ssh_port": 22,
                        "ssh_registration_id": successor.get("ssh_registration_id"),
                        # Both ordinary readiness and recovery qualify this
                        # endpoint through the provisioner's pinned SSH probe.
                        # Dispatch requires that authority marker; recovery
                        # provenance remains in the durable recovery ledger.
                        "ssh_ready_source": "provisioner_probe",
                        "recovering": False,
                        "provisioning_revision": revision + 1,
                    }
                    if successor_phase is not None:
                        projected["provisioning"] = successor_phase
                    bound = await conn.fetchval(
                        """
                        UPDATE jobs
                           SET context=jsonb_set(
                               COALESCE(context,'{}'::jsonb),'{vm}',
                               COALESCE(context->'vm','{}'::jsonb) || $2::jsonb
                           )
                         WHERE id=$1
                           AND context->'vm'->>'provision_generation'=$3
                           AND context->'vm'->>'vm_uid'=$4
                           AND context->'vm'->>'rootdisk_pvc_uid'=$5
                           AND COALESCE(context->'vm'->'provisioning_revision',
                                        '0'::jsonb)=$6::jsonb
                           AND COALESCE(context->'vm'->>'vmi_uid','')=$7
                        RETURNING 1
                        """,
                        operation["owner_id"],
                        json.dumps(projected),
                        str(operation["provision_generation"]),
                        str(operation["vm_uid"]),
                        str(operation["root_pvc_uid"]),
                        json.dumps(revision),
                        str(owner_vm.get("vmi_uid") or ""),
                    )
                    if bound is None:
                        # Participant releases above are in this transaction.
                        # An unexpected projection CAS miss must roll them back.
                        raise _RecoveryClaimLost
                pin_released = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recovery_retention_pins pin
                       SET released_at=clock_timestamp()
                     WHERE pin.recovery_id=$1 AND pin.pvc_uid=$2
                       AND pin.provision_generation=$3 AND pin.released_at IS NULL
                       AND EXISTS (
                           SELECT 1 FROM vm_workspace_recoveries recovery
                           JOIN vm_workspace_recovery_probe_slots slot
                             ON slot.recovery_id=recovery.id
                            AND slot.claim_token=recovery.claim_token
                          WHERE recovery.id=$1 AND recovery.version=$4
                            AND recovery.claim_token=$5
                            AND recovery.claimed_by=$6
                            AND recovery.claimed_until > clock_timestamp()
                            AND recovery.deadline_at > clock_timestamp()
                            AND recovery.resolved_at IS NULL
                            AND slot.leased_until > clock_timestamp()
                       )
                    RETURNING 1
                    """,
                    operation_id,
                    operation["root_pvc_uid"],
                    operation["provision_generation"],
                    version,
                    claim_token,
                    self.worker_id,
                )
                if pin_released is None:
                    raise _RecoveryClaimLost
                recovered = await conn.fetchval(
                    """
                    UPDATE vm_workspace_recoveries
                       SET phase='recovered', resolved_at=clock_timestamp(),
                           claimed_by=NULL, claimed_until=NULL, version=version+1
                     WHERE id=$1 AND version=$2 AND claim_token=$3
                       AND phase IN (
                           'recovering','observing','waiting_runtime','verifying_stop',
                           'attesting','reconciling_outcome'
                       ) AND resolved_at IS NULL
                       AND claimed_by=$4 AND claimed_until > clock_timestamp()
                       AND deadline_at > clock_timestamp()
                       AND EXISTS (
                           SELECT 1 FROM vm_workspace_recovery_probe_slots slot
                            WHERE slot.recovery_id=vm_workspace_recoveries.id
                              AND slot.claim_token=$3
                              AND slot.leased_until > clock_timestamp()
                       )
                    RETURNING 1
                    """,
                    operation_id,
                    version,
                    claim_token,
                    self.worker_id,
                )
                if recovered is None:
                    raise _RecoveryClaimLost
                if operation["owner_kind"] == "job":
                    from orchestrator.services.vm_resource_job_runtime import (
                        installed_job_resource_store,
                    )

                    resource_retry = await conn.fetchrow(
                        "SELECT * FROM vm_creation_retries WHERE job_id=$1 "
                        "AND provision_generation=$2 FOR UPDATE",
                        operation["owner_id"],
                        operation["provision_generation"],
                    )
                    resource = await installed_job_resource_store(
                        conn,
                        self.db,
                        resource_retry["controller_configuration"]
                        if resource_retry is not None
                        else None,
                        fresh=False,
                    )
                    if resource is not None:
                        await resource.append_recovery_successor_on_conn(
                            conn,
                            retry=resource_retry,
                            operation=operation,
                            final_observation=final,
                        )
                slot_released = await conn.fetchval(
                    "DELETE FROM vm_workspace_recovery_probe_slots "
                    "WHERE recovery_id=$1 AND claim_token=$2 RETURNING 1",
                    operation_id,
                    claim_token,
                )
                if slot_released is None:
                    raise _RecoveryClaimLost
        except (_RecoveryClaimLost, ResourceAdmissionError):
            return False
        return True


__all__ = [
    "CleanupPermit",
    "RecoveryClaim",
    "RetentionPinCommand",
    "VMWorkspaceRecoveryStore",
    "WorkspaceRecoveryControlConflict",
    "acquire_vm_cleanup_permit",
    "cleanup_intent_digest",
    "completed_cleanup_outcome",
    "complete_vm_cleanup_permit",
]
