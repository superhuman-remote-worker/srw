"""Durable exact-runtime VM idle operations.

The Job adapter serializes with stateless worker claims (queue before Job).
External VM effects are deliberately outside these transactions.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
import json
import logging
import math
import os
import time
import httpx
from typing import Any, Literal, Mapping
from uuid import UUID, uuid4

from fastapi import HTTPException
from shared.operator_pause_hold import joined_queued_feedback
from shared.phase_boundary_approval import (
    phase_approval_context,
    phase_approval_drop_sql,
)
from shared.pinned_job_delivery import stamp_pinned_resume_input_ids
from shared.pinned_session_identity import PinnedJobRecipient
from orchestrator.services.container_idle_settings import (
    container_restore_max_attempts,
    container_restore_start_deadline_seconds,
)
from orchestrator.services.job_workspace_wake import (
    QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON,
)
from orchestrator.services.pinned_k8s_effect import pod_containers_are_terminal
from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
from orchestrator.services.vm_creation_retry_store import (
    VMCreationRetryConflict,
    VMCreationRetryStore,
)
from orchestrator.services.vm_kept_disk import (
    VOLUME_MISSING,
    VOLUME_REPLACED,
    VOLUME_UNCHECKED,
    why_session_has_no_vm,
)
from orchestrator.services.vm_provisioner import (
    VMTeardownIdentity,
    vm_persistent_rootdisk_enabled,
)
from orchestrator.services.vm_provisioning_cleanup import recycle_provisioning_vm
from orchestrator.services.vm_remote_operation import (
    VMRemoteOperationUnavailable,
    _identity_from_row,
    vm_remote_operation_protocol_enabled,
)
from orchestrator.services.vm_workspace_recovery_store import (
    _job_workspace_owner,
    acquire_vm_cleanup_permit,
    complete_vm_cleanup_permit,
    completed_cleanup_outcome,
    vm_cleanup_kwargs,
)
from orchestrator.services.workspace_sleep_gate import live_talk_sql
from shared.workspace_idle_policy import (
    IdlePolicyError,
    RuntimeIdentity,
    evaluate_idle,
    read_episode,
)
from shared.vm_creation_retry import RETAINED_DISK_GONE
from shared.vm_disk_unusable import DISK_UNUSABLE
from shared.vm_resource_admission import ResourceAdmissionError

logger = logging.getLogger(__name__)

# Why a wake has no ready VM, as its owner reads it.
VM_START_PENDING = "vm_start_pending"
NO_FREE_MACHINE = "resource_reservation_unavailable"
START_TIMED_OUT = "start_timed_out"
START_FAILED = "workspace_start_failed"
RESTORE_FAILED = "restore_failed"
DISK_MISSING = "disk_missing"
# Why a VM is not stopped: its disk would go with it, or nobody says it stays.
DISK_GOES_WITH_VM = "disk_goes_with_vm"
DISK_UNCONFIRMED = "disk_unconfirmed"
# What is left of a sleep whose Job has ended is being finished.
OWNER_ENDED = "owner_ended"
# Refusals of a start that asking again cannot change, and their public names.
_FINAL_REFUSALS = {
    RETAINED_DISK_GONE: DISK_MISSING,
    VOLUME_MISSING: VOLUME_MISSING,
    VOLUME_REPLACED: VOLUME_REPLACED,
    "execution_manifest_changed": "execution_manifest_changed",
    "job_admission_expired": "job_admission_expired",
}
# Refusals of a start that belong to an ordinary control of the Job, or to an outage.
_PASSING_REFUSALS = {
    "job_control_busy",
    "job_completion_pending",
    "predecessor_cleanup_pending",
    VOLUME_UNCHECKED,
}
# Nobody should wait in front of a wake that is held for one of these.
_GIVEN_UP = [
    START_TIMED_OUT,
    START_FAILED,
    RESTORE_FAILED,
    DISK_UNUSABLE,
    *_FINAL_REFUSALS.values(),
]
# A creation stops for the first by itself after 15 minutes of an outage; the
# others are asked again when a person asks for the workspace again.
_CONTROLLER_UNAVAILABLE = "controller_unavailable"
_TRIED_AGAIN = {RESTORE_FAILED, DISK_UNUSABLE}
_ASKED_AGAIN_BY_A_PERSON = [
    # Once an operator has brought the disk back.
    DISK_UNUSABLE,
    "vm_creation_retry_blocked",
    "creation_configuration_unproven",
]
_CREATION_WAITS_FOR_A_MACHINE = {
    "capacity_wait",
    "controller_count_wait",
    "resource_unavailable",
    "resource_wait",
}
# No VM can come from a creation in one of these states any more.
_WITHDRAWN = {None, "settled"}
_TERMINAL_JOB = {"completed", "failed", "cancelled"}
# The pause between two looks at a VM that nobody may give back.
_FIRST_PAUSE_SECONDS = 60
_LONGEST_PAUSE_SECONDS = 900
# How long an ordinary shutdown and the start of an agent may take before the
# wait for them is something to look at.
_SHORT_WAIT_SECONDS = 600
# In context.vm: a person asked again while this start was being given back.
_ASKED_AGAIN = "_wake_asked_again"


@dataclass(frozen=True, slots=True)
class WakeProgress:
    """How far the VM of an open wake is, in the database's time.

    ``reason`` is why it is not ready; ``no_vm`` without one means that the VM
    has not been asked for.
    """

    state: Literal[
        "no_vm",
        "waiting_for_machine",
        "no_controller",
        "blocked",
        "starting",
        "overdue",
        "ready",
    ]
    reason: str | None = None
    vm_made_at: datetime | None = None
    # Until the VM is overdue; None while there is no VM or it is.
    seconds_left: int | None = None
    # Whether its charge names the machine that runs now. Without that the
    # charge cannot be closed, so the VM cannot be given back.
    bound: bool = True


# Owner and reason of every refusal this process has logged. A refusal before
# the admission has no row that could remember it.
_logged_refusals: set[tuple[str, str, str]] = set()


def _refused(owner_kind: str, owner_id: Any, reason: str) -> None:
    """Say once per process why this owner's VM is not put to sleep."""
    key = (owner_kind, str(owner_id), reason)
    if key in _logged_refusals:
        return
    if len(_logged_refusals) >= 10_000:
        _logged_refusals.clear()
    _logged_refusals.add(key)
    logger.log(
        # These do not go away by waiting.
        logging.WARNING
        if reason in {"retained_network_profile_unproven", DISK_GOES_WITH_VM}
        else logging.INFO,
        "VM idle release held for %s %s: %s",
        *key,
    )


def _log_held(
    phase: str,
    owner_kind: str,
    owner_id: Any,
    reason: str,
    *,
    known: bool,
    attention: bool = True,
) -> None:
    """One line per reason, also after a restart: the row remembers it.

    A WARNING for one that needs a look, INFO for a wait that ends by itself.
    """
    logger.log(
        logging.DEBUG if known else logging.WARNING if attention else logging.INFO,
        "VM idle release held for %s %s: %s"
        if phase in {"releasing", "release_held"}
        else "VM wake held for %s %s: %s",
        owner_kind,
        owner_id,
        reason,
    )


def _next_pause(operation: Mapping[str, Any], *same: str) -> int:
    """Twice the pause before the last look, while it waits for the same."""
    last, since = operation["retry_after"], operation["last_progress_at"]
    if (
        operation["reason"] not in (same or (VM_START_PENDING, START_TIMED_OUT))
        or last is None
        or since is None
    ):
        return _FIRST_PAUSE_SECONDS
    doubled = 2 * round((last - since).total_seconds())
    return min(max(doubled, _FIRST_PAUSE_SECONDS), _LONGEST_PAUSE_SECONDS)


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, dict) else {}


def _episode_document(value: Any) -> dict[str, Any] | None:
    return None if value is None else _object(value)


def _uuid(value: Any) -> UUID | None:
    try:
        parsed = UUID(str(value))
        return parsed if str(parsed) == str(value) else None
    except (TypeError, ValueError, AttributeError):
        return None


def _release_kind(operation: Mapping[str, Any]) -> str:
    # During the 0275 rollout an older 0270-0273 schema has only stateless
    # operations. Never index the new field before the migration is present.
    return operation["release_kind"] if "release_kind" in operation else "stateless"


async def _idle_resource_binding_on_conn(
    conn, db, *, retry, operation, released_replay: bool = False
):
    """Resolve an owed v3 charge from its frozen retry, never from VM context."""
    from orchestrator.services.vm_resource_job_runtime import (
        installed_job_resource_store,
    )

    configuration = _object(retry["controller_configuration"])
    charge = await conn.fetchrow(
        "SELECT state,release_evidence FROM vm_resource_reservations "
        "WHERE request_id=$1",
        retry["request_id"],
    )
    if charge is None:
        if configuration.get("version") == 3:
            raise ResourceAdmissionError("resource_idle_charge_unproven")
        return None
    if configuration.get("version") != 3:
        raise ResourceAdmissionError("resource_idle_policy_unproven")
    if charge["state"] == "released":
        proof = _object(charge["release_evidence"])
        stop_digest = await conn.fetchval(
            "SELECT 'sha256:'||encode(sha256(convert_to(stop_evidence::text,'UTF8')),'hex') "
            "FROM vm_idle_operations WHERE id=$1",
            operation["id"],
        )
        if (
            not released_replay
            or proof.get("kind") != "exact_compute_absent"
            or proof.get("operation_id") != str(operation["id"])
            or proof.get(
                "thread_id" if operation["owner_kind"] == "thread" else "job_id"
            )
            != str(operation["owner_id"])
            or proof.get("provision_generation")
            != str(operation["provision_generation"])
            or proof.get("vm_uid") != str(operation["vm_uid"])
            or proof.get("vmi_uid") != str(operation["vmi_uid"])
            or proof.get("launcher_uid") != str(operation["launcher_uid"])
            or proof.get("pvc_uid") != str(operation["pvc_uid"])
            or proof.get("stop_evidence_digest") != stop_digest
        ):
            raise ResourceAdmissionError("resource_idle_charge_changed")
        return None
    resource = await installed_job_resource_store(
        conn,
        db,
        retry["controller_configuration"],
        fresh=False,
    )
    if resource is None:
        raise ResourceAdmissionError("resource_idle_policy_unproven")
    return resource


async def _pinned_stop_valid_on_conn(conn: Any, operation: Mapping[str, Any]) -> bool:
    """Check one direct stop or one immutable prior access-only stop link."""
    if _release_kind(operation) != "pinned_job":
        return False
    stop = _object(operation["pinned_stop_evidence"])
    if (
        operation["pinned_terminal_observed_at"] is None
        or operation["pinned_stop_verified_at"] is None
        or stop.get("version") != 1
        or stop.get("kind")
        not in {
            "pinned_job_agent_stop",
            "pinned_job_agent_stop_reuse",
        }
        or stop.get("operation_id") != str(operation["id"])
        or stop.get("job_id") != str(operation["owner_id"])
        or stop.get("agent_id") != str(operation["pinned_agent_id"])
        or stop.get("process_generation") != operation["pinned_process_generation"]
        or stop.get("pod_name") != operation["pinned_agent_pod_name"]
        or stop.get("pod_namespace") != operation["pinned_agent_pod_namespace"]
        or stop.get("pod_uid") != operation["pinned_agent_pod_uid"]
        or stop.get("delivery_id") != str(operation["pinned_delivery_id"])
        or stop.get("terminal_containers_observed") is not True
        or stop.get("final_absence") not in {"exact_absent", "replacement"}
    ):
        return False
    if stop["kind"] == "pinned_job_agent_stop":
        return stop.get("prior_operation_id") is None
    prior_id = _uuid(stop.get("prior_operation_id"))
    if prior_id is None:
        return False
    prior = await conn.fetchrow(
        "SELECT * FROM vm_idle_operations WHERE id=$1 AND owner_kind='job' "
        "AND owner_id=$2 AND episode_id=$3",
        prior_id,
        operation["owner_id"],
        operation["episode_id"],
    )
    if prior is None:
        return False
    prior_stop = _object(prior["pinned_stop_evidence"])
    successor = _object(_object(prior["access_rebind_proof"]).get("successor"))
    return bool(
        prior["release_kind"] == "pinned_job"
        and prior["phase"] == "ready"
        and prior["closed_at"] is not None
        and prior["episode_revision"] + 1 == operation["episode_revision"]
        and prior["pinned_delivery_id"] == operation["pinned_delivery_id"]
        and prior["pinned_wait_receipt_id"] == operation["pinned_wait_receipt_id"]
        and prior["pinned_agent_id"] == operation["pinned_agent_id"]
        and prior["pinned_agent_pod_uid"] == operation["pinned_agent_pod_uid"]
        and prior["pinned_terminal_observed_at"]
        == operation["pinned_terminal_observed_at"]
        and prior["pinned_stop_verified_at"] == operation["pinned_stop_verified_at"]
        and prior_stop.get("operation_id") == str(prior["id"])
        and prior_stop.get("pod_uid") == stop["pod_uid"]
        and prior_stop.get("final_absence") == stop["final_absence"]
        and successor
        == {
            "generation": str(operation["provision_generation"]),
            "vm_uid": str(operation["vm_uid"]),
            "vmi_uid": str(operation["vmi_uid"]),
            "launcher_uid": str(operation["launcher_uid"]),
            "pvc_uid": str(operation["pvc_uid"]),
        }
    )


async def retained_terminal_rootdisk(
    db: Any, *, job_id: str, generation: str | None, pvc_uid: str | None
) -> bool:
    """Whether this disk stays until its Job is deleted, whatever the flags say.

    That of a final review that was released, and that of any Job that ended while
    its VM slept: a Job never loses its disk by ending while its VM is off.
    """
    owner, generation_id, pvc_id = (_uuid(job_id), _uuid(generation), _uuid(pvc_uid))
    if None in (owner, generation_id, pvc_id):
        return False
    async with db.acquire() as conn:
        if not await conn.fetchval(
            "SELECT to_regclass('public.vm_idle_operations') IS NOT NULL"
        ):
            return False
        return bool(
            await conn.fetchval(
                "SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' AND owner_id=$1 "
                "AND provision_generation=$2 AND pvc_uid=$3 "
                "AND (storage_disposition='retention_unknown' OR phase='superseded') "
                # This VM was never stopped by the sleep: its disk was not kept.
                "AND NOT (phase='superseded' AND reason IS NOT DISTINCT FROM $4) "
                "LIMIT 1",
                owner,
                generation_id,
                pvc_id,
                DISK_GOES_WITH_VM,
            )
        )


async def _reviewed_vm_in_use_on_conn(
    conn: Any, owner_id: UUID, *, sleeps: bool = False
) -> bool:
    """Whether somebody or something still works in the VM of a final review.

    ``sleeps``: its sleep has the VM. What stops it, or makes the next one, is not
    in the way of an approval.
    """
    return bool(
        await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM vm_idle_access_leases WHERE owner_kind='job' "
            "AND owner_id=$1 AND closed_at IS NULL AND expires_at>clock_timestamp()) "
            "OR NOT $2 AND EXISTS(SELECT 1 FROM vm_remote_operation_leases WHERE owner_kind='job' "
            "AND owner_id=$1 AND settled_at IS NULL) "
            "OR EXISTS(SELECT 1 FROM vm_workspace_recoveries WHERE owner_kind='job' "
            "AND owner_id=$1 AND resolved_at IS NULL) "
            "OR EXISTS(SELECT 1 FROM vm_workspace_recovery_jobs WHERE job_id=$1 "
            "AND resolved_at IS NULL) "
            "OR NOT $2 AND EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions WHERE owner_kind='job' "
            "AND owner_id=$1 AND completed_at IS NULL) "
            "OR EXISTS(SELECT 1 FROM jobs WHERE parent_job_id=$1 "
            "AND status NOT IN ('completed','failed','cancelled') "
            "AND context->>'inherits_parent_workspace'='true') "
            "OR EXISTS(SELECT 1 FROM job_completion_commands WHERE job_id=$1 "
            "AND state IN ('pending','finalizing','parked')) "
            "OR EXISTS(SELECT 1 FROM job_completion_sweep_exclusions WHERE job_id=$1)",
            owner_id,
            sleeps,
        )
    )


class JobVMStillStopping(RuntimeError):
    """The VM of an ended Job still stops for its sleep, or its start goes back.

    Nothing went wrong: the sweeper finishes that, and the end of the Job goes on.
    """


class JobGoesBackToWork(RuntimeError):
    """Somebody sent a Job in review back to work, and its VM wakes for that."""


async def ask_for_no_vm_on_conn(conn: Any, job_id: UUID) -> None:
    """An ended Job gets no VM of which only the settings were asked for.

    The preflight itself gives up only that of a cancelled or a completed Job
    (``VMCreationPreflightStore.settle_cancelled``), and a failed one may still get
    its VM. The caller holds the lock of the Job.
    """
    context = _object(
        await conn.fetchval("SELECT context FROM jobs WHERE id=$1", job_id)
    )
    vm = _object(context.get("vm"))
    preflight = _object(vm.get("creation_preflight"))
    if preflight.get("state") not in {
        "queued",
        "resolving",
        "attention",
    } or await conn.fetchval(
        "SELECT EXISTS(SELECT 1 FROM vm_creation_retries "
        "WHERE owner_kind='job' AND job_id=$1 AND provision_generation::text=$2)",
        job_id,
        vm.get("provision_generation"),
    ):
        return
    preflight.update(
        state="settled",
        revision=preflight["revision"] + 1,
        claim_token=None,
        claim_expires_at=None,
        reason="creation_cancelled_before_issuance",
    )
    vm["creation_preflight"] = preflight
    context["vm"] = vm
    context.pop("_vm_creation_pending", None)
    await conn.execute(
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1", job_id, json.dumps(context)
    )


class _ThreadIdleAdmissionLost(Exception):
    """Roll back a staged retirement token when its atomic idle source loses."""


class VMIdleLifecycleStore:
    def __init__(self, db: Any) -> None:
        self.db = db

    async def schema_available(self) -> bool:
        async with self.db.acquire() as conn:
            return bool(
                await conn.fetchval(
                    "SELECT to_regclass('public.vm_idle_operations') IS NOT NULL"
                )
            )

    async def admit_thread_release(
        self,
        thread_id: str,
        *,
        episode_id: str,
        revision: int,
        identity: Mapping[str, Any],
        turn_quiescent: bool,
    ) -> dict[str, Any] | None:
        """Bind one proved natural pause to the existing pinned retirement token.

        The caller probes the exact agent turn outside SQL locks. This method
        rechecks durable admission and makes the owner/token/operation one
        transaction; the later retirement funnel still rechecks quiescence.
        """
        from orchestrator.services.vm_remote_operation import (
            VMRemoteOperationUnavailable,
            _identity_from_row,
        )
        from orchestrator.services.vm_resource_job_runtime import (
            configured_enforcement_policy,
        )
        from shared.workspace_contract import vm_mode_from_env

        refused = partial(_refused, "thread", thread_id)
        owner_id, source_id = _uuid(thread_id), _uuid(episode_id)
        expected = {
            key: _uuid(identity.get(key)) if isinstance(identity, Mapping) else None
            for key in ("generation", "vm_uid", "vmi_uid", "launcher_uid", "pvc_uid")
        }
        if (
            owner_id is None
            or source_id is None
            or type(revision) is not int
            or revision < 1
            or None in expected.values()
        ):
            return refused("runtime_identity_incomplete")
        try:
            async with self.db.acquire() as conn, conn.transaction():
                thread = await conn.fetchrow(
                    "SELECT * FROM threads WHERE id=$1 FOR UPDATE",
                    owner_id,
                )
                if thread is None:
                    return refused("owner_missing")
                if thread["execution_lane"] != "pinned":
                    return refused("unsupported_lane")
                open_operation = await conn.fetchrow(
                    "SELECT * FROM vm_idle_operations WHERE owner_kind='thread' "
                    "AND owner_id=$1 AND closed_at IS NULL FOR UPDATE",
                    owner_id,
                )
                if open_operation is not None:
                    return (
                        dict(open_operation)
                        if (
                            open_operation["release_kind"] == "pinned_thread"
                            and open_operation["episode_id"] == source_id
                            and open_operation["episode_revision"] == revision
                            and all(
                                open_operation[column] == expected[key]
                                for key, column in (
                                    ("generation", "provision_generation"),
                                    ("vm_uid", "vm_uid"),
                                    ("vmi_uid", "vmi_uid"),
                                    ("launcher_uid", "launcher_uid"),
                                    ("pvc_uid", "pvc_uid"),
                                )
                            )
                        )
                        else refused("other_idle_operation_open")
                    )
                if (
                    os.getenv("WORKSPACE_IDLE_RELEASE_ENABLED", "").lower()
                    not in {"1", "true", "yes", "on"}
                    or not vm_remote_operation_protocol_enabled()
                    or not vm_persistent_rootdisk_enabled()
                    or vm_mode_from_env() != "same-cluster"
                ):
                    return refused("idle_release_disabled")
                if not turn_quiescent:
                    return refused("turn_in_flight")
                if (
                    thread["status"] != "awaiting_user"
                    or thread["agent_id"] is None
                    or thread["runtime_attach_token"] is None
                    or thread["runtime_retirement_token"] is not None
                    or thread["workspace_idle_revision"] != revision
                ):
                    return refused("owner_changed")
                episode = read_episode(
                    _episode_document(thread["workspace_idle_episode"]),
                    revision=revision,
                )
                runtime = RuntimeIdentity(
                    "thread",
                    str(owner_id),
                    "vm",
                    str(expected["generation"]),
                    str(expected["vm_uid"]),
                )
                now = await conn.fetchval("SELECT clock_timestamp()")
                decision = evaluate_idle(
                    episode,
                    now=now,
                    runtime=runtime,
                    enabled=True,
                    human_wait_current=bool(
                        episode is not None
                        and episode.wait_kind == "natural_pause"
                        and episode.episode_id == episode_id
                    ),
                    supported=True,
                )
                if decision.state != "eligible":
                    if decision.state == "warm":  # Not due yet.
                        return None
                    return refused(decision.reason)
                metadata = _object(thread["metadata"])
                vm = _object(metadata.get("vm"))
                try:
                    attested = _identity_from_row(
                        dict(thread),
                        owner_kind="thread",
                        owner_id=str(owner_id),
                        operation_kind="idle_policy",
                    )
                except VMRemoteOperationUnavailable:
                    return refused("identity_unverified")
                if (
                    attested.workspace_generation != str(expected["generation"])
                    or attested.vm_uid != str(expected["vm_uid"])
                    or attested.launcher_pod_uid != str(expected["launcher_uid"])
                    or _uuid(vm.get("vmi_uid")) != expected["vmi_uid"]
                    or _uuid(vm.get("rootdisk_pvc_uid")) != expected["pvc_uid"]
                    or _uuid(vm.get("vm_uid")) != expected["vm_uid"]
                ):
                    return refused("capture_identity_changed")
                if _object(metadata.get("ide_session")).get("status") in {
                    "active",
                    "idle",
                    "restoring",
                }:
                    return refused("active_workspace_access")
                agent = await conn.fetchrow(
                    "SELECT id,thread_id,pod_uid,hostname,status,metadata "
                    "FROM agents WHERE id=$1 FOR SHARE",
                    thread["agent_id"],
                )
                pod = _object(metadata.get("agent_pod"))
                if (
                    agent is None
                    or agent["thread_id"] != owner_id
                    or str(agent["pod_uid"] or "") != str(pod.get("pod_uid") or "")
                    or agent["hostname"] != pod.get("pod_name")
                    or agent["status"] not in {"session", "working", "ready"}
                ):
                    return refused("session_agent_changed")
                held = await conn.fetchval(
                    "SELECT CASE WHEN EXISTS(SELECT 1 FROM thread_input_deliveries "
                    "WHERE thread_id=$1 AND state NOT IN ('settled','cancelled')) "
                    "THEN 'input_pending' "
                    "WHEN EXISTS(SELECT 1 FROM thread_control_requests "
                    "WHERE thread_id=$1 AND outcome IS NULL) THEN 'control_pending' "
                    "WHEN EXISTS(SELECT 1 FROM thread_permission_requests "
                    "WHERE thread_id=$1 AND status='pending') "
                    "THEN 'permission_pending' "
                    "WHEN EXISTS(SELECT 1 FROM threads WHERE parent_thread_id=$1 "
                    "AND status NOT IN ('ended','deleted')) THEN 'child_active' "
                    "WHEN EXISTS(SELECT 1 FROM vm_idle_access_leases "
                    "WHERE owner_kind='thread' AND owner_id=$1 AND closed_at IS NULL "
                    "AND expires_at>clock_timestamp()) "
                    "THEN 'active_workspace_access' "
                    "WHEN EXISTS(SELECT 1 FROM vm_remote_operation_leases "
                    "WHERE owner_kind='thread' AND owner_id=$1 AND settled_at IS NULL) "
                    "THEN 'remote_operation_active' "
                    "WHEN EXISTS(SELECT 1 FROM vm_workspace_recoveries "
                    "WHERE owner_kind='thread' AND owner_id=$1 AND resolved_at IS NULL) "
                    "THEN 'recovery_hold' "
                    "WHEN EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                    "WHERE owner_kind='thread' AND owner_id=$1 AND completed_at IS NULL) "
                    "THEN 'cleanup_hold' END",
                    owner_id,
                )
                if held:
                    return refused(held)
                selected_resource = configured_enforcement_policy()
                retry = await conn.fetchrow(
                    "SELECT * FROM vm_creation_retries WHERE owner_kind='thread' "
                    "AND thread_id=$1 AND provision_generation=$2 FOR UPDATE",
                    owner_id,
                    expected["generation"],
                )
                if retry is None:
                    if selected_resource is not None:
                        return refused("resource_idle_charge_unproven")
                elif (
                    retry["state"] != "succeeded"
                    or retry["observed_vm_uid"] != expected["vm_uid"]
                    or retry["observed_pvc_uid"] != expected["pvc_uid"]
                    or selected_resource is not None
                    and _object(retry["controller_configuration"]).get("version") != 3
                ):
                    return refused("vm_creation_unproven")
                retirement = await self.db.begin_pinned_thread_retirement(
                    str(owner_id),
                    permanent=False,
                    settle_status="suspended",
                    expected_runtime_generation=str(thread["runtime_generation"]),
                    expected_agent_id=str(thread["agent_id"]),
                    expected_attach_token=str(thread["runtime_attach_token"]),
                    initiator="system",
                    _connection=conn,
                )
                if retirement.get("state") != "pending" or retirement.get("reused"):
                    return refused("retirement_refused")
                if not await self.db.authorize_pinned_thread_retirement(
                    str(owner_id),
                    token=retirement["token"],
                    generation=retirement["generation"],
                    settle_status="suspended",
                    _connection=conn,
                ):
                    raise _ThreadIdleAdmissionLost("retirement_refused")
                captured_pod = _object(
                    _object(retirement.get("context")).get("agent_pod")
                )
                if captured_pod.get("protection_protocol") != "finalizer_v1" or not all(
                    captured_pod.get(key)
                    for key in (
                        "pod_name",
                        "pod_uid",
                        "namespace",
                    )
                ):
                    raise _ThreadIdleAdmissionLost("agent_pod_unprotected")
                operation = await conn.fetchrow(
                    "INSERT INTO vm_idle_operations "
                    "(owner_kind,owner_id,release_kind,phase,episode_id,"
                    "episode_revision,provision_generation,vm_uid,vmi_uid,"
                    "launcher_uid,pvc_uid,retained_kind,thread_runtime_generation,"
                    "thread_retirement_token,thread_agent_pod_identity) VALUES "
                    "('thread',$1,'pinned_thread','releasing',$2,$3,$4,$5,$6,"
                    "$7,$8,'rootdisk',$9,$10,$11::jsonb) RETURNING *",
                    owner_id,
                    source_id,
                    revision,
                    expected["generation"],
                    expected["vm_uid"],
                    expected["vmi_uid"],
                    expected["launcher_uid"],
                    expected["pvc_uid"],
                    UUID(retirement["generation"]),
                    UUID(retirement["token"]),
                    json.dumps(captured_pod),
                )
                vm.update(
                    status="suspending", _suspend_remote_io_closed=str(operation["id"])
                )
                metadata["vm"] = vm
                changed = await conn.fetchval(
                    "UPDATE threads SET metadata=$2::jsonb WHERE id=$1 "
                    "AND runtime_retirement_token=$3 RETURNING id",
                    owner_id,
                    json.dumps(metadata),
                    UUID(retirement["token"]),
                )
                if changed is None:
                    raise _ThreadIdleAdmissionLost("owner_changed")
                if retry is not None:
                    resource = await _idle_resource_binding_on_conn(
                        conn,
                        self.db,
                        retry=retry,
                        operation=operation,
                    )
                    if (
                        resource is not None
                        and not await resource.mark_idle_teardown_on_conn(
                            conn,
                            retry=retry,
                            operation=operation,
                        )
                    ):
                        raise ResourceAdmissionError("resource_idle_charge_changed")
                return dict(operation)
        except _ThreadIdleAdmissionLost as lost:
            return refused(str(lost))

    async def approve_terminal_review_on_conn(
        self,
        conn,
        *,
        job_id: str,
        claim_id: str,
        expected_source: Mapping[str, Any] | None,
        publication: Mapping[str, Any],
        disk_stays_of: VMTeardownIdentity | None,
        queue_state_before_claim: str | None = None,
        queue_token_before_claim: str | None = None,
    ) -> dict[str, Any] | None:
        """Bind final approval, no-wake and retained storage before Job terminal exit.

        CompletionControl.finish_claim owns the queue -> Job locks and the
        surrounding transaction. This method performs no external I/O.

        ``disk_stays_of`` is the VM whose disk, as the controller said just
        before, stays without it. Only that VM gets a new release; an open one
        is joined, it asks for itself before each stop.
        """
        if (
            not conn.is_in_transaction()
            or _uuid(job_id) is None
            or _uuid(claim_id) is None
        ):
            return None
        owner_id = UUID(job_id)
        job = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1 FOR UPDATE", owner_id)
        if (
            job is None
            or job["status"] != "pending_review"
            or job["execution_lane"] not in {"stateless", "pinned"}
        ):
            return None
        context = _object(job["context"])
        from orchestrator.services.completion_control import (
            completion_control_claim_owned_active,
        )

        now = await conn.fetchval("SELECT clock_timestamp()")
        if _object(context.get("_completion_control_claim")).get(
            "source"
        ) != "public_approve" or not completion_control_claim_owned_active(
            context,
            claim_id,
            now_epoch=now.timestamp(),
        ):
            return None
        episode = read_episode(
            _episode_document(job["workspace_idle_episode"]),
            revision=job["workspace_idle_revision"],
        )
        from orchestrator.services.vm_idle_phase_approval import (
            finalized_review_source,
        )
        from orchestrator.services.vm_idle_phase_approval import (
            review_source_snapshot,
        )

        if episode is None or review_source_snapshot(dict(job)) != expected_source:
            return None
        current_generation = _uuid(
            _object(context.get("vm")).get("provision_generation")
        )
        retry = (
            await conn.fetchrow(
                "SELECT * FROM vm_creation_retries WHERE job_id=$1 "
                "AND provision_generation=$2 FOR UPDATE",
                owner_id,
                current_generation,
            )
            if current_generation is not None
            else None
        )
        operation = await conn.fetchrow(
            "SELECT * FROM vm_idle_operations WHERE owner_kind='job' AND owner_id=$1 "
            "AND closed_at IS NULL FOR UPDATE",
            owner_id,
        )
        new_operation = operation is None
        if operation is not None and _release_kind(operation) != (
            "pinned_job" if job["execution_lane"] == "pinned" else "stateless"
        ):
            return None
        vm = _object(context.get("vm"))
        if operation is not None:
            if (
                operation["phase"] not in {"releasing", "release_held", "suspended"}
                or operation["episode_id"] != UUID(episode.episode_id)
                or operation["episode_revision"] != episode.revision
                or operation["terminal_source_command_id"] is not None
                or _uuid(vm.get("provision_generation"))
                != operation["provision_generation"]
                or _uuid(vm.get("vm_uid")) != operation["vm_uid"]
                or _uuid(vm.get("vmi_uid")) != operation["vmi_uid"]
                or _uuid(vm.get("active_pod_uid")) != operation["launcher_uid"]
                or _uuid(vm.get("rootdisk_pvc_uid")) != operation["pvc_uid"]
                or vm.get("status") not in {"suspending", "suspended"}
                # One whose last start was given up still wants to run. The
                # approval ends that wish.
                or operation["phase"] != "suspended"
                and (
                    operation["wake_requested"] or operation["wake_execution_requested"]
                )
                or any(
                    operation[key] is not None
                    for key in (
                        "wake_id",
                        "wake_generation",
                        "wake_request_id",
                        "wake_ready_at",
                    )
                )
            ):
                return None
            generation, vm_uid, launcher_uid = (
                operation["provision_generation"],
                operation["vm_uid"],
                operation["launcher_uid"],
            )
        else:
            if vm.get("status") != "ready":
                return None
            try:
                identity = _identity_from_row(
                    dict(job),
                    owner_kind="job",
                    owner_id=job_id,
                    operation_kind="idle_policy",
                )
            except VMRemoteOperationUnavailable:
                return None
            generation = _uuid(identity.workspace_generation)
            vm_uid = _uuid(identity.vm_uid)
            launcher_uid = _uuid(identity.launcher_pod_uid)
            if (
                None in (generation, vm_uid, launcher_uid)
                or disk_stays_of is None
                or _uuid(disk_stays_of.provision_generation) != generation
                or _uuid(disk_stays_of.vm_uid) != vm_uid
                or _uuid(vm.get("vmi_uid")) is None
                or _uuid(vm.get("rootdisk_pvc_uid")) is None
            ):
                return None
        source = await finalized_review_source(
            conn,
            job=job,
            episode=episode,
            generation=generation,
            vm_uid=vm_uid,
            launcher_uid=launcher_uid,
            pvc_uid=_uuid(vm.get("rootdisk_pvc_uid")),
            vmi_uid=operation["vmi_uid"]
            if operation is not None
            else _uuid(vm.get("vmi_uid")),
        )
        if source is None or expected_source != {
            "command_id": source["command_id"],
            "episode_id": episode.episode_id,
            "episode_revision": episode.revision,
            "freeze_type": "job_complete",
            "runtime_generation": str(generation),
            "runtime_uid": str(vm_uid),
        }:
            return None
        # A previously admitted destructive S36/kept-disk cleanup or captured
        # S36 intent cannot be relabelled as retained. The conflict is visible
        # as a 409 and leaves the approval source intact for operator review.
        # The sweep of kept disks counts only for this disk, and not when it left
        # the disk to a Job that went on.
        if await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
            "WHERE owner_kind='job' AND owner_id=$1 "
            "AND (source='completion_workspace_teardown' "
            "AND (pvc_uid=$2 OR pvc_uid IS NULL) "
            "OR source='lifecycle_vm_kept_disk' AND pvc_uid=$2 "
            "AND outcome IS DISTINCT FROM 'identity_superseded')) OR "
            "EXISTS(SELECT 1 FROM completion_effects WHERE scope_id=$1 "
            "AND effect_name='workspace_archive_teardown' AND intent_at IS NOT NULL)",
            owner_id,
            _uuid(vm.get("rootdisk_pvc_uid")),
        ):
            return None
        if operation is None and job["execution_lane"] == "pinned":
            from orchestrator.services.pinned_job_delivery import (
                pinned_wait_receipt_on_conn,
            )

            if (
                not vm_remote_operation_protocol_enabled()
                or not vm_persistent_rootdisk_enabled()
                or vm.get("status") != "ready"
                or job["assigned_agent_id"] is None
                or _object(context.get("ide_session")).get("status")
                in {"active", "idle", "restoring"}
            ):
                return None
            if await _reviewed_vm_in_use_on_conn(conn, owner_id):
                return None
            source_receipt = await pinned_wait_receipt_on_conn(
                conn,
                job=job,
                source_kind="completion",
                source_id=UUID(source["command_id"]),
                episode=episode,
            )
            if source_receipt is None or source_receipt["agent_departed"]:
                return None
            delivery, receipt = (source_receipt["delivery"], source_receipt["receipt"])
            agent = await conn.fetchrow(
                "SELECT * FROM agents WHERE id=$1 FOR UPDATE",
                delivery["agent_id"],
            )
            if (
                agent is None
                or job["assigned_agent_id"] != delivery["agent_id"]
                or agent["hostname"] != delivery["pod_name"]
                or agent["pod_uid"] != delivery["pod_uid"]
                or _object(agent["metadata"]).get("dispatch_process_generation")
                != delivery["process_generation"]
                or agent["current_job_id"] not in {None, owner_id}
                or agent["status"] not in {"ready", "working", "draining", "offline"}
                or await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM jobs WHERE assigned_agent_id=$1 "
                    "AND id<>$2 AND execution_lane='pinned' "
                    "AND status NOT IN ('completed','failed','cancelled'))",
                    delivery["agent_id"],
                    owner_id,
                )
            ):
                return None
            operation = await conn.fetchrow(
                "INSERT INTO vm_idle_operations "
                "(owner_kind,owner_id,phase,episode_id,episode_revision,"
                "provision_generation,vm_uid,vmi_uid,launcher_uid,pvc_uid,retained_kind,"
                "release_kind,pinned_delivery_id,pinned_wait_receipt_id,"
                "pinned_agent_id,pinned_process_generation,pinned_agent_pod_name,"
                "pinned_agent_pod_namespace,pinned_agent_pod_uid,"
                "pinned_original_dispatch_marker,pinned_lease_observed_at,"
                "pinned_lease_expires_at) "
                "VALUES('job',$1,'releasing',$2,$3,$4,$5,$6,$7,$8,'rootdisk',"
                "'pinned_job',$9,$10,$11,$12,$13,$14,$15,$16::jsonb,$17,$18) "
                "RETURNING *",
                owner_id,
                UUID(episode.episode_id),
                episode.revision,
                generation,
                vm_uid,
                _uuid(vm["vmi_uid"]),
                launcher_uid,
                _uuid(vm["rootdisk_pvc_uid"]),
                delivery["id"],
                receipt["id"],
                delivery["agent_id"],
                delivery["process_generation"],
                delivery["pod_name"],
                delivery["pod_namespace"],
                delivery["pod_uid"],
                json.dumps(_object(delivery["original_dispatch_marker"])),
                receipt["observed_at"],
                receipt["lease_expires_at"],
            )
            await conn.execute(
                "UPDATE agents SET status='draining' WHERE id=$1",
                delivery["agent_id"],
            )
            vm.update(
                status="suspending", _suspend_remote_io_closed=str(operation["id"])
            )
            context["vm"] = vm
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner_id,
                json.dumps(context),
            )
        if operation is None:
            # This is a terminal, no-successor release. Do not ask for a new
            # VM budget or reusable network profile. Ordinary waiting release
            # keeps those stricter prerequisites in admit_release.
            if (
                not vm_remote_operation_protocol_enabled()
                or not vm_persistent_rootdisk_enabled()
            ):
                return None
            try:
                previous_token = int(queue_token_before_claim)
            except (TypeError, ValueError):
                return None
            queue = await conn.fetchrow(
                "SELECT state,lease_token,leased_by FROM run_queue "
                "WHERE unit_id=$1 AND unit_kind='worker_batch' FOR UPDATE",
                owner_id,
            )
            ide = _object(context.get("ide_session"))
            if (
                queue_state_before_claim not in {"done", "parked"}
                or queue is None
                or queue["state"] != "done"
                or queue["lease_token"] != previous_token + 1
                or queue["leased_by"] is not None
                or job["assigned_agent_id"] is not None
                or ide.get("status") in {"active", "idle", "restoring"}
            ):
                return None
            if await _reviewed_vm_in_use_on_conn(conn, owner_id):
                return None
            operation = await conn.fetchrow(
                "INSERT INTO vm_idle_operations "
                "(owner_kind,owner_id,phase,episode_id,episode_revision,"
                "provision_generation,vm_uid,vmi_uid,launcher_uid,pvc_uid,retained_kind) "
                "VALUES('job',$1,'releasing',$2,$3,$4,$5,$6,$7,$8,'rootdisk') RETURNING *",
                owner_id,
                UUID(episode.episode_id),
                episode.revision,
                generation,
                vm_uid,
                _uuid(vm["vmi_uid"]),
                launcher_uid,
                _uuid(vm["rootdisk_pvc_uid"]),
            )
            vm.update(
                status="suspending", _suspend_remote_io_closed=str(operation["id"])
            )
            context["vm"] = vm
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner_id,
                json.dumps(context),
            )
        operation = await conn.fetchrow(
            "UPDATE vm_idle_operations SET terminal_source_command_id=$2,"
            "terminal_decided_at=clock_timestamp(),storage_disposition='retention_unknown',"
            "terminal_publication=$3::jsonb,reason=NULL,retry_after=NULL,"
            "wake_requested=FALSE,wake_execution_requested=FALSE "
            "WHERE id=$1 RETURNING *",
            operation["id"],
            UUID(source["command_id"]),
            json.dumps(dict(publication)),
        )
        if retry is not None:
            resource = await _idle_resource_binding_on_conn(
                conn,
                self.db,
                retry=retry,
                operation=operation,
                # One that sleeps has given its charge back.
                released_replay=not new_operation,
            )
            if resource is not None:
                changed = await resource.mark_idle_teardown_on_conn(
                    conn,
                    retry=retry,
                    operation=operation,
                )
                if new_operation and not changed:
                    raise ResourceAdmissionError("resource_idle_charge_changed")
        return dict(operation)

    async def review_may_end_awake_on_conn(
        self,
        conn: Any,
        *,
        job_id: str,
        expected_source: Mapping[str, Any],
        disk_stays: bool,
        may_join: bool,
    ) -> bool | None:
        """Whether a final review may be approved without a release of its VM.

        The VM then goes by the ordinary end of a Job, and an open sleep ends with
        it (``close_ended_job_on_conn``). None: the approval releases the VM with its
        disk kept (``disk_stays``), or joins the release that is open. Without a
        durable claim it cannot join (``may_join``), and a wake is no release. The
        caller holds the locks of queue and Job. What refuses a release because the
        VM is in use refuses this too.

        A Job that wakes to go on with a text raises ``JobGoesBackToWork``: its end
        would drop the text. A start that was given up does not hold the approval,
        or a Job whose VM never comes up could not be approved for good.
        """
        from orchestrator.services.vm_idle_phase_approval import (
            review_source_snapshot,
        )

        owner_id = UUID(job_id)
        job = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1 FOR UPDATE", owner_id)
        if job is None or review_source_snapshot(dict(job)) != expected_source:
            return False
        operation = await conn.fetchrow(
            "SELECT phase,wake_requested AND (wake_execution_requested "
            "OR post_ready_resume_requested) AS goes_on FROM vm_idle_operations "
            "WHERE owner_kind='job' AND owner_id=$1 AND closed_at IS NULL",
            owner_id,
        )
        phase = operation["phase"] if operation else None
        if operation and operation["goes_on"]:
            raise JobGoesBackToWork(job_id)
        if phase is None:
            if disk_stays:
                return None
        elif may_join and phase in {"releasing", "release_held", "suspended"}:
            return None
        ide = _object(_object(job["context"]).get("ide_session"))
        return ide.get("status") not in {
            "active",
            "idle",
            "restoring",
        } and not await _reviewed_vm_in_use_on_conn(
            conn, owner_id, sleeps=phase is not None
        )

    async def close_ended_job_on_conn(
        self, conn: Any, job_id: str
    ) -> Literal["none", "closed", "stopping", "waking"]:
        """End the sleep of a Job that has ended. Its disk stays until its Delete.

        The caller holds the locks of queue and Job, and has made the Job terminal
        in this transaction. ``stopping`` and ``waking``: something of it is still
        at work outside, a stop that was begun or a wake whose VM is not given back.
        The sweeper finishes that and asks again. ``none``: there is no sleep, or no
        more: the VM of its wake is up, and ends like that of any other Job.
        """
        owner_id = _uuid(job_id)
        if owner_id is None or not conn.is_in_transaction():
            raise ValueError("An ended Job is closed in the transaction of its end")
        job = await conn.fetchrow(
            "SELECT status,context FROM jobs WHERE id=$1 FOR UPDATE", owner_id
        )
        if job is None or job["status"] not in _TERMINAL_JOB:
            return "none"
        open_one = (
            "SELECT * FROM vm_idle_operations WHERE owner_kind='job' "
            "AND owner_id=$1 AND closed_at IS NULL FOR UPDATE"
        )
        operation = await conn.fetchrow(open_one, owner_id)
        if operation is None:
            return "none"
        if operation["phase"] in {"releasing", "release_held"}:
            return "stopping"
        vm = _object(_object(job["context"]).get("vm"))
        if operation["wake_generation"] is not None and vm.get(
            "provision_generation"
        ) == str(operation["wake_generation"]):
            if operation["wake_ready_at"] is not None or (
                vm.get("status") == "ready"
                and vm.get("retirement_cleanup_pending") is not True
            ):
                await conn.execute(
                    "UPDATE jobs SET context=context #- '{vm,idle_wake_operation_id}' "
                    "WHERE id=$1",
                    owner_id,
                )
                await self._close_on_conn(conn, operation["id"], phase="ready")
                return "none"
            if job["status"] == "failed":
                await ask_for_no_vm_on_conn(conn, owner_id)
            if not await self.return_to_sleep_on_conn(
                conn, operation, try_again=False, reason=None
            ):
                return "waking"
            context = await conn.fetchval(
                "SELECT context FROM jobs WHERE id=$1", owner_id
            )
            operation = await conn.fetchrow(open_one, owner_id)
        elif operation["wake_request_id"] is not None and (
            await conn.fetchval(
                "SELECT state FROM vm_creation_retries WHERE request_id=$1",
                operation["wake_request_id"],
            )
            not in _WITHDRAWN
        ):
            return "waking"
        else:
            context = job["context"]
        context = _object(context)
        vm = _object(context.get("vm"))
        if vm.get("provision_generation") == str(
            operation["provision_generation"]
        ) and vm.get("vm_uid") == str(operation["vm_uid"]):
            vm.update(status="deleted", rootdisk="kept")
            for key in ("_suspend_remote_io_closed", "idle_wake_operation_id"):
                vm.pop(key, None)
            context["vm"] = vm
            marker = context.get("_job_terminal_vm_cleanup")
            if isinstance(marker, dict) and marker.get("admission_id") is None:
                # It may name the VM of the wake. What is left of the end of the Job
                # needs no VM (``reconcile_terminal_vm_cleanups``).
                marker["provision_generation"] = vm["provision_generation"]
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner_id,
                json.dumps(context),
            )
        elif operation["phase"] != "suspended":
            return "waking"
        else:
            logger.warning(
                "Ended job %s slept with disk %s of VM %s, and its record names VM %s. "
                "The record was left as it is",
                owner_id,
                operation["pvc_uid"],
                operation["vm_uid"],
                vm.get("vm_uid"),
            )
        await self._close_on_conn(conn, operation["id"], phase="superseded")
        logger.info("The sleep of ended job %s is over, its disk is kept", owner_id)
        return "closed"

    @staticmethod
    async def _close_on_conn(conn: Any, operation_id: UUID, *, phase: str) -> None:
        await conn.execute(
            "UPDATE vm_idle_operations SET phase=$2,closed_at=clock_timestamp(),"
            "last_progress_at=clock_timestamp(),reason=NULL,retry_after=NULL,"
            "wake_requested=FALSE,wake_execution_requested=FALSE,"
            "wake_ready_at=CASE WHEN $2='ready' "
            "THEN COALESCE(wake_ready_at,clock_timestamp()) ELSE wake_ready_at END,"
            "claimed_by=NULL,claim_expires_at=NULL WHERE id=$1",
            operation_id,
            phase,
        )

    async def close_ended_job(
        self, job_id: str
    ) -> Literal["none", "closed", "stopping", "waking"]:
        """The same for a Job that ended before, in a transaction of its own."""
        owner_id = UUID(job_id)
        async with self.db.acquire() as conn, conn.transaction():
            await conn.fetchrow(
                "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner_id
            )
            return await self.close_ended_job_on_conn(conn, job_id)

    async def leave_release_to_job_end(
        self, operation_id: str, *, token: int, claimant: str
    ) -> bool:
        """Close the release of an ended Job whose VM takes its disk with it.

        An ended Job does not sleep. Its VM gets the ordinary end: the files are
        saved, then VM and disk go. Not once the stop of the VM was admitted.
        """
        if _uuid(operation_id) is None:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            owner_id = await conn.fetchval(
                "SELECT owner_id FROM vm_idle_operations WHERE id=$1 "
                "AND owner_kind='job'",
                UUID(operation_id),
            )
            if owner_id is None:
                return False
            await conn.fetchrow(
                "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner_id
            )
            job = await conn.fetchrow(
                "SELECT status,context FROM jobs WHERE id=$1 FOR UPDATE", owner_id
            )
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 AND claim_token=$2 "
                "AND claimed_by=$3 AND claim_expires_at>clock_timestamp() "
                "AND closed_at IS NULL FOR UPDATE",
                UUID(operation_id),
                token,
                claimant,
            )
            if job is None or operation is None:
                return False
            context = _object(job["context"])
            vm = _object(context.get("vm"))
            if (
                job["status"] not in _TERMINAL_JOB
                or operation["phase"] not in {"releasing", "release_held"}
                or vm.get("status") != "suspending"
                or vm.get("_suspend_remote_io_closed") != operation_id
                or _uuid(vm.get("provision_generation"))
                != operation["provision_generation"]
                or _uuid(vm.get("vm_uid")) != operation["vm_uid"]
                or await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                    "WHERE owner_kind='job' AND owner_id=$1 AND completed_at IS NULL)",
                    owner_id,
                )
            ):
                return False
            # As it was before the release: the save goes over SSH.
            vm["status"] = "ready"
            del vm["_suspend_remote_io_closed"]
            context["vm"] = vm
            context["_job_terminal_vm_cleanup"] = {
                "version": 1,
                "source": "cancel" if job["status"] == "cancelled" else "approve",
                "provision_generation": vm["provision_generation"],
            }
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner_id,
                json.dumps(context),
            )
            await conn.execute(
                "UPDATE vm_idle_operations SET phase='superseded',reason=$2,"
                "closed_at=clock_timestamp(),last_progress_at=clock_timestamp(),"
                "retry_after=NULL,claimed_by=NULL,claim_expires_at=NULL WHERE id=$1",
                operation["id"],
                DISK_GOES_WITH_VM,
            )
        logger.info(
            "VM of ended job %s does not fall asleep, its disk would go with it: "
            "its files are saved, then it is deleted",
            owner_id,
        )
        return True

    async def admit_release(
        self,
        job_id: str,
        *,
        episode_id: str,
        revision: int,
        identity: Mapping[str, str],
        warm_seconds: int = 900,
    ) -> dict[str, Any] | None:
        """Reserve one exact Job release after a fresh, locked source recheck."""

        refused = partial(_refused, "job", job_id)
        if (
            os.getenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false").lower() != "true"
            or os.getenv("VM_CREATION_RETRY_ENABLED", "false").lower() != "true"
            or not vm_remote_operation_protocol_enabled()
            or not vm_persistent_rootdisk_enabled()
            or getattr(self.db, "supports_vm_creation_retry", False) is not True
        ):
            return refused("idle_release_disabled")
        if (
            _uuid(job_id) is None
            or _uuid(episode_id) is None
            or type(revision) is not int
            or revision < 1
        ):
            return refused("invalid_idle_request")
        expected = {
            key: _uuid(identity.get(key))
            for key in ("generation", "vm_uid", "vmi_uid", "launcher_uid", "pvc_uid")
        }
        if any(value is None for value in expected.values()):
            return refused("runtime_identity_incomplete")
        owner_id = UUID(job_id)
        # Candidate nomination is advisory. A pinned agent is always locked
        # before queue/Job, then rechecked under the Job lock, matching the
        # heartbeat's agent -> Job order and final dispatch claim order.
        async with self.db.acquire() as probe:
            candidate = await probe.fetchrow(
                "SELECT execution_lane,assigned_agent_id FROM jobs WHERE id=$1",
                owner_id,
            )
        if candidate is None:
            return refused("owner_missing")
        if candidate["execution_lane"] not in {"stateless", "pinned"}:
            return refused("unsupported_lane")
        if candidate["execution_lane"] == "pinned":
            async with self.db.acquire() as probe:
                if not await probe.fetchval(
                    "SELECT to_regclass('public.pinned_job_deliveries') IS NOT NULL"
                ):
                    return refused("pinned_delivery_unavailable")
        candidate_agent_id = (
            candidate["assigned_agent_id"]
            if candidate["execution_lane"] == "pinned"
            else None
        )
        if candidate["execution_lane"] == "pinned" and candidate_agent_id is None:
            return refused("pinned_agent_unassigned")
        async with self.db.acquire() as conn, conn.transaction():
            pinned_agent = None
            if candidate_agent_id is not None:
                pinned_agent = await conn.fetchrow(
                    "SELECT * FROM agents WHERE id=$1 FOR UPDATE",
                    candidate_agent_id,
                )
                if pinned_agent is None:
                    return refused("pinned_agent_missing")
            queue = await conn.fetchrow(
                "SELECT state,unit_kind,lease_token,leased_until FROM run_queue "
                "WHERE unit_id=$1 FOR UPDATE",
                owner_id,
            )
            if candidate_agent_id is None and (
                queue is None or queue["unit_kind"] != "worker_batch"
            ):
                return refused("work_queue_unproven")
            row = await conn.fetchrow(
                "SELECT * FROM jobs WHERE id=$1 FOR UPDATE", owner_id
            )
            if (
                row is None
                or row["execution_lane"] != candidate["execution_lane"]
                or row["assigned_agent_id"] != candidate_agent_id
                or (candidate_agent_id is not None and queue is not None)
            ):
                return refused("owner_changed")
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE owner_kind='job' "
                "AND owner_id=$1 AND closed_at IS NULL FOR UPDATE",
                owner_id,
            )
            if operation is not None:
                if (
                    operation["episode_id"] == UUID(episode_id)
                    and operation["episode_revision"] == revision
                    and all(
                        operation[column] == expected[key]
                        for key, column in (
                            ("generation", "provision_generation"),
                            ("vm_uid", "vm_uid"),
                            ("vmi_uid", "vmi_uid"),
                            ("launcher_uid", "launcher_uid"),
                            ("pvc_uid", "pvc_uid"),
                        )
                    )
                ):
                    return dict(operation)
                return refused("other_idle_operation_open")
            if (
                row["execution_lane"] == "stateless"
                and row["assigned_agent_id"] is not None
            ):
                return refused("agent_still_assigned")
            # A parked VM is only safe to stop when its successor can enter
            # the already deployed creation protocol within the original
            # execution deadline. Do not strand an active human wait.
            execution = await conn.fetchrow(
                """
                SELECT id,revision,generation,
                  CASE WHEN resolved->'spec'->>'timeoutSeconds' IS NULL THEN NULL
                  ELSE created_at +
                       ((resolved->'spec'->>'timeoutSeconds')::double precision
                        * interval '1 second') END AS deadline
                FROM srw_execution_specs
                WHERE work_kind='Job' AND work_id=$1 AND harness_adapter='srw/v1'
                FOR SHARE
                """,
                owner_id,
            )
            if execution is None:
                return refused("execution_manifest_missing")
            context = _object(row["context"])
            vm = _object(context.get("vm"))
            freeze = _object(row["freeze_data"])
            episode = read_episode(
                _episode_document(row["workspace_idle_episode"]),
                revision=row["workspace_idle_revision"],
            )
            if (
                episode is None
                or episode.wait_kind
                not in {"human_message", "human_approval", "human_review"}
                or episode.episode_id != episode_id
                or episode.revision != revision
                or vm.get("status") != "ready"
                or (
                    candidate_agent_id is None
                    and queue["state"] not in {"done", "parked"}
                )
            ):
                return refused("wait_changed")
            owner, ambiguous = _job_workspace_owner(owner_id, dict(row))
            if ambiguous or owner != owner_id:
                return refused("workspace_owner_ambiguous")
            try:
                current = _identity_from_row(
                    dict(row),
                    owner_kind="job",
                    owner_id=job_id,
                    operation_kind="idle_policy",
                )
            except VMRemoteOperationUnavailable:
                return refused("identity_unverified")
            if (
                current.workspace_generation != str(expected["generation"])
                or current.vm_uid != str(expected["vm_uid"])
                or current.launcher_pod_uid != str(expected["launcher_uid"])
                or _uuid(vm.get("vmi_uid")) != expected["vmi_uid"]
                or _uuid(vm.get("rootdisk_pvc_uid")) != expected["pvc_uid"]
            ):
                return refused("capture_identity_changed")
            phase_source = None
            review_source = None
            if episode.wait_kind == "human_approval":
                from orchestrator.services.vm_idle_phase_approval import (
                    finalized_phase_source,
                )

                phase_source = await finalized_phase_source(
                    conn,
                    job=row,
                    episode=episode,
                    generation=expected["generation"],
                    vm_uid=expected["vm_uid"],
                    launcher_uid=expected["launcher_uid"],
                    vmi_uid=expected["vmi_uid"],
                    pvc_uid=expected["pvc_uid"],
                )
                if phase_source is None:
                    return refused("phase_source_unproven")
            if episode.wait_kind == "human_review":
                from orchestrator.services.vm_idle_phase_approval import (
                    finalized_review_source,
                )

                review_source = await finalized_review_source(
                    conn,
                    job=row,
                    episode=episode,
                    generation=expected["generation"],
                    vm_uid=expected["vm_uid"],
                    launcher_uid=expected["launcher_uid"],
                    pvc_uid=expected["pvc_uid"],
                    vmi_uid=expected["vmi_uid"],
                )
                if review_source is None:
                    return refused("review_source_unproven")
            pinned_source = None
            if candidate_agent_id is not None:
                from orchestrator.services.pinned_job_delivery import (
                    pinned_wait_receipt_on_conn,
                )

                try:
                    source_id = UUID(episode.wait_key)
                except (TypeError, ValueError):
                    return refused("wait_changed")
                source_kind = (
                    "route" if episode.wait_kind == "human_message" else "completion"
                )
                if source_kind == "route":
                    route = await conn.fetchrow(
                        "SELECT job_id,project_id,state,blocking FROM job_message_routes "
                        "WHERE route_id=$1",
                        source_id,
                    )
                    if (
                        route is None
                        or route["job_id"] != owner_id
                        or route["project_id"] != row["project_id"]
                        or not route["blocking"]
                        or route["state"]
                        not in {
                            "user_direct",
                            "pending_both",
                            "escalated_to_user",
                        }
                        or freeze.get("route_id") != episode.wait_key
                    ):
                        return refused("reply_route_changed")
                pinned_source = await pinned_wait_receipt_on_conn(
                    conn,
                    job=row,
                    source_kind=source_kind,
                    source_id=source_id,
                    episode=episode,
                )
                if pinned_source is None or pinned_source["agent_departed"]:
                    return refused("pinned_wait_receipt_unproven")
            from orchestrator.services.vm_creation_preflight import (
                _execution_binding,
                idle_wake_predecessor,
                idle_wake_source_request,
            )
            from orchestrator.services.vm_creation_retry_store import (
                VMCreationRetryConflict,
            )

            try:
                max_attempts = int(os.getenv("VM_PROVISION_MAX_ATTEMPTS", "3"))
                raw_request = _object(
                    _object(vm.get("creation_preflight")).get("request")
                )
                if raw_request.get("network_profile") is None:
                    raise VMCreationRetryConflict("retained_network_profile_unproven")
                if raw_request.get("network_profile") is not None:
                    from shared.vm_creation_retry import canonical_request_digest

                    ledger = await conn.fetchrow(
                        "SELECT * FROM vm_creation_retries "
                        "WHERE job_id=$1 AND provision_generation=$2 FOR SHARE",
                        owner_id,
                        expected["generation"],
                    )
                    raw_request = idle_wake_source_request(vm, ledger)
                    if (
                        not ledger
                        or ledger["state"] != "succeeded"
                        or _object(ledger["canonical_request"]) != raw_request
                        or canonical_request_digest(raw_request)
                        != ledger["request_digest"]
                        or ledger["observed_pvc_uid"] != expected["pvc_uid"]
                        or ledger["observed_vm_uid"] != expected["vm_uid"]
                    ):
                        raise VMCreationRetryConflict(
                            "retained_network_profile_unproven"
                        )
                    chain = await conn.fetch(
                        "SELECT canonical_request,request_digest,expected_pvc_uid,observed_pvc_uid,state "
                        "FROM vm_creation_retries WHERE job_id=$1 AND "
                        "(observed_pvc_uid=$2 OR expected_pvc_uid=$2) "
                        "ORDER BY created_at,request_id FOR SHARE",
                        owner_id,
                        expected["pvc_uid"],
                    )
                    if not chain or any(
                        _object(item["canonical_request"]).get("network_profile")
                        != raw_request["network_profile"]
                        or canonical_request_digest(_object(item["canonical_request"]))
                        != item["request_digest"]
                        for item in chain
                    ):
                        raise VMCreationRetryConflict(
                            "retained_network_profile_unproven"
                        )
                    storage = raw_request.get("workspace_storage")
                    original_owner = (
                        UUID(storage["owner_id"]) if storage is not None else owner_id
                    )
                    originals = await conn.fetch(
                        "SELECT canonical_request,request_digest,state,provision_generation,observed_pvc_uid,observed_vm_uid "
                        "FROM vm_creation_retries WHERE job_id=$1 AND expected_pvc_uid IS NULL "
                        "AND observed_pvc_uid=$2 ORDER BY created_at,request_id FOR SHARE",
                        original_owner,
                        expected["pvc_uid"],
                    )
                    if (
                        len(originals) != 1
                        or originals[0]["state"] != "succeeded"
                        or _object(originals[0]["canonical_request"]).get(
                            "network_profile"
                        )
                        != raw_request["network_profile"]
                        or canonical_request_digest(
                            _object(originals[0]["canonical_request"])
                        )
                        != originals[0]["request_digest"]
                    ):
                        raise VMCreationRetryConflict(
                            "retained_network_profile_unproven"
                        )
                    if storage is not None:
                        from orchestrator.services.retained_vm_workspaces import (
                            provision_authority,
                        )

                        authority = await provision_authority(conn, job_id)
                        if (
                            not authority
                            or any(
                                authority["storage"].get(key) != storage.get(key)
                                for key in (
                                    "uid",
                                    "generation",
                                    "owner_id",
                                    "owner_kind",
                                )
                            )
                            or storage.get("pvc_uid")
                            not in (None, authority["storage"].get("pvc_uid"))
                            or authority["storage"].get("pvc_uid")
                            != str(expected["pvc_uid"])
                            or authority.get("network_profile")
                            != raw_request["network_profile"]
                        ):
                            raise VMCreationRetryConflict(
                                "retained_network_profile_unproven"
                            )
                        original_job = await conn.fetchrow(
                            "SELECT context FROM jobs WHERE id=$1", original_owner
                        )
                        original_context = (
                            _object(original_job["context"]) if original_job else {}
                        )
                        original_evidence = [
                            _object(
                                _object(original_context.get(name)).get(
                                    "network_profile_evidence"
                                )
                            )
                            for name in ("vm", "last_vm")
                        ]
                        from shared.vm_network_profile import reusable_profile_evidence

                        if not any(
                            reusable_profile_evidence(
                                proof,
                                raw_request["network_profile"],
                                provision_generation=str(
                                    originals[0]["provision_generation"]
                                ),
                                vm_uid=str(originals[0]["observed_vm_uid"]),
                                pvc_uid=str(expected["pvc_uid"]),
                            )
                            for proof in original_evidence
                        ):
                            raise VMCreationRetryConflict(
                                "retained_network_profile_unproven"
                            )
                current_storage = None
                if raw_request.get("workspace_storage") is not None:
                    from orchestrator.services.retained_vm_workspaces import (
                        provision_binding,
                    )

                    current_storage = await provision_binding(conn, job_id)
                prior = idle_wake_predecessor(
                    vm,
                    job_id=job_id,
                    pvc_uid=str(expected["pvc_uid"]),
                    max_attempts=max_attempts,
                    current_storage=current_storage,
                )
                binding = _execution_binding(prior)
            except (
                ValueError,
                TypeError,
                KeyError,
                HTTPException,
                VMCreationRetryConflict,
            ) as exc:
                return refused(str(exc))
            if (
                execution["id"] != binding["execution_id"]
                or execution["revision"] != binding["execution_revision"]
                or execution["generation"] != binding["execution_generation"]
                or execution["deadline"] != binding["admission_deadline"]
            ):
                return refused("execution_manifest_changed")
            human_wait_current = bool(
                (
                    row["status"] == "waiting_for_reply"
                    and freeze.get("route_id") == episode.wait_key
                )
                or phase_source is not None
                or review_source is not None
            )
            now = await conn.fetchval("SELECT clock_timestamp()")
            from orchestrator.services.completion_control import (
                completion_control_claim_active,
            )

            if completion_control_claim_active(context, now_epoch=now.timestamp()):
                return refused("completion_control_active")
            if execution["deadline"] is not None and execution["deadline"] <= now:
                return refused("job_admission_expired")
            decision = evaluate_idle(
                episode,
                now=now,
                runtime=RuntimeIdentity(
                    "job", job_id, "vm", current.workspace_generation, current.vm_uid
                ),
                human_wait_current=human_wait_current,
                supported=True,
                enabled=True,
                warm_seconds=warm_seconds,
            )
            if decision.state != "eligible":
                if decision.state == "warm":  # Not due yet.
                    return None
                return refused(decision.reason)
            held = await conn.fetchval(
                f"""
                SELECT CASE WHEN {live_talk_sql("$1")} THEN 'live_talk' WHEN EXISTS(
                    SELECT 1 FROM vm_idle_access_leases a
                    WHERE a.owner_kind='job' AND a.owner_id=$1
                      AND a.closed_at IS NULL AND a.expires_at>clock_timestamp()
                ) THEN 'active_workspace_access' WHEN EXISTS(
                    SELECT 1 FROM vm_remote_operation_leases r
                    WHERE r.owner_kind='job' AND r.owner_id=$1 AND r.settled_at IS NULL
                ) THEN 'remote_operation_active' WHEN EXISTS(
                    SELECT 1 FROM vm_workspace_recoveries r
                    WHERE r.owner_kind='job' AND r.owner_id=$1 AND r.resolved_at IS NULL
                ) OR EXISTS(
                    SELECT 1 FROM vm_workspace_recovery_jobs r
                    WHERE r.job_id=$1 AND r.resolved_at IS NULL
                ) THEN 'recovery_hold' WHEN EXISTS(
                    SELECT 1 FROM vm_workspace_cleanup_admissions a
                    WHERE a.owner_kind='job' AND a.owner_id=$1 AND a.completed_at IS NULL
                ) THEN 'cleanup_hold' WHEN EXISTS(
                    SELECT 1 FROM jobs child WHERE child.parent_job_id=$1
                      AND child.status NOT IN ('completed','failed','cancelled')
                      AND child.context->>'inherits_parent_workspace'='true'
                ) THEN 'child_active' WHEN EXISTS(
                    SELECT 1 FROM job_completion_commands c WHERE c.job_id=$1
                      AND c.state IN ('pending','finalizing','parked')
                ) OR EXISTS(
                    SELECT 1 FROM job_completion_sweep_exclusions c WHERE c.job_id=$1
                ) THEN 'completion_pending' END
                """,
                owner_id,
            )
            if held:
                return refused(held)
            ide = _object(context.get("ide_session"))
            if ide.get("status") in {"active", "idle", "restoring"}:
                return refused("active_workspace_access")
            if pinned_source is not None:
                delivery = pinned_source["delivery"]
                receipt = pinned_source["receipt"]
                prior_stop = None
                if pinned_source["access_rebound"]:
                    prior = await conn.fetchrow(
                        "SELECT * FROM vm_idle_operations WHERE owner_kind='job' "
                        "AND owner_id=$1 AND episode_id=$2 "
                        "AND episode_revision=$3 ORDER BY id DESC LIMIT 1 FOR SHARE",
                        owner_id,
                        UUID(episode_id),
                        revision - 1,
                    )
                    prior_evidence = (
                        _object(prior["pinned_stop_evidence"]) if prior else {}
                    )
                    if (
                        prior is None
                        or prior["release_kind"] != "pinned_job"
                        or prior["phase"] != "ready"
                        or prior["closed_at"] is None
                        or prior["pinned_delivery_id"] != delivery["id"]
                        or prior["pinned_wait_receipt_id"] != receipt["id"]
                        or prior["pinned_agent_id"] != candidate_agent_id
                        or prior["pinned_agent_pod_uid"] != delivery["pod_uid"]
                        or prior["pinned_terminal_observed_at"] is None
                        or prior["pinned_stop_verified_at"] is None
                        or prior_evidence.get("operation_id") != str(prior["id"])
                        or prior_evidence.get("pod_uid") != delivery["pod_uid"]
                        or prior_evidence.get("terminal_containers_observed")
                        is not True
                        or prior_evidence.get("final_absence")
                        not in {"exact_absent", "replacement"}
                    ):
                        return refused("pinned_prior_stop_unproven")
                    prior_stop = prior
                namespace = os.getenv(
                    "AGENT_NAMESPACE",
                    os.getenv("WORKSPACE_NAMESPACE", "superhuman-remote-worker"),
                )
                if (
                    delivery["agent_id"] != candidate_agent_id
                    or delivery["pod_namespace"] != namespace
                    or pinned_agent["hostname"] != delivery["pod_name"]
                    or pinned_agent["pod_uid"] != delivery["pod_uid"]
                    or _object(pinned_agent["metadata"]).get(
                        "dispatch_process_generation"
                    )
                    != delivery["process_generation"]
                    or pinned_agent["current_job_id"] not in {None, owner_id}
                    or pinned_agent["status"]
                    not in {
                        "ready",
                        "working",
                        "draining",
                        "offline",
                    }
                    or _object(context.get("_workspace_dispatch_authority"))
                    != _object(delivery["original_dispatch_marker"])
                ):
                    return refused("pinned_agent_changed")
                if await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM jobs WHERE assigned_agent_id=$1 "
                    "AND id<>$2 AND execution_lane='pinned' "
                    "AND status NOT IN ('completed','failed','cancelled')) "
                    "OR EXISTS(SELECT 1 FROM vm_idle_operations "
                    "WHERE release_kind='pinned_job' AND pinned_agent_id=$1 "
                    "AND closed_at IS NULL)",
                    candidate_agent_id,
                    owner_id,
                ):
                    return refused("pinned_agent_shared")
                new_operation_id = uuid4()
                reuse_evidence = None
                if prior_stop is not None:
                    reuse_evidence = {
                        "version": 1,
                        "kind": "pinned_job_agent_stop_reuse",
                        "operation_id": str(new_operation_id),
                        "prior_operation_id": str(prior_stop["id"]),
                        "job_id": str(owner_id),
                        "agent_id": str(candidate_agent_id),
                        "process_generation": delivery["process_generation"],
                        "pod_name": delivery["pod_name"],
                        "pod_namespace": delivery["pod_namespace"],
                        "pod_uid": delivery["pod_uid"],
                        "delivery_id": str(delivery["id"]),
                        "terminal_containers_observed": True,
                        "final_absence": _object(prior_stop["pinned_stop_evidence"])[
                            "final_absence"
                        ],
                    }
                operation = await conn.fetchrow(
                    "INSERT INTO vm_idle_operations "
                    "(owner_kind,owner_id,phase,episode_id,episode_revision,"
                    "provision_generation,vm_uid,vmi_uid,launcher_uid,pvc_uid,retained_kind,"
                    "release_kind,pinned_delivery_id,pinned_wait_receipt_id,"
                    "pinned_agent_id,pinned_process_generation,pinned_agent_pod_name,"
                    "pinned_agent_pod_namespace,pinned_agent_pod_uid,"
                    "pinned_original_dispatch_marker,pinned_lease_observed_at,"
                    "pinned_lease_expires_at,id,pinned_terminal_observed_at,"
                    "pinned_stop_evidence,pinned_stop_verified_at) "
                    "VALUES('job',$1,'releasing',$2,$3,$4,$5,$6,$7,$8,'rootdisk',"
                    "'pinned_job',$9,$10,$11,$12,$13,$14,$15,$16::jsonb,$17,$18,"
                    "$19,$20,$21::jsonb,$22) "
                    "RETURNING *",
                    owner_id,
                    UUID(episode_id),
                    revision,
                    expected["generation"],
                    expected["vm_uid"],
                    expected["vmi_uid"],
                    expected["launcher_uid"],
                    expected["pvc_uid"],
                    delivery["id"],
                    receipt["id"],
                    candidate_agent_id,
                    delivery["process_generation"],
                    delivery["pod_name"],
                    delivery["pod_namespace"],
                    delivery["pod_uid"],
                    json.dumps(_object(delivery["original_dispatch_marker"])),
                    receipt["observed_at"],
                    receipt["lease_expires_at"],
                    new_operation_id,
                    prior_stop["pinned_terminal_observed_at"] if prior_stop else None,
                    json.dumps(reuse_evidence) if reuse_evidence else None,
                    prior_stop["pinned_stop_verified_at"] if prior_stop else None,
                )
                await conn.execute(
                    "UPDATE agents SET status='draining' WHERE id=$1",
                    candidate_agent_id,
                )
            else:
                operation = await conn.fetchrow(
                    """
                    INSERT INTO vm_idle_operations
                        (owner_kind,owner_id,phase,episode_id,episode_revision,
                         provision_generation,vm_uid,vmi_uid,launcher_uid,pvc_uid,retained_kind)
                    VALUES ('job',$1,'releasing',$2,$3,$4,$5,$6,$7,$8,'rootdisk')
                    RETURNING *
                    """,
                    owner_id,
                    UUID(episode_id),
                    revision,
                    expected["generation"],
                    expected["vm_uid"],
                    expected["vmi_uid"],
                    expected["launcher_uid"],
                    expected["pvc_uid"],
                )
            vm.update(
                status="suspending", _suspend_remote_io_closed=str(operation["id"])
            )
            context["vm"] = vm
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner_id,
                json.dumps(context),
            )
            resource = await _idle_resource_binding_on_conn(
                conn,
                self.db,
                retry=ledger,
                operation=operation,
            )
            if resource is not None:
                if not await resource.mark_idle_teardown_on_conn(
                    conn,
                    retry=ledger,
                    operation=operation,
                ):
                    raise ResourceAdmissionError("resource_idle_charge_changed")
            return dict(operation)

    async def record_pinned_terminal(
        self,
        operation: Mapping[str, Any],
        *,
        claimant: str,
    ) -> bool:
        """Remember the exact Pod's terminal-container observation before finalizer release."""
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "UPDATE vm_idle_operations SET "
                "pinned_terminal_observed_at=COALESCE(pinned_terminal_observed_at,"
                "clock_timestamp()) WHERE id=$1 AND release_kind='pinned_job' "
                "AND phase IN ('releasing','release_held') "
                "AND claim_token=$2 AND claimed_by=$3 "
                "AND claim_expires_at>clock_timestamp() AND closed_at IS NULL "
                "RETURNING pinned_terminal_observed_at",
                operation["id"],
                operation["claim_token"],
                claimant,
            )
            return row is not None

    async def record_pinned_stop(
        self,
        operation: Mapping[str, Any],
        *,
        claimant: str,
        absence: str,
    ) -> bool:
        """Append one Job-scoped process-stop receipt after terminal and absence."""
        if absence not in {"exact_absent", "replacement"}:
            return False
        expected = {
            "version": 1,
            "kind": "pinned_job_agent_stop",
            "operation_id": str(operation["id"]),
            "job_id": str(operation["owner_id"]),
            "agent_id": str(operation["pinned_agent_id"]),
            "process_generation": operation["pinned_process_generation"],
            "pod_name": operation["pinned_agent_pod_name"],
            "pod_namespace": operation["pinned_agent_pod_namespace"],
            "pod_uid": operation["pinned_agent_pod_uid"],
            "delivery_id": str(operation["pinned_delivery_id"]),
            "terminal_containers_observed": True,
            "final_absence": absence,
        }
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "UPDATE vm_idle_operations SET pinned_stop_evidence=$4::jsonb,"
                "pinned_stop_verified_at=clock_timestamp() "
                "WHERE id=$1 AND release_kind='pinned_job' "
                "AND phase IN ('releasing','release_held') "
                "AND claim_token=$2 AND claimed_by=$3 "
                "AND claim_expires_at>clock_timestamp() AND closed_at IS NULL "
                "AND pinned_terminal_observed_at IS NOT NULL "
                "AND pinned_stop_evidence IS NULL RETURNING id",
                operation["id"],
                operation["claim_token"],
                claimant,
                json.dumps(expected),
            )
            if row is not None:
                return True
            stored = await conn.fetchrow(
                "SELECT pinned_stop_evidence,pinned_stop_verified_at "
                "FROM vm_idle_operations WHERE id=$1 AND claim_token=$2 "
                "AND claimed_by=$3 AND claim_expires_at>clock_timestamp()",
                operation["id"],
                operation["claim_token"],
                claimant,
            )
            return bool(
                stored
                and stored["pinned_stop_verified_at"] is not None
                and _object(stored["pinned_stop_evidence"]) == expected
            )

    async def pinned_stop_valid(
        self, operation_id: str, *, token: int, claimant: str
    ) -> bool:
        if _uuid(operation_id) is None:
            return False
        async with self.db.acquire() as conn:
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 AND claim_token=$2 "
                "AND claimed_by=$3 AND claim_expires_at>clock_timestamp() "
                "AND closed_at IS NULL",
                UUID(operation_id),
                token,
                claimant,
            )
            return bool(operation and await _pinned_stop_valid_on_conn(conn, operation))

    async def complete_release(
        self, operation_id: str, *, evidence: Mapping[str, Any]
    ) -> bool:
        """Publish suspended only after exact process zero and physical stop."""

        if _uuid(operation_id) is None or not isinstance(evidence, Mapping):
            return False
        async with self.db.acquire() as conn, conn.transaction():
            located = await conn.fetchrow(
                "SELECT owner_kind,owner_id,provision_generation "
                "FROM vm_idle_operations WHERE id=$1",
                UUID(operation_id),
            )
            if located is None:
                return False
            if located["owner_kind"] == "thread":
                # The thread branch takes the thread -> operation lock order.
                return await self._complete_thread_release_on_conn(
                    conn,
                    UUID(operation_id),
                    evidence=evidence,
                )
            if located["owner_kind"] != "job":
                return False
            owner_id = located["owner_id"]
            await conn.fetchrow(
                "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner_id
            )
            job = await conn.fetchrow(
                "SELECT status,context,workspace_idle_revision,workspace_idle_episode "
                "FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            retry = await conn.fetchrow(
                "SELECT * FROM vm_creation_retries WHERE job_id=$1 "
                "AND provision_generation=$2 FOR UPDATE",
                owner_id,
                located["provision_generation"],
            )
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                UUID(operation_id),
            )
            if job is None or operation is None:
                return False
            if operation["phase"] == "suspended":
                if retry is not None:
                    resource = await _idle_resource_binding_on_conn(
                        conn,
                        self.db,
                        retry=retry,
                        operation=operation,
                        released_replay=True,
                    )
                    if resource is not None:
                        await resource.release_idle_compute_on_conn(
                            conn,
                            retry=retry,
                            operation=operation,
                        )
                return True
            if operation["phase"] not in {"releasing", "release_held"}:
                return False
            if _release_kind(operation) == "pinned_job":
                if not await _pinned_stop_valid_on_conn(conn, operation):
                    return False
            expected = {
                "operation_id": str(operation["id"]),
                "generation": str(operation["provision_generation"]),
                "vm_uid": str(operation["vm_uid"]),
                "vmi_uid": str(operation["vmi_uid"]),
                "launcher_uid": str(operation["launcher_uid"]),
                "pvc_uid": str(operation["pvc_uid"]),
            }
            if (
                evidence.get("version") != 1
                or evidence.get("kind") != "vm_idle_physical_stop"
                or any(evidence.get(key) != value for key, value in expected.items())
                or any(
                    evidence.get(key) is not True
                    for key in (
                        "vm_absent",
                        "vmi_absent",
                        "launcher_absent",
                        "retained_pvc",
                        "controller_authenticated",
                    )
                )
                or evidence.get("same_generation_replacement") is not False
            ):
                return False
            process_zero = await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts "
                "WHERE owner_kind='job' AND owner_id=$1 AND scope='vm' "
                "AND provisioner='vm' AND runtime_incarnation=$2)",
                owner_id,
                str(operation["provision_generation"]),
            )
            if not process_zero:
                return False
            context = _object(job["context"])
            vm = _object(context.get("vm"))
            if (
                _uuid(vm.get("provision_generation"))
                != operation["provision_generation"]
                or _uuid(vm.get("vm_uid")) != operation["vm_uid"]
                or _uuid(vm.get("rootdisk_pvc_uid")) != operation["pvc_uid"]
                or vm.get("_suspend_remote_io_closed") != operation_id
                or vm.get("status") not in {"suspending", "deleted"}
            ):
                return False
            if vm.get("status") == "deleted":
                # Native HTTP teardown publishes deleted before physical stop
                # settles. Only its completed exact idle permit can bridge that
                # projection; absence or a generic deletion is not authority.
                from orchestrator.services.vm_workspace_recovery_store import (
                    cleanup_intent_digest,
                )

                intent = {
                    "owner_kind": "job",
                    "owner_id": str(owner_id),
                    "provision_generation": str(operation["provision_generation"]),
                    "vm_uid": str(operation["vm_uid"]),
                    "pvc_uid": str(operation["pvc_uid"]),
                    "purge_disk": False,
                    "resource": "vm_workspace",
                    "source": "vm_idle_release",
                }
                if operation["closed_at"] is not None or not await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                    "WHERE owner_kind='job' AND owner_id=$1 AND pvc_uid=$2 "
                    "AND source='vm_idle_release' AND intent_digest=$3 "
                    "AND parent_admission_id IS NULL "
                    "AND completed_at IS NOT NULL AND outcome='completed')",
                    owner_id,
                    operation["pvc_uid"],
                    cleanup_intent_digest(intent),
                ):
                    return False
            vm.update(status="suspended", rootdisk="kept")
            context["vm"] = vm
            await conn.execute(
                "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
                owner_id,
                json.dumps(context),
            )
            current_episode = read_episode(
                _episode_document(job["workspace_idle_episode"]),
                revision=job["workspace_idle_revision"],
            )
            wake_requested = bool(
                operation["terminal_source_command_id"] is None
                and job["status"] not in {"completed", "failed", "cancelled"}
                and (
                    current_episode is None
                    or current_episode.episode_id != str(operation["episode_id"])
                    or current_episode.revision != operation["episode_revision"]
                )
            )
            suspended = await conn.fetchrow(
                "UPDATE vm_idle_operations SET phase='suspended',reason=NULL,"
                "stop_evidence=$2::jsonb,stop_verified_at=clock_timestamp(),"
                "wake_requested=wake_requested OR $3,"
                "wake_execution_requested=wake_execution_requested OR $3,"
                "last_progress_at=clock_timestamp() "
                "WHERE id=$1 RETURNING *",
                operation["id"],
                json.dumps(dict(evidence)),
                wake_requested,
            )
            if retry is not None:
                resource = await _idle_resource_binding_on_conn(
                    conn,
                    self.db,
                    retry=retry,
                    operation=suspended,
                )
                if resource is not None:
                    await resource.release_idle_compute_on_conn(
                        conn,
                        retry=retry,
                        operation=suspended,
                    )
            # Not before: the charge is given back for a VM that sleeps.
            await self.close_ended_job_on_conn(conn, str(owner_id))
            return True

    async def _complete_thread_release_on_conn(
        self,
        conn: Any,
        operation_id: UUID,
        *,
        evidence: Mapping[str, Any],
    ) -> bool:
        located = await conn.fetchrow(
            "SELECT owner_id FROM vm_idle_operations WHERE id=$1 "
            "AND owner_kind='thread'",
            operation_id,
        )
        if located is None:
            return False
        owner_id = located["owner_id"]
        thread = await conn.fetchrow(
            "SELECT status,metadata,runtime_generation,agent_id,"
            "runtime_attach_token,workspace_idle_revision,"
            "workspace_idle_episode FROM threads WHERE id=$1 FOR UPDATE",
            owner_id,
        )
        operation = await conn.fetchrow(
            "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
            operation_id,
        )
        if thread is None or operation is None or operation["owner_id"] != owner_id:
            return False
        retry = await conn.fetchrow(
            "SELECT * FROM vm_creation_retries WHERE owner_kind='thread' "
            "AND thread_id=$1 AND provision_generation=$2 FOR UPDATE",
            owner_id,
            operation["provision_generation"],
        )
        from orchestrator.services.vm_resource_job_runtime import (
            configured_enforcement_policy,
        )

        if retry is None and configured_enforcement_policy() is not None:
            return False
        if operation["phase"] == "suspended":
            # How the guest ended is a record that a restarted controller does
            # not have any more. The first one stays.
            stored = _object(operation["stop_evidence"])
            if {**stored, "guest_stop": None} != {**evidence, "guest_stop": None}:
                return False
            if retry is not None:
                resource = await _idle_resource_binding_on_conn(
                    conn,
                    self.db,
                    retry=retry,
                    operation=dict(operation),
                    released_replay=True,
                )
                if resource is not None:
                    return False
            return True
        if operation["phase"] not in {"releasing", "release_held"}:
            return False
        expected = {
            "operation_id": str(operation["id"]),
            "generation": str(operation["provision_generation"]),
            "vm_uid": str(operation["vm_uid"]),
            "vmi_uid": str(operation["vmi_uid"]),
            "launcher_uid": str(operation["launcher_uid"]),
            "pvc_uid": str(operation["pvc_uid"]),
        }
        if (
            evidence.get("version") != 1
            or evidence.get("kind") != "vm_idle_physical_stop"
            or any(evidence.get(k) != v for k, v in expected.items())
            or any(
                evidence.get(k) is not True
                for k in (
                    "vm_absent",
                    "vmi_absent",
                    "launcher_absent",
                    "retained_pvc",
                    "controller_authenticated",
                )
            )
            or evidence.get("same_generation_replacement") is not False
        ):
            return False
        outcome = await conn.fetchrow(
            "SELECT disposition,permanent,outcome FROM "
            "thread_runtime_retirement_outcomes WHERE thread_id=$1 "
            "AND runtime_generation=$2 AND retirement_token=$3 FOR SHARE",
            owner_id,
            operation["thread_runtime_generation"],
            operation["thread_retirement_token"],
        )
        if (
            outcome is None
            or outcome["disposition"] != "suspended"
            or outcome["permanent"] is not False
            or outcome["outcome"] != "settled"
            or thread["status"] != "suspended"
            or thread["agent_id"] is not None
            or thread["runtime_attach_token"] is not None
            or thread["runtime_generation"] == operation["thread_runtime_generation"]
            or operation["thread_agent_stop_verified_at"] is None
            or _object(operation["thread_agent_stop_evidence"])
            != {
                "version": 1,
                "pod": _object(operation["thread_agent_pod_identity"]),
                "disposition": _object(operation["thread_agent_stop_evidence"]).get(
                    "disposition"
                ),
                "retirement_token": str(operation["thread_retirement_token"]),
                "controller_authenticated": True,
            }
            or _object(operation["thread_agent_stop_evidence"]).get("disposition")
            not in {"exact_absent", "replacement"}
        ):
            return False
        process_zero = await conn.fetchval(
            "SELECT EXISTS(SELECT 1 FROM managed_repository_process_zero_receipts "
            "WHERE owner_kind='thread' AND owner_id=$1 AND scope='vm' "
            "AND provisioner='vm' AND runtime_incarnation=$2)",
            owner_id,
            str(operation["provision_generation"]),
        )
        if not process_zero:
            return False
        metadata = _object(thread["metadata"])
        vm = _object(metadata.get("vm"))
        if (
            _uuid(vm.get("provision_generation")) != operation["provision_generation"]
            or _uuid(vm.get("vm_uid")) != operation["vm_uid"]
            or _uuid(vm.get("rootdisk_pvc_uid")) != operation["pvc_uid"]
            or vm.get("_suspend_remote_io_closed") != str(operation_id)
            or vm.get("status") not in {"suspending", "deleted"}
        ):
            return False
        if vm.get("status") == "deleted":
            # The controller's delete publishes deleted once the VM is gone,
            # before this physical-stop proof settles, as for a pinned Job.
            # Only the completed exact idle-release permit for this VM can
            # bridge that projection; a generic deletion is not authority.
            from orchestrator.services.vm_workspace_recovery_store import (
                cleanup_intent_digest,
            )

            intent = {
                "owner_kind": "thread",
                "owner_id": str(owner_id),
                "provision_generation": str(operation["provision_generation"]),
                "vm_uid": str(operation["vm_uid"]),
                "pvc_uid": str(operation["pvc_uid"]),
                "purge_disk": False,
                "resource": "vm_workspace",
                "source": "vm_idle_release",
            }
            if not await conn.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind='thread' AND owner_id=$1 AND pvc_uid=$2 "
                "AND source='vm_idle_release' AND intent_digest=$3 "
                "AND parent_admission_id IS NULL "
                "AND completed_at IS NOT NULL AND outcome='completed')",
                owner_id,
                operation["pvc_uid"],
                cleanup_intent_digest(intent),
            ):
                return False
        vm.update(status="suspended", rootdisk="kept")
        metadata["vm"] = vm
        await conn.execute(
            "UPDATE threads SET metadata=$2::jsonb WHERE id=$1",
            owner_id,
            json.dumps(metadata),
        )
        episode = read_episode(
            _episode_document(thread["workspace_idle_episode"]),
            revision=thread["workspace_idle_revision"],
        )
        wake_requested = bool(
            episode is None
            or episode.episode_id != str(operation["episode_id"])
            or episode.revision != operation["episode_revision"]
        )
        updated_operation = await conn.fetchrow(
            "UPDATE vm_idle_operations SET phase='suspended',reason=NULL,"
            "stop_evidence=$2::jsonb,stop_verified_at=clock_timestamp(),"
            "wake_requested=wake_requested OR $3,"
            "wake_execution_requested=wake_execution_requested OR $3,"
            "last_progress_at=clock_timestamp() WHERE id=$1 RETURNING *",
            operation_id,
            json.dumps(dict(evidence)),
            wake_requested,
        )
        if retry is not None:
            resource = await _idle_resource_binding_on_conn(
                conn,
                self.db,
                retry=retry,
                operation=dict(updated_operation),
            )
            if resource is not None:
                await resource.release_idle_compute_on_conn(
                    conn,
                    retry=retry,
                    operation=dict(updated_operation),
                )
        return True

    @staticmethod
    async def _reserve_wake_on_conn(conn, operation, *, execution_requested: bool):
        if operation["access_rebind_proof"] is not None:
            # Ready access rebind already committed. The proof's original
            # no-execution decision cannot be rewritten by a later Resume.
            if not execution_requested:
                return operation
            return await conn.fetchrow(
                "UPDATE vm_idle_operations SET post_ready_resume_requested=true,"
                "retry_after=NULL,last_progress_at=clock_timestamp() "
                "WHERE id=$1 AND closed_at IS NULL "
                "RETURNING *",
                operation["id"],
            )
        # A wake that was given up holds no start any more: the next wish of a
        # person is a new one, with all its attempts.
        return await conn.fetchrow(
            """
            UPDATE vm_idle_operations SET
              phase=CASE WHEN phase='suspended' THEN 'waking' ELSE phase END,
              reason=CASE WHEN phase='suspended' THEN NULL ELSE reason END,
              wake_attempt=CASE WHEN phase='suspended' AND NOT wake_requested
                                THEN 0 ELSE wake_attempt END,
              wake_requested=true,
              wake_execution_requested=wake_execution_requested OR $2,
              wake_id=COALESCE(wake_id,$3),
              wake_generation=COALESCE(wake_generation,$4),
              wake_request_id=COALESCE(wake_request_id,$5),
              retry_after=NULL,last_progress_at=clock_timestamp()
            WHERE id=$1 AND closed_at IS NULL RETURNING *
            """,
            operation["id"],
            execution_requested,
            uuid4(),
            uuid4(),
            uuid4(),
        )

    async def approve_phase_wake_on_conn(
        self,
        conn,
        *,
        job_id: str,
        claim_id: str,
        expected_source: Mapping[str, Any] | None,
    ) -> dict[str, Any] | None:
        """Commit an exact phase approval under CompletionControl.finish_claim."""
        if (
            not conn.is_in_transaction()
            or _uuid(job_id) is None
            or _uuid(claim_id) is None
        ):
            return None
        owner_id = UUID(job_id)
        job = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1 FOR UPDATE", owner_id)
        if (
            job is None
            or job["status"] != "pending_review"
            or job["execution_lane"] not in {"stateless", "pinned"}
        ):
            return None
        context = _object(job["context"])
        from orchestrator.services.completion_control import (
            completion_control_claim_owned_active,
        )

        now = await conn.fetchval("SELECT clock_timestamp()")
        marker = _object(context.get("_completion_control_claim"))
        if marker.get(
            "source"
        ) != "public_approve" or not completion_control_claim_owned_active(
            context,
            claim_id,
            now_epoch=now.timestamp(),
        ):
            return None
        operation = await conn.fetchrow(
            "SELECT * FROM vm_idle_operations WHERE owner_kind='job' AND owner_id=$1 "
            "AND closed_at IS NULL FOR UPDATE",
            owner_id,
        )
        episode = read_episode(
            _episode_document(job["workspace_idle_episode"]),
            revision=job["workspace_idle_revision"],
        )
        if (
            operation is None
            or _release_kind(operation)
            != ("pinned_job" if job["execution_lane"] == "pinned" else "stateless")
            or operation["phase"]
            not in {
                "releasing",
                "release_held",
                "suspended",
                "waking",
                "wake_held",
            }
            or episode is None
            or episode.episode_id != str(operation["episode_id"])
            or episode.revision != operation["episode_revision"]
            or episode.wait_kind != "human_approval"
        ):
            return None
        from orchestrator.services.vm_idle_phase_approval import (
            finalized_phase_source,
        )

        source = await finalized_phase_source(
            conn,
            job=job,
            episode=episode,
            generation=operation["provision_generation"],
            vm_uid=operation["vm_uid"],
            launcher_uid=operation["launcher_uid"],
            vmi_uid=operation["vmi_uid"],
            pvc_uid=operation["pvc_uid"],
        )
        if source is None:
            return None
        if expected_source != {
            "command_id": source["command_id"],
            "episode_id": episode.episode_id,
            "episode_revision": episode.revision,
            "freeze_type": "phase_boundary",
            "phase_type": source["semantics"]["freeze"]["phase_type"],
            "phase_number": source["semantics"]["freeze"]["phase_number"],
            "runtime_generation": str(operation["provision_generation"]),
            "runtime_uid": str(operation["vm_uid"]),
        }:
            return None
        vm = _object(context.get("vm"))
        predecessor = _object(context.get("last_vm"))
        original = (
            vm.get("status") in {"suspending", "suspended"}
            and _uuid(vm.get("provision_generation"))
            == operation["provision_generation"]
            and _uuid(vm.get("vm_uid")) == operation["vm_uid"]
            and _uuid(vm.get("rootdisk_pvc_uid")) == operation["pvc_uid"]
        )
        successor = (
            operation["wake_generation"] is not None
            and _uuid(vm.get("provision_generation")) == operation["wake_generation"]
            and vm.get("idle_wake_operation_id") == str(operation["id"])
            and _uuid(predecessor.get("vm_uid")) == operation["vm_uid"]
            and _uuid(predecessor.get("rootdisk_pvc_uid")) == operation["pvc_uid"]
        )
        if not (original or successor):
            return None
        wake = await self._reserve_wake_on_conn(
            conn,
            operation,
            execution_requested=True,
        )
        if wake is None:
            return None
        intent = {
            "version": 1,
            "operation_id": str(operation["id"]),
            "command_id": source["command_id"],
            "episode_id": episode.episode_id,
            "episode_revision": episode.revision,
            "phase_type": source["semantics"]["freeze"]["phase_type"],
            "phase_number": source["semantics"]["freeze"]["phase_number"],
            "generation": str(operation["provision_generation"]),
        }
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,"
            "'{_vm_idle_phase_approval}',$2::jsonb,true) WHERE id=$1",
            owner_id,
            json.dumps(intent),
        )
        return dict(wake)

    async def request_wake(
        self,
        job_id: str,
        *,
        execution_requested: bool,
        access_kind: str | None = None,
        access_claimant: str | None = None,
        context_merge: Mapping[str, Any] | None = None,
        expected_route_id: str | None = None,
    ) -> dict[str, Any] | None:
        """Share one exact successor for access and execution across replicas."""
        owner_id = _uuid(job_id)
        if owner_id is None:
            return None
        if access_kind is not None and (
            execution_requested
            or access_kind not in {"ssh", "sftp", "ide"}
            or not isinstance(access_claimant, str)
            or not 1 <= len(access_claimant) <= 256
        ):
            return None
        if context_merge is not None and (
            not execution_requested or not isinstance(context_merge, Mapping)
        ):
            return None
        async with self.db.acquire() as conn, conn.transaction():
            queue = await conn.fetchrow(
                "SELECT unit_kind FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                owner_id,
            )
            job = await conn.fetchrow(
                "SELECT status,execution_lane,context FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if (
                job is None
                or job["execution_lane"] not in {"stateless", "pinned"}
                or job["status"] in {"completed", "failed", "cancelled"}
            ):
                return None
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE owner_kind='job' "
                "AND owner_id=$1 AND closed_at IS NULL FOR UPDATE",
                owner_id,
            )
            if (
                operation is None
                or operation["phase"]
                not in {
                    "releasing",
                    "release_held",
                    "suspended",
                    "waking",
                    "wake_held",
                }
                or operation["terminal_source_command_id"] is not None
            ):
                return None
            if (
                job["execution_lane"] == "stateless"
                and (
                    queue is None
                    or queue["unit_kind"] != "worker_batch"
                    or _release_kind(operation) != "stateless"
                )
            ) or (
                job["execution_lane"] == "pinned"
                and (queue is not None or _release_kind(operation) != "pinned_job")
            ):
                return None
            if (
                expected_route_id is not None
                and _object(
                    await conn.fetchval(
                        "SELECT freeze_data FROM jobs WHERE id=$1",
                        owner_id,
                    )
                ).get("route_id")
                != expected_route_id
            ):
                return None
            vm = _object(_object(job["context"]).get("vm"))
            context = _object(job["context"])
            previous = _object(context.get("last_vm"))
            original = (
                _uuid(vm.get("provision_generation"))
                == operation["provision_generation"]
                and _uuid(vm.get("rootdisk_pvc_uid")) == operation["pvc_uid"]
            )
            successor = (
                operation["wake_generation"] is not None
                and _uuid(vm.get("provision_generation"))
                == operation["wake_generation"]
                and vm.get("idle_wake_operation_id") == str(operation["id"])
                and _uuid(previous.get("rootdisk_pvc_uid")) == operation["pvc_uid"]
            )
            if not (original or successor):
                return None
            row = await self._reserve_wake_on_conn(
                conn,
                operation,
                execution_requested=execution_requested,
            )
            if (
                successor
                and execution_requested
                and operation["wake_ready_at"] is None
                and (
                    vm.get("status") == "deleted"
                    or vm.get("retirement_cleanup_pending") is True
                )
            ):
                # This start is over; the wish is for the next one. An open
                # IDE tab asks again and again, so it does not count as one.
                await conn.execute(
                    "UPDATE jobs SET context=jsonb_set(context,$2::text[],"
                    "'true'::jsonb) WHERE id=$1",
                    owner_id,
                    ["vm", _ASKED_AGAIN],
                )
            feedback = (context_merge or {}).get("queued_feedback")
            queued = context.get("queued_feedback")
            # Without feedback the merge is an approval, and an earlier Resume
            # or its feedback decides what the job does.
            if context_merge and (
                feedback or not (operation["wake_execution_requested"] or queued)
            ):
                # On the stateless lane too: without an id the same text at a
                # later stop counts as delivered already.
                merge = stamp_pinned_resume_input_ids(context_merge)
                if feedback and isinstance(queued, str) and queued:
                    # Not delivered before the VM is up: joined, never replaced,
                    # and once only when the same text comes again.
                    joined = joined_queued_feedback(queued, feedback)
                    if joined != queued:
                        merge["queued_feedback"] = joined
                        merge["queued_feedback_reason"] = (
                            QUEUED_BEHIND_THE_WAKE_FEEDBACK_REASON
                        )
                    else:
                        # What is stored keeps its reason and its id.
                        for key in (
                            "queued_feedback",
                            "queued_feedback_reason",
                            "queued_feedback_delivery_id",
                        ):
                            if key in context:
                                merge.pop(key, None)
                await conn.execute(
                    "UPDATE jobs SET context=COALESCE(context,'{}'::jsonb)"
                    f"{phase_approval_drop_sql(merge)} || $2::jsonb "
                    "WHERE id=$1",
                    owner_id,
                    json.dumps(merge),
                )
            wake_id = row["wake_id"]
            if access_kind is not None:
                lease = await conn.fetchrow(
                    """
                    SELECT id FROM vm_idle_access_leases
                    WHERE owner_kind='job' AND owner_id=$1 AND kind=$2
                      AND claimed_by=$3 AND wake_id=$4 AND closed_at IS NULL
                      AND expires_at>clock_timestamp()
                      AND max_expires_at>clock_timestamp()
                    ORDER BY acquired_at DESC LIMIT 1 FOR UPDATE
                    """,
                    owner_id,
                    access_kind,
                    access_claimant,
                    wake_id,
                )
                if lease:
                    await conn.execute(
                        "UPDATE vm_idle_access_leases SET expires_at=LEAST(max_expires_at,"
                        "clock_timestamp()+interval '2 minutes') WHERE id=$1",
                        lease["id"],
                    )
                else:
                    lease_generation = (
                        operation["wake_generation"]
                        if operation["wake_ready_at"] is not None
                        else operation["provision_generation"]
                    )
                    lease_vm_uid = (
                        _uuid(vm.get("vm_uid"))
                        if operation["wake_ready_at"] is not None
                        else operation["vm_uid"]
                    )
                    if lease_vm_uid is None:
                        return None
                    await conn.execute(
                        """
                        INSERT INTO vm_idle_access_leases
                          (owner_kind,owner_id,provision_generation,vm_uid,wake_id,
                           kind,claimed_by,expires_at,max_expires_at)
                        VALUES('job',$1,$2,$3,$4,$5,$6,
                               clock_timestamp()+interval '2 minutes',
                               clock_timestamp()+interval '1 hour')
                        """,
                        owner_id,
                        lease_generation,
                        lease_vm_uid,
                        wake_id,
                        access_kind,
                        access_claimant,
                    )
            return dict(row)

    async def request_thread_wake(
        self,
        thread_id: str,
        *,
        execution_requested: bool,
        access_kind: str | None = None,
        access_claimant: str | None = None,
    ) -> dict[str, Any] | None:
        """Join the one retained-disk wake under thread and operation locks."""
        owner_id = _uuid(thread_id)
        if owner_id is None or type(execution_requested) is not bool:
            return None
        if access_kind is not None and (
            execution_requested
            or access_kind not in {"ssh", "sftp", "ide"}
            or not isinstance(access_claimant, str)
            or not 1 <= len(access_claimant) <= 256
        ):
            return None
        async with self.db.acquire() as conn, conn.transaction():
            thread = await conn.fetchrow(
                "SELECT status,execution_lane,metadata,runtime_retirement_token,"
                "workspace_idle_revision,workspace_idle_episode "
                "FROM threads WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if (
                thread is None
                or thread["execution_lane"] != "pinned"
                or thread["status"]
                not in {
                    "awaiting_user",
                    "suspended",
                    "created",
                }
            ):
                return None
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE owner_kind='thread' "
                "AND owner_id=$1 AND closed_at IS NULL FOR UPDATE",
                owner_id,
            )
            if operation is None:
                if thread["status"] == "created":
                    continuing = await conn.fetchrow(
                        "SELECT o.* FROM vm_idle_thread_access_continuations c "
                        "JOIN vm_idle_operations o ON o.id=c.operation_id "
                        "WHERE c.thread_id=$1 AND c.prepared_at IS NULL "
                        "AND o.phase='ready' AND o.closed_at IS NOT NULL "
                        "FOR UPDATE OF o",
                        owner_id,
                    )
                    return (
                        dict(continuing)
                        if (
                            execution_requested
                            and continuing is not None
                            and thread["runtime_retirement_token"] is None
                        )
                        else None
                    )
                # A completed access-only wake left the session suspended,
                # with its wait rebound to the Ready successor. A later
                # explicit Resume/input joins that same successor without a
                # second create or a retroactive execution on access alone.
                prior = await conn.fetchrow(
                    "SELECT * FROM vm_idle_operations WHERE "
                    "owner_kind='thread' AND owner_id=$1 "
                    "AND release_kind='pinned_thread' AND phase='ready' "
                    "AND closed_at IS NOT NULL ORDER BY closed_at DESC LIMIT 1 "
                    "FOR UPDATE",
                    owner_id,
                )
                vm = _object(_object(thread["metadata"]).get("vm"))
                episode = read_episode(
                    _episode_document(thread["workspace_idle_episode"]),
                    revision=thread["workspace_idle_revision"],
                )
                if (
                    prior is None
                    or thread["status"] != "suspended"
                    or prior["wake_ready_at"] is None
                    or prior["wake_execution_requested"]
                    or vm.get("status") != "ready"
                    or vm.get("idle_wake_operation_id") != str(prior["id"])
                    or _uuid(vm.get("provision_generation")) != prior["wake_generation"]
                    or _uuid(vm.get("rootdisk_pvc_uid")) != prior["pvc_uid"]
                    or episode is None
                    or episode.episode_id != str(prior["episode_id"])
                    or episode.revision != prior["episode_revision"] + 1
                    or episode.runtime_identity.runtime_generation
                    != str(prior["wake_generation"])
                    or episode.runtime_identity.runtime_uid != vm.get("vm_uid")
                    or _object(prior["thread_wake_ready_identity"])
                    != {
                        "generation": str(prior["wake_generation"]),
                        "vm_uid": vm.get("vm_uid"),
                        "vmi_uid": vm.get("vmi_uid"),
                        "launcher_uid": vm.get("active_pod_uid"),
                        "pvc_uid": str(prior["pvc_uid"]),
                    }
                ):
                    return None
                from orchestrator.services.vm_thread_network import (
                    successor_profile_on_conn,
                )

                if not await successor_profile_on_conn(
                    conn,
                    thread_id=owner_id,
                    operation=prior,
                    vm=vm,
                ):
                    return None
                if execution_requested:
                    changed = await conn.execute(
                        "UPDATE threads SET status='created' WHERE id=$1 "
                        "AND status='suspended' AND agent_id IS NULL "
                        "AND runtime_retirement_token IS NULL",
                        owner_id,
                    )
                    if changed != "UPDATE 1":
                        return None
                    inserted = await conn.execute(
                        "INSERT INTO vm_idle_thread_access_continuations "
                        "(operation_id,thread_id) VALUES($1,$2)",
                        prior["id"],
                        owner_id,
                    )
                    if inserted != "INSERT 0 1":
                        raise _ThreadIdleAdmissionLost
                if access_kind is not None:
                    lease = await conn.fetchrow(
                        "SELECT id FROM vm_idle_access_leases WHERE "
                        "owner_kind='thread' AND owner_id=$1 AND kind=$2 "
                        "AND claimed_by=$3 AND wake_id=$4 AND closed_at IS NULL "
                        "AND expires_at>clock_timestamp() "
                        "AND max_expires_at>clock_timestamp() "
                        "ORDER BY acquired_at DESC LIMIT 1 FOR UPDATE",
                        owner_id,
                        access_kind,
                        access_claimant,
                        prior["wake_id"],
                    )
                    if lease is not None:
                        await conn.execute(
                            "UPDATE vm_idle_access_leases SET "
                            "expires_at=LEAST(max_expires_at,"
                            "clock_timestamp()+interval '2 minutes') WHERE id=$1",
                            lease["id"],
                        )
                    else:
                        await conn.execute(
                            "INSERT INTO vm_idle_access_leases "
                            "(owner_kind,owner_id,provision_generation,vm_uid,wake_id,"
                            "kind,claimed_by,expires_at,max_expires_at) "
                            "VALUES('thread',$1,$2,$3,$4,$5,$6,"
                            "clock_timestamp()+interval '2 minutes',"
                            "clock_timestamp()+interval '1 hour')",
                            owner_id,
                            prior["wake_generation"],
                            _uuid(vm.get("vm_uid")),
                            prior["wake_id"],
                            access_kind,
                            access_claimant,
                        )
                return dict(prior)
            if operation["release_kind"] != "pinned_thread":
                return None
            if operation["thread_terminal_intent_at"] is not None:
                return None
            if operation["phase"] not in {
                "releasing",
                "release_held",
                "suspended",
                "waking",
                "wake_held",
            }:
                return None
            if operation["phase"] in {"releasing", "release_held"}:
                if (
                    thread["runtime_retirement_token"]
                    != operation["thread_retirement_token"]
                    or thread["status"] != "awaiting_user"
                ):
                    return None
            elif (
                thread["status"]
                not in (
                    {"suspended", "created"}
                    if operation["wake_execution_requested"]
                    and operation["wake_ready_at"] is not None
                    else {"suspended"}
                )
                or thread["runtime_retirement_token"] is not None
                or operation["stop_verified_at"] is None
                or not await self._thread_retirement_outcome_on_conn(
                    conn,
                    operation,
                )
            ):
                return None
            vm = _object(_object(thread["metadata"]).get("vm"))
            original = (
                _uuid(vm.get("provision_generation"))
                == operation["provision_generation"]
                and _uuid(vm.get("vm_uid")) == operation["vm_uid"]
                and _uuid(vm.get("rootdisk_pvc_uid")) == operation["pvc_uid"]
            )
            successor = (
                operation["wake_generation"] is not None
                and _uuid(vm.get("provision_generation"))
                == operation["wake_generation"]
                and vm.get("idle_wake_operation_id") == str(operation["id"])
                and _uuid(vm.get("idle_predecessor_pvc_uid")) == operation["pvc_uid"]
            )
            if not (original or successor):
                return None
            row = await self._reserve_wake_on_conn(
                conn,
                operation,
                execution_requested=execution_requested,
            )
            if access_kind is not None:
                lease = await conn.fetchrow(
                    "SELECT id FROM vm_idle_access_leases WHERE "
                    "owner_kind='thread' AND owner_id=$1 AND kind=$2 "
                    "AND claimed_by=$3 AND wake_id=$4 AND closed_at IS NULL "
                    "AND expires_at>clock_timestamp() "
                    "AND max_expires_at>clock_timestamp() "
                    "ORDER BY acquired_at DESC LIMIT 1 FOR UPDATE",
                    owner_id,
                    access_kind,
                    access_claimant,
                    row["wake_id"],
                )
                if lease is not None:
                    await conn.execute(
                        "UPDATE vm_idle_access_leases SET "
                        "expires_at=LEAST(max_expires_at,"
                        "clock_timestamp()+interval '2 minutes') WHERE id=$1",
                        lease["id"],
                    )
                else:
                    await conn.execute(
                        "INSERT INTO vm_idle_access_leases "
                        "(owner_kind,owner_id,provision_generation,vm_uid,wake_id,"
                        "kind,claimed_by,expires_at,max_expires_at) "
                        "VALUES('thread',$1,$2,$3,$4,$5,$6,"
                        "clock_timestamp()+interval '2 minutes',"
                        "clock_timestamp()+interval '1 hour')",
                        owner_id,
                        row["wake_generation"]
                        if row["wake_ready_at"]
                        else operation["provision_generation"],
                        _uuid(vm.get("vm_uid"))
                        if row["wake_ready_at"]
                        else operation["vm_uid"],
                        row["wake_id"],
                        access_kind,
                        access_claimant,
                    )
            return dict(row)

    @staticmethod
    async def _thread_retirement_outcome_on_conn(
        conn: Any,
        operation: Mapping[str, Any],
    ) -> bool:
        outcome = await conn.fetchrow(
            "SELECT disposition,permanent,outcome FROM "
            "thread_runtime_retirement_outcomes WHERE thread_id=$1 "
            "AND runtime_generation=$2 AND retirement_token=$3 FOR SHARE",
            operation["owner_id"],
            operation["thread_runtime_generation"],
            operation["thread_retirement_token"],
        )
        return bool(
            outcome is not None
            and outcome["disposition"] == "suspended"
            and outcome["permanent"] is False
            and outcome["outcome"] == "settled"
        )

    async def record_thread_agent_stop(
        self,
        operation_id: str,
        *,
        evidence: Mapping[str, Any],
    ) -> bool:
        """Retain exact Pod-zero observation only after settled source retirement."""
        if _uuid(operation_id) is None:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            located = await conn.fetchrow(
                "SELECT owner_id FROM vm_idle_operations WHERE id=$1 "
                "AND owner_kind='thread'",
                UUID(operation_id),
            )
            if located is None:
                return False
            thread = await conn.fetchrow(
                "SELECT status,runtime_generation,agent_id,runtime_attach_token,"
                "metadata FROM threads WHERE id=$1 FOR UPDATE",
                located["owner_id"],
            )
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                UUID(operation_id),
            )
            if thread is None or operation is None:
                return False
            if operation["thread_agent_stop_verified_at"] is not None:
                return _object(operation["thread_agent_stop_evidence"]) == dict(
                    evidence
                )
            vm = _object(_object(thread["metadata"]).get("vm"))
            if (
                operation["release_kind"] != "pinned_thread"
                or operation["phase"] not in {"releasing", "release_held"}
                or thread["status"] != "suspended"
                or thread["runtime_generation"]
                == operation["thread_runtime_generation"]
                or thread["agent_id"] is not None
                or thread["runtime_attach_token"] is not None
                or vm.get("_suspend_remote_io_closed") != operation_id
                or _uuid(vm.get("provision_generation"))
                != operation["provision_generation"]
                or _uuid(vm.get("vm_uid")) != operation["vm_uid"]
                or _uuid(vm.get("rootdisk_pvc_uid")) != operation["pvc_uid"]
                or not await self._thread_retirement_outcome_on_conn(
                    conn,
                    operation,
                )
                or dict(evidence)
                != {
                    "version": 1,
                    "pod": _object(operation["thread_agent_pod_identity"]),
                    "disposition": evidence.get("disposition"),
                    "retirement_token": str(operation["thread_retirement_token"]),
                    "controller_authenticated": True,
                }
                or evidence.get("disposition") not in {"exact_absent", "replacement"}
            ):
                return False
            return bool(
                await conn.fetchval(
                    "UPDATE vm_idle_operations SET "
                    "thread_agent_stop_evidence=$2::jsonb,"
                    "thread_agent_stop_verified_at=clock_timestamp() "
                    "WHERE id=$1 AND thread_agent_stop_verified_at IS NULL "
                    "RETURNING true",
                    operation["id"],
                    json.dumps(dict(evidence)),
                )
            )

    async def mark_thread_wake_ready(
        self,
        operation_id: str,
        *,
        generation: str,
        vm_uid: str,
        vmi_uid: str,
        launcher_uid: str,
        pvc_uid: str,
    ) -> bool:
        if any(
            _uuid(value) is None
            for value in (
                operation_id,
                generation,
                vm_uid,
                vmi_uid,
                launcher_uid,
                pvc_uid,
            )
        ):
            return False
        async with self.db.acquire() as conn, conn.transaction():
            located = await conn.fetchrow(
                "SELECT owner_id FROM vm_idle_operations WHERE id=$1 "
                "AND owner_kind='thread'",
                UUID(operation_id),
            )
            if located is None:
                return False
            thread = await conn.fetchrow(
                "SELECT status,metadata,agent_id,runtime_attach_token,"
                "runtime_retirement_token,workspace_idle_revision,"
                "workspace_idle_episode FROM threads WHERE id=$1 FOR UPDATE",
                located["owner_id"],
            )
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                UUID(operation_id),
            )
            if (
                thread is None
                or operation is None
                or thread["status"] != "suspended"
                or operation["phase"] not in {"waking", "wake_held"}
                or operation["thread_terminal_intent_at"] is not None
                or operation["stop_verified_at"] is None
                or not await self._thread_retirement_outcome_on_conn(
                    conn,
                    operation,
                )
            ):
                return False
            vm = _object(_object(thread["metadata"]).get("vm"))
            if (
                vm.get("status") != "ready"
                or vm.get("identity_authenticated") is not True
                or vm.get("identity_provision_generation") != generation
                or vm.get("idle_wake_operation_id") != operation_id
                or vm.get("idle_wake_request_id") != str(operation["wake_request_id"])
                or vm.get("idle_predecessor_pvc_uid") != str(operation["pvc_uid"])
                or vm.get("provision_generation") != generation
                or vm.get("vm_uid") != vm_uid
                or vm.get("vmi_uid") != vmi_uid
                or vm.get("active_pod_uid") != launcher_uid
                or vm.get("rootdisk_pvc_uid") != pvc_uid
                or operation["wake_generation"] != UUID(generation)
                or operation["pvc_uid"] != UUID(pvc_uid)
                or operation["vm_uid"] == UUID(vm_uid)
                or operation["vmi_uid"] == UUID(vmi_uid)
                or operation["launcher_uid"] == UUID(launcher_uid)
            ):
                return False
            from orchestrator.services.vm_thread_network import (
                successor_profile_on_conn,
            )

            if not await successor_profile_on_conn(
                conn,
                thread_id=operation["owner_id"],
                operation=operation,
                vm=vm,
            ):
                return False
            episode = read_episode(
                _episode_document(thread["workspace_idle_episode"]),
                revision=thread["workspace_idle_revision"],
            )
            if (
                episode is None
                or episode.episode_id != str(operation["episode_id"])
                or episode.revision != operation["episode_revision"]
                or episode.wait_kind != "natural_pause"
            ):
                return False
            from shared.workspace_idle_store import apply_idle_transition_on_conn

            rebound = await apply_idle_transition_on_conn(
                conn,
                runtime=RuntimeIdentity(
                    "thread",
                    str(operation["owner_id"]),
                    "vm",
                    generation,
                    vm_uid,
                ),
                event="rebind",
                expected_revision=episode.revision,
                expected_episode_id=episode.episode_id,
            )
            if (
                rebound.episode is None
                or rebound.revision != episode.revision + 1
                or rebound.episode.episode_id != episode.episode_id
                or rebound.episode.wait_key != episode.wait_key
                or rebound.episode.entered_at != episode.entered_at
            ):
                raise IdlePolicyError("thread_wake_episode_changed")
            # The predecessor's remote-I/O closure belongs only to its
            # stopped generation. Reopen it in the same exact Ready/rebind
            # transaction; otherwise the successor can be Ready yet every
            # genuine input and natural-pause source remains fenced.
            if vm.get("_suspend_remote_io_closed") == operation_id:
                vm.pop("_suspend_remote_io_closed", None)
                metadata = _object(thread["metadata"])
                metadata["vm"] = vm
                await conn.execute(
                    "UPDATE threads SET metadata=$2::jsonb WHERE id=$1",
                    operation["owner_id"],
                    json.dumps(metadata),
                )
            await conn.execute(
                "UPDATE vm_idle_operations SET wake_ready_at=clock_timestamp(),"
                "phase='waking',reason=NULL,"
                "thread_wake_ready_identity=$2::jsonb,"
                "last_progress_at=clock_timestamp(),retry_after=NULL "
                "WHERE id=$1 AND wake_ready_at IS NULL",
                operation["id"],
                json.dumps(
                    {
                        "generation": generation,
                        "vm_uid": vm_uid,
                        "vmi_uid": vmi_uid,
                        "launcher_uid": launcher_uid,
                        "pvc_uid": pvc_uid,
                    }
                ),
            )
            await conn.execute(
                "UPDATE vm_idle_access_leases SET "
                "provision_generation=$2,vm_uid=$3,"
                "expires_at=LEAST(max_expires_at,"
                "clock_timestamp()+interval '2 minutes') "
                "WHERE owner_kind='thread' AND owner_id=$1 AND wake_id=$4 "
                "AND closed_at IS NULL AND max_expires_at>clock_timestamp()",
                operation["owner_id"],
                UUID(generation),
                UUID(vm_uid),
                operation["wake_id"],
            )
            return True

    async def finish_thread_wake(self, operation_id: str) -> bool:
        if _uuid(operation_id) is None:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            located = await conn.fetchrow(
                "SELECT owner_id FROM vm_idle_operations WHERE id=$1 "
                "AND owner_kind='thread'",
                UUID(operation_id),
            )
            if located is None:
                return False
            thread = await conn.fetchrow(
                "SELECT status,metadata,agent_id,runtime_attach_token,"
                "runtime_retirement_token,workspace_idle_revision,"
                "workspace_idle_episode FROM threads WHERE id=$1 FOR UPDATE",
                located["owner_id"],
            )
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                UUID(operation_id),
            )
            if thread is None or operation is None:
                return False
            if operation["phase"] == "ready":
                return True
            vm = _object(_object(thread["metadata"]).get("vm"))
            episode = read_episode(
                _episode_document(thread["workspace_idle_episode"]),
                revision=thread["workspace_idle_revision"],
            )
            if (
                thread["status"]
                not in (
                    # The fresh runtime may already be serving when this
                    # closes: the ordinary prepare (opening the session, a
                    # message) can win the race with the wake's own prepare.
                    # The exact fresh-agent proof below covers every status.
                    {"suspended", "created", "active", "awaiting_user"}
                    if operation["wake_execution_requested"]
                    else {"suspended"}
                )
                or operation["phase"] not in {"waking", "wake_held"}
                or operation["thread_terminal_intent_at"] is not None
                or operation["wake_ready_at"] is None
                or vm.get("status") != "ready"
                or vm.get("identity_authenticated") is not True
                or vm.get("identity_provision_generation")
                != str(operation["wake_generation"])
                or vm.get("idle_wake_operation_id") != operation_id
                or vm.get("idle_wake_request_id") != str(operation["wake_request_id"])
                or vm.get("idle_predecessor_pvc_uid") != str(operation["pvc_uid"])
                or _uuid(vm.get("provision_generation")) != operation["wake_generation"]
                or _uuid(vm.get("rootdisk_pvc_uid")) != operation["pvc_uid"]
                or episode is None
                or episode.episode_id != str(operation["episode_id"])
                or episode.revision != operation["episode_revision"] + 1
                or episode.runtime_identity.runtime_generation
                != str(operation["wake_generation"])
                or episode.runtime_identity.runtime_uid != vm.get("vm_uid")
                or _object(operation["thread_wake_ready_identity"])
                != {
                    "generation": str(operation["wake_generation"]),
                    "vm_uid": vm.get("vm_uid"),
                    "vmi_uid": vm.get("vmi_uid"),
                    "launcher_uid": vm.get("active_pod_uid"),
                    "pvc_uid": str(operation["pvc_uid"]),
                }
            ):
                return False
            from orchestrator.services.vm_thread_network import (
                successor_profile_on_conn,
            )

            if not await successor_profile_on_conn(
                conn,
                thread_id=operation["owner_id"],
                operation=operation,
                vm=vm,
            ):
                return False
            if operation["wake_execution_requested"]:
                if thread["status"] == "suspended":
                    changed = await conn.execute(
                        "UPDATE threads SET status='created' WHERE id=$1 "
                        "AND status='suspended' AND agent_id IS NULL "
                        "AND runtime_retirement_token IS NULL",
                        operation["owner_id"],
                    )
                    # Keep the fixed wake open: a crash here must replay the
                    # authorized fresh-agent preparation after VM Ready.
                    if changed != "UPDATE 1":
                        return False
                    return False
                pod = _object(_object(thread["metadata"]).get("agent_pod"))
                agent = (
                    await conn.fetchrow(
                        "SELECT thread_id,hostname,pod_uid,status FROM agents "
                        "WHERE id=$1 FOR SHARE",
                        thread["agent_id"],
                    )
                    if thread.get("agent_id") is not None
                    else None
                )
                if (
                    thread["runtime_retirement_token"] is not None
                    or thread["runtime_attach_token"] is None
                    or agent is None
                    or agent["thread_id"] != operation["owner_id"]
                    or agent["status"] not in {"ready", "working", "session"}
                    or pod.get("pod_name") != agent["hostname"]
                    or pod.get("pod_uid") != agent["pod_uid"]
                    or pod.get("protection_protocol") != "finalizer_v1"
                    or pod.get("pod_uid")
                    == _object(operation["thread_agent_pod_identity"]).get("pod_uid")
                ):
                    return False
            # The public IDE route stays restoring while this wake is open.
            # Give tabs joined to this wake a fresh bounded window when
            # Ready becomes observable, including tabs joining after mark-ready.
            await conn.execute(
                "UPDATE vm_idle_access_leases SET "
                "expires_at=LEAST(max_expires_at,clock_timestamp()+interval '2 minutes') "
                "WHERE owner_kind='thread' AND owner_id=$1 AND kind='ide' "
                "AND wake_id=$2 AND provision_generation=$3 AND vm_uid=$4 "
                "AND closed_at IS NULL "
                "AND max_expires_at>clock_timestamp() "
                "AND claimed_by NOT LIKE '%:operation:%'",
                operation["owner_id"],
                operation["wake_id"],
                operation["wake_generation"],
                _uuid(vm.get("vm_uid")),
            )
            await conn.execute(
                "UPDATE vm_idle_operations SET phase='ready',"
                "closed_at=clock_timestamp(),last_progress_at=clock_timestamp() "
                "WHERE id=$1",
                operation["id"],
            )
            return True

    async def close_thread_terminal_after_delete(self, operation_id: str) -> bool:
        """Close the retained soft row only after separate permanent End deleted T."""
        if _uuid(operation_id) is None:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                UUID(operation_id),
            )
            if (
                operation is None
                or operation["release_kind"] != "pinned_thread"
                or operation["phase"]
                not in {
                    "suspended",
                    "waking",
                    "wake_held",
                }
                or operation["thread_terminal_intent_at"] is None
                or operation["stop_verified_at"] is None
                or operation["thread_agent_stop_verified_at"] is None
                or await conn.fetchval(
                    "SELECT EXISTS(SELECT 1 FROM threads WHERE id=$1)",
                    operation["owner_id"],
                )
            ):
                return False
            return bool(
                await conn.fetchval(
                    "UPDATE vm_idle_operations SET phase='superseded',"
                    "closed_at=clock_timestamp(),last_progress_at=clock_timestamp() "
                    "WHERE id=$1 AND closed_at IS NULL RETURNING true",
                    operation["id"],
                )
            )

    async def mark_wake_ready(
        self,
        operation_id: str,
        *,
        generation: str,
        vm_uid: str,
        vmi_uid: str,
        launcher_uid: str,
        pvc_uid: str,
    ) -> bool:
        """Publish only the exact attested successor; retain execution intent."""
        if any(
            _uuid(value) is None
            for value in (
                operation_id,
                generation,
                vm_uid,
                vmi_uid,
                launcher_uid,
                pvc_uid,
            )
        ):
            return False
        async with self.db.acquire() as conn, conn.transaction():
            located = await conn.fetchrow(
                "SELECT owner_id FROM vm_idle_operations WHERE id=$1",
                UUID(operation_id),
            )
            if located is None:
                return False
            owner_id = located["owner_id"]
            await conn.fetchrow(
                "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner_id
            )
            job = await conn.fetchrow(
                "SELECT status,context,workspace_idle_episode,workspace_idle_revision "
                "FROM jobs WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            operation = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                UUID(operation_id),
            )
            if (
                job is None
                or job["status"] in {"completed", "failed", "cancelled"}
                or operation is None
                or operation["terminal_source_command_id"] is not None
                or operation["phase"] not in {"waking", "wake_held"}
            ):
                return False
            vm = _object(_object(job["context"]).get("vm"))
            if (
                vm.get("status") != "ready"
                or vm.get("idle_wake_operation_id") != operation_id
                or vm.get("provision_generation") != generation
                or vm.get("vm_uid") != vm_uid
                or vm.get("vmi_uid") != vmi_uid
                or vm.get("active_pod_uid") != launcher_uid
                or vm.get("rootdisk_pvc_uid") != pvc_uid
                or operation["wake_generation"] != UUID(generation)
                or operation["pvc_uid"] != UUID(pvc_uid)
                or operation["vm_uid"] == UUID(vm_uid)
                or operation["vmi_uid"] == UUID(vmi_uid)
                or operation["launcher_uid"] == UUID(launcher_uid)
                or operation["stop_verified_at"] is None
            ):
                return False
            episode = read_episode(
                _episode_document(job["workspace_idle_episode"]),
                revision=job["workspace_idle_revision"],
            )
            existing_proof = _object(operation["access_rebind_proof"])
            if existing_proof:
                return bool(
                    episode is not None
                    and episode.episode_id == str(operation["episode_id"])
                    and episode.revision == operation["episode_revision"] + 1
                    and existing_proof.get("successor")
                    == {
                        "generation": generation,
                        "vm_uid": vm_uid,
                        "vmi_uid": vmi_uid,
                        "launcher_uid": launcher_uid,
                        "pvc_uid": pvc_uid,
                    }
                )
            episode_changed = bool(
                episode is None
                or episode.episode_id != str(operation["episode_id"])
                or episode.revision != operation["episode_revision"]
            )
            anchor = None
            if not operation["wake_execution_requested"] and not episode_changed:
                prior = await conn.fetchrow(
                    "SELECT * FROM vm_idle_operations WHERE owner_kind='job' "
                    "AND owner_id=$1 AND episode_id=$2 AND id<>$3 "
                    "AND episode_revision<=$4 ORDER BY episode_revision DESC,id DESC LIMIT 1",
                    owner_id,
                    operation["episode_id"],
                    operation["id"],
                    operation["episode_revision"],
                )
                if prior is None:
                    anchor = (str(operation["id"]), operation["episode_revision"], 1)
                else:
                    prior_proof = _object(prior["access_rebind_proof"])
                    if (
                        prior["phase"] != "ready"
                        or prior["closed_at"] is None
                        or prior["post_ready_resume_requested"]
                        or prior["episode_revision"]
                        != operation["episode_revision"] - 1
                        or _object(prior_proof.get("successor"))
                        != {
                            "generation": str(operation["provision_generation"]),
                            "vm_uid": str(operation["vm_uid"]),
                            "vmi_uid": str(operation["vmi_uid"]),
                            "launcher_uid": str(operation["launcher_uid"]),
                            "pvc_uid": str(operation["pvc_uid"]),
                        }
                        or type(prior_proof.get("chain_length")) is not int
                        or prior_proof["chain_length"] < 1
                    ):
                        return False
                    anchor = (
                        prior_proof.get("root_operation_id"),
                        prior_proof.get("root_revision"),
                        prior_proof["chain_length"] + 1,
                    )
            ready = await conn.fetchrow(
                "UPDATE vm_idle_operations SET wake_ready_at=clock_timestamp(),"
                "phase='waking',reason=NULL,"
                "wake_execution_requested=wake_execution_requested OR $2,"
                "retry_after=NULL,last_progress_at=clock_timestamp() WHERE id=$1 "
                "RETURNING wake_ready_at",
                operation["id"],
                episode_changed,
            )
            await conn.execute(
                """
                UPDATE vm_idle_access_leases SET
                  provision_generation=$2,vm_uid=$3,
                  expires_at=LEAST(max_expires_at,clock_timestamp()+interval '2 minutes')
                WHERE owner_kind='job' AND owner_id=$1 AND wake_id=$4
                  AND closed_at IS NULL AND max_expires_at>clock_timestamp()
                """,
                owner_id,
                UUID(generation),
                UUID(vm_uid),
                operation["wake_id"],
            )
            if (
                not operation["wake_execution_requested"]
                and not episode_changed
                and episode is not None
            ):
                from shared.workspace_idle_store import apply_idle_transition_on_conn

                rebound = await apply_idle_transition_on_conn(
                    conn,
                    runtime=RuntimeIdentity(
                        "job",
                        str(owner_id),
                        "vm",
                        generation,
                        vm_uid,
                    ),
                    event="rebind",
                    expected_revision=episode.revision,
                    expected_episode_id=episode.episode_id,
                )
                if (
                    rebound.episode is None
                    or rebound.revision != episode.revision + 1
                    or rebound.episode.episode_id != episode.episode_id
                    or rebound.episode.wait_key != episode.wait_key
                    or rebound.episode.wait_kind != episode.wait_kind
                    or rebound.episode.entered_at != episode.entered_at
                ):
                    raise IdlePolicyError("episode_changed")
                proof = {
                    "version": 1,
                    "operation_id": operation_id,
                    "episode_id": episode.episode_id,
                    "wait_kind": episode.wait_kind,
                    "wait_key": episode.wait_key,
                    "entered_at": episode.entered_at.isoformat(),
                    "from_revision": episode.revision,
                    "to_revision": rebound.revision,
                    "root_operation_id": anchor[0],
                    "root_revision": anchor[1],
                    "chain_length": anchor[2],
                    "wake_id": str(operation["wake_id"]),
                    "stop_verified_at": operation["stop_verified_at"].isoformat(),
                    "ready_at": ready["wake_ready_at"].isoformat(),
                    "predecessor": {
                        "generation": str(operation["provision_generation"]),
                        "vm_uid": str(operation["vm_uid"]),
                        "vmi_uid": str(operation["vmi_uid"]),
                        "launcher_uid": str(operation["launcher_uid"]),
                        "pvc_uid": str(operation["pvc_uid"]),
                    },
                    "successor": {
                        "generation": generation,
                        "vm_uid": vm_uid,
                        "vmi_uid": vmi_uid,
                        "launcher_uid": launcher_uid,
                        "pvc_uid": pvc_uid,
                    },
                }
                await conn.execute(
                    "UPDATE vm_idle_operations SET access_rebind_proof=$2::jsonb "
                    "WHERE id=$1 AND access_rebind_proof IS NULL",
                    operation["id"],
                    json.dumps(proof),
                )
            return True

    async def finish_wake(self, operation_id: str) -> bool:
        if _uuid(operation_id) is None:
            return False

        class _WakeChanged(Exception):
            pass

        try:
            async with self.db.acquire() as conn, conn.transaction():
                located = await conn.fetchrow(
                    "SELECT owner_id FROM vm_idle_operations WHERE id=$1",
                    UUID(operation_id),
                )
                if located is None:
                    return False
                owner_id = located["owner_id"]
                await conn.fetchrow(
                    "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                    owner_id,
                )
                job = await conn.fetchrow(
                    "SELECT * FROM jobs WHERE id=$1 FOR UPDATE", owner_id
                )
                operation = await conn.fetchrow(
                    "SELECT * FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                    UUID(operation_id),
                )
                if job is None or operation is None:
                    return False
                if (
                    job["status"] in {"completed", "failed", "cancelled"}
                    or operation["terminal_source_command_id"] is not None
                ):
                    return False
                if operation["phase"] == "ready":
                    return True
                if operation["wake_ready_at"] is None or operation["phase"] not in {
                    "waking",
                    "wake_held",
                }:
                    return False
                context = _object(job["context"])
                vm = _object(context.get("vm"))
                if (
                    vm.get("status") != "ready"
                    or vm.get("idle_wake_operation_id") != operation_id
                    or _uuid(vm.get("provision_generation"))
                    != operation["wake_generation"]
                    or _uuid(vm.get("rootdisk_pvc_uid")) != operation["pvc_uid"]
                ):
                    return False
                episode = read_episode(
                    _episode_document(job["workspace_idle_episode"]),
                    revision=job["workspace_idle_revision"],
                )
                approval_intent = None
                if "_vm_idle_phase_approval" in context:
                    approval_intent = _object(context["_vm_idle_phase_approval"])
                    from orchestrator.services.vm_idle_phase_approval import (
                        finalized_phase_source,
                    )

                    source = await finalized_phase_source(
                        conn,
                        job=job,
                        episode=episode,
                        generation=operation["provision_generation"],
                        vm_uid=operation["vm_uid"],
                        launcher_uid=operation["launcher_uid"],
                        vmi_uid=operation["vmi_uid"],
                        pvc_uid=operation["pvc_uid"],
                    )
                    if (
                        source is None
                        or not operation["wake_execution_requested"]
                        or approval_intent.get("version") != 1
                        or approval_intent.get("operation_id") != operation_id
                        or approval_intent.get("command_id") != source["command_id"]
                        or approval_intent.get("episode_id") != episode.episode_id
                        or approval_intent.get("episode_revision") != episode.revision
                        or episode.revision != operation["episode_revision"]
                        or approval_intent.get("phase_type")
                        != source["semantics"]["freeze"]["phase_type"]
                        or approval_intent.get("phase_number")
                        != source["semantics"]["freeze"]["phase_number"]
                        or approval_intent.get("generation")
                        != str(operation["provision_generation"])
                    ):
                        await conn.execute(
                            "UPDATE vm_idle_operations SET phase='wake_held',"
                            "reason='phase_approval_source_changed',"
                            "retry_after=clock_timestamp()+interval '1 minute' "
                            "WHERE id=$1",
                            operation["id"],
                        )
                        _log_held(
                            "waking",
                            "job",
                            owner_id,
                            "phase_approval_source_changed",
                            known=operation["reason"]
                            == "phase_approval_source_changed",
                        )
                        return False
                execute = bool(
                    operation["wake_execution_requested"]
                    or operation["post_ready_resume_requested"]
                    or episode is None
                    or episode.episode_id != str(operation["episode_id"])
                )
                if not execute or operation["post_ready_resume_requested"]:
                    proof = _object(operation["access_rebind_proof"])
                    if (
                        proof.get("version") != 1
                        or proof.get("episode_id") != episode.episode_id
                        or proof.get("wait_key") != episode.wait_key
                        or proof.get("wait_kind") != episode.wait_kind
                        or proof.get("entered_at") != episode.entered_at.isoformat()
                        or proof.get("to_revision") != episode.revision
                        or _object(proof.get("successor"))
                        != {
                            "generation": vm.get("provision_generation"),
                            "vm_uid": vm.get("vm_uid"),
                            "vmi_uid": vm.get("vmi_uid"),
                            "launcher_uid": vm.get("active_pod_uid"),
                            "pvc_uid": vm.get("rootdisk_pvc_uid"),
                        }
                    ):
                        return False
                if execute:
                    from orchestrator.database.postgres import _stateless_resume_context
                    from shared.worker_queue import (
                        cancel_queued_worker_batch,
                        enqueue_worker_batch_wake,
                        reset_worker_batch_attempts,
                    )
                    from shared.run_queue import unpark_unit

                    if _release_kind(operation) == "pinned_job":
                        if (
                            operation["pinned_stop_verified_at"] is None
                            or operation["stop_verified_at"] is None
                            or job["execution_lane"] != "pinned"
                            or job["assigned_agent_id"] != operation["pinned_agent_id"]
                            or await conn.fetchval(
                                "SELECT 1 FROM run_queue WHERE unit_id=$1",
                                owner_id,
                            )
                            is not None
                        ):
                            raise _WakeChanged
                        # Close the old physical owner before the paused write.
                        # Both writes are one transaction, so a failed CAS
                        # rolls the closure back and the old fence remains.
                        await conn.execute(
                            "UPDATE vm_idle_operations SET phase='ready',"
                            "closed_at=clock_timestamp(),last_progress_at=clock_timestamp() "
                            "WHERE id=$1",
                            operation["id"],
                        )
                        updated = await self.db._queue_job_for_resume_on_conn(
                            conn,
                            owner_id,
                            phase_approval_context(job["freeze_data"])
                            if approval_intent is not None
                            and not _object(job["context"]).get("queued_feedback")
                            else None,
                            void_completion_decision=True,
                            expected_status=job["status"],
                            completion_commands_enabled=True,
                        )
                    else:
                        # The ordinary resume CAS excludes every open idle
                        # owner. Close this attested owner in the same commit;
                        # a failed queue/Job write restores the fence.
                        await conn.execute(
                            "UPDATE vm_idle_operations SET phase='ready',"
                            "closed_at=clock_timestamp(),last_progress_at=clock_timestamp() "
                            "WHERE id=$1",
                            operation["id"],
                        )
                        admitted = await enqueue_worker_batch_wake(
                            conn,
                            job_id=owner_id,
                            fair_key=str(job["user_id"]) if job["user_id"] else None,
                            priority=int(job["priority"] or 0),
                        )
                        if (
                            await reset_worker_batch_attempts(conn, job_id=owner_id)
                            is None
                        ):
                            raise _WakeChanged
                        if admitted.state == "parked" and not await unpark_unit(
                            conn, unit_id=owner_id
                        ):
                            raise _WakeChanged
                        updated = await self.db._queue_job_for_resume_on_conn(
                            conn,
                            owner_id,
                            _stateless_resume_context(None),
                            void_completion_decision=True,
                            stateless_only=True,
                            expected_status=job["status"],
                            completion_commands_enabled=True,
                        )
                    if updated is None:
                        raise _WakeChanged
                    if updated.get("operator_pause_held"):
                        await cancel_queued_worker_batch(conn, job_id=owner_id)
                    if approval_intent is not None:
                        await conn.execute(
                            "UPDATE jobs SET context="
                            "(context-'_vm_idle_phase_approval') || "
                            "jsonb_build_object('_vm_idle_last_phase_approval',"
                            "$2::jsonb || jsonb_build_object("
                            "'approved_at',to_jsonb(clock_timestamp()))) "
                            "WHERE id=$1",
                            owner_id,
                            json.dumps(approval_intent),
                        )
                # Mark-ready may precede this public Ready commit by one
                # or more reconcile passes. Refresh only still-open tabs
                # tied to this exact wake and successor, including late joins.
                await conn.execute(
                    "UPDATE vm_idle_access_leases SET "
                    "expires_at=LEAST(max_expires_at,clock_timestamp()+interval '2 minutes') "
                    "WHERE owner_kind='job' AND owner_id=$1 AND kind='ide' "
                    "AND wake_id=$2 AND provision_generation=$3 AND vm_uid=$4 "
                    "AND closed_at IS NULL "
                    "AND max_expires_at>clock_timestamp() "
                    "AND claimed_by NOT LIKE '%:operation:%'",
                    owner_id,
                    operation["wake_id"],
                    operation["wake_generation"],
                    _uuid(vm.get("vm_uid")),
                )
                # The operation ID authorizes this successor only while the
                # wake is open. Remove its marker in the same close transaction
                # so a later idle episode can reserve a different successor.
                await conn.execute(
                    "UPDATE jobs SET context=context #- '{vm,idle_wake_operation_id}' "
                    "WHERE id=$1 AND context->'vm'->>'idle_wake_operation_id'=$2",
                    owner_id,
                    operation_id,
                )
                await conn.execute(
                    "UPDATE vm_idle_operations SET phase='ready',closed_at=clock_timestamp(),"
                    "last_progress_at=clock_timestamp() WHERE id=$1 AND closed_at IS NULL",
                    operation["id"],
                )
                return True
        except _WakeChanged:
            return False

    async def renew_access(self, job_id: str, *, kind: str, claimant: str) -> bool:
        """Renew one live exact-runtime lease, capped at its original hour."""
        owner_id = _uuid(job_id)
        if owner_id is None or kind not in {"ssh", "sftp", "ide"} or not claimant:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            await conn.fetchrow(
                "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner_id
            )
            job = await conn.fetchrow(
                "SELECT context FROM jobs WHERE id=$1 FOR UPDATE", owner_id
            )
            vm = _object(_object(job["context"]).get("vm")) if job else {}
            if vm.get("status") != "ready":
                return False
            lease = await conn.fetchrow(
                """
                UPDATE vm_idle_access_leases SET
                  expires_at=LEAST(max_expires_at,clock_timestamp()+interval '2 minutes')
                WHERE owner_kind='job' AND owner_id=$1 AND kind=$2 AND claimed_by=$3
                  AND provision_generation=$4 AND vm_uid=$5 AND closed_at IS NULL
                  AND expires_at>clock_timestamp() AND max_expires_at>clock_timestamp()
                RETURNING id
                """,
                owner_id,
                kind,
                claimant,
                _uuid(vm.get("provision_generation")),
                _uuid(vm.get("vm_uid")),
            )
            return lease is not None

    async def close_access(self, job_id: str, *, kind: str, claimant: str) -> int:
        owner_id = _uuid(job_id)
        if owner_id is None or kind not in {"ssh", "sftp", "ide"} or not claimant:
            return 0
        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                """
                UPDATE vm_idle_access_leases SET closed_at=clock_timestamp()
                WHERE owner_kind='job' AND owner_id=$1 AND kind=$2 AND claimed_by=$3
                  AND closed_at IS NULL RETURNING id
                """,
                owner_id,
                kind,
                claimant,
            )
            return len(rows)

    async def claim(
        self, operation_id: str, *, claimant: str, seconds: int = 30
    ) -> dict[str, Any] | None:
        """Claim an existing effect for one replica; expiry permits crash replay."""
        if (
            _uuid(operation_id) is None
            or not 1 <= len(claimant) <= 256
            or not 5 <= seconds <= 120
        ):
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                """
                UPDATE vm_idle_operations SET claim_token=claim_token+1,
                    claimed_by=$2, claim_expires_at=clock_timestamp()+$3::int*interval '1 second'
                WHERE id=$1 AND closed_at IS NULL
                  AND (claim_expires_at IS NULL OR claim_expires_at<=clock_timestamp())
                RETURNING *
                """,
                UUID(operation_id),
                claimant,
                seconds,
            )
            return dict(row) if row else None

    async def renew_claim(
        self, operation_id: str, *, token: int, claimant: str, seconds: int = 30
    ) -> bool:
        if _uuid(operation_id) is None or not 5 <= seconds <= 120:
            return False
        async with self.db.acquire() as conn:
            return bool(
                await conn.fetchval(
                    """
                UPDATE vm_idle_operations SET
                    claim_expires_at=clock_timestamp()+$4::int*interval '1 second'
                WHERE id=$1 AND claim_token=$2 AND claimed_by=$3
                  AND claim_expires_at>clock_timestamp() AND closed_at IS NULL
                RETURNING true
                """,
                    UUID(operation_id),
                    token,
                    claimant,
                    seconds,
                )
            )

    async def release_claim(
        self, operation_id: str, *, token: int, claimant: str
    ) -> None:
        if _uuid(operation_id) is None:
            return
        async with self.db.acquire() as conn:
            await conn.execute(
                """
                UPDATE vm_idle_operations SET claimed_by=NULL, claim_expires_at=NULL
                WHERE id=$1 AND claim_token=$2 AND claimed_by=$3
                """,
                UUID(operation_id),
                token,
                claimant,
            )

    async def due_job_ids(
        self,
        *,
        limit: int = 16,
        after_id: UUID | None = None,
    ) -> list[str]:
        if not 1 <= limit <= 64:
            raise ValueError("Invalid idle scan limit")
        async with self.db.acquire() as conn:
            query = """
                SELECT j.id FROM jobs j LEFT JOIN run_queue q ON q.unit_id=j.id
                WHERE (
                    (j.execution_lane='stateless' AND j.assigned_agent_id IS NULL
                     AND q.unit_kind='worker_batch' AND q.state IN ('done','parked'))
                    OR (j.execution_lane='pinned' AND j.assigned_agent_id IS NOT NULL
                        AND q.unit_id IS NULL)
                  )
                  AND j.workspace_idle_episode IS NOT NULL
                  AND j.status IN ('waiting_for_reply','pending_review')
                  AND j.context->'vm'->>'status'='ready'
                  AND NOT EXISTS (
                    SELECT 1 FROM vm_idle_operations o
                    WHERE o.owner_kind='job' AND o.owner_id=j.id AND o.closed_at IS NULL
                  )
                  AND ($2::uuid IS NULL OR j.id>$2)
                ORDER BY j.id LIMIT $1
                """
            rows = await conn.fetch(query, limit, after_id)
            if not rows and after_id is not None:
                rows = await conn.fetch(query, limit, None)
            return [str(row["id"]) for row in rows]

    async def due_thread_ids(
        self,
        *,
        limit: int = 16,
        after_id: UUID | None = None,
    ) -> list[str]:
        if not 1 <= limit <= 64:
            raise ValueError("Invalid idle scan limit")
        async with self.db.acquire() as conn:
            query = """
                SELECT t.id FROM threads t
                WHERE t.execution_lane='pinned' AND t.status='awaiting_user'
                  AND t.workspace_idle_episode IS NOT NULL
                  AND t.metadata->'vm'->>'status'='ready'
                  AND t.runtime_retirement_token IS NULL
                  AND NOT EXISTS (
                    SELECT 1 FROM vm_idle_operations o
                    WHERE o.owner_kind='thread' AND o.owner_id=t.id
                      AND o.closed_at IS NULL)
                  AND ($2::uuid IS NULL OR t.id>$2)
                ORDER BY t.id LIMIT $1
            """
            rows = await conn.fetch(query, limit, after_id)
            if not rows and after_id is not None:
                rows = await conn.fetch(query, limit, None)
            return [str(row["id"]) for row in rows]

    async def pending_operations(
        self,
        *,
        limit: int = 16,
        after_id: UUID | None = None,
    ) -> list[dict[str, Any]]:
        if not 1 <= limit <= 64:
            raise ValueError("Invalid idle scan limit")
        async with self.db.acquire() as conn:
            # The pause of a wake is for a VM that is not up: a Ready one is
            # taken at once.
            query = """
                SELECT * FROM vm_idle_operations
                WHERE closed_at IS NULL AND (
                    retry_after IS NULL OR retry_after<=clock_timestamp()
                    OR (phase IN ('waking','wake_held') AND wake_ready_at IS NULL
                        AND COALESCE(
                          (SELECT j.context->'vm' FROM jobs j
                           WHERE owner_kind='job' AND j.id=owner_id),
                          (SELECT t.metadata->'vm' FROM threads t
                           WHERE owner_kind='thread' AND t.id=owner_id)
                        ) @> jsonb_build_object(
                          'status','ready','provision_generation',wake_generation)))
                  AND (claim_expires_at IS NULL OR claim_expires_at<=clock_timestamp())
                  AND (phase<>'suspended' OR wake_requested OR
                       to_jsonb(vm_idle_operations)->>'thread_terminal_intent_at'
                       IS NOT NULL
                       OR owner_kind='job' AND EXISTS(
                         SELECT 1 FROM jobs j WHERE j.id=owner_id
                         AND j.status IN ('completed','failed','cancelled')))
                  AND ($2::uuid IS NULL OR id>$2)
                ORDER BY id LIMIT $1
                """
            rows = await conn.fetch(query, limit, after_id)
            if not rows and after_id is not None:
                rows = await conn.fetch(query, limit, None)
            return [dict(row) for row in rows]

    async def pending_terminal_publications(self, *, limit: int = 16) -> list[str]:
        async with self.db.acquire() as conn:
            rows = await conn.fetch(
                "SELECT id FROM vm_idle_operations WHERE terminal_source_command_id IS NOT NULL "
                "AND terminal_published_at IS NULL "
                "AND (terminal_publication_retry_after IS NULL OR "
                "terminal_publication_retry_after<=clock_timestamp()) "
                "AND (claim_expires_at IS NULL OR claim_expires_at<=clock_timestamp()) "
                "ORDER BY COALESCE(terminal_publication_retry_after,terminal_decided_at),id "
                "LIMIT $1",
                limit,
            )
            return [str(row["id"]) for row in rows]

    async def claim_terminal_publication(
        self,
        operation_id: str,
        *,
        claimant: str,
    ) -> dict[str, Any] | None:
        """Claim publication even after compute operation closure or flag-off."""
        if _uuid(operation_id) is None or not 1 <= len(claimant) <= 256:
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "UPDATE vm_idle_operations SET claim_token=claim_token+1,"
                "claimed_by=$2,claim_expires_at=clock_timestamp()+interval '30 seconds' "
                "WHERE id=$1 AND terminal_source_command_id IS NOT NULL "
                "AND terminal_published_at IS NULL "
                "AND (terminal_publication_retry_after IS NULL OR "
                "terminal_publication_retry_after<=clock_timestamp()) "
                "AND (claim_expires_at IS NULL OR claim_expires_at<=clock_timestamp()) "
                "RETURNING *",
                UUID(operation_id),
                claimant,
            )
            return dict(row) if row else None

    async def defer_terminal_publication(
        self,
        operation_id: str,
        *,
        token: int,
        claimant: str,
    ) -> None:
        async with self.db.acquire() as conn:
            await conn.execute(
                "UPDATE vm_idle_operations SET "
                "terminal_publication_retry_after=clock_timestamp()+interval '1 minute' "
                "WHERE id=$1 AND claim_token=$2 AND claimed_by=$3 "
                "AND terminal_published_at IS NULL",
                UUID(operation_id),
                token,
                claimant,
            )

    async def mark_terminal_published(
        self, operation_id: str, *, token: int, claimant: str
    ) -> bool:
        async with self.db.acquire() as conn:
            return bool(
                await conn.fetchval(
                    "UPDATE vm_idle_operations SET terminal_published_at=clock_timestamp(),"
                    "terminal_publication_retry_after=NULL,claimed_by=NULL,claim_expires_at=NULL "
                    "WHERE id=$1 AND terminal_source_command_id IS NOT NULL "
                    "AND terminal_published_at IS NULL AND claim_token=$2 "
                    "AND claimed_by=$3 AND claim_expires_at>clock_timestamp() RETURNING true",
                    UUID(operation_id),
                    token,
                    claimant,
                )
            )

    async def get_operation(self, operation_id: str) -> dict[str, Any] | None:
        if _uuid(operation_id) is None:
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE id=$1", UUID(operation_id)
            )
            return dict(row) if row else None

    async def get_open_for_owner(self, job_id: str) -> dict[str, Any] | None:
        owner_id = _uuid(job_id)
        if owner_id is None:
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE owner_kind='job' "
                "AND owner_id=$1 AND closed_at IS NULL",
                owner_id,
            )
            return dict(row) if row else None

    async def get_open_for_thread(self, thread_id: str) -> dict[str, Any] | None:
        owner_id = _uuid(thread_id)
        if owner_id is None:
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM vm_idle_operations WHERE owner_kind='thread' "
                "AND owner_id=$1 AND closed_at IS NULL",
                owner_id,
            )
            return dict(row) if row else None

    async def get_pending_access_continuation(
        self,
        thread_id: str,
    ) -> dict[str, Any] | None:
        owner_id = _uuid(thread_id)
        if owner_id is None:
            return None
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT c.operation_id,o.wake_id FROM "
                "vm_idle_thread_access_continuations c "
                "JOIN vm_idle_operations o ON o.id=c.operation_id "
                "WHERE c.thread_id=$1 AND c.prepared_at IS NULL",
                owner_id,
            )
            return dict(row) if row else None

    async def pending_access_continuations(
        self,
        *,
        limit: int = 16,
        after_id: UUID | None = None,
    ) -> list[dict[str, Any]]:
        if not 1 <= limit <= 64:
            raise ValueError("Invalid idle scan limit")
        async with self.db.acquire() as conn:
            query = (
                "SELECT c.operation_id,c.thread_id FROM "
                "vm_idle_thread_access_continuations c "
                "JOIN threads t ON t.id=c.thread_id "
                "WHERE c.prepared_at IS NULL AND t.status='created' "
                "AND t.runtime_retirement_token IS NULL "
                "AND ($2::uuid IS NULL OR c.operation_id>$2) "
                "ORDER BY c.operation_id LIMIT $1"
            )
            rows = await conn.fetch(query, limit, after_id)
            if not rows and after_id is not None:
                rows = await conn.fetch(query, limit, None)
            return [dict(row) for row in rows]

    async def complete_access_continuation(self, operation_id: str) -> bool:
        source_id = _uuid(operation_id)
        if source_id is None:
            return False
        async with self.db.acquire() as conn, conn.transaction():
            owner_id = await conn.fetchval(
                "SELECT thread_id FROM vm_idle_thread_access_continuations "
                "WHERE operation_id=$1",
                source_id,
            )
            if owner_id is None:
                return False
            thread = await conn.fetchrow(
                "SELECT id FROM threads WHERE id=$1 FOR UPDATE",
                owner_id,
            )
            if thread is None:
                return False
            operation = await conn.fetchrow(
                "SELECT id FROM vm_idle_operations WHERE id=$1 FOR UPDATE",
                source_id,
            )
            if operation is None:
                return False
            return bool(
                await conn.fetchval(
                    "UPDATE vm_idle_thread_access_continuations SET "
                    "prepared_at=clock_timestamp() WHERE operation_id=$1 "
                    "AND thread_id=$2 AND prepared_at IS NULL RETURNING true",
                    source_id,
                    owner_id,
                )
            )

    async def hold(
        self,
        operation_id: str,
        *,
        token: int,
        claimant: str,
        reason: str,
        seconds: int = 60,
        attention: bool = True,
        waits_since: datetime | None = None,
    ) -> bool:
        """Keep one claimed operation where it is, and say why.

        ``attention=False`` is a wait that ends by itself: a wake stays
        ``waking``. Otherwise the owner sees the reason as something to look at.
        One that takes long after ``waits_since`` becomes that too.
        """
        if _uuid(operation_id) is None or not 5 <= seconds <= 3600:
            return False
        reason = reason[:200]
        async with self.db.acquire() as conn:
            # ``wake_requested`` is what an open IDE tab waits for. A wake that
            # goes on keeps it. One that is given up drops it at once, any
            # other held wake when it is still held at the next look, so one
            # lost answer does not end the tab. A decided End froze it.
            row = await conn.fetchrow(
                """
                UPDATE vm_idle_operations o SET
                  phase=CASE WHEN old.attention AND old.phase='releasing'
                             THEN 'release_held'
                             WHEN old.attention AND old.phase='waking'
                             THEN 'wake_held'
                             WHEN NOT old.attention AND old.phase='wake_held'
                              AND NOT old.ending
                             THEN 'waking' ELSE old.phase END,
                  wake_requested=CASE
                    WHEN old.phase NOT IN ('waking','wake_held') OR old.ending
                    THEN o.wake_requested
                    WHEN NOT old.attention THEN true
                    WHEN old.phase='wake_held' OR $4=ANY($7::text[]) THEN false
                    ELSE o.wake_requested END,
                  reason=$4,retry_after=clock_timestamp()+$5::int*interval '1 second',
                  claimed_by=NULL,claim_expires_at=NULL,last_progress_at=clock_timestamp()
                FROM (
                  SELECT id,phase,reason,
                         to_jsonb(vm_idle_operations)->>'thread_terminal_intent_at'
                         IS NOT NULL AS ending,
                         $6 OR COALESCE(clock_timestamp()>=$8::timestamptz
                           +$9::int*interval '1 second',false) AS attention
                  FROM vm_idle_operations
                  WHERE id=$1 AND claim_token=$2 AND claimed_by=$3
                    AND closed_at IS NULL
                  FOR UPDATE
                ) old
                WHERE o.id=old.id
                RETURNING old.phase,old.reason,old.attention,o.owner_kind,o.owner_id
                """,
                UUID(operation_id),
                token,
                claimant,
                reason,
                seconds,
                attention,
                _GIVEN_UP,
                waits_since,
                _SHORT_WAIT_SECONDS,
            )
        if row is None:
            return False
        _log_held(
            row["phase"],
            row["owner_kind"],
            row["owner_id"],
            reason,
            # A wait that turns into something to look at is said once more.
            known=row["reason"] == reason
            and not (row["attention"] and row["phase"] in {"releasing", "waking"}),
            attention=row["attention"],
        )
        return True

    async def wake_progress(self, operation: Mapping[str, Any]) -> WakeProgress:
        """How far the VM of this wake is, read in one snapshot.

        The clock starts when the VM is made, so a wait for a machine never
        counts. A Session's VM without a durable creation has no such time and
        is never overdue.
        """
        async with self.db.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT o.wake_generation,o.wake_attempt,o.reason,
                  COALESCE(j.context,t.metadata)->'vm' AS vm,
                  r.state AS creation_state,r.reason AS creation_reason,r.resolved_at,
                  r.admission_deadline,
                  (SELECT e.evidence->>'reason' FROM vm_creation_effects e
                   WHERE e.request_id=r.request_id
                   ORDER BY e.effect_number DESC LIMIT 1) AS effect_reason,
                  v.id AS charge,
                  COALESCE(n.successor_vmi_uid,v.vmi_uid) AS charged_vmi,
                  COALESCE(n.successor_launcher_uid,v.launcher_uid)
                    AS charged_launcher,
                  clock_timestamp() AS now
                FROM vm_idle_operations o
                LEFT JOIN jobs j ON o.owner_kind='job' AND j.id=o.owner_id
                LEFT JOIN threads t ON o.owner_kind='thread' AND t.id=o.owner_id
                LEFT JOIN vm_creation_retries r ON r.request_id=o.wake_request_id
                LEFT JOIN vm_resource_reservations v
                  ON v.request_id=o.wake_request_id AND v.state<>'released'
                LEFT JOIN LATERAL (
                  SELECT successor_vmi_uid,successor_launcher_uid
                  FROM vm_resource_recovery_successors
                  WHERE reservation_id=v.id ORDER BY ordinal DESC LIMIT 1
                ) n ON true
                WHERE o.id=$1
                """,
                operation["id"],
            )
        # A start after one that was too slow, or after an outage, is still that
        # same trouble.
        pending = (
            START_TIMED_OUT
            if row and (row["wake_attempt"] or row["reason"] == START_TIMED_OUT)
            else VM_START_PENDING
        )
        vm = _object(row["vm"]) if row else {}
        if (
            row is None
            or row["wake_generation"] is None
            or vm.get("provision_generation") != str(row["wake_generation"])
        ):
            return WakeProgress("no_vm")
        creation = row["creation_state"]
        made_at = row["resolved_at"] if creation == "succeeded" else None
        if (
            vm.get("status") == "ready"
            and vm.get("retirement_cleanup_pending") is not True
        ):
            return WakeProgress("ready", None, made_at)
        if made_at is not None:
            deadline = timedelta(seconds=container_restore_start_deadline_seconds())
            left = (made_at + deadline - row["now"]).total_seconds()
            if left > 0:
                return WakeProgress("starting", pending, made_at, math.ceil(left))
            return WakeProgress(
                "overdue",
                START_TIMED_OUT,
                made_at,
                bound=row["charge"] is None
                or (
                    row["charged_launcher"] is not None
                    and row["charged_vmi"] is not None
                    and str(row["charged_vmi"]) == vm.get("vmi_uid")
                ),
            )
        time_limit = row["admission_deadline"]
        if time_limit is not None and time_limit <= row["now"]:
            # No VM may be made any more, whatever the creation waits for.
            return WakeProgress("blocked", _FINAL_REFUSALS["job_admission_expired"])
        preflight = _object(vm.get("creation_preflight"))
        state, why = (
            (preflight.get("state"), preflight.get("reason"))
            if creation is None
            else (creation, row["creation_reason"])
        )
        if state == "attention" and why == _CONTROLLER_UNAVAILABLE:
            return WakeProgress("no_controller", START_TIMED_OUT)
        if state in {"attention", "cancel_requested", "settled"}:
            if why == DISK_UNUSABLE:
                return WakeProgress("blocked", DISK_UNUSABLE)
            if row["effect_reason"] == RETAINED_DISK_GONE:
                why = RETAINED_DISK_GONE
            return WakeProgress("blocked", _FINAL_REFUSALS.get(why, RESTORE_FAILED))
        if (
            row["creation_reason"] in _CREATION_WAITS_FOR_A_MACHINE
            or vm.get("status") == "waiting_capacity"
            and not vm.get("waits_for_vm")
        ):
            return WakeProgress("waiting_for_machine", NO_FREE_MACHINE)
        return WakeProgress("starting" if vm.get("vm_uid") else "no_vm", pending)

    async def ask_for_vm_again(
        self, operation: Mapping[str, Any], *, reasons: list[str]
    ) -> bool:
        """Put the stopped creation of this wake back into its queue.

        Only one that stopped for one of ``reasons``. It is the same request,
        so it cannot make a second VM, and no VM was made, so it is no attempt.
        """
        request_id = operation["wake_request_id"]
        async with self.db.acquire() as conn, conn.transaction():
            if await VMCreationRetryStore.requeue_on_conn(
                conn, request_id, reasons=reasons
            ):
                return True
        if operation["owner_kind"] != "job":
            return False
        return await VMCreationPreflightStore(self.db).requeue(
            str(operation["owner_id"]), str(request_id), reasons=reasons
        )

    async def starts_again_when_asked(self, operation_id: Any) -> bool:
        """Whether a person who asks for the workspace of this held wake gets another
        start of its VM (``_creation_stopped``). For a Session."""
        return (
            await self.db.fetchval(
                "SELECT EXISTS(SELECT 1 FROM vm_idle_operations o "
                "JOIN vm_creation_retries r ON r.request_id=o.wake_request_id "
                "WHERE o.id=$1 AND o.phase='wake_held' AND o.reason=ANY($2::text[]) "
                "AND r.state='attention' AND r.reason=ANY($3::text[]))",
                operation_id,
                list(_TRIED_AGAIN),
                _ASKED_AGAIN_BY_A_PERSON,
            )
            is True
        )

    async def return_to_sleep_on_conn(
        self,
        conn: Any,
        operation: Mapping[str, Any],
        *,
        try_again: bool,
        reason: str | None,
    ) -> bool:
        """Put a Job whose wake has no VM any more back on its sleeping disk.

        The caller owns the transaction. The VM of this wake was given back, or
        its creation was withdrawn before a VM was made. Only a VM that was
        made counts as an attempt. With ``try_again`` a new start is asked for
        in the same transaction; without it the Job stays asleep, and its wish
        to run (``wake_execution_requested``) waits for the next wake together
        with its stored text. A person who asked again since the give-back
        began gets a new start all the same, with all its attempts.
        """
        if operation["owner_kind"] != "job":
            return False
        owner_id = operation["owner_id"]
        await conn.fetchrow(
            "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner_id
        )
        job = await conn.fetchrow(
            "SELECT status,context FROM jobs WHERE id=$1 FOR UPDATE", owner_id
        )
        row = await conn.fetchrow(
            "SELECT * FROM vm_idle_operations WHERE id=$1 AND closed_at IS NULL "
            "FOR UPDATE",
            operation["id"],
        )
        if (
            job is None
            or row is None
            or row["phase"] not in {"waking", "wake_held"}
            or row["wake_ready_at"] is not None
            or row["stop_verified_at"] is None
            or row["wake_generation"] is None
            # Another pass has done this already: one start counts once.
            or row["wake_generation"] != operation["wake_generation"]
        ):
            return False
        creation = await conn.fetchval(
            "SELECT state FROM vm_creation_retries WHERE request_id=$1 FOR UPDATE",
            row["wake_request_id"],
        )
        context = _object(job["context"])
        vm, asleep = _object(context.get("vm")), _object(context.get("last_vm"))
        made = vm.get("vm_uid") is not None
        if (
            vm.get("provision_generation") != str(row["wake_generation"])
            or vm.get("idle_wake_operation_id") != str(row["id"])
            or vm.get("retirement_cleanup_pending") is True
            or (vm.get("status") != "deleted" if made else creation not in _WITHDRAWN)
            or asleep.get("provision_generation") != str(row["provision_generation"])
            or asleep.get("vm_uid") != str(row["vm_uid"])
            or asleep.get("rootdisk_pvc_uid") != str(row["pvc_uid"])
        ):
            return False
        asleep.update(
            status="suspended",
            rootdisk="kept",
            _suspend_remote_io_closed=str(row["id"]),
        )
        context["vm"] = asleep
        for key in ("last_vm", "_vm_creation_pending"):
            context.pop(key, None)
        await conn.execute(
            "UPDATE jobs SET context=$2::jsonb WHERE id=$1",
            owner_id,
            json.dumps(context),
        )
        asked = not try_again and vm.get(_ASKED_AGAIN) is True
        again = (try_again or asked) and job["status"] not in _TERMINAL_JOB
        if asked and again:
            reason = None
        # The people who wait hold leases of this wake id, so a new start of
        # the same wake keeps it.
        await conn.execute(
            """
            UPDATE vm_idle_operations SET
              phase=CASE WHEN $2 THEN 'waking' ELSE 'suspended' END,
              wake_requested=$2,
              wake_id=CASE WHEN $2 THEN wake_id END,
              wake_generation=$3,wake_request_id=$4,
              wake_attempt=$5,
              reason=$6,retry_after=NULL,last_progress_at=clock_timestamp()
            WHERE id=$1
            """,
            row["id"],
            again,
            uuid4() if again else None,
            uuid4() if again else None,
            0 if asked and again else row["wake_attempt"] + int(made),
            reason,
        )
        if reason is not None:
            _log_held(
                "waking",
                "job",
                owner_id,
                reason,
                # The first start that is lost is said, also after an outage.
                known=reason == row["reason"]
                and (row["wake_attempt"] > 0 or row["phase"] == "wake_held"),
            )
        return True


@asynccontextmanager
async def _renewing(store: VMIdleLifecycleStore, operation: Mapping[str, Any]):
    stop = asyncio.Event()
    operation_id = str(operation["id"])
    token = operation["claim_token"]
    claimant = operation["claimed_by"]

    async def heartbeat() -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=10)
                break
            except asyncio.TimeoutError:
                try:
                    renewed = await store.renew_claim(
                        operation_id, token=token, claimant=claimant, seconds=30
                    )
                except Exception:
                    logger.exception(
                        "VM idle claim renewal unavailable for %s", operation_id
                    )
                    renewed = False
                if not renewed:
                    stop.set()
                    break

    task = asyncio.create_task(heartbeat())
    try:
        yield lambda: not stop.is_set()
    finally:
        stop.set()
        await task
        await store.release_claim(operation_id, token=token, claimant=claimant)


class VMIdleLifecycleService:
    """Bounded, replayable Job and pinned-session VM idle adapter."""

    def __init__(
        self,
        db: Any,
        provisioner: Any,
        recovery_store: Any,
        *,
        claimant: str = "vm-idle",
        terminal_publication_handler: Any = None,
        agent_provisioner: Any = None,
        thread_retirement: Any = None,
        thread_workspace_suspension: Any = None,
        thread_prepare: Any = None,
    ) -> None:
        self.store = VMIdleLifecycleStore(db)
        self.db = db
        self.provisioner = provisioner
        self.recovery_store = recovery_store
        self.claimant = claimant
        self.terminal_publication_handler = terminal_publication_handler
        self.agent_provisioner = agent_provisioner
        self.thread_retirement = thread_retirement
        self.thread_workspace_suspension = thread_workspace_suspension
        self.thread_prepare = thread_prepare
        # Selection is process-local, while operation claims and admission are
        # database-authoritative. The long-lived sweeper advances these cursors
        # even when a whole page is ineligible, then wraps at the end.
        self._nomination_cursor: UUID | None = None
        self._thread_nomination_cursor: UUID | None = None
        self._operation_cursor: UUID | None = None
        self._continuation_cursor: UUID | None = None
        # Since when this process knows that a wake waits for a reason. The row
        # has no time for that, so after a restart it counts from there.
        self._waits: dict[tuple[str, str], datetime] = {}

    def _waits_since(self, operation: Mapping[str, Any], reason: str) -> datetime:
        if len(self._waits) >= 10_000:
            self._waits.clear()
        return self._waits.setdefault(
            (str(operation["wake_request_id"]), reason), operation["last_progress_at"]
        )

    async def _held(
        self,
        operation: Mapping[str, Any],
        reason: str,
        *,
        seconds: int = 60,
        attention: bool = True,
        waits_since: datetime | None = None,
    ) -> bool:
        """Say why this pass does not go on. Always False, like the pass."""
        if operation.get("claim_token") is not None:
            await self.store.hold(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
                reason=reason,
                seconds=seconds,
                attention=attention,
                waits_since=waits_since,
            )
        return False

    async def _disk_risk(
        self, owner_id: str, identity: VMTeardownIdentity
    ) -> str | None:
        """Why stopping exactly this VM could cost its disk, or None.

        The setting says nothing about one VM: an older one owns its disk, and
        Kubernetes deletes that with the VM, also when it is to be kept.
        """
        takes = await self.provisioner.vm_takes_its_disk(owner_id, identity)
        if takes is False:
            return None
        return DISK_UNCONFIRMED if takes is None else DISK_GOES_WITH_VM

    async def _release_risk(self, operation: Mapping[str, Any]) -> str | None:
        """The same for an admitted release, asked before each of its stops."""
        return await self._disk_risk(
            str(operation["owner_id"]),
            VMTeardownIdentity(
                provision_generation=str(operation["provision_generation"]),
                vm_uid=str(operation["vm_uid"]),
                rootdisk_pvc_uid=str(operation["pvc_uid"]),
            ),
        )

    async def _held_for_disk(self, operation: Mapping[str, Any], risk: str) -> bool:
        if (
            risk == DISK_GOES_WITH_VM
            and operation["owner_kind"] == "job"
            and await self.store.leave_release_to_job_end(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
            )
        ):
            return True
        held_for = operation.get("reason")
        if risk == DISK_UNCONFIRMED and held_for == "process_zero_unproven":
            # The next pass must still know that the guest did not answer.
            return await self._held(operation, held_for)
        return await self._held(
            operation,
            risk,
            attention=risk == DISK_GOES_WITH_VM,
            waits_since=operation["admitted_at"],
        )

    async def nominate(self, *, limit: int = 16) -> int:
        if os.getenv("WORKSPACE_IDLE_RELEASE_ENABLED", "false").lower() != "true":
            return 0
        if (
            not vm_remote_operation_protocol_enabled()
            or not vm_persistent_rootdisk_enabled()
            or self.provisioner.mode != "same-cluster"
            or not self.provisioner.lifecycle_available
        ):
            _refused("all", "VMs", "idle_release_unavailable")
            return 0
        admitted = 0
        due = (
            await self.store.due_job_ids(
                limit=limit,
                after_id=self._nomination_cursor,
            )
            if os.getenv("VM_CREATION_RETRY_ENABLED", "false").lower() == "true"
            else []
        )
        self._nomination_cursor = UUID(due[-1]) if due else None
        for job_id in due:
            try:
                # get_job's public projection does not carry the native idle
                # revision/episode columns. Read the source row for nomination;
                # admit_release still performs the authoritative locked check.
                job = await self.db.fetchrow(
                    "SELECT workspace_idle_episode,workspace_idle_revision "
                    "FROM jobs WHERE id=$1",
                    UUID(job_id),
                )
                if job is None:
                    _refused("job", job_id, "owner_missing")
                    continue
                episode = read_episode(
                    _episode_document(job["workspace_idle_episode"]),
                    revision=job["workspace_idle_revision"],
                )
                if episode is None:
                    _refused("job", job_id, "not_human_wait")
                    continue
                identity = await self.provisioner.capture_vm_teardown_identity(job_id)
                attestation = await self.provisioner.attest_workspace_runtime(job_id)
                exact = {
                    "generation": identity.provision_generation,
                    "vm_uid": identity.vm_uid,
                    "vmi_uid": attestation.vmi_uid,
                    "launcher_uid": attestation.launcher_pod_uid,
                    "pvc_uid": identity.rootdisk_pvc_uid,
                }
                if (
                    identity.provision_generation != attestation.workspace_generation
                    or identity.vm_uid != attestation.vm_uid
                    or identity.rootdisk_pvc_uid != attestation.rootdisk_pvc_uid
                    or not all(exact.values())
                ):
                    _refused("job", job_id, "capture_identity_changed")
                    continue
                if risk := await self._disk_risk(job_id, identity):
                    _refused("job", job_id, risk)
                    continue
                if await self.store.admit_release(
                    job_id,
                    episode_id=episode.episode_id,
                    revision=episode.revision,
                    identity=exact,
                ):
                    admitted += 1
            except Exception:
                logger.exception("VM idle admission held for job %s", job_id)
        if self.thread_retirement is not None:
            due_threads = await self.store.due_thread_ids(
                limit=limit,
                after_id=self._thread_nomination_cursor,
            )
            self._thread_nomination_cursor = (
                UUID(due_threads[-1]) if due_threads else None
            )
            for thread_id in due_threads:
                try:
                    thread = await self.db.get_thread(thread_id)
                    if not isinstance(thread, dict):
                        _refused("thread", thread_id, "owner_missing")
                        continue
                    episode = read_episode(
                        _episode_document(thread.get("workspace_idle_episode")),
                        revision=thread.get("workspace_idle_revision"),
                    )
                    if episode is None or episode.wait_kind != "natural_pause":
                        _refused("thread", thread_id, "not_human_wait")
                        continue
                    identity = await self.provisioner.capture_vm_teardown_identity(
                        thread_id,
                        entity_type="thread",
                    )
                    attestation = await self.provisioner.attest_workspace_runtime(
                        thread_id,
                        entity_type="thread",
                    )
                    exact = {
                        "generation": identity.provision_generation,
                        "vm_uid": identity.vm_uid,
                        "vmi_uid": attestation.vmi_uid,
                        "launcher_uid": attestation.launcher_pod_uid,
                        "pvc_uid": identity.rootdisk_pvc_uid,
                    }
                    if (
                        identity.provision_generation
                        != attestation.workspace_generation
                        or identity.vm_uid != attestation.vm_uid
                        or identity.rootdisk_pvc_uid != attestation.rootdisk_pvc_uid
                        or not all(exact.values())
                    ):
                        _refused("thread", thread_id, "capture_identity_changed")
                        continue
                    if risk := await self._disk_risk(thread_id, identity):
                        _refused("thread", thread_id, risk)
                        continue
                    if await self.thread_retirement.thread_turn_in_flight(thread):
                        _refused("thread", thread_id, "turn_in_flight")
                        continue
                    if await self.store.admit_thread_release(
                        thread_id,
                        episode_id=episode.episode_id,
                        revision=episode.revision,
                        identity=exact,
                        turn_quiescent=True,
                    ):
                        admitted += 1
                except Exception:
                    logger.exception("VM idle admission held for thread %s", thread_id)
        return admitted

    async def reconcile_once(self, *, limit: int = 16) -> int:
        """Advance only bounded due operations; every remote effect is outside locks."""
        await self.nominate(limit=limit)
        advanced = 0
        pending = await self.store.pending_operations(
            limit=limit,
            after_id=self._operation_cursor,
        )
        self._operation_cursor = pending[-1]["id"] if pending else None
        for candidate in pending:
            operation = await self.store.claim(
                str(candidate["id"]), claimant=self.claimant, seconds=30
            )
            if operation is None:
                continue
            async with _renewing(self.store, operation) as current:
                try:
                    if operation["phase"] in {"releasing", "release_held"}:
                        if await asyncio.wait_for(
                            self._release(operation, current=current), timeout=300
                        ):
                            advanced += 1
                    elif (
                        _release_kind(operation) == "pinned_thread"
                        and operation["phase"]
                        in {
                            "suspended",
                            "waking",
                            "wake_held",
                        }
                        and operation["thread_terminal_intent_at"] is not None
                    ):
                        if await asyncio.wait_for(
                            self._finish_thread_terminal(
                                operation,
                                current=current,
                            ),
                            timeout=300,
                        ):
                            advanced += 1
                    elif operation["phase"] in {"suspended", "waking", "wake_held"}:
                        if await asyncio.wait_for(
                            self._wake(operation, current=current), timeout=300
                        ):
                            advanced += 1
                except Exception:
                    logger.exception("VM idle operation %s held", operation["id"])
                    await self.store.hold(
                        str(operation["id"]),
                        token=operation["claim_token"],
                        claimant=self.claimant,
                        reason="effect_unavailable",
                    )
        if self.thread_prepare is not None:
            continuations = await self.store.pending_access_continuations(
                limit=min(limit, 4),
                after_id=self._continuation_cursor,
            )
            self._continuation_cursor = (
                continuations[-1]["operation_id"] if continuations else None
            )
            for continuation in continuations:
                operation_id = str(continuation["operation_id"])
                try:
                    if await asyncio.wait_for(
                        self.thread_prepare(
                            str(continuation["thread_id"]),
                            operation_id,
                        ),
                        timeout=300,
                    ) and await self.store.complete_access_continuation(
                        operation_id,
                    ):
                        advanced += 1
                except Exception:
                    logger.exception(
                        "Pinned access execution continuation %s held",
                        operation_id,
                    )
        # Publication is replayable and less urgent than stopping compute.
        # A failing forge gets a short bounded attempt after physical work;
        # release the claim so later rows cannot be starved by one outage.
        if self.terminal_publication_handler is not None:
            for operation_id in await self.store.pending_terminal_publications(
                limit=min(limit, 4),
            ):
                operation = await self.store.claim_terminal_publication(
                    operation_id,
                    claimant=self.claimant,
                )
                if operation is None:
                    continue
                try:
                    await asyncio.wait_for(
                        self.terminal_publication_handler(operation),
                        timeout=10,
                    )
                    if await self.store.mark_terminal_published(
                        operation_id,
                        token=operation["claim_token"],
                        claimant=self.claimant,
                    ):
                        advanced += 1
                except Exception:
                    logger.exception(
                        "Terminal review publication held for %s", operation_id
                    )
                    await self.store.defer_terminal_publication(
                        operation_id,
                        token=operation["claim_token"],
                        claimant=self.claimant,
                    )
                finally:
                    await self.store.release_claim(
                        operation_id,
                        token=operation["claim_token"],
                        claimant=self.claimant,
                    )
        return advanced

    async def _stop_pinned_agent(
        self,
        operation: Mapping[str, Any],
        *,
        current: Any,
    ) -> bool:
        """Stop only the captured agent Pod, then append its Job-specific proof."""
        actor = self.agent_provisioner
        if actor is None or not actor.is_available or not current():
            return False
        fresh = await self.store.get_operation(str(operation["id"]))
        if (
            fresh is None
            or fresh["claim_token"] != operation["claim_token"]
            or fresh["claimed_by"] != self.claimant
            or fresh["phase"] not in {"releasing", "release_held"}
        ):
            return False
        if fresh["pinned_stop_verified_at"] is not None:
            return await self.store.pinned_stop_valid(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
            )
        agent = await self.db.fetchrow(
            "SELECT id,hostname,pod_uid,pod_ip,pod_port,current_job_id,metadata "
            "FROM agents WHERE id=$1",
            operation["pinned_agent_id"],
        )
        job = await self.db.fetchrow(
            "SELECT status,assigned_agent_id,context FROM jobs WHERE id=$1",
            operation["owner_id"],
        )
        terminal_detached = bool(
            job is not None
            and job["status"] in _TERMINAL_JOB
            and job["assigned_agent_id"] is None
        )
        if (
            agent is None
            or job is None
            or (
                job["assigned_agent_id"] != operation["pinned_agent_id"]
                and not terminal_detached
            )
            or _object(job["context"]).get("_workspace_dispatch_authority")
            != _object(operation["pinned_original_dispatch_marker"])
            or agent["hostname"] != operation["pinned_agent_pod_name"]
            or agent["pod_uid"] != operation["pinned_agent_pod_uid"]
            or _object(agent["metadata"]).get("dispatch_process_generation")
            != operation["pinned_process_generation"]
            or agent["current_job_id"] not in {None, operation["owner_id"]}
        ):
            return False
        name = operation["pinned_agent_pod_name"]
        uid = operation["pinned_agent_pod_uid"]
        namespace = operation["pinned_agent_pod_namespace"]
        try:
            state, pod = await actor.observe_agent_pod_exact(
                name,
                expected_pod_uid=uid,
                namespace=namespace,
            )
        except Exception:
            return False
        if state not in {"exact_live", "exact_terminal", "exact_absent", "replacement"}:
            return False
        if state == "exact_terminal" and not pod_containers_are_terminal(pod):
            return False
        # A 200 is cooperative quiescence only, never physical stop. A lost
        # response or timeout does not change the immutable Pod target.
        if state == "exact_live" and agent["current_job_id"] == operation["owner_id"]:
            ip, port = agent["pod_ip"], agent["pod_port"]
            if (
                ip
                and port
                and await actor.attest_pinned_job_recipient(
                    name,
                    expected_pod_uid=uid,
                    expected_pod_ip=ip,
                )
            ):
                recipient = PinnedJobRecipient(
                    expected_agent_id=str(agent["id"]),
                    expected_pod_uid=uid,
                    expected_process_generation=operation["pinned_process_generation"],
                    expected_job_id=str(operation["owner_id"]),
                )
                try:
                    async with httpx.AsyncClient(timeout=125.0) as client:
                        await client.post(
                            f"http://{ip}:{port}/job/pause",
                            json={"recipient": recipient.model_dump(mode="json")},
                        )
                except Exception:
                    pass
        if not current():
            return False
        if state == "exact_live":
            if not await actor.delete_agent_pod_exact(
                name,
                expected_pod_uid=uid,
                namespace=namespace,
            ):
                return False
        terminal_seen = fresh["pinned_terminal_observed_at"] is not None
        for _ in range(8):
            if not current():
                return False
            try:
                state, pod = await actor.observe_agent_pod_exact(
                    name,
                    expected_pod_uid=uid,
                    namespace=namespace,
                )
            except Exception:
                return False
            if state == "exact_terminal":
                if not pod_containers_are_terminal(pod):
                    return False
                if not await self.store.record_pinned_terminal(
                    operation,
                    claimant=self.claimant,
                ):
                    return False
                terminal_seen = True
                break
            if state in {"exact_absent", "replacement"}:
                break
            await asyncio.sleep(0.25)
        if not terminal_seen:
            return False
        if (
            state == "exact_terminal"
            and not await actor.release_agent_pod_finalizer_exact(
                name,
                expected_pod_uid=uid,
                namespace=namespace,
                terminal_required=True,
            )
        ):
            return False
        for _ in range(8):
            if not current():
                return False
            try:
                state, _ = await actor.observe_agent_pod_exact(
                    name,
                    expected_pod_uid=uid,
                    namespace=namespace,
                )
            except Exception:
                return False
            if state in {"exact_absent", "replacement"}:
                return await self.store.record_pinned_stop(
                    operation,
                    claimant=self.claimant,
                    absence=state,
                )
            await asyncio.sleep(0.25)
        return False

    async def _release(self, operation: Mapping[str, Any], *, current: Any) -> bool:
        if _release_kind(operation) == "pinned_thread":
            return await self._release_thread(operation, current=current)
        if _release_kind(operation) == "pinned_job":
            if risk := await self._release_risk(operation):
                return await self._held_for_disk(operation, risk)
            if not await self._stop_pinned_agent(operation, current=current):
                await self.store.hold(
                    str(operation["id"]),
                    token=operation["claim_token"],
                    claimant=self.claimant,
                    reason="pinned_agent_stop_unproven",
                )
                return False
            if not await self.store.pinned_stop_valid(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
            ):
                await self.store.hold(
                    str(operation["id"]),
                    token=operation["claim_token"],
                    claimant=self.claimant,
                    reason="pinned_agent_stop_receipt_changed",
                )
                return False
        owner_id = str(operation["owner_id"])
        identity = await self.provisioner.capture_vm_teardown_identity(owner_id)
        if (
            not isinstance(identity, VMTeardownIdentity)
            or identity.provision_generation != str(operation["provision_generation"])
            or identity.vm_uid != str(operation["vm_uid"])
            or identity.rootdisk_pvc_uid != str(operation["pvc_uid"])
        ):
            await self.store.hold(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
                reason="capture_identity_changed",
            )
            return False
        # The next step stops the guest's processes and deletes the VM.
        if risk := await self._release_risk(operation):
            return await self._held_for_disk(operation, risk)
        permit = await acquire_vm_cleanup_permit(
            self.recovery_store,
            owner_kind="job",
            owner_id=owner_id,
            identity=identity,
            source="vm_idle_release",
            purge_disk=False,
        )
        if not permit.allowed:
            await self.store.hold(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
                reason="cleanup_authority_held",
            )
            return False
        disposition = completed_cleanup_outcome(permit)
        if disposition is None:
            result = await self.provisioner.release_vm_captured(
                owner_id,
                identity,
                purge_disk=False,
                capture_snapshot=False,
                entity_type="job",
                # The guest did not answer in an earlier pass.
                stop_without_guest=(
                    operation["phase"] == "release_held"
                    and operation["reason"] == "process_zero_unproven"
                ),
                **vm_cleanup_kwargs(permit),
            )
            disposition = result.disposition
            if disposition in {"completed", "identity_superseded"}:
                await complete_vm_cleanup_permit(
                    self.recovery_store, permit, outcome=disposition
                )
        if disposition != "completed" or not current():
            await self.store.hold(
                str(operation["id"]),
                token=operation["claim_token"],
                claimant=self.claimant,
                reason=str(disposition),
            )
            return False
        evidence = await self.provisioner.attest_vm_idle_stop(operation)
        if evidence is None or not current():
            return await self._still_stopping(operation)
        if await self.store.complete_release(str(operation["id"]), evidence=evidence):
            return True
        return await self._held(operation, "release_not_accepted")

    async def _still_stopping(self, operation: Mapping[str, Any]) -> bool:
        return await self._held(
            operation,
            "physical_stop_unproven",
            attention=False,
            waits_since=operation["admitted_at"],
        )

    async def _release_thread(
        self,
        operation: Mapping[str, Any],
        *,
        current: Any,
    ) -> bool:
        """Replay the exact existing soft-retirement funnel before VM stop proof."""
        if self.thread_retirement is None:
            return await self._held(operation, "session_retirement_unavailable")
        if not current():
            return await self._held(operation, "claim_lost", attention=False)
        owner_id = str(operation["owner_id"])
        thread = await self.db.get_thread(owner_id)
        if not isinstance(thread, dict):
            return await self._held(operation, "owner_missing")
        if thread.get("status") != "suspended":
            if (
                str(thread.get("runtime_generation"))
                != str(operation["thread_runtime_generation"])
                or str(thread.get("runtime_retirement_token"))
                != str(operation["thread_retirement_token"])
                or thread.get("runtime_retirement_authorized_at") is None
            ):
                return await self._held(operation, "owner_changed")
            # Before the first stop. The actuator asks again before the VM's.
            if risk := await self._release_risk(operation):
                return await self._held_for_disk(operation, risk)
            context = _object(thread.get("runtime_retirement_context"))

            async def _settle(current_thread: dict[str, Any]) -> bool:
                result = await self.thread_retirement.end_thread_flow(
                    owner_id,
                    current_thread,
                    permanent=False,
                    force=False,
                    settle_status="suspended",
                    require_physical_agent_stop=True,
                    expected_runtime_generation=str(
                        operation["thread_runtime_generation"]
                    ),
                    expected_agent_id=str(context.get("agent_id") or ""),
                    expected_attach_token=str(
                        context.get("runtime_attach_token") or ""
                    ),
                )
                return result.get("status") == "suspended"

            if not await _settle(thread):
                # The funnel waits for process zero of the captured runtime.
                # A VM Session's agent never proves that itself (VM process
                # zero belongs to the orchestrator actuator), and it hands
                # only an End to that actuator, so a suspend would wait for
                # ever. Drive the same exact actuator here: stop the captured
                # agent Pod, stop the VM on its kept disk under the idle
                # cleanup permit, and record the orchestrator's zero proof.
                if not current():
                    return await self._held(operation, "claim_lost", attention=False)
                pinned = self.thread_retirement.dependencies.pinned_retirement
                if not await pinned.recover_captured_process_zero(
                    {
                        "generation": str(operation["thread_runtime_generation"]),
                        "token": str(operation["thread_retirement_token"]),
                        "permanent": False,
                        "context": context,
                    }
                ):
                    return await self._held(operation, "process_zero_unproven")
                if not current():
                    return await self._held(operation, "claim_lost", attention=False)
                thread = await self.db.get_thread(owner_id)
                if not isinstance(thread, dict):
                    return await self._held(operation, "owner_missing")
                if thread.get("status") != "suspended" and not await _settle(thread):
                    return await self._held(operation, "retirement_unsettled")
        if not current():
            return await self._held(operation, "claim_lost", attention=False)
        if operation["thread_agent_stop_verified_at"] is None:
            pod = _object(operation["thread_agent_pod_identity"])
            if (
                not all(
                    pod.get(key)
                    for key in (
                        "pod_name",
                        "pod_uid",
                        "namespace",
                    )
                )
                or pod.get("protection_protocol") != "finalizer_v1"
            ):
                return await self._held(operation, "agent_pod_unprotected")
            # A crash after the retirement funnel settled but before this
            # receipt may be replayed from the immutable captured Pod tuple.
            # The exact-UID helper is idempotent and refuses a live unknown.
            pinned = self.thread_retirement.dependencies.pinned_retirement
            await pinned.stop_captured_retirement_agent(
                {"context": {"agent_pod": pod}},
            )
            if not current():
                return await self._held(operation, "claim_lost", attention=False)
            observed = await pinned.wait_for_captured_agent_pod_retired(
                pod["pod_name"],
                pod["pod_uid"],
                namespace=pod["namespace"],
                allowed={"exact_absent", "replacement"},
            )
            if observed not in {"exact_absent", "replacement"}:
                return await self._held(operation, "pinned_agent_stop_unproven")
            if not await self.store.record_thread_agent_stop(
                str(operation["id"]),
                evidence={
                    "version": 1,
                    "pod": pod,
                    "disposition": observed,
                    "retirement_token": str(operation["thread_retirement_token"]),
                    "controller_authenticated": True,
                },
            ):
                return await self._held(operation, "pinned_agent_stop_receipt_changed")
        evidence = await self.provisioner.attest_vm_idle_stop(operation)
        if evidence is None or not current():
            return await self._still_stopping(operation)
        if await self.store.complete_release(str(operation["id"]), evidence=evidence):
            return True
        return await self._held(operation, "release_not_accepted")

    async def _wake_thread(
        self,
        operation: Mapping[str, Any],
        *,
        current: Any,
    ) -> bool:
        owner_id = str(operation["owner_id"])
        operation_id = str(operation["id"])
        if operation["thread_terminal_intent_at"] is not None:
            return await self._held(operation, "owner_ended", attention=False)
        if not current():
            return await self._held(operation, "claim_lost", attention=False)
        if operation["phase"] == "suspended":
            if not operation["wake_requested"]:
                return await self._held(operation, "wake_not_requested")
            requested = await self.store.request_thread_wake(
                owner_id,
                execution_requested=bool(operation["wake_execution_requested"]),
            )
            if requested is None:
                return await self._held(operation, "wake_source_changed")
            operation = requested
        if operation["wake_generation"] is None or operation["wake_id"] is None:
            return await self._held(operation, "wake_identity_missing")
        if operation["wake_ready_at"] is not None:
            if not operation["wake_execution_requested"]:
                return await self._finish_thread_wake(operation)
            fresh = await self.db.get_thread(owner_id)
            if not isinstance(fresh, dict):
                return await self._held(operation, "owner_missing")
            if fresh.get("status") == "suspended":
                await self.store.finish_thread_wake(operation_id)
                fresh = await self.db.get_thread(owner_id)
            if isinstance(fresh, dict) and fresh.get("status") in {
                "active",
                "awaiting_user",
            }:
                # The ordinary prepare already opened the fresh runtime; close
                # the wake on its exact fresh-agent proof.
                return await self._finish_thread_wake(operation)
            if not isinstance(fresh, dict) or fresh.get("status") != "created":
                return await self._held(operation, "owner_changed")
            # The first finalization CAS opens the fresh runtime only after
            # exact Ready. Keep the wake open until the existing prepare path
            # has produced an authoritative new agent and route. A crash here
            # replays the same fixed wake rather than stranding `created`.
            if self.thread_prepare is None:
                return await self._held(operation, "session_prepare_unavailable")
            if not current():
                return await self._held(operation, "claim_lost", attention=False)
            if not await self.thread_prepare(owner_id, operation_id):
                return await self._held(
                    operation,
                    "fresh_agent_prepare_pending",
                    attention=False,
                    waits_since=operation["wake_ready_at"],
                )
            if not current():
                return await self._held(operation, "claim_lost", attention=False)
            return await self._finish_thread_wake(operation)
        progress = await self.store.wake_progress(operation)
        thread = await self.db.get_thread(owner_id)
        if not isinstance(thread, dict):
            return await self._held(operation, "owner_missing")
        if thread.get("status") != "suspended":
            return await self._held(operation, "owner_changed")
        vm = _object(_object(thread.get("metadata")).get("vm"))
        generation = str(operation["wake_generation"])
        if vm.get("provision_generation") == generation:
            if vm.get("status") != "ready":
                return await self._wait_for_thread_vm(operation, progress)
            attested = await self.provisioner.attest_workspace_runtime(
                owner_id,
                entity_type="thread",
            )
            if (
                attested.workspace_generation != generation
                or attested.vm_uid != vm.get("vm_uid")
                or attested.vmi_uid != vm.get("vmi_uid")
                or attested.launcher_pod_uid != vm.get("active_pod_uid")
                or attested.rootdisk_pvc_uid != str(operation["pvc_uid"])
            ):
                return await self._held(operation, "wake_identity_changed")
            if not current():
                return await self._held(operation, "claim_lost", attention=False)
            if await self.store.mark_thread_wake_ready(
                operation_id,
                generation=generation,
                vm_uid=attested.vm_uid,
                vmi_uid=attested.vmi_uid,
                launcher_uid=attested.launcher_pod_uid,
                pvc_uid=attested.rootdisk_pvc_uid,
            ):
                return True
            return await self._held(operation, "wake_not_accepted")
        if (
            vm.get("status") != "suspended"
            or vm.get("rootdisk") != "kept"
            or vm.get("provision_generation") != str(operation["provision_generation"])
            or vm.get("rootdisk_pvc_uid") != str(operation["pvc_uid"])
            or operation["stop_verified_at"] is None
        ):
            return await self._held(operation, "wake_source_changed")
        if self.thread_workspace_suspension is None:
            return await self._held(operation, "session_restore_unavailable")
        # Restore uses the existing VM create path with the operation's fixed
        # generation/request. Its DB CAS runs before controller I/O; a lost
        # response waits on that one generation instead of issuing another.
        if await self.thread_workspace_suspension.restore_thread_workspace(
            owner_id,
            wake_operation_id=operation_id,
        ):
            return True
        progress = await self.store.wake_progress(operation)
        if progress.state == "no_vm" and progress.reason is None:
            thread = await self.db.get_thread(owner_id) or {}
            refused = why_session_has_no_vm(
                _object(_object(thread.get("metadata")).get("vm"))
            )
            if refused is not None:
                return await self._start_refused(operation, refused)
            return await self._held(operation, "wake_creation_refused")
        return await self._wait_for_thread_vm(operation, progress)

    async def _finish_thread_wake(self, operation: Mapping[str, Any]) -> bool:
        if await self.store.finish_thread_wake(str(operation["id"])):
            return True
        return await self._not_finished(operation)

    async def _not_finished(self, operation: Mapping[str, Any]) -> bool:
        return await self._held(
            operation,
            "wake_not_finished",
            attention=False,
            waits_since=operation["wake_ready_at"],
        )

    async def _start_refused(self, operation: Mapping[str, Any], reason: str) -> bool:
        """The creation of this wake's VM was refused before it began."""
        if reason in _FINAL_REFUSALS:
            return await self._held(operation, _FINAL_REFUSALS[reason], seconds=900)
        # Any other can end at any moment, for example with a clean-up.
        passing = reason in _PASSING_REFUSALS
        return await self._held(
            operation,
            reason,
            seconds=_next_pause(operation, reason),
            attention=not passing,
            waits_since=self._waits_since(operation, reason) if passing else None,
        )

    async def _creation_stopped(
        self, operation: Mapping[str, Any], progress: WakeProgress
    ) -> bool:
        """The creation of this wake's VM stopped before a VM was made."""
        try:
            if progress.state == "no_controller":
                # An outage ends by itself, and then so does this wait. When the
                # wake already had this trouble it is worth a look, said once.
                known = (str(operation["wake_request_id"]), _CONTROLLER_UNAVAILABLE)
                if operation["reason"] == START_TIMED_OUT and known not in self._waits:
                    self._waits_since(operation, _CONTROLLER_UNAVAILABLE)
                    _log_held(
                        "waking",
                        operation["owner_kind"],
                        operation["owner_id"],
                        _CONTROLLER_UNAVAILABLE,
                        known=False,
                    )
                await self.store.ask_for_vm_again(
                    operation, reasons=[_CONTROLLER_UNAVAILABLE]
                )
                return await self._held(operation, START_TIMED_OUT, attention=False)
            # Asking for the workspace tries again: a wish that came after it
            # was given up does so, once.
            if (
                progress.reason in _TRIED_AGAIN
                and operation["reason"] == progress.reason
                and operation["phase"] == "wake_held"
                and operation["wake_requested"]
                and await self.store.ask_for_vm_again(
                    operation, reasons=_ASKED_AGAIN_BY_A_PERSON
                )
            ):
                return await self._held(operation, VM_START_PENDING, attention=False)
        except VMCreationRetryConflict as exc:
            return await self._start_refused(operation, exc.reason)
        return await self._held(
            operation, progress.reason or RESTORE_FAILED, seconds=900
        )

    async def _wait_for_thread_vm(
        self, operation: Mapping[str, Any], progress: WakeProgress
    ) -> bool:
        """Look again later; only an End may give a Session's VM back.

        So a VM that is too slow is neither replaced nor counted: it is looked
        at less and less often, but at its deadline, and one that gets ready
        late is still taken.
        """
        if progress.state in {"blocked", "no_controller"}:
            return await self._creation_stopped(operation, progress)
        if progress.state == "waiting_for_machine":
            return await self._held(operation, NO_FREE_MACHINE, attention=False)
        pause = _next_pause(operation) if progress.vm_made_at else _FIRST_PAUSE_SECONDS
        if progress.seconds_left is not None:
            pause = min(pause, max(progress.seconds_left, 5))
        return await self._held(
            operation,
            progress.reason or VM_START_PENDING,
            seconds=pause,
            attention=progress.state == "overdue",
        )

    async def _finish_thread_terminal(
        self,
        operation: Mapping[str, Any],
        *,
        current: Any,
    ) -> bool:
        if self.thread_retirement is None or not current():
            return False
        owner_id = str(operation["owner_id"])
        thread = await self.db.get_thread(owner_id)
        if isinstance(thread, dict):
            if thread.get("status") not in {"suspended", "created"}:
                return False
            source = await self.db.reserve_pinned_thread_idle_terminal_end(
                owner_id,
            )
            if source != "ready_for_destructive_retirement":
                return False
            vm = _object(_object(thread.get("metadata")).get("vm"))
            permanent_replay = bool(
                thread.get("runtime_retirement_token") is not None
                and thread.get("runtime_retirement_permanent") is True
                and thread.get("runtime_retirement_authorized_at") is not None
            )
            if not permanent_replay and vm.get("provision_generation") == str(
                operation["wake_generation"]
            ):
                attested = await self.provisioner.attest_workspace_runtime(
                    owner_id,
                    entity_type="thread",
                )
                if (
                    not current()
                    or attested.workspace_generation
                    != str(operation["wake_generation"])
                    or attested.vm_uid != vm.get("vm_uid")
                    or attested.vmi_uid != vm.get("vmi_uid")
                    or attested.launcher_pod_uid != vm.get("active_pod_uid")
                    or attested.rootdisk_pvc_uid != str(operation["pvc_uid"])
                ):
                    return False
            result = await self.thread_retirement.end_thread_flow(
                owner_id,
                thread,
                permanent=True,
                force=False,
                # The Delete has asked, and began then.
                abandon_uploads=True,
                settle_status="ended",
            )
            if result.get("status") != "deleted" or not current():
                return False
        return await self.store.close_thread_terminal_after_delete(
            str(operation["id"]),
        )

    async def _wake(self, operation: Mapping[str, Any], *, current: Any) -> bool:
        if _release_kind(operation) == "pinned_thread":
            return await self._wake_thread(operation, current=current)
        operation_id = str(operation["id"])
        owner_id = str(operation["owner_id"])
        state = await self.store.close_ended_job(owner_id)
        if state == "closed":
            return True
        if state == "waking":
            return await self._end_wake(operation, current=current)
        if await self.store.get_open_for_owner(owner_id) is None:
            # Its VM is up, and ends like that of any other Job.
            return True
        if operation["phase"] == "suspended":
            if not operation["wake_requested"]:
                # Asleep after its last start: the reason of that stays.
                return await self._held(
                    operation, operation["reason"] or "wake_not_requested"
                )
            requested = await self.store.request_wake(
                owner_id,
                execution_requested=operation["wake_execution_requested"],
            )
            if requested is None:
                return await self._held(operation, "wake_source_changed")
            operation = requested
        if operation["wake_id"] is None or operation["wake_generation"] is None:
            return await self._held(operation, "wake_identity_missing")
        if operation["wake_ready_at"] is not None:
            if await self.store.finish_wake(operation_id):
                return True
            # finish_wake stores the reason itself when an approval changed.
            stored = await self.store.get_operation(operation_id)
            if stored and stored["reason"] == "phase_approval_source_changed":
                return await self._held(operation, "phase_approval_source_changed")
            return await self._not_finished(operation)

        # Read before the VM record, so what is late by it is late for sure.
        progress = await self.store.wake_progress(operation)
        job = await self.db.get_job(owner_id)
        vm = _object(_object(job.get("context") if job else None).get("vm"))
        generation = str(operation["wake_generation"])
        if vm.get("provision_generation") == generation:
            if vm.get("status") != "ready":
                if progress.state == "overdue":
                    return await self._give_back(
                        operation, job, vm, progress, current=current
                    )
                if progress.state in {"blocked", "no_controller"}:
                    return await self._creation_stopped(operation, progress)
                # The existing durable creation retry and readiness prober own
                # boot/replay; this adapter never issues another start request.
                return await self._held(
                    operation, progress.reason or VM_START_PENDING, attention=False
                )
            attested = await self.provisioner.attest_workspace_runtime(owner_id)
            if (
                attested.workspace_generation != generation
                or attested.vm_uid != vm.get("vm_uid")
                or attested.vmi_uid != vm.get("vmi_uid")
                or attested.launcher_pod_uid != vm.get("active_pod_uid")
                or attested.rootdisk_pvc_uid != str(operation["pvc_uid"])
            ):
                return await self._held(operation, "wake_identity_changed")
            if not current():
                return await self._held(operation, "claim_lost", attention=False)
            if await self.store.mark_wake_ready(
                operation_id,
                generation=generation,
                vm_uid=attested.vm_uid,
                vmi_uid=attested.vmi_uid,
                launcher_uid=attested.launcher_pod_uid,
                pvc_uid=attested.rootdisk_pvc_uid,
            ):
                return True
            return await self._held(operation, "wake_not_accepted")

        if (
            vm.get("status") != "suspended"
            or vm.get("provision_generation") != str(operation["provision_generation"])
            or vm.get("rootdisk_pvc_uid") != str(operation["pvc_uid"])
            or operation["stop_verified_at"] is None
        ):
            return await self._held(operation, "wake_source_changed")
        if not current():
            return await self._held(operation, "claim_lost", attention=False)
        # The typed idle wake publishes only its exact durable preflight.
        # Resource admission belongs to the resulting immutable retry source;
        # retry and controller gates prove its grant before any physical start.
        try:
            if await self.provisioner.create_vm(owner_id, idle_wake_id=operation_id):
                return True
        except VMCreationRetryConflict as exc:
            return await self._start_refused(operation, exc.reason)
        return await self._held(operation, "wake_creation_refused")

    async def _end_wake(self, operation: Mapping[str, Any], *, current: Any) -> bool:
        """The Job ended while its VM was being started: that start goes back.

        Without a VM the creation is withdrawn, and the creation service settles
        it. A VM that was made is given back at once. Its disk is kept.
        """
        owner_id = str(operation["owner_id"])
        progress = await self.store.wake_progress(operation)
        job = await self.db.get_job(owner_id) or {}
        vm = _object(_object(job.get("context")).get("vm"))
        if vm.get("provision_generation") == str(operation["wake_generation"]) and (
            vm.get("vm_uid") is not None
        ):
            return await self._give_back(operation, job, vm, progress, current=current)
        # Cancel and approval ask for this themselves. A failure does not.
        generation = operation["wake_generation"]
        await self.db.execute(
            "SELECT request_vm_creation_retry_cancel($1,$2)",
            operation["owner_id"],
            None if generation is None else str(generation),
        )
        return await self._held(operation, OWNER_ENDED, seconds=15, attention=False)

    async def _give_back(
        self,
        operation: Mapping[str, Any],
        job: Mapping[str, Any],
        vm: Mapping[str, Any],
        progress: WakeProgress,
        *,
        current: Any,
    ) -> bool:
        """Give a VM back that did not get ready in time, and start another.

        The machine is stopped by the ordinary recycle, which keeps the disk.
        That can take several passes; the Job returns to sleep, and the start
        counts, only when it is done. A process that dies in between finds the
        deleted VM and goes on from there. That of a Job that has ended goes at
        once, also one without a running machine, and there is no other start.
        """
        owner_id = str(operation["owner_id"])
        ended = job.get("status") in _TERMINAL_JOB
        if not current():
            return await self._held(operation, "claim_lost", attention=False)
        waiting = partial(
            self._held,
            operation,
            OWNER_ENDED if ended else START_TIMED_OUT,
            attention=False,
        )
        cleaning = vm.get("retirement_cleanup_pending") is True
        if vm.get("status") != "deleted" or cleaning:
            if not cleaning:
                if not progress.bound and not ended:
                    # It has no running machine. Its charge could not be closed
                    # and a mark would only throw a late Ready away.
                    return await self._held(
                        operation, START_TIMED_OUT, seconds=_next_pause(operation)
                    )
                # One winner: from here on the VM cannot get ready any more,
                # and one that is ready by now is not given back.
                if not await self.db.merge_vm_context_if_provision_generation(
                    owner_id,
                    vm["provision_generation"],
                    {"retirement_cleanup_pending": True},
                    require_status_not_ready=True,
                ):
                    return await waiting()
            elif time.time() < float(vm.get("retirement_retry_after") or 0):
                return await waiting()
            disposition = await recycle_provisioning_vm(
                owner_id,
                dict(vm),
                db=self.db,
                provisioner=self.provisioner,
                recovery_store=self.recovery_store,
                now=time.time(),
            )
            if disposition == "identity_superseded":
                return await self._held(operation, "wake_identity_changed")
            if disposition != "completed":
                return await waiting()
        if await self.store.close_ended_job(owner_id) == "closed":
            return True
        again = operation["wake_attempt"] + 1 < container_restore_max_attempts()
        async with self.db.acquire() as conn, conn.transaction():
            returned = await self.store.return_to_sleep_on_conn(
                conn,
                operation,
                try_again=again,
                reason=START_TIMED_OUT if again else START_FAILED,
            )
        return returned or await self._held(operation, "wake_source_changed")
