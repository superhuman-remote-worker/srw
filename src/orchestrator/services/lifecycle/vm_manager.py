"""VMInstanceManager — Phase 3 stateful manager for VM workspaces.

Wraps ``VMProvisioner`` (4-backend internal dispatch:
NATS / HTTP / direct KubeVirt / Docker pool), the snapshot service,
and the suspension service. Surfaces VMs to the unified lifecycle
reconciler so drift detection, crash recovery, and snapshot-before-
delete work the same way they do for agents and workspaces.

Unlike pods, VMs aren't enumerated via a K8s label selector — each
backend has its own listing convention, and the orchestrator already
keys VMs by job/thread id via ``jobs.context.vm`` and
``threads.metadata.vm`` JSONB. The manager iterates those rows
instead. The 4-backend dispatch stays inside ``VMProvisioner``; from
the lifecycle reconciler's perspective there is one VM kind.

Phase 3 scope: drift detection + crash recovery via the existing
``vm.status`` field. Deeper health probes (NATS daemon ping, HTTP
controller health endpoint) are a follow-up — they require new
provisioner methods, not new lifecycle scaffolding.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import socket
import time
import uuid
from collections.abc import Mapping
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, AsyncIterator
from uuid import UUID

from orchestrator.services.completion_lifecycle import (
    CompletionLifecycleOwnership,
    LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS,
    LifecycleActionPermit,
    LifecycleRouteDecision,
)
from orchestrator.services.blocking_effect import joined_blocking_call
from orchestrator.services.job_vm_final_save import (
    OTHER_WRITERS_SQL,
    SAVE_CONFIRMED,
    SAVE_UNCONFIRMED,
    claim_digest,
    failed_save,
    failed_waiting_save,
    failed_whole_save,
    goes_with_a_found_disk,
    job_disk_decision,
    save_is_there,
    save_job_vm,
    save_retry_at,
    save_tries,
    save_under_way,
    take_back_impossible_keep,
    unsaved_reported,
    unsaved_was_reported,
    waiting_save_state,
)
from orchestrator.services.job_delete_check import as_object, vm_records
from orchestrator.services.ssh_helpers import orchestrator_can_reach
from orchestrator.services.vm_provisioner import (
    VMTeardownIdentity,
    VMTeardownResult,
    vm_persistent_rootdisk_enabled,
)
from orchestrator.services.vm_provisioning_cleanup import (
    DISK_STAYS_KEY,
    GUEST_SILENCE_KEY,
    NOT_ASKED_KEY,
    names_its_vm,
    note_that_a_disk_stays,
    take_over_unnamed_recycle,
)
from orchestrator.services.vm_rootdisk_use import was_only_found
from orchestrator.services.vm_workspace_recovery_store import (
    CANCELLED_AGENT_WORKS_SQL,
    KEEPS_THAT_DELETE_ACCEPTS,
    RETIRING_VM_STATUSES,
    VM_RECYCLE_SOURCES,
    VMWorkspaceRecoveryStore,
    WorkspaceRecoveryControlConflict,
    acquire_vm_cleanup_permit,
    bind_vm_cleanup_permit,
    vm_cleanup_kwargs,
    cleanup_intent_digest,
    completed_cleanup_outcome,
    lifecycle_vm_cleanup_identity,
)
from orchestrator.services.workspace_sleep_gate import live_talk_sql
from shared.pinned_vm_creation_retirement import (
    failed_vm_generation,
    vm_was_only_wanted,
)
from shared.vm_resource_admission import ResourceAdmissionError
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY

from orchestrator.services.lifecycle.types import Instance
from orchestrator.services.lifecycle.workspace_manager import (
    infra_transient_retry_pending,
    orphan_grace_seconds,
    paused_within_grace,
)

logger = logging.getLogger(__name__)

# Why the recycle of a VM is not done, for the log.
_ASK_AN_OPERATOR = "An operator has to look at it"
_NOT_OF_THIS_VM = (
    "its VM is not the one in the job's record and is not proven gone. "
    + _ASK_AN_OPERATOR
)
_NO_ANSWER = "the VM controller did not say whether its VM is gone. " + _ASK_AN_OPERATOR
_STILL_CHARGED = (
    "its VM is gone, and SRW still reserves CPU and memory for it. " + _ASK_AN_OPERATOR
)


# 'reviewing' is the verification-enabled twin of 'pending_review'. By *status*
# it is as quiescent as 'pending_review', but a critic subjob SSHes into the
# *parent's* live VM (inherited context.vm), so reaping on status alone kills the
# VM under the critic. The is_idle/is_reapable predicates therefore gate on
# ``has_live_shared_child`` (a non-terminal child bound to this same VM); the
# status set stays optimistic and the guard handles the dependency precisely.
# Kept in lockstep with WorkspaceInstanceManager._IDLE_JOB_STATUSES. (In the
# normal flow the guard, not the status set, is what keeps a reviewing VM alive:
# a live critic pins it, and by the time the critic ends the parent has moved to
# pending_review/completed — so the guard also avoids churning the VM's
# expensive ~3-min disk re-clone, see srw_vm_dispatcher_reconciler_churn.)
# See knowledge-base/knowledge/issues/reviewing_parent_pod_reaped_under_critic.md.
_IDLE_JOB_STATUSES = frozenset(
    {"paused", "pending_review", "reviewing", "waiting_for_reply"}
)
_IDLE_THREAD_STATUSES = frozenset({"ended"})

# Terminal = bound work finished; reapable = pod/VM no longer needed at all
# (suspendable-idle ∪ terminal). Mirrors WorkspaceInstanceManager.
_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
_TERMINAL_THREAD_STATUSES = frozenset({"ended"})
_REAPABLE_JOB_STATUSES = _IDLE_JOB_STATUSES | _TERMINAL_JOB_STATUSES
_REAPABLE_THREAD_STATUSES = _IDLE_THREAD_STATUSES | _TERMINAL_THREAD_STATUSES

# VM teardown is fire-and-forget to an external controller, and the DB
# context.vm row persists (status flips to 'deleting', later 'deleted', or
# 'suspended' on a clean suspend) until a fresh provision clears it. Unlike
# workspace pods — which vanish from the live pod list once deleted — a
# torn-down VM would otherwise stay enumerable and get re-reaped every tick.
# Skip these statuses so reap/drift/crash don't loop on a VM that's already
# gone or restorable-on-demand. ('deleted'/'none'/'suspended' are handled by
# ensure_workspace on the next dispatch: recreate or restore.)
_TORN_DOWN_VM_STATUSES = frozenset({"deleting", "deleted", "suspended"})

# 'failed' is exclusively a *provisioning* failure (the only three writers of
# vm_status='failed' are create_vm exception paths — there is no runtime-failed
# source). The dispatcher deliberately PARKS a 'failed' VM ("do NOT hot-retry
# every tick (shared VM cluster)"), so the reconciler must stay off it: reaping
# it (is_healthy=False → force-delete → status 'deleted') would flip it back to
# the dispatcher's re-provision branch and churn. Skip like torn-down.
_PARKED_VM_STATUSES = frozenset({"failed"})
# A strict save can take minutes and the reaper makes one after the other, so one
# pass makes at most this many for Jobs that wait. Ended Jobs have their pauses.
_WHOLE_SAVES_PER_PASS = 2


def expected_vm_shas() -> set[str]:
    """SHAs from the configured default VM image tag.

    Reads ``DEFAULT_VM_IMAGE`` and extracts the suffix from a
    ``...:sha-<hash>`` tag. Per-job ``vm_image`` overrides aren't
    surfaced here — drift is measured against the orchestrator's
    current default. Returns an empty set for ``:latest``-style tags
    so drift checks short-circuit cleanly in local dev.
    """
    shas: set[str] = set()
    tag = os.environ.get("DEFAULT_VM_IMAGE", "")
    if ":sha-" in tag:
        shas.add(tag.rsplit(":sha-", 1)[-1])
    return shas


def _extract_sha(image: str | None) -> str | None:
    if not image or ":sha-" not in image:
        return None
    return image.rsplit(":sha-", 1)[-1]


def _vm_age_seconds(created_at: Any) -> float | None:
    """Age from a KubeVirt creationTimestamp (ISO string over the wire)."""
    if isinstance(created_at, str):
        try:
            created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
        except ValueError:
            return None
    elif isinstance(created_at, datetime):
        created = created_at
    else:
        return None
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return max(0.0, (datetime.now(timezone.utc) - created).total_seconds())


def _coerce_jsonb(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
            return decoded if isinstance(decoded, dict) else {}
        except (json.JSONDecodeError, ValueError):
            return {}
    return {}


def _is_stateless_instance(inst: Instance) -> bool:
    """Whether a VM is owned by an exact stateless job or thread row.

    Stateless physical-instance retirement is acknowledged by its terminal/loss
    protocol.  The older generic lifecycle manager has no such acknowledgement,
    so it must stay observational for these rows.  Exact matching deliberately
    leaves pinned, missing, malformed, and future lane values on their existing
    path.
    """
    return (
        inst.metadata.get("scope") in ("job", "thread")
        and inst.metadata.get("execution_lane") == "stateless"
    )


class VMInstanceManager:
    """Lifecycle manager for the vm kind."""

    kind = "vm"

    def __init__(
        self,
        vm_provisioner: Any,
        suspension_service: Any,
        snapshot_service: Any,
        db: Any,
        *,
        completion_commands_enabled: bool = False,
        completion_router: Any | None = None,
        workspace_recovery_store: Any | None = None,
    ):
        self._provisioner = vm_provisioner
        self._suspension = suspension_service
        self._snapshot = snapshot_service
        self._db = db
        # Constructor gating keeps the rollback path byte-for-byte legacy: with
        # completion commands disabled, no lifecycle query names or reads the
        # reserved control marker.
        self._completion_commands_enabled = completion_commands_enabled
        self._completion_lifecycle = (
            CompletionLifecycleOwnership(db, completion_router)
            if completion_commands_enabled and completion_router is not None
            else None
        )
        self._workspace_recovery_store = (
            workspace_recovery_store or VMWorkspaceRecoveryStore(db)
        )
        # Reachability probe cache: ssh_host -> (probed_at, ok).
        self._reach_cache: dict[str, tuple[float, bool]] = {}
        self._reach_ttl_s: float = 30.0
        self._clock = time.monotonic
        # Open clean-ups that need a person, each named once in the log.
        self._reported_admissions: set[UUID] = set()
        # The same for a recycle, once for each reason. And those whose VM the
        # controller said nothing about at the last tick.
        self._reported_recycles: set[tuple[UUID, str]] = set()
        self._unanswered_recycles: set[UUID] = set()
        # Ended Jobs whose VM or disk stays because it is not saved, likewise,
        # each with its last claim: another end is named again. And the VMs of
        # ended Sessions that stay for their disk, with their generation.
        self._reported_unsaved: set[tuple[Any, ...]] = set()
        # The strict saves of Jobs that wait: how many this pass may still make,
        # and when each Job had its last one.
        self._whole_saves_left = _WHOLE_SAVES_PER_PASS
        self._whole_saved_at: dict[str, float] = {}

    @property
    def completion_lifecycle_ownership_enabled(self) -> bool:
        return self._completion_lifecycle is not None

    # -------------------------------------------------------------------------
    # Protocol implementation
    # -------------------------------------------------------------------------

    async def expected_versions(self) -> set[str]:
        return expected_vm_shas()

    async def list_instances(self) -> list[Instance]:
        if not self._provisioner_available():
            return []
        rows = await self._fetch_vm_rows()
        # A new pass. Who had no whole save for longest comes first, so a few
        # Jobs that are saved in every pass do not keep the others waiting.
        self._whole_saves_left = _WHOLE_SAVES_PER_PASS
        listed = {row["bound_id"] for row in rows}
        self._whole_saved_at = {
            job_id: at
            for job_id, at in self._whole_saved_at.items()
            if job_id in listed
        }
        rows.sort(key=lambda row: self._whole_saved_at.get(row["bound_id"], -math.inf))
        instances: list[Instance] = []
        for row in rows:
            inst = self._row_to_instance(row)
            if inst is None:
                continue
            if (
                self._completion_lifecycle is not None
                and inst.metadata.get("scope") == "job"
                and inst.bound_to
            ):
                decision = await self._completion_lifecycle.classify(
                    inst.bound_to, source="lifecycle_vm_list"
                )
                inst.metadata["completion_lifecycle_disposition"] = decision.disposition
                inst.metadata["completion_lifecycle_route"] = decision.route
                inst.metadata["completion_lifecycle_command_id"] = decision.command_id
                inst.metadata["completion_lifecycle_deferred"] = decision.deferred
                inst.metadata["completion_control_owned"] = (
                    decision.reason == "active_control_claim"
                )
            # Live-child guard: only a reapable-status *job* VM can be torn down,
            # and only a job VM can have a critic subjob, so scope the query to
            # that case. Threads have no critic children.
            native_id = inst.metadata.get("vm_native_id")
            if (
                inst.metadata.get("scope") == "job"
                and inst.bound_to
                and native_id
                and inst.metadata.get("job_status") in _REAPABLE_JOB_STATUSES
            ):
                inst.metadata[
                    "has_live_shared_child"
                ] = await self._live_shared_child_exists(inst.bound_to, native_id)
            instances.append(inst)
        return instances

    async def is_healthy(self, inst: Instance) -> bool:
        if _is_stateless_instance(inst):
            # Suppress the reconciler's immediate unhealthy-delete shortcut;
            # terminal/loss retirement is the sole physical cleanup owner.
            return True
        if inst.metadata.get("completion_lifecycle_deferred"):
            return True
        # VMs report status in their own context. ``failed`` (a provisioning
        # failure) is now filtered out in _row_to_instance (_PARKED_VM_STATUSES)
        # so the dispatcher can hold it parked without the reconciler force-
        # deleting it — this branch is kept as defense-in-depth in case a failed
        # VM ever reaches here. ``suspended`` means already drained. Anything
        # else (provisioning/created/ready/restoring) is treated as healthy.
        status = inst.metadata.get("vm_status")
        if status == "failed":
            return False
        return True

    async def is_idle(self, inst: Instance) -> bool:
        if _is_stateless_instance(inst):
            return False
        if inst.metadata.get("completion_lifecycle_deferred"):
            return False
        if inst.metadata.get("has_live_shared_child"):
            return False
        ide_session_status = inst.metadata.get("ide_session_status")
        if ide_session_status in ("restoring", "active", "idle"):
            return False
        job_status = inst.metadata.get("job_status")
        thread_status = inst.metadata.get("thread_status")
        if job_status:
            # Warm grace for 'paused' (often a human-wait — sudo/VM-upgrade
            # approval with a 24h TTL); VM reaps are destructive (no volume
            # reattach), so acting on the next tick loses the workspace
            # minutes into that window. Mirrors WorkspaceInstanceManager.
            if paused_within_grace(inst.metadata):
                return False
            # A job paused for a transient-infra retry is NOT idle — it is
            # mid-recovery and will resume onto this exact VM. Reaping it would
            # hand the retry an empty workspace, which is the loss the retry
            # exists to avoid. Bounded by next_retry_at (≤1h). (Defect 1b)
            if infra_transient_retry_pending(inst.metadata):
                return False
            return job_status in _IDLE_JOB_STATUSES
        if thread_status:
            return thread_status in _IDLE_THREAD_STATUSES
        return False

    # -------------------------------------------------------------------------
    # Reap path (ReapableInstanceManager) — mirrors WorkspaceInstanceManager,
    # adjusted for VMs (ssh port default 22; vm_status='suspended' == clean;
    # give_up is force-delete — no volume reattach this round).
    # -------------------------------------------------------------------------

    async def is_reapable(self, inst: Instance) -> bool:
        """True when the bound work no longer needs the VM (idle ∪ terminal).

        A *dispatchable* job (created/paused, unassigned, freeze-free) is not
        idle — it is MID-RESUME, owned by the dispatcher, which is actively
        (re)provisioning or about to claim its VM. Reaping such a VM fought the
        dispatcher head-on: a version_upgrade drain leaves the VM 'ready', the
        dispatcher re-claims on resume, but the reconciler saw 'paused' and tore
        it down first — create→reap→create churn against the shared VM cluster,
        and a needless ~3-min disk re-clone on every resume. Hand off: the
        dispatcher owns bring-up; the reaper only reclaims genuinely idle VMs
        (pending_review / waiting_for_reply / a paused-but-still-frozen job) and
        terminal ones. Mirrors get_dispatchable_jobs' predicate exactly.

        Guard: a VM shared by a live child job (a critic SSHed into the parent's
        VM) is never reapable, regardless of the parent's own status. See
        ``_live_shared_child_exists`` and
        knowledge-base/knowledge/issues/reviewing_parent_pod_reaped_under_critic.md.
        """
        if _is_stateless_instance(inst):
            return False
        if inst.metadata.get("completion_lifecycle_deferred"):
            return False
        if inst.metadata.get("has_live_shared_child"):
            return False
        # The agent of a cancelled Job has not stopped yet.
        if inst.metadata.get("agent_works"):
            return False
        # Somebody talks to a waiting Job.
        if inst.metadata.get("live_talk"):
            return False
        ide_session_status = inst.metadata.get("ide_session_status")
        if ide_session_status in ("restoring", "active", "idle"):
            return False
        if inst.metadata.get("job_dispatchable"):
            return False
        job_status = inst.metadata.get("job_status")
        thread_status = inst.metadata.get("thread_status")
        if job_status:
            # Warm grace for 'paused' — see is_idle.
            if paused_within_grace(inst.metadata):
                return False
            # A job paused for a transient-infra retry is NOT idle — it is
            # mid-recovery and will resume onto this exact VM. Reaping it would
            # hand the retry an empty workspace, which is the loss the retry
            # exists to avoid. Bounded by next_retry_at (≤1h). (Defect 1b)
            if infra_transient_retry_pending(inst.metadata):
                return False
            return job_status in _REAPABLE_JOB_STATUSES
        if thread_status:
            return thread_status in _REAPABLE_THREAD_STATUSES
        return False

    def _is_terminal(self, inst: Instance) -> bool:
        job_status = inst.metadata.get("job_status")
        thread_status = inst.metadata.get("thread_status")
        if job_status:
            return job_status in _TERMINAL_JOB_STATUSES
        if thread_status:
            return thread_status in _TERMINAL_THREAD_STATUSES
        return False

    async def is_dirty(self, inst: Instance) -> bool:
        """True when the VM may hold un-snapshotted state worth saving.

        Same logic as the workspace manager (threads use ``total_turns`` vs
        ``last_snapshot_turns``; jobs are conservative), plus a VM wrinkle:
        ``vm_status == 'suspended'`` means the VM was already snapshotted to S3
        and torn down, so there is nothing left to lose — treat as clean.
        Never reads ``last_activity`` (contaminated by context merges).

        An ended Job is clean when its disk may go (``job_vm_final_save``), also
        when it does not answer: its guest gets some minutes to stop
        (``nothing_is_lost_without_the_guest``).
        """
        if inst.metadata.get("vm_status") == "suspended":
            return False
        if self._is_ended_job(inst):
            return inst.metadata.get("disk_decision") != "purge"
        if inst.metadata.get("open_vm_delete"):
            return True
        thread_status = inst.metadata.get("thread_status")
        if thread_status is not None:
            turns = inst.metadata.get("total_turns") or 0
            snap_turns = inst.metadata.get("last_snapshot_turns")
            if snap_turns is None:
                return turns > 0
            return turns > snap_turns
        return True

    def _is_ended_job(self, inst: Instance) -> bool:
        return inst.metadata.get("scope") == "job" and self._is_terminal(inst)

    async def _tcp_probe(self, host: str, port: int) -> bool:
        """One-shot TCP connect with a short timeout. Overridable in tests."""

        def _connect() -> bool:
            try:
                with socket.create_connection((host, port), timeout=5):
                    return True
            except OSError:
                return False

        # Cancellation of ``to_thread`` alone abandons the live socket worker.
        # Join the bounded (five-second) probe before lifecycle ownership can
        # move on to a replacement or retirement attempt.
        return await joined_blocking_call(_connect)

    async def is_reachable(self, inst: Instance) -> bool:
        """Cached liveness probe to the VM's SSH endpoint.

        VMs run sshd on 22 by default (not 30022 like workspace pods). Used
        only in the reap path to choose snapshot-vs-retry; cached ~30s per host.
        """
        host = inst.metadata.get("ssh_host")
        if not host:
            return False
        port = int(inst.metadata.get("ssh_port") or 22)
        now = self._clock()
        cached = self._reach_cache.get(host)
        if cached is not None and (now - cached[0]) < self._reach_ttl_s:
            return cached[1]
        ok = await self._tcp_probe(host, port)
        self._reach_cache[host] = (now, ok)
        return ok

    def _max_attempts(self) -> int:
        try:
            return int(os.environ.get("WORKSPACE_SNAPSHOT_MAX_ATTEMPTS", "5"))
        except ValueError:
            return 5

    async def attempts_exhausted(self, inst: Instance) -> bool:
        # A tailnet-addressed VM the orchestrator has no route to can NEVER be
        # snapshotted from this vantage — every attempt is a guaranteed miss,
        # and the bounded retry just delays the force-delete by
        # max_attempts × tick (~5 min observed) while the dead VM holds cluster
        # capacity. Skip straight to exhausted. Honors the
        # ORCHESTRATOR_HAS_TAILNET_ROUTE escape hatch via orchestrator_can_reach
        # (see knowledge-history/done/golden_image_cold_import_fails_inflight_vm_jobs.md §C
        # and vm_ssh_readiness_probe_unroutable_from_orchestrator.md §F4).
        if inst.metadata.get("disk_may_go_with_vm"):
            return False
        host = inst.metadata.get("ssh_host")
        if host and not orchestrator_can_reach(host):
            return True
        return (inst.metadata.get("snapshot_attempts") or 0) >= self._max_attempts()

    def _whole_save_is_due(self, inst: Instance) -> bool:
        """Whether a strict save of this Job, which has not ended, is tried now."""
        return time.time() >= (inst.metadata.get("whole_save_retry_at") or 0)

    async def next_save_step(self, inst: Instance) -> str:
        """What the reaper does with a VM whose files are not saved.

        "save": try, "wait": the pause after the last failed try has not
        passed, "give_up": the tries are used up, also when the VM answers. A VM
        whose disk goes with it, or of which nobody says that it stays, is never
        given up: it runs on until a save succeeds or a person deletes the Job.

        A Job that has not ended waits only when its whole save is due and this
        pass has made enough of them. An ordinary save would free its VM now,
        but the disk would then stay for good: nothing proves later that its
        files were saved.

        The VM of an ended Session that does not answer and may take its disk
        along waits too. ``give_up`` could not free it.
        """
        if inst.metadata.get("scope") == "thread":
            if (
                await self.attempts_exhausted(inst)
                and not await self.is_reachable(inst)
                and await self._session_vm_stays(inst)
            ):
                return self._save_later(inst)
            return "save"
        if not self._is_ended_job(inst):
            if (
                inst.metadata.get("scope") != "job"
                or self._whole_saves_left > 0
                or not self._whole_save_is_due(inst)
                or not await self.is_reachable(inst)
            ):
                return "save"
            return self._save_later(inst)
        if await self.attempts_exhausted(inst):
            takes_disk = await self._takes_its_disk(inst)
            if takes_disk is False:
                return "give_up"
            inst.metadata["disk_may_go_with_vm"] = True
            found = inst.metadata.get("found_disk")
            await self._report_unsaved(
                inst.bound_to,
                "VM of ended job %s stays: "
                + (
                    goes_with_a_found_disk(found)
                    if takes_disk and found
                    else "its files could not be saved and its disk would go with it. "
                    "It is tried again; delete the Job to free the VM"
                    if takes_disk
                    else "its files could not be saved and nobody says whether its "
                    "disk would go with it. It is tried again. If this lasts, the VM "
                    "controller may be older than this orchestrator"
                ),
                claim=inst.metadata.get("claim_digest"),
                reported=inst.metadata.get("unsaved_reported"),
            )
        if time.time() < (inst.metadata.get("save_retry_at") or 0):
            return self._save_later(inst)
        return "save"

    @staticmethod
    def _save_later(inst: Instance) -> str:
        permit = inst.metadata.get("_completion_lifecycle_permit")
        if isinstance(permit, LifecycleActionPermit):
            permit.skip("vm_save_not_due", settled=True)
        return "wait"

    async def _takes_its_disk(
        self, inst: Instance, identity: VMTeardownIdentity | None = None
    ) -> bool | None:
        try:
            async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                identity = (
                    identity
                    or inst.metadata.get("_completion_lifecycle_vm_identity")
                    or await self._provisioner.capture_vm_teardown_identity(
                        inst.bound_to, entity_type=self._owner_kind(inst)
                    )
                )
                return await self._provisioner.vm_takes_its_disk(
                    inst.bound_to, identity
                )
        except Exception as exc:
            logger.warning("Disk of VM %s could not be asked for: %r", inst.id, exc)
            return None

    @staticmethod
    def _owner_kind(inst: Instance) -> str:
        return "thread" if inst.metadata.get("scope") == "thread" else "job"

    async def _session_vm_stays(
        self, inst: Instance, identity: VMTeardownIdentity | None = None
    ) -> bool:
        """Whether the VM of an ended Session is left as it is, because its disk
        may go with it. Named once in the log for each VM and each answer.

        Then a person decides: Delete takes both. An open clean-up refuses that
        Delete, so a keep that an older version admitted for this VM and never
        sent is taken back.
        """
        takes_disk = await self._takes_its_disk(inst, identity)
        if takes_disk is False:
            return False
        named = (
            str(inst.bound_to),
            inst.metadata.get("provision_generation"),
            takes_disk,
        )
        if named not in self._reported_unsaved:
            self._reported_unsaved.add(named)
            logger.warning(
                "VM of ended session %s stays: "
                + (
                    "its disk would go with it. Delete the session to free the VM"
                    if takes_disk
                    else "nobody says whether its disk would go with it. If this "
                    "lasts, the VM controller may be older than this orchestrator"
                ),
                inst.bound_to,
            )
        if inst.metadata.get("open_vm_delete") == "keep":
            store = self._workspace_recovery_store
            keep = await store.open_lifecycle_vm_delete(
                owner_kind="thread",
                owner_id=UUID(str(inst.bound_to)),
                identity=identity
                or await self._provisioner.capture_vm_teardown_identity(
                    inst.bound_to, entity_type="thread"
                ),
                purge_disk=False,
            )
            if keep is not None:
                await store.withdraw_unsent_lifecycle_vm_delete(
                    keep.admission_id, purge_disk=False, decided_anew=True
                )
        return True

    async def _report_unsaved(
        self, job_id: Any, message: str | None, *, claim: str | None, reported: Any
    ) -> None:
        """Name a Job's unsaved VM or disk once for each end of the Job, and
        remember that in its record.

        Without a message somebody else has named it already.
        """
        if reported or (str(job_id), claim) in self._reported_unsaved:
            return
        self._reported_unsaved.add((str(job_id), claim))
        if message is not None:
            logger.warning(message, job_id)
        try:
            await self._db.merge_vm_context(str(job_id), unsaved_reported(claim))
        except Exception:
            logger.exception("Could not note the warning about job %s", job_id)

    def _store_configured(self) -> bool:
        """A store that is down for now is configured; its save has only failed."""
        return self._snapshot is not None and bool(
            getattr(self._snapshot, "is_available", False)
            or getattr(self._snapshot, "needs_reprobe", False)
        )

    @staticmethod
    def _legacy_permit(inst: Instance) -> LifecycleActionPermit:
        return LifecycleActionPermit(
            LifecycleRouteDecision(
                job_id=str(inst.bound_to or inst.id), disposition="legacy"
            )
        )

    @asynccontextmanager
    async def lifecycle_action(
        self,
        inst: Instance,
        *,
        source: str,
    ) -> AsyncIterator[LifecycleActionPermit]:
        """Hold one command-visible job claim across VM snapshot -> delete."""

        existing = inst.metadata.get("_completion_lifecycle_permit")
        if isinstance(existing, LifecycleActionPermit):
            yield existing
            return
        job_bound = inst.metadata.get("scope") == "job" and bool(inst.bound_to)
        if self._completion_lifecycle is None or not job_bound:
            permit = self._legacy_permit(inst)
            inst.metadata["_completion_lifecycle_permit"] = permit
            try:
                yield permit
            finally:
                inst.metadata.pop("_completion_lifecycle_permit", None)
            return

        async with self._completion_lifecycle.action(
            str(inst.bound_to),
            source=f"lifecycle_vm_{source}"[:64],
            resource_kind="vm",
            resource_identity=str(inst.metadata.get("vm_uid") or inst.id),
            expected_status=str(inst.metadata.get("job_status") or "unknown"),
            expected_lane=str(inst.metadata.get("execution_lane") or "pinned"),
        ) as permit:
            inst.metadata["_completion_lifecycle_permit"] = permit
            try:
                if permit.local and self._provisioner_available():
                    if not await self._permit_external(permit):
                        yield permit
                        return
                    try:
                        async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                            identity = (
                                await self._provisioner.capture_vm_teardown_identity(
                                    str(inst.bound_to)
                                )
                            )
                    except Exception:
                        logger.exception(
                            "VM lifecycle identity capture failed for job %s",
                            inst.bound_to,
                        )
                        permit.skip("vm_identity_unknown", settled=True)
                    else:
                        listed_generation = inst.metadata.get("provision_generation")
                        listed_vm_uid = inst.metadata.get("vm_uid")
                        listed_root_uid = inst.metadata.get("rootdisk_pvc_uid")
                        if (
                            (
                                listed_generation is not None
                                and identity.provision_generation != listed_generation
                            )
                            or (
                                listed_vm_uid is not None
                                and identity.vm_uid != listed_vm_uid
                            )
                            or (
                                listed_root_uid is not None
                                and identity.rootdisk_pvc_uid != listed_root_uid
                            )
                        ):
                            permit.skip("vm_identity_superseded", settled=True)
                        else:
                            inst.metadata["_completion_lifecycle_vm_identity"] = (
                                identity
                            )
                yield permit
            finally:
                inst.metadata.pop("_completion_lifecycle_permit", None)
                inst.metadata.pop("_completion_lifecycle_vm_identity", None)

    @asynccontextmanager
    async def _action_scope(
        self,
        inst: Instance,
        *,
        source: str,
    ) -> AsyncIterator[tuple[LifecycleActionPermit, bool]]:
        existing = inst.metadata.get("_completion_lifecycle_permit")
        if isinstance(existing, LifecycleActionPermit):
            yield existing, False
            return
        async with self.lifecycle_action(inst, source=source) as permit:
            yield permit, True

    async def _permit_external(self, permit: LifecycleActionPermit) -> bool:
        if not permit.local:
            return False
        if self._completion_lifecycle is None or permit.claim is None:
            return True
        return await self._completion_lifecycle.refresh(permit)

    async def record_attempt(self, inst: Instance) -> None:
        """Persist an incremented snapshot-attempt counter to the bound VM ctx.

        For an ended Job also when the next try is due. A Job that waits drops
        what the tries after an earlier end left in the record.
        """
        if _is_stateless_instance(inst):
            return
        if self._db is None:
            return
        bound = inst.bound_to
        if not bound:
            return
        tries = inst.metadata.get("snapshot_attempts") or 0
        updates: dict[str, Any] = {"snapshot_attempts": tries + 1}
        if self._is_ended_job(inst):
            updates = failed_save(
                tries, inst.metadata.get("claim_digest"), now=time.time()
            )
        elif inst.metadata.get("scope") == "job":
            updates = failed_waiting_save(tries)
        permit = inst.metadata.get("_completion_lifecycle_permit")
        if isinstance(
            permit, LifecycleActionPermit
        ) and not await self._permit_external(permit):
            return
        try:
            if inst.metadata.get("scope") == "thread":
                await self._db.merge_thread_vm_context(bound, updates)
            else:
                await self._db.merge_vm_context(bound, updates)
        except Exception:
            logger.exception("Failed to record snapshot attempt for VM %s", inst.id)
            return
        if isinstance(permit, LifecycleActionPermit):
            permit.complete()

    async def give_up(self, inst: Instance, grace_s: int) -> bool:
        """Escape hatch: dirty and attempts exhausted.

        Delete the VM but KEEP its rootdisk. This fires precisely when the VM
        holds state we could not snapshot, so the disk is the only surviving
        copy — the next create reattaches it by name and the files come back.
        (Before persistent rootdisks this was a force-delete that destroyed
        them; see knowledge-base/knowledge/features/vm_persistent_rootdisk.md D2.)

        Requires the controller's ``VM_PERSISTENT_ROOTDISK``: without it the
        disk is still a dataVolumeTemplate the VM owns and cascade-deletes, so
        this degrades to the old behaviour rather than breaking. For an ended
        Job such a keep needs the same proof as a purge.

        The guest may not answer, so the VM may be stopped from outside.
        """
        freed = await self._delete_in_scope(
            inst, source="give_up", purge_disk=False, stop_without_guest=True
        )
        if freed and self._is_ended_job(inst):
            # The reaper's own warning names it; the kept-disk sweep need not.
            await self._report_unsaved(
                inst.bound_to,
                None,
                claim=inst.metadata.get("claim_digest"),
                reported=inst.metadata.get("unsaved_reported"),
            )
        return freed

    async def resume_pending_cleanup(self, inst: Instance) -> str:
        """Settle an already-open exact VM delete before reaper fallback.

        The original controller delete may have removed its child disk before
        the parent stop receipt was persisted.  A later dirty reap must finish
        that parent, never reinterpret the same request ID as a kept disk.

        The reverse holds as well: an open keep stays a keep, even when its
        owner ends meanwhile (the kept-disk sweep takes the disk then). While
        its VM retires, ``settle_open_deletes`` finishes it.

        Neither is replayed while its VM does not retire: nothing was sent, and
        the owner may have run on that VM since. The ordinary path runs again,
        so the VM is saved once more and ``delete`` repeats the same request.
        """
        owner_kind = self._owner_kind(inst)
        if (
            _is_stateless_instance(inst)
            or not inst.bound_to
            or not self._provisioner_available()
        ):
            return "none"
        permit = inst.metadata.get("_completion_lifecycle_permit")

        def known_hold(reason: str) -> str:
            # A rejected read/proof made no external delete call. Release only
            # this lifecycle claim so a later tick can retry the same parent.
            if isinstance(permit, LifecycleActionPermit):
                permit.skip(reason, settled=True)
            return "held"

        external_attempted = False
        try:
            try:
                owner_id = UUID(str(inst.bound_to))
            except (TypeError, ValueError, AttributeError):
                # Legacy imported rows and test doubles retain their former
                # lifecycle path; durable Job cleanup owners are UUID-backed.
                return "none"
            if not await self._workspace_recovery_store.has_open_lifecycle_vm_delete(
                owner_id, owner_kind=owner_kind
            ):
                return "none"
            if isinstance(
                permit, LifecycleActionPermit
            ) and not await self._permit_external(permit):
                return "held"
            identity = inst.metadata.get("_completion_lifecycle_vm_identity")
            if not isinstance(identity, VMTeardownIdentity):
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    identity = await self._provisioner.capture_vm_teardown_identity(
                        str(owner_id), entity_type=owner_kind
                    )
            retiring = inst.metadata.get("vm_status") in RETIRING_VM_STATUSES
            if await self._workspace_recovery_store.open_lifecycle_vm_delete(
                owner_kind=owner_kind,
                owner_id=owner_id,
                identity=identity,
                purge_disk=False,
            ):
                if retiring:
                    return known_hold("vm_cleanup_delete_pending")
                inst.metadata["open_vm_delete"] = "keep"
                return "none"
            if owner_kind == "thread":
                # Any purge is from an older version. ``settle_open_deletes`` takes
                # it back or finishes it, and no keep is admitted over it.
                return "none"
            if (
                not retiring
                and self._is_terminal(inst)
                and await self._workspace_recovery_store.open_lifecycle_vm_delete(
                    owner_kind=owner_kind,
                    owner_id=owner_id,
                    identity=identity,
                    purge_disk=True,
                )
            ):
                inst.metadata["open_vm_delete"] = "purge"
                return "none"
            canonical_owner, pvc_uid, request_id, intent = (
                lifecycle_vm_cleanup_identity(
                    owner_kind="job",
                    owner_id=str(owner_id),
                    identity=identity,
                    source="delete",
                    purge_disk=True,
                )
            )
            if canonical_owner != owner_id or pvc_uid is None:
                return known_hold("vm_cleanup_identity_unproven")
            cleanup = (
                await self._workspace_recovery_store.resume_open_lifecycle_vm_delete(
                    owner_id=owner_id,
                    identity=identity,
                    request_id=request_id,
                    intent_digest=cleanup_intent_digest(intent),
                )
            )
            if cleanup is None or not cleanup.allowed:
                return known_hold("vm_cleanup_parent_unavailable")
            bound = bind_vm_cleanup_permit(
                cleanup, request_id=request_id, intent=intent
            )
            from orchestrator.services.vm_workspace_recovery_store import (
                complete_vm_cleanup_permit,
                prepare_vm_cleanup_resource,
            )

            await prepare_vm_cleanup_resource(self._workspace_recovery_store, bound)
            if isinstance(
                permit, LifecycleActionPermit
            ) and not await self._permit_external(permit):
                return "held"
            # Resource preparation fences a charged cleanup; it is not a
            # physical stop receipt. The first attempt may have stopped at a
            # remote-operation lease before sending the original purge, so
            # replay that exact signed parent for charged and legacy owners.
            external_attempted = True
            async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                outcome = await self._provisioner.release_vm_captured(
                    str(owner_id),
                    identity,
                    purge_disk=True,
                    entity_type="job",
                    capture_snapshot=False,
                    **vm_cleanup_kwargs(bound),
                )
            if outcome.disposition == "remote_operation_busy":
                return known_hold("vm_remote_operation_busy")
            if outcome.disposition == "retry_pending":
                # The exact guarded delete attempt did not prove absence.
                # Release this lifecycle term so the next tick can recheck
                # physical completion promptly.
                return known_hold("vm_cleanup_delete_pending")
            if outcome.disposition != "completed":
                return "held"
            if isinstance(
                permit, LifecycleActionPermit
            ) and not await self._permit_external(permit):
                # The controller may have accepted the exact purge, but a
                # lost lifecycle term cannot authorize parent settlement.
                return "held"
            await complete_vm_cleanup_permit(
                self._workspace_recovery_store,
                bound,
                outcome="completed",
                provisioner=self._provisioner,
                claim_current=(
                    (lambda: self._permit_external(permit))
                    if isinstance(permit, LifecycleActionPermit)
                    else None
                ),
            )
            return "completed"
        except ResourceAdmissionError:
            logger.info("Open VM purge stop proof held for job %s", inst.bound_to)
            return (
                "held" if external_attempted else known_hold("vm_cleanup_stop_unproven")
            )
        except Exception:
            logger.exception(
                "Open VM purge could not be settled for job %s", inst.bound_to
            )
            return "held"

    async def snapshot(self, inst: Instance) -> str | None:
        if self._completion_lifecycle is None:
            return await self._snapshot_owned(inst)
        async with self._action_scope(inst, source="snapshot") as (permit, owns):
            if not permit.local:
                return None
            result = await self._snapshot_owned(inst)
            if owns and result is not None:
                permit.complete()
            return result

    async def _snapshot_owned(self, inst: Instance) -> str | None:
        if _is_stateless_instance(inst):
            return None
        if self._snapshot is None or not getattr(self._snapshot, "is_available", False):
            return None
        if not inst.metadata.get("ssh_host"):
            return None
        bound = inst.bound_to
        if not bound:
            return None
        is_thread = inst.metadata.get("scope") == "thread"
        owner_kind = "thread" if is_thread else "job"
        permit = inst.metadata.get("_completion_lifecycle_permit")
        identity = inst.metadata.get("_completion_lifecycle_vm_identity")
        if isinstance(
            permit, LifecycleActionPermit
        ) and not await self._permit_external(permit):
            return None
        if not isinstance(identity, VMTeardownIdentity):
            try:
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    identity = await self._provisioner.capture_vm_teardown_identity(
                        bound,
                        entity_type=owner_kind,
                    )
            except Exception:
                if isinstance(permit, LifecycleActionPermit):
                    permit.skip("vm_snapshot_identity_unknown")
                return None
        if (
            not identity.ssh_host
            or not identity.ssh_port
            or not identity.ssh_host_key_fingerprint
        ):
            if isinstance(permit, LifecycleActionPermit):
                permit.skip("vm_snapshot_identity_unknown")
            return None
        async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
            disposition = await self._provisioner.revalidate_vm_teardown_identity(
                bound,
                identity,
                entity_type=owner_kind,
            )
        if disposition != "matched":
            if isinstance(permit, LifecycleActionPermit):
                permit.skip(
                    "vm_identity_superseded"
                    if disposition == "superseded"
                    else "vm_identity_unknown",
                    settled=disposition == "superseded",
                )
            return None
        if isinstance(
            permit, LifecycleActionPermit
        ) and not await self._permit_external(permit):
            return None
        try:
            exact_host = identity.ssh_host
            exact_port = identity.ssh_port
            exact_fingerprint = identity.ssh_host_key_fingerprint

            async def capture_authority() -> bool:
                if isinstance(
                    permit, LifecycleActionPermit
                ) and not await self._permit_external(permit):
                    return False
                return (
                    await self._provisioner.revalidate_vm_teardown_identity(
                        bound,
                        identity,
                        entity_type=owner_kind,
                    )
                    == "matched"
                )

            ok = False
            ended_job = self._is_ended_job(inst)
            whole = not is_thread and (ended_job or self._whole_save_is_due(inst))
            if whole and not ended_job:
                self._whole_saves_left -= 1
                self._whole_saved_at[str(bound)] = self._clock()
            if whole and ended_job:
                # As the end of the Job does: a crash is not forgotten, and only
                # one of the two saves at a time.
                await self._db.merge_vm_context_if_provision_generation(
                    bound,
                    identity.provision_generation,
                    save_under_way(
                        inst.metadata.get("snapshot_attempts") or 0,
                        inst.metadata.get("claim_digest"),
                        now=time.time(),
                        limit=LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS,
                    ),
                )
            if whole:
                try:
                    async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                        ok = await save_job_vm(
                            self._db,
                            self._snapshot,
                            job_id=bound,
                            identity=identity,
                            still_current=capture_authority,
                        )
                except Exception as exc:
                    # Also a failed save: the ordinary one below may still work.
                    if ended_job:
                        logger.info(
                            "Save of the VM of ended job %s failed: %r", bound, exc
                        )
                    else:
                        logger.exception("Whole save failed for VM of job %s", bound)
            # An ended Job's disk goes with this save, so it must be the whole
            # one. The others keep their disk, and an ordinary save is enough.
            if not ok and not ended_job:
                if whole:
                    await self._pause_whole_save(inst, identity)
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    ok = await self._snapshot.capture_vm_snapshot(
                        job_id=bound,
                        ssh_host=exact_host,
                        ssh_port=int(exact_port),
                        source_type="vm",
                        entity_type="threads" if is_thread else "jobs",
                        work_marker=inst.metadata.get("total_turns"),
                        expected_host_key_fingerprint=exact_fingerprint,
                        capture_authority=capture_authority,
                    )
            if ok:
                if isinstance(identity, VMTeardownIdentity):
                    async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                        disposition = (
                            await self._provisioner.revalidate_vm_teardown_identity(
                                bound,
                                identity,
                                entity_type="thread" if is_thread else "job",
                            )
                        )
                    if disposition != "matched":
                        if isinstance(permit, LifecycleActionPermit):
                            permit.skip(
                                "vm_identity_superseded"
                                if disposition == "superseded"
                                else "vm_identity_unknown",
                                settled=disposition == "superseded",
                            )
                        return None
                after_save: dict[str, Any] = {"snapshot_attempts": 0}
                if ended_job:
                    # The disk goes with this save, so one that the store does
                    # not have is a failed try. Without a clear answer the save
                    # stands and counts as a try: the store is asked again
                    # before the disk goes, and may not have it then.
                    after_save = SAVE_CONFIRMED
                    try:
                        if not await save_is_there(
                            self._db,
                            self._snapshot,
                            job_id=bound,
                            generation=identity.provision_generation,
                        ):
                            return None
                    except Exception as exc:
                        after_save = SAVE_UNCONFIRMED
                        logger.info(
                            "The store does not say whether it has the save of the "
                            "VM of job %s: %r",
                            bound,
                            exc,
                        )
                # Success clears the escape-hatch retry counter.
                try:
                    if isinstance(
                        permit, LifecycleActionPermit
                    ) and not await self._permit_external(permit):
                        return None
                    if is_thread:
                        await self._db.merge_thread_vm_context_if_provision_generation(
                            bound,
                            identity.provision_generation,
                            {"snapshot_attempts": 0},
                        )
                    else:
                        await self._db.merge_vm_context_if_provision_generation(
                            bound,
                            identity.provision_generation,
                            after_save,
                        )
                except Exception:
                    logger.exception("Failed to reset attempts for VM %s", inst.id)
                if isinstance(
                    permit, LifecycleActionPermit
                ) and not await self._permit_external(permit):
                    return None
                return bound
            return None
        except Exception:
            logger.exception("Snapshot failed for VM %s (bound=%s)", inst.id, bound)
            return None

    async def _pause_whole_save(
        self, inst: Instance, identity: VMTeardownIdentity
    ) -> None:
        """It can take minutes, so a failed one is not repeated in every pass."""
        try:
            await self._merge_vm_record(
                "job",
                str(inst.bound_to),
                identity,
                failed_whole_save(inst.metadata.get("claim_digest"), now=time.time()),
            )
        except Exception:
            logger.exception("Could not note the failed save of VM %s", inst.id)

    async def restore(self, inst: Instance, snapshot_ref: str) -> None:
        # The suspension service dispatches to the right backend based
        # on the persisted ``provisioner`` field — same code path that
        # handles workspace restores. Phase 3 doesn't need its own
        # restore logic.
        if self._suspension is None or not getattr(
            self._suspension, "is_enabled", False
        ):
            return
        if inst.metadata.get("scope") == "thread":
            await self._suspension.restore_thread_workspace(snapshot_ref)
        else:
            await self._suspension.restore_workspace(snapshot_ref)

    async def signal_drain_pending(self, inst: Instance) -> None:
        """No-op: VMs have no in-pod drain hook (the management daemon
        listens on NATS but doesn't read intents from the orchestrator).
        Drift drain happens once the bound work becomes idle."""
        return None

    async def drain(self, inst: Instance, grace_s: int) -> None:
        # Drift drain wants a fresh image. ``delete`` decides about the disk: it
        # goes only when a Job has ended and its files are proven saved, and
        # never for a Session.
        if _is_stateless_instance(inst):
            return
        await self.delete(inst, grace_s, purge_disk=True)

    async def delete(
        self, inst: Instance, grace_s: int, purge_disk: bool = True
    ) -> bool:
        """Delete the VM, and its disk only when it is of a Job that has ended.

        A Job that has not ended may come back, and so may a Session even when
        it has ended: the disk is the workspace, and the next VM attaches it.
        The disk of a Session goes only when a person deletes the Session.

        False means the VM is not confirmed gone: the delete was refused,
        failed, or has only been accepted.
        """
        return await self._delete_in_scope(
            inst,
            source="delete",
            purge_disk=(
                purge_disk
                and self._is_ended_job(inst)
                and inst.metadata.get("open_vm_delete") != "keep"
            ),
        )

    async def _delete_in_scope(
        self,
        inst: Instance,
        *,
        source: str,
        purge_disk: bool,
        stop_without_guest: bool = False,
    ) -> bool:
        if self._completion_lifecycle is None:
            return await self._delete_owned(
                inst, purge_disk=purge_disk, stop_without_guest=stop_without_guest
            )
        async with self._action_scope(inst, source=source) as (permit, _owns):
            if not permit.local:
                return False
            if not await self._delete_owned(
                inst, purge_disk=purge_disk, stop_without_guest=stop_without_guest
            ):
                return False
            permit.complete()
            return True

    async def _delete_owned(
        self, inst: Instance, *, purge_disk: bool, stop_without_guest: bool = False
    ) -> bool:
        if _is_stateless_instance(inst):
            return False
        if not self._provisioner_available():
            return False
        bound = inst.bound_to
        if not bound:
            logger.debug("delete skipped: no bound id for VM %s", inst.id)
            return False
        permit = inst.metadata.get("_completion_lifecycle_permit")
        if isinstance(
            permit, LifecycleActionPermit
        ) and not await self._permit_external(permit):
            return False
        try:
            owner_kind = self._owner_kind(inst)
            identity = inst.metadata.get("_completion_lifecycle_vm_identity")
            if not isinstance(identity, VMTeardownIdentity):
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    identity = await self._provisioner.capture_vm_teardown_identity(
                        bound,
                        entity_type=owner_kind,
                    )
            if owner_kind == "thread" and await self._session_vm_stays(inst, identity):
                if isinstance(permit, LifecycleActionPermit):
                    permit.skip("vm_takes_its_disk", settled=True)
                return False
            left_open = inst.metadata.get("open_vm_delete")
            if (
                stop_without_guest
                and left_open
                and self._is_ended_job(inst)
                and await self._workspace_recovery_store.withdraw_unsent_job_vm_delete(
                    str(bound), identity
                )
            ):
                # Given up now. What was planned before was never sent: a purge
                # that may not go on, or a keep that no Delete would accept.
                left_open = None
            ended_job_keep = not purge_disk and self._is_ended_job(inst)
            if ended_job_keep and left_open != "keep":
                cleanup = await self._admit_ended_job_keep(inst, identity, permit)
            else:
                cleanup = await self._admit_destructive_cleanup(
                    owner_kind=owner_kind,
                    owner_id=bound,
                    identity=identity,
                    source="delete",
                    purge_disk=purge_disk,
                    permit=permit,
                )
            if cleanup is None:
                return False
            replayed = completed_cleanup_outcome(cleanup)
            if replayed is not None:
                outcome = VMTeardownResult(replayed, replayed == "completed")
            else:
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    outcome = await self._provisioner.release_vm_captured(
                        bound,
                        identity,
                        purge_disk=purge_disk,
                        entity_type=owner_kind,
                        capture_snapshot=False,
                        # An accepted delete is not a machine that is gone. A
                        # keep records that itself, in _record_kept_disk.
                        **({} if purge_disk else {"record_deleted_status": False}),
                        **({"stop_without_guest": True} if stop_without_guest else {}),
                        # An operator deleted the VM, as a Resume advises. See
                        # ``_settle_open_recycle``.
                        **({"disk_may_be_gone": True} if ended_job_keep else {}),
                        **vm_cleanup_kwargs(cleanup),
                    )
            if isinstance(
                permit, LifecycleActionPermit
            ) and not await self._permit_external(permit):
                return False
            if outcome.disposition == "identity_superseded":
                if replayed is None:
                    await self._complete_destructive_cleanup(
                        cleanup, outcome="identity_superseded"
                    )
                if isinstance(permit, LifecycleActionPermit):
                    permit.skip("vm_identity_superseded", settled=True)
                return True
            if outcome.disposition in {"retry_pending", "remote_operation_busy"}:
                if isinstance(permit, LifecycleActionPermit):
                    # Both outcomes conclusively left this attempt incomplete:
                    # the remote-operation collision precedes external delete,
                    # while retry_pending is an accepted exact-generation delete.
                    permit.skip(
                        "vm_remote_operation_busy"
                        if outcome.disposition == "remote_operation_busy"
                        else "vm_retirement_retry_pending",
                        settled=True,
                    )
                return False
            if outcome.disposition == "completed":
                if not purge_disk:
                    if await self._its_disk_stays(owner_kind, bound, identity):
                        if isinstance(permit, LifecycleActionPermit):
                            permit.skip("vm_retirement_retry_pending", settled=True)
                        return False
                    await self._record_kept_disk(owner_kind, bound, identity)
                await self._complete_destructive_cleanup(cleanup, outcome="completed")
            return bool(outcome.deleted)
        except Exception:
            logger.exception("Failed to delete VM %s", inst.id)
            return False

    async def _its_disk_stays(
        self, owner_kind: str, owner_id: str, identity: VMTeardownIdentity
    ) -> bool:
        """The disk of this Job's VM was to go with it, and is not gone yet.

        That was noted before the delete was sent. The next VM needs the name of
        the disk, so the clean-up stays open, and the next pass asks again.
        """
        if (
            owner_kind != "job"
            or await self._provisioner.rootdisk_went_with_vm(owner_kind, owner_id)
            is not True
            or await self._provisioner.captured_vm_and_disk_are_gone(owner_id, identity)
        ):
            return False
        job = await self._db.get_job(owner_id) or {}
        vm = as_object(as_object(job.get("context")).get("vm"))
        note = note_that_a_disk_stays(owner_id, vm, now=time.time())
        if any(vm.get(key) != value for key, value in note.items()):
            await self._merge_vm_record(owner_kind, owner_id, identity, note)
        return True

    async def _record_kept_disk(
        self,
        owner_kind: str,
        owner_id: str,
        identity: VMTeardownIdentity,
        *,
        also: Mapping[str, Any] | None = None,
        disk_is_gone: bool = False,
    ) -> None:
        """The VM is proven gone and its disk is not.

        Marks the disk for the kept-disk sweep, and lets the owner's next VM
        start. Only for the VM that was deleted: a newer one keeps its record.

        Written before the clean-up is closed. After a crash in between, the
        open record is finished by ``settle_open_deletes``; the other way
        round nothing would name the disk any more.

        ``disk_is_gone``: the disk is proven gone too. The next VM gets a new one
        (``vm_creation_retry_store.disk_is_gone``).
        """
        went = await self._provisioner.rootdisk_went_with_vm(owner_kind, owner_id)
        disk = identity.rootdisk_pvc_uid
        if not await self._merge_vm_record(
            owner_kind,
            owner_id,
            identity,
            {
                "status": "deleted",
                "rootdisk": "gone"
                if disk_is_gone
                else (None if went is True else "kept"),
                # Without it, a disk whose first import failed counts as one that
                # was used.
                **({"rootdisk_pvc_uid": disk} if disk is not None else {}),
                **(also or {}),
            },
        ):
            logger.warning(
                "Kept rootdisk of %s %s was not recorded: its VM record changed",
                owner_kind,
                owner_id,
            )

    async def _merge_vm_record(
        self,
        owner_kind: str,
        owner_id: str,
        identity: VMTeardownIdentity,
        updates: dict[str, Any],
    ) -> bool:
        merge = (
            self._db.merge_thread_vm_context_if_provision_generation
            if owner_kind == "thread"
            else self._db.merge_vm_context_if_provision_generation
        )
        return bool(await merge(owner_id, identity.provision_generation, updates))

    async def settle_open_deletes(self) -> int:
        """Finish or take back the lifecycle deletes that are still open.

        An open record blocks access to the VM, every other clean-up of its
        owner and the owner's next VM. The reaper only sees owners that wait or
        have ended, so this looks at every open record:

        - A keep whose VM retires is repeated. The controller answers when
          Kubernetes accepted a delete, not when the machine is gone. A VM
          whose guest does not answer is stopped from outside.
        - A purge that is done, VM and disk proven gone, is closed.
        - A delete that was never sent is taken back once its owner went on,
          or when it is a purge and the disk may not go: of an ended Job whose
          files are not saved, or of a Session.
        - A purge of an ended Session whose VM retires is from an older version,
          and no person asked for it. It becomes a keep. A VM that owns its disk
          is left alone, so that a person can delete both. Only when the
          controller already has the order for the disk is the purge repeated.

        A purge that took the VM but not the disk of an owner that went on is
        never repeated: the disk holds its work. It is named once in the log.

        And the recycle of a Job that has ended meanwhile: the VM did not boot or
        did not answer, and the dispatcher does not start this Job any more. It
        is finished like a keep. An older version let such a Job be resumed before
        that. The record of the VM is put aside then, and the recycle is closed once
        that VM is gone.
        """
        if not self._provisioner_available() or self._db is None:
            return 0
        try:
            rows = await self._workspace_recovery_store.open_lifecycle_vm_deletes()
        except Exception:
            logger.exception("Open VM clean-ups: query failed")
            return 0
        settled = 0
        for row in rows:
            try:
                settled += await self._settle_open_delete(row)
            except Exception:
                # Still open, so the next tick tries again.
                logger.exception("Open VM clean-up %s was not finished", row["id"])
        return settled

    async def _settle_open_delete(self, row: Any) -> bool:
        if row["source"] in VM_RECYCLE_SOURCES:
            return await self._settle_open_recycle(row)
        owner_kind, owner_id = row["owner_kind"], row["owner_id"]
        store = self._workspace_recovery_store
        async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
            identity = await self._provisioner.capture_vm_teardown_identity(
                owner_id, entity_type=owner_kind
            )
        for purge_disk in (False, True):
            cleanup = await store.open_lifecycle_vm_delete(
                owner_kind=owner_kind,
                owner_id=UUID(owner_id),
                identity=identity,
                purge_disk=purge_disk,
            )
            if cleanup is not None:
                break
        else:
            self._report_open_delete(row)
            return False
        retiring = row["vm_status"] in RETIRING_VM_STATUSES
        if not retiring and await store.withdraw_unsent_lifecycle_vm_delete(
            row["id"],
            purge_disk=purge_disk,
            store_configured=self._store_configured(),
        ):
            logger.info(
                "VM clean-up %s of %s %s was never sent and is taken back: its "
                "owner is %s",
                row["id"],
                owner_kind,
                owner_id,
                row["owner_status"],
            )
            return True
        if not purge_disk:
            if not retiring:
                # The owner still waits or has ended: the reaper repeats it.
                return False
            if owner_kind == "job" and row["owner_status"] in _TERMINAL_JOB_STATUSES:
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    if await take_back_impossible_keep(
                        store,
                        self._provisioner,
                        job_id=owner_id,
                        identity=identity,
                        store_configured=self._store_configured(),
                    ):
                        # The reaper admits the purge.
                        return True
        else:
            async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                gone = await self._provisioner.captured_vm_and_disk_are_gone(
                    owner_id, identity
                )
            if not gone and (owner_kind, row["owner_status"]) != ("thread", "ended"):
                # The reaper repeats the purge of an ended Job.
                self._report_open_delete(row)
                return False
            if not gone:
                if not retiring:
                    # The controller has the order for the disk and finishes it.
                    return False
                async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                    takes_disk = await self._provisioner.vm_takes_its_disk(
                        owner_id, identity
                    )
                if takes_disk is None:
                    return False
                if await store.take_back_session_vm_cleanup(
                    row["id"], keep_for=None if takes_disk else identity
                ):
                    logger.info(
                        "VM clean-up %s of session %s no longer deletes the disk: %s",
                        row["id"],
                        owner_id,
                        "the VM owns it and stays" if takes_disk else "it is kept",
                    )
                    return True
        return await self._finish_open_delete(
            row,
            identity,
            cleanup,
            purge_disk=purge_disk,
            # An operator deleted the VM of an ended Session, and the disk went with
            # it. One that was to outlive its VM is missing, and nobody would tell the
            # person. A sleep needs its disk.
            disk_may_be_gone=not purge_disk
            and (owner_kind, row["owner_status"]) == ("thread", "ended")
            and not vm_persistent_rootdisk_enabled(),
        )

    async def _settle_open_recycle(self, row: Any) -> bool:
        job_id, cleanup, stuck, answered = row["owner_id"], None, None, True
        try:
            if row["job_vm_generation"] is not None:
                try:
                    async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                        identity = await self._provisioner.capture_vm_teardown_identity(
                            job_id
                        )
                except RuntimeError:
                    # Also when an earlier VM has the name that the next one needs.
                    answered = False
                else:
                    store = self._workspace_recovery_store
                    cleanup = await store.take_over_job_vm_recycle(
                        row["id"], job_id, identity
                    )
                    if cleanup is None:
                        async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                            taken = await take_over_unnamed_recycle(
                                job_id,
                                identity,
                                provisioner=self._provisioner,
                                recovery_store=store,
                            )
                        if taken is not None:
                            identity, cleanup, _old = taken
            if cleanup is None:
                stuck = await self._close_recycle_of_an_earlier_vm(row, answered)
                if stuck is None:
                    return True
                if stuck == _NOT_OF_THIS_VM and not answered:
                    stuck = _NO_ANSWER
        except WorkspaceRecoveryControlConflict as refused:
            stuck = f"it is refused ({refused.message}). {_ASK_AN_OPERATOR}"
            if refused.message == "active_workspace_access":
                # A person has the editor open. It goes on when they are done.
                stuck = None
        if cleanup is None:
            self._report_stuck_recycle(row, stuck)
            return False
        self._unanswered_recycles.discard(row["id"])
        return await self._finish_open_delete(
            row,
            identity,
            cleanup,
            purge_disk=False,
            # As the dispatcher does at the end of a recycle. A Resume waits
            # for it.
            also={
                "retirement_cleanup_pending": False,
                "retirement_last_result": None,
                "retirement_retry_after": None,
                GUEST_SILENCE_KEY: None,
                NOT_ASKED_KEY: None,
                DISK_STAYS_KEY: None,
            },
            # Only a person starts an ended Job again. For one that waits the
            # dispatcher would make the next VM, on an empty disk.
            disk_may_be_gone=row["owner_status"] in _TERMINAL_JOB_STATUSES,
        )

    async def _close_recycle_of_an_earlier_vm(
        self, row: Any, answered: bool
    ) -> str | None:
        """Close a recycle whose VM is not the Job's current one, and is proven gone.

        The receipt says that its processes stopped, and it is written before the
        delete is sent. So the controller has to say that the VM is not there. Its
        disk needs no word: the Job's next VM took it, or will. Where the record does
        not say which VM it was, no VM at all may be there. Ask for the current one
        first (``answered``): its record has to say that it is over.

        None: it is closed. Otherwise why it is not, and what a person can do.
        """
        job_id, store = row["owner_id"], self._workspace_recovery_store
        job, stuck = await self._db.get_job(job_id) or {}, _NOT_OF_THIS_VM
        context = as_object(job.get("context"))
        current = as_object(context.get("vm"))
        of_the_current = current.get(
            "retirement_cleanup_pending"
        ) is True and not names_its_vm(current)
        for record in vm_records(context):
            generation, uid = record.get("provision_generation"), record.get("vm_uid")
            if generation in {None, row["job_vm_generation"]}:
                continue
            exact = names_its_vm(record)
            if not exact and of_the_current:
                continue
            if not await store.job_vm_processes_stopped(job_id, generation):
                continue
            async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                left = await self._provisioner.what_is_left_of_job_vm(
                    job_id, generation
                )
                if left is None:
                    stuck = _NO_ANSWER
                    continue
                other = left["stranger"] or {}
                same = uid is not None and other.get("uid") == uid
                if left["machine"] or same:
                    # A person has to delete it: no release takes a VM that is not
                    # the current one.
                    named = f" (UID {uid})" if uid is not None else ""
                    stuck = (
                        f"its VM agent-vm-{job_id}{named} or the machine of that VM is "
                        "still there, and SRW does not delete it any more. Delete this "
                        "VM by hand"
                    )
                    if same or left["takes_disk"] is not False:
                        stuck += (
                            ", but copy its files out first: its disk can go with it"
                        )
                    continue
                if exact:
                    identity = await self._provisioner.capture_vm_teardown_identity(
                        job_id, record=record
                    )
                elif other.get("kind") == "VirtualMachine" or not answered:
                    continue
                else:
                    identity = VMTeardownIdentity(generation, None, row["pvc_uid"])
            cleanup = await store.take_over_job_vm_recycle(
                row["id"], job_id, identity, any_vm=not exact
            )
            if cleanup is not None:
                await self._complete_destructive_cleanup(cleanup, outcome="completed")
                return None
            if not exact and await store.job_vm_is_charged(job_id):
                stuck = _STILL_CHARGED
        return stuck

    def _report_stuck_recycle(self, row: Any, why: str | None) -> None:
        """Name it once for each reason. One answer that is missing is no reason."""
        asked_twice = row["id"] in self._unanswered_recycles
        self._unanswered_recycles.discard(row["id"])
        if why == _NO_ANSWER:
            self._unanswered_recycles.add(row["id"])
            why = why if asked_twice else None
        if (
            why is None
            or not row["lasts"]
            or (row["id"], why) in self._reported_recycles
        ):
            return
        self._reported_recycles.add((row["id"], why))
        logger.warning(
            "VM clean-up %s of job %s does not go on, and the job gets no other VM "
            "before it is done: %s",
            row["id"],
            row["owner_id"],
            why,
        )

    async def _recycle_is_open(
        self, row: Any, identity: VMTeardownIdentity, result: str
    ) -> None:
        """Note why the recycle of an ended Job is not done. Its Resume says it."""
        if (
            row["source"] not in VM_RECYCLE_SOURCES
            or row["owner_status"] not in _TERMINAL_JOB_STATUSES
        ):
            return
        if result != row["job_vm_result"]:
            await self._merge_vm_record(
                "job", row["owner_id"], identity, {"retirement_last_result": result}
            )

    async def _finish_open_delete(
        self,
        row: Any,
        identity: VMTeardownIdentity,
        cleanup: Any,
        *,
        purge_disk: bool,
        also: Mapping[str, Any] | None = None,
        disk_may_be_gone: bool = False,
    ) -> bool:
        owner_kind, owner_id = row["owner_kind"], row["owner_id"]
        store = self._workspace_recovery_store
        from orchestrator.services.vm_workspace_recovery_store import (
            prepare_vm_cleanup_resource,
        )

        await prepare_vm_cleanup_resource(store, cleanup)
        async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
            outcome = await self._provisioner.release_vm_captured(
                owner_id,
                identity,
                purge_disk=purge_disk,
                entity_type=owner_kind,
                capture_snapshot=False,
                record_deleted_status=False,
                # The VM of a keep retires: its guest was asked to stop before.
                **({} if purge_disk else {"stop_without_guest": True}),
                **({"disk_may_be_gone": True} if disk_may_be_gone else {}),
                **vm_cleanup_kwargs(cleanup),
            )
            if outcome.disposition != "completed":
                await self._recycle_is_open(row, identity, outcome.disposition)
                return False
            if not purge_disk and await self._its_disk_stays(
                owner_kind, owner_id, identity
            ):
                return False
            disk_is_gone = (
                disk_may_be_gone
                and await self._provisioner.rootdisk_went_with_vm(owner_kind, owner_id)
                is True
            )
        if purge_disk:
            await self._merge_vm_record(
                owner_kind, owner_id, identity, {"status": "deleted", "rootdisk": None}
            )
        else:
            await self._record_kept_disk(
                owner_kind, owner_id, identity, also=also, disk_is_gone=disk_is_gone
            )
        await self._complete_destructive_cleanup(cleanup, outcome="completed")
        return True

    def _report_open_delete(self, row: Any) -> None:
        ended = _TERMINAL_JOB_STATUSES | _TERMINAL_THREAD_STATUSES
        if row["owner_status"] in ended or row["id"] in self._reported_admissions:
            return
        self._reported_admissions.add(row["id"])
        logger.warning(
            "VM clean-up %s of %s %s is open but its owner is %s: no disk is "
            "deleted, and no other clean-up or VM of this owner can start until "
            "it has ended",
            row["id"],
            row["owner_kind"],
            row["owner_id"],
            row["owner_status"],
        )

    async def reap_orphans(self) -> int:
        """Backstop GC: delete VMs whose owning row is gone from BOTH tables.

        The instance path enumerates VMs FROM the jobs/threads rows
        (``_fetch_vm_rows``), so a VM whose row was deleted never surfaces as
        an ``Instance`` — it is invisible, not merely un-reapable. Only the
        backend inventory (``vm_provisioner.list_vms``) can still see it.
        This once-per-tick sweep reaps a listed VM only when
          - its name encodes a valid UUID (``agent-vm-<uuid>``),
          - it is older than the shared orphan grace (never reap an in-flight
            provision whose row hasn't landed yet), and
          - the id has NO row in ``jobs`` NOR ``threads`` — a row of ANY
            status means the instance path / dispatcher owns the VM.
        A DB error skips the VM (unknown ≠ gone), and ``list_vms() is None``
        means the inventory is unavailable (old controller, docker pool) —
        return 0, do not treat as empty. Delete via the job-keyed path: the
        controller keys teardown purely by id (``agent-vm-<id>``), and with
        the row gone the job/thread distinction is unknowable and irrelevant.

        Delete-path coverage for VMs lives in ``delete_job`` (release while
        the row exists); this sweep closes the crash/failure window. See
        knowledge-history/done/deleted_job_orphans_workspace_pod.md.
        """
        if not self._provisioner_available() or self._db is None:
            return 0
        # Both ride the same tick rather than adding a second scheduler. An
        # owner that ended meanwhile leaves the first one with a kept disk.
        await self.settle_open_deletes()
        await self.purge_kept_disks()
        try:
            async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                vms = await self._provisioner.list_vms(include_teardown_identity=True)
        except Exception:
            logger.exception("VM orphan sweep: list failed")
            return 0
        if not vms:
            return 0
        reaped = 0
        for vm in vms:
            if not isinstance(vm, dict):
                continue
            entity_id = vm.get("entity_id") or ""
            try:
                uuid.UUID(entity_id)
            except (ValueError, AttributeError, TypeError):
                continue  # not one of ours — never touch it
            age = _vm_age_seconds(vm.get("created_at"))
            if age is None or age < orphan_grace_seconds():
                continue
            try:
                async with self._db.acquire() as conn:
                    row_exists = await conn.fetchval(
                        """
                        SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1::uuid)
                            OR EXISTS (SELECT 1 FROM threads WHERE id = $1::uuid)
                        """,
                        entity_id,
                    )
            except Exception:
                logger.exception(
                    "VM orphan sweep: row lookup failed for %s — skipping",
                    entity_id,
                )
                continue
            if row_exists:
                continue
            generation = vm.get("provision_generation")
            vm_uid = vm.get("vm_uid")
            rootdisk_uid = vm.get("rootdisk_pvc_uid")
            if (
                not isinstance(generation, str)
                or not isinstance(vm_uid, str)
                or not isinstance(rootdisk_uid, str)
            ):
                logger.warning(
                    "VM orphan sweep: inventory lacks authenticated identity "
                    "for %s — preserving it",
                    entity_id,
                )
                continue
            identity = VMTeardownIdentity(
                provision_generation=generation,
                vm_uid=vm_uid,
                rootdisk_pvc_uid=rootdisk_uid,
            )
            try:
                cleanup = await self._admit_destructive_cleanup(
                    owner_kind="job",
                    owner_id=entity_id,
                    identity=identity,
                    source="orphan_delete",
                    purge_disk=True,
                )
                if cleanup is None:
                    continue
                replayed = completed_cleanup_outcome(cleanup)
                if replayed is not None:
                    outcome = VMTeardownResult(replayed, replayed == "completed")
                else:
                    async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                        outcome = await self._provisioner.delete_orphan_vm_captured(
                            entity_id,
                            identity,
                            purge_disk=True,
                            **vm_cleanup_kwargs(cleanup),
                        )
                if outcome.disposition in {
                    "completed",
                    "identity_superseded",
                }:
                    await self._complete_destructive_cleanup(
                        cleanup, outcome=outcome.disposition
                    )
                if outcome.deleted:
                    reaped += 1
                    logger.warning(
                        "Orphan VM reaped: %s (no jobs/threads row, age %.0fs)",
                        vm.get("vm_name") or entity_id,
                        age,
                    )
            except Exception:
                logger.exception("Orphan VM delete failed: %s", entity_id)
        return reaped

    async def _kept_disks(self) -> list[Any]:
        """The kept rootdisks of ended Jobs that have no VM. All pages: most of
        them can be disks that may not go."""
        found: list[Any] = []
        after = None
        while True:
            async with self._db.acquire() as conn:
                page = await conn.fetch(
                    f"""
                    SELECT id::text AS id, status::text AS status,
                           execution_lane,
                           context->'vm' AS vm_context,
                           jsonb_build_object(
                               'vm', context->'vm',
                               'snapshot', context->'snapshot',
                               $4::text, context->$4::text) AS context,
                           {OTHER_WRITERS_SQL} AS other_writers,
                           EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions a
                               JOIN vm_resource_cleanup_stop_receipts s
                                 ON s.cleanup_admission_id=a.id
                               WHERE a.owner_kind='job' AND a.owner_id=jobs.id
                                 AND a.source<>ALL($5::text[])
                                 AND s.stop_evidence->>'pvc_disposition'='retained'
                           ) AS delete_refused,
                           EXISTS(SELECT 1 FROM vm_workspace_cleanup_admissions a
                               WHERE a.owner_kind='job' AND a.owner_id=jobs.id
                                 AND a.source='lifecycle_vm_kept_disk'
                                 AND a.completed_at IS NULL) AS purge_admitted
                    FROM jobs
                    WHERE status = ANY($1::text[])
                      AND context->'vm'->>'rootdisk' = 'kept'
                      AND COALESCE(context->'vm'->>'status','') = ANY($2::text[])
                      AND execution_lane IS DISTINCT FROM 'stateless'
                      AND COALESCE(context->'_job_terminal_vm_cleanup'->>'retention_policy','') <> '4'
                      AND NOT EXISTS (SELECT 1 FROM vm_job_cancel_retention_authorities a
                          WHERE a.job_id=jobs.id AND a.policy_version=4 AND NOT
                          public.vm_job_cancel_retention_discharged(a.cleanup_admission_id))
                      AND NOT EXISTS (SELECT 1 FROM vm_idle_operations retained
                          WHERE retained.owner_kind='job' AND retained.owner_id=jobs.id
                            AND retained.provision_generation::text=jobs.context->'vm'->>'provision_generation'
                            AND retained.pvc_uid::text=jobs.context->'vm'->>'rootdisk_pvc_uid'
                            -- A final review was approved, or the Job ended in
                            -- its sleep: a person deletes that disk.
                            AND (retained.storage_disposition='retention_unknown'
                                OR retained.phase='superseded')
                            -- Not one that gave its VM back to the ordinary end.
                            AND NOT (retained.phase='superseded' AND retained.reason
                                IS NOT DISTINCT FROM 'disk_goes_with_vm'))
                      AND ($3::uuid IS NULL OR id > $3::uuid)
                    ORDER BY id
                    LIMIT 100
                    """,
                    list(_TERMINAL_JOB_STATUSES),
                    ["", *_TORN_DOWN_VM_STATUSES, *_PARKED_VM_STATUSES],
                    after,
                    WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
                    list(KEEPS_THAT_DELETE_ACCEPTS),
                )
            found += page or []
            if len(page or []) < 100:
                return found
            after = page[-1]["id"]

    async def purge_kept_disks(self) -> int:
        """Reclaim rootdisks kept for a recovery that is never coming.

        Layer 2 of the rootdisk GC (knowledge-base/knowledge/features/vm_persistent_rootdisk.md
        D4). The normal lifecycle is covered by layer 1: a terminal
        release/delete purges the disk with its VM. This catches the gap —
        a job that was crash-recovered (disk kept) and then cancelled or
        failed *without* a live VM, so no delete ever ran and 20 Gi sits
        there indefinitely.

        **Jobs only, deliberately.** A thread's terminal status is ``ended``,
        which is also exactly the state a suspended-but-resumable session sits
        in — a kept disk there is the session's workspace waiting for a resume,
        not a leak. The disk of a Session goes when a person deletes it.

        The marker is cleared only after a delete the provisioner accepted, so
        a failed purge stays on the worklist instead of being silently
        forgotten. A DB error reclaims nothing: unknown is not terminal.

        The marker outlives the next VM's start, so a VM the reaper still lists
        is left to the reaper: it saves first, and it waits for an open IDE.

        A disk goes only when its files are proven saved (``job_vm_final_save``).
        The others stay until a person deletes the Job, each named once in the
        log.
        """
        if not self._provisioner_available() or self._db is None:
            return 0
        try:
            rows = await self._kept_disks()
        except Exception:
            logger.exception("Kept-disk sweep: query failed")
            return 0

        purged = 0
        for row in rows:
            # SQL owns the normal filter; retain an exact application-side
            # belt for mocked/stale readers and future query refactors.
            if row.get("execution_lane") == "stateless":
                continue
            job_id = row["id"] if isinstance(row, dict) else row.get("id")
            if not job_id:
                continue
            context = _coerce_jsonb(row.get("context"))
            # An admitted purge is finished: open, it holds Resume and Delete.
            if (
                not row.get("purge_admitted")
                and job_disk_decision(
                    context,
                    store_configured=self._store_configured(),
                    others=row.get("other_writers"),
                )
                != "purge"
            ):
                await self._report_unsaved(
                    job_id,
                    "Rootdisk of ended job %s is kept: it is not proven that its "
                    "files were saved. "
                    + (
                        "It cannot be freed yet: an earlier clean-up kept it in a way "
                        "that Delete does not accept"
                        if row.get("delete_refused")
                        else "Delete the Job to free it"
                    ),
                    claim=claim_digest(context),
                    reported=unsaved_was_reported(context),
                )
                continue
            if self._completion_lifecycle is None:
                try:
                    # Idempotent: a VM that is already gone 404s, which the
                    # provisioner treats as success, and the disk still goes.
                    async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                        identity = await self._provisioner.capture_vm_teardown_identity(
                            str(job_id), entity_type="job"
                        )
                        cleanup = await self._admit_destructive_cleanup(
                            owner_kind="job",
                            owner_id=str(job_id),
                            identity=identity,
                            source="kept_disk",
                            purge_disk=True,
                        )
                        if cleanup is None:
                            continue
                        replayed = completed_cleanup_outcome(cleanup)
                        if replayed is not None:
                            outcome = VMTeardownResult(
                                replayed, replayed == "completed"
                            )
                        else:
                            outcome = await self._provisioner.release_vm_captured(
                                str(job_id),
                                identity,
                                purge_disk=True,
                                entity_type="job",
                                capture_snapshot=False,
                                **vm_cleanup_kwargs(cleanup),
                            )
                    if outcome.disposition in {
                        "completed",
                        "identity_superseded",
                    }:
                        await self._complete_destructive_cleanup(
                            cleanup, outcome=outcome.disposition
                        )
                    if not outcome.deleted:
                        continue
                    await self._db.merge_vm_context(job_id, {"rootdisk": None})
                    purged += 1
                    logger.info("Kept rootdisk reclaimed for terminal job %s", job_id)
                except Exception:
                    logger.exception("Kept-disk purge failed for job %s", job_id)
                continue
            vm_context = _coerce_jsonb(row.get("vm_context"))
            inst = Instance(
                kind=self.kind,
                id=str(vm_context.get("vm_name") or f"vm-job-{str(job_id)[:12]}"),
                bound_to=str(job_id),
                metadata={
                    "scope": "job",
                    "job_status": str(row.get("status")),
                    "execution_lane": str(row.get("execution_lane") or "pinned"),
                    "provision_generation": vm_context.get("provision_generation"),
                    "vm_uid": vm_context.get("vm_uid"),
                    "rootdisk_pvc_uid": vm_context.get("rootdisk_pvc_uid"),
                },
            )
            async with self.lifecycle_action(inst, source="kept_disk") as permit:
                if not permit.local or not await self._permit_external(permit):
                    continue
                identity = inst.metadata.get("_completion_lifecycle_vm_identity")
                if not isinstance(identity, VMTeardownIdentity):
                    continue
                try:
                    cleanup = await self._admit_destructive_cleanup(
                        owner_kind="job",
                        owner_id=str(job_id),
                        identity=identity,
                        source="kept_disk",
                        purge_disk=True,
                        permit=permit,
                    )
                    if cleanup is None:
                        continue
                    # Idempotent: a VM that is already gone 404s, which the
                    # provisioner treats as success, and the disk still goes.
                    replayed = completed_cleanup_outcome(cleanup)
                    if replayed is not None:
                        outcome = VMTeardownResult(replayed, replayed == "completed")
                    else:
                        async with asyncio.timeout(LIFECYCLE_EXTERNAL_TIMEOUT_SECONDS):
                            outcome = await self._provisioner.release_vm_captured(
                                str(job_id),
                                identity,
                                purge_disk=True,
                                **vm_cleanup_kwargs(cleanup),
                            )
                    if outcome.disposition in {
                        "completed",
                        "identity_superseded",
                    }:
                        await self._complete_destructive_cleanup(
                            cleanup, outcome=outcome.disposition
                        )
                    if not await self._permit_external(permit):
                        continue
                    if outcome.disposition == "identity_superseded":
                        permit.skip("vm_identity_superseded", settled=True)
                        continue
                    if outcome.disposition == "retry_pending":
                        permit.skip("vm_retirement_retry_pending", settled=True)
                        continue
                    if not outcome.deleted:
                        continue
                    await self._db.merge_vm_context(job_id, {"rootdisk": None})
                    if not await self._permit_external(permit):
                        continue
                    permit.complete()
                    purged += 1
                    logger.info("Kept rootdisk reclaimed for terminal job %s", job_id)
                except Exception:
                    logger.exception("Kept-disk purge failed for job %s", job_id)
        return purged

    async def _admit_destructive_cleanup(
        self,
        *,
        owner_kind: str,
        owner_id: str,
        identity: VMTeardownIdentity,
        source: str,
        purge_disk: bool,
        permit: LifecycleActionPermit | None = None,
    ) -> Any | None:
        """Serialize an exact VM delete/prune before controller side effects."""

        pinned_retention_held = getattr(
            type(self._db), "pinned_ready_cancel_retention_held", None
        )
        if (
            purge_disk
            and owner_kind == "job"
            and pinned_retention_held
            and await pinned_retention_held(self._db, owner_id)
        ):
            if isinstance(permit, LifecycleActionPermit):
                permit.skip("pinned_ready_cancel_retention_held", settled=True)
            return None

        if purge_disk and owner_kind == "job":
            from orchestrator.services.vm_idle_lifecycle import (
                retained_terminal_rootdisk,
            )

            if await retained_terminal_rootdisk(
                self._db,
                job_id=owner_id,
                generation=identity.provision_generation,
                pvc_uid=identity.rootdisk_pvc_uid,
            ):
                logger.info(
                    "Kept rootdisk purge held for terminal review job %s", owner_id
                )
                if isinstance(permit, LifecycleActionPermit):
                    permit.skip("retained_terminal_rootdisk", settled=True)
                return None

        if purge_disk and owner_kind == "job" and self._store_configured():
            # Afterwards the archive is all there is.
            try:
                await save_is_there(
                    self._db,
                    self._snapshot,
                    job_id=owner_id,
                    generation=identity.provision_generation,
                )
            except Exception as exc:
                logger.info(
                    "VM of job %s stays: the store does not say whether it has the "
                    "save: %r",
                    owner_id,
                    exc,
                )
                if isinstance(permit, LifecycleActionPermit):
                    permit.skip("snapshot_store_unclear", settled=True)
                return None

        parsed_owner_id, parsed_pvc_uid, request_id, resource_intent = (
            lifecycle_vm_cleanup_identity(
                owner_kind=owner_kind,
                owner_id=owner_id,
                identity=identity,
                source=source,
                purge_disk=purge_disk,
            )
        )
        try:
            cleanup = await self._workspace_recovery_store.acquire_cleanup_permit(
                owner_kind=owner_kind,
                owner_id=parsed_owner_id,
                pvc_uid=parsed_pvc_uid,
                request_id=request_id,
                source=f"lifecycle_vm_{source}"[:64],
                intent_digest=cleanup_intent_digest(resource_intent),
                **({"ended_owner_only": True} if purge_disk else {}),
                **(
                    {
                        "purges_job_disk": True,
                        "store_configured": self._store_configured(),
                    }
                    if purge_disk and owner_kind == "job"
                    else {}
                ),
            )
        except Exception:
            logger.exception(
                "VM cleanup admission unavailable for %s %s — preserving workspace",
                owner_kind,
                owner_id,
            )
            if isinstance(permit, LifecycleActionPermit):
                permit.skip("workspace_cleanup_admission_unavailable", settled=True)
            return None
        if cleanup.allowed:
            bound = bind_vm_cleanup_permit(
                cleanup, request_id=request_id, intent=resource_intent
            )
            from orchestrator.services.vm_workspace_recovery_store import (
                prepare_vm_cleanup_resource,
            )

            await prepare_vm_cleanup_resource(self._workspace_recovery_store, bound)
            return bound
        logger.info(
            "VM cleanup held for %s %s (%s)",
            owner_kind,
            owner_id,
            cleanup.reason or "workspace_recovery_unresolved",
        )
        if isinstance(permit, LifecycleActionPermit):
            permit.skip("workspace_recovery_hold", settled=True)
        return None

    async def _admit_ended_job_keep(
        self, inst: Instance, identity: VMTeardownIdentity, permit: Any
    ) -> Any | None:
        """Admit the release of an ended Job's VM whose disk is kept.

        Under the source of the Job's own end, because only after such a keep
        PostgreSQL accepts the later purge of the disk and the delete of the
        Job. A crash leaves it to the minute pass over ended Jobs.
        """
        job_id = str(inst.bound_to)
        reason = None
        cleanup = None
        if await self._db.pinned_ready_cancel_retention_held(job_id):
            reason = "pinned_ready_cancel_retention_held"
        else:
            try:
                cleanup = await acquire_vm_cleanup_permit(
                    self._workspace_recovery_store,
                    owner_kind="job",
                    owner_id=job_id,
                    identity=identity,
                    source="job_terminal_vm_release",
                    purge_disk=False,
                    ended_owner_only=True,
                    purges_job_disk=await self._takes_its_disk(inst, identity)
                    is not False,
                    store_configured=self._store_configured(),
                )
            except WorkspaceRecoveryControlConflict as exc:
                # The Job's end has its own purge of this VM open.
                reason = exc.code
        if cleanup is not None and not cleanup.allowed:
            reason = cleanup.reason or "workspace_recovery_unresolved"
        elif cleanup is not None and inst.metadata.get("terminal_marker"):
            if not await self._db.bind_terminal_vm_cleanup_admission(
                job_id,
                expected_generation=identity.provision_generation,
                admission_id=cleanup.admission_id,
                pvc_uid=identity.rootdisk_pvc_uid,
            ):
                reason = "terminal_vm_cleanup_marker_changed"
        if reason is None:
            return cleanup
        logger.info("VM cleanup held for job %s (%s)", job_id, reason)
        if isinstance(permit, LifecycleActionPermit):
            permit.skip(reason, settled=True)
        return None

    async def _complete_destructive_cleanup(
        self, cleanup: Any, *, outcome: str
    ) -> None:
        admission_id = getattr(cleanup, "admission_id", None)
        if admission_id is None:
            return
        try:
            from orchestrator.services.vm_workspace_recovery_store import (
                complete_vm_cleanup_permit,
            )

            await complete_vm_cleanup_permit(
                self._workspace_recovery_store,
                cleanup,
                outcome=outcome,
                provisioner=self._provisioner,
            )
        except Exception:
            # Physical deletion does not settle the durable permit or charge.
            # Preserve the owner's context and incomplete lifecycle action on
            # native guard/connection failures as well as domain refusals.
            logger.exception(
                "VM cleanup admission %s could not be completed", admission_id
            )
            raise

    # -------------------------------------------------------------------------
    # Internals
    # -------------------------------------------------------------------------

    def _provisioner_available(self) -> bool:
        # VMProvisioner deliberately closes ``is_available`` in external mode:
        # that property is the create/admission gate.  The lifecycle manager is
        # different -- it must keep observing and retiring exact-generation VMs
        # which predate external-create containment.  Use the provisioner's
        # explicitly narrower existing-runtime capability here; creation callers
        # continue to gate on ``is_available`` at their own call sites.
        return bool(getattr(self._provisioner, "lifecycle_available", False))

    async def _fetch_vm_rows(self) -> list[dict[str, Any]]:
        """Pull both job-bound and thread-bound VMs.

        VMs aren't a fleet-wide K8s object you can list_namespaced_pod;
        each backend (NATS / HTTP controller / KubeVirt / Docker)
        tracks them differently. The orchestrator's authoritative view
        is the ``vm`` JSONB on jobs and threads, so we read from there.
        """
        if self._db is None:
            return []
        rows: list[dict[str, Any]] = []
        try:
            async with self._db.acquire() as conn:
                job_rows = await conn.fetch(
                    f"""
                    SELECT id, status, context, updated_at, freeze_data,
                           execution_lane,
                           (assigned_agent_id IS NULL) AS unassigned,
                           (freeze_data IS NULL) AS freeze_free,
                           CASE WHEN status = ANY($1::text[])
                                 AND NOT COALESCE(
                                     context->'vm'->>'status', '') = ANY($2::text[])
                                THEN {OTHER_WRITERS_SQL} END AS other_writers,
                           {CANCELLED_AGENT_WORKS_SQL} AS agent_works,
                           status <> ALL($1::text[])
                               AND {live_talk_sql("jobs.id")} AS live_talk
                    FROM jobs
                    WHERE context->'vm' IS NOT NULL
                      AND context->'vm' <> '{{}}'::jsonb
                    """,
                    list(_TERMINAL_JOB_STATUSES),
                    list(_TORN_DOWN_VM_STATUSES),
                )
                thread_rows = await conn.fetch(
                    """
                    SELECT id, status, execution_lane, total_turns, metadata
                    FROM threads
                    WHERE metadata->'vm' IS NOT NULL
                      AND metadata->'vm' <> '{}'::jsonb
                    """
                )
        except Exception:
            logger.exception("Failed to query VMs for lifecycle")
            return []

        for r in job_rows:
            ctx = _coerce_jsonb(r.get("context"))
            vm_ctx = _coerce_jsonb(ctx.get("vm"))
            if not vm_ctx:
                continue
            if ctx.get("inherits_parent_workspace") in (True, "true"):
                # Works in its parent's VM. Only the parent's row owns it.
                continue
            # Mirror get_dispatchable_jobs: created/paused + unassigned +
            # freeze-free == the dispatcher owns this VM's bring-up. Carried to
            # is_reapable so the reaper hands off a resuming VM (see there).
            # Deliberately NOT mirrored: the operator pause hold. A held job
            # is waiting for its explicit resume, which must land on this VM.
            dispatchable = (
                r.get("status") in ("created", "paused")
                and bool(r.get("unassigned"))
                and bool(r.get("freeze_free"))
            )
            rows.append(
                {
                    "scope": "job",
                    "bound_id": str(r["id"]),
                    "owner_status": r.get("status"),
                    "owner_updated_at": r.get("updated_at"),
                    "execution_lane": r.get("execution_lane"),
                    "job_dispatchable": dispatchable,
                    "agent_works": r.get("agent_works") is True,
                    "live_talk": r.get("live_talk") is True,
                    # Carried for the infra_transient reap carve-out: a job
                    # paused for a DB-blip retry must keep its VM, or the retry
                    # resumes into an empty workspace. (Defect 1b)
                    "job_freeze_data": _coerce_jsonb(r.get("freeze_data")),
                    "vm_ctx": vm_ctx,
                    "ide_session_status": _coerce_jsonb(ctx.get("ide_session")).get(
                        "status"
                    ),
                    "job_saves": (
                        self._ended_job_state(ctx, r.get("other_writers"))
                        if r.get("status") in _TERMINAL_JOB_STATUSES
                        else waiting_save_state(ctx)
                    ),
                }
            )
        for r in thread_rows:
            md = _coerce_jsonb(r.get("metadata"))
            vm_ctx = _coerce_jsonb(md.get("vm"))
            if not vm_ctx:
                continue
            rows.append(
                {
                    "scope": "thread",
                    "bound_id": str(r["id"]),
                    "owner_status": r.get("status"),
                    "execution_lane": r.get("execution_lane"),
                    "vm_ctx": vm_ctx,
                    "ide_session_status": _coerce_jsonb(md.get("ide_session")).get(
                        "status"
                    ),
                    "total_turns": r.get("total_turns") or 0,
                }
            )
        return rows

    def _ended_job_state(self, context: dict[str, Any], others: Any) -> dict[str, Any]:
        """What the reaper must know about the files of an ended Job."""
        vm = as_object(context.get("vm"))
        return {
            "disk_decision": job_disk_decision(
                context, store_configured=self._store_configured(), others=others
            ),
            "found_disk": vm.get("rootdisk_pvc_uid") if was_only_found(vm) else None,
            "snapshot_attempts": save_tries(context),
            "save_retry_at": save_retry_at(context),
            "claim_digest": claim_digest(context),
            "unsaved_reported": unsaved_was_reported(context),
            "terminal_marker": context.get("_job_terminal_vm_cleanup") is not None,
        }

    def _row_to_instance(self, row: dict[str, Any]) -> Instance | None:
        scope = row["scope"]
        bound_id = row["bound_id"]
        vm_ctx = row["vm_ctx"]
        # Already torn down / restorable-on-demand, or parked after a
        # provisioning failure → not a live instance the reconciler should act
        # on. Skip so reap/drift/crash don't loop on a VM whose teardown is
        # already in flight (_TORN_DOWN_VM_STATUSES) or that the dispatcher is
        # deliberately holding parked (_PARKED_VM_STATUSES), or that was never
        # made and is being proven gone (vm_thread_legacy_absence).
        if (
            vm_ctx.get("status") in _TORN_DOWN_VM_STATUSES | _PARKED_VM_STATUSES
            or failed_vm_generation(vm_ctx) is not None
            or vm_was_only_wanted(vm_ctx)
        ):
            return None
        # Identity: prefer a backend-native id when present, otherwise
        # synthesize one from scope+bound_id so the reconciler can
        # log/distinguish even before the backend assigns one.
        vm_native_id = (
            vm_ctx.get("vm_name") or vm_ctx.get("name") or vm_ctx.get("ssh_host")
        )
        inst_id = vm_native_id or f"vm-{scope}-{bound_id[:12]}"
        version = _extract_sha(vm_ctx.get("vm_image"))
        metadata: dict[str, Any] = {
            "scope": scope,
            "execution_lane": row.get("execution_lane"),
            # Backend-native id (None if only the synthesized fallback exists) —
            # the live-child guard matches critic subjobs on it. A critic
            # inherits the parent's context.vm, so its native id equals this
            # one; a delegation child on its own VM does not.
            "vm_native_id": vm_native_id,
            "provision_generation": vm_ctx.get("provision_generation"),
            "vm_status": vm_ctx.get("status"),
            "ssh_host": vm_ctx.get("ssh_host") or vm_ctx.get("host"),
            "ssh_port": vm_ctx.get("ssh_port") or vm_ctx.get("port"),
            "provisioner": vm_ctx.get("provisioner"),
            "ide_session_status": row.get("ide_session_status"),
            # Reap-path inputs (mirror WorkspaceInstanceManager).
            "last_snapshot_turns": vm_ctx.get("last_snapshot_turns"),
            "snapshot_attempts": vm_ctx.get("snapshot_attempts") or 0,
            **(row.get("job_saves") or {}),
        }
        if self._completion_lifecycle is not None:
            metadata.update(
                {
                    "vm_uid": vm_ctx.get("vm_uid"),
                    "rootdisk_pvc_uid": vm_ctx.get("rootdisk_pvc_uid"),
                    "identity_authenticated": (
                        vm_ctx.get("identity_authenticated") is True
                    ),
                    "identity_provision_generation": vm_ctx.get(
                        "identity_provision_generation"
                    ),
                }
            )
        if scope == "job":
            metadata["job_status"] = row.get("owner_status")
            metadata["job_updated_at"] = row.get("owner_updated_at")
            metadata["job_dispatchable"] = bool(row.get("job_dispatchable"))
            metadata["agent_works"] = bool(row.get("agent_works"))
            metadata["live_talk"] = bool(row.get("live_talk"))
            metadata["job_freeze"] = row.get("job_freeze_data") or {}
        else:
            metadata["thread_status"] = row.get("owner_status")
            metadata["total_turns"] = row.get("total_turns") or 0
        return Instance(
            kind=self.kind,
            id=inst_id,
            version=version,
            bound_to=bound_id,
            metadata=metadata,
        )

    async def _live_shared_child_exists(
        self, parent_job_id: str, vm_native_id: str | None
    ) -> bool:
        """True if a non-terminal child job shares this parent's VM.

        Scholars and critics carry ``inherits_parent_workspace`` and no VM record
        of their own, so that flag counts too.

        Mirrors ``WorkspaceInstanceManager._live_shared_child_exists``: a critic
        verification subjob inherits the parent's ``context.vm`` at spawn
        (``_trigger_verification_on_complete`` copies it) and SSHes into the
        *parent's* VM. Match on the VM's native id — the same
        ``vm_name / name / ssh_host`` COALESCE ``_row_to_instance`` uses for the
        instance id — which the critic's inherited copy reproduces exactly,
        whereas a delegation child (its own VM) does not, keeping the guard
        narrow. Fail-safe: on a DB error, assume shared (do not reap).
        """
        if self._db is None or not vm_native_id:
            return False
        try:
            async with self._db.acquire() as conn:
                return bool(
                    await conn.fetchval(
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM jobs
                            WHERE parent_job_id = $1::uuid
                              AND status NOT IN ('completed', 'failed', 'cancelled')
                              AND (context->>'inherits_parent_workspace' = 'true'
                                   OR COALESCE(
                                    context->'vm'->>'vm_name',
                                    context->'vm'->>'name',
                                    context->'vm'->>'ssh_host'
                                  ) = $2)
                        )
                        """,
                        parent_job_id,
                        vm_native_id,
                    )
                )
        except Exception:
            logger.exception(
                "Failed to check live shared child for VM %s (parent %s); "
                "assuming shared — not reaping",
                vm_native_id,
                parent_job_id,
            )
            return True
