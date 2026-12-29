"""VM lifecycle management for explicit same-cluster and external modes."""

import base64
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import partial
import ipaddress
import json
import logging
import math
import os
import time
from typing import Any, Literal, Optional
from uuid import UUID, uuid4

import asyncpg
import httpx

from orchestrator.services.workspace_binding import CANVAS_WORKSPACE_GENERATION_KEY
from orchestrator.services.managed_repository_process_retirement import (
    WorkspaceNotAsked,
    WorkspaceSilent,
    retire_managed_repository_processes,
)

from orchestrator.services.container_provisioner import (
    WorkspaceRuntimeAttestation,
    WorkspaceRuntimeAuthorityError,
    WorkspaceRuntimeRecoveryRequired,
)
from orchestrator.services.workspace_lifecycle import (
    WorkspaceNetworkUnavailable,
    workspace_network_tier,
)
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from shared.workspace_recovery import WorkspaceRecoveryCode
from orchestrator.services.nats_bridge import nats_bridge
from orchestrator.services.vm_lifecycle_auth import (
    AUTH_FIELD,
    configured_secret,
    sign_payload,
    unsigned_payload,
    verify_payload,
)
from orchestrator.services.vm_kept_disk import (
    VOLUME_MISSING,
    KeptDisk,
    KeptDiskNotThere,
    KeptDiskUnchecked,
    got_another_disk,
    namespace_of,
    refuse_without_its_disk,
    tell_session,
)
from orchestrator.services.vm_rootdisk_use import (
    KEPT_DISK_NOT_THERE_KEY,
    ROOTDISK_FOUND_KEY,
    DiskThatStays,
    of_its_maker,
    of_the_disk_before,
    of_the_vm_before,
    start_was_refused,
)
from shared.vm_disk_unusable import DISK_UNUSABLE

logger = logging.getLogger(__name__)

# As the controller says it (vm_controller/guest_stop.py).
GuestStop = Literal["clean", "killed", "unknown"]

_VALID_VM_MODES = frozenset({"off", "same-cluster", "external"})
_EXTERNAL_VM_PROVISIONING_UNAVAILABLE = (
    "external VM provisioning is disabled until an authenticated "
    "guest-management transport is available"
)
_warned_unset_vm_mode = False
_warned_invalid_vm_mode = False

# A VM whose guest does not answer is deleted from outside. Its launcher Pod may
# leave the API while the guest still runs: a Pod deleted by force is dropped
# without asking the node, and the kubelet stops its containers only when it
# hears of that. It then gives them the Pod's own grace period, not a fixed one
# (Kubernetes 1.36, kubelet ``calculateEffectiveGracePeriod``). So the machine
# counts as stopped only this long after it was first seen gone and its node in
# contact, with no break seen since.
_GUEST_SHUTDOWN_S = 180
_LAUNCHER_SHUTDOWN_S = 30  # KubeVirt 1.8 gives it the guest's grace + 15 + 15
STOP_WITHOUT_GUEST_SETTLE_S = (
    _GUEST_SHUTDOWN_S
    + _LAUNCHER_SHUTDOWN_S
    + 50  # a silent node still counts as Ready (node-monitor-grace-period)
    + 60  # longest wait before a kubelet lists its Pods again (client-go reflector)
    + 40  # margin, mainly for the kill itself
)
_STOP_WITHOUT_GUEST_KEY = "stop_without_guest"
_LAST_LAUNCHER_KEY = "last_launcher"
_OWNED_ROOTDISK_KEY = "rootdisk_goes_with_vm"
_DELETED_BY_PERSON = "deleted_by_person"
_ENDED_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})


@dataclass(frozen=True, slots=True)
class VMTeardownIdentity:
    """Immutable VM incarnation captured before a destructive lifecycle call."""

    provision_generation: str
    vm_uid: str | None
    rootdisk_pvc_uid: str | None
    ssh_host: str | None = None
    ssh_port: int | None = None
    ssh_host_key_fingerprint: str | None = None
    credential_runtime_started: bool | None = None
    launcher_node: Mapping[str, str] | None = None


@dataclass(frozen=True, slots=True)
class VMTeardownResult:
    """Bounded result distinguishing completion from identity supersession.

    For a VM whose guest does not answer: ``wait_s`` until its stop can be
    proven, or ``by_hand``, what it needs from somebody before it can go on:
    "start" the VM, bring back or remove its "node" (``node`` names it), only
    bring it back ("node_back"), or "settle" a VM that is gone and whose node
    nobody knows. "node_unread": the controller could not ask about the node,
    which can be over at the next try. ``not_asked``: why nobody could ask the guest.
    ``disk_is_gone``: the controller looked for the disk and did not find it.
    """

    disposition: str
    deleted: bool
    wait_s: int | None = field(default=None, compare=False)
    by_hand: str | None = field(default=None, compare=False)
    node: str | None = field(default=None, compare=False)
    not_asked: str | None = field(default=None, compare=False)
    disk_is_gone: bool = field(default=False, compare=False)


class VMTeardownUnproven(RuntimeError):
    """The VM of a Job is not released, and what its owner can do about it."""

    def __init__(self, disposition: str, outcome: object = None) -> None:
        super().__init__("VM exact teardown remains " + disposition)
        self.disposition = disposition
        known = outcome if isinstance(outcome, VMTeardownResult) else None
        self.wait_s = known and known.wait_s
        self.by_hand = known and known.by_hand
        self.node = known and known.node


@dataclass(frozen=True, slots=True)
class _VMTeardownProbe:
    """Authenticated observation used to reconcile an ambiguous delete."""

    disposition: str
    identity: VMTeardownIdentity | None = None
    rootdisk_identity_known: bool = False
    runtime_absence_known: bool = False
    vmi_absent: bool = False
    launcher_absent: bool = False
    retained_rootdisk: Mapping[str, Any] | None = None
    shutdown_grace_s: int | None = None
    launcher_node_ready_for_s: int = 0
    # The node that was asked for is not Ready, or not in the cluster any more.
    launcher_node_silent: bool = False
    launcher_node_removed: bool = False
    rootdisk_outlives_vm: bool | None = None
    ran_before: bool = False
    vmi_uid: str | None = None
    machine_started: str | None = None
    launcher_unscheduled: bool = False
    # The creation that made the disk, or that it has no such mark. None: the
    # controller did not say.
    rootdisk_made_by: str | None = None
    rootdisk_made_at: str | None = None
    # Whether the answer can be trusted to name the maker. An older controller
    # does not say it.
    rootdisk_maker_known: bool = False
    rootdisk_going: bool = False
    # Where the controller looked, when it says so.
    namespace: str | None = None
    # What has the name of the VM or of its disk and is not of this creation:
    # ``kind``, ``name`` and ``uid``, for the person who has to look for it.
    stranger: Mapping[str, Any] | None = None
    # How the guest ended, as far as the controller saw it. Never a proof.
    guest_stop: GuestStop = "unknown"

    @property
    def machine_absent(self) -> bool:
        return self.vmi_absent and self.launcher_absent


@dataclass(frozen=True, slots=True)
class _VMRecord:
    """What a VM's own record says after an answer about the VM was kept in it.

    Nothing may be concluded from it when ``saved`` is false.
    """

    context: Mapping[str, Any]
    note: dict[str, Any] | None
    marker: dict[str, Any] | None
    saved: bool


def _provision_generation(value: object) -> str | None:
    if not isinstance(value, str) or len(value) != 36:
        return None
    try:
        parsed = UUID(value)
    except (AttributeError, TypeError, ValueError):
        return None
    return value if str(parsed) == value else None


def _safe_vm_uid(value: object) -> str | None:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or len(value) > 256
        or any(character.isspace() for character in value)
    ):
        return None
    return value


def _launcher_node(value: object) -> dict[str, str] | None:
    if not isinstance(value, Mapping):
        return None
    name, uid = _safe_vm_uid(value.get("name")), _safe_vm_uid(value.get("uid"))
    return None if name is None or uid is None else {"name": name, "uid": uid}


def _guest_stop(value: object) -> GuestStop:
    return value if value in ("clean", "killed") else "unknown"


def _whole_seconds(value: object) -> int:
    return value if type(value) is int and value > 0 else 0


def _kubernetes_time(value: object) -> str | None:
    """A creation time in one spelling, so that two of them can be compared."""
    try:
        made = datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None
    if made is None or made.tzinfo is None:
        return None
    return made.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _seen_machine(answer: Mapping[str, Any]) -> dict[str, Any]:
    """The newest machine that a status answer shows, and its launcher's node.

    A launcher Pod can outlive its machine. Then it stands for it, unless there
    is a newer machine, which has no launcher yet.
    """
    machine = _safe_vm_uid(answer.get("vmi_uid"))
    launched = _safe_vm_uid(answer.get("launcher_vmi_uid"))
    started = _kubernetes_time(answer.get("vmi_created_at"))
    node = _launcher_node(answer.get("launcher_node"))
    unscheduled = answer.get("launcher_unscheduled") is True
    if machine is None or machine == launched:
        started = started or _kubernetes_time(answer.get("launcher_created_at"))
    elif launched is not None:
        node, unscheduled = None, False
    return {
        "vmi_uid": machine or launched,
        "machine_started": started,
        "launcher_unscheduled": unscheduled,
        "launcher_node": node,
    }


def _launcher_note(
    context: Mapping[str, Any], identity: VMTeardownIdentity
) -> dict[str, Any] | None:
    """The last machine seen of exactly this VM, and the node of its launcher."""
    note = context.get(_LAST_LAUNCHER_KEY)
    if (
        not isinstance(note, Mapping)
        or identity.vm_uid is None
        or note.get("generation") != identity.provision_generation
        or note.get("vm_uid") != identity.vm_uid
    ):
        return None
    return {
        "generation": identity.provision_generation,
        "vm_uid": identity.vm_uid,
        "vmi_uid": note.get("vmi_uid"),
        "started": _kubernetes_time(note.get("started")),
        "node": _launcher_node(note.get("node")),
        "unscheduled": note.get("unscheduled") is True,
    }


def _launcher_note_after(
    note: dict[str, Any] | None, vm_uid: str, probe: _VMTeardownProbe
) -> dict[str, Any] | None:
    """The note after an answer about exactly this VM.

    The newest machine counts, whichever answer comes last, and a launcher Pod
    counts without its machine too. ``unscheduled`` in the note: this is the only
    machine ever seen of the VM, and at the last look it had no node. A note with
    neither a node nor that says: the node that counts is not known.
    """
    identity, vmi_uid, started = probe.identity, probe.vmi_uid, probe.machine_started
    node = _launcher_node(identity.launcher_node)
    if vmi_uid is None and node is None:
        return note
    if note is not None:
        same = (
            vmi_uid == note["vmi_uid"]
            if vmi_uid is not None and note["vmi_uid"] is not None
            else node is not None and node == note["node"]
        )
        if same:
            vmi_uid, started = note["vmi_uid"] or vmi_uid, note["started"] or started
        elif started and note["started"] and started < note["started"]:
            return note
        if node is None and probe.launcher_unscheduled:
            # It has run nothing yet, so it hides no machine that had a node.
            if same or not note["unscheduled"]:
                return note
        elif node is None and same and note["node"] is not None:
            return note
    return {
        "generation": identity.provision_generation,
        "vm_uid": vm_uid,
        "vmi_uid": vmi_uid,
        "started": started,
        "node": node,
        "unscheduled": node is None and probe.launcher_unscheduled and note is None,
    }


def _never_ran(
    context: Mapping[str, Any],
    note: Mapping[str, Any] | None,
    probe: _VMTeardownProbe,
) -> bool:
    """Whether no guest of this VM ever ran.

    Either no machine was ever made, or the only one ever seen waits for a node
    in this very answer. A VM that lost its machine can look like one that never
    had any, so everything that says otherwise counts.
    """
    if probe.identity is None:
        return False
    generation = probe.identity.provision_generation
    if probe.launcher_unscheduled:
        return (
            note is not None
            and note["unscheduled"]
            and note["vmi_uid"] == probe.vmi_uid
            and _record_shows_no_start(context, generation, waiting=probe.vmi_uid)
        )
    return (
        probe.identity.credential_runtime_started is False
        and not probe.ran_before
        and note is None
        and _record_shows_no_start(context, generation)
    )


def _record_shows_no_start(
    context: Mapping[str, Any], generation: str, *, waiting: str | None = None
) -> bool:
    """Whether the record of this VM names no machine it ever had.

    An address and the machine of the provisioning phases are written only when a
    machine was seen, and are emptied for a new VM. The plain ``vmi_uid`` is not
    emptied: it can be that of an earlier VM. An unread record shows nothing.
    ``waiting`` is a machine that is known to have no node.
    """
    if _provision_generation(context.get("provision_generation")) != generation:
        return False
    phases = context.get("provisioning")
    seen = phases.get("identity") if isinstance(phases, Mapping) else None
    machine = seen.get("vmi_uid") if isinstance(seen, Mapping) else None
    return not context.get("ssh_host") and (not machine or machine == waiting)


def _outside_stop_settle_s(marker: Mapping[str, Any]) -> int:
    """How long the machine of this marker must have been gone."""
    longer = _whole_seconds(marker.get("shutdown_s")) - _GUEST_SHUTDOWN_S
    return STOP_WITHOUT_GUEST_SETTLE_S + max(0, longer)


def _disk_is_gone(probe: _VMTeardownProbe) -> bool:
    """Only its signed answer says so. No answer is none."""
    return (
        probe.identity is not None
        and probe.rootdisk_identity_known
        and probe.identity.rootdisk_pvc_uid is None
    )


def _outside_stop_wait(
    marker: Mapping[str, Any],
    note: Mapping[str, Any] | None,
    probe: _VMTeardownProbe,
    *,
    for_good: bool,
) -> VMTeardownResult:
    """Not proven yet: how long that takes when nothing comes in between.

    Without minutes when nobody can promise them: then it says who must help, or
    nothing when the node answers and the machine is still there.
    ``for_good``: see ``_outside_stop_is_proven``.
    """
    pending = partial(
        VMTeardownResult, "retry_pending", False, disk_is_gone=_disk_is_gone(probe)
    )
    settle_s = _outside_stop_settle_s(marker)
    now = time.time()
    sent_for_s = now - float(marker["sent_at"])
    if (
        note is not None
        and note["node"] is None
        and probe.disposition == "absent"
        and probe.machine_absent
    ):
        return pending(by_hand="settle")
    if for_good and marker.get("removed_at") is not None:
        left = settle_s - (now - float(marker["removed_at"]))
    elif marker.get("gone_at") is not None:
        gone_for_s = now - float(marker["gone_at"])
        left = settle_s - min(gone_for_s, probe.launcher_node_ready_for_s)
    elif sent_for_s < settle_s:
        left = settle_s
        if not probe.machine_absent:
            shutdown_s = _whole_seconds(marker.get("shutdown_s")) or _GUEST_SHUTDOWN_S
            left += max(0, shutdown_s + _LAUNCHER_SHUTDOWN_S - sent_for_s)
    elif probe.launcher_node_silent or probe.launcher_node_removed:
        return pending(
            by_hand="node" if for_good else "node_back",
            node=marker["node"]["name"],
        )
    elif probe.machine_absent and not probe.launcher_node_ready_for_s:
        return pending(by_hand="node_unread", node=marker["node"]["name"])
    else:
        left = 0
    # Time does not help a wait that is over and has proven nothing.
    wait_s = math.ceil(left) if left > 0 else None
    return pending(wait_s=wait_s)


def _safe_ssh_host_key_fingerprint(value: object) -> str | None:
    """Accept only a canonical OpenSSH SHA256 fingerprint."""

    if not isinstance(value, str) or not value.startswith("SHA256:"):
        return None
    encoded = value.removeprefix("SHA256:")
    if len(encoded) != 43:
        return None
    try:
        digest = base64.b64decode((encoded + "=").encode("ascii"), validate=True)
    except (UnicodeEncodeError, ValueError):
        return None
    return value if len(digest) == 32 else None


def _extract_vm_context(job: dict) -> dict:
    """Extract the vm sub-dict from a job's context."""
    ctx = job.get("context") or {}
    if isinstance(ctx, str):
        try:
            ctx = json.loads(ctx)
        except (json.JSONDecodeError, TypeError):
            ctx = {}
    return ctx.get("vm", {})


def rootdisk_went(vm: Mapping[str, Any]) -> bool:
    """Whether the present disk in this VM record goes, or went, with its VM."""
    noted = vm.get(_OWNED_ROOTDISK_KEY)
    return noted is not None and noted == vm.get("rootdisk_pvc_uid")


def job_vm_save_is_final(context: Mapping[str, Any]) -> bool:
    """True when the Job's save holds everything its VM has done.

    The save must be newer than the VM, and newer than the Job's last claim: a
    Job that waited may have been saved and then have worked on, on the same VM.
    That claim is known by its lease, which ends a few minutes after it, so a
    very short run counts as not saved. Saving it once more is harmless.

    It does not decide about a disk: see ``job_vm_final_save``.
    """
    snapshot = context.get("snapshot") or {}
    if (
        snapshot.get("status") != "available"
        or snapshot.get("source_type") != "vm"
        or snapshot.get("phase_number") is not None
    ):
        return False

    def epoch(value: Any) -> float:
        moment = datetime.fromisoformat(str(value))
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        return moment.timestamp()

    try:
        saved_at = epoch(snapshot.get("created_at"))
        work_began = float((context.get("vm") or {}).get("provisioned_at") or 0)
        claim = context.get(WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY)
        if claim is not None:
            # A pinned claim has the first one, a stateless claim the second.
            leases = [claim.get("lease_expires_at"), claim.get("queue_leased_until")]
            if not any(leases):
                return False
            work_began = max(work_began, *(epoch(lease) for lease in leases if lease))
    except (AttributeError, TypeError, ValueError):
        return False
    return saved_at >= work_began


def _extract_thread_vm_context(thread: dict) -> dict:
    """Extract the VM projection from one thread's durable metadata."""

    metadata = thread.get("metadata") or {}
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (json.JSONDecodeError, TypeError):
            metadata = {}
    return metadata.get("vm", {}) if isinstance(metadata, Mapping) else {}


def _http_lifecycle_query(
    payload: Mapping[str, Any], *, operation: str, secret: bytes | None
) -> dict[str, str]:
    """Encode an authenticated envelope into stable HTTP query fields."""

    signed = sign_payload(
        payload,
        direction="request",
        operation=operation,
        secret=secret,
    )
    auth = signed.get(AUTH_FIELD)
    if not isinstance(auth, Mapping):
        return {}
    return {
        "lifecycle_auth": str(auth["signature"]),
        "lifecycle_auth_issued_at": str(auth["issued_at"]),
        "lifecycle_auth_request_id": str(auth["request_id"]),
    }


def vm_persistent_rootdisk_enabled() -> bool:
    """Whether the VM controller keeps rootdisks across VM deletion.

    Mirrors the controller's own ``VM_PERSISTENT_ROOTDISK``; the orchestrator
    cannot observe the controller's config, so the two are set from the same
    Helm value and this is the orchestrator's copy. Read at call time rather
    than import so tests (and a config reload) see changes.

    **Enable the controller first.** Turning this on against a controller that
    still cascade-deletes disks would let VM session suspend tear a workspace
    down believing the files survive — they would not. The reverse order is
    harmless: the controller keeps disks nobody asks it to keep, and the
    delete-status handler records what actually happened either way.

    knowledge-base/knowledge/features/vm_persistent_rootdisk.md
    """
    return os.environ.get("VM_PERSISTENT_ROOTDISK", "false").strip().lower() in (
        "1",
        "true",
        "yes",
    )


class VMProvisioner:
    """Unified VM provisioner selected by the explicit ``VM_MODE`` contract."""

    def __init__(self):
        self._db: Optional[Any] = None
        self._phase_store = None
        self._snapshot_service: Optional[Any] = None
        self._vm_namespace: str = os.environ.get("VM_NAMESPACE", "agent-vms")
        self._default_vm_image: str = os.environ.get(
            "DEFAULT_VM_IMAGE",
            "ghcr.io/superhuman-remote-worker/srw-agent-vm-base:latest",
        )
        # HTTP controller transport (same-cluster, no NATS).
        self._controller_url: str = os.environ.get("VM_CONTROLLER_URL", "").rstrip("/")
        self._http_client: Optional[httpx.AsyncClient] = None
        self._http_timeout: float = float(os.environ.get("VM_CONTROLLER_TIMEOUT", "30"))
        self._lifecycle_hmac_secret = configured_secret()
        # Stops from outside that need a person, each named once in the log.
        self._reported_outside_stops: set[tuple[str, str]] = set()

    @property
    def is_available(self) -> bool:
        """Whether the backend required by the configured VM mode is available."""
        if self.mode == "same-cluster":
            return self._http_available
        if self.mode == "external":
            # Guest management/sudo over the legacy external NATS path is
            # intentionally contained.  A connected broker proves transport
            # reachability, not authenticated authority for the selected VM.
            # Existing exact-generation lifecycle probes may still use the
            # bridge during a bounded cleanup, but no new VM may be admitted.
            return False
        return False

    @property
    def unavailable_reason(self) -> str | None:
        """Return a stable operator-facing reason when provisioning is closed."""

        mode = self.mode
        if mode == "external":
            return _EXTERNAL_VM_PROVISIONING_UNAVAILABLE
        if mode == "same-cluster" and not self._http_available:
            return "same-cluster VM controller URL is not configured"
        if mode == "off":
            return "VM provisioning is disabled by VM_MODE"
        return None

    @property
    def lifecycle_available(self) -> bool:
        """Whether an authenticated controller can manage an existing VM.

        External creation is contained above, but exact-generation status,
        deletion and orphan reaping remain necessary to retire VMs which
        predate that containment.  Callers must never use this wider signal
        to admit creation.
        """

        if self.mode == "external":
            return self._nats_available
        if self.mode == "same-cluster":
            return self._http_available
        return False

    @property
    def _http_available(self) -> bool:
        """True if a co-located VM controller HTTP endpoint is configured."""
        return self.mode == "same-cluster" and bool(self._controller_url)

    @property
    def _nats_available(self) -> bool:
        """True if external lifecycle transport is connected *and* authenticated.

        Broker reachability alone is not controller authority. Keep this check
        at the shared transport seam so direct list/status/delete callers cannot
        accidentally emit or trust the legacy unsigned lifecycle protocol.
        """

        return bool(
            self.mode == "external"
            and nats_bridge.is_available
            and nats_bridge.lifecycle_identity_authenticated is True
        )

    @property
    def _docker_available(self) -> bool:
        """True if QEMU-in-Docker VMs are configured."""
        from orchestrator.services.docker_provisioner import docker_provisioner

        return len(docker_provisioner.vm_hosts) > 0

    @property
    def mode(self) -> str:
        """Return ``off``, ``same-cluster``, or ``external`` from ``VM_MODE``."""
        global _warned_invalid_vm_mode, _warned_unset_vm_mode

        raw_mode = os.environ.get("VM_MODE")
        if raw_mode is None:
            if not _warned_unset_vm_mode:
                logger.warning("VM_MODE is unset; VM provisioning is disabled")
                _warned_unset_vm_mode = True
            return "off"
        mode = raw_mode.strip().lower()
        if mode not in _VALID_VM_MODES:
            if not _warned_invalid_vm_mode:
                logger.warning(
                    "Invalid VM_MODE=%r; VM provisioning is disabled", raw_mode
                )
                _warned_invalid_vm_mode = True
            return "off"
        return mode

    async def _current_provision_generation(
        self, entity_type: str, entity_id: str
    ) -> str | None:
        """Read the durable generation used to fence lifecycle commands."""

        context = await self._current_vm_context(entity_type, entity_id)
        return _provision_generation(context.get("provision_generation"))

    async def _current_vm_context(
        self, entity_type: str, entity_id: str
    ) -> Mapping[str, Any]:
        """The owner's VM record, or an empty one when it cannot be read."""

        return (await self._current_owner(entity_type, entity_id))[1]

    async def _current_owner(
        self, entity_type: str, entity_id: str
    ) -> tuple[bool, Mapping[str, Any]]:
        """Whether this is a Job that ended, and the owner's VM record."""

        if not self._db:
            return False, {}
        try:
            if entity_type == "thread":
                row = await self._db.get_thread(entity_id)
                metadata = row.get("metadata") if isinstance(row, Mapping) else None
                if isinstance(metadata, str):
                    metadata = json.loads(metadata)
                context = metadata.get("vm") if isinstance(metadata, Mapping) else None
            else:
                row = await self._db.get_job(entity_id)
                context = _extract_vm_context(row) if isinstance(row, dict) else None
            ended = (
                entity_type == "job"
                and isinstance(row, Mapping)
                and row.get("status") in _ENDED_JOB_STATUSES
            )
            return ended, context if isinstance(context, Mapping) else {}
        except Exception:
            logger.exception(
                "Could not read current VM record of %s %s", entity_type, entity_id
            )
            return False, {}

    async def _set_context_if_generation(
        self,
        entity_type: str,
        entity_id: str,
        generation: str,
        updates: dict,
        *,
        require_status_not_ready: bool = False,
    ) -> bool:
        if entity_type == "thread":
            return await self._set_thread_vm_context_if_generation(
                entity_id,
                generation,
                updates,
                require_status_not_ready=require_status_not_ready,
            )
        return await self._set_vm_context_if_generation(
            entity_id,
            generation,
            updates,
            require_status_not_ready=require_status_not_ready,
        )

    async def _of_its_maker(
        self,
        entity_type: str,
        entity_id: str,
        generation: str,
        data: Mapping[str, Any],
    ) -> dict[str, Any]:
        """What the record of this VM learns from who made the disk it names."""
        made_by = data.get("rootdisk_made_by")
        record: Mapping[str, Any] = {"provision_generation": generation}
        if made_by and made_by != generation:
            record = await self._current_vm_context(entity_type, entity_id)
        return of_its_maker(record, str(data["rootdisk_pvc_uid"]), made_by)

    async def _persist_status_identity(
        self,
        entity_type: str,
        entity_id: str,
        data: Mapping[str, Any],
        *,
        phase_token=None,
    ) -> bool:
        """Persist query-discovered identities only from authenticated evidence."""

        if data.get("_identity_authenticated") is not True:
            return False
        generation = _provision_generation(data.get("provision_generation"))
        if generation is None:
            return False
        updates: dict[str, Any] = {}
        for key in ("vm_name", "namespace"):
            # Where nothing was found is not where the VM was.
            if isinstance(data.get(key), str) and data.get("status") != "not_found":
                updates[key] = data[key]
        vm_uid = _safe_vm_uid(data.get("vm_uid"))
        if vm_uid is not None:
            updates.update(
                {
                    "vm_uid": vm_uid,
                    "identity_authenticated": True,
                    "identity_provision_generation": generation,
                }
            )
        if (root_uid := _safe_vm_uid(data.get("rootdisk_pvc_uid"))) is not None:
            updates["rootdisk_pvc_uid"] = root_uid
            updates |= await self._of_its_maker(
                entity_type, entity_id, generation, data
            )
        if (vmi_uid := _provision_generation(data.get("vmi_uid"))) is not None:
            updates["vmi_uid"] = vmi_uid
        if (
            fingerprint := _safe_ssh_host_key_fingerprint(
                data.get("ssh_host_key_fingerprint")
            )
        ) is not None:
            updates["ssh_host_key_fingerprint"] = fingerprint
        if type(data.get("credential_runtime_started")) is bool:
            updates["credential_runtime_started"] = data["credential_runtime_started"]
        if entity_type == "job" and self._phase_store is not None:
            if phase_token is None:
                return False
            disposition = await self._phase_store.apply_status(
                phase_token,
                data,
                identity_updates=updates,
            )
            merged = disposition in {"observed", "unproven"}
        else:
            merged = await self._set_context_if_generation(
                entity_type,
                entity_id,
                generation,
                updates,
            )

        if merged and entity_type == "job" and root_uid is not None:
            binding = await self._storage_context(entity_id)
            if binding is not None:
                from orchestrator.services.retained_vm_workspaces import record_created

                await record_created(
                    self._db,
                    entity_id,
                    binding,
                    root_uid,
                    namespace=data.get("namespace"),
                )
        return merged

    # =========================================================================
    # Lifecycle
    # =========================================================================

    def connect(
        self,
        db: Any,
        snapshot_service: Optional[Any] = None,
    ) -> None:
        """Initialize the provisioner.

        Args:
            db: PostgresDB instance for job context updates.
            snapshot_service: Optional SnapshotService for archival before deletion.
        """
        self._db = db
        self._snapshot_service = snapshot_service
        if getattr(db, "supports_vm_phase_observations", False) is True:
            from orchestrator.services.vm_provisioning_phases import (
                VMProvisioningPhaseStore,
            )

            self._phase_store = VMProvisioningPhaseStore(db)

        if self._http_available:
            self._http_client = httpx.AsyncClient(
                base_url=self._controller_url,
                timeout=self._http_timeout,
            )

        mode = self.mode
        logger.info("VM provisioner configured with VM_MODE=%s", mode)
        if mode == "external":
            logger.warning("VM provisioner unavailable: %s", self.unavailable_reason)
        elif self._http_available:
            logger.info(
                "VM provisioner ready: same-cluster HTTP mode (controller=%s)",
                self._controller_url,
            )
        else:
            logger.info("VM provisioner unavailable for VM_MODE=%s", mode)

    async def disconnect(self) -> None:
        """Close the HTTP client (if any)."""
        if self._http_client is not None:
            try:
                await self._http_client.aclose()
            except Exception:
                logger.debug("Error closing VM controller HTTP client", exc_info=True)
            self._http_client = None

    async def _set_vm_context_if_generation(
        self,
        job_id: str,
        generation: str,
        updates: dict,
        *,
        require_status_not_ready: bool = False,
    ) -> bool:
        if not self._db:
            return False
        try:
            if not require_status_not_ready:
                return bool(
                    await self._db.merge_vm_context_if_provision_generation(
                        job_id, generation, updates
                    )
                )
            return bool(
                await self._db.merge_vm_context_if_provision_generation(
                    job_id,
                    generation,
                    updates,
                    require_status_not_ready=require_status_not_ready,
                )
            )
        except Exception:
            logger.exception(
                "Failed to update generation-guarded VM context for job %s", job_id
            )
            return False

    # =========================================================================
    # Public API
    # =========================================================================

    async def attest_workspace_runtime(
        self,
        job_id: str,
        *,
        entity_type: str = "job",
    ) -> WorkspaceRuntimeAttestation:
        """Attest one VM endpoint and exact live incarnation.

        The lifecycle controller is the Kubernetes authority here instead of a
        second direct custom-object client in the orchestrator.  Its signed
        status operation freshly reads the VM and VMI (including
        ``activePods``), while the durable row supplies the server-owned SSH
        endpoint and admitted host-key pin.  A second durable reread after the
        controller observation closes the ordinary stale-read window before a
        caller uses this attestation for remote mutation.
        """

        if (
            not (self._http_available or self._nats_available)
            or self._lifecycle_hmac_secret is None
            or self._db is None
        ):
            raise WorkspaceRuntimeAuthorityError(
                "VM Kubernetes authority is unavailable"
            )

        if entity_type not in {"job", "thread"}:
            raise WorkspaceRuntimeAuthorityError("VM workspace owner type is invalid")

        try:
            row = (
                await self._db.get_thread(job_id)
                if entity_type == "thread"
                else await self._db.get_job(job_id)
            )
        except Exception as exc:
            raise WorkspaceRuntimeAuthorityError(
                "VM workspace context probe failed"
            ) from exc
        if not isinstance(row, dict):
            raise WorkspaceRuntimeAuthorityError("VM workspace owner is unavailable")
        context = (
            _extract_thread_vm_context(row)
            if entity_type == "thread"
            else _extract_vm_context(row)
        )

        generation = _provision_generation(context.get("provision_generation"))
        if generation is None:
            raise WorkspaceRuntimeAuthorityError("VM provision generation is malformed")
        if (
            context.get("identity_authenticated") is not True
            or _provision_generation(context.get("identity_provision_generation"))
            != generation
        ):
            raise WorkspaceRuntimeAuthorityError(
                "VM workspace identity is unauthenticated"
            )
        expected_vm_uid = _safe_vm_uid(context.get("vm_uid"))
        if expected_vm_uid is None:
            raise WorkspaceRuntimeAuthorityError("VM UID is unavailable")
        expected_launcher_uid = _provision_generation(context.get("active_pod_uid"))
        if expected_launcher_uid is None:
            raise WorkspaceRuntimeAuthorityError("VM launcher Pod UID is malformed")
        expected_registration_id = context.get("ssh_registration_id")
        if (
            not isinstance(expected_registration_id, str)
            or not expected_registration_id
            or expected_registration_id != expected_registration_id.strip()
            or len(expected_registration_id) > 128
        ):
            raise WorkspaceRuntimeAuthorityError(
                "VM SSH registration identity is unavailable"
            )
        fingerprint = _safe_ssh_host_key_fingerprint(
            context.get("ssh_host_key_fingerprint")
        )
        if fingerprint is None:
            raise WorkspaceRuntimeAuthorityError(
                "VM SSH host-key fingerprint is malformed"
            )

        # Do not use query_status(): it intentionally strips the authenticated
        # response marker and persists selected telemetry. Mutation attestation
        # is read-only and must see the transport's proof directly.
        if self._http_available:
            observed = await self._query_http(
                job_id,
                provision_generation=generation,
            )
        else:
            observed = await nats_bridge.query_vm_status(
                job_id,
                provision_generation=generation,
            )
        if not isinstance(observed, Mapping) or (
            observed.get("_identity_authenticated") is not True
        ):
            raise WorkspaceRuntimeAuthorityError(
                "VM controller status is unauthenticated"
            )
        observed_generation = _provision_generation(
            observed.get("provision_generation")
        )
        if observed_generation is not None and observed_generation != generation:
            raise WorkspaceRuntimeRecoveryRequired(
                "VM provision generation changed",
                recovery_code=WorkspaceRecoveryCode.REPLACEMENT_OBSERVED,
            )
        if observed_generation != generation:
            raise WorkspaceRuntimeAuthorityError("VM provision generation changed")
        observed_vm_uid = _safe_vm_uid(observed.get("vm_uid"))
        if observed_vm_uid is not None and observed_vm_uid != expected_vm_uid:
            raise WorkspaceRuntimeRecoveryRequired(
                "VM UID changed",
                recovery_code=WorkspaceRecoveryCode.REPLACEMENT_OBSERVED,
            )
        if observed_vm_uid != expected_vm_uid:
            raise WorkspaceRuntimeAuthorityError("VM UID changed")
        if observed.get("ready") is False:
            raise WorkspaceRuntimeRecoveryRequired(
                "VM is not Kubernetes-ready",
                recovery_code=WorkspaceRecoveryCode.RUNTIME_NOT_READY,
            )
        if observed.get("ready") is not True:
            raise WorkspaceRuntimeAuthorityError("VM is not Kubernetes-ready")

        launcher_uid = _provision_generation(observed.get("active_pod_uid"))
        if launcher_uid is not None and launcher_uid != expected_launcher_uid:
            raise WorkspaceRuntimeRecoveryRequired(
                "VM launcher Pod UID changed",
                recovery_code=WorkspaceRecoveryCode.REPLACEMENT_OBSERVED,
            )
        if launcher_uid != expected_launcher_uid:
            raise WorkspaceRuntimeAuthorityError("VM launcher Pod UID changed")

        observed_vmi_uid = _provision_generation(observed.get("vmi_uid"))
        expected_vmi_uid = _provision_generation(context.get("vmi_uid"))
        if (
            observed_vmi_uid is not None
            and expected_vmi_uid is not None
            and observed_vmi_uid != expected_vmi_uid
        ):
            raise WorkspaceRuntimeRecoveryRequired(
                "VM VMI UID changed",
                recovery_code=WorkspaceRecoveryCode.REPLACEMENT_OBSERVED,
            )
        exact_vmi_uid = (
            observed_vmi_uid if observed_vmi_uid == expected_vmi_uid else None
        )
        observed_pvc_uid = _provision_generation(observed.get("rootdisk_pvc_uid"))
        expected_pvc_uid = _provision_generation(context.get("rootdisk_pvc_uid"))
        if (
            observed_pvc_uid is not None
            and expected_pvc_uid is not None
            and observed_pvc_uid != expected_pvc_uid
        ):
            raise WorkspaceRuntimeRecoveryRequired(
                "VM rootdisk PVC UID changed",
                recovery_code=WorkspaceRecoveryCode.REPLACEMENT_OBSERVED,
            )
        exact_pvc_uid = (
            observed_pvc_uid if observed_pvc_uid == expected_pvc_uid else None
        )

        observed_pod_ip = observed.get("pod_ip")
        if (
            not isinstance(observed_pod_ip, str)
            or not observed_pod_ip
            or observed_pod_ip != observed_pod_ip.strip()
        ):
            raise WorkspaceRuntimeAuthorityError("VM pod IP is unavailable")
        try:
            canonical_pod_ip = str(ipaddress.ip_address(observed_pod_ip))
        except ValueError as exc:
            raise WorkspaceRuntimeAuthorityError("VM pod IP is malformed") from exc
        if canonical_pod_ip != observed_pod_ip:
            raise WorkspaceRuntimeAuthorityError("VM pod IP is malformed")

        raw_host = context.get("ssh_host")
        if self._http_available:
            host = observed_pod_ip
            if raw_host != host or context.get("pod_ip") not in {None, host}:
                raise WorkspaceRuntimeAuthorityError("VM SSH endpoint changed")
        else:
            # External mode reaches the guest through its generation-CASed
            # daemon endpoint, not the launcher Pod IP. The exact admitted host
            # key still cryptographically binds that endpoint to this VM.
            host = raw_host
        if (
            not isinstance(host, str)
            or not host
            or host != host.strip()
            or len(host) > 512
            or any(character.isspace() for character in host)
        ):
            raise WorkspaceRuntimeAuthorityError("VM SSH endpoint is unavailable")
        raw_port = context.get("ssh_port")
        if (
            isinstance(raw_port, bool)
            or not isinstance(raw_port, (int, str))
            or not str(raw_port).isdigit()
            or not 1 <= int(raw_port) <= 65535
        ):
            raise WorkspaceRuntimeAuthorityError("VM SSH port is unavailable")
        port = int(raw_port)

        # The controller read above is external I/O. Re-read the durable owner
        # immediately afterwards and require every authority-bearing field to
        # remain exact before returning a mutation target.
        try:
            current_row = (
                await self._db.get_thread(job_id)
                if entity_type == "thread"
                else await self._db.get_job(job_id)
            )
        except Exception as exc:
            raise WorkspaceRuntimeAuthorityError(
                "VM workspace authority revalidation failed"
            ) from exc
        if not isinstance(current_row, dict):
            raise WorkspaceRuntimeAuthorityError("VM workspace owner changed")
        current = (
            _extract_thread_vm_context(current_row)
            if entity_type == "thread"
            else _extract_vm_context(current_row)
        )
        if (
            _provision_generation(current.get("provision_generation")) != generation
            or current.get("identity_authenticated") is not True
            or _provision_generation(current.get("identity_provision_generation"))
            != generation
            or _safe_vm_uid(current.get("vm_uid")) != expected_vm_uid
            or _provision_generation(current.get("active_pod_uid")) != launcher_uid
            or _provision_generation(current.get("vmi_uid")) != expected_vmi_uid
            or _provision_generation(current.get("rootdisk_pvc_uid"))
            != expected_pvc_uid
            or current.get("ssh_registration_id") != expected_registration_id
            or _safe_ssh_host_key_fingerprint(current.get("ssh_host_key_fingerprint"))
            != fingerprint
            or current.get("ssh_host") != host
            or int(current.get("ssh_port") or 0) != port
        ):
            raise WorkspaceRuntimeAuthorityError("VM workspace authority changed")

        return WorkspaceRuntimeAttestation(
            backing_id=f"k8s-vmi:{launcher_uid}",
            workspace_generation=generation,
            runtime_incarnation=launcher_uid,
            ssh_host_key_fingerprint=fingerprint,
            host=host,
            pod_ip=observed_pod_ip,
            port=port,
            vm_uid=expected_vm_uid,
            launcher_pod_uid=launcher_uid,
            vmi_uid=exact_vmi_uid,
            rootdisk_pvc_uid=exact_pvc_uid,
        )

    async def _storage_context(self, job_id):
        if self._db is None or not callable(getattr(self._db, "get_job", None)):
            return None
        job = await self._db.get_job(job_id)
        if not isinstance(job, Mapping):
            return None
        value = _extract_vm_context(job).get("workspace_storage")
        if value is None:
            return None
        from shared.vm_workspace_storage import storage_binding

        binding = storage_binding(value)
        # Context carries transport data, not the right to select a disk. Prove
        # this Job's durable reservation before signing any storage reference.
        row = await self._db.fetchrow(
            """SELECT i.generation,i.pvc_uid,i.backend_state FROM srw_execution_specs s
            JOIN srw_execution_workspace_bindings b ON b.execution_id=s.id
            JOIN srw_workspace_instances i ON i.id=b.instance_id
            WHERE s.work_kind='Job' AND s.work_id=$1 AND i.id=$2 AND i.recipe->>'backend'='vm'""",
            UUID(str(job_id)),
            UUID(binding["uid"]),
        )
        from orchestrator.services.retained_vm_workspaces import object_value

        recorded = object_value(row["backend_state"]).get("storage", {}) if row else {}
        if (
            not row
            or binding["generation"] > row["generation"]
            or any(
                binding[key] != recorded.get(key)
                for key in ("uid", "owner_id", "owner_kind")
            )
        ):
            raise ValueError(
                "VM context lacks retained workspace reservation authority."
            )
        # The authenticated response pins the PVC after its first allocation.
        uid = _extract_vm_context(job).get("rootdisk_pvc_uid")
        if uid:
            binding["pvc_uid"] = uid
        if (
            row["pvc_uid"]
            and binding["pvc_uid"]
            and row["pvc_uid"] != binding["pvc_uid"]
        ):
            raise ValueError(
                "Retained VM context has a different captured PVC identity."
            )
        binding["pvc_uid"] = row["pvc_uid"] or binding["pvc_uid"]
        return storage_binding(binding)

    async def release_workspace_storage(self, binding):
        return await self._workspace_storage_action(binding, "release-workspace")

    async def _workspace_storage_action(self, binding, operation):
        from shared.vm_workspace_storage import storage_binding

        if not self._http_available or self._lifecycle_hmac_secret is None:
            return False
        payload = sign_payload(
            {"workspace_storage": storage_binding(binding)},
            direction="request",
            operation=operation,
            secret=self._lifecycle_hmac_secret,
        )
        response = await self._http_client.post(
            "/workspace-disks/"
            + ("release" if operation == "release-workspace" else "detach"),
            json=payload,
        )
        data = response.json()
        if not isinstance(data, Mapping) or not verify_payload(
            data,
            direction="response",
            operation=operation,
            secret=self._lifecycle_hmac_secret,
            expected_correlation_id=payload[AUTH_FIELD]["request_id"],
        ):
            return False
        response.raise_for_status()
        return data.get("deleted") is True

    async def _record_retained_detach(self, job_id, binding):
        if binding is not None:
            job = await self._db.get_job(job_id)
            if not job or job["status"] not in {"completed", "failed", "cancelled"}:
                return
            pending = await self._db.fetchval(
                "SELECT EXISTS(SELECT 1 FROM srw_workspace_instances i JOIN srw_execution_specs s ON s.id=i.execution_id WHERE i.id=$1 AND i.generation=$2 AND i.status IN ('Reserved','Attached') AND s.work_kind='Job' AND s.work_id=$3)",
                UUID(binding["uid"]),
                binding["generation"],
                UUID(str(job_id)),
            )
            if not pending or not await self._workspace_storage_action(
                binding, "detach-workspace"
            ):
                return
            from orchestrator.services.retained_vm_workspaces import record_detached

            await record_detached(self._db, job_id, binding)

    async def _validate_preparation(self, entity_id, entity_type, preparation):
        from shared.workspace_preparation import validate_request
        from orchestrator.services.vm_workspace_config import vm_provisioning_options

        preparation = validate_request(preparation)
        if (
            self.mode != "same-cluster"
            or self._lifecycle_hmac_secret is None
            or self._db is None
        ):
            raise ValueError(
                "Workspace preparation requires authenticated same-cluster hosting."
            )
        work = await (
            self._db.get_job(entity_id)
            if entity_type == "job"
            else self._db.get_thread(entity_id)
        )
        if not isinstance(work, Mapping):
            raise ValueError("Preparation execution is unavailable.")
        if entity_type == "job" and work.get("status") not in {
            "created",
            "processing",
            "paused",
        }:
            raise ValueError("Terminal work cannot start workspace preparation.")
        options = await vm_provisioning_options(
            self._db, "Job" if entity_type == "job" else "Session", work
        )
        if options.get("preparation") != preparation:
            raise ValueError("Preparation does not match the admitted execution.")
        return preparation

    async def preparation_operation(self, action, values):
        if (
            action not in {"list", "delete", "cancel", "prepare"}
            or not self._http_available
            or self._lifecycle_hmac_secret is None
        ):
            raise ValueError("Authenticated VM preparation hosting is unavailable.")
        operation = "preparation-" + action
        payload = sign_payload(
            values,
            direction="request",
            operation=operation,
            secret=self._lifecycle_hmac_secret,
        )
        response = await self._http_client.post(
            "/workspace-preparations/" + action, json=payload
        )
        data = response.json()
        if not isinstance(data, Mapping) or not verify_payload(
            data,
            direction="response",
            operation=operation,
            secret=self._lifecycle_hmac_secret,
            expected_correlation_id=payload[AUTH_FIELD]["request_id"],
        ):
            raise ValueError("Preparation response authentication failed.")
        response.raise_for_status()
        return unsigned_payload(data)

    async def create_vm(
        self,
        job_id: str,
        agent_config: str = "worker_base",
        vm_image: Optional[str] = None,
        cpu_cores: int = 8,
        memory: str = "16Gi",
        description: str = "",
        fresh: bool = True,
        disk_size: Optional[str] = None,
        initialization: dict | None = None,
        workspace_storage: dict | None = None,
        preparation: dict | None = None,
        network_profile: dict | None = None,
        idle_wake_id: str | None = None,
    ) -> bool | dict[str, Any]:
        """Create a VM for a job.

        Uses the transport selected by ``VM_MODE``. The compose-only Docker
        fallback remains available for its existing local development path.

        Args:
            fresh: True (default) for a genuine (re)provision. False for a
                deferred-create poll re-issue — the controller answered
                ``waiting_golden`` (a shared golden image is importing) or
                ``waiting_capacity`` (the cluster VM cap is full, or the VM
                before this one still shuts down) or
                ``waiting_headscale`` (the mesh VPN is down, so a VM would be
                unreachable), no VM exists yet, and the dispatcher re-sends
                create as the poll. A poll must NOT reset the provision
                context: ``golden_wait_started_at`` /
                ``headscale_wait_started_at`` anchor those budgets across
                polls, and the context status must stay ``waiting_*`` (not
                flip to 'provisioning') so the decision logic keeps polling
                instead of burning boot-budget waits.
                ``provisioned_at`` alone is rolled forward so that when the
                golden completes and the create finally builds the VM, the boot
                budget starts from ≈ that moment, not from the first poll.

        Returns:
            The controller response when HTTP accepted the request, otherwise
            the transport's boolean acknowledgement.
        """
        protocol_enabled = (
            self.mode == "same-cluster"
            and os.getenv("VM_CREATION_RETRY_ENABLED", "false").lower() == "true"
        )
        if idle_wake_id is not None and (not protocol_enabled or not fresh):
            from orchestrator.services.vm_creation_retry_store import (
                VMCreationRetryConflict,
            )

            raise VMCreationRetryConflict("idle_wake_unproven")
        if protocol_enabled or (
            self.mode == "same-cluster"
            and getattr(self._db, "supports_vm_creation_retry", False) is True
        ):
            from orchestrator.services.vm_creation_preflight import (
                VMCreationPreflightStore,
                _preflight,
                creation_preflight_response,
                idle_wake_predecessor,
                idle_wake_request,
                idle_wake_source_request,
            )
            from orchestrator.services.vm_creation_retry_store import (
                DURABLE_CREATION_IS_OFF,
                NoNextVM,
                VMCreationRetryConflict,
            )
            from orchestrator.services.vm_creation_request import (
                build_vm_creation_request,
            )
            from orchestrator.services.vm_thread_legacy_absence import (
                goes_on_without_a_record,
            )
            from shared.vm_resource_policy import configured_enforcement_required

            if self._db is None:
                raise VMCreationRetryConflict("creation_request_unproven")
            job = await self._db.get_job(job_id)
            context = (job.get("context") or {}) if isinstance(job, Mapping) else None
            context = json.loads(context) if isinstance(context, str) else context
            if not isinstance(context, Mapping):
                raise VMCreationRetryConflict("creation_request_unproven")
            vm = context.get("vm") or {}
            if not isinstance(vm, dict):
                raise VMCreationRetryConflict("creation_request_unproven")
            previous = _preflight(vm)
            if idle_wake_id is None and (
                vm.get("status") in {"suspending", "suspended"}
                or vm.get("_suspend_remote_io_closed") is not None
                or vm.get("idle_wake_operation_id") is not None
            ):
                raise VMCreationRetryConflict("idle_wake_unproven")
            if idle_wake_id is not None:
                try:
                    wake_uuid = UUID(idle_wake_id)
                    if str(wake_uuid) != idle_wake_id:
                        raise ValueError
                except (TypeError, ValueError) as exc:
                    raise VMCreationRetryConflict("idle_wake_unproven") from exc
                async with self._db.acquire() as conn:
                    wake = await conn.fetchrow(
                        "SELECT wake_generation,wake_request_id,pvc_uid FROM vm_idle_operations "
                        "WHERE id=$1 AND owner_kind='job' AND owner_id=$2 "
                        "AND phase IN ('waking','wake_held') AND closed_at IS NULL",
                        wake_uuid,
                        UUID(job_id),
                    )
                if wake is None or wake["wake_generation"] is None:
                    raise VMCreationRetryConflict("idle_wake_unproven")
                generation = str(wake["wake_generation"])
                if vm.get("idle_wake_operation_id") == idle_wake_id:
                    if (
                        previous is None
                        or previous["request"]["provision_generation"] != generation
                        or previous["request_id"] != str(wake["wake_request_id"])
                    ):
                        raise VMCreationRetryConflict("idle_wake_unproven")
                    request = previous["request"]
                else:
                    if (
                        vm.get("status") != "suspended"
                        or vm.get("idle_wake_operation_id") is not None
                    ):
                        raise VMCreationRetryConflict("idle_wake_unproven")
                    await self._its_kept_disk("job", job_id)
                    current_storage = None
                    if (
                        previous
                        and previous["request"].get("workspace_storage") is not None
                    ):
                        from orchestrator.services.retained_vm_workspaces import (
                            provision_binding,
                        )

                        current_storage = await provision_binding(self._db, job_id)
                    prior = idle_wake_predecessor(
                        vm,
                        job_id=job_id,
                        pvc_uid=str(wake["pvc_uid"]),
                        max_attempts=int(os.getenv("VM_PROVISION_MAX_ATTEMPTS", "3")),
                        current_storage=current_storage,
                    )
                    async with self._db.acquire() as conn:
                        source = await conn.fetchrow(
                            "SELECT * FROM vm_creation_retries "
                            "WHERE job_id=$1 AND provision_generation=$2",
                            UUID(job_id),
                            UUID(vm["provision_generation"]),
                        )
                    request = idle_wake_request(
                        prior,
                        resolved_request=idle_wake_source_request(vm, source),
                        generation=generation,
                        current_storage=current_storage,
                    )
                fresh_context = self._fresh_provision_ctx()
                fresh_context["provision_generation"] = generation
                preflight = await VMCreationPreflightStore(self._db).begin(
                    job_id=job_id,
                    request=request,
                    fresh_context=fresh_context,
                    max_attempts=int(os.getenv("VM_PROVISION_MAX_ATTEMPTS", "3")),
                    idle_wake_id=idle_wake_id,
                )
                return creation_preflight_response(preflight)
            if previous and (vm.get("status") != "deleted" or not protocol_enabled):
                if vm.get("idle_wake_operation_id") is not None:
                    raise VMCreationRetryConflict("idle_wake_unproven")
                if vm.get("status") == "deleted":
                    raise NoNextVM(DURABLE_CREATION_IS_OFF)
                # Existing operations keep their own authority even if admission
                # was disabled or today's defaults differ. No queue mutation.
                return creation_preflight_response(previous)
            if not protocol_enabled and (
                "_vm_creation_pending" in context or vm.get("creation_request_id")
            ):
                raise VMCreationRetryConflict("retry_protocol_unavailable")
            if protocol_enabled and previous is None:
                why = await goes_on_without_a_record(
                    self._db, job_id, context, fresh=fresh
                )
                if why is not None and configured_enforcement_required():
                    raise NoNextVM(why)
                protocol_enabled = why is None
            if protocol_enabled and not fresh:
                raise VMCreationRetryConflict("creation_request_unproven")
        if preparation is not None:
            preparation = await self._validate_preparation(job_id, "job", preparation)
        if workspace_storage is not None:
            from orchestrator.services.retained_vm_workspaces import provision_authority
            from shared.vm_workspace_storage import storage_binding

            workspace_storage = storage_binding(workspace_storage)
            if self.mode != "same-cluster" or self._lifecycle_hmac_secret is None:
                raise ValueError(
                    "Retained workspaces require authenticated same-cluster VM hosting."
                )
            authority = await provision_authority(self._db, job_id)
            if (
                authority is None
                or authority["storage"] != workspace_storage
                or authority.get("network_profile") != network_profile
            ):
                raise ValueError("Retained workspace attachment authority changed.")
        if initialization is not None:
            from shared.workspace_initialization import validate_initialization_request

            initialization = validate_initialization_request(initialization)
            if self.mode != "same-cluster":
                raise ValueError(
                    "Workspace initialization requires same-cluster VM hosting."
                )
        if self.mode == "external":
            # Refuse before generating/storing a provision generation.  A
            # false availability probe followed by a direct create call must
            # not leave a durable row pretending an unusable VM is pending.
            logger.warning("VM create refused: %s", self.unavailable_reason)
            return False
        disk = await self._its_kept_disk("job", job_id)
        if protocol_enabled:
            fresh_context = self._fresh_provision_ctx()
            network_tier = await self._resolve_network_tier(job_id, "job")
            request = build_vm_creation_request(
                job_id=job_id,
                agent_config=agent_config,
                vm_image=vm_image,
                cpu_cores=cpu_cores,
                memory=memory,
                description=description,
                network_tier=network_tier,
                provision_generation=fresh_context["provision_generation"],
                orchestrator_url=os.getenv("ORCHESTRATOR_URL"),
                disk_size=disk_size,
                initialization=initialization,
                workspace_storage=workspace_storage,
                preparation=preparation,
                network_profile=network_profile,
            )
            preflight = await VMCreationPreflightStore(self._db).begin(
                job_id=job_id,
                request=request,
                fresh_context=fresh_context,
                max_attempts=int(os.getenv("VM_PROVISION_MAX_ATTEMPTS", "3")),
                idle_wake_id=idle_wake_id,
            )
            return creation_preflight_response(preflight)
        # A (re)provisioned VM must start with a CLEAN reap counter and no stale
        # SSH endpoint. context.vm is *merged* (not replaced) across provisions,
        # so a prior incarnation's snapshot_attempts — which reaches the reaper's
        # max and makes attempts_exhausted instantly true, force-deleting the new
        # VM on its first tick — and its dead ssh_host would otherwise leak into
        # this fresh VM. provisioned_at anchors the dispatcher's provisioning
        # timeout. Runs before backend dispatch so every transport inherits it.
        if fresh:
            fresh_context = self._fresh_provision_ctx()
            fresh_context.update(
                initialization=initialization,
                workspace_storage=workspace_storage,
                preparation_request=preparation,
                preparation=None,
                preparation_wait_started_at=time.time()
                if preparation is not None
                else None,
                initialization_receipt=None,
                initialization_started_at=None,
                # The record is that of the VM before, which is ``deleted``. For
                # such a one no request is frozen, and none is sent.
                status=None,
                **await self._of_the_jobs_vm_before(job_id),
            )
            generation = fresh_context["provision_generation"]
            await self._set_vm_context(job_id, fresh_context)
        else:
            await self._set_vm_context(job_id, {"provisioned_at": time.time()})
            generation = await self._current_provision_generation("job", job_id)
        if self._nats_available:
            return await nats_bridge.request_vm_create(
                job_id=job_id,
                agent_config=agent_config,
                vm_image=vm_image,
                cpu_cores=cpu_cores,
                memory=memory,
                description=description,
                entity_type="job",
                set_provisioning=fresh,
                provision_generation=generation,
                **({"disk_size": disk_size} if disk_size is not None else {}),
                **(
                    {"initialization": initialization}
                    if initialization is not None
                    else {}
                ),
            )

        if self._http_available:
            created = await self._create_http(
                job_id=job_id,
                agent_config=agent_config,
                vm_image=vm_image,
                cpu_cores=cpu_cores,
                memory=memory,
                disk_size=disk_size,
                **(
                    {"workspace_storage": workspace_storage}
                    if workspace_storage is not None
                    else {}
                ),
                **({"preparation": preparation} if preparation is not None else {}),
                **(
                    {"initialization": initialization}
                    if initialization is not None
                    else {}
                ),
                description=description,
                entity_type="job",
                set_provisioning=fresh,
                provision_generation=generation,
            )
            if (
                got_another_disk(created, disk, "job", job_id)
                and self.answers_are_signed
            ):
                # The disk went after it was looked for.
                raise KeptDiskNotThere(disk, VOLUME_MISSING)
            return created

        # Docker Compose mode: assign from QEMU-in-Docker pool
        if self._docker_available:
            from orchestrator.services.docker_provisioner import docker_provisioner

            result = await docker_provisioner.assign_vm(job_id)
            return result is not None

        return False

    async def capture_vm_teardown_identity(
        self,
        job_id: str,
        *,
        entity_type: str = "job",
        record: Mapping[str, Any] | None = None,
    ) -> VMTeardownIdentity:
        """Capture one authenticated VM generation/UID tuple for replay.

        ``record``: that of an earlier VM of this Job, which is not its current one.

        The provision generation is mandatory on every backend.  Immutable VM
        and rootdisk UIDs are included only when the lifecycle controller has
        authenticated them for that exact generation; an unauthenticated guest
        report can never become teardown authority.
        """

        if not self._db:
            raise RuntimeError("VM teardown identity database is unavailable")
        if entity_type not in {"job", "thread"}:
            raise ValueError("VM teardown entity type is invalid")
        row = (
            await self._db.get_thread(job_id)
            if entity_type == "thread"
            else await self._db.get_job(job_id)
        )
        if not isinstance(row, dict):
            raise RuntimeError(f"VM teardown {entity_type} no longer exists")
        if entity_type == "thread":
            metadata = row.get("metadata") or {}
            if isinstance(metadata, str):
                metadata = json.loads(metadata)
            context = metadata.get("vm") if isinstance(metadata, Mapping) else None
            if not isinstance(context, Mapping):
                context = {}
        else:
            context = _extract_vm_context(row) if record is None else record
        generation = _provision_generation(context.get("provision_generation"))
        if generation is None:
            raise RuntimeError("VM teardown provision generation is unavailable")

        authenticated = (
            context.get("identity_authenticated") is True
            and _provision_generation(context.get("identity_provision_generation"))
            == generation
        )
        vm_uid = _safe_vm_uid(context.get("vm_uid")) if authenticated else None
        rootdisk_uid = (
            _safe_vm_uid(context.get("rootdisk_pvc_uid")) if authenticated else None
        )
        ssh_host = context.get("ssh_host")
        if (
            not isinstance(ssh_host, str)
            or not ssh_host
            or ssh_host != ssh_host.strip()
            or len(ssh_host) > 512
            or any(character.isspace() for character in ssh_host)
        ):
            ssh_host = None
        raw_ssh_port = context.get("ssh_port")
        ssh_port = (
            int(raw_ssh_port)
            if not isinstance(raw_ssh_port, bool)
            and isinstance(raw_ssh_port, (int, str))
            and str(raw_ssh_port).isdigit()
            and 1 <= int(raw_ssh_port) <= 65535
            else None
        )
        host_key_fingerprint = (
            _safe_ssh_host_key_fingerprint(context.get("ssh_host_key_fingerprint"))
            if authenticated
            else None
        )
        if vm_uid is None or rootdisk_uid is None:
            probe = await self._probe_vm_teardown_identity(job_id, generation)
            if probe.disposition == "unknown":
                raise RuntimeError("VM teardown identity probe is unavailable")
            if probe.disposition == "superseded":
                raise RuntimeError("VM teardown provision generation changed")
            if probe.identity is not None:
                probed_vm_uid = probe.identity.vm_uid
                probed_rootdisk_uid = probe.identity.rootdisk_pvc_uid
                if (
                    vm_uid is not None
                    and probed_vm_uid is not None
                    and vm_uid != probed_vm_uid
                ) or (
                    rootdisk_uid is not None
                    and probe.rootdisk_identity_known
                    and rootdisk_uid != probed_rootdisk_uid
                    # The disk of a VM that is gone may be gone too.
                    and (probed_rootdisk_uid or probe.disposition != "absent")
                ):
                    raise RuntimeError("VM teardown immutable identity changed")
                if vm_uid is None:
                    vm_uid = probed_vm_uid
                if rootdisk_uid is None and probe.rootdisk_identity_known:
                    rootdisk_uid = probed_rootdisk_uid
            if probe.disposition == "present" and (
                not probe.rootdisk_identity_known or rootdisk_uid is None
            ):
                raise RuntimeError("VM teardown rootdisk identity is unavailable")
        return VMTeardownIdentity(
            provision_generation=generation,
            vm_uid=vm_uid,
            rootdisk_pvc_uid=rootdisk_uid,
            ssh_host=ssh_host,
            ssh_port=ssh_port,
            ssh_host_key_fingerprint=host_key_fingerprint,
        )

    async def _probe_vm_teardown_identity(
        self,
        job_id: str,
        generation: str,
        *,
        workspace_storage: Mapping[str, Any] | None = None,
        controller_scope: Mapping[str, Any] | None = None,
        launcher_node: Mapping[str, str] | None = None,
        any_generation: bool = False,
    ) -> _VMTeardownProbe:
        """Probe the exact backend without collapsing absence into transport loss.

        ``launcher_node``: also ask for how long that node has been in contact.
        ``any_generation``: a VM of another creation is ``superseded``, and named,
        also where the answers are signed. Otherwise it is ``unknown`` there.
        """

        result: Mapping[str, Any] | None
        binding = await self._storage_context(job_id)
        if workspace_storage is not None:
            from shared.vm_workspace_storage import storage_binding

            try:
                captured = storage_binding(workspace_storage)
            except (KeyError, TypeError, ValueError):
                return _VMTeardownProbe("unknown")
            if binding != captured:
                return _VMTeardownProbe("unknown")
            binding = captured
        if self._nats_available:
            result = await nats_bridge.query_vm_status(
                job_id,
                provision_generation=generation,
                exact_absence=True,
                **({"workspace_storage": binding} if binding is not None else {}),
                **({"launcher_node": launcher_node} if launcher_node else {}),
                **({"any_generation": True} if any_generation else {}),
            )
        elif self._http_available:
            result = await self._query_http(
                job_id,
                provision_generation=generation,
                exact_absence=True,
                **({"workspace_storage": binding} if binding is not None else {}),
                **({"launcher_node": launcher_node} if launcher_node else {}),
                **({"any_generation": True} if any_generation else {}),
            )
        else:
            return _VMTeardownProbe("unknown")

        if not isinstance(result, Mapping):
            return _VMTeardownProbe("unknown")
        if controller_scope is not None:
            reported_scope = result.get("controller_scope")
            if (
                not isinstance(reported_scope, Mapping)
                or set(reported_scope) != {"version", "namespace", "cluster_id"}
                or type(reported_scope["version"]) is not int
                or reported_scope["version"] != 1
                or reported_scope != controller_scope
            ):
                # The signed controller must identify the namespace and cluster
                # it actually queried; the request cannot supply this witness.
                return _VMTeardownProbe("unknown")
        if binding is not None and result.get("retained_storage_probe") != binding:
            # A signed older controller could ignore the new binding and
            # truthfully report the *default* Job rootdisk absent. Only a
            # response naming the queried retained target can prove its purge.
            return _VMTeardownProbe("unknown")
        if result.get("_identity_authenticated") is not True:
            return _VMTeardownProbe("unknown")
        observed_generation = _provision_generation(result.get("provision_generation"))
        if observed_generation != generation:
            vm_uid = _safe_vm_uid(result.get("vm_uid"))
            return _VMTeardownProbe(
                "superseded",
                stranger=vm_uid
                and {
                    "kind": "VirtualMachine",
                    "name": f"agent-vm-{job_id}",
                    "uid": vm_uid,
                },
            )
        status = str(result.get("status") or "")
        rootdisk_known = result.get("rootdisk_identity_known") is True
        # A VM may boot after retirement started, before readiness ever stored
        # an endpoint. Keep this controller observation local to teardown: it
        # must not promote or publish a retiring runtime as ready.
        pod_ip = None
        if (
            self.mode == "same-cluster"
            and result.get("ready") is True
            and _safe_vm_uid(result.get("active_pod_uid")) is not None
        ):
            raw_ip = result.get("pod_ip")
            try:
                address = (
                    ipaddress.ip_address(raw_ip) if isinstance(raw_ip, str) else None
                )
            except ValueError:
                address = None
            if (
                address is not None
                and str(address) == raw_ip
                and not (
                    address.is_unspecified
                    or address.is_loopback
                    or address.is_link_local
                    or address.is_multicast
                    or "%" in raw_ip
                )
            ):
                pod_ip = raw_ip
        machine = _seen_machine(result)
        identity = VMTeardownIdentity(
            provision_generation=generation,
            vm_uid=_safe_vm_uid(result.get("vm_uid")),
            rootdisk_pvc_uid=_safe_vm_uid(result.get("rootdisk_pvc_uid")),
            ssh_host=pod_ip,
            ssh_port=22 if pod_ip is not None else None,
            credential_runtime_started=(
                result.get("credential_runtime_started")
                if type(result.get("credential_runtime_started")) is bool
                else None
            ),
            launcher_node=machine.pop("launcher_node"),
        )
        ready_for_s = result.get("launcher_node_ready_for_s")
        contact = {
            "launcher_node_ready_for_s": _whole_seconds(ready_for_s),
            "launcher_node_silent": type(ready_for_s) is int and ready_for_s == 0,
            "launcher_node_removed": result.get("launcher_node_removed") is True,
        }
        made_by = result.get("rootdisk_made_by")
        maker = {
            "rootdisk_made_by": made_by if isinstance(made_by, str) else None,
            "rootdisk_made_at": _kubernetes_time(result.get("rootdisk_made_at")),
            "rootdisk_maker_known": result.get("rootdisk_maker_known") is True,
            "rootdisk_going": result.get("rootdisk_going") is True,
        }
        namespace = result.get("namespace")
        if status == "not_found":
            return _VMTeardownProbe(
                "absent",
                identity,
                rootdisk_identity_known=rootdisk_known,
                **maker,
                runtime_absence_known=result.get("runtime_absence_known") is True,
                vmi_absent=result.get("vmi_absent") is True,
                launcher_absent=result.get("launcher_absent") is True,
                retained_rootdisk=result.get("retained_rootdisk"),
                stranger=result.get("rootdisk_stranger"),
                namespace=namespace if isinstance(namespace, str) else None,
                **contact,
                guest_stop=_guest_stop(result.get("guest_stop")),
                **machine,
            )
        if status in {"query_failed", "delete_failed"} or identity.vm_uid is None:
            return _VMTeardownProbe("unknown")
        return _VMTeardownProbe(
            "present",
            identity,
            rootdisk_identity_known=rootdisk_known,
            **maker,
            vmi_absent=result.get("vmi_absent") is True,
            launcher_absent=result.get("launcher_absent") is True,
            shutdown_grace_s=_whole_seconds(result.get("shutdown_grace_s")) or None,
            **contact,
            rootdisk_outlives_vm=(
                result.get("rootdisk_outlives_vm")
                if type(result.get("rootdisk_outlives_vm")) is bool
                else None
            ),
            # Silence is no "never", as it is no "yes" for the disk above.
            ran_before=result.get("ran_before") is not False,
            **machine,
        )

    async def attest_vm_idle_stop(
        self, operation: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        """Return exact physical-absence evidence from an authenticated controller probe."""

        try:
            from uuid import UUID

            fields = {
                key: str(UUID(str(operation[key])))
                for key in (
                    "id",
                    "owner_id",
                    "provision_generation",
                    "vm_uid",
                    "vmi_uid",
                    "launcher_uid",
                    "pvc_uid",
                )
            }
            if any(fields[key] != str(operation[key]) for key in fields):
                return None
        except (KeyError, TypeError, ValueError, AttributeError):
            return None
        owner_kind = operation.get("owner_kind")
        if owner_kind not in {"job", "thread"} or (
            await self._current_provision_generation(owner_kind, fields["owner_id"])
            != fields["provision_generation"]
        ):
            return None
        probe = await self._probe_vm_teardown_identity(
            fields["owner_id"], fields["provision_generation"]
        )
        if (
            probe.disposition != "absent"
            or not probe.rootdisk_identity_known
            or not probe.runtime_absence_known
            or not probe.vmi_absent
            or not probe.launcher_absent
            or probe.identity is None
            or probe.identity.rootdisk_pvc_uid != fields["pvc_uid"]
        ):
            return None
        return {
            "version": 1,
            "kind": "vm_idle_physical_stop",
            "operation_id": fields["id"],
            "generation": fields["provision_generation"],
            "vm_uid": fields["vm_uid"],
            "vmi_uid": fields["vmi_uid"],
            "launcher_uid": fields["launcher_uid"],
            "pvc_uid": fields["pvc_uid"],
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "same_generation_replacement": False,
            "retained_pvc": True,
            "controller_authenticated": True,
            "guest_stop": probe.guest_stop,
        }

    async def qualify_retained_ready_stop(
        self, candidate: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        """Read a signed Ready storage witness before any SSH or VM effect."""
        from shared.vm_cancel_retention import (
            valid_ready_retention_candidate,
            valid_ready_retention_preflight,
        )

        if (
            self._lifecycle_hmac_secret is None
            or not valid_ready_retention_candidate(candidate)
            or not self.lifecycle_available
        ):
            return None
        job_id = candidate["job_id"]
        generation = candidate["provision_generation"]
        if await self._storage_context(job_id) is not None:
            return None
        if self._nats_available:
            observed = await nats_bridge.query_vm_status(
                job_id,
                provision_generation=generation,
                retained_ready_stop_candidate=candidate,
            )
        elif self._http_available:
            observed = await self._query_http(
                job_id,
                provision_generation=generation,
                retained_ready_stop_candidate=candidate,
            )
        else:
            return None
        if (
            not isinstance(observed, Mapping)
            or observed.get("_identity_authenticated") is not True
            or observed.get("job_id") != job_id
            or observed.get("provision_generation") != generation
            or (
                type(observed.get("ready")) is not bool
                if candidate["kind"] == "vm_job_initial_ready_stop_candidate_v1"
                else observed.get("ready") is not True
            )
            or observed.get("vm_uid") != candidate["vm_uid"]
            or observed.get("vmi_uid") != candidate["vmi_uid"]
            or observed.get("active_pod_uid") != candidate["launcher_uid"]
        ):
            return None
        proof = observed.get("retention_preflight")
        return (
            dict(proof) if valid_ready_retention_preflight(proof, candidate) else None
        )

    async def attest_vm_cleanup_stop(
        self, candidate: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        """Probe an ordinary cleanup's exact compute absence outside SQL locks."""

        owner_kind = candidate.get("owner_kind", "job")
        if owner_kind not in {"job", "thread"}:
            return None
        owner_key = "owner_id" if owner_kind == "thread" else "job_id"
        try:
            fields = {
                key: str(UUID(str(candidate[key])))
                for key in (
                    owner_key,
                    "provision_generation",
                    "vm_uid",
                    "pvc_uid",
                )
            }
            for key in ("vmi_uid", "launcher_uid"):
                fields[key] = (
                    None
                    if candidate.get(key) is None
                    and (
                        owner_kind == "thread"
                        or candidate.get("never_had_a_machine") is True
                    )
                    else str(UUID(str(candidate[key])))
                )
            if (fields["vmi_uid"] is None) != (fields["launcher_uid"] is None):
                return None
            if any(fields[key] != candidate[key] for key in fields):
                return None
        except (KeyError, TypeError, ValueError, AttributeError):
            return None
        if type(candidate.get("purge_disk")) is not bool:
            return None
        from orchestrator.services.vm_upgrade_abort_cleanup import (
            DISK_PURGED_BY_UPGRADE_ABORT,
            cleanup_stop_pvc_disposition,
        )

        # A soft End may find the disk its Session's own upgrade abort purged
        # (E4b); only a thread's retained-disk candidate can say so.
        pvc_disposition = cleanup_stop_pvc_disposition(candidate)
        if DISK_PURGED_BY_UPGRADE_ABORT in candidate and (
            owner_kind != "thread" or pvc_disposition != "purged_by_upgrade_abort"
        ):
            return None
        retention_preflight = candidate.get("retention_preflight")
        if "retention_preflight" in candidate:
            from shared.vm_cancel_retention import (
                valid_ready_retention_preflight,
                valid_retention_preflight,
            )

            if (
                owner_kind != "job"
                or candidate["purge_disk"] is not False
                or not isinstance(retention_preflight, Mapping)
                or not (
                    (
                        retention_preflight.get("kind")
                        == "vm_cancel_retention_preflight_v1"
                        and valid_retention_preflight(
                            retention_preflight, retention_preflight.get("frozen")
                        )
                    )
                    or (
                        retention_preflight.get("kind")
                        in {
                            "vm_job_retained_ready_preflight_v1",
                            "vm_job_initial_ready_preflight_v1",
                        }
                        and valid_ready_retention_preflight(
                            retention_preflight, retention_preflight.get("frozen")
                        )
                    )
                )
                or any(
                    retention_preflight["frozen"].get(key) != value
                    for key, value in fields.items()
                )
                or await self._storage_context(fields[owner_key]) is not None
            ):
                return None
        binding_kind = candidate.get("binding_kind")
        if binding_kind not in {None, "bound", "unbound"}:
            return None
        controller_scope = candidate.get("controller_scope")
        if binding_kind is not None:
            if (
                not isinstance(controller_scope, Mapping)
                or set(controller_scope) != {"version", "namespace", "cluster_id"}
                or type(controller_scope["version"]) is not int
                or controller_scope["version"] != 1
                or any(
                    not isinstance(controller_scope[key], str)
                    or not controller_scope[key]
                    or controller_scope[key] != controller_scope[key].strip()
                    for key in ("namespace", "cluster_id")
                )
            ):
                return None
        elif controller_scope is not None:
            return None
        captured_binding = candidate.get("captured_workspace_storage")
        if binding_kind == "bound" and captured_binding is None:
            return None
        if binding_kind == "unbound" and captured_binding is not None:
            return None
        if binding_kind == "unbound":
            if (
                owner_kind != "job"
                or await self._storage_context(fields[owner_key]) is not None
            ):
                return None
        if captured_binding is not None:
            if owner_kind != "job" or candidate["purge_disk"] is not True:
                return None
            from shared.vm_workspace_storage import storage_binding

            try:
                captured_binding = storage_binding(captured_binding)
            except (KeyError, TypeError, ValueError):
                return None
            if (
                captured_binding["owner_id"] != fields[owner_key]
                or captured_binding["pvc_uid"] != fields["pvc_uid"]
            ):
                return None
        typed_purge = None
        if owner_kind == "job" and candidate["purge_disk"] is True:
            try:
                typed_purge = await self._current_retained_purge(
                    fields[owner_key],
                    fields["provision_generation"],
                    fields["vm_uid"],
                    fields["pvc_uid"],
                    candidate=candidate,
                )
            except Exception:
                logger.warning(
                    "Retained purge attestation authority is held", exc_info=True
                )
                return None
        if typed_purge is None and (
            await self._current_provision_generation(owner_kind, fields[owner_key])
            != fields["provision_generation"]
        ):
            return None
        probe = await self._probe_vm_teardown_identity(
            fields[owner_key],
            fields["provision_generation"],
            **(
                {"controller_scope": controller_scope}
                if controller_scope is not None
                else {}
            ),
            **(
                {"workspace_storage": captured_binding}
                if captured_binding is not None
                else {}
            ),
        )
        if (
            probe.disposition != "absent"
            or probe.identity is None
            or not probe.rootdisk_identity_known
            or not probe.runtime_absence_known
            or not probe.vmi_absent
            or not probe.launcher_absent
        ):
            return None
        if (
            pvc_disposition == "retained"
            and owner_kind == "thread"
            and fields["pvc_uid"]
            not in {
                probe.identity.rootdisk_pvc_uid,
                (probe.stranger or {}).get("uid"),
            }
            and await self._looked_where_it_was(fields[owner_key], probe)
        ):
            # The disk that this End was to keep is gone, whatever has its name now.
            # The VM has stopped anyway.
            pvc_disposition = "missing"
        elif probe.identity.rootdisk_pvc_uid != (
            fields["pvc_uid"] if pvc_disposition == "retained" else None
        ):
            return None
        retained = {}
        if "retention_preflight" in candidate:
            from shared.vm_cancel_retention import valid_retained_rootdisk

            if not valid_retained_rootdisk(
                probe.retained_rootdisk, retention_preflight
            ):
                return None
            retained["retained_rootdisk"] = dict(probe.retained_rootdisk)
        return {
            "version": 1,
            "kind": "vm_cleanup_physical_stop",
            **retained,
            **fields,
            **({"owner_kind": "thread"} if owner_kind == "thread" else {}),
            **(
                {"captured_workspace_storage": captured_binding}
                if captured_binding is not None
                else {}
            ),
            **(
                {"controller_scope": dict(controller_scope)}
                if controller_scope is not None
                else {}
            ),
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "same_generation_replacement": False,
            "pvc_disposition": pvc_disposition,
            "controller_authenticated": True,
        }

    async def _looked_where_it_was(
        self, thread_id: str, probe: _VMTeardownProbe
    ) -> bool:
        """Whether this answer is about the namespace that the Session's VM was in."""
        if self._db is None or probe.namespace is None:
            return False
        vm = await self._current_vm_context("thread", thread_id)
        async with self._db.acquire() as conn:
            return probe.namespace == await namespace_of(conn, "thread", thread_id, vm)

    async def _request_pre_ssh_stop(
        self, payload: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        """Call only the new signed stop-only controller route."""

        if (
            self._lifecycle_hmac_secret is None
            or payload.get("action")
            not in {
                "inspect",
                "inspect_initial_ready",
                "inspect_never_app_ready_retained",
                "stop",
                "release",
            }
            or _provision_generation(payload.get("provision_generation")) is None
            or not isinstance(payload.get("job_id"), str)
        ):
            return None
        if self._nats_available:
            return await nats_bridge.request_vm_pre_ssh_stop(payload)
        if not self._http_available or self._http_client is None:
            return None
        signed = sign_payload(
            dict(payload),
            direction="request",
            operation="pre-ssh-stop",
            secret=self._lifecycle_hmac_secret,
        )
        auth = signed.get(AUTH_FIELD)
        request_id = auth.get("request_id") if isinstance(auth, Mapping) else None
        try:
            response = await self._http_client.post("/vm-pre-ssh-stop", json=signed)
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, Mapping) or not verify_payload(
                data,
                direction="response",
                operation="pre-ssh-stop",
                secret=self._lifecycle_hmac_secret,
                expected_correlation_id=request_id,
            ):
                return None
            result = unsigned_payload(data)
            if (
                result.get("job_id") != payload["job_id"]
                or result.get("provision_generation") != payload["provision_generation"]
            ):
                return None
            return {**result, "_identity_authenticated": True}
        except Exception:
            logger.debug(
                "VM pre-SSH stop request inconclusive for job %s",
                payload.get("job_id"),
            )
            return None

    async def _attempt_pre_ssh_positive_stop(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        parent_cleanup: Mapping[str, Any],
        *,
        require_existing_intent: Mapping[str, Any] | None = None,
    ) -> bool:
        """Persist intent before physical stop, and zero only after signed proof."""

        from orchestrator.services.vm_pre_ssh_stop_store import (
            VMPreSSHStopConflict,
            VMPreSSHStopStore,
        )
        from shared.vm_pre_ssh_stop import valid_frozen_stop_candidate

        if (
            self._db is None
            or self.mode != "same-cluster"
            or identity.vm_uid is None
            or identity.rootdisk_pvc_uid is None
        ):
            return False
        store = VMPreSSHStopStore(self._db)
        preflight = parent_cleanup.get("retention_preflight")
        initial_ready = (
            isinstance(preflight, Mapping)
            and preflight.get("kind") == "vm_job_initial_ready_preflight_v1"
        )
        try:
            if initial_ready and not await self._ready_parent_is_current(
                parent_cleanup,
                job_id=job_id,
                generation=identity.provision_generation,
                expected_vm_uid=identity.vm_uid,
                expected_pvc_uid=identity.rootdisk_pvc_uid,
                entity_type="job",
            ):
                return False
            retention_required = await store.requires_retention_preflight(
                parent_cleanup
            )
            intent = await store.current_intent(
                job_id, identity.provision_generation, parent_cleanup
            )
            if (
                require_existing_intent is not None
                and intent != require_existing_intent
            ):
                return False
            if intent is None:
                inspected = await self._request_pre_ssh_stop(
                    {
                        "action": "inspect_initial_ready"
                        if initial_ready
                        else "inspect",
                        **(
                            {"parent_cleanup": dict(parent_cleanup)}
                            if initial_ready
                            else {}
                        ),
                        "job_id": job_id,
                        "provision_generation": identity.provision_generation,
                        "expected_vm_uid": identity.vm_uid,
                        "expected_pvc_uid": identity.rootdisk_pvc_uid,
                    }
                )
                frozen = inspected.get("frozen") if inspected else None
                preflight = inspected.get("retention_preflight") if inspected else None
                from shared.vm_cancel_retention import valid_retention_preflight

                if (
                    inspected is None
                    or inspected.get("_identity_authenticated") is not True
                    or inspected.get("status") != "candidate"
                    or not valid_frozen_stop_candidate(frozen)
                    or (
                        retention_required
                        and not valid_retention_preflight(preflight, frozen)
                    )
                ):
                    return False
                intent = await store.admit_intent(
                    job_id,
                    identity.provision_generation,
                    parent_cleanup,
                    frozen,
                    **(
                        {"retention_preflight": preflight} if retention_required else {}
                    ),
                )
                if initial_ready:
                    # A caller's outer transaction can turn admission into a
                    # savepoint. Require the persisted intent's commit fence
                    # before sending the physical stop, not only before proof.
                    committed = await store.current_intent(
                        job_id, identity.provision_generation, parent_cleanup
                    )
                    if committed != intent:
                        return False
                    intent = committed
            if retention_required:
                from shared.vm_cancel_retention import valid_retention_preflight

                if not valid_retention_preflight(
                    intent.get("retention_preflight"), intent.get("frozen")
                ):
                    return False
            if initial_ready and not await self._ready_parent_is_current(
                parent_cleanup,
                job_id=job_id,
                generation=identity.provision_generation,
                expected_vm_uid=identity.vm_uid,
                expected_pvc_uid=identity.rootdisk_pvc_uid,
                entity_type="job",
            ):
                return False
            stopped = await self._request_pre_ssh_stop(
                {
                    "action": "stop",
                    "job_id": job_id,
                    "provision_generation": identity.provision_generation,
                    **intent,
                }
            )
            if (
                stopped is None
                or stopped.get("_identity_authenticated") is not True
                or stopped.get("status") != "positive_terminal_proof"
                or not isinstance(stopped.get("terminal_evidence"), Mapping)
            ):
                return False
            await store.commit_positive_proof(
                job_id,
                identity.provision_generation,
                parent_cleanup,
                stopped["terminal_evidence"],
            )
            return True
        except VMPreSSHStopConflict:
            return False
        except Exception:
            logger.exception("VM pre-SSH stop proof unavailable for job %s", job_id)
            return False

    async def _release_pre_ssh_stop_finalizer(
        self,
        job_id: str,
        generation: str,
        parent_cleanup: Mapping[str, Any],
    ) -> bool:
        """Release the held Pod only after the immutable proof/zero pair."""

        from orchestrator.services.vm_pre_ssh_stop_store import VMPreSSHStopStore

        if self._db is None:
            return False
        try:
            committed = await VMPreSSHStopStore(self._db).committed_proof(
                job_id, generation, parent_cleanup
            )
            if committed is None:
                return False
            held_fields = {}
            if committed["frozen"].get("kind") == (
                "vm_job_never_app_ready_retained_stop_candidate_v1"
            ):
                from orchestrator.services.vm_job_cancel_retention import (
                    current_policy1_stop_authority,
                )
                from shared.vm_cancel_retention import (
                    never_app_ready_retention_authority_matches,
                )

                frozen = committed["frozen"]
                authority = await current_policy1_stop_authority(
                    self._db,
                    parent_cleanup,
                    job_id=job_id,
                    generation=generation,
                    vm_uid=frozen["vm_uid"],
                    pvc_uid=frozen["pvc_uid"],
                )
                if not never_app_ready_retention_authority_matches(
                    authority, parent_cleanup, frozen
                ):
                    return False
                held_fields = {
                    "held_stop_authority": authority,
                    "parent_cleanup": dict(parent_cleanup),
                }
            result = await self._request_pre_ssh_stop(
                {
                    "action": "release",
                    "job_id": job_id,
                    "provision_generation": generation,
                    **held_fields,
                    "frozen": committed["frozen"],
                    "frozen_digest": committed["frozen_digest"],
                    "terminal_evidence": committed["terminal_evidence"],
                    "process_zero_receipt_id": committed["process_zero_receipt_id"],
                    "evidence_digest": committed["evidence_digest"],
                    **(
                        {"retention_preflight": committed["retention_preflight"]}
                        if "retention_preflight" in committed
                        else {}
                    ),
                }
            )
            return bool(
                result is not None
                and result.get("_identity_authenticated") is True
                and result.get("status") == "finalizer_released"
            )
        except Exception:
            logger.exception("VM pre-SSH finalizer remains held for job %s", job_id)
            return False

    async def _attempt_never_app_ready_retained_stop(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        parent_cleanup: Mapping[str, Any],
    ) -> bool:
        """Replay the exact held stop; never spend the older zero as proof."""
        from orchestrator.services.vm_job_cancel_retention import (
            current_policy1_stop_authority,
        )
        from orchestrator.services.vm_pre_ssh_stop_store import VMPreSSHStopStore
        from shared.vm_cancel_retention import (
            never_app_ready_retention_authority_matches,
            valid_retention_preflight,
        )

        if (
            self._db is None
            or identity.vm_uid is None
            or identity.rootdisk_pvc_uid is None
        ):
            return False
        generation = identity.provision_generation
        store = VMPreSSHStopStore(self._db)

        async def authority():
            return await current_policy1_stop_authority(
                self._db,
                parent_cleanup,
                job_id=job_id,
                generation=generation,
                vm_uid=identity.vm_uid,
                pvc_uid=identity.rootdisk_pvc_uid,
            )

        try:
            current_authority = await authority()
            if current_authority is None:
                return False
            proof = await store.committed_proof(job_id, generation, parent_cleanup)
            if proof is not None:
                return proof["frozen"].get("kind") == (
                    "vm_job_never_app_ready_retained_stop_candidate_v1"
                )
            intent = await store.current_intent(job_id, generation, parent_cleanup)
            if intent is None:
                inspected = await self._request_pre_ssh_stop(
                    {
                        "action": "inspect_never_app_ready_retained",
                        "job_id": job_id,
                        "provision_generation": generation,
                        "expected_vm_uid": identity.vm_uid,
                        "expected_pvc_uid": identity.rootdisk_pvc_uid,
                        "held_stop_authority": current_authority,
                        "parent_cleanup": dict(parent_cleanup),
                    }
                )
                frozen = inspected.get("frozen") if inspected else None
                preflight = inspected.get("retention_preflight") if inspected else None
                if (
                    inspected is None
                    or inspected.get("_identity_authenticated") is not True
                    or inspected.get("status") != "candidate"
                    or not never_app_ready_retention_authority_matches(
                        current_authority, parent_cleanup, frozen
                    )
                    or not valid_retention_preflight(preflight, frozen)
                ):
                    return False
                zero = await self._db.fetchrow(
                    "SELECT id FROM managed_repository_process_zero_receipts "
                    "WHERE owner_kind='job' AND owner_id=$1 AND scope='vm' "
                    "AND provisioner='vm' AND runtime_incarnation=$2",
                    UUID(job_id),
                    generation,
                )
                intent = await store.admit_intent(
                    job_id,
                    generation,
                    parent_cleanup,
                    frozen,
                    retention_preflight=preflight,
                    prior_zero_receipt_id=str(zero["id"]) if zero else None,
                )
            frozen = intent.get("frozen")
            if not never_app_ready_retention_authority_matches(
                current_authority, parent_cleanup, frozen
            ) or not valid_retention_preflight(
                intent.get("retention_preflight"), frozen
            ):
                return False
            # A nested admission transaction is only a savepoint. Read the
            # committed intent again before any physical stop request.
            committed = await store.current_intent(job_id, generation, parent_cleanup)
            if committed != intent:
                return False
            current_authority = await authority()
            if not never_app_ready_retention_authority_matches(
                current_authority, parent_cleanup, frozen
            ):
                return False
            stopped = await self._request_pre_ssh_stop(
                {
                    "action": "stop",
                    "job_id": job_id,
                    "provision_generation": generation,
                    "held_stop_authority": current_authority,
                    "parent_cleanup": dict(parent_cleanup),
                    **committed,
                }
            )
            if (
                stopped is None
                or stopped.get("_identity_authenticated") is not True
                or stopped.get("status") != "positive_terminal_proof"
                or not isinstance(stopped.get("terminal_evidence"), Mapping)
            ):
                return False
            await store.commit_positive_proof(
                job_id, generation, parent_cleanup, stopped["terminal_evidence"]
            )
            return (
                await store.committed_proof(job_id, generation, parent_cleanup)
                is not None
            )
        except Exception:
            logger.exception("Held retained stop remains unproven for job %s", job_id)
            return False

    async def _policy1_stop_settlement_replay(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        parent_cleanup: Mapping[str, Any],
    ) -> bool:
        """Use a committed stop and fresh full absence for settlement only."""
        from orchestrator.services.vm_pre_ssh_stop_store import VMPreSSHStopStore

        if self._db is None:
            return False
        try:
            proof = await VMPreSSHStopStore(
                self._db
            ).committed_policy1_settlement_proof(
                job_id, identity.provision_generation, parent_cleanup
            )
            if proof is None:
                return False
            frozen = proof["frozen"]
            if (
                frozen["vm_uid"] != identity.vm_uid
                or frozen["pvc_uid"] != identity.rootdisk_pvc_uid
            ):
                return False
            evidence = await self.attest_vm_cleanup_stop(
                {
                    key: frozen[key]
                    for key in (
                        "job_id",
                        "provision_generation",
                        "vm_uid",
                        "vmi_uid",
                        "launcher_uid",
                        "pvc_uid",
                    )
                }
                | {
                    "purge_disk": False,
                    "retention_preflight": proof["retention_preflight"],
                }
            )
            return bool(
                evidence is not None
                and evidence.get("controller_authenticated") is True
                and evidence.get("vm_absent") is True
                and evidence.get("vmi_absent") is True
                and evidence.get("launcher_absent") is True
                and evidence.get("pvc_disposition") == "retained"
            )
        except Exception:
            logger.exception("Policy-1 settled stop replay unavailable for %s", job_id)
            return False

    async def revalidate_vm_teardown_identity(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        *,
        entity_type: str = "job",
    ) -> str:
        """Re-prove an exact VM incarnation immediately before snapshot I/O."""

        generation = _provision_generation(identity.provision_generation)
        if generation is None or entity_type not in {"job", "thread"}:
            return "unknown"
        if await self._current_provision_generation(entity_type, job_id) != generation:
            return "superseded"
        probe = await self._probe_vm_teardown_identity(job_id, generation)
        classification = self._classify_captured_probe(probe, identity, purge_disk=True)
        if classification == "matched":
            return "matched"
        if classification in {"superseded", "completed"}:
            return "superseded"
        return "unknown"

    @staticmethod
    def _classify_captured_probe(
        probe: _VMTeardownProbe,
        identity: VMTeardownIdentity,
        *,
        purge_disk: bool = True,
    ) -> str:
        """Map one authenticated observation to completed/matched/superseded."""

        if probe.disposition in {"unknown", "superseded"}:
            return probe.disposition
        current = probe.identity
        if current is None:
            return "unknown"
        if probe.disposition == "present":
            if identity.vm_uid is None or current.vm_uid != identity.vm_uid:
                return "superseded"
            if purge_disk:
                if not probe.rootdisk_identity_known:
                    return "unknown"
                if identity.rootdisk_pvc_uid is None:
                    return "unknown"
                if current.rootdisk_pvc_uid is None:
                    # The controller deletes compute and disk asynchronously.
                    # A known-absent disk with the captured VM still present is
                    # incomplete teardown, never evidence of a replacement UID.
                    # Leave admission open until the whole runtime is proven gone.
                    return "unknown"
                if current.rootdisk_pvc_uid != identity.rootdisk_pvc_uid:
                    return "superseded"
            return "matched"
        # A VM 404 can race KubeVirt VMI and virt-launcher deletion. Cleanup
        # completion must prove the whole runtime absent before callers may
        # settle a permit or debit a compute reservation.
        if not (
            probe.runtime_absence_known and probe.vmi_absent and probe.launcher_absent
        ):
            return "unknown"
        if not probe.rootdisk_identity_known:
            return "unknown"
        if current.rootdisk_pvc_uid is None:
            # VM and rootdisk both proven absent: a lost delete response is
            # exact idempotent success even when DB context is still stale.
            return "completed"
        if identity.rootdisk_pvc_uid is None:
            return "unknown"
        if current.rootdisk_pvc_uid != identity.rootdisk_pvc_uid:
            return "superseded"
        return "matched" if purge_disk else "completed"

    async def captured_vm_and_disk_are_gone(
        self, owner_id: str, identity: VMTeardownIdentity
    ) -> bool:
        """The controller proves this exact VM and its disk absent. Sends nothing."""
        generation = _provision_generation(identity.provision_generation)
        if generation is None:
            return False
        probe = await self._probe_vm_teardown_identity(owner_id, generation)
        return (
            self._classify_captured_probe(probe, identity, purge_disk=True)
            == "completed"
        )

    @property
    def snapshot_service(self) -> Any | None:
        """The store that the saves of these VMs go to, if there is one."""
        return self._snapshot_service

    async def vm_takes_its_disk(
        self, job_id: str, identity: VMTeardownIdentity
    ) -> bool | None:
        """Whether every delete of this VM deletes its disk too.

        None: the controller does not say it now, or could not read the disk. A
        VM that is gone, or is not this one any more, takes nothing.
        """
        generation = _provision_generation(identity.provision_generation)
        if generation is None:
            return None
        probe = await self._probe_vm_teardown_identity(job_id, generation)
        if probe.disposition == "unknown":
            return None
        if (
            probe.disposition != "present"
            or probe.identity is None
            or probe.identity.vm_uid != identity.vm_uid
        ):
            return False
        return self._owns_disk(probe)

    async def vm_never_ran(
        self, entity_type: str, owner_id: str, identity: VMTeardownIdentity
    ) -> bool:
        """Whether this VM is there and no guest of it ever ran, as for want of a node.
        Its disk can still be one that an earlier VM has used."""
        generation = _provision_generation(identity.provision_generation)
        if generation is None:
            return False
        probe = await self._probe_vm_teardown_identity(owner_id, generation)
        if (
            probe.disposition != "present"
            or probe.identity is None
            or probe.identity.vm_uid != identity.vm_uid
        ):
            return False
        record = await self._keep_seen_machine(entity_type, owner_id, identity, probe)
        return (
            record.saved
            and record.marker is None
            and _never_ran(record.context, record.note, probe)
        )

    async def _record_gone_disk(
        self,
        entity_type: str,
        job_id: str,
        identity: VMTeardownIdentity,
        probe: _VMTeardownProbe,
        *,
        purge_disk: bool,
    ) -> None:
        """Correct the VM's record when this clean-up is done and its disk gone.

        A purge ends what an earlier clean-up of the same Job kept. A keep that
        finds no disk had a VM that owned it. The disk goes only after the VM's
        machine, so mostly a later pass finds it gone, and the delete that would
        have recorded it was never answered.
        """
        if probe.identity is None or probe.identity.rootdisk_pvc_uid is not None:
            return
        if not purge_disk:
            vm = await self._current_vm_context(entity_type, job_id)
            if entity_type == "thread" and vm.get("rootdisk") == "kept":
                # It had outlived its VM. The Session's next VM still has to miss it.
                return
            if identity.rootdisk_pvc_uid is not None:
                await self._note_owned_disk(entity_type, job_id, identity)
        elif entity_type == "job":
            vm = await self._current_vm_context(entity_type, job_id)
            gone = {}
            if vm.get("status") == "retiring_process_zero":
                gone["status"] = "deleted"
            if vm.get("rootdisk") == "kept":
                gone["rootdisk"] = None
            if gone:
                await self._set_context_if_generation(
                    entity_type, job_id, identity.provision_generation, gone
                )

    async def _note_owned_disk(
        self, entity_type: str, job_id: str, identity: VMTeardownIdentity
    ) -> bool:
        """Note that this disk goes with its VM, or is gone already."""
        return await self._set_context_if_generation(
            entity_type,
            job_id,
            identity.provision_generation,
            {_OWNED_ROOTDISK_KEY: identity.rootdisk_pvc_uid},
        )

    async def rootdisk_went_with_vm(self, entity_type: str, entity_id: str) -> bool:
        """Whether a delete that asked to keep the disk could not keep it.

        Read from the VM's own record, where it was written before the delete
        was sent. The caller then records no kept disk.
        """
        return rootdisk_went(await self._current_vm_context(entity_type, entity_id))

    async def delete_vm_captured(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        *,
        purge_disk: bool = True,
        entity_type: str = "job",
        parent_cleanup: Mapping[str, Any] | None = None,
        record_deleted_status: bool = True,
    ) -> VMTeardownResult:
        """Delete only the VM/rootdisk incarnation captured in an intent.

        ``record_deleted_status=False``: see :meth:`_delete_http`.
        """

        binding = await self._storage_context(job_id) if entity_type == "job" else None
        if binding is not None:
            purge_disk = False
        generation = _provision_generation(identity.provision_generation)
        if generation is None:
            return VMTeardownResult("identity_invalid", False)
        if entity_type not in {"job", "thread"}:
            return VMTeardownResult("identity_invalid", False)
        typed_purge = None
        if entity_type == "job" and purge_disk:
            try:
                typed_purge = await self._current_retained_purge(
                    job_id,
                    generation,
                    identity.vm_uid,
                    identity.rootdisk_pvc_uid,
                    parent_cleanup=parent_cleanup,
                )
            except Exception:
                logger.warning("Retained purge authority is held", exc_info=True)
                return VMTeardownResult("retained_purge_unproven", False)
        if typed_purge is None:
            current_generation = await self._current_provision_generation(
                entity_type, job_id
            )
            if current_generation != generation:
                return VMTeardownResult("identity_superseded", False)
            if (
                not self._db
                or not await self._db.managed_repository_workspace_process_zero_is_current(
                    job_id,
                    owner_kind=entity_type,
                    scope="vm",
                    provisioner="vm",
                    runtime_incarnation=generation,
                )
            ):
                return VMTeardownResult("process_zero_unproven", False)
        probe = await self._probe_vm_teardown_identity(job_id, generation)
        classification = self._classify_captured_probe(
            probe, identity, purge_disk=purge_disk
        )
        if classification == "superseded":
            return VMTeardownResult("identity_superseded", False)
        if classification == "completed":
            await self._record_retained_detach(job_id, binding)
            await self._record_gone_disk(
                entity_type, job_id, identity, probe, purge_disk=purge_disk
            )
            return VMTeardownResult("completed", True)
        if classification != "matched":
            return VMTeardownResult("identity_unknown", False)
        if (
            not purge_disk
            and binding is None
            and probe.disposition == "present"
            # An older controller does not say it. Then the disk stays named
            # until a look finds it gone.
            and probe.rootdisk_outlives_vm is False
            and not await self._note_owned_disk(entity_type, job_id, identity)
        ):
            return VMTeardownResult("identity_unknown", False)
        await self._delete_vm_with_identity(
            job_id,
            purge_disk=purge_disk,
            provision_generation=generation,
            expected_vm_uid=_safe_vm_uid(identity.vm_uid),
            expected_rootdisk_pvc_uid=_safe_vm_uid(identity.rootdisk_pvc_uid),
            entity_type=entity_type,
            **(
                {"parent_cleanup": parent_cleanup} if parent_cleanup is not None else {}
            ),
            **({} if record_deleted_status else {"record_deleted_status": False}),
        )
        reprobe = await self._probe_vm_teardown_identity(job_id, generation)
        reclassification = self._classify_captured_probe(
            reprobe, identity, purge_disk=purge_disk
        )
        if reclassification == "completed":
            await self._record_retained_detach(job_id, binding)
            await self._record_gone_disk(
                entity_type, job_id, identity, reprobe, purge_disk=purge_disk
            )
            return VMTeardownResult("completed", True)
        if reclassification == "superseded":
            return VMTeardownResult("identity_superseded", False)
        return VMTeardownResult("retry_pending", False)

    async def _terminal_snapshot_already_captured(
        self,
        job_id: str,
        *,
        entity_type: str = "job",
    ) -> bool:
        """True when this VM incarnation's terminal snapshot is already in S3.

        A captured teardown is retried whenever the controller has not yet
        confirmed the exact incarnation gone; re-capturing on every retry
        SSHes into a VM that is already shutting down. The snapshot from the
        first attempt is keyed to this incarnation when it was created after
        the VM was provisioned, so reuse it instead. For a Job it must also be
        newer than its last run, see :func:`job_vm_save_is_final`.
        """
        if not self._db:
            return False
        try:
            row = (
                await self._db.get_thread(job_id)
                if entity_type == "thread"
                else await self._db.get_job(job_id)
            )
            if not isinstance(row, dict):
                return False
            ctx = (
                row.get("metadata") or {}
                if entity_type == "thread"
                else row.get("context") or {}
            )
            if isinstance(ctx, str):
                ctx = json.loads(ctx)
            snapshot = ctx.get("snapshot") or {}
            # A Session's metadata carries no claim, so only its VM counts.
            reusable = job_vm_save_is_final(ctx)
            if reusable:
                logger.info(
                    "Reusing the terminal snapshot already captured for job %s "
                    "(created %s); not re-capturing on teardown retry",
                    job_id,
                    snapshot.get("created_at"),
                )
            return reusable
        except Exception:
            logger.debug(
                "Could not evaluate the existing snapshot for job %s",
                job_id,
                exc_info=True,
            )
            return False

    async def _retire_unallocated_preparation(
        self, entity_id, entity_type, identity, probe
    ) -> bool:
        """Record zero only for a fenced preparation that never issued a disk."""
        from shared.workspace_preparation import validate_request

        generation = identity.provision_generation

        def fully_absent(observed):
            return bool(
                observed.disposition == "absent"
                and observed.rootdisk_identity_known
                and observed.identity is not None
                and observed.identity.provision_generation == generation
                and observed.identity.vm_uid is None
                and observed.identity.rootdisk_pvc_uid is None
            )

        if (
            not self._db
            or identity.vm_uid is not None
            or identity.rootdisk_pvc_uid is not None
            or not fully_absent(probe)
        ):
            return False

        async def current_request():
            row = (
                await self._db.get_job(entity_id)
                if entity_type == "job"
                else await self._db.get_thread(entity_id)
            )
            terminal = (
                {"completed", "failed", "cancelled"}
                if entity_type == "job"
                else {"ended"}
            )
            if not row or row.get("status") not in terminal:
                return None
            state = row.get("context" if entity_type == "job" else "metadata") or {}
            if isinstance(state, str):
                state = json.loads(state)
            vm = state.get("vm") or {}
            if (
                vm.get("provision_generation") != generation
                or vm.get("identity_authenticated") is not False
                or any(
                    vm.get(key) is not None
                    for key in (
                        "vm_uid",
                        "rootdisk_pvc_uid",
                        "_runtime_incarnation",
                        "identity_provision_generation",
                        "ssh_host",
                        "ssh_port",
                        "ssh_host_key_fingerprint",
                        "ssh_registration_id",
                        "initialization_receipt",
                    )
                )
            ):
                return None
            try:
                request = validate_request(vm.get("preparation_request"))
            except (ValueError, TypeError, KeyError):
                return None
            if request["allocationId"] != entity_id or request["ownerKind"] != (
                "job" if entity_type == "job" else "session"
            ):
                return None
            return request

        request = await current_request()
        if (
            request is None
            or not await self._db.claim_managed_repository_workspace_retirement(
                entity_id,
                owner_kind=entity_type,
                scope="vm",
                provisioner="vm",
                runtime_incarnation=generation,
            )
        ):
            return False
        result = await self.preparation_operation("cancel", {"preparation": request})
        if (
            result.get("cancelled") is not True
            or result.get("workspaceNeverIssued") is not True
        ):
            return False
        if await current_request() != request or not fully_absent(
            await self._probe_vm_teardown_identity(entity_id, generation)
        ):
            return False
        if not await self._db.record_managed_repository_workspace_process_zero(
            entity_id,
            owner_kind=entity_type,
            scope="vm",
            provisioner="vm",
            runtime_incarnation=generation,
        ):
            return False
        return await self._set_context_if_generation(
            entity_type,
            entity_id,
            generation,
            {
                "status": "deleted",
                "preparation_cancelled_revision": request["revision"],
            },
        )

    async def _ready_parent_is_current(
        self,
        parent_cleanup: Mapping[str, Any] | None,
        *,
        job_id: str,
        generation: str | None,
        expected_vm_uid: str | None,
        expected_pvc_uid: str | None,
        entity_type: str,
    ) -> bool:
        """Recheck immutable Ready authority outside and after SQL lock windows."""
        if entity_type != "job":
            return True
        preflight = (
            parent_cleanup.get("retention_preflight")
            if isinstance(parent_cleanup, Mapping)
            else None
        )
        if (
            isinstance(parent_cleanup, Mapping)
            and "retention_preflight" in parent_cleanup
        ):
            from shared.vm_cancel_retention import valid_retention_preflight

            if not isinstance(preflight, Mapping):
                return False
            if preflight.get("kind") == "vm_cancel_retention_preflight_v1":
                if not valid_retention_preflight(preflight, preflight.get("frozen")):
                    return False
            elif preflight.get("kind") not in {
                "vm_job_retained_ready_preflight_v1",
                "vm_job_initial_ready_preflight_v1",
            }:
                return False
        supplied_ready = isinstance(preflight, Mapping) and preflight.get("kind") in {
            "vm_job_retained_ready_preflight_v1",
            "vm_job_initial_ready_preflight_v1",
        }
        # Existing legacy callers can carry non-UUID test/administrative IDs.
        # A protected continuation is a UUID-backed Job by construction, so
        # such an ID cannot name the new Ready authority.
        try:
            canonical_job = isinstance(job_id, str) and str(UUID(job_id)) == job_id
        except (TypeError, ValueError, AttributeError):
            canonical_job = False
        typed_parent = (
            isinstance(parent_cleanup, Mapping)
            and isinstance(parent_cleanup.get("intent"), Mapping)
            and parent_cleanup["intent"].get("source") == "job_terminal_vm_release"
        )
        if not canonical_job:
            return not supplied_ready and not typed_parent
        if self._db is None:
            return not supplied_ready and not typed_parent
        from shared.vm_cancel_retention import valid_ready_retention_preflight

        try:
            from orchestrator.services.vm_job_retained_resume import (
                read_current_ready_preflight,
            )

            persisted = await read_current_ready_preflight(
                self._db, parent_cleanup or {}, job_id=job_id, generation=generation
            )
            if persisted is None:
                return not supplied_ready
            frozen = preflight.get("frozen") if isinstance(preflight, Mapping) else None
            return bool(
                valid_ready_retention_preflight(preflight, frozen)
                and persisted == preflight
                and frozen["job_id"] == job_id
                and frozen["provision_generation"] == generation
                and frozen["vm_uid"] == expected_vm_uid
                and frozen["pvc_uid"] == expected_pvc_uid
            )
        except Exception:
            logger.debug(
                "Ready retention parent revalidation unavailable for %s", job_id
            )
            return False

    async def release_vm_captured(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        *,
        ssh_host: str | None = None,
        ssh_port: int | None = None,
        entity_type: str = "job",
        purge_disk: bool = True,
        capture_snapshot: bool = True,
        parent_cleanup: Mapping[str, Any] | None = None,
        record_deleted_status: bool = True,
        stop_without_guest: bool = False,
        when_silent: Callable[[], Awaitable[bool]] | None = None,
        disk_may_be_gone: bool = False,
        files_given_up: bool = False,
    ) -> VMTeardownResult:
        """Best-effort archive, then release only the captured VM incarnation.

        ``record_deleted_status=False``: see :meth:`_delete_http`.

        ``stop_without_guest=True``: when the guest cannot be stopped over SSH,
        delete the VM and prove its stop from outside. With ``purge_disk`` this
        says that a person deletes the owner for good. Without the argument the
        same is done only for a VM that has no machine: nothing can answer
        there. That delete keeps the disk, and a purge follows after the proof.
        A VM that owns its disk is deleted, together with it, only when a person
        deletes the owner for good. Only in this cluster.

        The purge at the end of a Job does both without that argument, once
        ``nothing_is_lost_without_the_guest``. It is no Delete by a person.

        ``when_silent``: in place of it, for a VM that its owner worked in. Its
        guest may only be silent for a moment, so this is asked, right before the
        stop from outside, whether it was silent for long enough. A guest that
        answers and refuses, or that could not be asked, is never stopped that
        way. The result says "guest_silent", "guest_refused" or "guest_not_asked"
        then. With ``files_given_up`` it is also asked for a VM without a machine,
        which can come back.

        ``disk_may_be_gone=True``: also a VM that is gone and took its disk along is
        released when its stop is proven. The caller says then that the disk is gone.
        Otherwise the clean-up stays open.

        ``files_given_up=True``, for a clean-up that keeps the disk: nothing will be
        saved from this VM (``session_vm_final_save.how_it_may_stop``). One that owns
        its disk is stopped from outside too then, and takes the disk along.

        The Delete of a Job by a person is remembered in the VM's record until
        its clean-up ends or the Job goes on. So a pass of the background that
        finishes the same clean-up may do what the person asked for.
        """

        same_cluster = self.mode == "same-cluster"
        # Read before the storage binding may turn a purge into a keep.
        kept = purge_disk is False
        deleted_for_good = files_given_up or stop_without_guest and not kept
        binding = await self._storage_context(job_id) if entity_type == "job" else None
        if binding is not None:
            # That disk outlives its Job, whoever deletes it.
            purge_disk = deleted_for_good = False
        generation = _provision_generation(identity.provision_generation)
        if generation is None:
            return VMTeardownResult("identity_invalid", False)
        if entity_type not in {"job", "thread"}:
            return VMTeardownResult("identity_invalid", False)
        if await self._current_provision_generation(entity_type, job_id) != generation:
            return VMTeardownResult("identity_superseded", False)
        if not await self._ready_parent_is_current(
            parent_cleanup,
            job_id=job_id,
            generation=generation,
            expected_vm_uid=identity.vm_uid,
            expected_pvc_uid=identity.rootdisk_pvc_uid,
            entity_type=entity_type,
        ):
            return VMTeardownResult("retention_preflight_unproven", False)
        if (
            ssh_host is not None
            and identity.ssh_host is not None
            and (ssh_host != identity.ssh_host)
        ):
            return VMTeardownResult("identity_invalid", False)
        if (
            ssh_port is not None
            and identity.ssh_port is not None
            and (int(ssh_port) != identity.ssh_port)
        ):
            return VMTeardownResult("identity_invalid", False)
        effective_ssh_host = identity.ssh_host or ssh_host
        effective_ssh_port = identity.ssh_port or ssh_port
        cleanup_id = (
            _safe_vm_uid(parent_cleanup.get("admission_id"))
            if entity_type == "job" and isinstance(parent_cleanup, Mapping)
            else None
        )
        by_person = cleanup_id if deleted_for_good else None

        async def nothing_is_lost() -> bool:
            if not same_cluster or cleanup_id is None or self._db is None:
                return False
            from orchestrator.services.job_vm_final_save import (
                nothing_is_lost_without_the_guest,
            )

            return await nothing_is_lost_without_the_guest(
                self._db, self.snapshot_service, cleanup_id
            )

        at_own_end = not (kept or deleted_for_good) and await nothing_is_lost()
        asked = (
            self._outside_stop_marker(
                await self._current_vm_context(entity_type, job_id), identity
            )
            if same_cluster
            else None
        )
        probe = await self._probe_vm_teardown_identity(
            job_id,
            generation,
            **({"launcher_node": asked["node"]} if asked is not None else {}),
        )
        record = await self._keep_seen_machine(
            entity_type,
            job_id,
            identity,
            probe,
            asked=asked and asked["node"],
            by_person=by_person,
        )
        noted = record.marker
        if (
            not kept
            and binding is None
            and same_cluster
            and noted is not None
            and cleanup_id is not None
            and noted.get(_DELETED_BY_PERSON) == cleanup_id
        ):
            by_person, deleted_for_good, stop_without_guest = cleanup_id, True, True
        if same_cluster and noted is not None:
            if not record.saved:
                return VMTeardownResult("process_zero_unproven", False)
            stopped = await self._outside_stop_is_proven(
                entity_type,
                job_id,
                identity,
                noted,
                probe,
                purge_disk=purge_disk,
                for_good=deleted_for_good,
                disk_may_be_gone=disk_may_be_gone,
            )
            if stopped and not await self._is_still_kept(
                entity_type, job_id, identity, record
            ):
                stopped = False
            if stopped is False:
                wait = _outside_stop_wait(
                    noted, record.note, probe, for_good=deleted_for_good
                )
                self._report_wait(entity_type, job_id, generation, wait)
                return wait
            if stopped:
                if not await self._db.record_managed_repository_workspace_process_zero(
                    job_id,
                    owner_kind=entity_type,
                    scope="vm",
                    provisioner="vm",
                    runtime_incarnation=generation,
                ):
                    return VMTeardownResult("process_zero_unproven", False)
                # The delete itself did not record it: nothing was proven then.
                # A purge records it when its disk goes, or a crash in between
                # would hide that disk.
                if (
                    record_deleted_status
                    and not (purge_disk and probe.identity.rootdisk_pvc_uid)
                    and not await self._set_context_if_generation(
                        entity_type, job_id, generation, {"status": "deleted"}
                    )
                ):
                    return VMTeardownResult("identity_unknown", False)
        classification = self._classify_captured_probe(
            probe,
            identity,
            purge_disk=purge_disk,
        )
        if (
            classification == "superseded"
            and entity_type == "thread"
            and disk_may_be_gone
            and probe.disposition == "absent"
        ):
            # The VM is gone and so is its disk: another one has the name. That one is
            # not this Session's, and it is left alone.
            classification = "completed"
        if classification == "superseded":
            return VMTeardownResult("identity_superseded", False)
        policy1_retention = "other"
        if (
            entity_type == "job"
            and self.mode == "same-cluster"
            and purge_disk is False
            and _provision_generation(job_id) is not None
        ):
            from orchestrator.services.vm_job_cancel_retention import (
                current_policy1_retention_parent,
            )

            policy1_retention = await current_policy1_retention_parent(
                self._db,
                parent_cleanup,
                job_id=job_id,
                generation=generation,
                vm_uid=identity.vm_uid,
                pvc_uid=identity.rootdisk_pvc_uid,
            )
            if policy1_retention is None:
                return VMTeardownResult("retention_preflight_unproven", False)
        if policy1_retention == "settled" and classification != "completed":
            return VMTeardownResult("retention_preflight_unproven", False)
        if policy1_retention == "open":
            if classification not in {"matched", "completed"}:
                return VMTeardownResult("identity_unknown", False)
            if classification == "completed":
                proven = await self._policy1_stop_settlement_replay(
                    job_id, identity, parent_cleanup
                )
                return VMTeardownResult(
                    "completed" if proven else "process_zero_unproven", proven
                )
            if (
                classification == "matched"
                and not await self._db.claim_managed_repository_workspace_retirement(
                    job_id,
                    owner_kind="job",
                    scope="vm",
                    provisioner="vm",
                    runtime_incarnation=generation,
                )
            ):
                return VMTeardownResult("process_zero_unproven", False)
            from orchestrator.services.vm_pre_ssh_stop_store import VMPreSSHStopStore

            store = VMPreSSHStopStore(self._db)
            try:
                existing = await store.current_intent(
                    job_id, generation, parent_cleanup
                )
            except Exception:
                return VMTeardownResult("process_zero_unproven", False)
            if existing is not None and existing["frozen"].get("kind") == (
                "vm_pre_ssh_stop_candidate_v1"
            ):
                try:
                    proof = await store.committed_proof(
                        job_id, generation, parent_cleanup
                    )
                except Exception:
                    return VMTeardownResult("process_zero_unproven", False)
                if proof is None and not await self._attempt_pre_ssh_positive_stop(
                    job_id,
                    identity,
                    parent_cleanup,
                    require_existing_intent=existing,
                ):
                    return VMTeardownResult("process_zero_unproven", False)
                if proof is not None and proof["frozen"] != existing["frozen"]:
                    return VMTeardownResult("process_zero_unproven", False)
            elif existing is None or existing["frozen"].get("kind") == (
                "vm_job_never_app_ready_retained_stop_candidate_v1"
            ):
                if not await self._attempt_never_app_ready_retained_stop(
                    job_id, identity, parent_cleanup
                ):
                    return VMTeardownResult("process_zero_unproven", False)
            else:
                return VMTeardownResult("process_zero_unproven", False)
            if not await self._release_pre_ssh_stop_finalizer(
                job_id, generation, parent_cleanup
            ):
                return VMTeardownResult("process_zero_unproven", False)
            return await self.delete_vm_captured(
                job_id,
                identity,
                purge_disk=False,
                entity_type="job",
                parent_cleanup=parent_cleanup,
                **({} if record_deleted_status else {"record_deleted_status": False}),
            )
        known = classification in {"completed", "matched"}
        deleted_by_hand = (
            same_cluster
            and probe.disposition == "absent"
            and identity.vm_uid is not None
            and noted is None
            and policy1_retention == "other"
        )
        # Its machine can still be there then, which only that stop waits for.
        if not known and not (
            deleted_by_hand and (stop_without_guest or when_silent is not None)
        ):
            return VMTeardownResult("identity_unknown", False)
        contained = bool(
            self._db
            and await self._db.managed_repository_workspace_process_zero_is_current(
                job_id,
                owner_kind=entity_type,
                scope="vm",
                provisioner="vm",
                runtime_incarnation=generation,
            )
        )

        async def claim_refused() -> VMTeardownResult | None:
            if self._db is None:
                return VMTeardownResult("process_zero_unproven", False)
            try:
                claimed = await self._db.claim_managed_repository_workspace_retirement(
                    job_id,
                    owner_kind=entity_type,
                    scope="vm",
                    provisioner="vm",
                    runtime_incarnation=generation,
                )
            except asyncpg.ObjectInUseError as exc:
                if exc.constraint_name != "active_vm_remote_operation_rebind":
                    raise
                return VMTeardownResult("remote_operation_busy", False)
            return None if claimed else VMTeardownResult("process_zero_unproven", False)

        async def guest_not_stopped(
            answer: str = "guest_not_asked",
            not_asked: str | None = "no address or host key of it is on record",
        ) -> VMTeardownResult:
            # Asked again: the Job could be resumed until its VM was claimed for this.
            ends = at_own_end and await nothing_is_lost()
            running_too = stop_without_guest or ends or (kept and noted is not None)
            if (
                when_silent is not None
                and same_cluster
                and not running_too
                and (
                    not probe.machine_absent
                    or files_given_up
                    and probe.disposition == "present"
                )
            ):
                silent = answer == "guest_silent" or probe.machine_absent
                if not silent or not await when_silent():
                    return VMTeardownResult(
                        answer,
                        False,
                        not_asked=not_asked if answer == "guest_not_asked" else None,
                        disk_is_gone=_disk_is_gone(probe),
                    )
                running_too = True
            if not same_cluster or not (running_too or probe.machine_absent):
                return VMTeardownResult("process_zero_unproven", False)
            if entity_type == "job":
                from orchestrator.services.vm_pre_ssh_stop_store import (
                    VMPreSSHStopStore,
                )

                # That stop holds the launcher Pod until the kubelet reports its
                # end, which is the stronger proof. It is left to finish.
                if await VMPreSSHStopStore(self._db).has_intent(job_id, generation):
                    return VMTeardownResult("process_zero_unproven", False)
            return await self._stop_without_guest(
                entity_type,
                job_id,
                identity,
                parent_cleanup,
                asked=asked and asked["node"],
                purge_disk=purge_disk,
                running_too=running_too,
                deleted_for_good=deleted_for_good,
                disk_may_go=deleted_for_good or (ends and binding is None),
                by_person=by_person,
            )

        # Where its disk is to go too, its guest is still asked first, further down.
        if deleted_by_hand and not contained and classification != "matched":
            return await claim_refused() or await guest_not_stopped("guest_silent")
        if not known:
            return VMTeardownResult("identity_unknown", False)
        if classification == "completed":
            if not contained and policy1_retention != "settled":
                contained = await self._retire_unallocated_preparation(
                    job_id, entity_type, identity, probe
                )
            if contained:
                await self._record_retained_detach(job_id, binding)
                await self._record_gone_disk(
                    entity_type, job_id, identity, probe, purge_disk=purge_disk
                )
                # Found already released (by an upgrade's abort, E4b): the
                # runtime is proven absent, so record it as a delete does. A
                # later permanent delete requires that record.
                if (
                    entity_type == "thread"
                    and not await self._set_context_if_generation(
                        entity_type, job_id, generation, {"status": "deleted"}
                    )
                ):
                    return VMTeardownResult("identity_unknown", False)
            return VMTeardownResult(
                "completed" if contained else "process_zero_unproven",
                contained,
            )

        if contained:
            if entity_type == "job":
                from orchestrator.services.vm_pre_ssh_stop_store import (
                    VMPreSSHStopStore,
                )

                if await VMPreSSHStopStore(self._db).has_intent(job_id, generation):
                    if not isinstance(
                        parent_cleanup, Mapping
                    ) or not await self._release_pre_ssh_stop_finalizer(
                        job_id, generation, parent_cleanup
                    ):
                        return VMTeardownResult("process_zero_unproven", False)
            return await self.delete_vm_captured(
                job_id,
                identity,
                purge_disk=purge_disk,
                entity_type=entity_type,
                **(
                    {"parent_cleanup": parent_cleanup}
                    if parent_cleanup is not None
                    else {}
                ),
                **({} if record_deleted_status else {"record_deleted_status": False}),
            )

        if (
            self._snapshot_service
            and self._snapshot_service.is_available
            and capture_snapshot
            and effective_ssh_host
            and effective_ssh_port
            and not await self._terminal_snapshot_already_captured(
                job_id,
                entity_type=entity_type,
            )
        ):
            try:
                if (
                    not identity.ssh_host_key_fingerprint
                    or await self.revalidate_vm_teardown_identity(
                        job_id,
                        identity,
                        entity_type=entity_type,
                    )
                    != "matched"
                ):
                    return VMTeardownResult("identity_unknown", False)

                async def capture_authority() -> bool:
                    return (
                        await self.revalidate_vm_teardown_identity(
                            job_id,
                            identity,
                            entity_type=entity_type,
                        )
                        == "matched"
                    )

                captured = await self._snapshot_service.capture_vm_snapshot(
                    job_id=job_id,
                    ssh_host=effective_ssh_host,
                    ssh_port=int(effective_ssh_port),
                    source_type="vm",
                    expected_host_key_fingerprint=(identity.ssh_host_key_fingerprint),
                    capture_authority=capture_authority,
                    **({"entity_type": "threads"} if entity_type == "thread" else {}),
                )
                if captured:
                    logger.info(
                        "VM snapshot captured for %s %s before exact release",
                        entity_type,
                        job_id,
                    )
                else:
                    logger.warning(
                        "Captured VM snapshot skipped for job %s; deleting exact "
                        "incarnation under terminal teardown policy",
                        job_id,
                    )
            except Exception:
                logger.exception(
                    "Captured VM snapshot failed for job %s; deleting exact "
                    "incarnation under terminal teardown policy",
                    job_id,
                )
            if (
                await self.revalidate_vm_teardown_identity(
                    job_id,
                    identity,
                    entity_type=entity_type,
                )
                != "matched"
            ):
                return VMTeardownResult("identity_superseded", False)

        if (refused := await claim_refused()) is not None:
            return refused

        current_identity = probe.identity
        never_started = noted is None and _never_ran(record.context, record.note, probe)
        discovered_endpoint = False
        initial_ready_stop = bool(
            entity_type == "job"
            and self.mode == "same-cluster"
            and not purge_disk
            and current_identity is not None
            and current_identity.credential_runtime_started is True
            and isinstance(parent_cleanup, Mapping)
            and isinstance(parent_cleanup.get("retention_preflight"), Mapping)
            and parent_cleanup["retention_preflight"].get("kind")
            == "vm_job_initial_ready_preflight_v1"
        )
        if not never_started:
            if (
                not effective_ssh_host
                and not effective_ssh_port
                and self.mode == "same-cluster"
                and current_identity is not None
                and self._classify_captured_probe(probe, identity, purge_disk=True)
                == "matched"
            ):
                effective_ssh_host = current_identity.ssh_host
                effective_ssh_port = current_identity.ssh_port
                discovered_endpoint = bool(effective_ssh_host and effective_ssh_port)
            if (
                not effective_ssh_host
                or not effective_ssh_port
                or not identity.ssh_host_key_fingerprint
            ):
                if (
                    entity_type == "job"
                    and self.mode == "same-cluster"
                    and current_identity is not None
                    and current_identity.credential_runtime_started is True
                    and (
                        initial_ready_stop
                        or (not effective_ssh_host and not effective_ssh_port)
                    )
                    and not purge_disk
                    and isinstance(parent_cleanup, Mapping)
                    and not (
                        isinstance(parent_cleanup.get("retention_preflight"), Mapping)
                        and parent_cleanup["retention_preflight"].get("kind")
                        == "vm_job_retained_ready_preflight_v1"
                    )
                    and await self._attempt_pre_ssh_positive_stop(
                        job_id, identity, parent_cleanup
                    )
                ):
                    if await self._release_pre_ssh_stop_finalizer(
                        job_id, generation, parent_cleanup
                    ):
                        return await self.delete_vm_captured(
                            job_id,
                            identity,
                            purge_disk=False,
                            entity_type="job",
                            parent_cleanup=parent_cleanup,
                            **(
                                {}
                                if record_deleted_status
                                else {"record_deleted_status": False}
                            ),
                        )
                return await guest_not_stopped()
            # Never learn a new host key from the candidate endpoint. The SSH
            # actuator authenticates the captured, controller-admitted pin.
            retired, answer, not_asked = False, "guest_refused", None
            try:
                retired = await retire_managed_repository_processes(
                    host=effective_ssh_host,
                    port=int(effective_ssh_port),
                    host_key_fingerprint=identity.ssh_host_key_fingerprint,
                    operation="VM managed repository process retirement",
                    **({"silence_raises": True} if when_silent is not None else {}),
                )
            except WorkspaceSilent:
                answer = "guest_silent"
            except WorkspaceNotAsked as exc:
                answer, not_asked = "guest_not_asked", str(exc)
            if not retired:
                if initial_ready_stop and await self._attempt_pre_ssh_positive_stop(
                    job_id, identity, parent_cleanup
                ):
                    if await self._release_pre_ssh_stop_finalizer(
                        job_id, generation, parent_cleanup
                    ):
                        return await self.delete_vm_captured(
                            job_id,
                            identity,
                            purge_disk=False,
                            entity_type="job",
                            parent_cleanup=parent_cleanup,
                            **(
                                {}
                                if record_deleted_status
                                else {"record_deleted_status": False}
                            ),
                        )
                return await guest_not_stopped(answer, not_asked)
        reprobe = await self._probe_vm_teardown_identity(job_id, generation)
        if (
            self._classify_captured_probe(
                reprobe,
                identity,
                purge_disk=purge_disk or discovered_endpoint,
            )
            != "matched"
        ):
            return VMTeardownResult("process_zero_unproven", False)
        if never_started:
            # A machine may have started since the first look.
            record = await self._keep_seen_machine(
                entity_type, job_id, identity, reprobe
            )
            if not record.saved or not _never_ran(record.context, record.note, reprobe):
                return VMTeardownResult("process_zero_unproven", False)
        if (
            not self._db
            or not await self._db.record_managed_repository_workspace_process_zero(
                job_id,
                owner_kind=entity_type,
                scope="vm",
                provisioner="vm",
                runtime_incarnation=generation,
            )
        ):
            return VMTeardownResult("process_zero_unproven", False)
        return await self.delete_vm_captured(
            job_id,
            identity,
            purge_disk=purge_disk,
            entity_type=entity_type,
            **(
                {"parent_cleanup": parent_cleanup} if parent_cleanup is not None else {}
            ),
            **({} if record_deleted_status else {"record_deleted_status": False}),
        )

    # -- a VM whose guest does not answer: deleted and proven from outside ----

    @staticmethod
    def _outside_stop_marker(
        context: Mapping[str, Any], identity: VMTeardownIdentity
    ) -> dict[str, Any] | None:
        """What was noted when this exact VM was deleted without its guest."""
        marker = context.get(_STOP_WITHOUT_GUEST_KEY)
        if (
            not isinstance(marker, Mapping)
            or marker.get("version") != 1
            or marker.get("generation") != identity.provision_generation
            or marker.get("vm_uid") != identity.vm_uid
            or _launcher_node(marker.get("node")) is None
        ):
            return None
        return dict(marker)

    async def _keep_seen_machine(
        self,
        entity_type: str,
        entity_id: str,
        identity: VMTeardownIdentity,
        probe: _VMTeardownProbe,
        *,
        asked: Mapping[str, str] | None = None,
        by_person: str | None = None,
    ) -> _VMRecord:
        """Keep the machine that this answer shows in the VM's own record.

        Once the machine is gone, nothing else names the node it was on. The
        record is read after the answer, so that a newer one is not overruled,
        and the marker follows the note in the same write. Written only when
        something changed.

        The wait of the marker starts when we first saw the machine gone AND its
        node in contact, and starts again after each answer that says otherwise,
        whoever asked. The same for a node that is not in the cluster any more.
        ``asked`` is the node that this answer was asked about; a status poll
        asks about none and only shows machines.

        ``by_person``: the clean-up of a Job that a person deletes for good. The
        marker names it until a look at the VM finds the Job alive again.
        """
        ended, context = await self._current_owner(entity_type, entity_id)
        note = noted = _launcher_note(context, identity)
        marker = marked = self._outside_stop_marker(context, identity)
        if (
            identity.vm_uid is not None
            and probe.identity is not None
            and (
                probe.disposition == "absent"
                or (
                    probe.disposition == "present"
                    and probe.identity.vm_uid == identity.vm_uid
                )
            )
        ):
            note = _launcher_note_after(note, identity.vm_uid, probe)
            if marker is not None:
                marker = self._outside_stop_marker_after(marker, note, probe, asked)
        if marker is not None:
            mark = by_person or (marker.get(_DELETED_BY_PERSON) if ended else None)
            marker = {k: v for k, v in marker.items() if k != _DELETED_BY_PERSON}
            if mark is not None:
                marker[_DELETED_BY_PERSON] = mark
        updates = {
            **({_LAST_LAUNCHER_KEY: note} if note != noted else {}),
            **({_STOP_WITHOUT_GUEST_KEY: marker} if marker != marked else {}),
        }
        saved = not updates or await self._set_context_if_generation(
            entity_type, entity_id, identity.provision_generation, updates
        )
        return _VMRecord(context, note, marker, saved)

    def _outside_stop_marker_after(
        self,
        marker: Mapping[str, Any],
        note: Mapping[str, Any] | None,
        probe: _VMTeardownProbe,
        asked: Mapping[str, str] | None,
    ) -> dict[str, Any]:
        """The marker follows the last node, and its waits follow this answer.

        ``gone_at``: the VM and its machine are gone and the node is in contact.
        ``removed_at``: the cluster does not have that node any more.
        """
        marker = dict(marker)
        # The marker can be older than the last start.
        node = marker["node"] if note is None else note["node"]
        if node is not None and node != marker["node"]:
            marker |= {"node": dict(node), "sent_at": time.time(), "gone_at": None}
            marker.pop("removed_at", None)
        shutdown_s = probe.shutdown_grace_s
        if _whole_seconds(marker.get("shutdown_s")) < (shutdown_s or 0):
            marker["shutdown_s"] = shutdown_s
        about_it = node is not None and node == marker["node"] == asked
        seen = probe.vmi_uid is not None or probe.identity.launcher_node is not None
        if about_it and self._is_gone(probe) and probe.launcher_node_ready_for_s > 0:
            marker["gone_at"] = marker.get("gone_at") or time.time()
        elif seen or asked is not None:
            marker["gone_at"] = None
        if about_it and probe.launcher_node_removed:
            marker["removed_at"] = marker.get("removed_at") or time.time()
        elif asked is not None:
            marker.pop("removed_at", None)
        return marker

    @staticmethod
    def _is_gone(probe: _VMTeardownProbe) -> bool:
        return (
            probe.disposition == "absent"
            and probe.runtime_absence_known
            and probe.machine_absent
        )

    async def _is_still_kept(
        self,
        entity_type: str,
        entity_id: str,
        identity: VMTeardownIdentity,
        record: _VMRecord,
    ) -> bool:
        """Whether no later answer changed what a proof was drawn from."""
        context = await self._current_vm_context(entity_type, entity_id)
        return (
            _launcher_note(context, identity) == record.note
            and self._outside_stop_marker(context, identity) == record.marker
        )

    async def _keep_polled_machine(
        self, entity_type: str, entity_id: str, data: Mapping[str, Any]
    ) -> None:
        """The same for an ordinary, authenticated status answer."""
        generation = _provision_generation(data.get("provision_generation"))
        vm_uid = _safe_vm_uid(data.get("vm_uid"))
        machine = _seen_machine(data)
        node = machine.pop("launcher_node")
        if generation is None or vm_uid is None or machine["vmi_uid"] is None:
            return
        record = await self._current_vm_context(entity_type, entity_id)
        if (
            record.get("provision_generation") != generation
            or record.get("vm_uid") != vm_uid
        ):
            return
        identity = VMTeardownIdentity(generation, vm_uid, None, launcher_node=node)
        await self._keep_seen_machine(
            entity_type,
            entity_id,
            identity,
            _VMTeardownProbe("present", identity, **machine),
        )

    async def _outside_stop_is_proven(
        self,
        entity_type: str,
        entity_id: str,
        identity: VMTeardownIdentity,
        marker: Mapping[str, Any],
        probe: _VMTeardownProbe,
        *,
        purge_disk: bool,
        for_good: bool,
        disk_may_be_gone: bool = False,
    ) -> bool | None:
        """Whether a VM that was deleted from outside has stopped.

        None: the VM is still there, so the delete is repeated. False: gone, but
        not proven stopped, or its disk is not there.

        That the objects are gone proves nothing about a node without contact,
        so the wait of the marker counts. It runs on our clock alone. The seconds
        from the controller come from the node's clock and can be far too many:
        they can only hold the proof back, for a break that we did not see.

        ``for_good``: a person deletes the owner for good. Only then it counts
        too that the node was removed from the cluster, for as long: Kubernetes
        asks an operator to do that for a node that never comes back.

        ``disk_may_be_gone``: the caller tells the owner when its disk is gone.
        """
        if probe.disposition not in {"present", "absent"} or probe.identity is None:
            return None
        proven_before = (
            await self._db.managed_repository_workspace_process_zero_is_current(
                entity_id,
                owner_kind=entity_type,
                scope="vm",
                provisioner="vm",
                runtime_incarnation=identity.provision_generation,
            )
        )
        if proven_before and purge_disk:
            return None  # Only the purge is left, or its disk is gone by now.
        disk = probe.identity.rootdisk_pvc_uid
        if probe.disposition == "present":
            # Its delete got through when its disk is gone before it.
            disk_went = probe.rootdisk_identity_known and disk is None
            return False if purge_disk and disk_went else None
        if not self._is_gone(probe) or not probe.rootdisk_identity_known:
            return False
        if (
            identity.rootdisk_pvc_uid is None or disk != identity.rootdisk_pvc_uid
        ) and not ((purge_disk or disk_may_be_gone) and disk is None):
            self._report_outside_stop(
                marker["generation"],
                "disk",
                "VM of %s %s is gone and its disk %s is missing: nothing is recorded "
                "as kept and the clean-up stays open",
                entity_type,
                entity_id,
                identity.rootdisk_pvc_uid,
            )
            return False
        now = time.time()
        settle_s = _outside_stop_settle_s(marker)
        gone_at, removed_at = marker.get("gone_at"), marker.get("removed_at")
        return (
            proven_before
            or (
                gone_at is not None
                and now - float(gone_at) >= settle_s
                and probe.launcher_node_ready_for_s >= settle_s
            )
            or (
                for_good
                and removed_at is not None
                and now - float(removed_at) >= settle_s
            )
        )

    def _report_wait(
        self, entity_type: str, entity_id: str, generation: str, wait: VMTeardownResult
    ) -> None:
        """Name a VM once that nobody can wait for."""
        if wait.node is not None:
            self._report_outside_stop(
                generation,
                "node",
                "VM of %s %s was deleted or is off, but its node %s does not confirm "
                "that it stopped: the clean-up stays open",
                entity_type,
                entity_id,
                wait.node,
            )
        elif wait.by_hand == "settle":
            self._report_outside_stop(
                generation,
                "unknown_last_node",
                "VM of %s %s is gone and it is not known on which node it last ran: "
                "nothing proves that it stopped and the clean-up stays open",
                entity_type,
                entity_id,
            )

    @staticmethod
    def _owns_disk(probe: _VMTeardownProbe) -> bool | None:
        """Whether the disk goes with the VM, whatever its delete says.

        None: nobody says it now. The disk may go then, so no delete is sent that
        needs it to stay. But it is not known to go: nothing is recorded, and
        nobody is told to do something about it.
        """
        if not vm_persistent_rootdisk_enabled():
            return True
        outlives = probe.rootdisk_outlives_vm
        return None if outlives is None else not outlives

    def _report_owned_disk(
        self, entity_type: str, entity_id: str, generation: str, *, known: bool
    ) -> None:
        self._report_outside_stop(
            generation,
            "owned" if known else "disk_unread",
            "VM of %s %s does not answer. It is not deleted from outside, because "
            + (
                "its disk may go with it: the clean-up stays open"
                if known
                else "nobody says now whether its disk stays without it: it is "
                "asked again"
            ),
            entity_type,
            entity_id,
        )

    def _report_outside_stop(
        self, generation: str, problem: str, message: str, *args: Any
    ) -> None:
        key = (generation, problem)
        if key not in self._reported_outside_stops:
            self._reported_outside_stops.add(key)
            logger.warning(message, *args)

    async def _stop_without_guest(
        self,
        entity_type: str,
        entity_id: str,
        identity: VMTeardownIdentity,
        parent_cleanup: Mapping[str, Any] | None,
        *,
        asked: Mapping[str, str] | None,
        purge_disk: bool,
        running_too: bool,
        deleted_for_good: bool,
        disk_may_go: bool,
        by_person: str | None,
    ) -> VMTeardownResult:
        """Delete a VM whose guest did not answer.

        The node is written to the marker before anything is sent, and nothing is
        sent while it is unknown. The delete keeps the disk. A VM that owns its
        disk takes it along: it is deleted only when that disk may go
        (``disk_may_go``), as when its owner is deleted for good, and then the delete
        says so. For a VM that somebody deleted by hand only the wait starts.

        ``running_too``: also for a VM that still has a machine. ``asked``: the
        node of the marker, if there was one.
        """
        unproven = VMTeardownResult("process_zero_unproven", False)
        generation = identity.provision_generation
        probe = await self._probe_vm_teardown_identity(
            entity_id, generation, **({"launcher_node": asked} if asked else {})
        )
        deleted = probe.disposition == "absent"
        if probe.identity is None or not (
            deleted
            or self._classify_captured_probe(probe, identity, purge_disk=True)
            == "matched"
        ):
            return unproven
        record = await self._keep_seen_machine(
            entity_type, entity_id, identity, probe, asked=asked, by_person=by_person
        )
        if not record.saved:
            return unproven
        note, marker = record.note, record.marker
        off = probe.machine_absent
        if not off and not running_too:
            return unproven
        owns_disk = False if deleted else self._owns_disk(probe)
        if owns_disk is None or (owns_disk and not disk_may_go):
            self._report_owned_disk(
                entity_type, entity_id, generation, known=owns_disk is not None
            )
            return unproven
        node = probe.identity.launcher_node
        if node is None:
            marked = marker["node"] if marker is not None else None
            last = marked if note is None else note["node"]
            # A machine that is there and whose node is not named may be anywhere.
            node = last if off or last == marked else None
        if node is None and off and deleted:
            wait = VMTeardownResult(
                "process_zero_unproven",
                False,
                by_hand="settle",
                disk_is_gone=_disk_is_gone(probe),
            )
            self._report_wait(entity_type, entity_id, generation, wait)
            return wait
        if node is None and off:
            self._report_outside_stop(
                generation,
                "unknown_last_node",
                "VM of %s %s is switched off and it is not known on which node it "
                "ran: it is not deleted and the clean-up stays open. To go on, start "
                "it once: virtctl start agent-vm-%s",
                entity_type,
                entity_id,
                entity_id,
            )
            return VMTeardownResult("process_zero_unproven", False, by_hand="start")
        if node is None:
            self._report_outside_stop(
                generation,
                "unknown_node",
                "VM of %s %s does not answer and the node it runs on is unknown: it "
                "is not deleted from outside and the clean-up stays open",
                entity_type,
                entity_id,
            )
            return unproven
        if marker is None:
            marker = {
                "version": 1,
                "generation": generation,
                "vm_uid": identity.vm_uid,
                "node": dict(node),
                "shutdown_s": probe.shutdown_grace_s,
                "sent_at": time.time(),
                "gone_at": None,
                **({_DELETED_BY_PERSON: by_person} if by_person is not None else {}),
            }
            if not await self._set_context_if_generation(
                entity_type, entity_id, generation, {_STOP_WITHOUT_GUEST_KEY: marker}
            ):
                return unproven
        if (
            owns_disk
            and not purge_disk
            and not await self._note_owned_disk(entity_type, entity_id, identity)
        ):
            return unproven
        accepted = deleted or await self._delete_vm_with_identity(
            entity_id,
            purge_disk=owns_disk and purge_disk,
            provision_generation=generation,
            expected_vm_uid=identity.vm_uid,
            expected_rootdisk_pvc_uid=identity.rootdisk_pvc_uid,
            entity_type=entity_type,
            record_deleted_status=False,
            **(
                {"parent_cleanup": parent_cleanup} if parent_cleanup is not None else {}
            ),
        )
        wait = _outside_stop_wait(marker, note, probe, for_good=deleted_for_good)
        self._report_wait(entity_type, entity_id, generation, wait)
        # With its disk the controller answers only when that is gone, which is
        # after the machine: no answer then says nothing yet.
        if not accepted and not owns_disk:
            self._report_outside_stop(
                generation,
                "refused",
                "VM of %s %s does not answer and its delete from outside was not "
                "accepted: it is tried again and the clean-up stays open",
                entity_type,
                entity_id,
            )
        return wait

    async def delete_orphan_vm_captured(
        self,
        job_id: str,
        identity: VMTeardownIdentity,
        *,
        purge_disk: bool = True,
        parent_cleanup: Mapping[str, Any] | None = None,
    ) -> VMTeardownResult:
        """Delete an inventory-proven VM after both owning rows are absent."""

        generation = _provision_generation(identity.provision_generation)
        vm_uid = _safe_vm_uid(identity.vm_uid)
        rootdisk_uid = _safe_vm_uid(identity.rootdisk_pvc_uid)
        if (
            generation is None
            or vm_uid is None
            or (purge_disk and rootdisk_uid is None)
        ):
            return VMTeardownResult("identity_unknown", False)
        probe = await self._probe_vm_teardown_identity(job_id, generation)
        classification = self._classify_captured_probe(
            probe, identity, purge_disk=purge_disk
        )
        if classification == "completed":
            return VMTeardownResult("completed", True)
        if classification == "superseded":
            return VMTeardownResult("identity_superseded", False)
        if classification != "matched":
            return VMTeardownResult("identity_unknown", False)
        current_identity = probe.identity
        if (
            current_identity is None
            or current_identity.credential_runtime_started is not False
        ):
            # With no owning row there is no endpoint/grant authority from
            # which to prove resident process-zero. Preserve a credential-
            # capable historical VM rather than turning inventory ownership
            # or API deletion into containment evidence.
            return VMTeardownResult("process_zero_unproven", False)
        await self._delete_vm_with_identity(
            job_id,
            purge_disk=purge_disk,
            provision_generation=generation,
            expected_vm_uid=vm_uid,
            expected_rootdisk_pvc_uid=rootdisk_uid,
            **(
                {"parent_cleanup": parent_cleanup} if parent_cleanup is not None else {}
            ),
        )
        reprobe = await self._probe_vm_teardown_identity(job_id, generation)
        reclassification = self._classify_captured_probe(
            reprobe, identity, purge_disk=purge_disk
        )
        if reclassification == "completed":
            return VMTeardownResult("completed", True)
        if reclassification == "superseded":
            return VMTeardownResult("identity_superseded", False)
        return VMTeardownResult("retry_pending", False)

    async def delete_vm(self, job_id: str, purge_disk: bool = True) -> bool:
        """Delete a VM for a job.

        Args:
            job_id: Job UUID.
            purge_disk: False when a recreate is expected (crash recovery, the
                reconciler giving up on a dirty VM) — the controller keeps the
                persistent rootdisk and the Headscale node so the next create
                reattaches the same files. Default True: terminal, everything
                goes. Honoured by the lifecycle controller over NATS or HTTP.

        Returns:
            True if the request was accepted, False otherwise.
        """
        try:
            identity = await self.capture_vm_teardown_identity(job_id)
        except Exception:
            logger.warning(
                "VM delete refused without captured repository-process authority "
                "for job %s",
                job_id,
                exc_info=True,
            )
            return False
        outcome = await self.release_vm_captured(
            job_id,
            identity,
            purge_disk=purge_disk,
            capture_snapshot=False,
        )
        return outcome.disposition == "completed"

    async def _current_retained_purge(
        self,
        job_id,
        generation,
        vm_uid,
        pvc_uid,
        *,
        parent_cleanup=None,
        candidate=None,
    ):
        if self._db is None:
            return None
        from orchestrator.services.vm_job_retained_disk_purge import (
            read_current_retained_purge,
        )

        return await read_current_retained_purge(
            self._db,
            job_id=job_id,
            generation=generation,
            vm_uid=vm_uid,
            pvc_uid=pvc_uid,
            parent_cleanup=parent_cleanup,
            candidate=candidate,
        )

    async def _delete_vm_with_identity(
        self,
        job_id: str,
        *,
        purge_disk: bool,
        provision_generation: str | None,
        expected_vm_uid: str | None = None,
        expected_rootdisk_pvc_uid: str | None = None,
        entity_type: str = "job",
        parent_cleanup: Mapping[str, Any] | None = None,
        record_deleted_status: bool = True,
    ) -> bool:
        generation = _provision_generation(provision_generation)
        if entity_type == "job" and purge_disk:
            try:
                await self._current_retained_purge(
                    job_id,
                    generation,
                    expected_vm_uid,
                    expected_rootdisk_pvc_uid,
                    parent_cleanup=parent_cleanup,
                )
            except Exception:
                logger.warning(
                    "Retained purge transport authority is held", exc_info=True
                )
                return False
        if not await self._ready_parent_is_current(
            parent_cleanup,
            job_id=job_id,
            generation=generation,
            expected_vm_uid=expected_vm_uid,
            expected_pvc_uid=expected_rootdisk_pvc_uid,
            entity_type=entity_type,
        ):
            return False
        if self._nats_available:
            kwargs: dict[str, Any] = {
                "purge_disk": purge_disk,
                "provision_generation": generation,
                "entity_type": entity_type,
            }
            if expected_vm_uid is not None:
                kwargs["expected_vm_uid"] = expected_vm_uid
            if expected_rootdisk_pvc_uid is not None:
                kwargs["expected_rootdisk_pvc_uid"] = expected_rootdisk_pvc_uid
            if parent_cleanup is not None:
                kwargs["parent_cleanup"] = dict(parent_cleanup)
            return await nats_bridge.request_vm_delete(job_id, **kwargs)

        if self._http_available:
            kwargs = {
                "entity_type": entity_type,
                "purge_disk": purge_disk,
                "provision_generation": generation,
            }
            if expected_vm_uid is not None:
                kwargs["expected_vm_uid"] = expected_vm_uid
            if expected_rootdisk_pvc_uid is not None:
                kwargs["expected_rootdisk_pvc_uid"] = expected_rootdisk_pvc_uid
            if parent_cleanup is not None:
                kwargs["parent_cleanup"] = dict(parent_cleanup)
            if not record_deleted_status:
                kwargs["record_deleted_status"] = False
            return await self._delete_http(job_id, **kwargs)

        return False

    async def delete_thread_vm_exact(
        self,
        thread_id: str,
        *,
        provision_generation: str,
        expected_vm_uid: str,
        expected_rootdisk_pvc_uid: str | None,
        purge_disk: bool,
        parent_cleanup: Mapping[str, Any] | None = None,
    ) -> bool:
        """Delete one captured thread VM incarnation, never its successor."""

        generation = _provision_generation(provision_generation)
        vm_uid = _safe_vm_uid(expected_vm_uid)
        rootdisk_uid = _safe_vm_uid(expected_rootdisk_pvc_uid)
        if (
            generation is None
            or vm_uid is None
            or (purge_disk and rootdisk_uid is None)
        ):
            return False
        if await self._current_provision_generation("thread", thread_id) != generation:
            return False
        return await self._delete_vm_with_identity(
            thread_id,
            purge_disk=purge_disk,
            provision_generation=generation,
            expected_vm_uid=vm_uid,
            expected_rootdisk_pvc_uid=rootdisk_uid,
            entity_type="thread",
            **(
                {"parent_cleanup": parent_cleanup} if parent_cleanup is not None else {}
            ),
        )

    async def what_is_left_of_job_vm(
        self, job_id: str, generation: str
    ) -> dict[str, Any] | None:
        """What the cluster has under the name of this Job. None: it is not known.

        ``machine``: a VM of this creation, or what is left of its machine.
        ``stranger``: a VM of another creation, a claim with the label of somebody
        else, or a DataVolume without a claim. ``pvc_uid`` None: there is no disk.
        ``made_by``, ``made_at``: the creation that is written on it, and its time.
        ``maker_known`` False: nobody says that now, so ask again.
        ``going``: Kubernetes deletes the disk already.
        ``takes_disk``: a VM is there and its delete deletes the disk too. None: it is
        not known whether.
        ``namespace``: where nothing was found. An older controller does not say it.
        """
        seen = await self._probe_vm_teardown_identity(
            job_id, generation, any_generation=True
        )
        left = {
            "machine": seen.disposition == "present"
            or seen.disposition == "absent"
            and not (seen.runtime_absence_known and seen.machine_absent),
            "stranger": seen.stranger,
            "pvc_uid": seen.identity and seen.identity.rootdisk_pvc_uid,
            "made_by": seen.rootdisk_made_by,
            "made_at": seen.rootdisk_made_at,
            "maker_known": seen.rootdisk_maker_known,
            "going": seen.rootdisk_going,
            "takes_disk": seen.disposition == "present" and self._owns_disk(seen),
            "namespace": seen.namespace,
        }
        if left["machine"] or left["stranger"]:
            return left
        if (
            seen.disposition != "absent"
            or seen.identity is None
            or not seen.rootdisk_identity_known
        ):
            return None
        return left

    async def prove_legacy_vm_absent(
        self,
        owner_id: str,
        *,
        provision_generation: str,
        entity_type: str = "thread",
    ) -> Literal["gone"] | DiskThatStays | None:
        """Delete a legacy-failed VM generation, then prove it absent.

        A legacy create that failed with an unknown transport outcome may still
        have made a VM. The controller runs create and delete for one name
        under the same lock and refuses a signed request older than its replay
        window, so once that window has passed a delete either removes what a
        late create made or finds nothing; 404 counts as done. Only a signed
        absence observation after the delete is proof: VM, VMI and launcher Pod
        all gone, and the disk as it has to be. A disk that the create left
        behind goes under this proof's own clean-up admission. One that it did
        not make is kept, and a VM that would take it along is not deleted.

        Says what became of the disk: ``gone``, or which one stays.
        None: nothing is proven, ask again. Raises ``VMTakesDiskAlong`` when that
        does not help.
        """
        from orchestrator.services import vm_thread_legacy_absence as legacy_absence
        from orchestrator.services.vm_workspace_recovery_store import (
            VMWorkspaceRecoveryStore,
            vm_cleanup_kwargs,
        )

        generation = _provision_generation(provision_generation)
        if generation is None:
            return None
        if (
            await self._current_provision_generation(entity_type, owner_id)
            != generation
        ):
            return None
        before = await self._probe_vm_teardown_identity(owner_id, generation)
        if before.disposition not in {"absent", "present"} or before.identity is None:
            return None
        if not before.rootdisk_identity_known:
            # There may be a disk, and nobody says whose.
            return None
        store = VMWorkspaceRecoveryStore(self._db)
        disk = before.identity.rootdisk_pvc_uid
        cleanup = None
        stays = False
        if disk is not None:
            cleanup = await legacy_absence.admit_disk_of_absent_vm(
                store,
                owner_id,
                generation,
                disk,
                owner_kind=entity_type,
                made_by=before.rootdisk_made_by,
                made_at=before.rootdisk_made_at,
            )
            stays = cleanup.reason == legacy_absence.DISK_STAYS
            if not cleanup.allowed and not stays:
                logger.warning(
                    "The disk of the failed VM creation of %s %s is not "
                    "deleted yet: %s",
                    entity_type,
                    owner_id,
                    cleanup.reason,
                )
                return None
        if stays and before.disposition == "present":
            owned = self._owns_disk(before)
            if owned is None:
                self._report_owned_disk(entity_type, owner_id, generation, known=False)
                return None
            if owned:
                self._report_outside_stop(
                    generation,
                    "late_owner",
                    "VM of %s %s was made late, on a disk that is not of its "
                    "creation. It is not deleted, because its disk may go with it: "
                    "copy the files out, then delete the VM",
                    entity_type,
                    owner_id,
                )
                raise legacy_absence.VMTakesDiskAlong
        # The admission names no VM, so the delete does not either. The
        # controller deletes only a VM of this generation, by its observed UID.
        if not await self._delete_vm_with_identity(
            owner_id,
            purge_disk=not stays,
            provision_generation=generation,
            expected_vm_uid=None,
            expected_rootdisk_pvc_uid=disk,
            entity_type=entity_type,
            record_deleted_status=False,
            **vm_cleanup_kwargs(cleanup),
        ):
            return None
        after = await self._probe_vm_teardown_identity(owner_id, generation)
        if not (
            after.disposition == "absent"
            and after.identity is not None
            and after.runtime_absence_known
            and after.vmi_absent
            and after.launcher_absent
            and after.rootdisk_identity_known
            and after.identity.rootdisk_pvc_uid == (disk if stays else None)
        ):
            return None
        await legacy_absence.complete_clean_up_of_absent_vm(
            store, owner_id, generation, owner_kind=entity_type
        )
        if not stays:
            return "gone"
        return DiskThatStays(disk, before.rootdisk_made_by, before.rootdisk_made_at)

    async def release_vm(
        self,
        job_id: str,
        ssh_host: Optional[str] = None,
        ssh_port: Optional[int] = None,
    ) -> bool:
        """Snapshot a job VM to S3, then delete it.

        Args:
            job_id: Job UUID.
            ssh_host: SSH host for snapshot (read from DB context if omitted).
            ssh_port: SSH port for snapshot (read from DB context if omitted).

        Returns:
            True if deletion succeeded (snapshot failure is non-fatal).
        """
        try:
            identity = await self.capture_vm_teardown_identity(job_id)
        except Exception:
            logger.warning(
                "VM release refused without exact mutation identity for job %s",
                job_id,
                exc_info=True,
            )
            return False
        outcome = await self.release_vm_captured(
            job_id,
            identity,
            ssh_host=ssh_host,
            ssh_port=ssh_port,
        )
        return outcome.disposition == "completed"

    async def query_status(
        self,
        job_id: str,
        timeout: float = 5.0,
        entity_type: str = "job",
    ) -> Optional[dict]:
        """Query live VM status.

        External mode uses NATS request/reply. Same-cluster mode uses the HTTP
        controller's ``GET /vms/{job_id}`` route.

        Returns:
            Status dict or None if unavailable.
        """
        generation = await self._current_provision_generation(entity_type, job_id)
        phase_token = None
        if entity_type == "job" and self._phase_store is not None:
            try:
                phase_token = await self._phase_store.capture(job_id, generation)
            except Exception:
                logger.exception(
                    "Could not capture VM phase observation for %s", job_id
                )
                return None
            if phase_token is None:
                return None
        result: Optional[dict]
        if self._nats_available:
            result = await nats_bridge.query_vm_status(
                job_id,
                timeout,
                provision_generation=generation,
            )

        elif self._http_available:
            result = await self._query_http(
                job_id,
                timeout,
                provision_generation=generation,
            )

        else:
            return None
        if result is not None:
            if result.get("status") == "not_found":
                return None
            authenticated = result.get("_identity_authenticated") is True
            current = await self._persist_status_identity(
                entity_type,
                job_id,
                result,
                **({"phase_token": phase_token} if phase_token is not None else {}),
            )
            if authenticated:
                await self._keep_polled_machine(entity_type, job_id, result)
            if authenticated and not current:
                return None
            result.pop("_identity_authenticated", None)
        return result

    async def reconcile_workspace_recovery_pin(self, command: Any) -> Mapping[str, Any]:
        """Project one durable DB pin into the controller's Lease registry."""

        if not self._http_available or self._http_client is None:
            raise RuntimeError("same-cluster recovery pin transport is unavailable")
        payload = {
            "recovery_id": str(command.recovery_id),
            "pvc_uid": str(command.pvc_uid),
            "provision_generation": str(command.provision_generation),
            "state": command.desired_state,
            "owner_kind": command.owner_kind,
            "owner_id": str(command.owner_id),
            "namespace": command.namespace,
        }
        if command.controller_pin_uid is not None:
            payload["pin_uid"] = command.controller_pin_uid
        if command.controller_pin_resource_version is not None:
            payload["resource_version"] = command.controller_pin_resource_version
        signed = sign_payload(
            payload,
            direction="request",
            operation="recovery-pin",
            secret=self._lifecycle_hmac_secret,
        )
        auth = signed.get(AUTH_FIELD)
        request_id = auth.get("request_id") if isinstance(auth, Mapping) else None
        response = await self._http_client.post(
            "/workspace-recovery/pins", json=signed, timeout=self._http_timeout
        )
        data = response.json()
        if not isinstance(data, Mapping) or not verify_payload(
            data,
            direction="response",
            operation="recovery-pin",
            secret=self._lifecycle_hmac_secret,
            expected_correlation_id=request_id,
        ):
            raise RuntimeError("workspace recovery pin response is unauthenticated")
        response.raise_for_status()
        return unsigned_payload(data)

    async def observe_workspace_recovery(
        self, captured_identity: Mapping[str, Any]
    ) -> Mapping[str, Any]:
        """Observe recovery authority without calling status persistence."""

        if not self._http_available or self._http_client is None:
            raise RuntimeError("same-cluster recovery observation is unavailable")
        payload = {key: str(value) for key, value in captured_identity.items()}
        signed = sign_payload(
            payload,
            direction="request",
            operation="recovery-observe",
            secret=self._lifecycle_hmac_secret,
        )
        auth = signed.get(AUTH_FIELD)
        request_id = auth.get("request_id") if isinstance(auth, Mapping) else None
        response = await self._http_client.post(
            "/workspace-recovery/observe", json=signed, timeout=self._http_timeout
        )
        data = response.json()
        if not isinstance(data, Mapping) or not verify_payload(
            data,
            direction="response",
            operation="recovery-observe",
            secret=self._lifecycle_hmac_secret,
            expected_correlation_id=request_id,
        ):
            raise RuntimeError("workspace recovery observation is unauthenticated")
        response.raise_for_status()
        observation = dict(unsigned_payload(data))
        owner_kind = str(captured_identity.get("owner_kind") or "")
        owner_id = str(captured_identity.get("owner_id") or "")
        try:
            row = (
                await self._db.get_thread(owner_id)
                if owner_kind == "thread"
                else await self._db.get_job(owner_id)
            )
        except Exception as exc:
            raise RuntimeError("workspace recovery owner read failed") from exc
        if not isinstance(row, Mapping):
            raise RuntimeError("workspace recovery owner is unavailable")
        context = (
            _extract_thread_vm_context(row)
            if owner_kind == "thread"
            else _extract_vm_context(dict(row))
        )
        if any(
            str(context.get(context_key) or "")
            != str(captured_identity.get(captured_key) or "")
            for context_key, captured_key in (
                ("provision_generation", "provision_generation"),
                ("vm_uid", "vm_uid"),
                ("rootdisk_pvc_uid", "root_pvc_uid"),
            )
        ):
            observation["ambiguous"] = True
            return observation
        successor = observation.get("successor")
        if observation.get("ready") is not True or not isinstance(successor, Mapping):
            return observation
        fingerprint = _safe_ssh_host_key_fingerprint(
            context.get("ssh_host_key_fingerprint")
        )
        if fingerprint is None:
            return observation
        from orchestrator.services.vm_readiness import qualify_recovery_successor

        frozen = context.get("creation_preflight") or {}
        frozen = json.loads(frozen) if isinstance(frozen, str) else frozen
        frozen_request = frozen.get("request") if isinstance(frozen, Mapping) else None
        network_profile = (
            frozen_request.get("network_profile")
            if isinstance(frozen_request, Mapping)
            else None
        )
        if (
            owner_kind == "job"
            and network_profile is None
            and context.get("rootdisk_pvc_uid")
        ):
            observation["network_qualification"] = {
                "qualified": False,
                "reason": "retained_network_profile_unproven",
            }
            return observation
        qualified = await qualify_recovery_successor(
            successor,
            host_key_fingerprint=fingerprint,
            network_profile=network_profile,
        )
        if qualified is None:
            return observation
        successor = {**dict(successor), **qualified}
        observation.update(
            {
                "authenticated": True,
                "successor": successor,
                "network_qualification": {
                    **dict(observation.get("network_qualification") or {}),
                    **dict(qualified.get("guest_network") or {}),
                    "address": successor.get("pod_ip"),
                    "cloud_init_cache": "untouched",
                    "legacy_cloud_init_cache_cleaned": False,
                    "qualified": True,
                },
            }
        )
        return observation

    async def list_vms(
        self, *, include_teardown_identity: bool = False
    ) -> Optional[list]:
        """Enumerate the VMs the backend is actually running.

        Inventory source for the lifecycle VM orphan sweep — the DB-derived
        instance view can't see a VM whose owning row was deleted. Returns a
        list of ``{vm_name, entity_id, created_at, phase}`` dicts, or None
        when no transport can answer (docker pool has no dynamic VMs; an old
        controller without the list op times out / 404s). None means
        "unknown", never "no VMs" — callers must not reap on it.
        """
        if self._nats_available:
            if include_teardown_identity:
                return await nats_bridge.request_vm_list(include_teardown_identity=True)
            return await nats_bridge.request_vm_list()

        if self._http_available:
            return await self._list_http(
                include_teardown_identity=include_teardown_identity
            )

        return None

    # HTTP controller backend (same-cluster, controller-mediated)
    #
    # The controller still owns KubeVirt RBAC and the VM template; this
    # transport just swaps NATS for HTTP. Status updates that NATS pushed
    # asynchronously now arrive synchronously in the response body, so
    # context updates happen here in the orchestrator instead of via the
    # vm.lifecycle.status subscription.
    #
    # Caveat: in-VM daemon events (register/heartbeat/freeze/resume) are
    # NOT carried by this transport. Same-cluster deployments that need
    # those still need NATS (or a future HTTP webhook from the daemon).
    # =========================================================================

    async def _create_http(
        self,
        job_id: str,
        agent_config: str,
        vm_image: Optional[str],
        cpu_cores: int,
        memory: str,
        description: str,
        entity_type: str = "job",
        set_provisioning: bool = True,
        provision_generation: str | None = None,
        disk_size: Optional[str] = None,
        initialization: dict | None = None,
        workspace_storage: dict | None = None,
        preparation: dict | None = None,
    ) -> bool | dict[str, Any]:
        """Create a VM by POSTing to the co-located VM controller.

        ``set_provisioning=False`` marks a deferred-create poll re-issue: skip the
        interim 'provisioning' context write so the status stays
        ``waiting_*`` between polls (the response merge below still
        records whatever the controller answered).
        """
        if self._http_client is None:
            return False

        from orchestrator.services.vm_creation_request import (
            build_vm_creation_request,
            capture_vm_creation_request,
        )

        generation = _provision_generation(provision_generation)
        if self._lifecycle_hmac_secret is not None and generation is None:
            logger.error("Refusing authenticated HTTP VM create without a generation")
            return False
        # Only Job creates with a durable store participate in snapshot capture.
        # Legacy no-store and thread transports retain their existing behavior.
        capture_request = (
            entity_type == "job" and generation is not None and self._db is not None
        )
        snapshot = None
        try:
            if capture_request:
                snapshot = await capture_vm_creation_request(
                    self._db,
                    job_id=job_id,
                    generation=generation,
                )
            if snapshot is None:
                network_tier = await self._resolve_network_tier(job_id, entity_type)
                payload = build_vm_creation_request(
                    job_id=job_id,
                    agent_config=agent_config,
                    vm_image=vm_image,
                    cpu_cores=cpu_cores,
                    memory=memory,
                    description=description,
                    entity_type=entity_type,
                    network_tier=network_tier,
                    provision_generation=generation,
                    orchestrator_url=os.getenv("ORCHESTRATOR_URL"),
                    disk_size=disk_size,
                    initialization=initialization,
                    workspace_storage=workspace_storage,
                    preparation=preparation,
                )
                if capture_request:
                    snapshot = await capture_vm_creation_request(
                        self._db,
                        job_id=job_id,
                        generation=generation,
                        request=payload,
                        initial_request=set_provisioning,
                    )
                    if snapshot is None:
                        logger.warning(
                            "No VM is asked for: the record of job %s takes no "
                            "request for generation %s. The job ended, or its "
                            "record is of another VM or of one that is stopped",
                            job_id,
                            generation,
                        )
                        return False
            if snapshot is not None:
                payload = snapshot["request"]
                preparation = payload.get("preparation")
                workspace_storage = payload.get("workspace_storage")
        except WorkspaceNetworkUnavailable:
            # Not a failed create: nothing was sent, and the caller's next
            # attempt reads the network again.
            raise
        except Exception:
            # Capture failure cannot degrade into an uncaptured create. Do not
            # log option values (initialization/description may contain secrets).
            logger.error(
                "VM creation request capture refused for %s %s", entity_type, job_id
            )
            return False
        payload = sign_payload(
            payload,
            direction="request",
            operation="create",
            secret=self._lifecycle_hmac_secret,
        )
        request_auth = payload.get(AUTH_FIELD)
        request_id = (
            request_auth.get("request_id")
            if isinstance(request_auth, Mapping)
            else None
        )

        response_authenticated = False
        observation = {
            "version": 1,
            "provision_generation": generation,
            "outcome": "response_unproven",
            "authenticated": False,
        }
        try:
            if set_provisioning:
                if generation is not None:
                    persisted = await self._set_context_if_generation(
                        entity_type,
                        job_id,
                        generation,
                        # The request is signed: from now on it is valid for a
                        # minute, and a proof that no VM came of it waits longer.
                        {"status": "provisioning", "provisioned_at": time.time()},
                    )
                    if self._db is not None and not persisted:
                        return False
                else:
                    await self._set_context(
                        entity_type, job_id, {"status": "provisioning"}
                    )
            resp = await self._http_client.post("/vms", json=payload)
            data = resp.json()
            if not isinstance(data, Mapping) or not verify_payload(
                data,
                direction="response",
                operation="create",
                secret=self._lifecycle_hmac_secret,
                expected_correlation_id=request_id,
            ):
                raise RuntimeError(
                    "VM controller create response authentication failed"
                )
            data = unsigned_payload(data)
            response_authenticated = (
                self._lifecycle_hmac_secret is not None
                and generation is not None
                and data.get("provision_generation") == generation
            )
            observation.update(
                authenticated=response_authenticated,
                outcome="observed" if response_authenticated else "response_unproven",
            )
            resp.raise_for_status()
            if preparation is not None and data.get("status") == "created":
                receipt = data.get("preparation") or {}
                if (
                    receipt.get("phase") not in {"Succeeded", "ExistingWorkspace"}
                    or receipt.get("allocationId") != job_id
                ):
                    raise RuntimeError(
                        "VM controller did not attest workspace preparation."
                    )
            if workspace_storage is not None and data.get("status") == "created":
                expected_storage = {
                    **workspace_storage,
                    "pvc_uid": data.get("rootdisk_pvc_uid"),
                }
                if data.get("workspace_storage") != expected_storage:
                    raise RuntimeError(
                        "VM controller did not attest the retained workspace binding."
                    )

            updates = {
                "status": data.get("status", "created"),
                "vm_name": data.get("vm_name"),
                "namespace": data.get("namespace"),
                "provisioned_by": "http",
                "creation_observation": observation,
            }
            # New controllers return the immutable admitted VM UID. During a
            # rolling upgrade an older controller may omit it; the fresh
            # context reset leaves vm_uid=None so metering classifies that VM
            # as legacy-unknown instead of trusting its reusable name.
            # Deferred-create responses carry telemetry instead of a VM name
            # (golden import progress, or why the mesh VPN is unreachable);
            # surface it for the dispatcher's poll logging and park message.
            for key in (
                "golden",
                "golden_phase",
                "golden_progress",
                "headscale_error",
                "running_vms",
                "max_concurrent_vms",
                "preparation",
                "error",
            ):
                if data.get(key) is not None:
                    updates[key] = data[key]
            if updates["status"] == "waiting_capacity":
                # The old VM of this name, or None: then the VM cap is full.
                updates["waits_for_vm"] = data.get("waits_for_vm")
            response_generation = _provision_generation(
                data.get("provision_generation")
            )
            identity_updates: dict[str, Any] = {}
            if (
                self._lifecycle_hmac_secret is not None
                and response_generation is not None
                and response_generation == generation
            ):
                if (vm_uid := _safe_vm_uid(data.get("vm_uid"))) is not None:
                    identity_updates["vm_uid"] = vm_uid
                if (
                    rootdisk_pvc_uid := _safe_vm_uid(data.get("rootdisk_pvc_uid"))
                ) is not None:
                    identity_updates["rootdisk_pvc_uid"] = rootdisk_pvc_uid
                    identity_updates |= await self._of_its_maker(
                        entity_type, job_id, response_generation, data
                    )
                if (
                    host_key_fingerprint := _safe_ssh_host_key_fingerprint(
                        data.get("ssh_host_key_fingerprint")
                    )
                ) is not None:
                    # The controller created this pin before the VM and Secret
                    # admission result crossed the authenticated transport. It
                    # belongs in this generation-CAS merge with vm_uid so a
                    # stale response can never arm readiness for a new guest.
                    identity_updates["ssh_host_key_fingerprint"] = host_key_fingerprint
                if identity_updates:
                    identity_updates.update(
                        {
                            "identity_authenticated": True,
                            "identity_provision_generation": response_generation,
                        }
                    )
            if response_generation and response_generation == generation:
                merged = await self._set_context_if_generation(
                    entity_type,
                    job_id,
                    response_generation,
                    {**updates, **identity_updates},
                )
                if (
                    merged
                    and workspace_storage is not None
                    and identity_updates.get("rootdisk_pvc_uid")
                ):
                    from orchestrator.services.retained_vm_workspaces import (
                        record_created,
                    )

                    await record_created(
                        self._db,
                        job_id,
                        workspace_storage,
                        identity_updates["rootdisk_pvc_uid"],
                        namespace=data.get("namespace"),
                    )
                if not merged:
                    if self._lifecycle_hmac_secret is not None:
                        logger.warning(
                            "Ignoring stale authenticated HTTP create response for "
                            "%s %s",
                            entity_type,
                            job_id,
                        )
                    else:
                        await self._set_context(entity_type, job_id, updates)
            else:
                if self._lifecycle_hmac_secret is not None:
                    logger.warning(
                        "Ignoring authenticated HTTP create response with a stale or "
                        "missing provision generation for %s %s",
                        entity_type,
                        job_id,
                    )
                else:
                    await self._set_context(entity_type, job_id, updates)
            if data.get("status") == "waiting_preparation":
                logger.info(
                    "VM create deferred for workspace preparation (%s %s)",
                    entity_type,
                    job_id,
                )
            elif data.get("status") == "waiting_golden":
                logger.info(
                    "VM create deferred (http): golden %s importing (%s %s)",
                    data.get("golden"),
                    entity_type,
                    job_id,
                )
            elif updates.get("waits_for_vm"):
                logger.info(
                    "VM create deferred (http): the older VM %s still shuts down (%s %s)",
                    updates["waits_for_vm"],
                    entity_type,
                    job_id,
                )
            elif data.get("status") == "waiting_capacity":
                logger.info(
                    "VM create deferred (http): capacity %s/%s (%s %s)",
                    data.get("running_vms"),
                    data.get("max_concurrent_vms"),
                    entity_type,
                    job_id,
                )
            elif data.get("status") == "waiting_headscale":
                logger.info(
                    "VM create deferred (http): Headscale unavailable (%s) (%s %s)",
                    data.get("headscale_error"),
                    entity_type,
                    job_id,
                )
            else:
                logger.info(
                    "VM created (http): %s (%s %s)",
                    data.get("vm_name"),
                    entity_type,
                    job_id,
                )
            return dict(data)
        except httpx.HTTPStatusError as e:
            error = _extract_http_error(e.response)
            logger.error(
                "VM controller rejected create for %s %s: %s",
                entity_type,
                job_id,
                error,
            )
            observation.update(
                outcome="rejected" if response_authenticated else "response_unproven",
                http_status=e.response.status_code,
            )
            failure = {
                "status": "failed",
                "error": error,
                "provisioned_by": "http",
                "creation_observation": observation,
            }
            if response_authenticated and data.get("error_code") == DISK_UNUSABLE:
                failure["error_code"] = DISK_UNUSABLE
            if generation is not None:
                await self._set_context_if_generation(
                    entity_type, job_id, generation, failure
                )
            else:
                await self._set_context(entity_type, job_id, failure)
            return False
        except httpx.RequestError as e:
            observation.update(outcome="transport_unknown", authenticated=False)
            if preparation is not None and generation is not None:
                # The controller may already have persisted the build or VM.
                # Poll the SAME admitted allocation; a lost reply is neither a
                # successful build nor permission for another disk writer.
                waiting = {
                    "status": "waiting_preparation",
                    "creation_observation": observation,
                    "preparation": {
                        "allocationId": preparation["allocationId"],
                        "phase": "Pending",
                    },
                }
                if await self._set_context_if_generation(
                    entity_type, job_id, generation, waiting
                ):
                    return waiting
                return False
            if (
                entity_type == "job"
                and not set_provisioning
                and isinstance(e, (httpx.ConnectError, httpx.ConnectTimeout))
            ):
                # A job's poll that never reached the controller (a restart,
                # mostly) created nothing. The job keeps its waiting status
                # and the dispatcher's next tick polls again. Until a poll is
                # answered, the observation is what the job shows as its reason
                # (vm_provisioning_message).
                logger.warning(
                    "VM controller not reachable for job %s (%s); it keeps "
                    "waiting and polls again",
                    job_id,
                    e or type(e).__name__,
                )
                missed = {"creation_observation": observation}
                if generation is not None:
                    await self._set_context_if_generation(
                        entity_type, job_id, generation, missed
                    )
                else:
                    await self._set_context(entity_type, job_id, missed)
                return False
            failure = {
                "status": "failed",
                "error": "VM controller transport unavailable",
                "provisioned_by": "http",
                "creation_observation": observation,
            }
            if generation is not None:
                await self._set_context_if_generation(
                    entity_type, job_id, generation, failure
                )
            else:
                await self._set_context(entity_type, job_id, failure)
            return False
        except Exception as e:
            observation["outcome"] = "response_unproven"
            logger.error("HTTP create failed for %s %s: %s", entity_type, job_id, e)
            failure = {
                "status": "failed",
                "error": str(e),
                "provisioned_by": "http",
                "creation_observation": observation,
            }
            if generation is not None:
                await self._set_context_if_generation(
                    entity_type, job_id, generation, failure
                )
            else:
                await self._set_context(entity_type, job_id, failure)
            return False

    async def _delete_http(
        self,
        job_id: str,
        entity_type: str = "job",
        purge_disk: bool = True,
        provision_generation: str | None = None,
        expected_vm_uid: str | None = None,
        expected_rootdisk_pvc_uid: str | None = None,
        parent_cleanup: Mapping[str, Any] | None = None,
        record_deleted_status: bool = True,
    ) -> bool:
        """Delete a VM by sending DELETE to the co-located VM controller.

        ``record_deleted_status=False`` leaves the owner's VM record to the
        caller, which settles it only after its own absence proof.
        """
        if self._http_client is None:
            return False

        generation = _provision_generation(provision_generation)
        if self._lifecycle_hmac_secret is not None and generation is None:
            logger.error(
                "Refusing authenticated HTTP VM delete for %s without a current "
                "provision generation",
                job_id,
            )
            return False
        signed_payload = {
            "job_id": job_id,
            "purge_disk": purge_disk,
            "provision_generation": generation,
        }
        if entity_type != "job":
            signed_payload["entity_type"] = entity_type
        if expected_vm_uid is not None:
            signed_payload["expected_vm_uid"] = expected_vm_uid
        if expected_rootdisk_pvc_uid is not None:
            signed_payload["expected_rootdisk_pvc_uid"] = expected_rootdisk_pvc_uid
        params: dict[str, str] = {}
        if parent_cleanup is not None:
            signed_payload["parent_cleanup"] = json.dumps(
                parent_cleanup, sort_keys=True, separators=(",", ":")
            )
            params["parent_cleanup"] = signed_payload["parent_cleanup"]
        if entity_type != "job":
            params["entity_type"] = entity_type
        if not purge_disk:
            params["purge_disk"] = "false"
        if generation is not None:
            params["provision_generation"] = generation
        if expected_vm_uid is not None:
            params["expected_vm_uid"] = expected_vm_uid
        if expected_rootdisk_pvc_uid is not None:
            params["expected_rootdisk_pvc_uid"] = expected_rootdisk_pvc_uid
        binding = await self._storage_context(job_id)
        if binding is not None:
            signed_payload["workspace_storage"] = json.dumps(
                binding, sort_keys=True, separators=(",", ":")
            )
            params["workspace_storage"] = signed_payload["workspace_storage"]
        params.update(
            _http_lifecycle_query(
                signed_payload,
                operation="delete",
                secret=self._lifecycle_hmac_secret,
            )
        )
        request_id = params.get("lifecycle_auth_request_id")
        try:
            resp = await self._http_client.delete(f"/vms/{job_id}", params=params)
            data: Mapping[str, Any] | None = None
            if self._lifecycle_hmac_secret is not None or resp.status_code != 404:
                candidate = resp.json()
                if not isinstance(candidate, Mapping) or not verify_payload(
                    candidate,
                    direction="response",
                    operation="delete",
                    secret=self._lifecycle_hmac_secret,
                    expected_correlation_id=request_id,
                ):
                    raise RuntimeError(
                        "VM controller delete response authentication failed"
                    )
                data = unsigned_payload(candidate)
            if resp.status_code != 404:
                resp.raise_for_status()
            if self._lifecycle_hmac_secret is not None:
                response_generation = _provision_generation(
                    data.get("provision_generation") if data else None
                )
                if response_generation != generation:
                    raise RuntimeError(
                        "VM controller delete response generation mismatch"
                    )
            if not record_deleted_status:
                pass
            elif generation is not None:
                await self._set_context_if_generation(
                    entity_type, job_id, generation, {"status": "deleted"}
                )
            else:
                await self._set_context(entity_type, job_id, {"status": "deleted"})
            logger.info("VM deleted (http): %s %s", entity_type, job_id)
            return True
        except httpx.HTTPStatusError as e:
            error = _extract_http_error(e.response)
            logger.error(
                "VM controller rejected delete for %s %s: %s",
                entity_type,
                job_id,
                error,
            )
            return False
        except Exception as e:
            logger.error("HTTP delete failed for %s %s: %s", entity_type, job_id, e)
            return False

    async def _query_http(
        self,
        job_id: str,
        timeout: float = 5.0,
        provision_generation: str | None = None,
        *,
        exact_absence: bool = False,
        workspace_storage: Mapping[str, Any] | None = None,
        retained_ready_stop_candidate: Mapping[str, Any] | None = None,
        launcher_node: Mapping[str, str] | None = None,
        any_generation: bool = False,
    ) -> Optional[dict]:
        """Query VM status via the co-located VM controller.

        ``any_generation``: also an answer about another VM with this name.
        """
        if self._http_client is None:
            return None

        generation = _provision_generation(provision_generation)
        if self._lifecycle_hmac_secret is not None and generation is None:
            return None
        signed_payload = {
            "job_id": job_id,
            "provision_generation": generation,
        }
        params: dict[str, str] = {}
        if generation is not None:
            params["provision_generation"] = generation
        if exact_absence:
            signed_payload["exact_absence"] = True
            params["exact_absence"] = "true"
        if launcher_node is not None:
            signed_payload["launcher_node"] = json.dumps(
                dict(launcher_node), sort_keys=True, separators=(",", ":")
            )
            params["launcher_node"] = signed_payload["launcher_node"]
        if retained_ready_stop_candidate is not None:
            from shared.vm_cancel_retention import valid_ready_retention_candidate

            if (
                self._lifecycle_hmac_secret is None
                or not valid_ready_retention_candidate(retained_ready_stop_candidate)
                or retained_ready_stop_candidate["job_id"] != job_id
                or retained_ready_stop_candidate["provision_generation"] != generation
            ):
                return None
            encoded = json.dumps(
                dict(retained_ready_stop_candidate),
                sort_keys=True,
                separators=(",", ":"),
            )
            signed_payload["retained_ready_stop_candidate"] = encoded
            params["retained_ready_stop_candidate"] = encoded
        binding = await self._storage_context(job_id)
        if workspace_storage is not None:
            from shared.vm_workspace_storage import storage_binding

            try:
                captured = storage_binding(workspace_storage)
            except (KeyError, TypeError, ValueError):
                return None
            if binding != captured:
                return None
        if binding is not None:
            signed_payload["workspace_storage"] = json.dumps(
                binding, sort_keys=True, separators=(",", ":")
            )
            params["workspace_storage"] = signed_payload["workspace_storage"]
        params.update(
            _http_lifecycle_query(
                signed_payload,
                operation="status",
                secret=self._lifecycle_hmac_secret,
            )
        )
        request_id = params.get("lifecycle_auth_request_id")
        try:
            resp = await self._http_client.get(
                f"/vms/{job_id}", params=params, timeout=timeout
            )
            data = resp.json()
            if not isinstance(data, Mapping) or not verify_payload(
                data,
                direction="response",
                operation="status",
                secret=self._lifecycle_hmac_secret,
                expected_correlation_id=request_id,
            ):
                return None
            result = unsigned_payload(data)
            if (
                self._lifecycle_hmac_secret is not None
                and not any_generation
                and _provision_generation(result.get("provision_generation"))
                != generation
            ):
                return None
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            if self._lifecycle_hmac_secret is not None:
                result["_identity_authenticated"] = True
            return result
        except Exception as e:
            logger.debug("HTTP status query failed for job %s: %s", job_id, e)
            return None

    async def _list_http(
        self, *, include_teardown_identity: bool = False
    ) -> Optional[list]:
        """List managed VMs via the co-located VM controller.

        A 404 means the controller predates the list op — unknown, not empty.
        """
        if self._http_client is None:
            return None

        try:
            signed_payload = {
                **(
                    {"include_teardown_identity": True}
                    if include_teardown_identity
                    else {}
                )
            }
            params = _http_lifecycle_query(
                signed_payload, operation="list", secret=self._lifecycle_hmac_secret
            )
            if include_teardown_identity:
                params["include_teardown_identity"] = "true"
            resp = await self._http_client.get(
                "/vms",
                params=params,
            )
            if resp.status_code == 404:
                return None
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, Mapping) or not verify_payload(
                data,
                direction="response",
                operation="list",
                secret=self._lifecycle_hmac_secret,
                expected_correlation_id=params.get("lifecycle_auth_request_id"),
            ):
                return None
            vms = unsigned_payload(data).get("vms")
            return vms if isinstance(vms, list) else None
        except Exception as e:
            logger.debug("HTTP VM list failed: %s", e)
            return None

    async def _set_context(
        self, entity_type: str, entity_id: str, updates: dict
    ) -> None:
        """Route context updates to the right table based on entity type."""
        if entity_type == "thread":
            await self._set_thread_vm_context(entity_id, updates)
        else:
            await self._set_vm_context(entity_id, updates)

    # =========================================================================
    # Helpers
    # =========================================================================

    async def _resolve_network_tier(self, work_id: str, kind: str) -> str:
        """The network tier a new VM is labelled with. Never a guess: raises
        ``WorkspaceNetworkUnavailable`` when it can't be read, when the
        installation renders no policy for it, or when it has no internet (a
        VM can't be held to such a network yet)."""
        return await workspace_network_tier(self._db, work_id, kind, vm=True)

    @staticmethod
    def _fresh_provision_ctx() -> dict:
        """Reap-counter/endpoint reset + provision timestamp for a new VM.

        Merged into context.vm at the start of every (re)provision so the new
        incarnation does not inherit the previous one's snapshot_attempts (which
        would make the lifecycle reaper's attempts_exhausted instantly true), a
        dead ssh_host, or stale SSH-readiness probe identity. ``provisioned_at``
        (epoch seconds) anchors the dispatcher's provisioning-timeout escalation.
        """
        return {
            "snapshot_attempts": 0,
            "save_retry_at": None,
            "unsaved_reported": None,
            "error_code": None,
            "ssh_host": None,
            "ssh_port": None,
            "ssh_registration_id": None,
            "registered_at": None,
            "ssh_verified_at": None,
            "ssh_probe_attempts": 0,
            "ssh_probe_error": None,
            "ssh_probe_failed_at": None,
            # A fresh provision gets a fresh controller-owned keypair. Leave
            # readiness fail-closed until the admitted controller response
            # installs the matching public fingerprint for this generation.
            "ssh_host_key_fingerprint": None,
            # Never let a previous VM incarnation's UID authenticate the next
            # one between create dispatch and the admitted controller result.
            "vm_uid": None,
            "_runtime_incarnation": None,
            # A PVC name is reusable.  Only the newly admitted immutable UID
            # may authenticate this incarnation's rootdisk for metering.
            "rootdisk_pvc_uid": None,
            ROOTDISK_FOUND_KEY: None,
            "network_profile_evidence": None,
            "identity_authenticated": False,
            "identity_provision_generation": None,
            "creation_request": None,
            "creation_observation": None,
            "admission_accounting_version": 1,
            "provision_admission": None,
            "provisioning": None,
            "provisioning_revision": 0,
            "provisioning_attention_reason": None,
            # Opaque incarnation nonce. Controller identities are merged only
            # through a DB-side compare-and-merge against this exact value.
            "provision_generation": str(uuid4()),
            # The provisioner now owns and attests the guest host key. Canvas
            # remains closed until its separate workspace-generation binding
            # is implemented; key ownership alone does not enable that gate.
            CANVAS_WORKSPACE_GENERATION_KEY: None,
            # Golden-wait anchor from a previous incarnation must not cap this
            # provision's patience for a cold golden import (dispatcher stamps
            # it again on the first waiting_golden it sees). Same for the
            # Headscale-wait anchor.
            "golden_wait_started_at": None,
            "capacity_wait_started_at": None,
            "headscale_wait_started_at": None,
            "preparation_wait_started_at": None,
            "preparation_request": None,
            "preparation": None,
            # Same for the teardown anchor: a stale one would make this
            # incarnation read as instantly-stuck the moment it enters
            # 'deleting', and the dispatcher would recycle it on sight.
            "deleting_started_at": None,
            "retirement_attempts": 0,
            "retirement_cleanup_pending": False,
            "retirement_last_result": None,
            "retirement_retry_after": None,
            "headscale_error": None,
            "provisioned_at": time.time(),
        }

    @property
    def answers_are_signed(self) -> bool:
        """Whether the controller can prove what it says about a disk."""
        return self._lifecycle_hmac_secret is not None and bool(
            self._nats_available or self._http_available
        )

    async def _its_kept_disk(self, entity_type: str, entity_id: str) -> KeptDisk | None:
        """The disk that the next VM of this owner has to get. Raises when it is not
        there, or when nobody can say it now."""
        if self._db is None:
            return None
        if entity_type == "thread":
            document = (await self._db.get_thread(entity_id) or {}).get("metadata")
        else:
            document = (await self._db.get_job(entity_id) or {}).get("context")
        return await refuse_without_its_disk(
            self,
            self._db,
            owner_kind=entity_type,
            owner_id=entity_id,
            document=document,
        )

    async def _of_the_jobs_vm_before(self, job_id: str) -> dict[str, Any]:
        """What the next record keeps: a Resume may have put the last one aside,
        and a try that was cut off before it asked for the VM is gone on with."""
        if not self._db:
            return of_the_vm_before()
        from orchestrator.services.vm_thread_legacy_absence import never_asked_for

        context = (await self._db.get_job(job_id) or {}).get("context") or {}
        if isinstance(context, str):
            context = json.loads(context)
        begun = await never_asked_for(self._db, job_id, context.get("vm") or {})
        return {
            **of_the_vm_before(context.get("vm"), context.get("last_vm")),
            **({"provision_generation": begun} if begun is not None else {}),
        }

    async def _set_vm_context(self, job_id: str, updates: dict) -> None:
        """Atomically merge updates into the job's context.vm key."""
        if not self._db:
            return

        try:
            await self._db.merge_vm_context(job_id, updates)
        except Exception:
            logger.exception("Failed to update VM context for job %s", job_id)

    # =========================================================================
    # Thread VM support (persistent agent sessions)
    # =========================================================================

    async def create_thread_vm(
        self,
        thread_id: str,
        agent_config: str = "worker_base",
        vm_image: Optional[str] = None,
        cpu_cores: int = 8,
        memory: str = "16Gi",
        description: str = "",
        *,
        disk_size: Optional[str] = None,
        initialization: dict | None = None,
        preparation: dict | None = None,
        network_profile: dict | None = None,
        expected_runtime_generation: str | None = None,
        expected_agent_id: str | None = None,
        expected_attach_token: str | None = None,
        expected_vm_context: Mapping[str, Any] | None = None,
        wake_operation_id: str | None = None,
        retained_resume_id: str | None = None,
        poll: bool = False,
        initial_creation: Mapping[str, Any] | None = None,
    ) -> bool | dict[str, Any]:
        """Create a VM for a persistent thread.

        Mirrors create_vm() but routes context to threads.metadata.vm
        and uses entity_type="thread" for NATS bridge routing.

        Returns:
            True if the request was accepted, False otherwise.
        """
        if (wake_operation_id is not None or retained_resume_id is not None) and (
            poll or preparation is not None or initialization is not None
        ):
            return False
        if preparation is not None:
            preparation = await self._validate_preparation(
                thread_id, "thread", preparation
            )
        if initialization is not None:
            from shared.workspace_initialization import validate_initialization_request

            initialization = validate_initialization_request(initialization)
            if self.mode != "same-cluster":
                raise ValueError(
                    "Workspace initialization requires same-cluster VM hosting."
                )
        if self.mode == "external":
            logger.warning("Thread VM create refused: %s", self.unavailable_reason)
            return False
        preparation_context = None
        if preparation is not None and not any(
            (expected_vm_context or {}).get(key)
            for key in ("vm_uid", "rootdisk_pvc_uid", "provision_generation")
        ):
            preparation_context, waiting = await self._prepare_thread_workspace(
                thread_id,
                preparation,
                expected_runtime_generation=expected_runtime_generation,
                expected_agent_id=expected_agent_id,
                expected_attach_token=expected_attach_token,
                expected_vm_context=expected_vm_context,
                **({"initial_creation": initial_creation} if initial_creation else {}),
            )
            if preparation_context is None:
                return waiting
        # Thread VM creation is a lifecycle effect, not a best-effort metadata
        # merge.  Install its authenticated provision generation under the
        # exact open pinned T/G/actor tuple before NATS or HTTP can observe a
        # request.  A stale route read, End, Resume, rebind, or DB failure is a
        # hard refusal with zero external calls.
        fresh_context = self._fresh_provision_ctx()
        retained = None
        if retained_resume_id is not None:
            if self._db is None or wake_operation_id is not None:
                return False
            from orchestrator.services.vm_thread_retained_resume import (
                operation_on_conn,
            )

            async with self._db.acquire() as conn:
                retained = await operation_on_conn(conn, retained_resume_id, thread_id)
            if retained is None:
                return False
            fresh_context["provision_generation"] = str(
                retained["provision_generation"]
            )
            fresh_context["retained_resume_id"] = str(retained["id"])
            fresh_context["rootdisk"] = None

        if wake_operation_id is not None:
            try:
                wake_id = UUID(str(wake_operation_id))
            except (TypeError, ValueError):
                return False
            wake = (
                await self._db.fetchrow(
                    "SELECT wake_generation,wake_request_id,pvc_uid FROM "
                    "vm_idle_operations WHERE id=$1 AND owner_kind='thread' "
                    "AND owner_id=$2 AND release_kind='pinned_thread' "
                    "AND closed_at IS NULL",
                    wake_id,
                    UUID(thread_id),
                )
                if self._db is not None
                else None
            )
            if (
                wake is None
                or wake["wake_generation"] is None
                or wake["wake_request_id"] is None
            ):
                return False
            fresh_context["provision_generation"] = str(wake["wake_generation"])
            fresh_context["idle_wake_operation_id"] = str(wake_id)
            fresh_context["idle_wake_request_id"] = str(wake["wake_request_id"])
            fresh_context["idle_predecessor_pvc_uid"] = str(wake["pvc_uid"])
        fresh_context.update(
            initialization=initialization,
            preparation_request=preparation,
            preparation=None,
            preparation_wait_started_at=time.time()
            if preparation is not None
            else None,
            initialization_receipt=None,
            initialization_started_at=None,
        )
        fresh_context["status"] = "provisioning"
        if poll:
            if not isinstance(
                expected_vm_context, Mapping
            ) or not _provision_generation(
                expected_vm_context.get("provision_generation")
            ):
                return False
            fresh_context["provision_generation"] = expected_vm_context[
                "provision_generation"
            ]
            for key in (
                "preparation_wait_started_at",
                "golden_wait_started_at",
                "capacity_wait_started_at",
                "headscale_wait_started_at",
            ):
                fresh_context[key] = expected_vm_context.get(
                    key
                ) or expected_vm_context.get("provisioned_at")
        generation = fresh_context["provision_generation"]
        if preparation_context is not None:
            fresh_context["preparation_wait_started_at"] = preparation_context[
                "preparation_wait_started_at"
            ]
        if self._db is None or expected_runtime_generation is None:
            return False
        begin_impl = getattr(self._db, "begin_pinned_thread_vm_provisioning", None)
        if not callable(begin_impl):
            return False
        from shared.vm_resource_policy import configured_enforcement_required

        try:
            resource_enforced = configured_enforcement_required()
        except ValueError:
            return False
        if (
            not resource_enforced
            and os.getenv("VM_NETWORK_PROFILE_ENABLED", "false").lower() == "true"
        ):
            return False
        if retained is not None and not resource_enforced and not retained["nonquota"]:
            return False
        # Durable creation authority is a lifecycle requirement independent of
        # optional resource quotas. Retry-enabled thread VMs must use the same
        # immutable request/effect protocol as jobs even when quotas are off.
        durable_creation = resource_enforced or (
            self.mode == "same-cluster"
            and os.getenv("VM_CREATION_RETRY_ENABLED", "false").lower() == "true"
        )
        if retained is not None and not durable_creation:
            return False
        disk = None
        if not (durable_creation and poll):
            try:
                disk = await self._its_kept_disk("thread", thread_id)
            except (KeptDiskNotThere, KeptDiskUnchecked) as refused:
                await tell_session(self._db, thread_id, refused)
                return False
            if (expected_vm_context or {}).get(KEPT_DISK_NOT_THERE_KEY):
                fresh_context[KEPT_DISK_NOT_THERE_KEY] = None
        creation_source = None
        if durable_creation:
            # A claimed immutable source is the only route to a v3 effect. A
            # polling caller reuses its durable request; it never installs a
            # second source or replays a legacy POST/NATS create.
            if (
                self.mode != "same-cluster"
                or os.getenv("VM_CREATION_RETRY_ENABLED", "false").lower() != "true"
                or self._http_client is None
                or self._lifecycle_hmac_secret is None
            ):
                return False
            if poll:
                request_id = (expected_vm_context or {}).get("creation_request_id")
                if request_id is None:
                    return False
                try:
                    source = await self._db.fetchrow(
                        "SELECT owner_kind,thread_id,thread_runtime_generation,"
                        "thread_agent_id,thread_attach_token,provision_generation "
                        "FROM vm_creation_retries WHERE request_id=$1",
                        UUID(request_id),
                    )
                except (TypeError, ValueError):
                    return False
                exact_source = bool(
                    source
                    and source["owner_kind"] == "thread"
                    and str(source["thread_id"]) == thread_id
                    and str(source["thread_runtime_generation"])
                    == expected_runtime_generation
                    and str(source["provision_generation"]) == generation
                    and (
                        str(source["thread_agent_id"])
                        if source["thread_agent_id"]
                        else None
                    )
                    == expected_agent_id
                    and (
                        str(source["thread_attach_token"])
                        if source["thread_attach_token"]
                        else None
                    )
                    == expected_attach_token
                )
                if exact_source:
                    return True
                from orchestrator.services.vm_thread_network import (
                    confirmed_pre_setup_source,
                )

                return await confirmed_pre_setup_source(
                    self._db,
                    thread_id=thread_id,
                    request_id=request_id,
                    generation=generation,
                    runtime_generation=expected_runtime_generation,
                    agent_id=expected_agent_id,
                    attach_token=expected_attach_token,
                )
            from orchestrator.services.vm_creation_request import (
                build_vm_creation_request,
            )
            from orchestrator.services.vm_creation_transport import (
                CreationConfigurationUnavailable,
                resolve_vm_creation_configuration,
            )

            try:
                from shared.vm_network_profile import selected_profile

                if retained is not None:
                    prior_request = retained["request"]
                    if vm_image not in (None, prior_request.get("vm_image")) or (
                        network_profile is not None
                        and network_profile != prior_request.get("network_profile")
                    ):
                        return False
                    vm_image = prior_request.get("vm_image")
                    network_profile = prior_request.get("network_profile")
                elif wake_operation_id is not None:
                    from orchestrator.services.vm_thread_network import (
                        document,
                        profile_enabled,
                    )

                    predecessor = await self._db.fetchrow(
                        "SELECT canonical_request FROM vm_creation_retries "
                        "WHERE owner_kind='thread' AND thread_id=$1 "
                        "AND provision_generation=$2",
                        UUID(thread_id),
                        UUID(
                            str((expected_vm_context or {}).get("provision_generation"))
                        ),
                    )
                    prior_request = (
                        document(predecessor["canonical_request"])
                        if (predecessor is not None)
                        else None
                    )
                    inherited = (
                        prior_request.get("network_profile")
                        if (prior_request is not None)
                        else None
                    )
                    if prior_request is None and profile_enabled():
                        return False
                    if network_profile is not None and network_profile != inherited:
                        return False
                    network_profile = inherited
                    if inherited is not None:
                        if vm_image not in (None, prior_request.get("vm_image")):
                            return False
                        vm_image = prior_request.get("vm_image")
                else:
                    selected = selected_profile(
                        vm_image,
                        prepared=(
                            preparation is not None
                            or (expected_vm_context or {}).get("rootdisk_pvc_uid")
                            is not None
                        ),
                    )
                    if network_profile is not None and network_profile != selected:
                        return False
                    network_profile = selected
                network_tier = await self._resolve_network_tier(thread_id, "thread")
                request = build_vm_creation_request(
                    job_id=thread_id,
                    entity_type="thread",
                    agent_config=agent_config,
                    vm_image=vm_image,
                    cpu_cores=cpu_cores,
                    memory=memory,
                    description=description,
                    network_tier=network_tier,
                    provision_generation=generation,
                    orchestrator_url=os.getenv("ORCHESTRATOR_URL"),
                    disk_size=disk_size,
                    initialization=initialization,
                    preparation=preparation,
                    network_profile=network_profile,
                )
                resolved = await resolve_vm_creation_configuration(
                    self._http_client,
                    request,
                    secret=self._lifecycle_hmac_secret,
                )
                configuration_version = resolved["controller_configuration"].get(
                    "version"
                )
                if (
                    configuration_version not in {1, 3}
                    or resource_enforced
                    and configuration_version != 3
                ):
                    return False
                from shared.vm_creation_retry import canonical_request_digest
                from shared.vm_creation_issuance import canonical_configuration_digest

                frozen_request = resolved["request"]
                frozen_config = resolved["controller_configuration"]
                creation_source = {
                    "request_id": (
                        str(retained["request_id"]) if retained is not None else None
                    )
                    or fresh_context.get("idle_wake_request_id")
                    or str(uuid4()),
                    "request": frozen_request,
                    "request_digest": canonical_request_digest(frozen_request),
                    "controller_configuration": frozen_config,
                    "controller_configuration_digest": canonical_configuration_digest(
                        frozen_config
                    ),
                }
            except (CreationConfigurationUnavailable, ValueError, TypeError, KeyError):
                return False
            # The VM before stays in the creations of this Session.
            fresh_context.update(of_the_disk_before(expected_vm_context))
        else:
            fresh_context.update(of_the_vm_before(expected_vm_context))
        try:
            persisted = await begin_impl(
                thread_id,
                expected_runtime_generation=expected_runtime_generation,
                expected_agent_id=expected_agent_id,
                expected_attach_token=expected_attach_token,
                expected_vm_context=expected_vm_context,
                provision_context=fresh_context,
                wake_operation_id=wake_operation_id,
                **(
                    {"retained_resume_id": retained_resume_id}
                    if retained_resume_id is not None
                    else {}
                ),
                **({"creation_source": creation_source} if creation_source else {}),
                **({"poll": True} if poll else {}),
                **({"initial_creation": initial_creation} if initial_creation else {}),
                **(
                    {"expected_preparation_context": preparation_context}
                    if preparation_context is not None
                    else {}
                ),
            )
        except Exception:
            logger.exception(
                "Failed to install pinned VM provision authority for %s",
                thread_id,
            )
            return False
        if not persisted:
            return False

        if durable_creation:
            # The controller retry service owns every subsequent POST and
            # observation. A boolean here means durable source admission only.
            return True

        result: bool | dict[str, Any]
        if self._nats_available:
            result = await nats_bridge.request_vm_create(
                job_id=thread_id,
                agent_config=agent_config,
                vm_image=vm_image,
                cpu_cores=cpu_cores,
                memory=memory,
                description=description,
                entity_type="thread",
                set_provisioning=False,
                provision_generation=generation,
                **({"disk_size": disk_size} if disk_size is not None else {}),
                **(
                    {"initialization": initialization}
                    if initialization is not None
                    else {}
                ),
            )
        elif self._http_available:
            result = await self._create_http(
                job_id=thread_id,
                agent_config=agent_config,
                vm_image=vm_image,
                cpu_cores=cpu_cores,
                memory=memory,
                disk_size=disk_size,
                **({"preparation": preparation} if preparation is not None else {}),
                **(
                    {"initialization": initialization}
                    if initialization is not None
                    else {}
                ),
                description=description,
                entity_type="thread",
                set_provisioning=False,
                provision_generation=generation,
            )
        else:
            result = False
        got_another_disk(result, disk, "thread", thread_id)
        if not result and not await start_was_refused(
            self._db, owner_kind="thread", owner_id=thread_id
        ):
            await self._set_thread_vm_context_if_generation(
                thread_id,
                generation,
                {
                    "status": "failed",
                    "error": "VM create dispatch was not accepted",
                },
            )
        return result

    async def _prepare_thread_workspace(self, thread_id, preparation, **authority):
        """Admit cache work separately from the physical VM lifecycle."""
        if self._db is None or authority.get("expected_runtime_generation") is None:
            return None, False
        context = self._fresh_provision_ctx()
        context.update(
            status="provisioning",
            preparation_request=preparation,
            preparation_wait_started_at=time.time(),
            preparation_only=True,
        )
        begin = self._db.begin_pinned_thread_vm_provisioning
        stage = await begin(
            thread_id, **authority, provision_context=context, preparation_only=True
        )
        if not stage:
            # A resumed runtime must retire the old cache allocation before
            # replacing its durable cancellation record.
            thread = await self._db.get_thread(thread_id)
            from orchestrator.services.stateless_workspace_gate import (
                thread_metadata_object,
            )

            metadata = thread_metadata_object(thread or {})
            previous = (metadata.get("workspace_preparation") or {}).get(
                "preparation_request"
            )
            if (
                isinstance(previous, dict)
                and previous.get("allocationId") == thread_id
                and previous.get("ownerKind") == "session"
                and previous.get("runtimeGeneration")
                != preparation["runtimeGeneration"]
            ):
                result = await self.preparation_operation(
                    "cancel", {"preparation": previous}
                )
                if result.get("cancelled") is True:
                    await self._db.acknowledge_vm_preparation_cancelled(
                        "thread", thread_id, previous
                    )
                    stage = await begin(
                        thread_id,
                        **authority,
                        provision_context=context,
                        preparation_only=True,
                    )
            if not stage:
                return None, False
        from orchestrator.services.dispatch_guards import vm_provisioning_decision

        decision = vm_provisioning_decision(
            stage,
            provision_attempts=0,
            max_provision_attempts=1,
            now=time.time(),
            timeout_s=900,
        )
        if decision.startswith("park"):
            waiting = {"status": "failed", "error": "VM preparation deadline exceeded"}
        else:
            try:
                result = await self.preparation_operation(
                    "prepare", {"preparation": preparation}
                )
            except httpx.RequestError:
                # The controller may have accepted the allocation. Preserve
                # its identity and fixed deadline across a lost response.
                return None, {"status": "waiting_preparation"}
            if isinstance(result.get("source"), dict):
                return stage, None
            waiting = result.get("waiting")
            if not isinstance(waiting, dict) or waiting.get("status") not in {
                "waiting_preparation",
                "failed",
            }:
                raise ValueError("Invalid preparation progress response")
        updated = await self._db.merge_thread_preparation_if_current(
            thread_id, authority["expected_runtime_generation"], stage, waiting
        )
        return None, waiting if updated else False

    async def poll_thread_vm(self, thread_id: str, generation: str) -> None:
        """Resume an admitted import/build without allocating a new VM generation."""
        from orchestrator.services.session_runtime_admission import (
            thread_runtime_authority,
        )
        from orchestrator.services.stateless_workspace_gate import (
            thread_metadata_object,
        )
        from orchestrator.services.vm_workspace_config import vm_provisioning_options
        from orchestrator.services.dispatch_guards import vm_provisioning_decision

        async with self._db.thread_advisory_lock(thread_id):
            thread = await self._db.get_thread(thread_id)
            authority = thread_runtime_authority(thread)
            metadata = thread_metadata_object(thread or {})
            actual_vm = metadata.get("vm")
            vm = metadata.get("workspace_preparation") or actual_vm
            if (
                authority is None
                or not isinstance(vm, dict)
                or vm.get("provision_generation") != generation
            ):
                return
            decision = vm_provisioning_decision(
                vm,
                provision_attempts=0,
                max_provision_attempts=1,
                now=time.time(),
                timeout_s=900,
            )
            if decision.startswith("park") and not vm.get("preparation_only"):
                await self._set_thread_vm_context_if_generation(
                    thread_id,
                    generation,
                    {
                        "status": "failed",
                        "error": "VM preparation or import deadline exceeded",
                    },
                )
                return
            options = await vm_provisioning_options(
                self._db, "Session", thread, fallback=metadata.get("config_override")
            )
            await self.create_thread_vm(
                thread_id,
                **options,
                expected_runtime_generation=authority.generation,
                expected_agent_id=str(thread["agent_id"])
                if thread.get("agent_id")
                else None,
                expected_attach_token=str(thread["runtime_attach_token"])
                if thread.get("runtime_attach_token")
                else None,
                expected_vm_context=actual_vm,
                poll=not vm.get("preparation_only", False),
            )

    async def delete_thread_vm(self, thread_id: str, purge_disk: bool = True) -> bool:
        """Delete a VM for a persistent thread.

        Args:
            thread_id: Thread UUID.
            purge_disk: False when the session expects to come back (suspend) —
                see ``delete_vm``.

        Returns:
            True if the request was accepted, False otherwise.
        """
        try:
            identity = await self.capture_vm_teardown_identity(
                thread_id,
                entity_type="thread",
            )
        except Exception:
            logger.warning(
                "VM delete refused without captured repository-process authority "
                "for thread %s",
                thread_id,
                exc_info=True,
            )
            return False
        outcome = await self.release_vm_captured(
            thread_id,
            identity,
            entity_type="thread",
            purge_disk=purge_disk,
            capture_snapshot=False,
        )
        return outcome.disposition == "completed"

    async def _set_thread_vm_context(self, thread_id: str, updates: dict) -> None:
        """Atomically merge updates into thread's metadata.vm key."""
        if not self._db:
            return

        try:
            await self._db.merge_thread_vm_context(thread_id, updates)
        except Exception:
            logger.exception("Failed to update thread VM context for %s", thread_id)

    async def _set_thread_vm_context_if_generation(
        self,
        thread_id: str,
        generation: str,
        updates: dict,
        *,
        require_status_not_ready: bool = False,
    ) -> bool:
        if not self._db:
            return False
        try:
            if not require_status_not_ready:
                return bool(
                    await self._db.merge_thread_vm_context_if_provision_generation(
                        thread_id, generation, updates
                    )
                )
            return bool(
                await self._db.merge_thread_vm_context_if_provision_generation(
                    thread_id,
                    generation,
                    updates,
                    require_status_not_ready=require_status_not_ready,
                )
            )
        except Exception:
            logger.exception(
                "Failed to update generation-guarded thread VM context for %s",
                thread_id,
            )
            return False


def _extract_http_error(response: httpx.Response) -> str:
    """Pull a useful error message out of a controller HTTP error response."""
    try:
        data = response.json()
        if isinstance(data, dict) and data.get("error"):
            return str(data["error"])
    except Exception:
        pass
    text = (response.text or "").strip()
    return text or f"HTTP {response.status_code}"


# Module-level singleton
vm_provisioner = VMProvisioner()
