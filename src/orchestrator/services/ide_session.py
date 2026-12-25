"""IDE Session Service — On-demand code-server sessions from S3 snapshots.

Manages the lifecycle of restored IDE sessions:
  1. Check availability (snapshot or Gitea repo exists)
  2. Start session (provision VM, extract snapshot, boot code-server)
  3. Track session state (restoring → active → idle → expired)
  4. TTL enforcement (idle timeout + max lifetime)
  5. Manual teardown

Session state is stored in ``jobs.context.ide_session`` via atomic JSONB
merges. The cockpit polls ``GET /api/jobs/{job_id}/ide`` to drive the
IDE button UI.
"""

import asyncio
import json
import logging
import os
import re
import shlex
from datetime import datetime, timezone, timedelta
from typing import Any, Awaitable, Callable, Literal, Mapping, Optional
from uuid import UUID, uuid4

from orchestrator.services.managed_repository_authority import (
    ManagedRepositoryAuthorityError,
    authorize_job_repository_transport,
)

from orchestrator.services import resolve_ssh_key_path
from orchestrator.services.container_idle_release_store import (
    open_release_of_current_pod,
)
from orchestrator.services.container_idle_settings import (
    container_restore_max_attempts,
)
from orchestrator.services.container_lifecycle_view import (
    container_job_lifecycle_view,
)
from orchestrator.services.container_provisioner import (
    WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY,
    WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY,
    WORKSPACE_RUNTIME_INCARNATION_KEY,
    WorkspaceRuntimeAttestation,
    WorkspaceRuntimeAuthorityError,
)
from orchestrator.services.ide_proxy import contain_ide_status_for, contained_ide_status
from orchestrator.services.job_vm_final_save import (
    save_is_there,
    store_is_configured,
)
from orchestrator.services.job_workspace_restore_record import (
    IDE_RESTORE_KEY,
    RESTORE_VOLUME_MISSING,
    RESTORE_VOLUME_REPLACED,
    VOLUME_NOT_CHECKED_MESSAGE,
    VOLUME_REPLACED_MESSAGE,
    VOLUME_UNNAMED_MESSAGE,
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
    claim_of_a_held_job,
    read_restore_record,
    record_restore_attempt,
    reset_restore_hold,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.job_workspace_wake import (
    RESTORE_KEY,
    WakeDependencies,
    WakeState,
    job_workspace_needs_wake,
    wake_job_workspace,
)
from orchestrator.services.ssh_helpers import (
    EXTRACT_HOME_REMOTE_CMD,
    SSHHostKeyVerificationError,
    orchestrator_can_reach,
    pinned_agent_ssh_command,
    stream_extract_snapshot,
)
from orchestrator.services.subprocess_effect import (
    communicate_bounded,
    create_owned_subprocess_exec,
    stop_and_reap,
    wait_bounded,
)
from orchestrator.services.restore_work_lease import (
    RestoreWorkLeaseHeartbeat,
    RestoreWorkLeaseLost,
)
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
    vm_cleanup_kwargs,
    completed_cleanup_outcome,
    complete_vm_cleanup_permit,
)
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    read_access_state_on_conn,
)
from shared.git_restore_deprecation import log_git_restore
from shared.runtime.core.managed_repository import (
    managed_repository_agent_launch_command,
    managed_repository_agent_retirement_command,
    managed_repository_agent_zero_command,
    managed_ssh_config_include_command,
    render_ssh_identity_config,
)

logger = logging.getLogger(__name__)

_VM_READY_TIMEOUT_SECONDS = 420
_IDE_GIT_DIAGNOSTIC_PHASES = frozenset(
    {
        "authority",
        "host_key",
        "child_exit",
        "child_timeout",
        "child_spawn_error",
        "child_io_error",
    }
)


def _log_ide_git_setup_failure(
    phase: str, *, job_id: str | None, exit_code: int | None = None
) -> None:
    """Record a fixed stage and child code, never key, command, or stderr."""

    safe_phase = phase if phase in _IDE_GIT_DIAGNOSTIC_PHASES else "unknown"
    safe_job = _canonical_runtime(job_id) or "-"
    safe_code = exit_code if type(exit_code) is int else "-"
    logger.warning(
        "IDE scoped Git diagnostic job=%s phase=%s exit_code=%s",
        safe_job,
        safe_phase,
        safe_code,
    )


def _canonical_runtime(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        return value if str(UUID(value)) == value else None
    except (TypeError, ValueError):
        return None


def _settled_ide_restore_runtime(
    session: Any,
    creation: Any,
    *,
    retired_runtime: str | None = None,
) -> str | None:
    """Return exact IDE runtime B only when its durable receipt matches."""

    if not isinstance(session, dict) or not isinstance(creation, dict):
        return None
    if (
        str(creation.get("operation_kind") or "") != "restore"
        or str(creation.get("result_kind") or "") != "settled"
        or creation.get("settled_at") is None
        or session.get(WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY)
        != str(creation.get("id") or "")
        or session.get(WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY)
        != str(creation.get("claim_token") or "")
    ):
        return None
    runtime = _canonical_runtime(session.get(WORKSPACE_RUNTIME_INCARNATION_KEY))
    receipt_runtime_value = creation.get("runtime_incarnation")
    if isinstance(receipt_runtime_value, UUID):
        receipt_runtime_value = str(receipt_runtime_value)
    receipt_runtime = _canonical_runtime(receipt_runtime_value)
    if runtime is None or runtime != receipt_runtime or runtime == retired_runtime:
        return None
    return runtime


def _claimed_ide_restore_work(
    restore_work: Any,
    *,
    runtime_incarnation: str,
    claimant: str,
) -> bool:
    """Validate one exact-B IDE post-create work lease."""

    if not isinstance(restore_work, dict):
        return False
    try:
        str(UUID(str(restore_work.get("id"))))
        work_runtime = str(UUID(str(restore_work.get("runtime_incarnation"))))
        work_token = int(restore_work.get("restore_work_claim_token"))
    except (TypeError, ValueError):
        return False
    return bool(
        work_runtime == runtime_incarnation
        and work_token > 0
        and restore_work.get("restore_work_claimed_by") == claimant
        and restore_work.get("restore_work_completed_at") is None
    )


def _build_code_server_url(
    job_id: str, folder: str = "/home/agent-host/workspace"
) -> str:
    """Build the proxy-routed code-server URL for a job."""
    proxy_base = os.environ.get("IDE_PROXY_BASE_URL", "http://localhost:8085")
    return f"{proxy_base}/api/ide/{job_id}/proxy/?folder={folder}"


_FINISHED_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})

#: The holder of the access lease the IDE takes on a job whose workspace it
#: wakes; an open IDE socket holds its own (``ws:…``) beside it.
IDE_WAKE_LEASE_HOLDER = "wake"

#: Why a held restore keeps the IDE of a job closed.
IDE_WORKSPACE_HELD_ERROR = (
    "The saved workspace could not be restored. Open the IDE again to retry."
)
#: The same when the wake did not find the volume the job's files are on, by
#: the hold's ``last_error``: the job view's ``reason_code``, and the words.
_IDE_VOLUME_HELD: dict[str, tuple[str, str]] = {
    RESTORE_VOLUME_MISSING: (
        "volume_missing",
        "The storage of this job is gone. When the job continues, it goes on from Git.",
    ),
    RESTORE_VOLUME_REPLACED: ("volume_replaced", VOLUME_REPLACED_MESSAGE),
}


#: ``last_error`` of a failed pass of the IDE's own restore (never exception
#: text).
IDE_RESTORE_FAILED = "IDE restore failed"

#: Why the IDE's own Pod is not prepared any more: its restore failed at the
#: attempt limit (``container_restore_max_attempts``).
IDE_RESTORE_HELD_ERROR = (
    "The IDE could not be prepared from the saved workspace. Open it again to retry."
)

#: The answer of a start while the job's previous IDE Pod is being removed.
IDE_BEING_REMOVED_ERROR = (
    "The previous IDE of this job is still being removed. "
    "Open it again in a few minutes."
)

#: Why the IDE of an ended job did not open while the store with its files is away.
#: Git would open it without them, for hours. A minute, because a failed pass keeps
#: the next one waiting for 30 seconds (``_release_ide_restore_work``).
IDE_STORE_AWAY_ERROR = (
    "The saved files cannot be reached right now. Open the IDE again in a minute "
    "to retry."
)

#: The exit status of the managed Git command when its ``git fetch`` fails
#: (``git_fetch_and_repoint_fragment``), told apart from the other steps
#: through ``_log_ide_git_setup_failure``'s ``exit_code``. The command checks
#: the remote with ``git ls-remote <url> HEAD`` before it fetches: a remote
#: that does not answer fails that check with Git's own status (128), not
#: with this one. 42 marks a fetch that fails after the check, unless the
#: agent rollback that runs on a failed exit fails too (88).
IDE_GIT_FETCH_FAILED_STATUS = 42


def git_objects_repair_fragment(workspace_dir: str, branch: str) -> str:
    """Shell text that gives ``<workspace_dir>/.git`` back its ``objects/``,
    drops what named the objects it lost and puts ``HEAD`` on ``branch``.

    A strict job-end snapshot keeps ``.git/objects``. A non-strict one leaves
    it out (``snapshot_service``'s exclude list) but keeps the rest of
    ``.git``: every job-end snapshot taken before the job-end capture became
    strict, the one taken after a stop of the job's processes that did not
    finish, and the non-strict second try after a failed strict capture. Git
    does not take a ``.git`` folder without ``objects/`` for a repository:
    every Git command in it fails until the folder exists again. The refs,
    the packed refs and the reflogs all name objects of the store the
    snapshot left out, and the next ``git fetch`` of the job's branch brings
    only that branch's objects: a ref outside it (the agent's frozen-phase
    tag, another local branch, the stash) would still name a missing object
    and fail the fetch's connectivity check, and a reflog would fail
    ``git gc``. So the repair also removes ``refs/``, ``packed-refs`` and
    ``logs/``, leaves empty ``refs/heads`` and ``refs/tags``, and points
    ``HEAD`` at the job's branch, also where it was detached or on another
    branch (a Cancel in the middle of a rebase or of a checkout of a tag): a
    detached ``HEAD`` would name a lost commit too.

    The index that came in the archive names objects of the lost store as
    well: an unpushed commit's files, staged files, and both sides of a
    merge that stopped on a conflict (a reset keeps those as the index's
    undo records, and ``git gc`` fails on them). A lock file that came in
    the archive (``index.lock``, ``HEAD.lock``) would fail ``symbolic-ref``
    and the reset. So the repair also removes that index and those two
    locks, before ``symbolic-ref``. ``git_fetch_and_repoint_fragment`` then
    fills the store, creates the branch at the fetched tip and builds a new
    index from it.

    A later pass on the same disk does not always finish three situations:
    a pass cut inside this text, between its ``mkdir -p …/objects`` and its
    ``symbolic-ref``; a Pod that ``_create_or_resume_k8s_ide`` resumed and
    the archive extracted again over an earlier pass's ``objects/`` (the
    extract does not clear the folder); and a ``git reset`` killed while it
    holds ``index.lock``. In each, ``objects/`` exists, so the repair is
    skipped. In the first two, the pass ends with 42 or 128 when a ref
    still names a lost object or ``refs/`` is gone. When the archive's
    ``HEAD`` names a commit the fetch brings back, it exits 0: the index the
    archive brought can still name a lost object (``git write-tree`` and
    ``git commit`` fail later), or ``HEAD`` stays detached (its index may be
    empty). After the killed ``reset``, every later pass ends with 128: the
    lock it left fails the next reset.

    What the person loses: local tags, other local branches and the stash.
    Their objects were not in the archive, so they were unusable anyway;
    unpushed commits were already lost with the store (their files stay in
    the working tree, as untracked or changed files).

    A whole repository (with ``objects/``) and a folder without ``.git`` are
    left exactly as they are: the refs, the index and ``HEAD`` of a
    repository that has its objects are never touched.
    """
    quoted = shlex.quote(workspace_dir)
    return (
        f"if test -d {quoted}/.git && ! test -d {quoted}/.git/objects; "
        f"then mkdir -p {quoted}/.git/objects; "
        f"rm -rf {quoted}/.git/refs {quoted}/.git/packed-refs {quoted}/.git/logs; "
        f"rm -f {quoted}/.git/index {quoted}/.git/index.lock {quoted}/.git/HEAD.lock; "
        f"mkdir -p {quoted}/.git/refs/heads {quoted}/.git/refs/tags; "
        f"git -C {quoted} symbolic-ref HEAD {shlex.quote('refs/heads/' + branch)}; "
        "fi; "
    )


def git_fetch_and_repoint_fragment(workspace_dir: str, branch: str) -> str:
    """Shell text that fetches ``branch`` from ``origin`` into
    ``<workspace_dir>`` and, when ``HEAD`` does not resolve, creates
    ``HEAD``'s branch at the fetched commit and builds the index from it.

    ``HEAD`` resolves in a whole repository, and the second command then does
    nothing. It does not resolve after ``git_objects_repair_fragment``
    dropped the refs and the index. ``git reset -q FETCH_HEAD`` creates the
    branch at the fetched tip and builds the index from it in one step, and
    leaves the working tree alone, so the files of an unpushed commit or of
    a staged change come back as untracked or changed files that can be
    committed.

    Git writes the index before it moves the ref. A pass cut between the two
    leaves the new index and a ``HEAD`` that still does not resolve, and the
    next pass runs the reset again and finishes the work. A ``reset`` killed
    while it still holds ``index.lock`` is not finished by a later pass (see
    ``git_objects_repair_fragment`` for that and the other cuts a later pass
    does not always finish). The condition is
    "``HEAD`` does not resolve", not "the repair ran in this pass": a pass
    whose fetch fails after the repair leaves ``objects/`` in place, so the
    next pass skips the repair, and this text still finishes the work then.
    The accepted cost: a whole repository whose ``HEAD`` is unborn (an
    orphan branch) gets that branch at the fetched tip and its index
    rebuilt; its files are untouched, and its staged files become
    untracked.

    A failed fetch exits with :data:`IDE_GIT_FETCH_FAILED_STATUS` (42), so
    the IDE's Git diagnostic tells it apart from the other steps. In
    ``IdeSessionService._managed_git_command`` the remote is checked with
    ``git ls-remote`` before this text runs; a remote that does not answer
    fails that check with Git's own status, not with 42.
    """
    quoted = shlex.quote(workspace_dir)
    return (
        f"git -C {quoted} fetch origin {shlex.quote(branch)} "
        f"|| exit {IDE_GIT_FETCH_FAILED_STATUS}; "
        f"git -C {quoted} rev-parse -q --verify HEAD >/dev/null "
        f"|| git -C {quoted} reset -q FETCH_HEAD; "
    )


def _ide_workspace_restoring() -> dict[str, Any]:
    """The IDE's answer while the job's own workspace is being woken."""
    return {
        "status": "restoring",
        "code_server_url": None,
        "restore_type": "workspace",
        "estimated_seconds": 30,
    }


def _ide_workspace_held(last_error: str | None) -> dict[str, Any]:
    """The IDE's answer for a job whose wake is held for ``last_error``."""
    if last_error in _IDE_VOLUME_HELD:
        code, error = _IDE_VOLUME_HELD[last_error]
        return {
            "status": "failed",
            "code_server_url": None,
            "code": code,
            "error": error,
        }
    return {
        "status": "failed",
        "code_server_url": None,
        "error": IDE_WORKSPACE_HELD_ERROR,
    }


def _with_git_mark(
    k8s_restore_kwargs: dict[str, Any], *, from_git: bool
) -> dict[str, Any]:
    """The Kubernetes restore's arguments with ``from_git`` in its
    ``restore_context``, which its record writes merge: the IDE's status says
    whether it was opened from Git (``git_fallback``). Arguments without a
    ``restore_context`` (the local path) are returned as they are."""
    if "restore_context" not in k8s_restore_kwargs:
        return k8s_restore_kwargs
    return {
        **k8s_restore_kwargs,
        "restore_context": {
            **(k8s_restore_kwargs["restore_context"] or {}),
            "from_git": from_git,
        },
    }


def ide_workspace_wake_state(
    job: Mapping[str, Any],
) -> Literal["asleep", "starting", "held"] | None:
    """What the job's own workspace means for its IDE, or None.

    Built from the wake's predicate (``job_workspace_needs_wake``), the job
    API's view (``container_job_lifecycle_view``), the hold flag the view
    reads and, for a Pod being retired, the restore marker and the open
    release record the predicate reads; the first rule that matches answers:

    1. A finished job: None; its IDE prepares its own Pod, as before.
    2. The predicate says the workspace needs no wake: None (the VM tier, a
       subjob that rides its parent's workspace, no Kubernetes workspace, a
       live workspace).
    3. A held restore on a Kubernetes workspace record (any status, also
       ``deleted``): ``held``. A hold without one (no record, a docker
       workspace) falls through and ends in None: the wake answers "no
       Kubernetes workspace" before it could reset that hold, so showing it
       would block the IDE's own Pod for good. The job view still shows
       such a hold.
    4. The view's ``suspended``: ``asleep``; ``waking``: ``starting``;
       ``releasing`` of a ``retiring_process_zero`` workspace that is asleep
       once its Pod is gone: ``starting``. That is a record with the marker
       (a restore's lost Pod being retired, or a settle that already wrote
       it) or with an open release record of that Pod
       (``open_release_of_current_pod``: a release's admitted settle, which
       writes the marker only once the Pod is gone).
    5. Anything else: None. A Pod retired for another reason (the older
       automatic cleanup, the idle Pod release of an installation that keeps
       the switch off) is not put to sleep, so the IDE answers as it did
       before it woke the job's workspace. One such removal does end asleep:
       the automatic cleanup of a crashed Pod of an unfinished job that has a
       snapshot. While that Pod terminates its record looks like any other
       removal, so the IDE answers as before (it builds its own Pod), and the
       status poll answers ``available`` once the workspace is asleep; a
       second click wakes the workspace. A ``ready`` Pod without the marker
       under an open release record is live (the IDE socket's lease keeps
       it), and the wake cannot restore a row the view holds without a hold.
    """
    if job.get("status") in _FINISHED_JOB_STATUSES:
        return None
    if job_needs_vm(dict(job)) or not job_workspace_needs_wake(job):
        return None
    context = _job_context(job)
    workspace = context.get("workspace_container")
    restore = context.get(RESTORE_KEY)
    # Mirrors wake_job_workspace's test before its hold reset: a hold the
    # wake can never retry must not block the IDE.
    kubernetes = isinstance(workspace, dict) and workspace.get("provisioner") == "k8s"
    if kubernetes and isinstance(restore, dict) and restore.get("held") is True:
        return "held"
    view = container_job_lifecycle_view(dict(job))
    state = view.get("state") if view else None
    if state == "suspended":
        return "asleep"
    if state == "waking":
        return "starting"
    if (
        state == "releasing"
        and isinstance(workspace, dict)
        and workspace.get("status") == "retiring_process_zero"
        and (
            workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
            or open_release_of_current_pod(context) is not None
        )
    ):
        return "starting"
    return None


def _job_context(job: Mapping[str, Any]) -> dict:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, TypeError):
            return {}
    return context if isinstance(context, dict) else {}


class IdeSessionService:
    """Manages on-demand IDE sessions backed by S3 environment snapshots.

    Coordinates between SnapshotService (S3 download), VMProvisioner
    (VM creation), and the management daemon (code-server health).
    """

    def __init__(self) -> None:
        self._db: Any = None
        self._snapshot_service: Any = None
        self._vm_provisioner: Any = None
        self._workspace_recovery_store: Any = None
        self._container_provisioner: Any = None
        self._gitea_client: Any = None
        self._wake_dependencies: WakeDependencies | None = None
        # Background restores are process-local, but their runtime identity is
        # durable.  The map prevents duplicate work from concurrent requests
        # handled by this process; after a process restart, start_session()
        # validates the durable B receipt and deliberately replays it.
        self._restore_tasks: dict[str, asyncio.Task[None]] = {}

    @property
    def idle_timeout_minutes(self) -> int:
        return int(os.environ.get("IDE_SESSION_IDLE_TIMEOUT", "30"))

    @property
    def max_lifetime_minutes(self) -> int:
        return int(os.environ.get("IDE_SESSION_MAX_LIFETIME", "240"))

    @property
    def max_concurrent_per_user(self) -> int:
        return int(os.environ.get("IDE_MAX_CONCURRENT_PER_USER", "2"))

    # =========================================================================
    # Lifecycle
    # =========================================================================

    def connect(
        self,
        db: Any,
        snapshot_service: Any,
        vm_provisioner: Any,
        gitea_client: Any = None,
        container_provisioner: Any = None,
        wake_dependencies: WakeDependencies | None = None,
    ) -> None:
        """Initialize with dependencies.

        Args:
            db: PostgresDB instance.
            snapshot_service: SnapshotService singleton.
            vm_provisioner: VMProvisioner singleton.
            gitea_client: GiteaClient (optional, for Gitea fallback).
            container_provisioner: ContainerProvisioner (optional, for K8s IDE pods).
            wake_dependencies: What the job's wake uses (optional). With them
                the IDE of an unfinished job wakes the job's own workspace
                (``ide_workspace_wake_state``); without them it answers as
                before.
        """
        self._db = db
        self._workspace_recovery_store = VMWorkspaceRecoveryStore(db)
        self._snapshot_service = snapshot_service
        self._vm_provisioner = vm_provisioner
        self._container_provisioner = container_provisioner
        self._gitea_client = gitea_client
        self._wake_dependencies = wake_dependencies
        logger.info("IDE session service initialized")

    # =========================================================================
    # Public API
    # =========================================================================

    async def get_session_status(self, job_id: str) -> dict[str, Any]:
        """Get the current IDE session status for a job.

        Combines live VM state, active session state, snapshot availability,
        and Gitea repo existence into a single status response, then withholds
        any ``code_server_url`` the contained browser transport would refuse.
        The resolution below stays intact so the advertisement returns on its
        own once the proxy guards are lifted.

        Returns:
            Dict with status, code_server_url, expires_at, etc.
        """

        return await contain_ide_status_for(
            job_id, await self._resolve_session_status(job_id)
        )

    async def _resolve_session_status(self, job_id: str) -> dict[str, Any]:
        """Resolve the status a reachable code-server would be advertised at."""

        job = await self._get_job(job_id)
        if not job:
            return {"status": "unavailable", "code_server_url": None}

        ctx = self._parse_context(job)
        vm_ctx = ctx.get("vm", {})
        session_ctx = ctx.get("ide_session", {})
        snapshot_ctx = ctx.get("snapshot", {})

        # 1a. Check for live VM (job is still processing)
        if vm_ctx.get("status") == "ready":
            ssh_host = vm_ctx.get("ssh_host") or vm_ctx.get("pod_ip")
            if ssh_host and orchestrator_can_reach(ssh_host):
                # Routable (same-cluster) VM. The proxy targets code-server on
                # the pod IP, but the VM image ships code-server disabled until
                # the live-VM IDE lands, so only advertise a session when
                # something actually answers there — otherwise the cockpit
                # shows an "Open IDE" that 502s.
                if await self._wait_for_code_server(
                    f"http://{ssh_host}:38080", timeout=2
                ):
                    return {
                        "status": "active",
                        "code_server_url": _build_code_server_url(job_id),
                        "source": "live_vm",
                    }
                return {
                    "status": "unavailable",
                    "code_server_url": None,
                    "error": "code-server is not running on the live VM.",
                }
            if ssh_host:
                # Mesh VM (Tailscale ssh_host) the orchestrator cannot reach
                # directly; live-VM IDE via the agent tunnel is not wired yet
                # (knowledge-base/knowledge/features/vm_snapshots_and_ide.md, "Live-VM IDE Access
                # via the Agent"). Surface unavailable instead of advertising a
                # proxy URL that black-holes into a 504. Becomes "active" once
                # the agent-routed transport lands.
                return {
                    "status": "unavailable",
                    "code_server_url": None,
                    "error": "IDE is not yet available for VM-backed workspaces.",
                }

        # 1a'. The job's own workspace is asleep, being started or held: the
        # IDE shows it and wakes it, and never builds its own Pod for it. The
        # Cockpit polls without POSTing, so a poll wakes a workspace that fell
        # asleep again while someone has the IDE open (a live lease). Where
        # the browser IDE is contained, start_session refuses at once on the
        # same test: the poll consults none of this, takes no lease and wakes
        # nothing, and answers as it did before the IDE woke the workspace.
        if self._wake_dependencies is not None and contained_ide_status() is None:
            wake_state = ide_workspace_wake_state(job)
            if wake_state == "held":
                return await self._workspace_held(
                    job, _job_context(job)[RESTORE_KEY].get("last_error")
                )
            if wake_state == "asleep" and not await self._job_access_lease_live(job_id):
                return {
                    "status": "available",
                    "code_server_url": None,
                    "snapshot_type": "workspace",
                }
            if wake_state is not None:
                await self._take_ide_wake_lease(job_id)
                try:
                    await wake_job_workspace(
                        job_id, dependencies=self._wake_dependencies, inline=False
                    )
                except Exception as exc:
                    logger.warning(
                        "IDE status of job %s could not wake its workspace; "
                        "the IDE goes on: %s",
                        job_id,
                        exc,
                    )
                return _ide_workspace_restoring()

        # 1b. Check for live workspace container (job processing on container).
        # A Pod whose restore marker is set is being restored, or its restore
        # failed: it is not live (the proxy refuses it too).
        ws_ctx = ctx.get("workspace_container", {})
        if (
            ws_ctx.get("status") == "ready"
            and ws_ctx.get("pod_ip")
            and ws_ctx.get("_snapshot_restore_required") is not True
        ):
            return {
                "status": "active",
                "code_server_url": _build_code_server_url(job_id),
                "source": "live_workspace",
            }

        # 2. Check for active IDE session. An IDE opened from Git (the Gitea
        # choice or the fallback after a Pod snapshot restore) says so. Only
        # a Kubernetes IDE's writes set ``from_git``; on a VM or local
        # restore it can be left from an earlier one, and says nothing.
        session_status = session_ctx.get("status")
        git_fallback = (
            {"git_fallback": True}
            if session_ctx.get("from_git") is True
            and session_ctx.get("restore_type") == "k8s_container"
            else {}
        )
        if session_status in ("active", "idle"):
            url = session_ctx.get("code_server_url")
            expires_at = self._compute_expiry(session_ctx)
            return {
                "status": session_status,
                "code_server_url": url,
                "expires_at": expires_at,
                "started_at": session_ctx.get("started_at"),
                "restore_type": session_ctx.get("restore_type", "vm"),
                "source": session_ctx.get("source", "restored_snapshot"),
                **git_fallback,
            }

        if session_status == "restoring":
            # The IDE's own restore stopped at the attempt limit: say so from
            # the durable record, also when the held text's write did not land.
            ide_restore = ctx.get(IDE_RESTORE_KEY)
            if isinstance(ide_restore, dict) and ide_restore.get("held") is True:
                return {
                    "status": "failed",
                    "code_server_url": None,
                    "error": IDE_RESTORE_HELD_ERROR,
                }
            return {
                "status": "restoring",
                "code_server_url": None,
                "estimated_seconds": session_ctx.get("estimated_seconds", 30),
                "started_at": session_ctx.get("started_at"),
                "restore_type": session_ctx.get("restore_type", "vm"),
                **git_fallback,
            }

        if session_status == "failed":
            return {
                "status": "failed",
                "code_server_url": None,
                "error": session_ctx.get("error"),
            }

        # Topology gate verdict is terminal: the snapshot may exist, but the
        # restore can never succeed here — surface the error instead of
        # re-offering a doomed retry (which would poll to the 5-min cap).
        if session_status == "unavailable":
            return {
                "status": "unavailable",
                "code_server_url": None,
                "error": session_ctx.get("error"),
            }

        # 3. Check for available snapshot
        if snapshot_ctx.get("status") == "available":
            return {
                "status": "available",
                "code_server_url": None,
                "snapshot_type": snapshot_ctx.get("source_type", "vm"),
            }

        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        # 4. Check for Gitea repo (fallback)
        if job.get("repo_name"):
            return {
                "status": "available",
                "code_server_url": None,
                "snapshot_type": "gitea",
            }

        # 5. Session was torn down (can restart)
        if session_status == "expired":
            if snapshot_ctx.get("status") == "available" or job.get("repo_name"):
                return {
                    "status": "expired",
                    "code_server_url": None,
                }

        return {"status": "unavailable", "code_server_url": None}

    async def start_session(
        self,
        job_id: str,
        cpu_cores: int = 8,
        memory: str = "16Gi",
        idle_timeout_minutes: Optional[int] = None,
    ) -> dict[str, Any]:
        """Start an IDE session for a job.

        Idempotent: returns existing session if already active/restoring.

        Args:
            job_id: Job UUID.
            cpu_cores: VM CPU cores for restored session.
            memory: VM memory for restored session.
            idle_timeout_minutes: Override default idle timeout.

        Returns:
            Session status dict.
        """
        # A restore nobody can open is pure spend — a VM or container is
        # provisioned and a snapshot pulled for a URL the proxy refuses. Refuse
        # before any of that, not after.
        contained = contained_ide_status()
        if contained is not None:
            return contained

        # Check current state first (idempotent)
        current = await self.get_session_status(job_id)
        answered = self._start_answer_before_restore(current)
        if answered is not None:
            return answered

        job = await self._get_job(job_id)
        if not job:
            return {"status": "unavailable", "error": "Job not found"}

        # The job's own workspace is asleep, being started or held: open it by
        # waking it, before the IDE's own restoring branch could answer for a
        # starting workspace and a held one could fall through to the IDE's
        # own Pod. Never resumes the agent or changes the job's status.
        if (
            self._wake_dependencies is not None
            and ide_workspace_wake_state(job) is not None
        ):
            woken = await self._wake_workspace_to_open_ide(job_id)
            if woken is not None:
                return woken
            # The wake cannot restore it, and it may have reset a hold: today's
            # path starts from the IDE's status and the job as they are now.
            current = await self.get_session_status(job_id)
            answered = self._start_answer_before_restore(current)
            if answered is not None:
                return answered
            job = await self._get_job(job_id)
            if not job:
                return {"status": "unavailable", "error": "Job not found"}

        ctx = self._parse_context(job)
        snapshot_ctx = ctx.get("snapshot", {})
        session_ctx = ctx.get("ide_session", {})
        snapshot_type = snapshot_ctx.get("source_type", "vm")

        # Opening the IDE again retries a restore of its own Pod that stopped
        # at the attempt limit (``_restore_session``). Before the restoring
        # branch: a pass it replays must not stop on the hold.
        ide_restore = ctx.get(IDE_RESTORE_KEY)
        if isinstance(ide_restore, dict) and ide_restore.get("held") is True:
            await reset_restore_hold(self._db, job_id=job_id, key=IDE_RESTORE_KEY)

        if current["status"] == "restoring":
            if self._restore_task_is_active(job_id):
                return current
            if (
                session_ctx.get("restore_type") != "k8s_container"
                or not self._container_provisioner
                or not getattr(self._container_provisioner, "is_available", False)
            ):
                return current
            resumed = await self._current_ide_restore_runtime(job_id)
            if resumed is None:
                # An unsettled exact attempt may outlive its issuing process.
                # Read only the owner-named reservation; the shared helper
                # reacquires its expired lease under the database owner lock.
                if session_ctx.get("_restore_attempt_id"):
                    reservation = (
                        await self._db.get_current_unsettled_ide_restore_attempt(job_id)
                    )
                elif (
                    _canonical_runtime(
                        session_ctx.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
                    )
                    is not None
                ):
                    # Pre-0300 runtime-bound IDEs have no attempt marker. A
                    # current Pod UID and exact owner-named reservation are
                    # required; UID-less historical projections stay held.
                    reservation = await self._container_provisioner.get_current_ide_creation_result(
                        job_id
                    )
                else:
                    reservation = None
                if isinstance(reservation, dict):
                    await self._continue_unsettled_ide_restore(
                        job_id,
                        job,
                        session_ctx,
                        reservation,
                        claimant_prefix="ide-post",
                    )
                return current
            resumed_runtime, _pod_ip = resumed
            source = str(session_ctx.get("source") or "")
            if source not in {"snapshot", "gitea"}:
                return current
            snapshot_type = str(
                session_ctx.get("snapshot_type") or snapshot_type or "vm"
            )
            if source == "snapshot" and snapshot_type == "vm":
                return current
            estimated_seconds = int(session_ctx.get("estimated_seconds") or 30)
            cpu_cores = int(session_ctx.get("cpu_cores") or cpu_cores)
            memory = str(session_ctx.get("memory") or memory)
            self._schedule_restore_task(
                job_id,
                job,
                source,
                cpu_cores,
                memory,
                restore_operation_id=None,
                restore_context={"snapshot_type": snapshot_type},
                expected_restore_runtime=resumed_runtime,
            )
            return current

        if (
            session_ctx.get("status") == "retiring_process_zero"
            and session_ctx.get("restore_type") == "k8s_container"
        ):
            # No new Pod can be reserved before the old one is gone, so a
            # ``restoring`` here would promise an IDE that nothing prepares.
            return {"status": "unavailable", "error": IDE_BEING_REMOVED_ERROR}

        # Determine restore method
        if snapshot_ctx.get("status") == "available":
            source = "snapshot"
            estimated_seconds = (
                30 if snapshot_type == "pod" else _VM_READY_TIMEOUT_SECONDS
            )
        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        elif job.get("repo_name"):
            source = "gitea"
            estimated_seconds = 45
        else:
            return {"status": "unavailable", "error": "No snapshot or repo available"}

        timeout = idle_timeout_minutes or self.idle_timeout_minutes
        now = datetime.now(timezone.utc).isoformat()

        restore_context = {
            "status": "restoring",
            "source": source,
            "snapshot_type": snapshot_type if source == "snapshot" else "gitea",
            "started_at": now,
            "code_server_url": None,
            "last_activity": None,
            "idle_timeout_minutes": timeout,
            "max_lifetime_minutes": self.max_lifetime_minutes,
            "estimated_seconds": estimated_seconds,
            "cpu_cores": cpu_cores,
            "memory": memory,
        }
        managed_k8s_restore = bool(
            self._container_provisioner
            and getattr(self._container_provisioner, "is_available", False)
            and (source == "gitea" or snapshot_type != "vm")
        )
        retired_runtime = None
        # Stop and the timeouts end an IDE as ``expired``; the end of its job
        # while it was open ends it as ``deleted``.
        if (
            session_ctx.get("status") in ("expired", "deleted")
            and session_ctx.get("restore_type") == "k8s_container"
        ):
            retired_runtime = _canonical_runtime(
                session_ctx.get(WORKSPACE_RUNTIME_INCARNATION_KEY)
            )
            # A UID-less expired projection is retryable only when the
            # atomic admission below proves its exact zero-effect abort.
            # Missing/stale receipts remain held by that database guard.
            if not managed_k8s_restore:
                return {
                    "status": "unavailable",
                    "error": "Retired IDE runtime cannot be restored safely",
                }
        current_receipt = bool(
            managed_k8s_restore
            and _canonical_runtime(session_ctx.get(WORKSPACE_RUNTIME_INCARNATION_KEY))
            and session_ctx.get(WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY)
            and session_ctx.get(WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY)
        )

        # Empty first creation retains the historical projection. A settled
        # retired A (or a retry already observing B's receipt) cannot be
        # rewritten in place: its reservation publishes B first, then a
        # runtime-guarded merge records restoring on B only.
        creation_reservation = None
        if retired_runtime is None and not current_receipt:
            if managed_k8s_restore:
                plan = await self._container_provisioner._ide_creation_plan(
                    job_id,
                    cpu="250m",
                    memory="512Mi",
                    cpu_limit="1000m",
                    memory_limit="2Gi",
                )
                admission = await self._db.begin_managed_ide_restore_attempt(
                    job_id,
                    attempt_id=str(uuid4()),
                    proposed_context={
                        **restore_context,
                        "restore_type": "k8s_container",
                    },
                    desired_manifest_digest=str(plan["digest"]),
                    claimant=f"ide-issuer:{uuid4()}",
                )
                if admission.get("disposition") != "accepted":
                    # A concurrent POST may have committed the exact winner
                    # while this caller waited on the owner row. Report its
                    # current public state without creating another task.
                    observed = await self.get_session_status(job_id)
                    if observed.get("status") == "restoring":
                        return observed
                    return {
                        "status": "unavailable",
                        "error": "IDE restore admission is unavailable",
                    }
                creation_reservation = admission["reservation"]
            else:
                await self._set_session_context(job_id, restore_context)

        # Start async restore (VM provisioning + snapshot extraction)
        # This runs in the background — the cockpit polls GET /ide for updates
        self._schedule_restore_task(
            job_id,
            job,
            source,
            cpu_cores,
            memory,
            restore_operation_id=retired_runtime,
            restore_context=restore_context,
            expected_restore_runtime=None,
            creation_reservation=creation_reservation,
        )

        return {
            "status": "restoring",
            "snapshot_type": snapshot_type if source == "snapshot" else "gitea",
            "estimated_seconds": estimated_seconds,
        }

    @staticmethod
    def _start_answer_before_restore(current: dict[str, Any]) -> dict[str, Any] | None:
        """A start's answer from the IDE's status alone: an open session as it
        is, an unavailable one with its reason; None when a restore may
        follow."""
        if current["status"] in ("active", "idle"):
            return current
        if current["status"] == "unavailable":
            return {
                "status": "unavailable",
                "error": current.get("error") or "No snapshot or repo available",
            }
        return None

    async def _workspace_held(
        self, job: Mapping[str, Any], last_error: str | None
    ) -> dict[str, Any]:
        """The IDE's answer for a held wake. "Gone" is only said of a claim
        that Resume looks for too: without one, Resume does not go on from Git,
        and its words are the ones to show
        (``JobControlOperations._volume_the_job_lost``)."""
        if last_error == RESTORE_VOLUME_MISSING and self._container_provisioner:
            state, claim = await claim_of_a_held_job(
                self._container_provisioner,
                job_id=str(job.get("id")),
                context=_job_context(job),
            )
            if claim is None:
                return {
                    "status": "failed",
                    "code_server_url": None,
                    "error": VOLUME_UNNAMED_MESSAGE
                    if state == "unnamed"
                    else VOLUME_NOT_CHECKED_MESSAGE,
                }
        return _ide_workspace_held(last_error)

    async def _wake_workspace_to_open_ide(self, job_id: str) -> dict[str, Any] | None:
        """Open the IDE of a job whose own workspace needs the wake.

        Takes the wake lease, then asks the wake with ``retry_held``: opening
        the IDE again retries a held restore. None when the wake answers
        ``UNAVAILABLE`` (it cannot restore the workspace): the caller reads
        the IDE's status again and goes on as before this wake, which may
        prepare the IDE's own Pod. A wake that fails is logged and
        answered as one that is under way; the next status poll shows where
        the workspace is.
        """
        await self._take_ide_wake_lease(job_id)
        try:
            woken = await wake_job_workspace(
                job_id, dependencies=self._wake_dependencies, retry_held=True
            )
        except Exception as exc:
            logger.warning(
                "Opening the IDE of job %s could not wake its workspace; "
                "the IDE goes on: %s",
                job_id,
                exc,
            )
            return _ide_workspace_restoring()
        if woken.state in (WakeState.WAKING, WakeState.RELEASING):
            return _ide_workspace_restoring()
        if woken.state is WakeState.READY:
            # Through the live-workspace check and the advertisement check,
            # like every other status answer.
            return await self.get_session_status(job_id)
        if woken.state is WakeState.HELD:
            return await self._workspace_held(
                await self._get_job(job_id) or {}, woken.reason
            )
        logger.info(
            "Opening the IDE of job %s did not wake its workspace (%s); "
            "the IDE goes on from its own status",
            job_id,
            woken.reason,
        )
        return None

    async def _take_ide_wake_lease(self, job_id: str) -> None:
        """Open or extend the IDE's wake lease on the job's workspace.

        It keeps the workspace while the IDE waits for it, and runs out by
        itself (``ACCESS_LEASE_TTL_SECONDS``) when nobody polls. A lease that
        cannot be written never breaks the IDE: one WARNING.
        """
        try:
            await acquire_access_lease(
                self._db,
                owner_kind="job",
                owner_id=job_id,
                access_kind="ide",
                holder=IDE_WAKE_LEASE_HOLDER,
                runtime_incarnation=None,
            )
        except Exception as exc:
            logger.warning(
                "IDE wake lease of job %s could not be written; the IDE goes on: %s",
                job_id,
                exc,
            )

    async def _job_access_lease_live(self, job_id: str) -> bool:
        """Whether a lease of the job is live: someone has its IDE open, or
        opened it within the lease lifetime. A read that fails counts as no
        live lease: one WARNING."""
        try:
            async with self._db.acquire() as conn:
                access = await read_access_state_on_conn(
                    conn, owner_kind="job", owner_id=job_id
                )
        except Exception as exc:
            logger.warning(
                "IDE status of job %s could not read its access leases; "
                "the IDE goes on: %s",
                job_id,
                exc,
            )
            return False
        return access.live

    def _restore_task_is_active(self, job_id: str) -> bool:
        task = self._restore_tasks.get(job_id)
        if task is None:
            return False
        if not task.done():
            return True
        self._restore_tasks.pop(job_id, None)
        return False

    def _schedule_restore_task(
        self,
        job_id: str,
        job: dict[str, Any],
        source: str,
        cpu_cores: int,
        memory: str,
        *,
        restore_operation_id: str | None,
        restore_context: dict[str, Any] | None,
        expected_restore_runtime: str | None,
        creation_reservation: dict[str, Any] | None = None,
    ) -> None:
        """Start at most one local restore for a durable IDE generation."""

        if self._restore_task_is_active(job_id):
            return

        async def run() -> None:
            try:
                kwargs: dict[str, Any] = {}
                if creation_reservation is not None:
                    kwargs["creation_reservation"] = creation_reservation
                await self._restore_session(
                    job_id,
                    job,
                    source,
                    cpu_cores,
                    memory,
                    restore_operation_id=restore_operation_id,
                    restore_context=restore_context,
                    expected_restore_runtime=expected_restore_runtime,
                    **kwargs,
                )
            finally:
                current = asyncio.current_task()
                if self._restore_tasks.get(job_id) is current:
                    self._restore_tasks.pop(job_id, None)

        self._restore_tasks[job_id] = asyncio.create_task(run())

    async def _continue_unsettled_ide_restore(
        self,
        job_id: str,
        job: dict[str, Any],
        ide: dict[str, Any],
        reservation: dict[str, Any],
        *,
        claimant_prefix: str,
    ) -> bool:
        """Reclaim only an expired exact IDE generation, for POST or maintenance."""

        if self._restore_task_is_active(job_id) or not self._container_provisioner:
            return False
        source = ide.get("source")
        snapshot_type = ide.get("snapshot_type")
        if (
            ide.get("status") != "restoring"
            or ide.get("restore_type") != "k8s_container"
            or (source, snapshot_type)
            not in {
                ("gitea", "gitea"),
                ("snapshot", "pod"),
            }
            or str(reservation.get("owner_kind") or "") != "job"
            or str(reservation.get("owner_id") or "") != job_id
            or str(reservation.get("scope") or "") != "ide"
            or str(reservation.get("operation_kind") or "") != "restore"
            or str(reservation.get("id") or "")
            != ide.get(WORKSPACE_CREATION_RESERVATION_CONTEXT_KEY)
            or str(reservation.get("claim_token") or "")
            != ide.get(WORKSPACE_CREATION_CLAIM_TOKEN_CONTEXT_KEY)
            or reservation.get("settled_at") is not None
            or reservation.get("cancel_requested_at") is not None
            or reservation.get("result_kind") is not None
            or reservation.get("phase") not in {"reserved", "mutating", "runtime_bound"}
        ):
            return False
        attempt_id = ide.get("_restore_attempt_id")
        fingerprint = reservation.get("lifecycle_fingerprint")
        if isinstance(fingerprint, str):
            try:
                fingerprint = json.loads(fingerprint)
            except json.JSONDecodeError:
                return False
        if not isinstance(fingerprint, dict):
            return False
        current_runtime = _canonical_runtime(ide.get(WORKSPACE_RUNTIME_INCARNATION_KEY))
        raw_reservation_runtime = reservation.get("runtime_incarnation")
        reservation_runtime = _canonical_runtime(
            str(raw_reservation_runtime)
            if raw_reservation_runtime is not None
            else None
        )
        if attempt_id is not None:
            # 0300 attempt: the whole signed source and persisted marker must
            # match. A Pod may exist even before the UID reached the owner.
            if (
                current_runtime is not None and current_runtime != reservation_runtime
            ) or (
                fingerprint.get("restore_attempt_id") != attempt_id
                or fingerprint.get("restore_source") != source
                or fingerprint.get("restore_snapshot_type") != snapshot_type
            ):
                return False
        elif (
            current_runtime is None
            or reservation_runtime != current_runtime
            or reservation.get("phase") != "runtime_bound"
            or "restore_attempt_id" in fingerprint
        ):
            # The legacy arm cannot infer authority from a UID-less intent.
            return False

        plan = await self._container_provisioner._ide_creation_plan(
            job_id,
            cpu="250m",
            memory="512Mi",
            cpu_limit="1000m",
            memory_limit="2Gi",
        )
        digest = str(plan.get("digest") or "")
        if digest != str(reservation.get("desired_manifest_digest") or ""):
            return False
        try:
            token = int(reservation["claim_token"])
        except (TypeError, ValueError, KeyError):
            return False
        kwargs: dict[str, Any] = {}
        if attempt_id is not None:
            kwargs["expected_restore_attempt_id"] = str(attempt_id)
        claimed = await self._db.reserve_managed_repository_workspace_creation(
            job_id,
            owner_kind="job",
            scope="ide",
            claimant=f"{claimant_prefix}:{uuid4()}",
            lease_seconds=1800,
            operation_kind="restore",
            desired_manifest_digest=digest,
            expected_existing_reservation_id=str(reservation["id"]),
            expected_existing_claim_token=token,
            **kwargs,
        )
        if (
            not isinstance(claimed, dict)
            or claimed.get("id") != reservation["id"]
            or claimed.get("reservation_generation")
            != reservation.get("reservation_generation")
            or claimed.get("desired_manifest_digest") != digest
            or _canonical_runtime(
                str(claimed["runtime_incarnation"])
                if claimed.get("runtime_incarnation") is not None
                else None
            )
            != reservation_runtime
        ):
            return False
        self._schedule_restore_task(
            job_id,
            job,
            str(source),
            int(ide.get("cpu_cores") or 8),
            str(ide.get("memory") or "16Gi"),
            restore_operation_id=None,
            restore_context={"snapshot_type": snapshot_type},
            expected_restore_runtime=None,
            creation_reservation=claimed,
        )
        return True

    async def reconcile_pending_ide_restore_attempts(self, *, limit: int = 25) -> int:
        """Continue expired, exact IDE attempts without a second owner POST."""

        if self._db is None or self._container_provisioner is None:
            return 0
        if not getattr(self._container_provisioner, "is_available", False):
            return 0
        if type(limit) is not int or not 1 <= limit <= 100:
            return 0
        cursor = getattr(self, "_ide_restore_reconcile_cursor", 0)
        rows = await self._db.list_pending_ide_restore_attempts(
            limit=limit, after_generation=cursor
        )
        if not rows and cursor:
            cursor = 0
            rows = await self._db.list_pending_ide_restore_attempts(
                limit=limit, after_generation=0
            )
        if rows:
            self._ide_restore_reconcile_cursor = int(rows[-1]["reservation_generation"])
        else:
            self._ide_restore_reconcile_cursor = cursor

        scheduled = 0
        for row in rows:
            job_id = str(row["owner_id"])
            if self._restore_task_is_active(job_id):
                continue
            job = await self._get_job(job_id)
            if not isinstance(job, dict):
                continue
            context = self._parse_context(job)
            ide_restore = context.get(IDE_RESTORE_KEY)
            if isinstance(ide_restore, dict) and ide_restore.get("held") is True:
                # The IDE's own restore stopped at the attempt limit; only
                # opening the IDE again retries it.
                continue
            ide = context.get("ide_session")
            fingerprint = row.get("lifecycle_fingerprint")
            if isinstance(fingerprint, str):
                try:
                    fingerprint = json.loads(fingerprint)
                except json.JSONDecodeError:
                    continue
            if (
                not isinstance(ide, dict)
                or not isinstance(fingerprint, dict)
                or ide.get("status") != "restoring"
                or ide.get("restore_type") != "k8s_container"
                or ide.get("_restore_attempt_id")
                != fingerprint.get("restore_attempt_id")
                or ide.get("_creation_reservation_id") != str(row["id"])
                or ide.get("_creation_claim_token") != str(row["claim_token"])
            ):
                continue
            source = str(ide.get("source") or "")
            if source not in {"gitea", "snapshot"}:
                continue
            if row.get("result_kind") == "settled":
                raw_runtime = row.get("runtime_incarnation")
                runtime = _canonical_runtime(
                    str(raw_runtime) if raw_runtime is not None else None
                )
                if runtime is None or ide.get("_runtime_incarnation") != runtime:
                    continue
                self._schedule_restore_task(
                    job_id,
                    job,
                    source,
                    int(ide.get("cpu_cores") or 8),
                    str(ide.get("memory") or "16Gi"),
                    restore_operation_id=None,
                    restore_context={"snapshot_type": ide.get("snapshot_type")},
                    expected_restore_runtime=runtime,
                )
                scheduled += 1
                continue
            if await self._continue_unsettled_ide_restore(
                job_id,
                job,
                ide,
                row,
                claimant_prefix="ide-maintenance",
            ):
                scheduled += 1
        return scheduled

    async def stop_session(self, job_id: str) -> dict[str, Any]:
        """Manually tear down an active IDE session.

        Returns:
            Status dict.
        """
        job = await self._get_job(job_id)
        if not job:
            return {"status": "not_found"}

        ctx = self._parse_context(job)
        session_ctx = ctx.get("ide_session", {})
        status = session_ctx.get("status")
        restore_type = session_ctx.get("restore_type", "vm")
        expected_runtime_incarnation = session_ctx.get("_runtime_incarnation")
        retrying_exact_cleanup = (
            status == "retiring_process_zero"
            and restore_type == "k8s_container"
            and isinstance(session_ctx.get("container_name"), str)
            and bool(session_ctx["container_name"])
            and _canonical_runtime(expected_runtime_incarnation) is not None
        )

        if (
            status not in ("active", "idle", "restoring", "cleanup_pending", "failed")
            and not retrying_exact_cleanup
        ):
            return {"status": "no_active_session"}

        if (
            status == "restoring"
            and restore_type == "k8s_container"
            and expected_runtime_incarnation is None
            and session_ctx.get("_restore_attempt_id")
            and session_ctx.get("_creation_reservation_id")
            and session_ctx.get("_creation_claim_token")
            and self._container_provisioner is not None
        ):
            try:
                token = int(session_ctx["_creation_claim_token"])
            except (TypeError, ValueError):
                return {
                    "status": "cleanup_pending",
                    "job_id": job_id,
                    "retryable": True,
                }
            cancelled = await self._container_provisioner.cancel_ide_restore_attempt(
                job_id,
                attempt_id=str(session_ctx["_restore_attempt_id"]),
                reservation_id=str(session_ctx["_creation_reservation_id"]),
                claim_token=token,
            )
            if (
                isinstance(cancelled, dict)
                and cancelled.get("reconciliation_outcome") == "aborted"
            ):
                return {"status": "stopped", "job_id": job_id}
            # A started effect needs the native same-generation reconciler.
            # A refused claim cannot prove that Pod/process effects are gone.
            return {"status": "cleanup_pending", "job_id": job_id, "retryable": True}

        if restore_type in ("container", "k8s_container"):
            container_name = session_ctx.get("container_name")
            if restore_type == "k8s_container" and container_name:
                outcome = await self._delete_k8s_ide_container_with_outcome(
                    job_id,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                )
                pending = {
                    "status": "cleanup_pending",
                    "job_id": job_id,
                    "retryable": True,
                }
                if not (outcome.current_deleted or outcome.stale_target_settled):
                    return pending
                reconcile = getattr(
                    type(self._container_provisioner),
                    "reconcile_ide_cleanup_intent",
                    None,
                )
                if _canonical_runtime(
                    expected_runtime_incarnation
                ) is None or not callable(reconcile):
                    return pending
                try:
                    cleanup = (
                        await self._container_provisioner.reconcile_ide_cleanup_intent(
                            job_id,
                            expected_runtime_incarnation=expected_runtime_incarnation,
                        )
                    )
                    if cleanup.superseded:
                        return {
                            "status": "superseded",
                            "job_id": job_id,
                            "retryable": False,
                        }
                    if not cleanup.settled:
                        return pending
                except Exception:
                    logger.exception(
                        "Failed to settle exact IDE cleanup for job %s", job_id
                    )
                    return pending
                # Native settlement atomically closes the intent and projects
                # expired. Never overwrite its retiring state on interruption.
                deleted = True
            else:
                deleted = bool(
                    container_name
                    and await self._delete_ide_container(
                        job_id,
                        container_name,
                        restore_type,
                        expected_container_id=session_ctx.get("container_id"),
                        expected_runtime_incarnation=expected_runtime_incarnation,
                    )
                )
        else:
            vm_name = session_ctx.get("vm_name")
            deleted = False
            if vm_name and self._vm_provisioner:
                try:
                    deleted = await self._delete_ide_vm(job_id, vm_name)
                except Exception as e:
                    logger.warning("Failed to delete IDE VM %s: %s", vm_name, e)
        if not deleted:
            if restore_type == "k8s_container":
                return {
                    "status": "cleanup_pending",
                    "job_id": job_id,
                    "retryable": True,
                }
            updates = {
                "status": "cleanup_pending",
                "code_server_url": None,
                "cleanup_failure": "managed_repository_process_zero_unproven",
            }
            await self._set_session_context(job_id, updates)
            return {"status": "cleanup_pending", "job_id": job_id, "retryable": True}

        updates = {
            "status": "expired",
            "code_server_url": None,
            "stopped_at": datetime.now(timezone.utc).isoformat(),
        }
        if restore_type == "k8s_container":
            if not await self._set_session_context_if_runtime(
                job_id,
                updates,
                expected_runtime_incarnation=expected_runtime_incarnation,
            ):
                return {
                    "status": "superseded",
                    "job_id": job_id,
                    "retryable": False,
                }
        else:
            await self._set_session_context(job_id, updates)

        return {"status": "stopped", "job_id": job_id}

    async def check_ttl_all(self) -> int:
        """Check all active IDE sessions and expire those past TTL.

        Called periodically by the background sweeper task.

        Returns:
            Number of sessions expired.
        """
        if not self._db:
            return 0

        expired_count = 0
        try:
            # Query jobs with active IDE sessions
            async with self._db.acquire() as conn:
                rows = await conn.fetch(
                    """
                    SELECT id, context
                    FROM jobs
                    WHERE context->'ide_session'->>'status'
                          IN ('active', 'idle', 'cleanup_pending')
                    """
                )

            now = datetime.now(timezone.utc)
            for row in rows:
                job_id = str(row["id"])
                ctx = (
                    row["context"]
                    if isinstance(row["context"], dict)
                    else json.loads(row["context"] or "{}")
                )
                session = ctx.get("ide_session", {})

                should_expire = False
                reason = ""

                # Check max lifetime
                started_at = session.get("started_at")
                max_lifetime = session.get(
                    "max_lifetime_minutes", self.max_lifetime_minutes
                )
                if started_at:
                    start = datetime.fromisoformat(started_at)
                    if now - start > timedelta(minutes=max_lifetime):
                        should_expire = True
                        reason = "max_lifetime"

                # Check idle timeout (only for "idle" status)
                if not should_expire and session.get("status") == "idle":
                    last_activity = session.get("last_activity")
                    idle_timeout = session.get(
                        "idle_timeout_minutes", self.idle_timeout_minutes
                    )
                    if last_activity:
                        last = datetime.fromisoformat(last_activity)
                        if now - last > timedelta(minutes=idle_timeout):
                            should_expire = True
                            reason = "idle_timeout"
                    elif started_at:
                        # No activity recorded since start — use started_at as baseline
                        start = datetime.fromisoformat(started_at)
                        if now - start > timedelta(minutes=idle_timeout):
                            should_expire = True
                            reason = "idle_timeout_no_activity"

                if should_expire:
                    logger.info(
                        "Expiring IDE session for job %s (reason: %s)", job_id, reason
                    )
                    result = await self.stop_session(job_id)
                    if result.get("status") == "stopped":
                        expired_count += 1

        except Exception:
            logger.exception("Error during IDE session TTL check")

        return expired_count

    # =========================================================================
    # Restore logic (runs as background task)
    # =========================================================================

    async def _current_ide_restore_runtime(
        self,
        job_id: str,
        *,
        creation: dict[str, Any] | None = None,
        retired_runtime: str | None = None,
    ) -> tuple[str, str] | None:
        """Read B from its exact settled creation receipt and owner projection."""

        if not self._container_provisioner:
            return None
        if creation is None:
            creation = (
                await self._container_provisioner.get_current_ide_creation_result(
                    job_id
                )
            )
        current = await self._get_job(job_id)
        if not isinstance(current, dict):
            return None
        session = self._parse_context(current).get("ide_session", {})
        runtime = _settled_ide_restore_runtime(
            session,
            creation,
            retired_runtime=retired_runtime,
        )
        pod_ip = session.get("pod_ip") if isinstance(session, dict) else None
        if runtime is None or not isinstance(pod_ip, str) or not pod_ip:
            return None
        return runtime, pod_ip

    async def _exact_ide_restore_runtime(
        self,
        job_id: str,
        *,
        operation_id: str | None,
        expected_runtime: str | None,
    ) -> tuple[str, str] | None:
        """Resolve B without accepting a later receipt-bearing successor C."""

        if not self._container_provisioner:
            return None
        creation = None
        if operation_id is not None:
            creation = await self._container_provisioner.get_ide_creation_result(
                job_id,
                operation_id=operation_id,
            )
        elif expected_runtime is None:
            return None
        current = await self._current_ide_restore_runtime(
            job_id,
            creation=creation,
            retired_runtime=operation_id,
        )
        if current is None:
            return None
        runtime, _pod_ip = current
        if expected_runtime is not None and runtime != expected_runtime:
            return None
        return current

    async def _claim_ide_restore_work(
        self,
        job_id: str,
        *,
        runtime_incarnation: str,
    ) -> tuple[str, dict[str, Any]] | None:
        """Claim B's external restore tail, replaying a lost claim response."""

        claimant = f"ide-restore:{uuid4()}"
        for _attempt in range(2):
            try:
                restore_work = await self._container_provisioner.claim_ide_restore_work(
                    job_id,
                    claimant=claimant,
                    lease_seconds=300,
                    expected_runtime_incarnation=runtime_incarnation,
                )
            except Exception:
                logger.warning(
                    "IDE restore-work claim response was ambiguous for job %s",
                    job_id,
                )
                continue
            if _claimed_ide_restore_work(
                restore_work,
                runtime_incarnation=runtime_incarnation,
                claimant=claimant,
            ):
                return claimant, restore_work
            return None
        return None

    def _ide_restore_heartbeat(
        self,
        job_id: str,
        *,
        restore_work: dict[str, Any],
        claimant: str,
    ) -> RestoreWorkLeaseHeartbeat:
        async def renew() -> object:
            return await self._container_provisioner.renew_ide_restore_work(
                job_id,
                restore_work=restore_work,
                claimant=claimant,
                lease_seconds=300,
            )

        return RestoreWorkLeaseHeartbeat(renew, interval_seconds=60)

    async def _attest_claimed_ide_restore_target(
        self,
        job_id: str,
        *,
        runtime_incarnation: str,
        restore_work: dict[str, Any],
        claimant: str,
    ) -> WorkspaceRuntimeAttestation:
        """Attest exact B, then re-lock and validate its work token.

        Kubernetes Pod IPs are reusable. The control-plane UID/endpoint/key
        observation is therefore followed immediately by a durable renewal;
        no byte or repository key may leave this process unless both views
        still name the same B generation.
        """

        attestation = await self._container_provisioner.attest_ide_runtime(
            job_id,
            expected_runtime_incarnation=runtime_incarnation,
        )
        if attestation.runtime_incarnation != runtime_incarnation:
            raise WorkspaceRuntimeAuthorityError("IDE restore Pod UID changed")
        renewed = await self._container_provisioner.renew_ide_restore_work(
            job_id,
            restore_work=restore_work,
            claimant=claimant,
            lease_seconds=300,
        )
        if not _claimed_ide_restore_work(
            renewed,
            runtime_incarnation=runtime_incarnation,
            claimant=claimant,
        ) or any(
            str(renewed.get(key) or "") != str(restore_work.get(key) or "")
            for key in ("id", "restore_work_claim_token")
        ):
            raise RestoreWorkLeaseLost(
                "IDE restore authority changed after runtime attestation"
            )
        return attestation

    async def _release_ide_restore_work(
        self,
        job_id: str,
        *,
        restore_work: dict[str, Any],
        claimant: str,
    ) -> None:
        try:
            await self._container_provisioner.release_ide_restore_work(
                job_id,
                restore_work=restore_work,
                claimant=claimant,
                retry_seconds=30,
            )
        except Exception:
            # The bounded lease remains the restart/reclaim authority.
            logger.warning(
                "IDE restore-work release response was ambiguous for job %s",
                job_id,
            )

    async def _complete_ide_restore_work(
        self,
        job_id: str,
        *,
        restore_work: dict[str, Any],
        claimant: str,
        success: bool,
        error: str | None = None,
    ) -> bool:
        """Atomically publish exact B, replaying one lost completion response."""

        code_server_url = _build_code_server_url(job_id) if success else None
        last_activity = datetime.now(timezone.utc).isoformat() if success else None
        for _attempt in range(2):
            try:
                if await self._container_provisioner.complete_ide_restore_work(
                    job_id,
                    restore_work=restore_work,
                    claimant=claimant,
                    success=success,
                    code_server_url=code_server_url,
                    last_activity=last_activity,
                    error=error,
                ):
                    return True
            except Exception:
                logger.warning(
                    "IDE restore-work completion response was ambiguous for job %s",
                    job_id,
                )
        return False

    async def _create_or_resume_k8s_ide(
        self,
        job_id: str,
        *,
        operation_id: str | None,
        creation_reservation: dict[str, Any] | None = None,
        replacement_restore_context: dict[str, Any] | None = None,
        expected_runtime: str | None = None,
    ) -> tuple[str, str] | None:
        """Create B, or resume the exact B after a committed/lost response."""

        if not self._container_provisioner:
            return None
        if expected_runtime is not None:
            if creation_reservation is not None:
                reserved_runtime = creation_reservation.get("runtime_incarnation")
                if (
                    _canonical_runtime(
                        str(reserved_runtime) if reserved_runtime is not None else None
                    )
                    != expected_runtime
                ):
                    return None
            elif operation_id is not None:
                return None
        if operation_id is None:
            if creation_reservation is not None:
                current_creation = (
                    await self._container_provisioner.get_current_ide_creation_result(
                        job_id
                    )
                )
                if current_creation is not None and (
                    str(current_creation.get("id") or "")
                    != str(creation_reservation.get("id") or "")
                    or str(current_creation.get("claim_token") or "")
                    != str(creation_reservation.get("claim_token") or "")
                ):
                    return None
                current = (
                    await self._current_ide_restore_runtime(
                        job_id, creation=current_creation
                    )
                    if current_creation is not None
                    else None
                )
            else:
                current = await self._current_ide_restore_runtime(job_id)
            if expected_runtime is not None and creation_reservation is None:
                # An unbound maintenance callback may only continue its
                # already-settled B; it must never create successor C.
                if current is None or current[0] != expected_runtime:
                    return None
            if current is not None:
                return current
        try:
            if operation_id is None:
                if creation_reservation is not None:
                    await self._container_provisioner.create_ide_pod(
                        job_id, creation_reservation=creation_reservation
                    )
                else:
                    await self._container_provisioner.create_ide_pod(job_id)
            else:
                await self._container_provisioner.create_ide_pod(
                    job_id,
                    operation_id=operation_id,
                    **(
                        {"replacement_restore_context": replacement_restore_context}
                        if replacement_restore_context is not None
                        else {}
                    ),
                )
        except Exception:
            logger.warning(
                "IDE creation response was ambiguous for job %s",
                job_id,
                exc_info=True,
            )
        if operation_id is None:
            creation = (
                await self._container_provisioner.get_current_ide_creation_result(
                    job_id
                )
            )
        else:
            creation = await self._container_provisioner.get_ide_creation_result(
                job_id,
                operation_id=operation_id,
            )
        return await self._current_ide_restore_runtime(
            job_id,
            creation=creation,
            retired_runtime=operation_id,
        )

    async def _restore_session(
        self,
        job_id: str,
        job: dict,
        source: str,
        cpu_cores: int,
        memory: str,
        *,
        restore_operation_id: str | None = None,
        restore_context: dict[str, Any] | None = None,
        expected_restore_runtime: str | None = None,
        creation_reservation: dict[str, Any] | None = None,
    ) -> None:
        """Background task: provision environment and start code-server.

        Two paths:
        - snapshot/vm: Provision KubeVirt VM → extract S3 snapshot → code-server
        - gitea: Spin up lightweight code-server container → git clone

        Updates context.ide_session as the restore progresses.

        A pass that claimed the restore work of the IDE's Pod and did not
        publish a success is counted on the job's ``ide_restore`` record after
        its last step; at the attempt limit the IDE says so
        (:data:`IDE_RESTORE_HELD_ERROR`) and no pass runs until opening the
        IDE again resets the hold. A pass that starts on a held record writes
        nothing. A Pod that is not ready yet, and work another replica holds,
        are not failures.
        """
        if await self._ide_restore_held(job_id):
            return
        k8s_restore_kwargs: dict[str, Any] = {}
        managed_restore_claim: tuple[str, dict[str, Any]] | None = None
        managed_restore_finished = False
        managed_restore_runtime: str | None = None
        managed_restore_failed = False
        snapshot_type = str(
            (restore_context or {}).get("snapshot_type")
            or self._parse_context(job).get("snapshot", {}).get("source_type", "vm")
        )
        managed_k8s_restore = bool(
            self._container_provisioner
            and getattr(self._container_provisioner, "is_available", False)
            and (source == "gitea" or snapshot_type != "vm")
        )
        try:
            if managed_k8s_restore:
                restored = await self._create_or_resume_k8s_ide(
                    job_id,
                    operation_id=restore_operation_id,
                    creation_reservation=creation_reservation,
                    expected_runtime=expected_restore_runtime,
                    replacement_restore_context=(
                        {
                            **(restore_context or {}),
                            "status": "restoring",
                            "source": source,
                            "snapshot_type": snapshot_type,
                        }
                        if restore_operation_id is not None
                        else None
                    ),
                )
                if restored is None:
                    return
                runtime, _pod_ip = restored
                if (
                    expected_restore_runtime is not None
                    and runtime != expected_restore_runtime
                ):
                    return
                managed_restore_claim = await self._claim_ide_restore_work(
                    job_id,
                    runtime_incarnation=runtime,
                )
                if managed_restore_claim is None:
                    # Another replica owns the exact-B work lease. This local
                    # task exits; retry/restart observes the same durable B.
                    return
                managed_restore_runtime = runtime
                k8s_restore_kwargs = {
                    "restore_operation_id": restore_operation_id,
                    "restore_context": restore_context,
                    "restored": restored,
                    "restore_claim": managed_restore_claim,
                    "settle_restore_work": False,
                }

            restored_ok = False
            # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
            # Git. The S3 snapshot is the primary way a workspace is saved and
            # restored; this path stays until Git restore is reviewed again. See
            # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
            if source == "gitea":
                # Lightweight container path — no VM needed
                log_git_restore("IdeSessionService._restore_session", owner=job_id)
                restored_ok = await self._restore_gitea_container(
                    job_id, job, **_with_git_mark(k8s_restore_kwargs, from_git=True)
                )
            elif source == "snapshot":
                if snapshot_type == "vm":
                    # Legacy VM snapshots remain in the VM restore flow
                    await self._restore_vm_session(
                        job_id, job, source, cpu_cores, memory
                    )
                    return

                restored_ok = False
                if (
                    self._container_provisioner
                    and self._container_provisioner.is_available
                ):
                    restored_ok = await self._restore_snapshot_container(
                        job_id,
                        job,
                        **_with_git_mark(k8s_restore_kwargs, from_git=False),
                    )

                if not restored_ok:
                    if not job.get("repo_name"):
                        restored_ok = False
                    else:
                        logger.warning(
                            "Pod snapshot restore failed for job %s; falling back to Gitea clone",
                            job_id,
                        )
                        # The fallback runs under the same exact-B work token.
                        # No failed projection or retry delay is inserted
                        # between the two external strategies.
                        log_git_restore(
                            "IdeSessionService._restore_session", owner=job_id
                        )
                        restored_ok = await self._restore_gitea_container(
                            job_id,
                            job,
                            **_with_git_mark(k8s_restore_kwargs, from_git=True),
                        )

            else:
                # Full VM path — provision VM, extract snapshot
                await self._restore_vm_session(job_id, job, source, cpu_cores, memory)
                return

            if managed_restore_claim is not None:
                # Snapshot, repository and code-server failures are external
                # and retryable. Only a proven successful tail is absorbing;
                # otherwise release the exact-B lease so another request can
                # resume the same generation after backoff. Marking every
                # transient failure ``failed`` would permanently close the
                # creation receipt and strand the durable restoring runtime.
                if restored_ok:
                    claimant, restore_work = managed_restore_claim
                    managed_restore_finished = await self._complete_ide_restore_work(
                        job_id,
                        restore_work=restore_work,
                        claimant=claimant,
                        success=True,
                    )
                if managed_restore_finished:
                    await self._start_ide_restore_count_again(job_id)
                else:
                    # Claimed the work and published no success, also when
                    # the restore itself went through: counted.
                    managed_restore_failed = True

        except Exception as e:
            logger.exception("IDE session restore failed for job %s", job_id)
            if managed_restore_claim is not None:
                # Leave B in restoring and release its lease in ``finally``.
                # The durable receipt plus current-runtime markers let a
                # process restart retry without rebuilding or mutating A/C.
                managed_restore_failed = True
                return
            current_runtime = None
            if k8s_restore_kwargs:
                current_runtime = await self._exact_ide_restore_runtime(
                    job_id,
                    operation_id=restore_operation_id,
                    expected_runtime=expected_restore_runtime,
                )
            if current_runtime is None:
                if not k8s_restore_kwargs:
                    await self._set_session_context(
                        job_id,
                        {"status": "failed", "error": str(e)},
                    )
            else:
                runtime, _pod_ip = current_runtime
                await self._set_session_context_if_runtime(
                    job_id,
                    {"status": "failed", "error": str(e)},
                    expected_runtime_incarnation=runtime,
                )
        finally:
            try:
                if managed_restore_failed and managed_restore_runtime is not None:
                    # Counted after the pass's last step (the Gitea fallback),
                    # while its work lease is still held: nothing writes
                    # ``restoring`` over the held text.
                    await self._count_failed_ide_restore(
                        job_id, runtime=managed_restore_runtime
                    )
            finally:
                if managed_restore_claim is not None and not managed_restore_finished:
                    claimant, restore_work = managed_restore_claim
                    await self._release_ide_restore_work(
                        job_id,
                        restore_work=restore_work,
                        claimant=claimant,
                    )

    async def _ide_restore_held(self, job_id: str) -> bool:
        """Whether the IDE's own restore stopped at the attempt limit.

        Read from the row each pass: opening the IDE again resets the hold
        after the pass was scheduled. A read that fails counts as no hold:
        one WARNING, and the pass goes on.
        """
        try:
            record = await read_restore_record(
                self._db, job_id=job_id, key=IDE_RESTORE_KEY
            )
        except Exception as exc:
            logger.warning(
                "IDE restore record of job %s could not be read; the restore "
                "goes on: %s",
                job_id,
                exc,
            )
            return False
        return isinstance(record, dict) and record.get("held") is True

    async def _count_failed_ide_restore(self, job_id: str, *, runtime: str) -> None:
        """Count one failed pass; at the attempt limit the IDE says it gave up.

        The held text is written only while ``runtime`` is the IDE's current
        Pod. A count that cannot be written never breaks the pass: one
        WARNING, and the work lease is released as before.
        """
        try:
            record = await record_restore_attempt(
                self._db,
                job_id=job_id,
                error=IDE_RESTORE_FAILED,
                max_attempts=container_restore_max_attempts(),
                key=IDE_RESTORE_KEY,
            )
        except Exception as exc:
            logger.warning(
                "The failed IDE restore of job %s could not be counted: %s",
                job_id,
                exc,
            )
            return
        if record.get("held") is not True:
            return
        logger.warning(
            "The IDE restore of job %s stopped after %s failed attempts; "
            "opening the IDE again retries it",
            job_id,
            record.get("attempts"),
        )
        await self._set_session_context_if_runtime(
            job_id,
            {"status": "failed", "error": IDE_RESTORE_HELD_ERROR},
            expected_runtime_incarnation=runtime,
        )

    async def _start_ide_restore_count_again(self, job_id: str) -> None:
        """After a published restore, failed passes are counted from zero.

        Never ``record_restore_success``: that arms the agent's notice and
        removes a released release record. A reset that cannot be written
        never breaks the IDE: one WARNING.
        """
        try:
            await reset_restore_hold(self._db, job_id=job_id, key=IDE_RESTORE_KEY)
        except Exception as exc:
            logger.warning(
                "IDE restore record of job %s could not be reset after its restore: %s",
                job_id,
                exc,
            )

    async def _restore_vm_session(
        self,
        job_id: str,
        job: dict,
        source: str,
        cpu_cores: int,
        memory: str,
    ) -> None:
        """Restore an IDE session via a full KubeVirt VM."""
        if not self._vm_provisioner or not self._vm_provisioner.is_available:
            await self._set_session_context(
                job_id,
                {
                    "status": "failed",
                    "error": "VM provisioner not available",
                },
            )
            return

        # Temporary security containment.  VM restore currently has no
        # durable operation receipt that can CAS the final ide_session
        # projection to the same provision generation after snapshot/Git/
        # profile writes.  A one-shot endpoint read would let a replacement VM
        # at the same address receive archive bytes or a repository key, and a
        # post-check alone cannot make that final publication atomic.  Keep the
        # separately supported live-VM observation/proxy path available, but do
        # not create or mutate a restore VM until that generation-CAS seam
        # exists.
        await self._set_session_context(
            job_id,
            {
                "status": "unavailable",
                "error": "VM IDE restore awaits exact generation authority",
            },
        )

    async def _restore_gitea_container(
        self,
        job_id: str,
        job: dict,
        *,
        restore_operation_id: str | None = None,
        restore_context: dict[str, Any] | None = None,
        restored: tuple[str, str] | None = None,
        restore_claim: tuple[str, dict[str, Any]] | None = None,
        settle_restore_work: bool = True,
    ) -> bool:
        """Restore an IDE session via a lightweight code-server container.

        Spins up a code-server container, clones the Gitea repo into it,
        and returns the code-server URL. Much faster than a full VM (~15s
        vs ~45s) but provides only the workspace files, not the full
        agent environment.

        For production (K8s): creates a Pod via ContainerProvisioner.
        For local dev: falls back to podman/docker subprocess.
        """
        repo_name = job.get("repo_name")
        branch = job.get("branch_name") or "main"
        if not repo_name:
            if restore_claim is not None:
                # The receipt-backed caller owns retry/settlement. Do not
                # bypass it with a standalone context verdict.
                return False
            failure = {
                "status": "failed",
                "error": "No Gitea repo available",
            }
            if restored is None:
                await self._set_session_context(job_id, failure)
            else:
                await self._set_session_context_if_runtime(
                    job_id,
                    failure,
                    expected_runtime_incarnation=restored[0],
                )
            return False

        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        # Route to K8s or local container path
        if self._container_provisioner and self._container_provisioner.is_available:
            return await self._restore_k8s_ide_container(
                job_id,
                job,
                repo_name,
                branch,
                restore_operation_id=restore_operation_id,
                restore_context=restore_context,
                restored=restored,
                restore_claim=restore_claim,
                settle_restore_work=settle_restore_work,
            )
        else:
            return await self._restore_local_ide_container(job_id, repo_name, branch)

    async def _managed_repository_payload(
        self, job_id: str, *, backend: str
    ) -> dict[str, Any]:
        """Return one exact internal deploy-key bundle for an IDE workspace.

        IDE restore is a second workspace ingress, independent of the normal
        dispatcher. It therefore resolves repository authority from the
        current job row rather than rebuilding an administrator URL from
        environment variables. The caller immediately removes the private
        key from this mapping and sends it only over stdin to the target.
        """

        if (
            not self._db
            or not self._gitea_client
            or not self._gitea_client.is_initialized
        ):
            raise ManagedRepositoryAuthorityError("repository_authority_unavailable")
        current = await self._get_job(job_id)
        if current is None or not current.get("repo_name"):
            raise ManagedRepositoryAuthorityError("repository_authority_unavailable")
        _url, _repositories, payloads = await authorize_job_repository_transport(
            self._db,
            self._gitea_client,
            current,
            None,
            backend=backend,
        )
        if len(payloads) != 1:
            raise ManagedRepositoryAuthorityError("repository_authority_ambiguous")
        if not await self._db.managed_repository_authorities_are_current(payloads):
            raise ManagedRepositoryAuthorityError("repository_authority_raced")
        return payloads[0]

    @staticmethod
    def _managed_git_command(
        payload: dict[str, Any],
        *,
        branch: str,
        workspace_path: str,
        require_existing: bool,
    ) -> tuple[str, bytearray]:
        """Build a secret-free shell command plus its stdin-only private key."""

        private_text = payload.pop("private_key", None)
        if not isinstance(private_text, str) or not private_text:
            raise ManagedRepositoryAuthorityError("repository_authority_unavailable")
        private_key = bytearray(private_text.encode("utf-8"))
        del private_text
        try:
            version = int(payload.get("version") or 0)
            generation = int(payload.get("generation") or 0)
            port = int(payload.get("ssh_port") or 0)
        except (TypeError, ValueError) as exc:
            for index in range(len(private_key)):
                private_key[index] = 0
            raise ManagedRepositoryAuthorityError(
                "repository_authority_invalid"
            ) from exc
        authority_id = str(payload.get("authority_id") or "").replace("-", "")
        access_mode = str(payload.get("access_mode") or "")
        repo_name = str(payload.get("repo_name") or "")
        repository_owner = str(payload.get("repository_owner") or "")
        alias = str(payload.get("alias") or "")
        host = str(payload.get("ssh_host") or "")
        clone_url = str(payload.get("clone_url") or "")
        fingerprint = str(payload.get("public_key_fingerprint") or "")
        # Values originate in the validated authority service, but keep this
        # shell boundary independently strict so operator configuration cannot
        # become command/config injection.
        import re
        from urllib.parse import urlparse

        parsed_clone_url = urlparse(clone_url)

        if (
            version != 1
            or generation < 1
            or not re.fullmatch(r"[a-f0-9]{32}", authority_id)
            or access_mode not in {"read", "write"}
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", repo_name)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}", repository_owner)
            or not re.fullmatch(r"srw-repo-[a-f0-9]{32}", alias)
            or alias != f"srw-repo-{authority_id}"
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.:-]{0,252}", host)
            or not 1 <= port <= 65535
            or parsed_clone_url.scheme != "ssh"
            or parsed_clone_url.hostname != alias
            or parsed_clone_url.username is not None
            or parsed_clone_url.password is not None
            or parsed_clone_url.port is not None
            or parsed_clone_url.path != f"/{repository_owner}/{repo_name}.git"
            or not re.fullmatch(r"SHA256:[A-Za-z0-9+/]{43}", fingerprint)
            or not branch
            or "\x00" in branch
        ):
            for index in range(len(private_key)):
                private_key[index] = 0
            raise ManagedRepositoryAuthorityError("repository_authority_invalid")

        home_path = workspace_path.removesuffix("/workspace")
        if home_path not in {"/home/agent-host", "/home/coder"}:
            for index in range(len(private_key)):
                private_key[index] = 0
            raise ManagedRepositoryAuthorityError("repository_authority_invalid")
        managed_root = f"{home_path}/.ssh/srw-managed"
        socket_path = f"{managed_root}/sockets/{authority_id}.sock"
        config = render_ssh_identity_config(
            alias=alias,
            socket_path=socket_path,
            known_hosts_path=f"{managed_root}/known_hosts",
            host=host,
            port=port,
            user="git",
        )
        quoted_workspace = shlex.quote(workspace_path)
        quoted_url = shlex.quote(clone_url)
        quoted_branch = shlex.quote(branch)
        existing_clause = (
            f"test -d {quoted_workspace}/.git; " if require_existing else ""
        )
        launch_agent = managed_repository_agent_launch_command(
            home_path=home_path,
            authority_id=authority_id,
            generation=generation,
            preserve_existing=True,
            keep_rollback_trap=True,
            expected_fingerprint=fingerprint,
            probe_url=clone_url,
            config_content=config,
        )
        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        clone_clause = (
            f"if test -d {quoted_workspace}/.git; then "
            f"git -C {quoted_workspace} remote set-url origin {quoted_url}; "
            + git_fetch_and_repoint_fragment(workspace_path, branch)
            + "else "
            + f'test -z "$(ls -A {quoted_workspace} 2>/dev/null)"; '
            + f"git clone --branch {quoted_branch} {quoted_url} {quoted_workspace}; "
            + "fi"
        )
        command = (
            "set -eu; umask 077; "
            f"mkdir -p {shlex.quote(managed_root + '/config.d')} "
            f"{shlex.quote(managed_root + '/sockets')} "
            f"{shlex.quote(managed_root + '/agents')}; "
            f"exec 8>{shlex.quote(managed_root + '/setup.lock')}; flock -x 8; "
            + managed_ssh_config_include_command(home_path=home_path)
            + " || exit 1; "
            + launch_agent
            + "; "
            + f"mkdir -p {quoted_workspace}; "
            + existing_clause
            + git_objects_repair_fragment(workspace_path, branch)
            + clone_clause
            + "; "
            + f'case "$(git -C {quoted_workspace} remote get-url origin)" '
            + "in *://*@*|*@*:*) exit 41;; esac; trap - EXIT"
        )
        return command, private_key

    @staticmethod
    async def _run_secret_stdin_process(
        command: list[str],
        secret: bytearray,
        *,
        timeout: float = 120.0,
        diagnostic_job_id: str | None = None,
    ) -> bool:
        """Run a trusted command without retaining or reporting its output."""

        import asyncio

        process = None
        try:
            process = await create_owned_subprocess_exec(
                *command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )

            async def _complete() -> bool:
                async with asyncio.timeout(timeout):
                    if process.stdin is None:
                        return False
                    process.stdin.write(secret)
                    await process.stdin.drain()
                    process.stdin.close()
                    # drain() only waits for backpressure; uvloop can retain
                    # this bytearray until its queued write is flushed. Wait
                    # for stdin closure before erasing the same buffer.
                    await process.stdin.wait_closed()
                    secret[:] = b"\x00" * len(secret)
                    exit_code = await process.wait()
                    if exit_code != 0:
                        _log_ide_git_setup_failure(
                            "child_exit",
                            job_id=diagnostic_job_id,
                            exit_code=exit_code,
                        )
                    return exit_code == 0

            # The owned subprocess is cancellable: let lease loss interrupt
            # drain/wait, then terminate and reap below before releasing it.
            # Shielding the whole command would defer revocation until timeout.
            return await _complete()
        except asyncio.CancelledError:
            # Durable restore-work lease loss cancels the owner task. Reap the
            # SSH transport before returning the token so no old replica keeps
            # a repository-key operation alive against B (or an IP successor).
            if process is not None and process.returncode is None:
                await stop_and_reap(process)
            raise
        except asyncio.TimeoutError:
            if process is not None and process.returncode is None:
                await stop_and_reap(process)
            _log_ide_git_setup_failure("child_timeout", job_id=diagnostic_job_id)
            return False
        except OSError:
            phase = "child_io_error" if process is not None else "child_spawn_error"
            if process is not None and process.returncode is None:
                await stop_and_reap(process)
            _log_ide_git_setup_failure(phase, job_id=diagnostic_job_id)
            return False
        finally:
            for index in range(len(secret)):
                secret[index] = 0

    async def _install_and_sync_managed_repository_over_ssh(
        self,
        job_id: str,
        *,
        backend: str,
        ssh_host: str,
        ssh_port: int,
        branch: str,
        workspace_path: str,
        require_existing: bool = False,
        expected_host_key_fingerprint: str | None = None,
        mutation_authority: Callable[[], Awaitable[WorkspaceRuntimeAttestation]]
        | None = None,
    ) -> bool:
        """Install repo-scoped authority into an IDE pod/VM and clone/fetch."""

        # A raw coordinate is never recipient authority for a repository key.
        # Every remote caller must supply both a pinned SSH identity and a
        # fresh runtime/lease callback; refuse before even loading key bytes.
        if expected_host_key_fingerprint is None or mutation_authority is None:
            return False
        try:
            # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
            # Git. The S3 snapshot is the primary way a workspace is saved and
            # restored; this path stays until Git restore is reviewed again. See
            # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
            payload = await self._managed_repository_payload(job_id, backend=backend)
            command, private_key = self._managed_git_command(
                payload,
                branch=branch,
                workspace_path=workspace_path,
                require_existing=require_existing,
            )
            try:
                attestation = await mutation_authority()
                ssh_host = attestation.pod_ip
                ssh_port = attestation.port
                expected_host_key_fingerprint = attestation.ssh_host_key_fingerprint
                async with pinned_agent_ssh_command(
                    ssh_host,
                    ssh_port,
                    command,
                    expected_host_key_fingerprint=(expected_host_key_fingerprint),
                ) as ssh_command:
                    return await self._run_secret_stdin_process(
                        ssh_command,
                        private_key,
                        diagnostic_job_id=job_id,
                    )
            finally:
                private_key[:] = b"\x00" * len(private_key)
        except ManagedRepositoryAuthorityError:
            _log_ide_git_setup_failure("authority", job_id=job_id)
            return False
        except SSHHostKeyVerificationError:
            _log_ide_git_setup_failure("host_key", job_id=job_id)
            return False

    async def _restore_k8s_ide_container(
        self,
        job_id: str,
        job: dict,
        repo_name: str,
        branch: str,
        *,
        restore_operation_id: str | None = None,
        restore_context: dict[str, Any] | None = None,
        restored: tuple[str, str] | None = None,
        restore_claim: tuple[str, dict[str, Any]] | None = None,
        settle_restore_work: bool = True,
    ) -> bool:
        """Create an IDE pod on Kubernetes, clone the repo, return code-server URL."""
        pod_name = f"ide-{job_id[:12]}"

        if restored is None:
            restored = await self._create_or_resume_k8s_ide(
                job_id,
                operation_id=restore_operation_id,
            )
        if restored is None:
            return False
        runtime, pod_ip = restored
        owns_claim = restore_claim is None
        if restore_claim is None:
            restore_claim = await self._claim_ide_restore_work(
                job_id,
                runtime_incarnation=runtime,
            )
        if restore_claim is None:
            return False
        claimant, restore_work = restore_claim
        restore_work_finished = False
        effects_ok = False
        try:
            try:
                async with self._ide_restore_heartbeat(
                    job_id,
                    restore_work=restore_work,
                    claimant=claimant,
                ):
                    attestation = await self._attest_claimed_ide_restore_target(
                        job_id,
                        runtime_incarnation=runtime,
                        restore_work=restore_work,
                        claimant=claimant,
                    )
                    pod_ip = attestation.pod_ip
                    host_fingerprint = attestation.ssh_host_key_fingerprint

                    async def mutation_authority() -> WorkspaceRuntimeAttestation:
                        return await self._attest_claimed_ide_restore_target(
                            job_id,
                            runtime_incarnation=runtime,
                            restore_work=restore_work,
                            claimant=claimant,
                        )

                    initial = {
                        **(restore_context or {}),
                        "status": "restoring",
                        "error": None,
                        "container_name": pod_name,
                        "restore_type": "k8s_container",
                    }
                    if not await self._set_session_context_if_runtime(
                        job_id,
                        initial,
                        expected_runtime_incarnation=runtime,
                    ):
                        return False

                    # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
                    # Git. The S3 snapshot is the primary way a workspace is saved and
                    # restored; this path stays until Git restore is reviewed again. See
                    # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
                    # Clone through the exact repository deploy key. No Gitea
                    # credential, URL userinfo, or private-key file enters the
                    # IDE workspace.
                    installed = (
                        await self._install_and_sync_managed_repository_over_ssh(
                            job_id,
                            backend="sandbox",
                            ssh_host=pod_ip,
                            ssh_port=attestation.port,
                            branch=branch,
                            workspace_path="/home/agent-host/workspace",
                            expected_host_key_fingerprint=host_fingerprint,
                            mutation_authority=mutation_authority,
                        )
                    )
                    if installed:
                        # code-server is already running from the workspace
                        # entrypoint. Its health check remains inside the
                        # renewable lease because it may consume the whole
                        # bounded timeout.
                        ready = await self._wait_for_code_server(
                            f"http://{pod_ip}:38080", timeout=15
                        )
                        if not ready:
                            logger.warning(
                                "code-server not responding on IDE pod %s — "
                                "setting active anyway",
                                pod_name,
                            )
                        post_attestation = await mutation_authority()
                        effects_ok = post_attestation == attestation and (
                            await self._container_provisioner.ide_pod_live(
                                job_id,
                                expected_runtime_incarnation=runtime,
                            )
                            is True
                        )
                    else:
                        logger.warning(
                            "Scoped Git setup failed for IDE session job %s", job_id
                        )
            except (RestoreWorkLeaseLost, WorkspaceRuntimeAuthorityError):
                logger.warning("IDE restore-work authority changed for job %s", job_id)
                return False

            if not settle_restore_work:
                return effects_ok
            if not effects_ok:
                # Repository and readiness failures are retryable. Releasing
                # the lease preserves exact B; deleting its Pod after the
                # creation receipt settled would make the same generation
                # impossible to resume.
                return False
            if not await self._complete_ide_restore_work(
                job_id,
                restore_work=restore_work,
                claimant=claimant,
                success=True,
            ):
                return False
            restore_work_finished = True

            logger.info(
                "IDE session active (K8s container) for job %s: %s",
                job_id,
                _build_code_server_url(job_id),
            )
            return True
        finally:
            if owns_claim and not restore_work_finished:
                await self._release_ide_restore_work(
                    job_id,
                    restore_work=restore_work,
                    claimant=claimant,
                )

    async def _restore_local_ide_container(
        self, job_id: str, repo_name: str, branch: str
    ) -> bool:
        """Fallback: run code-server via local podman/docker (dev environments)."""
        import asyncio

        container_name = f"srw-ide-{job_id[:12]}"
        host_port = await self._find_free_port()

        code_server_image = os.environ.get(
            "CODE_SERVER_IMAGE", "docker.io/codercom/code-server:latest"
        )

        await self._set_session_context(
            job_id,
            {
                "container_name": container_name,
                "restore_type": "container",
            },
        )

        try:
            runtime = await self._detect_container_runtime()

            entrypoint_script = (
                "mkdir -p /home/coder/workspace && "
                f"exec code-server --bind-addr 0.0.0.0:{host_port} "
                "--auth none --disable-proxy /home/coder/workspace"
            )

            cmd = [
                runtime,
                "run",
                "-d",
                "--name",
                container_name,
                "--network",
                "host",
                "-e",
                f"PORT={host_port}",
                "--label",
                f"srw.job_id={job_id}",
                "--label",
                "srw.type=ide-session",
                "--entrypoint",
                "sh",
                code_server_image,
                "-c",
                entrypoint_script,
            ]

            proc = await create_owned_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, stderr = await communicate_bounded(
                proc,
                timeout=120,
                stdout_limit=4096,
                stderr_limit=64 * 1024,
            )

            if proc.returncode != 0:
                error_msg = stderr.decode(errors="replace")[:500]
                logger.error(
                    "Failed to start IDE container for job %s: %s",
                    job_id,
                    error_msg,
                )
                await self._set_session_context(
                    job_id,
                    {
                        "status": "failed",
                        "error": f"Container start failed: {error_msg}",
                    },
                )
                return False
            container_id = stdout.decode(errors="replace").strip()
            if re.fullmatch(r"[0-9a-f]{64}", container_id) is None:
                await self._set_session_context(
                    job_id,
                    {
                        "status": "failed",
                        "error": "Container identity was not reported",
                    },
                )
                return False
            await self._set_session_context(job_id, {"container_id": container_id})

            try:
                # The local runtime name is mutable.  Re-resolve it only as a
                # consistency assertion, then deliver the private authority to
                # the immutable full container ID captured from ``run``.  If a
                # replacement wins this window the exact-ID exec fails instead
                # of handing its key to the replacement.
                observed_container_id = await self._inspect_container_id(
                    runtime, container_name
                )
                if observed_container_id != container_id:
                    installed = False
                else:
                    # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
                    # Git. The S3 snapshot is the primary way a workspace is saved and
                    # restored; this path stays until Git restore is reviewed again. See
                    # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
                    payload = await self._managed_repository_payload(
                        job_id, backend="sandbox"
                    )
                    git_command, private_key = self._managed_git_command(
                        payload,
                        branch=branch,
                        workspace_path="/home/coder/workspace",
                        require_existing=False,
                    )
                    installed = await self._run_secret_stdin_process(
                        [
                            runtime,
                            "exec",
                            "-i",
                            container_id,
                            "sh",
                            "-c",
                            git_command,
                        ],
                        private_key,
                        diagnostic_job_id=job_id,
                    )
            except ManagedRepositoryAuthorityError:
                installed = False
            if not installed:
                await self._set_session_context(
                    job_id,
                    {
                        "status": "failed",
                        "error": "Repository authorization failed for IDE session",
                    },
                )
                await self._delete_ide_container(
                    job_id,
                    container_name,
                    "container",
                    expected_container_id=container_id,
                )
                return False

            ready = await self._wait_for_code_server(
                f"http://localhost:{host_port}", timeout=30
            )
            if not ready:
                await self._set_session_context(
                    job_id,
                    {
                        "status": "failed",
                        "error": "Code-server did not start within timeout",
                    },
                )
                await self._delete_ide_container(
                    job_id,
                    container_name,
                    "container",
                    expected_container_id=container_id,
                )
                return False

            code_server_url = (
                f"http://localhost:{host_port}/?folder=/home/coder/workspace"
            )

            await self._set_session_context(
                job_id,
                {
                    "status": "active",
                    "code_server_url": code_server_url,
                    "restore_type": "container",
                    "host_port": host_port,
                    "last_activity": datetime.now(timezone.utc).isoformat(),
                },
            )

            logger.info(
                "IDE session active (container) for job %s: %s",
                job_id,
                code_server_url,
            )
            return True

        except Exception as e:
            logger.exception("Container IDE session failed for job %s", job_id)
            await self._set_session_context(
                job_id,
                {
                    "status": "failed",
                    "error": str(e),
                },
            )
            try:
                runtime = await self._detect_container_runtime()
                current = await self._get_job(job_id)
                current_ide = (
                    self._parse_context(current).get("ide_session", {})
                    if current
                    else {}
                )
                await self._delete_ide_container(
                    job_id,
                    container_name,
                    "container",
                    expected_container_id=current_ide.get("container_id"),
                )
            except Exception:
                pass
            return False

    async def _restore_snapshot_container(
        self,
        job_id: str,
        job: dict,
        *,
        restore_operation_id: str | None = None,
        restore_context: dict[str, Any] | None = None,
        restored: tuple[str, str] | None = None,
        restore_claim: tuple[str, dict[str, Any]] | None = None,
        settle_restore_work: bool = True,
    ) -> bool:
        """Restore an IDE session via in-cluster pod from an in-cluster snapshot."""
        pod_name = f"ide-{job_id[:12]}"

        if not self._container_provisioner or not getattr(
            self._container_provisioner, "is_available", True
        ):
            return False

        if restored is None:
            restored = await self._create_or_resume_k8s_ide(
                job_id,
                operation_id=restore_operation_id,
            )
        if restored is None:
            return False
        runtime, pod_ip = restored
        owns_claim = restore_claim is None
        if restore_claim is None:
            restore_claim = await self._claim_ide_restore_work(
                job_id,
                runtime_incarnation=runtime,
            )
        if restore_claim is None:
            return False
        claimant, restore_work = restore_claim
        restore_work_finished = False
        effects_ok = False
        try:
            try:
                async with self._ide_restore_heartbeat(
                    job_id,
                    restore_work=restore_work,
                    claimant=claimant,
                ):
                    attestation = await self._attest_claimed_ide_restore_target(
                        job_id,
                        runtime_incarnation=runtime,
                        restore_work=restore_work,
                        claimant=claimant,
                    )
                    pod_ip = attestation.pod_ip
                    host_fingerprint = attestation.ssh_host_key_fingerprint

                    async def mutation_authority() -> WorkspaceRuntimeAttestation:
                        return await self._attest_claimed_ide_restore_target(
                            job_id,
                            runtime_incarnation=runtime,
                            restore_work=restore_work,
                            claimant=claimant,
                        )

                    if not await self._set_session_context_if_runtime(
                        job_id,
                        {
                            **(restore_context or {}),
                            "status": "restoring",
                            "error": None,
                            "container_name": pod_name,
                            "restore_type": "k8s_container",
                        },
                        expected_runtime_incarnation=runtime,
                    ):
                        return False

                    extracted = await self._extract_snapshot_to_k8s_pod(
                        job_id,
                        pod_ip,
                        attestation.port,
                        expected_runtime_incarnation=runtime,
                        expected_host_key_fingerprint=(host_fingerprint),
                        mutation_authority=mutation_authority,
                    )
                    if extracted:
                        repaired = await self._repair_git_after_snapshot(
                            job_id,
                            job,
                            pod_ip,
                            attestation.port,
                            backend="sandbox",
                            expected_host_key_fingerprint=(host_fingerprint),
                            mutation_authority=mutation_authority,
                        )
                        if job.get("repo_name") and not repaired:
                            logger.warning(
                                "Scoped Git repair failed for IDE session job %s",
                                job_id,
                            )
                        else:
                            await self._seed_ide_profile_for_user(
                                job_id,
                                job,
                                pod_ip,
                                attestation.port,
                                expected_host_key_fingerprint=(host_fingerprint),
                                mutation_authority=mutation_authority,
                            )

                            # code-server should already be running from the
                            # workspace entrypoint. Keep its bounded health
                            # probe under the renewable exact-B lease.
                            ready = await self._wait_for_code_server(
                                f"http://{pod_ip}:38080", timeout=15
                            )
                            if not ready:
                                logger.warning(
                                    "code-server not responding on IDE pod %s — "
                                    "setting active anyway",
                                    pod_name,
                                )
                            post_attestation = await mutation_authority()
                            effects_ok = post_attestation == attestation and (
                                await self._container_provisioner.ide_pod_live(
                                    job_id,
                                    expected_runtime_incarnation=runtime,
                                )
                                is True
                            )
            except (RestoreWorkLeaseLost, WorkspaceRuntimeAuthorityError):
                logger.warning("IDE restore-work authority changed for job %s", job_id)
                return False

            if not settle_restore_work:
                return effects_ok
            if not effects_ok:
                return False
            if not await self._complete_ide_restore_work(
                job_id,
                restore_work=restore_work,
                claimant=claimant,
                success=True,
            ):
                return False
            restore_work_finished = True

            logger.info(
                "IDE session active (K8s container snapshot restore) for job %s: %s",
                job_id,
                _build_code_server_url(job_id),
            )
            return True
        finally:
            if owns_claim and not restore_work_finished:
                await self._release_ide_restore_work(
                    job_id,
                    restore_work=restore_work,
                    claimant=claimant,
                )

    async def _extract_snapshot_to_k8s_pod(
        self,
        job_id: str,
        pod_ip: str,
        ssh_port: int = 30022,
        *,
        expected_runtime_incarnation: str | None = None,
        expected_host_key_fingerprint: str | None = None,
        mutation_authority: Callable[[], Awaitable[WorkspaceRuntimeAttestation]]
        | None = None,
    ) -> bool:
        """Download S3 snapshot and extract into the IDE pod via SSH.

        False, and the caller may open the IDE from Git: the archive is missing or
        broken, or could not be unpacked. A store that is away raises
        :class:`SnapshotStoreUnreachable`: its files are still there.
        """
        from orchestrator.services.snapshot_service import (
            SnapshotStoreUnreachable,
            downloaded_archive_file,
        )

        async def fail(error: str) -> None:
            updates = {"status": "failed", "error": error}
            if expected_runtime_incarnation is None:
                await self._set_session_context(job_id, updates)
            else:
                await self._set_session_context_if_runtime(
                    job_id,
                    updates,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                )

        if not self._snapshot_service:
            await fail("Snapshot service not available")
            return False

        if not getattr(self._snapshot_service, "is_available", True):
            if store_is_configured(self._snapshot_service):
                await fail(IDE_STORE_AWAY_ERROR)
                raise SnapshotStoreUnreachable(IDE_STORE_AWAY_ERROR)
            await fail("Snapshot service is unavailable")
            return False

        with downloaded_archive_file(prefix=f"restore_{job_id[:8]}_") as tar_path:
            try:
                ok = await self._snapshot_service.download_snapshot(
                    job_id, tar_path, raise_unreachable=True
                )
                if not ok:
                    # False also stands for a read that the store refused, as while
                    # it starts. The manifest's read tells: it raises then.
                    await self._snapshot_service.get_manifest(
                        job_id, raise_unreachable=True
                    )
            except Exception as exc:
                await fail(IDE_STORE_AWAY_ERROR)
                raise SnapshotStoreUnreachable(IDE_STORE_AWAY_ERROR) from exc
            if not ok:
                error_msg = "Failed to download snapshot"
                logger.warning(
                    "Failed to download snapshot for job %s",
                    job_id,
                )
                await fail(error_msg)
                return False

            # Snapshot download is local. Re-attest and re-lock immediately
            # before the first archive byte can leave for a mutable Pod IP.
            if mutation_authority is not None:
                attestation = await mutation_authority()
                pod_ip = attestation.pod_ip
                ssh_port = attestation.port
                expected_host_key_fingerprint = attestation.ssh_host_key_fingerprint

            key_path = resolve_ssh_key_path()
            if not key_path:
                logger.warning(
                    "No SSH key available for snapshot extraction for job %s",
                    job_id,
                )
            rc, stderr = await stream_extract_snapshot(
                pod_ip,
                ssh_port,
                tar_path,
                key_path=key_path,
                remote_cmd=EXTRACT_HOME_REMOTE_CMD,
                expected_host_key_fingerprint=expected_host_key_fingerprint,
            )
            if rc != 0:
                # tar exits 2 on any per-file error even when the payload
                # extracted fine (e.g. an unwritable stray path). Probe the
                # workspace before declaring failure — a populated workspace
                # beats a hard error for a browse tool.
                if await self._workspace_populated(
                    pod_ip,
                    ssh_port,
                    expected_host_key_fingerprint=(expected_host_key_fingerprint),
                ):
                    logger.warning(
                        "Snapshot extraction for job %s exited rc=%d but the "
                        "workspace is populated — continuing: %s",
                        job_id,
                        rc,
                        stderr.decode(errors="replace")[:300],
                    )
                    return True
                error_msg = (
                    f"Snapshot extraction failed for job {job_id} (rc={rc}): "
                    f"{stderr.decode(errors='replace')[:500]}"
                )
                logger.warning(error_msg)
                await fail(error_msg)
                return False

        return True

    async def _workspace_populated(
        self,
        ssh_host: str,
        ssh_port: int,
        *,
        expected_host_key_fingerprint: str | None = None,
    ) -> bool:
        """True when the pod's workspace directory exists and is non-empty."""
        import asyncio

        probe_cmd = 'test -n "$(ls -A /home/agent-host/workspace 2>/dev/null)"'
        try:
            if expected_host_key_fingerprint is None:
                return False
            async with pinned_agent_ssh_command(
                ssh_host,
                ssh_port,
                probe_cmd,
                expected_host_key_fingerprint=expected_host_key_fingerprint,
            ) as command:
                proc = await create_owned_subprocess_exec(
                    *command,
                    stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL,
                )
                return (await wait_bounded(proc, timeout=20)) == 0
        except Exception:
            return False

    async def _repair_git_after_snapshot(
        self,
        job_id: str,
        job: dict,
        ssh_host: str,
        ssh_port: int,
        *,
        backend: str = "sandbox",
        expected_host_key_fingerprint: str | None = None,
        mutation_authority: Callable[[], Awaitable[WorkspaceRuntimeAttestation]]
        | None = None,
    ) -> bool:
        """Replace legacy origin authority and refetch after snapshot restore.

        A strict job-end snapshot keeps ``.git/objects``. A non-strict one
        leaves it out (snapshot_service's exclude list) but keeps the rest of
        ``.git``: every job-end snapshot taken before the job-end capture
        became strict, the one taken after a stop of the job's processes that
        did not finish, and the non-strict second try after a failed strict
        capture. Restored from such a snapshot, the workspace repo has
        config/refs/index but no objects, and the fetch repopulates them. The
        fetch runs after every Pod snapshot restore of a repo-backed IDE, also
        from a strict snapshot. This step is now an authorization boundary: a
        legacy snapshot can contain an administrator-bearing origin, so a
        repo-backed IDE may not become reachable unless that origin has been
        replaced by and proven through the scoped deploy-key transport.
        """
        repo_name = job.get("repo_name")
        if not repo_name:
            return True
        # DEPRECATED (2026-12-01, owner decision 3): restoring a workspace from
        # Git. The S3 snapshot is the primary way a workspace is saved and
        # restored; this path stays until Git restore is reviewed again. See
        # knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
        branch = job.get("branch_name") or "main"
        repaired = await self._install_and_sync_managed_repository_over_ssh(
            job_id,
            backend=backend,
            ssh_host=ssh_host,
            ssh_port=ssh_port,
            branch=branch,
            workspace_path="/home/agent-host/workspace",
            require_existing=True,
            expected_host_key_fingerprint=expected_host_key_fingerprint,
            mutation_authority=mutation_authority,
        )
        if not repaired:
            logger.info("Scoped Git repair failed for IDE session job %s", job_id)
        return repaired

    async def _seed_ide_profile_for_user(
        self,
        job_id: str,
        job: dict,
        ssh_host: str,
        ssh_port: int,
        *,
        expected_host_key_fingerprint: str | None = None,
        mutation_authority: Callable[[], Awaitable[WorkspaceRuntimeAttestation]]
        | None = None,
    ) -> None:
        """Seed IDE config and profile for restored IDE pods."""
        try:
            from orchestrator.services.ide_settings import seed_ide_config_for_user

            await seed_ide_config_for_user(
                self._db,
                job.get("user_id"),
                ssh_host,
                ssh_port,
                expected_host_key_fingerprint=(expected_host_key_fingerprint),
                mutation_authority=(
                    (lambda: self._ide_mutation_target_tuple(mutation_authority))
                    if mutation_authority is not None
                    else None
                ),
            )

            # Restore license/globalStorage + non-Open-VSX bytes into the IDE
            # workspace. Best-effort; no-ops when optional dependencies
            # are unavailable.
            user_id = job.get("user_id")
            if (
                user_id
                and self._snapshot_service
                and getattr(self._snapshot_service, "is_available", True)
            ):
                from orchestrator.services.ide_profile_store import IdeProfileStore
                from orchestrator.services.ide_settings import (
                    IdeSettingsStore,
                    seed_ide_profile,
                )

                settings_store = IdeSettingsStore(self._db)
                items = await settings_store.get_extensions(str(user_id))
                profile_pointers = await settings_store.get_profile_pointers(
                    str(user_id)
                )
                profile = IdeProfileStore(
                    self._snapshot_service._s3, self._snapshot_service._bucket
                )
                await seed_ide_profile(
                    user_id=str(user_id),
                    ssh_host=ssh_host,
                    ssh_port=ssh_port,
                    profile_store=profile,
                    ext_items=items,
                    profile_pointers=profile_pointers,
                    expected_host_key_fingerprint=(expected_host_key_fingerprint),
                    mutation_authority=(
                        (lambda: self._ide_mutation_target_tuple(mutation_authority))
                        if mutation_authority is not None
                        else None
                    ),
                )
        except Exception:
            logger.warning(
                "Failed to seed code-server config for IDE session %s",
                job_id,
                exc_info=True,
            )

    @staticmethod
    async def _ide_mutation_target_tuple(
        mutation_authority: Callable[[], Awaitable[WorkspaceRuntimeAttestation]],
    ) -> tuple[str, int, str]:
        attestation = await mutation_authority()
        return (
            attestation.pod_ip,
            attestation.port,
            attestation.ssh_host_key_fingerprint,
        )

    async def _wait_for_vm_ready(
        self, job_id: str, timeout: int = _VM_READY_TIMEOUT_SECONDS
    ) -> tuple[Optional[str], Optional[int]]:
        """Poll job context until VM is ready, return (ssh_host, ssh_port)."""
        import asyncio

        deadline = datetime.now(timezone.utc) + timedelta(seconds=timeout)
        while datetime.now(timezone.utc) < deadline:
            job = await self._get_job(job_id)
            if not job:
                return None, None

            ctx = self._parse_context(job)
            vm_ctx = ctx.get("vm", {})
            ssh_host = vm_ctx.get("ssh_host") or vm_ctx.get("pod_ip")
            if ssh_host and not orchestrator_can_reach(ssh_host):
                return None, None

            if vm_ctx.get("status") == "ready":
                ssh_port = vm_ctx.get("ssh_port") or 22
                if ssh_host:
                    return ssh_host, int(ssh_port)

            if vm_ctx.get("status") == "failed":
                return None, None

            await asyncio.sleep(3)

        return None, None

    async def _extract_snapshot_to_vm(
        self,
        job_id: str,
        ssh_host: str,
        ssh_port: int,
        *,
        expected_host_key_fingerprint: str | None = None,
        mutation_authority: Callable[[], Awaitable[WorkspaceRuntimeAttestation]]
        | None = None,
    ) -> bool:
        """Download snapshot from S3 and extract into the VM via SSH.

        Mirrors workspace_suspension.py:_extract_snapshot (lines 506-562).

        Returns:
            True when the snapshot was downloaded AND unpacked cleanly; False
            when there is no snapshot service, the download failed, or tar
            exited non-zero. Callers MUST NOT report the workspace restored
            on False — this used to return None on every path, so a failed
            restore still reported success and the agent resumed on an empty
            or half-populated tree.
        """
        from orchestrator.services.snapshot_service import downloaded_archive_file

        if not self._snapshot_service:
            return False
        if expected_host_key_fingerprint is None or mutation_authority is None:
            logger.warning(
                "VM snapshot extraction refused without exact runtime authority "
                "for job %s",
                job_id,
            )
            return False
        try:
            initial = await mutation_authority()
        except Exception:
            return False
        if (
            initial.host != ssh_host
            or initial.port != ssh_port
            or initial.ssh_host_key_fingerprint != expected_host_key_fingerprint
        ):
            return False

        with downloaded_archive_file(prefix=f"restore_{job_id[:8]}_") as tar_path:
            # Download from S3
            ok = await self._snapshot_service.download_snapshot(job_id, tar_path)
            if not ok:
                logger.warning("Failed to download snapshot for job %s", job_id)
                return False

            # Extract into VM via SSH
            key_path = resolve_ssh_key_path()
            if not key_path:
                logger.warning(
                    "No SSH key available for snapshot extraction (job %s)",
                    job_id,
                )
            try:
                current = await mutation_authority()
            except Exception:
                return False
            if current != initial:
                return False
            rc, stderr = await stream_extract_snapshot(
                ssh_host,
                ssh_port,
                tar_path,
                key_path=key_path,
                expected_host_key_fingerprint=expected_host_key_fingerprint,
            )

            if rc != 0:
                logger.warning(
                    "Snapshot extraction had errors for job %s (rc=%d): %s",
                    job_id,
                    rc,
                    stderr.decode(errors="replace")[:500],
                )
                return False

            try:
                return await mutation_authority() == initial
            except Exception:
                return False

    async def _delete_ide_vm(self, job_id: str, vm_name: str) -> bool:
        """Delete an IDE session VM."""
        if self._vm_provisioner and self._vm_provisioner.lifecycle_available:
            try:
                identity = await self._vm_provisioner.capture_vm_teardown_identity(
                    job_id, entity_type="job"
                )
                configured = store_is_configured(self._snapshot_service)
                if configured:
                    await save_is_there(
                        self._workspace_recovery_store.db,
                        self._snapshot_service,
                        job_id=job_id,
                        generation=identity.provision_generation,
                    )
                permit = await acquire_vm_cleanup_permit(
                    self._workspace_recovery_store,
                    owner_kind="job",
                    owner_id=job_id,
                    identity=identity,
                    source="ide_session_vm_delete",
                    purge_disk=True,
                    purges_job_disk=True,
                    store_configured=configured,
                )
                if not permit.allowed:
                    return False
                disposition = completed_cleanup_outcome(permit)
                if disposition is None:
                    outcome = await self._vm_provisioner.release_vm_captured(
                        job_id,
                        identity,
                        entity_type="job",
                        purge_disk=True,
                        capture_snapshot=False,
                        **vm_cleanup_kwargs(permit),
                    )
                    disposition = outcome.disposition
                    if disposition in {"completed", "identity_superseded"}:
                        await complete_vm_cleanup_permit(
                            self._workspace_recovery_store,
                            permit,
                            outcome=disposition,
                            provisioner=self._vm_provisioner,
                        )
                elif disposition == "completed":
                    await complete_vm_cleanup_permit(
                        self._workspace_recovery_store,
                        permit,
                        outcome=disposition,
                        provisioner=self._vm_provisioner,
                    )
                return disposition == "completed"
            except Exception:
                logger.exception("IDE VM cleanup authority failed for job %s", job_id)
                return False
        return False

    async def _delete_ide_container(
        self,
        job_id: str,
        container_name: str,
        restore_type: str = "container",
        *,
        expected_container_id: str | None = None,
        expected_runtime_incarnation: str | None = None,
    ) -> bool:
        """Stop and remove an IDE session container (K8s pod or local container)."""
        if restore_type == "k8s_container":
            if self._container_provisioner:
                return bool(
                    await self._container_provisioner.delete_ide_pod(
                        job_id,
                        expected_runtime_incarnation=expected_runtime_incarnation,
                    )
                )
            return False

        # Local dev path (podman/docker)
        try:
            runtime = await self._detect_container_runtime()
            if (
                expected_container_id is None
                or re.fullmatch(r"[0-9a-f]{64}", expected_container_id) is None
            ):
                return False
            observed = await self._inspect_container_id(runtime, container_name)
            if observed is not None and observed != expected_container_id:
                return False
            if self._db is None:
                return False
            already_retired = bool(
                await self._db.managed_repository_workspace_process_zero_is_current(
                    job_id,
                    owner_kind="job",
                    scope="ide_local",
                    provisioner="docker",
                    runtime_incarnation=expected_container_id,
                )
            )
            if observed is None:
                if not already_retired:
                    return False
                return await self._remove_container(
                    runtime,
                    container_name,
                    expected_container_id=expected_container_id,
                )
            if (
                not already_retired
                and not await self._db.claim_managed_repository_workspace_retirement(
                    job_id,
                    owner_kind="job",
                    scope="ide_local",
                    provisioner="docker",
                    runtime_incarnation=expected_container_id,
                )
            ):
                return False
            retire = (
                managed_repository_agent_retirement_command(
                    home_path="/home/coder",
                    authority_ids=None,
                    remove_configs=True,
                )
                + "; "
                + managed_repository_agent_zero_command(home_path="/home/coder")
            )
            process = await create_owned_subprocess_exec(
                runtime,
                "exec",
                expected_container_id,
                "sh",
                "-c",
                retire,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            if await wait_bounded(process, timeout=120) != 0:
                return False
            observed_after = await self._inspect_container_id(runtime, container_name)
            if observed_after is not None and observed_after != expected_container_id:
                return False
            if not await self._db.record_managed_repository_workspace_process_zero(
                job_id,
                owner_kind="job",
                scope="ide_local",
                provisioner="docker",
                runtime_incarnation=expected_container_id,
            ):
                return False
            return await self._remove_container(
                runtime,
                container_name,
                expected_container_id=expected_container_id,
            )
        except Exception as e:
            logger.warning("Failed to remove IDE container %s: %s", container_name, e)
            return False

    async def _delete_k8s_ide_container_with_outcome(
        self,
        job_id: str,
        *,
        expected_runtime_incarnation: str | None,
    ) -> Any:
        """Return the provisioner's explicit immutable-runtime outcome."""

        if self._container_provisioner is None:
            from orchestrator.services.container_provisioner import (
                RuntimeDeletionOutcome,
            )

            return RuntimeDeletionOutcome("refused")
        return await self._container_provisioner.delete_ide_pod_with_outcome(
            job_id,
            expected_runtime_incarnation=expected_runtime_incarnation,
        )

    # =========================================================================
    # Snapshot restore for job resume
    # =========================================================================

    async def restore_snapshot_for_resume(
        self, job_id: str, ssh_host: str, ssh_port: int
    ) -> bool:
        """Refuse the legacy pre-claim VM resume snapshot path."""
        if not self._snapshot_service or not self._snapshot_service.is_available:
            return False

        # Public resume has not yet acquired the job/agent/execution lease when
        # this legacy hook runs, so it cannot own a durable VM restore
        # operation.  Refuse before S3 download or SSH; the authoritative
        # dispatch/resume path must perform restoration under a future exact
        # generation receipt instead of trusting caller-provided coordinates.
        logger.warning(
            "VM resume snapshot extraction refused without durable resume "
            "authority for job %s",
            job_id,
        )
        return False

    # =========================================================================
    # Helpers
    # =========================================================================

    async def _get_job(self, job_id: str) -> Optional[dict]:
        """Fetch job from DB."""
        if not self._db:
            return None
        return await self._db.get_job(job_id)

    @staticmethod
    def _parse_context(job: dict) -> dict:
        """Parse job context, handling both dict and JSON string."""
        ctx = job.get("context") or {}
        if isinstance(ctx, str):
            try:
                ctx = json.loads(ctx)
            except json.JSONDecodeError:
                ctx = {}
        return ctx

    async def _set_session_context(self, job_id: str, updates: dict) -> None:
        """Atomically merge updates into context.ide_session."""
        if not self._db:
            return
        try:
            await self._db.merge_ide_session_context(job_id, updates)
        except Exception:
            logger.exception("Failed to update IDE session context for job %s", job_id)

    async def _set_session_context_if_runtime(
        self,
        job_id: str,
        updates: dict,
        *,
        expected_runtime_incarnation: str | None,
    ) -> bool:
        """Merge lifecycle state only while the captured Pod UID is current.

        The class-level lookup is intentional: permissive mocks must not
        fabricate a production authority seam dynamically. Missing or invalid
        immutable runtime identity fails closed.
        """

        if self._db is None or not isinstance(expected_runtime_incarnation, str):
            return False
        try:
            if str(UUID(expected_runtime_incarnation)) != expected_runtime_incarnation:
                return False
        except (TypeError, ValueError):
            return False

        merge_if_current = getattr(
            type(self._db),
            "merge_ide_session_context_if_runtime",
            None,
        )
        if not callable(merge_if_current):
            return False
        try:
            return bool(
                await merge_if_current(
                    self._db,
                    job_id,
                    updates,
                    expected_runtime_incarnation=expected_runtime_incarnation,
                )
            )
        except Exception:
            logger.exception(
                "Failed to update exact IDE runtime context for job %s",
                job_id,
            )
            return False

    @staticmethod
    def _compute_expiry(session_ctx: dict) -> Optional[str]:
        """Compute when the session will expire."""
        started_at = session_ctx.get("started_at")
        max_lifetime = session_ctx.get("max_lifetime_minutes", 240)
        if started_at:
            start = datetime.fromisoformat(started_at)
            expiry = start + timedelta(minutes=max_lifetime)
            return expiry.isoformat()
        return None

    # =========================================================================
    # Container helpers (Gitea fallback)
    # =========================================================================

    @staticmethod
    async def _detect_container_runtime() -> str:
        """Detect available container runtime (podman or docker)."""
        import shutil

        for runtime in ("podman", "docker"):
            if shutil.which(runtime):
                return runtime

        raise RuntimeError("No container runtime found (podman or docker)")

    @staticmethod
    async def _find_free_port() -> int:
        """Find a free TCP port on localhost."""
        import socket

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(("", 0))
            return s.getsockname()[1]

    @staticmethod
    async def _wait_for_code_server(url: str, timeout: int = 30) -> bool:
        """Poll code-server URL until it responds."""
        import asyncio
        import httpx

        deadline = datetime.now(timezone.utc) + timedelta(seconds=timeout)
        async with httpx.AsyncClient(timeout=5.0) as client:
            while datetime.now(timezone.utc) < deadline:
                try:
                    resp = await client.get(url)
                    if resp.status_code < 500:
                        return True
                except (
                    httpx.ConnectError,
                    httpx.ReadTimeout,
                    httpx.RemoteProtocolError,
                ):
                    pass
                await asyncio.sleep(1)
        return False

    @staticmethod
    async def _inspect_container_id(
        runtime: str,
        container_name: str,
    ) -> str | None:
        """Resolve a mutable local-container name only as an ID assertion."""

        process = await create_owned_subprocess_exec(
            runtime,
            "inspect",
            "--format",
            "{{.Id}}",
            container_name,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout, _ = await communicate_bounded(
            process,
            timeout=30,
            stdout_limit=4096,
            stderr_limit=64 * 1024,
        )
        if process.returncode != 0:
            return None
        observed = stdout.decode(errors="replace").strip()
        return observed if re.fullmatch(r"[0-9a-f]{64}", observed) else None

    @staticmethod
    async def _remove_container(
        runtime: str,
        container_name: str,
        *,
        expected_container_id: str | None = None,
    ) -> bool:
        """Remove only the exact captured local IDE container identity."""
        import asyncio

        if (
            expected_container_id is None
            or re.fullmatch(r"[0-9a-f]{64}", expected_container_id) is None
        ):
            return False
        # Resolve the mutable name only as a consistency assertion. Destruction
        # below targets the immutable full ID so a same-name replacement is
        # never inherited after a lost response.
        observed = await IdeSessionService._inspect_container_id(
            runtime, container_name
        )
        if observed is not None and observed != expected_container_id:
            return False

        proc = await create_owned_subprocess_exec(
            runtime,
            "rm",
            "-f",
            expected_container_id,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await wait_bounded(proc, timeout=60)
        probe = await create_owned_subprocess_exec(
            runtime,
            "ps",
            "-a",
            "--no-trunc",
            "--format",
            "{{.ID}}",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _ = await communicate_bounded(
            probe,
            timeout=30,
            stdout_limit=1024 * 1024,
            stderr_limit=64 * 1024,
        )
        if probe.returncode != 0:
            return False
        return expected_container_id not in stdout.decode(errors="replace").splitlines()


# Module-level singleton
ide_session_service = IdeSessionService()


async def ide_session_ttl_sweeper(
    shutdown_event: asyncio.Event, *, ide_sessions: IdeSessionService
) -> None:
    """Background task that expires IDE sessions past their TTL.

    Runs every 60 seconds. Checks active/idle sessions for:
    - Max lifetime exceeded (default: 4 hours)
    - Idle timeout exceeded (default: 30 minutes, only for 'idle' status)
    """
    logger.info("IDE session TTL sweeper started")
    while not shutdown_event.is_set():
        try:
            continued = await ide_sessions.reconcile_pending_ide_restore_attempts(
                limit=25
            )
            if continued:
                logger.info("IDE restore maintenance continued %d attempts", continued)
        except Exception:
            logger.exception("Error continuing pending IDE restore attempts")
        try:
            expired = await ide_sessions.check_ttl_all()
            if expired:
                logger.info("IDE session sweeper: expired %d sessions", expired)
        except Exception as e:
            logger.error("Error in IDE session TTL sweeper: %s", e)

        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=60.0)
            break
        except asyncio.TimeoutError:
            pass

    logger.info("IDE session TTL sweeper stopped")
