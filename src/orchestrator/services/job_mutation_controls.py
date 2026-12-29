"""Application-owned job control and retirement operations.

Authentication belongs to HTTP/caller adapters.  This owner accepts already
authorized job rows and shares the application's single completion-control
boundary, mutation targeting service, dispatch trigger, and lifecycle owners.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Protocol
from uuid import UUID

import asyncpg
from fastapi import HTTPException
from typing_extensions import NotRequired, TypedDict

from shared.operator_pause_hold import operator_pause_hold_present
from shared.pinned_vm_creation_retirement import vm_was_only_wanted
from orchestrator.database.postgres import (
    JobCheckpointPruneBlocked,
    JobCheckpointPruneNotReady,
    JobVMAuditNotReady,
)
from orchestrator.security.access import user_may_delete_job
from orchestrator.services.container_provisioner import (
    WorkspaceRuntimeAuthorityError,
    WorkspaceStillRuns,
)
from orchestrator.services.manifest_runtime_ownership import (
    require_srw_runtime,
    uses_srw_runtime,
)
from orchestrator.services.gitea import GIT_IS_AWAY, GIT_REFUSES
from orchestrator.services.job_delete_check import JobDeleteRefused, editor_is_open
from orchestrator.services.job_mutation_target import PinnedJobMutationTarget
from orchestrator.services.job_vm_final_save import JobVMCleanupStuck, JobVMSaveDue
from orchestrator.services.vm_idle_lifecycle import (
    JobVMStillStopping,
    retained_terminal_rootdisk,
)
from orchestrator.services.vm_provisioner import VMTeardownUnproven
from orchestrator.services.vm_provisioning_cleanup import DISK_STAYS_KEY
from orchestrator.services.vm_thread_legacy_absence import (
    VM_TAKES_DISK_ALONG_MESSAGE,
    FailedVMNotSettled,
)
from orchestrator.services.vm_workspace_policy import vm_needs_release
from orchestrator.services.completion_teardown_replay import (
    CancelledContainerCompletionReplay,
)

TERMINAL_VM_CLEANUP_TIMEOUT_SECONDS = 900
#: The first pause of a clean-up that only a person can free. It doubles, up to an hour.
STUCK_VM_CLEANUP_PAUSE_SECONDS = 60
#: How long an agent has to answer a Cancel. It ends its work itself after 120 s.
AGENT_STOP_SECONDS = 130
HARNESS_PAUSE_UNSUPPORTED_DETAIL = (
    "This job's harness does not support pause; cancel it instead."
)


def _harness_lacks_pause(capabilities: Mapping[str, Any]) -> bool:
    """Whether a pod's ``/ready`` says its harness has no ``/job/pause``.

    SRW's agent declares ``pause: true``. A pod that declares ``jobs`` speaks
    the harness capability vocabulary, so leaving ``pause`` out means it has
    no such route (it answers 404). A pod that declares neither key is SRW's
    agent of the previous release, which always had the route.
    """
    if "pause" in capabilities:
        return capabilities["pause"] is not True
    return "jobs" in capabilities


def _incomplete_retirement_detail(exc: Exception) -> str:
    """Delete's 503 text, with the reason when the workspace itself refused."""
    detail = "Workspace authority retirement is incomplete"
    if isinstance(exc, WorkspaceRuntimeAuthorityError):
        return f"{detail}: {exc}"
    return detail


_TEARDOWN_TERMINAL_STATUSES = frozenset({"completed", "failed", "cancelled"})

# The row-delete guard of migration 0198 names these when a job's Kubernetes
# workspace was not released for good (prevent_workspace_owner_delete_before_
# cleanup). Delete asks the same question before it deletes anything.
_KEPT_WORKSPACE_DELETE_CONSTRAINTS = frozenset(
    {
        "managed_repository_terminal_workspace_cleanup_required_before_owner_delete",
        "managed_repository_legacy_workspace_cleanup_required_before_owner_delete",
    }
)
_KEPT_WORKSPACE_DELETE_MESSAGE = (
    "This job still keeps its workspace. Cancel the job first; it can be "
    "deleted once its workspace is released, about a minute later."
)
# The same guard names this while a teardown, or the history of a Pod the
# job let go before it ended, has not settled. Delete answers 503 for it.
_RELEASING_WORKSPACE_DELETE_CONSTRAINT = (
    "managed_repository_workspace_cleanup_required_before_owner_delete"
)
_RELEASING_WORKSPACE_DELETE_MESSAGE = (
    "The job's workspace is still being released. "
    "Try deleting the job again in a minute."
)
_RUNNING_WORKSPACE_DELETE_MESSAGE = (
    "A process in the job's workspace has not ended yet. Try deleting the job again "
    "in a few minutes. If it stays like this for more than half an hour, an "
    "administrator has to check the workspace."
)
_CHANGED_VOLUME_DELETE_MESSAGE = (
    "This job cannot be deleted yet: {why}. An administrator has to correct or "
    "delete that claim."
)
_GIT_KEEPS_THE_REPOSITORY = {
    GIT_IS_AWAY: (
        503,
        "job_git_unreachable",
        "Git can't be reached right now, so nothing of this job was deleted. Try again "
        "in a moment.",
    ),
    GIT_REFUSES: (
        409,
        "job_git_needs_admin",
        "Nothing of this job was deleted: SRW can't delete its Git repository. An "
        "administrator has to correct that first; the log of the server names the "
        "reason. Then delete the job again.",
    ),
}
# What a Delete says as it is, also from its workspace step.
_THIS_DELETE_STOPS = (JobCheckpointPruneNotReady, JobDeleteRefused, JobVMAuditNotReady)
# The guest of the job's VM does not answer. The VM is stopped from outside,
# which goes on in the background too, or somebody must do something first.
_VM_STOP_UNPROVEN_MESSAGE = (
    "The job's VM does not answer, so it is being stopped from outside and its disk "
    "is deleted. Delete the job again in about {wait} to finish."
)
# Its VM could not be made. The wait is that of ``vm_thread_legacy_absence``.
_VM_NEVER_MADE_MESSAGE = (
    "The job's VM could not be created. It is being checked that nothing of it is "
    "left. Delete the job again in about 3 minutes to finish."
)
_VM_STOP_NODE_UNREAD_MESSAGE = (
    "The job's VM was stopped from outside, but it could not be checked whether its "
    "node {node} is still there, so its stop is not proven yet. Delete the job again "
    "in a few minutes. If this stays, the log of the VM controller names the reason."
)
_VM_STOP_NEEDS_HELP_MESSAGES = {
    "start": (
        "The job's VM is switched off, and it is not known on which node it ran, so "
        "its stop cannot be proven. An operator has to start it once: virtctl start "
        "agent-vm-{job_id}. As soon as the VM answers, it is stopped and its disk is "
        "deleted. Then delete the job again."
    ),
    "node": (
        "The job's VM was stopped from outside, but its node {node} does not confirm "
        "it, so the stop cannot be proven. Delete the job again when the node is back. "
        "If it never comes back, an operator has to remove it from the cluster: "
        "kubectl delete node {node}. The job can be deleted some minutes after that."
    ),
    "node_back": (
        "The job's VM was stopped from outside, but its node {node} does not confirm "
        "it, so the stop cannot be proven. Delete the job again when the node is back."
    ),
    "settle": (
        "The job's VM is gone, but it is not known on which node it ran, so its stop "
        "cannot be proven and the job cannot be deleted. An operator has to settle "
        "this first."
    ),
}


def _workspace_not_released(job_id: str, exc: Exception) -> HTTPException:
    """The answer of a Delete that could not release the job's workspace."""
    if isinstance(exc, FailedVMNotSettled) and exc.held:
        return HTTPException(
            status_code=409,
            detail={
                "code": "vm_stop_needs_help",
                "message": VM_TAKES_DISK_ALONG_MESSAGE,
            },
        )
    if isinstance(exc, FailedVMNotSettled):
        return HTTPException(
            status_code=503,
            detail={"code": "vm_stop_unproven", "message": _VM_NEVER_MADE_MESSAGE},
        )
    if isinstance(exc, VMTeardownUnproven) and exc.by_hand == "node_unread":
        return HTTPException(
            status_code=503,
            detail={
                "code": "vm_stop_unproven",
                "message": _VM_STOP_NODE_UNREAD_MESSAGE.format(node=exc.node),
            },
        )
    if isinstance(exc, VMTeardownUnproven) and exc.by_hand is not None:
        message = _VM_STOP_NEEDS_HELP_MESSAGES[exc.by_hand].format(
            job_id=job_id, node=exc.node
        )
        return HTTPException(
            status_code=409, detail={"code": "vm_stop_needs_help", "message": message}
        )
    if isinstance(exc, VMTeardownUnproven) and exc.wait_s is not None:
        minutes = max(1, -(-exc.wait_s // 60))
        wait = "1 minute" if minutes == 1 else f"{minutes} minutes"
        return HTTPException(
            status_code=503,
            detail={
                "code": "vm_stop_unproven",
                "message": _VM_STOP_UNPROVEN_MESSAGE.format(wait=wait),
            },
        )
    if isinstance(exc, WorkspaceStillRuns):
        return HTTPException(
            status_code=503,
            detail={
                "code": "job_workspace_still_running",
                "message": _RUNNING_WORKSPACE_DELETE_MESSAGE,
            },
        )
    return HTTPException(status_code=503, detail=_incomplete_retirement_detail(exc))


def _container_workspace_context(job: Mapping[str, Any]) -> dict[str, Any]:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, TypeError):
            return {}
    workspace = (
        context.get("workspace_container") if isinstance(context, dict) else None
    )
    return workspace if isinstance(workspace, dict) else {}


class JobCancelResponse(TypedDict):
    status: str
    cleanup_pending: NotRequired[bool]


def _terminal_vm_needs_release(job: dict[str, Any]) -> bool:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return False
    if (
        isinstance(context, dict)
        and job.get("parent_job_id")
        and context.get("inherits_parent_workspace") is True
    ):
        return False
    return bool(
        isinstance(context, dict)
        and vm_needs_release(
            context.get("vm") if isinstance(context.get("vm"), dict) else None
        )
    )


def _terminal_vm_cleanup_marked(job: dict[str, Any]) -> bool:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return False
    return bool(
        isinstance(context, dict)
        and isinstance(context.get("vm"), dict)
        and context["vm"]
        and not (
            job.get("parent_job_id")
            and context.get("inherits_parent_workspace") is True
        )
        and (
            context.get("_stateless_cancel_cleanup_pending") is True
            or isinstance(context.get("_job_terminal_vm_cleanup"), dict)
        )
    )


class CompletionControlPort(Protocol):
    async def claim_pause(
        self,
        job_id: str,
        *,
        source: str,
        expected_agent_id: str | None,
        operator_hold: bool = False,
        paused_by: str | None = None,
    ) -> Any: ...

    async def abort(self, claim: Any) -> None: ...

    def active_claim(self, job: dict[str, Any] | None) -> Any: ...

    def claim_detail(self, job: dict[str, Any] | None) -> Any: ...

    def dispatch_guard_kwargs(self) -> dict[str, Any]: ...


@dataclass(frozen=True, slots=True)
class JobControlDependencies:
    """Explicit application ports used by destructive job controls."""

    store: Any
    logger: logging.Logger
    completion_commands_enabled: Callable[[], bool]
    completion_control: CompletionControlPort
    manifest_cancel: Callable[[str], Awaitable[bool]]
    prepare_pinned_mutation_target: Callable[..., Awaitable[Any | None]]
    archive_and_cleanup_workspace: Callable[..., Awaitable[None]]
    http_client_factory: Callable[..., Any]
    handle_scholar_completion: Callable[[dict[str, Any]], Awaitable[None]]
    maybe_wake_session: Callable[[str, str], Awaitable[None]]
    kick_session_wake_drain: Callable[[], None]
    trigger_dispatch: Callable[[], None]
    resolve_job_notifications: Callable[..., Awaitable[None]]
    snapshot_service: Any
    gitea_client: Any
    revoke_and_delete_managed_repository: Callable[..., Awaitable[bool]]
    vector_db: Any
    replay_completion_workspace_teardown: (
        Callable[[CancelledContainerCompletionReplay], Awaitable[bool]] | None
    ) = None
    reclaim_job_workspace_history: Callable[[str], Awaitable[bool]] | None = None
    #: ``ContainerProvisioner.reclaim_kept_job_volume`` without a save: False
    #: while the volume that an ended Job kept is still there.
    reclaim_kept_job_volume: Callable[[str], Awaitable[bool]] | None = None
    #: ``vm_thread_legacy_absence.job_without_failed_vm``. A creation that failed
    #: can still hold the Job's disk, and then no checkpoint is pruned.
    job_without_failed_vm: (
        Callable[[Mapping[str, Any]], Awaitable[Mapping[str, Any] | None]] | None
    ) = None
    #: ``job_vm_without_charge.JobVMWithoutCharge``
    job_vm_without_charge: Any = None
    #: Ends the job's running talks and writes their cost, before a Delete
    #: takes the talks away with the job (services/live/retire.py).
    end_live_talks: Callable[[str], Awaitable[None]] | None = None


class JobControlOperations:
    """Own cancel, pause, release, and permanent job deletion policy."""

    # How long a Delete waits for an in-flight completion teardown to settle
    # the workspace: the teardown's own Pod-absence wait (45 s) plus margin.
    delete_teardown_wait_seconds: float = 60.0
    delete_teardown_poll_seconds: float = 2.0

    def __init__(self, dependencies: JobControlDependencies) -> None:
        self.dependencies = dependencies
        self._terminal_vm_cleanup_cursor: str | None = None
        # Jobs whose VM is being stopped from outside: each is warned of once.
        self._waiting_vm_cleanups: set[str] = set()
        # Jobs whose clean-up is stuck: the tries so far, and when the next is due.
        self._stuck_vm_cleanups: dict[str, tuple[int, float]] = {}
        # The agents that still work in the VM of an ended Job, each with its
        # cancelled Job: since when, or when it was last told again.
        self._agents_told: dict[tuple[str, str], float] = {}

    @property
    def commands_enabled(self) -> bool:
        return self.dependencies.completion_commands_enabled()

    async def reconcile_terminal_vm_cleanups(self, *, limit: int = 4) -> int:
        """Replay terminal Job teardown from the durable row after caller loss.

        The existing stateless cleanup marker and advisory lock own worker
        quiescence. Other terminal jobs use that same per-Job session lock to
        keep snapshot and exact admission replay single-flight across replicas.
        """
        d = self.dependencies
        await self._tell_agents_again()
        now = time.monotonic()
        # They do not take the places of those that can be freed.
        paused = [job for job, (_, due) in self._stuck_vm_cleanups.items() if due > now]
        but = {"without": paused} if paused else {}
        candidates = await d.store.list_terminal_vm_cleanup_jobs(
            limit=limit,
            after_id=self._terminal_vm_cleanup_cursor,
            **but,
        )
        if not candidates and self._terminal_vm_cleanup_cursor is not None:
            self._terminal_vm_cleanup_cursor = None
            candidates = await d.store.list_terminal_vm_cleanup_jobs(
                limit=limit,
                after_id=None,
                **but,
            )
        if not candidates:
            return 0
        self._terminal_vm_cleanup_cursor = str(candidates[-1]["id"])
        # Distinct rows have distinct per-Job locks. A slow snapshot must not
        # delay another candidate in this bounded batch.
        return sum(
            await asyncio.gather(
                *(
                    self._reconcile_terminal_vm_cleanup_bounded(candidate)
                    for candidate in candidates
                )
            )
        )

    async def _reconcile_terminal_vm_cleanup_bounded(
        self,
        candidate: dict[str, Any],
    ) -> int:
        try:
            return await asyncio.wait_for(
                self._reconcile_terminal_vm_cleanup(candidate),
                timeout=TERMINAL_VM_CLEANUP_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            self.dependencies.logger.warning(
                "Terminal Job VM cleanup timed out for %s; durable intent remains",
                candidate["id"],
            )
            return 0

    async def _reconcile_terminal_vm_cleanup(self, candidate: dict[str, Any]) -> int:
        d = self.dependencies
        job_id = str(candidate["id"])
        try:
            job = await d.store.get_job(job_id)
            if not job or job.get("status") not in {"completed", "failed", "cancelled"}:
                return 0
            context = job.get("context") or {}
            if isinstance(context, str):
                context = json.loads(context)
            if not isinstance(context, dict):
                return 0
            marker = context.get("_job_terminal_vm_cleanup")
            if marker is not None:
                vm = context.get("vm")
                if (
                    not isinstance(marker, dict)
                    or marker.get("version") != 1
                    or marker.get("source")
                    != ("cancel" if job["status"] == "cancelled" else "approve")
                    or not isinstance(vm, dict)
                    or marker.get("provision_generation")
                    != vm.get("provision_generation")
                ):
                    d.logger.warning(
                        "Terminal Job VM cleanup marker changed for %s",
                        job_id,
                    )
                    return 0
            if (
                job.get("status") == "cancelled"
                and job.get("execution_lane") == "stateless"
                and context.get("_stateless_cancel_cleanup_pending") is True
            ):
                if not await self.cascade_cancel_to_children(job_id):
                    return 0
                if await self.wait_for_stateless_cancel_settle(
                    job_id,
                    timeout_seconds=0,
                ):
                    return 1
                return 0
            async with d.store.stateless_cancel_cleanup_lock(job_id) as owner:
                if not owner:
                    return 0
                fresh = await d.store.get_job(job_id)
                if not fresh or fresh.get("status") not in {
                    "completed",
                    "failed",
                    "cancelled",
                }:
                    return 0
                fresh_context = fresh.get("context") or {}
                if isinstance(fresh_context, str):
                    fresh_context = json.loads(fresh_context)
                if not isinstance(fresh_context, dict):
                    return 0
                if (
                    marker is not None
                    and fresh_context.get("_job_terminal_vm_cleanup") != marker
                ):
                    return 0
                if (
                    marker is not None
                    and await d.store.complete_terminal_vm_cleanup_marker(
                        job_id,
                        expected_generation=marker["provision_generation"],
                    )
                ):
                    # A completed exact parent may have survived a crash just
                    # before marker finalization. Never restart its teardown.
                    return 1
                ended_asleep = marker is not None and await self._ended_asleep(
                    job_id, fresh_context.get("vm")
                )
                if (
                    marker is not None
                    and not ended_asleep
                    and fresh["status"] == "completed"
                    and fresh.get("execution_lane") == "pinned"
                    and isinstance(fresh_context.get("vm"), dict)
                    and fresh_context["vm"].get("status") == "deleted"
                ):
                    # A physically completed lifecycle purge needs its exact
                    # terminal packet, not another workspace teardown. A
                    # changed or missing packet keeps this marker held.
                    if marker.get("admission_id") is None:
                        return int(
                            await d.store.complete_lifecycle_terminal_vm_cleanup_marker(
                                job_id,
                                expected_generation=marker["provision_generation"],
                            )
                        )
                    return 0
                if (
                    fresh["status"] == "cancelled"
                    # That one ended by itself. Nobody cancelled it, so its
                    # children go on.
                    and fresh.get("completion_outcome_kind") != "blocked_undelivered"
                ):
                    if not await self.cascade_cancel_to_children(job_id):
                        return 0
                    if fresh.get("execution_lane") == "pinned":
                        # A terminal fence already detached the old agent.
                        # Checkpoint pruning precedes workspace retirement.
                        await d.store.delete_checkpoint_thread(job_id)
                await d.archive_and_cleanup_workspace(job_id)
                if marker is not None and (
                    ended_asleep or vm_was_only_wanted(fresh_context.get("vm"))
                ):
                    # No clean-up of a VM will ever finish it: there was none, or it
                    # had stopped before the job ended.
                    return int(
                        await d.store.delete_job_context_keys(
                            job_id, ["_job_terminal_vm_cleanup"]
                        )
                    )
                if (
                    marker is not None
                    and not await d.store.complete_terminal_vm_cleanup_marker(
                        job_id,
                        expected_generation=marker["provision_generation"],
                    )
                ):
                    return 0
                self._waiting_vm_cleanups.discard(job_id)
                self._stuck_vm_cleanups.pop(job_id, None)
                return 1
        except (JobVMSaveDue, FailedVMNotSettled, JobVMStillStopping) as due:
            d.logger.info("VM of ended job %s is kept: %s", job_id, due)
        except JobVMCleanupStuck as stuck:
            tries, _ = self._stuck_vm_cleanups.get(job_id, (0, 0.0))
            pause = min(STUCK_VM_CLEANUP_PAUSE_SECONDS * 2 ** min(tries, 6), 3600)
            self._stuck_vm_cleanups[job_id] = (tries + 1, time.monotonic() + pause)
            d.logger.log(
                logging.INFO if tries else logging.WARNING,
                "The VM of ended job %s is not released: %s. Make sure that nothing "
                "works in the VM any more, then close that clean-up, and what is open "
                "under it, in vm_workspace_cleanup_admissions (completed_at, outcome "
                "'completed'). A VM that runs is released after that like the VM of "
                "any ended job; one that is stopped stays until the job is deleted. "
                "Next try in %d min",
                job_id,
                stuck,
                pause // 60,
            )
        except Exception as exc:
            if (
                isinstance(exc, VMTeardownUnproven)
                and exc.disposition == DISK_STAYS_KEY
            ):
                # The VM is gone. The log names its disk once (note_that_a_disk_stays).
                return 0
            if not isinstance(exc, VMTeardownUnproven) or (
                exc.wait_s is None and exc.by_hand is None
            ):
                d.logger.exception(
                    "Terminal Job VM cleanup remains pending for %s", job_id
                )
                return 0
            # Planned: its VM is stopped from outside, and that takes a while.
            waits = job_id in self._waiting_vm_cleanups
            self._waiting_vm_cleanups.add(job_id)
            d.logger.log(
                logging.INFO if waits else logging.WARNING,
                "The VM of job %s does not answer and its stop is not proven yet: "
                "the clean-up goes on",
                job_id,
            )
        return 0

    async def _ended_asleep(self, job_id: str, vm: Any) -> bool:
        """Whether the job ended in its sleep: no VM, and its disk is kept."""
        store = self.dependencies.store
        if not isinstance(vm, dict) or vm.get("status") != "deleted":
            return False
        if vm.get("rootdisk") != "kept" or not hasattr(store, "acquire"):
            return False
        return await retained_terminal_rootdisk(
            store,
            job_id=job_id,
            generation=vm.get("provision_generation"),
            pvc_uid=vm.get("rootdisk_pvc_uid"),
        )

    async def authorize_delete(
        self, caller: dict[str, Any], job: dict[str, Any]
    ) -> None:
        """Enforce the destructive owner/project-owner/admin gate."""
        if not await user_may_delete_job(caller, self.dependencies.store, job):
            raise HTTPException(
                status_code=403,
                detail=(
                    "Only the job owner, the project owner, or an admin may delete "
                    "this job"
                ),
            )

    async def _wait_for_completion_teardown(self, job_id: str) -> bool:
        """True once a terminal job's container workspace reads deleted.

        Only a terminal job (completed, failed, cancelled) has a completion
        teardown that can still be running; a job waiting for review keeps its
        Pod, so this answers False at once. Polls the job row, never the
        cluster: the teardown owns the Pod, this caller only waits for it.
        """
        get_job = getattr(self.dependencies.store, "get_job", None)
        if get_job is None or self.delete_teardown_wait_seconds <= 0:
            return False
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.delete_teardown_wait_seconds
        while True:
            fresh = await get_job(job_id)
            if not fresh or fresh.get("status") not in _TEARDOWN_TERMINAL_STATUSES:
                return False
            workspace = _container_workspace_context(fresh)
            if not workspace or workspace.get("provisioner") == "docker":
                return False
            if workspace.get("status") in ("deleted", "released"):
                return True
            if loop.time() >= deadline:
                return False
            await asyncio.sleep(self.delete_teardown_poll_seconds)

    async def _ask_git_first(self, job_id: str, job: Mapping[str, Any]) -> bool:
        """Raises before anything is taken from a job whose repository could not go.

        A repository that the row of the job names is only asked for. It goes where
        the rest is given up: a step before that can still refuse, and the job goes on
        with its history then. One that the row does not name holds nothing of the job
        and goes now. The answer: whether there is a Git to delete the first one from.
        """
        d = self.dependencies
        find = getattr(d.store, "job_repository_records", None)
        found = await find(job_id) if find is not None else {}
        name, unnamed = found.get("open"), found.get("unnamed")
        if name is None or not unnamed:
            named, unnamed = job.get("repo_name"), False
            of_the_project = job.get("project_id") and named != f"job-{job_id[:8]}"
            if (
                not named
                or of_the_project
                or (job.get("parent_job_id") and job.get("branch_name"))
            ):
                # Only a branch goes, and the delete does not wait for that.
                return True
            if name is None and not getattr(d.gitea_client, "is_configured", True):
                return False
            name = named
        why = None
        for owner in found.get("owners") or ():
            if owner != d.gitea_client.repository_owner:
                d.logger.warning(
                    "Repository %s of job %s belongs to the Git user %s, and SRW is %s "
                    "there now",
                    name,
                    job_id,
                    owner,
                    d.gitea_client.repository_owner,
                )
                why = GIT_REFUSES
        ask = getattr(d.gitea_client, "cannot_delete_repo", None)
        if why is None and ask is not None:
            why = await ask(name, intent_marker=found.get("marker"))
        if why is None and unnamed:
            gone = await d.revoke_and_delete_managed_repository(
                d.store, d.gitea_client, name
            )
            why = None if gone else GIT_IS_AWAY
        if why is None:
            return True
        status, code, message = _GIT_KEEPS_THE_REPOSITORY[why]
        raise HTTPException(
            status_code=status, detail={"code": code, "message": message}
        )

    async def delete(
        self,
        job_id: str,
        *,
        caller: dict[str, Any],
        job: dict[str, Any],
    ) -> dict[str, Any]:
        """Permanently delete authorized work after retiring its authorities."""
        d = self.dependencies
        store = d.store
        require_srw_runtime(job)
        await self.authorize_delete(caller, job)
        try:
            if await store.has_child_jobs(job_id):
                raise HTTPException(
                    status_code=409, detail="Job has child jobs; delete them first"
                )
            # Before the first step: nothing is taken from a job that stays.
            ask = getattr(store, "refuse_a_delete_that_cannot_finish", None)
            if ask is not None:
                await ask(job_id)
            with_git = await self._ask_git_first(job_id, job)
            free_vm = getattr(store, "free_job_vm_for_delete", None)
            if free_vm is not None and await free_vm(job_id) is True:
                job = dict(await store.get_job(job_id) or job)
            without_charge = getattr(d, "job_vm_without_charge", None)
            if without_charge is not None:
                job = dict(await without_charge.begin(job) or job)
            settle_failed_vm = getattr(d, "job_without_failed_vm", None)
            if settle_failed_vm is not None:
                try:
                    settled = await settle_failed_vm(job)
                except FailedVMNotSettled as exc:
                    raise _workspace_not_released(job_id, exc) from exc
                if settled is not None and settled is not job:
                    job = dict(settled)
                    if without_charge is not None:
                        # That one may have found a disk that nobody knows.
                        job = dict(await without_charge.begin(job) or job)
            if job.get("status") not in _TEARDOWN_TERMINAL_STATUSES:
                # A job that is not finished (one waiting for review above
                # all) keeps its workspace, and nothing below releases it for
                # good. Refuse before the workspace step touches its Pod.
                # A finished job's own teardown may still be settling, which
                # the workspace step below waits for, so it is asked after.
                await self._refuse_delete_of_kept_workspace(job_id)
            end_live_talks = getattr(d, "end_live_talks", None)
            if end_live_talks is not None:
                await end_live_talks(job_id)

            stateless = job.get("execution_lane") == "stateless"
            with_vm = (
                await without_charge.ends(job) if without_charge is not None else None
            )
            if stateless and not await store.prepare_stateless_job_for_delete(
                job_id, **({"with_vm": with_vm} if with_vm is not None else {})
            ):
                raise HTTPException(
                    status_code=409,
                    detail="Stateless job changed while deletion was being prepared",
                )
            if job.get("execution_lane") == "pinned":
                prepare_pinned = getattr(
                    store, "prepare_pinned_retained_job_for_delete", None
                )
                if prepare_pinned is not None:
                    context = job.get("context") or {}
                    if isinstance(context, str):
                        context = json.loads(context)
                    marker = context.get("_job_terminal_vm_cleanup")
                    if isinstance(marker, dict) and marker.get("retention_policy") == 4:
                        await store.complete_terminal_vm_cleanup_marker(
                            job_id,
                            expected_generation=marker.get("provision_generation"),
                        )
                    pinned_prepared = await prepare_pinned(job_id)
                    if pinned_prepared is False:
                        raise HTTPException(
                            status_code=503,
                            detail="Pinned Ready retained stop or Delete authority is incomplete",
                        )

            job_context = job.get("context") or {}
            if isinstance(job_context, str):
                job_context = json.loads(job_context)
            has_vm = bool(job_context.get("vm"))

            async def retire_workspace_authority() -> None:
                await d.archive_and_cleanup_workspace(
                    job_id,
                    by_person=True,
                    **({"as_it_was": with_vm} if with_vm and not stateless else {}),
                )
                select_vm = getattr(
                    store, "quiesce_cancelled_stateless_vm_parent", None
                )
                if stateless and (
                    # An open clean-up of its VM deferred the prune to here.
                    has_vm
                    or select_vm is not None
                    and await select_vm(job_id, retention_only=True) is True
                ):
                    await store.delete_checkpoint_thread(
                        job_id, strict=True, for_delete=True
                    )
                if job.get("execution_lane") == "pinned":
                    # Approval writes completed directly, bypassing the
                    # best-effort prune in update_job_status. The Job remains
                    # the retry anchor until its terminal checkpoint thread
                    # is proven empty after workspace retirement.
                    await store.delete_checkpoint_thread(
                        job_id, strict=True, for_delete=True
                    )

            try:
                await retire_workspace_authority()
            except _THIS_DELETE_STOPS:
                raise
            except Exception as exc:
                # A Delete that lands while the job's own completion teardown
                # is deleting the workspace Pod finds it Terminating, without
                # exact process-zero evidence, and the strict release refuses.
                # That teardown settles within its absence timeout and marks
                # the workspace deleted, after which retirement skips the
                # container. Wait for it once instead of answering 503 to a
                # Delete that succeeds when repeated a few seconds later.
                if not await self._wait_for_completion_teardown(job_id):
                    d.logger.warning(
                        "Workspace cleanup is incomplete for job %s: %s", job_id, exc
                    )
                    raise _workspace_not_released(job_id, exc) from exc
                d.logger.info(
                    "Job %s completion teardown settled its workspace while "
                    "Delete waited (%s); retrying retirement",
                    job_id,
                    exc,
                )
                try:
                    await retire_workspace_authority()
                except _THIS_DELETE_STOPS:
                    raise
                except Exception as retry_exc:
                    d.logger.warning(
                        "Workspace cleanup is incomplete for job %s: %s",
                        job_id,
                        retry_exc,
                    )
                    raise _workspace_not_released(job_id, retry_exc) from retry_exc

            # Everything from here on cannot be undone, and the row delete at
            # the end refuses a workspace that was not released for good.
            # A Pod the job let go before it ended (an idle release, a
            # suspension, a recovery) needs its own terminal reclaim first;
            # complete that history once nothing of it is left. Then ask the
            # guard's question, while the snapshot, the log archives, the
            # repository and the vector scope are all still there.
            history_complete = True
            # A volume that the job's end kept for its save goes first: its
            # files are given up here, with the job.
            reclaim_volume = getattr(d, "reclaim_kept_job_volume", None)
            reclaim_history = getattr(d, "reclaim_job_workspace_history", None)
            for reclaim in (reclaim_volume, reclaim_history):
                if reclaim is None or not history_complete:
                    continue
                try:
                    history_complete = await reclaim(job_id)
                except asyncio.TimeoutError:
                    # Its workspace lock is held elsewhere, or the database
                    # was too slow; nothing is deleted.
                    d.logger.warning(
                        "The workspace history of job %s is not complete: "
                        "its workspace lock, the lock's database connection "
                        "or a statement timed out",
                        job_id,
                    )
                    history_complete = False
                except RuntimeError as exc:
                    if reclaim is not reclaim_volume:
                        raise
                    raise HTTPException(
                        status_code=503,
                        detail={
                            "code": "job_volume_changed",
                            "message": _CHANGED_VOLUME_DELETE_MESSAGE.format(why=exc),
                        },
                    ) from exc
            if not history_complete:
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "job_workspace_releasing",
                        "message": _RELEASING_WORKSPACE_DELETE_MESSAGE,
                    },
                )
            await self._refuse_delete_of_kept_workspace(job_id)
            if ask is not None:
                await ask(job_id, vm_gone=True)
            vm_proof = (
                None if without_charge is None else await without_charge.proof(job_id)
            )

            if d.snapshot_service.is_available:
                try:
                    if not await d.snapshot_service.delete_snapshot(job_id):
                        d.logger.warning(
                            "Not all snapshots of deleted job %s are gone from the "
                            "store. The rest stays under jobs/%s/ until somebody "
                            "deletes it there",
                            job_id,
                            job_id,
                        )
                except Exception as exc:
                    d.logger.warning(
                        "Snapshot cleanup failed for deleted job %s: %s", job_id, exc
                    )
            if d.snapshot_service.is_available:
                try:
                    fresh = await store.get_job(job_id) or {}
                    context = fresh.get("context") or {}
                    if isinstance(context, str):
                        context = json.loads(context)
                    for key in context.get("log_archive_keys") or []:
                        await d.snapshot_service.delete_blob(str(key))
                except Exception as exc:
                    d.logger.warning(
                        "Log archive cleanup failed for deleted job %s: %s",
                        job_id,
                        exc,
                    )

            repo_name = job.get("repo_name")
            branch_name = job.get("branch_name")
            isolated_repo_name = f"job-{str(job.get('id') or job_id)[:8]}"
            if with_git and (repo_name or branch_name):
                if job.get("parent_job_id") and branch_name and repo_name:
                    if d.gitea_client.is_initialized:
                        await d.gitea_client.delete_branch(repo_name, branch_name)
                elif repo_name == isolated_repo_name:
                    if not await d.revoke_and_delete_managed_repository(
                        store, d.gitea_client, repo_name
                    ):
                        raise HTTPException(
                            status_code=503,
                            detail="Repository credential revocation is retryable",
                        )
                elif job.get("project_id") and branch_name:
                    legacy_repo_name = repo_name
                    if not legacy_repo_name:
                        repos = await store.get_project_repositories(
                            str(job["project_id"]), role="jobs"
                        )
                        legacy_repo_name = repos[0]["name"] if repos else None
                    if legacy_repo_name and branch_name != "main":
                        await d.gitea_client.delete_branch(
                            legacy_repo_name, branch_name
                        )
                elif repo_name and not job.get("project_id"):
                    if not await d.revoke_and_delete_managed_repository(
                        store, d.gitea_client, repo_name
                    ):
                        raise HTTPException(
                            status_code=503,
                            detail="Repository credential revocation is retryable",
                        )

            try:
                async with d.vector_db.acquire() as conn:
                    await conn.execute(
                        "SELECT retire_job_vector_scope($1::uuid)", UUID(job_id)
                    )
            except Exception as exc:
                d.logger.warning(
                    "Vector retirement is incomplete for job %s: %s", job_id, exc
                )
                raise HTTPException(
                    status_code=503,
                    detail="Job vector cleanup is incomplete; retry deletion",
                ) from exc

            delete_kwargs = {
                "deletion_actor_user_id": str(caller["id"]),
                "deletion_reason": "authorized_api_delete",
                "return_claim_state": True,
            }
            if stateless:
                delete_kwargs["prepared_stateless"] = True
            if vm_proof is not None:
                delete_kwargs["vm_proof"] = vm_proof
            delete_result = await store.delete_job(job_id, **delete_kwargs)
            if isinstance(delete_result, dict):
                success = bool(delete_result.get("deleted"))
                claim_retained = bool(delete_result.get("ticket_claim_retained"))
            else:
                success = bool(delete_result)
                claim_retained = False
            if not success:
                raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
            await d.resolve_job_notifications(job_id, user=caller, hook="delete")
            return {
                "status": "deleted",
                "ticket_claim_retained": claim_retained,
                "ticket_rearmed": False,
                "message": (
                    "Job deleted. Its backlog-ticket claim remains durable; "
                    "deletion does not re-arm the ticket."
                    if claim_retained
                    else "Job deleted. This job had no durable backlog-ticket claim."
                ),
            }
        except JobCheckpointPruneNotReady as exc:
            raise HTTPException(
                status_code=503,
                detail="Job checkpoint cleanup is incomplete; retry deletion",
            ) from exc
        except JobDeleteRefused as exc:
            raise HTTPException(
                status_code=exc.status,
                detail={"code": exc.code, "message": exc.message},
            ) from exc
        except JobCheckpointPruneBlocked as exc:
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "job_workspace_releasing",
                    "message": _RELEASING_WORKSPACE_DELETE_MESSAGE,
                },
            ) from exc
        except JobVMAuditNotReady as exc:
            raise HTTPException(
                status_code=503,
                detail="VM Job terminal audit authority is incomplete; retry deletion",
            ) from exc
        except asyncpg.CheckViolationError as exc:
            if exc.constraint_name == "managed_repository_cleanup_required":
                raise HTTPException(
                    status_code=503,
                    detail="Repository containment changed; retry deletion",
                ) from exc
            if exc.constraint_name in _KEPT_WORKSPACE_DELETE_CONSTRAINTS:
                # The read above covers the plain case; this is the guard's
                # own answer for the rest. A known state, never a 500.
                raise HTTPException(
                    status_code=409,
                    detail={
                        "code": "job_workspace_kept",
                        "message": _KEPT_WORKSPACE_DELETE_MESSAGE,
                    },
                ) from exc
            if exc.constraint_name == _RELEASING_WORKSPACE_DELETE_CONSTRAINT:
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "job_workspace_releasing",
                        "message": _RELEASING_WORKSPACE_DELETE_MESSAGE,
                    },
                ) from exc
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    async def _refuse_delete_of_kept_workspace(self, job_id: str) -> None:
        """Answer 409 or 503 when the row delete would refuse the workspace."""
        ask = getattr(self.dependencies.store, "job_workspace_delete_blocker", None)
        if ask is None:
            return
        blocker = await ask(job_id)
        if blocker == "kept":
            raise HTTPException(
                status_code=409,
                detail={
                    "code": "job_workspace_kept",
                    "message": _KEPT_WORKSPACE_DELETE_MESSAGE,
                },
            )
        if blocker == "releasing":
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "job_workspace_releasing",
                    "message": _RELEASING_WORKSPACE_DELETE_MESSAGE,
                },
            )

    async def _signal(
        self,
        job_id: str,
        agent_id: str,
        action: str,
        *,
        reason: str | None = None,
        timeout_seconds: float = 130.0,
        target: PinnedJobMutationTarget | None = None,
    ) -> tuple[bool, int | None]:
        d = self.dependencies
        if target is None:
            target = await d.prepare_pinned_mutation_target(
                agent_id=agent_id, job_id=job_id, require_idle=False
            )
        if target is None:
            return False, -1
        payload: dict[str, Any] = {
            "recipient": target.recipient.model_dump(mode="json")
        }
        if reason is not None:
            payload["reason"] = reason
        url = f"http://{target.agent['pod_ip']}:{target.agent['pod_port']}/job/{action}"
        try:
            async with d.http_client_factory(timeout=timeout_seconds) as client:
                response = await client.post(url, json=payload)
            return response.status_code == 200, response.status_code
        except Exception as exc:
            d.logger.warning(
                "Could not reach agent to %s job %s: %s", action, job_id, exc
            )
            return False, None

    async def _tell_agents_again(self) -> None:
        """Tell the agents that hold the VM of an ended Job to stop.

        The Cancel tells an agent once, and not at all one that has not said yet
        that it works. An agent that hangs ends its work only when it was told.
        It may work on a cancelled child whose parent ended by itself. Then this
        is the only one that looks: the reaper just leaves that VM.
        Never while it may still answer the time before.
        """
        d = self.dependencies
        try:
            held = [
                (agent["agent_id"], agent["job_id"])
                for agent in await d.store.agents_that_hold_a_cancelled_vm()
            ]
        except Exception as exc:
            d.logger.warning("Nobody says who works in the VMs of ended jobs: %s", exc)
            return
        now = time.monotonic()
        self._agents_told = {who: self._agents_told.get(who, now) for who in held}
        due = [
            who for who in held if now - self._agents_told[who] >= AGENT_STOP_SECONDS
        ]
        self._agents_told.update(dict.fromkeys(due, now))

        async def tell(agent_id: str, job_id: str) -> None:
            try:
                await self._signal(
                    job_id,
                    agent_id,
                    "cancel",
                    reason="Cancelled via cockpit",
                    timeout_seconds=5,
                )
            except Exception as exc:
                d.logger.warning(
                    "Could not tell agent %s to stop job %s: %s", agent_id, job_id, exc
                )

        await asyncio.gather(*(tell(*who) for who in due))

    async def cascade_cancel_to_children(self, job_id: str) -> bool:
        d = self.dependencies
        children = await d.store.get_descendant_jobs(job_id, include_cancelled=True)
        if not children:
            return True
        native_settled = True
        for child in children:
            if not uses_srw_runtime(child):
                native_settled = (
                    await d.manifest_cancel(str(child["id"])) and native_settled
                )
        children = [child for child in children if uses_srw_runtime(child)]
        if not children:
            return native_settled

        async def cleanup(child: dict[str, Any]) -> bool:
            try:
                await d.archive_and_cleanup_workspace(str(child["id"]))
                return True
            except (JobVMSaveDue, JobVMCleanupStuck):
                # The child does not run any more; its VM goes later.
                return True
            except Exception as exc:
                d.logger.warning(
                    "Workspace cleanup failed for child %s: %s", child["id"], exc
                )
                return False

        async def cancel_pinned(child: dict[str, Any]) -> bool:
            child_id = str(child["id"])
            won = await d.store.linearize_pinned_cancel(
                child_id,
                expected_status=str(child.get("status") or ""),
                completion_commands_enabled=self.commands_enabled,
            )
            if not won:
                refreshed = await d.store.get_job(child_id)
                if not refreshed or refreshed.get("status") in ("completed", "failed"):
                    return True
                if refreshed.get("status") != "cancelled":
                    return False
                return await cleanup(refreshed)
            agent_id = child.get("assigned_agent_id")

            async def signal() -> bool:
                if child.get("status") != "processing":
                    return True
                if not agent_id:
                    return False
                result, _ = await self._signal(
                    child_id,
                    str(agent_id),
                    "cancel",
                    reason=f"Parent job {job_id} cancelled",
                )
                return result

            signal_result, cleanup_result = await asyncio.gather(
                signal(), cleanup(child), return_exceptions=True
            )
            return signal_result is True and cleanup_result is True

        pinned = [c for c in children if c.get("execution_lane") != "stateless"]
        stateless = [c for c in children if c.get("execution_lane") == "stateless"]
        pinned_results = await asyncio.gather(
            *(cancel_pinned(c) for c in pinned), return_exceptions=True
        )
        pinned_settled = all(result is True for result in pinned_results)

        async def cancel_stateless(child: dict[str, Any]) -> bool:
            child_id = str(child["id"])
            cancelled, _ = await d.store.cancel_stateless_job(
                child_id, **d.completion_control.dispatch_guard_kwargs()
            )
            if cancelled:
                return await self.wait_for_stateless_cancel_settle(child_id)
            refreshed = await d.store.get_job(child_id)
            if not refreshed or refreshed.get("status") in ("completed", "failed"):
                return True
            if refreshed.get("status") != "cancelled":
                return False
            context = refreshed.get("context") or {}
            if isinstance(context, str):
                try:
                    context = json.loads(context)
                except (TypeError, ValueError):
                    context = {}
            if context.get("_stateless_cancel_cleanup_pending") is True:
                return await self.wait_for_stateless_cancel_settle(child_id)
            return True

        stateless_results = await asyncio.gather(
            *(cancel_stateless(c) for c in stateless), return_exceptions=True
        )
        stateless_settled = all(
            # That child does not run any more either.
            result is True or isinstance(result, JobVMCleanupStuck)
            for result in stateless_results
        )
        d.logger.info(
            "Cascade-cancelled %s descendant(s) of job %s", len(children), job_id
        )
        return pinned_settled and stateless_settled and native_settled

    async def cascade_pause_to_children(self, job_id: str) -> None:
        d = self.dependencies
        children = await d.store.get_descendant_jobs(job_id)
        processing = [
            child
            for child in children
            if child["status"] == "processing" and uses_srw_runtime(child)
        ]
        pinned = [c for c in processing if c.get("execution_lane") != "stateless"]
        stateless = [c for c in processing if c.get("execution_lane") == "stateless"]

        async def probe(
            child: dict[str, Any],
        ) -> tuple[bool, PinnedJobMutationTarget | None]:
            """Whether to pause the child, and its pod as the probe found it.

            Asked before anything is written, as the public pause is: under
            completion commands the claim itself publishes the pause, and a
            harness without ``/job/pause`` would keep running a child its row
            calls paused, so a later resume would start a second pod on the
            same workspace. Such a child keeps running.
            """
            agent_id = child.get("assigned_agent_id")
            if not agent_id:
                return True, None
            target = await d.prepare_pinned_mutation_target(
                agent_id=str(agent_id), job_id=str(child["id"]), require_idle=False
            )
            if target is not None and _harness_lacks_pause(target.capabilities):
                d.logger.warning(
                    "child %s runs a harness without pause; not paused", child["id"]
                )
                return False, None
            return True, target

        async def signal_pause(
            child: dict[str, Any],
            target: PinnedJobMutationTarget | None,
            *,
            require_positive_quiescence: bool,
        ) -> bool:
            agent_id = child.get("assigned_agent_id")
            if not agent_id:
                return not require_positive_quiescence
            if target is None:
                return False
            acknowledged, status = await self._signal(
                str(child["id"]), str(agent_id), "pause", target=target
            )
            if status == -1:
                return False
            if not acknowledged and require_positive_quiescence:
                return False
            if not self.commands_enabled:
                await d.store.pause_job(str(child["id"]))
            return True

        async def probe_and_signal(child: dict[str, Any]) -> bool:
            pause, target = await probe(child)
            if not pause:
                return True
            return await signal_pause(child, target, require_positive_quiescence=False)

        if self.commands_enabled:

            async def claim_and_signal(child: dict[str, Any]) -> None:
                child_id = str(child["id"])
                pause, target = await probe(child)
                if not pause:
                    return
                try:
                    claim = await d.completion_control.claim_pause(
                        child_id,
                        source="cascade_pause",
                        expected_agent_id=(
                            str(child["assigned_agent_id"])
                            if child.get("assigned_agent_id")
                            else None
                        ),
                    )
                except HTTPException:
                    return
                if await signal_pause(child, target, require_positive_quiescence=True):
                    await d.completion_control.abort(claim)

            await asyncio.gather(
                *(claim_and_signal(child) for child in pinned),
                return_exceptions=True,
            )
        else:
            await asyncio.gather(
                *(probe_and_signal(child) for child in pinned),
                return_exceptions=True,
            )
        for child in stateless:
            await d.store.pause_stateless_job(
                str(child["id"]), **d.completion_control.dispatch_guard_kwargs()
            )
        if processing:
            d.logger.info(
                "Cascade-paused %s processing descendant(s) of job %s",
                len(processing),
                job_id,
            )

    async def _archive_cancelled(self, job_id: str) -> None:
        """A VM whose save is due holds up neither the Cancel nor a Resume after
        it: the minute pass saves it later."""
        try:
            await self.dependencies.archive_and_cleanup_workspace(job_id)
        except JobVMSaveDue as due:
            self.dependencies.logger.info("VM of ended job %s is kept: %s", job_id, due)

    async def wait_for_stateless_cancel_settle(
        self,
        job_id: str,
        *,
        timeout_seconds: float = 130.0,
        poll_seconds: float = 0.5,
    ) -> bool:
        d = self.dependencies
        deadline = asyncio.get_running_loop().time() + max(0.0, timeout_seconds)
        while True:
            try:
                async with d.store.stateless_cancel_cleanup_lock(job_id) as owner:
                    settled = False
                    if owner:
                        pending = await d.store.stateless_cancel_cleanup_pending(job_id)
                        if pending is False:
                            return True
                        if pending is not None:
                            settle_failed_vm = getattr(d, "job_without_failed_vm", None)
                            if settle_failed_vm is not None:
                                await settle_failed_vm(
                                    await d.store.get_job(job_id) or {}
                                )
                            # An admitted VM terminal parent may still be open
                            # after its initial physical delete returned
                            # retry_pending. Replaying strict checkpoint prune
                            # first would be refused by that same parent; the
                            # Job/PVC/generation/request/digest and queue-done
                            # proof selects only the original cleanup to
                            # finish before the ordinary prune.
                            prior_vm_cleanup = False
                            quiesce_parent = getattr(
                                d.store,
                                "quiesce_cancelled_stateless_vm_parent",
                                None,
                            )
                            if quiesce_parent is not None:
                                prior_vm_cleanup = (
                                    await quiesce_parent(job_id)
                                ) is True
                            if prior_vm_cleanup:
                                await self._archive_cancelled(job_id)
                            prior_completion_cleanup = False
                            select_completion = getattr(
                                d.store, "cancelled_container_completion_replay", None
                            )
                            replay_completion = getattr(
                                d, "replay_completion_workspace_teardown", None
                            )
                            if not prior_vm_cleanup and select_completion is not None:
                                completion_replay = await select_completion(job_id)
                                if completion_replay is not None:
                                    if (
                                        replay_completion is None
                                        or await replay_completion(completion_replay)
                                        is not True
                                    ):
                                        raise RuntimeError(
                                            "original completion teardown remains pending"
                                        )
                                    prior_completion_cleanup = True
                            settled = await d.store.finalize_cancelled_stateless_job(
                                job_id
                            )
                        if settled:
                            try:
                                if (
                                    not prior_vm_cleanup
                                    and not prior_completion_cleanup
                                ):
                                    await self._archive_cancelled(job_id)
                            except (JobVMCleanupStuck, JobVMStillStopping):
                                raise
                            except Exception as exc:
                                d.logger.warning(
                                    "Workspace cleanup failed for cancelled stateless job %s: %s",
                                    job_id,
                                    exc,
                                )
                                settled = False
                            else:
                                if await d.store.complete_stateless_cancel_cleanup(
                                    job_id
                                ):
                                    return True
                                settled = False
            except (FailedVMNotSettled, JobVMStillStopping) as due:
                d.logger.info("Cancel of job %s is not settled: %s", job_id, due)
            except JobVMCleanupStuck:
                raise
            except Exception:
                d.logger.warning(
                    "Stateless cancel settle check failed for job %s; retrying",
                    job_id,
                    exc_info=True,
                )
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                return False
            await asyncio.sleep(min(max(0.01, poll_seconds), remaining))

    async def _raise_cancel_rejection(
        self, job_id: str, refreshed: dict[str, Any] | None
    ) -> None:
        if not refreshed or refreshed.get("status") == "completed":
            raise HTTPException(
                status_code=400,
                detail="Job cannot be cancelled (already completed or cancelled)",
            )
        if await self.dependencies.store.job_editor_is_open(job_id):
            refused = editor_is_open()
            raise HTTPException(
                status_code=409,
                detail={"code": refused.code, "message": refused.message},
            )
        # The editor was closed meanwhile, or the Job has changed.
        raise HTTPException(
            status_code=409,
            detail="Job cancellation blocked because workspace state changed",
        )

    async def cancel(
        self,
        job_id: str,
        *,
        job: dict[str, Any],
        expected_execution_deadline=None,
        cancelled_by: Mapping[str, Any] | None = None,
    ) -> JobCancelResponse:
        """Cancel already-authorized work through runtime and cleanup fences.

        ``cancelled_by`` is who asked for it (``services.job_canceller``); left
        out, the platform cancels the job itself.
        """
        d = self.dependencies
        by = {"cancelled_by": cancelled_by} if cancelled_by else {}
        deadline_guard = (
            {"expected_execution_deadline": expected_execution_deadline}
            if expected_execution_deadline is not None
            else {}
        )
        if deadline_guard and job.get("execution_lane") not in {"pinned", "stateless"}:
            return {"status": "unchanged"}
        if not deadline_guard and getattr(d.store, "manifests_ready", False) is True:
            if await d.manifest_cancel(job_id, **by):
                return {"status": "cancelled"}
        pinned_cancel_committed = False
        try:
            if job.get("execution_lane") == "stateless":
                success, _ = await d.store.cancel_stateless_job(
                    job_id,
                    **d.completion_control.dispatch_guard_kwargs(),
                    **deadline_guard,
                    **by,
                )
                if not success:
                    if deadline_guard:
                        return {"status": "unchanged"}
                    refreshed = await d.store.get_job(job_id)
                    # asyncpg returns JSONB as text. A rejected cancellation
                    # must inspect the decoded marker before reporting its
                    # authority conflict, just like the successful path.
                    refreshed_context = refreshed.get("context") if refreshed else None
                    if isinstance(refreshed_context, str):
                        refreshed_context = json.loads(refreshed_context)
                    if refreshed and refreshed.get("execution_lane") == "pinned":
                        job = refreshed
                    elif (
                        isinstance(refreshed_context, dict)
                        and refreshed_context.get("_stateless_delete_pending") is True
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail="Job deletion is already in progress",
                        )
                    elif (
                        refreshed
                        and refreshed.get("status") not in ("completed", "cancelled")
                        and d.completion_control.active_claim(refreshed)
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail=d.completion_control.claim_detail(refreshed),
                        )
                    elif not refreshed or refreshed.get("status") != "cancelled":
                        await self._raise_cancel_rejection(job_id, refreshed)
                    else:
                        job = refreshed
                if job.get("execution_lane") == "stateless":
                    if _terminal_vm_needs_release(job) or _terminal_vm_cleanup_marked(
                        job
                    ):
                        job["status"] = "cancelled"
                        await self._finish_cancel(job_id, job)
                        return {"status": "cancelled", "cleanup_pending": True}
                    if not await self.cascade_cancel_to_children(job_id):
                        raise HTTPException(
                            status_code=503,
                            detail="Descendant workspace authority retirement is incomplete",
                        )
                    job["status"] = "cancelled"
                    try:
                        if not await self.wait_for_stateless_cancel_settle(job_id):
                            d.logger.error(
                                "Stateless cancel cleanup timed out for job %s", job_id
                            )
                    except JobVMCleanupStuck:
                        # The pass over ended Jobs says what helps.
                        await self._finish_cancel(job_id, job)
                        return {"status": "cancelled", "cleanup_pending": True}
                    await self._finish_cancel(job_id, job)
                    return {"status": "cancelled"}

            if job.get("execution_lane") == "pinned":
                pinned_cancel_committed = await d.store.linearize_pinned_cancel(
                    job_id,
                    expected_status=str(job.get("status") or ""),
                    completion_commands_enabled=self.commands_enabled,
                    **deadline_guard,
                    **by,
                )
                if not pinned_cancel_committed:
                    if deadline_guard:
                        return {"status": "unchanged"}
                    refreshed = await d.store.get_job(job_id)
                    if (
                        self.commands_enabled
                        and refreshed
                        and refreshed.get("status") not in ("completed", "cancelled")
                        and d.completion_control.active_claim(refreshed)
                    ):
                        raise HTTPException(
                            status_code=409,
                            detail=d.completion_control.claim_detail(refreshed),
                        )
                    if not refreshed or refreshed.get("status") != "cancelled":
                        await self._raise_cancel_rejection(job_id, refreshed)
                    pinned_cancel_committed = True
                    job = refreshed

            if _terminal_vm_needs_release(job) or _terminal_vm_cleanup_marked(job):
                assigned_agent_id = job.get("assigned_agent_id")
                if assigned_agent_id:
                    await self._signal(
                        job_id,
                        str(assigned_agent_id),
                        "cancel",
                        reason="Cancelled via cockpit",
                        timeout_seconds=5,
                    )
                if (
                    job.get("completion_outcome_kind") == "blocked_undelivered"
                    # Its end wrote ``cancelled``, so this Cancel left no marker
                    # by which the pass could tell that a person wants it.
                    and not await self.cascade_cancel_to_children(job_id)
                ):
                    raise HTTPException(
                        status_code=503,
                        detail="Descendant workspace authority retirement is incomplete",
                    )
                job["status"] = "cancelled"
                await self._finish_cancel(job_id, job)
                return {"status": "cancelled", "cleanup_pending": True}

            assigned_agent_id = job.get("assigned_agent_id")
            if assigned_agent_id:
                acknowledged, status = await self._signal(
                    job_id,
                    str(assigned_agent_id),
                    "cancel",
                    reason="Cancelled via cockpit",
                )
                if acknowledged:
                    d.logger.info("Agent confirmed cancel for job %s", job_id)
                elif status == 408:
                    d.logger.warning("Agent cancel timed out for job %s", job_id)

            if not await self.cascade_cancel_to_children(job_id):
                raise HTTPException(
                    status_code=503,
                    detail="Descendant workspace authority retirement is incomplete",
                )
            try:
                await d.archive_and_cleanup_workspace(job_id)
            except Exception as exc:
                d.logger.warning(
                    "Workspace cleanup remains pending for cancelled job %s: %s",
                    job_id,
                    exc,
                )
                if pinned_cancel_committed:
                    # The job is cancelled. The lifecycle reconciler releases
                    # the workspace of a finished job, and the checkpoint
                    # retention pass prunes its thread, without a second
                    # Cancel.
                    job["status"] = "cancelled"
                    await self._finish_cancel(job_id, job)
                    return {"status": "cancelled", "cleanup_pending": True}
                raise HTTPException(
                    status_code=503,
                    detail="Workspace authority retirement is incomplete",
                ) from exc

            success = await d.store.cancel_job(job_id, **by)
            if not success:
                refreshed = await d.store.get_job(job_id)
                if not refreshed or refreshed.get("status") != "cancelled":
                    await self._raise_cancel_rejection(job_id, refreshed)
            if pinned_cancel_committed:
                try:
                    await d.store.delete_checkpoint_thread(job_id)
                except Exception as exc:
                    d.logger.debug("checkpoint prune skipped for %s: %s", job_id, exc)
            job["status"] = "cancelled"
            await self._finish_cancel(job_id, job)
            return {"status": "cancelled"}
        except HTTPException:
            raise
        except Exception as exc:
            if getattr(exc, "sqlstate", None) == "40001" and str(exc) in {
                "Workspace mutation is still in progress",
                "IDE mutation is still in progress",
            }:
                # The terminal-owner transaction rolled back while a joined
                # physical write still owns its guard. Nothing was accepted;
                # use the existing control-conflict retry response.
                raise HTTPException(
                    status_code=409,
                    detail=str(exc),
                    headers={"Retry-After": "1"},
                ) from exc
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    async def _finish_cancel(self, job_id: str, job: dict[str, Any]) -> None:
        d = self.dependencies
        try:
            await d.handle_scholar_completion(job)
        except Exception as exc:
            d.logger.warning(
                "Error handling scholar cancellation for %s: %s", job_id, exc
            )
        await d.maybe_wake_session(job_id, "cancelled")
        d.kick_session_wake_drain()
        d.trigger_dispatch()
        await d.resolve_job_notifications(job_id, user=None, hook="cancel")

    async def pause(
        self,
        job_id: str,
        *,
        job: dict[str, Any],
        paused_by: str | None = None,
    ) -> dict[str, str]:
        """Pause already-authorized work, retaining ambiguous control holds.

        Both lanes also write the durable operator pause hold, so the parked
        row is not redispatched or re-admitted until an explicit resume lifts
        it. Cascaded children and system pauses never write one.
        """
        d = self.dependencies
        require_srw_runtime(job)
        try:
            if job["status"] == "paused" and not operator_pause_hold_present(
                job.get("context")
            ):
                # A system pause (agent release, lease recovery, preemption)
                # beat this operator pause to the row; it is still the
                # operator's pause, so hold the job where it is instead of
                # refusing and letting it redispatch.
                if await d.store.hold_paused_job(job_id, paused_by=paused_by):
                    d.logger.info(
                        "Operator pause hold set on already-paused job %s "
                        "(paused_by=%s)",
                        job_id,
                        paused_by or "internal",
                    )
                    await self.cascade_pause_to_children(job_id)
                    return {"status": "paused", "job_id": job_id}
                job = await d.store.get_job(job_id) or job
            if job["status"] != "processing":
                raise HTTPException(
                    status_code=400,
                    detail=f"Job cannot be paused (status: {job['status']})",
                )
            if job.get("execution_lane") == "stateless":
                success = await d.store.pause_stateless_job(
                    job_id,
                    operator_hold=True,
                    paused_by=paused_by,
                    **d.completion_control.dispatch_guard_kwargs(),
                )
                if not success:
                    refreshed = await d.store.get_job(job_id)
                    if d.completion_control.active_claim(refreshed):
                        raise HTTPException(
                            status_code=409,
                            detail=d.completion_control.claim_detail(refreshed),
                        )
                    raise HTTPException(
                        status_code=400,
                        detail="Job cannot be paused (status may have changed)",
                    )
                await d.maybe_wake_session(job_id, "paused")
                await self.cascade_pause_to_children(job_id)
                return {"status": "paused", "job_id": job_id}

            if job.get("assigned_agent_id"):
                # Asked before anything is written: under completion commands
                # the claim itself publishes the pause, and a harness without
                # the route would keep running a job its row calls paused. A
                # 404 from /job/pause cannot tell this instead, because SRW's
                # agent answers 404 when the job ended first.
                probed = await d.prepare_pinned_mutation_target(
                    agent_id=str(job["assigned_agent_id"]),
                    job_id=job_id,
                    require_idle=False,
                )
                if probed is not None and _harness_lacks_pause(probed.capabilities):
                    raise HTTPException(
                        status_code=409, detail=HARNESS_PAUSE_UNSUPPORTED_DETAIL
                    )

            claim = (
                await d.completion_control.claim_pause(
                    job_id,
                    source="public_pause",
                    expected_agent_id=(
                        str(job["assigned_agent_id"])
                        if job.get("assigned_agent_id")
                        else None
                    ),
                    operator_hold=True,
                    paused_by=paused_by,
                )
                if self.commands_enabled
                else None
            )
            quiescent = not job.get("assigned_agent_id")
            try:
                if job.get("assigned_agent_id"):
                    quiescent, status = await self._signal(
                        job_id, str(job["assigned_agent_id"]), "pause"
                    )
                    if status == 408:
                        d.logger.warning(
                            "Pause timed out for job %s; retaining control hold", job_id
                        )
                if claim is None and not await d.store.pause_job(
                    job_id, operator_hold=True, paused_by=paused_by
                ):
                    raise HTTPException(
                        status_code=400,
                        detail="Job cannot be paused (status may have changed)",
                    )
                d.logger.info(
                    "Operator pause hold set for job %s (paused_by=%s); held until "
                    "an explicit resume",
                    job_id,
                    paused_by or "internal",
                )
            finally:
                if claim is not None and quiescent:
                    await d.completion_control.abort(claim)
                elif claim is not None:
                    d.logger.warning(
                        "Pause control hold retained for job %s after ambiguous quiescence",
                        job_id,
                    )
            await d.maybe_wake_session(job_id, "paused")
            await self.cascade_pause_to_children(job_id)
            return {"status": "paused", "job_id": job_id}
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    async def release(
        self,
        job_id: str,
        *,
        agent_id: str | None = None,
        lease_token: int | None = None,
    ) -> dict[str, str]:
        """Release work for an already-authenticated internal agent."""
        d = self.dependencies
        try:
            job = await d.store.get_job(job_id)
            if job is not None:
                require_srw_runtime(job)
            lease_recovery_pending = False
            if not job:
                success = False
            elif (
                job.get("execution_lane", "pinned") == "pinned"
                and job.get("lease_expires_at") is not None
            ):
                if self.commands_enabled and agent_id is None:
                    raise HTTPException(
                        status_code=409,
                        detail="Agent release does not identify the assigned agent",
                    )
                success = await d.store.route_pinned_agent_release_to_lease_recovery(
                    job_id,
                    completion_commands_enabled=self.commands_enabled,
                    expected_agent_id=agent_id,
                )
                lease_recovery_pending = success
            elif not self.commands_enabled:
                success = await d.store.pause_job(job_id)
            elif job.get("execution_lane") == "stateless":
                if lease_token is None:
                    raise HTTPException(
                        status_code=409,
                        detail="Agent release does not hold the worker lease",
                    )
                success = await d.store.pause_stateless_job(
                    job_id,
                    completion_commands_enabled=True,
                    expected_lease_token=lease_token,
                )
            else:
                if agent_id is None:
                    raise HTTPException(
                        status_code=409,
                        detail="Agent release does not identify the assigned agent",
                    )
                success = await d.store.pause_job(
                    job_id,
                    completion_commands_enabled=True,
                    expected_agent_id=agent_id,
                )
            if not success:
                refreshed = (
                    await d.store.get_job(job_id) if self.commands_enabled else None
                )
                if d.completion_control.active_claim(refreshed):
                    raise HTTPException(
                        status_code=409,
                        detail=d.completion_control.claim_detail(refreshed),
                    )
                if (
                    self.commands_enabled
                    and refreshed
                    and refreshed.get("status") == "processing"
                ):
                    raise HTTPException(
                        status_code=409,
                        detail="Job ownership changed before agent release",
                    )
                raise HTTPException(
                    status_code=400,
                    detail="Job cannot be paused (not found or status changed)",
                )
            if lease_recovery_pending:
                return {"status": "lease_recovery_pending", "job_id": job_id}
            d.trigger_dispatch()
            return {"status": "paused", "job_id": job_id}
        except HTTPException:
            raise
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc
