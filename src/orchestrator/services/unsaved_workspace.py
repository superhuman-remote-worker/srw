"""Release a finished job's workspace only with its files saved.

:func:`release_finished_job_workspace` is the container part of a job's
teardown (``thread_retirement.archive_and_cleanup_workspace``): last snapshot,
then deletion. A completion command releases the exact resources it captured
instead (``completion_effects``), with the same :class:`KeepUnsavedWorkspace`.
A workspace whose files could not be saved is kept, the job's end is done with
it, and :func:`start_unsaved_workspace_retries` (the lifecycle tick, on the
leader) tries it again when it is due. How long and how often is
:mod:`orchestrator.database.unsaved_workspace`'s; the clean-up deletes a
workspace whose time has passed. One on a volume is released all the same: the
volume stays and is saved later (:mod:`orchestrator.services.job_final_save`).
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from orchestrator.database.unsaved_workspace import (
    WORKSPACE_UNREACHABLE,
    UnsavedWorkspaces,
)
from orchestrator.services.container_provisioner import (
    WorkspaceRuntimeAuthorityError,
    WorkspaceTeardownIdentity,
)
from orchestrator.services.job_vm_final_save import only_the_archive_has_the_vm
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

logger = logging.getLogger(__name__)

RELEASED = "released"
KEPT = "kept"
INCOMPLETE = "incomplete"

#: What a teardown that kept the workspace reports among its actions.
KEPT_ACTION = "k8s workspace kept: its files could not be saved"

#: The running retry pass. One per process and one workspace at a time: every
#: try reads a whole home folder, and many ends at once are what broke the
#: saving in the first place.
_PASS: set[asyncio.Task] = set()


class KeepUnsavedWorkspace:
    """What a release asks when it could not save a job's files
    (``release_workspace(keep_unsaved=…, on_snapshot_captured=…)``)."""

    def __init__(self, store: Any, job_id: str, runtime_incarnation: str) -> None:
        self._store = store
        self._workspaces = UnsavedWorkspaces(store)
        self._job_id = str(job_id)
        self._runtime = str(runtime_incarnation)
        self.kept = False

    async def capture_identity(
        self, provisioner: Any
    ) -> WorkspaceTeardownIdentity | None:
        """The exact workspace to release, or None: it is kept, because its
        Pod is there and does not answer. On a volume the clean-up goes on with
        the Pod, without a record. Raises what the capture raises."""

        owner = WorkspaceOwner.job(self._job_id)
        try:
            return await provisioner.capture_terminal_workspace_identity(owner)
        except WorkspaceRuntimeAuthorityError:
            if await self._runs_on(provisioner) and (
                await self.keep(WORKSPACE_UNREACHABLE) or await self._on_a_volume()
            ):
                return None
            raise

    async def runs_on_with_its_volume(self, provisioner: Any) -> bool:
        """For a release that did not finish, because the Pod stopped answering.
        The clean-up goes on with it, and the volume keeps the files."""

        return await self._runs_on(provisioner) and await self._on_a_volume()

    async def _runs_on(self, provisioner: Any) -> bool:
        return (
            provisioner.snapshot_store_configured
            and await provisioner.workspace_pod_authority(
                WorkspaceOwner.job(self._job_id),
                expected_runtime_incarnation=self._runtime,
            )
            == "exact_live"
        )

    async def _on_a_volume(self) -> bool:
        claim = await self._store.get_job_workspace_claim(
            self._job_id, runtime_incarnation=self._runtime
        )
        return bool(claim)

    async def keep(self, reason: str) -> bool:
        self.kept = await self._workspaces.keep(self._job_id, self._runtime, reason)
        if self.kept:
            logger.warning(
                "The files of finished job %s could not be saved (%s); its "
                "workspace is kept",
                self._job_id,
                reason,
            )
        return self.kept

    async def saved(self) -> bool:
        """The capture's acknowledgement (``on_snapshot_captured``)."""

        await self._workspaces.let_go(self._job_id, self._runtime)
        return True


async def release_finished_job_workspace(
    provisioner: Any,
    store: Any,
    job_id: str,
    runtime_incarnation: str | None,
    *,
    history_only: bool = False,
) -> str:
    """Save a finished job's workspace, then delete it.

    The job's processes are stopped and the snapshot is strict, with one
    non-strict second try. ``RELEASED``, ``KEPT`` (the files could not be
    saved; nothing was deleted) or ``INCOMPLETE`` (the deletion did not
    finish; the clean-up goes on with it). Raises what the release raises.
    ``runtime_incarnation`` is the Pod the job's row names; without one there
    is nothing to hold, and a snapshot that fails does not stop the deletion.
    ``history_only``: the job went on in a VM, and its current archive is of
    that VM. The snapshot goes beside it.
    """

    owner = WorkspaceOwner.job(job_id)
    beside = {"history_only": True} if history_only else {}
    if runtime_incarnation is None:
        identity = await provisioner.capture_terminal_workspace_identity(owner)
        return (
            RELEASED
            if await provisioner.release_workspace(
                owner,
                teardown_identity=identity,
                strict=True,
                strict_terminal_snapshot=True,
                non_strict_retry=True,
                **beside,
            )
            else INCOMPLETE
        )
    files = KeepUnsavedWorkspace(store, job_id, runtime_incarnation)
    identity = await files.capture_identity(provisioner)
    if identity is None:
        return KEPT
    released = await provisioner.release_workspace(
        owner,
        teardown_identity=identity,
        strict=True,
        strict_terminal_snapshot=True,
        non_strict_retry=True,
        on_snapshot_captured=files.saved,
        keep_unsaved=files.keep,
        **beside,
    )
    if released:
        return RELEASED
    return KEPT if files.kept else INCOMPLETE


async def discard_unsaved_workspace(
    provisioner: Any, store: Any, job_id: str, runtime_incarnation: str
) -> bool:
    """Delete a kept workspace without its files: a person gave them up.

    It is the deletion the clean-up makes once the time has passed, asked for
    now: it names the exact Pod and waits until it is gone. False when that
    did not finish; the clean-up goes on with it. That is the answer for a Pod
    that runs and does not answer, too: nothing deletes one before its
    repository credentials are known to be out of use.
    """

    workspaces = UnsavedWorkspaces(store)
    # Before the deletion, so that a try that runs now cannot keep it again.
    await workspaces.let_go(job_id, runtime_incarnation)
    outcome = await provisioner.reconcile_workspace_cleanup_intent(
        WorkspaceOwner.job(job_id),
        expected_runtime_incarnation=runtime_incarnation,
    )
    if outcome.settled:
        await workspaces.forget(job_id, runtime_incarnation)
    logger.info(
        "The unsaved files of finished job %s were given up; the deletion of its "
        "kept workspace is %s",
        job_id,
        outcome.state,
    )
    return outcome.settled


async def retry_unsaved_workspaces(provisioner: Any, store: Any) -> int:
    """Try every kept workspace that is due, one after another; returns how
    many were saved and deleted."""

    workspaces = UnsavedWorkspaces(store)
    released = 0
    while (due := await workspaces.claim_due()) is not None:
        job_id, runtime = due
        try:
            if (
                await provisioner.workspace_pod_authority(
                    WorkspaceOwner.job(job_id), expected_runtime_incarnation=runtime
                )
                != "exact_live"
            ):
                # Without its Pod nothing can be read now. Its node may come
                # back, so it stays until its time has passed; not one on a
                # volume, which the clean-up leaves.
                if not await workspaces.keep(job_id, runtime, WORKSPACE_UNREACHABLE):
                    await workspaces.let_go(job_id, runtime)
                continue
            outcome = await release_finished_job_workspace(
                provisioner,
                store,
                job_id,
                runtime,
                history_only=only_the_archive_has_the_vm(await store.get_job(job_id)),
            )
            if outcome == RELEASED:
                await workspaces.forget(job_id, runtime)
        except Exception:
            # Due again after the claim's wait.
            logger.warning(
                "Another try to save the files of finished job %s failed",
                job_id,
                exc_info=True,
            )
            continue
        if outcome == RELEASED:
            released += 1
            logger.info(
                "The files of finished job %s are saved; its kept workspace is deleted",
                job_id,
            )
    return released


def start_unsaved_workspace_retries(provisioner: Any, store: Any) -> None:
    """Start a retry pass in the background unless one runs: a try can take
    minutes, and the lifecycle tick must not wait for it. A pass cut off by a
    restart loses nothing; its workspace stays kept and is due again."""

    if _PASS:
        return
    task = asyncio.create_task(
        retry_unsaved_workspaces(provisioner, store), name="unsaved-workspace-retries"
    )
    _PASS.add(task)

    def _done(done: asyncio.Task) -> None:
        _PASS.discard(done)
        if not done.cancelled() and done.exception() is not None:
            logger.warning(
                "The pass over the kept workspaces failed", exc_info=done.exception()
            )

    task.add_done_callback(_done)


__all__ = [
    "INCOMPLETE",
    "KEPT",
    "KEPT_ACTION",
    "KeepUnsavedWorkspace",
    "RELEASED",
    "discard_unsaved_workspace",
    "release_finished_job_workspace",
    "retry_unsaved_workspaces",
    "start_unsaved_workspace_retries",
]
