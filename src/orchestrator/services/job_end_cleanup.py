"""A job cannot go on while the workspace of its last run is being cleaned up.

The status change that ends a job retires its container workspace in the same
transaction: a database trigger admits a cleanup intent and sets the workspace
to ``retiring_process_zero``. The request that ended the job then saves the
files and deletes the Pod; without one, the background clean-up does it once
its hold is over (:mod:`orchestrator.database.job_end_snapshot_hold`).

Until that intent is settled the job can get no new workspace, and the
clean-up finishes only the workspace of a finished job. A job resumed before
then waited for ever, so every control with which a person starts a finished
job again asks here first and answers 409 :data:`WORKSPACE_CLEANUP_IN_PROGRESS`.

A job resumed too early before this check existed is still ``paused`` and does
not recover by itself. The next Resume gives it back the status its last run
ended with and starts its clean-up again.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Mapping
from typing import Any
from uuid import UUID

import asyncpg
from fastapi import HTTPException

from orchestrator.database.job_end_snapshot_hold import JOB_END_SNAPSHOT_LEASE_SECONDS
from orchestrator.database.unsaved_workspace import (
    UnsavedWorkspaces,
    unsaved_workspace_record,
)
from orchestrator.services.job_end_teardown import start_job_end_teardown
from orchestrator.services.job_final_save import (
    ENDED_JOB_STATUSES,
    final_save_from_context,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

WORKSPACE_CLEANUP_IN_PROGRESS = "workspace_cleanup_in_progress"

_RESUMABLE_ENDS = ("failed", "cancelled")

_UNFINISHED_CLEANUP = (
    "intent.owner_kind = 'job' AND intent.scope = 'workspace_container' "
    "AND intent.settled_at IS NULL"
)


def workspace_cleanup_in_progress() -> HTTPException:
    """The answer: later, not never."""

    return HTTPException(
        status_code=409,
        detail={
            "code": WORKSPACE_CLEANUP_IN_PROGRESS,
            "message": (
                "The workspace of this job's last run is still being cleaned "
                "up. Try again in a minute. If it stays like this for more than "
                "half an hour, an administrator has to check the workspace."
            ),
        },
    )


def workspace_files_not_saved() -> HTTPException:
    """A new workspace would replace the kept one, the only copy of these files.

    Once they are saved the job's IDE can open them. The resumed job does not get
    them back: it starts from its Git repository.
    """

    return HTTPException(
        status_code=409,
        detail={
            "code": "workspace_files_not_saved",
            "message": (
                "The files of this job's workspace could not be saved yet, so "
                "its workspace is kept and the job cannot start a new one. SRW "
                "tries to save them again now: resume the job in a few minutes. "
                "Once they are saved, the job's IDE can open them; the resumed "
                "job itself starts again from its Git repository. If it stays "
                "like this, an administrator has to check the snapshot store. "
                "To go on without these files, resume the job with "
                "discard_unsaved_files: true; they are deleted then."
            ),
        },
    )


async def refuse_during_workspace_cleanup(
    store: Any,
    job_id: str,
    job: Mapping[str, Any],
    *,
    teardown: Callable[[str], Awaitable[list[str]]] | None,
    provisioner: Any,
) -> None:
    """Raise 409 while the workspace of the job's last run is still there, or
    the volume of its last end is being deleted (its files are saved, and
    ``provisioner`` is asked for the claim). A job that was accepted just
    before that waits by itself, at the start of its Pod. So does one whose
    clean-up does not end by itself (:func:`_held_by_its_failed_start`).

    One that is kept because its files could not be saved has its own answer,
    and this request makes the next try to save them due now. A VM job and a
    sub-job in its parent's workspace do not go on in a container of their own,
    so what their record names does not hold them.

    ``teardown`` is the job-end teardown
    (``thread_retirement.archive_and_cleanup_workspace``). It is started for a
    job that was resumed too early: nobody may have saved its files yet.
    """

    context = _context(job)
    kept = unsaved_workspace_record(context)
    if kept is not None and kept.get("let_go") is not True:
        await UnsavedWorkspaces(store).try_now(job_id)
        raise workspace_files_not_saved()
    if job_needs_vm(dict(job)) or (
        job.get("parent_job_id") and context.get("inherits_parent_workspace") is True
    ):
        return
    status = str(job.get("status") or "")
    save = final_save_from_context(context)
    if save is not None and status in ENDED_JOB_STATUSES and provisioner is not None:
        claim, _ = await provisioner.read_volume_claim(
            WorkspaceOwner.job(job_id), pvc_uid=save.pvc_uid
        )
        if claim == "deleting":
            raise workspace_cleanup_in_progress()
    workspace = context.get("workspace_container")
    if not isinstance(workspace, Mapping) or not workspace.get("_runtime_incarnation"):
        return
    if await _held_by_its_failed_start(store, job_id, context, provisioner):
        return
    if status in _RESUMABLE_ENDS:
        if await _cleanup_unfinished(store, job_id):
            raise workspace_cleanup_in_progress()
    elif status == "paused" and workspace.get("status") == "retiring_process_zero":
        if await _return_to_its_end(store, job_id):
            start_job_end_teardown(
                job_id, job, teardown, source="resume", stateless=True
            )
            raise workspace_cleanup_in_progress()


async def _held_by_its_failed_start(
    store: Any, job_id: str, context: Mapping[str, Any], provisioner: Any
) -> bool:
    """Whether the job failed while its workspace started, and the Pod runs on
    although somebody may have worked in it.

    No clean-up takes that Pod
    (``_cancelled_creation_may_reuse_terminal_intent``), so "later" could mean
    never, and Delete waits for the same clean-up. The job is resumed instead:
    it waits then, and a Cancel, whose clean-up does take the Pod, frees it.
    """

    if provisioner is None:
        return False
    async with store.acquire() as conn:
        runtime = await conn.fetchval(
            "SELECT intent.runtime_incarnation "
            "FROM managed_repository_workspace_cleanup_intents AS intent "
            "JOIN managed_repository_workspace_creation_reservations AS creation "
            "ON creation.owner_kind = intent.owner_kind "
            "AND creation.owner_id = intent.owner_id "
            "AND creation.scope = intent.scope "
            "AND creation.runtime_incarnation = intent.runtime_incarnation "
            f"WHERE intent.owner_id = $1 AND {_UNFINISHED_CLEANUP} "
            "AND intent.lifecycle_fingerprint ->> 'owner_status' = 'failed' "
            "AND creation.operation_kind = 'create' "
            "AND creation.settled_at IS NULL "
            "AND creation.cancel_requested_at IS NOT NULL",
            UUID(str(job_id)),
        )
    if runtime is None:
        return False
    try:
        pod = await provisioner.read_workspace_pod(WorkspaceOwner.job(job_id))
    except Exception:
        return False  # No answer: "try again in a minute" is right.
    return (
        pod is not None
        and pod.runtime_incarnation == str(runtime)
        and not (pod.stopped or pod.terminating)
        and await UnsavedWorkspaces(store).may_hold_files(
            job_id, context, str(runtime), pod.created_at
        )
    )


async def _cleanup_unfinished(store: Any, job_id: str) -> bool:
    async with store.acquire() as conn:
        return bool(
            await conn.fetchval(
                "SELECT EXISTS (SELECT 1 "
                "FROM managed_repository_workspace_cleanup_intents AS intent "
                f"WHERE intent.owner_id = $1 AND {_UNFINISHED_CLEANUP})",
                UUID(str(job_id)),
            )
        )


async def _return_to_its_end(store: Any, job_id: str) -> bool:
    """Whether a paused job waits for the clean-up of its own last run; it is
    failed or cancelled again then.

    The hold keeps the background clean-up off until the teardown started for
    it reads the files. If that never happens, the clean-up goes on when the
    hold is over.
    """

    try:
        async with store.acquire() as conn:
            async with conn.transaction():
                intent_id = await conn.fetchval(
                    "UPDATE jobs AS job "
                    "SET status = intent.lifecycle_fingerprint ->> 'owner_status', "
                    "updated_at = now() "
                    "FROM managed_repository_workspace_cleanup_intents AS intent "
                    "WHERE job.id = $1 AND job.status = 'paused' "
                    "AND job.assigned_agent_id IS NULL "
                    f"AND intent.owner_id = job.id AND {_UNFINISHED_CLEANUP} "
                    "AND intent.lifecycle_fingerprint ->> 'admitted_by' = "
                    "'terminal_owner_transition' "
                    "AND intent.lifecycle_fingerprint ->> 'owner_status' "
                    "= ANY($2::text[]) RETURNING intent.id",
                    UUID(str(job_id)),
                    list(_RESUMABLE_ENDS),
                )
                if intent_id is None:
                    return False
                await conn.execute(
                    "UPDATE managed_repository_workspace_cleanup_intents "
                    "SET eligible_after = now() + make_interval(secs => $2) "
                    "WHERE id = $1",
                    intent_id,
                    float(JOB_END_SNAPSHOT_LEASE_SECONDS),
                )
    except asyncpg.SerializationError:
        # Something works on this workspace at this moment. The job stays
        # paused, and the next Resume asks again.
        raise workspace_cleanup_in_progress() from None
    return True


def _context(job: Mapping[str, Any]) -> Mapping[str, Any]:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return {}
    return context if isinstance(context, Mapping) else {}


__all__ = [
    "WORKSPACE_CLEANUP_IN_PROGRESS",
    "refuse_during_workspace_cleanup",
    "workspace_cleanup_in_progress",
]
