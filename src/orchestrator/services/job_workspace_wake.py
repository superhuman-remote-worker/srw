"""One wake for a job's workspace.

Every path that needs a released job's workspace back asks
:func:`wake_job_workspace`. It reads the job once and answers:

- ``READY``: the workspace runs and is restored; go on.
- ``WAKING``: a restore was started or continued, or the Pod is being
  created; ask again later.
- ``RELEASING``: a release is taking the workspace down, or a quiesce may
  still be stopping its processes; ask again later.
- ``HELD``: restores stopped at the attempt limit; ``reason`` is the last
  error. Only ``retry_held=True`` restores again.
- ``UNAVAILABLE``: there is nothing to wake.

A ``ready`` Pod whose restore marker (``_snapshot_restore_required``) is
``True`` is not ready: it is being restored, or its restore failed. The wake
never starts an agent and never changes the job's status: it reads the row,
finishes or drops a release record, and starts or continues a restore. It
does not read ``CONTAINER_IDLE_RELEASE_ENABLED``: a released workspace wakes
with the switch off.

A process runs at most one restore per job through the wake: a restore task
that is still running makes another wake answer ``WAKING`` without starting a
second one. Across processes the restore's own creation reservation and
restore-work lease keep it to one.

:func:`job_workspace_needs_wake` is the one test every caller uses to decide
whether to ask the wake at all.
"""

from __future__ import annotations

import asyncio
import functools
import json
import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping

from orchestrator.services.container_idle_release_store import (
    abandon_idle_release,
    finish_idle_release,
    idle_release_age_seconds,
    idle_release_from_context,
    idle_release_snapshot,
)
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    read_restore_record,
    reset_restore_hold,
)
from orchestrator.services.job_workspace_runtime import (
    stateless_worker_workspace_owner,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_suspension import (
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
)

logger = logging.getLogger(__name__)

#: Seconds after a release was recorded during which its quiesce may still be
#: stopping the workspace's processes.
QUIESCE_WINDOW_SECONDS = 90

_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
# Workspace statuses a restore starts from (suspended) or continues into.
_RESTORABLE_STATUSES = frozenset({"suspended", "ready", "restoring"})
# A Pod being created: a first creation finishes itself; with the marker it is
# a restore's new Pod that is not Ready yet, or whose creation was cut off.
_CREATING_STATUSES = frozenset({"created", "creating", "pending"})
# Statuses that send a job to the wake whatever else its row says.
_WAKE_STATUSES = frozenset({"suspended", "restoring", "retiring_process_zero"})

#: The running restore of each job this process wakes, held until it ends.
_restore_tasks: dict[str, asyncio.Task[bool]] = {}


class WakeState(str, Enum):
    READY = "ready"
    WAKING = "waking"
    RELEASING = "releasing"
    HELD = "held"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True, slots=True)
class WakeResult:
    state: WakeState
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class WakeDependencies:
    """What the wake uses, for callers without dispatcher dependencies."""

    store: Any
    workspace_suspension: Any


def job_workspace_needs_wake(job: Mapping[str, Any]) -> bool:
    """Whether the job's own workspace must go through the wake before use.

    True when the job's own Kubernetes ``workspace_container`` has status
    ``suspended``, ``restoring`` or ``retiring_process_zero``, or its restore
    marker is ``True`` whatever the status; or ``context.workspace_restore``
    is held; or ``context.idle_release`` holds an open record (phase not
    ``released``). A subjob that rides its parent's workspace owns none: a
    workspace a caller overlaid onto its context is the parent's, and so are
    its records, so the answer is False (``stateless_worker_workspace_owner``
    names the owner).
    """
    if stateless_worker_workspace_owner(dict(job)).id != str(job.get("id")):
        return False
    context = _context(job)
    workspace = context.get("workspace_container")
    if isinstance(workspace, dict) and workspace.get("provisioner") == "k8s":
        if workspace.get("status") in _WAKE_STATUSES:
            return True
        if workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True:
            return True
    restore_record = context.get(RESTORE_KEY)
    if isinstance(restore_record, dict) and restore_record.get("held") is True:
        return True
    record = idle_release_from_context(context)
    return record is not None and record.phase != "released"


async def wake_job_workspace(
    job_id: str,
    *,
    dependencies: Any,
    retry_held: bool = False,
    inline: bool = False,
) -> WakeResult:
    """Wake the workspace of job ``job_id`` as far as it can be woken now.

    Uses only ``dependencies.store`` and ``dependencies.workspace_suspension``.
    With ``inline`` a restore it starts is awaited; the answer is still
    ``WAKING`` (the caller finds ``READY`` on its next pass), or ``HELD`` when
    the failed restore reached the attempt limit. Without ``inline`` the
    restore runs in a background task whose failure is logged, never raised.
    """
    job_id = str(job_id)
    store = dependencies.store
    job = await store.get_job(job_id)
    if not job:
        return WakeResult(WakeState.UNAVAILABLE, "no job")
    context = _context(job)
    workspace = context.get("workspace_container")
    if not isinstance(workspace, dict) or workspace.get("provisioner") != "k8s":
        return WakeResult(WakeState.UNAVAILABLE, "no Kubernetes workspace")

    restore_record = context.get(RESTORE_KEY)
    if isinstance(restore_record, dict) and restore_record.get("held") is True:
        if not retry_held:
            return WakeResult(WakeState.HELD, restore_record.get("last_error"))
        await reset_restore_hold(store, job_id=job_id)

    if job.get("status") not in _TERMINAL_JOB_STATUSES:
        waiting = await _settle_open_release(store, job_id, context, workspace)
        if waiting is not None:
            return waiting

    # The status read at the start decides, also after a record was finished
    # or dropped above.
    status = workspace.get("status")
    restore_required = workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
    if status == "ready" and not restore_required:
        return WakeResult(WakeState.READY)
    if status == "retiring_process_zero":
        return WakeResult(WakeState.RELEASING)
    if restore_required and (
        status in _RESTORABLE_STATUSES or status in _CREATING_STATUSES
    ):
        # Start or continue the restore; a restore's new Pod that is not Ready
        # yet is continued the same way. The snapshot record's status is not
        # consulted: a stopped capture can leave it at `capturing` or
        # `capture_failed` while the released archive is whole.
        return await _restore(job_id, dependencies, inline=inline)
    if status in _CREATING_STATUSES:
        return WakeResult(WakeState.WAKING)
    return WakeResult(WakeState.UNAVAILABLE, str(status))


async def _settle_open_release(
    store: Any, job_id: str, context: dict, workspace: dict
) -> WakeResult | None:
    """Finish or drop an open release record that names the current Pod.

    Returns the answer when the wake must wait, None when it goes on. A
    record of another Pod, or one in phase ``released``, is left alone.
    """
    record = idle_release_from_context(context)
    if (
        record is None
        or record.phase == "released"
        or workspace.get("_runtime_incarnation") != record.runtime_incarnation
    ):
        return None
    status = workspace.get("status")
    if (
        status == "suspended"
        and workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
    ):
        # The release deleted the Pod; only its last write is missing. When
        # another capture replaced the archive after the release's verify,
        # the record stays, and the restore runs without an expected checksum.
        if _snapshot_is_the_released_archive(context):
            logger.info(
                "Wake of job %s finishes release %s, whose last write is missing",
                job_id,
                record.release_id,
            )
            await finish_idle_release(
                store,
                job_id=job_id,
                release_id=record.release_id,
                snapshot={},
                durations_ms={},
            )
        return None
    if status != "ready":
        return None
    # A release was cut off, or a person came back while it ran.
    if record.phase == "recorded":
        age = await idle_release_age_seconds(
            store, job_id=job_id, release_id=record.release_id
        )
        if age is None:
            return None  # the record is gone or was replaced
        if age < QUIESCE_WINDOW_SECONDS:
            return WakeResult(WakeState.RELEASING, "quiesce may be running")
        # Its quiesce may have run; this reason arms the "kept" notice.
        reason = "interrupted"
    else:
        # The phase arms the "kept" notice.
        reason = "person_acted"
    if await abandon_idle_release(
        store,
        job_id=job_id,
        release_id=record.release_id,
        reason=reason,
        durations_ms={},
    ):
        logger.info(
            "Wake of job %s dropped release %s in phase %s (%s)",
            job_id,
            record.release_id,
            record.phase,
            reason,
        )
        return None
    return WakeResult(WakeState.RELEASING)


def _snapshot_is_the_released_archive(context: dict) -> bool:
    """The job's snapshot record is ``available`` and names the archive the
    release verified."""
    snapshot = context.get("snapshot")
    verified = idle_release_snapshot(context).get("checksum_sha256")
    return (
        isinstance(snapshot, dict)
        and snapshot.get("status") == "available"
        and isinstance(verified, str)
        and bool(verified)
        and snapshot.get("checksum_sha256") == verified
    )


async def _restore(job_id: str, dependencies: Any, *, inline: bool) -> WakeResult:
    """Start or continue the restore, unless this process runs one already."""
    running = _restore_tasks.get(job_id)
    if running is not None and not running.done():
        return WakeResult(WakeState.WAKING)
    task = asyncio.create_task(
        _run_restore(job_id, dependencies.workspace_suspension),
        name=f"job-workspace-restore:{job_id}",
    )
    _restore_tasks[job_id] = task
    task.add_done_callback(functools.partial(_forget_restore, job_id))
    if not inline:
        return WakeResult(WakeState.WAKING)
    # Awaiting the task directly: a cancelled caller cancels the restore.
    if await task:
        return WakeResult(WakeState.WAKING)
    record = await read_restore_record(dependencies.store, job_id=job_id)
    if isinstance(record, dict) and record.get("held") is True:
        return WakeResult(WakeState.HELD, record.get("last_error"))
    return WakeResult(WakeState.WAKING)


async def _run_restore(job_id: str, suspension: Any) -> bool:
    try:
        return bool(await suspension.restore(WorkspaceOwner.job(job_id)))
    except Exception:
        logger.exception("Restore of the workspace of job %s failed", job_id)
        return False


def _forget_restore(job_id: str, task: asyncio.Task[bool]) -> None:
    if _restore_tasks.get(job_id) is task:
        del _restore_tasks[job_id]


def _context(job: Mapping[str, Any]) -> dict:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, TypeError):
            return {}
    return context if isinstance(context, dict) else {}


__all__ = [
    "QUIESCE_WINDOW_SECONDS",
    "RESTORE_KEY",
    "WakeDependencies",
    "WakeResult",
    "WakeState",
    "job_workspace_needs_wake",
    "wake_job_workspace",
]
