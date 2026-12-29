"""The last snapshot of a job that Approve or the diff review ends.

Completion, Cancel and Delete await the job's teardown
(``thread_retirement.archive_and_cleanup_workspace``): it takes the job's last
snapshot from its live Kubernetes workspace and deletes the Pod. Approve, diff
accept and diff reject end a job too, but they took no snapshot: their status
write admits the cleanup that deletes the Pod. They now start the same teardown
after that write, in the background, so the answer does not wait for the
snapshot (about twelve seconds) and cannot fail on it. So does a report that
ends the review of a job (:func:`start_reviewed_job_teardown`).

The task is kept until it ends and is not drained at shutdown (ruling X6): a
teardown cut off by a restart leaves the Pod to the cleanup, as before.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from orchestrator.services.job_workspace_runtime import job_needs_vm

logger = logging.getLogger(__name__)

#: Workspace statuses with no live Pod to snapshot.
_NO_LIVE_POD_STATUSES = frozenset({"deleted", "deleting", "released", "suspended"})

#: The running teardowns, held until each ends.
_TEARDOWNS: set[asyncio.Task] = set()


def _context(job: Mapping[str, Any]) -> Mapping[str, Any]:
    context = job.get("context") or {}
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (TypeError, ValueError):
            return {}
    return context if isinstance(context, Mapping) else {}


def job_end_teardown_due(job: Mapping[str, Any]) -> bool:
    """Whether a job that has just ended has a live Kubernetes workspace whose
    last snapshot the background teardown should take.

    The same on both execution lanes; not for a job on the VM tier.
    An inherited subjob is not excluded here: its teardown changes nothing
    (ruling X7).
    """

    if job_needs_vm(dict(job)):
        return False
    workspace = _context(job).get("workspace_container")
    if not isinstance(workspace, Mapping) or workspace.get("provisioner") != "k8s":
        return False
    status = workspace.get("status")
    return status is not None and status not in _NO_LIVE_POD_STATUSES


def start_job_end_teardown(
    job_id: str,
    job: Mapping[str, Any],
    teardown: Callable[[str], Awaitable[list[str]]] | None,
    *,
    source: str,
) -> asyncio.Task | None:
    """Start ``teardown(job_id)`` in the background when the job is due.

    ``source`` names the request that ended the job (``"approve"``,
    ``"diff_accept"`` or ``"diff_reject"``), or a control that takes up an end
    nobody finished (``job_end_cleanup``), in the log. Never awaits the task
    and never raises: the job's end is already committed, so a start that
    fails is a WARNING and None.
    """

    try:
        if teardown is None or not job_end_teardown_due(job):
            return None
        task = asyncio.create_task(teardown(job_id), name=f"job-end-teardown:{job_id}")
    except Exception:
        logger.warning(
            "Job-end teardown of job %s after %s could not be started",
            job_id,
            source,
            exc_info=True,
        )
        return None
    _TEARDOWNS.add(task)

    def _done(done: asyncio.Task) -> None:
        _TEARDOWNS.discard(done)
        if done.cancelled():
            return
        error = done.exception()
        if error is not None:
            logger.warning(
                "Job-end teardown of job %s after %s failed: %s",
                job_id,
                source,
                error,
                exc_info=error,
            )

    task.add_done_callback(_done)
    return task


async def start_reviewed_job_teardown(
    store: Any,
    job_id: str,
    teardown: Callable[[str], Awaitable[list[str]]] | None,
) -> asyncio.Task | None:
    """Start the teardown of a job whose review a report has just ended.

    A critic's report can complete the job it judges, and a loop job's own
    report ends its review when it gets no critic. Neither is an end that the
    completion route tears down: that one is of the reporting job. For the last
    step of the route, because a critic works in the Pod of the job it judges.

    Only for the report that completed the job itself. Whoever else did it, by
    an Approve for example, starts a teardown too, and a second one would stop
    the processes of the first, its archive included.
    """

    job = await store.get_job(job_id)
    if job is None or job.get("status") != "completed":
        return None
    return start_job_end_teardown(job_id, job, teardown, source="review")


__all__ = [
    "job_end_teardown_due",
    "start_job_end_teardown",
    "start_reviewed_job_teardown",
]
