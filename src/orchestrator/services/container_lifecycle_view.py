"""What a job's container workspace is doing, as the job API shows it.

:func:`container_job_lifecycle_view` reads the job's row as the store
returns it, before the projection strips private state, and says whether
the job's Kubernetes workspace is asleep, being put to sleep, being started,
or held. The answer has the shape of the VM tier's ``workspace_lifecycle``
and holds nothing from the row but the state, a time and a fixed reason
code. It writes nothing, calls nothing and never raises: it runs on every
job read.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
)
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    RESTORE_POD_FAILED_TO_START,
    RESTORE_POD_NOT_CREATED,
    RESTORE_STORE_UNAVAILABLE,
)
from orchestrator.services.job_workspace_runtime import job_needs_vm
from orchestrator.services.job_workspace_wake import open_release_of_current_pod
from orchestrator.services.workspace_suspension import (
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
)

_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
# Workspace statuses the wake restores from or continues, besides suspended:
# with the restore marker set the workspace is being started.
_WAKING_STATUSES = frozenset({"ready", "restoring", "created", "creating", "pending"})
# Release phases from the quiesce on: the workspace is being put to sleep.
_RELEASING_PHASES = frozenset({"quiesced", "captured", "verified", "settling"})
_START_FAILED_ERRORS = frozenset({RESTORE_POD_NOT_CREATED, RESTORE_POD_FAILED_TO_START})


def container_job_lifecycle_view(
    job: dict, *, now: datetime | None = None
) -> dict[str, Any] | None:
    """The state of the job's own Kubernetes workspace, or None.

    ``{"state", "since", "reason_code", "idle_expires_at", "next_retry_at"}``;
    ``since`` is ISO 8601 in UTC or None, and the last two are always None.
    The first rule that matches answers:

    1. No Kubernetes ``workspace_container``, a finished job, or a job whose
       contract assigns the VM tier (a container it left behind at the
       upgrade is not its workspace): None.
    2. A held restore (``workspace_restore.held``): ``wake_held`` since
       ``held_at``, with the reason its ``last_error`` gives.
    3. ``suspended`` with the restore marker: ``suspended`` since
       ``suspended_at``.
    4. The marker with a status the wake restores from: ``waking``.
    4a. The marker with any other status: ``wake_held``, ``restore_failed``;
        the wake cannot restore it and the job stays queued.
    5. An open release record of the current Pod
       (:func:`~orchestrator.services.job_workspace_wake.open_release_of_current_pod`)
       on a Pod being retired, or on a ``ready`` Pod from the quiesce on
       while the record is younger than ``IDLE_RELEASE_STALE_SECONDS`` at
       ``now`` (default: the current time): ``releasing`` since the record's
       ``recorded_at``.
    6. Otherwise None.

    A ``context`` stored as JSON text is decoded; anything else that is not
    an object counts as no workspace.
    """
    if not isinstance(job, dict):
        return None
    context = _context(job.get("context"))
    workspace = context.get("workspace_container")
    if (
        not isinstance(workspace, dict)
        or workspace.get("provisioner") != "k8s"
        or _text(job.get("status")) in _TERMINAL_JOB_STATUSES
        or job_needs_vm(job)
    ):
        return None

    restore = context.get(RESTORE_KEY)
    if isinstance(restore, dict) and restore.get("held") is True:
        return _view(
            "wake_held",
            since=restore.get("held_at"),
            reason_code=_held_reason(restore.get("last_error")),
        )

    status = _text(workspace.get("status"))
    if workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True:
        if status == "suspended":
            return _view("suspended", since=workspace.get("suspended_at"))
        if status in _WAKING_STATUSES:
            return _view("waking")
        return _view("wake_held", reason_code="restore_failed")

    release = open_release_of_current_pod(context)
    if release is not None and (
        status == "retiring_process_zero"
        or (
            status == "ready"
            and release.phase in _RELEASING_PHASES
            and _younger_than_stale(release.recorded_at, now)
        )
    ):
        return _view("releasing", since=release.recorded_at)
    return None


def _held_reason(last_error: Any) -> str:
    last_error = _text(last_error)
    if last_error == RESTORE_STORE_UNAVAILABLE:
        return "snapshot_store_unavailable"
    if last_error in _START_FAILED_ERRORS:
        return "workspace_start_failed"
    return "restore_failed"


def _view(
    state: str, *, since: Any = None, reason_code: str | None = None
) -> dict[str, Any]:
    return {
        "state": state,
        "since": _utc_iso(since),
        "reason_code": reason_code,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


def _younger_than_stale(recorded_at: str, now: datetime | None) -> bool:
    recorded = _moment(recorded_at)
    if recorded is None:
        return False
    now = now or datetime.now(timezone.utc)
    if now.utcoffset() is None:
        now = now.replace(tzinfo=timezone.utc)
    return (now - recorded).total_seconds() < IDLE_RELEASE_STALE_SECONDS


def _utc_iso(value: Any) -> str | None:
    moment = _moment(value)
    return moment.isoformat() if moment is not None else None


def _moment(value: Any) -> datetime | None:
    """A stored ISO 8601 time with an offset, in UTC; None for anything else."""
    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
        if moment.utcoffset() is None:
            return None
        return moment.astimezone(timezone.utc)
    except (ValueError, OverflowError):
        return None


def _context(value: Any) -> dict:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _text(value: Any) -> str | None:
    return value if isinstance(value, str) else None


__all__ = ["container_job_lifecycle_view"]
