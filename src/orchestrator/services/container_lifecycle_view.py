"""What a job's container workspace is doing, as the job API shows it.

:func:`container_job_lifecycle_view` reads the job's row as the store
returns it, before the projection strips private state, and says whether
the job's Kubernetes workspace is asleep, being put to sleep, being started,
or held. It never contradicts the wake
(:mod:`orchestrator.services.job_workspace_wake`) about the same row. The
answer has the shape of the VM tier's ``workspace_lifecycle`` and holds
nothing from the row but the state, a time and a fixed reason code. It
writes nothing, calls nothing and never raises: it runs on every job read,
detail and list.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

from orchestrator.database.unsaved_workspace import (
    SNAPSHOT_FAILED,
    SNAPSHOT_STORE_UNAVAILABLE,
    unsaved_workspace_record,
)
from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_STALE_SECONDS,
    open_release_of_current_pod,
)
from orchestrator.services.job_final_save import (
    FINAL_SAVE_KEY,
    final_save_from_context,
    kept_volume_until,
    the_store_failed,
    the_volume_is_going,
)
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    RESTORE_POD_FAILED_TO_START,
    RESTORE_POD_NOT_CREATED,
    RESTORE_POD_START_TIMED_OUT,
    RESTORE_STORE_UNAVAILABLE,
    RESTORE_VOLUME_MISSING,
    RESTORE_VOLUME_REPLACED,
    RESTORE_WAITS_FOR_LAST_POD,
    RESTORE_WAITS_FOR_LAST_VOLUME,
    WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY,
)
from orchestrator.services.job_workspace_runtime import (
    job_needs_vm,
    stateless_worker_workspace_owner,
)
from shared.operator_pause_hold import explicit_resume_hold_source

_TERMINAL_JOB_STATUSES = frozenset({"completed", "failed", "cancelled"})
# Workspace statuses the wake restores from or continues, besides suspended:
# with the restore marker set the workspace is being started.
_WAKING_STATUSES = frozenset({"ready", "restoring", "created", "creating", "pending"})
# Statuses the wake holds a job for without the marker, and cannot restore.
_STUCK_WITHOUT_MARKER = frozenset({"suspended", "restoring"})
#: Somebody deleted the volume before its files were saved.
VOLUME_BEING_DELETED = "volume_being_deleted"
_START_FAILED_ERRORS = frozenset(
    {RESTORE_POD_NOT_CREATED, RESTORE_POD_FAILED_TO_START, RESTORE_POD_START_TIMED_OUT}
)


def container_job_lifecycle_view(
    job: dict, *, now: datetime | None = None
) -> dict[str, Any] | None:
    """The state of the job's own Kubernetes workspace, or None.

    ``{"state", "since", "reason_code", "idle_expires_at", "next_retry_at"}``;
    ``since`` is ISO 8601 in UTC or None, and the last two are None but for
    rule 0. The first rule that matches answers:

    0. A finished job whose workspace is kept because its files could not be
       saved (:mod:`orchestrator.database.unsaved_workspace`): ``unsaved``
       since the job's end tried it first, with the reason of the last try,
       the next one in ``next_retry_at`` (None: no more by itself) and, only
       here, ``kept_until`` (None: until the job is deleted). The same for one
       whose volume was kept, once a save from it has failed
       (:mod:`orchestrator.services.job_final_save`).
    1. Any other finished job, a job that does not own its workspace (a subjob that
       rides its parent's: a workspace record in its own row is not its
       workspace; the predicate's test, ``stateless_worker_workspace_owner``),
       or a job whose contract assigns the VM tier (a container it left
       behind at the upgrade is not its workspace): None. The contract is
       resolved only for a row with a held restore or a Kubernetes
       workspace; for any other row rules 2 and 3 answer None anyway.
    2. A held restore (``workspace_restore.held``), with or without a
       Kubernetes workspace: ``wake_held`` since ``held_at``, with the reason
       its ``last_error`` gives.
    3. No Kubernetes ``workspace_container``, or a ``deleted`` one:
       ``waking``, with the reason ``last_volume_busy``, while a resumed job's
       new workspace waits until the volume of its last run is free. Not while
       a hold leaves the job to a Resume, or a stopped job above it
       (``_stopped_ancestor_id``) keeps it. Otherwise None without one.
    4. ``retiring_process_zero``, whatever the marker and with or without a
       release record: ``releasing``, since the ``recorded_at`` of an open
       release record of the current Pod
       (:func:`~orchestrator.services.container_idle_release_store.open_release_of_current_pod`),
       else None.
    5. ``suspended`` with the restore marker: ``suspended`` since
       ``suspended_at``, with the reason ``last_pod_stopping`` while the wake
       waits until the last Pod has stopped, under the same two conditions.
    6. The marker with a status the wake restores from: ``waking``.
    7. The marker with any other status but ``deleted``, or ``suspended`` or
       ``restoring`` without it: ``wake_held``, ``restore_failed``; the wake
       cannot restore it and the job stays queued. A ``deleted`` workspace is
       gone and its marker, and an open release record of its Pod, are
       leftovers (the predicate counts neither): rule 9 answers None for it,
       and a Resume queues the job for a new workspace.
    8. ``ready`` under an open release record of the current Pod, in any
       phase before ``released``, younger than ``IDLE_RELEASE_STALE_SECONDS``
       at ``now`` (default: the current time): ``releasing`` since the
       record's ``recorded_at``.
    9. Otherwise None.

    Where the wake's predicate holds a job and this says None, on purpose: a
    ``ready`` workspace under a stale record of its own Pod (the wake drops
    the record and goes on), and an open record of the current Pod on a
    workspace that is not ``ready``, ``suspended``, ``restoring``,
    ``retiring_process_zero`` or ``deleted`` and has no marker.

    ``context`` and ``config_override`` may be dicts (the job list decodes
    them once per row) or JSON text, as the store returns them; a
    ``context`` that is not an object counts as no workspace.
    """
    if not isinstance(job, dict):
        return None
    context = _context(job.get("context"))
    if _text(job.get("status")) in _TERMINAL_JOB_STATUSES:
        unsaved = unsaved_workspace_record(context) or _unsaved_volume(context)
        if unsaved is None or unsaved.get("let_go") is True:
            return None
        return {
            **_view(
                "unsaved",
                since=unsaved.get("since"),
                reason_code=_text(unsaved.get("reason_code")),
            ),
            "next_retry_at": _utc_iso(unsaved.get("next_try_at")),
            "kept_until": _utc_iso(unsaved.get("kept_until")),
        }
    if not _owns_its_workspace(job, context):
        return None
    restore = context.get(RESTORE_KEY)
    held = isinstance(restore, dict) and restore.get("held") is True
    workspace = context.get("workspace_container")
    kubernetes = isinstance(workspace, dict) and workspace.get("provisioner") == "k8s"
    # What the job's page says about the last Pod and the last volume ends with
    # "goes on by itself".
    goes_on_by_itself = (
        explicit_resume_hold_source(context) is None
        and job.get("_stopped_ancestor_id") is None
    )
    waits_for_volume = (
        isinstance(restore, dict)
        and restore.get("last_error") == RESTORE_WAITS_FOR_LAST_VOLUME
        and goes_on_by_itself
    )
    if not held and not kubernetes and not waits_for_volume:
        return None
    if job_needs_vm(
        {"config_override": job.get("config_override"), "context": context}
    ):
        return None

    if held:
        return _view(
            "wake_held",
            since=restore.get("held_at"),
            reason_code=_held_reason(restore.get("last_error")),
        )
    status = _text(workspace.get("status")) if kubernetes else "deleted"
    if waits_for_volume and status == "deleted":
        return _view("waking", reason_code="last_volume_busy")
    if not kubernetes:
        return None

    release = open_release_of_current_pod(context)
    if status == "retiring_process_zero":
        return _view(
            "releasing", since=release.recorded_at if release is not None else None
        )
    if (
        workspace.get(WORKSPACE_SNAPSHOT_RESTORE_REQUIRED_KEY) is True
        and status != "deleted"
    ):
        if status == "suspended":
            waits = (
                isinstance(restore, dict)
                and restore.get("last_error") == RESTORE_WAITS_FOR_LAST_POD
                and goes_on_by_itself
            )
            return _view(
                "suspended",
                since=workspace.get("suspended_at"),
                reason_code="last_pod_stopping" if waits else None,
            )
        if status in _WAKING_STATUSES:
            return _view("waking")
        return _view("wake_held", reason_code="restore_failed")
    if status in _STUCK_WITHOUT_MARKER:
        return _view("wake_held", reason_code="restore_failed")
    if (
        status == "ready"
        and release is not None
        and _younger_than_stale(release.recorded_at, now)
    ):
        return _view("releasing", since=release.recorded_at)
    return None


def _unsaved_volume(context: dict) -> dict[str, Any] | None:
    """The kept volume whose last save failed, as ``unsaved_workspace_record``
    shows a kept workspace. None before its first try. While the store is down
    no try is counted, and the reason is on record all the same. A volume that is
    being deleted is not kept, and no try can save it any more."""
    save = final_save_from_context(context)
    if save is None or save.state != "due" or not save.last_error:
        return None
    since = context[FINAL_SAVE_KEY].get("since")
    if the_volume_is_going(save):
        return {"since": since, "reason_code": VOLUME_BEING_DELETED}
    return {
        "since": since,
        "reason_code": (
            SNAPSHOT_STORE_UNAVAILABLE if the_store_failed(save) else SNAPSHOT_FAILED
        ),
        "next_try_at": save.next_attempt_at,
        "kept_until": kept_volume_until(since),
    }


def _owns_its_workspace(job: dict, context: dict) -> bool:
    """The predicate's owner test, on the context decoded here."""
    owner = stateless_worker_workspace_owner(
        {
            "id": job.get("id"),
            "parent_job_id": job.get("parent_job_id"),
            "context": context,
        }
    )
    return owner.id == str(job.get("id"))


def _held_reason(last_error: Any) -> str:
    last_error = _text(last_error)
    if last_error == RESTORE_STORE_UNAVAILABLE:
        return "snapshot_store_unavailable"
    if last_error == RESTORE_VOLUME_MISSING:
        return "volume_missing"
    if last_error == RESTORE_VOLUME_REPLACED:
        return "volume_replaced"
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
