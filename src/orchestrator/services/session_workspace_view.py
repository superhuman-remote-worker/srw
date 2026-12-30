"""What a Session's container workspace is doing, as the public Session shows it.

:func:`session_container_lifecycle` reads the thread row as the store returns
it, before the projection strips private state, and answers the public field
``container_lifecycle``: the shape of a job's ``workspace_lifecycle``
(``{"state", "since", "reason_code", "idle_expires_at", "next_retry_at"}``),
or None. It holds nothing from the row but the state, a time and a fixed
reason code. Pure: no I/O, no other service; it never raises.

:func:`projected_idle_release` is the one test of a pending idle release that
both the view and the projection's retirement fields use, so the two cannot
disagree.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from orchestrator.services.ssh_gateway_targets import (
    STATE_VOLUME_MISSING,
    STATE_VOLUME_REPLACED,
    workspace_restore_on_its_way,
)
from shared.session_retirement import (
    CLAIM_RETIREMENT_KEY,
    WORKSPACE_RETIREMENT_PENDING_KEY,
)
from shared.workspace_disk import RESTORE_VOLUME_MISSING_KEY

#: A wake whose restore Pod the cluster refused waits for its next try.
REASON_CLUSTER_REFUSED = "cluster_refused"
#: A wake whose restore Pod did not start in time (or stopped before it was
#: ready) was given back and waits for its new Pod.
REASON_START_TIMED_OUT = "start_timed_out"
#: A wake asks for no Pod: the volume the files are on is gone.
REASON_VOLUME_MISSING = STATE_VOLUME_MISSING
#: The same, and another claim has the name of that volume, as after a restore
#: from a backup: the files may be in it.
REASON_VOLUME_REPLACED = STATE_VOLUME_REPLACED
#: An idle release held after failing past its point of no return.
REASON_RELEASE_FAILED = "release_failed"
#: The same, when its last failure was the snapshot store's.
REASON_STORE_UNREACHABLE = "store_unreachable"

#: An End, or a sleep, of a Session with its own agent and no volume waits: the
#: Pod has the only copy of the files, and the snapshot store has not got them.
REASON_FILES_NOT_SAVED = "session_files_not_saved"

#: The release's record of its failures past its point of no return
#: (``PostgresDB.count_stateless_thread_idle_release_failure``).
_IDLE_RELEASE_KEY = "idle_release"
#: The count of restore creations given back after the cluster refused their
#: Pod, for one released Pod
#: (``PostgresDB.give_back_refused_stateless_restore_creation``;
#: ``container_provisioner.WORKSPACE_RESTORE_REFUSALS_KEY``).
_RESTORE_REFUSALS_KEY = "restore_refusals"
#: The count of restore creations given back after their new Pod did not
#: start in time, for one released Pod
#: (``PostgresDB.give_back_unstarted_stateless_restore_creation``;
#: ``container_provisioner.WORKSPACE_RESTORE_START_TIMEOUTS_KEY``).
_RESTORE_START_TIMEOUTS_KEY = "restore_start_timeouts"
#: ``container_provisioner.WORKSPACE_RUNTIME_CREATION_KEY``.
_RUNTIME_CREATION_KEY = "_runtime_creation"
#: The thread statuses of a Session that is not asleep, ended or releasing.
_AWAKE_STATUSES = frozenset({"created", "active", "awaiting_user"})


def projected_idle_release(
    thread: Mapping[str, Any], metadata: Mapping[str, Any]
) -> Mapping[str, Any] | None:
    """The marker of a stateless Session's pending idle release, or None.

    A pending retirement whose marker has the disposition ``suspended`` is an
    idle release; any other pending marker is End's or Delete's. ``metadata``
    is the parsed root. The projection does not show a Session whose marker
    this answers as ending.
    """
    if not isinstance(thread, Mapping) or not isinstance(metadata, Mapping):
        return None
    marker = metadata.get(CLAIM_RETIREMENT_KEY)
    if (
        thread.get("execution_lane") == "stateless"
        and metadata.get(WORKSPACE_RETIREMENT_PENDING_KEY) is True
        and isinstance(marker, Mapping)
        and marker.get("disposition") == "suspended"
    ):
        return marker
    return None


def session_container_lifecycle(thread: Mapping[str, Any]) -> dict[str, Any] | None:
    """The state of the Session's own container workspace, or None.

    ``metadata`` may be an object or JSON text, as the store returns it. The
    first rule that matches answers:

    0. A held idle release (``metadata.idle_release.attention_at``, set once
       the release had failed its bound of passes after its point of no
       return): ``release_held`` since ``attention_at``, with the reason
       ``store_unreachable`` when its last failure was the snapshot store's,
       else ``release_failed``. Its writer requires the pending release, and
       the finish of the release and the End or Delete that takes it over
       remove the record, and the hold with it.
    1. None for a row that is not a stateless Session's, an ended Session,
       an authorized End (both retirement columns set), metadata that is not
       an object, a workspace record that is not a Kubernetes one, and a
       record whose ``status`` is not text (unreadable).
    2. A pending retirement marker: an idle release
       (:func:`projected_idle_release`) is ``waking`` when a message waits
       behind it, else ``suspended``; End's or Delete's marker: None.
    3. A ``suspended`` Session whose record is asleep (``suspended`` with the
       restore marker): ``suspended`` since the record's ``suspended_at``.
       Any other ``suspended`` Session: None.
    4. An awake Session whose restore is on its way
       (:func:`~orchestrator.services.ssh_gateway_targets.workspace_restore_on_its_way`):
       ``waking``, with the reason ``cluster_refused`` while the cluster's
       refusal of a Pod for the same released Pod is counted and no retry's
       Pod has been accepted yet (the record is not ``created``), or
       ``start_timed_out`` while a restore Pod given back for the same
       released Pod (it did not start in time) is counted and its successor
       has not been accepted yet; when both are counted, the later one; an
       awake Session whose record is still asleep (woken, its restore not
       armed yet): ``waking``. Once a wake found the volume of the released
       Pod gone, the reason of both is ``volume_missing``, or
       ``volume_replaced`` when another claim has its name.
    5. None for everything else: a ``ready`` record (also with a leftover
       restore marker), a ``deleted`` one without a restore, ``failed``, a
       first creation.

    ``since`` is ISO 8601 in UTC, or None for anything that is not text with
    an offset.
    """
    if not isinstance(thread, Mapping):
        return None
    metadata = thread.get("metadata")
    if isinstance(metadata, str):
        try:
            metadata = json.loads(metadata)
        except (ValueError, RecursionError):
            return None
    if not isinstance(metadata, Mapping):
        return None

    held = _held_release(metadata.get(_IDLE_RELEASE_KEY))
    if held is not None:
        return held

    status = thread.get("status")
    if (
        thread.get("execution_lane") != "stateless"
        or status == "ended"
        or (
            thread.get("runtime_retirement_token") is not None
            and thread.get("runtime_retirement_authorized_at") is not None
        )
    ):
        return None
    workspace = metadata.get("workspace_container")
    if (
        not isinstance(workspace, Mapping)
        or workspace.get("provisioner") != "k8s"
        or not isinstance(workspace.get("status"), str)
    ):
        return None

    if WORKSPACE_RETIREMENT_PENDING_KEY in metadata or CLAIM_RETIREMENT_KEY in metadata:
        marker = projected_idle_release(thread, metadata)
        if marker is None:
            return None
        if marker.get("wake_after_release") is True:
            return _view("waking")
        return _view("suspended")

    asleep = (
        workspace.get("status") == "suspended"
        and workspace.get("_snapshot_restore_required") is True
    )
    if status == "suspended":
        if asleep:
            return _view("suspended", since=_utc_text(workspace.get("suspended_at")))
        return None
    if status in _AWAKE_STATUSES:
        if workspace_restore_on_its_way(workspace):
            return _view("waking", reason_code=_waking_reason(workspace))
        if asleep:
            return _view("waking", reason_code=wake_volume_reason(workspace))
    return None


def files_not_saved_view() -> dict[str, Any]:
    """The state of a Session whose End waits for the save of its Pod
    (``session_vm_final_save.pod_files_not_saved``)."""
    return _view("unsaved", reason_code=REASON_FILES_NOT_SAVED)


def _held_release(record: Any) -> dict[str, Any] | None:
    if not isinstance(record, Mapping):
        return None
    since = _utc_text(record.get("attention_at"))
    if since is None:
        return None
    return _view(
        "release_held",
        since=since,
        reason_code=(
            REASON_STORE_UNREACHABLE
            if record.get("last_failure_reason") == "store_unreachable"
            else REASON_RELEASE_FAILED
        ),
    )


def _waking_reason(workspace: Mapping[str, Any]) -> str | None:
    """Why a restore that is on its way waits: its volume is gone
    (:func:`wake_volume_reason`), else the later of a counted refusal
    (``cluster_refused``) and a counted give-back of a restore Pod that did
    not start in time (``start_timed_out``), or None.

    A missing volume is on the record only while no Pod is asked for, so it
    comes first. A record without an ordered time for the other two keeps the
    refusal first.
    """
    volume_reason = wake_volume_reason(workspace)
    if volume_reason is not None:
        return volume_reason
    refused = _restore_count(workspace, _RESTORE_REFUSALS_KEY)
    timed_out = _restore_count(workspace, _RESTORE_START_TIMEOUTS_KEY)
    if refused is not None and timed_out is not None:
        refused_at = _utc_text(refused.get("last_at"))
        timed_out_at = _utc_text(timed_out.get("last_at"))
        if (
            refused_at is not None
            and timed_out_at is not None
            and datetime.fromisoformat(timed_out_at)
            > datetime.fromisoformat(refused_at)
        ):
            return REASON_START_TIMED_OUT
        return REASON_CLUSTER_REFUSED
    if refused is not None:
        return REASON_CLUSTER_REFUSED
    if timed_out is not None:
        return REASON_START_TIMED_OUT
    return None


def released_pod_of_a_wake(workspace: Mapping[str, Any]) -> Any:
    """The Pod a wake of this workspace replaces: the one an armed restore
    names, or the one the asleep record still names."""
    creation = workspace.get(_RUNTIME_CREATION_KEY)
    if isinstance(creation, Mapping):
        return creation.get("replaces_uid")
    return workspace.get("_runtime_incarnation")


def wake_volume_reason(workspace: Mapping[str, Any]) -> str | None:
    """The reason when the last wake of this workspace did not find its volume:
    ``volume_replaced`` when another claim has its name, else
    ``volume_missing``.

    The record counts only for the Pod that is released now
    (:func:`released_pod_of_a_wake`). Read by the view and by the SSH admit
    (``session_workspace_access``).
    """
    released = released_pod_of_a_wake(workspace)
    missing = workspace.get(RESTORE_VOLUME_MISSING_KEY)
    if (
        not isinstance(missing, Mapping)
        or not isinstance(released, str)
        or not released
        or missing.get("replaces_uid") != released
    ):
        return None
    other_claim = missing.get("other_claim_uid")
    if isinstance(other_claim, str) and other_claim:
        return REASON_VOLUME_REPLACED
    return REASON_VOLUME_MISSING


def _restore_count(workspace: Mapping[str, Any], key: str) -> Mapping[str, Any] | None:
    """The record under ``key`` when it counts a try of the restore that is
    armed now, else None.

    Counted for the released Pod this creation replaces; a count left from
    the wake of an earlier released Pod is not this restore's. Once the record
    is ``created`` the cluster has accepted a new Pod (``created`` is written
    only then), so the count no longer says why the restore waits, although it
    stays on the record. ``attempted`` is no test: a refused creation stays
    attempted through its pause.
    """
    if workspace.get("status") == "created":
        return None
    record = workspace.get(key)
    creation = workspace.get(_RUNTIME_CREATION_KEY)
    if not isinstance(record, Mapping) or not isinstance(creation, Mapping):
        return None
    count = record.get("count")
    replaces_uid = creation.get("replaces_uid")
    if (
        isinstance(count, int)
        and not isinstance(count, bool)
        and count >= 1
        and isinstance(replaces_uid, str)
        and bool(replaces_uid)
        and record.get("replaces_uid") == replaces_uid
    ):
        return record
    return None


def _utc_text(value: Any) -> str | None:
    """ISO 8601 in UTC for text with an offset; None for anything else."""
    if not isinstance(value, str) or not value:
        return None
    try:
        moment = datetime.fromisoformat(value)
        if moment.utcoffset() is None:
            return None
        return moment.astimezone(timezone.utc).isoformat()
    except (ValueError, OverflowError):
        return None


def _view(
    state: str, *, since: str | None = None, reason_code: str | None = None
) -> dict[str, Any]:
    return {
        "state": state,
        "since": since,
        "reason_code": reason_code,
        "idle_expires_at": None,
        "next_retry_at": None,
    }


__all__ = [
    "REASON_CLUSTER_REFUSED",
    "REASON_FILES_NOT_SAVED",
    "REASON_RELEASE_FAILED",
    "REASON_START_TIMED_OUT",
    "REASON_STORE_UNREACHABLE",
    "REASON_VOLUME_MISSING",
    "REASON_VOLUME_REPLACED",
    "files_not_saved_view",
    "projected_idle_release",
    "session_container_lifecycle",
]
