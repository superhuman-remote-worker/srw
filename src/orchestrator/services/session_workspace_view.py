"""What a Session's container workspace is doing, as the public Session shows it.

:func:`session_container_lifecycle` reads the thread row as the store returns
it, before the projection strips private state, and answers the public field
``container_lifecycle``: the shape of a job's ``workspace_lifecycle``
(``{"state", "since", "reason_code", "idle_expires_at", "next_retry_at"}``),
or None. It holds nothing from the row but the state, a time and a fixed
reason code. Pure: no I/O, no other service; it never raises.

:func:`projected_idle_release` is the one test of a pending idle release that
both the view and the projection's strip of the release's records use, so the
two cannot disagree.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from orchestrator.services.ssh_gateway_targets import workspace_restore_on_its_way
from shared.session_retirement import (
    CLAIM_RETIREMENT_KEY,
    WORKSPACE_RETIREMENT_PENDING_KEY,
)

#: A wake whose restore Pod the cluster refused waits for its next try.
REASON_CLUSTER_REFUSED = "cluster_refused"
#: An idle release held after failing past its point of no return.
REASON_RELEASE_FAILED = "release_failed"
#: The same, when its last failure was the snapshot store's.
REASON_STORE_UNREACHABLE = "store_unreachable"

#: The release's record of its failures past its point of no return
#: (``PostgresDB.count_stateless_thread_idle_release_failure``).
_IDLE_RELEASE_KEY = "idle_release"
#: The count of restore creations given back after the cluster refused their
#: Pod, for one released Pod
#: (``PostgresDB.give_back_refused_stateless_restore_creation``;
#: ``container_provisioner.WORKSPACE_RESTORE_REFUSALS_KEY``).
_RESTORE_REFUSALS_KEY = "restore_refusals"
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
    is the parsed root. The projection strips the release's records exactly
    when this answers a marker.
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
       Pod has been accepted yet (the record is not ``created``); an awake Session
       whose record is still asleep (woken, its restore not armed yet):
       ``waking``.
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
            return _view(
                "waking",
                reason_code=(
                    REASON_CLUSTER_REFUSED if _restore_refused(workspace) else None
                ),
            )
        if asleep:
            return _view("waking")
    return None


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


def _restore_refused(workspace: Mapping[str, Any]) -> bool:
    """The cluster refused a Pod for the restore that is armed now.

    Counted for the released Pod this creation replaces; a count left from
    the wake of an earlier released Pod is not this restore's. Once the record
    is ``created`` the cluster has accepted a retry's Pod (``created`` is
    written only then), so the refusal no longer holds, although the count
    stays until the creation completes. ``attempted`` is no test: a refused
    creation stays attempted through its pause.
    """
    if workspace.get("status") == "created":
        return False
    refusals = workspace.get(_RESTORE_REFUSALS_KEY)
    creation = workspace.get(_RUNTIME_CREATION_KEY)
    if not isinstance(refusals, Mapping) or not isinstance(creation, Mapping):
        return False
    count = refusals.get("count")
    replaces_uid = creation.get("replaces_uid")
    return (
        isinstance(count, int)
        and not isinstance(count, bool)
        and count >= 1
        and isinstance(replaces_uid, str)
        and bool(replaces_uid)
        and refusals.get("replaces_uid") == replaces_uid
    )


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
    "REASON_RELEASE_FAILED",
    "REASON_STORE_UNREACHABLE",
    "projected_idle_release",
    "session_container_lifecycle",
]
