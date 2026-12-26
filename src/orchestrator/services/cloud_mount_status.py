"""What a session's cloud mounts are doing, for the user and the agent (D7).

A mount that does not come up never blocks the workspace: the workspace
starts, the mount is marked unavailable, and the reason reaches the user
(owner, 2026-10-09). The state lives in ``threads.metadata.cloud_mount_status``::

    {
      "version": 1,
      "fingerprint": <the Pod's recorded plan>,
      "runtime_incarnation": <the Pod's UID>,
      "updated_at": <ISO time>,
      "notice": null | "agent_outdated",
      "mounts": {<name>: {mount_kind, target_path, access, state, reason,
                          reported_by, updated_at}},
      "excluded": [{source_ref, mount_kind, reason, detail?, level?}]
    }

Two writers, never more:

* the **orchestrator**, when it publishes a Pod: every planned mount
  ``pending``, every row the plan left out under ``excluded`` (a Pod on the
  in-workspace path clears the record); and ``notice: agent_outdated`` when
  an agent image from before the in-pod plane attaches. Under the sync
  driver (``CLOUD_WORKSPACE_DRIVER=sync``), which mounts nothing, the
  workspace delivery keeps a record of no Pod (``fingerprint: null``) whose
  ``excluded`` names every attached cloud folder the sync does not deliver
  (:func:`record_sync_exclusions`); on the in-workspace path (a VM, a Pod
  without a recorded plan) the same record names what its mount set left
  out;
* the **agent**, after it reads the supervisor's status files: ``mounted``
  or ``unavailable`` with a reason (:func:`report_entries` checks every
  field against the plan and the closed reason set).

A report is merged only into the record of the same plan fingerprint, so an
agent of an earlier Pod cannot overwrite its successor's state. Nothing here
carries a remote's own words: states and reasons are closed sets.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

from orchestrator.services.cloud_mount_sidecar import UNAVAILABLE_REASONS
from shared.runtime.services.cloud_mount import mount_state_name, mount_state_names
from shared.runtime.services.cloud_mount.pending_uploads import (
    put_aside_list,
    with_put_aside,
)

logger = logging.getLogger(__name__)

STATUS_KEY = "cloud_mount_status"
MOUNT_STATES = frozenset({"pending", "mounted", "unavailable"})
NOTICES = frozenset({"agent_outdated"})
#: The record's ``delivery`` for a Virtual Session, whose folders the agent
#: process reaches through explicit operations and no Pod mounts
#: (features/cloud_folders_on_virtual_sessions.md § Status). Absent on a
#: Pod's record.
REMOTE_DELIVERY = "remote"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def initial_status(
    recorded: Mapping[str, Any], runtime_incarnation: str, *, now: str | None = None
) -> dict[str, Any]:
    """The orchestrator's record for a freshly created Pod."""
    stamp = now or _now()
    return {
        "version": 1,
        "fingerprint": recorded.get("fingerprint"),
        "runtime_incarnation": runtime_incarnation,
        "updated_at": stamp,
        "notice": None,
        "mounts": {
            str(mount.get("name")): {
                "mount_kind": mount.get("mount_kind"),
                "target_path": mount.get("target_path"),
                "access": mount.get("access"),
                "state": "pending",
                "reason": None,
                "reported_by": "orchestrator",
                "updated_at": stamp,
            }
            for mount in recorded.get("mounts") or []
        },
        "excluded": [
            {
                key: entry.get(key)
                for key in ("source_ref", "mount_kind", "reason", "detail", "level")
                if entry.get(key) is not None
            }
            for entry in recorded.get("excluded") or []
        ],
    }


def report_entries(
    recorded: Mapping[str, Any],
    reports: Any,
    *,
    now: str | None = None,
) -> dict[str, dict[str, Any]]:
    """Mount entries from an agent's report, checked against the plan.

    Raises ``ValueError`` for a mount the plan does not name, a state or a
    reason outside the closed sets, or a reason on a mounted mount.
    """
    if not isinstance(reports, list) or len(reports) > 64:
        raise ValueError("mounts must be a list")
    planned = {str(mount.get("name")): mount for mount in recorded.get("mounts") or []}
    stamp = now or _now()
    entries: dict[str, dict[str, Any]] = {}
    for report in reports:
        if not isinstance(report, Mapping):
            raise ValueError("a mount report must be an object")
        name = report.get("name")
        state = report.get("state")
        reason = report.get("reason")
        if not isinstance(name, str) or name not in planned:
            raise ValueError("the report names a mount the plan does not")
        if state not in MOUNT_STATES:
            raise ValueError("unknown mount state")
        if state == "unavailable":
            if reason not in UNAVAILABLE_REASONS:
                raise ValueError("unknown unavailable reason")
        elif reason is not None:
            raise ValueError("only an unavailable mount has a reason")
        mount = planned[name]
        entries[name] = {
            "mount_kind": mount.get("mount_kind"),
            "target_path": mount.get("target_path"),
            "access": mount.get("access"),
            "state": state,
            "reason": reason,
            "reported_by": "agent",
            "updated_at": stamp,
        }
    return entries


async def record_files_put_aside(
    store: Any, thread_id: str, said: Any, *, mounted: bool = False
) -> tuple[bool, list[dict[str, Any]]] | None:
    """Keep what the agent of a running Session ``said`` that the home folder
    has (``put_aside_list``). That is the whole of it, so what is not there any
    more goes from the thread's record; a list that is older than the record's,
    or has no time, only adds. What an End gave up is none of it, and stays.
    Files that wait for their folder's next client (``waits``) stay unless it
    runs now (``mounted``), or the folder was detached and they were put aside.

    Whether that is news, and what the home folder has by the record now. None
    for an unknown thread. Raises ``ValueError`` for a list that cannot be one.
    """
    listed = put_aside_list(said)
    found = listed["folders"]

    def change(known: list[dict[str, Any]], newest: bool) -> list[dict[str, Any]]:
        places = {entry.get("kept_in") for entry in known}
        moved = mount_state_names(
            entry["folder"] for entry in found if entry["kept_in"] not in places
        )

        # Without a time, it is what this attach has just moved.
        late = listed["listed_at"] is not None and not newest

        def stays(entry: Mapping[str, Any]) -> bool:
            if not entry.get("waits") or late:
                return not entry.get("kept_in")
            if mounted and newest:
                return False
            return mount_state_name(entry.get("folder") or "") not in moved

        return [*filter(stays, known), *with_put_aside(known, found, newest=newest)]

    changed = await store.change_thread_cloud_uploads_lost(
        thread_id, change, listed_at=listed["listed_at"]
    )
    if changed is None:
        return None
    before, after = changed
    return before != after, [entry for entry in after if entry.get("kept_in")]


def remote_status(
    plan: Mapping[str, Any], runtime_incarnation: str, *, now: str | None = None
) -> dict[str, Any]:
    """The orchestrator's record of a Virtual Session's cloud folders, written
    at each claim the planner serves (``delivery: remote``): every bound
    folder ``pending`` until the agent's first probe reports it ``mounted``
    or ``unavailable``, and every row the plan left out under ``excluded``.
    ``plan`` is the planner's non-secret body (``fingerprint``, ``mounts``,
    ``excluded``); ``runtime_incarnation`` names the claim, so a report from
    an earlier claim's executor changes nothing."""
    status = initial_status(plan, runtime_incarnation, now=now)
    status["delivery"] = REMOTE_DELIVERY
    return status


def recorded_remote_plan(metadata: Mapping[str, Any]) -> dict[str, Any] | None:
    """The plan a Virtual Session's current record names, in the shape
    :func:`report_entries` reads (``fingerprint``, ``runtime_incarnation``,
    ``mounts`` with ``name``), or ``None`` for any other record."""
    status = metadata.get(STATUS_KEY) if isinstance(metadata, Mapping) else None
    if not isinstance(status, Mapping) or status.get("delivery") != REMOTE_DELIVERY:
        return None
    fingerprint = status.get("fingerprint")
    incarnation = status.get("runtime_incarnation")
    mounts = status.get("mounts")
    if (
        not isinstance(fingerprint, str)
        or not isinstance(incarnation, str)
        or not isinstance(mounts, Mapping)
    ):
        return None
    return {
        "fingerprint": fingerprint,
        "runtime_incarnation": incarnation,
        "mounts": [
            {
                "name": name,
                "mount_kind": entry.get("mount_kind"),
                "target_path": entry.get("target_path"),
                "access": entry.get("access"),
            }
            for name, entry in mounts.items()
            if isinstance(entry, Mapping)
        ],
    }


async def record_remote_plan(
    store: Any, thread_id: str, status: Mapping[str, Any] | None
) -> bool:
    """Write a Virtual Session's record (``None`` clears it). Best effort:
    False when the store cannot, never raises."""
    setter = getattr(type(store), "set_thread_cloud_mount_status", None)
    if not callable(setter):
        return False
    try:
        return bool(await setter(store, thread_id, dict(status) if status else None))
    except Exception:
        logger.warning(
            "Thread %s: could not record its cloud folders' plan",
            thread_id,
            exc_info=True,
        )
        return False


async def record_pod(
    store: Any,
    thread_id: str,
    recorded: Mapping[str, Any] | None,
    runtime_incarnation: str,
) -> bool:
    """Record a new Pod's plan as its initial state (``None`` clears it)."""
    setter = getattr(type(store), "set_thread_cloud_mount_status", None)
    if not callable(setter):
        return True
    status = (
        initial_status(recorded, runtime_incarnation) if recorded is not None else None
    )
    return bool(await setter(store, thread_id, status))


def sync_status(
    excluded: list[Mapping[str, Any]], *, now: str | None = None
) -> dict[str, Any]:
    """A record of no Pod: no plan, no mount it tracks, and every attached
    cloud folder that was left out (the sync driver's, or an in-workspace
    mount set's), with the level it would have bound at once resolved."""
    return {
        "version": 1,
        "fingerprint": None,
        "runtime_incarnation": None,
        "updated_at": now or _now(),
        "notice": None,
        "mounts": {},
        "excluded": [
            {
                key: entry.get(key)
                for key in (
                    "source_ref",
                    "mount_kind",
                    "reason",
                    "detail",
                    "level",
                    "title",
                )
                if entry.get(key)
            }
            for entry in excluded
        ],
    }


async def record_sync_exclusions(
    store: Any,
    thread_id: str,
    metadata: Mapping[str, Any] | None,
    excluded: list[Mapping[str, Any]],
) -> None:
    """Keep a record of no Pod current (:func:`sync_status`): written only
    when what it names changed, removed when nothing is left out. Best
    effort, never raises: the delivery it rides on must not fail."""
    setter = getattr(type(store), "set_thread_cloud_mount_status", None)
    if not callable(setter):
        return
    current = metadata.get(STATUS_KEY) if isinstance(metadata, Mapping) else None
    status = sync_status(excluded) if excluded else None
    if status is None:
        unchanged = current is None
    else:
        unchanged = (
            isinstance(current, Mapping)
            and current.get("fingerprint") is None
            and not current.get("mounts")
            and current.get("excluded") == status["excluded"]
        )
    if unchanged:
        return
    try:
        await setter(store, thread_id, status)
    except Exception:
        logger.warning(
            "Thread %s: could not record the cloud folders it left out",
            thread_id,
            exc_info=True,
        )


async def record_report(
    store: Any,
    thread_id: str,
    *,
    fingerprint: str,
    runtime_incarnation: str,
    entries: Mapping[str, Mapping[str, Any]],
) -> bool:
    """Merge an up-to-date agent's report into its own Pod's record; it also
    clears an ``agent_outdated`` notice an older agent left."""
    merge = getattr(type(store), "merge_thread_cloud_mount_status", None)
    if not callable(merge):
        return False
    return bool(
        await merge(
            store,
            thread_id,
            fingerprint=fingerprint,
            runtime_incarnation=runtime_incarnation,
            mounts=dict(entries),
            notice=None,
            updated_at=_now(),
            clear_notice=True,
        )
    )


async def record_agent_outdated(
    store: Any, thread_id: str, sidecar_payload: Mapping[str, Any]
) -> None:
    """Best effort, never raises: the poll it rides on must not fail."""
    fingerprint = sidecar_payload.get("fingerprint")
    incarnation = sidecar_payload.get("runtime_incarnation")
    merge = getattr(type(store), "merge_thread_cloud_mount_status", None)
    if (
        not isinstance(fingerprint, str)
        or not isinstance(incarnation, str)
        or not callable(merge)
    ):
        return
    try:
        await merge(
            store,
            thread_id,
            fingerprint=fingerprint,
            runtime_incarnation=incarnation,
            mounts={},
            notice="agent_outdated",
            updated_at=_now(),
        )
    except Exception:
        logger.warning(
            "Thread %s: could not record an outdated agent's cloud mounts",
            thread_id,
            exc_info=True,
        )
    logger.warning(
        "Thread %s: an agent without in-pod plane support attached to a Pod "
        "whose cloud mounts come from its sidecars; it gets no cloud payload",
        thread_id,
    )


__all__ = [
    "MOUNT_STATES",
    "NOTICES",
    "REMOTE_DELIVERY",
    "STATUS_KEY",
    "initial_status",
    "record_agent_outdated",
    "record_pod",
    "record_remote_plan",
    "record_report",
    "record_sync_exclusions",
    "recorded_remote_plan",
    "remote_status",
    "report_entries",
    "sync_status",
]
