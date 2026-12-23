"""How long the saved files (the snapshot) of a job are kept.

A snapshot lives as long as its unfinished job, whatever its age: it may be
the only copy of the workspace. ``SNAPSHOT_RETENTION_DAYS`` (chart value
``s3.snapshotRetentionDays``) counts from the job's end. Snapshots of Sessions
are not touched here: they go when the Session is deleted for good.

The clean-up (``SnapshotService.run_gc``) and the date the job API shows
(``snapshot_kept_until``) read the same function, so they cannot disagree.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

FINISHED = frozenset({"completed", "failed", "cancelled"})


def snapshot_retention_days() -> int:
    return int(os.environ.get("SNAPSHOT_RETENTION_DAYS", "90"))


def _moment(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _snapshot(job: Mapping[str, Any]) -> Mapping[str, Any]:
    context = job.get("context")
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except ValueError:
            return {}
    snapshot = context.get("snapshot") if isinstance(context, Mapping) else None
    return snapshot if isinstance(snapshot, Mapping) else {}


def snapshot_retention_start(job: Mapping[str, Any]) -> datetime | None:
    """When the retention of a finished job's snapshot began; None keeps it.

    ``job`` is the row: status, context, completed_at and updated_at. None
    while the job is not finished, when a person pinned the snapshot, and when
    the job's end is not known. ``failed_at`` is not used: it keeps the *first*
    failure of a job that was resumed. A failed or cancelled job counts from
    its last change, which is never before its end. Files that were saved after
    the job's end count from then.
    """
    status, snapshot = str(job.get("status") or ""), _snapshot(job)
    if status not in FINISHED or snapshot.get("pinned"):
        return None
    ended_at = _moment(job.get("completed_at")) if status == "completed" else None
    ended_at = ended_at or _moment(job.get("updated_at"))
    if ended_at is None:
        return None
    saved_at = _moment(snapshot.get("created_at"))
    return max(ended_at, saved_at) if saved_at is not None else ended_at


def snapshot_kept_until(job: Mapping[str, Any]) -> str | None:
    """The date the job API shows; None without a saved snapshot to lose."""
    if _snapshot(job).get("status") != "available":
        return None
    start = snapshot_retention_start(job)
    if start is None:
        return None
    try:
        return (start + timedelta(days=snapshot_retention_days())).isoformat()
    except (ValueError, OverflowError):
        # An unusable setting: the clean-up deletes nothing either.
        return None
