"""How long the S3 archive of an ended Job and of an ended Session is kept.

One ``system_settings`` row with two numbers, in days. ``0`` keeps for ever.
These numbers decide what is deleted, so when in doubt they say "keep": a
stored or chart value that is not a whole number in range reads as 0. Only a
number nobody has set gets its default: Jobs follow the chart
(``SNAPSHOT_RETENTION_DAYS``, 90 without it), Sessions are kept.

The archive of a Job lives as long as its unfinished Job, whatever its age: it
may be the only copy of the workspace. The days count from the Job's end. The
clean-up (``PostgresDB.mark_snapshot_expired``) and the date the Job API shows
(:func:`snapshot_kept_until`) read :func:`snapshot_retention_start`, so they
cannot disagree.
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from typing import Any

from orchestrator.database.unsaved_workspace import unsaved_workspace_record

#: ``system_settings`` key of the retention setting.
SYSTEM_SETTING_KEY = "snapshot_retention"

MAX_RETENTION_DAYS = 3650
DEFAULT_ENDED_JOB_DAYS = 90

FINISHED = frozenset({"completed", "failed", "cancelled"})

#: How a read of a Job's row brings the stored setting along, and under which
#: name (:func:`ended_job_days`).
SETTING_COLUMN = "_snapshot_retention"
SETTING_SQL = (
    "(SELECT jsonb_build_object('value', value) FROM system_settings "
    f"WHERE key = '{SYSTEM_SETTING_KEY}') AS {SETTING_COLUMN}"
)

_KEEP_FOR_EVER = 0
_KEYS = ("ended_job_days", "ended_session_days")


class SessionArchiveExpired(Exception):
    """The Session needs its archive to resume, and the archive was removed."""


def _is_valid(days: Any) -> bool:
    return (
        isinstance(days, int)
        and not isinstance(days, bool)
        and 0 <= days <= MAX_RETENTION_DAYS
    )


def _default_ended_job_days() -> int:
    raw = os.environ.get("SNAPSHOT_RETENTION_DAYS")
    if raw is None:
        return DEFAULT_ENDED_JOB_DAYS
    try:
        days = int(raw)
    except ValueError:
        return _KEEP_FOR_EVER
    return days if _is_valid(days) else _KEEP_FOR_EVER


def normalize_settings(value: Any) -> dict[str, int]:
    """The effective numbers for the stored ``value``, always both keys.

    A missing key gets its default. Everything that is present and invalid
    reads 0, also a ``value`` that is no mapping at all (``None`` included):
    for "there is no row" use :func:`settings_from_row`.
    """
    if not isinstance(value, Mapping):
        return dict.fromkeys(_KEYS, _KEEP_FOR_EVER)
    settings = {
        "ended_job_days": _default_ended_job_days(),
        "ended_session_days": _KEEP_FOR_EVER,
    }
    for key in _KEYS:
        if key in value:
            settings[key] = value[key] if _is_valid(value[key]) else _KEEP_FOR_EVER
    return settings


def settings_from_row(row: Mapping[str, Any] | None) -> dict[str, int]:
    """The effective numbers for a ``system_settings`` row; no row → defaults."""
    return normalize_settings({} if row is None else row.get("value"))


def ended_job_days(job: Mapping[str, Any]) -> int:
    """The days for ended Jobs that were read beside this row
    (:data:`SETTING_SQL`); 0, keep, for a row that was read without them."""
    if SETTING_COLUMN not in job:
        return _KEEP_FOR_EVER
    return settings_from_row(_object(job[SETTING_COLUMN]))["ended_job_days"]


def unreadable_periods(row: Mapping[str, Any] | None) -> list[str]:
    """The numbers of a ``system_settings`` row that read 0, "keep for ever",
    only because what is stored is no valid number."""
    if row is None:
        return []
    value = row.get("value")
    if not isinstance(value, Mapping):
        return list(_KEYS)
    return [key for key in _KEYS if key in value and not _is_valid(value[key])]


def settings_problem(body: Mapping[str, Any]) -> str | None:
    """Why an admin's settings body is invalid, or ``None``."""
    unknown = sorted(set(body) - set(_KEYS))
    if unknown:
        return f"unknown setting(s): {', '.join(unknown)}"
    if not body:
        return f"send at least one of {', '.join(_KEYS)}"
    for key, days in body.items():
        if not _is_valid(days):
            return f"{key} must be a whole number from 0 to {MAX_RETENTION_DAYS}"
    return None


def _moment(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _object(value: Any) -> Any:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value


def _context(job: Mapping[str, Any]) -> Mapping[str, Any]:
    context = _object(job.get("context"))
    return context if isinstance(context, Mapping) else {}


def _snapshot(job: Mapping[str, Any]) -> Mapping[str, Any]:
    snapshot = _context(job).get("snapshot")
    return snapshot if isinstance(snapshot, Mapping) else {}


def _files_may_be_saved_again(context: Mapping[str, Any]) -> bool:
    """Whether files of ended work are still somewhere else, so that an older
    archive must stay. The one place for such markers of a Job."""
    vm = context.get("vm")
    return (
        # The disk of its VM was kept: nobody proved its files saved.
        (isinstance(vm, Mapping) and vm.get("rootdisk") == "kept")
        # The volume of its container was kept, for the same reason, or it is
        # still there: until it is gone, its files may be saved once more.
        or "final_save" in context
        # Its workspace was kept without a volume.
        or unsaved_workspace_record(context) is not None
    )


def snapshot_retention_start(job: Mapping[str, Any]) -> datetime | None:
    """When the retention of a finished job's snapshot began; None keeps it.

    ``job`` is the row: status, context, completed_at and updated_at. None
    while the job is not finished, when a person pinned the snapshot, while one
    is written or the job's last files may still be saved, and when the job's
    end is not known.
    ``failed_at`` is not used: it keeps the *first* failure of a job that was
    resumed. A failed or cancelled job counts from its last change, which is
    never before its end. Files that were saved after the job's end count from
    then.
    """
    status, snapshot = str(job.get("status") or ""), _snapshot(job)
    if (
        status not in FINISHED
        or snapshot.get("pinned")
        or snapshot.get("status") == "capturing"
        or _files_may_be_saved_again(_context(job))
    ):
        return None
    ended_at = _moment(job.get("completed_at")) if status == "completed" else None
    ended_at = ended_at or _moment(job.get("updated_at"))
    if ended_at is None:
        return None
    saved_at = _moment(snapshot.get("created_at"))
    return max(ended_at, saved_at) if saved_at is not None else ended_at


def snapshot_kept_until(job: Mapping[str, Any], days: int) -> str | None:
    """The date the job API shows; None without a saved snapshot to lose, and
    when snapshots are kept for ever (0 days)."""
    if days <= 0 or _snapshot(job).get("status") != "available":
        return None
    start = snapshot_retention_start(job)
    return (start + timedelta(days=days)).isoformat() if start is not None else None
