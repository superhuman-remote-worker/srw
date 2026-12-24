"""How long the S3 archive of an ended Job and of an ended Session is kept.

One ``system_settings`` row with two numbers, in days. ``0`` keeps for ever.
These numbers decide what is deleted, so when in doubt they say "keep": a
stored or chart value that is not a whole number in range reads as 0. Only a
number nobody has set gets its default: Jobs follow the chart
(``SNAPSHOT_RETENTION_DAYS``, 90 without it), Sessions are kept.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any

#: ``system_settings`` key of the retention setting.
SYSTEM_SETTING_KEY = "snapshot_retention"

MAX_RETENTION_DAYS = 3650
DEFAULT_ENDED_JOB_DAYS = 90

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
