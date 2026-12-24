"""The automatic new starts of a job's workspace that ran out of time.

A workspace start whose frozen window ran out stops in startup attention
(``ssh_deadline``, ``readiness_deadline``, ``pull_deadline``). Its Pod is
often healthy: a slow orchestrator or a slow node missed the window. SRW then
does what a person's Resume does, by itself, at most
:func:`workspace_start_retry_limit` times per start of the job; after that the
job waits for a person.

The count lives in ``jobs.context`` under :data:`WORKSPACE_START_RETRY_KEY`:
``count``, the ``reservation_id`` of the start counted last, its
``reason_code`` and ``at``. It is written under the job's row lock, in the
transaction that decides the retry, so it survives a restart and a second
replica counts the same start only once. The Ready writer and a person's
Resume of a start that ran out of time remove it: the next start counts
afresh.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from typing import Any

from orchestrator.database.container_startup_stage import WorkspaceCreationView

#: Startup attention a new Pod can fix. The other reasons (an invalid image or
#: configuration, a process that exited, a failed network check) would end the
#: same way again.
RETIRABLE_STARTUP_ATTENTION_REASONS: frozenset[str] = frozenset(
    {"ssh_deadline", "readiness_deadline", "pull_deadline"}
)

WORKSPACE_START_RETRY_KEY = "_workspace_start_retry"

WORKSPACE_START_RETRIES_ENV = "WORKSPACE_START_RETRIES"
DEFAULT_WORKSPACE_START_RETRIES = 2


def workspace_start_retry_limit() -> int:
    """How often a start that ran out of time is repeated without a person.

    ``WORKSPACE_START_RETRIES`` (chart ``workspace.startRetries``), read on
    every call: 2 when unset or unreadable, 0 for never.
    """

    raw = os.environ.get(WORKSPACE_START_RETRIES_ENV, "").strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_WORKSPACE_START_RETRIES
    return value if value >= 0 else DEFAULT_WORKSPACE_START_RETRIES


def start_retries_used(record: Any) -> int:
    """How many automatic new starts a job's record counts."""

    count = record.get("count") if isinstance(record, Mapping) else None
    return count if type(count) is int and count > 0 else 0


def retry_names_start(record: Any, reservation_id: Any) -> bool:
    """Whether the last counted retry replaces exactly this start."""

    return isinstance(record, Mapping) and str(
        record.get("reservation_id") or ""
    ) == str(reservation_id)


def with_start_retries(
    view: WorkspaceCreationView, record: Any, *, reservation_id: Any, limit: int
) -> WorkspaceCreationView:
    """Say in a job's public startup view how often SRW started it again by
    itself and how often it still will.

    ``automatic_retries_left`` is 0 in an attention that no new Pod fixes, so
    ``state: attention`` with 0 left means: this waits for a person. A retry
    that is decided but whose old Pod is still there is not made yet.
    """

    used = start_retries_used(record)
    if used and retry_names_start(record, reservation_id):
        used -= 1
    fixable = (
        view["state"] != "attention"
        or view["reason_code"] in RETIRABLE_STARTUP_ATTENTION_REASONS
    )
    return {
        **view,
        "automatic_retries": used,
        "automatic_retries_left": max(0, limit - used) if fixable else 0,
    }
