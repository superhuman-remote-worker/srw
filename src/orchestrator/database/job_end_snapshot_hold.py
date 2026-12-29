"""The hold a finished job's request puts on its workspace's cleanup intent.

When a job ends, is cancelled or fails, the request that ends it reads a
snapshot of the Pod's home folder over SSH and then tears the workspace down.
The background clean-up (the lifecycle tick's replay of pending cleanup
intents) must leave that workspace alone during the read, or it deletes the
Pod under it and the home folder is lost.

The hold lives in ``eligible_after`` of
``managed_repository_workspace_cleanup_intents`` (migration 0198,
``TIMESTAMPTZ NOT NULL DEFAULT now()``). Nothing read or wrote that column
before; only the request that ends a job writes it now, and only for an
intent the terminal-status trigger admitted. :func:`job_end_snapshot_hold_sql`
is TRUE for such an unsettled ``job``/``workspace_container`` intent when

* the request's lease lies in the future (``eligible_after > now()``), or
* the workspace was ``ready`` at the status change (at a second end of the
  same Pod, the clean-up that left it at the first one wrote
  ``retiring_process_zero`` over that), nothing has written the hold since
  (``eligible_after <= next_attempt_at``: the trigger's INSERT sets both to
  the same ``now()``, its UPDATE moves only ``next_attempt_at`` to ``now()``)
  and the admission is younger than
  :data:`JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS`.

The request writes a lease right before its read, renews it while it reads,
and puts it back (to a time past ``next_attempt_at`` and not in the future)
when its teardown returns. The clean-up's list leaves a held intent out, and
its guarded reconcile reads the predicate again under the mutation guard. A
workspace whose files could not be saved stays held for days
(:mod:`orchestrator.database.unsaved_workspace`); no request puts that hold
back. A clean-up that takes over from a request that was cut off during its read,
or from a Cancel that was cut off before it, keeps the workspace in the same way
instead of deleting it. The predicate is never TRUE for a Session's intent, an
IDE intent or an intent the trigger did not admit.

The bounds, each with its minimum and why:

* :data:`JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS` (600): at least the longest
  healthy gap from the status change to the start of the read. A pinned
  cancel signals the agent first (up to 130 seconds) and tears its children
  down before the parent (100 to 400 seconds each). A job end with no request
  behind it, or whose request died before its read, is taken over at most
  this long plus one lifecycle tick after the status change. Owner decision:
  raise it above the S36 command lease (900 seconds) plus the finalizer's
  poll if a dead S36 command should be retried before the clean-up takes
  over.
* :data:`JOB_END_SNAPSHOT_LEASE_SECONDS` (300): at least the renewal interval
  plus the longest time one renewal can take to commit (a pool connection and
  asyncpg's 60-second command timeout) plus a margin for an event-loop stall,
  about 90 seconds. 300 is the cleanup claim's own lease. A request that died
  during its read is taken over at most this long plus one tick after its
  last renewal.
* :data:`JOB_END_SNAPSHOT_RENEW_SECONDS` (30): a tenth of the lease, so one
  single-row UPDATE per ending job every 30 seconds.
* :data:`JOB_END_SNAPSHOT_HOLD_MAX_SECONDS` (3600): at least the longest
  healthy read: the SSH read's own bound ``SNAPSHOT_CAPTURE_TIMEOUT_S``
  (300 by default), the verify (120) and the upload, with room for an
  operator who raises the capture timeout. A request whose read hangs on a
  live event loop is taken over at most this long plus one renewal interval
  (the ceiling is checked after each wait) plus the lease plus one tick after
  its read began.

:data:`STALE_CAPTURE_SECONDS` (3900, the ceiling plus the lease) is how long
after the proven deletion of a finished job's Pod a snapshot record that
still reads ``capturing`` keeps blocking the repair of the job's leftover
completion admission (``select_settled_container_completion_leftover``). A
capture reads only from a live Pod, so a capture that produced bytes began
before that deletion and is past its healthy end this long after it; a
record still at ``capturing`` then is one a crash or a cancellation left.

Standard library only: the database layer and the services both read it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime

JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS = 600
JOB_END_SNAPSHOT_LEASE_SECONDS = 300
JOB_END_SNAPSHOT_RENEW_SECONDS = 30
JOB_END_SNAPSHOT_HOLD_MAX_SECONDS = 3600
STALE_CAPTURE_SECONDS = (
    JOB_END_SNAPSHOT_HOLD_MAX_SECONDS + JOB_END_SNAPSHOT_LEASE_SECONDS
)

_SQL_ALIAS = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class JobEndCleanupHoldWrite:
    """One write of the request's lease.

    ``held_until`` is the intent's ``eligible_after`` after the write;
    ``was_held`` says whether the clean-up was already held off before it.
    """

    held_until: datetime
    was_held: bool


def job_end_snapshot_hold_sql(alias: str) -> str:
    """SQL that is TRUE while the request that ended a job holds the
    cleanup intent ``alias`` for its snapshot read; never NULL."""

    if not isinstance(alias, str) or _SQL_ALIAS.fullmatch(alias) is None:
        raise ValueError("job-end snapshot hold alias must be a plain SQL name")
    admission_hold = int(JOB_END_SNAPSHOT_ADMISSION_HOLD_SECONDS)
    return (
        f"COALESCE(({alias}.owner_kind = 'job' "
        f"AND {alias}.scope = 'workspace_container' "
        f"AND {alias}.settled_at IS NULL "
        f"AND {alias}.lifecycle_fingerprint ->> 'admitted_by' = "
        "'terminal_owner_transition' "
        f"AND ({alias}.eligible_after > now() "
        f"OR ({alias}.lifecycle_fingerprint ->> 'runtime_status' "
        "IN ('ready', 'retiring_process_zero') "
        f"AND {alias}.eligible_after <= {alias}.next_attempt_at "
        f"AND {alias}.next_attempt_at > now() - "
        f"make_interval(secs => {admission_hold})))), FALSE)"
    )
