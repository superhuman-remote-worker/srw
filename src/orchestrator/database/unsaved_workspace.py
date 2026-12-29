"""The workspace of a finished job whose files could not be saved.

A job's end takes a last snapshot of its container workspace and then deletes
it. When no snapshot could be taken (the capture failed twice, the snapshot
store does not answer, the workspace cannot be reached, a restart cut the job's
end off), the workspace is the only copy of files that were never pushed. SRW
then keeps it, tries to save it again with growing waits, and deletes it only
once it is saved, once :func:`unsaved_workspace_keep_days` have passed, or with
the job.

Two things say so, written together under the job's row lock:

* ``jobs.context`` holds a record under :data:`UNSAVED_WORKSPACE_KEY`:
  ``runtime_incarnation`` (the Pod it is about), ``since``, ``reason_code``,
  ``attempts``, ``next_try_at`` (null: no try is left before ``kept_until``),
  ``kept_until`` (null: until the job is deleted) and ``let_go`` (true: saved
  or given up, only the deletion is left). The job API shows it as
  ``workspace_lifecycle`` (``container_lifecycle_view``) until it is let go.
* ``eligible_after`` of the job's cleanup intent holds the background
  clean-up off until then: it is the hold the request that ended the job
  writes during its snapshot read
  (:mod:`orchestrator.database.job_end_snapshot_hold`), and every background
  path reads it. When it runs out, the clean-up deletes the workspace as it
  always did. Nothing here deletes anything.

A workspace on a volume is never kept: its files stay on the volume, which
goes only once they are saved (:mod:`orchestrator.services.job_final_save`).
"""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY

UNSAVED_WORKSPACE_KEY = "_unsaved_workspace"

UNSAVED_WORKSPACE_KEEP_DAYS_ENV = "WORKSPACE_UNSAVED_KEEP_DAYS"
DEFAULT_UNSAVED_WORKSPACE_KEEP_DAYS = 7

#: The waits between the tries: 5 and 30 minutes, 2 and 8 hours, then a day.
#: One try reads the whole home folder, so a store that stays broken must not
#: be asked often.
UNSAVED_WORKSPACE_WAITS_SECONDS = (300, 1800, 7200, 28800, 86400)

#: While a try runs, the job is due again only after this long: past the
#: longest healthy read (``JOB_END_SNAPSHOT_HOLD_MAX_SECONDS`` and its lease).
#: A try cut off by a restart is repeated then.
UNSAVED_WORKSPACE_TRY_SECONDS = 3900

SNAPSHOT_FAILED = "snapshot_failed"
SNAPSHOT_STORE_UNAVAILABLE = "snapshot_store_unavailable"
WORKSPACE_UNREACHABLE = "workspace_unreachable"

_FINISHED = ("completed", "failed", "cancelled")
_GONE = frozenset({"deleted", "released"})
#: Where "until the job is deleted" lies in ``eligible_after``.
_FOR_GOOD = timedelta(days=36500)

_JOB_END_INTENT = (
    "intent.owner_kind = 'job' AND intent.scope = 'workspace_container' "
    "AND intent.settled_at IS NULL "
    "AND intent.lifecycle_fingerprint ->> 'admitted_by' = "
    "'terminal_owner_transition'"
)


def unsaved_workspace_keep_days() -> int:
    """How long a workspace that could not be saved is kept, in days.

    ``WORKSPACE_UNSAVED_KEEP_DAYS`` (chart ``workspace.unsavedKeepDays``),
    read on every call: 7 when unset or unreadable, 0 for until the job is
    deleted.
    """

    raw = os.environ.get(UNSAVED_WORKSPACE_KEEP_DAYS_ENV, "").strip()
    try:
        value = int(raw)
    except ValueError:
        return DEFAULT_UNSAVED_WORKSPACE_KEEP_DAYS
    return value if value >= 0 else DEFAULT_UNSAVED_WORKSPACE_KEEP_DAYS


def unsaved_workspace_record(context: Any) -> dict[str, Any] | None:
    """The record of a job's kept workspace, while that workspace is there.

    None without a record, and for one that names another Pod than the job's
    workspace or a workspace that is gone: a leftover.
    """

    context = _decoded(context)
    record = context.get(UNSAVED_WORKSPACE_KEY)
    workspace = context.get("workspace_container")
    if not isinstance(record, Mapping) or not isinstance(workspace, Mapping):
        return None
    runtime = record.get("runtime_incarnation")
    if (
        not runtime
        or runtime != workspace.get("_runtime_incarnation")
        or workspace.get("status") in _GONE
    ):
        return None
    return dict(record)


def _next_try(attempts: int, now: datetime, kept_until: datetime | None) -> str | None:
    waits = UNSAVED_WORKSPACE_WAITS_SECONDS
    at = now + timedelta(seconds=waits[min(attempts, len(waits)) - 1])
    return None if kept_until is not None and at >= kept_until else at.isoformat()


def _may_be_claimed_since(context: Any, moment: datetime | None) -> bool:
    """Whether the job's last claim can be from after ``moment``.

    The marker names only the end of the claim's lease, so a claim of the last
    minutes before ``moment`` counts too. So does one whose time is unknown.
    """
    claim = _decoded(context).get(WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY)
    if claim is None:
        return False
    try:
        lease = claim.get("queue_leased_until") or claim["lease_expires_at"]
        return datetime.fromisoformat(lease) > moment
    except (AttributeError, KeyError, TypeError, ValueError):
        return True


def _archive_is_from_after(snapshot: Mapping[str, Any], moment: datetime) -> bool:
    try:
        return datetime.fromisoformat(snapshot["created_at"]) >= moment
    except (KeyError, TypeError, ValueError):
        return snapshot.get("status") == "available"


class UnsavedWorkspaces:
    """The writes of the record and of the hold it stands for."""

    def __init__(self, store: Any) -> None:
        self._store = store

    async def may_hold_files(
        self,
        job_id: str,
        context: Any,
        runtime_incarnation: str,
        made_at: datetime | None,
    ) -> bool:
        """Whether somebody may have worked in this Pod of a finished job.

        Nobody has when the Pod was not ready as the job ended, and no worker
        or agent claimed the job after the cluster made it (``made_at``). A
        clean-up that left the Pod wrote ``retiring_process_zero`` over
        ``ready``: that is what a second end of the same Pod finds.
        """

        if _may_be_claimed_since(context, made_at):
            return True
        async with self._store.acquire() as conn:
            was_ready = await conn.fetchval(
                "SELECT intent.lifecycle_fingerprint ->> 'runtime_status' "
                "IN ('ready', 'retiring_process_zero') "
                "FROM managed_repository_workspace_cleanup_intents AS intent "
                f"WHERE intent.owner_id = $1 AND {_JOB_END_INTENT} "
                "AND intent.runtime_incarnation = $2::uuid",
                UUID(str(job_id)),
                str(runtime_incarnation),
            )
        return was_ready is not False

    async def save_was_cut_off(self, job_id: str, runtime_incarnation: str) -> bool:
        """Whether a restart cut off the end of a finished job before its files
        were saved.

        A save that is cut off leaves the snapshot record at ``capturing``. A
        Cancel stops the agent and the child jobs first, so it can also be cut
        off before its save: then no archive is newer than the job's end. No
        other end is looked at for that.

        False for a kept workspace, which has its own tries and its own time,
        and for one that is being restored: the archive of its sleep has all of
        the files, and the Pod only a part of them. Whether the Pod is being
        deleted already is the caller's to see at the Pod: ``attempts`` of the
        cleanup does not say it, the lifecycle tick raises that before it asks.
        """

        async with self._store.acquire() as conn:
            end = await conn.fetchrow(
                # ``next_attempt_at`` of a job's cleanup is the job's end.
                "SELECT job.status::text AS status, job.context -> 'snapshot' "
                "AS snapshot, intent.next_attempt_at AS ended_at, "
                "intent.lifecycle_fingerprint ->> 'runtime_status' "
                "IN ('ready', 'retiring_process_zero') AS was_ready "
                "FROM managed_repository_workspace_cleanup_intents AS intent "
                "JOIN jobs AS job ON job.id = intent.owner_id "
                f"WHERE intent.owner_id = $1 AND {_JOB_END_INTENT} "
                "AND intent.runtime_incarnation = $2::uuid "
                "AND job.context #>> '{workspace_container,_runtime_incarnation}' "
                "= intent.runtime_incarnation::text "
                "AND job.context #> '{workspace_container,_snapshot_restore_required}' "
                "IS DISTINCT FROM 'true'::jsonb "
                "AND job.context -> $3::text ->> 'runtime_incarnation' "
                "IS DISTINCT FROM intent.runtime_incarnation::text",
                UUID(str(job_id)),
                str(runtime_incarnation),
                UNSAVED_WORKSPACE_KEY,
            )
        if end is None:
            return False
        snapshot = _decoded(end["snapshot"])
        if snapshot.get("status") == "capturing":
            return True
        return (
            end["status"] == "cancelled"
            and end["was_ready"] is True
            and not _archive_is_from_after(snapshot, end["ended_at"])
        )

    async def keep(
        self,
        job_id: str,
        runtime_incarnation: str,
        reason_code: str,
    ) -> bool:
        """Keep a finished job's workspace after a try that did not save it.

        False when there is nothing to keep: the job is not finished, or no
        cleanup of its end waits for this Pod, or it was let go, or the
        workspace cannot be reached and was not ready when the job ended
        (nothing worked in it, see :meth:`may_hold_files`), or its files are on
        a volume.
        The first call sets how long it is kept; later ones count the try and
        set the next.
        """

        job_uuid, runtime = UUID(str(job_id)), str(UUID(str(runtime_incarnation)))
        if await self._store.get_job_workspace_claim(
            str(job_uuid), runtime_incarnation=runtime
        ):
            return False
        async with self._store.acquire() as conn:
            async with conn.transaction():
                job = await conn.fetchrow(
                    "SELECT context -> $2::text AS record, now() AS now FROM jobs "
                    "WHERE id = $1 AND status::text = ANY($3::text[]) FOR UPDATE",
                    job_uuid,
                    UNSAVED_WORKSPACE_KEY,
                    list(_FINISHED),
                )
                if job is None:
                    return False
                intent = await conn.fetchrow(
                    "SELECT intent.id, intent.lifecycle_fingerprint "
                    "->> 'runtime_status' IN ('ready', 'retiring_process_zero') "
                    "AS was_ready "
                    "FROM managed_repository_workspace_cleanup_intents AS intent "
                    f"WHERE intent.owner_id = $1 AND {_JOB_END_INTENT} "
                    "AND intent.runtime_incarnation = $2::uuid FOR UPDATE",
                    job_uuid,
                    runtime,
                )
                if intent is None:
                    return False
                earlier = _decoded(job["record"])
                if earlier.get("runtime_incarnation") != runtime:
                    earlier = {}
                if earlier.get("let_go") is True:
                    return False
                if (
                    not earlier
                    and reason_code == WORKSPACE_UNREACHABLE
                    and intent["was_ready"] is not True
                ):
                    return False
                now = job["now"]
                if earlier:
                    kept_until = _moment(earlier.get("kept_until"))
                else:
                    days = unsaved_workspace_keep_days()
                    kept_until = now + timedelta(days=days) if days else None
                attempts = int(earlier.get("attempts") or 0) + 1
                await conn.execute(
                    "UPDATE jobs SET context = jsonb_set(COALESCE(context, "
                    "'{}'::jsonb), ARRAY[$2::text], $3::text::jsonb) WHERE id = $1",
                    job_uuid,
                    UNSAVED_WORKSPACE_KEY,
                    json.dumps(
                        {
                            "runtime_incarnation": runtime,
                            "since": earlier.get("since") or now.isoformat(),
                            "reason_code": reason_code,
                            "attempts": attempts,
                            "next_try_at": _next_try(attempts, now, kept_until),
                            "kept_until": (
                                kept_until.isoformat() if kept_until else None
                            ),
                        }
                    ),
                )
                await conn.execute(
                    "UPDATE managed_repository_workspace_cleanup_intents "
                    "SET eligible_after = $2 WHERE id = $1",
                    intent["id"],
                    kept_until or now + _FOR_GOOD,
                )
        return True

    async def let_go(self, job_id: str, runtime_incarnation: str) -> None:
        """Hold the workspace no longer: its files are in the snapshot store,
        or a person gave them up.

        The clean-up may delete it from now on, and no later try keeps it
        again. The record stays until the workspace is gone (:meth:`forget`):
        the clean-up deletes the workspace of a finished job only, so a job
        resumed before then would wait for it for ever. Changes nothing for a
        workspace that was never kept.
        """

        job_uuid, runtime = UUID(str(job_id)), str(UUID(str(runtime_incarnation)))
        async with self._store.acquire() as conn:
            async with conn.transaction():
                kept = await conn.fetchval(
                    "UPDATE jobs SET context = jsonb_set(context, ARRAY[$2::text], "
                    "context -> $2::text "
                    """|| '{"let_go": true, "next_try_at": null}'::jsonb) """
                    "WHERE id = $1 "
                    "AND context -> $2::text ->> 'runtime_incarnation' = $3 "
                    "RETURNING id",
                    job_uuid,
                    UNSAVED_WORKSPACE_KEY,
                    runtime,
                )
                if kept is not None:
                    await conn.execute(
                        "UPDATE managed_repository_workspace_cleanup_intents "
                        "AS intent SET eligible_after = GREATEST(now(), "
                        "intent.next_attempt_at + interval '1 millisecond') "
                        f"WHERE intent.owner_id = $1 AND {_JOB_END_INTENT} "
                        "AND intent.runtime_incarnation = $2::uuid",
                        job_uuid,
                        runtime,
                    )

    async def forget(self, job_id: str, runtime_incarnation: str) -> None:
        """The workspace is gone: drop its record. One that stays is a leftover
        (:func:`unsaved_workspace_record`)."""

        async with self._store.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET context = context - $2::text WHERE id = $1 "
                "AND context -> $2::text ->> 'runtime_incarnation' = $3",
                UUID(str(job_id)),
                UNSAVED_WORKSPACE_KEY,
                str(UUID(str(runtime_incarnation))),
            )

    async def try_now(self, job_id: str) -> bool:
        """Make a kept workspace due now; False when nothing tries it again."""

        async with self._store.acquire() as conn:
            return (
                await conn.fetchval(
                    "UPDATE jobs SET context = jsonb_set(context, "
                    "ARRAY[$2::text, 'next_try_at'], to_jsonb(now())) "
                    "WHERE id = $1 "
                    "AND context -> $2::text ->> 'next_try_at' IS NOT NULL "
                    "RETURNING id",
                    UUID(str(job_id)),
                    UNSAVED_WORKSPACE_KEY,
                )
                is not None
            )

    async def claim_due(self) -> tuple[str, str] | None:
        """The kept workspace whose next try is due longest, as job id and
        Pod UID; it is not due again before this try is over. None when none
        is due."""

        async with self._store.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "SELECT job.id, intent.runtime_incarnation "
                    "FROM managed_repository_workspace_cleanup_intents AS intent "
                    "JOIN jobs AS job ON job.id = intent.owner_id "
                    f"WHERE {_JOB_END_INTENT} AND intent.eligible_after > now() "
                    "AND job.context -> $1::text ->> 'runtime_incarnation' "
                    "= intent.runtime_incarnation::text "
                    "AND (job.context -> $1::text ->> 'next_try_at')::timestamptz "
                    "<= now() "
                    "ORDER BY (job.context -> $1::text ->> 'next_try_at')"
                    "::timestamptz, job.id "
                    "LIMIT 1 FOR UPDATE OF job SKIP LOCKED",
                    UNSAVED_WORKSPACE_KEY,
                )
                if row is None:
                    return None
                await conn.execute(
                    "UPDATE jobs SET context = jsonb_set(context, "
                    "ARRAY[$2::text, 'next_try_at'], "
                    "to_jsonb(now() + make_interval(secs => $3))) WHERE id = $1",
                    row["id"],
                    UNSAVED_WORKSPACE_KEY,
                    float(UNSAVED_WORKSPACE_TRY_SECONDS),
                )
        return str(row["id"]), str(row["runtime_incarnation"])


def _decoded(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, dict) else {}


def _moment(value: Any) -> datetime | None:
    return datetime.fromisoformat(value) if isinstance(value, str) else None


__all__ = [
    "SNAPSHOT_FAILED",
    "SNAPSHOT_STORE_UNAVAILABLE",
    "UNSAVED_WORKSPACE_KEY",
    "UnsavedWorkspaces",
    "WORKSPACE_UNREACHABLE",
    "unsaved_workspace_keep_days",
    "unsaved_workspace_record",
]
