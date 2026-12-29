"""The disk of an ended VM Job goes only after its files were saved.

One question, :func:`job_disk_decision`, asked by every clean-up that is not a
person's and wants to delete such a disk. It is asked again under the Job's row
lock where the clean-up is admitted
(``VMWorkspaceRecoveryStore.acquire_cleanup_permit_on_conn``).

:func:`free_ended_job_vm` is the end of a Job: it saves first and purges after.
The reaper does the same for pinned Jobs in passes of its own.

The proof is a mark in the VM's own record, ``context.vm.final_save``, written
by :func:`save_job_vm` for a strict save that began while the Job did not run.
It names what could have changed the files since: the Job's last claim, the
claims of the Jobs that work in the same VM, and the moment the save began. Any
later claim, and any later access by a person, makes it worthless.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from orchestrator.services.ssh_helpers import orchestrator_can_reach
from orchestrator.services.vm_provisioning_cleanup import (
    DISK_STAYS_KEY,
    note_that_a_disk_stays,
)
from orchestrator.services.vm_rootdisk_use import was_only_found
from orchestrator.services.vm_workspace_recovery_store import (
    _REAPABLE_JOB_STATUSES,
    AGENT_USES_VM,
    CHILD_USES_VM,
    CleanupPermit,
    acquire_vm_cleanup_permit,
    complete_vm_cleanup_permit,
    completed_cleanup_outcome,
    vm_cleanup_kwargs,
)
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY

logger = logging.getLogger(__name__)

FINAL_SAVE_KEY = "final_save"

#: How long the save at the end of a Job may take. Whoever else would save the
#: same VM waits that long for it.
END_SAVE_TIMEOUT_S = 600.0

#: How old a save may be before the log says loudly that the store does not answer.
STORE_SILENT_S = 3600.0

_VM_NAME = (
    "COALESCE({0}.context->'vm'->>'vm_name',{0}.context->'vm'->>'name',"
    "{0}.context->'vm'->>'ssh_host')"
)


_RUNS = "child.status NOT IN ('completed','failed','cancelled')"


def _other_writers_sql(leases: str, is_there_too: str, runs: str = _RUNS) -> str:
    """Who else can have changed the files of the workspace of ``jobs``, for a
    SELECT from ``jobs``. A person's access ends with its lease in the table
    ``leases``, also when it is closed later. A child works in its parent's
    workspace under a claim of its own: one that inherits it, and one for which
    ``is_there_too`` holds. It can still write while ``runs`` holds."""
    return f"""(SELECT jsonb_build_object(
    'access_until', (
        SELECT extract(epoch FROM max(LEAST(lease.closed_at,lease.expires_at)))::float8
        FROM {leases} lease
        WHERE lease.owner_kind='job' AND lease.owner_id=jobs.id),
    'running', COALESCE(bool_or(
        {runs}), FALSE),
    'claims', COALESCE(jsonb_agg(
        jsonb_build_array(child.id,
            child.context->'{WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY}')
        ORDER BY child.id) FILTER (WHERE jsonb_typeof(
            child.context->'{WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY}')<>'null'),
        '[]'::jsonb))
    FROM jobs child
    WHERE child.parent_job_id=jobs.id
      AND (child.context->>'inherits_parent_workspace'='true'
           OR {is_there_too}))"""


#: In the VM of a Job.
OTHER_WRITERS_SQL = _other_writers_sql(
    "vm_idle_access_leases",
    f"{_VM_NAME.format('child')}={_VM_NAME.format('jobs')}",
)
#: In its container (``job_final_save``). A Cancel ends the children first, and
#: who works on one learns of that later than the row says it.
CONTAINER_WRITERS_SQL = _other_writers_sql(
    "workspace_access_leases",
    "child.context->>'provisions_parent_workspace'=jobs.id::text",
    f"{_RUNS} OR (child.status<>'completed' "
    "AND child.updated_at>clock_timestamp()-interval '10 minutes')",
)


def _object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


def _digest(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode()).hexdigest()


def claim_digest(context: Mapping[str, Any]) -> str | None:
    """The Job's last claim, or None when nobody ever claimed it.

    Every claim of either lane replaces the marker and nothing removes it.
    """
    claim = context.get(WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY)
    return None if claim is None else _digest(claim)


def _was_made_between(created_at: Any, began: datetime, ended: datetime) -> bool:
    try:
        created = datetime.fromisoformat(str(created_at))
    except ValueError:
        return False
    if created.tzinfo is None:
        created = created.replace(tzinfo=timezone.utc)
    return began <= created <= ended


def _is_whole_vm_save(snapshot: Mapping[str, Any]) -> bool:
    return (
        snapshot.get("status") == "available"
        and snapshot.get("source_type") == "vm"
        and snapshot.get("phase_number") is None
        and bool(snapshot.get("created_at"))
    )


def writers_digest(others: Any) -> str | None:
    """The claims of the Jobs that work in the same workspace. None while one
    of them runs: no save that begins now is whole. It writes on under the same
    claim, and may have ended when the save is asked about."""
    others = _object(others)
    return None if others.get("running") else _digest(others.get("claims") or [])


def nobody_else_wrote(mark: Mapping[str, Any], others: Any) -> bool:
    """Whether nobody of ``others`` (:func:`_other_writers_sql`) can have
    changed a file since the save of ``mark`` began."""
    others = _object(others)
    access_until = others.get("access_until")
    return (
        mark.get("others") == writers_digest(others)
        and not others.get("running")
        and (access_until is None or access_until < (mark.get("began_at") or 0))
    )


def job_vm_is_saved(context: Mapping[str, Any], others: Any = None) -> bool:
    """True when the present save holds everything that was done in this VM."""
    mark = _object(_object(context.get("vm")).get(FINAL_SAVE_KEY))
    snapshot = _object(context.get("snapshot"))
    return (
        mark.get("version") == 1
        and _is_whole_vm_save(snapshot)
        and mark.get("saved_at") == snapshot["created_at"]
        and mark.get("claim") == claim_digest(context)
        and nobody_else_wrote(mark, others)
    )


def archive_has_all_of(context: Mapping[str, Any], vm: Mapping[str, Any]) -> bool:
    """Whether the Job's archive holds what it did up to its last claim, in this VM."""
    mark, snapshot = _object(vm.get(FINAL_SAVE_KEY)), _object(context.get("snapshot"))
    return (
        _is_whole_vm_save(snapshot)
        and mark.get("saved_at") == snapshot["created_at"]
        and mark.get("claim") == claim_digest(context)
    )


def only_the_archive_has_the_vm(job: Mapping[str, Any] | None) -> bool:
    """Whether the work of this Job's VM is in its archive and nowhere else.

    The archive of the container that an upgraded Job began in has the same name,
    so it must not be made any more.
    """
    context = _object((job or {}).get("context"))
    vm = _object(context.get("vm"))
    return (
        vm.get("status") == "deleted"
        and vm.get("rootdisk") != "kept"
        and archive_has_all_of(context, vm)
    )


def job_disk_decision(
    context: Mapping[str, Any], *, store_configured: bool, others: Any = None
) -> str:
    """``purge`` when the disk of this ended Job may go, else ``save``."""
    if was_only_found(_object(context.get("vm"))):
        return "save"
    if not store_configured or job_vm_is_saved(context, others):
        return "purge"
    seen = _object(others)
    never_used = (
        claim_digest(context) is None
        # A kept disk can come from an earlier VM.
        and _object(context.get("vm")).get("rootdisk") != "kept"
        and seen.get("access_until") is None
        and not seen.get("claims")
        and not seen.get("running")
    )
    return "purge" if never_used else "save"


def _of_this_end(context: Mapping[str, Any], digest: Any) -> bool:
    """Whether a note in the VM's record is from this end of the Job. What an
    earlier one left there says nothing: the Job was claimed again since."""
    return digest == (claim_digest(context) or "none")


def save_tries(context: Mapping[str, Any]) -> int:
    """Failed saves of this ended Job. Those from before its end do not count.

    A save that began counts from the start, so that one whose process died is
    not forgotten. While it can still run it is left out: nobody may give the VM
    up under it.
    """
    vm = _object(context.get("vm"))
    if not _of_this_end(context, vm.get("snapshot_attempts_claim")):
        return 0
    runs = vm.get("save_under_way") and time.time() < save_retry_at(context)
    return int(vm.get("snapshot_attempts") or 0) - bool(runs)


def save_retry_at(context: Mapping[str, Any]) -> float:
    """When this ended Job may be saved again (epoch seconds). 0: now."""
    vm = _object(context.get("vm"))
    if not _of_this_end(context, vm.get("snapshot_attempts_claim")):
        return 0
    return float(vm.get("save_retry_at") or 0)


def unsaved_was_reported(context: Mapping[str, Any]) -> bool:
    """Whether the log names the unsaved VM or disk of this end already."""
    return _of_this_end(context, _object(context.get("vm")).get("unsaved_reported"))


def unsaved_reported(claim: str | None) -> dict[str, Any]:
    """What the warning about an unsaved VM or disk adds to the VM's record."""
    return {"unsaved_reported": claim or "none"}


def _saved_long_ago(context: Mapping[str, Any]) -> bool:
    """Whether the save that the mark names is older than :data:`STORE_SILENT_S`."""
    began_at = _object(_object(context.get("vm")).get(FINAL_SAVE_KEY)).get("began_at")
    return bool(began_at) and time.time() - began_at >= STORE_SILENT_S


async def _report_silent_store(
    db: Any, job_id: str, generation: str, context: Mapping[str, Any], why: str
) -> None:
    """One WARNING when the store does not confirm a save of an hour ago."""
    reported = _object(context.get("vm")).get("store_silent_reported")
    if not _saved_long_ago(context) or _of_this_end(context, reported):
        return
    logger.warning(
        "VM or disk of ended job %s stays: its files were saved more than an hour "
        "ago, and the snapshot store %s",
        job_id,
        why,
    )
    await db.merge_vm_context_if_provision_generation(
        job_id, generation, {"store_silent_reported": claim_digest(context) or "none"}
    )


def failed_waiting_save(tries: int) -> dict[str, Any]:
    """What a failed save of a Job that waits adds to its VM's record.

    It drops what the tries after an earlier end of the Job left there.
    """
    return {
        "snapshot_attempts": tries + 1,
        "snapshot_attempts_claim": None,
        "save_retry_at": None,
    }


def waiting_save_state(context: Mapping[str, Any]) -> dict[str, Any]:
    """What the reaper must know about the saves of a Job that has not ended.

    Tries from after an earlier end do not count, and the pause of the whole
    save ends with the Job's next claim.
    """
    vm = _object(context.get("vm"))
    claim = claim_digest(context)
    paused = vm.get("whole_save_claim") == (claim or "none")
    return {
        "snapshot_attempts": 0
        if vm.get("snapshot_attempts_claim")
        else int(vm.get("snapshot_attempts") or 0),
        "whole_save_retry_at": vm.get("whole_save_retry_at") if paused else None,
        "claim_digest": claim,
    }


def failed_whole_save(claim: str | None, *, now: float) -> dict[str, Any]:
    """The pause after a failed strict save of a Job that waits: one hour. The
    ordinary save goes on meanwhile."""
    return {"whole_save_retry_at": now + 3600, "whole_save_claim": claim or "none"}


def save_pause_s(tries: int) -> float:
    """After a failed save the next one waits 1, 2, 4, 8 minutes, at most 6 hours."""
    return 60 * min(2 ** min(tries, 10), 360)


def failed_save(tries: int, claim: str | None, *, now: float) -> dict[str, Any]:
    """What a failed save of an ended Job adds to its VM's record."""
    return {
        "snapshot_attempts": tries + 1,
        "snapshot_attempts_claim": claim or "none",
        "save_retry_at": now + save_pause_s(tries),
        "save_under_way": None,
    }


def save_under_way(
    tries: int, claim: str | None, *, now: float, limit: float = END_SAVE_TIMEOUT_S
) -> dict[str, Any]:
    """The same record while a save at the end of the Job runs."""
    return failed_save(tries, claim, now=now) | {
        "save_retry_at": now + limit,
        "save_under_way": True,
    }


#: And after one that worked. It counts as a try until the store confirms it.
SAVE_UNCONFIRMED = {"save_retry_at": None, "save_under_way": None}
SAVE_CONFIRMED = SAVE_UNCONFIRMED | {"snapshot_attempts": 0}


def max_save_tries() -> int:
    """After how many failed saves an ended Job's VM goes and its disk stays."""
    try:
        return int(os.environ.get("WORKSPACE_SNAPSHOT_MAX_ATTEMPTS", "5"))
    except ValueError:
        return 5


def store_is_configured(snapshots: Any) -> bool:
    """A store that is down for now is configured; a save has only failed."""
    return snapshots is not None and bool(
        getattr(snapshots, "is_available", False)
        or getattr(snapshots, "needs_reprobe", False)
    )


def given_up_by_person(context: Mapping[str, Any]) -> bool:
    """Whether a person's Delete of this end of the Job gave its files up."""
    return _of_this_end(context, _object(context.get("vm")).get("deleted_by_person"))


async def _idle_job(
    conn: Any, job_id: str, generation: str, *, lock: str = " FOR UPDATE"
) -> dict[str, Any] | None:
    """The context of a Job that does not run and still has this VM."""
    row = await conn.fetchrow(
        f"SELECT status::text AS status,context FROM jobs WHERE id=$1{lock}",
        UUID(job_id),
    )
    if row is None or row["status"] not in _REAPABLE_JOB_STATUSES:
        return None
    context = _object(row["context"])
    if _object(context.get("vm")).get("provision_generation") != generation:
        return None
    return context


async def _write_mark(conn: Any, job_id: str, mark: Mapping[str, Any]) -> None:
    await conn.execute(
        "UPDATE jobs SET context=jsonb_set(context,$2::text[],$3::jsonb) WHERE id=$1",
        UUID(job_id),
        ["vm", FINAL_SAVE_KEY],
        json.dumps(mark),
    )


async def save_job_vm(
    db: Any,
    snapshots: Any,
    *,
    job_id: str,
    identity: Any,
    still_current: Callable[[], Awaitable[bool]],
) -> bool:
    """Save the work in a VM whose Job does not run, and mark the save as whole.

    The save holds ``/home/agent-host/`` and ``/usr/local/``, with ``repos/`` and
    the Git objects. It leaves out ``node_modules``, caches and files that look
    like credentials. Files elsewhere, as in ``/opt``, ``/srv``, ``/etc`` or
    ``/root``, are not in it: they go with the disk.

    Strict: a file that changes or cannot be read makes it fail.
    ``still_current`` says whether ``identity`` is still the VM and the caller
    may still act.
    """
    generation = identity.provision_generation
    token = str(uuid4())
    async with db.acquire() as conn, conn.transaction():
        context = await _idle_job(conn, job_id, generation)
        if context is None:
            return False
        seen = await conn.fetchrow(
            "SELECT extract(epoch FROM clock_timestamp())::float8 AS now,"
            f"{OTHER_WRITERS_SQL} AS others FROM jobs WHERE id=$1",
            UUID(job_id),
        )
        mark = {
            "version": 1,
            "claim": claim_digest(context),
            "others": writers_digest(seen["others"]),
            "began_at": seen["now"],
        }
        await _write_mark(conn, job_id, {**mark, "saved_at": None, "token": token})

    def is_ours(context: dict[str, Any] | None) -> bool:
        # A claim, a waiting agent that goes on, and a newer save all end it.
        return (
            context is not None
            and _object(_object(context.get("vm")).get(FINAL_SAVE_KEY)).get("token")
            == token
            and claim_digest(context) == mark["claim"]
        )

    async def capture_authority() -> bool:
        if not await still_current():
            return False
        async with db.acquire() as conn:
            return is_ours(await _idle_job(conn, job_id, generation, lock=""))

    began = datetime.now(timezone.utc)
    if not await snapshots.capture_vm_snapshot(
        job_id=job_id,
        ssh_host=identity.ssh_host,
        ssh_port=int(identity.ssh_port),
        source_type="vm",
        entity_type="jobs",
        expected_host_key_fingerprint=identity.ssh_host_key_fingerprint,
        strict_terminal=True,
        capture_authority=capture_authority,
    ):
        return False
    ended = datetime.now(timezone.utc)
    async with db.acquire() as conn, conn.transaction():
        context = await _idle_job(conn, job_id, generation)
        if not is_ours(context):
            return False
        snapshot = _object(context.get("snapshot"))
        # Another save may have written its own record since.
        if not _is_whole_vm_save(snapshot) or not _was_made_between(
            snapshot["created_at"], began, ended
        ):
            return False
        await _write_mark(conn, job_id, {**mark, "saved_at": snapshot["created_at"]})
    return True


async def save_is_there(
    db: Any, snapshots: Any, *, job_id: str, generation: str
) -> bool:
    """Whether the store still has the archive that the mark of the save names,
    and a copy of it that no later end of the Job replaces. If not, the mark
    goes: the VM is not saved. If so, no try counts any more.

    For whoever is about to delete the disk, because afterwards that archive is
    all there is. Raises when the store gives no clear answer, and when it has the
    archive but makes no copy of it: a kept disk without a VM can never be saved
    again. A VM can, so after an hour without a copy that is a failed save.
    """
    job = await db.get_job(job_id)
    context = _object((job or {}).get("context"))
    vm = _object(context.get("vm"))
    if not _object(vm.get(FINAL_SAVE_KEY)).get("saved_at"):
        return False
    snapshot = _object(context.get("snapshot"))
    try:
        stored = await snapshots.snapshot_is_stored(
            job_id, size=snapshot.get("size_compressed_bytes")
        )
    except Exception:
        why = "does not say whether it has them. It is asked again"
        await _report_silent_store(db, job_id, generation, context, why)
        raise
    if stored:
        if await snapshots.keep_archive_of_volume(
            job_id,
            str(vm.get("rootdisk_pvc_uid") or generation),
            checksum_sha256=str(snapshot.get("checksum_sha256")),
        ):
            if vm.get("snapshot_attempts"):
                await db.merge_vm_context_if_provision_generation(
                    job_id, generation, SAVE_CONFIRMED
                )
            return True
        without_vm = vm.get("rootdisk") == "kept" and vm.get("status") != "ready"
        if without_vm or not _saved_long_ago(context):
            why = "has not made the copy of them that has to stay. It is tried again"
            await _report_silent_store(db, job_id, generation, context, why)
            raise RuntimeError("the store has the save, and no copy that stays")
    logger.info(
        "The store does not have the save of the VM of job %s, or no copy that stays",
        job_id,
    )
    if not await db.merge_vm_context_if_provision_generation(
        job_id, generation, {FINAL_SAVE_KEY: None}
    ):
        raise RuntimeError("the record of the save could not be taken back")
    return False


async def take_back_impossible_keep(
    recovery_store: Any,
    provisioner: Any,
    *,
    job_id: str,
    identity: Any,
    store_configured: bool,
) -> bool:
    """Take back the open keep of an ended Job's VM that takes its disk along.

    No controller carries that out. An older version planned it for a VM that did not
    answer. When the disk may go (``take_back_job_vm_keep``), a purge frees the VM;
    else it runs on.
    """
    if await provisioner.vm_takes_its_disk(job_id, identity) is not True:
        return False
    if not await recovery_store.take_back_job_vm_keep(
        job_id, identity, store_configured=store_configured
    ):
        return False
    logger.info(
        "VM clean-up of ended job %s no longer keeps the disk: the VM owns it", job_id
    )
    return True


async def nothing_is_lost_without_the_guest(
    db: Any, snapshots: Any, admission_id: str
) -> bool:
    """Whether the VM of this clean-up may be stopped from outside, with its disk.

    The clean-up is that of the end of a Job, and its guest had as long to stop as a
    silent node may take to be noticed. One that stops would lose the disk too: nobody
    used it, its files are saved, or no store is configured. A store that does not
    answer is configured. Not while a child of the Job works in it, and not for a
    Cancel that keeps the disk for the Resume of its owner.

    Counted from the admission. It comes after the end of the Job, and ``completed_at``
    is of the first one.
    """
    from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S

    async with db.acquire() as conn:
        job = await conn.fetchrow(
            f"""
            SELECT jobs.id::text AS id, jobs.context, {OTHER_WRITERS_SQL} AS others
            FROM vm_workspace_cleanup_admissions own
            JOIN jobs ON jobs.id=own.owner_id
            WHERE own.id=$1 AND own.owner_kind='job' AND own.completed_at IS NULL
              AND own.source IN ('job_terminal_vm_release','lifecycle_vm_delete')
              AND own.admitted_at
                  <= clock_timestamp()-make_interval(secs => $2::float8)
              AND jobs.status IN ('completed','failed','cancelled')
              AND NOT EXISTS (
                  SELECT 1 FROM vm_job_cancel_retention_authorities kept
                  WHERE kept.cleanup_admission_id=own.id)
            """,
            UUID(admission_id),
            STOP_WITHOUT_GUEST_SETTLE_S,
        )
    if job is None or _object(job["others"]).get("running"):
        return False
    context, configured = _object(job["context"]), store_is_configured(snapshots)
    if (
        job_disk_decision(context, store_configured=configured, others=job["others"])
        != "purge"
    ):
        return False
    if not configured or not job_vm_is_saved(context, job["others"]):
        return True
    try:
        return await save_is_there(
            db,
            snapshots,
            job_id=job["id"],
            generation=_object(context.get("vm")).get("provision_generation"),
        )
    except Exception as exc:
        logger.info(
            "VM of ended job %s waits for its guest: the store does not say whether "
            "it has the save: %r",
            job["id"],
            exc,
        )
        return False


async def admit_job_disk_purge(
    recovery_store: Any,
    *,
    job_id: str,
    identity: Any,
    with_job: bool = False,
    as_it_was: Any = None,
) -> tuple[Any, bool]:
    """Ask for the purge that a person's delete makes, saved or not.

    Returns the permit, and whether it is the typed purge of a disk that an
    earlier clean-up kept. The reaper's own clean-up of this VM is taken back
    when it was never sent: it would hold this one, for good if its disk may
    not go.

    ``with_job``: the disk was kept and the Job is deleted too. One that waits is
    cancelled in the transaction that admits the purge. A refusal, and an error,
    leaves it as it was, its conversation included. ``as_it_was``: see
    :func:`free_ended_job_vm`.
    """
    from orchestrator.services.vm_job_retained_disk_purge import (
        acquire_job_retained_disk_purge,
        end_waiting_job_on_conn,
    )

    await recovery_store.withdraw_unsent_job_vm_delete(job_id, identity)
    retained = await acquire_job_retained_disk_purge(
        recovery_store, job_id=job_id, identity=identity, with_job=with_job
    )
    if retained is not None:
        return retained, True
    asked = dict(
        owner_kind="job",
        owner_id=job_id,
        identity=identity,
        source="public_vm_delete",
        purge_disk=True,
    )
    if not with_job:
        return await acquire_vm_cleanup_permit(recovery_store, **asked), False
    owner = UUID(job_id)
    async with recovery_store.db.acquire() as conn, conn.transaction():
        # The lock order of admission: owner, disk, queue, owner row, admission.
        for lock_key in (
            f"workspace-recovery:job:{owner}",
            f"workspace-recovery-pvc:{identity.rootdisk_pvc_uid}",
        ):
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lock_key
            )
        await conn.fetchrow(
            "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE", owner
        )
        if as_it_was is not None:
            await as_it_was.check(conn, identity.rootdisk_pvc_uid)
        kept_by = await conn.fetchval(
            "SELECT context->'vm'->>'provision_generation' FROM jobs WHERE id=$1 "
            "FOR UPDATE",
            owner,
        )
        if kept_by is None or kept_by != identity.provision_generation:
            # Resumed meanwhile: the disk is for the next VM.
            return CleanupPermit(allowed=False, reason="vm_record_changed"), False
        permit = await acquire_vm_cleanup_permit(recovery_store, **asked, _conn=conn)
        if permit.allowed:
            await end_waiting_job_on_conn(recovery_store, conn, owner)
    return permit, False


async def purge_job_vm_disk(
    recovery_store: Any,
    provisioner: Any,
    *,
    job_id: str,
    identity: Any,
    permit: Any,
    retained: bool,
) -> str:
    """Do an admitted purge of :func:`admit_job_disk_purge`, and settle it."""
    if retained:
        from orchestrator.services.vm_job_retained_disk_purge import (
            execute_job_retained_disk_purge,
        )

        await execute_job_retained_disk_purge(
            recovery_store,
            provisioner,
            job_id=job_id,
            identity=identity,
            permit=permit,
        )
        return "completed"
    replayed = completed_cleanup_outcome(permit)
    disposition = replayed
    if replayed is None:
        outcome = await provisioner.release_vm_captured(
            job_id,
            identity,
            entity_type="job",
            purge_disk=True,
            capture_snapshot=False,
            **vm_cleanup_kwargs(permit),
        )
        disposition = outcome.disposition
    # A replayed "completed" still owes its exact resource debit if the prior
    # process died between controller stop and settlement.
    if disposition == "completed" or (
        replayed is None and disposition == "identity_superseded"
    ):
        await complete_vm_cleanup_permit(
            recovery_store, permit, outcome=disposition, provisioner=provisioner
        )
    return disposition


class JobVMSaveDue(RuntimeError):
    """The VM of an ended Job stays for now: its files are not proven saved.

    No clean-up is open, so Resume, Delete and the next report of the Job are
    free. The reaper (pinned) or the minute pass (stateless) tries again.
    ``actions``: what the end of the Job did before it came to the VM.
    """

    actions: Sequence[str] = ()


class JobVMCleanupStuck(RuntimeError):
    """What an older version left open refuses the clean-up of an ended Job's VM.

    Another try alone does not change that. The text says what it is.
    """


@dataclass(frozen=True, slots=True)
class FreedJobVM:
    """How the release of an ended Job's VM went."""

    disposition: str
    #: What the provisioner said, when it was asked.
    outcome: Any = None
    disk_kept: bool = False


def goes_with_a_found_disk(disk: str) -> str:
    """Why the VM of an ended Job stays, when its disk would go with it and was only
    found. A Delete of the Job is refused then."""
    return (
        f"it is on the disk {disk}, and no record says that this disk is of the job. "
        "It would be deleted with the VM. Copy the files out and delete the VM"
    )


def say_that_a_disk_is_left(job_id: str, disk: Any) -> None:
    """One WARNING at the end of a Job with a disk that was only found."""
    logger.warning(
        "Job %s has ended and leaves the volume claim agent-vm-%s-rootdisk (UID %s): it "
        "has the name of its disk, and no record says that it is of this job. Delete it "
        "by hand if nobody needs it",
        job_id,
        job_id,
        disk,
    )


@dataclass(frozen=True, slots=True)
class _End:
    """One end of a Job: the VM that is left, and who acts on it."""

    db: Any
    recovery_store: Any
    provisioner: Any
    job_id: str
    identity: Any

    @property
    def snapshots(self) -> Any:
        return getattr(self.provisioner, "snapshot_service", None)

    async def context(self) -> dict[str, Any]:
        job = await self.db.get_job(self.job_id)
        return _object((job or {}).get("context"))

    async def note(self, updates: Mapping[str, Any]) -> bool:
        """Only in the record of this VM: a newer one keeps its own."""
        return await self.db.merge_vm_context_if_provision_generation(
            self.job_id, self.identity.provision_generation, dict(updates)
        )

    async def admit(
        self, *, purge_disk: bool, by_person: bool = False, as_it_was: Any = None
    ) -> Any:
        asked = dict(
            owner_kind="job",
            owner_id=self.job_id,
            identity=self.identity,
            source="job_terminal_vm_release",
            purge_disk=purge_disk,
        )
        if not by_person:
            asked |= {
                "ended_owner_only": True,
                "purges_job_disk": purge_disk,
                "store_configured": store_is_configured(self.snapshots),
            }
        if as_it_was is not None:
            async with self.db.acquire() as conn, conn.transaction():
                await as_it_was.check(conn, self.identity.rootdisk_pvc_uid)
                permit = await acquire_vm_cleanup_permit(
                    self.recovery_store, **asked, _conn=conn
                )
                if permit.allowed and by_person and purge_disk:
                    # With the clean-up: only the note says that it is a Delete, and
                    # so refuses a Resume.
                    await self._note_the_delete(conn)
            if permit.reason != "workspace_cleanup_already_admitted":
                return permit
            # One that an older version left is taken over in a transaction of its own.
        return await acquire_vm_cleanup_permit(self.recovery_store, **asked)

    async def _note_the_delete(self, conn: Any) -> None:
        context = _object(
            await conn.fetchval(
                "SELECT context FROM jobs WHERE id=$1 FOR UPDATE", UUID(self.job_id)
            )
        )
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm,deleted_by_person}',"
            "to_jsonb($2::text)),updated_at=CURRENT_TIMESTAMP "
            "WHERE id=$1 AND context #>> '{vm,provision_generation}'=$3",
            UUID(self.job_id),
            claim_digest(context) or "none",
            self.identity.provision_generation,
        )

    async def later(self, before: Mapping[str, Any], why: str) -> JobVMSaveDue:
        """The usual pause for something that is no failed save. ``before`` is
        the record of when this end began, so a try since then does not count."""
        tries = save_tries(before)
        pause = failed_save(tries, claim_digest(before), now=time.time())
        await self.note(pause | {"snapshot_attempts": tries})
        return JobVMSaveDue(why)

    async def save_is_there(self) -> bool:
        """See :func:`save_is_there`. Without a clear answer the VM stays."""
        if not store_is_configured(self.snapshots):
            return False
        try:
            return await save_is_there(
                self.db,
                self.snapshots,
                job_id=self.job_id,
                generation=self.identity.provision_generation,
            )
        except Exception as exc:
            raise JobVMSaveDue(
                f"the store does not say whether it has the save: {exc!r}"
            ) from exc

    def found_disk(self, context: Mapping[str, Any]) -> str | None:
        """The disk of this VM, if it was only found (``vm_rootdisk_use``)."""
        vm = _object(context.get("vm"))
        if vm.get("provision_generation") != self.identity.provision_generation:
            return None
        return vm["rootdisk_pvc_uid"] if was_only_found(vm) else None

    async def disk_can_stay(self, context: Mapping[str, Any]) -> bool:
        """Whether this VM can go without its disk.

        One that takes its disk along, or of which nobody says that it does not,
        runs on until a save succeeds or a person deletes the Job.
        """
        try:
            takes = await self.provisioner.vm_takes_its_disk(self.job_id, self.identity)
        except Exception as exc:
            logger.info(
                "Disk of the VM of ended job %s could not be asked for: %r",
                self.job_id,
                exc,
            )
            takes = None
        if takes is False:
            return True
        if not unsaved_was_reported(context):
            # The reaper says the same of a pinned Job.
            if takes and (found := self.found_disk(context)):
                why = goes_with_a_found_disk(found)
            elif takes:
                why = (
                    "its files could not be saved and its disk would go with it. It "
                    "is tried again; delete the Job to free the VM"
                )
            else:
                why = (
                    "its files could not be saved and nobody says whether its disk "
                    "would go with it. It is tried again"
                )
            logger.warning("VM of ended job %s stays: %s", self.job_id, why)
            await self.note(unsaved_reported(claim_digest(context)))
        return False

    async def save(self) -> bool:
        """One strict save. False: given up, the VM goes and its disk stays."""
        context = await self.context()
        claim, tries = claim_digest(context), save_tries(context)
        host = getattr(self.identity, "ssh_host", None)

        async def given_up(tries: int) -> bool:
            no_route = bool(host) and not orchestrator_can_reach(host)
            if tries < max_save_tries() and not no_route:
                return False
            return await self.disk_can_stay(context)

        if await given_up(tries):
            return False
        now = time.time()
        if now < save_retry_at(context):
            raise JobVMSaveDue("the next save of the VM is not due yet")
        # Meanwhile nobody else starts one: only the newest save counts.
        await self.note(save_under_way(tries, claim, now=now))

        async def still_current() -> bool:
            return (
                await self.provisioner.revalidate_vm_teardown_identity(
                    self.job_id, self.identity, entity_type="job"
                )
                == "matched"
            )

        saved = False
        try:
            async with asyncio.timeout(END_SAVE_TIMEOUT_S):
                saved = await save_job_vm(
                    self.db,
                    self.snapshots,
                    job_id=self.job_id,
                    identity=self.identity,
                    still_current=still_current,
                )
        except Exception as exc:
            # The warning comes once: when it is given up, or the VM must stay.
            logger.info("Save of the VM of ended job %s failed: %r", self.job_id, exc)
        if saved:
            await self.note(SAVE_UNCONFIRMED)
            if await self.save_is_there():
                return True
        await self.note(failed_save(tries, claim, now=time.time()))
        if await given_up(tries + 1):
            return False
        raise JobVMSaveDue("the files of the VM could not be saved")


async def replace_stuck_job_vm_cleanup(
    db: Any, recovery_store: Any, *, job_id: str, identity: Any, as_it_was: Any = None
) -> None:
    """A person's purge takes the place of SRW's clean-up of a VM that is gone.

    That one was to keep the disk and found it gone. With a charge it has no proof for
    that and never ends; a purge has one. All in one transaction, with the note that
    it is a Delete (``_End.admit``): a Resume is refused before it and after it.
    ``as_it_was``: see :func:`free_ended_job_vm`, which goes on with the purge.
    """
    async with db.acquire() as conn, conn.transaction():
        if as_it_was is not None:
            await as_it_was.check(conn, identity.rootdisk_pvc_uid)
        if not await recovery_store.take_back_job_vm_cleanup(
            job_id, identity, _conn=conn
        ):
            return
        purge = await acquire_vm_cleanup_permit(
            recovery_store,
            owner_kind="job",
            owner_id=job_id,
            identity=identity,
            source="job_terminal_vm_release",
            purge_disk=True,
            _conn=conn,
        )
        if not purge.allowed:
            raise RuntimeError(f"stuck Job VM cleanup stays open: {purge.reason}")
        await _End(db, recovery_store, None, job_id, identity)._note_the_delete(conn)


async def free_ended_job_vm(
    db: Any,
    recovery_store: Any,
    provisioner: Any,
    *,
    job_id: str,
    identity: Any,
    by_person: bool = False,
    as_it_was: Any = None,
    keep_disk: bool = False,
) -> FreedJobVM:
    """Release the VM of an ended Job: save it, then purge its disk.

    The save runs without an open clean-up. When it fails, nothing is deleted
    and :class:`JobVMSaveDue` is raised; after ``max_save_tries`` the VM goes and
    its disk stays, until a person deletes the Job. A clean-up that is open
    already is finished as what it is, unless the Job went on since. While a
    child still works in the VM, or the agent of a cancelled Job, nothing is saved,
    counted or deleted.

    ``by_person``: a person deletes the Job for good, so nothing is saved, and a
    VM whose guest does not answer is stopped from outside.

    ``as_it_was``: that Delete is refused when the Job was resumed since
    (``job_vm_without_charge.AsItWas``).

    ``keep_disk``: another workspace of the Job is still to be saved. Its archive
    will replace the one of this VM, so the disk stays whatever was saved.

    A disk that was only found stays too. No VM of the Job has run on it, so there is
    nothing to save.
    """
    end = _End(db, recovery_store, provisioner, job_id, identity)
    context = await end.context()
    vm = _object(context.get("vm"))
    if (
        vm.get("provision_generation") == identity.provision_generation
        and vm.get("status") == "deleted"
        and not by_person
        and not await recovery_store.open_job_terminal_keep(job_id, identity)
        and await recovery_store.open_job_terminal_purge(job_id, identity) is None
    ):
        # Done before, here or by the reaper.
        return FreedJobVM("completed", disk_kept=vm.get("rootdisk") == "kept")
    if by_person:
        # What the reaper only planned must not hold this one.
        await recovery_store.withdraw_unsent_job_vm_delete(job_id, identity)
    # A keep that was left open is finished as a keep, whatever a purge would be
    # allowed: both have one request ID.
    keep = await recovery_store.open_job_terminal_keep(job_id, identity) is True
    found = None if by_person else end.found_disk(context)
    keep_disk = bool(found or keep_disk and store_is_configured(end.snapshots))
    if keep and not (by_person or keep_disk):
        keep = not await take_back_impossible_keep(
            recovery_store,
            provisioner,
            job_id=job_id,
            identity=identity,
            store_configured=store_is_configured(end.snapshots),
        )
    if not keep and not by_person:
        await recovery_store.withdraw_unsent_job_terminal_purge(
            job_id,
            identity,
            store_configured=store_is_configured(end.snapshots),
            decided_anew=keep_disk,
        )
        if await recovery_store.open_job_terminal_purge(job_id, identity) is None:
            if vm.get("provision_generation") != identity.provision_generation:
                return FreedJobVM("identity_superseded")
            if keep_disk and not await end.disk_can_stay(context):
                raise JobVMSaveDue(
                    "its disk is not of the job and would go with it"
                    if found
                    else "another workspace of the job is to be saved first"
                )
            keep = keep_disk
            if not keep:
                await end.save_is_there()
    cleanup = await end.admit(
        purge_disk=not keep, by_person=by_person, as_it_was=as_it_was
    )
    if not cleanup.allowed and cleanup.reason == "disk_not_saved":
        keep = not await end.save()
        cleanup = await end.admit(purge_disk=not keep)
    if not cleanup.allowed:
        if cleanup.reason == CHILD_USES_VM:
            raise await end.later(context, "a child of the job still works in it")
        if cleanup.reason == AGENT_USES_VM:
            raise await end.later(context, "an agent still works in it")
        if not by_person and cleanup.reason in {
            "disk_not_saved",
            "job_not_ended",
            "job_not_reapable",
            "active_workspace_access",
        }:
            raise JobVMSaveDue("the job or its files went on: " + cleanup.reason)
        if cleanup.held_by is not None:
            raise JobVMCleanupStuck(cleanup.held_by)
        raise RuntimeError("job VM cleanup held for workspace recovery")
    context = await end.context()
    if context.get(
        "_job_terminal_vm_cleanup"
    ) is not None and not await db.bind_terminal_vm_cleanup_admission(
        job_id,
        expected_generation=identity.provision_generation,
        admission_id=cleanup.admission_id,
        pvc_uid=identity.rootdisk_pvc_uid,
    ):
        raise RuntimeError("terminal Job VM cleanup admission changed")
    if by_person and not keep:
        # The background finishes this Delete if it is not done now. On the pinned lane
        # the note is there already, except for a clean-up that was taken over.
        await end.note({"deleted_by_person": claim_digest(context) or "none"})
    return await _release_admitted_vm(
        end, cleanup, context, keep=keep, by_person=by_person, saved_elsewhere=keep_disk
    )


async def _release_admitted_vm(
    end: _End,
    cleanup: Any,
    context: Mapping[str, Any],
    *,
    keep: bool,
    by_person: bool,
    saved_elsewhere: bool,
) -> FreedJobVM:
    vm = _object(context.get("vm"))
    outcome, disposition = None, completed_cleanup_outcome(cleanup)
    kept = keep
    if disposition is None:
        outcome = await end.provisioner.release_vm_captured(
            end.job_id,
            end.identity,
            ssh_host=vm.get("ssh_host"),
            ssh_port=vm.get("ssh_port"),
            purge_disk=not keep,
            capture_snapshot=False,
            **({"stop_without_guest": True} if by_person or keep else {}),
            **({"record_deleted_status": False} if keep else {}),
            # An operator who deletes such a VM, as the warning says, may delete the
            # disk with it. No file of the Job was on it.
            **({"disk_may_be_gone": True} if keep and end.found_disk(context) else {}),
            **vm_cleanup_kwargs(cleanup),
        )
        disposition = outcome.disposition
        if keep and disposition == "completed":
            # Before the clean-up is closed: nothing else names a disk that was
            # kept.
            kept = not await end.provisioner.rootdisk_went_with_vm("job", end.job_id)
            if not (
                kept
                or by_person
                or await end.provisioner.captured_vm_and_disk_are_gone(
                    end.job_id, end.identity
                )
            ):
                # That was noted before the delete was sent. The clean-up stays open
                # until then: after a Resume the next VM needs the name of the disk.
                await end.note(note_that_a_disk_stays(end.job_id, vm, now=time.time()))
                return FreedJobVM(DISK_STAYS_KEY, outcome)
            claim = claim_digest(context)
            if not await end.note(
                {
                    "status": "deleted",
                    "rootdisk": "kept" if kept else None,
                    **unsaved_reported(claim),
                    **({FINAL_SAVE_KEY: None} if saved_elsewhere else {}),
                }
            ):
                raise RuntimeError("kept Job VM rootdisk was not recorded")
            if kept and not unsaved_was_reported(context):
                if end.found_disk(context):
                    say_that_a_disk_is_left(end.job_id, end.identity.rootdisk_pvc_uid)
                else:
                    logger.warning(
                        "Rootdisk of ended job %s is kept: it is not proven that its "
                        "files were saved. Delete the Job to free it",
                        end.job_id,
                    )
    if disposition == "completed" or (
        outcome is not None and disposition == "identity_superseded"
    ):
        await complete_vm_cleanup_permit(
            end.recovery_store,
            cleanup,
            outcome=disposition,
            provisioner=end.provisioner,
        )
    return FreedJobVM(str(disposition), outcome, disk_kept=kept)
