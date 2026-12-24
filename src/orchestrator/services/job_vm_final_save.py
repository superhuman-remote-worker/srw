"""The disk of an ended VM Job goes only after its files were saved.

One question, :func:`job_disk_decision`, asked by every clean-up that is not a
person's and wants to delete such a disk. It is asked again under the Job's row
lock where the clean-up is admitted
(``VMWorkspaceRecoveryStore.acquire_cleanup_permit_on_conn``).

The proof is a mark in the VM's own record, ``context.vm.final_save``, written
by :func:`save_job_vm` for a strict save that began while the Job did not run.
It names what could have changed the files since: the Job's last claim, the
claims of the Jobs that work in the same VM, and the moment the save began. Any
later claim, and any later access by a person, makes it worthless.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone
from typing import Any
from uuid import UUID, uuid4

from orchestrator.services.vm_workspace_recovery_store import (
    _REAPABLE_JOB_STATUSES,
    acquire_vm_cleanup_permit,
    complete_vm_cleanup_permit,
    completed_cleanup_outcome,
    vm_cleanup_kwargs,
)
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY

FINAL_SAVE_KEY = "final_save"

_VM_NAME = (
    "COALESCE({0}.context->'vm'->>'vm_name',{0}.context->'vm'->>'name',"
    "{0}.context->'vm'->>'ssh_host')"
)

#: Who else can have changed the files of the VM of ``jobs``, for a SELECT from
#: ``jobs``. A person's access ends with its lease, also when it is closed later.
#: A child works in its parent's VM under a claim of its own.
OTHER_WRITERS_SQL = f"""(SELECT jsonb_build_object(
    'access_until', (
        SELECT extract(epoch FROM max(LEAST(lease.closed_at,lease.expires_at)))::float8
        FROM vm_idle_access_leases lease
        WHERE lease.owner_kind='job' AND lease.owner_id=jobs.id),
    'running', COALESCE(bool_or(
        child.status NOT IN ('completed','failed','cancelled')), FALSE),
    'claims', COALESCE(jsonb_agg(
        jsonb_build_array(child.id,
            child.context->'{WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY}')
        ORDER BY child.id) FILTER (WHERE jsonb_typeof(
            child.context->'{WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY}')<>'null'),
        '[]'::jsonb))
    FROM jobs child
    WHERE child.parent_job_id=jobs.id
      AND (child.context->>'inherits_parent_workspace'='true'
           OR {_VM_NAME.format("child")}={_VM_NAME.format("jobs")}))"""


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


def job_vm_is_saved(context: Mapping[str, Any], others: Any = None) -> bool:
    """True when the present save holds everything that was done in this VM."""
    mark = _object(_object(context.get("vm")).get(FINAL_SAVE_KEY))
    snapshot = _object(context.get("snapshot"))
    others = _object(others)
    access_until = others.get("access_until")
    return (
        mark.get("version") == 1
        and _is_whole_vm_save(snapshot)
        and mark.get("saved_at") == snapshot["created_at"]
        and mark.get("claim") == claim_digest(context)
        and mark.get("others") == _digest(others.get("claims") or [])
        and not others.get("running")
        and (access_until is None or access_until < (mark.get("began_at") or 0))
    )


def job_disk_decision(
    context: Mapping[str, Any], *, store_configured: bool, others: Any = None
) -> str:
    """``purge`` when the disk of this ended Job may go, else ``save``."""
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
    """Failed saves of this ended Job. Those from before its end do not count."""
    vm = _object(context.get("vm"))
    if not _of_this_end(context, vm.get("snapshot_attempts_claim")):
        return 0
    return int(vm.get("snapshot_attempts") or 0)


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


def failed_save(tries: int, claim: str | None, *, now: float) -> dict[str, Any]:
    """What a failed save of an ended Job adds to its VM's record.

    The next try waits 1, 2, 4, 8 minutes, and at most 6 hours.
    """
    return {
        "snapshot_attempts": tries + 1,
        "snapshot_attempts_claim": claim or "none",
        "save_retry_at": now + 60 * min(2 ** min(tries, 10), 360),
    }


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
            "others": _digest(_object(seen["others"]).get("claims") or []),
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


async def admit_job_disk_purge(
    recovery_store: Any, *, job_id: str, identity: Any
) -> tuple[Any, bool]:
    """Ask for the purge that a person's delete makes, saved or not.

    Returns the permit, and whether it is the typed purge of a disk that an
    earlier clean-up kept. The reaper's own clean-up of this VM is taken back
    when it was never sent: it would hold this one, for good if its disk may
    not go.
    """
    from orchestrator.services.vm_job_retained_disk_purge import (
        acquire_job_retained_disk_purge,
    )

    await recovery_store.withdraw_unsent_job_vm_delete(job_id, identity)
    retained = await acquire_job_retained_disk_purge(
        recovery_store, job_id=job_id, identity=identity
    )
    if retained is not None:
        return retained, True
    return (
        await acquire_vm_cleanup_permit(
            recovery_store,
            owner_kind="job",
            owner_id=job_id,
            identity=identity,
            source="public_vm_delete",
            purge_disk=True,
        ),
        False,
    )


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
