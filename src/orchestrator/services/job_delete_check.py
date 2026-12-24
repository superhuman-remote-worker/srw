"""Can the Delete of this Job finish? Asked before it takes anything.

A Delete takes the conversation, the VM, the snapshot and the repository, and the
row last. What would hold the row in the end is asked first, and once more in the
transaction that ends the Job. A Job whose Delete is refused is as it was.

Only PostgreSQL is asked, and nothing is written. What the VM controller must be
asked for is in ``job_vm_without_charge``.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping
from typing import Any
from uuid import UUID

from orchestrator.services.vm_workspace_recovery_store import (
    _ENDED_JOB_STATUSES,
    AGENT_WORKS_SQL,
    JOB_WITHOUT_CHARGE_SQL,
    WAITING_JOB_STATUSES,
)
from shared.pinned_vm_creation_retirement import REPLACED_VM_KEY

logger = logging.getLogger(__name__)


class JobDeleteRefused(RuntimeError):
    """This Delete cannot finish.

    ``code`` and ``message`` are for the person, ``status`` is that of the answer:
    503 when it may pass by itself.
    """

    def __init__(self, code: str, message: str, *, status: int = 409) -> None:
        super().__init__(message)
        self.code, self.message, self.status = code, message, status


def job_running() -> JobDeleteRefused:
    return JobDeleteRefused(
        "job_running",
        "The job was not deleted: an agent still works on it. Cancel the job first, "
        "then delete it.",
    )


def vm_in_use(why: str) -> JobDeleteRefused:
    logger.info("The VM of a job that is deleted is still in use: %s", why)
    return JobDeleteRefused(
        "vm_in_use",
        "The job was not deleted: its VM is still in use, or is being cleaned up. "
        "Close the editor and other access to it, then delete the job again in a "
        "minute.",
        status=503,
    )


def as_object(value: Any) -> dict[str, Any]:
    if isinstance(value, str):
        value = json.loads(value)
    return dict(value) if isinstance(value, Mapping) else {}


def vm_records(context: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The VM records of a Job, newest first, each with the one it carries."""
    records = []
    for key in ("vm", "last_vm"):
        record = as_object(context.get(key))
        while record:
            records.append(record)
            record = as_object(record.get(REPLACED_VM_KEY))
    return records


def works_in_the_parents_vm(job: Mapping[str, Any]) -> bool:
    """A child that shares the workspace has a copy of the record and no VM.

    The same question as that of the row's guard in PostgreSQL.
    """
    context = as_object(job.get("context"))
    contract = context.get("_workspace_contract")
    return (
        job.get("parent_job_id") is not None
        and context.get("inherits_parent_workspace") is True
        and (
            contract is None
            or as_object(contract).get("assignment_source") == "parent_inheritance"
        )
    )


async def has_no_charge(conn: Any, job_id: str | UUID) -> bool:
    """Whether no VM of this Job was ever charged. False if there is no such Job."""
    return (
        await conn.fetchval(
            f"SELECT {JOB_WITHOUT_CHARGE_SQL} FROM jobs WHERE id=$1", UUID(str(job_id))
        )
        is True
    )


async def refuse_a_delete_that_cannot_finish(conn: Any, job_id: str | UUID) -> None:
    """Raises :class:`JobDeleteRefused`. It reads the row itself, also when the
    caller has it: in a transaction this is what the row says under its lock."""
    owner = UUID(str(job_id))
    job = await conn.fetchrow(
        "SELECT parent_job_id,execution_lane,status::text AS status,context,"
        f"{JOB_WITHOUT_CHARGE_SQL} AS no_charge,{AGENT_WORKS_SQL} AS agent_works "
        "FROM jobs WHERE id=$1",
        owner,
    )
    if job is None or works_in_the_parents_vm(job):
        return
    if job["no_charge"] is True:
        await _without_a_charge(conn, owner, job)


async def _without_a_charge(conn: Any, owner: UUID, job: Mapping[str, Any]) -> None:
    if not vm_records(as_object(job["context"])):
        # It had no VM.
        return
    if (
        job["execution_lane"] == "pinned"
        and job["status"] not in _ENDED_JOB_STATUSES | WAITING_JOB_STATUSES
    ):
        raise job_running()
    used = await conn.fetchval(
        "SELECT CASE WHEN EXISTS(SELECT 1 FROM vm_idle_access_leases "
        "WHERE owner_kind='job' AND owner_id=$1 AND closed_at IS NULL "
        "AND expires_at>clock_timestamp()) THEN 'access' "
        "WHEN EXISTS(SELECT 1 FROM vm_workspace_recoveries WHERE owner_kind='job' "
        "AND owner_id=$1 AND resolved_at IS NULL) "
        "OR EXISTS(SELECT 1 FROM vm_workspace_recovery_jobs WHERE job_id=$1 "
        "AND resolved_at IS NULL) THEN 'recovery' "
        "WHEN EXISTS(SELECT 1 FROM vm_idle_operations WHERE owner_kind='job' "
        "AND owner_id=$1 AND closed_at IS NULL) THEN 'sleep' "
        "WHEN $2::boolean THEN 'agent' END",
        owner,
        job["agent_works"],
    )
    if used is not None:
        raise vm_in_use(used)


__all__ = [
    "JobDeleteRefused",
    "as_object",
    "has_no_charge",
    "job_running",
    "refuse_a_delete_that_cannot_finish",
    "vm_in_use",
    "vm_records",
    "works_in_the_parents_vm",
]
