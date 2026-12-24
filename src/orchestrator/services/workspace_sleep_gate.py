"""Whether a job has unfinished execution work, which keeps its Pod.

A job that waits for a person can still have a command of its own being
finished: a completion report nobody has worked off yet, a control (a Resume,
an Approve, a Cancel) between its claim and its last write, or a live worker
that still holds the job's batch. Taking the Pod away under such work loses its
result or leaves the job hanging. Every place that decides whether a job's
workspace may be released asks here, in the statement or the transaction that
decides:
:func:`~orchestrator.services.container_idle_release_store.record_idle_release`,
:func:`~orchestrator.services.container_idle_release_store.idle_release_authority`
and the settle's admission
(``prepare_managed_repository_workspace_cleanup_intent``).

The answer does not depend on ``completionCommandsEnabled``: a command
accepted while it was on is still unfinished after it was turned off. Nothing
here takes a lock or writes.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.completion_control import completion_control_claim_active
from shared.run_queue import REAPER_GRACE_SECONDS

UnfinishedWork = Literal["command", "control_claim", "worker_batch"]


def unfinished_command_sql(job: str) -> str:
    """The SQL condition "this job has an unfinished completion command".

    ``job`` is the SQL expression of the job's id (``"j.id"``, ``"$1"``),
    written in code, never input. A ``parked`` command counts: it waits for
    an administrator, who may let it run again.
    """
    return (
        "EXISTS (SELECT 1 FROM job_completion_commands open_command "
        f"WHERE open_command.job_id = {job} "
        "AND open_command.state IN ('pending', 'finalizing', 'parked'))"
    )


def leased_worker_batch_sql(job: str) -> str:
    """The SQL condition "a live worker holds this job's batch".

    ``job`` as for :func:`unfinished_command_sql`. The lease counts until the
    reaper would take it from a silent worker: its expiry plus
    ``REAPER_GRACE_SECONDS``. The row alone is not enough: the reaper leaves
    the lease of a worker that got its bundle and died as it is while the job
    waits for a person, so the row stays ``leased`` for good.

    A plain read of the queue row, never a locking one: the order of locks is
    queue, then job, and the callers hold the job's row.
    """
    return (
        "EXISTS (SELECT 1 FROM run_queue leased_batch "
        f"WHERE leased_batch.unit_id = {job} "
        "AND leased_batch.unit_kind = 'worker_batch' "
        "AND leased_batch.state = 'leased' "
        "AND leased_batch.leased_until > "
        f"clock_timestamp() - make_interval(secs => {REAPER_GRACE_SECONDS}))"
    )


def unfinished_work_columns_sql(job: str) -> str:
    """The columns :func:`unfinished_work_in_row` reads, for a SELECT list."""
    return (
        f"{unfinished_command_sql(job)} AS command_open, "
        f"{leased_worker_batch_sql(job)} AS worker_batch_leased, "
        "extract(epoch FROM clock_timestamp())::float8 AS now_epoch"
    )


def unfinished_work_in_row(
    row: Mapping[str, Any], context: Mapping[str, Any]
) -> UnfinishedWork | None:
    """The unfinished work of a job, from the columns of
    :func:`unfinished_work_columns_sql` and the job's decoded context.

    The claim of a control counts until it expires on the database's clock,
    which the row carries; a claim that cannot be read counts
    (:func:`completion_control_claim_active`).
    """
    if row["command_open"]:
        return "command"
    if completion_control_claim_active(context, now_epoch=row["now_epoch"]):
        return "control_claim"
    if row["worker_batch_leased"]:
        return "worker_batch"
    return None


async def unfinished_execution_work_on_conn(
    conn, *, job_id: UUID, context: Mapping[str, Any]
) -> UnfinishedWork | None:
    """The job's unfinished execution work, or None.

    A statement of its own, for a caller that holds the job's row lock and
    passes the context it read under it: accepting a command and claiming a
    control take the same lock, so either is seen here or comes after the
    caller's own write.
    """
    row = await conn.fetchrow(
        f"SELECT {unfinished_work_columns_sql('$1::uuid')}", job_id
    )
    return unfinished_work_in_row(row, context)


__all__ = [
    "UnfinishedWork",
    "leased_worker_batch_sql",
    "unfinished_command_sql",
    "unfinished_execution_work_on_conn",
    "unfinished_work_columns_sql",
    "unfinished_work_in_row",
]
