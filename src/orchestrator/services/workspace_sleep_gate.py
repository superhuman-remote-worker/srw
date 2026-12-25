"""Whether a waiting job may sleep, and the unfinished work that forbids it.

**May it sleep?** :func:`read_job_sleep_facts_on_conn` reads what the answer
depends on and :func:`job_sleep_decision` answers from those facts alone,
through the one policy (:func:`~shared.workspace_idle_policy.evaluate_idle`).
The reader is for a job in a container; a job on another kind of machine has a
reader of its own and the same decision. What only one way of releasing asks (a
release already under way, one dropped a moment ago) stays with that release.

**Unfinished execution work.** A job that waits for a person can still have a
command of its own being finished: a completion report nobody has worked off
yet, a control (a Resume, an Approve, a Cancel) between its claim and its last
write, or a live worker that still holds the job's batch. Taking the Pod away
under such work loses its result or leaves the job hanging. Every place that
decides whether a job's workspace may be released asks here, in the statement
or the transaction that decides:
:func:`~orchestrator.services.container_idle_release_store.record_idle_release`,
:func:`~orchestrator.services.container_idle_release_store.idle_release_authority`
and the settle's admission
(``prepare_managed_repository_workspace_cleanup_intent``).

**A live talk** counts as such work, with a reason of its own: a job can wait
while somebody is on the phone with it (:func:`live_talk_sql`). The reaper and
the release of a VM, which do not ask the gate, ask for it themselves.

The answer does not depend on ``completionCommandsEnabled``: a command
accepted while it was on is still unfinished after it was turned off. Nothing
here takes a lock or writes.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import UUID

from orchestrator.services.completion_control import completion_control_claim_active
from orchestrator.services.workspace_access_leases import (
    ACCESS_LEASE_TTL_SECONDS,
    AccessState,
    read_access_state_on_conn,
)
from shared.container_idle_wait import (
    container_job_runtime_identity,
    container_job_wait_kind,
)
from shared.run_queue import REAPER_GRACE_SECONDS
from shared.workspace_idle_policy import (
    ActivityLeaseView,
    IdleDecision,
    IdleEpisode,
    IdlePolicyError,
    RuntimeIdentity,
    evaluate_idle,
    read_episode,
)

UnfinishedWork = Literal["command", "control_claim", "worker_batch", "live_talk"]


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


def live_talk_sql(job: str) -> str:
    """The SQL condition "somebody talks to this job now".

    ``job`` as for :func:`unfinished_command_sql`. A talk (a phone call) runs
    while its row is ``ringing`` or ``active``, but the end of one is not
    always written: the orchestrator may stop while it rings, and the line or
    its pod may be gone for good. So a row counts for a limited time: 120
    seconds from its creation while it rings, and the longest talk its line
    allows (900 seconds when that is no whole number) plus 120 seconds once it
    is active. That starts when the call was accepted, by the clock of the pod,
    but at most 120 seconds after the row was made. The pod's lease on the row
    says less: it runs out in a talk that moves to another pod, and a dead pod
    still holds one.
    """
    longest = "talk.handoff->'limits'->>'max_duration_s'"
    return (
        "EXISTS (SELECT 1 FROM live_sessions talk "
        f"WHERE talk.job_id = {job} AND clock_timestamp() < CASE talk.status "
        "WHEN 'ringing' THEN talk.created_at + interval '120 seconds' "
        "WHEN 'active' THEN LEAST(COALESCE(talk.accepted_at, talk.created_at), "
        "talk.created_at + interval '120 seconds') "
        "+ make_interval(secs => 120 + "
        f"CASE WHEN {longest} ~ '^[0-9]{{1,5}}$' THEN ({longest})::int "
        "ELSE 900 END) END)"
    )


async def live_talk_holds_on_conn(conn, *, job_id: UUID) -> bool:
    """Whether somebody talks to a job that has not ended.

    For a cleanup that does not ask the gate. Binding a talk to a job waits for
    the job's row (its foreign key takes it), so a caller that holds the row
    ``FOR UPDATE`` sees the talk or comes before it.
    """
    return bool(
        await conn.fetchval(
            f"SELECT {live_talk_sql('j.id')} FROM jobs j WHERE j.id = $1::uuid "
            "AND j.status NOT IN ('completed', 'failed', 'cancelled')",
            job_id,
        )
    )


def unfinished_work_columns_sql(job: str) -> str:
    """The columns :func:`unfinished_work_in_row` reads, for a SELECT list."""
    return (
        f"{unfinished_command_sql(job)} AS command_open, "
        f"{leased_worker_batch_sql(job)} AS worker_batch_leased, "
        f"{live_talk_sql(job)} AS live_talk, "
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
    if row["live_talk"]:
        return "live_talk"
    return None


def open_work_reason(work: str) -> str:
    """The reason a release gives for open work: a live talk and a child on the
    Pod (``shared_child``) have their own, the rest is ``completion_open``."""
    return work if work in ("live_talk", "shared_child") else "completion_open"


async def unfinished_execution_work_on_conn(
    conn, *, job_id: UUID, context: Mapping[str, Any]
) -> UnfinishedWork | None:
    """The job's unfinished execution work, or None.

    A statement of its own, for a caller that holds the job's row lock and
    passes the context it read under it: accepting a command, claiming a
    control and binding a talk take the same lock, so each is seen here or
    comes after the caller's own write.
    """
    row = await conn.fetchrow(
        f"SELECT {unfinished_work_columns_sql('$1::uuid')}", job_id
    )
    return unfinished_work_in_row(row, context)


@dataclass(frozen=True, slots=True)
class JobSleepFacts:
    """What :func:`job_sleep_decision` needs to know of one job.

    ``now`` is the database's clock. ``wait_kind`` is None when the job waits
    for nobody, ``runtime`` when it has no ready machine, ``episode`` when none
    is open or it cannot be read. A reader that knows the key of the wait
    gives ``wait_kind`` None when it is not the episode's ``wait_key``: the
    decision compares only the kinds. ``access.live`` says that somebody is
    connected; ``open_work`` names the unfinished execution work.
    """

    now: datetime
    wait_kind: str | None
    runtime: RuntimeIdentity | None
    episode: IdleEpisode | None
    access: AccessState
    open_work: str | None
    shared_child: bool
    restore_open: bool


def _decoded(value: Any) -> Any:
    return json.loads(value) if isinstance(value, str) else value


def _restore_open(context: Mapping[str, Any]) -> bool:
    """The job's workspace is still to be restored, or its restore is held."""
    workspace = context.get("workspace_container")
    restore = context.get("workspace_restore")
    return (
        isinstance(workspace, dict)
        and workspace.get("_snapshot_restore_required") is True
    ) or (isinstance(restore, dict) and restore.get("held") is True)


def shared_child_sql(job: str, pod_name: str) -> str:
    """The SQL condition "a child job that is not finished runs on this job's
    Pod".

    ``job`` and ``pod_name`` are the SQL expressions of the job's id and of the
    name of its Pod, written in code, never input. The question
    ``WorkspaceInstanceManager._live_shared_child_exists`` asks: a child that
    inherits this job's workspace (``inherits_parent_workspace``, which
    scholars and critics carry with no workspace record of their own), or one
    whose own workspace record names this Pod. The flag needs no Pod name;
    without one only the flag can match.
    """
    return (
        "EXISTS (SELECT 1 FROM jobs shared_child "
        f"WHERE shared_child.parent_job_id = {job} "
        "AND shared_child.status NOT IN ('completed', 'failed', 'cancelled') "
        "AND (shared_child.context->>'inherits_parent_workspace' = 'true' "
        "OR shared_child.context->'workspace_container'->>'pod_name' "
        f"= nullif({pod_name}, '')))"
    )


async def shared_child_exists_on_conn(
    conn, *, job_id: UUID, context: Mapping[str, Any]
) -> bool:
    """Whether a child that is not finished runs on the job's Pod.

    A statement of its own, for a caller that holds the job's row ``FOR
    UPDATE`` and passes the context it read under it. Creating a child waits
    for that lock (its foreign key takes the parent's row), so the child is
    either seen here or comes after the caller's own write. A finished child
    that goes on takes no lock here. Either one that comes too late waits at
    its dispatch until the job's workspace is awake again
    (``resolve_subjob_inherited_workspace``).
    """
    workspace = context.get("workspace_container")
    name = workspace.get("pod_name") if isinstance(workspace, dict) else None
    return bool(
        await conn.fetchval(
            f"SELECT {shared_child_sql('$1::uuid', '$2::text')}",
            job_id,
            name if isinstance(name, str) else None,
        )
    )


async def read_job_sleep_facts_on_conn(conn, row: Mapping[str, Any]) -> JobSleepFacts:
    """The facts of a job whose workspace is a container.

    ``row`` is the job's row as the caller read and locked it: ``id``,
    ``status``, ``assigned_agent_id``, ``context``, ``workspace_idle_revision``
    and ``workspace_idle_episode``. The rest is read in statements after that
    lock, on its connection. Accepting a command, claiming a control and
    opening a connection (``acquire_access_lease``) take the same lock first,
    and creating a child waits for it (:func:`shared_child_exists_on_conn`),
    so each is either seen here or comes after the caller's own write. The
    reader itself takes no lock.
    """
    job_id = UUID(str(row["id"]))
    context = _decoded(row["context"])
    if not isinstance(context, dict):
        context = {}
    now = await conn.fetchval("SELECT clock_timestamp()")
    try:
        episode = read_episode(
            _decoded(row["workspace_idle_episode"]),
            revision=row["workspace_idle_revision"],
        )
    except IdlePolicyError:
        episode = None
    return JobSleepFacts(
        now=now,
        wait_kind=container_job_wait_kind(
            status=row["status"],
            assigned_agent_id=row["assigned_agent_id"],
            context=context,
        ),
        runtime=container_job_runtime_identity(job_id, context),
        episode=episode,
        access=await read_access_state_on_conn(
            conn, owner_kind="job", owner_id=str(job_id)
        ),
        open_work=await unfinished_execution_work_on_conn(
            conn, job_id=job_id, context=context
        ),
        shared_child=await shared_child_exists_on_conn(
            conn, job_id=job_id, context=context
        ),
        restore_open=_restore_open(context),
    )


def job_sleep_decision(facts: JobSleepFacts, *, wait_seconds: int) -> IdleDecision:
    """Whether the job may sleep now: only the state ``eligible`` allows it.

    ``eligible`` is not yet the permission to release. The caller still checks
    that no release is open, that none was dropped a moment ago and, for a
    container, that the job's binding pins the host key
    (:func:`~orchestrator.services.container_idle_release_store.record_idle_release`).

    The wait is ``wait_seconds`` from the start of the episode or the last
    access, whichever is later. An episode counts only while it times the kind
    of wait the job is in. Whether sleep is switched on is the caller's
    question.
    """
    if facts.runtime is None:
        return IdleDecision("blocked", "runtime_changed")
    connections = ()
    if facts.access.live:
        # Open is open: how long it lasts is not asked again here, because a
        # reader may give the last access of an open connection as ``now``.
        until = facts.now + timedelta(seconds=ACCESS_LEASE_TTL_SECONDS)
        connections = (ActivityLeaseView("access", facts.runtime, until, True),)
    return evaluate_idle(
        facts.episode,
        now=facts.now,
        runtime=facts.runtime,
        human_wait_current=(
            facts.episode is not None and facts.episode.wait_kind == facts.wait_kind
        ),
        supported=True,
        enabled=True,
        warm_seconds=wait_seconds,
        leases=connections,
        restore_hold=facts.restore_open,
        last_access_at=facts.access.last_access_at,
        completion_hold=facts.open_work not in (None, "live_talk"),
        talk_hold=facts.open_work == "live_talk",
        dependent_hold=facts.shared_child,
    )


__all__ = [
    "JobSleepFacts",
    "UnfinishedWork",
    "job_sleep_decision",
    "leased_worker_batch_sql",
    "live_talk_holds_on_conn",
    "live_talk_sql",
    "open_work_reason",
    "read_job_sleep_facts_on_conn",
    "shared_child_exists_on_conn",
    "shared_child_sql",
    "unfinished_command_sql",
    "unfinished_execution_work_on_conn",
    "unfinished_work_columns_sql",
    "unfinished_work_in_row",
]
