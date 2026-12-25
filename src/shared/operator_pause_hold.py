"""Durable explicit-resume boundary shared by the pinned and stateless lanes.

A public pause parks the job as ``paused``, unassigned and freeze-free. That
is also the runnable shape every system-initiated pause (dispatcher
preemption, agent release, orphan and lease recovery, backoff redispatch)
relies on to be picked up again, so without a marker the dispatcher resumed an
operator-paused job on its next pass (job 65e8729d, 2026-09-20).

The public pause therefore stamps ``context._operator_pause_hold`` in the same
jobs-row write that parks the job. Everything that re-admits a paused job
refuses a row carrying it: the pinned dispatcher's candidate query and claim
CAS, the stateless admission query and enqueue CAS, and the stateless worker
claim's jobs-row CAS. A pass that selected the row before the pause landed
therefore still cannot run it. Internal resume writes (queued feedback, urgent
replies, completion bounces) merge around the marker and leave the job held;
on the stateless lane they expose no runnable queue unit. Only an explicit
authorized resume (or an admin assignment) removes it, in the same write that
re-queues or claims the job, and only while the marker is still the one that
request observed: the caller passes :func:`operator_pause_lift_token` of the
row it authorized, and a newer pause makes the write lose its CAS instead of
being crossed.

The same restriction also holds infrastructure recovery after its bounded
retry budget is exhausted. That source is ``workspace_recovery_exhausted``;
it records no human actor and grants no cleanup or execution authority. The
historical context key stays stable so every existing admission/claim fence
also covers this source. ``workspace_recovery_unavailable`` likewise holds an
interrupted command whose outcome is unknown. Its separate typed cleanup
receipt, when present, must settle before explicit Resume; the hold itself
never grants cleanup or execution authority.

Presence alone holds, whatever the value's shape (fail-closed). The marker is
jobs-row state, so it survives orchestrator and worker restarts. Stdlib-only:
both the orchestrator and the stateless worker (agent image) import it.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from shared.worker_execution_hold import (
    WORKER_EXECUTION_HOLD_KEY,
    WORKER_EXECUTION_HOLD_REASON,
    worker_execution_held_sql,
)

OPERATOR_PAUSE_HOLD_CONTEXT_KEY = "_operator_pause_hold"
OPERATOR_PAUSE_HOLD_VERSION = 1
LAST_OPERATOR_PAUSE_HOLD_CONTEXT_KEY = "last_operator_pause_hold"

#: The holds that a job's workspace is the reason for.
WORKSPACE_HOLD_SOURCES = frozenset(
    {
        "workspace_recovery_unavailable",
        "workspace_recovery_exhausted",
        "workspace_disk_full",
    }
)

#: Statuses of a job whose subjobs the dispatcher does not start.
STOPPED_PARENT_STATUSES_SQL = "('paused', 'cancelled', 'failed')"
#: ``held_by`` of a job whose completion report the server could not process.
#: Only an administrator moves it on, and a Resume is refused until then.
COMPLETION_REPORT_PARKED = "completion_report_parked"


def operator_pause_hold_present_sql(context_expression: str = "context") -> str:
    """SQL predicate: the row carries an operator pause hold of any shape."""

    return (
        f"(COALESCE({context_expression}, '{{}}'::jsonb) "
        f"? '{OPERATOR_PAUSE_HOLD_CONTEXT_KEY}' OR {worker_execution_held_sql(context_expression)})"
    )


def operator_pause_held_ancestor_sql(job_id_expression: str) -> str:
    """SQL predicate: some ancestor of the job is paused under an operator hold.

    The children a public pause cascades to (or that were waiting when it
    landed) carry no hold of their own; they wait behind the held parent. The
    dispatcher's ancestor guard covers admission; this covers every claim and
    wake that reaches a child directly.
    """

    return f"""EXISTS (
    WITH RECURSIVE held_lineage(ancestor_id) AS (
        SELECT parent_job_id FROM jobs
         WHERE id = {job_id_expression} AND parent_job_id IS NOT NULL
        UNION
        SELECT lineage_job.parent_job_id
          FROM jobs AS lineage_job
          JOIN held_lineage ON lineage_job.id = held_lineage.ancestor_id
         WHERE lineage_job.parent_job_id IS NOT NULL
    )
    SELECT 1 FROM held_lineage
      JOIN jobs AS held_ancestor ON held_ancestor.id = held_lineage.ancestor_id
     WHERE (held_ancestor.status = 'paused' OR {worker_execution_held_sql("held_ancestor.context")})
       AND {operator_pause_hold_present_sql("held_ancestor.context")}
)"""


def stopped_ancestor_sql(job: str) -> str:
    """SQL value: the nearest job above ``job`` that keeps it from starting.

    The dispatcher's rule, for a reader of the row under the alias ``job``: NULL
    for a job that does not wait to be started. Depth-capped, because the schema
    permits a cycle of parents.
    """

    return f"""CASE WHEN {job}.status IN ('created', 'paused')
     AND {job}.parent_job_id IS NOT NULL THEN (
    WITH RECURSIVE above(id, depth) AS (
        SELECT {job}.parent_job_id, 1
        UNION ALL
        SELECT parent.parent_job_id, above.depth + 1
          FROM above JOIN jobs AS parent ON parent.id = above.id
         WHERE parent.parent_job_id IS NOT NULL AND above.depth < 20
    )
    SELECT stopped.id FROM above JOIN jobs AS stopped ON stopped.id = above.id
     WHERE stopped.status IN {STOPPED_PARENT_STATUSES_SQL}
     ORDER BY above.depth LIMIT 1
) END"""


def operator_pause_hold_matches_sql(context_expression: str, parameter: str) -> str:
    """SQL predicate: the row's hold is exactly the one a lift token names.

    ``''`` names "no hold" (or one without a readable id), matching
    :func:`operator_pause_lift_token`.
    """

    hold_id = f"({context_expression})->'{OPERATOR_PAUSE_HOLD_CONTEXT_KEY}'->'hold_id'"
    return (
        f"CASE WHEN jsonb_typeof({hold_id}) = 'string' "
        f"THEN {hold_id}#>>'{{}}' ELSE '' END = {parameter}::text"
    )


def operator_pause_hold_lift_sql(context_expression: str) -> str:
    """SQL context value with the hold removed and stashed for provenance."""

    return (
        f"((COALESCE({context_expression}, '{{}}'::jsonb) "
        f"- '{OPERATOR_PAUSE_HOLD_CONTEXT_KEY}') || CASE "
        f"WHEN COALESCE({context_expression}, '{{}}'::jsonb) "
        f"? '{OPERATOR_PAUSE_HOLD_CONTEXT_KEY}' "
        f"THEN jsonb_build_object('{LAST_OPERATOR_PAUSE_HOLD_CONTEXT_KEY}', "
        f"({context_expression})->'{OPERATOR_PAUSE_HOLD_CONTEXT_KEY}' "
        "|| jsonb_build_object('lifted_at', to_jsonb(now()))) "
        "ELSE '{}'::jsonb END)"
    )


def error_message_without_hold_sql(also: tuple[str, ...] = ()) -> str:
    """SQL value for ``jobs.error_message`` in the write that ends a hold.

    A person's pause writes no text. Every other hold of a paused Job says why it
    waits, in the same write, and that is not true any more. The hold after a lost
    worker does so too when a person had paused the Job before. ``also`` names
    other texts that end with the wait. Any other error stays.
    """

    source = f"context->'{OPERATOR_PAUSE_HOLD_CONTEXT_KEY}'->>'source'"
    ends = (
        f"COALESCE({source},'public_pause')<>'public_pause' "
        f"OR context ? '{WORKER_EXECUTION_HOLD_KEY}'"
    )
    for text in also:
        ends += " OR error_message='" + text.replace("'", "''") + "'"
    return f"CASE WHEN status='paused' AND ({ends}) THEN NULL ELSE error_message END"


HELD_FEEDBACK_REASON = (
    "This job was held pending an explicit resume. Every message that arrived while "
    "it was held is included below, oldest first, followed by any feedback "
    "given with the resume."
)


def operator_pause_hold_merged_feedback_sql(
    context_expression: str, merge_expression: str, reason_parameter: str
) -> str:
    """SQL ``jsonb`` overlay that appends held feedback instead of replacing it.

    A resume write merges ``queued_feedback`` wholesale. While the row being
    updated (``context_expression`` is the pre-update value) carries a hold,
    each internal resume and the final explicit resume append to the feedback
    already queued, oldest first, so nothing queued behind the hold is lost.
    Returns ``'{}'`` (no overlay) otherwise.
    """

    return appended_queued_feedback_sql(
        context_expression,
        merge_expression,
        reason_parameter,
        when=operator_pause_hold_present_sql(context_expression),
    )


def appended_queued_feedback_sql(
    context_expression: str,
    merge_expression: str,
    reason_parameter: str,
    *,
    when: str,
) -> str:
    """SQL ``jsonb`` overlay that appends queued feedback when ``when`` holds.

    ``when`` is an SQL predicate on the pre-update row. While it holds and
    both the row and the merge carry a ``queued_feedback`` string, the merged
    value is the row's feedback, a ``---`` separator and the merge's feedback,
    with ``reason_parameter`` as its ``queued_feedback_reason``. The row's
    feedback is the one not delivered yet: a delivery removes it. Returns
    ``'{}'`` (no overlay) otherwise.
    """

    return (
        f"CASE WHEN {when} "
        f"AND jsonb_typeof(({context_expression})->'queued_feedback') = 'string' "
        f"AND jsonb_typeof(({merge_expression})->'queued_feedback') = 'string' "
        "THEN jsonb_build_object("
        "'queued_feedback', "
        f"(({context_expression})->>'queued_feedback') || E'\\n\\n---\\n\\n' "
        f"|| (({merge_expression})->>'queued_feedback'), "
        f"'queued_feedback_reason', {reason_parameter}::text) "
        "ELSE '{}'::jsonb END"
    )


def joined_queued_feedback(queued: str, feedback: str) -> str:
    """``feedback`` after the ``queued`` text, separated as in the SQL above.

    ``queued`` itself when it ends with ``feedback`` as a whole text already (a
    double click). Words inside a text are no repeat, and neither is an earlier
    text: sent again after another one, it is what the person wants now.
    """

    separator = "\n\n---\n\n"
    if f"{separator}{queued}".endswith(f"{separator}{feedback}"):
        return queued
    return f"{queued}{separator}{feedback}"


def operator_pause_hold_jsonb_sql(
    *, hold_id_parameter: str, source_parameter: str, paused_by_parameter: str
) -> str:
    """SQL ``jsonb`` value for a hold requiring an explicit resume."""

    return (
        "jsonb_build_object("
        f"'version', {OPERATOR_PAUSE_HOLD_VERSION}, "
        f"'hold_id', {hold_id_parameter}::text, "
        f"'source', {source_parameter}::text, "
        f"'paused_by', {paused_by_parameter}::text, "
        "'paused_at', to_jsonb(now()))"
    )


def _context(value: Any) -> Mapping[str, Any]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return {}
    return value if isinstance(value, Mapping) else {}


def operator_pause_hold_present(context: Any) -> bool:
    """Python mirror of :func:`operator_pause_hold_present_sql` for a context."""

    current = _context(context)
    return (
        OPERATOR_PAUSE_HOLD_CONTEXT_KEY in current
        or WORKER_EXECUTION_HOLD_KEY in current
    )


def explicit_resume_hold_source(context: Any) -> str | None:
    """Who or what holds a job until an explicit resume; None when nothing does.

    For a reader of the job. A ``paused`` job without a hold is picked up
    again by the dispatcher, so only this value tells "waiting for a person"
    from "waiting for capacity". The value is the hold's ``source``: the
    public pause's own name, or the recovery fence that set it. A hold of an
    unexpected shape still holds (presence alone does), and reads ``unknown``.
    The hold after a lost worker comes first: a Resume is refused while it is
    there, also when a person had paused the job before.
    """

    current = _context(context)
    if WORKER_EXECUTION_HOLD_KEY in current:
        return WORKER_EXECUTION_HOLD_REASON
    if OPERATOR_PAUSE_HOLD_CONTEXT_KEY in current:
        marker = current[OPERATOR_PAUSE_HOLD_CONTEXT_KEY]
        source = marker.get("source") if isinstance(marker, Mapping) else None
        return source if isinstance(source, str) and source else "unknown"
    return None


def job_hold(
    context: Any,
    *,
    status: Any,
    stopped_ancestor_id: Any = None,
    completion_report_parked: bool = False,
) -> dict[str, Any]:
    """``held_by`` and ``held_by_job_id``, as the job list and the progress say it.

    ``held_by`` is what holds a paused job: first what a Resume is refused for,
    then the hold that a Resume lifts. A cancel leaves that one in the row, so a
    job of another status is not held. An installed ``srw`` takes every value for
    "a person has to act on this job".

    So the job above that the dispatcher waits for (:func:`stopped_ancestor_sql`)
    is only named in ``held_by_job_id``, and only once nothing holds the job
    itself. A Resume of a stateless job does start it below a stopped job that is
    not held (:func:`operator_pause_held_ancestor_sql`), if its workspace is there.
    """

    held_by = None
    if status == "paused":
        held_by = (
            COMPLETION_REPORT_PARKED
            if completion_report_parked
            else explicit_resume_hold_source(context)
        )
    return {
        "held_by": held_by,
        "held_by_job_id": stopped_ancestor_id if held_by is None else None,
    }


def public_pause_hold_current(context: dict) -> bool:
    """Whether a person's public Pause holds the job, and nothing else does.

    True only for a well-formed hold the public Pause wrote (this version,
    ``source == "public_pause"``, a non-empty ``hold_id``) and no worker
    execution hold. A recovery hold (another ``source``) or an unknown
    command outcome is not a wait for a person, unlike
    :func:`operator_pause_hold_present`, which any shape satisfies.

    The idle wait and the automatic cleanup of a job's workspace both ask this
    (:mod:`shared.container_idle_wait`).
    """
    if not isinstance(context, dict) or WORKER_EXECUTION_HOLD_KEY in context:
        return False
    pause = context.get(OPERATOR_PAUSE_HOLD_CONTEXT_KEY)
    return (
        isinstance(pause, dict)
        and type(pause.get("version")) is int
        and pause["version"] == OPERATOR_PAUSE_HOLD_VERSION
        and pause.get("source") == "public_pause"
        and isinstance(pause.get("hold_id"), str)
        and bool(pause["hold_id"])
    )


def operator_pause_lift_already_consumed(
    job: Mapping[str, Any] | None, token: str, *, feedback: str | None
) -> bool:
    """Whether a losing explicit resume duplicated the one that lifted ``token``.

    True only when that exact hold was lifted (and no newer one set) and this
    request adds nothing the winner did not queue: no feedback, or feedback
    still present in the queued text. Otherwise the loss is a real conflict.
    """

    if not token or job is None:
        return False
    context = _context(job.get("context"))
    if OPERATOR_PAUSE_HOLD_CONTEXT_KEY in context:
        return False
    lifted = context.get(LAST_OPERATOR_PAUSE_HOLD_CONTEXT_KEY)
    if not isinstance(lifted, Mapping) or lifted.get("hold_id") != token:
        return False
    if not feedback:
        return True
    queued = context.get("queued_feedback")
    return isinstance(queued, str) and feedback in queued


def operator_pause_lift_token(job: Mapping[str, Any] | None) -> str:
    """Hold id an explicit resume observed on ``job``; ``''`` when unheld."""

    marker = _context(job.get("context") if job else None).get(
        OPERATOR_PAUSE_HOLD_CONTEXT_KEY
    )
    hold_id = marker.get("hold_id") if isinstance(marker, Mapping) else None
    return hold_id if isinstance(hold_id, str) else ""


__all__ = [
    "COMPLETION_REPORT_PARKED",
    "HELD_FEEDBACK_REASON",
    "STOPPED_PARENT_STATUSES_SQL",
    "appended_queued_feedback_sql",
    "error_message_without_hold_sql",
    "job_hold",
    "joined_queued_feedback",
    "LAST_OPERATOR_PAUSE_HOLD_CONTEXT_KEY",
    "OPERATOR_PAUSE_HOLD_CONTEXT_KEY",
    "OPERATOR_PAUSE_HOLD_VERSION",
    "operator_pause_held_ancestor_sql",
    "operator_pause_hold_jsonb_sql",
    "operator_pause_hold_lift_sql",
    "operator_pause_hold_matches_sql",
    "operator_pause_hold_merged_feedback_sql",
    "operator_pause_hold_present",
    "operator_pause_hold_present_sql",
    "operator_pause_lift_already_consumed",
    "operator_pause_lift_token",
    "public_pause_hold_current",
    "stopped_ancestor_sql",
]
