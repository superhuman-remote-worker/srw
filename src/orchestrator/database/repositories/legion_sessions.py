"""The legion read's store, part 2: sessions and officers.

knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md,
§ Sessions, § Officers, § Whose units and § Data ("A second small index").
Part 1 (:mod:`.legion`) reads jobs and automations and owns the snapshot;
every read here takes the connection its :func:`~.legion.snapshot` yields and
refuses any other. The service (``orchestrator.services.legion``) maps the
facts returned here to wire states; this module only reads.

**Whether a turn is open** is the chat's own rule, never ``threads.status``
alone (it follows viewer presence on the pinned lane):

- pinned lane: the newest turn-lifecycle frame of the thread's *current*
  ``events_epoch`` is ``turn.started`` and the status is ``created``,
  ``active`` or ``awaiting_user``;
- stateless lane: the run queue decides. ``leased`` is an open turn (one
  claim runs one turn and holds its lease through an approval wait); a
  ``queued`` row with unconsumed input is a message waiting for an executor;
  a ``parked`` row waits for its owner. The journal only supplies the start.

**When the last turn ended** is the newest turn-ending frame *in any epoch*:
a rewind bumps the epoch and writes only ``rewind.done``, the reaper bumps it
before ``turn.interrupted``, and an attach after a terminal life bumps it, so
a current-epoch probe would lose a session inside its window. Every probe is
one lookup in ``idx_thread_events_turn_lifecycle`` (migration
``0598_thread_events_turn_lifecycle_idx.notx.sql``); without it each probe
walks back through an open turn's token frames. The kind lists are literals,
in step with the index predicate and with
:data:`orchestrator.services.session_state_snapshot.TURN_LIFECYCLE_KINDS`.

**Whose units.** Sessions are the caller's own on every admin setting (never
the ownerless rows the Sessions list also returns); officers are the posts in
the caller's member projects, or every post on "All data". An MCP
``project:`` scope narrows both to its project. Archived projects and
projects being deleted are out, as their frames are.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

from orchestrator.database.repositories.legion import (
    TITLE_MAX_CHARS,
    LegionViewer,
    StatementParams,
    frozen_model_sql,
    job_frozen_model_sql,
    json_object,
    member_projects_sql,
    require_snapshot,
    sql_list,
    text_id,
    visible_project_sql,
)
from orchestrator.database.repositories.officers import UNFINISHED_STATUSES
from orchestrator.services.session_state_snapshot import (
    TURN_END_KINDS,
    TURN_LIFECYCLE_KINDS,
)
from shared.session_retirement import (
    CLAIM_RETIREMENT_KEY,
    WORKSPACE_RETIREMENT_PENDING_KEY,
)

# --------------------------------------------------------------------------
# Vocabulary
# --------------------------------------------------------------------------

#: The ``threads.metadata`` key the End route merges (D24): when the owner
#: ended the session. It hides the session at once, but only while the
#: session is ``ending`` or ``ended`` and no turn started after it.
ENDED_BY_USER_KEY = "ended_by_user_at"

#: How long after its last turn ended a session at rest stays a unit (D4).
SESSION_WINDOW = timedelta(hours=24)

#: The candidate filter's slack on ``threads.last_activity``: saving the last
#: reply can bump it a little before the turn's ending frame is journaled.
CANDIDATE_SLACK = timedelta(minutes=5)

#: Thread statuses in which a runtime may run a turn.
LIVE_THREAD_STATUSES: tuple[str, ...] = ("created", "active", "awaiting_user")

#: What a session unit is doing, the first that holds: a turn is open
#: (``turn_open``); a stateless message waits for an executor; a stateless
#: turn is parked for its owner (a unit whatever the window says); else it
#: rests, its last turn having ended inside the window.
PHASE_OPEN = "open"
PHASE_QUEUED_INPUT = "queued_input"
PHASE_PARKED = "parked"
PHASE_RESTING = "resting"
SESSION_PHASES: tuple[str, ...] = (
    PHASE_OPEN,
    PHASE_QUEUED_INPUT,
    PHASE_PARKED,
    PHASE_RESTING,
)

_LIFECYCLE_SQL = sql_list(TURN_LIFECYCLE_KINDS)
_ENDS_SQL = sql_list(TURN_END_KINDS)
_LIVE_STATUSES_SQL = sql_list(LIVE_THREAD_STATUSES)
#: An ISO 8601 moment with an offset, as ``to_jsonb(now())`` writes it; the
#: marker is cast only when it has this shape, so a stray value cannot fail
#: the whole read.
_MOMENT_PATTERN = (
    "^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?"
    "([+-][0-9]{2}(:[0-9]{2})?|Z)$"
)


def _interval_sql(span: timedelta) -> str:
    return f"interval '{int(span.total_seconds())} seconds'"


# --------------------------------------------------------------------------
# Row shapes
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class LegionSession:
    """One session unit of the caller, as facts.

    ``phase`` is one of :data:`SESSION_PHASES`. ``turn_started_at`` is the
    open turn's ``turn.started`` (current epoch), None while a stateless
    claim has not journaled one yet. The three ``pending_*`` flags are only
    ever true while the turn is open: an approval (``tool``) or a question
    (``question``) waits in ``thread_permission_requests``, a sudo request in
    ``sudo_approval_requests`` (unexpired). ``approval_expired``: the last
    turn ended (``turn.completed``) on a gate nobody answered (an
    ``expired`` row decided by ``system`` exactly, asked after the newest
    ``turn.started``); only ever true at rest. ``last_turn_ended_at`` is the
    newest turn-ending frame in any epoch. ``parked_at`` is set only for the
    parked phase (``run_queue.parked_at``, else the newest ``turn.parked``).
    ``model`` is the frozen model id or None. ``metadata`` and the two
    retirement columns are the thread row parts
    ``session_container_lifecycle`` reads, for :meth:`lifecycle_row` only.
    """

    id: str
    project_id: str | None
    title: str
    status: str
    execution_lane: str
    phase: str
    turn_started_at: datetime | None
    pending_approval: bool
    pending_question: bool
    pending_sudo: bool
    approval_expired: bool
    last_turn_ended_at: datetime | None
    parked_at: datetime | None
    created_at: datetime | None
    model: str | None
    metadata: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)
    runtime_retirement_token: str | None = field(
        default=None, compare=False, repr=False
    )
    runtime_retirement_authorized_at: datetime | None = field(
        default=None, compare=False, repr=False
    )

    def lifecycle_row(self) -> dict[str, Any]:
        """The thread row ``session_container_lifecycle`` reads (its
        ``workspace`` state)."""
        return {
            "id": self.id,
            "status": self.status,
            "execution_lane": self.execution_lane,
            "metadata": self.metadata,
            "runtime_retirement_token": self.runtime_retirement_token,
            "runtime_retirement_authorized_at": self.runtime_retirement_authorized_at,
        }


@dataclass(frozen=True)
class LegionOfficer:
    """One named pair or commissioned post the caller may see, as facts.

    ``held``: ``officer.hold`` is set (maintenance, a conference, an archived
    project). ``agent_bound``: an agent is bound to the thread.
    ``turn_open`` is the pinned rule on the officer's thread (officers are
    pinned-only); ``turn_started_at`` its ``turn.started``. ``next_wake_at``
    is the pending timer's ``fire_at``. ``can_open_session``: the caller may
    open the officer's session (its owner, the commissioner, or an admin on
    "All data"; never through an MCP ``project:`` scope, which refuses
    personal threads). ``model`` is the frozen model id or None.
    """

    project_id: str
    thread_id: str | None
    owner_id: str | None
    thread_status: str
    agent_bound: bool
    held: bool
    turn_open: bool
    turn_started_at: datetime | None
    next_wake_at: datetime | None
    can_open_session: bool
    model: str | None
    name: str | None = None
    worker_id: str | None = None


# --------------------------------------------------------------------------
# Statements
# --------------------------------------------------------------------------


def _not_officer_thread_sql(thread: str) -> str:
    """Not an officer's own thread, current or a past incarnation
    (decommission switches ``officer.enabled`` off but keeps the link). A
    conference with the officer is an ordinary session."""
    return (
        f"lower(COALESCE({thread}.metadata #>> '{{config_override,officer,enabled}}', "
        "'false')) NOT IN ('true', '1') "
        f"AND {thread}.metadata->'former_officer' IS DISTINCT FROM 'true'::jsonb "
        "AND NOT EXISTS (SELECT 1 FROM project_officers po "
        f"WHERE po.thread_id = {thread}.id "
        "OR po.incarnations @> jsonb_build_array("
        f"jsonb_build_object('thread_id', {thread}.id::text)))"
    )


def _ending_or_ended_sql(thread: str) -> str:
    """``ended``, or an End under way: an authorized pinned retirement, or a
    stateless End's pending marker (not an idle release, whose marker has
    the disposition ``suspended``). ``thread_projection`` derives ``ending``
    the same way."""
    return (
        f"COALESCE({thread}.status = 'ended' "
        f"OR ({thread}.runtime_retirement_token IS NOT NULL "
        f"AND {thread}.runtime_retirement_authorized_at IS NOT NULL) "
        f"OR ({thread}.execution_lane = 'stateless' "
        f"AND {thread}.metadata -> '{WORKSPACE_RETIREMENT_PENDING_KEY}' = 'true'::jsonb "
        f"AND {thread}.metadata #>> '{{{CLAIM_RETIREMENT_KEY},disposition}}' "
        "IS DISTINCT FROM 'suspended'), false)"
    )


def _marker_sql(thread: str) -> str:
    text = f"{thread}.metadata ->> '{ENDED_BY_USER_KEY}'"
    return f"(CASE WHEN {text} ~ '{_MOMENT_PATTERN}' THEN ({text})::timestamptz END)"


def _newest_frame_sql(
    thread_id: str,
    kinds: str,
    *,
    epoch: str | None = None,
    only_if: str | None = None,
) -> str:
    """The newest frame of ``kinds`` (a literal list or ``= '<kind>'``) of
    the thread, in ``epoch`` or in any epoch: one probe of the index.

    ``only_if`` is a condition on the outer row alone; inside the probe's
    own WHERE it is a one-time filter, so the probe does not run at all for
    a row that does not need it.
    """
    current = f" AND e.epoch = {epoch}" if epoch is not None else ""
    gate = f" AND ({only_if})" if only_if is not None else ""
    return f"""SELECT e.kind, e.created_at
                  FROM thread_events e
                 WHERE e.thread_id = {thread_id}{current}
                   AND e.kind {kinds}{gate}
                 ORDER BY e.epoch DESC, e.seq DESC
                 LIMIT 1"""


def _pinned_turn_open_sql(kind: str, status: str) -> str:
    return f"({kind} = 'turn.started' AND {status} IN {_LIVE_STATUSES_SQL})"


def sessions_statement(
    viewer: LegionViewer, *, since: datetime | None = None
) -> tuple[str, list[Any]]:
    """The caller's session units.

    ``since`` is the start of the window (the last turn ended at or after
    it), a bind value so a test can move the clock; None is ``now() - 24
    hours``, the snapshot's own clock.

    1. **Candidates** (materialised, from the caller's own threads):
       ``kind = 'session'``, a turn had (``total_turns > 0``), not an
       officer's thread, not in an archived project or one being deleted
       (a project-less session passes), and a status a turn can be open in, or
       ``last_activity`` inside the window plus :data:`CANDIDATE_SLACK`, or
       a stateless queue row that is leased, parked or holds input. Only
       these are probed.
    2. **Probes**, one index lookup each: the newest lifecycle frame of the
       current epoch; the newest turn-ending frame of any epoch; the newest
       ``turn.started`` of any epoch only where a rule needs it (the user's
       End, an expired approval).
    3. **Units**: a turn open, a stateless message waiting, a stateless
       park, or the last turn ended inside the window; and not ended by the
       user: the :data:`ENDED_BY_USER_KEY` marker hides an ``ending`` or
       ``ended`` session when no turn started after it.
    """
    params = StatementParams()
    user = params.add(UUID(viewer.user_id), "uuid")
    window = (
        f"COALESCE({params.add(since, 'timestamptz')}, "
        f"now() - {_interval_sql(SESSION_WINDOW)})"
    )
    scope = ""
    if viewer.project_scope is not None:
        scope = f" AND t.project_id = {params.add(UUID(viewer.project_scope), 'uuid')}"
    queue_input = "COALESCE(q.input_seq, 0) > COALESCE(q.consumed_seq, 0)"
    # The newest turn.started of any epoch decides the owner's End and an
    # expired approval; nothing else needs it.
    needs_start = (
        "(p.ending_or_ended AND p.ended_by_user_at IS NOT NULL) "
        "OR (NOT p.turn_open AND p.end_kind = 'turn.completed')"
    )
    sql = f"""
        WITH candidates AS MATERIALIZED (
            SELECT t.id, t.project_id, t.title, t.status::text AS status,
                   t.execution_lane, t.events_epoch, t.created_at, t.metadata,
                   t.runtime_retirement_token, t.runtime_retirement_authorized_at,
                   {_ending_or_ended_sql("t")} AS ending_or_ended,
                   {_marker_sql("t")} AS ended_by_user_at,
                   q.state AS queue_state,
                   COALESCE(t.execution_lane = 'stateless' AND q.state = 'queued'
                            AND {queue_input}, false) AS queued_input,
                   COALESCE(t.execution_lane = 'stateless' AND q.state = 'parked',
                            false) AS parked,
                   q.parked_at AS queue_parked_at
              FROM threads t
              LEFT JOIN run_queue q
                ON q.unit_id = t.id AND q.unit_kind = 'session_turn'
              LEFT JOIN projects proj ON proj.id = t.project_id
             WHERE t.kind = 'session'
               AND t.user_id = {user}
               AND t.total_turns > 0{scope}
               AND {visible_project_sql("proj")}
               AND (t.status IN {_LIVE_STATUSES_SQL}
                    OR t.last_activity >= {window} - {_interval_sql(CANDIDATE_SLACK)}
                    OR (t.execution_lane = 'stateless'
                        AND (q.state IN ('leased', 'parked')
                             OR (q.state = 'queued' AND {queue_input}))))
               AND {_not_officer_thread_sql("t")}
        ),
        probed AS (
            SELECT c.*,
                   now_frame.kind AS current_kind, now_frame.created_at AS current_at,
                   end_frame.kind AS end_kind, end_frame.created_at AS end_at,
                   COALESCE(CASE WHEN c.execution_lane = 'stateless'
                                 THEN c.queue_state = 'leased'
                                 ELSE {_pinned_turn_open_sql("now_frame.kind", "c.status")}
                            END, false) AS turn_open
              FROM candidates c
              LEFT JOIN LATERAL (
                    {_newest_frame_sql("c.id", f"IN {_LIFECYCLE_SQL}", epoch="c.events_epoch")}
                   ) now_frame ON TRUE
              LEFT JOIN LATERAL (
                    {_newest_frame_sql("c.id", f"IN {_ENDS_SQL}")}
                   ) end_frame ON TRUE
        ),
        started AS (
            SELECT p.*, start_frame.created_at AS last_started_at
              FROM probed p
              LEFT JOIN LATERAL (
                    {_newest_frame_sql("p.id", "= 'turn.started'", only_if=needs_start)}
                   ) start_frame ON TRUE
        )
        SELECT s.id, s.project_id,
               left(ltrim(COALESCE(s.title, ''), E' \\t\\r\\n'), {TITLE_MAX_CHARS})
                   AS title,
               s.status, s.execution_lane, s.created_at, s.metadata,
               s.runtime_retirement_token::text AS runtime_retirement_token,
               s.runtime_retirement_authorized_at,
               CASE WHEN s.turn_open THEN '{PHASE_OPEN}'
                    WHEN s.queued_input THEN '{PHASE_QUEUED_INPUT}'
                    WHEN s.parked THEN '{PHASE_PARKED}'
                    ELSE '{PHASE_RESTING}' END AS phase,
               CASE WHEN s.turn_open AND s.current_kind = 'turn.started'
                    THEN s.current_at END AS turn_started_at,
               CASE WHEN s.turn_open THEN EXISTS (
                        SELECT 1 FROM thread_permission_requests r
                         WHERE r.thread_id = s.id AND r.status = 'pending'
                           AND r.kind = 'tool')
                    ELSE false END AS pending_approval,
               CASE WHEN s.turn_open THEN EXISTS (
                        SELECT 1 FROM thread_permission_requests r
                         WHERE r.thread_id = s.id AND r.status = 'pending'
                           AND r.kind = 'question')
                    ELSE false END AS pending_question,
               CASE WHEN s.turn_open THEN EXISTS (
                        SELECT 1 FROM sudo_approval_requests sudo
                         WHERE sudo.thread_id = s.id AND sudo.status = 'pending'
                           AND sudo.expires_at > now())
                    ELSE false END AS pending_sudo,
               CASE WHEN NOT s.turn_open AND s.end_kind = 'turn.completed'
                         AND s.last_started_at IS NOT NULL
                    THEN EXISTS (
                        SELECT 1 FROM thread_permission_requests r
                         WHERE r.thread_id = s.id AND r.status = 'expired'
                           AND r.decided_by = 'system'
                           AND r.requested_at > s.last_started_at)
                    ELSE false END AS approval_expired,
               s.end_at AS last_turn_ended_at,
               CASE WHEN s.parked
                    THEN COALESCE(s.queue_parked_at,
                                  CASE WHEN s.end_kind = 'turn.parked' THEN s.end_at END)
                    END AS parked_at,
               {frozen_model_sql("spec", "s.metadata #>> '{config_override,llm,model}'")}
                   AS model
          FROM started s
          LEFT JOIN srw_execution_specs spec
            ON spec.work_kind = 'Session' AND spec.work_id = s.id
         WHERE NOT (s.ending_or_ended AND s.ended_by_user_at IS NOT NULL
                    AND (s.last_started_at IS NULL
                         OR s.ended_by_user_at > s.last_started_at))
           AND (s.turn_open OR s.queued_input OR s.parked OR s.end_at >= {window})
         ORDER BY s.created_at DESC, s.id DESC
    """
    return sql, params.values


def officers_statement(viewer: LegionViewer) -> tuple[str, list[Any]]:
    """Every commissioned post the caller may see, with its facts.

    Named officers use the worker's server-written link and the scheduler's
    unfinished states. The two halves share a project and name. An active
    wake check alone does not wake the dot. Legacy commissioned posts have
    ``project_officers.thread_id`` set and that thread not
    ``ended`` (``roster_officer_view``'s ``commissioned``). Member projects,
    or every post on "All data"; the MCP scope narrows; archived and
    deleting projects out. One probe of the index per post; the pending
    timer through its partial unique index.
    """
    params = StatementParams()
    terms = ""
    if not viewer.all_data:
        user = params.add(UUID(viewer.user_id), "uuid")
        terms += f" AND po.project_id IN {member_projects_sql(user)}"
    if viewer.project_scope is not None:
        scope = params.add(UUID(viewer.project_scope), "uuid")
        terms += f" AND po.project_id = {scope}"
    turn_open = _pinned_turn_open_sql("now_frame.kind", "t.status")
    sql = f"""
        SELECT po.project_id, t.id AS thread_id, t.user_id AS owner_id,
               t.status::text AS thread_status,
               t.agent_id IS NOT NULL AS agent_bound,
               t.metadata #> '{{config_override,officer,hold}}' AS hold,
               COALESCE({turn_open}, false) AS turn_open,
               CASE WHEN {turn_open} THEN now_frame.created_at END AS turn_started_at,
               (SELECT min(w.fire_at)
                  FROM session_wake_events w
                 WHERE w.thread_id = t.id AND w.source = 'timer'
                   AND w.state = 'pending') AS next_wake_at,
               {frozen_model_sql("spec", "t.metadata #>> '{config_override,llm,model}'")}
                   AS model, NULL::text AS name, NULL::uuid AS worker_id
          FROM project_officers po
          JOIN projects proj ON proj.id = po.project_id
          JOIN threads t ON t.id = po.thread_id
          LEFT JOIN LATERAL (
                {_newest_frame_sql("t.id", f"IN {_LIFECYCLE_SQL}", epoch="t.events_epoch")}
               ) now_frame ON TRUE
          LEFT JOIN srw_execution_specs spec
            ON spec.work_kind = 'Session' AND spec.work_id = t.id
         WHERE t.status <> 'ended'
           AND {visible_project_sql("proj")}{terms}
         UNION ALL
        SELECT po.project_id, NULL, NULL, NULL, TRUE,
               to_jsonb(NOT po.enabled AND NOT wake.enabled),
               live.id IS NOT NULL, live.created_at,
               CASE WHEN wake.enabled THEN wake.next_run_at END,
               COALESCE({job_frozen_model_sql("live", "live_spec")},
                        po.config_override #>> '{{llm,model}}',
                        {job_frozen_model_sql("last_run", "last_spec")}),
               po.officer, po.id
          FROM automations po
          JOIN projects proj ON proj.id = po.project_id
          JOIN automations wake ON wake.project_id = po.project_id
           AND wake.officer = po.officer AND wake.officer_role = 'wake'
          LEFT JOIN jobs live ON live.automation_id = po.id
           AND live.officer_role = 'worker' AND live.status IN {sql_list(UNFINISHED_STATUSES)}
          LEFT JOIN srw_execution_specs live_spec
            ON live_spec.work_kind = 'Job' AND live_spec.work_id = live.id
          LEFT JOIN jobs last_run ON last_run.id = po.last_job_id
          LEFT JOIN srw_execution_specs last_spec
            ON last_spec.work_kind = 'Job' AND last_spec.work_id = last_run.id
         WHERE po.officer_role = 'worker'
           AND {visible_project_sql("proj")}{terms}
         ORDER BY project_id, name NULLS FIRST
    """
    return sql, params.values


# --------------------------------------------------------------------------
# Reads
# --------------------------------------------------------------------------


async def fetch_sessions(
    conn: Any, viewer: LegionViewer, *, since: datetime | None = None
) -> list[LegionSession]:
    """The caller's session units (:func:`sessions_statement`), newest
    session first."""
    require_snapshot(conn)
    sql, values = sessions_statement(viewer, since=since)
    return [
        LegionSession(
            id=str(row["id"]),
            project_id=text_id(row["project_id"]),
            title=row["title"] or "",
            status=row["status"],
            execution_lane=row["execution_lane"],
            phase=row["phase"],
            turn_started_at=row["turn_started_at"],
            pending_approval=bool(row["pending_approval"]),
            pending_question=bool(row["pending_question"]),
            pending_sudo=bool(row["pending_sudo"]),
            approval_expired=bool(row["approval_expired"]),
            last_turn_ended_at=row["last_turn_ended_at"],
            parked_at=row["parked_at"],
            created_at=row["created_at"],
            model=row["model"],
            metadata=json_object(row["metadata"]),
            runtime_retirement_token=row["runtime_retirement_token"],
            runtime_retirement_authorized_at=row["runtime_retirement_authorized_at"],
        )
        for row in await conn.fetch(sql, *values)
    ]


async def fetch_officers(conn: Any, viewer: LegionViewer) -> list[LegionOfficer]:
    """Every commissioned post the caller may see (:func:`officers_statement`),
    by project id."""
    require_snapshot(conn)
    sql, values = officers_statement(viewer)
    caller = str(UUID(viewer.user_id))
    officers: list[LegionOfficer] = []
    for row in await conn.fetch(sql, *values):
        owner_id = text_id(row["owner_id"])
        officers.append(
            LegionOfficer(
                project_id=str(row["project_id"]),
                thread_id=text_id(row["thread_id"]),
                name=row["name"],
                worker_id=text_id(row["worker_id"]),
                owner_id=owner_id,
                thread_status=row["thread_status"],
                agent_bound=bool(row["agent_bound"]),
                held=bool(_json_value(row["hold"])),
                turn_open=bool(row["turn_open"]),
                turn_started_at=row["turn_started_at"],
                next_wake_at=row["next_wake_at"],
                can_open_session=row["thread_id"] is not None
                and viewer.project_scope is None
                and (viewer.all_data or owner_id == caller),
                model=row["model"],
            )
        )
    return officers


def _json_value(value: Any) -> Any:
    """A JSON column (asyncpg may return text) decoded; None if unreadable."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except ValueError:
            return None
    return value


__all__ = [
    "CANDIDATE_SLACK",
    "ENDED_BY_USER_KEY",
    "LIVE_THREAD_STATUSES",
    "LegionOfficer",
    "LegionSession",
    "PHASE_OPEN",
    "PHASE_PARKED",
    "PHASE_QUEUED_INPUT",
    "PHASE_RESTING",
    "SESSION_PHASES",
    "SESSION_WINDOW",
    "fetch_officers",
    "fetch_sessions",
    "officers_statement",
    "sessions_statement",
]
