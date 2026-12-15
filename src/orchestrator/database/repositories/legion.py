"""The legion read's store, part 1: jobs and automations, and the names of
the frames' projects and of the models the answer shows.

Part 2, sessions and officers, is :mod:`.legion_sessions`; it shares this
module's snapshot, statement helpers and row decoding.

knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md,
§ Jobs, § Automations, § Whose units and § Data ("The SQL shape
(measured)"). ``GET /api/me/legion`` draws what a user commands as dots, one
frame per project; the service (``orchestrator.services.legion``) maps the
facts returned here to wire states, selects and caps the frames. This module
only reads.

**One snapshot.** Every statement of the read runs on the connection
:func:`snapshot` yields: one ``REPEATABLE READ READ ONLY`` transaction, so the
counts and the drawn units cannot disagree by a job that finished between two
statements, with ``jit = off`` and ``plan_cache_mode = force_custom_plan`` set
for it alone. The pool caches statements, and after five runs PostgreSQL
switched to a generic plan that bitmap-ORed the caller's whole job history
(172 ms cold at 270k jobs); plans above JIT's threshold compiled on every run
(15-530 ms each).

**Literals, in step with the index.** Statuses, origins and the rank are SQL
literals, never bind parameters: a parameterised list cannot match the
partial index ``idx_jobs_live_top_level`` (migration
``0597_jobs_live_top_level_idx.notx.sql``). The index's status list, its rank
expression and its INCLUDE columns must stay textually in step with
:data:`LIVE_JOB_STATUSES`, :func:`job_rank_sql` and the columns the job
statements read; a change to either needs a new index migration
(``tests/test_legion_store_real_postgres.py`` compares the texts and checks
the plans).

**Whose jobs.** Own, or in a project the caller is a member of (any role);
everything when the caller's effective ``is_admin`` is true ("All data"). The
membership is resolved inside each statement, never through
``user_visible_project_ids`` (which stops at 100 memberships and counts every
job of every member project). Archived projects and projects being deleted
are out; project-less jobs are the "No project" frame. An MCP ``project:``
scope narrows to its project and has no "No project" frame.
"""

from __future__ import annotations

import json
from collections.abc import AsyncIterator, Callable, Iterable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from uuid import UUID

from shared.operator_pause_hold import operator_pause_hold_present_sql

# --------------------------------------------------------------------------
# Vocabulary
# --------------------------------------------------------------------------

#: The seven live statuses of ``jobs.valid_status``; the other three
#: (``completed``, ``failed``, ``cancelled``) are terminal. Index predicate.
LIVE_JOB_STATUSES: tuple[str, ...] = (
    "created",
    "processing",
    "paused",
    "pending_review",
    "reviewing",
    "waiting",
    "waiting_for_reply",
)

#: Origins whose jobs are not job units: benchmark and lifecycle work, and an
#: automation's runs (an officer's wake checks among them), which fold into
#: the automation's own dot.
AUTOMATION_RUN_ORIGINS: tuple[str, ...] = ("automation", "wake_check")
EXCLUDED_JOB_ORIGINS: tuple[str, ...] = ("bench", "lifecycle", *AUTOMATION_RUN_ORIGINS)

#: What a paused job is, by the first rule that holds (the spec's three-way
#: split, with the hold's two sources told apart for the ``detail`` code):
#: an operator hold (a person's Pause, or exhausted recovery) -> ``held``;
#: parked by an archived project -> ``archived``; a pending sudo request on
#: the job -> ``sudo``; anything else is a system pause the dispatcher picks up
#: again by itself -> ``system_pause``. The service maps ``held`` and
#: ``archived`` to ``paused``, ``sudo`` to ``waiting``, ``system_pause`` to
#: ``standing_by``.
PAUSED_HELD = "held"
PAUSED_ARCHIVED = "archived"
PAUSED_SUDO = "sudo"
PAUSED_SYSTEM = "system_pause"
PAUSED_KINDS: tuple[str, ...] = (
    PAUSED_HELD,
    PAUSED_ARCHIVED,
    PAUSED_SUDO,
    PAUSED_SYSTEM,
)

#: How many characters of the display name the store returns at most; the
#: service cuts the name to its first line.
TITLE_MAX_CHARS = 500

#: Settings of the read's transaction (one round trip).
SNAPSHOT_SETTINGS_SQL = (
    "SET LOCAL jit = off; SET LOCAL plan_cache_mode = force_custom_plan"
)


def sql_list(values: Iterable[str]) -> str:
    """``('a', 'b')``: a literal list for a fixed vocabulary, never for
    user input (a partial index matches literals, not parameters)."""
    return "(" + ", ".join(f"'{value}'" for value in values) + ")"


_LIVE_SQL = sql_list(LIVE_JOB_STATUSES)
_LIVE_NOT_PAUSED_SQL = sql_list(s for s in LIVE_JOB_STATUSES if s != "paused")
_EXCLUDED_ORIGINS_SQL = sql_list(EXCLUDED_JOB_ORIGINS)
_AUTOMATION_RUN_ORIGINS_SQL = sql_list(AUTOMATION_RUN_ORIGINS)


def job_rank_sql(alias: str = "") -> str:
    """The index's rank: waiting for the user, working, queued, paused.

    Exactly the second key of ``idx_jobs_live_top_level``; the planner matches
    the expression, not its meaning. ``paused`` ranks last although a paused
    job with a pending sudo request is ringed: the units statement fetches
    those in an arm of their own.
    """
    status = f"{alias}.status" if alias else "status"
    return (
        f"(CASE WHEN {status} IN ('pending_review', 'waiting_for_reply') THEN 0 "
        f"WHEN {status} IN ('processing', 'reviewing', 'waiting') THEN 1 "
        f"WHEN {status} = 'created' THEN 2 ELSE 3 END)"
    )


def _pending_sudo_sql(job: str) -> str:
    """A sudo request on the job is waiting for its answer (``query_jobs``'
    ``pending_approval``). ``now()`` is the snapshot's start."""
    return (
        "EXISTS (SELECT 1 FROM sudo_approval_requests sudo "
        f"WHERE sudo.job_id = {job}.id AND sudo.status = 'pending' "
        "AND sudo.expires_at > now())"
    )


def paused_kind_sql(job: str) -> str:
    """The :data:`PAUSED_KINDS` code of a paused job row (alias ``job``)."""
    return (
        f"(CASE WHEN {operator_pause_hold_present_sql(f'{job}.context')} "
        f"THEN '{PAUSED_HELD}' "
        f"WHEN {job}.freeze_data->>'freeze_type' = 'project_archived' "
        f"THEN '{PAUSED_ARCHIVED}' "
        f"WHEN {_pending_sudo_sql(job)} THEN '{PAUSED_SUDO}' "
        f"ELSE '{PAUSED_SYSTEM}' END)"
    )


def _urgency_sql(job: str) -> str:
    """Wire-state order of a live job: waiting, working, standing by, paused.

    Finer than the index's rank: a paused job is split as the service maps
    it. A held workspace (``workspace_held``) is not seen here; the service
    decides it from the row with ``container_job_lifecycle_view``.
    """
    return (
        f"(CASE WHEN {job}.status IN ('pending_review', 'waiting_for_reply') THEN 0 "
        f"WHEN {job}.status = 'paused' THEN (CASE {paused_kind_sql(job)} "
        f"WHEN '{PAUSED_SUDO}' THEN 0 WHEN '{PAUSED_SYSTEM}' THEN 2 ELSE 3 END) "
        f"WHEN {job}.status IN ('processing', 'reviewing', 'waiting') THEN 1 "
        f"WHEN {job}.status = 'created' THEN 2 ELSE 3 END)"
    )


_SRW_LLM_PATH = "spec,execution,expert,inline,runtime,config,resolved,agent,llm"


def _llm_model_paths(document: str, llm_path: str) -> list[str]:
    """The model under ``llm_path``: the legacy tiers first (a blob frozen
    before they were dropped names its model there), then ``llm.model``."""
    return [
        f"{document} #>> '{{{llm_path},{tier}model}}'"
        for tier in ("strategic,", "tactical,", "")
    ]


def frozen_model_sql(spec: str, *fallbacks: str) -> str:
    """The model a unit was frozen with, read from the stored value.

    ``spec`` is the alias of the unit's ``srw_execution_specs`` row (LEFT
    JOINed on ``work_kind`` and ``work_id``); its frozen document answers for
    an ``srw/v1`` harness. ``fallbacks`` follow in order. Never re-resolved,
    and only for the rows a statement returns: ``resolved`` is the whole
    frozen document. Sessions and officers use it with
    ``t.metadata #>> '{config_override,llm,model}'`` as their fallback.
    """
    frozen = ", ".join(_llm_model_paths(f"{spec}.resolved", _SRW_LLM_PATH))
    tail = "".join(f", {fallback}" for fallback in fallbacks)
    return (
        f"COALESCE(CASE WHEN {spec}.harness_adapter = 'srw/v1' "
        f"THEN COALESCE({frozen}) END{tail})"
    )


def job_frozen_model_sql(job: str, spec: str) -> str:
    """A job's model: its execution spec, else ``resolved_config`` (written
    at first dispatch), else the request's ``config_override``; the chain
    ``PostgresDB.get_job`` reads."""
    return frozen_model_sql(
        spec,
        *_llm_model_paths(f"{job}.resolved_config", "agent,llm"),
        f"{job}.config_override #>> '{{llm,model}}'",
    )


# --------------------------------------------------------------------------
# Inputs and row shapes
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class LegionViewer:
    """Whose units the read shows; the router resolves it from the caller.

    ``all_data`` is the caller's effective ``is_admin`` after the
    ``X-Admin-View-As: user`` shadow, never ``real_is_admin``: an admin on
    "Only my data" sees what a member sees. ``project_scope`` is an MCP
    token's ``project:`` scope: only that project, no "No project" frame.
    """

    user_id: str
    all_data: bool
    project_scope: str | None = None


@dataclass(frozen=True)
class LegionJobCount:
    """How many live job units one frame holds in one status.

    ``project_id`` None is the "No project" frame. ``paused_kind`` is set
    only for ``status == 'paused'`` (one of :data:`PAUSED_KINDS`) and None
    otherwise. ``newest_created_at`` is the newest unit's ``created_at`` in
    the group: the newest ring and the newest activity of a frame are the
    maxima over its ringed groups and over all its groups.
    """

    project_id: str | None
    status: str
    paused_kind: str | None
    count: int
    newest_created_at: datetime | None


@dataclass(frozen=True)
class LegionJobUnit:
    """One drawn job, as facts.

    ``title`` is the display name (the title, else the task text; leading
    blank space dropped, at most :data:`TITLE_MAX_CHARS` characters); the
    service cuts it to its first line. ``reply_requested_at`` is the
    tz-aware ``freeze_data.timestamp`` of a ``waiting_for_reply`` job, None
    for any other status or a naive stamp: "since" then falls back to
    ``created_at``. ``paused_kind`` as in :class:`LegionJobCount`. ``model``
    is the frozen model id or None. ``context`` and ``config_override`` are
    the decoded columns, for :meth:`lifecycle_row` only.
    """

    id: str
    project_id: str | None
    user_id: str | None
    parent_job_id: str | None
    status: str
    origin: str
    title: str
    created_at: datetime | None
    reply_requested_at: datetime | None
    paused_kind: str | None
    model: str | None
    context: dict[str, Any] = field(default_factory=dict, compare=False, repr=False)
    config_override: dict[str, Any] = field(
        default_factory=dict, compare=False, repr=False
    )

    def lifecycle_row(self) -> dict[str, Any]:
        """The row ``container_job_lifecycle_view`` reads (its ``workspace``
        state, and ``wake_held`` for a held restore)."""
        return {
            "id": self.id,
            "status": self.status,
            "parent_job_id": self.parent_job_id,
            "context": self.context,
            "config_override": self.config_override,
        }


@dataclass(frozen=True)
class LegionAutomation:
    """One automation the caller may see, and its most urgent live run.

    ``live_job`` is the run the dot takes its look from: the automation's
    live top-level job (reverse link ``context.automation_id``, so Run-now
    and overlapping cron runs count) ranked waiting, working, standing by,
    paused, then newest; None when it is at rest. ``rest_model`` is the
    at-rest model: ``config_override.llm.model``, else the frozen model of
    ``last_job_id``, else None. ``created_at`` orders automations of a frame
    stably.
    """

    id: str
    project_id: str | None
    owner_id: str
    name: str
    enabled: bool
    trigger_type: str
    next_run_at: datetime | None
    last_status: str | None
    last_job_id: str | None
    rest_model: str | None
    created_at: datetime | None
    live_job: LegionJobUnit | None


@dataclass(frozen=True)
class LegionProject:
    """A frame's project: its name, and for a personal project its owner.

    ``owner_user_id`` and ``owner_name`` are the user whose
    ``default_project_id`` is this project, when ``is_default``; the service
    sends ``owner_name`` only for another user's personal project.
    """

    project_id: str
    name: str
    is_default: bool
    owner_user_id: str | None
    owner_name: str | None


@dataclass(frozen=True)
class LegionModel:
    """A catalogue row the read names: its label, what decides its maker, and
    the admin's colour (``#rrggbb``, a default key, or None for the maker's
    default). Disabled and restricted rows are read too: the read names only
    models of units the caller can already open."""

    model_id: str
    display_label: str
    family: str | None
    served_model_id: str | None
    color: str | None


# --------------------------------------------------------------------------
# The snapshot
# --------------------------------------------------------------------------


@asynccontextmanager
async def snapshot(
    acquire: Callable[[], AbstractAsyncContextManager[Any]],
) -> AsyncIterator[Any]:
    """Yield a connection inside the read's one transaction.

    ``REPEATABLE READ READ ONLY``, as ``build_session_state_snapshot``
    opens it, plus ``SET LOCAL jit = off`` and ``SET LOCAL plan_cache_mode
    = force_custom_plan``, which end with it. Every ``fetch_*`` of this
    module, and the session and officer reads, take this connection.
    """
    async with acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            await conn.execute(SNAPSHOT_SETTINGS_SQL)
            yield conn


def require_snapshot(conn: Any) -> None:
    """Refuse a read outside :func:`snapshot`'s transaction."""
    if not conn.is_in_transaction():
        raise RuntimeError("legion reads run inside legion_snapshot()")


# --------------------------------------------------------------------------
# Statements
# --------------------------------------------------------------------------


class StatementParams:
    """Bind values, numbered in the order they are first used."""

    def __init__(self) -> None:
        self.values: list[Any] = []
        self._named: dict[str, str] = {}

    def add(self, value: Any, cast: str) -> str:
        self.values.append(value)
        return f"${len(self.values)}::{cast}"

    def once(self, key: str, value: Any, cast: str) -> str:
        """:meth:`add` the first time ``key`` is asked for, the same
        placeholder after. Call it where a term uses the value, never ahead:
        a bound parameter the text never names has no type, and PostgreSQL
        refuses the statement (``could not determine data type``)."""
        if key not in self._named:
            self._named[key] = self.add(value, cast)
        return self._named[key]


def member_projects_sql(user: str) -> str:
    """The ids of the projects ``user`` (a placeholder) is a member of."""
    return f"(SELECT pm.project_id FROM project_members pm WHERE pm.user_id = {user})"


def visible_project_sql(project: str) -> str:
    """Not archived and not being deleted; a missing row (no project) passes."""
    return (
        f"({project}.id IS NULL OR ({project}.status IS DISTINCT FROM 'archived' "
        f"AND {project}.deletion_requested_at IS NULL))"
    )


def _jobs_visibility_sql(
    viewer: LegionViewer, params: StatementParams, job: str
) -> str:
    """`` AND …`` terms: own or member project (no term on "All data"), then
    the MCP scope."""
    terms = ""
    if not viewer.all_data:
        user = params.add(UUID(viewer.user_id), "uuid")
        terms += (
            f" AND ({job}.user_id = {user} "
            f"OR {job}.project_id IN {member_projects_sql(user)})"
        )
    if viewer.project_scope is not None:
        scope = params.add(UUID(viewer.project_scope), "uuid")
        terms += f" AND {job}.project_id = {scope}"
    return terms


def _live_unit_sql(job: str, statuses: str = _LIVE_SQL) -> str:
    """Top level, a live status, not an excluded origin: the index's rows."""
    return (
        f"{job}.parent_job_id IS NULL AND {job}.status IN {statuses} "
        f"AND {job}.origin NOT IN {_EXCLUDED_ORIGINS_SQL}"
    )


def job_counts_statement(viewer: LegionViewer) -> tuple[str, list[Any]]:
    """Live job units per frame and status, the paused ones split by kind.

    The first arm needs only the index's columns (``status``, ``user_id`` and
    ``origin`` are INCLUDE columns), so it can be an index-only scan of the
    live rows; the paused arm reads the heap for paused rows only, because
    the split reads ``context``, ``freeze_data`` and the sudo requests.
    Archived and deleting projects drop out after the aggregation, so the
    scan needs no join. Either way the count reads live rows, never the
    history.
    """
    params = StatementParams()
    visibility = _jobs_visibility_sql(viewer, params, "j")
    sql = f"""
        SELECT c.project_id, c.status, c.paused_kind, c.n, c.newest
          FROM (
                SELECT j.project_id, j.status::text AS status,
                       NULL::text AS paused_kind,
                       count(*) AS n, max(j.created_at) AS newest
                  FROM jobs j
                 WHERE {_live_unit_sql("j", _LIVE_NOT_PAUSED_SQL)}{visibility}
                 GROUP BY j.project_id, j.status
                UNION ALL
                SELECT p.project_id, 'paused', p.paused_kind,
                       count(*), max(p.created_at)
                  FROM (
                        SELECT j.project_id, j.created_at,
                               {paused_kind_sql("j")} AS paused_kind
                          FROM jobs j
                         WHERE {_live_unit_sql("j", "('paused')")}{visibility}
                       ) p
                 GROUP BY p.project_id, p.paused_kind
               ) c
          LEFT JOIN projects proj ON proj.id = c.project_id
         WHERE {visible_project_sql("proj")}
         ORDER BY c.project_id NULLS LAST, c.status, c.paused_kind
    """
    return sql, params.values


#: The columns of a job unit row, as the arms of the units statement and the
#: automations statement select them (``model`` is read once the arm's row
#: is known, from its execution spec).
_FACT_COLUMNS: tuple[str, ...] = (
    "id",
    "project_id",
    "user_id",
    "parent_job_id",
    "status",
    "origin",
    "title",
    "created_at",
    "reply_timestamp",
    "paused_kind",
    "context",
    "config_override",
)


def _job_fact_expressions(job: str) -> dict[str, str]:
    """The :data:`_FACT_COLUMNS` of the jobs row ``job``, as expressions."""
    return {
        "id": f"{job}.id",
        "project_id": f"{job}.project_id",
        "user_id": f"{job}.user_id",
        "parent_job_id": f"{job}.parent_job_id",
        "status": f"{job}.status::text",
        "origin": f"{job}.origin",
        "title": (
            f"left(ltrim(COALESCE(NULLIF(btrim({job}.title), ''), {job}.description, ''), "
            f"E' \\t\\r\\n'), {TITLE_MAX_CHARS})"
        ),
        "created_at": f"{job}.created_at",
        "reply_timestamp": (
            f"CASE WHEN {job}.status = 'waiting_for_reply' "
            f"THEN {job}.freeze_data->>'timestamp' END"
        ),
        "paused_kind": (
            f"CASE WHEN {job}.status = 'paused' THEN {paused_kind_sql(job)} END"
        ),
        "context": f"{job}.context",
        "config_override": f"{job}.config_override",
    }


def _select_list(expressions: dict[str, str], prefix: str = "") -> str:
    return ",\n               ".join(
        f"{expression} AS {prefix}{name}" for name, expression in expressions.items()
    )


def _arm_columns(job: str) -> str:
    """An arm's columns: the facts, and ``resolved_config`` for the model."""
    return _select_list(
        {**_job_fact_expressions(job), "resolved_config": f"{job}.resolved_config"}
    )


def job_units_statement(
    viewer: LegionViewer,
    *,
    project_ids: Sequence[str],
    include_no_project: bool,
    dots: int,
) -> tuple[str, list[Any]] | None:
    """The drawn job units of the given frames, at most ``dots`` per frame.

    Three arms, each reading whole rows only for the jobs it keeps:

    1. per project frame, ``unnest($frames) CROSS JOIN LATERAL (… ORDER BY
       <rank>, created_at DESC, id DESC LIMIT $dots)``: an ordered scan of
       the live index that stops after ``dots`` entries. ``whole`` (member,
       or "All data") is decided per frame outside the lateral, which then
       keeps the caller's own jobs only when it is false; an ``OR`` against
       the membership inside the lateral turned the ordered scan into a
       bitmap and a sort (measured).
    2. the "No project" frame: own jobs only, unless "All data".
    3. paused jobs with a pending sudo request, which are ringed but rank
       last, so a frame's cap could hide them behind queued jobs: at most
       ``dots`` per frame, newest first, found from the pending requests
       (there are few: a request expires after minutes).

    A job can come from arms 1 or 2 and from arm 3; :func:`fetch_job_units`
    keeps it once. The rows come back unordered: the service sorts each frame
    by wire state. None when there is nothing to fetch.
    """
    if dots < 1:
        raise ValueError("dots must be at least 1")
    frames = list(dict.fromkeys(UUID(str(project_id)) for project_id in project_ids))
    if viewer.project_scope is not None:
        scope = UUID(viewer.project_scope)
        frames = [frame for frame in frames if frame == scope]
        include_no_project = False
    if not frames and not include_no_project:
        return None

    params = StatementParams()
    limit = params.add(dots, "int")
    rank = job_rank_sql("j")
    arms: list[str] = []
    ctes: list[str] = []
    sudo_frames: list[str] = []

    def caller() -> str:
        # Bound where a term names it: on "All data" with only the "No
        # project" frame no term does.
        return params.once("user", UUID(viewer.user_id), "uuid")

    if frames:
        user = caller()
        frame_ids = params.add(frames, "uuid[]")
        whole = (
            "true"
            if viewer.all_data
            else (
                "EXISTS (SELECT 1 FROM project_members pm "
                f"WHERE pm.project_id = f.project_id AND pm.user_id = {user})"
            )
        )
        ctes.append(
            f"""frames AS (
                SELECT f.project_id, {whole} AS whole
                  FROM unnest({frame_ids}) AS f(project_id)
                  JOIN projects proj ON proj.id = f.project_id
                 WHERE {visible_project_sql("proj")}
            )"""
        )
        arms.append(
            f"""SELECT u.*
                  FROM frames f
                  CROSS JOIN LATERAL (
                        SELECT {_arm_columns("j")}
                          FROM jobs j
                         WHERE j.project_id = f.project_id
                           AND {_live_unit_sql("j")}
                           AND (f.whole OR j.user_id = {user})
                         ORDER BY {rank}, j.created_at DESC, j.id DESC
                         LIMIT {limit}
                       ) u"""
        )
        sudo_frames.append(
            "EXISTS (SELECT 1 FROM frames f WHERE f.project_id = j.project_id "
            f"AND (f.whole OR j.user_id = {user}))"
        )

    if include_no_project:
        own = "" if viewer.all_data else f" AND j.user_id = {caller()}"
        # ORDER BY leads with project_id (NULL on every row here) so the
        # index's order serves the sort: IS NULL does not make the column
        # constant for the planner as an equality does.
        arms.append(
            f"""SELECT n.*
                  FROM (
                        SELECT {_arm_columns("j")}
                          FROM jobs j
                         WHERE j.project_id IS NULL
                           AND {_live_unit_sql("j")}{own}
                         ORDER BY j.project_id, {rank}, j.created_at DESC, j.id DESC
                         LIMIT {limit}
                       ) n"""
        )
        sudo_frames.append(f"(j.project_id IS NULL{own})")

    kept = ", ".join(f"s.{name}" for name in (*_FACT_COLUMNS, "resolved_config"))
    arms.append(
        f"""SELECT {kept}
              FROM (
                    SELECT {_arm_columns("j")},
                           row_number() OVER (
                               PARTITION BY j.project_id
                               ORDER BY j.created_at DESC, j.id DESC
                           ) AS position
                      FROM jobs j
                     WHERE j.id IN (
                               SELECT sudo.job_id
                                 FROM sudo_approval_requests sudo
                                WHERE sudo.status = 'pending'
                                  AND sudo.expires_at > now()
                                  AND sudo.job_id IS NOT NULL
                           )
                       AND {_live_unit_sql("j", "('paused')")}
                       AND {paused_kind_sql("j")} = '{PAUSED_SUDO}'
                       AND ({" OR ".join(sudo_frames)})
                   ) s
             WHERE s.position <= {limit}"""
    )

    union = "\n            UNION ALL\n            ".join(arms)
    facts = ", ".join(f"unit.{name}" for name in _FACT_COLUMNS)
    with_clause = f"WITH {', '.join(ctes)}" if ctes else ""
    sql = f"""
        {with_clause}
        SELECT {facts},
               {job_frozen_model_sql("unit", "spec")} AS model
          FROM (
            {union}
               ) unit
          LEFT JOIN srw_execution_specs spec
            ON spec.work_kind = 'Job' AND spec.work_id = unit.id
    """
    return sql, params.values


def automations_statement(viewer: LegionViewer) -> tuple[str, list[Any]]:
    """Every automation the caller may see, with its most urgent live run.

    Own, or in a member project; everything on "All data"; archived and
    deleting projects out; the MCP scope narrows. The live runs are the live
    top-level jobs an automation fired (``AUTOMATION_RUN_ORIGINS``; literal
    lists; no index on the JSON key: live rows only), one per automation by
    urgency, then newest (``DISTINCT ON``, one sort over the live runs,
    rather than one scan of them per automation).
    """
    params = StatementParams()
    terms = ""
    if not viewer.all_data:
        user = params.add(UUID(viewer.user_id), "uuid")
        terms += (
            f" AND (a.owner_id = {user} OR a.project_id IN {member_projects_sql(user)})"
        )
    if viewer.project_scope is not None:
        scope = params.add(UUID(viewer.project_scope), "uuid")
        terms += f" AND a.project_id = {scope}"
    sql = f"""
        WITH visible AS MATERIALIZED (
            SELECT a.id, a.project_id, a.owner_id, a.name, a.enabled,
                   a.trigger_type, a.next_run_at, a.last_status, a.last_job_id,
                   a.created_at, a.config_override #>> '{{llm,model}}' AS override_model
              FROM automations a
              LEFT JOIN projects proj ON proj.id = a.project_id
             WHERE a.officer IS NULL AND {visible_project_sql("proj")}{terms}
        ),
        live AS (
            SELECT DISTINCT ON (j.context->>'automation_id')
                   j.context->>'automation_id' AS automation_id, j.id
              FROM jobs j
             WHERE j.parent_job_id IS NULL
               AND j.status IN {_LIVE_SQL}
               AND j.origin IN {_AUTOMATION_RUN_ORIGINS_SQL}
               AND j.context->>'automation_id' IN (SELECT v.id::text FROM visible v)
             ORDER BY j.context->>'automation_id', {_urgency_sql("j")},
                      j.created_at DESC, j.id DESC
        )
        SELECT v.id, v.project_id, v.owner_id, v.name, v.enabled, v.trigger_type,
               v.next_run_at, v.last_status, v.last_job_id, v.created_at,
               COALESCE(v.override_model, {job_frozen_model_sql("last_run", "last_spec")})
                   AS rest_model,
               {_select_list(_job_fact_expressions("lj"), prefix="live_")},
               {job_frozen_model_sql("lj", "live_spec")} AS live_model
          FROM visible v
          LEFT JOIN live ON live.automation_id = v.id::text
          LEFT JOIN jobs lj ON lj.id = live.id
          LEFT JOIN srw_execution_specs live_spec
            ON live_spec.work_kind = 'Job' AND live_spec.work_id = lj.id
          LEFT JOIN jobs last_run ON last_run.id = v.last_job_id
          LEFT JOIN srw_execution_specs last_spec
            ON last_spec.work_kind = 'Job' AND last_spec.work_id = last_run.id
         ORDER BY v.created_at, v.id
    """
    return sql, params.values


_PROJECTS_SQL = """
    SELECT proj.id AS project_id, proj.name, proj.is_default,
           owner.id AS owner_user_id, owner.display_name AS owner_name
      FROM projects proj
      LEFT JOIN LATERAL (
            SELECT u.id, u.display_name
              FROM users u
             WHERE proj.is_default AND u.default_project_id = proj.id
             ORDER BY u.created_at, u.id
             LIMIT 1
           ) owner ON TRUE
     WHERE proj.id = ANY($1::uuid[])
     ORDER BY proj.name, proj.id
"""

#: One batched read of the catalogue rows the response names (``model_id`` is
#: unique), whatever their ``enabled`` and ``access``.
_MODELS_SQL = """
    SELECT m.model_id, m.display_label, m.family, m.served_model_id, m.color
      FROM models m
     WHERE m.model_id = ANY($1::text[])
     ORDER BY m.model_id
"""


# --------------------------------------------------------------------------
# Reads
# --------------------------------------------------------------------------


async def fetch_job_counts(conn: Any, viewer: LegionViewer) -> list[LegionJobCount]:
    """:class:`LegionJobCount` rows of every frame the caller may see."""
    require_snapshot(conn)
    sql, values = job_counts_statement(viewer)
    rows = await conn.fetch(sql, *values)
    return [
        LegionJobCount(
            project_id=text_id(row["project_id"]),
            status=row["status"],
            paused_kind=row["paused_kind"],
            count=int(row["n"]),
            newest_created_at=row["newest"],
        )
        for row in rows
    ]


async def fetch_job_units(
    conn: Any,
    viewer: LegionViewer,
    *,
    project_ids: Sequence[str],
    include_no_project: bool,
    dots: int,
) -> list[LegionJobUnit]:
    """The drawn job units of the given frames (:func:`job_units_statement`)."""
    require_snapshot(conn)
    statement = job_units_statement(
        viewer,
        project_ids=project_ids,
        include_no_project=include_no_project,
        dots=dots,
    )
    if statement is None:
        return []
    sql, values = statement
    units: dict[str, LegionJobUnit] = {}
    for row in await conn.fetch(sql, *values):
        unit = _job_unit(row)
        units.setdefault(unit.id, unit)
    return list(units.values())


async def fetch_automations(conn: Any, viewer: LegionViewer) -> list[LegionAutomation]:
    """Every automation the caller may see (:func:`automations_statement`)."""
    require_snapshot(conn)
    sql, values = automations_statement(viewer)
    automations: list[LegionAutomation] = []
    for row in await conn.fetch(sql, *values):
        automations.append(
            LegionAutomation(
                id=str(row["id"]),
                project_id=text_id(row["project_id"]),
                owner_id=str(row["owner_id"]),
                name=row["name"],
                enabled=bool(row["enabled"]),
                trigger_type=row["trigger_type"],
                next_run_at=row["next_run_at"],
                last_status=row["last_status"],
                last_job_id=text_id(row["last_job_id"]),
                rest_model=row["rest_model"],
                created_at=row["created_at"],
                live_job=(
                    _job_unit(row, prefix="live_")
                    if row["live_id"] is not None
                    else None
                ),
            )
        )
    return automations


async def fetch_projects(conn: Any, project_ids: Sequence[str]) -> list[LegionProject]:
    """Names and personal owners of the given projects, whatever their state:
    the unit reads decide which projects are frames."""
    require_snapshot(conn)
    ids = list(dict.fromkeys(UUID(str(project_id)) for project_id in project_ids))
    if not ids:
        return []
    rows = await conn.fetch(_PROJECTS_SQL, ids)
    return [
        LegionProject(
            project_id=str(row["project_id"]),
            name=row["name"],
            is_default=bool(row["is_default"]),
            owner_user_id=text_id(row["owner_user_id"]),
            owner_name=row["owner_name"],
        )
        for row in rows
    ]


async def fetch_models(conn: Any, model_ids: Sequence[str]) -> list[LegionModel]:
    """The catalogue rows of the given model ids; an id the catalogue does
    not know (deleted, or renamed since a unit stored it) has no row."""
    require_snapshot(conn)
    ids = list(dict.fromkeys(str(model_id) for model_id in model_ids if model_id))
    if not ids:
        return []
    rows = await conn.fetch(_MODELS_SQL, ids)
    return [
        LegionModel(
            model_id=row["model_id"],
            display_label=row["display_label"],
            family=row["family"],
            served_model_id=row["served_model_id"],
            color=row["color"],
        )
        for row in rows
    ]


# --------------------------------------------------------------------------
# Row decoding
# --------------------------------------------------------------------------


def text_id(value: Any) -> str | None:
    """An id column as text; None stays None."""
    return None if value is None else str(value)


def json_object(value: Any) -> dict[str, Any]:
    """A JSON object column (asyncpg may return text) as a dict; {} for
    anything else."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else {}


def _aware_moment(value: Any) -> datetime | None:
    """An ISO 8601 stamp with an offset; None for a naive or unreadable one
    (phase freezes write naive local times)."""
    if not isinstance(value, str):
        return None
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return None
    return moment if moment.utcoffset() is not None else None


def _job_unit(row: Any, prefix: str = "") -> LegionJobUnit:
    def column(name: str) -> Any:
        return row[f"{prefix}{name}"]

    return LegionJobUnit(
        id=str(column("id")),
        project_id=text_id(column("project_id")),
        user_id=text_id(column("user_id")),
        parent_job_id=text_id(column("parent_job_id")),
        status=column("status"),
        origin=column("origin"),
        title=column("title") or "",
        created_at=column("created_at"),
        reply_requested_at=_aware_moment(column("reply_timestamp")),
        paused_kind=column("paused_kind"),
        model=column("model"),
        context=json_object(column("context")),
        config_override=json_object(column("config_override")),
    )


__all__ = [
    "EXCLUDED_JOB_ORIGINS",
    "LIVE_JOB_STATUSES",
    "LegionAutomation",
    "LegionJobCount",
    "LegionJobUnit",
    "LegionModel",
    "LegionProject",
    "LegionViewer",
    "PAUSED_ARCHIVED",
    "PAUSED_HELD",
    "PAUSED_KINDS",
    "PAUSED_SUDO",
    "PAUSED_SYSTEM",
    "SNAPSHOT_SETTINGS_SQL",
    "StatementParams",
    "TITLE_MAX_CHARS",
    "automations_statement",
    "fetch_automations",
    "fetch_job_counts",
    "fetch_job_units",
    "fetch_models",
    "fetch_projects",
    "frozen_model_sql",
    "job_counts_statement",
    "job_frozen_model_sql",
    "job_rank_sql",
    "job_units_statement",
    "json_object",
    "member_projects_sql",
    "paused_kind_sql",
    "require_snapshot",
    "snapshot",
    "sql_list",
    "text_id",
    "visible_project_sql",
]
