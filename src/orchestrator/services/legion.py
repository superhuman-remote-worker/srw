"""The legion read: everything the legion view draws, in one answer.

knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md,
§ What counts as a unit, § Whose units, § Model colour and § Data.
``GET /api/me/legion`` (``routers/me_legion.py``) shows what a user commands
as dots, one frame ("century") per project: its jobs, automations and
sessions, and the project's officer in a row of its own. The store
(``database/repositories/legion.py`` and ``legion_sessions.py``) reads the
facts in one ``REPEATABLE READ READ ONLY`` snapshot; this module turns them
into the wire:

* **State.** Every unit gets one of four wire states (``working``,
  ``waiting``, ``standing_by``, ``paused``; the clients draw a ring for the
  first two) and a ``detail`` code the clients translate. The tables are
  :data:`JOB_STATUS_STATES`, :data:`PAUSED_KIND_STATES`,
  :data:`AUTOMATION_REST_DETAILS` and the session and officer rules below. A
  job whose workspace restore is held waits for its user whatever its status
  says (``workspace_held``), decided from the row by
  ``container_job_lifecycle_view``, never re-derived here.
* **Selection.** Frames with a ringed unit come first (the newest ring
  first), then the newest activity, then the name; ``frames=n`` keeps all of
  them when there are ``n`` or fewer, else the first ``n - 1`` (the last
  place is the client's "All projects" frame). ``project`` reads one frame.
* **Caps.** Each frame draws at most ``dots`` units, waiting first, then
  working, standing by and paused, newest first within each; the rest are
  ``more.count`` with a breakdown by state. Jobs are counted, never fetched
  whole: only the drawn frames' first units are read.
* **Models.** A map from catalogue id to label, maker, colour and whether
  the catalogue still knows the id (``in_catalog``), built from the units in
  the answer only (never from the catalogue), with the colour as a key each
  client renders (``shared/model_makers.py``).

Whose units: jobs and automations of the caller's own and member projects
(everything on "All data", the effective ``is_admin`` after
``X-Admin-View-As``), officers of member projects, and only the caller's own
sessions on both settings (D23). An MCP ``project:`` token narrows to its
project and reads no sessions (they are personal: the session reads refuse
it); a personal access token reads sessions only with ``chat:read``.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Protocol
from uuid import UUID

from orchestrator.database.repositories.legion import (
    PAUSED_ARCHIVED,
    PAUSED_HELD,
    PAUSED_SUDO,
    PAUSED_SYSTEM,
    LegionAutomation,
    LegionJobCount,
    LegionJobUnit,
    LegionModel,
    LegionProject,
    LegionViewer,
)
from orchestrator.database.repositories.legion_sessions import (
    PHASE_OPEN,
    PHASE_PARKED,
    PHASE_QUEUED_INPUT,
    SESSION_WINDOW,
    LegionOfficer,
    LegionSession,
)
from orchestrator.security.access import mcp_scope_project_id
from orchestrator.security.token_scopes import holds_scopes
from orchestrator.services.container_lifecycle_view import (
    container_job_lifecycle_view,
)
from orchestrator.services.session_workspace_view import (
    REASON_VOLUME_MISSING,
    REASON_VOLUME_REPLACED,
    session_container_lifecycle,
)
from shared.model_makers import DEFAULT_COLOR_KEYS, maker_and_default_key

# --------------------------------------------------------------------------
# The wire's vocabulary (additive only: the Cockpit and the CLI read it)
# --------------------------------------------------------------------------

WORKING = "working"
WAITING = "waiting"
STANDING_BY = "standing_by"
PAUSED = "paused"

#: The four wire states, in the order units stand inside a frame: waiting for
#: the user, working, standing by, paused.
WIRE_STATES: tuple[str, ...] = (WAITING, WORKING, STANDING_BY, PAUSED)

#: The states the clients draw with a ring.
RINGED_STATES = frozenset({WORKING, WAITING})

KIND_JOB = "job"
KIND_AUTOMATION = "automation"
KIND_SESSION = "session"

VIEW_ALL = "all"
VIEW_MINE = "mine"

#: The ``project`` parameter's value for the "No project" frame.
NO_PROJECT = "none"

DOTS_MIN = 1
DOTS_MAX = 200
#: Without ``dots``: the full view's 13 (the landing sends 9, a frame's list
#: 200).
DOTS_DEFAULT = 13

#: The job statuses that are not units at all (``jobs.valid_status`` holds
#: these three and the seven live ones).
TERMINAL_JOB_STATUSES: tuple[str, ...] = ("completed", "failed", "cancelled")

#: A live job's status, other than ``paused``, as ``(state, detail)``.
JOB_STATUS_STATES: dict[str, tuple[str, str]] = {
    "processing": (WORKING, "processing"),
    "reviewing": (WORKING, "reviewing"),
    "waiting": (WORKING, "waiting_subjob"),
    "pending_review": (WAITING, "pending_review"),
    "waiting_for_reply": (WAITING, "waiting_for_reply"),
    "created": (STANDING_BY, "queued"),
}

#: A paused job, by the store's three-way split (the hold told apart from an
#: archived project for the detail), as ``(state, detail)``.
PAUSED_KIND_STATES: dict[str, tuple[str, str]] = {
    PAUSED_HELD: (PAUSED, "held"),
    PAUSED_ARCHIVED: (PAUSED, "archived"),
    PAUSED_SUDO: (WAITING, "sudo"),
    PAUSED_SYSTEM: (STANDING_BY, "system_pause"),
}

#: Every job status the mapping names: the six above and ``paused``.
MAPPED_JOB_STATUSES: frozenset[str] = frozenset(JOB_STATUS_STATES) | {"paused"}

#: A job whose workspace restore is held, whatever its status.
WORKSPACE_HELD = (WAITING, "workspace_held")

#: An automation at rest, by ``trigger_type`` (every value the CHECK allows;
#: a test compares the two); a switched-off one is ``off`` whatever its
#: trigger.
AUTOMATION_REST_DETAILS: dict[str, str] = {
    "cron": "scheduled",
    "live": "listening",
    "event": "event",
    "manual": "on_demand",
}
AUTOMATION_OFF = (PAUSED, "off")

#: The workspace views' states as the wire names them; any state a view adds
#: later is ``null`` until it is named here.
WORKSPACE_STATES: dict[str, str] = {
    "suspended": "asleep",
    "waking": "waking",
    "releasing": "releasing",
    "wake_held": "held",
    "release_held": "held",
}
#: The ``reason_code`` that is the word itself: nothing wakes a workspace whose
#: storage is not there, whatever state the view gives it.
WORKSPACE_REASONS = frozenset({REASON_VOLUME_MISSING, REASON_VOLUME_REPLACED})

_HEX_COLOR = re.compile(r"^#[0-9a-fA-F]{6}$")
_KIND_ORDER = {KIND_JOB: 0, KIND_AUTOMATION: 1, KIND_SESSION: 2}


# --------------------------------------------------------------------------
# Collaborators
# --------------------------------------------------------------------------


class LegionStore(Protocol):
    """The store's legion reads (``PostgresDB``); every ``get_legion_*`` takes
    the connection :meth:`legion_snapshot` yields."""

    def legion_snapshot(self) -> AbstractAsyncContextManager[Any]: ...

    async def get_legion_job_counts(
        self, conn: Any, viewer: LegionViewer
    ) -> list[LegionJobCount]: ...

    async def get_legion_job_units(
        self,
        conn: Any,
        viewer: LegionViewer,
        *,
        project_ids: Sequence[str],
        include_no_project: bool,
        dots: int,
    ) -> list[LegionJobUnit]: ...

    async def get_legion_automations(
        self, conn: Any, viewer: LegionViewer
    ) -> list[LegionAutomation]: ...

    async def get_legion_projects(
        self, conn: Any, project_ids: Sequence[str]
    ) -> list[LegionProject]: ...

    async def get_legion_sessions(
        self, conn: Any, viewer: LegionViewer, *, since: datetime | None = None
    ) -> list[LegionSession]: ...

    async def get_legion_officers(
        self, conn: Any, viewer: LegionViewer
    ) -> list[LegionOfficer]: ...

    async def get_legion_models(
        self, conn: Any, model_ids: Sequence[str]
    ) -> list[LegionModel]: ...


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class LegionDependencies:
    """The store, and the clock ``generated_at``, the workspace view's
    staleness test and the sessions' window read."""

    store: LegionStore
    clock: Callable[[], datetime] = _utc_now


# --------------------------------------------------------------------------
# Whose units
# --------------------------------------------------------------------------


def viewer_for(user: Mapping[str, Any]) -> LegionViewer:
    """Whose units the caller sees: the effective ``is_admin`` (after the
    ``X-Admin-View-As: user`` shadow, never ``real_is_admin``) is "All
    data"; an MCP ``project:`` token narrows to its project."""
    scope = mcp_scope_project_id(dict(user))
    return LegionViewer(
        user_id=str(user["id"]),
        all_data=bool(user.get("is_admin")),
        project_scope=str(scope) if scope is not None else None,
    )


def reads_sessions(user: Mapping[str, Any]) -> bool:
    """Whether the caller's credential may see session units: a personal
    access token needs ``chat:read`` (a ``jobs:read`` pipeline token never
    sees session titles), and an MCP ``project:`` token none (sessions are
    personal; the session reads refuse it)."""
    return (
        holds_scopes(dict(user), "chat:read")
        and mcp_scope_project_id(dict(user)) is None
    )


# --------------------------------------------------------------------------
# State mapping (pure)
# --------------------------------------------------------------------------


def workspace_word(view: Mapping[str, Any] | None) -> str | None:
    """The wire's ``workspace`` for a workspace view's answer."""
    if not view:
        return None
    if view.get("reason_code") in WORKSPACE_REASONS:
        return str(view["reason_code"])
    return WORKSPACE_STATES.get(str(view.get("state")))


def job_count_state(status: str, paused_kind: str | None) -> tuple[str, str]:
    """``(state, detail)`` of a job by its status alone, as the counts see it.

    Raises ``KeyError`` for a status or paused kind the mapping does not
    name: the store reads only the live statuses, and a test holds the
    mapping against ``jobs.valid_status``.
    """
    if status == "paused":
        return PAUSED_KIND_STATES[paused_kind or PAUSED_SYSTEM]
    return JOB_STATUS_STATES[status]


@dataclass(frozen=True)
class UnitLook:
    """What a job or a session looks like on the wire: state, detail, since,
    workspace."""

    state: str
    detail: str
    since: datetime | None
    workspace: str | None


def job_look(job: LegionJobUnit, *, now: datetime | None = None) -> UnitLook:
    """A live job's look: its status's row, unless its workspace restore is
    held (``wake_held``), which waits for the user whatever the status says.
    ``since`` is ``created_at``; for a question, the moment it was asked."""
    view = container_job_lifecycle_view(job.lifecycle_row(), now=now)
    workspace = workspace_word(view)
    if view is not None and view.get("state") == "wake_held":
        state, detail = WORKSPACE_HELD
    else:
        state, detail = job_count_state(job.status, job.paused_kind)
    since = job.created_at
    if detail == "waiting_for_reply" and job.reply_requested_at is not None:
        since = job.reply_requested_at
    return UnitLook(state, detail, since, workspace)


def session_look(session: LegionSession) -> UnitLook:
    """A session unit's look (§ Sessions): an open turn waits on an approval,
    a question or a sudo request (in that order when more than one is
    pending), else works; a message waiting for an executor works; a park
    waits for its owner; else it rests, or says an approval went unanswered."""
    workspace = workspace_word(session_container_lifecycle(session.lifecycle_row()))
    if session.phase == PHASE_OPEN:
        if session.pending_approval:
            detail = "approval"
        elif session.pending_question:
            detail = "question"
        elif session.pending_sudo:
            detail = "sudo_approval"
        else:
            return UnitLook(WORKING, "working", session.turn_started_at, workspace)
        return UnitLook(WAITING, detail, session.turn_started_at, workspace)
    if session.phase == PHASE_QUEUED_INPUT:
        return UnitLook(WORKING, "queued_input", None, workspace)
    if session.phase == PHASE_PARKED:
        return UnitLook(WAITING, "parked", session.parked_at, workspace)
    detail = "approval_expired" if session.approval_expired else "resting"
    return UnitLook(STANDING_BY, detail, session.last_turn_ended_at, workspace)


def officer_look(officer: LegionOfficer) -> tuple[str, str, datetime | None]:
    """``(state, detail, since)`` of a commissioned officer (§ Officers)."""
    if officer.held:
        return PAUSED, "held", None
    if officer.thread_status == "suspended" or not officer.agent_bound:
        return STANDING_BY, "asleep", None
    if officer.turn_open:
        return WORKING, "awake", officer.turn_started_at
    return STANDING_BY, "asleep", None


def one_line(text: str | None) -> str | None:
    """The first line with text in it, its blank space collapsed; None for
    nothing."""
    for line in (text or "").splitlines():
        squashed = " ".join(line.split())
        if squashed:
            return squashed
    return None


def moment(value: datetime | None) -> str | None:
    """ISO 8601 in UTC with ``Z``; None stays None."""
    if value is None:
        return None
    if value.utcoffset() is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


# --------------------------------------------------------------------------
# Units and frames
# --------------------------------------------------------------------------


@dataclass
class _Unit:
    kind: str
    id: str
    title: str | None
    state: str
    detail: str
    model: str | None
    since: datetime | None
    extra: dict[str, Any]

    def wire(self) -> dict[str, Any]:
        return {
            "kind": self.kind,
            "id": self.id,
            "title": self.title,
            "state": self.state,
            "detail": self.detail,
            "model": self.model,
            "since": moment(self.since),
            **self.extra,
        }


def _job_unit(job: LegionJobUnit, now: datetime) -> _Unit:
    look = job_look(job, now=now)
    return _Unit(
        kind=KIND_JOB,
        id=job.id,
        title=one_line(job.title),
        state=look.state,
        detail=look.detail,
        model=job.model,
        since=look.since,
        extra={"workspace": look.workspace},
    )


def _automation_unit(automation: LegionAutomation, now: datetime) -> _Unit:
    """One dot per automation: the look of its most urgent live run, else at
    rest. Its model is the live run's while it has one, else the rest
    model (the override, else the last run's)."""
    live = automation.live_job
    if live is not None:
        look = job_look(live, now=now)
        state, detail, since, workspace = (
            look.state,
            look.detail,
            look.since,
            look.workspace,
        )
        model = live.model
    else:
        if not automation.enabled:
            state, detail = AUTOMATION_OFF
        else:
            state = STANDING_BY
            detail = AUTOMATION_REST_DETAILS.get(automation.trigger_type, "scheduled")
        since, workspace, model = None, None, automation.rest_model
    return _Unit(
        kind=KIND_AUTOMATION,
        id=automation.id,
        title=one_line(automation.name),
        state=state,
        detail=detail,
        model=model,
        since=since,
        extra={
            "next_run_at": moment(automation.next_run_at),
            "last_status": automation.last_status,
            "job_id": live.id if live is not None else None,
            "workspace": workspace,
        },
    )


def _session_unit(session: LegionSession) -> _Unit:
    look = session_look(session)
    return _Unit(
        kind=KIND_SESSION,
        id=session.id,
        title=one_line(session.title),
        state=look.state,
        detail=look.detail,
        model=session.model,
        since=look.since,
        extra={"workspace": look.workspace},
    )


def _unit_order(unit: _Unit) -> tuple[Any, ...]:
    """Waiting, working, standing by, paused; newest first within each; a
    unit without a time after those with one; then kind and id, so equal
    units keep one order."""
    return (
        WIRE_STATES.index(unit.state),
        *_newest_first(unit.since),
        _KIND_ORDER[unit.kind],
        unit.id,
    )


def _newest_first(value: datetime | None) -> tuple[int, float]:
    return (0, -value.timestamp()) if value is not None else (1, 0.0)


@dataclass
class _Frame:
    """One project's units (``project_id`` None: "No project")."""

    project_id: str | None
    job_counts: list[LegionJobCount] = field(default_factory=list)
    automations: list[_Unit] = field(default_factory=list)
    sessions: list[_Unit] = field(default_factory=list)
    officer: LegionOfficer | None = None  # Legacy commissioned session
    officers: list[LegionOfficer] = field(default_factory=list)
    states: Counter[str] = field(default_factory=Counter)
    ring_at: datetime | None = None
    active_at: datetime | None = None
    name: str = ""

    @property
    def job_total(self) -> int:
        return sum(count.count for count in self.job_counts)

    @property
    def total(self) -> int:
        return self.job_total + len(self.automations) + len(self.sessions)

    def note(self, state: str, at: datetime | None, now: datetime) -> None:
        """Count a unit's time toward the frame's newest ring and activity.
        A ringed unit with no time of its own (a message about to start, a
        claim that has not journaled its turn) is current."""
        if state in RINGED_STATES:
            at = at or now
            self.ring_at = _newer(self.ring_at, at)
        self.active_at = _newer(self.active_at, at)


def _newer(current: datetime | None, other: datetime | None) -> datetime | None:
    if other is None:
        return current
    if current is None:
        return other
    return max(current, other)


def _selection_order(frame: _Frame) -> tuple[Any, ...]:
    """Ringed frames first, the newest ring first; then the newest activity;
    then the name ("No project" after a named frame); then the id."""
    return (
        frame.ring_at is None,
        *_newest_first(frame.ring_at),
        *_newest_first(frame.active_at),
        frame.project_id is None,
        frame.name.casefold(),
        frame.name,
        frame.project_id or "",
    )


def _select_frames(frames: Sequence[_Frame], *, limit: int | None) -> list[_Frame]:
    """The frames in selection order; with ``limit`` and more frames than
    that, the first ``limit - 1`` (the last place opens the full view), but
    never none."""
    ordered = sorted(frames, key=_selection_order)
    if limit is None or len(ordered) <= limit:
        return ordered
    return ordered[: max(1, limit - 1)]


def _frame_of(frames: dict[str | None, _Frame], project_id: str | None) -> _Frame:
    if project_id not in frames:
        frames[project_id] = _Frame(project_id=project_id)
    return frames[project_id]


# --------------------------------------------------------------------------
# Models
# --------------------------------------------------------------------------


def model_entry(model_id: str, row: LegionModel | None) -> dict[str, Any]:
    """The ``models`` entry of one id: label, maker, colour and ``in_catalog``.

    ``color.custom`` is the admin's ``#rrggbb`` (null otherwise);
    ``color.default`` is the key that applies when ``custom`` is null: the
    admin's preset key, else the maker's. A catalogue miss (deleted, or
    renamed since the unit stored the id) has its id as label, no maker, the
    colour of the maker its id names (else the stable pick by the id) and
    ``in_catalog: false``, so a client can say "no longer in the catalog"
    without guessing from the label.
    """
    if row is None:
        maker, key = maker_and_default_key(model_id, None, known=False)
        return {
            "label": model_id,
            "maker": maker,
            "color": {"custom": None, "default": key},
            "in_catalog": False,
        }
    maker, key = maker_and_default_key(row.model_id, row.family, row.served_model_id)
    custom = None
    if row.color in DEFAULT_COLOR_KEYS:
        key = row.color
    elif row.color is not None and _HEX_COLOR.match(row.color):
        custom = row.color.lower()
    return {
        "label": row.display_label or model_id,
        "maker": maker,
        "color": {"custom": custom, "default": key},
        "in_catalog": True,
    }


# --------------------------------------------------------------------------
# The read
# --------------------------------------------------------------------------


def _parse_project(project: str | None) -> tuple[bool, str | None]:
    """``(asked, project_id)``: ``none`` is the "No project" frame (None)."""
    if project is None:
        return False, None
    if project.strip().lower() == NO_PROJECT:
        return True, None
    return True, str(UUID(project))


async def read_legion(
    user: Mapping[str, Any],
    *,
    frames: int | None = None,
    dots: int = DOTS_DEFAULT,
    project: str | None = None,
    dependencies: LegionDependencies,
) -> dict[str, Any]:
    """The legion of the (already authorized) caller, as the wire carries it.

    ``frames``: keep all frames when there are that many or fewer, else the
    first ``frames - 1`` (at least one) in selection order; None keeps all.
    ``dots``: units drawn per frame (1-200). ``project``: only that frame (a
    project id, or ``none`` for "No project"); an id the caller does not see,
    or a project with nothing in it, gives no frame. Totals and
    ``projects_total`` always count the whole legion.
    """
    if not DOTS_MIN <= dots <= DOTS_MAX:
        raise ValueError(f"dots must be between {DOTS_MIN} and {DOTS_MAX}")
    if frames is not None and frames < 1:
        raise ValueError("frames must be at least 1")
    asked, asked_id = _parse_project(project)
    viewer = viewer_for(user)
    store = dependencies.store
    now = dependencies.clock()

    async with store.legion_snapshot() as conn:
        counts = await store.get_legion_job_counts(conn, viewer)
        automations = await store.get_legion_automations(conn, viewer)
        sessions = (
            await store.get_legion_sessions(conn, viewer, since=now - SESSION_WINDOW)
            if reads_sessions(user)
            else []
        )
        officers = await store.get_legion_officers(conn, viewer)

        by_id = _frames(counts, automations, sessions, officers, now)

        if asked:
            chosen = [by_id[asked_id]] if asked_id in by_id else []
            named = chosen
        else:
            chosen = []
            named = list(by_id.values())
        projects = await _projects(store, conn, named)
        for frame in named:
            project_row = projects.get(frame.project_id or "")
            frame.name = project_row.name if project_row is not None else ""
        if not asked:
            chosen = _select_frames(list(by_id.values()), limit=frames)

        drawn_jobs = await _job_units(store, conn, viewer, chosen, dots)
        centuries = [
            _century(
                frame,
                drawn_jobs.get(frame.project_id, []),
                dots=dots,
                now=now,
                project=projects.get(frame.project_id or ""),
                caller=viewer.user_id,
            )
            for frame in chosen
        ]
        model_ids = sorted(
            {
                model
                for century in centuries
                for model in _century_models(century)
                if model is not None
            }
        )
        rows = (
            {
                row.model_id: row
                for row in await store.get_legion_models(conn, model_ids)
            }
            if model_ids
            else {}
        )

    totals: Counter[str] = Counter()
    for frame in by_id.values():
        totals.update(frame.states)
    return {
        "generated_at": moment(now),
        "view": VIEW_ALL if viewer.all_data else VIEW_MINE,
        "totals": {
            "units": sum(frame.total for frame in by_id.values()),
            "officers": sum(
                len(frame.officers) + int(frame.officer is not None)
                for frame in by_id.values()
            ),
            **{
                state: totals[state]
                for state in (WORKING, WAITING, STANDING_BY, PAUSED)
            },
        },
        "projects_total": len(by_id),
        "models": {
            model_id: model_entry(model_id, rows.get(model_id))
            for model_id in model_ids
        },
        "centuries": centuries,
    }


def _frames(
    counts: Iterable[LegionJobCount],
    automations: Iterable[LegionAutomation],
    sessions: Iterable[LegionSession],
    officers: Iterable[LegionOfficer],
    now: datetime,
) -> dict[str | None, _Frame]:
    """Every frame: a project with a unit or a commissioned officer, and "No
    project" when it has a unit. Each frame's state counts and its newest
    ring and activity, for the totals, ``more`` and the selection."""
    frames: dict[str | None, _Frame] = {}
    for count in counts:
        if count.count <= 0:
            continue
        frame = _frame_of(frames, count.project_id)
        frame.job_counts.append(count)
        state, _detail = job_count_state(count.status, count.paused_kind)
        frame.states[state] += count.count
        frame.note(state, count.newest_created_at, now)
    for automation in automations:
        unit = _automation_unit(automation, now)
        frame = _frame_of(frames, automation.project_id)
        frame.automations.append(unit)
        frame.states[unit.state] += 1
        frame.note(unit.state, unit.since, now)
    for session in sessions:
        unit = _session_unit(session)
        frame = _frame_of(frames, session.project_id)
        frame.sessions.append(unit)
        frame.states[unit.state] += 1
        frame.note(unit.state, unit.since, now)
    for officer in officers:
        frame = _frame_of(frames, officer.project_id)
        if officer.worker_id is None:
            frame.officer = officer
        else:
            frame.officers.append(officer)
        state, _detail, since = officer_look(officer)
        frame.note(state, since, now)
    return frames


async def _projects(
    store: LegionStore, conn: Any, frames: Sequence[_Frame]
) -> dict[str, LegionProject]:
    """Names and personal owners of the frames' projects. Only ids that came
    out of the caller's own unit reads are asked for: the project read checks
    no visibility of its own."""
    ids = [frame.project_id for frame in frames if frame.project_id is not None]
    if not ids:
        return {}
    return {
        project.project_id: project
        for project in await store.get_legion_projects(conn, ids)
    }


async def _job_units(
    store: LegionStore,
    conn: Any,
    viewer: LegionViewer,
    frames: Sequence[_Frame],
    dots: int,
) -> dict[str | None, list[LegionJobUnit]]:
    """The first job units of the drawn frames that hold jobs, by frame."""
    with_jobs = [frame for frame in frames if frame.job_total > 0]
    if not with_jobs:
        return {}
    units = await store.get_legion_job_units(
        conn,
        viewer,
        project_ids=[f.project_id for f in with_jobs if f.project_id is not None],
        include_no_project=any(f.project_id is None for f in with_jobs),
        dots=dots,
    )
    grouped: dict[str | None, list[LegionJobUnit]] = {}
    for unit in units:
        grouped.setdefault(unit.project_id, []).append(unit)
    return grouped


def _century(
    frame: _Frame,
    jobs: Sequence[LegionJobUnit],
    *,
    dots: int,
    now: datetime,
    project: LegionProject | None,
    caller: str,
) -> dict[str, Any]:
    """One frame on the wire: its project, officer, first ``dots`` units and
    what it holds beyond them."""
    job_units = []
    for job in jobs:
        unit = _job_unit(job, now)
        job_units.append(unit)
        # The counts put a job under its status's state; a held workspace
        # moves the job the read fetched to ``waiting`` (the counts stay
        # index-only, so a held job nobody fetched keeps its status's state).
        counted, _detail = job_count_state(job.status, job.paused_kind)
        if unit.state != counted and frame.states[counted] > 0:
            frame.states[counted] -= 1
            frame.states[unit.state] += 1
    units = sorted([*job_units, *frame.automations, *frame.sessions], key=_unit_order)
    drawn = units[:dots]
    hidden = frame.states.copy()
    hidden.subtract(Counter(unit.state for unit in drawn))
    by_state = {state: hidden[state] for state in WIRE_STATES if hidden[state] > 0}
    return {
        "project_id": frame.project_id,
        "project_name": project.name if project is not None else None,
        "owner_name": _owner_name(project, caller),
        "officer": _officer_wire(frame.officer),
        **(
            {"officers": [_officer_wire(o) for o in frame.officers]}
            if frame.officers
            else {}
        ),
        "units": [unit.wire() for unit in drawn],
        "more": {"count": max(frame.total - len(drawn), 0), "by_state": by_state},
    }


def _owner_name(project: LegionProject | None, caller: str) -> str | None:
    """The owner's display name of a personal project that is not the
    caller's own; None for any other frame."""
    if project is None or not project.is_default or project.owner_user_id is None:
        return None
    if _same_id(project.owner_user_id, caller):
        return None
    return project.owner_name


def _same_id(left: str, right: str) -> bool:
    try:
        return UUID(left) == UUID(right)
    except ValueError:
        return left == right


def _officer_wire(officer: LegionOfficer | None) -> dict[str, Any] | None:
    if officer is None:
        return None
    state, detail, since = officer_look(officer)
    return {
        **(
            {"name": officer.name, "worker_id": officer.worker_id}
            if officer.worker_id
            else {}
        ),
        "thread_id": officer.thread_id,
        "state": state,
        "detail": detail,
        "model": officer.model,
        "since": moment(since),
        "next_wake_at": moment(officer.next_wake_at),
        "can_open_session": officer.can_open_session,
    }


def _century_models(century: Mapping[str, Any]) -> Iterable[str | None]:
    for unit in century["units"]:
        yield unit["model"]
    if century["officer"] is not None:
        yield century["officer"]["model"]
    for officer in century.get("officers", ()):
        yield officer["model"]


__all__ = [
    "AUTOMATION_OFF",
    "AUTOMATION_REST_DETAILS",
    "DOTS_DEFAULT",
    "DOTS_MAX",
    "DOTS_MIN",
    "JOB_STATUS_STATES",
    "KIND_AUTOMATION",
    "KIND_JOB",
    "KIND_SESSION",
    "LegionDependencies",
    "LegionStore",
    "MAPPED_JOB_STATUSES",
    "NO_PROJECT",
    "PAUSED",
    "PAUSED_KIND_STATES",
    "RINGED_STATES",
    "STANDING_BY",
    "TERMINAL_JOB_STATUSES",
    "UnitLook",
    "VIEW_ALL",
    "VIEW_MINE",
    "WAITING",
    "WIRE_STATES",
    "WORKING",
    "WORKSPACE_HELD",
    "WORKSPACE_STATES",
    "job_count_state",
    "job_look",
    "model_entry",
    "moment",
    "officer_look",
    "one_line",
    "read_legion",
    "reads_sessions",
    "session_look",
    "viewer_for",
    "workspace_word",
]
