"""The legion read's service: states, selection, caps, models, visibility.

knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md,
§ What counts as a unit (the four tables), § Whose units, § Model colour and
§ Data. The store is the in-memory one of ``tests/_legion_fakes.py``, which
answers from whole rows as ``PostgresDB`` does; the statements themselves are
proven against a real server in ``test_legion_store_real_postgres.py``,
``test_legion_sessions_real_postgres.py`` and
``test_legion_read_real_postgres.py``.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from orchestrator.database.repositories.legion import (
    LIVE_JOB_STATUSES,
    PAUSED_KINDS,
    LegionViewer,
)
from orchestrator.database.repositories.legion_sessions import (
    PHASE_OPEN,
    PHASE_PARKED,
    PHASE_QUEUED_INPUT,
    PHASE_RESTING,
    SESSION_PHASES,
)
from orchestrator.services import legion
from tests._legion_fakes import (
    CALLER,
    NOW,
    OTHER_USER,
    FakeLegionStore,
    ago,
    asleep_workspace,
    automation,
    held_release,
    held_restore,
    job,
    model,
    officer,
    project,
    queued,
    releasing_workspace,
    session,
    waking_workspace,
    without_its_volume,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = ROOT / "src" / "orchestrator" / "database" / "schema_current.sql"

P1 = "22222222-2222-4222-8222-0000000000a1"
P2 = "22222222-2222-4222-8222-0000000000a2"
MEMBER = {"id": CALLER, "is_admin": False, "real_is_admin": False}
ADMIN = {"id": CALLER, "is_admin": True, "real_is_admin": True}


async def read(
    store: FakeLegionStore,
    user: dict[str, Any] | None = None,
    **params: Any,
) -> dict[str, Any]:
    return await legion.read_legion(
        user or MEMBER,
        dependencies=legion.LegionDependencies(store=store, clock=lambda: NOW),
        **params,
    )


def units_of(result: dict[str, Any]) -> list[dict[str, Any]]:
    return [unit for century in result["centuries"] for unit in century["units"]]


def only_unit(result: dict[str, Any]) -> dict[str, Any]:
    (unit,) = units_of(result)
    return unit


def frame_named(result: dict[str, Any], name: str | None) -> dict[str, Any]:
    (century,) = [c for c in result["centuries"] if c["project_name"] == name]
    return century


def _check_values(constraint: str) -> set[str]:
    """The values a CHECK constraint of ``schema_current.sql`` allows."""
    line = next(
        line
        for line in SCHEMA.read_text().splitlines()
        if f"CONSTRAINT {constraint} " in line
    )
    return set(re.findall(r"'([a-z_]+)'::", line))


# --------------------------------------------------------------------------
# Jobs
# --------------------------------------------------------------------------


def test_the_mapping_names_every_status_jobs_valid_status_allows():
    """A status the CHECK gains must be named here (as a live state or as a
    terminal status the read never shows), or this fails."""
    allowed = _check_values("valid_status")
    assert allowed == set(legion.MAPPED_JOB_STATUSES) | set(
        legion.TERMINAL_JOB_STATUSES
    )
    assert set(legion.MAPPED_JOB_STATUSES) == set(LIVE_JOB_STATUSES)
    assert set(legion.PAUSED_KIND_STATES) == set(PAUSED_KINDS)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "paused_kind", "state", "detail"),
    [
        ("processing", None, "working", "processing"),
        ("reviewing", None, "working", "reviewing"),
        ("waiting", None, "working", "waiting_subjob"),
        ("pending_review", None, "waiting", "pending_review"),
        ("waiting_for_reply", None, "waiting", "waiting_for_reply"),
        ("created", None, "standing_by", "queued"),
        ("paused", "held", "paused", "held"),
        ("paused", "archived", "paused", "archived"),
        ("paused", "sudo", "waiting", "sudo"),
        ("paused", "system_pause", "standing_by", "system_pause"),
    ],
)
async def test_every_job_row_has_its_state_and_detail(
    status, paused_kind, state, detail
):
    created = ago(minutes=22)
    store = FakeLegionStore(
        jobs=[
            job(
                "j1",
                project=P1,
                status=status,
                paused_kind=paused_kind,
                created=created,
            )
        ],
        projects=[project(P1, "Platform")],
    )

    result = await read(store)

    unit = only_unit(result)
    assert (unit["kind"], unit["state"], unit["detail"]) == ("job", state, detail)
    assert unit["since"] == "2026-12-03T07:38:00Z"
    assert unit["workspace"] is None
    assert result["totals"][state] == 1


@pytest.mark.asyncio
async def test_a_question_is_dated_from_when_it_was_asked_else_from_creation():
    store = FakeLegionStore(
        jobs=[
            job(
                "j1",
                project=P1,
                status="waiting_for_reply",
                created=ago(hours=3),
                reply_requested_at=ago(minutes=12),
            ),
            job("j2", project=P1, status="waiting_for_reply", created=ago(hours=4)),
        ],
        projects=[project(P1, "Platform")],
    )

    since = {unit["id"]: unit["since"] for unit in units_of(await read(store))}

    assert since == {"j1": "2026-12-03T07:48:00Z", "j2": "2026-12-03T04:00:00Z"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "status", ["created", "processing", "pending_review", "paused"]
)
async def test_a_held_workspace_waits_for_the_user_whatever_the_status(status):
    store = FakeLegionStore(
        jobs=[
            job(
                "held",
                project=P1,
                status=status,
                paused_kind="system_pause",
                context=held_restore(),
            )
        ],
        projects=[project(P1, "Platform")],
    )

    result = await read(store)

    unit = only_unit(result)
    assert (unit["state"], unit["detail"], unit["workspace"]) == (
        "waiting",
        "workspace_held",
        "held",
    )
    assert unit["state"] in legion.RINGED_STATES
    # The counts put it under its status; the read moves the job it fetched.
    assert result["totals"]["waiting"] == 1
    assert sum(result["totals"][s] for s in legion.WIRE_STATES) == 1


@pytest.mark.asyncio
async def test_a_held_job_moves_to_waiting_only_where_the_read_fetched_it():
    def store() -> FakeLegionStore:
        return FakeLegionStore(
            jobs=[
                job(
                    "held",
                    project=P1,
                    status="created",
                    created=ago(hours=5),
                    context=held_restore(),
                ),
                job("work", project=P1, status="processing", created=ago(hours=1)),
            ],
            projects=[project(P1, "Platform")],
        )

    # Fetched: it sorts first (waiting), and the counts follow it.
    fetched = await read(store(), dots=2)
    assert [unit["id"] for unit in fetched["centuries"][0]["units"]] == ["held", "work"]
    assert fetched["totals"]["waiting"] == 1
    assert fetched["totals"]["standing_by"] == 0

    # Ranked behind the cap by its status: only inside +N, under its
    # status's state (the accepted limit of § Jobs; the counts stay
    # index-only).
    capped = await read(store(), dots=1)
    century = capped["centuries"][0]
    assert [unit["id"] for unit in century["units"]] == ["work"]
    assert century["more"] == {"count": 1, "by_state": {"standing_by": 1}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("context", "word"),
    [
        (asleep_workspace(), "asleep"),
        (waking_workspace(), "waking"),
        (releasing_workspace(), "releasing"),
        (held_restore(), "held"),
        ({}, None),
    ],
)
async def test_every_job_unit_carries_its_workspace(context, word):
    store = FakeLegionStore(
        jobs=[job("j1", project=P1, status="created", context=context)],
        projects=[project(P1, "Platform")],
    )

    assert only_unit(await read(store))["workspace"] == word


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("last_error", "word"),
    [
        ("workspace volume is gone", "volume_missing"),
        ("workspace volume was replaced", "volume_replaced"),
    ],
)
async def test_a_job_unit_whose_storage_is_gone_says_so(last_error, word):
    held = held_restore()
    held["workspace_restore"]["last_error"] = last_error
    store = FakeLegionStore(
        jobs=[job("j1", project=P1, status="created", context=held)],
        projects=[project(P1, "Platform")],
    )

    unit = only_unit(await read(store))
    # It waits for its person as any other held workspace.
    assert (unit["state"], unit["detail"]) == ("waiting", "workspace_held")
    assert unit["workspace"] == word


def test_a_workspace_state_the_views_add_later_is_null_until_named():
    assert legion.workspace_word({"state": "hibernating"}) is None
    assert legion.workspace_word(None) is None
    assert legion.workspace_word({"state": "release_held"}) == "held"


@pytest.mark.asyncio
async def test_a_job_title_is_its_first_line():
    store = FakeLegionStore(
        jobs=[job("j1", project=P1, title="\n  Fix   flaky\tshard \nmore below")],
        projects=[project(P1, "Platform")],
    )

    assert only_unit(await read(store))["title"] == "Fix flaky shard"


# --------------------------------------------------------------------------
# Automations
# --------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("enabled", "trigger", "state", "detail"),
    [
        (False, "cron", "paused", "off"),
        (False, "live", "paused", "off"),
        (True, "cron", "standing_by", "scheduled"),
        (True, "live", "standing_by", "listening"),
        (True, "event", "standing_by", "event"),
    ],
)
async def test_an_automation_at_rest(enabled, trigger, state, detail):
    store = FakeLegionStore(
        automations=[
            automation(
                "a1",
                project=P1,
                enabled=enabled,
                trigger_type=trigger,
                next_run_at=datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc),
                last_status="Refused: over the daily limit",
                rest_model="claude-opus-5-5",
            )
        ],
        projects=[project(P1, "Platform")],
    )

    unit = only_unit(await read(store))

    assert unit == {
        "kind": "automation",
        "id": "a1",
        "title": "An automation",
        "state": state,
        "detail": detail,
        "model": "claude-opus-5-5",
        "since": None,
        "next_run_at": "2026-12-03T14:00:00Z",
        "last_status": "Refused: over the daily limit",
        "job_id": None,
        "workspace": None,
    }


def test_the_rest_details_cover_every_trigger_the_check_allows():
    assert set(legion.AUTOMATION_REST_DETAILS) == _check_values(
        "automations_trigger_type_check"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("enabled", [True, False])
async def test_an_automation_with_a_live_run_is_one_dot_with_the_runs_look(enabled):
    run = job(
        "run",
        project=P1,
        status="pending_review",
        created=ago(minutes=30),
        model="deepseek-v4.1-flash",
        context=releasing_workspace(),
        origin="automation",
    )
    store = FakeLegionStore(
        automations=[
            automation(
                "a1", project=P1, enabled=enabled, live_job=run, rest_model="other"
            )
        ],
        projects=[project(P1, "Platform")],
    )

    result = await read(store)

    unit = only_unit(result)
    assert unit["kind"] == "automation"
    assert (unit["state"], unit["detail"], unit["since"]) == (
        "waiting",
        "pending_review",
        "2026-12-03T07:30:00Z",
    )
    assert (unit["model"], unit["job_id"], unit["workspace"]) == (
        "deepseek-v4.1-flash",
        "run",
        "releasing",
    )
    assert result["totals"]["units"] == 1


@pytest.mark.asyncio
async def test_an_automation_whose_run_has_a_held_workspace_waits():
    run = job(
        "run", project=P1, status="created", context=held_restore(), origin="automation"
    )
    store = FakeLegionStore(
        automations=[automation("a1", project=P1, live_job=run)],
        projects=[project(P1, "Platform")],
    )

    unit = only_unit(await read(store))

    assert (unit["state"], unit["detail"], unit["workspace"]) == (
        "waiting",
        "workspace_held",
        "held",
    )


@pytest.mark.asyncio
async def test_an_automation_that_never_ran_has_no_model():
    store = FakeLegionStore(
        automations=[automation("a1", project=P1, rest_model=None)],
        projects=[project(P1, "Platform")],
    )

    result = await read(store)

    assert only_unit(result)["model"] is None
    assert result["models"] == {}
    assert store.calls_named("models") == []


# --------------------------------------------------------------------------
# Sessions
# --------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fields", "state", "detail", "since"),
    [
        (
            {"phase": PHASE_OPEN, "pending_approval": True},
            "waiting",
            "approval",
            "2026-12-03T07:56:00Z",
        ),
        (
            {"phase": PHASE_OPEN, "pending_question": True},
            "waiting",
            "question",
            "2026-12-03T07:56:00Z",
        ),
        (
            {"phase": PHASE_OPEN, "pending_sudo": True},
            "waiting",
            "sudo_approval",
            "2026-12-03T07:56:00Z",
        ),
        (
            {"phase": PHASE_OPEN, "pending_approval": True, "pending_sudo": True},
            "waiting",
            "approval",
            "2026-12-03T07:56:00Z",
        ),
        (
            {"phase": PHASE_PARKED, "parked_at": ago(hours=26)},
            "waiting",
            "parked",
            "2026-12-02T06:00:00Z",
        ),
        ({"phase": PHASE_OPEN}, "working", "working", "2026-12-03T07:56:00Z"),
        ({"phase": PHASE_QUEUED_INPUT}, "working", "queued_input", None),
        ({"phase": PHASE_RESTING}, "standing_by", "resting", "2026-12-03T06:00:00Z"),
        (
            {"phase": PHASE_RESTING, "approval_expired": True},
            "standing_by",
            "approval_expired",
            "2026-12-03T06:00:00Z",
        ),
    ],
)
async def test_every_session_row_has_its_state_and_detail(fields, state, detail, since):
    store = FakeLegionStore(sessions=[session("s1", project=P1, **fields)])

    unit = only_unit(await read(store))

    assert (unit["kind"], unit["state"], unit["detail"], unit["since"]) == (
        "session",
        state,
        detail,
        since,
    )


def test_the_session_rules_cover_every_phase_the_store_returns():
    looks = {
        phase: legion.session_look(session("s", project=None, phase=phase)).detail
        for phase in SESSION_PHASES
    }
    assert looks == {
        PHASE_OPEN: "working",
        PHASE_QUEUED_INPUT: "queued_input",
        PHASE_PARKED: "parked",
        PHASE_RESTING: "resting",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "metadata", "word"),
    [
        ("suspended", asleep_workspace(), "asleep"),
        ("active", asleep_workspace(), "waking"),
        ("active", without_its_volume(), "volume_missing"),
        ("active", without_its_volume(other_claim_uid="claim-b"), "volume_replaced"),
        ("active", held_release(), "held"),
        ("active", {}, None),
    ],
)
async def test_every_session_unit_carries_its_workspace(status, metadata, word):
    store = FakeLegionStore(
        sessions=[
            session(
                "s1", project=None, status=status, lane="stateless", metadata=metadata
            )
        ]
    )

    assert only_unit(await read(store))["workspace"] == word


@pytest.mark.asyncio
async def test_a_session_without_a_title_has_none():
    store = FakeLegionStore(sessions=[session("s1", project=None, title="  ")])

    assert only_unit(await read(store))["title"] is None


# --------------------------------------------------------------------------
# Officers
# --------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fields", "state", "detail", "since"),
    [
        (
            {"held": True, "turn_open": True, "turn_started_at": ago(minutes=2)},
            "paused",
            "held",
            None,
        ),
        ({"thread_status": "suspended"}, "standing_by", "asleep", None),
        ({"agent_bound": False}, "standing_by", "asleep", None),
        (
            {"turn_open": True, "turn_started_at": ago(minutes=2)},
            "working",
            "awake",
            "2026-12-03T07:58:00Z",
        ),
        ({}, "standing_by", "asleep", None),
    ],
)
async def test_every_officer_row_has_its_state_and_detail(fields, state, detail, since):
    store = FakeLegionStore(
        officers=[
            officer(
                P1,
                "t1",
                next_wake_at=datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc),
                model="claude-opus-5-5",
                **fields,
            )
        ],
        projects=[project(P1, "Platform")],
    )

    result = await read(store)

    (century,) = result["centuries"]
    assert century["units"] == []
    assert century["officer"] == {
        "thread_id": "t1",
        "state": state,
        "detail": detail,
        "model": "claude-opus-5-5",
        "since": since,
        "next_wake_at": "2026-12-03T14:00:00Z",
        "can_open_session": True,
    }
    assert result["totals"] == {
        "units": 0,
        "officers": 1,
        "working": 0,
        "waiting": 0,
        "standing_by": 0,
        "paused": 0,
    }
    assert result["projects_total"] == 1


# --------------------------------------------------------------------------
# Caps, frames, selection
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_frame_draws_dots_units_and_counts_the_rest_by_state():
    store = FakeLegionStore(
        jobs=[
            *queued("q", 12, project=P1),
            job(
                "sudo",
                project=P1,
                status="paused",
                paused_kind="sudo",
                created=ago(days=2),
            ),
            job(
                "held",
                project=P1,
                status="paused",
                paused_kind="held",
                created=ago(days=3),
            ),
            job("busy", project=P1, status="processing", created=ago(minutes=5)),
        ],
        automations=[automation("auto", project=P1, enabled=False)],
        sessions=[session("chat", project=P1, phase=PHASE_OPEN)],
        projects=[project(P1, "Platform")],
    )

    result = await read(store, dots=9)

    (century,) = result["centuries"]
    ids = [unit["id"] for unit in century["units"]]
    # Waiting first (the sudo job though it ranks last in the index), then
    # working newest first, then the newest queued jobs.
    assert ids[:3] == ["sudo", "chat", "busy"]
    assert ids[3:] == [f"q{n:012d}" for n in range(6)]
    assert century["more"] == {"count": 8, "by_state": {"standing_by": 6, "paused": 2}}
    assert result["totals"] == {
        "units": 17,
        "officers": 0,
        "working": 2,
        "waiting": 1,
        "standing_by": 12,
        "paused": 2,
    }
    assert store.calls_named("units")[0]["dots"] == 9


@pytest.mark.asyncio
async def test_a_frame_within_its_dots_has_nothing_more():
    store = FakeLegionStore(
        jobs=list(queued("q", 3, project=P1)), projects=[project(P1, "Platform")]
    )

    century = (await read(store, dots=3))["centuries"][0]

    assert len(century["units"]) == 3
    assert century["more"] == {"count": 0, "by_state": {}}


def _projects(count: int) -> list[str]:
    return [f"22222222-2222-4222-8222-{n:012d}" for n in range(1, count + 1)]


def _one_job_per_project(ids: list[str]) -> FakeLegionStore:
    return FakeLegionStore(
        jobs=[
            job(f"j{n}", project=pid, created=ago(hours=n)) for n, pid in enumerate(ids)
        ],
        projects=[project(pid, f"Project {n:02d}") for n, pid in enumerate(ids)],
    )


@pytest.mark.asyncio
async def test_nine_projects_are_nine_frames_and_ten_are_eight():
    nine = await read(_one_job_per_project(_projects(9)), frames=9)
    assert len(nine["centuries"]) == 9
    assert nine["projects_total"] == 9

    ten = await read(_one_job_per_project(_projects(10)), frames=9)
    assert len(ten["centuries"]) == 8
    assert ten["projects_total"] == 10
    # The totals count every frame, drawn or not.
    assert ten["totals"]["units"] == 10

    everything = await read(_one_job_per_project(_projects(10)))
    assert len(everything["centuries"]) == 10


@pytest.mark.asyncio
async def test_one_frame_asked_is_the_first_frame():
    result = await read(_one_job_per_project(_projects(3)), frames=1)
    assert [c["project_name"] for c in result["centuries"]] == ["Project 00"]
    assert result["projects_total"] == 3


@pytest.mark.asyncio
async def test_the_session_window_starts_24_hours_before_the_injected_clock():
    store = FakeLegionStore()
    await read(store)
    assert store.session_since == NOW - timedelta(hours=24)


@pytest.mark.asyncio
async def test_only_the_drawn_frames_job_units_are_fetched():
    ids = _projects(10)

    store = _one_job_per_project(ids)
    result = await read(store, frames=9)

    (units_call,) = store.calls_named("units")
    assert units_call["project_ids"] == [c["project_id"] for c in result["centuries"]]
    assert units_call["include_no_project"] is False
    assert ids[9] not in units_call["project_ids"]


@pytest.mark.asyncio
async def test_frames_are_selected_by_ring_then_activity_then_name():
    a, b, c, d, e, f = _projects(6)
    store = FakeLegionStore(
        jobs=[
            # Ringed: b's ring is newer than a's although a is busier.
            job("a1", project=a, status="processing", created=ago(hours=3)),
            job("a2", project=a, status="created", created=ago(minutes=1)),
            job("b1", project=b, status="pending_review", created=ago(hours=2)),
            # At rest: c is newer than d.
            job("c1", project=c, status="created", created=ago(hours=5)),
            job("d1", project=d, status="created", created=ago(hours=6)),
            # At rest and as old as each other: by name.
            job("e1", project=e, status="created", created=ago(days=1)),
            job("f1", project=f, status="created", created=ago(days=1)),
            job("n1", project=None, status="created", created=ago(days=1)),
        ],
        officers=[officer(d, "officer-d", turn_open=False)],
        projects=[
            project(a, "Alpha"),
            project(b, "Bravo"),
            project(c, "Charlie"),
            project(d, "Delta"),
            project(e, "zulu"),
            project(f, "Echo"),
        ],
    )

    result = await read(store)

    assert [century["project_name"] for century in result["centuries"]] == [
        "Bravo",
        "Alpha",
        "Charlie",
        "Delta",
        "Echo",
        "zulu",
        None,
    ]


@pytest.mark.asyncio
async def test_an_awake_officer_rings_its_frame_and_a_ring_without_a_time_is_current():
    a, b, c = _projects(3)
    store = FakeLegionStore(
        jobs=[job("a1", project=a, status="processing", created=ago(minutes=30))],
        sessions=[session("s1", project=b, phase=PHASE_QUEUED_INPUT)],
        officers=[officer(c, "t1", turn_open=True, turn_started_at=ago(minutes=10))],
        projects=[project(a, "Alpha"), project(b, "Bravo"), project(c, "Charlie")],
    )

    result = await read(store)

    assert [century["project_name"] for century in result["centuries"]] == [
        "Bravo",
        "Charlie",
        "Alpha",
    ]


@pytest.mark.asyncio
async def test_the_project_parameter_reads_one_frame_and_counts_the_whole_legion():
    store = FakeLegionStore(
        jobs=[*queued("q", 30, project=P1), job("other", project=P2)],
        projects=[project(P1, "Platform"), project(P2, "Research")],
    )

    result = await read(store, project=P1, dots=200)

    (century,) = result["centuries"]
    assert century["project_name"] == "Platform"
    assert len(century["units"]) == 30
    assert century["more"] == {"count": 0, "by_state": {}}
    assert result["totals"]["units"] == 31
    assert result["projects_total"] == 2
    assert store.calls_named("projects") == [[P1]]


@pytest.mark.asyncio
async def test_the_no_project_frame_is_asked_for_with_none():
    store = FakeLegionStore(
        jobs=[job("loose", project=None), job("other", project=P1)],
        projects=[project(P1, "Platform")],
    )

    result = await read(store, project="none")

    (century,) = result["centuries"]
    assert (century["project_id"], century["project_name"]) == (None, None)
    assert [unit["id"] for unit in century["units"]] == ["loose"]
    (units_call,) = store.calls_named("units")
    assert units_call["project_ids"] == []
    assert units_call["include_no_project"] is True
    assert store.calls_named("projects") == []


@pytest.mark.asyncio
async def test_a_project_the_caller_does_not_see_is_no_frame_and_is_never_looked_up():
    hidden = "22222222-2222-4222-8222-0000000000ff"
    store = FakeLegionStore(
        jobs=[job("mine", project=P1)],
        projects=[project(P1, "Platform"), project(hidden, "Secret plans")],
    )

    result = await read(store, project=hidden.upper())

    assert result["centuries"] == []
    assert "Secret plans" not in repr(result)
    assert store.calls_named("projects") == []
    assert store.calls_named("units") == []


@pytest.mark.asyncio
async def test_project_names_are_read_only_for_frames_the_unit_reads_returned():
    store = FakeLegionStore(
        jobs=[job("j1", project=P1)],
        sessions=[session("s1", project=None)],
        projects=[project(P1, "Platform"), project(P2, "Not a frame")],
    )

    await read(store)

    assert store.calls_named("projects") == [[P1]]


@pytest.mark.asyncio
async def test_owner_name_is_sent_only_for_another_users_personal_project():
    mine = "22222222-2222-4222-8222-0000000000b1"
    store = FakeLegionStore(
        jobs=[
            job("j1", project=P1),
            job("j2", project=P2, user=OTHER_USER),
            job("j3", project=mine),
        ],
        projects=[
            project(P1, "Platform"),
            project(P2, "Bob's Project", personal_of=OTHER_USER, owner_name="Bob"),
            project(mine, "Ada's Project", personal_of=CALLER, owner_name="Ada"),
        ],
    )

    result = await read(store, ADMIN)

    owners = {c["project_name"]: c["owner_name"] for c in result["centuries"]}
    assert owners == {"Platform": None, "Bob's Project": "Bob", "Ada's Project": None}


@pytest.mark.asyncio
async def test_every_read_runs_inside_one_snapshot():
    store = FakeLegionStore(
        jobs=[job("j1", project=P1, model="m1")],
        sessions=[session("s1", project=P1)],
        officers=[officer(P1, "t1")],
        projects=[project(P1, "Platform")],
    )

    await read(store)

    names = store.read_names()
    assert names[0] == "snapshot"
    assert names.count("snapshot") == 1
    assert set(names[1:]) == {
        "counts",
        "automations",
        "sessions",
        "officers",
        "projects",
        "units",
        "models",
    }


@pytest.mark.asyncio
async def test_an_empty_legion():
    store = FakeLegionStore()

    result = await read(store, frames=9, dots=9)

    assert result == {
        "generated_at": "2026-12-03T08:00:00Z",
        "view": "mine",
        "totals": {
            "units": 0,
            "officers": 0,
            "working": 0,
            "waiting": 0,
            "standing_by": 0,
            "paused": 0,
        },
        "projects_total": 0,
        "models": {},
        "centuries": [],
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "params",
    [{"dots": 0}, {"dots": 201}, {"frames": 0}, {"project": "not-a-project"}],
)
async def test_out_of_range_parameters_are_refused(params):
    with pytest.raises(ValueError):
        await read(FakeLegionStore(), **params)


# --------------------------------------------------------------------------
# Models
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_models_carry_label_maker_and_colour_key():
    store = FakeLegionStore(
        jobs=[
            job("j1", project=P1, model="claude-opus-5-5"),
            job("j2", project=P1, model="deepseek-v4.1-flash"),
            job("j3", project=P1, model="gpt-6.2"),
            job("j4", project=P1, model="claude-opus-4-1"),
            job("j5", project=P1, model=None),
        ],
        projects=[project(P1, "Platform")],
        models=[
            model("claude-opus-5-5", "Claude Opus 5.5", "claude-opus-5-5"),
            model(
                "deepseek-v4.1-flash",
                "DeepSeek V4.1 Flash",
                "deepseek",
                color="#3B82F6",
            ),
            model("gpt-6.2", "GPT-6.2", "gpt-6.2", color="teal"),
        ],
    )

    result = await read(store)

    assert result["models"] == {
        "claude-opus-4-1": {
            "label": "claude-opus-4-1",
            "maker": None,
            "color": {"custom": None, "default": "copper"},
            "in_catalog": False,
        },
        "claude-opus-5-5": {
            "label": "Claude Opus 5.5",
            "maker": "anthropic",
            "color": {"custom": None, "default": "copper"},
            "in_catalog": True,
        },
        "deepseek-v4.1-flash": {
            "label": "DeepSeek V4.1 Flash",
            "maker": "deepseek",
            "color": {"custom": "#3b82f6", "default": "lapis"},
            "in_catalog": True,
        },
        "gpt-6.2": {
            "label": "GPT-6.2",
            "maker": "openai",
            "color": {"custom": None, "default": "teal"},
            "in_catalog": True,
        },
    }
    assert store.calls_named("models") == [
        ["claude-opus-4-1", "claude-opus-5-5", "deepseek-v4.1-flash", "gpt-6.2"]
    ]


@pytest.mark.asyncio
async def test_models_name_only_the_units_in_the_answer():
    store = FakeLegionStore(
        jobs=[
            job("shown", project=P1, status="processing", model="claude-opus-5-5"),
            job("hidden", project=P1, status="created", model="secret-model"),
        ],
        officers=[officer(P1, "t1", model="gpt-6.2")],
        projects=[project(P1, "Platform")],
    )

    result = await read(store, dots=1)

    assert set(result["models"]) == {"claude-opus-5-5", "gpt-6.2"}
    assert store.calls_named("models") == [["claude-opus-5-5", "gpt-6.2"]]


# --------------------------------------------------------------------------
# Whose units
# --------------------------------------------------------------------------

SCOPE = "22222222-2222-4222-8222-0000000000c1"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("user", "all_data", "scope", "sessions", "view"),
    [
        pytest.param(MEMBER, False, None, True, "mine", id="member"),
        pytest.param(ADMIN, True, None, True, "all", id="admin-all-data"),
        pytest.param(
            {"id": CALLER, "is_admin": False, "real_is_admin": True},
            False,
            None,
            True,
            "mine",
            id="admin-only-my-data",
        ),
        pytest.param(
            {
                "id": CALLER,
                "is_admin": False,
                "auth_method": "mcp",
                "scopes": [f"project:{SCOPE}"],
            },
            False,
            SCOPE,
            False,
            "mine",
            id="mcp-project-scope",
        ),
        pytest.param(
            {
                "id": CALLER,
                "is_admin": True,
                "auth_method": "mcp",
                "scopes": [f"project:{SCOPE}"],
            },
            True,
            SCOPE,
            False,
            "all",
            id="mcp-project-scope-admin",
        ),
        pytest.param(
            {"id": CALLER, "is_admin": False, "auth_method": "mcp", "scopes": ["user"]},
            False,
            None,
            True,
            "mine",
            id="mcp-user-scope",
        ),
        pytest.param(
            {
                "id": CALLER,
                "is_admin": False,
                "auth_method": "pat",
                "scopes": ["jobs:read"],
            },
            False,
            None,
            False,
            "mine",
            id="pat-without-chat-read",
        ),
        pytest.param(
            {
                "id": CALLER,
                "is_admin": False,
                "auth_method": "pat",
                "scopes": ["jobs:read", "chat:read"],
            },
            False,
            None,
            True,
            "mine",
            id="pat-with-chat-read",
        ),
        pytest.param(
            {"id": CALLER, "is_admin": True, "auth_method": "pat", "scopes": ["admin"]},
            True,
            None,
            True,
            "all",
            id="pat-admin",
        ),
    ],
)
async def test_whose_units_each_caller_reads(user, all_data, scope, sessions, view):
    store = FakeLegionStore(
        jobs=[job("j1", project=P1)],
        sessions=[session("s1", project=P1)],
        projects=[project(P1, "Platform")],
    )

    result = await read(store, user)

    expected = LegionViewer(user_id=CALLER, all_data=all_data, project_scope=scope)
    for name in ("counts", "automations", "officers"):
        assert store.calls_named(name) == [expected]
    assert store.calls_named("units")[0]["viewer"] == expected
    assert store.calls_named("sessions") == ([expected] if sessions else [])
    kinds = {unit["kind"] for unit in units_of(result)}
    assert ("session" in kinds) is sessions
    assert result["view"] == view


def test_the_viewer_never_reads_real_is_admin():
    shadowed = {"id": CALLER, "is_admin": False, "real_is_admin": True}
    assert legion.viewer_for(shadowed).all_data is False
    assert legion.viewer_for({"id": CALLER, "is_admin": True}).all_data is True
