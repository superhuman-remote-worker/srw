"""An in-memory legion store, and the scene of the committed wire fixture.

The fake answers the legion read's store methods as ``PostgresDB`` does, from
whole job rows: the counts are every live job per frame and status (the
paused ones split by kind), the units each requested frame's first ``dots``
jobs by the index's rank plus its paused jobs waiting for a sudo answer.
It does not apply a viewer's visibility: the real-PostgreSQL suites prove the
statements do; the service suites check which viewer reaches the store and
what the service makes of the rows.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from orchestrator.database.repositories.legion import (
    PAUSED_SUDO,
    LegionAutomation,
    LegionJobCount,
    LegionJobUnit,
    LegionModel,
    LegionProject,
    LegionViewer,
)
from orchestrator.database.repositories.legion_sessions import (
    PHASE_OPEN,
    PHASE_RESTING,
    LegionOfficer,
    LegionSession,
)

NOW = datetime(2026, 12, 3, 8, 0, tzinfo=timezone.utc)
CALLER = "11111111-1111-4111-8111-111111111111"
OTHER_USER = "11111111-1111-4111-8111-111111111112"

_RANK = {
    "pending_review": 0,
    "waiting_for_reply": 0,
    "processing": 1,
    "reviewing": 1,
    "waiting": 1,
    "created": 2,
    "paused": 3,
}


def ago(**delta: float) -> datetime:
    return NOW - timedelta(**delta)


def job(
    job_id: str,
    *,
    project: str | None,
    status: str = "created",
    paused_kind: str | None = None,
    created: datetime | None = None,
    model: str | None = None,
    title: str = "A job",
    context: dict[str, Any] | None = None,
    reply_requested_at: datetime | None = None,
    user: str = CALLER,
    origin: str = "user",
) -> LegionJobUnit:
    return LegionJobUnit(
        id=job_id,
        project_id=project,
        user_id=user,
        parent_job_id=None,
        status=status,
        origin=origin,
        title=title,
        created_at=created or ago(hours=1),
        reply_requested_at=reply_requested_at,
        paused_kind=paused_kind if status == "paused" else None,
        model=model,
        context=context or {},
        config_override={},
    )


def automation(
    automation_id: str,
    *,
    project: str | None,
    name: str = "An automation",
    enabled: bool = True,
    trigger_type: str = "cron",
    next_run_at: datetime | None = None,
    last_status: str | None = None,
    rest_model: str | None = None,
    live_job: LegionJobUnit | None = None,
    owner: str = CALLER,
    created: datetime | None = None,
) -> LegionAutomation:
    return LegionAutomation(
        id=automation_id,
        project_id=project,
        owner_id=owner,
        name=name,
        enabled=enabled,
        trigger_type=trigger_type,
        next_run_at=next_run_at,
        last_status=last_status,
        last_job_id=None,
        rest_model=rest_model,
        created_at=created or ago(days=3),
        live_job=live_job,
    )


def session(
    session_id: str,
    *,
    project: str | None,
    phase: str = PHASE_RESTING,
    title: str = "A session",
    turn_started_at: datetime | None = None,
    pending_approval: bool = False,
    pending_question: bool = False,
    pending_sudo: bool = False,
    approval_expired: bool = False,
    last_turn_ended_at: datetime | None = None,
    parked_at: datetime | None = None,
    model: str | None = None,
    status: str = "active",
    lane: str = "pinned",
    metadata: dict[str, Any] | None = None,
) -> LegionSession:
    if phase == PHASE_OPEN and turn_started_at is None:
        turn_started_at = ago(minutes=4)
    if phase == PHASE_RESTING and last_turn_ended_at is None:
        last_turn_ended_at = ago(hours=2)
    return LegionSession(
        id=session_id,
        project_id=project,
        title=title,
        status=status,
        execution_lane=lane,
        phase=phase,
        turn_started_at=turn_started_at,
        pending_approval=pending_approval,
        pending_question=pending_question,
        pending_sudo=pending_sudo,
        approval_expired=approval_expired,
        last_turn_ended_at=last_turn_ended_at,
        parked_at=parked_at,
        created_at=ago(days=1),
        model=model,
        metadata=metadata or {},
    )


def officer(
    project: str,
    thread_id: str,
    *,
    held: bool = False,
    thread_status: str = "active",
    agent_bound: bool = True,
    turn_open: bool = False,
    turn_started_at: datetime | None = None,
    next_wake_at: datetime | None = None,
    can_open_session: bool = True,
    model: str | None = None,
) -> LegionOfficer:
    return LegionOfficer(
        project_id=project,
        thread_id=thread_id,
        owner_id=CALLER,
        thread_status=thread_status,
        agent_bound=agent_bound,
        held=held,
        turn_open=turn_open,
        turn_started_at=turn_started_at if turn_open else None,
        next_wake_at=next_wake_at,
        can_open_session=can_open_session,
        model=model,
    )


def project(
    project_id: str,
    name: str,
    *,
    personal_of: str | None = None,
    owner_name: str | None = None,
) -> LegionProject:
    return LegionProject(
        project_id=project_id,
        name=name,
        is_default=personal_of is not None,
        owner_user_id=personal_of,
        owner_name=owner_name,
    )


def model(
    model_id: str,
    label: str,
    family: str,
    *,
    color: str | None = None,
    served: str | None = None,
) -> LegionModel:
    return LegionModel(
        model_id=model_id,
        display_label=label,
        family=family,
        served_model_id=served,
        color=color,
    )


# Workspace records as the two views read them (tests/test_container_lifecycle_view.py,
# tests/test_session_workspace_view.py).


def held_restore() -> dict[str, Any]:
    return {
        "workspace_restore": {
            "attempts": 4,
            "held": True,
            "held_at": "2026-12-03T07:30:00+00:00",
            "last_error": "restore timed out",
        }
    }


def asleep_workspace() -> dict[str, Any]:
    return {
        "workspace_container": {
            "provisioner": "k8s",
            "status": "suspended",
            "_snapshot_restore_required": True,
            "suspended_at": "2026-12-03T06:00:00+00:00",
        }
    }


def without_its_volume(**found: str) -> dict[str, Any]:
    """A Session's workspace that a wake did not find the volume of."""
    metadata = asleep_workspace()
    metadata["workspace_container"].update(
        _runtime_incarnation="pod-a",
        restore_volume_missing={"replaces_uid": "pod-a", **found},
    )
    return metadata


def waking_workspace() -> dict[str, Any]:
    return {
        "workspace_container": {
            "provisioner": "k8s",
            "status": "restoring",
            "_snapshot_restore_required": True,
        }
    }


def releasing_workspace() -> dict[str, Any]:
    return {
        "workspace_container": {
            "provisioner": "k8s",
            "status": "retiring_process_zero",
        }
    }


def held_release() -> dict[str, Any]:
    return {"idle_release": {"attention_at": "2026-12-03T06:30:00+00:00"}}


@dataclass
class FakeLegionStore:
    """The legion store over whole rows; ``calls`` records every read."""

    jobs: list[LegionJobUnit] = field(default_factory=list)
    automations: list[LegionAutomation] = field(default_factory=list)
    sessions: list[LegionSession] = field(default_factory=list)
    officers: list[LegionOfficer] = field(default_factory=list)
    projects: list[LegionProject] = field(default_factory=list)
    models: list[LegionModel] = field(default_factory=list)
    calls: list[tuple[str, Any]] = field(default_factory=list)
    session_since: datetime | None = None

    def legion_snapshot(self):
        @asynccontextmanager
        async def opened():
            self.calls.append(("snapshot", None))
            yield "conn"

        return opened()

    async def get_legion_job_counts(
        self, conn: Any, viewer: LegionViewer
    ) -> list[LegionJobCount]:
        self.calls.append(("counts", viewer))
        groups: dict[tuple[str | None, str, str | None], list[LegionJobUnit]] = {}
        for unit in self.jobs:
            key = (unit.project_id, unit.status, unit.paused_kind)
            groups.setdefault(key, []).append(unit)
        return [
            LegionJobCount(
                project_id=key[0],
                status=key[1],
                paused_kind=key[2],
                count=len(units),
                newest_created_at=max(unit.created_at for unit in units),
            )
            for key, units in groups.items()
        ]

    async def get_legion_job_units(
        self,
        conn: Any,
        viewer: LegionViewer,
        *,
        project_ids: Sequence[str],
        include_no_project: bool,
        dots: int,
    ) -> list[LegionJobUnit]:
        self.calls.append(
            (
                "units",
                {
                    "viewer": viewer,
                    "project_ids": list(project_ids),
                    "include_no_project": include_no_project,
                    "dots": dots,
                },
            )
        )
        wanted: list[str | None] = list(project_ids)
        if include_no_project:
            wanted.append(None)
        result: dict[str, LegionJobUnit] = {}
        for frame in wanted:
            mine = [unit for unit in self.jobs if unit.project_id == frame]
            ranked = sorted(
                mine,
                key=lambda unit: (
                    _RANK[unit.status],
                    -unit.created_at.timestamp(),
                    unit.id,
                ),
            )
            for unit in ranked[:dots]:
                result.setdefault(unit.id, unit)
            sudo = sorted(
                (unit for unit in mine if unit.paused_kind == PAUSED_SUDO),
                key=lambda unit: -unit.created_at.timestamp(),
            )
            for unit in sudo[:dots]:
                result.setdefault(unit.id, unit)
        return list(result.values())

    async def get_legion_automations(
        self, conn: Any, viewer: LegionViewer
    ) -> list[LegionAutomation]:
        self.calls.append(("automations", viewer))
        return list(self.automations)

    async def get_legion_projects(
        self, conn: Any, project_ids: Sequence[str]
    ) -> list[LegionProject]:
        self.calls.append(("projects", list(project_ids)))
        wanted = set(project_ids)
        return [row for row in self.projects if row.project_id in wanted]

    async def get_legion_sessions(
        self, conn: Any, viewer: LegionViewer, *, since: datetime | None = None
    ) -> list[LegionSession]:
        self.calls.append(("sessions", viewer))
        self.session_since = since
        return list(self.sessions)

    async def get_legion_officers(
        self, conn: Any, viewer: LegionViewer
    ) -> list[LegionOfficer]:
        self.calls.append(("officers", viewer))
        return list(self.officers)

    async def get_legion_models(
        self, conn: Any, model_ids: Sequence[str]
    ) -> list[LegionModel]:
        self.calls.append(("models", list(model_ids)))
        wanted = set(model_ids)
        return [row for row in self.models if row.model_id in wanted]

    def read_names(self) -> list[str]:
        return [name for name, _ in self.calls]

    def calls_named(self, name: str) -> list[Any]:
        return [argument for called, argument in self.calls if called == name]


def queued(
    prefix: str, count: int, *, project: str | None, model: str | None = None
) -> Iterable[LegionJobUnit]:
    """``count`` queued jobs, newest first by a minute each, from 2 h ago."""
    for n in range(count):
        yield job(
            f"{prefix}{n:012d}",
            project=project,
            created=ago(hours=2, minutes=n),
            model=model,
            title=f"Queued {n + 1}",
        )


# --------------------------------------------------------------------------
# The scene of cockpit/src/app/core/models/fixtures/legion.json
# --------------------------------------------------------------------------

P_PLATFORM = "22222222-2222-4222-8222-000000000001"
P_RESEARCH = "22222222-2222-4222-8222-000000000002"
P_OPS = "22222222-2222-4222-8222-000000000003"
P_BOB = "22222222-2222-4222-8222-000000000004"
P_MINE = "22222222-2222-4222-8222-000000000005"

OPUS = "claude-opus-5-5"
DEEPSEEK = "deepseek-v4.1-flash"
GPT = "gpt-6.2"
MUSE = "muse-spark-1.3"
RETIRED = "claude-opus-4-1"

#: The fixture's request: the landing's own (nine frames, nine dots).
FIXTURE_QUERY = {"frames": "9", "dots": "9"}


def _id(kind: int, n: int) -> str:
    return f"{kind:08d}-0000-4000-8000-{n:012d}"


def fixture_store() -> FakeLegionStore:
    """An admin on "All data" with every kind, every wire state and detail,
    every ``workspace`` word, a ``+N`` with its breakdown, another user's
    personal project, a custom colour, a preset key, a catalogue miss and
    units with no model."""
    platform_auto_run = job(
        _id(3, 90),
        project=P_PLATFORM,
        status="processing",
        created=ago(minutes=9),
        model=DEEPSEEK,
        title="Nightly dependency audit run",
        context=releasing_workspace(),
        origin="automation",
    )
    jobs = [
        # Platform: one of each working detail, a review, a held workspace,
        # and a queue that overflows.
        job(
            _id(3, 1),
            project=P_PLATFORM,
            status="processing",
            created=ago(minutes=22),
            model=DEEPSEEK,
            title="Fix flaky shard timing\nwith more lines below",
        ),
        job(
            _id(3, 2),
            project=P_PLATFORM,
            status="pending_review",
            created=ago(minutes=40),
            model=OPUS,
            title="Upgrade the ingress chart",
        ),
        job(
            _id(3, 3),
            project=P_PLATFORM,
            status="created",
            created=ago(minutes=50),
            model=GPT,
            title="Rebuild the search index",
            context=held_restore(),
        ),
        *queued("33333333-0000-4000-8000-", 12, project=P_PLATFORM, model=GPT),
        job(
            _id(3, 4),
            project=P_PLATFORM,
            status="paused",
            paused_kind="held",
            created=ago(hours=8),
            model=GPT,
            title="Paused load test",
        ),
        # Research: a question, a sudo wait, a system pause, a critic, a
        # sub-job wait.
        job(
            _id(3, 10),
            project=P_RESEARCH,
            status="waiting_for_reply",
            created=ago(hours=3),
            reply_requested_at=ago(minutes=12),
            model=OPUS,
            title="Survey reranker papers",
        ),
        job(
            _id(3, 11),
            project=P_RESEARCH,
            status="paused",
            paused_kind=PAUSED_SUDO,
            created=ago(hours=4),
            model=DEEPSEEK,
            title="Install the benchmark tools",
        ),
        job(
            _id(3, 12),
            project=P_RESEARCH,
            status="paused",
            paused_kind="system_pause",
            created=ago(hours=5),
            model=RETIRED,
            title="Re-run the ablation",
        ),
        job(
            _id(3, 13),
            project=P_RESEARCH,
            status="reviewing",
            created=ago(minutes=30),
            model=OPUS,
            title="Draft the related-work section",
        ),
        # Ops: a sub-job wait, a queued job asleep, one waking.
        job(
            _id(3, 20),
            project=P_OPS,
            status="waiting",
            created=ago(minutes=15),
            model=GPT,
            title="Migrate the backups",
        ),
        job(
            _id(3, 21),
            project=P_OPS,
            status="created",
            created=ago(hours=6),
            model=DEEPSEEK,
            title="Rotate the TLS certificates",
            context=asleep_workspace(),
        ),
        job(
            _id(3, 22),
            project=P_OPS,
            status="processing",
            created=ago(minutes=3),
            model=DEEPSEEK,
            title="Restore the staging database",
            context=waking_workspace(),
        ),
        # Bob's personal project: held by a person, and parked by an archive.
        job(
            _id(3, 30),
            project=P_BOB,
            status="paused",
            paused_kind="held",
            created=ago(days=1),
            model=MUSE,
            title="Bob's paused crawl",
            user=OTHER_USER,
        ),
        job(
            _id(3, 31),
            project=P_BOB,
            status="paused",
            paused_kind="archived",
            created=ago(days=2),
            model=None,
            title="Bob's archived import",
            user=OTHER_USER,
        ),
    ]
    automations = [
        automation(
            _id(4, 1),
            project=P_PLATFORM,
            name="Nightly dependency audit",
            next_run_at=datetime(2026, 12, 4, 2, 0, tzinfo=timezone.utc),
            live_job=platform_auto_run,
            rest_model=OPUS,
        ),
        automation(
            _id(4, 2),
            project=P_RESEARCH,
            name="Weekly arXiv digest",
            next_run_at=datetime(2026, 12, 7, 6, 0, tzinfo=timezone.utc),
            rest_model=OPUS,
        ),
        automation(
            _id(4, 3),
            project=P_RESEARCH,
            name="Phone line",
            trigger_type="live",
            rest_model=GPT,
        ),
        automation(
            _id(4, 4),
            project=P_OPS,
            name="Legacy webhook",
            trigger_type="event",
            rest_model=None,
            last_status="Refused: the expert no longer exists",
        ),
        automation(
            _id(4, 7),
            project=P_OPS,
            name="Release notes on request",
            trigger_type="manual",
            rest_model=OPUS,
        ),
        automation(
            _id(4, 5),
            project=None,
            name="Morning brief",
            enabled=False,
            rest_model=None,
            next_run_at=datetime(2026, 12, 4, 7, 0, tzinfo=timezone.utc),
        ),
        automation(
            _id(4, 6),
            project=P_BOB,
            name="Bob's link checker",
            owner=OTHER_USER,
            next_run_at=datetime(2026, 12, 3, 9, 0, tzinfo=timezone.utc),
            rest_model=MUSE,
        ),
    ]
    sessions = [
        session(
            _id(5, 1),
            project=P_PLATFORM,
            phase=PHASE_OPEN,
            title="Reranker comparison",
            turn_started_at=ago(minutes=5),
            pending_approval=True,
            model=DEEPSEEK,
            lane="stateless",
            metadata=waking_workspace(),
        ),
        session(
            _id(5, 2),
            project=P_RESEARCH,
            phase="parked",
            title="Long literature run",
            parked_at=ago(hours=26),
            model=OPUS,
            lane="stateless",
        ),
        session(
            _id(5, 3),
            project=P_RESEARCH,
            phase="queued_input",
            title="Follow-up on the survey",
            model=OPUS,
            lane="stateless",
        ),
        session(
            _id(5, 4),
            project=P_OPS,
            phase=PHASE_RESTING,
            title="Cluster capacity check",
            approval_expired=True,
            last_turn_ended_at=ago(hours=1),
            model=GPT,
        ),
        session(
            _id(5, 5),
            project=P_OPS,
            phase=PHASE_OPEN,
            title="Disk usage questions",
            turn_started_at=ago(minutes=2),
            pending_question=True,
            model=GPT,
        ),
        session(
            _id(5, 6),
            project=P_OPS,
            phase=PHASE_OPEN,
            title="Grant the deploy key",
            turn_started_at=ago(minutes=1),
            pending_sudo=True,
            model=GPT,
        ),
        session(
            _id(5, 7),
            project=None,
            phase=PHASE_RESTING,
            title="Scratch notes",
            last_turn_ended_at=ago(hours=20),
            model=None,
            status="suspended",
            lane="stateless",
            metadata=asleep_workspace(),
        ),
        session(
            _id(5, 8),
            project=P_MINE,
            phase=PHASE_OPEN,
            title="Plan the week",
            turn_started_at=ago(minutes=8),
            model=OPUS,
            lane="stateless",
            metadata=held_release(),
        ),
    ]
    officers = [
        officer(
            P_PLATFORM,
            _id(6, 1),
            turn_open=True,
            turn_started_at=ago(minutes=2),
            model=OPUS,
        ),
        officer(
            P_RESEARCH,
            _id(6, 2),
            next_wake_at=datetime(2026, 12, 3, 14, 0, tzinfo=timezone.utc),
            model=OPUS,
        ),
        officer(P_OPS, _id(6, 3), held=True, model=GPT, can_open_session=False),
    ]
    projects = [
        project(P_PLATFORM, "Platform"),
        project(P_RESEARCH, "Research"),
        project(P_OPS, "Ops"),
        project(P_BOB, "Bob's Project", personal_of=OTHER_USER, owner_name="Bob"),
        project(P_MINE, "Ada's Project", personal_of=CALLER, owner_name="Ada"),
    ]
    models = [
        model(OPUS, "Claude Opus 5.5", "claude-opus-5-5"),
        model(DEEPSEEK, "DeepSeek V4.1 Flash", "deepseek-v4.1-flash", color="#3B82F6"),
        model(GPT, "GPT-6.2", "gpt-6.2", color="teal"),
        model(MUSE, "Muse Spark 1.3", "muse-spark-1.3"),
    ]
    return FakeLegionStore(
        jobs=jobs,
        automations=automations,
        sessions=sessions,
        officers=officers,
        projects=projects,
        models=models,
    )
