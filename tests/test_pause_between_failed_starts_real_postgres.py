"""A Session whose agent keeps failing to start gets its next agent later.

Every reported failed start has a successor. A cause that lasts would make a
new workspace and a new agent every few seconds, for ever. Real recovery,
workspace provisioner, page opening, End, Delete and PostgreSQL; the cluster
and the agent are doubles. Time passes by moving the stored times back.
"""

from __future__ import annotations

from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.routers import sessions
from orchestrator.services import officer_watchdog, session_lifecycle
from orchestrator.services import session_attach_recovery as recovery
from orchestrator.services.notification_service import NotificationService
from orchestrator.services.officer_paging import (
    OfficerPagingDependencies,
    dispatch_officer_page,
)
from orchestrator.services.persistent_recycler import PersistentThreadRecycler
from tests import test_delete_after_a_failed_agent_start_real_postgres as life
from tests import (
    test_session_recovers_after_a_failed_agent_start_real_postgres as recovers,
)
from tests.test_persistent_recycler_real_postgres import FakeProvisioner

db = life.db
pg_dsn = life.pg_dsn
_schema_applied = life._schema_applied

SWEEP = 60
A_START_TAKES = 40
STOPPED = life.WORKSPACE_STOPPED


async def time_passes(db, seconds):
    async with db.acquire() as conn, conn.transaction():
        # The outcomes are append-only.
        await conn.execute("SET LOCAL session_replication_role = replica")
        for table, column in (
            ("thread_runtime_attach_abort_outcomes", "released_at"),
            ("thread_runtime_retirement_outcomes", "settled_at"),
        ):
            await conn.execute(
                f"UPDATE {table} SET {column}={column}-make_interval(secs=>$1)",
                float(seconds),
            )
        await conn.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,"
            "'{_failed_start_pause,until}',to_jsonb((metadata#>>"
            "'{_failed_start_pause,until}')::float8-$1::float8)) "
            "WHERE metadata ? '_failed_start_pause'",
            float(seconds),
        )


class Failing:
    """A Session whose every agent reports a failed start, and what is told."""

    def __init__(self, session, monkeypatch, report):
        self.session, self.db, self.report = session, session.db, report
        self.told = []
        self.replica = self.a_replica()
        monkeypatch.setattr(
            session_lifecycle,
            "emit",
            lambda user, thread, state, **extra: self.told.append(
                (thread, state, extra)
            ),
        )
        monkeypatch.setattr(sessions, "lifecycle_emit", session_lifecycle.emit)

    def a_replica(self):
        """The recovery of one orchestrator, with a memory of its own."""

        async def starts(*_, **__):
            await self.session.an_agent_starts(status="created")

        dependencies = recovers.recovery_of(self.db, self.session.workspace_provisioner)
        dependencies.provision_or_assign.side_effect = starts
        return dependencies

    @property
    def agents(self):
        return len(self.session.agents)

    @property
    def workspaces(self):
        return len(self.session.workspaces.created)

    async def fails(self):
        """The report comes, and the request that took it recovers at once."""
        await self.session.the_start_fails(self.report)
        await recovers.one_pass(self.db, self.replica)

    async def fails_until_it_waits(self):
        for _ in range(10):
            before = self.agents
            await self.fails()
            if self.agents == before:
                return
        pytest.fail(f"{self.agents} agents without a pause")

    async def sweep(self, dependencies=None):
        await recovers.one_pass(self.db, dependencies or self.replica)

    async def the_page_prepares(self, monkeypatch):
        """POST /prepare: a person opens the page, or the page asks again."""
        row = await self.session.row()
        user = {"id": str(row["user_id"]), "is_approved": True}
        monkeypatch.setattr(
            sessions, "require_approved_user", AsyncMock(return_value=user)
        )
        monkeypatch.setattr(sessions, "require_session_in_token_project", AsyncMock())
        prepared = AsyncMock()
        monkeypatch.setattr(sessions, "_do_prepare", prepared)
        scheduled = []
        monkeypatch.setattr(sessions, "_schedule_prepare_task", scheduled.append)
        monkeypatch.setattr(
            sessions,
            "get_sessions_dependencies",
            lambda _request: SimpleNamespace(store=self.db),
        )
        answer = await sessions.prepare_session(
            None, self.session.id, sessions.PrepareRequest()
        )
        for work in scheduled:
            await work
        return answer.state, prepared.await_count == 1


async def a_failing_session(db, monkeypatch, *, volume=False, report=STOPPED):
    session = await life.a_starting_session(db, monkeypatch, claim=False, volume=volume)
    return Failing(session, monkeypatch, report)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "report,volume",
    [(STOPPED, False), (STOPPED, True), (life.NEVER_BEGUN, False)],
    ids=["no_volume", "volume", "never_begun"],
)
async def test_forty_failed_starts_take_hours_not_minutes(
    db, monkeypatch, report, volume
):
    failing = await a_failing_session(db, monkeypatch, volume=volume, report=report)
    now, started = 0, [0]
    while len(started) < 40:
        await time_passes(db, A_START_TAKES)
        now += A_START_TAKES
        await failing.fails()
        while failing.agents == len(started):
            assert now < 100_000
            await time_passes(db, SWEEP)
            now += SWEEP
            await failing.sweep()
        started.append(now)

    waited = [
        later - earlier - A_START_TAKES for earlier, later in zip(started, started[1:])
    ]
    per_hour = [
        sum(hour * 3600 <= at < (hour + 1) * 3600 for at in started)
        for hour in range(started[-1] // 3600)
    ]
    print("waited", waited, "agents per hour", per_hour)
    assert waited[:5] == [0, 0, 120, 300, 900]
    assert min(waited[4:]) >= 300
    assert per_hour[0] <= 8 and max(per_hour[1:]) <= 6
    # One workspace for every agent, and none for the sweeps in between.
    if report == STOPPED:
        assert failing.workspaces == 40


@pytest.mark.asyncio
@recovers.WITH_AND_WITHOUT_A_VOLUME
async def test_a_pause_is_told_once_and_nothing_waits_with_it(db, monkeypatch, volume):
    failing = await a_failing_session(db, monkeypatch, volume=volume)
    await failing.fails_until_it_waits()
    assert (failing.agents, failing.workspaces) == (3, 4)

    # Later sweeps, the other orchestrator, and one that has just started.
    others = [failing.a_replica(), failing.a_replica()]
    for dependencies in [failing.replica, *others]:
        await failing.sweep(dependencies)
        assert dependencies.successor_tasks == {}

    assert (failing.agents, failing.workspaces) == (3, 4)
    ((thread, state, extra),) = failing.told
    generation = str((await failing.session.row())["runtime_generation"])
    assert (thread, state) == (failing.session.id, "failed")
    assert extra["session_runtime_generation"] == generation
    assert (extra["reason_code"], extra["retry_minutes"]) == ("agent_start_paused", 2)
    async with db.try_thread_advisory_lock(failing.session.id) as free:
        assert free


@pytest.mark.asyncio
async def test_two_orchestrators_at_once_tell_it_once(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    for _ in range(2):
        await failing.fails()
    await failing.session.the_start_fails(STOPPED)
    (work,) = await db.list_retryable_thread_attach_abort_successors(limit=25)

    # Both have read the work before either of them told it.
    for dependencies in (failing.replica, failing.a_replica()):
        assert not await recovery.reconcile_attach_abort_successor(
            work, dependencies=dependencies
        )

    assert [state for _, state, _ in failing.told] == ["failed"]
    assert failing.agents == 3


@pytest.mark.asyncio
async def test_the_sweep_starts_one_agent_when_the_pause_is_over(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails_until_it_waits()
    after_a_restart = failing.a_replica()

    await time_passes(db, 110)
    await failing.sweep(after_a_restart)
    assert failing.agents == 3
    await time_passes(db, 11)
    await failing.sweep(after_a_restart)
    await failing.sweep(after_a_restart)

    assert (failing.agents, failing.workspaces) == (4, 4)


@pytest.mark.asyncio
async def test_a_session_that_waits_takes_no_place_in_the_sweep(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails_until_it_waits()

    assert await db.list_retryable_thread_attach_abort_successors(limit=25) == []

    await time_passes(db, 121)
    (work,) = await db.list_retryable_thread_attach_abort_successors(limit=25)
    assert str(work["thread_id"]) == failing.session.id


@pytest.mark.asyncio
async def test_the_page_starts_no_agent_in_a_pause(db, monkeypatch):
    """It asks again by itself every three minutes, with the request that a
    person's opening sends: SRW can't tell them apart."""
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails()
    await failing.session.the_start_fails(STOPPED)
    assert await failing.the_page_prepares(monkeypatch) == ("provisioning", True)
    await failing.sweep()
    await failing.session.the_start_fails(STOPPED)
    await failing.sweep()
    failing.told.clear()

    assert await failing.the_page_prepares(monkeypatch) == ("failed", False)

    ((_, state, extra),) = failing.told
    assert state == "failed" and "2 minutes" in extra["reason"]
    await time_passes(db, 121)
    assert await failing.the_page_prepares(monkeypatch) == ("provisioning", True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "report,volume",
    [(STOPPED, True), (life.NO_WORKSPACE, None)],
    ids=["volume", "no_workspace"],
)
async def test_end_and_resume_do_not_wait_for_the_pause(
    db, monkeypatch, report, volume
):
    failing = await a_failing_session(db, monkeypatch, volume=volume, report=report)
    await failing.fails_until_it_waits()

    await failing.session.end()
    assert await db.resume_thread(failing.session.id)

    # The page opens the resumed Session, and its next failures count anew.
    assert await failing.the_page_prepares(monkeypatch) == ("provisioning", True)
    if volume:
        provisioner = failing.session.workspace_provisioner
        assert await provisioner.create_pinned_thread_workspace(failing.session.id)
    await failing.session.an_agent_starts(status="created")
    before = failing.agents
    await failing.fails()
    await failing.fails()
    assert failing.agents == before + 2


@pytest.mark.asyncio
@recovers.WITH_AND_WITHOUT_A_VOLUME
async def test_a_session_is_deleted_in_a_pause(db, monkeypatch, volume):
    failing = await a_failing_session(db, monkeypatch, volume=volume)
    await failing.fails_until_it_waits()

    await failing.session.delete()

    await failing.session.assert_nothing_is_left()


@pytest.mark.asyncio
async def test_a_pause_is_noted_only_for_the_start_it_holds_back(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    thread, generation = failing.session.id, failing.session.agents[0]["generation"]
    # The Session has its agent.
    assert not await db.begin_failed_start_pause(
        thread, runtime_generation=generation, seconds=120
    )
    await failing.session.the_start_fails(STOPPED)
    current = str((await failing.session.row())["runtime_generation"])

    noted = [
        await db.begin_failed_start_pause(thread, runtime_generation=of, seconds=120)
        for of in (generation, current, current)
    ]

    assert noted == [False, True, False]


@pytest.mark.asyncio
@pytest.mark.parametrize("passed,minutes", [(0, 2), (59, 2), (61, 1), (119, 1)])
async def test_the_minutes_until_the_next_start_are_rounded_up(
    db, monkeypatch, passed, minutes
):
    """Never "0 minutes", and never a time that comes too early."""
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails_until_it_waits()
    await time_passes(db, passed)
    failing.told.clear()

    assert await failing.the_page_prepares(monkeypatch) == ("failed", False)

    ((_, _, extra),) = failing.told
    assert extra["retry_minutes"] == minutes


@pytest.mark.asyncio
async def test_only_the_hour_before_the_last_failed_start_counts(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails()
    await failing.fails()
    await time_passes(db, 3601)

    await failing.fails()

    assert failing.agents == 4 and failing.told == []


@pytest.mark.asyncio
async def test_the_count_begins_at_the_newest_end_of_this_session(db, monkeypatch):
    other = await a_failing_session(db, monkeypatch, volume=True)
    await other.fails_until_it_waits()
    failing = await a_failing_session(db, monkeypatch, volume=True)

    for _ in range(2):
        await failing.fails()
        await failing.fails()
        await failing.session.end()
        assert await db.resume_thread(failing.session.id)
        provisioner = failing.session.workspace_provisioner
        assert await provisioner.create_pinned_thread_workspace(failing.session.id)
        await failing.session.an_agent_starts(status="created")
        assert await db.recent_failed_thread_starts(failing.session.id) == {
            "failed": 0,
            "seconds_ago": None,
            "first_seconds_ago": None,
        }

    assert (await db.recent_failed_thread_starts(other.session.id))["failed"] == 3


async def the_officer_watchdog_ticks(db, monkeypatch, failing):
    """One tick over this Session as a commissioned Officer. Real recycler."""
    row = await failing.session.row()
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{config_override,officer}','{\"enabled\": true}') WHERE id=$1::uuid",
        failing.session.id,
    )
    await db.execute(
        "INSERT INTO project_officers (project_id,thread_id) VALUES ($1,$2::uuid) "
        "ON CONFLICT (project_id) DO UPDATE SET thread_id=excluded.thread_id",
        row["project_id"],
        failing.session.id,
    )
    monkeypatch.setattr(
        officer_watchdog, "maintain_officer_runtime_authorization", AsyncMock()
    )
    provisioner = FakeProvisioner(db)
    pages = AsyncMock(return_value="sent")
    recycler = PersistentThreadRecycler(
        db=db, provisioner=provisioner, failure_notifier=pages
    )
    notifier = NotificationService()
    notifier.connect(db, None, MagicMock())
    (officer,) = await db.list_officer_threads()
    await officer_watchdog.officer_watchdog_check_one(
        officer,
        SimpleNamespace(_resolve_live_agent=AsyncMock(return_value=None)),
        dependencies=SimpleNamespace(
            store=db,
            persistent_provisioner=provisioner,
            persistent_thread_recycler=lambda: recycler,
            persistent_agent_reconciliation_enabled=lambda: True,
            dispatch_officer_page=partial(
                dispatch_officer_page,
                dependencies=OfficerPagingDependencies(store=db, notifier=notifier),
            ),
        ),
    )
    metadata = life.authority._json((await failing.session.row())["metadata"])
    held = metadata["config_override"]["officer"].get("hold")
    return held, metadata.get("persistent_recycle"), pages.await_count


@pytest.mark.asyncio
@pytest.mark.parametrize("now", ["pause", "next_agent_to_come", "next_agent_starting"])
async def test_an_officer_is_not_put_on_hold_before_its_next_agent_works(
    db, monkeypatch, now
):
    """The recovery starts that agent; nothing would release the hold again."""
    failing = await a_failing_session(db, monkeypatch)
    if now == "pause":
        await failing.fails_until_it_waits()
    elif now == "next_agent_to_come":
        await failing.session.the_start_fails(STOPPED)
    else:
        await failing.fails()
    agents = failing.agents
    bound = (await failing.session.row())["agent_id"] is not None
    assert bound == (now == "next_agent_starting")

    ticked = await the_officer_watchdog_ticks(db, monkeypatch, failing)

    assert ticked == (None, None, 0)
    await time_passes(db, 121)
    await failing.sweep()
    assert failing.agents == agents + (not bound)


async def the_owner_was_told(db, failing):
    rows = await db.fetch(
        "SELECT category, subject, body FROM notifications "
        "WHERE recipient_id=$1 AND source_id=$2",
        str((await failing.session.row())["user_id"]),
        failing.session.id,
    )
    return [dict(row) for row in rows]


@pytest.mark.asyncio
async def test_the_owner_hears_once_of_an_officer_whose_starts_keep_failing(
    db, monkeypatch
):
    failing = await a_failing_session(db, monkeypatch)
    failed, told = 0, {}
    for _ in range(20):
        # An agent that runs fails; then the watchdog and the sweep look at it.
        if (await failing.session.row())["agent_id"] is not None:
            await failing.session.the_start_fails(STOPPED)
            failed += 1
        ticked = await the_officer_watchdog_ticks(db, monkeypatch, failing)
        assert ticked == (None, None, 0)
        # The first look after each failure: the fifth comes in minute 20.
        told.setdefault(failed, len(await the_owner_was_told(db, failing)))
        await time_passes(db, 300)
        await failing.sweep()

    assert failed > 8
    assert told == {n: int(n >= 5) for n in range(1, failed + 1)}
    (page,) = await the_owner_was_told(db, failing)
    assert page["category"] == "officer_runtime"
    assert page["subject"] == "Your Officer's agent does not start"


@pytest.mark.asyncio
async def test_the_owner_hears_once_when_no_next_agent_comes(db, monkeypatch):
    """A missing grant: the recovery asks again and again and may start none."""
    failing = await a_failing_session(db, monkeypatch)
    failing.replica.provision_or_assign.side_effect = None
    await failing.fails()

    told = []
    for _ in range(8):
        ticked = await the_officer_watchdog_ticks(db, monkeypatch, failing)
        assert ticked == (None, None, 0)
        told.append(len(await the_owner_was_told(db, failing)))
        await time_passes(db, 599)
        await failing.sweep()

    # Every ten minutes, a little less: the fourth look is at 29:57.
    assert told == [0, 0, 0, 0, 1, 1, 1, 1]
    assert failing.agents == 1


@pytest.mark.asyncio
async def test_the_owner_hears_once_of_starts_that_take_long_to_fail(db, monkeypatch):
    """Never five in an hour, and the newest is never old: a VM that boots."""
    failing = await a_failing_session(db, monkeypatch)
    told = []
    for _ in range(6):
        await failing.session.the_start_fails(STOPPED)
        ticked = await the_officer_watchdog_ticks(db, monkeypatch, failing)
        assert ticked == (None, None, 0)
        told.append(len(await the_owner_was_told(db, failing)))
        await time_passes(db, 300)
        await failing.sweep()
        await time_passes(db, 960)

    # The first one failed 0, 21 and 42 minutes ago.
    assert told == [0, 0, 1, 1, 1, 1]


@pytest.mark.asyncio
async def test_the_owner_hears_once_when_the_next_agent_never_answers(db, monkeypatch):
    """It registered and died: it reports nothing and stays bound."""
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails()

    told = []
    for _ in range(6):
        ticked = await the_officer_watchdog_ticks(db, monkeypatch, failing)
        assert ticked == (None, None, 0)
        told.append(len(await the_owner_was_told(db, failing)))
        await time_passes(db, 599)
        await failing.sweep()

    assert (await failing.session.row())["agent_id"] is not None
    assert told == [0, 0, 0, 0, 1, 1]


@pytest.mark.asyncio
async def test_the_end_of_another_session_begins_no_new_series(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    other = await a_failing_session(db, monkeypatch, volume=True)
    await failing.session.the_start_fails(STOPPED)
    await time_passes(db, 1801)
    await the_officer_watchdog_ticks(db, monkeypatch, failing)

    await other.session.end()
    await the_officer_watchdog_ticks(db, monkeypatch, failing)

    assert len(await the_owner_was_told(db, failing)) == 1


@pytest.mark.asyncio
async def test_a_failed_start_that_the_next_one_repairs_tells_nobody(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    await failing.session.the_start_fails(STOPPED)
    await the_officer_watchdog_ticks(db, monkeypatch, failing)
    await failing.sweep()
    assert failing.agents == 2

    # That agent works for hours; losing it later is no failed start.
    await time_passes(db, 7200)
    await db.execute(
        "UPDATE threads SET status='active' WHERE id=$1::uuid", failing.session.id
    )
    await the_officer_watchdog_ticks(db, monkeypatch, failing)

    assert await the_owner_was_told(db, failing) == []


@pytest.mark.asyncio
async def test_the_next_series_of_failed_starts_is_told_again(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch, volume=True)
    for told in (1, 2):
        await failing.session.the_start_fails(STOPPED)
        await time_passes(db, 1801)
        for _ in range(2):
            await the_officer_watchdog_ticks(db, monkeypatch, failing)
        assert len(await the_owner_was_told(db, failing)) == told
        # The only way back to a start: a later one worked, or an End.
        await failing.sweep()
        await failing.session.end()
        assert await db.resume_thread(failing.session.id)
        provisioner = failing.session.workspace_provisioner
        assert await provisioner.create_pinned_thread_workspace(failing.session.id)
        await failing.session.an_agent_starts(status="created")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["active", "awaiting_user", "resumed"])
async def test_an_officer_that_lost_its_pod_otherwise_is_still_recycled(
    db, monkeypatch, status
):
    """Also when an earlier start of it failed. A start that works makes the
    Session active; one that ended and was resumed had no failed start yet."""
    failing = await a_failing_session(db, monkeypatch, volume=True)
    await failing.fails()
    if status == "resumed":
        await failing.session.end()
        assert await db.resume_thread(failing.session.id)
    else:
        await db.execute(
            "UPDATE threads SET status=$2 WHERE id=$1::uuid", failing.session.id, status
        )

    _, recycle, _ = await the_officer_watchdog_ticks(db, monkeypatch, failing)

    assert recycle["reason"] == "missing_pod"


@pytest.mark.asyncio
async def test_a_pause_does_not_get_shorter_while_it_runs(db, monkeypatch):
    failing = await a_failing_session(db, monkeypatch)
    await failing.fails()
    await failing.fails()
    await time_passes(db, 3550)
    await failing.fails()

    # The first two are older than an hour now.
    await time_passes(db, 100)

    left = await recovery.failed_start_pause(failing.session.id, store=db)
    assert 0 < left <= 20


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failed,age,waits",
    [
        (0, None, 0),
        (1, 0.0, 0),
        (2, 0.0, 0),
        (3, 0.0, 120),
        (3, 119.5, 1),
        (3, 120.0, 0),
        (4, 0.0, 300),
        (5, 0.0, 900),
        (6, 100.2, 800),
        (2442, 0.0, 900),
    ],
)
async def test_the_table_of_pauses(failed, age, waits):
    store = SimpleNamespace(
        recent_failed_thread_starts=AsyncMock(
            return_value={"failed": failed, "seconds_ago": age}
        )
    )
    assert await recovery.failed_start_pause("thread", store=store) == waits
