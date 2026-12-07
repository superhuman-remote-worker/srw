"""A woken Session whose restore Pod the cluster refused is asked for again in
the background once the refusal's pause has passed.

Tasks 1 and 2 record a definite refusal and give the creation back after a
pause that grows from 15 seconds to 5 minutes, but only inside an ensure pass:
a person who sent one message waited for ever once the cluster accepted Pods
again. Each pass of the attention sweeper (every 60 s) now schedules the
Session's ensure for every awake Session whose latest restore creation carries
a recorded refusal whose pause has passed; the give-back then decides under its
own locks. The read names only what the give-back's own read names; a Session
without a recorded refusal, asleep, ended or deleted is never named. It runs
whatever the idle release's switch says, takes the oldest refusals first up to
the idle release's per-pass limit, and a failed read is logged once without
stopping the pass.

Real PostgreSQL with the production schema; only Kubernetes, the snapshot
store and the SSH-bearing stages are fakes, as in
``test_stateless_idle_release_refused_restore_real_postgres``.
"""

import asyncio
import logging
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from orchestrator.services import session_attention
from orchestrator.services.session_attention import (
    SessionAttentionDependencies,
    _drive_refused_stateless_restores,
    attention_sleep_sweeper,
    refused_stateless_restore_session_ids,
)
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.stateless_workspace_scheduler import (
    StatelessWorkspaceEnsureRegistry,
    StatelessWorkspaceScheduleDependencies,
    schedule_stateless_workspace_ensure,
)
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_idle_release_refused_restore_real_postgres as asleep
from tests import test_stateless_refused_creation_end_real_postgres as refused
from tests import test_stateless_refused_restore_give_back_real_postgres as give_back

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata
restore_pod_refused = asleep.restore_pod_refused

# Wording for the owner.
READ_FAILED = "Sessions whose restore Pod the cluster refused could not be read: %s"


def attention(database, schedule, *, release=None):
    """The sweeper's collaborators: the test database, the scheduler, and the
    idle release service (``release``); nothing else is reached."""
    return SessionAttentionDependencies(
        store=database,
        container_provisioner=None,
        workspace_suspension=SimpleNamespace(is_enabled=False),
        persistent_provisioner=None,
        persistent_thread_recycler=lambda: None,
        emit_session_provisioning_failure=AsyncMock(),
        thread_retirement_operations=lambda: None,
        notification_service=None,
        cockpit_url=lambda: "http://cockpit.test",
        idle_release_service=lambda: release,
        schedule_stateless_workspace_ensure=schedule,
    )


class Background:
    """The production single-flight scheduler running the production ensure,
    recording every Session it is asked to schedule."""

    def __init__(self, database, case):
        self.scheduled = []
        self.registry = StatelessWorkspaceEnsureRegistry()
        self._dependencies = StatelessWorkspaceScheduleDependencies(
            store=database,
            provisioner=case.provisioner,
            suspension=case.suspension,
            registry=self.registry,
            ensure_session_workspace=ensure_session_workspace,
        )

    def schedule(self, thread_id):
        self.scheduled.append(thread_id)
        return schedule_stateless_workspace_ensure(
            thread_id, dependencies=self._dependencies
        )

    async def finished(self):
        for task in self.registry.in_flight().values():
            await task


class OnePass(asyncio.Event):
    """The sweeper's shutdown event: the sweeper runs one pass, then stops."""

    async def wait(self):
        return True


async def one_sweeper_pass(dependencies):
    await asyncio.wait_for(
        attention_sleep_sweeper(OnePass(), dependencies=dependencies), timeout=60
    )


async def refused_ids(database, *, limit=10):
    async with database.acquire() as conn:
        return await refused_stateless_restore_session_ids(conn, limit=limit)


async def driven(database):
    """The Sessions one drive schedules, with the production per-pass limit."""
    scheduled = []
    await _drive_refused_stateless_restores(attention(database, scheduled.append))
    return scheduled


async def refusal_read(database, case):
    """What the give-back's own read answers for the Session now."""
    return await database.get_refused_stateless_restore_creation(
        case.thread_id, generation=await asleep.generation_of(database, case)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cut_after_its_cancel",
    [False, True],
    ids=["refused-reservation-open", "give-back-cut-after-its-cancel"],
)
async def test_a_refused_wake_is_asked_for_again_in_the_background_once_its_pause_has_passed(
    database, actor, monkeypatch, caplog, cut_after_its_cancel
):
    caplog.set_level(logging.INFO)
    case = await restore_pod_refused(database, actor, monkeypatch)
    refused_creates = case.cluster.pod_create_calls
    await give_back.age_refusal(database, case.thread_id, 16)
    if cut_after_its_cancel:
        # An earlier give-back cancelled the refused reservation, then was
        # cut (a restart): the creation is still attempted.
        await give_back.cancel(case)
    # The quota has freed; nothing has asked for the Pod since the refusal.
    asleep.accept_again(case, monkeypatch)
    read = await refusal_read(database, case)
    assert (read["settled"], read["due"]) == (cut_after_its_cancel, True)
    background = Background(database, case)

    await _drive_refused_stateless_restores(attention(database, background.schedule))

    assert background.scheduled == [case.thread_id]
    # The drive returned without waiting for the ensure it scheduled.
    (ensure,) = background.registry.in_flight().values()
    assert not ensure.done()
    await background.finished()
    # The scheduled ensure gave the creation back, asked for the Pod again
    # and restored the saved files into it.
    assert case.cluster.pod_create_calls == refused_creates + 1
    workspace = await asleep.workspace_of(database, case)
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == case.cluster.objects["pod"].metadata.uid
    assert workspace.get("_snapshot_restore_required") is not True
    assert "_runtime_creation" not in workspace
    case.suspension._extract_snapshot.assert_awaited_once()
    assert asleep.refusal_lines(caplog) == [(logging.WARNING, asleep.W1, 1)]
    # The claimant's next poll finds it ready; nothing is named any more.
    assert (await asleep.one_pass(case, database)).outcome == EnsureOutcome.READY
    assert case.cluster.pod_create_calls == refused_creates + 1
    case.suspension._extract_snapshot.assert_awaited_once()
    assert await driven(database) == []


@pytest.mark.asyncio
async def test_a_refused_wake_is_not_asked_for_again_before_its_pause_has_passed(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)

    # Refused a moment ago: the first pause (15 s) has not passed.
    assert (await refusal_read(database, case))["due"] is False
    assert await refused_ids(database) == []
    assert await driven(database) == []

    await give_back.age_refusal(database, case.thread_id, 16)
    assert await refused_ids(database) == [case.thread_id]

    # Given back once and refused again (the cluster still refuses): the
    # next pause is 30 s.
    await asleep.one_pass(case, database)
    assert (await asleep.workspace_of(database, case))["restore_refusals"]["count"] == 1
    await give_back.age_refusal(database, case.thread_id, 16)
    assert (await refusal_read(database, case))["due"] is False
    assert await refused_ids(database) == []
    assert await driven(database) == []
    await give_back.age_refusal(database, case.thread_id, 31)
    assert (await refusal_read(database, case))["due"] is True
    assert await driven(database) == [case.thread_id]


async def _a_restore_whose_pod_is_bound(database, actor, monkeypatch):
    """The restore created its Pod and bound the Session to it; its extract
    failed, so it is still on its way."""
    return await idle.restore_not_finished(database, actor, monkeypatch)


async def _a_refused_plain_create(database, actor, monkeypatch):
    case = await refused.refused_attempt(database, actor, monkeypatch)
    assert give_back.effects(case.creation)["pod"]["refused"]["status"] == 403
    await give_back.age_refusal(database, case.thread_id, 600)
    return case


async def _a_restore_create_that_got_no_answer(database, actor, monkeypatch):
    """The create timed out: it may have stored the Pod, so nothing records a
    refusal, long after any pause and any window for a late Pod."""
    monkeypatch.setattr(refused, "_refusal", lambda: TimeoutError("no answer"))
    case = await restore_pod_refused(database, actor, monkeypatch)
    await give_back.age_refusal(database, case.thread_id, 600)
    await asleep.close_the_ambiguity_window(database, case.thread_id)
    return case


async def _a_refusal_time_without_a_time_zone(database, actor, monkeypatch):
    """A refusal whose time the give-back's read cannot place (PostgreSQL
    would read it in its own time zone)."""
    case = await restore_pod_refused(database, actor, monkeypatch)
    await database.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET external_effects = jsonb_set(external_effects, '{pod,refused,at}', "
        "to_jsonb(to_char(now() - interval '600 seconds', "
        "'YYYY-MM-DD\"T\"HH24:MI:SS'))) "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "AND operation_kind='restore'",
        case.thread_id,
    )
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape",
    [
        _a_restore_whose_pod_is_bound,
        _a_refused_plain_create,
        _a_restore_create_that_got_no_answer,
        _a_refusal_time_without_a_time_zone,
    ],
    ids=[
        "restore-pod-bound",
        "plain-create-refused",
        "restore-create-without-an-answer",
        "refusal-time-without-a-zone",
    ],
)
async def test_the_background_never_drives_a_session_without_a_recorded_refusal(
    database, actor, monkeypatch, shape
):
    case = await shape(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls

    # The give-back's own read names no refusal ...
    assert await refusal_read(database, case) is None
    # ... and neither does the background's.
    assert await refused_ids(database) == []
    assert await driven(database) == []
    assert case.cluster.pod_create_calls == creates


async def _asleep(database, actor, monkeypatch):
    case = await idle.asleep_session(database, actor, monkeypatch)
    assert (await database.get_thread(case.thread_id))["status"] == "suspended"
    return case


async def _ended_through_the_refusal(database, actor, monkeypatch):
    """Task 3's soft End of the refused wake, long after its pause."""
    case, _restored = await asleep.ended_through_the_refusal(
        database, actor, monkeypatch
    )
    await give_back.age_refusal(database, case.thread_id, 600)
    return case


async def _deleted(database, actor, monkeypatch):
    case = await restore_pod_refused(database, actor, monkeypatch)
    idle_protocol.with_deletable_snapshots(case)
    await give_back.age_refusal(database, case.thread_id, 16)
    asleep.accept_again(case, monkeypatch)
    assert await asleep.end_thread(database, case, permanent=True, force=True) == {
        "status": "deleted"
    }
    assert await database.get_thread(case.thread_id) is None
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape",
    [_asleep, _ended_through_the_refusal, _deleted],
    ids=["asleep", "ended-through-the-refusal", "deleted"],
)
async def test_the_background_never_drives_an_asleep_or_ended_session(
    database, actor, monkeypatch, shape
):
    case = await shape(database, actor, monkeypatch)
    creates = case.cluster.pod_create_calls

    assert await refused_ids(database) == []
    assert await driven(database) == []
    assert case.cluster.pod_create_calls == creates


@pytest.mark.asyncio
async def test_the_background_drive_runs_with_idle_release_switched_off(
    database, actor, monkeypatch
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    await give_back.age_refusal(database, case.thread_id, 16)
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    scheduled = []
    release = MagicMock()

    await one_sweeper_pass(attention(database, scheduled.append, release=release))

    assert scheduled == [case.thread_id]
    release.submit_session.assert_not_called()


@pytest.mark.asyncio
async def test_the_background_drive_takes_the_oldest_refusals_first_up_to_the_limit(
    database, actor, monkeypatch
):
    cases = [await restore_pod_refused(database, actor, monkeypatch) for _ in range(3)]
    for case, seconds in zip(cases, (40, 100, 70)):
        await give_back.age_refusal(database, case.thread_id, seconds)
    newest, oldest, middle = (case.thread_id for case in cases)

    assert await refused_ids(database) == [oldest, middle, newest]
    assert await refused_ids(database, limit=1) == [oldest]

    # The idle release's per-pass limit bounds the drive.
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_MAX_PER_TICK", "2")
    assert await driven(database) == [oldest, middle]


class FailingReads:
    """The test database, whose connections raise on the queries named in
    ``failing``; every query asked is recorded."""

    def __init__(self, database):
        self._database = database
        self.failing: set[str] = set()
        self.asked: list[str] = []

    def __getattr__(self, name):
        return getattr(self._database, name)

    @asynccontextmanager
    async def acquire(self):
        async with self._database.acquire() as conn:
            yield _FailingConnection(conn, self)


class _FailingConnection:
    def __init__(self, conn, reads):
        self._conn = conn
        self._reads = reads

    def __getattr__(self, name):
        return getattr(self._conn, name)

    async def fetch(self, query, *args, **kwargs):
        self._reads.asked.append(query)
        if query in self._reads.failing:
            raise ConnectionError("connection reset by peer")
        return await self._conn.fetch(query, *args, **kwargs)


@pytest.mark.asyncio
async def test_a_failed_read_is_logged_once_and_the_pass_goes_on(
    database, actor, monkeypatch, caplog
):
    case = await restore_pod_refused(database, actor, monkeypatch)
    await give_back.age_refusal(database, case.thread_id, 16)
    store = FailingReads(database)
    scheduled = []
    release = MagicMock()
    dependencies = attention(store, scheduled.append, release=release)
    refused_sql = session_attention._REFUSED_STATELESS_RESTORE_SESSIONS_SQL
    due_sql = session_attention._DUE_IDLE_RELEASE_SESSIONS_SQL
    caplog.set_level(logging.WARNING, logger=session_attention.logger.name)

    # This step's read fails: one WARNING, and the idle release's step of
    # the same pass still reads its due Sessions.
    store.failing = {refused_sql}
    await one_sweeper_pass(dependencies)

    assert scheduled == []
    assert [
        (record.levelno, record.msg, record.getMessage())
        for record in caplog.records
        if record.msg == READ_FAILED
    ] == [
        (
            logging.WARNING,
            READ_FAILED,
            "Sessions whose restore Pod the cluster refused could not be read: "
            "connection reset by peer",
        )
    ]
    assert store.asked.count(refused_sql) == 1
    assert store.asked.count(due_sql) == 1

    # The idle release's read fails: this step still asks for the Session.
    caplog.clear()
    store.asked.clear()
    store.failing = {due_sql}
    await one_sweeper_pass(dependencies)

    assert scheduled == [case.thread_id]
    assert [record.msg for record in caplog.records if record.msg == READ_FAILED] == []
    assert store.asked.count(due_sql) == 1


@pytest.mark.asyncio
async def test_the_application_hands_the_sweeper_its_single_flight_scheduler(
    monkeypatch,
):
    """The application's attention dependencies schedule the ensure through
    the application's own registry, the one every request path uses: a
    Session whose ensure is already running gets that ensure, not another."""
    import orchestrator.main as om
    from orchestrator.application import transport as transport_composition
    from orchestrator.services import session_provisioner

    resources = om.app.state.resources
    go_on = asyncio.Event()
    ensured = []

    async def ensure(thread_id, **_kwargs):
        ensured.append(thread_id)
        await go_on.wait()

    monkeypatch.setattr(session_provisioner, "ensure_session_workspace", ensure)
    dependencies = transport_composition.session_attention_dependencies(resources)
    thread_id = str(uuid4())

    first = dependencies.schedule_stateless_workspace_ensure(thread_id)
    again = dependencies.schedule_stateless_workspace_ensure(thread_id)

    assert again is first
    assert resources.stateless_workspace_ensure_registry.get(thread_id) is first
    go_on.set()
    await first
    assert ensured == [thread_id]
    assert resources.stateless_workspace_ensure_registry.get(thread_id) is None
