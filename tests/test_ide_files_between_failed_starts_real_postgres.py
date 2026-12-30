"""A person saves a file in the IDE while a Session waits for its next agent.

Without a volume only the Pod has that file, and the next failed start replaced the
Pod. Such a Session goes to sleep now: that saves the files, and they are back when it
is opened again. Real recovery, retirement, IDE lease, page opening and PostgreSQL; the
cluster, the snapshot store and the agent are doubles.
"""

from __future__ import annotations

import asyncio
from dataclasses import replace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import session_attach_recovery
from orchestrator.services.ide_access_lease import IdeAccessLease
from shared import persistent_input_delivery as messages
from tests import test_pause_between_failed_starts_real_postgres as pauses
from tests import test_pinned_end_resume_restore_real_postgres as life

db = life.db
pg_dsn = life.pg_dsn
_schema_applied = life._schema_applied

deletes, recovers = life.deletes, life.recovers
STOPPED = deletes.WORKSPACE_STOPPED
FILES = life.FILES


async def the_ide_is_opened(session, *, pod=None, still_open=False):
    lease = IdeAccessLease(
        session.db,
        owner_id=session.id,
        owner_kind="thread",
        runtime_incarnation=pod or session.store.pod_uid,
    )
    await lease.open()
    assert lease.lease_id
    if not still_open:
        await lease.close()


def one_orchestrator(session):
    """Its recovery after a failed start, with the real way to put to sleep."""
    dependencies = recovers.recovery_of(
        session.db,
        session.workspace_provisioner,
        end_thread_flow=controls.thread_retirement_operations(
            main.app.state.resources
        ).end_thread_flow,
    )
    dependencies.provision_or_assign.side_effect = None
    return dependencies


async def the_sweep_recovers(session):
    dependencies = one_orchestrator(session)
    await recovers.one_pass(session.db, dependencies)
    return dependencies


async def a_session_between_two_starts(db, monkeypatch, *, volume=False):
    """Its first start failed. It has a new Pod, and somebody puts files into it."""
    session = await life.a_session_at_work(
        db, monkeypatch, volume=volume, failed=[STOPPED]
    )
    await the_sweep_recovers(session)
    assert len(session.workspaces.created) == 2
    assert (await session.row())["status"] == "created"
    session.store.files[session.store.pod_uid] = dict(FILES)
    return session


async def the_next_start_fails(session):
    await session.an_agent_starts(status=(await session.row())["status"])
    await session.the_start_fails(STOPPED)


async def assert_asleep(session):
    row = await session.row()
    assert (row["status"], row["runtime_retirement_token"]) == ("suspended", None)
    assert "pod" not in session.workspaces.objects
    assert session.store.archive == FILES


async def assert_its_files_come_back(session, monkeypatch, *, pods=3):
    told = []
    assert await life.prepare_with_an_agent(session, told, monkeypatch) == ["ready"]
    assert told == []
    await life.assert_its_files_are_there(session, pods=pods)
    assert await life.its_agent_takes_messages(session, monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("still_open", [False, True], ids=["closed", "still_open"])
async def test_a_file_saved_in_the_ide_is_there_after_the_next_failed_start(
    db, monkeypatch, still_open
):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session, still_open=still_open)

    await the_next_start_fails(session)
    dependencies = await the_sweep_recovers(session)

    dependencies.provision_or_assign.assert_not_awaited()
    await assert_asleep(session)
    # An open page hears of it.
    assert "session.suspended" == await db.fetchval(
        "SELECT kind FROM thread_events WHERE thread_id=$1::uuid "
        "ORDER BY seq DESC LIMIT 1",
        session.id,
    )
    await assert_its_files_come_back(session, monkeypatch)


@pytest.mark.asyncio
async def test_the_files_stay_when_the_starts_after_the_wake_fail_too(db, monkeypatch):
    """Nobody opens the IDE again, so each Pod is replaced: the save has the files."""
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    await the_sweep_recovers(session)
    with monkeypatch.context() as patch:
        assert await life.prepare_with_an_agent(session, [], patch) == ["ready"]

    for _ in range(2):
        await the_next_start_fails(session)
        await the_sweep_recovers(session)
        assert (await session.row())["status"] == "created"
        assert session.store.files_in_the_pod() == FILES

    assert await life.its_agent_takes_messages(session, monkeypatch)
    assert (len(session.workspaces.created), len(session.store.captures)) == (5, 1)


def the_cluster_says(session, patch, answer):
    """About the Pod that is there now, as long as that is not deleted."""
    provisioner, pod = session.workspace_provisioner, session.store.pod_uid
    real = provisioner.workspace_pod_authority

    async def workspace_pod_authority(owner, *, expected_runtime_incarnation):
        state = await real(
            owner, expected_runtime_incarnation=expected_runtime_incarnation
        )
        ours = (state, expected_runtime_incarnation) == ("exact_live", pod)
        return answer if ours else state

    patch.setattr(provisioner, "workspace_pod_authority", workspace_pod_authority)


def it_has_stopped(session, patch):
    the_cluster_says(session, patch, "exact_terminal")


def it_is_gone(session, patch):
    session.workspaces.objects.pop("pod")


def nothing_is_saved_here(session, patch):
    """It runs, but this installation has no snapshot store."""
    patch.setattr(session.store, "is_available", False)
    assert not session.workspace_provisioner.snapshot_store_configured


FILES_LOST = (
    "The workspace of this session had to be replaced, and its files could not be "
    "saved. Files that were only in the old workspace are lost."
)


@pytest.mark.asyncio
@pytest.mark.parametrize("the_pod", [it_has_stopped, it_is_gone, nothing_is_saved_here])
async def test_a_pod_that_nobody_can_save_is_replaced_and_told(
    db, monkeypatch, the_pod
):
    """The Session goes on, as it does if nobody opens the IDE."""
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)

    with monkeypatch.context() as patch:
        the_pod(session, patch)
        await the_sweep_recovers(session)

    assert (await session.row())["status"] == "created"
    assert (len(session.workspaces.created), session.store.captures) == (3, [])
    assert await life.told_in_the_chat(session) == [FILES_LOST]

    # The next Pod had no visitor: nothing is lost with it, and nothing is said.
    await the_next_start_fails(session)
    await the_sweep_recovers(session)
    assert len(session.workspaces.created) == 4
    assert await life.told_in_the_chat(session) == [FILES_LOST]


@pytest.mark.asyncio
@pytest.mark.parametrize("the_pod", [it_has_stopped, it_is_gone])
async def test_the_files_of_the_last_save_come_back_then(db, monkeypatch, the_pod):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    await the_sweep_recovers(session)
    await assert_asleep(session)
    saved = await life.when_it_was_saved(session)
    with monkeypatch.context() as patch:
        assert await life.prepare_with_an_agent(session, [], patch) == ["ready"]
    await the_ide_is_opened(session)
    session.store.files[session.store.pod_uid] = {**FILES, "workspace/later.md": "x"}
    await the_next_start_fails(session)

    with monkeypatch.context() as patch:
        the_pod(session, patch)
        await the_sweep_recovers(session)

    assert (await session.row())["status"] == "created"
    assert (len(session.workspaces.created), len(session.store.captures)) == (4, 1)
    assert session.store.files_in_the_pod() == FILES
    assert await life.told_in_the_chat(session) == [life.BACK + saved + life.LATER_WORK]


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["unknown", "replacement"])
async def test_no_clear_answer_about_the_pod_is_no_proof(db, monkeypatch, answer):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    row = await session.row()

    with monkeypatch.context() as patch:
        the_cluster_says(session, patch, answer)
        await the_sweep_recovers(session)
    assert await session.row() == row
    assert session.store.files_in_the_pod() == FILES
    assert await life.told_in_the_chat(session) == []

    await the_sweep_recovers(session)
    await assert_asleep(session)
    await assert_its_files_come_back(session, monkeypatch)
    assert await life.told_in_the_chat(session) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "then",
    [
        lambda s: (s.workspace_provisioner, "delete_workspace"),
        lambda s: (s.db, "clear_pinned_attach_abort_workspace_endpoint"),
        lambda s: (s.db, "get_thread"),
    ],
    ids=["before_the_pod_goes", "before_the_row_forgets_it", "after_it_was_told"],
)
async def test_a_restart_tells_the_loss_once(db, monkeypatch, then):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)

    async def the_process_dies(*_, **__):
        raise asyncio.CancelledError

    with monkeypatch.context() as patch:
        it_has_stopped(session, patch)
        with patch.context() as dying:
            dying.setattr(*then(session), the_process_dies)
            with pytest.raises(asyncio.CancelledError):
                await the_sweep_recovers(session)
        await the_sweep_recovers(session)

    assert len(session.workspaces.created) == 3
    assert await life.told_in_the_chat(session) == [FILES_LOST]


@pytest.mark.asyncio
@pytest.mark.parametrize("saved", [True, False], ids=["asleep", "not_saved_yet"])
async def test_no_loss_is_told_of_a_session_that_goes_to_sleep(db, monkeypatch, saved):
    """Another orchestrator began that after this one had asked for the IDE."""
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    pod = session.store.pod_uid
    await the_next_start_fails(session)
    session.store.capture_answers = [] if saved else [False]
    await the_sweep_recovers(session)
    row = await session.row()
    assert (row["runtime_retirement_token"] is None) == saved

    await db.tell_files_lost_with_the_pod(session.id, pod_uid=pod)

    assert await session.row() == row
    assert await life.told_in_the_chat(session) == []


async def an_agent_is_bound(session):
    await session.an_agent_starts(status="created")


async def it_was_open_already(session):
    await session.db.execute(
        "UPDATE threads SET status='active' WHERE id=$1::uuid", session.id
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("meanwhile", [an_agent_is_bound, it_was_open_already])
async def test_no_loss_is_told_while_the_pod_stays(db, monkeypatch, meanwhile):
    """The failed start was reported twice, and nothing is saved in this place."""
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    (work,) = await db.list_retryable_thread_attach_abort_successors(limit=25)
    await meanwhile(session)
    nothing_is_saved_here(session, monkeypatch)

    assert not await one_orchestrator(session).reconcile_attach_abort_successor(work)

    assert session.store.files_in_the_pod() == FILES
    assert await life.told_in_the_chat(session) == []


async def it_was_another_kind_of_access(session):
    await the_ide_is_opened(session)
    await session.db.execute(
        "UPDATE workspace_access_leases SET access_kind='ssh' WHERE owner_id=$1::uuid",
        session.id,
    )


async def the_restore_is_not_finished(session):
    await the_ide_is_opened(session)
    await session.db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{workspace_container,_snapshot_restore_required}','{\"version\": 1}') "
        "WHERE id=$1::uuid",
        session.id,
    )


async def it_is_an_officer(session):
    await the_ide_is_opened(session)
    await session.db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{config_override,officer}','{\"enabled\": true}') WHERE id=$1::uuid",
        session.id,
    )


async def nobody_opened_it(session):
    pass


async def only_the_pod_before_was_opened(session):
    await the_ide_is_opened(session, pod=str(uuid4()))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "but",
    [
        nobody_opened_it,
        only_the_pod_before_was_opened,
        it_was_another_kind_of_access,
        the_restore_is_not_finished,
        it_is_an_officer,
    ],
)
async def test_other_sessions_get_a_new_pod_as_before(db, monkeypatch, but):
    session = await a_session_between_two_starts(db, monkeypatch)
    await but(session)
    pod = session.workspaces.objects["pod"]

    await the_next_start_fails(session)
    await the_sweep_recovers(session)

    row = await session.row()
    assert (row["status"], row["runtime_retirement_token"]) == ("created", None)
    assert session.store.captures == []
    assert session.workspaces.objects.get("pod") is not pod


@pytest.mark.asyncio
async def test_a_late_lease_of_the_pod_before_changes_nothing(db, monkeypatch):
    session = await a_session_between_two_starts(db, monkeypatch)
    pod = session.store.pod_uid
    await the_next_start_fails(session)
    await the_sweep_recovers(session)
    await the_ide_is_opened(session, pod=pod)

    dependencies = await the_sweep_recovers(session)

    dependencies.provision_or_assign.assert_awaited_once()
    assert (await session.row())["status"] == "created"
    assert (len(session.workspaces.created), session.store.captures) == (3, [])


async def the_next_agent_has_come(session):
    await session.an_agent_starts(status="created")


async def its_sleep_waits_for_the_save(session):
    session.store.capture_answers = [False]
    await the_sweep_recovers(session)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "meanwhile", [the_next_agent_has_come, its_sleep_waits_for_the_save]
)
async def test_work_that_is_out_of_date_puts_nobody_to_sleep(
    db, monkeypatch, meanwhile
):
    """Another orchestrator had read the failed start before."""
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    (work,) = await db.list_retryable_thread_attach_abort_successors(limit=25)
    await meanwhile(session)
    row, saves = await session.row(), len(session.store.captures)

    dependencies = one_orchestrator(session)
    assert not await dependencies.reconcile_attach_abort_successor(work)

    names = ("status", "agent_id", "runtime_generation", "runtime_retirement_token")
    now = await session.row()
    assert [now[name] for name in names] == [row[name] for name in names]
    assert len(session.store.captures) == saves
    assert session.store.files_in_the_pod() == FILES


@pytest.mark.asyncio
async def test_a_session_on_a_volume_gets_a_new_pod_as_before(db, monkeypatch):
    session = await a_session_between_two_starts(db, monkeypatch, volume=True)
    await the_ide_is_opened(session)

    await the_next_start_fails(session)
    dependencies = await the_sweep_recovers(session)

    dependencies.provision_or_assign.assert_awaited_once()
    assert (await recovers.session(db, session.id))[1]["status"] == "ready"
    assert (len(session.workspaces.created), session.store.captures) == (3, [])


@pytest.mark.asyncio
@pytest.mark.parametrize("why", life.UNSAVED)
async def test_a_save_that_fails_keeps_the_pod_and_is_tried_again(db, monkeypatch, why):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)

    with monkeypatch.context() as patch:
        life.UNSAVED[why](session.store, patch)
        for _ in range(2):
            await the_sweep_recovers(session)
    assert session.store.files_in_the_pod() == FILES
    shown = await life.what_the_page_shows(session)
    assert shown["reason_code"] == "session_files_not_saved"

    detector = life.Detector(monkeypatch)
    await detector.sweeps()
    await detector.has_finished_what_it_began()
    await assert_asleep(session)
    first, second = session.store.captures
    assert first["terminal_generation"] == second["terminal_generation"]
    await assert_its_files_come_back(session, monkeypatch)


BROKEN_OFF = {
    "before_the_save": lambda s: (s.store, "capture_vm_snapshot"),
    "before_the_pod_goes": lambda s: (
        s.workspace_provisioner,
        "_delete_pinned_workspace_legacy",
    ),
    "before_it_is_asleep": lambda s: (s.db, "settle_pinned_thread_retirement"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("when", BROKEN_OFF)
async def test_another_orchestrator_goes_on_after_a_restart(db, monkeypatch, when):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)

    async def the_process_dies(*_, **__):
        raise asyncio.CancelledError

    with monkeypatch.context() as patch:
        patch.setattr(*BROKEN_OFF[when](session), the_process_dies)
        with pytest.raises(asyncio.CancelledError):
            await the_sweep_recovers(session)
    await the_sweep_recovers(session)
    detector = life.Detector(monkeypatch)
    await detector.sweeps()
    await detector.has_finished_what_it_began()

    await assert_asleep(session)
    await assert_its_files_come_back(session, monkeypatch)


@pytest.mark.asyncio
async def test_two_orchestrators_put_it_to_sleep_once(db, monkeypatch):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)

    await asyncio.gather(*(the_sweep_recovers(session) for _ in range(2)))

    await assert_asleep(session)
    assert len(session.store.captures) == 1
    assert 1 == await db.fetchval(
        "SELECT count(*) FROM thread_runtime_retirement_outcomes "
        "WHERE thread_id=$1::uuid",
        session.id,
    )
    await assert_its_files_come_back(session, monkeypatch)


@pytest.mark.asyncio
async def test_a_sleep_that_could_not_begin_leaves_the_pod(db, monkeypatch):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    (work,) = await db.list_retryable_thread_attach_abort_successors(limit=25)
    refuses = AsyncMock(side_effect=life.HTTPException(409, "Not now"))

    assert not await session_attach_recovery.reconcile_attach_abort_successor(
        work,
        dependencies=replace(one_orchestrator(session), end_thread_flow=refuses),
    )

    refuses.assert_awaited_once()
    assert (await session.row())["status"] == "created"
    assert session.store.files_in_the_pod() == FILES
    await the_sweep_recovers(session)
    await assert_asleep(session)


@pytest.mark.asyncio
async def test_a_sleep_with_an_agent_starts_the_count_again(db, monkeypatch):
    """That start had worked. Who wakes the Session does not wait, as after an End."""
    session = await a_session_between_two_starts(db, monkeypatch)
    assert (await db.recent_failed_thread_starts(session.id))["failed"] == 1
    await session.an_agent_starts()

    await life.it_falls_asleep(session)

    assert (await db.recent_failed_thread_starts(session.id))["failed"] == 0


@pytest.mark.asyncio
@life.END_OR_DELETE
async def test_end_and_delete_work_after_the_save(db, monkeypatch, permanent):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    saving, saved = asyncio.Event(), asyncio.Event()

    async def takes_long(_):
        saving.set()
        await saved.wait()
        return True

    session.store.capture_answers = [takes_long]
    recovery = asyncio.create_task(the_sweep_recovers(session))
    async with asyncio.timeout(10):
        await saving.wait()
    try:
        with pytest.raises(life.HTTPException) as refused:
            await life.the_person_ends_it(session, permanent=permanent)
    finally:
        saved.set()
    assert refused.value.status_code == 409
    await recovery
    await assert_asleep(session)

    # Once it sleeps, both work.
    await life.the_person_ends_it(session, permanent=permanent)
    if permanent:
        assert await session.row() is None
        assert not session.store.named and not session.store.archive
    else:
        assert (await session.row())["status"] == "ended"
        await life.resume(session)
        await life.assert_its_files_are_there(session, pods=3)


@pytest.mark.asyncio
async def test_a_delete_does_not_wait_for_a_save_that_failed(db, monkeypatch):
    session = await a_session_between_two_starts(db, monkeypatch)
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    session.store.capture_answers = [False]
    await the_sweep_recovers(session)
    assert session.store.files_in_the_pod() == FILES

    await life.the_person_ends_it(session, permanent=True)

    assert await session.row() is None
    assert len(session.store.captures) == 1


@pytest.mark.asyncio
async def test_a_message_that_waited_is_there_for_the_next_agent(db, monkeypatch):
    session = await a_session_between_two_starts(db, monkeypatch)
    message = str(uuid4())
    await db.persist_thread_input_delivery(
        delivery_id=message,
        thread_id=session.id,
        content="Please go on",
        source="person",
        role="user",
    )
    await the_ide_is_opened(session)
    await the_next_start_fails(session)
    await the_sweep_recovers(session)
    await assert_asleep(session)

    await assert_its_files_come_back(session, monkeypatch)
    agent = session.agents[-1]
    async with db.acquire() as conn, conn.transaction():
        (waiting,) = await messages.claim_pending_input_deliveries(
            conn,
            thread_id=session.id,
            agent_id=agent["agent"],
            pod_uid=agent["pod_uid"],
            runtime_generation=agent["generation"],
            runtime_attach_token=agent["attach_token"],
        )
    assert (str(waiting["delivery_id"]), waiting["content"]) == (
        message,
        "Please go on",
    )


@pytest.mark.asyncio
async def test_an_open_ide_does_not_shorten_the_pauses(db, monkeypatch):
    """The page asks again at once and every minute, and the IDE is opened on each new
    Pod: every failed start puts the Session to sleep, and it is woken again."""
    session = await a_session_between_two_starts(db, monkeypatch)
    page = pauses.Failing(session, monkeypatch, STOPPED)
    now, started = 0, []
    await session.an_agent_starts(status="created")
    started.append(now)
    while len(started) < 11:
        await the_ide_is_opened(session)
        session.store.files[session.store.pod_uid] = dict(FILES)
        await pauses.time_passes(db, pauses.A_START_TAKES)
        now += pauses.A_START_TAKES
        await session.the_start_fails(STOPPED)
        await the_sweep_recovers(session)
        await assert_asleep(session)
        while True:
            with monkeypatch.context() as patch:
                answer, prepares = await page.the_page_prepares(patch)
            if prepares:
                break
            assert answer == "failed" and now < 50_000
            await pauses.time_passes(db, pauses.SWEEP)
            now += pauses.SWEEP
        with monkeypatch.context() as patch:
            assert await life.prepare_with_an_agent(session, [], patch) == ["ready"]
        assert session.store.files_in_the_pod() == FILES
        await session.an_agent_starts(status=(await session.row())["status"])
        started.append(now)

    waited = [
        later - earlier - pauses.A_START_TAKES
        for earlier, later in zip(started, started[1:])
    ]
    first_hour = sum(at < 3600 for at in started)
    print("waited", waited, "agents in the first hour", first_hour)
    # One start had failed before the first of these.
    assert waited[:4] == [0, 120, 300, 900]
    assert min(waited[3:]) >= 300 and first_hour <= 7
