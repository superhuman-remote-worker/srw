"""The clean-up waits until the snapshot of an ending Session is taken.

End of a stateless Session without a volume stops the Session's processes,
reads its home folder out of the Pod, records the snapshot and then deletes the
Pod. The background clean-up works on the same Pod: it must not delete it in
between, whether the End is still reading, failed to read or died. Whoever
finishes such an End needs the Pod. A Delete needs no snapshot, and gets past
an End whose Pod was deleted without one.

Only the SSH-bearing stages, the snapshot store and the cluster objects are
fakes; the End protocol, the clean-up and the reaper run their production code
against the real schema.
"""

import asyncio
import json
import logging
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from botocore.exceptions import ClientError

from orchestrator.database.session_end_snapshot_hold import (
    session_end_cleanup_hold_sql,
)
from orchestrator.services import account_retirement
from orchestrator.services import stale_agent_detector as detector
from orchestrator.services.snapshot_service import SnapshotService
from orchestrator.services.thread_retirement import (
    ThreadRetirementOperations,
    end_thread_flow,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_protocol_real_postgres as sessions
from tests.test_stale_agent_detector import _detector_dependencies, _mock_db

actor = end_resume.actor
database = end_resume.database
postgres_url = end_resume.postgres_url

NO_SNAPSHOT = "Required emptyDir snapshot was not durably captured"
NOT_LOOKED_UP = "Required emptyDir snapshot could not be looked up in the store"
NOTHING_DONE = {"settled": 0, "superseded": 0, "retryable": 0}
DONE = {"settled": 1, "superseded": 0, "retryable": 0}
LEFT_FOR_LATER = {"settled": 0, "superseded": 0, "retryable": 1}


async def clean_up(case):
    return await case.provisioner.reconcile_pending_workspace_cleanup_intents()


class Store:
    """The S3 client that the clean-up's one question goes to."""

    def __init__(self):
        self.keys = set()
        self.error = None
        self.asked = []

    def head_object(self, *, Bucket, Key):
        self.asked.append(Key)
        if self.error is not None:
            raise self.error
        if Key not in self.keys:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {}


def with_the_store_of_its_pod(case):
    """End looks where the Pod's snapshot is stored, as in production; the
    clean-up asks that store too."""
    case.dependencies = replace(case.dependencies, snapshot_service=case.snapshots)
    case.store = Store()
    case.service = SnapshotService()
    case.service._available = True
    case.service._store_settings = {"endpoint": "http://store"}
    case.service._bucket = "snapshots"
    case.service._s3_check = case.store
    case.snapshots.terminal_snapshot_is_stored = (
        case.service.terminal_snapshot_is_stored
    )


async def end_without_a_snapshot(database, actor, monkeypatch):
    """A Session without a volume whose End stopped its processes and then
    could not read its home folder; the Pod is still there."""
    case = await sessions.idle_session(database, actor, monkeypatch)
    with_the_store_of_its_pod(case)
    case.snapshots.capture_vm_snapshot = AsyncMock(return_value=False)
    await sessions.end_refused(database, case)
    assert case.snapshots.capture_vm_snapshot.await_count == 1
    marker = await sessions.marker(database, case)
    assert marker["residents_retired"] is True and marker["remote_retired"] is True
    assert marker["permanent"] is False
    assert "pod" in case.cluster.objects
    return case


async def end_that_stops_before_the_release(
    database, actor, monkeypatch, *, volume, permanent
):
    """An End (a Delete: ``permanent``) that died after it stopped the
    Session's processes and before it touched the Pod."""
    case = await sessions.idle_session(database, actor, monkeypatch, pvc_enabled=volume)
    with_the_store_of_its_pod(case)

    async def died(*args, **kwargs):
        raise asyncio.CancelledError()

    with monkeypatch.context() as patch:
        patch.setattr(case.provisioner, "release_workspace", died)
        with pytest.raises(asyncio.CancelledError):
            await end_thread_flow(
                case.thread_id,
                await database.get_thread(case.thread_id),
                permanent=permanent,
                force=False,
                dependencies=case.dependencies,
            )
    marker = await sessions.marker(database, case)
    assert marker["residents_retired"] is True and marker["remote_retired"] is True
    assert "pod" in case.cluster.objects
    return case


async def open_intent(database, case):
    return await database.fetchrow(
        "SELECT * FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid AND settled_at IS NULL",
        case.thread_id,
    )


async def lose_the_home_folder(database, case):
    """What the clean-up did before it waited: it deleted the Pod of an End
    that had no snapshot yet. Sessions in this state exist."""
    intent = await open_intent(database, case)
    outcome = await case.provisioner.reconcile_workspace_cleanup_intent(
        WorkspaceOwner.session(case.thread_id),
        expected_runtime_incarnation=str(intent["runtime_incarnation"]),
        intent_generation=int(intent["intent_generation"]),
    )
    assert outcome.settled
    assert "pod" not in case.cluster.objects
    state = await sessions.current(database, case)
    assert state["_stateless_workspace_retirement_pending"] is True
    assert state["workspace_container"]["status"] == "deleted"


def account_deletion(database, case):
    async def end_flow(thread_id, thread, **kwargs):
        return await end_thread_flow(
            thread_id, thread, dependencies=case.dependencies, **kwargs
        )

    return account_retirement.RetirementDependencies(
        store=database,
        forge=None,
        end_thread_flow=end_flow,
        cancel_job=AsyncMock(),
        prepare_cloud_revoke=AsyncMock(),
        project_dependencies=lambda: None,
    )


async def remove(database, case, actor, way):
    """Delete the Session, or the account it belongs to."""
    sessions.with_deletable_snapshots(case)
    if way == "delete":
        assert await sessions.delete(database, case) == {"status": "deleted"}
        return
    await account_retirement._delete_sessions(
        {"user_id": str(actor["id"])}, account_deletion(database, case)
    )


async def assert_nothing_is_left(database, case):
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}
    assert await open_intent(database, case) is None
    delete_snapshot = case.dependencies.snapshot_service.delete_snapshot
    assert delete_snapshot.await_count == 1


def reaper(database, case):
    return SimpleNamespace(
        store=database,
        thread_retirement_operations=lambda: ThreadRetirementOperations(
            case.dependencies
        ),
    )


async def reap(database, case):
    (candidate,) = await database.list_retryable_stateless_end_settlements()
    return await detector.retry_stateless_end_settlement(
        candidate, dependencies=reaper(database, case)
    )


async def assert_ended_with_its_snapshot(database, case):
    state = await sessions.current(database, case)
    assert "_stateless_workspace_retirement_pending" not in state
    settled = state["_stateless_workspace_retirement_settled"]
    assert settled["snapshot_restore_required"] is True
    assert settled["permanent"] is False
    assert state["workspace_container"]["_snapshot_restore_required"] is True
    assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
async def test_the_cleanup_leaves_the_pod_while_the_end_reads_the_home_folder(
    database, actor, monkeypatch
):
    case = await sessions.idle_session(database, actor, monkeypatch)
    seen = []

    async def capture(*args, **kwargs):
        # The list leaves the Session out; a clean-up that listed it a moment
        # earlier asks again before it touches the Pod.
        intent = await open_intent(database, case)
        seen.append(await clean_up(case))
        late = await case.provisioner.reconcile_workspace_cleanup_intent(
            WorkspaceOwner.session(case.thread_id),
            expected_runtime_incarnation=str(intent["runtime_incarnation"]),
            intent_generation=int(intent["intent_generation"]),
            respect_end_snapshot_hold=True,
        )
        seen.append(late.settled)
        return "pod" in case.cluster.objects

    case.snapshots.capture_vm_snapshot = AsyncMock(side_effect=capture)

    assert await end_resume.end(case, database) == {"status": "ended"}

    assert seen == [NOTHING_DONE, False]
    assert case.snapshots.capture_vm_snapshot.await_count == 1
    await assert_ended_with_its_snapshot(database, case)


@pytest.mark.asyncio
@pytest.mark.parametrize("finisher", ("person", "reaper"))
async def test_the_pod_stays_after_a_failed_capture_until_an_end_reads_it(
    database, actor, monkeypatch, finisher
):
    case = await end_without_a_snapshot(database, actor, monkeypatch)

    assert await clean_up(case) == NOTHING_DONE
    assert "pod" in case.cluster.objects

    # A retry that fails as well does not give the Pod up either.
    assert await reap(database, case) is False
    assert await clean_up(case) == NOTHING_DONE
    assert "pod" in case.cluster.objects

    case.snapshots.capture_vm_snapshot = AsyncMock(return_value=True)
    if finisher == "person":
        assert await end_resume.end(case, database) == {"status": "ended"}
    else:
        assert await reap(database, case) is True
    await assert_ended_with_its_snapshot(database, case)
    await initial.resume_case(database, case, actor)
    await end_resume.ensure_passes(case, database)
    assert case.suspension._extract_snapshot.await_count == 1


STOPPED = {"residents_retired": True, "remote_retired": True, "permanent": False}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("marker", "backing", "recorded", "proven", "held"),
    (
        ({}, "k8s-pod:ns:1", None, False, True),
        ({}, "k8s-pod:ns:1", False, False, True),
        ({}, "k8s-pod:ns:1", "true", False, True),
        ({}, "k8s-pod:ns:1", True, False, False),
        # An idle release writes its intent only after it verified the snapshot.
        ({}, "k8s-pod:ns:1", None, True, False),
        ({}, "k8s-pvc:ns:1", None, False, False),
        ({"permanent": True}, "k8s-pod:ns:1", None, False, False),
        # A backing nobody can read counts as one that needs a snapshot.
        ({}, None, None, False, True),
        ({}, 7, None, False, True),
        ({}, "k8s-pod:", None, False, True),
        ({}, "elsewhere:k8s-pvc:1", None, False, True),
        ({"permanent": "true"}, None, None, False, True),
        # Before both stages nothing else counts.
        ({"remote_retired": False}, "k8s-pvc:ns:1", True, True, True),
        ({"residents_retired": None, "permanent": True}, None, True, True, True),
    ),
)
async def test_what_an_end_needs_before_the_cleanup_may_have_the_pod(
    database, marker, backing, recorded, proven, held
):
    runtime = str(uuid4())
    metadata = {
        "_stateless_workspace_retirement_pending": True,
        "_stateless_claim_retirement": {
            **STOPPED,
            "runtime_incarnation": runtime,
            **marker,
        },
        "_workspace_binding": {"backing_id": backing},
        "workspace_container": {"_snapshot_restore_required": recorded},
    }

    async def ask(metadata, intent_runtime=runtime):
        return await database.fetchval(
            "WITH threads AS (SELECT $1::uuid AS id, 'stateless' AS execution_lane,"
            " $2::jsonb AS metadata), intent AS (SELECT 'thread' AS owner_kind,"
            " 'workspace_container' AS scope, NULL::timestamptz AS settled_at,"
            " $1::uuid AS owner_id, $3::uuid AS runtime_incarnation,"
            " $4::boolean AS snapshot_restore_required) "
            f"SELECT {session_end_cleanup_hold_sql('intent')} FROM intent",
            uuid4(),
            json.dumps(metadata),
            intent_runtime,
            proven,
        )

    assert await ask(metadata) is held
    # Another Pod's intent, and a Session that is not ending, are not held.
    assert await ask(metadata, str(uuid4())) is False
    metadata.pop("_stateless_workspace_retirement_pending")
    assert await ask(metadata) is False


@pytest.mark.asyncio
async def test_the_cleanup_finishes_after_the_snapshot_is_recorded(
    database, actor, monkeypatch
):
    case = await sessions.idle_session(database, actor, monkeypatch)
    record = type(database).mark_stateless_thread_snapshot_restore_required

    async def recorded_and_died(store, *args, **kwargs):
        assert await record(store, *args, **kwargs)
        raise asyncio.CancelledError()

    with monkeypatch.context() as patch:
        patch.setattr(
            type(database),
            "mark_stateless_thread_snapshot_restore_required",
            recorded_and_died,
        )
        with pytest.raises(asyncio.CancelledError):
            await end_resume.end(case, database)
    assert "pod" in case.cluster.objects

    assert await clean_up(case) == DONE

    assert "pod" not in case.cluster.objects
    assert await end_resume.end(case, database) == {"status": "ended"}
    assert case.snapshots.capture_vm_snapshot.await_count == 1
    await assert_ended_with_its_snapshot(database, case)


@pytest.mark.asyncio
async def test_a_restart_between_the_capture_and_its_record_keeps_the_pod(
    database, actor, monkeypatch
):
    case = await sessions.idle_session(database, actor, monkeypatch)

    async def died(*args, **kwargs):
        raise asyncio.CancelledError()

    with monkeypatch.context() as patch:
        patch.setattr(
            type(database), "mark_stateless_thread_snapshot_restore_required", died
        )
        with pytest.raises(asyncio.CancelledError):
            await end_resume.end(case, database)

    assert await clean_up(case) == NOTHING_DONE
    assert "pod" in case.cluster.objects

    # The store has this End's snapshot: it is recorded, not taken again.
    case.snapshots.reconcile_terminal_snapshot_generation = AsyncMock(
        return_value=(True, "available")
    )
    assert await reap(database, case) is True
    assert case.snapshots.capture_vm_snapshot.await_count == 1
    await assert_ended_with_its_snapshot(database, case)


@pytest.mark.asyncio
async def test_the_cleanup_finishes_the_end_of_a_session_on_a_volume(
    database, actor, monkeypatch
):
    case = await end_that_stops_before_the_release(
        database, actor, monkeypatch, volume=True, permanent=False
    )

    assert await clean_up(case) == DONE

    assert "pod" not in case.cluster.objects and "pvc" in case.cluster.objects
    assert await end_resume.end(case, database) == {"status": "ended"}
    assert case.snapshots.capture_vm_snapshot.await_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", (False, True))
async def test_the_cleanup_finishes_a_delete_without_a_snapshot(
    database, actor, monkeypatch, volume
):
    case = await end_that_stops_before_the_release(
        database, actor, monkeypatch, volume=volume, permanent=True
    )

    assert await clean_up(case) == DONE

    assert case.cluster.objects == {}
    sessions.with_deletable_snapshots(case)
    assert await sessions.delete(database, case) == {"status": "deleted"}
    assert case.snapshots.capture_vm_snapshot.await_count == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("delete", "account"))
@pytest.mark.parametrize("volume", (False, True))
async def test_a_session_whose_pod_went_without_a_snapshot_can_be_deleted(
    database, actor, monkeypatch, way, volume
):
    if volume:
        case = await end_that_stops_before_the_release(
            database, actor, monkeypatch, volume=True, permanent=False
        )
    else:
        case = await end_without_a_snapshot(database, actor, monkeypatch)
    await lose_the_home_folder(database, case)
    assert ("pvc" in case.cluster.objects) is volume

    await remove(database, case, actor, way)

    await assert_nothing_is_left(database, case)


@pytest.mark.asyncio
async def test_nobody_says_that_the_files_of_a_lost_home_folder_are_safe(
    database, actor, monkeypatch
):
    case = await end_without_a_snapshot(database, actor, monkeypatch)
    await lose_the_home_folder(database, case)
    case.snapshots.capture_vm_snapshot = AsyncMock(return_value=True)
    before = await sessions.rows(database, case)

    assert await sessions.end_refused(database, case) == NO_SNAPSHOT
    with pytest.raises(sessions.HTTPException) as refused:
        await initial.resume_case(database, case, actor)
    assert (refused.value.status_code, refused.value.detail) == (503, NO_SNAPSHOT)
    assert await reap(database, case) is False

    assert await sessions.rows(database, case) == before
    assert case.snapshots.capture_vm_snapshot.await_count == 0


@pytest.mark.asyncio
async def test_the_reaper_finishes_a_delete_that_stopped_after_it_took_the_lost_end(
    database, actor, monkeypatch
):
    case = await end_without_a_snapshot(database, actor, monkeypatch)
    await lose_the_home_folder(database, case)
    sessions.with_deletable_snapshots(case)

    async def died(*args, **kwargs):
        raise asyncio.CancelledError()

    with monkeypatch.context() as patch:
        patch.setattr(case.provisioner, "prepare_workspace_cleanup_intent", died)
        with pytest.raises(asyncio.CancelledError):
            await sessions.delete(database, case)
    settled = (await sessions.current(database, case))[
        "_stateless_workspace_retirement_settled"
    ]
    # The record of the End says what is true: there is no snapshot.
    assert settled["permanent"] is True
    assert settled["snapshot_restore_required"] is False

    assert await reap(database, case) is True
    await assert_nothing_is_left(database, case)


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ("delete", "account"))
async def test_a_session_whose_snapshot_keeps_failing_can_be_deleted(
    database, actor, monkeypatch, way
):
    case = await end_without_a_snapshot(database, actor, monkeypatch)

    await remove(database, case, actor, way)

    assert case.snapshots.capture_vm_snapshot.await_count == 1
    await assert_nothing_is_left(database, case)


@pytest.mark.asyncio
async def test_a_delete_waits_for_a_cleanup_that_works_on_the_pod(
    database, actor, monkeypatch
):
    case = await end_that_stops_before_the_release(
        database, actor, monkeypatch, volume=True, permanent=False
    )
    before = await sessions.rows(database, case)
    sessions.with_deletable_snapshots(case)

    async with database.workspace_runtime_mutation_lock(
        case.thread_id, owner_kind="thread", scope="workspace_container"
    ) as working:
        assert working
        assert await sessions.end_refused(
            database, case, permanent=True, status=409
        ) == ("A different stateless retirement intent is still pending")

    assert await sessions.rows(database, case) == before
    assert await sessions.delete(database, case) == {"status": "deleted"}
    await assert_nothing_is_left(database, case)


class Sweeps(asyncio.Event):
    """The detector's shutdown event: it lets ``sweeps`` full scans pass, each
    at once, and gives other tasks ``pause`` seconds in between."""

    def __init__(self, *, pause):
        super().__init__()
        self.pause = pause

    async def wait(self):
        if self.is_set():
            return True
        await asyncio.sleep(self.pause)
        raise asyncio.TimeoutError()


async def run_the_detector(database, case, monkeypatch, *, sweeps, pause, limit=0.3):
    shutdown = Sweeps(pause=pause)
    store = _mock_db(shutdown)
    done = 0

    async def mark_stale(**_):
        nonlocal done
        done += 1
        if done == sweeps:
            shutdown.set()
        return []

    store.mark_stale_agents_offline = mark_stale
    store.list_retryable_stateless_end_settlements = (
        database.list_retryable_stateless_end_settlements
    )
    store.get_thread = database.get_thread
    # The step that goes on with accepted Deletes reads the database itself.
    store.acquire = database.acquire
    monkeypatch.setattr(detector, "_offline_retirement_backoff", {})
    monkeypatch.setattr(detector, "STATELESS_END_SETTLEMENT_SWEEP_SECONDS", limit)
    monkeypatch.setattr(detector, "PINNED_RETIREMENT_POLL_SECONDS", 60.0)
    await asyncio.wait_for(
        detector.stale_agent_detector(
            shutdown,
            dependencies=_detector_dependencies(
                store,
                thread_retirement_operations=lambda: ThreadRetirementOperations(
                    case.dependencies
                ),
            ),
        ),
        timeout=60,
    )


@pytest.mark.asyncio
async def test_the_reaper_gives_a_capture_longer_than_its_sweep(
    database, actor, monkeypatch
):
    case = await end_without_a_snapshot(database, actor, monkeypatch)

    async def large_home(*args, **kwargs):
        await asyncio.sleep(1)
        return "pod" in case.cluster.objects

    case.snapshots.capture_vm_snapshot = AsyncMock(side_effect=large_home)

    await run_the_detector(database, case, monkeypatch, sweeps=4, pause=1)

    assert case.snapshots.capture_vm_snapshot.await_count == 1
    await assert_ended_with_its_snapshot(database, case)


@pytest.mark.asyncio
async def test_a_capture_that_keeps_failing_is_reported_and_not_repeated_at_once(
    database, actor, monkeypatch, caplog
):
    case = await end_without_a_snapshot(database, actor, monkeypatch)
    case.snapshots.capture_vm_snapshot.reset_mock()

    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        await run_the_detector(database, case, monkeypatch, sweeps=4, pause=1)

    assert case.snapshots.capture_vm_snapshot.await_count == 1
    (warning,) = [
        record.getMessage()
        for record in caplog.records
        if record.name == detector.__name__ and record.levelno >= logging.WARNING
    ]
    assert "no snapshot of its home folder" in warning
    assert "Next attempt in 300s" in warning
    assert "pod" in case.cluster.objects


@pytest.mark.asyncio
async def test_an_end_without_a_snapshot_does_not_keep_another_waiting(monkeypatch):
    """No database: the first of two Ends fails, the second reads for good."""
    ends = [
        {
            "id": str(uuid4()),
            "ended_at": datetime.now(timezone.utc),
            "runtime_generation": str(uuid4()),
            "needs_snapshot": True,
        }
        for _ in range(2)
    ]
    shutdown = Sweeps(pause=0)
    store = _mock_db(shutdown)
    store.mark_stale_agents_offline = AsyncMock(return_value=[])
    store.list_retryable_stateless_end_settlements = AsyncMock(return_value=ends)
    tried = []
    reading = asyncio.Event()
    stopped = asyncio.Event()

    async def finish(candidate, *, dependencies):
        tried.append(candidate["id"])
        if candidate is ends[0]:
            return False
        try:
            reading.set()
            await asyncio.Event().wait()
        finally:
            stopped.set()

    monkeypatch.setattr(detector, "_offline_retirement_backoff", {})
    monkeypatch.setattr(detector, "_finish_stateless_end", finish)
    task = asyncio.create_task(
        detector.stale_agent_detector(
            shutdown, dependencies=_detector_dependencies(store)
        )
    )
    try:
        await asyncio.wait_for(reading.wait(), timeout=5)
        # The detector goes on while the home folder is read, and does not
        # leave the reading behind when it stops.
        scans = store.gc_offline_agents.await_count
        await asyncio.sleep(0.2)
        assert store.gc_offline_agents.await_count > scans
        assert tried == [ends[0]["id"], ends[1]["id"]]
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    assert task.cancelled() and stopped.is_set()
