"""Who finishes the End of a Session without a volume, and when nobody can.

The Pod of such an End is kept for its snapshot
(``test_session_end_snapshot_hold_real_postgres``) until it has stopped: from
then on its home folder is gone, and keeping it saves nothing. The background
End takes up every End that has begun to stop the Session's processes and did
not finish, gives a large home folder more time on each attempt, and says once
which Sessions have lost their files.

Only the SSH-bearing stages, the snapshot store and the cluster objects are
fakes; the End protocol, the clean-up and the detector run their production
code against the real schema.
"""

import asyncio
import logging
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.services import snapshot_service as snapshots
from orchestrator.services import stale_agent_detector as detector
from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services import thread_retirement
from orchestrator.services.container_provisioner import ContainerProvisioner
from orchestrator.services.thread_retirement import end_thread_flow
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from tests import test_session_end_snapshot_hold_real_postgres as hold
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_protocol_real_postgres as sessions
from tests import test_stateless_idle_release_real_postgres as releases
from tests.test_stale_agent_detector import _detector_dependencies

actor = end_resume.actor
database = end_resume.database
postgres_url = end_resume.postgres_url


@pytest.fixture(autouse=True)
def _a_new_process(monkeypatch):
    monkeypatch.setattr(detector, "_offline_retirement_backoff", {})
    monkeypatch.setattr(detector, "_stateless_ends_without_files", set(), raising=False)


class _Container(dict):
    """A container of the fake Pod: read as the Kubernetes client gives it, and
    still a mapping for the fake cluster's own delete."""

    __getattr__ = dict.get


def pod_stops(case, phase="Failed"):
    releases.pod_died(case, "terminal")
    pod = releases._pod(case)
    pod.spec.containers = [_Container(vars(item)) for item in pod.spec.containers]
    pod.status.phase = phase


async def refused_as_lost(database, case, actor):
    """End and Resume say what they said before; neither saves anything."""
    assert await sessions.end_refused(database, case) == hold.NO_SNAPSHOT
    with pytest.raises(sessions.HTTPException) as refused:
        await initial.resume_case(database, case, actor)
    assert (refused.value.status_code, refused.value.detail) == (503, hold.NO_SNAPSHOT)


def warnings(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == detector.__name__ and record.levelno >= logging.WARNING
    ]


# --- The hold ends with its Pod ----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ("Failed", "Succeeded"))
async def test_the_cleanup_takes_a_pod_that_has_stopped(
    database, actor, monkeypatch, phase
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    pod_stops(case, phase)

    assert await hold.clean_up(case) == hold.DONE

    assert "pod" not in case.cluster.objects
    case.snapshots.capture_vm_snapshot = AsyncMock(return_value=True)
    await refused_as_lost(database, case, actor)
    assert case.snapshots.capture_vm_snapshot.await_count == 0
    await hold.remove(database, case, actor, "delete")
    await hold.assert_nothing_is_left(database, case)


def _no_answer(case, monkeypatch):
    def unreachable(**_):
        raise ConnectionError("the cluster does not answer")

    monkeypatch.setattr(case.cluster, "read_namespaced_pod", unreachable)


def _lost_node(case, _monkeypatch):
    # PodGC marks the Pod of a node that is gone; no kubelet said that its
    # containers stopped.
    pod = releases._pod(case)
    pod.status.phase = "Failed"
    pod.status.conditions = [
        SimpleNamespace(
            type="DisruptionTarget", status="True", reason="DeletionByPodGC"
        )
    ]


def _phase_not_reported(case, _monkeypatch):
    pod_stops(case, "Running")


def _unknown(case, _monkeypatch):
    releases._pod(case).status.phase = "Unknown"


def _died(how):
    def die(case, _monkeypatch):
        releases.pod_died(case, how)

    return die


def _another_pod_stopped(case, _monkeypatch):
    pod_stops(case)
    releases.pod_died(case, "other_uid")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "seen",
    (
        _no_answer,
        _lost_node,
        _phase_not_reported,
        _unknown,
        _another_pod_stopped,
        _died("terminating"),
        _died("not_ready"),
        _died("absent"),
    ),
)
async def test_the_cleanup_leaves_a_pod_it_has_not_seen_stop(
    database, actor, monkeypatch, seen
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    intent = await hold.open_intent(database, case)
    seen(case, monkeypatch)
    left = dict(case.cluster.objects)

    assert await hold.clean_up(case) == hold.NOTHING_DONE
    late = await case.provisioner.reconcile_workspace_cleanup_intent(
        WorkspaceOwner.session(case.thread_id),
        expected_runtime_incarnation=str(intent["runtime_incarnation"]),
        intent_generation=int(intent["intent_generation"]),
        respect_job_end_hold=True,
    )

    assert not late.settled
    assert case.cluster.objects == left
    assert case.cluster.pod_deletes == 0
    assert (await hold.open_intent(database, case))["settled_at"] is None


@pytest.mark.asyncio
async def test_a_session_whose_pod_vanished_can_be_deleted(
    database, actor, monkeypatch
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    releases.pod_died(case, "absent")

    assert await sessions.end_refused(database, case) == hold.NO_SNAPSHOT
    with pytest.raises(sessions.HTTPException) as refused:
        await initial.resume_case(database, case, actor)
    # Nobody has settled the clean-up of this Pod: Resume waits for it.
    assert refused.value.status_code == 409

    await hold.remove(database, case, actor, "delete")
    await hold.assert_nothing_is_left(database, case)


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", (False, True))
async def test_a_pod_that_stops_between_the_stages_of_an_end(
    database, actor, monkeypatch, volume
):
    case = await end_that_died_between_its_stages(
        database, actor, monkeypatch, volume=volume
    )
    assert await hold.clean_up(case) == hold.NOTHING_DONE
    pod_stops(case)

    assert await hold.clean_up(case) == hold.DONE

    assert "pod" not in case.cluster.objects
    assert ("pvc" in case.cluster.objects) is volume
    if volume:
        assert await end_resume.end(case, database) == {"status": "ended"}
    else:
        await refused_as_lost(database, case, actor)
    assert case.snapshots.capture_vm_snapshot.await_count == 0
    await hold.remove(database, case, actor, "delete")
    await hold.assert_nothing_is_left(database, case)


@pytest.mark.asyncio
async def test_many_held_ends_do_not_hide_the_one_whose_pod_has_stopped(monkeypatch):
    """No database: every pass looks at the next page of held Ends."""
    held = [
        {
            "owner_id": str(uuid4()),
            "owner_kind": "thread",
            "scope": "workspace_container",
            "runtime_incarnation": str(uuid4()),
            "intent_generation": generation,
        }
        for generation in (3, 5, 8)
    ]
    stopped = held[2]

    class Store:
        async def list_pending_managed_repository_workspace_cleanup_intents(self, **_):
            return []

        async def list_session_end_held_workspace_cleanup_intents(
            self, *, limit, after_generation
        ):
            return [row for row in held if row["intent_generation"] > after_generation][
                :limit
            ]

    provisioner = ContainerProvisioner()
    provisioner._db = Store()
    provisioner._k8s_available = True
    provisioner._workspace_cleanup_reconciliation_enabled = False
    provisioner.reconcile_pending_workspace_creation_reservations = AsyncMock()

    async def has_stopped(owner, runtime):
        return owner.id == stopped["owner_id"]

    monkeypatch.setattr(provisioner, "_workspace_pod_has_stopped", has_stopped)
    provisioner.reconcile_workspace_cleanup_intent = AsyncMock(
        return_value=SimpleNamespace(state="settled")
    )

    first = await provisioner.reconcile_pending_workspace_cleanup_intents(limit=2)
    second = await provisioner.reconcile_pending_workspace_cleanup_intents(limit=2)
    third = await provisioner.reconcile_pending_workspace_cleanup_intents(limit=2)

    assert (first, second, third) == (hold.NOTHING_DONE, hold.DONE, hold.NOTHING_DONE)
    (call,) = provisioner.reconcile_workspace_cleanup_intent.await_args_list
    assert call.args[0].id == stopped["owner_id"]
    assert call.kwargs["respect_job_end_hold"] is True


# --- What is said about a Session whose files are gone -----------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ("cleaned_up", "stopped", "vanished"))
async def test_a_session_that_lost_its_files_is_named_once(
    database, actor, monkeypatch, caplog, how
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    if how == "cleaned_up":
        await hold.lose_the_home_folder(database, case)
    elif how == "stopped":
        pod_stops(case)
    else:
        releases.pod_died(case, "absent")
    case.snapshots.capture_vm_snapshot = AsyncMock(return_value=True)

    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        for _ in range(2):
            # The second detector is the same process after it lost its lease.
            await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)

    assert warnings(caplog) == [
        f"The files of thread {case.thread_id} are lost: its workspace is gone, "
        "and there is no snapshot of its home folder. The Session can only be "
        "deleted"
    ]
    assert case.snapshots.capture_vm_snapshot.await_count == 0
    assert detector._offline_retirement_backoff == {}


@pytest.mark.asyncio
async def test_the_detector_waits_for_an_end_that_is_still_running(
    database, actor, monkeypatch, caplog
):
    case = await sessions.idle_session(database, actor, monkeypatch)
    reading, go_on = asyncio.Event(), asyncio.Event()

    async def large_home(*args, **kwargs):
        reading.set()
        await go_on.wait()
        return True

    case.snapshots.capture_vm_snapshot = AsyncMock(side_effect=large_home)
    monkeypatch.setattr(
        thread_retirement, "SESSION_END_WORKSPACE_HANDOFF_TIMEOUT_S", 0.3
    )
    ending = asyncio.create_task(end_resume.end(case, database))
    await asyncio.wait_for(reading.wait(), 10)

    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)

    # The person's End works on it: that is no failure, and costs no attempt.
    assert warnings(caplog) == []
    assert detector._offline_retirement_backoff == {}
    go_on.set()
    assert await asyncio.wait_for(ending, 10) == {"status": "ended"}
    assert case.snapshots.capture_vm_snapshot.await_count == 1
    await hold.assert_ended_with_its_snapshot(database, case)


# --- Which Ends are taken up -------------------------------------------------


async def end_that_died_between_its_stages(
    database, actor, monkeypatch, *, volume=False, permanent=False
):
    """The orchestrator stopped after the Session's residents were retired and
    before its shell was."""
    case = await sessions.idle_session(database, actor, monkeypatch, pvc_enabled=volume)

    async def died(*args, **kwargs):
        raise asyncio.CancelledError()

    with monkeypatch.context() as patch:
        patch.setattr(protocol, "retire_stateless_session_shell", died)
        with pytest.raises(asyncio.CancelledError):
            await end_thread_flow(
                case.thread_id,
                await database.get_thread(case.thread_id),
                permanent=permanent,
                force=False,
                dependencies=case.dependencies,
            )
    marker = await sessions.marker(database, case)
    assert (marker["residents_retired"], marker["remote_retired"]) == (True, False)
    assert "pod" in case.cluster.objects
    residents = AsyncMock(side_effect=AssertionError("residents retired twice"))
    monkeypatch.setattr(protocol, "retire_stateless_workspace_residents", residents)
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("volume", "permanent"), ((False, False), (True, False), (False, True))
)
async def test_an_end_that_died_between_its_stages_is_finished(
    database, actor, monkeypatch, caplog, volume, permanent
):
    case = await end_that_died_between_its_stages(
        database, actor, monkeypatch, volume=volume, permanent=permanent
    )
    if permanent:
        sessions.with_deletable_snapshots(case)
    assert await hold.clean_up(case) == hold.NOTHING_DONE

    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)

    assert warnings(caplog) == []
    if permanent:
        await hold.assert_nothing_is_left(database, case)
    elif volume:
        state = await sessions.current(database, case)
        assert "_stateless_workspace_retirement_pending" not in state
        assert "pod" not in case.cluster.objects and "pvc" in case.cluster.objects
        assert case.snapshots.capture_vm_snapshot.await_count == 0
    else:
        await hold.assert_ended_with_its_snapshot(database, case)
        assert case.snapshots.capture_vm_snapshot.await_count == 1


@pytest.mark.asyncio
async def test_an_end_whose_shell_does_not_stop_is_not_said_to_miss_a_snapshot(
    database, actor, monkeypatch, caplog
):
    case = await end_that_died_between_its_stages(
        database, actor, monkeypatch, volume=True
    )
    sessions.with_a_shell_that_does_not_answer(monkeypatch, times=5)

    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)

    assert warnings(caplog) == [
        f"The End of thread {case.thread_id} is not finished; its workspace is "
        "kept until it is. Next attempt in 300s"
    ]


# --- How long an attempt may take --------------------------------------------


def _candidate():
    return {
        "id": str(uuid4()),
        "ended_at": datetime.now(timezone.utc),
        "runtime_generation": str(uuid4()),
        "needs_snapshot": True,
    }


async def _attempts(monkeypatch, *, times):
    """The limit of each attempt at one End that always fails."""
    seen = []

    async def finish(candidate, *, dependencies):
        seen.append(snapshots.snapshot_limit_seconds("A_LIMIT"))
        return False

    monkeypatch.setattr(detector, "_finish_stateless_end", finish)
    ends = detector._StatelessEndSnapshots(_detector_dependencies(SimpleNamespace()))
    candidate = _candidate()
    key = (candidate["id"], candidate["runtime_generation"])
    for _ in range(times):
        ends.offer(candidate)
        await ends._task
        _, delay = detector._offline_retirement_backoff[key]
        detector._offline_retirement_backoff[key] = (0.0, delay)
    return seen


@pytest.mark.asyncio
async def test_each_attempt_in_the_background_may_take_longer(monkeypatch):
    assert await _attempts(monkeypatch, times=7) == [
        300,
        600,
        1200,
        2400,
        3600,
        3600,
        3600,
    ]
    # Nobody else's limit moves.
    assert snapshots.snapshot_limit_seconds("A_LIMIT") == 300


@pytest.mark.asyncio
async def test_a_configured_limit_grows_from_its_own_value(monkeypatch):
    monkeypatch.setenv("A_LIMIT", "900")
    assert await _attempts(monkeypatch, times=4) == [900, 1800, 3600, 3600]
    monkeypatch.setenv("A_LIMIT", "7200")
    assert await _attempts(monkeypatch, times=2) == [7200, 7200]
    monkeypatch.setenv("A_LIMIT", "long")
    assert await _attempts(monkeypatch, times=1) == [300]


@pytest.mark.asyncio
async def test_a_large_home_folder_gets_through_in_the_background(
    database, actor, monkeypatch
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    monkeypatch.setenv("STATELESS_TERMINAL_RELEASE_TIMEOUT_S", "2")

    async def large_home(*args, **kwargs):
        await asyncio.sleep(3)
        return True

    case.snapshots.capture_vm_snapshot = AsyncMock(side_effect=large_home)
    assert await sessions.end_refused(database, case) == (
        "Stateless workspace retirement timed out"
    )
    monkeypatch.setattr(
        detector, "OFFLINE_RETIREMENT_REFUSAL_BACKOFF_SECONDS", (1.0, 12.0)
    )

    # The first attempt has the limit of a person's End, the second twice that.
    await hold.run_the_detector(database, case, monkeypatch, sweeps=12, pause=1)

    assert case.snapshots.capture_vm_snapshot.await_count == 3
    await hold.assert_ended_with_its_snapshot(database, case)


@pytest.mark.asyncio
async def test_an_end_somebody_works_on_lets_another_go_first(monkeypatch, caplog):
    """No database: neither a failure nor a reason to keep others waiting."""
    busy, other = _candidate(), _candidate()
    tried = []

    async def finish(candidate, *, dependencies):
        tried.append(candidate["id"])
        if candidate is busy:
            raise thread_retirement.session_workspace_lifecycle_busy()
        return True

    monkeypatch.setattr(detector, "_finish_stateless_end", finish)
    ends = detector._StatelessEndSnapshots(_detector_dependencies(SimpleNamespace()))
    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        for sweep in ((busy, other), (busy, other), (busy,)):
            for candidate in sweep:
                ends.offer(candidate)
            await ends._task

    assert tried == [busy["id"], other["id"], busy["id"]]
    assert warnings(caplog) == []
    assert detector._offline_retirement_backoff == {}


# --- A Delete while the snapshot store is down -------------------------------


@pytest.mark.asyncio
async def test_a_delete_is_finished_when_the_store_answers_again(
    database, actor, monkeypatch
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    store = SimpleNamespace(
        is_available=True, delete_snapshot=AsyncMock(return_value=False)
    )
    case.dependencies = replace(case.dependencies, snapshot_service=store)

    assert await sessions.end_refused(database, case, permanent=True) == (
        "Terminal workspace snapshot cleanup is incomplete"
    )

    assert "pod" not in case.cluster.objects
    assert await database.get_thread(case.thread_id) is not None
    await hold.run_the_detector(database, case, monkeypatch, sweeps=2, pause=0.2)
    assert await database.get_thread(case.thread_id) is not None

    sessions.with_deletable_snapshots(case)
    await hold.run_the_detector(database, case, monkeypatch, sweeps=2, pause=0.2)
    await hold.assert_nothing_is_left(database, case)
