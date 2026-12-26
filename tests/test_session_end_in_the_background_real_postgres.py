"""Who finishes the End of a Session without a volume, and when nobody can.

The Pod of such an End is kept for its snapshot
(``test_session_end_snapshot_hold_real_postgres``) until it has stopped: from
then on its home folder is gone, and keeping it saves nothing, unless the End
stored its snapshot and was cut off before it was recorded. The background
End takes up every End that has begun to stop the Session's processes and did
not finish, gives a large home folder more time on each attempt, and says once
which Sessions have lost their files. An archive that End has already read
counts, whatever became of the Pod since.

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
from botocore.exceptions import ClientError, EndpointConnectionError

from orchestrator.services import container_provisioner as provisioning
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


def no_snapshot_recorded(case):
    return (
        f"The workspace of thread {case.thread_id} is gone and no snapshot of its "
        "home folder is recorded. An archive that was stored and not recorded may "
        f"be in the snapshot store under threads/{case.thread_id}/history/; "
        "deleting the Session removes it"
    )


def warnings(caplog, of=detector):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == of.__name__ and record.levelno >= logging.WARNING
    ]


def manifest_of_this_end(case):
    """Where the End that was cut off, or failed, stores its manifest."""
    generation = case.snapshots.capture_vm_snapshot.await_args.kwargs[
        "terminal_generation"
    ]
    return f"threads/{case.thread_id}/history/completion-{generation}/manifest.json"


# --- The hold ends with its Pod ----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ("Failed", "Succeeded"))
async def test_the_cleanup_takes_a_pod_that_has_stopped(
    database, actor, monkeypatch, phase
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    pod_stops(case, phase)

    assert await hold.clean_up(case) == hold.DONE

    assert case.store.asked == [manifest_of_this_end(case)]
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
        respect_end_snapshot_hold=True,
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
    monkeypatch.setattr(
        initial, "retirement_dependencies", lambda *_: case.dependencies
    )
    with pytest.raises(sessions.HTTPException) as refused:
        await initial.resume_case(database, case, actor)
    # Resume finishes the End first, and answers what that says.
    assert (refused.value.status_code, refused.value.detail) == (503, hold.NO_SNAPSHOT)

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

    # With a volume there is no snapshot to ask for.
    assert len(case.store.asked) == (0 if volume else 1)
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
    assert call.kwargs["respect_end_snapshot_hold"] is True


# --- An archive that End has read counts -------------------------------------


def the_pod_stops_while_the_archive_is_checked(case):
    """The home folder is read; End verifies or uploads the archive when its
    Pod is evicted and the clean-up comes by."""
    seen = []

    async def capture(*args, **kwargs):
        pod_stops(case)
        seen.append(await hold.clean_up(case))
        return True

    case.snapshots.capture_vm_snapshot = AsyncMock(side_effect=capture)
    return seen


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ("person", "background"))
async def test_a_pod_that_stops_after_its_home_folder_was_read(
    database, actor, monkeypatch, caplog, who
):
    if who == "person":
        case = await sessions.idle_session(database, actor, monkeypatch)
        hold.with_the_store_of_its_pod(case)
        seen = the_pod_stops_while_the_archive_is_checked(case)
        assert await end_resume.end(case, database) == {"status": "ended"}
    else:
        case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
        seen = the_pod_stops_while_the_archive_is_checked(case)
        with caplog.at_level(logging.WARNING, logger=detector.__name__):
            await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)
        assert warnings(caplog) == []

    assert [counts["settled"] for counts in seen] == [0]
    await hold.assert_ended_with_its_snapshot(database, case)
    await restored(database, case, actor)


async def restored(database, case, actor):
    """Resume gives the Session its files back."""
    assert await initial.resume_case(database, case, actor)
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == end_resume.EnsureOutcome.READY
    case.suspension._extract_snapshot.assert_awaited_once()


@pytest.mark.asyncio
async def test_the_cleanup_waits_when_it_cannot_ask_whether_an_end_works(
    database, actor, monkeypatch
):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    pod_stops(case)

    def unreachable(*args, **kwargs):
        raise ConnectionError("no connection for the lock")

    with monkeypatch.context() as patch:
        patch.setattr(
            type(database), "stateless_session_workspace_ensure_lock", unreachable
        )
        assert (await hold.clean_up(case))["settled"] == 0
    assert "pod" in case.cluster.objects

    assert await hold.clean_up(case) == hold.DONE


async def end_that_did_not_record_its_snapshot(database, actor, monkeypatch, how):
    """The archive is in the store; the orchestrator stopped before it was
    recorded, and the Pod did too. The clean-up was not there yet."""
    case = await sessions.idle_session(database, actor, monkeypatch)
    hold.with_the_store_of_its_pod(case)

    async def died(*args, **kwargs):
        raise asyncio.CancelledError()

    with monkeypatch.context() as patch:
        patch.setattr(
            type(database), "mark_stateless_thread_snapshot_restore_required", died
        )
        with pytest.raises(asyncio.CancelledError):
            await end_resume.end(case, database)
    if how == "stopped":
        pod_stops(case)
    else:
        releases.pod_died(case, "absent")
    return case


def the_store_answers(case, *answer):
    lookup = AsyncMock(return_value=answer)
    case.snapshots.reconcile_terminal_snapshot_generation = lookup
    return lookup


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ("person", "background"))
async def test_an_archive_in_the_store_is_recorded_after_the_pod_stopped(
    database, actor, monkeypatch, caplog, who
):
    case = await end_that_did_not_record_its_snapshot(
        database, actor, monkeypatch, "stopped"
    )
    lookup = the_store_answers(case, True, "available")

    if who == "person":
        assert await end_resume.end(case, database) == {"status": "ended"}
    else:
        with caplog.at_level(logging.WARNING, logger=detector.__name__):
            await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)
        assert warnings(caplog) == []

    # It asked for exactly what the first End stored.
    (stored,) = case.snapshots.capture_vm_snapshot.await_args_list
    (asked,) = lookup.await_args_list
    assert asked.args == (case.thread_id,)
    assert asked.kwargs == {
        "terminal_generation": stored.kwargs["terminal_generation"],
        "entity_type": "threads",
        "expected_runtime_incarnation": case.pod_uid,
        "expected_host_key_fingerprint": stored.kwargs["expected_host_key_fingerprint"],
    }
    await hold.assert_ended_with_its_snapshot(database, case)
    await restored(database, case, actor)


@pytest.mark.asyncio
async def test_an_archive_in_the_store_is_recorded_after_the_pod_vanished(
    database, actor, monkeypatch
):
    case = await end_that_did_not_record_its_snapshot(
        database, actor, monkeypatch, "absent"
    )
    the_store_answers(case, True, "available")

    assert await end_resume.end(case, database) == {"status": "ended"}

    await hold.assert_ended_with_its_snapshot(database, case)
    await restored(database, case, actor)


# --- The clean-up asks the store before it lets a stopped Pod go -------------


async def end_with_its_archive_in_the_store(database, actor, monkeypatch):
    case = await end_that_did_not_record_its_snapshot(
        database, actor, monkeypatch, "stopped"
    )
    case.store.keys.add(manifest_of_this_end(case))
    the_store_answers(case, True, "available")
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ("person", "background"))
async def test_the_cleanup_leaves_a_stopped_pod_whose_snapshot_is_stored(
    database, actor, monkeypatch, caplog, who
):
    case = await end_with_its_archive_in_the_store(database, actor, monkeypatch)
    # An archive of an earlier End says nothing about this one.
    case.store.keys.add(
        f"threads/{case.thread_id}/history/completion-{uuid4()}/manifest.json"
    )

    with caplog.at_level(logging.WARNING):
        assert await hold.clean_up(case) == hold.LEFT_FOR_LATER
        assert await hold.clean_up(case) == hold.LEFT_FOR_LATER
    assert case.store.asked == [manifest_of_this_end(case)] * 2
    assert warnings(caplog, provisioning) == []

    if who == "person":
        assert await end_resume.end(case, database) == {"status": "ended"}
    else:
        await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)
    await hold.assert_ended_with_its_snapshot(database, case)
    await restored(database, case, actor)


def _refused(code):
    return ClientError({"Error": {"Code": code}}, "HeadObject")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error",
    (
        EndpointConnectionError(endpoint_url="http://store"),
        _refused("403"),
        _refused("503"),
        None,  # It has not answered since the start of the orchestrator.
    ),
    ids=("unreachable", "refused", "unwell", "not_answered_yet"),
)
@pytest.mark.parametrize("stored", (True, False))
async def test_a_stopped_pod_waits_until_the_store_answers(
    database, actor, monkeypatch, caplog, error, stored
):
    case = await end_with_its_archive_in_the_store(database, actor, monkeypatch)
    if not stored:
        case.store.keys.clear()
    case.store.error = error
    case.service._available = error is not None

    with caplog.at_level(logging.WARNING, logger=provisioning.__name__):
        for _ in range(3):
            assert await hold.clean_up(case) == hold.LEFT_FOR_LATER

    assert "pod" in case.cluster.objects
    # Once for this Pod, not at each pass.
    (warning,) = warnings(caplog, provisioning)
    assert warning.startswith(
        f"The stopped workspace Pod of session {case.thread_id} stays, and can "
        "hold up a drain of its node: whether the snapshot of its home folder is "
        "in the store could not be asked"
    )
    assert error is None or f"({error})" in warning

    case.store.error = None
    case.service._available = True
    if stored:
        assert await hold.clean_up(case) == hold.LEFT_FOR_LATER
        assert await end_resume.end(case, database) == {"status": "ended"}
        await hold.assert_ended_with_its_snapshot(database, case)
        await restored(database, case, actor)
    else:
        assert await hold.clean_up(case) == hold.DONE
        assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", (EndpointConnectionError(endpoint_url="http://store"), TimeoutError())
)
async def test_a_store_that_does_not_answer_is_asked_once_in_a_pass(
    database, actor, monkeypatch, caplog, error
):
    cases = [
        await hold.end_without_a_snapshot(database, actor, monkeypatch)
        for _ in range(3)
    ]
    case = cases[0]
    # One clean-up sees all three; each fake cluster knows only its own Pod.
    monkeypatch.setattr(
        case.provisioner, "_workspace_pod_has_stopped", AsyncMock(return_value=True)
    )
    three_left = {"settled": 0, "superseded": 0, "retryable": 3}
    case.store.error = error

    with caplog.at_level(logging.WARNING, logger=provisioning.__name__):
        assert await hold.clean_up(case) == three_left
        assert len(case.store.asked) == 1
        assert await hold.clean_up(case) == three_left
        assert len(case.store.asked) == 2

    # Each Pod is named, once.
    said = warnings(caplog, provisioning)
    assert len(said) == 3
    for other in cases:
        assert sum(other.thread_id in warning for warning in said) == 1

    # A refusal is an answer, and comes at once.
    case.store.error = _refused("403")
    assert await hold.clean_up(case) == three_left
    assert len(case.store.asked) == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ("not_configured", "no_service"))
async def test_without_a_store_a_stopped_pod_goes(database, actor, monkeypatch, how):
    case = await hold.end_without_a_snapshot(database, actor, monkeypatch)
    pod_stops(case)
    if how == "not_configured":
        case.service._available, case.service._store_settings = False, None
    else:
        case.provisioner._snapshot_service = None

    assert await hold.clean_up(case) == hold.DONE

    assert case.store.asked == []


@pytest.mark.asyncio
async def test_the_store_is_not_asked_for_the_snapshot_of_a_delete(
    database, actor, monkeypatch
):
    case = await end_that_died_between_its_stages(
        database, actor, monkeypatch, permanent=True
    )
    pod_stops(case)

    assert await hold.clean_up(case) == hold.DONE

    assert case.store.asked == []


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ("stopped", "absent"))
@pytest.mark.parametrize(
    "answer",
    ("probe error: no route to host", "partial", "partial: sha256 mismatch"),
)
async def test_a_store_that_cannot_say_it_is_no_proof_of_a_loss(
    database, actor, monkeypatch, caplog, how, answer
):
    case = await end_that_did_not_record_its_snapshot(database, actor, monkeypatch, how)
    the_store_answers(case, False, answer)

    assert await sessions.end_refused(database, case) == hold.NOT_LOOKED_UP
    with caplog.at_level(logging.WARNING, logger=detector.__name__):
        await hold.run_the_detector(database, case, monkeypatch, sweeps=3, pause=1)

    assert warnings(caplog) == [
        f"The End of thread {case.thread_id} still has no snapshot of its home "
        "folder; its workspace, if it still runs, is kept until it has one or the "
        "Session is deleted. Next attempt in 300s"
    ]
    assert detector._stateless_ends_without_files == set()
    if how == "stopped":
        # The store answers again before the clean-up came by.
        the_store_answers(case, True, "available")
        assert await end_resume.end(case, database) == {"status": "ended"}
        await hold.assert_ended_with_its_snapshot(database, case)


@pytest.mark.asyncio
async def test_a_look_into_the_store_has_the_limit_of_an_end(
    database, actor, monkeypatch
):
    case = await end_that_did_not_record_its_snapshot(
        database, actor, monkeypatch, "stopped"
    )

    async def hangs(*args, **kwargs):
        await asyncio.sleep(60)

    case.snapshots.reconcile_terminal_snapshot_generation = hangs
    monkeypatch.setenv("STATELESS_TERMINAL_RELEASE_TIMEOUT_S", "0.2")

    assert await sessions.end_refused(database, case) == hold.NOT_LOOKED_UP


# --- What is said about a Session whose files are gone -----------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ("cleaned_up", "stopped", "vanished"))
async def test_a_session_without_a_snapshot_is_named_once(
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

    assert warnings(caplog) == [no_snapshot_recorded(case)]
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
    hold.with_the_store_of_its_pod(case)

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
        f"The End of thread {case.thread_id} is not finished; its workspace, if "
        "it still runs, is kept until it is. Next attempt in 300s"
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
    # A Delete does more in one sweep than a busy machine gets done in 0.3 s.
    sweeps = {"sweeps": 2, "pause": 0.2, "limit": 5}
    await hold.run_the_detector(database, case, monkeypatch, **sweeps)
    assert await database.get_thread(case.thread_id) is not None

    sessions.with_deletable_snapshots(case)
    await hold.run_the_detector(database, case, monkeypatch, **sweeps)
    await hold.assert_nothing_is_left(database, case)
