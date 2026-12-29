"""No end and no deletion of a Session takes a volume claim that is not its own.

After a restore from a backup another claim can have the name of a Session's
own: it has a new UID, and probably the files. The records of the Session say
which claim is its own, not the name. A person's Delete is refused while
another claim is there; a deletion nobody can answer goes on and leaves it.
"""

import logging
from types import SimpleNamespace
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import account_retirement
from orchestrator.services.container_provisioner import (
    WORKSPACE_CREATION_RESERVATION_ANNOTATION,
)
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.session_workspace_view import session_container_lifecycle
from orchestrator.services.thread_retirement import end_thread_flow
from orchestrator.services.workspace_lifecycle import EnsureOutcome, WorkspaceOwner
from tests import test_job_workspace_wake_real_postgres as job_wake
from tests import test_session_end_in_the_background_real_postgres as background
from tests import test_session_end_snapshot_hold_real_postgres as snapshot_hold
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_refused_creation_end_real_postgres as refused
from tests.test_container_idle_wait_real_postgres import write_past_the_guards

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

ENDED = {"status": "ended"}
DELETED = {"status": "deleted"}

#: How far a Session got when the other claim is there.
ASLEEP = ["asleep", "wake_replaced", "wake_gone", "wake_open"]


def another_claim(case, claim=None):
    """A claim from a backup: the name, the labels and a new UID. Made from a
    snapshot of the volume it has a data source, unlike any claim SRW makes."""
    claim = claim or case.cluster.objects["pvc"]
    claim.metadata.uid = str(uuid4())
    claim.spec.data_source = SimpleNamespace(kind="VolumeSnapshot", name="backup")
    case.cluster.objects["pvc"] = claim
    return claim


def own_claim_back(claim, uid):
    claim.metadata.uid = uid
    claim.spec.data_source = None


async def with_another_claim(database, actor, monkeypatch, state):
    """A Session that was put to sleep on its volume, and the claim that has
    the name of that volume now."""
    case = await idle.asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    if state == "wake_open":
        assert await end_resume.end(case, database) == ENDED
        await idle.resume(database, case, actor)
    elif state != "asleep":
        await idle.admit(database, case)
    claim = case.cluster.objects["pvc"]
    if state in ("wake_gone", "wake_open"):
        # The wake looked before the backup was restored.
        idle.lose_the_claim(case, "gone")
        await end_resume.ensure_passes(case, database, limit=1)
        assert reason(await database.get_thread(case.thread_id)) == "volume_missing"
    another_claim(case, claim)
    if state == "wake_replaced":
        await end_resume.ensure_passes(case, database, limit=1)
    return case, claim


def reason(thread):
    return (session_container_lifecycle(thread) or {}).get("reason_code")


def claim_deletes(case, monkeypatch):
    """The UID precondition of every claim delete the cluster receives."""
    deletes = []
    delete = case.cluster.delete_namespaced_persistent_volume_claim

    def recording(*, name, body=None, **kwargs):
        deletes.append(end_resume._precondition(body))
        return delete(name=name, body=body, **kwargs)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_persistent_volume_claim", recording
    )
    return deletes


def left_behind(caplog, case):
    return [w for w in idle.warnings_about(caplog, case) if "leaves volume claim" in w]


async def assert_refused(database, case, *, force):
    with pytest.raises(HTTPException) as kept:
        await idle.end_or_delete(database, case, permanent=True, force=force)
    assert (kept.value.status_code, kept.value.detail) == idle.DELETE_REFUSED


async def retire_the_account(database, case, actor, caplog):
    """The two steps of an account's deletion that end and delete Sessions."""

    async def end_flow(thread_id, thread, **options):
        return await end_thread_flow(
            thread_id, thread, dependencies=case.dependencies, **options
        )

    dependencies = SimpleNamespace(
        store=database,
        end_thread_flow=end_flow,
        cancel_job=None,
        log=logging.getLogger("tests.account_retirement"),
    )
    owner = await database.fetchval(
        "SELECT user_id::text FROM threads WHERE id = $1::uuid", case.thread_id
    )
    caplog.clear()
    await account_retirement._end_work({"user_id": owner}, dependencies)
    await account_retirement._delete_sessions({"user_id": owner}, dependencies)


@pytest.mark.asyncio
@pytest.mark.parametrize("force", [False, True])
@pytest.mark.parametrize("state", ASLEEP)
async def test_a_delete_is_refused_and_takes_nothing_away(
    database, actor, monkeypatch, state, force
):
    case, claim = await with_another_claim(database, actor, monkeypatch, state)
    deletes = claim_deletes(case, monkeypatch)
    before, queue = await idle_protocol.rows(database, case)

    for _ in range(2):
        await assert_refused(database, case, force=force)

    assert case.cluster.objects["pvc"] is claim
    assert deletes == []
    after = await database.get_thread(case.thread_id)
    assert after["status"] == before["status"]
    assert "_stateless_claim_retirement" not in metadata(after)
    # A waiting message is still there.
    assert (await idle_protocol.rows(database, case))[1] == queue
    # What the page says is what the refusal said.
    assert reason(after) == (None if state == "asleep" else "volume_replaced")


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["taken_away", "own_claim_back"])
@pytest.mark.parametrize("state", ASLEEP)
async def test_the_session_goes_on_after_the_refusal(
    database, actor, monkeypatch, state, then
):
    case, claim = await with_another_claim(database, actor, monkeypatch, state)
    await assert_refused(database, case, force=True)

    if then == "own_claim_back":
        own_claim_back(claim, case.pvc_uid)
        if state == "asleep":
            await idle.admit(database, case)
        await idle.assert_wakes_on_its_volume(database, case)
    else:
        del case.cluster.objects["pvc"]
    assert (
        await idle.end_or_delete(database, case, permanent=True, force=True) == DELETED
    )
    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ASLEEP)
async def test_an_end_leaves_the_claim_and_the_delete_after_it_is_refused(
    database, actor, monkeypatch, state
):
    case, claim = await with_another_claim(database, actor, monkeypatch, state)
    deletes = claim_deletes(case, monkeypatch)

    assert (
        await idle.end_or_delete(database, case, permanent=False, force=True) == ENDED
    )

    # The record of the End names the volume the Session slept on.
    *_, of_the_end = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(of_the_end["pvc_uid"]) == case.pvc_uid
    ended = await database.get_thread(case.thread_id)
    for _ in range(2):
        await assert_refused(database, case, force=True)
    assert await database.get_thread(case.thread_id) == ended
    assert (case.cluster.objects["pvc"], deletes) == (claim, [])

    # The clean-up sweeps find nothing to do for it either.
    await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
    await case.provisioner.reconcile_pending_workspace_creation_reservations(limit=25)
    assert (case.cluster.objects["pvc"], deletes) == (claim, [])

    with pytest.raises(HTTPException) as resumed:
        await initial.resume_case(database, case, actor)
    assert (resumed.value.status_code, resumed.value.detail) == (
        409,
        idle.STORAGE_REPLACED,
    )
    own_claim_back(claim, case.pvc_uid)
    await idle.resume(database, case, actor)
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_first", [False, True])
@pytest.mark.parametrize("how", ["from_the_backup", "new_and_empty"])
async def test_the_claim_a_resume_went_on_with_is_the_sessions_own(
    database, actor, monkeypatch, how, ended_first
):
    """Ended while awake, its Resume takes the claim of its name; when that
    goes, its Pod gets a new one. Either is deleted with the Session, and the
    next one with the name is not."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=True
    )
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == ENDED
    if how == "from_the_backup":
        another_claim(case).spec.data_source = None  # copied file by file
    await idle.resume(database, case, actor)
    if how == "new_and_empty":
        del case.cluster.objects["pvc"]
    passes = await end_resume.ensure_passes(case, database)
    assert passes[-1].outcome == EnsureOutcome.READY
    own = case.cluster.objects["pvc"].metadata.uid
    assert own != case.pvc_uid
    deletes = claim_deletes(case, monkeypatch)
    if ended_first:
        assert await end_resume.end(case, database) == ENDED
        claim = another_claim(case)
        await assert_refused(database, case, force=False)
        assert (case.cluster.objects["pvc"], deletes) == (claim, [])
        own_claim_back(claim, own)

    assert await idle.end_or_delete(database, case, permanent=True) == DELETED

    assert deletes == [own]
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [*ASLEEP, "ended", "ended_awake"])
async def test_the_deletion_of_an_account_leaves_the_claim_and_says_so_once(
    database, actor, monkeypatch, caplog, state
):
    """Nobody can answer a refusal there: it goes on without the claim."""
    if state == "ended_awake":
        case = await end_resume.ready_session(
            database, actor, monkeypatch, pvc_enabled=True
        )
        idle_protocol.with_deletable_snapshots(case)
        assert await end_resume.end(case, database) == ENDED
        claim = another_claim(case)
    else:
        case, claim = await with_another_claim(
            database, actor, monkeypatch, "asleep" if state == "ended" else state
        )
        if state == "ended":
            assert await end_resume.end(case, database) == ENDED
    deletes = claim_deletes(case, monkeypatch)

    await retire_the_account(database, case, actor, caplog)

    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {"pvc": claim}
    assert deletes == []
    (warning,) = left_behind(caplog, case)
    assert claim.metadata.name in warning


@pytest.mark.asyncio
async def test_the_deletion_of_an_account_still_takes_the_sessions_own_claim(
    database, actor, monkeypatch, caplog
):
    case = await idle.asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    deletes = claim_deletes(case, monkeypatch)

    await retire_the_account(database, case, actor, caplog)

    assert await database.get_thread(case.thread_id) is None
    assert case.cluster.objects == {}
    assert deletes == [case.pvc_uid]
    assert left_behind(caplog, case) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("finished_by", ["the_delete", "the_sweep", "the_detector"])
async def test_a_claim_replaced_after_the_look_is_left_as_well(
    database, actor, monkeypatch, caplog, finished_by
):
    """The deletion has begun, so it is finished. One whose process stopped
    there is left to the clean-up sweep, and to the detector."""
    case = await idle.asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    claim = case.cluster.objects["pvc"]
    deletes = claim_deletes(case, monkeypatch)
    reconcile = case.provisioner.reconcile_workspace_cleanup_intent

    async def replaced_first(*args, **kwargs):
        another_claim(case, claim)
        if finished_by != "the_delete":
            raise ConnectionError("the process stopped here")
        return await reconcile(*args, **kwargs)

    caplog.clear()
    with monkeypatch.context() as patched:
        patched.setattr(
            case.provisioner, "reconcile_workspace_cleanup_intent", replaced_first
        )
        if finished_by == "the_delete":
            assert (
                await idle.end_or_delete(database, case, permanent=True, force=True)
                == DELETED
            )
        else:
            with pytest.raises(ConnectionError):
                await idle.end_or_delete(database, case, permanent=True, force=True)
    if finished_by == "the_sweep":
        for _ in range(2):
            await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
        *_, of_the_delete = await end_resume.cleanup_intents(database, case.thread_id)
        assert of_the_delete["resource_policy"] == "terminal_reclaim"
        assert of_the_delete["result_kind"] == "settled"
        # The person asks again, and learns what is in the way.
        await assert_refused(database, case, force=True)
    if finished_by == "the_detector":
        assert await snapshot_hold.reap(database, case)
        assert await database.get_thread(case.thread_id) is None

    assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
    (warning,) = left_behind(caplog, case)
    assert claim.metadata.name in warning
    if finished_by == "the_sweep":
        del case.cluster.objects["pvc"]
        assert (
            await idle.end_or_delete(database, case, permanent=True, force=True)
            == DELETED
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account"])
@pytest.mark.parametrize("ended_first", [False, True])
async def test_a_refused_resume_leaves_another_claim(
    database, actor, monkeypatch, caplog, ended_first, by
):
    """The cluster refused the Pod of a Resume: no Pod names the claim, only
    the creation does."""
    case = await refused.refused_resume_case(database, actor, monkeypatch)
    if ended_first:
        assert await refused.resumed_end(database, case) == ENDED
    claim = another_claim(case)
    deletes = claim_deletes(case, monkeypatch)
    before = await database.get_thread(case.thread_id)

    if by == "person":
        await assert_refused(database, case, force=True)
        assert await database.get_thread(case.thread_id) == before
    else:
        await retire_the_account(database, case, actor, caplog)
        assert await database.get_thread(case.thread_id) is None
        (warning,) = left_behind(caplog, case)
        assert claim.metadata.name in warning

    assert case.cluster.objects["pvc"] is claim
    assert deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account"])
async def test_a_workspace_without_a_volume_leaves_the_claim_of_an_earlier_one(
    database, actor, monkeypatch, caplog, by
):
    """An older version went on without the claim an earlier Pod had used."""
    case = await end_resume.ended_with_a_volume_then_volumes_off(
        database, actor, monkeypatch
    )
    idle_protocol.with_deletable_snapshots(case)
    with monkeypatch.context() as patched:

        async def nothing_saved(*_, **__):
            return None

        patched.setattr(case.provisioner, "_recreated_workspace_volume", nothing_saved)
        await end_resume.resume_until_ready(case, database, actor)
    claim = another_claim(case)
    deletes = claim_deletes(case, monkeypatch)

    await assert_refused(database, case, force=True)

    assert "pod" in case.cluster.objects
    if by == "account":
        await retire_the_account(database, case, actor, caplog)
        assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
        (warning,) = left_behind(caplog, case)
        assert claim.metadata.name in warning
        return
    assert (case.cluster.objects["pvc"], deletes) == (claim, [])
    own_claim_back(claim, case.pvc_uid)
    assert await idle.end_or_delete(database, case, permanent=True) == DELETED
    assert deletes == [case.pvc_uid]


def a_claim_with_its_name(case):
    """A claim from somewhere else, with the name and labels of the Session's."""
    claim = job_wake.a_claim(
        SimpleNamespace(
            provisioner=case.provisioner, owner=WorkspaceOwner.session(case.thread_id)
        ),
        str(uuid4()),
    )
    case.cluster.objects["pvc"] = claim
    return claim


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account"])
@pytest.mark.parametrize("state", ["awake", "asleep", "ended", "ended_asleep"])
async def test_a_session_that_never_had_a_volume_leaves_a_claim_with_its_name(
    database, actor, monkeypatch, caplog, state, by
):
    """No record names that claim, so somebody's files may be in it."""
    if "asleep" in state:
        case = await idle.asleep_session(database, actor, monkeypatch)
    else:
        case = await end_resume.ready_session_without_volume(
            database, actor, monkeypatch
        )
    idle_protocol.with_deletable_snapshots(case)
    if "ended" in state:
        assert await end_resume.end(case, database) == ENDED
    claim = a_claim_with_its_name(case)
    deletes = claim_deletes(case, monkeypatch)

    if by == "account":
        await retire_the_account(database, case, actor, caplog)
        (warning,) = left_behind(caplog, case)
        assert claim.metadata.name in warning
    else:
        before = await database.get_thread(case.thread_id)
        for _ in range(2):
            await assert_refused(database, case, force=True)
        assert await database.get_thread(case.thread_id) == before
        if "ended" not in state:
            assert await end_resume.end(case, database) == ENDED
            await assert_refused(database, case, force=True)
        assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
        for _ in range(2):
            await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
        assert (case.cluster.objects.pop("pvc"), deletes) == (claim, [])
        assert await idle.end_or_delete(database, case, permanent=True) == DELETED
        case.cluster.objects["pvc"] = claim

    assert await database.get_thread(case.thread_id) is None
    assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])


async def without_the_record_of_its_claim(database, case):
    await write_past_the_guards(
        database,
        "UPDATE managed_repository_workspace_creation_reservations SET pvc_uid=NULL "
        "WHERE owner_id=$1::uuid",
        case.thread_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ["delete", "end", "sleep", "account"])
async def test_the_claim_its_pod_mounts_is_the_sessions_own_without_a_record(
    database, actor, monkeypatch, caplog, way
):
    """Every version records the claim before it makes the Pod. Should a record
    be missing nevertheless, the Pod says whose claim it is."""
    case = await idle.idle_case(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    await without_the_record_of_its_claim(database, case)
    case.cluster.objects["pvc"].metadata.annotations = {}
    deletes = claim_deletes(case, monkeypatch)

    if way == "account":
        await retire_the_account(database, case, actor, caplog)
    else:
        if way == "end":
            assert await end_resume.end(case, database) == ENDED
        elif way == "sleep":
            released = await case.service.release_session(case.thread_id)
            assert released.state == "released"
        if way != "delete":
            (intent,) = await end_resume.cleanup_intents(database, case.thread_id)
            assert str(intent["pvc_uid"]) == case.pvc_uid
            assert deletes == []
        assert await idle.end_or_delete(database, case, permanent=True) == DELETED

    assert await database.get_thread(case.thread_id) is None
    assert (case.cluster.objects, deletes) == ({}, [case.pvc_uid])
    assert left_behind(caplog, case) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ["delete", "end"])
async def test_a_claim_a_creation_made_without_a_record_is_the_sessions_own(
    database, actor, monkeypatch, caplog, way
):
    """Cut off between the claim and its record: the claim names the creation."""
    case = await refused.refused_attempt(database, actor, monkeypatch)
    await without_the_record_of_its_claim(database, case)
    own = case.cluster.objects["pvc"].metadata.uid
    deletes = claim_deletes(case, monkeypatch)

    if way == "end":
        assert await refused.end_case(database, case) == ENDED
        assert deletes == []
    assert await refused.end_case(database, case, permanent=True) == DELETED

    assert deletes == [own]
    assert "pvc" not in case.cluster.objects
    assert left_behind(caplog, case) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account"])
@pytest.mark.parametrize("how", ["from_a_snapshot", "file_by_file"])
async def test_a_copy_of_a_claim_that_was_made_without_a_record_is_left(
    database, actor, monkeypatch, caplog, how, by
):
    """The creation that made the claim has no record of it, and a later one
    ran its Pod on it. A restored copy still has the mark of the first."""
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=True
    )
    idle_protocol.with_deletable_snapshots(case)
    assert await end_resume.end(case, database) == ENDED
    await without_the_record_of_its_claim(database, case)
    await end_resume.resume_until_ready(case, database, actor)
    assert await end_resume.end(case, database) == ENDED
    claim = another_claim(case)
    if how == "file_by_file":
        claim.spec.data_source = None
    deletes = claim_deletes(case, monkeypatch)

    if by == "account":
        await retire_the_account(database, case, actor, caplog)
        assert await database.get_thread(case.thread_id) is None
        (warning,) = left_behind(caplog, case)
        assert claim.metadata.name in warning
        assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
        return
    for _ in range(2):
        await assert_refused(database, case, force=True)
    assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
    own_claim_back(claim, case.pvc_uid)
    assert await idle.end_or_delete(database, case, permanent=True) == DELETED
    assert (case.cluster.objects, deletes) == ({}, [case.pvc_uid])


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account", "sweep"])
async def test_a_session_whose_pod_failed_ends_beside_a_claim_from_a_snapshot(
    database, actor, monkeypatch, caplog, by
):
    """The failed Pod is still there as an object, and names the claim."""
    case = await idle.idle_case(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    background.pod_stops(case)
    claim = another_claim(case)
    deletes = claim_deletes(case, monkeypatch)

    if by == "account":
        await retire_the_account(database, case, actor, caplog)
        assert await database.get_thread(case.thread_id) is None
        (warning,) = left_behind(caplog, case)
        assert claim.metadata.name in warning
        assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
        return
    await assert_refused(database, case, force=True)
    assert "pod" in case.cluster.objects
    if by == "sweep":

        async def stopped_here(*_, **__):
            raise ConnectionError("the process stopped here")

        with monkeypatch.context() as patched:
            patched.setattr(
                case.provisioner, "reconcile_workspace_cleanup_intent", stopped_here
            )
            with pytest.raises(ConnectionError):
                await end_resume.end(case, database)
        await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
        assert "pod" not in case.cluster.objects
    assert await end_resume.end(case, database) == ENDED
    *_, of_the_end = await end_resume.cleanup_intents(database, case.thread_id)
    assert str(of_the_end["pvc_uid"]) == case.pvc_uid
    assert of_the_end["result_kind"] == "settled"
    await assert_refused(database, case, force=True)
    assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])


def the_kubelet_is_silent(case, patched):
    """The cluster takes the Pod's delete, and nothing says that it stopped."""
    wait = case.provisioner._wait_for_exact_workspace_pod_terminal

    async def wait_shortly(*args, **kwargs):
        return await wait(*args, **{**kwargs, "timeout": 0.01})

    patched.setattr(
        case.provisioner, "_wait_for_exact_workspace_pod_terminal", wait_shortly
    )
    patched.setattr(case.cluster, "delete_namespaced_pod", lambda **_: None)


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account"])
@pytest.mark.parametrize("named_by", ["records", "its_pod"])
@pytest.mark.parametrize("pod", ["running", "lost"])
async def test_the_own_claim_stays_until_its_pod_has_stopped(
    database, actor, monkeypatch, caplog, pod, named_by, by
):
    """The Pod of a lost node is Failed as well, and its processes may still
    write to the volume."""
    case = await idle.idle_case(database, actor, monkeypatch, pvc_enabled=True)
    idle_protocol.with_deletable_snapshots(case)
    if pod == "lost":
        background._lost_node(case, monkeypatch)
    if named_by == "its_pod":
        await without_the_record_of_its_claim(database, case)
        case.cluster.objects["pvc"].metadata.annotations = {}
    deletes = claim_deletes(case, monkeypatch)
    delete = case.cluster.delete_namespaced_persistent_volume_claim

    def after_its_pod(**kwargs):
        assert "pod" not in case.cluster.objects
        return delete(**kwargs)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_persistent_volume_claim", after_its_pod
    )

    async def delete_it():
        if by == "account":
            await retire_the_account(database, case, actor, caplog)
        else:
            await idle.end_or_delete(database, case, permanent=True, force=True)

    with monkeypatch.context() as patched:
        the_kubelet_is_silent(case, patched)
        with pytest.raises((HTTPException, account_retirement.StepPending)):
            await delete_it()
        await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
    assert {"pod", "pvc"} <= set(case.cluster.objects)
    assert deletes == []

    if pod == "lost":
        background.pod_stops(case)
    await delete_it()

    assert await database.get_thread(case.thread_id) is None
    assert (case.cluster.objects, deletes) == ({}, [case.pvc_uid])


@pytest.mark.asyncio
@pytest.mark.parametrize("finished_by", ["the_delete", "the_account", "the_sweep"])
@pytest.mark.parametrize("creation", ["first", "of_a_resume"])
async def test_a_refused_creation_ends_without_a_claim_that_came_after_the_look(
    database, actor, monkeypatch, caplog, creation, finished_by
):
    """The Delete of a Session whose Pod the cluster refused has begun."""
    if creation == "first":
        case = await refused.refused_attempt(database, actor, monkeypatch)
        case.dependencies = initial.retirement_dependencies(database, case)
    else:
        case = await refused.refused_resume_case(database, actor, monkeypatch)
    claim = case.cluster.objects["pvc"]
    deletes = claim_deletes(case, monkeypatch)
    clean_up = case.provisioner._reconcile_claimed_workspace_creation_reservation

    async def replaced_first(*args, **kwargs):
        another_claim(case, claim)
        if finished_by != "the_delete":
            raise ConnectionError("the process stopped here")
        return await clean_up(*args, **kwargs)

    caplog.clear()
    with monkeypatch.context() as patched:
        patched.setattr(
            case.provisioner,
            "_reconcile_claimed_workspace_creation_reservation",
            replaced_first,
        )
        if finished_by == "the_delete":
            assert await refused.resumed_end(database, case, permanent=True) == DELETED
        else:
            with pytest.raises(ConnectionError):
                await refused.resumed_end(database, case, permanent=True)
    if finished_by == "the_account":
        await retire_the_account(database, case, actor, caplog)
    elif finished_by == "the_sweep":
        # The lease of the process that stopped has run out.
        await database.execute(
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET expires_at=GREATEST(now(), created_at + interval '1 ms'), "
            "next_attempt_at=now() WHERE owner_id=$1::uuid AND settled_at IS NULL",
            case.thread_id,
        )
        sweep = case.provisioner.reconcile_pending_workspace_creation_reservations
        assert (await sweep(limit=25))["aborted"] == 1
        assert (case.cluster.objects.pop("pvc"), deletes) == (claim, [])
        assert await refused.resumed_end(database, case, permanent=True) == DELETED
        case.cluster.objects["pvc"] = claim

    assert await database.get_thread(case.thread_id) is None
    assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])
    (warning,) = left_behind(caplog, case)
    assert claim.metadata.name in warning


async def cut_off_before_its_claim(database, actor, monkeypatch, *, says_who_made_it):
    """A new Session whose first creation stopped before it made the claim, and
    a claim with its name that this creation did not make. The cluster refuses
    its Pod later on."""

    cluster = refused.RefusingCluster()

    def stopped_here(**_):
        raise ConnectionError("the process stopped here")

    async def its_case(database, thread_id, provisioner, cluster):
        case = SimpleNamespace(
            thread_id=thread_id,
            provisioner=provisioner,
            cluster=cluster,
            suspension=SimpleNamespace(),
        )
        await ensure_session_workspace(
            thread_id,
            db=database,
            provisioner=provisioner,
            suspension=case.suspension,
        )
        case.dependencies = initial.retirement_dependencies(database, case)
        return case

    with monkeypatch.context() as patched:
        patched.setattr(refused, "_refused_case", its_case)
        patched.setattr(
            cluster, "create_namespaced_persistent_volume_claim", stopped_here
        )
        case = await refused.refused_attempt(
            database, actor, monkeypatch, cluster=cluster
        )
    assert case.cluster.objects == {}
    claim = a_claim_with_its_name(case)
    if says_who_made_it:
        claim.metadata.annotations = {
            WORKSPACE_CREATION_RESERVATION_ANNOTATION: str(uuid4())
        }
    return case, claim


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["person", "account"])
async def test_a_claim_a_creation_only_took_by_its_name_is_not_the_sessions_own(
    database, actor, monkeypatch, caplog, by
):
    """An End finishes the creation first, and that goes on with the claim of
    its name. No Pod of the Session was ever on it."""
    case, claim = await cut_off_before_its_claim(
        database, actor, monkeypatch, says_who_made_it=True
    )
    deletes = claim_deletes(case, monkeypatch)

    if by == "account":
        with pytest.raises(account_retirement.StepPending):
            await retire_the_account(database, case, actor, caplog)
        await retire_the_account(database, case, actor, caplog)
        (warning,) = left_behind(caplog, case)
        assert claim.metadata.name in warning
    else:
        await assert_refused(database, case, force=True)
        with pytest.raises(HTTPException) as unfinished:
            await end_resume.end(case, database)
        assert unfinished.value.status_code == 503
        await assert_refused(database, case, force=True)
        assert await end_resume.end(case, database) == ENDED
        await assert_refused(database, case, force=True)
        assert (case.cluster.objects.pop("pvc"), deletes) == (claim, [])
        assert await idle.end_or_delete(database, case, permanent=True) == DELETED
        case.cluster.objects["pvc"] = claim

    assert await database.get_thread(case.thread_id) is None
    assert (case.cluster.objects, deletes) == ({"pvc": claim}, [])


@pytest.mark.asyncio
async def test_a_claim_nobody_says_who_made_goes_with_the_session_that_took_it(
    database, actor, monkeypatch
):
    """As one from before creations were recorded. The Delete ended in 503
    for good when an End had come first."""
    case, claim = await cut_off_before_its_claim(
        database, actor, monkeypatch, says_who_made_it=False
    )
    deletes = claim_deletes(case, monkeypatch)
    with pytest.raises(HTTPException):
        await end_resume.end(case, database)
    assert await end_resume.end(case, database) == ENDED
    assert case.cluster.objects == {"pvc": claim}

    assert await idle.end_or_delete(database, case, permanent=True) == DELETED

    assert (case.cluster.objects, deletes) == ({}, [claim.metadata.uid])


@pytest.mark.asyncio
async def test_a_deletion_by_name_asks_whose_claim_it_is(
    database, actor, monkeypatch, caplog
):
    """The older way that names no UID, for a workspace whose Pod is gone."""
    case = await idle.asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    deletes = claim_deletes(case, monkeypatch)
    owner = WorkspaceOwner.session(case.thread_id)

    async def delete_by_name():
        return await case.provisioner.delete_workspace_pvc(
            owner, require_exact_owner=True
        )

    claim = another_claim(case)
    assert await delete_by_name() is True
    assert len(left_behind(caplog, case)) == 1
    own_claim_back(claim, case.pvc_uid)
    with monkeypatch.context() as patched:

        def silent(**_):
            raise TimeoutError

        patched.setattr(case.cluster, "read_namespaced_persistent_volume_claim", silent)
        assert await delete_by_name() is False
    assert (case.cluster.objects["pvc"], deletes) == (claim, [])

    assert await delete_by_name() is True
    assert (case.cluster.objects, deletes) == ({}, [case.pvc_uid])


@pytest.mark.asyncio
async def test_the_records_of_a_session_say_which_claim_is_its_own(
    database, actor, monkeypatch
):
    case = await idle.asleep_session(database, actor, monkeypatch, pvc_enabled=True)
    claim_of = database.get_thread_workspace_claim
    foreign = database.thread_workspace_claim_is_foreign
    owner = WorkspaceOwner.session(case.thread_id)

    assert await claim_of(case.thread_id, runtime_incarnation=case.pod_uid) == (
        case.pvc_uid
    )
    assert await claim_of(case.thread_id, runtime_incarnation=str(uuid4())) is None
    assert await foreign(case.thread_id, pvc_uid=case.pvc_uid) is False
    assert await foreign(case.thread_id, pvc_uid=str(uuid4())) is True
    # From before creations were recorded: the name and the labels decide. A
    # claim that says who made it is not from then.
    assert await foreign(str(uuid4()), pvc_uid=str(uuid4())) is False
    assert (
        await foreign(str(uuid4()), pvc_uid=str(uuid4()), made_by=str(uuid4())) is True
    )

    assert await case.provisioner.another_claim(owner) is None
    claim = another_claim(case)
    assert await case.provisioner.another_claim(owner) == claim.metadata.uid
    del case.cluster.objects["pvc"]
    assert await case.provisioner.another_claim(owner) is None
