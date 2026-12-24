"""A job and a volume claim that is not its own, on real PostgreSQL.

Another claim has the name of a sleeping job's own claim, as after a restore
from a backup; or the job's claim is being deleted, or gone. Built on
``tests/test_job_workspace_wake_real_postgres.py`` and
``tests/test_job_end_during_wake_real_postgres.py``: the real wake, Resume,
Cancel, Delete, lifecycle tick and clean-up sweeps; only the Kubernetes API is
faked. The quiesce is the recorder of the release suite's autouse fixture:
nothing here runs the real one.
"""

from __future__ import annotations

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import workspace_suspension as suspension_module
from orchestrator.services.job_workspace_restore_record import reset_restore_hold
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    WakeResult,
    WakeState,
)
from tests.test_container_idle_release_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
)
from tests.test_container_idle_wait_real_postgres import (
    job_row,
    write_past_the_guards,
)
from tests.test_job_end_during_wake_real_postgres import (
    cancel,
    delete,
    end_controls,
    job_asleep,
    past_the_open_call,
    sweep,
    vanishes,
    wake_stops,
)
from tests.test_job_restore_creation_real_postgres import cleanup_intents_of
from tests.test_job_workspace_wake_real_postgres import (
    GOES_ON_FROM_GIT,
    MARKER,
    ONLY_A_PERSON,
    STORAGE_BEING_DELETED,
    STORAGE_REPLACED,
    VOLUME_MISSING,
    VOLUME_REPLACED,
    FakeExtract,
    a_claim,
    assert_awake,
    assert_held_for_its_volume,
    context_of,
    lose_the_claim,
    person_resumes,
    restore_reservations,
    resume_for_a_new_workspace,
    step_past_the_restore_backoff,
    stop_every_container,
    suspension_for,
    terminates_when_deleted,
    volume_job,
    wake,
)

db = _db_fixture

HELD_REPLACED = WakeResult(WakeState.HELD, VOLUME_REPLACED)
WHO = pytest.mark.parametrize("person", [True, False], ids=["person", "nobody"])


def another_claim(w):
    """Another claim gets the name of the job's own. Returns its UID."""
    lose_the_claim(w, "replaced")
    return the_claim(w)


def the_claim(w):
    claim = w.cluster.resources.get("pvc")
    return claim.metadata.uid if claim is not None else None


def replaced_at_the_last_look(w, service):
    """The claim is replaced once the wake's Pod is there, before the last
    look at what that Pod mounts. Returns the other claim's UID."""
    other = str(uuid4())
    claim_work = service._claim_workspace_restore_work

    async def replaced_first(*args, **kwargs):
        w.cluster.resources["pvc"] = a_claim(w, other)
        return await claim_work(*args, **kwargs)

    service._claim_workspace_restore_work = replaced_first
    return other


async def refused_resume(db, tmp_path, monkeypatch, w, *, person=True):
    """The Resume is refused and leaves the job's status as it was."""
    before = await job_row(db, w.job_id)
    with pytest.raises(HTTPException) as refused:
        await person_resumes(db, tmp_path, monkeypatch, w, user=person)
    after = await job_row(db, w.job_id)
    assert after["status"] == before["status"]
    return refused.value.status_code, refused.value.detail


async def the_tick_gives_back_the_new_pod(db, w, service):
    """The new Pod failed; the lifecycle tick deletes it."""
    from orchestrator.services.lifecycle import (
        InstanceLifecycleReconciler,
        WorkspaceInstanceManager,
    )

    pod = w.cluster.resources["pod"]
    stop_every_container(pod, exit_code=1)
    w.provisioner._core_api.list_namespaced_pod.side_effect = lambda **_: (
        SimpleNamespace(items=[pod])
    )
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=service,
        snapshot_service=w.snapshots,
        db=db,
        wake_dependencies=WakeDependencies(store=db, workspace_suspension=service),
    )
    manager.reap_orphans = AsyncMock(return_value=0)
    w.provisioner._workspace_cleanup_reconciliation_enabled = True
    try:
        await InstanceLifecycleReconciler([manager]).tick()
    finally:
        w.provisioner._workspace_cleanup_reconciliation_enabled = False


@pytest.mark.asyncio
@pytest.mark.parametrize("by", ["last_look", "tick"])
@WHO
async def test_the_other_claim_under_the_new_pod_never_becomes_the_jobs_own(
    db, monkeypatch, tmp_path, by, person
):
    """The Pod is given back, and what the job sleeps on is still its own
    claim: no Resume wakes it on the other one."""
    w = await volume_job(db, monkeypatch)
    terminates_when_deleted(w)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    if by == "last_look":
        other = replaced_at_the_last_look(w, service)
        assert await wake(db, w, service, inline=True) == HELD_REPLACED
    else:
        complete = service._complete_workspace_restore_work
        service._complete_workspace_restore_work = AsyncMock(return_value=False)
        await wake(db, w, service, inline=True)
        service._complete_workspace_restore_work = complete
        workspace = (await context_of(db, w))["workspace_container"]
        assert (workspace["status"], workspace[MARKER]) == ("ready", True)
        other = another_claim(w)
        await the_tick_gives_back_the_new_pod(db, w, service)

    [lost] = w.restore.created
    assert "pod" not in w.cluster.resources
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    [asleep] = await cleanup_intents_of(db, w, lost)
    assert (asleep["result_kind"], str(asleep["pvc_uid"])) == ("settled", w.claim)

    service = suspension_for(db, w, extract)
    assert await wake(db, w, service, inline=True) == HELD_REPLACED
    await assert_held_for_its_volume(db, w, reason=VOLUME_REPLACED)
    for _ in range(2):
        assert await refused_resume(db, tmp_path, monkeypatch, w, person=person) == (
            409,
            STORAGE_REPLACED,
        )
        assert await wake(db, w, service, inline=True) == HELD_REPLACED
    await assert_held_for_its_volume(db, w, reason=VOLUME_REPLACED)
    assert the_claim(w) == other and w.restore.created == [lost]

    # An administrator removed the other claim: now nothing has the name.
    lose_the_claim(w, "gone")
    if not person:
        assert await refused_resume(db, tmp_path, monkeypatch, w, person=False) == (
            409,
            ONLY_A_PERSON,
        )
        return
    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert_awake(await context_of(db, w), w, source="git")
    assert extract.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("how", "person", "answer"),
    [
        ("replaced", True, (409, STORAGE_REPLACED)),
        ("replaced", False, (409, STORAGE_REPLACED)),
        ("deleting", True, (503, STORAGE_BEING_DELETED)),
        ("deleting", False, (503, STORAGE_BEING_DELETED)),
        ("gone", False, (409, ONLY_A_PERSON)),
    ],
)
async def test_a_resume_that_is_refused_changes_nothing(
    db, monkeypatch, tmp_path, how, person, answer
):
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, how)
    there = the_claim(w)
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    before = await job_row(db, w.job_id)

    assert (await refused_resume(db, tmp_path, monkeypatch, w, person=person)) == answer

    after = await job_row(db, w.job_id)
    assert (after["status"], after["context"]) == (before["status"], before["context"])
    assert the_claim(w) == there and w.new_claims == []


@pytest.mark.asyncio
async def test_a_job_held_for_a_missing_volume_says_when_it_was_replaced(
    db, monkeypatch, tmp_path
):
    """The backup is restored after the hold."""
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    await assert_held_for_its_volume(db, w)
    another_claim(w)

    assert await refused_resume(db, tmp_path, monkeypatch, w) == (409, STORAGE_REPLACED)

    held = (await context_of(db, w))["workspace_restore"]["attempts"]
    await assert_held_for_its_volume(db, w, attempts=held, reason=VOLUME_REPLACED)


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before_the_wake", "during_the_creation"])
async def test_an_accepted_loss_never_takes_another_claim(
    db, monkeypatch, tmp_path, when
):
    """The person went on from Git while no claim had the job's name. Another
    one gets it before the wake makes the new, empty claim."""
    w = await volume_job(db, monkeypatch)
    terminates_when_deleted(w)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    if when == "before_the_wake":
        other = another_claim(w)
    else:
        api = w.provisioner._core_api.create_namespaced_persistent_volume_claim
        create = api.side_effect

        def the_other_was_first(**kwargs):
            if "pvc" not in w.cluster.resources:
                another_claim(w)
            return create(**kwargs)

        api.side_effect = the_other_was_first
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
        assert w.restore.created == []
        other = the_claim(w)
        await past_the_open_call(db, w)

    for _ in range(4):
        result = await wake(db, w, service, inline=True)
        if result.state is WakeState.HELD:
            break
        await sweep(w)

    assert result == HELD_REPLACED
    held = (await context_of(db, w))["workspace_restore"]["attempts"]
    await assert_held_for_its_volume(db, w, attempts=held, reason=VOLUME_REPLACED)
    assert w.restore.created == [] and the_claim(w) == other


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["wakes", "cancelled"])
async def test_the_new_claim_of_a_wake_that_was_given_up_is_the_jobs_own(
    db, monkeypatch, tmp_path, then
):
    """The job still sleeps on its lost claim, and another one has the name:
    the one its own creation made, before its Pod was lost."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    await person_resumes(db, tmp_path, monkeypatch, w)
    await wake_stops(db, w, "bound")
    [new_claim] = w.new_claims
    vanishes(w, claim=False)
    await wake(db, w, service, inline=True)
    await sweep(w)
    [given_up] = await restore_reservations(db, w)
    assert given_up["settled_at"] is not None and the_claim(w) == new_claim

    if then == "wakes":
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
        assert_awake(await context_of(db, w), w, source="git")
        assert w.new_claims == [new_claim]
        return
    controls = await end_controls(db, w, commands_on=False)
    assert await cancel(db, w, controls) == {"status": "cancelled"}
    await sweep(w)
    assert w.cluster.resources == {} and ("pvc", new_claim) in w.removed
    assert (await delete(db, w, controls))["status"] == "deleted"


@pytest.mark.asyncio
async def test_a_claim_still_being_deleted_after_an_accepted_loss_waits(
    db, monkeypatch
):
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    await reset_restore_hold(db, job_id=str(w.job_id), accept_lost_volume=w.claim)
    w.cluster.resources["pvc"] = a_claim(w, w.claim)
    lose_the_claim(w, "deleting")
    before = (await context_of(db, w))["workspace_restore"]

    for _ in range(2):
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert (await context_of(db, w))["workspace_restore"] == before
    assert await restore_reservations(db, w) == [] and w.new_claims == []

    lose_the_claim(w, "gone")
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert_awake(await context_of(db, w), w, source="git")


@pytest.mark.asyncio
async def test_a_wake_another_caller_finished_is_not_given_back(db, monkeypatch):
    """The claim is read as missing by a caller whose row is old: meanwhile
    the wake ended, and an agent works in its Pod."""
    w = await volume_job(db, monkeypatch)
    terminates_when_deleted(w)
    first = suspension_for(db, w, FakeExtract(db))
    complete = first._complete_workspace_restore_work
    first._complete_workspace_restore_work = AsyncMock(return_value=False)
    await wake(db, w, first, inline=True)
    first._complete_workspace_restore_work = complete
    assert (await context_of(db, w))["workspace_container"][MARKER] is True
    await step_past_the_restore_backoff(db, w)

    second = suspension_for(db, w, FakeExtract(db))
    in_progress = second._restore_creation_in_progress

    async def the_first_finishes(job_id):
        claim = w.cluster.resources.pop("pvc")
        w.cluster.resources["pvc"] = a_claim(w, w.claim)
        assert await first.restore_workspace(job_id) is True
        w.cluster.resources["pvc"] = claim
        return await in_progress(job_id)

    second._restore_creation_in_progress = the_first_finishes
    lose_the_claim(w, "deleting")

    assert await second.restore_workspace(str(w.job_id)) is False

    [pod] = w.restore.created
    assert w.cluster.resources["pod"].metadata.uid == pod
    assert w.restore.deleted == []
    context = await context_of(db, w)
    assert context["workspace_container"]["status"] == "ready"
    assert context["workspace_restore"]["held"] is False


@pytest.mark.asyncio
async def test_an_accepted_loss_ends_with_its_wake(db, monkeypatch, tmp_path):
    """Also when the record of the finished wake is lost."""
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    await person_resumes(db, tmp_path, monkeypatch, w)
    monkeypatch.setattr(
        suspension_module,
        "record_restore_success",
        AsyncMock(side_effect=ConnectionError("the database went away")),
    )

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert context["workspace_container"]["status"] == "ready"
    assert "volume_loss_accepted" not in context["workspace_restore"]


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["gone", "replaced"])
async def test_two_orchestrators_hold_a_job_once(db, monkeypatch, caplog, how):
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, how)
    services = [suspension_for(db, w, FakeExtract(db)) for _ in range(2)]
    both = asyncio.Barrier(2)
    for service in services:

        async def together(*_args):  # nothing of a wake is open
            await both.wait()
            return True

        service._restore_creation_in_progress = AsyncMock(return_value=False)
        service._give_up_restore_creation = together

    with caplog.at_level(logging.INFO):
        async with asyncio.timeout(20):
            await asyncio.gather(
                *(service.restore_workspace(str(w.job_id)) for service in services)
            )

    await assert_held_for_its_volume(
        db, w, reason=VOLUME_REPLACED if how == "replaced" else VOLUME_MISSING
    )
    assert len([r for r in caplog.records if r.levelno >= logging.WARNING]) == 1


@pytest.mark.asyncio
async def test_a_suspension_that_names_no_claim_of_a_job_on_a_volume_is_held(
    db, monkeypatch, tmp_path, caplog
):
    """An older version put the job to sleep: its binding names the claim its
    files are on, its suspension does not. Nothing is unpacked beside it."""
    w = await volume_job(db, monkeypatch)
    await write_past_the_guards(
        db,
        "UPDATE managed_repository_workspace_cleanup_intents SET pvc_uid=NULL "
        "WHERE owner_kind='job' AND owner_id=$1",
        w.job_id,
    )
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    with caplog.at_level(logging.INFO):
        assert await wake(db, w, service, inline=True) == WakeResult(
            WakeState.HELD, VOLUME_MISSING
        )

    await assert_held_for_its_volume(db, w)
    assert w.restore.created == [] and extract.calls == []
    assert the_claim(w) == w.claim
    [warning] = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert w.claim in warning.getMessage()
    assert "does not name" in warning.getMessage()
    assert (await refused_resume(db, tmp_path, monkeypatch, w))[0] == 503


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize(
    "state", ["asleep", "held", "refused", "bound", "created", "ready"]
)
async def test_cancel_and_delete_leave_the_other_claim(
    db, monkeypatch, caplog, lane, state
):
    """The files may be in it, and Cancel asks nobody: the job ends, the claim
    stays for an administrator."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=True)
    if state in ("asleep", "held"):
        other = another_claim(w)
        if state == "held":
            service = suspension_for(db, w, FakeExtract(db))
            assert await wake(db, w, service, inline=True) == HELD_REPLACED
    else:
        await wake_stops(db, w, state)
        other = another_claim(w)
    controls = await end_controls(db, w, commands_on=lane == "stateless")

    with caplog.at_level(logging.WARNING):
        await cancel(db, w, controls)
        for _ in range(2):
            await sweep(w)

    assert set(w.cluster.resources) == {"pvc"} and the_claim(w) == other
    assert [
        r["id"] for r in await restore_reservations(db, w) if r["settled_at"] is None
    ] == []
    assert any("leaves volume claim" in r.getMessage() for r in caplog.records)
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None
    assert the_claim(w) == other


@pytest.mark.asyncio
async def test_a_cancelled_job_does_not_start_anew_on_the_other_claim(
    db, monkeypatch, tmp_path
):
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    other = another_claim(w)
    service = suspension_for(db, w, FakeExtract(db))
    assert await wake(db, w, service, inline=True) == HELD_REPLACED
    controls = await end_controls(db, w, commands_on=False)
    assert await cancel(db, w, controls) == {"status": "cancelled"}
    await sweep(w)

    with pytest.raises(HTTPException) as refused:
        await resume_for_a_new_workspace(db, tmp_path, w)

    assert (refused.value.status_code, refused.value.detail) == (409, STORAGE_REPLACED)
    assert (await job_row(db, w.job_id))["status"] == "cancelled"
    assert the_claim(w) == other

    lose_the_claim(w, "gone")
    assert (await resume_for_a_new_workspace(db, tmp_path, w))["status"] == "queued"


@pytest.mark.asyncio
async def test_the_claim_a_pod_was_made_on_is_the_one_its_creation_recorded(
    db, monkeypatch
):
    w = await volume_job(db, monkeypatch)
    job, released = str(w.job_id), w.runtime

    async def recorded(job_id, runtime):
        return await db.get_job_workspace_claim(job_id, runtime_incarnation=runtime)

    assert await recorded(job, released) == w.claim  # its settled suspension
    await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    [pod] = w.restore.created
    assert await recorded(job, pod) == w.claim  # its creation
    assert await recorded(job, str(uuid4())) is None
    assert await recorded(str(uuid4()), pod) is None
    assert await recorded("no-uuid", pod) is None
    assert await recorded(job, "no-uuid") is None


@pytest.mark.asyncio
async def test_a_claim_is_foreign_when_no_record_of_the_job_names_it(db, monkeypatch):
    w = await volume_job(db, monkeypatch)
    job = str(w.job_id)
    await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    [creation] = await restore_reservations(db, w)

    async def foreign(claim, *, job=job, made_by=None):
        return await db.job_workspace_claim_is_foreign(
            job, pvc_uid=claim, made_by=made_by
        )

    assert await foreign(w.claim) is False
    assert await foreign(str(uuid4())) is True
    # A restored claim keeps the mark of the creation that made the first one.
    assert await foreign(str(uuid4()), made_by=str(creation["id"])) is True
    assert await foreign(str(uuid4()), job=str(uuid4())) is False  # no record
    assert await foreign("no-uuid") is True
    await write_past_the_guards(
        db,
        "UPDATE managed_repository_workspace_creation_reservations SET pvc_uid=NULL "
        "WHERE id=$1",
        creation["id"],
    )
    # It ended before it recorded the claim it made.
    assert await foreign(str(uuid4()), made_by=str(creation["id"])) is False
