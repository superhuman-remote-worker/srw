"""A job that ends while its workspace still wakes, on real PostgreSQL.

Built on ``tests/test_job_workspace_wake_real_postgres.py`` and
``tests/test_job_restore_creation_real_postgres.py``: each job is asleep
through the real release service, its wake is the real restore creation, and
the end is the real Cancel, Approve and Delete with the real clean-up sweeps.
Faked: the Kubernetes API, which here refuses the wake's Pod, does not answer,
or stores the Pod after its answer was lost. The quiesce is the recorder of
the release suite's autouse fixture: nothing here runs the real one.
"""

from __future__ import annotations

import asyncio
import functools
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.job_workspace_wake import WakeResult, WakeState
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
from tests.test_container_idle_wait_real_postgres import approve
from tests.test_job_restore_creation_real_postgres import (
    cut_creation,
    drain,
    pods_keep_their_finalizer,
    pods_start_slowly,
    refuse_pod_creations,
    stop_every_container,
)
from tests.test_job_workspace_wake_real_postgres import (
    GOES_ON_FROM_GIT,
    VOLUME_MISSING,
    FakeExtract,
    assert_awake,
    assert_held_for_its_volume,
    context_of,
    creation_reservations,
    job_controls_for,
    lose_the_claim,
    no_dispatcher_error,  # noqa: F401
    person_resumes,
    released_job,
    restorable,
    restore_reservations,
    resume_for_a_new_workspace,
    resume_refused,
    runs_again,
    suspension_for,
    terminates_when_deleted,
    volume_job,
    wake,
)

db = _db_fixture

LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
COMMANDS = pytest.mark.parametrize("commands_on", [False, True], ids=["plain", "cmds"])
VOLUME = pytest.mark.parametrize("volume", [False, True], ids=["no-volume", "volume"])
#: One job of each kind, where the full matrix adds nothing.
TWO_JOBS = pytest.mark.parametrize(
    ("lane", "commands_on", "volume"),
    [("pinned", False, False), ("stateless", True, True)],
    ids=["pinned", "stateless-cmds-volume"],
)


async def job_asleep(db, monkeypatch, *, lane, volume):
    """A job asleep, with or without its own volume. What the cluster removes
    of it is recorded in order in ``w.removed``."""
    if volume:
        w = await volume_job(db, monkeypatch, lane=lane)
    else:
        w = await released_job(db, monkeypatch)
        await db.execute(
            "UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane
        )
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    terminates_when_deleted(w)
    w.removed = []
    api = w.provisioner._core_api
    for call, kind in (
        (api.patch_namespaced_pod, "pod"),
        (api.delete_namespaced_persistent_volume_claim, "pvc"),
    ):
        call.side_effect = _recorded(w, kind, call.side_effect)
    return w


def _recorded(w, kind, real):
    def call(**kwargs):
        before = w.cluster.resources.get(kind)
        result = real(**kwargs)
        if before is not None and kind not in w.cluster.resources:
            w.removed.append((kind, before.metadata.uid))
        return result

    return call


def the_answer_is_lost(w):
    """The cluster takes the wake's Pod create and does not answer it. The
    Pod appears only when the returned ``arrive`` is called."""
    api = w.provisioner._core_api.create_namespaced_pod
    create = api.side_effect
    late = SimpleNamespace(pod=None)

    def creating(*, body, **kwargs):
        create(body=body, **kwargs)
        late.pod = w.cluster.resources.pop("pod")
        raise ApiException(status=504, reason="Gateway Timeout")

    def arrive():
        w.cluster.resources["pod"] = late.pod
        return late.pod.metadata.uid

    api.side_effect = creating
    late.arrive = arrive
    return late


async def wake_stops(db, w, state):
    """The wake of a job asleep, stopped at ``state`` with its creation open:
    ``refused`` by a quota, ``no-answer``, ``late`` (no answer, the Pod comes
    after the end), or cut off by a restart after its Pod was ``bound`` to the
    creation, or published ``created`` or ``ready``. Returns the late Pod."""
    service = suspension_for(db, w, FakeExtract(db))
    late = None
    if state in ("bound", "created", "ready"):
        cut = cut_creation(w, state)
        waking = asyncio.create_task(wake(db, w, service, inline=True))
        async with asyncio.timeout(20):
            await cut.reached.wait()
        waking.cancel()
        await asyncio.gather(waking, return_exceptions=True)
        cut.undo()
    else:
        if state == "refused":
            refuse_pod_creations(w)
        else:
            late = the_answer_is_lost(w)
        await wake(db, w, service, inline=True)
    [creation] = await restore_reservations(db, w)
    assert creation["settled_at"] is None
    return late


async def past_the_open_call(db, w):
    """90 s and the lease of the last try have passed: no create call the
    cluster took can still store its Pod."""
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET expires_at=GREATEST(now(), created_at + interval '1 ms'), "
        "next_attempt_at=now(), external_effects=("
        "SELECT jsonb_object_agg(key, value || "
        "jsonb_build_object('ambiguity_until', now())) "
        "FROM jsonb_each(external_effects)) "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL",
        w.job_id,
    )


async def past_the_snapshot_hold(db, w):
    """10 minutes have passed: the sweep takes over the workspace of a job
    that ended `ready`, which it leaves to the request that ended the job."""
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET eligible_after=now() - interval '11 minutes', "
        "next_attempt_at=now() - interval '11 minutes' "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL",
        w.job_id,
    )


async def lease_has_passed(db, w):
    """The next sweep may take the open creation again."""
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET expires_at=GREATEST(now(), created_at + interval '1 ms') "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL",
        w.job_id,
    )


async def sweep(w):
    """One pass of the background clean-up."""
    return await w.provisioner.reconcile_pending_workspace_cleanup_intents()


async def end_controls(db, w, *, commands_on):
    snapshots = SimpleNamespace(
        is_available=True,
        delete_snapshot=AsyncMock(return_value=True),
        delete_blob=AsyncMock(),
    )
    controls = await job_controls_for(db, w, snapshots, commands_on=commands_on)
    # A Delete that is refused is not asked to wait for another teardown.
    controls.delete_teardown_wait_seconds = 0
    return controls


async def cancel(db, w, controls):
    """The person's Cancel. A Pod the wake published is torn down with it, and
    Cancel answers 503 while that is not finished; the job is cancelled."""
    try:
        answer = await controls.cancel(
            str(w.job_id), job=await db.get_job(str(w.job_id))
        )
    except HTTPException as exc:
        assert exc.status_code == 503
        answer = None
    assert (await db.get_job(str(w.job_id)))["status"] == "cancelled"
    return answer


async def delete(db, w, controls):
    return await controls.delete(
        str(w.job_id),
        caller={"id": str(uuid4()), "is_admin": True},
        job=await db.get_job(str(w.job_id)),
    )


async def still_ending(db, w, controls):
    """The end is not finished: Delete answers 503 and keeps the job."""
    with pytest.raises(HTTPException) as refused:
        await delete(db, w, controls)
    assert refused.value.status_code == 503
    assert await db.get_job(str(w.job_id)) is not None


async def ended_and_deleted(db, w, controls):
    """Nothing of the job is open or left in the cluster, no second Pod was
    asked for, and Delete answers 200."""
    [creation] = await restore_reservations(db, w)
    assert (creation["phase"], creation["result_kind"]) == ("aborted", "aborted")
    assert w.cluster.resources == {} and len(w.restore.created) <= 1
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None


@pytest.mark.asyncio
@LANES
@COMMANDS
@VOLUME
async def test_a_job_cancelled_after_its_pod_was_refused_is_deleted(
    db, monkeypatch, lane, commands_on, volume
):
    w = await job_asleep(db, monkeypatch, lane=lane, volume=volume)
    await wake_stops(db, w, "refused")
    controls = await end_controls(db, w, commands_on=commands_on)

    assert await cancel(db, w, controls) == {"status": "cancelled"}
    await sweep(w)

    assert w.removed == ([("pvc", w.claim)] if volume else [])
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
@LANES
@COMMANDS
@VOLUME
async def test_a_job_cancelled_without_an_answer_ends_after_the_open_call(
    db, monkeypatch, lane, commands_on, volume
):
    """While the cluster may still store the Pod, nothing is given up."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=volume)
    await wake_stops(db, w, "no-answer")
    controls = await end_controls(db, w, commands_on=commands_on)

    assert await cancel(db, w, controls) == {"status": "cancelled"}
    for _ in range(2):
        await sweep(w)
        await still_ending(db, w, controls)
        assert w.removed == []
        await lease_has_passed(db, w)

    await past_the_open_call(db, w)
    await sweep(w)
    assert w.removed == ([("pvc", w.claim)] if volume else [])
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
@LANES
@COMMANDS
@VOLUME
async def test_a_pod_that_comes_after_the_cancel_is_removed(
    db, monkeypatch, lane, commands_on, volume
):
    """The late Pod goes first, and only then the volume it mounts."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=volume)
    late = await wake_stops(db, w, "late")
    controls = await end_controls(db, w, commands_on=commands_on)
    assert await cancel(db, w, controls) == {"status": "cancelled"}
    pod = late.arrive()

    await sweep(w)
    await still_ending(db, w, controls)
    assert w.removed == []

    await past_the_open_call(db, w)
    await sweep(w)
    assert w.removed == [("pod", pod)] + ([("pvc", w.claim)] if volume else [])
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["bound", "created", "ready"])
@TWO_JOBS
async def test_a_job_cancelled_with_its_new_pod_there_is_deleted(
    db, monkeypatch, state, lane, commands_on, volume
):
    """The wake was cut off between its Pod's create and its end."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=volume)
    await wake_stops(db, w, state)
    [pod] = w.restore.created
    controls = await end_controls(db, w, commands_on=commands_on)

    await cancel(db, w, controls)
    await past_the_open_call(db, w)
    await sweep(w)

    assert w.removed == [("pod", pod)] + ([("pvc", w.claim)] if volume else [])
    await ended_and_deleted(db, w, controls)


class Killed(BaseException):
    """The orchestrator stops here."""


def killed_before(w, monkeypatch, step):
    """The orchestrator is killed once, right before ``step`` of the end."""
    target = PostgresDB if hasattr(PostgresDB, step) else type(w.provisioner)
    real, kills = getattr(target, step), []

    async def call(*args, **kwargs):
        if not kills:
            kills.append(step)
            raise Killed
        return await real(*args, **kwargs)

    monkeypatch.setattr(target, step, call)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("step", "removed"),
    [
        # The late Pod is deleted; its finalizer still holds it.
        ("_wait_for_exact_workspace_pod_terminal", []),
        # Its finalizer is released.
        ("_wait_for_exact_workspace_pod_absent", ["pod"]),
        # The Pod is gone, and its volume is next.
        ("_delete_pvc_outcome", ["pod"]),
        # The volume is gone, and the creation is still open.
        ("settle_cancelled_partial_workspace_creation_reservation", ["pod", "pvc"]),
        # The creation is closed, and the clean-up of the sleep's Pod is open.
        ("reconcile_workspace_cleanup_intent", ["pod", "pvc"]),
    ],
)
async def test_an_end_killed_between_its_steps_goes_on(db, monkeypatch, step, removed):
    w = await job_asleep(db, monkeypatch, lane="stateless", volume=True)
    late = await wake_stops(db, w, "late")
    controls = await end_controls(db, w, commands_on=False)
    assert await cancel(db, w, controls) == {"status": "cancelled"}
    pod = late.arrive()
    await past_the_open_call(db, w)

    killed_before(w, monkeypatch, step)
    with pytest.raises(Killed):
        await sweep(w)
    assert [kind for kind, _ in w.removed] == removed
    await still_ending(db, w, controls)

    await lease_has_passed(db, w)
    await sweep(w)
    assert w.removed == [("pod", pod), ("pvc", w.claim)]
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
async def test_a_late_pod_that_still_runs_keeps_its_volume(db, monkeypatch):
    """Deleted, but its containers have not stopped: nothing under it goes."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    pods_keep_their_finalizer(w)
    late = await wake_stops(db, w, "late")
    controls = await end_controls(db, w, commands_on=False)
    await cancel(db, w, controls)
    pod = late.arrive()
    await past_the_open_call(db, w)
    monkeypatch.setattr(
        w.provisioner,
        "_wait_for_exact_workspace_pod_terminal",
        functools.partial(_asked_once, w.provisioner),
    )

    for _ in range(2):
        await sweep(w)
        assert w.restore.deleted == [pod] and "pod" in w.cluster.resources
        assert w.removed == [] and "pvc" in w.cluster.resources
        await still_ending(db, w, controls)
        await lease_has_passed(db, w)

    stop_every_container(w.cluster.resources["pod"])
    await sweep(w)
    assert w.removed == [("pvc", w.claim)] and w.restore.deleted == [pod]
    await ended_and_deleted(db, w, controls)


async def _asked_once(provisioner, owner, *, expected_runtime_incarnation, timeout):
    return "exact_terminal" == await provisioner.workspace_pod_authority(
        owner, expected_runtime_incarnation=expected_runtime_incarnation
    )


@pytest.mark.asyncio
@TWO_JOBS
@pytest.mark.parametrize("state", ["refused", "late"])
async def test_a_job_cancelled_during_its_wake_and_resumed_starts_anew(
    db,
    monkeypatch,
    tmp_path,
    no_dispatcher_error,  # noqa: F811
    state,
    lane,
    commands_on,
    volume,
):
    """Resume waits for the end of what the wake left, as for a job asleep.
    The job then gets a new workspace; the old wake's Pod never comes back."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=volume)
    late = await wake_stops(db, w, state)
    controls = await end_controls(db, w, commands_on=commands_on)
    await cancel(db, w, controls)
    if late is not None:
        late.arrive()

    status, _detail = await resume_refused(db, tmp_path, w)
    assert status in (409, 503)
    assert (await db.get_job(str(w.job_id)))["status"] == "cancelled"

    await past_the_open_call(db, w)
    await sweep(w)
    assert w.cluster.resources == {}
    result = await resume_for_a_new_workspace(db, tmp_path, w)
    assert result["status"] == "queued"
    w.provisioner._core_api.patch_namespaced_pod.side_effect = None
    w.restore = restorable(w, monkeypatch)
    before = await creation_reservations(db, w)
    service = suspension_for(db, w, FakeExtract(db))
    given = await runs_again(db, w, service, monkeypatch, lane)

    [fresh] = w.restore.created
    [made] = [r for r in await creation_reservations(db, w) if r not in before]
    assert made[1:] == ("create", fresh)
    workspace = given["workspace_container"]
    assert (workspace["status"], workspace["_runtime_incarnation"]) == ("ready", fresh)


async def finishes(db, w, how, monkeypatch, tmp_path):
    """The job ends in another way than by Cancel: a person approves it, with
    or without the completion commands, or it fails."""
    if how == "fails":
        await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", w.job_id)
        return
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        w.job_id,
        json.dumps({"freeze_type": "job_complete", "summary": "done"}),
    )
    await approve(db, monkeypatch, tmp_path, w.job_id, commands=how == "approved-cmds")
    assert (await db.get_job(str(w.job_id)))["status"] == "completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["approved", "approved-cmds", "fails"])
@pytest.mark.parametrize("state", ["refused", "late", "bound", "created", "ready"])
async def test_a_job_that_ends_in_another_way_during_its_wake_is_deleted(
    db, monkeypatch, tmp_path, state, how
):
    """An open IDE or terminal wakes the workspace of a job in review."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    late = await wake_stops(db, w, state)
    await finishes(db, w, how, monkeypatch, tmp_path)
    if late is not None:
        late.arrive()

    await past_the_open_call(db, w)
    await past_the_snapshot_hold(db, w)
    await sweep(w)

    expected = [("pod", uid) for uid in w.restore.created] + [("pvc", w.claim)]
    assert w.removed == expected
    await ended_and_deleted(db, w, await end_controls(db, w, commands_on=False))


def vanishes(w, *, claim):
    """Somebody removed the Pod's finalizer: its object is gone without a
    word on whether its containers stopped. With ``claim``, the volume went
    with it."""
    del w.cluster.resources["pod"]
    if claim:
        w.cluster.resources.pop("pvc", None)


@pytest.mark.asyncio
@TWO_JOBS
@pytest.mark.parametrize("state", ["bound", "created", "ready", "settled"])
async def test_a_job_whose_new_pod_vanished_is_cancelled_and_deleted(
    db, monkeypatch, state, lane, commands_on, volume
):
    w = await job_asleep(db, monkeypatch, lane=lane, volume=volume)
    if state == "settled":  # created, bound and published, but still starting
        pods_start_slowly(w, monkeypatch)
        await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    else:
        await wake_stops(db, w, state)
    vanishes(w, claim=True)
    controls = await end_controls(db, w, commands_on=commands_on)

    await cancel(db, w, controls)
    await past_the_open_call(db, w)
    await sweep(w)
    await sweep(w)

    assert w.removed == [] and w.cluster.resources == {}
    assert (await delete(db, w, controls))["status"] == "deleted"


@pytest.mark.asyncio
@VOLUME
async def test_a_vanished_pod_that_was_handed_out_still_needs_its_proof(
    db, monkeypatch, volume
):
    """The wake finished, and an agent may have worked in the Pod: that its
    object is gone does not say that it stopped."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=volume)
    await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    vanishes(w, claim=False)
    controls = await end_controls(db, w, commands_on=False)

    await cancel(db, w, controls)
    await sweep(w)

    await still_ending(db, w, controls)
    assert w.removed == [] and ("pvc" in w.cluster.resources) is volume


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("state", ["bound", "bound-gone", "created-gone"])
@pytest.mark.parametrize("then", ["deleted", "resumed"])
async def test_a_wake_held_for_its_volume_leaves_no_pod_and_nothing_open(
    db, monkeypatch, tmp_path, lane, state, then
):
    """The hold comes after the wake's Pod was made: not named by the job's
    record yet, or vanished with its volume. The person cancels and deletes
    the job, or goes on from Git."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=True)
    stopped, _, gone = state.partition("-")
    await wake_stops(db, w, stopped)
    [pod] = w.restore.created
    if gone:
        vanishes(w, claim=True)
    else:
        lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))

    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )
    held = (await context_of(db, w))["workspace_restore"]["attempts"]
    await assert_held_for_its_volume(db, w, attempts=held)
    assert w.removed == ([] if gone else [("pod", pod)])

    if then == "deleted":
        controls = await end_controls(db, w, commands_on=lane == "stateless")
        assert await cancel(db, w, controls) == {"status": "cancelled"}
        await sweep(w)
        await ended_and_deleted(db, w, controls)
        return
    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    given = await runs_again(db, w, service, monkeypatch, lane)
    assert_awake(given, w, source="git")
    assert len(w.restore.created) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["drained", "gone"])
async def test_a_pod_lost_before_its_publish_does_not_stop_the_next_wake(
    db, monkeypatch, pod
):
    """It goes with its creation, and the next wake makes a new one."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    await wake_stops(db, w, "bound")
    if pod == "gone":
        vanishes(w, claim=False)
    else:
        drain(w)
    service = suspension_for(db, w, FakeExtract(db))

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    context = await context_of(db, w)
    assert context["workspace_restore"]["attempts"] == 1
    assert context["workspace_container"]["status"] == "suspended"
    assert "pod" not in w.cluster.resources

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert_awake(await context_of(db, w), w, source="volume")
    assert len(w.restore.created) == 2
