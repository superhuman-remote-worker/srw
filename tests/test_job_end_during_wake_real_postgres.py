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
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

from orchestrator.database.postgres import PostgresDB
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services import workspace_suspension as suspension_module
from orchestrator.services.container_lifecycle_view import container_job_lifecycle_view
from orchestrator.services.container_provisioner import WorkspaceImagePullError
from orchestrator.services.job_final_save import final_save_from_context
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_WAITS_FOR_LAST_POD,
    note_wait_for_last_pod,
)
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
    cleanup_intents_of,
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
    step_past_the_restore_backoff,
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
    """Nothing of the job is open or left in the cluster but its volume, which
    waits for its save. No second Pod was asked for, and Delete answers 200:
    the volume goes with the job."""
    [creation] = await restore_reservations(db, w)
    assert (creation["phase"], creation["result_kind"]) == ("aborted", "aborted")
    assert_only_its_volume_is_left(w, await context_of(db, w))
    assert len(w.restore.created) <= 1
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None
    assert w.cluster.resources == {}


def assert_only_its_volume_is_left(w, context):
    left = {kind: r.metadata.uid for kind, r in w.cluster.resources.items()}
    save = final_save_from_context(context)
    assert left == ({} if save is None else {"pvc": save.pvc_uid})
    assert save is None or save.state == "due"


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

    assert w.removed == [] and ("pvc" in w.cluster.resources) is volume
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
    assert w.removed == [] and ("pvc" in w.cluster.resources) is volume
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
@LANES
@COMMANDS
@VOLUME
async def test_a_pod_that_comes_after_the_cancel_is_removed(
    db, monkeypatch, lane, commands_on, volume
):
    """The late Pod goes. Nobody worked in it, but the one before it did: the
    volume waits for its save."""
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
    assert w.removed == [("pod", pod)] and ("pvc" in w.cluster.resources) is volume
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

    assert w.removed == [("pod", pod)] and ("pvc" in w.cluster.resources) is volume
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
        ("_job_volume_decision", ["pod"]),
        # The volume is kept, and the creation is still open.
        ("settle_cancelled_partial_workspace_creation_reservation", ["pod"]),
        # The creation is closed, and the clean-up of the sleep's Pod is open.
        ("reconcile_workspace_cleanup_intent", ["pod"]),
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
    assert w.removed == [("pod", pod)] and "pvc" in w.cluster.resources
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
    assert w.removed == [] and w.restore.deleted == [pod]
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
    assert_only_its_volume_is_left(w, await context_of(db, w))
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


async def finishes(db, w, how, monkeypatch, tmp_path, *, teardown=None):
    """The job ends in another way than by Cancel: a person approves it, with
    or without the completion commands, or it fails. The approval starts
    ``teardown`` in the background."""
    if how == "fails":
        await db.execute("UPDATE jobs SET status='failed' WHERE id=$1", w.job_id)
        return
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        w.job_id,
        json.dumps({"freeze_type": "job_complete", "summary": "done"}),
    )
    await approve(
        db,
        monkeypatch,
        tmp_path,
        w.job_id,
        commands=how == "approved-cmds",
        teardown=teardown,
    )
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

    assert w.removed == [("pod", uid) for uid in w.restore.created]
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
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


# =============================================================================
# A wake that was given back does not stand in the way of a later end
# =============================================================================


async def wakes(db, w, service):
    """The next wake finishes: the job works in a new Pod."""
    await step_past_the_restore_backoff(db, w)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    context = await context_of(db, w)
    assert_awake(context, w, source=context["workspace_restore"]["source"])


async def given_back(db, w, monkeypatch, tmp_path, how):
    """The first wake of a job asleep gives its Pod back at ``how``."""
    service = suspension_for(db, w, FakeExtract(db))
    where, _, lost = how.partition("-")
    if where == "image":
        # The Pod waits for its image until the job is held.
        monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
        running = pods_start_slowly(w, monkeypatch)
        ready = w.provisioner._wait_for_ready

        async def image_not_pulled(*_args, **_kwargs):
            raise WorkspaceImagePullError("ErrImagePull (manifest unknown)")

        monkeypatch.setattr(w.provisioner, "_wait_for_ready", image_not_pulled)
        assert (await wake(db, w, service, inline=True)).state == WakeState.HELD
        monkeypatch.setattr(w.provisioner, "_wait_for_ready", ready)
        running()
        await person_resumes(db, tmp_path, monkeypatch, w)
        return service
    await wake_stops(db, w, where)
    if lost == "vanished":
        vanishes(w, claim=False)
    elif lost == "drained":
        drain(w)
    elif lost == "stopping":
        monkeypatch.setattr(
            suspension_module, "RESTORE_POD_RETIREMENT_TIMEOUT_SECONDS", 1
        )
        pod = w.cluster.resources["pod"]
        pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
    elif lost == "no-volume":
        vanishes(w, claim=True)
        assert (await wake(db, w, service, inline=True)).state == WakeState.HELD
        await person_resumes(db, tmp_path, monkeypatch, w)
        return service
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    if lost == "stopping":
        stop_every_container(w.cluster.resources["pod"])
        await past_the_open_call(db, w)
        await sweep(w)
    return service


GIVEN_BACK = [
    f"{where}-{lost}"
    for where in ("bound", "created", "ready")
    for lost in ("vanished", "drained", "stopping", "no-volume")
] + ["image"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("end", "lane"),
    [("cancelled", "stateless"), ("approved", "pinned")],
    ids=["cancelled", "approved"],
)
@pytest.mark.parametrize("how", GIVEN_BACK)
async def test_a_job_whose_first_wake_was_given_back_is_deleted_later(
    db, monkeypatch, tmp_path, how, end, lane
):
    """The Pod of the first wake was lost, the job woke again and worked. Its
    end and its Delete are those of any other job."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=True)
    service = await given_back(db, w, monkeypatch, tmp_path, how)
    await wakes(db, w, service)
    assert len(w.restore.created) == 2
    controls = await end_controls(db, w, commands_on=False)

    await ends(db, w, controls, end, monkeypatch, tmp_path)

    assert_only_its_volume_is_left(w, await context_of(db, w))
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None and w.cluster.resources == {}


async def ends(db, w, controls, end, monkeypatch, tmp_path):
    if end == "cancelled":
        await cancel(db, w, controls)
    else:
        # Its agent, or the Resume, left it in another status.
        await db.execute(
            "UPDATE jobs SET status='pending_review' WHERE id=$1", w.job_id
        )
        await finishes(db, w, end, monkeypatch, tmp_path)
        await past_the_snapshot_hold(db, w)
    await sweep(w)


def hands_over_without_a_place(monkeypatch):
    """The hand-over of a creation as older versions of the orchestrator did
    it: its clean-up record names no place."""
    convert = PostgresDB.convert_cancelled_workspace_creation_to_cleanup_intent

    async def older(self, *args, **kwargs):
        kwargs.pop("resource_location", None)
        return await convert(self, *args, **kwargs)

    monkeypatch.setattr(
        PostgresDB, "convert_cancelled_workspace_creation_to_cleanup_intent", older
    )
    return lambda: monkeypatch.setattr(
        PostgresDB, "convert_cancelled_workspace_creation_to_cleanup_intent", convert
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("left", ["nothing", "pod", "pvc", "service", "unclear"])
async def test_a_record_without_a_place_needs_everything_of_the_job_gone(
    db, monkeypatch, tmp_path, left
):
    """Written before the place was recorded. Delete looks at the names of
    the job where the workspaces are today, and only an answer that nothing
    is there counts."""
    w = await job_asleep(db, monkeypatch, lane="stateless", volume=True)
    todays_version = hands_over_without_a_place(monkeypatch)
    service = await given_back(db, w, monkeypatch, tmp_path, "created-drained")
    todays_version()
    [record] = await cleanup_intents_of(db, w, w.restore.created[0])
    assert (record["resource_location"], record["result_kind"]) == (None, "settled")
    await wakes(db, w, service)
    there = dict(w.cluster.resources)
    controls = await end_controls(db, w, commands_on=False)
    await ends(db, w, controls, "cancelled", monkeypatch, tmp_path)
    assert w.cluster.resources == {}

    if left == "unclear":
        read = w.provisioner._core_api.read_namespaced_persistent_volume_claim
        real = read.side_effect
        read.side_effect = ApiException(status=500, reason="Internal Server Error")
        await still_ending(db, w, controls)
        read.side_effect = real
    elif left != "nothing":
        w.cluster.resources[left] = there[left]
        # Delete would take the volume along; this one cannot be deleted.
        going = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
        going.side_effect = ApiException(status=500, reason="Internal Server Error")
        await still_ending(db, w, controls)
        del w.cluster.resources[left]

    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None


# =============================================================================
# Waiting for a Pod or a claim that is still going
# =============================================================================


@pytest.mark.asyncio
async def test_a_vanished_pod_whose_claim_is_still_there_ends_with_its_claim(
    db, monkeypatch, caplog
):
    """Bound, not in the job's record: the Pod object is gone, its volume is
    not. The first pass takes the volume, and the creation waits for that.
    (Without a snapshot store: the volume does not wait for a save.)"""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    w.snapshots.is_available = False
    await wake_stops(db, w, "bound")
    vanishes(w, claim=False)
    going = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
    real = going.side_effect

    def is_still_going(**_kwargs):
        w.cluster.resources["pvc"].metadata.deletion_timestamp = datetime.now(
            timezone.utc
        )

    going.side_effect = is_still_going
    monkeypatch.setattr(provisioner_module, "_TERMINAL_PVC_ABSENCE_WAIT_SECONDS", 0.1)
    controls = await end_controls(db, w, commands_on=False)

    await cancel(db, w, controls)
    await past_the_open_call(db, w)
    await sweep(w)

    await still_ending(db, w, controls)
    assert "AttributeError" not in caplog.text
    del w.cluster.resources["pvc"]
    going.side_effect = real
    await lease_has_passed(db, w)
    await sweep(w)
    await sweep(w)
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("state", "answer"),
    [
        ("bound", WakeState.WAKING),
        ("created", WakeState.RELEASING),
        ("ready", WakeState.RELEASING),
    ],
)
async def test_a_wake_waits_uncounted_for_a_pod_that_stops_slowly(
    db, monkeypatch, state, answer
):
    """The lost Pod counts once, not again for each look while it stops."""
    monkeypatch.setattr(suspension_module, "RESTORE_POD_RETIREMENT_TIMEOUT_SECONDS", 1)
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    await wake_stops(db, w, state)
    pod = w.cluster.resources["pod"]
    pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
    service = suspension_for(db, w, FakeExtract(db))

    for look in range(4):
        await step_past_the_restore_backoff(db, w)
        assert await wake(db, w, service, inline=True) == WakeResult(
            answer if look else WakeState.WAKING
        )
        restore = (await context_of(db, w))["workspace_restore"]
        assert (restore["attempts"], restore["held"]) == (1, False)
        assert w.cluster.resources["pod"] is pod
    [creation] = await restore_reservations(db, w)
    assert creation["cancel_requested_at"] is not None

    stop_every_container(pod)
    await past_the_open_call(db, w)
    await sweep(w)
    await wakes(db, w, service)
    assert len(w.restore.created) == 2


async def waits_for_its_last_pod(db, w, monkeypatch):
    """The wake's unpublished Pod is being deleted and does not stop; the first
    look counted it and gave it up. Returns that Pod."""
    await wake_stops(db, w, "bound")
    pod = w.cluster.resources["pod"]
    pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
    pod.spec.node_name = "node-7"
    with monkeypatch.context() as short:
        short.setattr(suspension_module, "RESTORE_POD_RETIREMENT_TIMEOUT_SECONDS", 1)
        await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    [creation] = await restore_reservations(db, w)
    assert creation["cancel_requested_at"] is not None
    assert creation["settled_at"] is None
    return pod


def the_guard(db, w):
    return db.workspace_runtime_mutation_lock(
        str(w.job_id), owner_kind="job", scope="workspace_container", wait=False
    )


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("claim", ["present", "replaced"])
async def test_a_job_that_waits_for_its_last_pod_can_be_cancelled(
    db, monkeypatch, lane, claim
):
    """No look at the Pod holds the guard that the end needs."""
    w = await job_asleep(db, monkeypatch, lane=lane, volume=True)
    pod = await waits_for_its_last_pod(db, w, monkeypatch)
    if claim == "replaced":
        lose_the_claim(w, "replaced")
    there = w.cluster.resources["pvc"].metadata.uid
    service = suspension_for(db, w, FakeExtract(db))
    controls = await end_controls(db, w, commands_on=lane == "stateless")

    for _ in range(3):
        look = asyncio.create_task(wake(db, w, service, inline=True))
        await asyncio.sleep(0.5)
        async with the_guard(db, w) as free:
            assert free
        assert await look == WakeResult(WakeState.WAKING)
        restore = (await context_of(db, w))["workspace_restore"]
        assert (restore["attempts"], restore["held"]) == (1, False)
    look = asyncio.create_task(wake(db, w, service, inline=True))
    await asyncio.sleep(0.5)
    asyncio.get_running_loop().call_later(2, stop_every_container, pod)
    await cancel(db, w, controls)
    await look

    await past_the_open_call(db, w)
    await sweep(w)
    [creation] = await restore_reservations(db, w)
    assert (creation["phase"], creation["result_kind"]) == ("aborted", "aborted")
    assert {k: r.metadata.uid for k, r in w.cluster.resources.items()} == {"pvc": there}
    assert (await delete(db, w, controls))["status"] == "deleted"
    # The job's own volume goes with it, another one stays.
    assert ("pvc" in w.cluster.resources) is (claim == "replaced")


@pytest.mark.asyncio
@pytest.mark.parametrize("ends", ["stops", "vanishes", "never-scheduled"])
async def test_a_wake_goes_on_by_itself_when_its_last_pod_has_stopped(
    db, monkeypatch, ends
):
    """The next look finishes the creation, without the background clean-up."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    pod = await waits_for_its_last_pod(db, w, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db))
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    if ends == "stops":
        stop_every_container(pod)
    elif ends == "vanishes":
        vanishes(w, claim=False)
    else:
        pod.spec.node_name, pod.status.phase = None, "Pending"
        pod.status.container_statuses = None

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert "pod" not in w.cluster.resources
    restore = (await context_of(db, w))["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    await wakes(db, w, service)
    assert len(w.restore.created) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("pod_is", ["running", "gone"])
async def test_the_clean_up_waits_once_for_a_pod_that_does_not_stop(
    db, monkeypatch, pod_is
):
    """It holds the guard that Cancel needs: no second wait for the same Pod."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    pod = await waits_for_its_last_pod(db, w, monkeypatch)
    await past_the_open_call(db, w)
    stops = w.provisioner._wait_for_exact_workspace_pod_terminal
    second = AsyncMock(return_value=pod_is == "gone")

    async def wait_shortly(owner, *, expected_runtime_incarnation, timeout):
        if pod_is == "gone":
            vanishes(w, claim=False)
        return await stops(
            owner,
            expected_runtime_incarnation=expected_runtime_incarnation,
            timeout=0.1,
        )

    with monkeypatch.context() as short:
        short.setattr(
            w.provisioner, "_wait_for_exact_workspace_pod_terminal", wait_shortly
        )
        short.setattr(w.provisioner, "_wait_for_exact_workspace_pod_absent", second)
        await sweep(w)

    second.assert_not_awaited()
    [creation] = await restore_reservations(db, w)
    if pod_is == "gone":
        assert creation["result_kind"] == "aborted"
        return
    assert creation["settled_at"] is None and w.cluster.resources["pod"] is pod
    stop_every_container(pod)
    await past_the_open_call(db, w)
    await sweep(w)
    [creation] = await restore_reservations(db, w)
    assert creation["result_kind"] == "aborted" and "pod" not in w.cluster.resources


@pytest.mark.asyncio
@pytest.mark.parametrize("ended_by", ["the wake", "the clean-up", "cancel"])
async def test_the_wait_ends_with_its_creation(db, monkeypatch, ended_by):
    """A job that sleeps on shows no wait, and a new wait is told at once."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    pod = await waits_for_its_last_pod(db, w, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    restore = (await context_of(db, w))["workspace_restore"]
    assert restore["last_error"] == RESTORE_WAITS_FOR_LAST_POD
    assert "wait_told_at" in restore

    stop_every_container(pod)
    if ended_by == "the wake":
        await wake(db, w, service, inline=True)
    else:
        if ended_by == "cancel":
            await cancel(db, w, await end_controls(db, w, commands_on=False))
        await past_the_open_call(db, w)
        await sweep(w)

    [creation] = await restore_reservations(db, w)
    assert creation["result_kind"] == "aborted"
    ended = (await context_of(db, w))["workspace_restore"]
    assert ended == {
        **{k: v for k, v in restore.items() if k != "wait_told_at"},
        "last_error": None,
    }
    if ended_by != "cancel":
        view = container_job_lifecycle_view(await db.get_job(str(w.job_id)))
        assert (view["state"], view["reason_code"]) == ("suspended", None)
    assert await note_wait_for_last_pod(db, job_id=str(w.job_id)) is (
        ended_by != "cancel"
    )


@pytest.mark.asyncio
async def test_a_last_pod_that_cannot_be_read_is_asked_again(db, monkeypatch):
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    pod = await waits_for_its_last_pod(db, w, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db))
    read = w.provisioner._core_api.read_namespaced_pod
    reads, read.side_effect = read.side_effect, ApiException(status=500)
    monkeypatch.setattr(
        w.provisioner,
        "request_workspace_creation_cancellation",
        AsyncMock(side_effect=AssertionError("the guard is not taken")),
    )

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    read.side_effect = reads
    restore = (await context_of(db, w))["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, False)
    assert w.cluster.resources["pod"] is pod


@pytest.mark.asyncio
async def test_the_wait_for_the_last_pod_is_told_and_shown(db, monkeypatch, caplog):
    """One WARNING names the Pod and its node when the wait begins, and one an
    hour later; the job's page says that the workspace waits."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    pod = await waits_for_its_last_pod(db, w, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db))

    def told():
        lines = [r.getMessage() for r in caplog.records if "last Pod" in r.getMessage()]
        for line in lines:
            assert str(w.job_id) in line and pod.metadata.uid in line
            assert w.owner.pod_name in line and "node node-7" in line
        return len(lines)

    async def shown():
        view = container_job_lifecycle_view(await db.get_job(str(w.job_id)))
        return view and (view["state"], view["reason_code"])

    caplog.set_level("WARNING", logger=suspension_module.__name__)
    assert (told(), await shown()) == (0, ("suspended", None))
    for _ in range(3):
        await wake(db, w, service, inline=True)
        assert (told(), await shown()) == (1, ("suspended", "last_pod_stopping"))

    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_restore,wait_told_at}',"
        "to_jsonb(now() - interval '61 minutes')) WHERE id=$1",
        w.job_id,
    )
    for _ in range(2):
        await wake(db, w, service, inline=True)
        assert told() == 2

    stop_every_container(pod)
    await wake(db, w, service, inline=True)
    await wakes(db, w, service)
    assert (told(), await shown()) == (2, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["created", "ready"])
async def test_a_receipt_for_a_pod_that_is_only_gone_is_logged_once(
    db, monkeypatch, caplog, state
):
    """Nothing showed that its containers stopped, so an administrator can
    find which Pod that was."""
    w = await job_asleep(db, monkeypatch, lane="pinned", volume=True)
    await wake_stops(db, w, state)
    vanishes(w, claim=False)
    controls = await end_controls(db, w, commands_on=False)
    caplog.set_level("INFO", logger=provisioner_module.__name__)

    await cancel(db, w, controls)
    await past_the_open_call(db, w)
    await sweep(w)
    await sweep(w)

    [pod] = w.restore.created
    told = [r for r in caplog.records if "is gone, and nothing showed" in r.message]
    assert [
        (r.levelname, pod in r.message, str(w.job_id) in r.message) for r in told
    ] == [("INFO", True, True)]
    await ended_and_deleted(db, w, controls)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["refused", "created", "awake"])
async def test_approval_on_the_stateless_lane_with_completion_commands(
    db, monkeypatch, tmp_path, state
):
    """The approval closes the job's row in the worker queue first."""
    w = await job_asleep(db, monkeypatch, lane="stateless", volume=True)
    await db.execute(
        "INSERT INTO run_queue (unit_id, unit_kind, state, lease_token, input_seq, "
        "consumed_seq) VALUES ($1, 'worker_batch', 'done', 3, 1, 1) "
        "ON CONFLICT (unit_id) DO NOTHING",
        w.job_id,
    )
    if state == "awake":
        await wakes(db, w, suspension_for(db, w, FakeExtract(db)))
    else:
        await wake_stops(db, w, state)
    before = await db.fetchval(
        "SELECT lease_token FROM run_queue WHERE unit_id=$1", w.job_id
    )

    await finishes(db, w, "approved-cmds", monkeypatch, tmp_path)

    row = await db.fetchrow(
        "SELECT state, lease_token FROM run_queue WHERE unit_id=$1", w.job_id
    )
    assert (row["state"], row["lease_token"]) == ("done", before + 1)
    await past_the_open_call(db, w)
    await past_the_snapshot_hold(db, w)
    await sweep(w)
    controls = await end_controls(db, w, commands_on=True)
    assert_only_its_volume_is_left(w, await context_of(db, w))
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None and w.cluster.resources == {}
