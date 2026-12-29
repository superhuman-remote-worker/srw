"""End and Delete take a start of a Session that ran before, while it is open.

A Pod that waits for room, or that stopped for good when nobody looked, never
gets Ready, and an End that waits for it helps nobody. The files are on the
volume, and nobody has worked in this Pod. It is the start after a Resume, or
the one that replaced the Pod of a waiting Session. That Session's queue may be
parked with a message that nobody answered.

Only the SSH-bearing stages, the snapshot store and the cluster are fakes.
"""

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.stale_agent_detector import (
    retry_initial_creation_retirement,
)
from orchestrator.services.thread_retirement import (
    ThreadRetirementOperations,
    end_thread_flow,
)
from tests import test_session_start_that_missed_its_time_real_postgres as stuck
from tests import test_session_that_was_never_ready_real_postgres as never_ready
from tests import test_stateless_claimed_creation_end_real_postgres as claimed
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_protocol_real_postgres as release
from tests import test_stateless_resume_followed_in_background_real_postgres as followed

actor = followed.actor
database = followed.database
postgres_url = followed.postgres_url
startup_tracking = followed.startup_tracking
ensure_once = followed.ensure_once
last_creation = followed.last_creation
volume_uid = never_ready.volume_uid

END_OR_DELETE = pytest.mark.parametrize(
    "permanent", [False, True], ids=["end", "delete"]
)


# What the Session went through before this start.


async def resumed(database, actor, monkeypatch):
    return await followed.resumed_start(database, actor, monkeypatch)


async def slept(database, actor, monkeypatch):
    case = await followed.slept(database, actor, monkeypatch)
    await followed.ended_and_resumed(case, database, actor, monkeypatch)
    return case


async def parked(database, actor, monkeypatch):
    """Its Pod ended while it waited, and the next message got it this one."""
    return await stuck.replaced(database, actor, monkeypatch)


async def given_back(database, actor, monkeypatch):
    """That one missed its time, and one more message got it this one."""
    case = await stuck.missed(database, actor, monkeypatch)
    before, pods = await last_creation(database, case), case.cluster.pod_create_calls
    case.cluster.full = True
    assert await stuck.message(case, database, "and now?") == "parked"
    assert case.cluster.pod_create_calls == pods + 1
    assert (await stuck.creations(database, case))[-2:] == [
        (str(before["pod_uid"]), "aborted"),
        (case.cluster.objects["pod"].metadata.uid, None),
    ]
    return case


async def stopped_and_replaced(database, actor, monkeypatch):
    """The Pod of the start after the Resume stopped before it was ready."""
    case = await resumed(database, actor, monkeypatch)
    await its_pod_stopped(case, database)
    pods = case.cluster.pod_create_calls
    await ensure_once(case, database)
    assert case.cluster.pod_create_calls == pods + 1
    return case


# How far this start got.


async def waits_for_room(case, database):
    (scheduled,) = case.cluster.objects["pod"].status.conditions
    scheduled.reason = "Unschedulable"
    await ensure_once(case, database)
    return "waiting_capacity"


async def pulls_its_image(case, database):
    pod = case.cluster.objects["pod"]
    pod.spec.node_name = "node8"
    pod.status.conditions = [followed.pod_condition("PodScheduled")]
    await ensure_once(case, database)
    return "starting"


async def its_pod_stopped(case, database):
    """For good, and nobody has looked since."""
    pod = case.cluster.objects["pod"]
    pod.spec.node_name = "node8"
    pod.status.conditions = [followed.pod_condition("PodScheduled")]
    followed.network_check_failed(case, exit_code=1)
    return "observing"


async def stop(case, database, *, permanent, force=False):
    """End or Delete. ``force`` is the person's yes to what the page asked."""
    if permanent:
        case.dependencies = replace(
            case.dependencies,
            snapshot_service=SimpleNamespace(
                is_available=True, delete_snapshot=AsyncMock(return_value=True)
            ),
        )
    return await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=permanent,
        force=force,
        abandon_uploads=force,
        dependencies=case.dependencies,
    )


async def refused(case, database, *, status, **how):
    """Nothing is given up. Returns what the answer says."""
    before = await database.get_thread(case.thread_id)
    clean_ups = await never_ready.clean_ups(case, database)
    with pytest.raises(HTTPException) as refusal:
        await stop(case, database, **how)
    assert refusal.value.status_code == status, refusal.value.detail
    assert "pod" in case.cluster.objects
    assert volume_uid(case) == case.pvc_uid
    after = await database.get_thread(case.thread_id)
    assert after["status"] == before["status"] != "ended"
    assert await never_ready.clean_ups(case, database) == clean_ups
    return refusal.value.detail


async def has_a_message(case, database):
    return await database.fetchval(
        "SELECT COALESCE(input_seq > COALESCE(consumed_seq, 0), FALSE) "
        "FROM run_queue WHERE unit_id=$1::uuid",
        case.thread_id,
    )


async def stopped_by_its_person(case, database, *, permanent):
    """The page asks about a message without an answer, and the person says yes."""
    asked = await has_a_message(case, database)
    if asked:
        detail = await refused(case, database, status=409, permanent=permanent)
        assert detail["code"] == "stateless_end_busy"
    return await stop(case, database, permanent=permanent, force=asked)


async def assert_it_stopped(case, database, *, permanent):
    if permanent:
        assert case.cluster.objects == {}
        assert await database.get_thread(case.thread_id) is None
        return
    assert "pod" not in case.cluster.objects
    assert volume_uid(case) == case.pvc_uid
    assert (await database.get_thread(case.thread_id))["status"] == "ended"
    creation = await last_creation(database, case)
    assert creation["result_kind"] == "aborted"
    assert (await never_ready.clean_ups(case, database))[-1] == (
        str(creation["pod_uid"]),
        "preserve",
        "settled",
    )


async def assert_it_goes_on_as_before(case, database, actor, monkeypatch):
    """A Resume takes the volume, and a later Delete knows the end of each Pod."""
    stuck.ready_from_now_on(case, monkeypatch)
    await end_resume.resume_until_ready(case, database, actor)
    assert volume_uid(case) == case.pvc_uid
    for permanent in (False, True):
        force = await has_a_message(case, database)
        await stop(case, database, permanent=permanent, force=force)
    await assert_it_stopped(case, database, permanent=True)


@pytest.mark.asyncio
@END_OR_DELETE
@pytest.mark.parametrize(
    ("before", "start"),
    [
        (resumed, waits_for_room),
        (resumed, pulls_its_image),
        (resumed, its_pod_stopped),
        (slept, waits_for_room),
        (stopped_and_replaced, waits_for_room),
        (parked, waits_for_room),
        (parked, pulls_its_image),
        (given_back, waits_for_room),
        (given_back, pulls_its_image),
    ],
)
async def test_an_open_start_can_be_ended_and_deleted(
    database, actor, monkeypatch, startup_tracking, before, start, permanent
):
    case = await before(database, actor, monkeypatch)
    state = await start(case, database)
    creation = await last_creation(database, case)
    assert creation["startup_state"] == state
    assert (creation["scheduled_at"] is not None) == (start is pulls_its_image)
    pods = case.cluster.pod_create_calls

    assert await stopped_by_its_person(case, database, permanent=permanent) == {
        "status": "deleted" if permanent else "ended"
    }

    await assert_it_stopped(case, database, permanent=permanent)
    assert case.cluster.pod_create_calls == pods
    if not permanent:
        await assert_it_goes_on_as_before(case, database, actor, monkeypatch)


@pytest.mark.asyncio
@END_OR_DELETE
@pytest.mark.parametrize("start", [waits_for_room, pulls_its_image])
async def test_without_a_volume_one_that_never_ran_can_be_stopped_too(
    database, actor, monkeypatch, startup_tracking, start, permanent
):
    """End takes it as a first start: nothing of this Session ever ran."""
    case = await never_ready.without_a_volume(database, actor, monkeypatch)
    await followed.ended_and_resumed(case, database, actor, monkeypatch)
    await start(case, database)
    assert case.pvc_uid is None

    assert await stop(case, database, permanent=permanent) == {
        "status": "deleted" if permanent else "ended"
    }

    await assert_it_stopped(case, database, permanent=permanent)


@pytest.mark.asyncio
@END_OR_DELETE
async def test_an_unanswered_message_is_asked_about(
    database, actor, monkeypatch, startup_tracking, permanent
):
    """The start could still answer it."""
    case = await resumed(database, actor, monkeypatch)
    await claimed.write(database, case)
    assert await has_a_message(case, database)

    assert await stopped_by_its_person(case, database, permanent=permanent) == {
        "status": "deleted" if permanent else "ended"
    }

    await assert_it_stopped(case, database, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("before", [resumed, parked])
async def test_a_delete_names_the_files_that_it_would_remove(
    database, actor, monkeypatch, startup_tracking, before
):
    """They were not uploaded and are on the volume. ``parked``: its first
    question is about the message, and the yes to it removes them, too."""
    case = await before(database, actor, monkeypatch)
    assert await database.change_thread_cloud_uploads_lost(
        case.thread_id, lambda *_: [release.PUT_ASIDE]
    )

    if before is parked:
        detail = await refused(case, database, status=409, permanent=True)
        assert detail["code"] == "stateless_end_busy"
    else:
        with pytest.raises(HTTPException) as asked:
            await stop(case, database, permanent=True)
        detail = asked.value.detail
        assert (asked.value.status_code, detail["code"], detail["stopped"]) == (
            409,
            "cloud_uploads_pending",
            True,
        )
        await assert_it_stopped(case, database, permanent=False)
    assert detail["folders"] == [release.PUT_ASIDE]
    assert release.PUT_ASIDE["kept_in"] in detail["message"]

    answer = await stop(case, database, permanent=True, force=True)
    assert answer == release.DELETED_WITH_FILES_PUT_ASIDE
    await assert_it_stopped(case, database, permanent=True)


@pytest.mark.asyncio
@END_OR_DELETE
async def test_a_message_that_is_being_delivered_keeps_the_session(
    database, actor, monkeypatch, startup_tracking, permanent
):
    case = await resumed(database, actor, monkeypatch)
    await claimed.write(database, case)
    assert await claimed.claim_now(database, case.thread_id) is not None

    detail = await refused(case, database, status=503, permanent=permanent, force=True)

    assert "still starting" in detail


def after(monkeypatch, owner, name, act, *, time=1):
    """``act`` runs once, right after ``owner.name`` answered (the ``time``-th
    time)."""
    original, answers, done = getattr(owner, name), [], []

    async def then(*args, **kwargs):
        answer = await original(*args, **kwargs)
        answers.append(answer)
        if len(answers) == time:
            await act()
            done.append(True)
        return answer

    monkeypatch.setattr(owner, name, then)
    return done


async def ready_now(case, database):
    """Another process sees the Ready Pod, without the lock that End holds."""
    followed.the_pod_became_ready(case)
    await ensure_session_workspace(
        case.thread_id,
        db=database,
        provisioner=case.provisioner,
        suspension=case.suspension,
        _workspace_lifecycle_lock_held=True,
    )
    return (await followed.workspace_of(database, case))["status"] == "ready"


LOOK = "capture_retained_stateless_startup_attention_retirement"
BEGIN = "begin_stateless_thread_workspace_retirement"


@pytest.mark.asyncio
@pytest.mark.parametrize("before", [resumed, parked])
@pytest.mark.parametrize(
    ("permanent", "look"),
    [(False, 1), (True, 1), (True, 2)],
    ids=["end", "delete", "end_of_the_delete"],
)
async def test_a_start_that_got_ready_first_is_stopped_as_a_ready_one(
    database, actor, monkeypatch, startup_tracking, before, permanent, look
):
    """A Delete looks once more when it makes its End, so it can go on."""
    case = await before(database, actor, monkeypatch)
    yes = await has_a_message(case, database)

    async def it_gets_ready():
        assert await ready_now(case, database)

    looked = after(monkeypatch, type(case.provisioner), LOOK, it_gets_ready, time=look)
    if permanent == (look == 2):
        await refused(case, database, status=503, permanent=permanent, force=yes)
        assert looked
        workspace = await followed.workspace_of(database, case)
        assert workspace["status"] == "ready"

    assert await stop(case, database, permanent=permanent, force=yes) == {
        "status": "deleted" if permanent else "ended"
    }
    assert looked
    assert (await last_creation(database, case))["result_kind"] == "settled"
    assert "pod" not in case.cluster.objects
    assert volume_uid(case) == (None if permanent else case.pvc_uid)


@pytest.mark.asyncio
@END_OR_DELETE
@pytest.mark.parametrize("before", [resumed, parked])
async def test_a_start_that_gets_ready_after_the_end_began_stays_ended(
    database, actor, monkeypatch, startup_tracking, before, permanent
):
    case = await before(database, actor, monkeypatch)
    yes = await has_a_message(case, database)

    async def it_gets_ready():
        assert not await ready_now(case, database)

    began = after(monkeypatch, type(database), BEGIN, it_gets_ready)
    assert await stop(case, database, permanent=permanent, force=yes) == {
        "status": "deleted" if permanent else "ended"
    }

    assert began
    await assert_it_stopped(case, database, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("before", [resumed, parked])
@pytest.mark.parametrize(
    ("permanent", "look"), [(False, 1), (True, 2)], ids=["end", "delete"]
)
async def test_the_deadline_passes_between_the_look_and_the_begin(
    database, actor, monkeypatch, startup_tracking, before, permanent, look
):
    """The End names what it saw, so it is asked for again. A Delete looks
    twice."""
    case = await before(database, actor, monkeypatch)
    yes = await has_a_message(case, database)

    async def the_deadline():
        await never_ready.deadline_missed_elsewhere(case, database)

    passed = after(monkeypatch, type(case.provisioner), LOOK, the_deadline, time=look)
    await refused(case, database, status=503, permanent=permanent, force=yes)
    assert passed

    assert await stop(case, database, permanent=permanent, force=yes) == {
        "status": "deleted" if permanent else "ended"
    }
    await assert_it_stopped(case, database, permanent=permanent)


@pytest.mark.asyncio
@END_OR_DELETE
@pytest.mark.parametrize("before", [resumed, parked])
async def test_an_end_while_somebody_waits_for_the_pod(
    database, actor, monkeypatch, startup_tracking, before, permanent
):
    """The person clicks while SRW looks whether the Pod gets ready."""
    case = await before(database, actor, monkeypatch)
    yes = await has_a_message(case, database)
    waits = asyncio.Event()
    wait_for_ready = case.provisioner._wait_for_ready

    async def waiting(*args, **kwargs):
        waits.set()
        return await wait_for_ready(*args, **kwargs)

    monkeypatch.setattr(case.provisioner, "_wait_for_ready", waiting)
    look = asyncio.create_task(ensure_once(case, database))
    try:
        await asyncio.wait_for(waits.wait(), 10)
        assert not look.done()
        stopped = await asyncio.wait_for(
            stop(case, database, permanent=permanent, force=yes), 30
        )
        await asyncio.wait_for(look, 30)
    finally:
        look.cancel()
        await asyncio.gather(look, return_exceptions=True)

    assert stopped == {"status": "deleted" if permanent else "ended"}
    await assert_it_stopped(case, database, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("before", [resumed, parked])
@pytest.mark.parametrize(
    "clicks",
    [(False, False), (False, True), (True, True)],
    ids=["two_ends", "end_and_delete", "two_deletes"],
)
async def test_two_at_once(
    database, actor, monkeypatch, startup_tracking, clicks, before
):
    case = await before(database, actor, monkeypatch)
    yes = await has_a_message(case, database)
    given_up = str((await last_creation(database, case))["pod_uid"])

    results = await asyncio.gather(
        *(stop(case, database, permanent=click, force=yes) for click in clicks),
        return_exceptions=True,
    )

    # The one that came second may be told to try again.
    done = [result for result in results if not isinstance(result, Exception)]
    assert done and all(
        result in ({"status": "ended"}, {"status": "deleted"}) for result in done
    ), results
    assert all(
        isinstance(result, HTTPException) and result.status_code in {409, 503}
        for result in results
        if isinstance(result, Exception)
    ), results
    kept = [
        pod
        for pod, policy, _ in await never_ready.clean_ups(case, database)
        if policy == "preserve"
    ]
    assert kept.count(given_up) == 1
    if any(clicks) and {"status": "deleted"} not in done:
        assert await stop(case, database, permanent=True) == {"status": "deleted"}
    await assert_it_stopped(case, database, permanent=any(clicks))


@pytest.mark.asyncio
@END_OR_DELETE
@pytest.mark.parametrize("before", [resumed, parked])
async def test_the_background_finishes_an_end_whose_process_died(
    database, actor, monkeypatch, startup_tracking, before, permanent
):
    """The person was asked about the message once, and is not asked again. A
    Delete had only ended the Session by then: its files are still there."""
    case = await before(database, actor, monkeypatch)
    if before is resumed:
        await claimed.write(database, case)

    async def it_dies():
        raise asyncio.CancelledError()

    with monkeypatch.context() as first:
        after(first, type(database), BEGIN, it_dies)
        with pytest.raises(asyncio.CancelledError):
            await stop(case, database, permanent=permanent, force=True)
    assert "pod" in case.cluster.objects
    (left,) = await database.list_retryable_initial_creation_retirements(limit=25)

    assert await retry_initial_creation_retirement(
        left,
        dependencies=SimpleNamespace(
            store=database,
            thread_retirement_operations=lambda: ThreadRetirementOperations(
                case.dependencies
            ),
        ),
    )

    assert await database.list_retryable_initial_creation_retirements(limit=25) == []
    await assert_it_stopped(case, database, permanent=False)
    if permanent:
        assert await stop(case, database, permanent=True) == {"status": "deleted"}
        await assert_it_stopped(case, database, permanent=True)
        return
    await assert_it_goes_on_as_before(case, database, actor, monkeypatch)


@pytest.mark.asyncio
async def test_a_delete_goes_on_from_its_own_end_that_was_cut_off(
    database, actor, monkeypatch, startup_tracking
):
    """The person clicks again before the background comes."""
    case = await parked(database, actor, monkeypatch)

    async def it_dies():
        raise asyncio.CancelledError()

    with monkeypatch.context() as first:
        after(first, type(database), BEGIN, it_dies)
        with pytest.raises(asyncio.CancelledError):
            await stop(case, database, permanent=True, force=True)

    assert await stop(case, database, permanent=True) == {"status": "deleted"}

    await assert_it_stopped(case, database, permanent=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("before", [followed.first_start, followed.resumed_start])
async def test_a_start_whose_pod_stopped_is_followed_by_an_ordinary_one(
    database, actor, monkeypatch, startup_tracking, before
):
    """Nobody ended it: the next look at the Session gets it another Pod."""
    case = await before(database, actor, monkeypatch)
    await its_pod_stopped(case, database)
    pods = case.cluster.pod_create_calls
    case.cluster.full = True
    await ensure_once(case, database)
    assert case.cluster.pod_create_calls == pods + 1

    page = await database.list_current_session_creation_candidates()
    assert [candidate.route for candidate in page.candidates] == ["retained_create"]
    assert await ready_now(case, database)
    assert volume_uid(case) == case.pvc_uid

    assert await stop(case, database, permanent=False) == {"status": "ended"}
    assert await stop(case, database, permanent=True) == {"status": "deleted"}
    await assert_it_stopped(case, database, permanent=True)
