"""A Session whose new Pod nobody looked at in time gets out of it.

The Pod of a waiting Session ended, and the next message got it another one on
the same volume. When no executor takes the queue (it is parked after an
earlier message was given up, or no slot is free), only the background looks at
the new Pod. A start that missed its time for SSH is over for good: the next
message, Retry, End or Delete finds the way out itself.

Only the SSH-bearing stages, the snapshot store and the cluster are fakes; the
admission, the claim, the workspace poll, the ensure, the background runner,
End, Resume and Delete run their production code.
"""

from datetime import datetime, timezone
from functools import partial
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator.services import stateless_input_admission
from orchestrator.services.thread_retirement import end_thread_flow
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from shared.run_queue import (
    UNIT_KIND_SESSION_TURN,
    claim_unit,
    complete_unit,
    unpark_unit,
)
from shared.session_retirement import update_stateless_claim_status
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_idle_release_real_postgres as idle
from tests import test_stateless_resume_followed_in_background_real_postgres as followed
from tests import test_stateless_workspace_upgrade_real_postgres as upgrade
from tests.test_workspace_pull_failure_real_postgres import NeverPullingCluster

actor = followed.actor
database = followed.database
postgres_url = followed.postgres_url
startup_tracking = followed.startup_tracking
metadata = followed.metadata
ensure_once = followed.ensure_once
last_creation = followed.last_creation
workspace_of = followed.workspace_of


async def park(database, case):
    """An executor gave the message up after its third failed attach."""
    updated = await database.execute(
        "UPDATE run_queue SET state='parked', park_reason='attach_failed', "
        "parked_at=now(), attach_failures=3, attempts_since_completion=3, "
        "lease_token=lease_token+3, leased_by=NULL, leased_until=NULL "
        "WHERE unit_id=$1::uuid",
        case.thread_id,
    )
    assert updated == "UPDATE 1"


def watch_volume_deletes(case, monkeypatch):
    case.volume_deletes = []
    delete = case.cluster.delete_namespaced_persistent_volume_claim

    def recording(*, name, **kwargs):
        case.volume_deletes.append(name)
        return delete(name=name, **kwargs)

    monkeypatch.setattr(
        case.cluster, "delete_namespaced_persistent_volume_claim", recording
    )


async def waiting_session(database, actor, monkeypatch, *, volume):
    case = await end_resume.ready_session(
        database, actor, monkeypatch, pvc_enabled=volume
    )
    monkeypatch.setattr(
        stateless_input_admission,
        "refuse_unavailable_session_models",
        AsyncMock(return_value=None),
    )
    await database.execute(
        "UPDATE threads SET status='awaiting_user', awaiting_user_since=now() "
        "WHERE id=$1::uuid",
        case.thread_id,
    )
    watch_volume_deletes(case, monkeypatch)
    return case


async def message(case, database, text="are you still there?"):
    """Admission stores it and asks for one look at the workspace."""
    answer, scheduled = await idle.send(database, case, text)
    assert answer["accepted"] is True and scheduled == [case.thread_id]
    await ensure_once(case, database)
    return answer["queue"]["state"]


async def answered(database, case, monkeypatch):
    """A message whose turn ended normally: the record of its claim stays."""
    claimant = upgrade.upgrade_claimant(
        database, monkeypatch, attach=upgrade.LITE_ATTACH
    )
    await idle.send(database, case, "hello")
    claim = await upgrade.claim_now(database, case.thread_id)
    await claimant.bundle(claim)
    for status in ("active", "awaiting_user"):
        assert await update_stateless_claim_status(
            database,
            thread_id=case.thread_id,
            lease_token=claim.lease_token,
            status=status,
        )
    async with database.acquire() as conn:
        state = await complete_unit(
            conn,
            unit_id=case.thread_id,
            lease_token=claim.lease_token,
            consumed_seq=claim.input_seq,
        )
    assert state == "done"
    record = metadata(await database.get_thread(case.thread_id))[
        "_stateless_active_claim"
    ]
    assert record["lease_token"] == claim.lease_token


async def replaced(
    database, actor, monkeypatch, *, queue="parked", volume=True, chatted=False
):
    """The Pod ended while the Session waited; the message got it a new one,
    which has no node yet. ``done``: no message, its browser was opened."""
    case = await waiting_session(database, actor, monkeypatch, volume=volume)
    if chatted:
        await answered(database, case, monkeypatch)
    if queue == "parked":
        await idle.send(database, case, "hello")
        await park(database, case)
    idle.pod_died(case, "terminal")
    case.cluster.full = True
    followed.use_the_real_wait(case, monkeypatch)
    with monkeypatch.context() as ended:
        # ``pod_died`` made the containers objects already.
        ended.setattr(
            case.cluster,
            "delete_namespaced_pod",
            partial(NeverPullingCluster.delete_namespaced_pod, case.cluster),
        )
        if queue == "done":
            await ensure_once(case, database)
        else:
            assert await message(case, database) == queue
    workspace = await workspace_of(database, case)
    creation = await last_creation(database, case)
    assert creation["phase"] == "runtime_bound" and creation["settled_at"] is None
    assert workspace["_runtime_creation"] == {
        "generation": str(creation["thread_runtime_generation"]),
        "mode": "create",
        "attempted": True,
        "replaces_uid": case.pod_uid,
    }
    assert workspace["_runtime_incarnation"] == str(creation["pod_uid"])
    assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"
    return case


async def missed(database, actor, monkeypatch, *, tab_open=True, **shape):
    """The row that a stuck Session has: nobody made the SSH check in its 30 s,
    and the lease of the start ran out long ago."""
    case = await replaced(database, actor, monkeypatch, **shape)
    await followed.ssh_deadline_missed(case, database)
    if tab_open:
        # Its page is open.
        await database.execute(
            "UPDATE threads SET status='active', awaiting_user_since=NULL "
            "WHERE id=$1::uuid",
            case.thread_id,
        )
    await followed.five_hours_pass(case, database)
    return case


def ready_from_now_on(case, monkeypatch):
    """The cluster has room, and each new Pod is Ready when it is looked at."""
    case.cluster.full = False
    monkeypatch.setattr(
        case.provisioner,
        "_wait_for_ready",
        followed.ready_on_wait(case, case.provisioner),
    )


async def creations(database, case):
    return [
        (str(row["pod_uid"]), row["result_kind"])
        for row in await database.fetch(
            "SELECT * FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='thread' AND owner_id=$1::uuid "
            "ORDER BY reservation_generation",
            case.thread_id,
        )
    ]


async def assert_a_new_pod_on_the_same_volume(database, case, given_back):
    """``given_back`` is gone by the clean-up that keeps the volume."""
    pod = case.cluster.objects["pod"].metadata.uid
    workspace = await workspace_of(database, case)
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == pod != given_back
    assert (await creations(database, case))[-2:] == [
        (given_back, "aborted"),
        (pod, "settled"),
    ]
    cleanup = (await end_resume.cleanup_intents(database, case.thread_id))[-1]
    assert (
        str(cleanup["runtime_incarnation"]),
        cleanup["target_disposition"],
        cleanup["resource_policy"],
        cleanup["result_kind"],
    ) == (given_back, "deleted", "preserve", "settled")
    assert case.volume_deletes == []
    if case.pvc_uid is not None:
        assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", [True, False], ids=["volume", "no_volume"])
@pytest.mark.parametrize("queue", ["parked", "queued"])
async def test_the_background_follows_the_new_pod_of_a_waiting_session(
    database, actor, monkeypatch, startup_tracking, queue, volume
):
    """``queued``: the message waits for a free executor."""
    case = await replaced(database, actor, monkeypatch, queue=queue, volume=volume)
    pods = case.cluster.pod_create_calls
    followed.the_pod_became_ready(case)

    async def is_ready():
        return (await workspace_of(database, case))["status"] == "ready"

    await followed.in_the_background(case, database, until=is_ready)

    assert (await last_creation(database, case))["result_kind"] == "settled"
    assert case.cluster.pod_create_calls == pods
    assert case.volume_deletes == []
    assert (await ensure_once(case, database)).outcome == EnsureOutcome.READY
    assert (await database.list_current_session_creation_candidates()).candidates == ()


async def by_a_message(case, database):
    assert await message(case, database, "and now?") == "parked"
    await end_resume.ensure_passes(case, database, limit=2)


async def by_retry(case, database):
    async with database.acquire() as conn:
        assert await unpark_unit(conn, unit_id=case.thread_id)
    await by_the_first_claim(case, database)


async def by_the_first_claim(case, database):
    """The executor that takes the queue polls. Without Retry it comes late:
    the only one was busy, and no message was given up."""
    async with database.acquire() as conn:
        claim = await claim_unit(
            conn,
            unit_kind=UNIT_KIND_SESSION_TURN,
            pod_name=idle.CLAIMANT_POD,
            affinity_grace_seconds=0.0,
        )
    assert claim is not None and str(claim.unit_id) == case.thread_id
    poll = idle.claimant_workspace_poll(database, case)
    for _ in range(5):
        answer = await poll()
        if answer["status"] == "ready":
            return
    raise AssertionError(answer["status"])


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", [True, False], ids=["volume", "no_volume"])
@pytest.mark.parametrize(
    ("queue", "way_out"),
    [
        ("parked", by_a_message),
        ("parked", by_retry),
        ("queued", by_the_first_claim),
    ],
)
async def test_who_asks_for_a_stuck_session_gets_it_a_new_pod(
    database, actor, monkeypatch, startup_tracking, queue, way_out, volume
):
    case = await missed(database, actor, monkeypatch, queue=queue, volume=volume)
    stuck = case.cluster.objects["pod"].metadata.uid
    pods = case.cluster.pod_create_calls
    ready_from_now_on(case, monkeypatch)

    await way_out(case, database)

    assert case.cluster.pod_create_calls == pods + 1
    await assert_a_new_pod_on_the_same_volume(database, case, stuck)


async def stopped_by_its_person(case, database, *, permanent=False):
    """End or Delete. Without a volume the page asks about the message that
    waits, as for any Session, and the person says yes."""
    stop = partial(end_resume.delete if permanent else end_resume.end, case, database)
    if case.pvc_uid is not None:
        return await stop()
    with pytest.raises(HTTPException) as asked:
        await stop()
    assert asked.value.status_code == 409
    assert asked.value.detail["code"] == "stateless_end_busy"
    return await end_thread_flow(
        case.thread_id,
        await database.get_thread(case.thread_id),
        permanent=permanent,
        force=True,
        dependencies=case.dependencies,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", [True, False], ids=["volume", "no_volume"])
@pytest.mark.parametrize("tab_open", [True, False], ids=["tab_open", "tab_closed"])
async def test_a_stuck_session_can_be_ended_and_resumed(
    database, actor, monkeypatch, startup_tracking, tab_open, volume
):
    case = await missed(database, actor, monkeypatch, volume=volume, tab_open=tab_open)
    ready_from_now_on(case, monkeypatch)

    assert await stopped_by_its_person(case, database) == {"status": "ended"}

    assert "pod" not in case.cluster.objects
    assert case.volume_deletes == []
    await end_resume.resume_until_ready(case, database, actor)
    if volume:
        assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", [True, False], ids=["volume", "no_volume"])
async def test_a_stuck_session_can_be_deleted_at_once(
    database, actor, monkeypatch, startup_tracking, volume
):
    case = await missed(database, actor, monkeypatch, volume=volume)
    ready_from_now_on(case, monkeypatch)

    assert await stopped_by_its_person(case, database, permanent=True) == {
        "status": "deleted"
    }

    assert case.cluster.objects == {}
    assert await database.get_thread(case.thread_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["message", "end", "delete"])
@pytest.mark.parametrize("queue", ["done", "queued"])
async def test_an_answered_message_does_not_keep_a_session_stuck(
    database, actor, monkeypatch, startup_tracking, queue, then
):
    """Nothing gave up here: the last turn ended normally, and the record of
    its claim is still there."""
    case = await missed(database, actor, monkeypatch, queue=queue, chatted=True)
    stuck = case.cluster.objects["pod"].metadata.uid
    row = metadata(await database.get_thread(case.thread_id))
    unit = await upgrade.queue_row(database, case.thread_id)
    assert unit["state"] == queue
    assert row["_stateless_active_claim"]["lease_token"] == unit["lease_token"]
    ready_from_now_on(case, monkeypatch)

    if then == "message":
        assert await message(case, database, "and now?") == "queued"
        await end_resume.ensure_passes(case, database, limit=2)
        await assert_a_new_pod_on_the_same_volume(database, case, stuck)
        return
    assert await stopped_by_its_person(case, database, permanent=then == "delete") == {
        "status": "deleted" if then == "delete" else "ended"
    }
    assert "pod" not in case.cluster.objects
    if then == "delete":
        assert case.cluster.objects == {}
        return
    assert case.volume_deletes == []
    await end_resume.resume_until_ready(case, database, actor)
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid


@pytest.mark.asyncio
@pytest.mark.parametrize("volume", [True, False], ids=["volume", "no_volume"])
@pytest.mark.parametrize("then", ["ready", "end", "delete"])
async def test_the_first_start_of_a_session_is_made_again_too(
    database, actor, monkeypatch, startup_tracking, then, volume
):
    """No Pod ended here: the start itself was not looked at in time."""
    case = await followed.first_start(database, actor, monkeypatch, pvc_enabled=volume)
    watch_volume_deletes(case, monkeypatch)
    await followed.ssh_deadline_missed(case, database)
    stuck = case.cluster.objects["pod"].metadata.uid
    if then == "ready":
        ready_from_now_on(case, monkeypatch)
        passes = await end_resume.ensure_passes(case, database, limit=3)
        assert passes[-1].outcome == EnsureOutcome.READY
        await assert_a_new_pod_on_the_same_volume(database, case, stuck)
        return
    # The second one is not Ready either, and the person has had enough.
    case.cluster.full = True
    await ensure_once(case, database)
    assert case.cluster.objects["pod"].metadata.uid != stuck
    page = await database.list_current_session_creation_candidates()
    assert [candidate.route for candidate in page.candidates] == ["retained_create"]
    if then == "end":
        assert await end_resume.end(case, database) == {"status": "ended"}
        assert "pod" not in case.cluster.objects
        assert case.volume_deletes == []
        case.cluster.full = False
        ready_from_now_on(case, monkeypatch)
        await end_resume.resume_until_ready(case, database, actor)
        return
    assert await end_resume.delete(case, database) == {"status": "deleted"}
    assert case.cluster.objects == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["message", "delete"])
async def test_a_resumed_start_that_missed_its_time_needs_no_end(
    database, actor, monkeypatch, startup_tracking, then
):
    case = await followed.resumed_start(database, actor, monkeypatch)
    watch_volume_deletes(case, monkeypatch)
    await followed.ssh_deadline_missed(case, database)
    stuck = case.cluster.objects["pod"].metadata.uid
    ready_from_now_on(case, monkeypatch)
    if then == "delete":
        assert await end_resume.delete(case, database) == {"status": "deleted"}
        assert case.cluster.objects == {}
        return

    passes = await end_resume.ensure_passes(case, database, limit=3)

    assert passes[-1].outcome == EnsureOutcome.READY
    await assert_a_new_pod_on_the_same_volume(database, case, stuck)
    # Its history is an ordinary one afterwards.
    assert await end_resume.end(case, database) == {"status": "ended"}
    assert await end_resume.delete(case, database) == {"status": "deleted"}
    assert case.cluster.objects == {}


@pytest.mark.asyncio
async def test_an_upgrade_that_missed_its_time_still_knows_what_to_copy(
    database, actor, monkeypatch, startup_tracking
):
    """The new workspace of an upgraded Session gets the files of its old one
    when it is Ready; the first Pod never was."""
    case = await upgrade.upgraded_create(
        database, actor, monkeypatch, first_wait="not_ready"
    )
    case.suspension = SimpleNamespace(_extract_snapshot=AsyncMock())
    watch_volume_deletes(case, monkeypatch)
    before = await workspace_of(database, case)
    assert before["seed_from"]["backend"] == "virtual"
    await followed.ssh_deadline_missed(case, database)
    ready_from_now_on(case, monkeypatch)

    passes = await end_resume.ensure_passes(case, database, limit=3)

    assert passes[-1].outcome == EnsureOutcome.READY
    await assert_a_new_pod_on_the_same_volume(database, case, case.pod_uid)
    after = await workspace_of(database, case)
    for kept in ("seed_from", "upgrade_config"):
        assert after[kept] == before[kept]


@pytest.mark.asyncio
async def test_starts_that_miss_their_time_in_a_row_wait_longer_each_time(
    database, actor, monkeypatch, startup_tracking
):
    case = await missed(database, actor, monkeypatch)
    pods = case.cluster.pod_create_calls
    case.cluster.full = True
    await ensure_once(case, database)
    assert case.cluster.pod_create_calls == pods + 1

    await followed.ssh_deadline_missed(case, database)
    second = await last_creation(database, case)
    for _ in range(3):
        await ensure_once(case, database)
    assert case.cluster.pod_create_calls == pods + 1
    assert (await last_creation(database, case))["id"] == second["id"]

    # The pause after the second one in a row is 15 seconds.
    await followed.changed_by_hand(
        database,
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET startup_attention_at=startup_attention_at - interval '16 seconds' "
        "WHERE id=$1",
        second["id"],
    )
    ready_from_now_on(case, monkeypatch)
    await end_resume.ensure_passes(case, database, limit=3)
    assert case.cluster.pod_create_calls == pods + 2
    await assert_a_new_pod_on_the_same_volume(database, case, str(second["pod_uid"]))


@pytest.mark.asyncio
async def test_a_give_back_that_was_cut_off_goes_on(
    database, actor, monkeypatch, startup_tracking
):
    """The orchestrator stopped after it had written the next creation, before
    the clean-up of the Pod began."""
    case = await missed(database, actor, monkeypatch)
    stuck = case.cluster.objects["pod"].metadata.uid
    pods = case.cluster.pod_create_calls
    ready_from_now_on(case, monkeypatch)
    with monkeypatch.context() as stopped:
        stopped.setattr(
            case.provisioner,
            "_delete_prepared_terminal_workspace_runtime",
            AsyncMock(side_effect=RuntimeError("the orchestrator stopped")),
        )
        await ensure_once(case, database)
    marker = (await workspace_of(database, case))["_runtime_creation"]
    assert (marker["attempted"], marker["replaces_uid"]) == (False, stuck)
    assert case.cluster.objects["pod"].metadata.uid == stuck

    await end_resume.ensure_passes(case, database, limit=3)

    assert case.cluster.pod_create_calls == pods + 1
    await assert_a_new_pod_on_the_same_volume(database, case, stuck)


@pytest.mark.asyncio
async def test_a_pod_that_stops_slowly_is_waited_for(
    database, actor, monkeypatch, startup_tracking
):
    """The pass that gives the start back ends before the Pod's processes do."""
    case = await missed(database, actor, monkeypatch)
    pods = case.cluster.pod_create_calls
    stuck = case.cluster.objects["pod"]
    delete = case.cluster.delete_namespaced_pod

    def asked(*, name, body=None, **kwargs):
        stuck.metadata.deletion_timestamp = datetime.now(timezone.utc)

    with monkeypatch.context() as slow:
        slow.setattr(case.cluster, "delete_namespaced_pod", asked)
        slow.setattr(
            case.provisioner,
            "_wait_for_exact_workspace_pod_terminal",
            AsyncMock(return_value=False),
        )
        for _ in range(3):
            await ensure_once(case, database)
        assert case.cluster.objects["pod"] is stuck
        assert stuck.metadata.deletion_timestamp is not None
        assert case.cluster.pod_create_calls == pods

    delete(name=stuck.metadata.name)
    # That made the containers objects, and the background deletes the Pod too.
    monkeypatch.setattr(
        case.cluster,
        "delete_namespaced_pod",
        partial(NeverPullingCluster.delete_namespaced_pod, case.cluster),
    )
    # The background finishes the clean-up that the message began. It looks
    # again half a minute after the last try.
    await database.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET next_attempt_at=now() WHERE owner_id=$1::uuid AND settled_at IS NULL",
        case.thread_id,
    )
    await case.provisioner.reconcile_pending_workspace_cleanup_intents(limit=25)
    assert "pod" not in case.cluster.objects
    ready_from_now_on(case, monkeypatch)
    await end_resume.ensure_passes(case, database, limit=3)

    assert case.cluster.pod_create_calls == pods + 1
    await assert_a_new_pod_on_the_same_volume(database, case, stuck.metadata.uid)


@pytest.mark.asyncio
@pytest.mark.parametrize("no_longer", ["ended", "asleep", "another_pod", "a_volume"])
async def test_what_ends_the_following_of_such_a_start(
    database, actor, monkeypatch, startup_tracking, no_longer
):
    case = await replaced(database, actor, monkeypatch)
    page = await database.list_current_session_creation_candidates()
    assert [candidate.route for candidate in page.candidates] == ["retained_create"]
    change = {
        "ended": "status='ended'",
        "asleep": "status='suspended'",
        "another_pod": "metadata=jsonb_set(metadata,"
        "'{workspace_container,_runtime_creation,replaces_uid}',"
        "to_jsonb(gen_random_uuid()::text))",
        "a_volume": "metadata=jsonb_set(metadata,'{_workspace_binding,backing_id}',"
        "to_jsonb('k8s-pvc:agent-workspaces:' || gen_random_uuid()::text))",
    }[no_longer]
    await followed.changed_by_hand(
        database, f"UPDATE threads SET {change} WHERE id=$1::uuid", case.thread_id
    )

    page = await database.list_current_session_creation_candidates()

    assert page.candidates == ()


@pytest.mark.asyncio
async def test_the_background_gives_no_start_back(
    database, actor, monkeypatch, startup_tracking
):
    """A Pod is given back for somebody who asks, not again and again for
    nobody."""
    case = await missed(database, actor, monkeypatch, tab_open=False)
    pods = case.cluster.pod_create_calls
    before = await last_creation(database, case)
    rounds = []
    read_page = database.list_current_session_creation_candidates

    async def page_read(**kwargs):
        rounds.append(await read_page(**kwargs))
        return rounds[-1]

    async def three_rounds():
        return len(rounds) >= 3

    monkeypatch.setattr(database, "list_current_session_creation_candidates", page_read)
    await followed.in_the_background(case, database, until=three_rounds)

    assert all(page.candidates[0].attention for page in rounds)
    assert case.cluster.pod_create_calls == pods
    assert await last_creation(database, case) == before
