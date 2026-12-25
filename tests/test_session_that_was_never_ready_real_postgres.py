"""A Session whose every start was too slow can be ended, each time.

The first start missed its deadline, an End gave it up, and the start after
Resume missed it again. Nothing of the Session ever ran, so End takes the last
start as it takes a first one. That holds only while every earlier start is
recorded as given up by an End: one that was ready, or that is still open,
keeps the refusal.

Only the SSH-bearing stages, the snapshot store and the cluster are fakes.
"""

import asyncio
from types import SimpleNamespace
from uuid import uuid4

import pytest
from asyncpg import UniqueViolationError
from fastapi import HTTPException

from orchestrator.services.stale_agent_detector import (
    retry_initial_creation_retirement,
)
from orchestrator.services.thread_retirement import ThreadRetirementOperations
from orchestrator.services.workspace_lifecycle import EnsureOutcome
from tests import test_stateless_end_resume_restore_real_postgres as end_resume
from tests import test_stateless_failed_start_end_real_postgres as initial
from tests import test_stateless_resume_followed_in_background_real_postgres as followed
from tests import test_stateless_workspace_upgrade_real_postgres as upgrade

actor = followed.actor
database = followed.database
postgres_url = followed.postgres_url
startup_tracking = followed.startup_tracking
metadata = followed.metadata
ended_and_resumed = followed.ended_and_resumed
deadline_missed = followed.deadline_missed
last_creation = followed.last_creation
changed_by_hand = followed.changed_by_hand


async def first_start_too_slow(database, actor, monkeypatch, *, pvc_enabled=True):
    case = await followed.first_start(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    await deadline_missed(case, database, "readiness_deadline")
    return case


async def without_a_volume(database, actor, monkeypatch):
    return await first_start_too_slow(database, actor, monkeypatch, pvc_enabled=False)


async def two_starts_too_slow(database, actor, monkeypatch):
    case = await first_start_too_slow(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    await deadline_missed(case, database, "pull_deadline")
    return case


async def three_starts_too_slow(database, actor, monkeypatch):
    case = await two_starts_too_slow(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    await deadline_missed(case, database, "readiness_deadline")
    return case


BEFORE = [
    first_start_too_slow,
    without_a_volume,
    two_starts_too_slow,
    three_starts_too_slow,
]


async def too_slow_again(before, database, actor, monkeypatch):
    """The start after the last End and Resume was too slow as well."""
    case = await before(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    await deadline_missed(case, database, "readiness_deadline")
    return case


def volume_uid(case):
    claim = case.cluster.objects.get("pvc")
    return claim and claim.metadata.uid


async def clean_ups(case, database):
    return [
        (str(row["runtime_incarnation"]), row["resource_policy"], row["result_kind"])
        for row in await end_resume.cleanup_intents(database, case.thread_id)
    ]


async def refused(case, database):
    """End is refused, and nothing changed."""
    before = await database.get_thread(case.thread_id)
    objects = {kind: found.metadata.uid for kind, found in case.cluster.objects.items()}
    intents = await clean_ups(case, database)
    with pytest.raises(HTTPException) as refusal:
        await end_resume.end(case, database)
    assert refusal.value.status_code in {409, 503}
    after = await database.get_thread(case.thread_id)
    assert (after["status"], after["runtime_generation"]) == (
        "created",
        before["runtime_generation"],
    )
    assert objects == {
        kind: found.metadata.uid for kind, found in case.cluster.objects.items()
    }
    assert await clean_ups(case, database) == intents


async def first_creation_id(case, database):
    return await database.fetchval(
        "SELECT id FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "ORDER BY reservation_generation LIMIT 1",
        case.thread_id,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("way", ["end", "end_then_delete", "delete"])
@pytest.mark.parametrize("before", BEFORE)
async def test_it_can_be_ended(
    database, actor, monkeypatch, startup_tracking, before, way
):
    case = await too_slow_again(before, database, actor, monkeypatch)
    volume, pod = volume_uid(case), case.cluster.objects["pod"].metadata.uid
    assert volume == case.pvc_uid
    await followed.five_hours_pass(case, database)

    if way != "delete":
        assert await end_resume.end(case, database) == {"status": "ended"}
        assert "pod" not in case.cluster.objects
        assert volume_uid(case) == volume
        assert (await clean_ups(case, database))[-1] == (pod, "preserve", "settled")
    if way != "end":
        assert await end_resume.delete(case, database) == {"status": "deleted"}
        assert case.cluster.objects == {}
        assert await database.get_thread(case.thread_id) is None
        return
    monkeypatch.setattr(
        case.provisioner,
        "_wait_for_ready",
        followed.ready_on_wait(case, case.provisioner),
    )
    await end_resume.resume_until_ready(case, database, actor)
    assert volume_uid(case) == volume


@pytest.mark.asyncio
@pytest.mark.parametrize("before", BEFORE[:3])
async def test_it_gets_ready_although_nobody_writes(
    database, actor, monkeypatch, startup_tracking, before
):
    case = await before(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    followed.the_pod_became_ready(case)

    async def ready():
        return (await followed.workspace_of(database, case))["status"] == "ready"

    await followed.in_the_background(case, database, until=ready)
    assert volume_uid(case) == case.pvc_uid


@pytest.mark.asyncio
async def test_it_stays_without_a_volume_after_volumes_were_turned_on(
    database, actor, monkeypatch, startup_tracking
):
    case = await without_a_volume(database, actor, monkeypatch)
    assert await end_resume.end(case, database) == {"status": "ended"}
    case.provisioner._pvc_enabled = True
    case.cluster.full = True
    followed.use_the_real_wait(case, monkeypatch)
    assert await initial.resume_case(database, case, actor)
    await followed.ensure_once(case, database)
    await deadline_missed(case, database, "readiness_deadline")
    assert volume_uid(case) is None

    assert await end_resume.end(case, database) == {"status": "ended"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changed",
    [
        "phase='settled', result_kind='settled'",
        "cancel_requested_at=NULL, cancel_claim_projection_transaction_id=NULL, "
        "cancel_target_disposition=NULL, cancel_resource_policy=NULL, "
        "cancel_suspended_at=NULL, cancel_snapshot_restore_required=NULL, "
        "cancel_cleanup_completed_at=NULL, cancel_projection_transaction_id=NULL",
        "operation_kind='restore', startup_protocol_version=NULL, "
        "startup_stage=NULL, startup_state=NULL, startup_reason_code=NULL, "
        "scheduled_at=NULL, startup_first_ready_at=NULL, ready_budget_seconds=NULL, "
        "pull_budget_seconds=NULL, ssh_budget_seconds=NULL, startup_attention_at=NULL",
        "pvc_uid=gen_random_uuid()",
        "runtime_incarnation=NULL, pod_uid=NULL, startup_protocol_version=NULL, "
        "startup_stage=NULL, startup_state=NULL, startup_reason_code=NULL, "
        "scheduled_at=NULL, startup_first_ready_at=NULL, ready_budget_seconds=NULL, "
        "pull_budget_seconds=NULL, ssh_budget_seconds=NULL, startup_attention_at=NULL",
    ],
    ids=["ready", "not_by_an_end", "a_restore", "other_volume", "no_pod"],
)
async def test_an_earlier_start_that_no_end_gave_up_keeps_the_refusal(
    database, actor, monkeypatch, startup_tracking, changed
):
    case = await too_slow_again(two_starts_too_slow, database, actor, monkeypatch)
    await changed_by_hand(
        database,
        "UPDATE managed_repository_workspace_creation_reservations "
        f"SET {changed} WHERE id=$1",
        await first_creation_id(case, database),
    )

    await refused(case, database)


@pytest.mark.asyncio
async def test_no_earlier_start_can_still_be_open(
    database, actor, monkeypatch, startup_tracking
):
    """The database allows one open start for each Session."""
    case = await too_slow_again(first_start_too_slow, database, actor, monkeypatch)
    with pytest.raises(UniqueViolationError):
        await changed_by_hand(
            database,
            "UPDATE managed_repository_workspace_creation_reservations "
            "SET phase='runtime_bound', result_kind=NULL, settled_at=NULL, "
            "cancel_cleanup_completed_at=NULL, cancel_projection_transaction_id=NULL "
            "WHERE id=$1",
            await first_creation_id(case, database),
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", ["still_open", "took_the_volume"])
async def test_an_earlier_clean_up_that_kept_nothing_keeps_the_refusal(
    database, actor, monkeypatch, startup_tracking, changed
):
    case = await too_slow_again(two_starts_too_slow, database, actor, monkeypatch)
    await changed_by_hand(
        database,
        "UPDATE managed_repository_workspace_cleanup_intents SET "
        + (
            "phase='prepared', settled_at=NULL, result_kind=NULL, "
            "cleanup_completed_at=NULL, projection_transaction_id=NULL"
            if changed == "still_open"
            else "resource_policy='terminal_reclaim', reclaim_shared_resources=TRUE"
        )
        + " WHERE id=(SELECT id FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid "
        "ORDER BY intent_generation LIMIT 1)",
        case.thread_id,
    )

    await refused(case, database)


@pytest.mark.asyncio
async def test_a_clean_up_without_its_start_keeps_the_refusal(
    database, actor, monkeypatch, startup_tracking
):
    """A Pod ran before starts were recorded."""
    case = await too_slow_again(first_start_too_slow, database, actor, monkeypatch)
    await changed_by_hand(
        database,
        "INSERT INTO managed_repository_workspace_cleanup_intents "
        "SELECT (jsonb_populate_record(c, jsonb_build_object("
        "'id', gen_random_uuid(), 'intent_generation', "
        "nextval('managed_repository_workspace_cleanup_generation_seq'), "
        "'runtime_incarnation', $2::uuid, 'pod_uid', $2::uuid))).* "
        "FROM managed_repository_workspace_cleanup_intents c "
        "WHERE owner_kind='thread' AND owner_id=$1::uuid",
        case.thread_id,
        uuid4(),
    )

    await refused(case, database)


@pytest.mark.asyncio
@pytest.mark.parametrize("proof", ["binding", "turn"])
async def test_a_session_that_ran_once_keeps_the_refusal(
    database, actor, monkeypatch, startup_tracking, proof
):
    case = await too_slow_again(first_start_too_slow, database, actor, monkeypatch)
    if proof == "binding":
        await changed_by_hand(
            database,
            "UPDATE threads SET metadata = metadata || jsonb_build_object("
            "'_workspace_binding', jsonb_build_object('kind','remote','backing_id',"
            "$2::text,'generation',gen_random_uuid()::text,"
            "'ssh_host_key_fingerprint','SHA256:earlier')) WHERE id=$1::uuid",
            case.thread_id,
            f"k8s-pvc:agent-workspaces:{case.pvc_uid}",
        )
        # Its own first Ready start is not on record any more.
        monkeypatch.setattr(
            type(database),
            "get_current_retained_startup_attention_source",
            no_source,
        )
    else:
        await changed_by_hand(
            database,
            "INSERT INTO thread_turn_commits(thread_id, seq, commit_sha) "
            "VALUES($1::uuid, 1, $2)",
            case.thread_id,
            "a" * 40,
        )

    await refused(case, database)


async def no_source(*_args, **_kwargs):
    return None


@pytest.mark.asyncio
async def test_a_volume_that_was_replaced_is_left_alone(
    database, actor, monkeypatch, startup_tracking
):
    case = await too_slow_again(first_start_too_slow, database, actor, monkeypatch)
    ours = case.cluster.objects["pvc"].metadata.uid
    case.cluster.objects["pvc"].metadata.uid = str(uuid4())
    await refused(case, database)

    case.cluster.objects["pvc"].metadata.uid = ours
    assert await end_resume.end(case, database) == {"status": "ended"}
    case.cluster.objects["pvc"].metadata.uid = str(uuid4())
    with pytest.raises(HTTPException) as refusal:
        await initial.resume_case(database, case, actor)
    assert (refusal.value.status_code, refusal.value.detail) == (
        503,
        "Retained initial workspace storage changed",
    )
    assert (await database.get_thread(case.thread_id))["status"] == "ended"


@pytest.mark.asyncio
async def test_the_files_of_a_chat_that_never_got_its_container_stay(
    database, actor, monkeypatch, startup_tracking
):
    """Its files are in the store until a container copied them."""
    case = await upgrade.upgraded_create(
        database, actor, monkeypatch, first_wait="not_ready"
    )
    source = metadata(await database.get_thread(case.thread_id))["workspace_container"][
        "seed_from"
    ]
    assert source
    for _ in range(2):
        assert await upgrade.end(database, case, force=True) == {"status": "ended"}
        assert volume_uid(case) == case.pvc_uid
        ended = metadata(await database.get_thread(case.thread_id))
        assert ended["workspace_container"]["seed_from"] == source
        assert await initial.resume_case(database, case, actor)
        with monkeypatch.context() as waiter:
            waiter.setattr(case.provisioner, "_wait_for_ready", no_source)
            await followed.ensure_once(case, database)
        resumed = metadata(await database.get_thread(case.thread_id))
        assert resumed["workspace_container"]["seed_from"] == source


@pytest.mark.asyncio
async def test_two_ends_at_once(database, actor, monkeypatch, startup_tracking):
    case = await too_slow_again(first_start_too_slow, database, actor, monkeypatch)
    pod = case.cluster.objects["pod"].metadata.uid

    results = await asyncio.gather(
        *(end_resume.end(case, database) for _ in range(2)), return_exceptions=True
    )

    # The one that came second may be told to try again.
    assert {"status": "ended"} in results
    assert all(
        result == {"status": "ended"}
        or isinstance(result, HTTPException)
        and result.status_code in {409, 503}
        for result in results
    ), results
    assert (await clean_ups(case, database))[1:] == [(pod, "preserve", "settled")]
    assert volume_uid(case) == case.pvc_uid
    assert await end_resume.end(case, database) == {"status": "ended"}


@pytest.mark.asyncio
async def test_an_end_during_the_start(database, actor, monkeypatch, startup_tracking):
    """The start waits for its Pod while the person ends the Session."""
    case = await first_start_too_slow(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    waits = asyncio.Event()
    wait_for_ready = case.provisioner._wait_for_ready

    async def waiting(*args, **kwargs):
        waits.set()
        return await wait_for_ready(*args, **kwargs)

    monkeypatch.setattr(case.provisioner, "_wait_for_ready", waiting)
    start = asyncio.create_task(followed.ensure_once(case, database))
    try:
        await asyncio.wait_for(waits.wait(), 10)
        assert not start.done()
        ended = await asyncio.wait_for(end_resume.end(case, database), 30)
        result = await asyncio.wait_for(start, 30)
    finally:
        start.cancel()
        await asyncio.gather(start, return_exceptions=True)

    assert ended == {"status": "ended"}
    assert result.outcome != EnsureOutcome.READY
    assert "pod" not in case.cluster.objects
    assert volume_uid(case) == case.pvc_uid
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    assert metadata(thread)["workspace_container"]["status"] == "deleted"


@pytest.mark.asyncio
async def test_an_end_while_the_deadline_is_recorded(
    database, actor, monkeypatch, startup_tracking
):
    """Another process sees the missed deadline between what End read of the
    start and what it writes."""
    case = await first_start_too_slow(database, actor, monkeypatch)
    await ended_and_resumed(case, database, actor, monkeypatch)
    provider = type(case.provisioner)
    capture = provider.capture_initial_stateless_creation_retirement
    recorded = []

    async def then_the_deadline(provisioner, owner):
        captured = await capture(provisioner, owner)
        if captured is not None and not recorded:
            await deadline_missed_elsewhere(case, database)
            recorded.append(captured["reservation_id"])
        return captured

    monkeypatch.setattr(
        provider, "capture_initial_stateless_creation_retirement", then_the_deadline
    )
    assert await end_resume.end(case, database) == {"status": "ended"}

    creation = await last_creation(database, case)
    assert recorded == [str(creation["id"])]
    assert (creation["startup_state"], creation["result_kind"]) == (
        "attention",
        "aborted",
    )
    assert "pod" not in case.cluster.objects
    assert volume_uid(case) == case.pvc_uid


@pytest.mark.asyncio
async def test_an_end_while_the_background_finishes_an_earlier_one(
    database, actor, monkeypatch, startup_tracking
):
    """The process of the first End died; the background gives the start up
    while the person ends the Session again."""
    case = await too_slow_again(first_start_too_slow, database, actor, monkeypatch)
    pod = case.cluster.objects["pod"].metadata.uid
    begin = type(database).begin_stateless_thread_workspace_retirement

    async def then_it_died(store, *args, **kwargs):
        await begin(store, *args, **kwargs)
        raise asyncio.CancelledError()

    with monkeypatch.context() as first:
        first.setattr(
            type(database), "begin_stateless_thread_workspace_retirement", then_it_died
        )
        with pytest.raises(asyncio.CancelledError):
            await end_resume.end(case, database)
    assert "pod" in case.cluster.objects
    (left,) = await database.list_retryable_initial_creation_retirements(limit=25)
    background = SimpleNamespace(
        store=database,
        thread_retirement_operations=lambda: ThreadRetirementOperations(
            case.dependencies
        ),
    )

    _, person = await asyncio.gather(
        retry_initial_creation_retirement(left, dependencies=background),
        end_resume.end(case, database),
        return_exceptions=True,
    )

    assert person == {"status": "ended"} or (
        isinstance(person, HTTPException) and person.status_code in {409, 503}
    ), person
    assert await end_resume.end(case, database) == {"status": "ended"}
    assert await database.list_retryable_initial_creation_retirements(limit=25) == []
    assert "pod" not in case.cluster.objects
    assert volume_uid(case) == case.pvc_uid
    assert (await clean_ups(case, database))[1:] == [(pod, "preserve", "settled")]


async def deadline_missed_elsewhere(case, database):
    await changed_by_hand(
        database,
        "UPDATE managed_repository_workspace_creation_reservations SET "
        "startup_stage='readiness', startup_state='attention', "
        "startup_reason_code='readiness_deadline', scheduled_at=now(), "
        "ready_budget_seconds=1, pull_budget_seconds=1, ssh_budget_seconds=1, "
        "startup_attention_at=now() WHERE id=$1",
        (await last_creation(database, case))["id"],
    )
