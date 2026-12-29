"""A Session whose first message was given up before Ready can still be Ended.

The person writes at once, the Pod is not Ready in time. Each claim of the
message before Ready takes a lease token and is refused, so the queue of a
create that never finished no longer stands at token zero. Every claim runs
under the queue lease: once the queue is unleased none of them can still run,
and End retires the create as if it had never been claimed.

Real PostgreSQL with the production schema snapshot; Kubernetes, SSH and the
attach assembly are faked, the claims, bundles and releases are the executor's.
"""

import asyncio
import json
import logging
from unittest.mock import AsyncMock

from fastapi import HTTPException
import pytest

from orchestrator.database.container_startup_stage import (
    BoundPodObserved,
    ScheduledAt,
    StageBudgets,
    StartupAttention,
)
from orchestrator.services.session_provisioner import ensure_session_workspace
from orchestrator.services.stateless_input_admission import (
    StatelessInputDependencies,
    admit_stateless_input,
)
from orchestrator.services.stateless_queue_state import park_retry_refusal
from orchestrator.services.thread_retirement import end_thread_flow
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from shared.run_queue import (
    UNIT_KIND_SESSION_TURN,
    claim_unit,
    complete_unit,
    queue_state_for,
    unpark_unit,
)
from tests import test_stateless_failed_start_end_real_postgres as failed_start
from tests import test_stateless_refused_creation_end_real_postgres as refused_pod
from tests import test_stateless_resume_followed_in_background_real_postgres as followed
from tests import test_stateless_workspace_continuation_real_postgres as continuation
from tests import test_stateless_workspace_upgrade_real_postgres as upgrade

actor = continuation.actor
database = continuation.database
postgres_url = continuation.postgres_url
metadata = continuation.metadata
startup_tracking = followed.startup_tracking
end = upgrade.end
claim_now = upgrade.claim_now
queue_row = upgrade.queue_row
retirement_state = upgrade.retirement_state

MESSAGE = "hello, are you there?"


async def write(database, case):
    """The person's message, as the input route admits it. Returns its seq."""
    await admit_stateless_input(
        await database.get_thread(case.thread_id),
        MESSAGE,
        dependencies=StatelessInputDependencies(
            store=database,
            schedule_stateless_workspace_ensure=lambda _thread: None,
            resolve_model=AsyncMock(),
        ),
    )
    return await database.fetchval(
        "SELECT seq FROM thread_messages WHERE thread_id=$1::uuid AND role='human'",
        case.thread_id,
    )


async def queue_state(database, case):
    return (await queue_row(database, case.thread_id))["state"]


async def refused_claims(database, claimant, case, count):
    """``count`` claims of the message, each refused with the bundle's own 409
    (the Pod's UID is published, its binding is not) and released for it."""
    claimant.assembly.return_value = None
    for _ in range(count):
        claim = await claim_now(database, case.thread_id)
        assert claim is not None
        with pytest.raises(HTTPException) as refused:
            await claimant.bundle(claim)
        assert refused.value.status_code == 409
        await claimant.executor._release(claim, reason="bundle_409")


async def failed_attaches(database, claimant, case, count):
    """``count`` claims served before the Pod's UID was published: the bundle
    stamps each, its attach waits for the workspace and gives up."""
    claimant.assembly.return_value = upgrade.LITE_ATTACH
    for _ in range(count):
        claim = await claim_now(database, case.thread_id)
        assert claim is not None
        await claimant.bundle(claim)
        await claimant.executor._release_attach_failure(
            claim, TimeoutError("workspace did not become ready")
        )


async def start_ran_out(database, case):
    """The Pod was scheduled and missed its readiness deadline, for good."""
    creation = await continuation.reservation(database, case.thread_id)
    identity = dict(
        owner_kind="thread",
        owner_id=case.thread_id,
        reservation_id=str(creation["id"]),
        claim_token=creation["claim_token"],
        pod_uid=str(creation["pod_uid"]),
    )
    assert await database.observe_container_startup(
        **identity, observation=BoundPodObserved(), adopt_if_unmarked=True
    )
    assert await database.observe_container_startup(
        **identity,
        observation=ScheduledAt(creation["created_at"]),
        budgets=StageBudgets(0.001, None, 0.001),
    )
    assert await database.observe_container_startup(
        **identity, observation=StartupAttention("readiness_deadline")
    )
    creation = await continuation.reservation(database, case.thread_id)
    assert creation["startup_state"] == "attention"


async def unfinished_create(database, actor, monkeypatch, **kwargs):
    case = await failed_start.workspace_attempt(
        database, actor, monkeypatch, first_wait="not_ready", **kwargs
    )
    return case, upgrade.upgrade_claimant(database, monkeypatch)


async def active_claim(database, case):
    return metadata(await database.get_thread(case.thread_id)).get(
        "_stateless_active_claim"
    )


async def assert_end_retires_the_create(database, case, *, permanent):
    """The message is still unanswered, so a normal End asks first; the End the
    person confirms retires exactly the Pod of this create."""
    prior = (await queue_row(database, case.thread_id))["lease_token"]
    with pytest.raises(HTTPException) as busy:
        await end(database, case, force=False, permanent=permanent)
    assert (busy.value.status_code, busy.value.detail["code"]) == (
        409,
        "stateless_end_busy",
    )

    assert await end(database, case, force=True, permanent=permanent) == {
        "status": "deleted" if permanent else "ended"
    }

    assert "pod" not in case.cluster.objects
    assert "service" not in case.cluster.objects
    if permanent:
        assert case.cluster.objects == {}
        for table, key in (("threads", "id"), ("run_queue", "unit_id")):
            assert not await database.fetchval(
                f"SELECT EXISTS(SELECT 1 FROM {table} WHERE {key}=$1::uuid)",
                case.thread_id,
            )
        return
    ended = await database.get_thread(case.thread_id)
    assert ended["status"] == "ended"
    assert "_runtime_creation" not in metadata(ended)["workspace_container"]
    assert "_stateless_active_claim" not in metadata(ended)
    assert await queue_row(database, case.thread_id) == {
        "state": "done",
        "lease_token": prior + 1,
        "leased_by": None,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.parametrize("claims", [1, 5])
@pytest.mark.parametrize("pvc_enabled", [False, True])
async def test_end_retires_a_create_whose_claims_were_all_refused(
    database, actor, monkeypatch, permanent, claims, pvc_enabled
):
    case, claimant = await unfinished_create(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    await write(database, case)
    await refused_claims(database, claimant, case, claims)
    await start_ran_out(database, case)
    # A refused bundle stamps no claim record; the fifth refusal parks.
    assert await active_claim(database, case) is None
    assert await queue_row(database, case.thread_id) == {
        "state": "parked" if claims == 5 else "queued",
        "lease_token": claims,
        "leased_by": None,
    }

    await assert_end_retires_the_create(database, case, permanent=permanent)

    assert await upgrade.stateless_receipts(database, case.thread_id) == [case.pod_uid]


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.parametrize("refused_after", [0, 2])
async def test_end_retires_a_create_whose_claim_gave_up_waiting_for_it(
    database, actor, monkeypatch, permanent, refused_after
):
    """The record of a finished claim stays, at the queue's token or below."""
    case, claimant = await unfinished_create(database, actor, monkeypatch)
    await write(database, case)
    await failed_attaches(database, claimant, case, 1)
    await refused_claims(database, claimant, case, refused_after)
    await start_ran_out(database, case)
    assert (await active_claim(database, case))["lease_token"] == 1
    assert (await queue_row(database, case.thread_id))["lease_token"] == (
        1 + refused_after
    )

    await assert_end_retires_the_create(database, case, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.parametrize("claims", [1, 3])
async def test_end_settles_a_refused_pod_whose_claims_gave_up_waiting_for_it(
    database, actor, monkeypatch, permanent, claims
):
    """The cluster refused the Pod, so no UID exists and every claim is served
    and waits. The third identical failure parks and clears the record."""
    case = await refused_pod.refused_attempt(database, actor, monkeypatch)
    claimant = upgrade.upgrade_claimant(database, monkeypatch)
    await write(database, case)
    await failed_attaches(database, claimant, case, claims)
    assert (await active_claim(database, case) is None) == (claims == 3)
    assert await queue_row(database, case.thread_id) == {
        "state": "parked" if claims == 3 else "queued",
        "lease_token": claims,
        "leased_by": None,
    }

    await assert_end_retires_the_create(database, case, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("claimed_too_early", [False, True])
@pytest.mark.parametrize("pvc_enabled", [False, True])
async def test_resume_after_the_end_answers_the_message_that_was_given_up(
    database, actor, monkeypatch, pvc_enabled, claimed_too_early
):
    case, claimant = await unfinished_create(
        database, actor, monkeypatch, pvc_enabled=pvc_enabled
    )
    seq = await write(database, case)
    await refused_claims(database, claimant, case, 5)
    await start_ran_out(database, case)
    await assert_end_retires_the_create(database, case, permanent=False)

    assert (await failed_start.resume_case(database, case, actor))[
        "status"
    ] == "created"

    # Nobody sends it again: the message is still unread, so Resume queues it.
    row = await database.fetchrow(
        "SELECT state, input_seq, consumed_seq FROM run_queue WHERE unit_id=$1::uuid",
        case.thread_id,
    )
    assert (row["state"], row["input_seq"]) == ("queued", seq)
    assert row["consumed_seq"] < seq
    wait_for_ready = case.provisioner._wait_for_ready

    async def ready_this_time(*args, **kwargs):
        # The queue does not wait for the Pod: a claim may come first again.
        while claimed_too_early and await queue_state(database, case) == "queued":
            await refused_claims(database, claimant, case, 1)
        case.cluster.become_ready()
        return await wait_for_ready(*args, **kwargs)

    with monkeypatch.context() as waiter:
        waiter.setattr(case.provisioner, "_wait_for_ready", ready_this_time)
        await ensure_session_workspace(
            case.thread_id,
            db=database,
            provisioner=case.provisioner,
            suspension=case.suspension,
        )
    assert case.cluster.pod_create_calls == 2
    assert case.cluster.objects["pod"].metadata.uid != case.pod_uid
    workspace = metadata(await database.get_thread(case.thread_id))[
        "workspace_container"
    ]
    assert workspace["status"] == "ready"
    if claimed_too_early:
        # "Try again" is enough then, with the Pod Ready.
        assert await queue_state(database, case) == "parked"
        async with database.acquire() as conn:
            parked = await queue_state_for(conn, unit_id=case.thread_id)
            thread = await database.get_thread(case.thread_id)
            assert park_retry_refusal(parked["park_reason"], thread["metadata"]) is None
            assert await unpark_unit(conn, unit_id=case.thread_id)

    claimant.assembly.return_value = upgrade.LITE_ATTACH
    claim = await claim_now(database, case.thread_id)
    assert claim is not None and claim.input_seq == seq
    await claimant.bundle(claim)
    async with database.acquire() as conn:
        assert (
            await complete_unit(
                conn,
                unit_id=case.thread_id,
                lease_token=claim.lease_token,
                consumed_seq=claim.input_seq,
            )
            == "done"
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True])
async def test_end_refuses_while_a_claim_holds_the_lease_and_says_why_in_the_log(
    database, actor, monkeypatch, caplog, permanent
):
    case, claimant = await unfinished_create(database, actor, monkeypatch)
    await write(database, case)
    await refused_claims(database, claimant, case, 1)
    claim = await claim_now(database, case.thread_id)
    before = await retirement_state(database, case)
    assert before["queue"]["state"] == "leased"

    with caplog.at_level(logging.WARNING), pytest.raises(HTTPException) as refused:
        await end(database, case, force=True, permanent=permanent)

    assert (refused.value.status_code, refused.value.detail) == (
        503,
        upgrade.STILL_STARTING,
    )
    assert await retirement_state(database, case) == before
    (line,) = [
        record.getMessage()
        for record in caplog.records
        if "initial creation retirement authority changed" in record.getMessage()
    ]
    assert case.thread_id in line
    for value in (case.pod_uid, str(case.creation["id"]), upgrade.CLAIMANT_POD):
        assert value not in line

    # The claim ends like the one before it; the same End then goes through.
    await claimant.executor._release(claim, reason="bundle_409")
    await assert_end_retires_the_create(database, case, permanent=permanent)


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True])
async def test_end_says_that_a_refused_pod_is_still_waited_for(
    database, actor, monkeypatch, permanent
):
    """The cluster refused the Pod and a claim waits for it: the person is told
    to try again, and nothing is written."""
    case = await refused_pod.refused_attempt(database, actor, monkeypatch)
    claimant = upgrade.upgrade_claimant(database, monkeypatch)
    claimant.assembly.return_value = upgrade.LITE_ATTACH
    await write(database, case)
    claim = await claim_now(database, case.thread_id)
    await claimant.bundle(claim)
    before = await database.get_thread(case.thread_id)

    with pytest.raises(HTTPException) as refused:
        await end(database, case, force=True, permanent=permanent)

    assert (refused.value.status_code, refused.value.detail) == (
        503,
        upgrade.STILL_STARTING,
    )
    assert await database.get_thread(case.thread_id) == before
    assert (await queue_row(database, case.thread_id))["state"] == "leased"


@pytest.mark.asyncio
@pytest.mark.parametrize("served", ["presence", "turn_commit"])
async def test_end_still_refuses_an_unfinished_create_that_served_a_turn(
    database, actor, monkeypatch, served
):
    """No turn can run before Ready, so a served one contradicts the create."""
    case, claimant = await unfinished_create(database, actor, monkeypatch)
    if served == "presence":
        claimant.assembly.return_value = upgrade.LITE_ATTACH
        await upgrade.run_a_lite_turn(database, case.thread_id, claimant=claimant)
        assert (await database.get_thread(case.thread_id))["status"] == "awaiting_user"
    else:
        await write(database, case)
        await refused_claims(database, claimant, case, 1)
        await database.execute(
            "INSERT INTO thread_turn_commits(thread_id,seq,commit_sha) "
            "VALUES($1::uuid,1,$2)",
            case.thread_id,
            "a" * 40,
        )
    before = await retirement_state(database, case)

    with pytest.raises(HTTPException) as refused:
        await end(database, case, force=True)

    assert (refused.value.status_code, refused.value.detail) == (
        503,
        upgrade.END_AUTHORITY_CHANGED,
    )
    assert await retirement_state(database, case) == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path,value",
    [
        ("{_stateless_active_claim,lease_token}", 3),
        ("{_stateless_active_claim,lease_token}", "1"),
        ("{_stateless_claim_losses}", {"1": {"pod": "gone", "pod_uid": "u"}}),
        ("{_stateless_claim_loss_hold}", {"lease_token": 2}),
    ],
    ids=["record_above_the_token", "malformed_record", "claim_loss", "loss_hold"],
)
async def test_the_check_still_refuses_a_claim_that_may_not_be_finished(
    database, actor, monkeypatch, path, value
):
    case, claimant = await unfinished_create(database, actor, monkeypatch)
    await write(database, case)
    await failed_attaches(database, claimant, case, 1)
    await refused_claims(database, claimant, case, 1)
    assert await upgrade.admits_the_initial_end(database, case) is True
    await database.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,$2::text[],$3::jsonb) "
        "WHERE id=$1::uuid",
        case.thread_id,
        path.strip("{}").split(","),
        json.dumps(value),
    )
    assert await upgrade.admits_the_initial_end(database, case) is False


async def claim(conn):
    return await claim_unit(
        conn,
        unit_kind=UNIT_KIND_SESSION_TURN,
        pod_name=upgrade.CLAIMANT_POD,
        affinity_grace_seconds=0.0,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("permanent", [False, True])
async def test_a_claim_that_comes_while_the_end_begins_gets_nothing(
    database, actor, monkeypatch, permanent
):
    case, claimant = await unfinished_create(database, actor, monkeypatch)
    await write(database, case)
    await refused_claims(database, claimant, case, 1)
    await database.execute(
        "UPDATE run_queue SET run_after=now() WHERE unit_id=$1::uuid", case.thread_id
    )
    async with database.acquire() as conn:
        control = conn.transaction()
        await control.start()
        assert await claim(conn) is not None, "without the End it gets the message"
        await control.rollback()
    check = type(database)._initial_creation_retirement_is_current_on_conn
    late = []

    async def claimed_right_after(store, conn, thread, initial, **kwargs):
        current = await check(store, conn, thread, initial, **kwargs)
        if kwargs.get("admission"):
            # Another executor, on its own connection, with Begin not committed.
            async with database.acquire() as executor:
                late.append((current, await asyncio.wait_for(claim(executor), 10)))
        return current

    monkeypatch.setattr(
        type(database),
        "_initial_creation_retirement_is_current_on_conn",
        claimed_right_after,
    )
    assert await end(database, case, force=True, permanent=permanent) == {
        "status": "deleted" if permanent else "ended"
    }
    assert late == [(True, None)]
    async with database.acquire() as conn:
        assert await claim(conn) is None
    assert "pod" not in case.cluster.objects


@pytest.mark.asyncio
async def test_a_claim_that_comes_before_the_end_begins_stops_it(
    database, actor, monkeypatch
):
    """The capture saw an unleased queue; Begin reads it again under its lock."""
    case, claimant = await unfinished_create(database, actor, monkeypatch)
    await write(database, case)
    await refused_claims(database, claimant, case, 1)
    capture = type(case.provisioner).capture_initial_stateless_creation_retirement
    claims = []

    async def claimed_after_the_capture(provisioner, owner: WorkspaceOwner):
        captured = await capture(provisioner, owner)
        claims.append(await claim_now(database, case.thread_id))
        return captured

    with monkeypatch.context() as patch:
        patch.setattr(
            type(case.provisioner),
            "capture_initial_stateless_creation_retirement",
            claimed_after_the_capture,
        )
        with pytest.raises(HTTPException) as refused:
            await end(database, case, force=True)
    assert refused.value.status_code == 503
    assert claims[0] is not None
    state = await retirement_state(database, case)
    assert (state["status"], state["queue"]["state"]) == ("created", "leased")
    assert "pod" in state["objects"] and state["receipts"] == []


async def resumed_and_written_to_at_once(database, actor, monkeypatch):
    """The message comes before the new Pod; its claim waits for the workspace
    and gives up. Then the start misses its deadline."""
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")
    case = await followed.second_life(database, actor, monkeypatch)
    assert await followed.end_resume.end(case, database) == {"status": "ended"}
    case.cluster.full = True
    followed.use_the_real_wait(case, monkeypatch)
    assert await failed_start.resume_case(database, case, actor)
    await write(database, case)
    claimant = upgrade.upgrade_claimant(database, monkeypatch)
    await failed_attaches(database, claimant, case, 1)
    await followed.ensure_once(case, database)
    await followed.deadline_missed(case, database, "readiness_deadline")
    assert await active_claim(database, case)
    return case


@pytest.mark.asyncio
async def test_a_resumed_session_written_to_at_once_can_be_ended(
    database, actor, monkeypatch, startup_tracking
):
    case = await resumed_and_written_to_at_once(database, actor, monkeypatch)

    assert await followed.end_resume.end(case, database) == {"status": "ended"}

    assert "pod" not in case.cluster.objects
    assert case.cluster.objects["pvc"].metadata.uid == case.pvc_uid
    assert await active_claim(database, case) is None
    # The message stays in the chat, for the next Resume.
    assert (
        await database.fetchval(
            "SELECT count(*) FROM thread_messages "
            "WHERE thread_id=$1::uuid AND role='human'",
            case.thread_id,
        )
        == 1
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("doubt", ["still_leased", "newer_than_the_queue", "malformed"])
async def test_a_claim_that_may_still_run_keeps_a_resumed_session(
    database, actor, monkeypatch, startup_tracking, doubt
):
    case = await resumed_and_written_to_at_once(database, actor, monkeypatch)
    if doubt == "still_leased":
        assert await claim_now(database, case.thread_id) is not None
    else:
        await followed.changed_by_hand(
            database,
            "UPDATE threads SET metadata=jsonb_set(metadata, "
            "'{_stateless_active_claim,lease_token}', $2::jsonb) WHERE id=$1::uuid",
            case.thread_id,
            "1000" if doubt == "newer_than_the_queue" else '"x"',
        )

    with pytest.raises(HTTPException) as refused:
        await end_thread_flow(
            case.thread_id,
            await database.get_thread(case.thread_id),
            permanent=False,
            force=True,
            dependencies=case.dependencies,
        )

    assert refused.value.status_code in {409, 503}
    assert (await database.get_thread(case.thread_id))["status"] == "created"
    assert "pod" in case.cluster.objects
