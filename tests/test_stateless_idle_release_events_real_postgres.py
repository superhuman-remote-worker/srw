"""A server-side event during an idle release never wakes the Session around it.

A job's completion delivered to its Session, a scheduled wake and an officer
notice all enter the durable input ledger through
``PostgresDB.persist_thread_input_delivery`` (``role="event"``,
``source="officer_wake"``). On a Session whose idle release is pending, the
event decides by the release's marker, as a person's message does: before the
release's point of no return it cancels the release and is admitted as for a
waiting Session; after it the event is kept behind the release and the
Session wakes when the release has finished. On an asleep Session (no pending
release) the event wakes it as before.

The protocol, the release, the delivery, the claim and the restore run their
production code against the real schema; only the SSH-bearing stages and the
snapshot store are fakes, as in ``test_stateless_idle_release_real_postgres``.
Nothing here runs a quiesce or sends a command to a Pod.
"""

import asyncio
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.services import session_wake
from orchestrator.services.container_idle_release import ReleaseOutcome
from tests import test_stateless_idle_release_protocol_real_postgres as idle_protocol
from tests import test_stateless_idle_release_real_postgres as idle

actor = idle.actor
database = idle.database
postgres_url = idle.postgres_url
metadata = idle.metadata

JOB_DONE = "Job 1234abcd finished: the report is in reports/q3.md"


async def deliver_event(database, case, content=JOB_DONE, *, delivery_id=None):
    """A server event through the store method every caller uses."""
    return await database.persist_thread_input_delivery(
        thread_id=case.thread_id,
        delivery_id=str(delivery_id or uuid4()),
        role="event",
        content=content,
        source="officer_wake",
    )


async def event_messages(database, case):
    return [
        (row["seq"], row["content"])
        for row in await database.fetch(
            "SELECT seq, content FROM thread_messages "
            "WHERE thread_id=$1::uuid AND role='event' ORDER BY seq",
            case.thread_id,
        )
    ]


async def delivery_row(database, delivery_id):
    return dict(
        await database.fetchrow(
            "SELECT state, deferred_reason, queued_at FROM thread_input_deliveries "
            "WHERE delivery_id=$1::uuid",
            delivery_id,
        )
    )


async def assert_event_kept_behind_the_release(database, case, delivery_id, token):
    """Stored and recorded as waiting behind the release (``deferred``, which
    the outbox treats as persisted, not failed); only the fenced queue's input
    counter moved; the Session still sleeps and the release will wake it."""
    *_, (seq, _content) = await event_messages(database, case)
    delivery = await delivery_row(database, delivery_id)
    assert (delivery["state"], delivery["deferred_reason"]) == (
        "deferred",
        "idle_release",
    )
    assert delivery["queued_at"] is None
    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "suspended"
    assert (queue["state"], queue["lease_token"], queue["input_seq"]) == (
        "done",
        token,
        seq,
    )
    authority = metadata(thread)["_stateless_claim_retirement"]
    assert authority["disposition"] == "suspended"
    assert authority["process_stage_started"] is True
    assert authority["wake_after_release"] is True
    return seq


@pytest.mark.asyncio
async def test_a_server_event_before_the_mark_cancels_the_release_and_is_admitted(
    database, actor, monkeypatch
):
    case = await idle.idle_case(database, actor, monkeypatch)
    lease_id = await idle_protocol.issue_connector_lease(database, case)
    marks = idle.counting(
        monkeypatch, database, "mark_stateless_thread_idle_release_process_stage"
    )
    at_store_check, go_on = asyncio.Event(), asyncio.Event()
    case.release_snapshots.get_manifest.side_effect = idle.wait_at(
        at_store_check, go_on
    )
    release = asyncio.create_task(case.service.release_session(case.thread_id))
    await asyncio.wait_for(at_store_check.wait(), timeout=30)
    begun = metadata(await database.get_thread(case.thread_id))
    assert begun["_stateless_claim_retirement"]["process_stage_started"] is False
    release_id = begun["idle_release"]["release_id"]

    result = await deliver_event(database, case)

    # Admitted as for any waiting Session: the delivery queued, the queue
    # revived; the cancel gave the wait back as it was.
    assert result["state"] == "queued"
    assert result["queue_state"] == "queued"
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    assert thread["awaiting_user_since"] == case.awaiting_user_since
    state = metadata(thread)
    idle.assert_no_pending_release(state)
    assert state["last_idle_release"] == {
        "release_id": release_id,
        "outcome": "cancelled",
        "reason": "event_arrived",
        "finished_at": state["last_idle_release"]["finished_at"],
        "durations_ms": {},
    }
    assert state["workspace_container"]["status"] == "ready"
    assert await idle.queue_state(database, case) == "queued"
    # Before its mark the release revoked nothing.
    assert await idle_protocol.lease_state(database, lease_id) == (True, None)

    go_on.set()
    assert await asyncio.wait_for(release, timeout=60) == ReleaseOutcome(
        "skipped", "person_acted"
    )

    # The release never reached its mark: nothing was stopped or deleted.
    assert marks == []
    assert case.process_stage == []
    assert case.pod_deletes == []
    case.release_snapshots.capture_vm_snapshot.assert_not_awaited()
    assert case.cluster.objects["pod"].metadata.uid == case.pod_uid
    assert await idle_protocol.lease_state(database, lease_id) == (True, None)
    # The Session's next claim is handed its Pod and answers the event.
    claim, answers, delivered = await idle.claim_the_woken_session(
        database, case, monkeypatch
    )
    assert answers[-1]["status"] == "ready"
    assert answers[-1]["workspace_runtime_incarnation"] == case.pod_uid
    assert claim.input_seq == result["seq"]
    assert [(row["seq"], row["content"]) for row in delivered] == [
        (result["seq"], JOB_DONE)
    ]


@pytest.mark.asyncio
async def test_a_server_event_after_the_mark_is_kept_and_the_session_wakes_when_the_release_has_finished(
    database, actor, monkeypatch
):
    case = await idle.idle_case(database, actor, monkeypatch)
    at_capture, go_on = asyncio.Event(), asyncio.Event()
    case.release_snapshots.during_capture = idle.wait_at(at_capture, go_on)
    release = asyncio.create_task(case.service.release_session(case.thread_id))
    await asyncio.wait_for(at_capture.wait(), timeout=30)
    during = metadata(await database.get_thread(case.thread_id))
    token = during["_stateless_claim_retirement"]["terminal_token"]
    assert during["_stateless_claim_retirement"]["process_stage_started"] is True
    assert during["workspace_container"]["status"] == "retiring_process_zero"
    # The job outbox's own delivery: a kept event is "persisted and waiting",
    # so the outbox defers it without spending one of its attempts.
    monkeypatch.setattr(session_wake, "_notify_owner", AsyncMock())
    delivery_id = str(uuid4())
    outcome = await session_wake._deliver_durable(
        database,
        await database.get_thread(case.thread_id),
        case.thread_id,
        {"id": str(uuid4())},
        JOB_DONE,
        delivery_id=delivery_id,
    )
    assert outcome == session_wake.WakeDeliveryResult.PERSISTED

    seq = await assert_event_kept_behind_the_release(database, case, delivery_id, token)
    # The outbox's retry of the same identity changes nothing and is answered
    # the same way: one stored event, still kept.
    again = await deliver_event(database, case, delivery_id=delivery_id)
    assert again["transcript_inserted"] is False
    assert (again["state"], again["queue_state"], again["seq"]) == (
        "deferred",
        "done",
        seq,
    )
    await assert_event_kept_behind_the_release(database, case, delivery_id, token)
    assert await event_messages(database, case) == [(seq, JOB_DONE)]
    assert (
        metadata(await database.get_thread(case.thread_id))["workspace_container"][
            "status"
        ]
        == "retiring_process_zero"
    )
    assert case.pod_deletes == []

    go_on.set()
    assert await asyncio.wait_for(release, timeout=60) == ReleaseOutcome(
        "released", "ok"
    )

    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "created"
    assert queue["state"] == "queued"
    idle.assert_no_pending_release(metadata(thread))
    assert case.pod_deletes == [case.pod_uid]
    claim, answers, delivered = await idle.claim_the_woken_session(
        database, case, monkeypatch
    )
    await idle.assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == seq
    assert [(row["seq"], row["content"]) for row in delivered] == [(seq, JOB_DONE)]


@pytest.mark.asyncio
async def test_a_server_event_wakes_an_asleep_session(database, actor, monkeypatch):
    case = await idle.asleep_session(database, actor, monkeypatch)
    asleep = metadata(await database.get_thread(case.thread_id))["workspace_container"]

    result = await deliver_event(database, case)

    assert result["state"] == "queued"
    assert result["queue_state"] == "queued"
    thread, queue = await idle_protocol.rows(database, case)
    assert thread["status"] == "created"
    assert thread["awaiting_user_since"] is None
    assert thread["extend_count"] == 0
    assert queue["state"] == "queued"
    # The wake changed nothing of the asleep workspace; the claim's ensure
    # restores it.
    assert metadata(thread)["workspace_container"] == asleep
    claim, answers, delivered = await idle.claim_the_woken_session(
        database, case, monkeypatch
    )
    await idle.assert_restored_from_the_snapshot(database, case, answers)
    assert claim.input_seq == result["seq"]
    assert [(row["seq"], row["content"]) for row in delivered] == [
        (result["seq"], JOB_DONE)
    ]


async def event_before_the_mark(database, actor, monkeypatch):
    """A release has begun and not reached its mark; an event arrives."""
    case = await idle.idle_case(database, actor, monkeypatch)
    await idle_protocol.begin_idle(database, case)
    await deliver_event(database, case)
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    idle.assert_no_pending_release(metadata(thread))
    return case


async def event_after_the_mark(database, actor, monkeypatch):
    """A release past its mark whose capture failed; an event arrives."""
    case = await idle.idle_case(database, actor, monkeypatch)
    case.release_snapshots.capture_answers = [False]
    assert await case.service.release_session(case.thread_id) == ReleaseOutcome(
        "abandoned", "capture_failed"
    )
    token = metadata(await database.get_thread(case.thread_id))[
        "_stateless_claim_retirement"
    ]["terminal_token"]
    delivery_id = str(uuid4())
    result = await deliver_event(database, case, delivery_id=delivery_id)
    assert (result["state"], result["queue_state"]) == ("deferred", "done")
    await assert_event_kept_behind_the_release(database, case, delivery_id, token)
    return case


@pytest.mark.asyncio
@pytest.mark.parametrize("side", ["before_the_mark", "after_the_mark"])
@pytest.mark.parametrize("permanent", [False, True])
async def test_end_and_delete_work_after_a_server_event_during_a_release(
    database, actor, monkeypatch, side, permanent
):
    arrive = (
        event_before_the_mark if side == "before_the_mark" else event_after_the_mark
    )
    case = await arrive(database, actor, monkeypatch)
    idle.with_ends_snapshot_service(case)
    if permanent:
        idle_protocol.with_deletable_snapshots(case)

    # The event is pending input: as for any Session, only a forced End or
    # Delete goes past it.
    assert await idle.end_or_delete(
        database, case, permanent=permanent, force=True
    ) == {"status": "deleted" if permanent else "ended"}

    assert case.pod_deletes[-1:] == [case.pod_uid]
    assert "pod" not in case.cluster.objects
    if permanent:
        assert await database.get_thread(case.thread_id) is None
        return
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "ended"
    state = metadata(thread)
    idle.assert_no_pending_release(state)
    settled = state["_stateless_workspace_retirement_settled"]
    assert settled["runtime_incarnation"] == case.pod_uid
