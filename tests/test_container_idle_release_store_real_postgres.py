"""The release record on a waiting job's row, on real PostgreSQL."""

import asyncio
import json
from dataclasses import asdict
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import pytest

from orchestrator.services.container_idle_release_store import (
    IdleReleaseRecord,
    abandon_idle_release,
    advance_idle_release,
    due_idle_release_job_ids,
    finish_idle_release,
    idle_release_authority,
    record_idle_release,
)
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
)
from tests.test_container_idle_wait_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    job_row,
    move_to_a_new_pod,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    reconcile,
    set_status,
    switch_on,  # noqa: F401
    waiting_job,
    write_past_the_guards,
)

db = _db_fixture

# Tests that need an elapsed wait use a wait of one second and sleep this long.
ELAPSED = 1.1

SNAPSHOT = {
    "checksum_sha256": "a" * 64,
    "size_compressed_bytes": 4096,
    "created_at": "2026-12-02T01:00:00+00:00",
}


async def entered_job(db, status="pending_review"):
    """A waiting job whose idle episode was just entered by the tick."""
    job_id = await waiting_job(db, status)
    assert await reconcile(db, job_id) == "entered"
    return job_id


async def eligible_job(db, status="pending_review"):
    """A waiting job whose episode is older than a one-second wait."""
    job_id = await entered_job(db, status)
    await asyncio.sleep(ELAPSED)
    return job_id


async def recorded_job(db):
    job_id = await eligible_job(db)
    record = await record_idle_release(db, job_id=str(job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    return job_id, record


async def set_context_key(db, job_id, key, value):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,$2::text[],$3::jsonb) WHERE id=$1",
        job_id,
        [key],
        json.dumps(value),
    )


async def open_lease(db, job_id, holder="ide-tab"):
    context = (await job_row(db, job_id))["context"]
    return await acquire_access_lease(
        db,
        owner_kind="job",
        owner_id=str(job_id),
        access_kind="ide",
        holder=holder,
        runtime_incarnation=context["workspace_container"]["_runtime_incarnation"],
    )


def without(mapping, *keys):
    return {key: value for key, value in mapping.items() if key not in keys}


# --- record_idle_release ---------------------------------------------------


@pytest.mark.asyncio
async def test_record_on_an_eligible_job(db):
    job_id = await eligible_job(db)
    before = await job_row(db, job_id)
    context = before["context"]
    episode = before["workspace_idle_episode"]

    record = await record_idle_release(db, job_id=str(job_id), wait_seconds=1)

    assert isinstance(record, IdleReleaseRecord)
    assert record.phase == "recorded"
    assert record.wait_status == "pending_review"
    assert record.episode_id == episode["episode_id"]
    assert record.episode_revision == before["workspace_idle_revision"] == 1
    assert (
        record.runtime_incarnation
        == context["workspace_container"]["_runtime_incarnation"]
    )
    assert record.workspace_generation == context["_workspace_binding"]["generation"]
    assert (
        record.ssh_host_key_fingerprint
        == context["_workspace_binding"]["ssh_host_key_fingerprint"]
    )
    assert str(UUID(record.release_id)) == record.release_id
    recorded_at = datetime.fromisoformat(record.recorded_at)
    assert recorded_at.utcoffset() == timedelta(0)
    # The database's clock: after the episode was entered, not after now.
    assert datetime.fromisoformat(episode["entered_at"]) < recorded_at
    assert recorded_at <= await db.fetchval("SELECT clock_timestamp()")

    after = await job_row(db, job_id)
    assert after["context"]["idle_release"] == asdict(record)
    # Only its own key: every other key of the context is as it was.
    assert without(after["context"], "idle_release") == context
    assert after["workspace_idle_revision"] == before["workspace_idle_revision"]
    assert after["workspace_idle_episode"] == episode
    assert after["status"] == "pending_review"


@pytest.mark.asyncio
async def test_refuses_not_waiting(db):
    job_id = await eligible_job(db)
    await set_status(db, job_id, "processing")
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "not_waiting"
    )
    assert "idle_release" not in (await job_row(db, job_id))["context"]


@pytest.mark.asyncio
async def test_refuses_warm(db):
    job_id = await entered_job(db)
    assert await record_idle_release(db, job_id=job_id, wait_seconds=900) == "warm"
    assert "idle_release" not in (await job_row(db, job_id))["context"]


@pytest.mark.asyncio
async def test_refuses_a_live_access_lease(db):
    job_id = await eligible_job(db)
    await open_lease(db, job_id)
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "access_lease"
    )


@pytest.mark.asyncio
async def test_refuses_soon_after_the_last_access(db):
    # The episode alone is past the wait; the IDE was closed a moment ago.
    job_id = await eligible_job(db)
    await close_access_lease(db, await open_lease(db, job_id))
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == "warm"
    assert await record_idle_release(db, job_id=job_id, wait_seconds=900) == "warm"

    await asyncio.sleep(ELAPSED)
    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=1),
        IdleReleaseRecord,
    )


@pytest.mark.asyncio
async def test_refuses_an_open_restore(db):
    job_id = await eligible_job(db)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_container,_snapshot_restore_required}','true') WHERE id=$1",
        job_id,
    )
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "restore_open"
    )


@pytest.mark.asyncio
async def test_refuses_a_held_restore(db):
    job_id = await eligible_job(db)
    await set_context_key(db, job_id, "workspace_restore", {"held": True})
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "restore_open"
    )

    await set_context_key(db, job_id, "workspace_restore", {"held": False})
    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=1),
        IdleReleaseRecord,
    )


@pytest.mark.asyncio
async def test_refuses_a_second_record(db):
    job_id, record = await recorded_job(db)
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "release_open"
    )
    assert (await job_row(db, job_id))["context"]["idle_release"] == asdict(record)


@pytest.mark.asyncio
async def test_refuses_another_runtime(db):
    job_id = await eligible_job(db)
    # The row names a new Pod; the episode still times the old one.
    await move_to_a_new_pod(db, job_id)
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "runtime_changed"
    )


@pytest.mark.asyncio
async def test_refuses_a_binding_without_a_pinned_host_key(db):
    job_id = await eligible_job(db)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,ssh_host_key_fingerprint}','\"MD5:aa:bb\"') "
        "WHERE id=$1",
        job_id,
    )
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "runtime_changed"
    )


@pytest.mark.asyncio
async def test_refuses_without_an_episode(db):
    job_id = await waiting_job(db, "pending_review")
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "episode_missing"
    )


@pytest.mark.asyncio
async def test_refuses_an_episode_that_times_another_wait(db):
    # The review ended and a message wait began since the last tick: the
    # episode's clock belongs to the old wait.
    job_id = await eligible_job(db, "pending_review")
    await set_status(db, job_id, "waiting_for_reply")
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "episode_missing"
    )


@pytest.mark.asyncio
async def test_refuses_while_a_child_job_shares_the_pod(db):
    job_id = await eligible_job(db)
    pod_name = (await job_row(db, job_id))["context"]["workspace_container"]["pod_name"]
    child = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status,parent_job_id,context) "
        "VALUES($1,'critic','paused',$2,$3::jsonb)",
        child,
        job_id,
        json.dumps({"workspace_container": {"pod_name": pod_name}}),
    )
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "shared_child"
    )

    # A finished child does not refuse.
    await set_status(db, child, "completed")
    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=1),
        IdleReleaseRecord,
    )


@pytest.mark.asyncio
async def test_refuses_soon_after_a_dropped_release(db):
    job_id, record = await recorded_job(db)
    await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="capture_failed",
        durations_ms={},
    )
    assert await record_idle_release(db, job_id=job_id, wait_seconds=900) == ("backoff")


@pytest.mark.asyncio
async def test_records_again_once_the_wait_has_passed_since_a_dropped_release(db):
    job_id, record = await recorded_job(db)
    await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="capture_failed",
        durations_ms={},
    )
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == "backoff"

    await asyncio.sleep(ELAPSED)
    again = await record_idle_release(db, job_id=job_id, wait_seconds=1)
    assert isinstance(again, IdleReleaseRecord)
    assert again.release_id != record.release_id


@pytest.mark.asyncio
async def test_a_released_record_is_replaced(db):
    job_id = await eligible_job(db)
    old_id = str(uuid4())
    await set_context_key(
        db, job_id, "idle_release", {"release_id": old_id, "phase": "released"}
    )

    record = await record_idle_release(db, job_id=job_id, wait_seconds=1)

    assert isinstance(record, IdleReleaseRecord)
    assert record.release_id != old_id
    assert record.phase == "recorded"
    assert (await job_row(db, job_id))["context"]["idle_release"] == asdict(record)


# --- due_idle_release_job_ids ----------------------------------------------


@pytest.mark.asyncio
async def test_due_ids_are_oldest_first_and_leave_out_the_warm(db):
    job_a = await entered_job(db)
    await asyncio.sleep(ELAPSED)
    job_b = await entered_job(db)
    no_episode = await waiting_job(db, "pending_review")
    ids = [str(job_b), str(no_episode), str(job_a)]

    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_a)
    ]

    await asyncio.sleep(ELAPSED)
    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_a),
        str(job_b),
    ]


@pytest.mark.asyncio
async def test_due_ids_put_an_open_record_first(db):
    job_a = await entered_job(db)
    await asyncio.sleep(ELAPSED)
    job_b = await entered_job(db)
    await asyncio.sleep(ELAPSED)
    job_c = await eligible_job(db)
    assert isinstance(
        await record_idle_release(db, job_id=job_c, wait_seconds=1), IdleReleaseRecord
    )
    ids = [str(job_a), str(job_b), str(job_c)]

    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_c),
        str(job_a),
        str(job_b),
    ]

    # A record in phase `released` is history, not an open release.
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{idle_release,phase}',"
        "'\"released\"') WHERE id=$1",
        job_c,
    )
    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_a),
        str(job_b),
        str(job_c),
    ]


@pytest.mark.asyncio
async def test_due_ids_leave_out_a_live_lease_and_a_fresh_drop(db):
    job_a = await entered_job(db)
    job_b = await eligible_job(db)
    ids = [str(job_a), str(job_b)]
    await open_lease(db, job_a)
    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_b)
    ]

    record = await record_idle_release(db, job_id=job_b, wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    await abandon_idle_release(
        db,
        job_id=job_b,
        release_id=record.release_id,
        reason="verify_failed",
        durations_ms={},
    )
    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == []

    await asyncio.sleep(ELAPSED)
    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_b)
    ]


@pytest.mark.asyncio
async def test_due_ids_need_no_query_without_a_valid_id(db):
    class NoPool:
        def acquire(self):
            raise AssertionError("no query expected")

    assert await due_idle_release_job_ids(NoPool(), job_ids=[], wait_seconds=1) == []
    assert (
        await due_idle_release_job_ids(
            NoPool(), job_ids=["not-a-uuid", ""], wait_seconds=1
        )
        == []
    )
    job_id = await eligible_job(db)
    assert await due_idle_release_job_ids(
        db, job_ids=["not-a-uuid", str(job_id)], wait_seconds=1
    ) == [str(job_id)]


# --- idle_release_authority ------------------------------------------------


@pytest.mark.asyncio
async def test_authority_holds_until_something_moves(db):
    job_id, record = await recorded_job(db)
    assert await idle_release_authority(db, job_id=job_id, release_id=record.release_id)

    assert await db.queue_job_for_resume(
        str(job_id), {"queued_feedback": "carry on"}, expected_status="pending_review"
    )
    assert not await idle_release_authority(
        db, job_id=job_id, release_id=record.release_id
    )


@pytest.mark.asyncio
async def test_authority_ends_with_a_live_access_lease(db):
    job_id, record = await recorded_job(db)
    await open_lease(db, job_id)
    assert not await idle_release_authority(
        db, job_id=job_id, release_id=record.release_id
    )


@pytest.mark.asyncio
async def test_authority_ends_when_the_status_changes(db):
    # A critic starts: the status moves without a Resume, the revision stays.
    job_id, record = await recorded_job(db)
    await set_status(db, job_id, "reviewing")
    assert (await job_row(db, job_id))["workspace_idle_revision"] == (
        record.episode_revision
    )
    assert not await idle_release_authority(
        db, job_id=job_id, release_id=record.release_id
    )


@pytest.mark.asyncio
async def test_authority_is_for_one_release_only(db):
    job_id, record = await recorded_job(db)
    assert not await idle_release_authority(db, job_id=job_id, release_id=str(uuid4()))
    assert await idle_release_authority(db, job_id=job_id, release_id=record.release_id)


# --- advance_idle_release --------------------------------------------------


@pytest.mark.asyncio
async def test_advance_goes_forward_only(db):
    job_id, record = await recorded_job(db)
    revision = record.episode_revision

    async def advance(phase, release_id=record.release_id, detail=None):
        return await advance_idle_release(
            db, job_id=job_id, release_id=release_id, phase=phase, detail=detail
        )

    assert await advance("captured")
    assert not await advance("quiesced")
    assert not await advance("captured")
    assert not await advance("verified", release_id=str(uuid4()))
    row = await job_row(db, job_id)
    assert row["context"]["idle_release"] == {**asdict(record), "phase": "captured"}
    assert row["workspace_idle_revision"] == revision

    assert await advance("verified", detail={"snapshot": SNAPSHOT})
    row = await job_row(db, job_id)
    assert row["context"]["idle_release"] == {
        **asdict(record),
        "phase": "verified",
        "snapshot": SNAPSHOT,
    }
    assert row["workspace_idle_revision"] == revision
    assert await idle_release_authority(db, job_id=job_id, release_id=record.release_id)


@pytest.mark.asyncio
async def test_advance_refuses_what_it_cannot_store(db):
    job_id, record = await recorded_job(db)
    for phase, detail in (
        ("bogus", None),
        ("released", None),
        ("captured", {"release_id": str(uuid4())}),
        ("captured", {"phase": "settling"}),
    ):
        with pytest.raises(ValueError):
            await advance_idle_release(
                db,
                job_id=job_id,
                release_id=record.release_id,
                phase=phase,
                detail=detail,
            )
    assert (await job_row(db, job_id))["context"]["idle_release"] == asdict(record)


# --- abandon_idle_release --------------------------------------------------


@pytest.mark.asyncio
async def test_abandon_moves_the_record(db):
    job_id, record = await recorded_job(db)
    before = await job_row(db, job_id)

    await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=str(uuid4()),
        reason="quiesce_survivors",
        durations_ms={"quiesce": 5},
    )
    assert await job_row(db, job_id) == before

    await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="quiesce_survivors",
        durations_ms={"quiesce": 1200, "capture": 0},
    )

    after = await job_row(db, job_id)
    context = after["context"]
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert without(last, "finished_at") == {
        **asdict(record),
        "outcome": "abandoned",
        "reason": "quiesce_survivors",
        "durations_ms": {"quiesce": 1200, "capture": 0},
    }
    finished_at = datetime.fromisoformat(last["finished_at"])
    assert finished_at.utcoffset() == timedelta(0)
    assert finished_at >= datetime.fromisoformat(record.recorded_at)
    assert without(context, "last_idle_release") == without(
        before["context"], "idle_release"
    )
    assert after["workspace_idle_revision"] == before["workspace_idle_revision"]
    assert after["workspace_idle_episode"] == before["workspace_idle_episode"]


@pytest.mark.asyncio
async def test_abandon_keeps_a_bounded_reason(db):
    job_id, record = await recorded_job(db)
    await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="error_" + "x" * 400,
        durations_ms={"quiesce": 1, "unknown": 2},
    )
    last = (await job_row(db, job_id))["context"]["last_idle_release"]
    assert last["reason"] == ("error_" + "x" * 400)[:200]
    assert last["durations_ms"] == {"quiesce": 1}


@pytest.mark.asyncio
async def test_abandon_after_the_job_was_cancelled(db):
    job_id, record = await recorded_job(db)
    assert await db.cancel_job(str(job_id))
    assert (await job_row(db, job_id))["status"] == "cancelled"

    await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="owner_ended",
        durations_ms={"quiesce": 3},
    )

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    assert context["last_idle_release"]["outcome"] == "abandoned"
    assert context["last_idle_release"]["reason"] == "owner_ended"
    assert context["last_idle_release"]["release_id"] == record.release_id


# --- finish_idle_release ---------------------------------------------------

DURATIONS = {"quiesce": 1, "capture": 2, "verify": 3, "settle": 4}


async def finish(db, job_id, release_id):
    await finish_idle_release(
        db,
        job_id=job_id,
        release_id=release_id,
        snapshot=SNAPSHOT,
        durations_ms=DURATIONS,
    )


@pytest.mark.asyncio
async def test_finish_keeps_the_released_record(db):
    job_id, record = await recorded_job(db)
    before = await job_row(db, job_id)
    await finish(db, job_id, str(uuid4()))
    assert await job_row(db, job_id) == before

    await finish(db, job_id, record.release_id)

    context = (await job_row(db, job_id))["context"]
    released = {**asdict(record), "phase": "released", "snapshot": SNAPSHOT}
    assert context["idle_release"] == released
    last = context["last_idle_release"]
    assert without(last, "finished_at") == {
        **released,
        "outcome": "released",
        "reason": "ok",
        "durations_ms": DURATIONS,
    }
    assert datetime.fromisoformat(last["finished_at"]).utcoffset() == timedelta(0)
    assert without(context, "idle_release", "last_idle_release") == without(
        before["context"], "idle_release"
    )


@pytest.mark.asyncio
async def test_finish_ends_the_episode(db):
    job_id, record = await recorded_job(db)
    assert (await job_row(db, job_id))["workspace_idle_revision"] == 1

    await finish(db, job_id, record.release_id)

    row = await job_row(db, job_id)
    assert row["workspace_idle_episode"] is None
    assert row["workspace_idle_revision"] == 2
    assert row["context"]["idle_release"]["phase"] == "released"


@pytest.mark.asyncio
async def test_finish_accepts_an_episode_the_tick_already_ended(db):
    job_id, record = await recorded_job(db)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_container,status}','\"suspended\"') WHERE id=$1",
        job_id,
    )
    assert await reconcile(db, job_id) == "exited"
    assert (await job_row(db, job_id))["workspace_idle_revision"] == 2

    await finish(db, job_id, record.release_id)

    row = await job_row(db, job_id)
    assert row["context"]["idle_release"]["phase"] == "released"
    assert row["context"]["last_idle_release"]["outcome"] == "released"
    assert row["workspace_idle_episode"] is None
    assert row["workspace_idle_revision"] == 2


@pytest.mark.asyncio
async def test_finish_leaves_the_episode_of_another_pod(db):
    # A late finish after the job moved to a new Pod must not end the clock
    # of the wait on that Pod.
    job_id, record = await recorded_job(db)
    await move_to_a_new_pod(db, job_id)
    assert await reconcile(db, job_id) == "rebound"
    rebound = await job_row(db, job_id)

    await finish(db, job_id, record.release_id)

    row = await job_row(db, job_id)
    assert row["context"]["idle_release"]["phase"] == "released"
    assert row["workspace_idle_episode"] == rebound["workspace_idle_episode"]
    assert row["workspace_idle_revision"] == rebound["workspace_idle_revision"]
