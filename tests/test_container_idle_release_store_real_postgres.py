"""The release record on a waiting job's row, on real PostgreSQL."""

import asyncio
import json
import logging
from dataclasses import asdict, replace
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

import pytest

from orchestrator.services.container_idle_release_store import (
    IDLE_RELEASE_PHASES,
    IdleReleaseRecord,
    abandon_idle_release,
    advance_idle_release,
    due_idle_release_job_ids,
    finish_idle_release,
    idle_release_age_seconds,
    idle_release_authority,
    idle_release_from_context,
    idle_release_snapshot,
    idle_release_stopped_by_open_work,
    record_idle_release,
)
from orchestrator.services.run_queue_reaper import reap_cycle
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
)
from orchestrator.services.workspace_sleep_gate import unfinished_work_in_row
from shared.run_queue import REAPER_GRACE_SECONDS
from shared.worker_queue import claim_worker_batch, record_worker_bundle_authorized
from shared.workspace_contract import workspace_runtime_authority_digest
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
# A "not yet" assertion never relies on the test finishing within a second:
# it uses a wait far above any runner delay, or, when "not yet" and "now"
# must be measured on the same clock, this wait and sleep.
SAME_CLOCK_WAIT = 2
SAME_CLOCK_ELAPSED = 2.2
FAR_WAIT = 900
STORE_LOGGER = "orchestrator.services.container_idle_release_store"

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


async def advance_to(db, job_id, record, phase):
    """Move a new record through every phase up to ``phase``, as the release
    does; ``verified`` carries the snapshot the release checked."""
    for step in IDLE_RELEASE_PHASES[1 : IDLE_RELEASE_PHASES.index(phase) + 1]:
        assert await advance_idle_release(
            db,
            job_id=job_id,
            release_id=record.release_id,
            phase=step,
            detail={"snapshot": SNAPSHOT} if step == "verified" else None,
        )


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


async def set_record_phase(db, job_id, phase):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{idle_release,phase}',"
        "to_jsonb($2::text)) WHERE id=$1",
        job_id,
        phase,
    )


async def set_workspace(db, job_id, **fields):
    """Change the job's workspace record past the runtime-authority guards."""
    for key, value in fields.items():
        await write_past_the_guards(
            db,
            "UPDATE jobs SET context=jsonb_set(context,"
            "ARRAY['workspace_container',$2::text],to_jsonb($3::text)) WHERE id=$1",
            job_id,
            key,
            value,
        )


# --- unfinished execution work ---------------------------------------------

#: Every kind of unfinished execution work: a completion command in each open
#: state, the claim of a control, and a worker batch that a worker holds.
OPEN_WORK = ("pending", "finalizing", "parked", "claim", "leased")
#: What the log calls each of them.
WORK_NAMES = {
    "pending": "command",
    "finalizing": "command",
    "parked": "command",
    "claim": "control_claim",
    "leased": "worker_batch",
}


async def add_command(db, job_id, state):
    """A completion command of the job, in the shape ``state`` requires."""
    await db.execute(
        """
        INSERT INTO job_completion_commands (
            job_id, report_seq, client_report_id, payload, payload_digest,
            origin, requested_by, state, attempts, max_attempts,
            run_after, deadline_at, code_version,
            outcome, finalized_at, error_code
        ) VALUES (
            $1, 1, $2, '{}'::jsonb, 'open-work', 'operator',
            'sleep-real-pg', $3::text, 0, 5, now(),
            now() + interval '1 hour', 'open-work-test',
            CASE WHEN $3::text='done' THEN '{}'::jsonb END,
            CASE WHEN $3::text='done' THEN now() END,
            CASE WHEN $3::text='parked' THEN 'open-work-test' END
        )
        """,
        job_id,
        uuid4(),
        state,
    )


async def add_worker_batch(db, job_id, state, *, seconds_left=3600):
    """The job's worker queue row; the job moves to the stateless lane. A
    ``leased`` one has a lease with ``seconds_left``."""
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", job_id)
    await db.execute(
        "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,input_seq,"
        "consumed_seq,leased_by,leased_until) "
        "VALUES($1,'worker_batch',$2::text,11,1,0,"
        "CASE WHEN $2::text='leased' THEN 'worker-pod' END,"
        "CASE WHEN $2::text='leased' THEN "
        "clock_timestamp()+make_interval(secs => $3::float8) END)",
        job_id,
        state,
        float(seconds_left),
    )


async def add_control_claim(db, job_id, *, seconds_left):
    """The marker ``CompletionControl.claim_job`` writes, with its expiry on
    the database's clock."""
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{_completion_control_claim}',"
        "jsonb_build_object('version',1,'claim_id',$2::text,"
        "'source','cancel_job','expires_epoch',"
        "extract(epoch FROM clock_timestamp())+$3::float8)) WHERE id=$1",
        job_id,
        str(uuid4()),
        float(seconds_left),
    )


async def add_talk(db, job_id, status, *, began=0, accepted=None, handoff=None):
    """A live talk with the job; ``began`` and ``accepted`` are seconds ago."""
    return await db.fetchval(
        "INSERT INTO live_sessions(provider_session_id,origin,status,job_id,"
        "created_at,accepted_at,handoff) VALUES(gen_random_uuid()::text,'api',$1,$2,"
        "now()-make_interval(secs=>$3::int),now()-make_interval(secs=>$4::int),"
        "$5::jsonb) RETURNING id",
        status,
        job_id,
        began,
        accepted,
        json.dumps({} if handoff is None else handoff),
    )


async def end_talks(db, job_id):
    await db.execute("UPDATE live_sessions SET status='ended' WHERE job_id=$1", job_id)


async def start_work(db, job_id, kind):
    """One of :data:`OPEN_WORK`, or its finished counterpart: ``done``,
    ``expired_claim``, ``queued_unit``, ``expired_lease``."""
    if kind == "claim":
        await add_control_claim(db, job_id, seconds_left=3600)
    elif kind == "expired_claim":
        await add_control_claim(db, job_id, seconds_left=-1)
    elif kind == "leased":
        await add_worker_batch(db, job_id, "leased")
    elif kind == "expired_lease":
        await add_worker_batch(
            db, job_id, "leased", seconds_left=-REAPER_GRACE_SECONDS - 1
        )
    elif kind == "queued_unit":
        await add_worker_batch(db, job_id, "queued")
    else:
        await add_command(db, job_id, kind)


async def remove_work(db, job_id):
    await db.execute("DELETE FROM job_completion_commands WHERE job_id=$1", job_id)
    await db.execute("DELETE FROM run_queue WHERE unit_id=$1", job_id)
    await db.execute(
        "UPDATE jobs SET context=context-'_completion_control_claim' WHERE id=$1",
        job_id,
    )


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
    job_id = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    await close_access_lease(db, await open_lease(db, job_id))
    assert (
        await record_idle_release(db, job_id=job_id, wait_seconds=SAME_CLOCK_WAIT)
        == "warm"
    )
    assert await record_idle_release(db, job_id=job_id, wait_seconds=FAR_WAIT) == "warm"

    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=SAME_CLOCK_WAIT),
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


#: What a scholar or a critic carries: the flag, and no workspace record of
#: its own. It rides its parent's Pod.
INHERITS = {"inherits_parent_workspace": True}


async def insert_job(db, *, parent_id=None, context=None, status="paused"):
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status,parent_job_id,context) "
        "VALUES($1,'job',$2,$3,$4::jsonb)",
        job_id,
        status,
        parent_id,
        json.dumps(context or {}),
    )
    return job_id


@pytest.mark.asyncio
@pytest.mark.parametrize("finished", ["completed", "failed", "cancelled"])
async def test_refuses_while_a_child_inherits_the_workspace(db, finished):
    job_id = await eligible_job(db)
    child = await insert_job(db, parent_id=job_id, context=INHERITS)
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "shared_child"
    )

    # A finished child does not refuse.
    await set_status(db, child, finished)
    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=1),
        IdleReleaseRecord,
    )


@pytest.mark.asyncio
async def test_a_child_that_inherits_another_jobs_workspace_does_not_refuse(db):
    job_id = await eligible_job(db)
    other = await insert_job(db, status="waiting")
    await insert_job(db, parent_id=other, context=INHERITS)

    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=1),
        IdleReleaseRecord,
    )


@pytest.mark.asyncio
async def test_the_inherit_flag_refuses_without_a_pod_name(db):
    job_id = await eligible_job(db)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=context #- '{workspace_container,pod_name}' "
        "WHERE id=$1",
        job_id,
    )
    assert (
        "pod_name" not in (await job_row(db, job_id))["context"]["workspace_container"]
    )
    await insert_job(db, parent_id=job_id, context=INHERITS)

    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "shared_child"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("work", OPEN_WORK)
async def test_open_work_refuses_the_record(db, caplog, work):
    job_id = await eligible_job(db)
    await start_work(db, job_id, work)

    with caplog.at_level(logging.INFO, logger=STORE_LOGGER):
        assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
            "completion_open"
        )
    assert "idle_release" not in (await job_row(db, job_id))["context"]
    [line] = [r.getMessage() for r in caplog.records if r.name == STORE_LOGGER]
    assert str(job_id) in line and WORK_NAMES[work] in line


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "work", ["done", "expired_claim", "queued_unit", "expired_lease"]
)
async def test_finished_work_does_not(db, work):
    job_id = await eligible_job(db)
    await start_work(db, job_id, work)

    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=1),
        IdleReleaseRecord,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["pending_review", "waiting_for_reply"])
async def test_the_lease_of_a_dead_worker_does_not_keep_the_job_awake(db, status):
    """A worker claimed the job, got its bundle, brought the job to its wait
    and died before it gave the batch back. The reaper leaves such a lease
    alone for as long as the job waits, so nothing ever ends it: only its
    expiry says that nobody works on the job any more."""
    job_id = await waiting_job(db, "paused")
    await db.execute(
        "UPDATE jobs SET execution_lane='stateless',"
        """config_override='{"workspace":{"backend":"sandbox"}}'::jsonb """
        "WHERE id=$1",
        job_id,
    )
    admitted, _ = await db.admit_stateless_worker_job(
        str(job_id), fair_key=None, priority=5
    )
    assert admitted
    claim = await claim_worker_batch(db, pod_name="worker", affinity_grace_seconds=0)
    assert claim is not None and claim.unit_id == job_id
    digest = workspace_runtime_authority_digest(
        await job_row(db, job_id), vm_mode="external"
    )
    assert digest is not None
    async with db.acquire() as conn:
        assert await record_worker_bundle_authorized(
            conn,
            job_id=job_id,
            lease_token=claim.lease_token,
            authority_digest=digest,
        )
    await set_status(db, job_id, status)
    assert await reconcile(db, job_id) == "entered"
    await asyncio.sleep(ELAPSED)

    async def record():
        return await record_idle_release(db, job_id=job_id, wait_seconds=1)

    async def lease_ran_out(seconds_ago):
        await db.execute(
            "UPDATE run_queue SET leased_until="
            "clock_timestamp()-make_interval(secs => $2::float8) WHERE unit_id=$1",
            job_id,
            float(seconds_ago),
        )

    assert await record() == "completion_open"
    # A late heartbeat may still renew it: the reaper would wait as well.
    await lease_ran_out(REAPER_GRACE_SECONDS - 15)
    assert await record() == "completion_open"

    await lease_ran_out(REAPER_GRACE_SECONDS + 1)
    async with db.acquire() as conn:
        await reap_cycle(conn)
    unit = await db.fetchrow(
        "SELECT state,lease_token FROM run_queue WHERE unit_id=$1", job_id
    )
    assert (unit["state"], unit["lease_token"]) == ("leased", claim.lease_token)
    assert (await job_row(db, job_id))["status"] == status

    assert isinstance(await record(), IdleReleaseRecord)


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", ["true", "false"])
async def test_a_command_counts_with_the_commands_switched_on_and_off(
    db, monkeypatch, commands
):
    # A command accepted while they were on is still there after they went off.
    monkeypatch.setenv("COMPLETION_COMMANDS_ENABLED", commands)
    job_id = await eligible_job(db)
    await start_work(db, job_id, "parked")
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "completion_open"
    )


@pytest.mark.asyncio
async def test_open_work_is_named_before_a_shared_child(db):
    # Both hold the job; the answer is the first check that applies.
    job_id = await eligible_job(db)
    await insert_job(db, parent_id=job_id, context=INHERITS)
    await start_work(db, job_id, "parked")
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "completion_open"
    )

    await remove_work(db, job_id)
    assert await record_idle_release(db, job_id=job_id, wait_seconds=1) == (
        "shared_child"
    )


@pytest.mark.asyncio
async def test_the_worker_batch_is_read_without_its_lock(db):
    # A worker's claim holds the queue row and then waits for the job's row,
    # which the record holds: waiting for the queue row here is a deadlock.
    job_id = await eligible_job(db)
    await start_work(db, job_id, "leased")
    async with db.acquire() as conn, conn.transaction():
        await conn.fetchrow(
            "SELECT 1 FROM run_queue WHERE unit_id=$1 FOR UPDATE", job_id
        )
        answer = await asyncio.wait_for(
            record_idle_release(db, job_id=job_id, wait_seconds=1), 10
        )
    assert answer == "completion_open"


def test_a_claim_is_measured_with_the_databases_clock():
    # Long over on this machine's clock, still open on the one in the row.
    context = {"_completion_control_claim": {"version": 1, "expires_epoch": 1000.0}}
    row = {"command_open": False, "worker_batch_leased": False, "live_talk": False}

    assert unfinished_work_in_row({**row, "now_epoch": 999.0}, context) == (
        "control_claim"
    )
    assert unfinished_work_in_row({**row, "now_epoch": 1001.0}, context) is None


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
    assert (
        await record_idle_release(db, job_id=job_id, wait_seconds=FAR_WAIT) == "backoff"
    )

    await asyncio.sleep(ELAPSED)
    again = await record_idle_release(db, job_id=job_id, wait_seconds=1)
    assert isinstance(again, IdleReleaseRecord)
    assert again.release_id != record.release_id


@pytest.mark.asyncio
async def test_a_released_record_is_replaced(db):
    job_id, first = await recorded_job(db)
    await set_record_phase(db, job_id, "released")

    record = await record_idle_release(db, job_id=job_id, wait_seconds=1)

    assert isinstance(record, IdleReleaseRecord)
    assert record.release_id != first.release_id
    assert record.phase == "recorded"
    assert (await job_row(db, job_id))["context"]["idle_release"] == asdict(record)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored",
    ["not a record", None, {"phase": "recorded"}, {"release_id": "r", "phase": 1}],
    ids=["text", "null", "no_release_id", "wrong_types"],
)
async def test_an_unreadable_record_is_replaced(db, stored):
    job_id = await eligible_job(db)
    await set_context_key(db, job_id, "idle_release", stored)

    record = await record_idle_release(db, job_id=job_id, wait_seconds=1)

    assert isinstance(record, IdleReleaseRecord)
    assert (await job_row(db, job_id))["context"]["idle_release"] == asdict(record)


# --- due_idle_release_job_ids ----------------------------------------------


@pytest.mark.asyncio
async def test_due_ids_are_oldest_first_and_leave_out_the_warm(db):
    job_a = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    job_b = await entered_job(db)
    no_episode = await waiting_job(db, "pending_review")
    ids = [str(job_b), str(no_episode), str(job_a)]

    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_a)]

    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_a), str(job_b)]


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
    await set_record_phase(db, job_c, "released")
    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=1) == [
        str(job_a),
        str(job_b),
        str(job_c),
    ]


@pytest.mark.asyncio
async def test_due_ids_return_an_open_record_whatever_its_leases(db):
    job_id, _ = await recorded_job(db)
    await open_lease(db, job_id)
    assert await due_idle_release_job_ids(
        db, job_ids=[str(job_id)], wait_seconds=FAR_WAIT
    ) == [str(job_id)]


@pytest.mark.asyncio
async def test_due_ids_do_not_count_an_unreadable_record_as_open(db):
    job_a = await entered_job(db)
    await asyncio.sleep(ELAPSED)
    job_b = await eligible_job(db)
    await set_context_key(db, job_b, "idle_release", {"phase": "recorded"})
    assert await due_idle_release_job_ids(
        db, job_ids=[str(job_b), str(job_a)], wait_seconds=1
    ) == [str(job_a), str(job_b)]


@pytest.mark.asyncio
async def test_due_ids_leave_out_a_live_lease_and_a_fresh_drop(db):
    job_a = await entered_job(db)
    job_b = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    ids = [str(job_a), str(job_b)]
    await open_lease(db, job_a)
    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_b)]

    record = await record_idle_release(db, job_id=job_b, wait_seconds=SAME_CLOCK_WAIT)
    assert isinstance(record, IdleReleaseRecord)
    assert await abandon_idle_release(
        db,
        job_id=job_b,
        release_id=record.release_id,
        reason="verify_failed",
        durations_ms={},
    )
    assert (
        await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT)
        == []
    )

    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_b)]


@pytest.mark.asyncio
async def test_due_ids_leave_out_a_job_soon_after_its_last_access(db):
    job_id = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    await close_access_lease(db, await open_lease(db, job_id))
    ids = [str(job_id)]

    assert await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=FAR_WAIT) == []
    # The episode alone is due on this clock; the access just now is not.
    assert (
        await due_idle_release_job_ids(db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT)
        == []
    )

    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_id)]


async def drop(db, job_id):
    """Record a release of the job and drop it at once."""
    record = await record_idle_release(db, job_id=job_id, wait_seconds=SAME_CLOCK_WAIT)
    assert isinstance(record, IdleReleaseRecord)
    assert await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="identity_changed",
        durations_ms={},
    )


@pytest.mark.asyncio
async def test_due_ids_put_a_job_never_tried_before_one_whose_release_was_dropped(db):
    job_a = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    job_b = await entered_job(db)
    await drop(db, job_a)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)

    assert await due_idle_release_job_ids(
        db, job_ids=[str(job_a), str(job_b)], wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_b), str(job_a)]


@pytest.mark.asyncio
async def test_due_ids_offer_jobs_whose_releases_keep_failing_least_recently_dropped_first(
    db,
):
    # C3 has the oldest episode.
    job_c3 = await entered_job(db)
    job_c2 = await entered_job(db)
    job_c1 = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    for job_id in (job_c1, job_c2, job_c3):
        await drop(db, job_id)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    ids = [str(job_c3), str(job_c2), str(job_c1)]

    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_c1), str(job_c2), str(job_c3)]

    await drop(db, job_c1)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    assert await due_idle_release_job_ids(
        db, job_ids=ids, wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_c2), str(job_c3), str(job_c1)]


@pytest.mark.asyncio
async def test_due_ids_count_a_drop_only_in_the_episode_it_happened_in(db):
    job_a = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)
    await drop(db, job_a)
    await set_status(db, job_a, "processing")
    assert await reconcile(db, job_a) == "exited"
    await set_status(db, job_a, "pending_review")
    assert await reconcile(db, job_a) == "entered"
    job_c = await entered_job(db)
    await asyncio.sleep(SAME_CLOCK_ELAPSED)

    # The drop came before A's current episode: A was not tried in it.
    assert await due_idle_release_job_ids(
        db, job_ids=[str(job_c), str(job_a)], wait_seconds=SAME_CLOCK_WAIT
    ) == [str(job_a), str(job_c)]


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


async def authority(db, job_id, record):
    return await idle_release_authority(db, job_id=job_id, release_id=record.release_id)


@pytest.mark.asyncio
async def test_authority_ends_when_the_episode_moves_to_another_pod(db):
    job_id, record = await recorded_job(db)
    await move_to_a_new_pod(db, job_id)
    assert await reconcile(db, job_id) == "rebound"
    row = await job_row(db, job_id)
    assert row["status"] == record.wait_status
    assert row["workspace_idle_revision"] == record.episode_revision + 1
    assert not await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_authority_ends_when_the_switch_goes_off(db, monkeypatch):
    # The tick ends the episode; status, Pod and wait stay as they were, so
    # only the revision tells.
    job_id, record = await recorded_job(db)
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    assert await reconcile(db, job_id) == "exited"
    row = await job_row(db, job_id)
    assert row["status"] == record.wait_status
    assert row["workspace_idle_episode"] is None
    assert (
        row["context"]["workspace_container"]["_runtime_incarnation"]
        == record.runtime_incarnation
    )
    assert not await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_authority_ends_when_an_agent_is_assigned(db):
    job_id, record = await recorded_job(db)
    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('worker_base',$1,'ready') RETURNING id",
        "idle-release-" + uuid4().hex,
    )
    await db.execute("UPDATE jobs SET assigned_agent_id=$2 WHERE id=$1", job_id, agent)
    row = await job_row(db, job_id)
    assert row["status"] == record.wait_status
    assert row["workspace_idle_revision"] == record.episode_revision
    assert not await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_authority_ends_when_a_paused_wait_is_no_longer_for_a_person(db):
    job_id = await waiting_job(db, "paused")
    await set_context_key(
        db,
        job_id,
        "_operator_pause_hold",
        {"version": 1, "source": "public_pause", "hold_id": "hold-" + uuid4().hex},
    )
    assert await reconcile(db, job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    record = await record_idle_release(db, job_id=job_id, wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    assert record.wait_status == "paused"
    assert await authority(db, job_id, record)

    # A worker execution hold ends the wait for a person; the status stays
    # `paused` and nothing has reconciled the episode yet.
    await set_context_key(
        db, job_id, "_worker_execution_hold", {"reason": "idle-release-test"}
    )
    row = await job_row(db, job_id)
    assert row["status"] == "paused"
    assert row["workspace_idle_revision"] == record.episode_revision
    assert not await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_authority_ends_when_the_pod_changes_without_a_reconcile(db):
    job_id, record = await recorded_job(db)
    await move_to_a_new_pod(db, job_id)
    assert (await job_row(db, job_id))["workspace_idle_revision"] == (
        record.episode_revision
    )
    assert not await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_authority_ends_when_the_workspace_is_not_ready(db):
    job_id, record = await recorded_job(db)
    await set_workspace(db, job_id, status="failed")
    assert (await job_row(db, job_id))["workspace_idle_revision"] == (
        record.episode_revision
    )
    assert not await authority(db, job_id, record)


@pytest.mark.asyncio
@pytest.mark.parametrize("work", OPEN_WORK)
async def test_the_authority_ends_with_open_work(db, work):
    job_id, record = await recorded_job(db)
    release = {"job_id": job_id, "release_id": record.release_id}
    assert await authority(db, job_id, record)
    assert await idle_release_stopped_by_open_work(db, **release) is None

    await start_work(db, job_id, work)
    assert not await authority(db, job_id, record)
    assert await idle_release_stopped_by_open_work(db, **release) == WORK_NAMES[work]

    await remove_work(db, job_id)
    assert await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_the_authority_ends_with_a_live_talk(db):
    job_id, record = await recorded_job(db)
    release = {"job_id": job_id, "release_id": record.release_id}

    await add_talk(db, job_id, "ringing")
    assert not await authority(db, job_id, record)
    assert await idle_release_stopped_by_open_work(db, **release) == "live_talk"

    await end_talks(db, job_id)
    assert await authority(db, job_id, record)


@pytest.mark.asyncio
async def test_a_job_somebody_talks_to_does_not_take_the_turn_of_another(db):
    talking = str(await entered_job(db))
    await add_talk(db, UUID(talking), "active", accepted=0)
    await asyncio.sleep(0.01)
    other = str(await eligible_job(db))
    unfinished = {}

    due = await due_idle_release_job_ids(
        db, job_ids=[talking, other], wait_seconds=1, unfinished=unfinished
    )

    assert due == [other, talking]
    assert unfinished == {talking: "live_talk"}


@pytest.mark.asyncio
@pytest.mark.parametrize("shares", ["by_the_flag", "by_the_pod_name"])
async def test_the_authority_ends_with_a_child_on_the_pod(db, shares):
    job_id, record = await recorded_job(db)
    release = {"job_id": job_id, "release_id": record.release_id}
    context = INHERITS
    if shares == "by_the_pod_name":
        workspace = (await job_row(db, job_id))["context"]["workspace_container"]
        context = {"workspace_container": {"pod_name": workspace["pod_name"]}}
    child = await insert_job(db, parent_id=job_id, context=context, status="completed")
    # Neither a child that has ended nor one on a Pod of its own holds it.
    await insert_job(
        db, parent_id=job_id, context={"workspace_container": {"pod_name": "its-own"}}
    )
    assert await idle_release_authority(db, **release) is True

    await set_status(db, child, "paused")
    assert await idle_release_authority(db, **release) is False
    assert await idle_release_stopped_by_open_work(db, **release) == "shared_child"

    # The job's own work is named first, as when the release is recorded.
    await start_work(db, job_id, "parked")
    assert await idle_release_stopped_by_open_work(db, **release) == "command"
    await remove_work(db, job_id)
    await set_status(db, child, "cancelled")
    assert await idle_release_authority(db, **release) is True


@pytest.mark.asyncio
async def test_open_work_is_not_the_reason_once_a_person_acted(db):
    # The job was resumed and a worker runs it: the work came with the act.
    job_id, record = await recorded_job(db)
    assert await db.queue_job_for_resume(str(job_id))
    await start_work(db, job_id, "leased")

    assert not await authority(db, job_id, record)
    assert (
        await idle_release_stopped_by_open_work(
            db, job_id=job_id, release_id=record.release_id
        )
        is None
    )


@pytest.mark.asyncio
async def test_authority_ends_once_the_release_is_finished(db):
    job_id, record = await recorded_job(db)
    await finish(db, job_id, record.release_id)
    assert not await authority(db, job_id, record)

    # A `released` record has none even while nothing else moved.
    job_id, record = await recorded_job(db)
    await set_record_phase(db, job_id, "released")
    assert not await authority(db, job_id, record)


# --- advance_idle_release --------------------------------------------------


@pytest.mark.asyncio
async def test_advance_goes_forward_only(db):
    job_id, record = await recorded_job(db)
    revision = record.episode_revision

    async def advance(phase, release_id=record.release_id, detail=None):
        return await advance_idle_release(
            db, job_id=job_id, release_id=release_id, phase=phase, detail=detail
        )

    # A phase cannot be skipped: a record reaches each phase from the one
    # before it.
    assert not await advance("captured")
    assert (await job_row(db, job_id))["context"]["idle_release"] == asdict(record)
    assert await advance("quiesced")
    assert await advance("captured")
    assert not await advance("quiesced")
    assert not await advance("captured")
    assert not await advance("settling")
    assert not await advance(
        "verified", release_id=str(uuid4()), detail={"snapshot": SNAPSHOT}
    )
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


@pytest.mark.asyncio
async def test_advance_to_verified_needs_the_snapshot_checksum(db):
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "captured")
    before = await job_row(db, job_id)
    for detail in (
        None,
        {},
        {"snapshot": "a" * 64},
        {"snapshot": {}},
        {"snapshot": without(SNAPSHOT, "checksum_sha256")},
        {"snapshot": {**SNAPSHOT, "checksum_sha256": ""}},
        {"snapshot": {**SNAPSHOT, "checksum_sha256": 7}},
    ):
        with pytest.raises(ValueError):
            await advance_idle_release(
                db,
                job_id=job_id,
                release_id=record.release_id,
                phase="verified",
                detail=detail,
            )
    assert await job_row(db, job_id) == before

    assert await advance_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        phase="verified",
        detail={"snapshot": SNAPSHOT},
    )


@pytest.mark.asyncio
async def test_advance_takes_a_snapshot_only_at_verified(db):
    # The checksum stored at ``verified`` is the one the release re-hashed;
    # no later phase, and no earlier one, may write another.
    job_id, record = await recorded_job(db)
    other = {"snapshot": {**SNAPSHOT, "checksum_sha256": "b" * 64}}
    for phase in ("quiesced", "captured", "verified", "settling"):
        if phase != "verified":
            before = await job_row(db, job_id)
            with pytest.raises(ValueError):
                await advance_idle_release(
                    db,
                    job_id=job_id,
                    release_id=record.release_id,
                    phase=phase,
                    detail=other,
                )
            assert await job_row(db, job_id) == before
        assert await advance_idle_release(
            db,
            job_id=job_id,
            release_id=record.release_id,
            phase=phase,
            detail={"snapshot": SNAPSHOT} if phase == "verified" else None,
        )
    stored = (await job_row(db, job_id))["context"]["idle_release"]
    assert stored["phase"] == "settling"
    assert stored["snapshot"] == SNAPSHOT


CLAIM = "8f0f1c52-6a5e-4d3e-9d6b-2f5f6d1b7a01"


@pytest.mark.asyncio
async def test_a_phase_can_be_skipped_only_with_a_claim(db):
    async def advance(job_id, record, phase):
        return await advance_idle_release(
            db,
            job_id=job_id,
            release_id=record.release_id,
            phase=phase,
            detail={"snapshot": SNAPSHOT} if phase == "verified" else None,
        )

    # Without a claim no phase is skipped.
    job_id, record = await recorded_job(db)
    assert record.pvc_uid is None
    assert not await advance(job_id, record, "settling")
    assert await advance(job_id, record, "quiesced")
    assert not await advance(job_id, record, "settling")
    assert not await advance(job_id, record, "verified")

    # With one nothing is captured: `settling` follows `quiesced`, and only it.
    job_id = await eligible_job(db)
    await put_on_the_claim(db, job_id, CLAIM)
    record = await record_idle_release(db, job_id=str(job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord) and record.pvc_uid == CLAIM
    assert not await advance(job_id, record, "settling")
    assert await advance(job_id, record, "quiesced")
    assert not await advance(job_id, record, "quiesced")
    assert not await advance(job_id, record, "captured")
    assert not await advance(job_id, record, "verified")
    assert await advance(job_id, record, "settling")
    assert not await advance(job_id, record, "settling")
    stored = (await job_row(db, job_id))["context"]["idle_release"]
    assert stored == {**asdict(record), "phase": "settling"}


async def put_on_the_claim(db, job_id, claim):
    """The job's binding names the volume claim ``claim``."""
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,backing_id}',to_jsonb($2::text)) WHERE id=$1",
        job_id,
        f"k8s-pvc:agent-workspaces:{claim}",
    )


@pytest.mark.asyncio
async def test_a_record_from_before_the_claim_was_kept_still_parses(db):
    _job_id, record = await recorded_job(db)
    older = without(asdict(record), "pvc_uid")
    assert idle_release_from_context({"idle_release": older}) == record
    for value in ("", 7, {}):
        assert (
            idle_release_from_context({"idle_release": {**older, "pvc_uid": value}})
            is None
        )


@pytest.mark.asyncio
async def test_jobs_with_unfinished_work_do_not_take_every_turn(db, caplog):
    """Completion commands are off, and a command of each of three jobs was
    left over. They wait longest, and were never tried: a release refuses
    them without a write. A fourth job that can sleep comes first."""
    stuck = []
    for _ in range(3):
        job_id = await entered_job(db)
        await add_command(db, job_id, "parked")
        stuck.append(str(job_id))
    await asyncio.sleep(0.01)
    fourth = str(await eligible_job(db))

    due = await due_idle_release_job_ids(db, job_ids=[*stuck, fourth], wait_seconds=1)

    # They stay on offer, oldest wait first, and a turn names them in the log.
    assert due == [fourth, *stuck]
    caplog.set_level(logging.INFO, logger=STORE_LOGGER)
    assert isinstance(
        await record_idle_release(db, job_id=due[0], wait_seconds=1),
        IdleReleaseRecord,
    )
    assert (
        await record_idle_release(db, job_id=due[1], wait_seconds=1)
        == "completion_open"
    )
    assert any(due[1] in r.getMessage() for r in caplog.records)

    # Once its work is finished a job has its place again.
    await remove_work(db, UUID(stuck[2]))
    assert await due_idle_release_job_ids(db, job_ids=stuck, wait_seconds=1) == [
        stuck[2],
        stuck[0],
        stuck[1],
    ]


@pytest.mark.asyncio
async def test_releases_whose_pod_does_not_go_do_not_take_every_turn(db):
    """Three releases are over but for their Pods, which stay (a node that is
    away, for example). Their turn can only look again, so it comes after the
    job that can sleep, and before the one that no release can help."""
    pending = []
    for _ in range(3):
        job_id, record = await recorded_job(db)
        await advance_to(db, job_id, record, "settling")
        await set_workspace(db, job_id, status="retiring_process_zero")
        pending.append(str(job_id))
    blocked = str(await eligible_job(db))
    await add_command(db, UUID(blocked), "parked")
    due = str(await eligible_job(db))
    # Its settle was not admitted yet: this one is finished or dropped first.
    opened, record = await recorded_job(db)
    await advance_to(db, opened, record, "settling")
    unfinished = {}

    assert await due_idle_release_job_ids(
        db,
        job_ids=[*pending, blocked, due, str(opened)],
        wait_seconds=1,
        unfinished=unfinished,
    ) == [str(opened), due, *pending, blocked]
    # The caller can name the job that is left without a turn.
    assert unfinished == {blocked: "command"}


# --- idle_release_age_seconds ---------------------------------------------


@pytest.mark.asyncio
async def test_the_age_of_a_record_is_read_on_the_database_clock(db):
    job_id, record = await recorded_job(db)
    age = await idle_release_age_seconds(
        db, job_id=job_id, release_id=record.release_id
    )
    assert 0 <= age < 60

    # Twenty minutes before the database's own clock, written with it.
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{idle_release,recorded_at}',"
        "to_jsonb(to_char((clock_timestamp() - interval '20 minutes') "
        "AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"+00:00\"'))) "
        "WHERE id=$1",
        job_id,
    )
    age = await idle_release_age_seconds(
        db, job_id=job_id, release_id=record.release_id
    )
    assert 1200 <= age < 1260

    # Only for this release's stored record, and only a readable time.
    assert (
        await idle_release_age_seconds(db, job_id=job_id, release_id=str(uuid4()))
        is None
    )
    await set_context_key(
        db, job_id, "idle_release", {**asdict(record), "recorded_at": "soon"}
    )
    assert (
        await idle_release_age_seconds(db, job_id=job_id, release_id=record.release_id)
        is None
    )
    assert (
        await idle_release_age_seconds(
            db, job_id=str(uuid4()), release_id=record.release_id
        )
        is None
    )
    assert (
        await idle_release_age_seconds(
            db, job_id="not-a-job", release_id=record.release_id
        )
        is None
    )


# --- abandon_idle_release --------------------------------------------------


@pytest.mark.asyncio
async def test_abandon_moves_the_record(db):
    job_id, record = await recorded_job(db)
    before = await job_row(db, job_id)

    assert not await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=str(uuid4()),
        reason="quiesce_survivors",
        durations_ms={"quiesce": 5},
    )
    assert await job_row(db, job_id) == before

    assert await abandon_idle_release(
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
    # A quiesce reason may have stopped processes: the drop also arms the
    # agent's "kept" notice (tests/test_job_workspace_restore_record_real_postgres.py).
    assert context["workspace_restore"]["source"] == "kept"
    assert without(context, "last_idle_release", "workspace_restore") == without(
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

    assert await abandon_idle_release(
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


async def abandon(db, job_id, record):
    return await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="interrupted",
        durations_ms={},
    )


@pytest.mark.asyncio
async def test_abandon_refuses_a_released_record(db):
    job_id, record = await recorded_job(db)
    await finish(db, job_id, record.release_id)
    before = await job_row(db, job_id)

    assert not await abandon(db, job_id, record)

    assert await job_row(db, job_id) == before
    assert before["context"]["last_idle_release"]["outcome"] == "released"


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["retiring_process_zero", "suspended"])
async def test_abandon_refuses_once_the_settle_is_admitted(db, status):
    # The database admitted the settle for the record's Pod: the Pod is being
    # (or has been) deleted, so the release can no longer be dropped.
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "settling")
    await set_workspace(db, job_id, status=status)
    before = await job_row(db, job_id)

    assert not await abandon(db, job_id, record)

    after = await job_row(db, job_id)
    assert after == before
    assert after["context"]["idle_release"]["phase"] == "settling"
    assert "last_idle_release" not in after["context"]


@pytest.mark.asyncio
@pytest.mark.parametrize("workspace", ["still_ready", "suspended_on_another_pod"])
async def test_abandon_drops_a_settling_record_whose_settle_was_not_admitted(
    db, workspace
):
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "settling")
    if workspace == "suspended_on_another_pod":
        await set_workspace(
            db, job_id, status="suspended", _runtime_incarnation=str(uuid4())
        )

    assert await abandon(db, job_id, record)

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    assert context["last_idle_release"]["outcome"] == "abandoned"
    assert context["last_idle_release"]["phase"] == "settling"


@pytest.mark.asyncio
async def test_abandon_drops_an_early_record_on_a_pod_another_cleanup_retires(db):
    # Another cleanup of the same Pod was admitted: the workspace record says
    # retiring_process_zero for the record's Pod. The release never reached
    # its settle, so nothing of it is being deleted and it can be dropped.
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "captured")
    await set_workspace(db, job_id, status="retiring_process_zero")
    workspace = (await job_row(db, job_id))["context"]["workspace_container"]
    assert workspace["_runtime_incarnation"] == record.runtime_incarnation

    assert await abandon(db, job_id, record)

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["release_id"], last["phase"]) == (record.release_id, "captured")
    assert (last["outcome"], last["reason"]) == ("abandoned", "interrupted")


@pytest.mark.asyncio
async def test_abandon_of_a_record_of_another_pod_arms_no_notice(db):
    # The job was restored into a new Pod while the record of the old one
    # stayed. Dropping that record says nothing to the agent: the processes
    # the old release may have stopped ran in a Pod the agent no longer uses.
    job_id, record = await recorded_job(db)
    await move_to_a_new_pod(db, job_id)

    assert await abandon(db, job_id, record)

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["release_id"], last["outcome"], last["reason"]) == (
        record.release_id,
        "abandoned",
        "interrupted",
    )
    assert "workspace_restore" not in context


@pytest.mark.asyncio
async def test_abandon_of_a_record_whose_pod_went_with_its_job_arms_no_notice(db):
    # The job ended while its release was open, and the job-end teardown
    # deleted the Pod the record names: the workspace record is `deleted` and
    # keeps that Pod's UID. The agent never works in that Pod again, so
    # dropping the record says nothing to it.
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "captured")
    assert await db.cancel_job(str(job_id))
    await set_workspace(db, job_id, status="deleted")
    workspace = (await job_row(db, job_id))["context"]["workspace_container"]
    assert workspace["_runtime_incarnation"] == record.runtime_incarnation

    assert await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason="owner_ended",
        durations_ms={},
    )

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["release_id"], last["phase"], last["outcome"], last["reason"]) == (
        record.release_id,
        "captured",
        "abandoned",
        "owner_ended",
    )
    assert "workspace_restore" not in context


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["suspended", "retiring_process_zero"])
async def test_abandon_of_a_record_whose_pod_is_going_arms_no_notice(db, status):
    # The notice says "Its files are unchanged", which only a Pod that stays
    # can promise.
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "quiesced")
    await set_workspace(db, job_id, status=status)

    assert await abandon(db, job_id, record)

    context = (await job_row(db, job_id))["context"]
    assert context["last_idle_release"]["outcome"] == "abandoned"
    assert "workspace_restore" not in context


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase, reason", [("recorded", "interrupted"), ("captured", "person_acted")]
)
async def test_abandon_of_a_record_of_the_current_pod_arms_the_kept_notice(
    db, phase, reason
):
    job_id, record = await recorded_job(db)
    if phase != "recorded":
        await advance_to(db, job_id, record, phase)

    assert await abandon_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        reason=reason,
        durations_ms={},
    )

    context = (await job_row(db, job_id))["context"]
    assert context["last_idle_release"]["release_id"] == record.release_id
    assert context["workspace_restore"]["source"] == "kept"
    assert context["workspace_restore"]["notice_pending"] is True


#: The contract ``_upgrade_job_to_vm_internal`` writes.
VM_UPGRADE_CONTRACT = {
    "version": 1,
    "requested_backend": "vm",
    "assigned_backend": "vm",
    "assignment_source": "operator_vm_upgrade",
}


@pytest.mark.asyncio
async def test_abandon_of_a_vm_tier_jobs_release_arms_no_notice(db):
    # The job was upgraded to a VM; the container it ran in before is left
    # over until the job ends. Release admission has no tier test, so that
    # container can get a release record; dropping it says nothing to the
    # agent, which works in the VM.
    job_id = await waiting_job(db)
    await db.execute(
        "UPDATE jobs SET config_override=$2::jsonb,"
        "context=context || $3::jsonb WHERE id=$1",
        job_id,
        json.dumps({"workspace": {"backend": "vm"}}),
        json.dumps(
            {"_workspace_contract": VM_UPGRADE_CONTRACT, "vm": {"requested": True}}
        ),
    )
    assert await reconcile(db, job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    record = await record_idle_release(db, job_id=str(job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)

    assert await abandon(db, job_id, record)

    context = (await job_row(db, job_id))["context"]
    assert context["last_idle_release"]["release_id"] == record.release_id
    assert context["last_idle_release"]["outcome"] == "abandoned"
    assert "workspace_restore" not in context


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


@pytest.mark.asyncio
async def test_a_second_finish_changes_nothing(db):
    job_id, record = await recorded_job(db)
    await finish(db, job_id, record.release_id)
    first = await job_row(db, job_id)
    assert first["workspace_idle_revision"] == record.episode_revision + 1

    await finish_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        snapshot={"checksum_sha256": "b" * 64},
        durations_ms={"settle": 99},
    )

    assert await job_row(db, job_id) == first


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("passed", "kept"),
    [
        ({}, SNAPSHOT),
        ({"size_compressed_bytes": 8192}, {**SNAPSHOT, "size_compressed_bytes": 8192}),
    ],
    ids=["nothing_passed", "one_key_passed"],
)
async def test_finish_keeps_the_verified_snapshot(db, passed, kept):
    job_id, record = await recorded_job(db)
    await advance_to(db, job_id, record, "verified")

    await finish_idle_release(
        db,
        job_id=job_id,
        release_id=record.release_id,
        snapshot=passed,
        durations_ms=DURATIONS,
    )

    context = (await job_row(db, job_id))["context"]
    assert context["idle_release"]["snapshot"] == kept
    assert context["last_idle_release"]["snapshot"] == kept


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("damage", "refusal"),
    [
        ("entered_later_than_now", "invalid_idle_time"),
        ("unreadable", "invalid_idle_state"),
    ],
)
async def test_finish_writes_the_record_when_the_episode_store_refuses(
    db, caplog, damage, refusal
):
    job_id, record = await recorded_job(db)
    if damage == "entered_later_than_now":
        # The database clock is behind the episode's start (as after a
        # failover to a node whose clock is late): the episode store refuses
        # the exit before it writes anything.
        later = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
        await write_past_the_guards(
            db,
            "UPDATE jobs SET workspace_idle_episode=jsonb_set("
            "workspace_idle_episode,'{entered_at}',to_jsonb($2::text)) WHERE id=$1",
            job_id,
            later,
        )
    else:
        await write_past_the_guards(
            db,
            "UPDATE jobs SET workspace_idle_episode='{\"version\": 1}'::jsonb "
            "WHERE id=$1",
            job_id,
        )
    before = await job_row(db, job_id)
    caplog.set_level(
        logging.WARNING, logger="orchestrator.services.container_idle_release_store"
    )

    await finish(db, job_id, record.release_id)

    row = await job_row(db, job_id)
    assert row["context"]["idle_release"]["phase"] == "released"
    assert row["context"]["last_idle_release"]["outcome"] == "released"
    assert row["workspace_idle_episode"] == before["workspace_idle_episode"]
    assert row["workspace_idle_revision"] == before["workspace_idle_revision"]
    logged = [
        entry.getMessage()
        for entry in caplog.records
        if entry.name == "orchestrator.services.container_idle_release_store"
    ]
    assert len(logged) == 1
    assert str(job_id) in logged[0] and refusal in logged[0]


# --- reading a stored record ------------------------------------------------

STORED = IdleReleaseRecord(
    release_id="0d7c1f3e-2b9a-4f6e-8a41-5c3d2e1f0a9b",
    phase="recorded",
    wait_status="pending_review",
    episode_id="6a2b4c8d-1e3f-4a5b-9c7d-8e0f1a2b3c4d",
    episode_revision=3,
    runtime_incarnation="3f0c9a52-7d4e-4b1a-9c55-0a6f2e8d1b77",
    workspace_generation="9b8a7c6d-5e4f-4a3b-8c2d-1e0f9a8b7c6d",
    ssh_host_key_fingerprint="SHA256:stored-record",
    recorded_at="2026-12-02T01:00:00+00:00",
)


@pytest.mark.parametrize("phase", IDLE_RELEASE_PHASES)
def test_a_stored_record_is_read_in_any_phase(phase):
    context = {"idle_release": {**asdict(STORED), "phase": phase, "snapshot": SNAPSHOT}}
    assert idle_release_from_context(context) == replace(STORED, phase=phase)
    snapshot = idle_release_snapshot(context)
    assert snapshot == SNAPSHOT
    snapshot["checksum_sha256"] = "changed"
    assert context["idle_release"]["snapshot"] == SNAPSHOT
    assert idle_release_snapshot({"idle_release": asdict(STORED)}) == {}


@pytest.mark.parametrize(
    "context",
    [
        None,
        [],
        {},
        {"idle_release": None},
        {"idle_release": "not a record"},
        {"idle_release": {**asdict(STORED), "release_id": ""}},
        {"idle_release": without(asdict(STORED), "ssh_host_key_fingerprint")},
        {"idle_release": {**asdict(STORED), "episode_revision": "3"}},
        {"idle_release": {**asdict(STORED), "episode_revision": True}},
        {"idle_release": {**asdict(STORED), "phase": "bogus"}},
        {"idle_release": {**asdict(STORED), "recorded_at": "yesterday"}},
        {"idle_release": {**asdict(STORED), "recorded_at": "2026-12-02T01:00:00"}},
    ],
)
def test_what_does_not_parse_is_no_record(context):
    assert idle_release_from_context(context) is None
    if isinstance(context, dict) and isinstance(context.get("idle_release"), dict):
        context = {"idle_release": {**context["idle_release"], "snapshot": SNAPSHOT}}
    assert idle_release_snapshot(context) == {}
