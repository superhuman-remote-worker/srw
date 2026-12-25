"""Whether a waiting job may sleep: the facts and the decision, on real
PostgreSQL, beside the answers of the release record that is built on them."""

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from orchestrator.services import workspace_sleep_gate as gate
from orchestrator.services.completion_control import CompletionControl
from orchestrator.services.container_idle_release_store import (
    IdleReleaseRecord,
    record_idle_release,
)
from orchestrator.services.live.store import LiveSessionStore
from orchestrator.services.workspace_access_leases import (
    AccessState,
    acquire_access_lease,
    close_access_lease,
)
from shared.workspace_idle_policy import IdleEpisode, RuntimeIdentity
from tests.test_container_idle_release_store_real_postgres import (
    INHERITS,
    OPEN_WORK,
    WORK_NAMES,
    add_command,
    add_talk,
    entered_job,
    insert_job,
    open_lease,
    remove_work,
    set_context_key,
    set_workspace,
    start_work,
)
from tests.test_container_idle_wait_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    job_row,
    move_to_a_new_pod,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    runtime_of,
    set_status,
    switch_on,  # noqa: F401
    waiting_job,
    write_past_the_guards,
)

db = _db_fixture

#: The wait of every case. The clock of a wait is moved back instead of slept
#: through, so no answer depends on how fast the test runs.
WAIT = 900


async def edit_episode(db, job_id, path, value):
    await write_past_the_guards(
        db,
        "UPDATE jobs SET workspace_idle_episode="
        "jsonb_set(workspace_idle_episode,$2::text[],$3::jsonb) WHERE id=$1",
        job_id,
        path,
        json.dumps(value),
    )


async def long_waiting_job(db, status="pending_review"):
    """A waiting job whose episode is an hour old: nothing keeps it awake."""
    job_id = await entered_job(db, status)
    entered = (await job_row(db, job_id))["workspace_idle_episode"]["entered_at"]
    an_hour_ago = datetime.fromisoformat(entered) - timedelta(hours=1)
    await edit_episode(db, job_id, ["entered_at"], an_hour_ago.isoformat())
    return job_id


async def set_host_key(db, job_id, fingerprint):
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,ssh_host_key_fingerprint}',to_jsonb($2::text)) "
        "WHERE id=$1",
        job_id,
        fingerprint,
    )


async def drop_a_release_now(db, job_id):
    now = await db.fetchval("SELECT clock_timestamp()")
    await set_context_key(
        db,
        job_id,
        "last_idle_release",
        {"outcome": "abandoned", "finished_at": now.isoformat()},
    )


async def read_facts(db, job_id):
    """The facts as a caller reads them: under the lock of the job's row."""
    async with db.acquire() as conn, conn.transaction():
        row = await conn.fetchrow(
            "SELECT id,status,assigned_agent_id,context,"
            "workspace_idle_revision,workspace_idle_episode "
            "FROM jobs WHERE id=$1 FOR UPDATE",
            job_id,
        )
        return await gate.read_job_sleep_facts_on_conn(conn, row)


# --- one job per answer of the release record -------------------------------


async def _nothing_open(db):
    return await long_waiting_job(db)


async def _not_waiting(db):
    job_id = await long_waiting_job(db)
    await set_status(db, job_id, "processing")
    return job_id


async def _release_open(db):
    job_id = await long_waiting_job(db)
    record = await record_idle_release(db, job_id=job_id, wait_seconds=WAIT)
    assert isinstance(record, IdleReleaseRecord)
    return job_id


async def _restore_required(db):
    job_id = await long_waiting_job(db)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_container,_snapshot_restore_required}','true') WHERE id=$1",
        job_id,
    )
    return job_id


async def _restore_held(db):
    job_id = await long_waiting_job(db)
    await set_context_key(db, job_id, "workspace_restore", {"held": True})
    return job_id


async def _pod_not_ready(db):
    job_id = await long_waiting_job(db)
    await set_workspace(db, job_id, status="failed")
    return job_id


async def _no_pinned_host_key(db):
    job_id = await long_waiting_job(db)
    await set_host_key(db, job_id, "MD5:aa:bb")
    return job_id


async def _another_pod(db):
    job_id = await long_waiting_job(db)
    await move_to_a_new_pod(db, job_id)
    return job_id


async def _no_episode(db):
    return await waiting_job(db)


async def _episode_unreadable(db):
    job_id = await long_waiting_job(db)
    await edit_episode(db, job_id, ["wait_kind"], "coffee")
    return job_id


async def _episode_of_another_wait(db):
    job_id = await long_waiting_job(db)
    await set_status(db, job_id, "waiting_for_reply")
    return job_id


def _open_work(kind):
    async def prepare(db):
        job_id = await long_waiting_job(db)
        await start_work(db, job_id, kind)
        return job_id

    return prepare


async def _in_a_live_talk(db):
    job_id = await long_waiting_job(db)
    await add_talk(db, job_id, "active", accepted=0)
    return job_id


async def _shared_child(db):
    job_id = await long_waiting_job(db)
    await insert_job(db, parent_id=job_id, context=INHERITS)
    return job_id


async def _connected(db):
    job_id = await long_waiting_job(db)
    await open_lease(db, job_id)
    return job_id


async def _disconnected_just_now(db):
    job_id = await long_waiting_job(db)
    await close_access_lease(db, await open_lease(db, job_id))
    return job_id


async def _young_wait(db):
    return await entered_job(db)


async def _dropped_just_now(db):
    job_id = await long_waiting_job(db)
    await drop_a_release_now(db, job_id)
    return job_id


async def _young_wait_dropped_just_now(db):
    job_id = await entered_job(db)
    await drop_a_release_now(db, job_id)
    return job_id


MAY_SLEEP = ("eligible", "human_wait_elapsed")

#: How the job is made, what ``record_idle_release`` answers (None: it writes
#: the record), and what the gate decides. The three checks that only a
#: release has are not the gate's: such a job may sleep, but not now.
ANSWERS = {
    "record": (_nothing_open, None, MAY_SLEEP),
    "not_waiting": (_not_waiting, "not_waiting", ("blocked", "not_human_wait")),
    "release_open": (_release_open, "release_open", MAY_SLEEP),
    "restore_required": (_restore_required, "restore_open", ("held", "restore_hold")),
    "restore_held": (_restore_held, "restore_open", ("held", "restore_hold")),
    "pod_not_ready": (
        _pod_not_ready,
        "runtime_changed",
        ("blocked", "runtime_changed"),
    ),
    "no_pinned_host_key": (_no_pinned_host_key, "runtime_changed", MAY_SLEEP),
    "another_pod": (_another_pod, "runtime_changed", ("blocked", "runtime_changed")),
    "no_episode": (_no_episode, "episode_missing", ("blocked", "not_human_wait")),
    "episode_unreadable": (
        _episode_unreadable,
        "episode_missing",
        ("blocked", "not_human_wait"),
    ),
    "episode_of_another_wait": (
        _episode_of_another_wait,
        "episode_missing",
        ("blocked", "not_human_wait"),
    ),
    **{
        f"open_work_{kind}": (
            _open_work(kind),
            "completion_open",
            ("held", "completion_hold"),
        )
        for kind in OPEN_WORK
    },
    "in_a_live_talk": (_in_a_live_talk, "live_talk", ("held", "talk_hold")),
    "shared_child": (_shared_child, "shared_child", ("held", "dependent_hold")),
    "connected": (_connected, "access_lease", ("held", "activity_lease")),
    "dropped_just_now": (_dropped_just_now, "backoff", MAY_SLEEP),
    "young_wait_dropped_just_now": (
        _young_wait_dropped_just_now,
        "backoff",
        ("warm", "human_wait_warm"),
    ),
    "young_wait": (_young_wait, "warm", ("warm", "human_wait_warm")),
    "disconnected_just_now": (
        _disconnected_just_now,
        "warm",
        ("warm", "human_wait_warm"),
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ANSWERS)
async def test_old_and_new_answer_agree(db, case):
    prepare, answer, decided = ANSWERS[case]
    job_id = await prepare(db)

    decision = gate.job_sleep_decision(await read_facts(db, job_id), wait_seconds=WAIT)
    recorded = await record_idle_release(db, job_id=job_id, wait_seconds=WAIT)

    assert (decision.state, decision.reason) == decided
    if answer is None:
        assert isinstance(recorded, IdleReleaseRecord)
        assert (decision.episode_id, decision.revision) == (
            recorded.episode_id,
            recorded.episode_revision,
        )
    else:
        assert recorded == answer


@pytest.mark.asyncio
async def test_the_record_keeps_the_order_of_its_answers(db):
    """Everything that refuses a record at once, then one after the other
    taken away: each answer is the first check that still applies."""
    job_id = await long_waiting_job(db)
    row = await job_row(db, job_id)
    episode = row["workspace_idle_episode"]
    host_key = row["context"]["_workspace_binding"]["ssh_host_key_fingerprint"]
    assert isinstance(
        await record_idle_release(db, job_id=job_id, wait_seconds=WAIT),
        IdleReleaseRecord,
    )

    await set_status(db, job_id, "processing")
    await set_context_key(db, job_id, "workspace_restore", {"held": True})
    await set_host_key(db, job_id, "MD5:aa:bb")
    await edit_episode(db, job_id, ["wait_kind"], "human_message")
    await edit_episode(db, job_id, ["runtime_identity", "runtime_uid"], str(uuid4()))
    await start_work(db, job_id, "parked")
    child = await insert_job(db, parent_id=job_id, context=INHERITS)
    lease_id = await open_lease(db, job_id)
    await drop_a_release_now(db, job_id)

    async def drop_key(key):
        await db.execute("UPDATE jobs SET context=context-$2 WHERE id=$1", job_id, key)

    async def answer():
        return await record_idle_release(db, job_id=job_id, wait_seconds=WAIT)

    assert await answer() == "not_waiting"
    await set_status(db, job_id, "pending_review")
    assert await answer() == "release_open"
    await drop_key("idle_release")
    assert await answer() == "restore_open"
    await drop_key("workspace_restore")
    assert await answer() == "runtime_changed"  # the host key
    await set_host_key(db, job_id, host_key)
    assert await answer() == "episode_missing"
    await edit_episode(db, job_id, ["wait_kind"], episode["wait_kind"])
    assert await answer() == "runtime_changed"  # the episode's Pod
    await edit_episode(db, job_id, ["runtime_identity"], episode["runtime_identity"])
    assert await answer() == "completion_open"
    await remove_work(db, job_id)
    assert await answer() == "shared_child"
    await set_status(db, child, "completed")
    assert await answer() == "access_lease"
    await close_access_lease(db, lease_id)
    assert await answer() == "backoff"
    await drop_key("last_idle_release")
    assert await answer() == "warm"  # the last access
    await db.execute("DELETE FROM workspace_access_leases WHERE owner_id=$1", job_id)
    assert isinstance(await answer(), IdleReleaseRecord)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "writer, answer",
    [
        ("command", "completion_open"),
        ("claim", "completion_open"),
        ("child", "shared_child"),
        ("lease", "access_lease"),
        ("talk", "live_talk"),
    ],
)
async def test_the_record_waits_for_what_is_just_being_written(db, writer, answer):
    """Two connections overlap: a report is accepted, a control claims the
    job, a child is created, somebody connects or calls, in a transaction that is
    still open when the release is recorded. The record waits for the job's
    row, sees what was committed, and is refused."""
    job_id = await long_waiting_job(db)
    async with db.acquire() as conn:
        writing = conn.transaction()
        await writing.start()

        @asynccontextmanager
        async def this_connection():
            yield conn

        pool = MagicMock(acquire=this_connection)
        if writer == "command":
            # As accept_completion_command: the job's row first.
            await conn.fetchrow("SELECT id FROM jobs WHERE id=$1 FOR UPDATE", job_id)
            await add_command(conn, job_id, "pending")
        elif writer == "claim":
            await CompletionControl(pool, AsyncMock()).claim_job(
                job_id,
                source="public_resume",
                expected_status="pending_review",
                expected_lane="pinned",
            )
        elif writer == "child":
            await insert_job(conn, parent_id=job_id, context=INHERITS)
        elif writer == "talk":
            talk = await add_talk(conn, None, "ringing")
            assert await LiveSessionStore(None).bind_job(conn, talk, job_id)
        else:
            await acquire_access_lease(
                pool,
                owner_kind="job",
                owner_id=str(job_id),
                access_kind="ide",
                holder="ide-tab",
                runtime_incarnation=None,
            )

        recording = asyncio.create_task(
            record_idle_release(db, job_id=job_id, wait_seconds=WAIT)
        )
        async with asyncio.timeout(10):
            while not await db.fetchval(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity "
                "WHERE datname=current_database() AND wait_event_type='Lock')"
            ):
                assert not recording.done()
                await asyncio.sleep(0.02)
        await writing.commit()

        assert await asyncio.wait_for(recording, 10) == answer
    assert "idle_release" not in (await job_row(db, job_id))["context"]


# --- the reader -------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_facts_of_a_waiting_job(db):
    job_id = await long_waiting_job(db)
    before = await db.fetchval("SELECT clock_timestamp()")
    facts = await read_facts(db, job_id)

    row = await job_row(db, job_id)
    assert before < facts.now < await db.fetchval("SELECT clock_timestamp()")
    assert facts.wait_kind == "human_review"
    assert facts.runtime == RuntimeIdentity(**runtime_of(job_id, row["context"]))
    assert facts.episode.episode_id == row["workspace_idle_episode"]["episode_id"]
    assert facts.episode.revision == row["workspace_idle_revision"]
    assert facts.access == AccessState(live=False, last_access_at=None)
    assert (facts.open_work, facts.shared_child, facts.restore_open) == (
        None,
        False,
        False,
    )


def _limit(value):
    return {"limits": {"max_duration_s": value}}


#: The row of a live talk, and whether it holds its job. A row whose end nobody
#: wrote stops to count: 120 seconds after the call came in, or 120 seconds
#: after the longest talk its line allows (900 seconds when that is not known),
#: which starts at most 120 seconds after the call came in.
TALKS = {
    "ringing": (("ringing", {"began": 110}), True),
    "ringing for too long": (("ringing", {"began": 121}), False),
    "active": (("active", {"began": 1015, "accepted": 1010}), True),
    # The pod of the line writes the start by its own clock, which may be wrong.
    "start ahead": (("active", {"began": 1130, "accepted": -86400}), True),
    "start ahead, for too long": (
        ("active", {"began": 1141, "accepted": -86400}),
        False,
    ),
    "active for too long": (("active", {"accepted": 1021}), False),
    "no start": (("active", {"began": 1010}), True),
    "no start, for too long": (("active", {"began": 1021}), False),
    "long line": (("active", {"accepted": 3710, "handoff": _limit(3600)}), True),
    "long line, too long": (
        ("active", {"accepted": 3721, "handoff": _limit(3600)}),
        False,
    ),
    "short line, too long": (
        ("active", {"accepted": 181, "handoff": _limit(60)}),
        False,
    ),
    "ended": (("ended", {"accepted": 1}), False),
    "rejected": (("rejected", {}), False),
    "failed": (("failed", {"accepted": 1}), False),
    # A limit that is no whole number is not known, and fails nothing.
    **{
        f"{handoff}, {seconds} s": (
            ("active", {"accepted": seconds, "handoff": handoff}),
            holds,
        )
        for handoff in (
            _limit("soon"),
            _limit("60 "),
            _limit(900.5),
            _limit(-5),
            _limit(10**12),
            _limit(None),
            _limit({}),
            {"limits": [3600]},
            [],
        )
        for seconds, holds in ((1010, True), (1021, False))
    },
}


@pytest.mark.asyncio
async def test_a_live_talk_holds_its_job_for_a_limited_time(db):
    job_id = await long_waiting_job(db)
    another = await long_waiting_job(db)
    await add_talk(db, another, "active", accepted=0)
    await add_talk(db, None, "active", accepted=0)
    assert (await read_facts(db, job_id)).open_work is None

    held = {}
    for name, ((status, talk), _) in TALKS.items():
        talk_id = await add_talk(db, job_id, status, **talk)
        held[name] = (await read_facts(db, job_id)).open_work
        await db.execute("DELETE FROM live_sessions WHERE id=$1", talk_id)

    assert held == {
        name: "live_talk" if holds else None for name, (_, holds) in TALKS.items()
    }


@pytest.mark.asyncio
async def test_the_reader_takes_no_lock_and_waits_for_none(db):
    """A worker's claim holds the queue row and then waits for the job's row,
    which the reader's caller holds: a reader that waited would deadlock."""
    job_id = await long_waiting_job(db)
    await start_work(db, job_id, "leased")
    await insert_job(db, parent_id=job_id, context=INHERITS)
    await open_lease(db, job_id)
    async with db.acquire() as conn, conn.transaction():
        row = await conn.fetchrow("SELECT * FROM jobs WHERE id=$1", job_id)
        async with db.acquire() as other, other.transaction():
            for query in (
                "SELECT 1 FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                "SELECT 1 FROM jobs WHERE $1 IN (id,parent_job_id) FOR UPDATE",
                "SELECT 1 FROM workspace_access_leases WHERE owner_id=$1 FOR UPDATE",
            ):
                assert await other.fetch(query, job_id)
            facts = await asyncio.wait_for(
                gate.read_job_sleep_facts_on_conn(conn, row), 10
            )
        # It read all of it, and nothing it read is locked now.
        assert (facts.open_work, facts.shared_child, facts.access.live) == (
            WORK_NAMES["leased"],
            True,
            True,
        )
        async with db.acquire() as other, other.transaction():
            await other.fetch(
                "SELECT 1 FROM jobs WHERE $1 IN (id,parent_job_id) FOR UPDATE NOWAIT",
                job_id,
            )
            await other.fetch(
                "SELECT 1 FROM run_queue WHERE unit_id=$1 FOR UPDATE NOWAIT", job_id
            )


# --- the decision, without a database ---------------------------------------


def waiting_facts(backend="kubernetes", **changes):
    """The facts of a job that may sleep: it has waited for an hour."""
    now = datetime(2026, 12, 24, 5, tzinfo=timezone.utc)
    runtime = RuntimeIdentity("job", str(uuid4()), backend, str(uuid4()), str(uuid4()))
    episode = IdleEpisode(
        str(uuid4()),
        3,
        "human_review",
        str(uuid4()),
        now - timedelta(hours=1),
        None,
        0,
        runtime,
    )
    facts = gate.JobSleepFacts(
        now=now,
        wait_kind="human_review",
        runtime=runtime,
        episode=episode,
        access=AccessState(live=False, last_access_at=None),
        open_work=None,
        shared_child=False,
        restore_open=False,
    )
    return replace(facts, **changes)


def decided(facts, wait_seconds=WAIT):
    decision = gate.job_sleep_decision(facts, wait_seconds=wait_seconds)
    return decision.state, decision.reason


@pytest.mark.parametrize("backend", ["kubernetes", "vm"])
def test_the_backend_does_not_matter(backend):
    facts = waiting_facts(backend)
    assert decided(facts) == MAY_SLEEP
    assert decided(replace(facts, open_work="command")) == ("held", "completion_hold")
    assert decided(facts, wait_seconds=3601) == ("warm", "human_wait_warm")


def test_the_holds_are_named_in_one_order():
    facts = waiting_facts(
        restore_open=True,
        open_work="command",
        shared_child=True,
        access=AccessState(live=True, last_access_at=None),
    )
    assert decided(facts) == ("held", "restore_hold")
    facts = replace(facts, restore_open=False)
    assert decided(facts) == ("held", "completion_hold")
    facts = replace(facts, open_work="live_talk")
    assert decided(facts) == ("held", "talk_hold")
    facts = replace(facts, open_work=None)
    assert decided(facts) == ("held", "dependent_hold")
    facts = replace(facts, shared_child=False)
    assert decided(facts) == ("held", "activity_lease")
    assert decided(waiting_facts()) == MAY_SLEEP


@pytest.mark.parametrize("minutes", [-120, 0, 2], ids=["old", "now", "expiry_ahead"])
def test_an_open_connection_holds_whatever_its_last_access_says(minutes):
    # A reader may give the expiry of the open lease or the time it was read.
    facts = waiting_facts()
    seen = facts.now + timedelta(minutes=minutes)
    assert decided(
        replace(facts, access=AccessState(live=True, last_access_at=seen))
    ) == ("held", "activity_lease")


def test_the_wait_starts_again_after_the_last_access():
    facts = waiting_facts()
    seen = facts.now - timedelta(seconds=WAIT)
    closed = replace(facts, access=AccessState(live=False, last_access_at=seen))
    assert decided(closed) == MAY_SLEEP
    later = gate.job_sleep_decision(closed, wait_seconds=WAIT + 1)
    assert (later.state, later.due_at) == ("warm", facts.now + timedelta(seconds=1))


def test_a_job_without_a_machine_has_nothing_to_put_to_sleep():
    assert decided(waiting_facts(runtime=None)) == ("blocked", "runtime_changed")
