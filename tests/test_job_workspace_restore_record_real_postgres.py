"""The restore record on a job's row, on real PostgreSQL.

``context.workspace_restore`` counts the failed restores of a job's workspace
and carries the one-time notice for its agent. The release record's helpers
build jobs that hold a release record; the switch is on only while such a job
is built, never while a restore record is written.
"""

import asyncio
import json
import logging
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services.container_idle_release_store import abandon_idle_release
from orchestrator.services.job_workspace_restore_record import (
    IDE_RESTORE_KEY,
    RESTORE_KEY,
    arm_git_rebuild_notice,
    clear_restore_notice,
    read_restore_record,
    record_kept_after_release,
    record_restore_attempt,
    record_restore_success,
    RESTORE_VOLUME_MISSING,
    accepted_volume_loss,
    bound_namespace,
    claim_restored_from,
    drop_accepted_volume_loss,
    reset_restore_hold,
    workspace_restored_from,
)
from tests.test_container_idle_release_store_real_postgres import (
    _schema_applied,  # noqa: F401
    advance_to,
    db as _db_fixture,
    finish,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    recorded_job,
    set_workspace,
    without,
)
from shared.workspace_restore_notice import GIT_NOTICE, workspace_notice
from tests.test_container_idle_wait_real_postgres import job_row

db = _db_fixture

EXTRACT_FAILED = "snapshot extraction failed on restore"


async def plain_job(db, context=None):
    """A job row with ``context`` and nothing else of a workspace."""
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status,context) "
        "VALUES($1,'restore record','paused',$2::jsonb)",
        job_id,
        json.dumps(context if context is not None else {"keep": {"me": 1}}),
    )
    return job_id


async def null_context_job(db):
    """A job row whose ``context`` is SQL NULL.

    An INSERT stores ``{}`` for NULL (``enforce_job_deliverable_authority``);
    only an UPDATE can store NULL.
    """
    job_id = await plain_job(db)
    await db.execute("UPDATE jobs SET context=NULL WHERE id=$1", job_id)
    assert await db.fetchval("SELECT context IS NULL FROM jobs WHERE id=$1", job_id)
    return job_id


async def job_with_a_release(db, monkeypatch, phase):
    """A waiting job whose release record is in ``phase``.

    The idle clock only runs with the switch on, so it is on while the job is
    built and off again before the test acts.
    """
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    job_id, record = await recorded_job(db)
    if phase == "released":
        await finish(db, job_id, record.release_id)
    else:
        await advance_to(db, job_id, record, phase)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    return job_id, record


async def attempt(db, job_id, *, max_attempts=3, error=EXTRACT_FAILED):
    return await record_restore_attempt(
        db, job_id=str(job_id), error=error, max_attempts=max_attempts
    )


def assert_utc_time(value):
    moment = datetime.fromisoformat(value)
    assert moment.utcoffset() == timedelta(0)
    return moment


# --- record_restore_attempt --------------------------------------------------


@pytest.mark.asyncio
async def test_attempts_count_up_and_hold_at_the_limit(db):
    job_id = await plain_job(db)
    before = await job_row(db, job_id)
    assert await read_restore_record(db, job_id=str(job_id)) is None

    stored = [await attempt(db, job_id) for _ in range(3)]

    assert [record["attempts"] for record in stored] == [1, 2, 3]
    assert [record["held"] for record in stored] == [False, False, True]
    assert [record["held_at"] for record in stored[:2]] == [None, None]
    held_at = assert_utc_time(stored[2]["held_at"])
    assert held_at <= await db.fetchval("SELECT clock_timestamp()")
    assert all(record["last_error"] == EXTRACT_FAILED for record in stored)

    after = await job_row(db, job_id)
    assert after["context"][RESTORE_KEY] == stored[2]
    assert await read_restore_record(db, job_id=str(job_id)) == stored[2]
    # Only its own key: every other key of the context is as it was.
    assert without(after["context"], RESTORE_KEY) == before["context"]

    # Past the limit the hold stays, and so does the moment it began.
    fourth = await attempt(db, job_id, error="restore exception")
    assert (fourth["attempts"], fourth["held"]) == (4, True)
    assert fourth["held_at"] == stored[2]["held_at"]
    assert fourth["last_error"] == "restore exception"


@pytest.mark.asyncio
async def test_an_attempt_keeps_a_bounded_error_and_a_limit_of_at_least_one(db):
    job_id = await plain_job(db)

    stored = await attempt(db, job_id, max_attempts=0, error="x" * 400)

    assert stored["last_error"] == "x" * 300
    assert (stored["attempts"], stored["held"]) == (1, True)
    assert_utc_time(stored["held_at"])


@pytest.mark.asyncio
async def test_concurrent_attempts_are_all_counted(db):
    job_id = await plain_job(db)

    stored = await asyncio.gather(
        *(attempt(db, job_id, max_attempts=100) for _ in range(8))
    )

    assert sorted(record["attempts"] for record in stored) == list(range(1, 9))
    restore = await read_restore_record(db, job_id=str(job_id))
    assert (restore["attempts"], restore["held"]) == (8, False)


# --- a job whose context is NULL ---------------------------------------------


@pytest.mark.asyncio
async def test_a_null_context_reads_as_no_record(db):
    job_id = await null_context_job(db)

    assert await read_restore_record(db, job_id=str(job_id)) is None
    assert await reset_restore_hold(db, job_id=str(job_id)) is False
    assert await clear_restore_notice(db, job_id=str(job_id), notice_id="x") is False
    assert (await job_row(db, job_id))["context"] is None


@pytest.mark.asyncio
async def test_no_update_of_a_null_context_row_is_accepted(db):
    # Why the writes below cannot meet their contract on such a row: the
    # database refuses every UPDATE of it, whatever the statement changes.
    job_id = await null_context_job(db)
    for query in (
        "UPDATE jobs SET status='paused' WHERE id=$1",
        "UPDATE jobs SET context='{}'::jsonb WHERE id=$1",
    ):
        with pytest.raises(
            asyncpg.InvalidParameterValueError, match="cannot delete from scalar"
        ):
            await db.execute(query, job_id)


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=asyncpg.InvalidParameterValueError,
    reason=(
        "vm_ide_heartbeat_cleanup_is_authorized refuses every UPDATE of a job "
        "whose context is NULL (cannot delete from scalar); a fix needs a "
        "migration"
    ),
)
@pytest.mark.parametrize("write", ["attempt", "success", "kept"])
async def test_writes_on_a_null_context_start_from_the_zero_record(db, write):
    job_id = await null_context_job(db)

    if write == "attempt":
        stored = await attempt(db, job_id)
        assert (stored["attempts"], stored["held"]) == (1, False)
    elif write == "success":
        await record_restore_success(db, job_id=str(job_id))
    else:
        await record_kept_after_release(db, job_id=str(job_id))

    context = (await job_row(db, job_id))["context"]
    assert list(context) == [RESTORE_KEY]
    assert context[RESTORE_KEY]["attempts"] == (1 if write == "attempt" else 0)


# --- record_restore_success --------------------------------------------------


@pytest.mark.asyncio
async def test_success_resets_and_arms_the_notice(db, monkeypatch):
    job_id, _record = await job_with_a_release(db, monkeypatch, "released")
    await attempt(db, job_id)
    await attempt(db, job_id)
    before = await job_row(db, job_id)
    assert before["context"]["idle_release"]["phase"] == "released"

    await record_restore_success(db, job_id=str(job_id))

    context = (await job_row(db, job_id))["context"]
    restore = context[RESTORE_KEY]
    assert without(restore, "restored_at", "notice_id") == {
        "attempts": 0,
        "last_error": None,
        "held": False,
        "held_at": None,
        "notice_pending": True,
        "source": "snapshot",
    }
    assert str(UUID(restore["notice_id"])) == restore["notice_id"]
    assert_utc_time(restore["restored_at"])
    assert "idle_release" not in context
    assert context["last_idle_release"] == before["context"]["last_idle_release"]
    assert without(context, RESTORE_KEY) == without(
        before["context"], RESTORE_KEY, "idle_release"
    )


@pytest.mark.asyncio
async def test_success_keeps_an_open_release_record(db, monkeypatch):
    # A later release of the restored workspace must not lose its record to a
    # late success write.
    job_id, record = await job_with_a_release(db, monkeypatch, "captured")

    await record_restore_success(db, job_id=str(job_id), source="snapshot")

    context = (await job_row(db, job_id))["context"]
    assert context["idle_release"]["release_id"] == record.release_id
    assert context["idle_release"]["phase"] == "captured"
    assert context[RESTORE_KEY]["notice_pending"] is True


# --- reset_restore_hold ------------------------------------------------------


@pytest.mark.asyncio
async def test_reset_reports_whether_it_was_held(db):
    job_id = await plain_job(db)
    before = await job_row(db, job_id)
    assert await reset_restore_hold(db, job_id=str(job_id)) is False
    assert await job_row(db, job_id) == before

    await attempt(db, job_id, max_attempts=2)
    assert await reset_restore_hold(db, job_id=str(job_id)) is False
    restore = await read_restore_record(db, job_id=str(job_id))
    assert (restore["attempts"], restore["held"], restore["held_at"]) == (
        0,
        False,
        None,
    )

    await attempt(db, job_id, max_attempts=2)
    held = await attempt(db, job_id, max_attempts=2)
    assert held["held"] is True

    assert await reset_restore_hold(db, job_id=str(job_id)) is True
    restore = await read_restore_record(db, job_id=str(job_id))
    assert (restore["attempts"], restore["held"], restore["held_at"]) == (
        0,
        False,
        None,
    )
    assert restore["last_error"] == EXTRACT_FAILED
    assert await reset_restore_hold(db, job_id=str(job_id)) is False


@pytest.mark.asyncio
async def test_an_accepted_loss_names_one_claim_and_ends_with_the_restore(db):
    job_id = await plain_job(db)
    claim = str(uuid4())
    held = await attempt(db, job_id, max_attempts=1, error=RESTORE_VOLUME_MISSING)
    assert (held["attempts"], held["held"]) == (1, True)
    assert accepted_volume_loss((await job_row(db, job_id))["context"]) is None

    assert await reset_restore_hold(db, job_id=str(job_id), accept_lost_volume=claim)

    context = (await job_row(db, job_id))["context"]
    assert accepted_volume_loss(context) == claim
    assert context[RESTORE_KEY] == {
        **held,
        "attempts": 0,
        "held": False,
        "held_at": None,
        "volume_loss_accepted": claim,
    }
    # A failed try, and a reset that accepts nothing, keep it.
    await attempt(db, job_id)
    await reset_restore_hold(db, job_id=str(job_id))
    assert accepted_volume_loss((await job_row(db, job_id))["context"]) == claim

    await record_restore_success(db, job_id=str(job_id), source="git")

    context = (await job_row(db, job_id))["context"]
    assert accepted_volume_loss(context) is None
    assert context[RESTORE_KEY]["source"] == "git"


@pytest.mark.asyncio
async def test_a_new_workspace_drops_the_accepted_loss_and_nothing_else(db):
    job_id = await plain_job(db)
    await attempt(db, job_id, max_attempts=1, error=RESTORE_VOLUME_MISSING)
    await reset_restore_hold(db, job_id=str(job_id), accept_lost_volume="claim")
    before = (await job_row(db, job_id))["context"]

    await drop_accepted_volume_loss(db, job_id=str(job_id))

    restore = dict(before[RESTORE_KEY])
    assert restore.pop("volume_loss_accepted") == "claim"
    assert (await job_row(db, job_id))["context"] == {**before, RESTORE_KEY: restore}


@pytest.mark.asyncio
async def test_the_claim_a_restore_starts_from():
    own, taken, suspension = str(uuid4()), str(uuid4()), str(uuid4())
    asked = []

    class Store:
        async def get_managed_repository_workspace_cleanup_intent_by_id(
            self, intent_id, **scope
        ):
            asked.append((intent_id, scope))
            return {"pvc_uid": own} if intent_id == suspension else None

    async def of(creation):
        return await claim_restored_from(Store(), job_id="job", creation=creation)

    named = {"claimed_by": f"container-restore:{suspension}", "pvc_uid": taken}
    assert await of(named) == own
    assert asked == [
        (
            suspension,
            {
                "owner_id": "job",
                "owner_kind": "job",
                "scope": "workspace_container",
            },
        )
    ]
    # Being cancelled, it names no suspension: the claim it took itself.
    assert await of({**named, "claimed_by": "creation-cancellation:x"}) == taken
    assert await of({"claimed_by": "x", "pvc_uid": None}) is None
    assert await of(None) is None


def test_the_namespace_of_a_claim_is_known_only_for_the_bound_one():
    claim = str(uuid4())

    def bound(backing_id):
        return {"_workspace_binding": {"backing_id": backing_id}}

    assert bound_namespace(bound(f"k8s-pvc:agents:{claim}"), claim) == "agents"
    assert bound_namespace(bound(f"k8s-pvc:agents:{uuid4()}"), claim) is None
    assert bound_namespace(bound(f"k8s-pod:agents:{claim}"), claim) is None
    assert bound_namespace({}, claim) is None


# --- the IDE's own record (ide_restore) --------------------------------------


@pytest.mark.asyncio
async def test_a_second_key_is_independent(db):
    job_id = await plain_job(db)
    before = await job_row(db, job_id)

    ide = [
        await record_restore_attempt(
            db,
            job_id=str(job_id),
            error="IDE restore failed",
            max_attempts=2,
            key=IDE_RESTORE_KEY,
        )
        for _ in range(2)
    ]

    assert [(record["attempts"], record["held"]) for record in ide] == [
        (1, False),
        (2, True),
    ]
    # Same shape, without the agent's notice.
    assert set(ide[1]) == {"attempts", "last_error", "held", "held_at"}
    assert await read_restore_record(db, job_id=str(job_id)) is None
    assert (
        await read_restore_record(db, job_id=str(job_id), key=IDE_RESTORE_KEY) == ide[1]
    )
    context = (await job_row(db, job_id))["context"]
    assert context[IDE_RESTORE_KEY] == ide[1]
    assert without(context, IDE_RESTORE_KEY) == before["context"]

    # The reverse: the workspace's record leaves the IDE's as it is.
    workspace = await attempt(db, job_id, max_attempts=1)
    assert (workspace["attempts"], workspace["held"]) == (1, True)
    assert (
        await read_restore_record(db, job_id=str(job_id), key=IDE_RESTORE_KEY) == ide[1]
    )

    # A reset under one key leaves the other held.
    assert await reset_restore_hold(db, job_id=str(job_id), key=IDE_RESTORE_KEY) is True
    assert await read_restore_record(db, job_id=str(job_id)) == workspace
    ide_reset = await read_restore_record(db, job_id=str(job_id), key=IDE_RESTORE_KEY)
    assert (ide_reset["attempts"], ide_reset["held"], ide_reset["held_at"]) == (
        0,
        False,
        None,
    )
    assert ide_reset["last_error"] == "IDE restore failed"

    assert await reset_restore_hold(db, job_id=str(job_id)) is True
    assert (
        await read_restore_record(db, job_id=str(job_id), key=IDE_RESTORE_KEY)
        == ide_reset
    )
    context = (await job_row(db, job_id))["context"]
    assert without(context, RESTORE_KEY, IDE_RESTORE_KEY) == before["context"]


@pytest.mark.asyncio
@pytest.mark.parametrize("call", ["read", "attempt", "reset"])
@pytest.mark.parametrize("key", ["idle_release", "snapshot", ""])
async def test_an_unknown_key_is_refused(db, call, key):
    job_id = await plain_job(db, {"snapshot": {"status": "available"}})
    before = await job_row(db, job_id)

    for target in (str(job_id), "not-a-job-id"):
        with pytest.raises(ValueError, match="restore record key"):
            if call == "read":
                await read_restore_record(db, job_id=target, key=key)
            elif call == "attempt":
                await record_restore_attempt(
                    db, job_id=target, error="x", max_attempts=1, key=key
                )
            else:
                await reset_restore_hold(db, job_id=target, key=key)

    assert await job_row(db, job_id) == before


# --- clear_restore_notice ----------------------------------------------------


@pytest.mark.asyncio
async def test_clear_notice_needs_the_matching_id(db):
    job_id = await plain_job(db)
    before = await job_row(db, job_id)
    assert await clear_restore_notice(db, job_id=str(job_id), notice_id="x") is False
    assert await job_row(db, job_id) == before

    await record_restore_success(db, job_id=str(job_id))
    notice_id = (await read_restore_record(db, job_id=str(job_id)))["notice_id"]

    assert not await clear_restore_notice(
        db, job_id=str(job_id), notice_id=str(uuid4())
    )
    assert (await read_restore_record(db, job_id=str(job_id)))["notice_pending"] is True

    assert await clear_restore_notice(db, job_id=str(job_id), notice_id=notice_id)
    restore = await read_restore_record(db, job_id=str(job_id))
    assert restore["notice_pending"] is False
    assert restore["notice_id"] == notice_id


# --- record_kept_after_release -----------------------------------------------


@pytest.mark.asyncio
async def test_kept_after_release_arms_the_other_notice(db):
    job_id = await plain_job(db)
    await attempt(db, job_id, max_attempts=5)
    counted = await attempt(db, job_id, max_attempts=5)

    await record_kept_after_release(db, job_id=str(job_id))

    restore = await read_restore_record(db, job_id=str(job_id))
    assert restore["source"] == "kept"
    assert restore["notice_pending"] is True
    assert str(UUID(restore["notice_id"])) == restore["notice_id"]
    # The counters are left as they were.
    assert without(restore, "source", "notice_pending", "notice_id") == counted

    # On a job without a record it starts from the zero record.
    other = await plain_job(db)
    await record_kept_after_release(db, job_id=str(other))
    restore = await read_restore_record(db, job_id=str(other))
    assert without(restore, "notice_id") == {
        "attempts": 0,
        "last_error": None,
        "held": False,
        "held_at": None,
        "notice_pending": True,
        "source": "kept",
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("source", ["snapshot", "volume", "git"])
async def test_kept_leaves_a_restore_notice_the_agent_was_not_told_yet(db, source):
    # A restore lost node_modules; "Its files are unchanged" would be false.
    # One on its own volume lost what is outside the home folder.
    job_id = await plain_job(db)
    await record_restore_success(db, job_id=str(job_id), source=source)
    before = await job_row(db, job_id)
    assert before["context"][RESTORE_KEY]["source"] == source

    await record_kept_after_release(db, job_id=str(job_id))

    assert await job_row(db, job_id) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("earlier", ["snapshot", "kept"])
async def test_kept_replaces_a_notice_that_was_told_or_was_kept(db, earlier):
    job_id = await plain_job(db)
    if earlier == "snapshot":
        await record_restore_success(db, job_id=str(job_id))
        told = await read_restore_record(db, job_id=str(job_id))
        assert await clear_restore_notice(
            db, job_id=str(job_id), notice_id=told["notice_id"]
        )
    else:
        await record_kept_after_release(db, job_id=str(job_id))
    earlier_record = await read_restore_record(db, job_id=str(job_id))

    await record_kept_after_release(db, job_id=str(job_id))

    restore = await read_restore_record(db, job_id=str(job_id))
    assert (restore["source"], restore["notice_pending"]) == ("kept", True)
    assert restore["notice_id"] != earlier_record["notice_id"]
    assert str(UUID(restore["notice_id"])) == restore["notice_id"]
    assert without(restore, "source", "notice_pending", "notice_id") == without(
        earlier_record, "source", "notice_pending", "notice_id"
    )


@pytest.mark.asyncio
async def test_abandon_leaves_a_restore_notice_the_agent_was_not_told_yet(
    db, monkeypatch
):
    job_id, record = await job_with_a_release(db, monkeypatch, "quiesced")
    await record_restore_success(db, job_id=str(job_id))
    restore = (await job_row(db, job_id))["context"][RESTORE_KEY]

    assert await abandon_idle_release(
        db,
        job_id=str(job_id),
        release_id=record.release_id,
        reason="capture_failed",
        durations_ms={},
    )

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    assert context[RESTORE_KEY] == restore


# --- abandon_idle_release arms the kept notice -------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("phase", "reason", "armed"),
    [
        ("quiesced", "capture_failed", True),
        ("captured", "verify_failed", True),
        ("verified", "interrupted", True),
        ("settling", "settle_refused", True),
        # The quiesce program keeps running after the orchestrator gives up,
        # so a recorded release dropped for a quiesce reason may have stopped
        # processes; a refusal stopped nothing.
        ("recorded", "quiesce_survivors", True),
        ("recorded", "quiesce_ssh_failed", True),
        ("recorded", "quiesce_unproven", True),
        ("recorded", "quiesce_credentials", True),
        # The orchestrator stopped during the quiesce; the program may not have.
        ("recorded", "interrupted", True),
        ("recorded", "quiesce_refused", False),
        ("recorded", "person_acted", False),
        ("recorded", "authority_unavailable", False),
    ],
)
async def test_abandon_after_the_quiesce_arms_the_kept_notice(
    db, monkeypatch, phase, reason, armed
):
    job_id, record = await job_with_a_release(db, monkeypatch, phase)

    assert await abandon_idle_release(
        db,
        job_id=str(job_id),
        release_id=record.release_id,
        reason=reason,
        durations_ms={},
    )

    context = (await job_row(db, job_id))["context"]
    assert "idle_release" not in context
    assert (
        context["last_idle_release"]["phase"],
        context["last_idle_release"]["reason"],
    ) == (
        phase,
        reason,
    )
    if armed:
        restore = context[RESTORE_KEY]
        assert (restore["source"], restore["notice_pending"]) == ("kept", True)
        assert str(UUID(restore["notice_id"])) == restore["notice_id"]
        assert (restore["attempts"], restore["held"]) == (0, False)
    else:
        assert RESTORE_KEY not in context


@pytest.mark.asyncio
@pytest.mark.parametrize("refusal", ["released", "settle_admitted"])
async def test_a_refused_abandon_arms_nothing(db, monkeypatch, refusal):
    if refusal == "released":
        job_id, record = await job_with_a_release(db, monkeypatch, "released")
    else:
        job_id, record = await job_with_a_release(db, monkeypatch, "settling")
        await set_workspace(db, job_id, status="suspended")
    before = await job_row(db, job_id)

    assert not await abandon_idle_release(
        db,
        job_id=str(job_id),
        release_id=record.release_id,
        reason="quiesce_survivors",
        durations_ms={},
    )

    after = await job_row(db, job_id)
    assert after == before
    assert RESTORE_KEY not in after["context"]


# --- arm_git_rebuild_notice --------------------------------------------------

GONE_POD_UID = "11111111-1111-4111-8111-111111111111"


def gone_pod_row(job_id, **context):
    """The job row a missing-workspace branch reads for a job whose Pod is
    gone and whose home was an ``emptyDir``: its agent rebuilds it from Git.

    The predicate reads this row, not the table; the table holds the record
    the arm writes (``plain_job``).
    """
    return {
        "id": str(job_id),
        "status": "paused",
        "execution_lane": "pinned",
        "repo_name": "r",
        "config_override": {"workspace": {"backend": "sandbox"}},
        "context": {
            "workspace_container": {
                "provisioner": "k8s",
                "status": "deleted",
                "_runtime_incarnation": GONE_POD_UID,
            },
            "_workspace_binding": {"backing_id": f"k8s-pod:srw:{GONE_POD_UID}"},
            **context,
        },
    }


def git_restore_lines(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if "git_restore_used" in record.getMessage()
    ]


@pytest.mark.asyncio
async def test_git_rebuild_arms_its_notice(db, caplog):
    job_id = await plain_job(db)
    before = await job_row(db, job_id)

    with caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"):
        armed = await arm_git_rebuild_notice(db, job=gone_pod_row(job_id), path="X")

    assert armed is True
    after = await job_row(db, job_id)
    restore = after["context"][RESTORE_KEY]
    assert workspace_notice(restore) == (restore["notice_id"], GIT_NOTICE)
    assert without(restore, "notice_id", "restored_at") == {
        "attempts": 0,
        "last_error": None,
        "held": False,
        "held_at": None,
        "notice_pending": True,
        "source": "git",
    }
    assert_utc_time(restore["restored_at"])
    # Only its own key.
    assert without(after["context"], RESTORE_KEY) == before["context"]
    assert git_restore_lines(caplog) == [f"git_restore_used path=X owner={job_id}"]


@pytest.mark.asyncio
async def test_a_second_arm_keeps_the_pending_git_notice(db, caplog):
    job_id = await plain_job(db)
    assert await arm_git_rebuild_notice(db, job=gone_pod_row(job_id), path="X")
    stored = await read_restore_record(db, job_id=str(job_id))
    caplog.clear()

    # The dispatcher's resume reads the row again after a Resume queued it.
    with caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"):
        armed = await arm_git_rebuild_notice(
            db, job=gone_pod_row(job_id, **{RESTORE_KEY: stored}), path="Y"
        )

    assert armed is False
    assert await read_restore_record(db, job_id=str(job_id)) == stored
    assert git_restore_lines(caplog) == []


@pytest.mark.asyncio
async def test_a_kept_notice_does_not_replace_a_pending_git_notice(db):
    # The files that were never committed are gone: "Its files are
    # unchanged" would be false.
    job_id = await plain_job(db)
    assert await arm_git_rebuild_notice(db, job=gone_pod_row(job_id), path="X")
    before = await job_row(db, job_id)

    await record_kept_after_release(db, job_id=str(job_id))

    assert await job_row(db, job_id) == before


@pytest.mark.asyncio
async def test_a_lost_claim_arms_the_git_notice_for_a_job_that_has_not_ended(
    db, caplog
):
    # The provisioner made a new, empty claim for a waiting job whose claim
    # was gone: its kept volume no longer keeps the files.
    job_id = await plain_job(db)
    row = gone_pod_row(
        job_id, _workspace_binding={"backing_id": f"k8s-pvc:srw:{GONE_POD_UID}"}
    )
    path = "ContainerProvisioner._prepare_workspace_reserved"
    before = await job_row(db, job_id)

    with caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"):
        assert await arm_git_rebuild_notice(db, job=row, path=path) is False
        assert await job_row(db, job_id) == before
        armed = await arm_git_rebuild_notice(db, job=row, path=path, volume_lost=True)

    assert armed is True
    after = await job_row(db, job_id)
    restore = after["context"][RESTORE_KEY]
    assert restore["source"] == "git"
    assert restore["notice_pending"] is True
    assert workspace_notice(restore) == (restore["notice_id"], GIT_NOTICE)
    assert workspace_restored_from(after["context"]) == (
        "git",
        restore["restored_at"],
    )
    assert_utc_time(restore["restored_at"])
    assert git_restore_lines(caplog) == [f"git_restore_used path={path} owner={job_id}"]
