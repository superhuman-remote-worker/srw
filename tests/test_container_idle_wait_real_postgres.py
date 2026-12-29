"""The idle episode of a waiting container job, kept by the lifecycle tick."""

import dataclasses
import json
import logging
from datetime import datetime
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.services.container_idle_source_events import (
    reconcile_container_job_wait_on_conn,
)
from shared.workspace_idle_policy import RuntimeIdentity
from shared.workspace_idle_store import apply_idle_transition_on_conn
from tests.test_non_pinned_workspace_lifecycle_real_postgres import (
    _create_settled_authoritative_runtime,
)
from tests.test_vm_idle_terminal_review_real_postgres import controls_for
from tests.test_workspace_idle_store_real_postgres import (
    db as _db_fixture,
    postgres_db_fixture,  # noqa: F401
    pg_dsn,  # noqa: F401
    _schema_applied,  # noqa: F401
)

db = _db_fixture


@pytest.fixture(autouse=True)
def switch_on(monkeypatch):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")


async def waiting_job(db, status="pending_review"):
    """A job on a ready Kubernetes Pod with a remote workspace binding.

    The Pod goes through the real creation reservation, as the provisioner's
    ready path does; the binding is written before the reservation settles.
    """
    job_id, runtime, creation, state = await _create_settled_authoritative_runtime(
        db, owner_kind="job", scope="workspace_container", settle=False
    )
    state["_workspace_binding"] = {
        "kind": "remote",
        "generation": str(uuid4()),
        "backing_id": "k8s-emptydir:agent-workspaces:idle-wait",
        "ssh_host_key_fingerprint": "SHA256:idle-wait",
    }
    await db.execute(
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1", job_id, json.dumps(state)
    )
    assert await db.settle_managed_repository_workspace_creation_reservation(
        str(job_id),
        owner_kind="job",
        scope="workspace_container",
        reservation_generation=creation["reservation_generation"],
        claimant="authority-envelope-creator",
        claim_token=creation["claim_token"],
        runtime_incarnation=runtime,
    )
    await set_status(db, job_id, status)
    return job_id


async def reconcile(db, job_id):
    async with db.acquire() as conn, conn.transaction():
        return await reconcile_container_job_wait_on_conn(conn, job_id=job_id)


def _json(value):
    return json.loads(value) if isinstance(value, str) else value


async def job_row(db, job_id):
    row = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", job_id))
    row["context"] = _json(row["context"])
    row["workspace_idle_episode"] = _json(row["workspace_idle_episode"])
    return row


def runtime_of(job_id, context):
    return {
        "owner_kind": "job",
        "owner_id": str(job_id),
        "backend": "kubernetes",
        "runtime_generation": context["_workspace_binding"]["generation"],
        "runtime_uid": context["workspace_container"]["_runtime_incarnation"],
    }


async def set_status(db, job_id, status):
    await db.execute("UPDATE jobs SET status=$2 WHERE id=$1", job_id, status)


@pytest.mark.asyncio
async def test_reconcile_needs_a_transaction(db):
    job_id = await waiting_job(db)
    async with db.acquire() as conn:
        with pytest.raises(RuntimeError):
            await reconcile_container_job_wait_on_conn(conn, job_id=job_id)


@pytest.mark.asyncio
async def test_switch_off_writes_nothing(db, monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    job_id = await waiting_job(db)
    async with db.acquire() as conn, conn.transaction():
        assert await reconcile_container_job_wait_on_conn(conn, job_id=job_id) == (
            "none"
        )
        # The row is not locked either: another session takes it at once.
        async with db.acquire() as other, other.transaction():
            await other.execute(
                "SELECT 1 FROM jobs WHERE id=$1 FOR UPDATE NOWAIT", job_id
            )
    row = await job_row(db, job_id)
    assert row["workspace_idle_revision"] == 0
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_switch_off_ends_the_open_episode(db, monkeypatch):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"

    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    assert await reconcile(db, job_id) == "exited"
    ended = await job_row(db, job_id)
    assert ended["status"] == "pending_review"
    assert ended["workspace_idle_revision"] == 2
    assert ended["workspace_idle_episode"] is None

    assert await reconcile(db, job_id) == "none"
    assert await job_row(db, job_id) == ended


@pytest.mark.asyncio
async def test_a_wait_that_ended_while_the_switch_was_off_restarts_the_clock(
    db, monkeypatch
):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    first = (await job_row(db, job_id))["workspace_idle_episode"]

    # The switch goes off, the review starts and is handed back unseen.
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    await set_status(db, job_id, "reviewing")
    assert await reconcile(db, job_id) == "exited"
    await set_status(db, job_id, "pending_review")
    assert await reconcile(db, job_id) == "none"

    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    assert await reconcile(db, job_id) == "entered"
    again = (await job_row(db, job_id))["workspace_idle_episode"]
    assert again["episode_id"] != first["episode_id"]
    assert datetime.fromisoformat(again["entered_at"]) > datetime.fromisoformat(
        first["entered_at"]
    )


@pytest.mark.asyncio
async def test_reconcile_enters_once(db):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    first = await job_row(db, job_id)
    episode = first["workspace_idle_episode"]
    assert first["workspace_idle_revision"] == 1
    assert episode["wait_kind"] == "human_review"
    assert episode["runtime_identity"] == runtime_of(job_id, first["context"])
    assert str(UUID(episode["wait_key"])) == episode["wait_key"]

    assert await reconcile(db, job_id) == "kept"
    second = await job_row(db, job_id)
    assert second["workspace_idle_revision"] == 1
    assert second["workspace_idle_episode"]["entered_at"] == episode["entered_at"]


@pytest.mark.asyncio
async def test_reconcile_rechecks_the_row_under_the_lock(db):
    job_id = await waiting_job(db, "pending_review")
    agent = await db.fetchval(
        "INSERT INTO agents(config_name,hostname,status) "
        "VALUES('worker_base',$1,'ready') RETURNING id",
        "idle-wait-" + uuid4().hex,
    )
    # The tick chose this job while it waited; an agent claims it before the
    # reconcile takes the row lock.
    await set_status(db, job_id, "paused")
    assert await db.claim_job_for_agent(str(job_id), str(agent))
    row = await job_row(db, job_id)
    assert row["status"] == "processing" and row["assigned_agent_id"] == agent
    assert await reconcile(db, job_id) == "none"
    row = await job_row(db, job_id)
    assert row["workspace_idle_revision"] == 0
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_reconcile_exits_when_the_wait_ended(db):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    first = (await job_row(db, job_id))["workspace_idle_episode"]

    await set_status(db, job_id, "reviewing")
    assert await reconcile(db, job_id) == "exited"
    row = await job_row(db, job_id)
    assert row["workspace_idle_revision"] == 2
    assert row["workspace_idle_episode"] is None

    await set_status(db, job_id, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    row = await job_row(db, job_id)
    assert row["workspace_idle_revision"] == 3
    again = row["workspace_idle_episode"]
    assert again["episode_id"] != first["episode_id"]
    assert datetime.fromisoformat(again["entered_at"]) > datetime.fromisoformat(
        first["entered_at"]
    )


async def write_past_the_guards(db, query, *args):
    """A fixture write the runtime-authority guards would refuse.

    The subject is the episode, not the runtime authority: a real new Pod or
    a Pod leaving `ready` needs the retirement and creation protocols, which
    their own suites cover. Only this one write skips the guards.
    """
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = 'replica'")
        await conn.execute(query, *args)


async def move_to_a_new_pod(db, job_id):
    """Give the job a new Pod UID and binding generation; returns both."""
    uid, generation = str(uuid4()), str(uuid4())
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(jsonb_set(context,"
        "'{workspace_container,_runtime_incarnation}',to_jsonb($2::text)),"
        "'{_workspace_binding,generation}',to_jsonb($3::text)) WHERE id=$1",
        job_id,
        uid,
        generation,
    )
    return uid, generation


@pytest.mark.asyncio
async def test_reconcile_exits_when_the_pod_is_no_longer_ready(db):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"

    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_container,status}','\"failed\"') WHERE id=$1",
        job_id,
    )
    assert await reconcile(db, job_id) == "exited"
    row = await job_row(db, job_id)
    assert row["status"] == "pending_review"
    assert row["workspace_idle_revision"] == 2
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_reconcile_exits_on_the_old_pod_when_the_wait_ended_on_a_new_one(db):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"

    await set_status(db, job_id, "reviewing")
    await move_to_a_new_pod(db, job_id)
    assert await reconcile(db, job_id) == "exited"
    row = await job_row(db, job_id)
    assert row["workspace_idle_revision"] == 2
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_reconcile_rebinds_to_a_new_pod(db):
    job_id = await waiting_job(db, "waiting_for_reply")
    assert await reconcile(db, job_id) == "entered"
    first = (await job_row(db, job_id))["workspace_idle_episode"]
    assert first["wait_kind"] == "human_message"

    uid, generation = await move_to_a_new_pod(db, job_id)
    assert await reconcile(db, job_id) == "rebound"
    row = await job_row(db, job_id)
    episode = row["workspace_idle_episode"]
    assert row["workspace_idle_revision"] == 2
    assert episode["episode_id"] == first["episode_id"]
    assert episode["entered_at"] == first["entered_at"]
    assert episode["runtime_identity"] == runtime_of(job_id, row["context"])
    assert episode["runtime_identity"]["runtime_uid"] == uid
    assert episode["runtime_identity"]["runtime_generation"] == generation


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["same_pod", "new_pod"])
async def test_reconcile_restarts_the_clock_when_the_wait_kind_changes(db, pod):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    first = (await job_row(db, job_id))["workspace_idle_episode"]
    assert first["wait_kind"] == "human_review"

    # The review ended and a message wait began between two ticks. With a new
    # Pod as well, the changed kind still wins: the clock restarts.
    await set_status(db, job_id, "waiting_for_reply")
    if pod == "new_pod":
        await move_to_a_new_pod(db, job_id)
    assert await reconcile(db, job_id) == "entered"
    row = await job_row(db, job_id)
    episode = row["workspace_idle_episode"]
    # One `enter` with a new wait key replaces the open episode: one step.
    assert row["workspace_idle_revision"] == 2
    assert episode["episode_id"] != first["episode_id"]
    assert episode["wait_key"] != first["wait_key"]
    assert episode["wait_kind"] == "human_message"
    assert datetime.fromisoformat(episode["entered_at"]) > datetime.fromisoformat(
        first["entered_at"]
    )
    assert episode["runtime_identity"] == runtime_of(job_id, row["context"])
    if pod == "same_pod":
        assert episode["runtime_identity"] == first["runtime_identity"]
    else:
        assert episode["runtime_identity"] != first["runtime_identity"]

    assert await reconcile(db, job_id) == "kept"


@pytest.mark.asyncio
async def test_resume_closes_the_episode(db):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    assert await db.queue_job_for_resume(
        str(job_id), {"queued_feedback": "carry on"}, expected_status="pending_review"
    )
    row = await job_row(db, job_id)
    assert row["status"] == "paused"
    assert row["workspace_idle_revision"] == 2
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_snapshot_bookkeeping_does_not_move_the_revision(db):
    job_id = await waiting_job(db, "pending_review")
    assert await reconcile(db, job_id) == "entered"
    entered = (await job_row(db, job_id))["workspace_idle_episode"]["entered_at"]

    # The statement SnapshotService._set_snapshot_context runs for a job.
    assert await db.merge_snapshot_context(
        str(job_id), {"status": "uploading", "attempt": 1}
    )
    assert await db.merge_workspace_container_context(
        str(job_id), {"snapshot_attempts": 1}
    )
    row = await job_row(db, job_id)
    assert row["context"]["snapshot"]["status"] == "uploading"
    assert row["context"]["workspace_container"]["snapshot_attempts"] == 1
    assert row["workspace_idle_revision"] == 1
    assert row["workspace_idle_episode"]["entered_at"] == entered
    assert await reconcile(db, job_id) == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("switch", ["on", "off"])
@pytest.mark.parametrize("status", ["pending_review", "reviewing"])
async def test_a_vm_episode_is_left_alone(db, monkeypatch, status, switch):
    if switch == "off":
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    job_id = await waiting_job(db, status)
    vm = RuntimeIdentity("job", str(job_id), "vm", str(uuid4()), str(uuid4()))
    async with db.acquire() as conn, conn.transaction():
        await apply_idle_transition_on_conn(
            conn,
            runtime=vm,
            event="enter",
            expected_revision=0,
            expected_episode_id=None,
            wait_kind="human_review",
            wait_key=str(uuid4()),
        )
    before = await job_row(db, job_id)
    assert before["workspace_idle_episode"]["runtime_identity"]["backend"] == "vm"
    assert await reconcile(db, job_id) == "none"
    assert await job_row(db, job_id) == before


@pytest.mark.asyncio
async def test_a_missing_row_is_none(db):
    assert await reconcile(db, uuid4()) == "none"


@pytest.mark.asyncio
async def test_a_refused_transition_is_logged(db, caplog):
    job_id = await waiting_job(db, "pending_review")
    await write_past_the_guards(
        db,
        "UPDATE jobs SET workspace_idle_revision=1,"
        "workspace_idle_episode='{\"version\": 1}'::jsonb WHERE id=$1",
        job_id,
    )
    before = await job_row(db, job_id)
    caplog.set_level(
        logging.INFO, logger="orchestrator.services.container_idle_source_events"
    )
    assert await reconcile(db, job_id) == "none"
    assert await job_row(db, job_id) == before
    refused = [
        record.getMessage()
        for record in caplog.records
        if record.name == "orchestrator.services.container_idle_source_events"
    ]
    assert len(refused) == 1
    assert str(job_id) in refused[0] and "invalid_idle_state" in refused[0]


async def approve(
    db,
    monkeypatch,
    tmp_path,
    job_id,
    *,
    commands,
    teardown=None,
    seen=None,
    meanwhile=None,
):
    """Approve through the real job controls and completion control. Without
    ``teardown`` the approval starts no teardown. ``seen`` is the job as the
    person saw it, if that is not the row as it is now. ``meanwhile`` runs
    between the write of the approval and the start of the teardown."""
    controls = await controls_for(db, monkeypatch, tmp_path)
    if teardown is not None:
        controls = type(controls)(
            dataclasses.replace(
                controls.dependencies, archive_and_cleanup_workspace=teardown
            )
        )
    runtime = controls.dependencies.completion_control.runtime
    runtime.dependencies.commands_enabled = lambda: commands
    forge = controls.dependencies.forge
    forge.is_initialized = meanwhile is not None
    if meanwhile is not None:
        forge.create_or_update_file = AsyncMock(side_effect=meanwhile)
    monkeypatch.setattr(
        "orchestrator.services.completion.apply_terminal_job_side_effects",
        AsyncMock(return_value={"actions": []}),
    )
    return await controls.approve_job(
        str(job_id),
        user={"id": "reviewer"},
        job=seen or await db.get_job(str(job_id)),
        request=None,
    )


async def review_job(db, freeze_type):
    """A waiting job in `pending_review` with the given freeze."""
    job_id = await waiting_job(db, "pending_review")
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        job_id,
        json.dumps(
            {
                "freeze_type": freeze_type,
                "summary": "done",
                "phase_type": "build",
                "phase_number": 1,
            }
        ),
    )
    return job_id


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [True, False], ids=["commands_on", "commands_off"])
@pytest.mark.parametrize(
    ("freeze_type", "approved"),
    [("job_complete", "approved"), ("phase_boundary", "approved_continue")],
)
async def test_approve_ignores_a_container_episode(
    db, monkeypatch, tmp_path, freeze_type, approved, commands
):
    # The terminal-review and phase-approval protocols belong to VM episodes;
    # a container job with a `kubernetes` episode is approved exactly as the
    # same job without one.
    plain = await review_job(db, freeze_type)
    timed = await review_job(db, freeze_type)
    assert await reconcile(db, timed) == "entered"
    episode = (await job_row(db, timed))["workspace_idle_episode"]
    assert episode["wait_kind"] == "human_review"
    assert episode["runtime_identity"]["backend"] == "kubernetes"

    expected = await approve(db, monkeypatch, tmp_path, plain, commands=commands)
    result = await approve(db, monkeypatch, tmp_path, timed, commands=commands)
    assert expected["status"] == result["status"] == approved
    assert (await job_row(db, timed))["status"] == (await job_row(db, plain))["status"]
