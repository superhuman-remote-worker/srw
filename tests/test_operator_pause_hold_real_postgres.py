"""Real-PostgreSQL proofs for the operator pause boundary (both lanes).

Incident (job 65e8729d, 2026-09-20): ``PUT /api/jobs/{id}/pause`` returned
200 + ``paused`` and the dispatcher resumed the job on another agent 4.6 s
later with no operator resume. A public pause parks the row as ``paused`` +
unassigned + freeze-free, which is exactly the shape
``get_dispatchable_jobs`` selects; once the pause's control claim was released
nothing distinguished it from a preemption or agent-release pause. The
stateless lane had the same defect through its admission query and worker
claim.

These tests drive the real pause operation and store/worker-queue SQL against
the full schema snapshot and read the dispatcher's own candidate queries and
claim CASes. Every assertion is on durable jobs/run_queue state, so a fresh
``PostgresDB`` (an orchestrator restart) sees the same boundary.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.services.completion_control import CompletionControl
from orchestrator.services.completion_runtime import CompletionControlBoundary
from orchestrator.services.job_mutation_controls import (
    JobControlDependencies,
    JobControlOperations,
)
from orchestrator.services.vm_provisioning_cleanup import (
    VM_CANNOT_BE_ASKED,
    VM_CANNOT_BE_REPLACED,
    VM_DISK_IS_UNPROVEN,
    VM_IS_ASKED_AGAIN,
    VM_IS_BEING_DELETED,
    VM_IS_REPLACED,
    VM_WITHOUT_DISK_IS_REPLACED,
)
from shared.operator_pause_hold import (
    HELD_FEEDBACK_REASON,
    OPERATOR_PAUSE_HOLD_CONTEXT_KEY,
    operator_pause_lift_token,
    public_pause_hold_current,
)
from shared.worker_execution_hold import WORKER_EXECUTION_HOLD_MESSAGE
from shared.worker_queue import (
    claim_worker_batch,
    complete_worker_batch,
    enqueue_worker_batch_wake,
)
from tests._previous_release_seed import seed_previous_release_row

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)


@pytest.fixture(scope="module")
def pg_dsn():
    with PostgresContainer("postgres:15") as postgres:
        yield postgres.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied):
    database = PostgresDB(connection_string=pg_dsn)
    await database.connect()
    async with database.acquire() as conn:
        await conn.execute(
            "TRUNCATE completion_effects, job_completion_commands, "
            "run_queue, jobs, agents CASCADE"
        )
    try:
        yield database
    finally:
        await database.close()


class _AgentClient:
    """The agent's ``/job/pause`` answer: a positive, quiescent stop."""

    def __init__(self, status_code: int = 200) -> None:
        self.status_code = status_code
        self.posts: list[str] = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def post(self, url, json=None):
        self.posts.append(url)
        return SimpleNamespace(status_code=self.status_code)


def _operations(db: PostgresDB, *, commands_enabled: bool) -> JobControlOperations:
    runtime = SimpleNamespace(
        dependencies=SimpleNamespace(
            commands_enabled=lambda: commands_enabled,
            logger=logging.getLogger(__name__),
        ),
        control=lambda: CompletionControl(db, AsyncMock()),
    )
    target = SimpleNamespace(
        agent={"pod_ip": "10.0.0.9", "pod_port": 8080},
        recipient=SimpleNamespace(model_dump=lambda **_kwargs: {}),
        capabilities={},
    )
    client = _AgentClient()
    return JobControlOperations(
        JobControlDependencies(
            store=db,
            logger=logging.getLogger(__name__),
            completion_commands_enabled=lambda: commands_enabled,
            completion_control=CompletionControlBoundary(runtime),
            manifest_cancel=AsyncMock(return_value=True),
            prepare_pinned_mutation_target=AsyncMock(return_value=target),
            archive_and_cleanup_workspace=AsyncMock(),
            http_client_factory=lambda **_kwargs: client,
            handle_scholar_completion=AsyncMock(),
            maybe_wake_session=AsyncMock(),
            kick_session_wake_drain=MagicMock(),
            trigger_dispatch=MagicMock(),
            resolve_job_notifications=AsyncMock(),
            snapshot_service=SimpleNamespace(is_available=False),
            gitea_client=SimpleNamespace(is_initialized=False),
            revoke_and_delete_managed_repository=AsyncMock(return_value=True),
            vector_db=None,
        )
    )


def _guard(commands_enabled: bool) -> dict[str, bool]:
    return {"completion_commands_enabled": True} if commands_enabled else {}


async def _agent(db: PostgresDB) -> str:
    async with db.acquire() as conn:
        return str(
            await conn.fetchval(
                "INSERT INTO agents (config_name, hostname, status) "
                "VALUES ('developer', $1, 'ready') RETURNING id",
                f"pause-hold-{uuid4().hex[:10]}",
            )
        )


async def _dispatched_job(db: PostgresDB) -> tuple[str, str]:
    """A pinned job the dispatcher already claimed for a registered agent."""
    agent_id = await _agent(db)
    async with db.acquire() as conn:
        job_id = str(
            await conn.fetchval(
                "INSERT INTO jobs (description, status, execution_lane) "
                "VALUES ('operator pause', 'paused', 'pinned') RETURNING id"
            )
        )
    assert await db.claim_job_for_agent(job_id, agent_id)
    return job_id, agent_id


async def _row(db: PostgresDB, job_id: str) -> dict:
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT status::text AS status, assigned_agent_id, context "
            "FROM jobs WHERE id=$1::uuid",
            job_id,
        )
    context = row["context"]
    if isinstance(context, str):
        context = json.loads(context)
    return {**dict(row), "context": context or {}}


async def _dispatchable(db: PostgresDB, job_id: str, *, commands_enabled: bool):
    jobs = await db.get_dispatchable_jobs(limit=50, **_guard(commands_enabled))
    return job_id in {str(job["id"]) for job in jobs}


async def _public_pause(db: PostgresDB, job_id: str, *, commands_enabled: bool):
    return await _operations(db, commands_enabled=commands_enabled).pause(
        job_id, job=await db.get_job(job_id)
    )


@pytest.mark.parametrize("commands_enabled", [True, False])
@pytest.mark.asyncio
async def test_public_pause_is_not_redispatched(db, commands_enabled):
    """The incident: a 200 pause must not be the dispatcher's next candidate."""
    job_id, _agent_id = await _dispatched_job(db)

    result = await _public_pause(db, job_id, commands_enabled=commands_enabled)

    assert result == {"status": "paused", "job_id": job_id}
    row = await _row(db, job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    assert not await _dispatchable(db, job_id, commands_enabled=commands_enabled)
    # A dispatcher pass that selected the row before the pause landed still
    # cannot claim it for any ready agent.
    assert not await db.claim_job_for_agent(
        job_id, await _agent(db), **_guard(commands_enabled)
    )
    assert (await _row(db, job_id))["status"] == "paused"


@pytest.mark.asyncio
async def test_hold_survives_an_orchestrator_restart(db, pg_dsn):
    job_id, _agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=True)

    restarted = PostgresDB(connection_string=pg_dsn)
    await restarted.connect()
    try:
        assert not await _dispatchable(restarted, job_id, commands_enabled=True)
        assert not await restarted.claim_job_for_agent(
            job_id, await _agent(restarted), completion_commands_enabled=True
        )
    finally:
        await restarted.close()


@pytest.mark.parametrize(
    "context_merge",
    [
        # Urgent reply / steer with no live run, a deliverable-gate bounce of
        # a completion that arrived after the pause, a critic verdict: all
        # reach the jobs row through the internal resume write.
        {"queued_feedback": "urgent steer", "queued_feedback_reason": "urgent"},
        {"queued_feedback": "missing deliverable: report.md"},
    ],
)
@pytest.mark.asyncio
async def test_internal_resume_writes_queue_behind_the_hold(db, context_merge):
    job_id, _agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=True)

    assert await db.queue_job_for_resume(
        job_id,
        context_merge,
        expected_status="paused",
        completion_commands_enabled=True,
    )

    row = await _row(db, job_id)
    assert row["status"] == "paused"
    assert row["context"]["queued_feedback"] == context_merge["queued_feedback"]
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY in row["context"]
    assert not await _dispatchable(db, job_id, commands_enabled=True)


@pytest.mark.parametrize("commands_enabled", [True, False])
@pytest.mark.asyncio
async def test_explicit_resume_lifts_the_hold_for_the_same_agent_path(
    db, commands_enabled
):
    job_id, agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=commands_enabled)
    token = operator_pause_lift_token(await db.get_job(job_id))
    assert token

    assert await db.queue_job_for_resume(
        job_id,
        {"queued_feedback": "focused feedback"},
        expected_status="paused",
        lift_operator_pause_hold=token,
        **_guard(commands_enabled),
    )

    row = await _row(db, job_id)
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY not in row["context"]
    assert row["context"]["last_operator_pause_hold"]["hold_id"] == token
    assert row["context"]["queued_feedback"] == "focused feedback"
    assert await _dispatchable(db, job_id, commands_enabled=commands_enabled)
    # The workspace context is untouched, so the dispatcher's resume lane
    # reattaches the same VM/branch; the original agent may take it again.
    assert await db.claim_job_for_agent(job_id, agent_id, **_guard(commands_enabled))


@pytest.mark.asyncio
async def test_direct_claim_lift_is_atomic_with_the_assignment(db):
    """Flag-off direct resume and admin assign lift inside the claim CAS."""
    job_id, agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=False)
    token = operator_pause_lift_token(await db.get_job(job_id))

    assert not await db.claim_job_for_agent(
        job_id, agent_id, lift_operator_pause_hold="some-older-hold"
    )
    assert await db.claim_job_for_agent(
        job_id, agent_id, lift_operator_pause_hold=token
    )

    row = await _row(db, job_id)
    assert row["status"] == "processing"
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY not in row["context"]


@pytest.mark.asyncio
async def test_stale_resume_cannot_lift_a_newer_pause(db):
    """A resume authorized against pause #1 must not cross pause #2."""
    job_id, agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=True)
    first = operator_pause_lift_token(await db.get_job(job_id))
    assert await db.queue_job_for_resume(
        job_id,
        expected_status="paused",
        lift_operator_pause_hold=first,
        completion_commands_enabled=True,
    )
    assert await db.claim_job_for_agent(
        job_id, agent_id, completion_commands_enabled=True
    )
    await _public_pause(db, job_id, commands_enabled=True)
    second = operator_pause_lift_token(await db.get_job(job_id))
    assert second and second != first

    # Delayed duplicate of the first resume, and a resume that observed an
    # unheld row before the second pause landed.
    for stale in (first, ""):
        assert not await db.queue_job_for_resume(
            job_id,
            {"queued_feedback": "stale"},
            expected_status="paused",
            lift_operator_pause_hold=stale,
            completion_commands_enabled=True,
        )
    row = await _row(db, job_id)
    assert row["context"][OPERATOR_PAUSE_HOLD_CONTEXT_KEY]["hold_id"] == second
    assert "queued_feedback" not in row["context"]
    assert not await _dispatchable(db, job_id, commands_enabled=True)

    assert await db.queue_job_for_resume(
        job_id,
        expected_status="paused",
        lift_operator_pause_hold=second,
        completion_commands_enabled=True,
    )
    assert await _dispatchable(db, job_id, commands_enabled=True)


@pytest.mark.asyncio
async def test_pause_racing_dispatch_delivery(db):
    """Pause wins between the dispatcher's claim and its post-POST confirm."""
    job_id, agent_id = await _dispatched_job(db)

    await _public_pause(db, job_id, commands_enabled=True)

    assert not await db.confirm_pinned_job_dispatch(job_id, agent_id)
    assert not await _dispatchable(db, job_id, commands_enabled=True)
    assert (await _row(db, job_id))["status"] == "paused"


@pytest.mark.asyncio
async def test_legacy_post_delivery_write_cannot_resurrect_the_pause(db):
    """Flag off: the delivery's processing write is a CAS on the claimed row.

    The 0175 fence accepts the unconditional write (the claim's authority
    marker and lease are still on the row), so only the CAS keeps the pause.
    """
    job_id, agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=False)

    assert not await db.update_job_status(
        job_id=job_id,
        status="processing",
        assigned_agent_id=agent_id,
        expected_status="processing",
    )
    row = await _row(db, job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None


@pytest.mark.asyncio
async def test_duplicate_pause_keeps_the_first_hold(db):
    job_id, _agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=True)
    token = operator_pause_lift_token(await db.get_job(job_id))

    with pytest.raises(HTTPException) as raised:
        await _public_pause(db, job_id, commands_enabled=True)

    assert raised.value.status_code == 400
    assert operator_pause_lift_token(await db.get_job(job_id)) == token


@pytest.mark.asyncio
async def test_system_pauses_still_redispatch(db):
    """Preemption, agent release and a lifted-then-reclaimed job stay live."""
    preempted, preempted_agent = await _dispatched_job(db)
    control = CompletionControl(db, AsyncMock())
    claim = await control.claim_pause_job(
        preempted, source="dispatcher_preempt", expected_agent_id=preempted_agent
    )
    await control.abort_claim(claim)
    assert await _dispatchable(db, preempted, commands_enabled=True)

    released, released_agent = await _dispatched_job(db)
    assert await db.pause_job(
        released, completion_commands_enabled=True, expected_agent_id=released_agent
    )
    assert await _dispatchable(db, released, commands_enabled=True)

    resumed, resumed_agent = await _dispatched_job(db)
    await _public_pause(db, resumed, commands_enabled=True)
    assert await db.queue_job_for_resume(
        resumed,
        expected_status="paused",
        lift_operator_pause_hold=operator_pause_lift_token(await db.get_job(resumed)),
        completion_commands_enabled=True,
    )
    assert await db.claim_job_for_agent(
        resumed, resumed_agent, completion_commands_enabled=True
    )
    assert await db.pause_job(
        resumed, completion_commands_enabled=True, expected_agent_id=resumed_agent
    )
    assert await _dispatchable(db, resumed, commands_enabled=True)


# ---------------------------------------------------------------------------
# Stateless lane: the same hold, enforced by admission, resume and the claim.
# ---------------------------------------------------------------------------

_READY_SANDBOX = {
    "_workspace_contract": {
        "version": 1,
        "requested_backend": "sandbox",
        "assigned_backend": "sandbox",
        "assignment_source": "pause-hold-test",
    },
    "workspace_container": {
        "status": "ready",
        "provisioner": "k8s",
        "host": "workspace.srw.svc",
    },
}


async def _queue_row(db: PostgresDB, job_id: str) -> dict | None:
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT state, lease_token, input_seq, consumed_seq "
            "FROM run_queue WHERE unit_id=$1::uuid",
            job_id,
        )
    return dict(row) if row is not None else None


async def _admittable(db: PostgresDB, job_id: str, *, commands_enabled: bool):
    jobs = await db.get_admittable_stateless_jobs(limit=50, **_guard(commands_enabled))
    return job_id in {str(job["id"]) for job in jobs}


async def _claim(db: PostgresDB, *, commands_enabled: bool, pod: str = "worker-a"):
    # No affinity grace: any worker may take the unit, so only the jobs row
    # (and never same-pod stickiness) decides whether it is claimable.
    return await claim_worker_batch(
        db,
        pod_name=pod,
        affinity_grace_seconds=0,
        completion_commands_enabled=commands_enabled,
    )


async def _running_stateless_job(db: PostgresDB, *, commands_enabled: bool):
    """A stateless job admitted by the dispatcher and leased by a worker."""
    async with db.acquire() as conn:
        job_id = str(
            await conn.fetchval(
                "INSERT INTO jobs (description, status, execution_lane) "
                "VALUES ('stateless operator pause', 'created', 'stateless') "
                "RETURNING id"
            )
        )
        # The dispatcher's leader preflight owns this attestation in production.
        await seed_previous_release_row(
            conn,
            "jobs",
            "UPDATE jobs SET context = $2::jsonb WHERE id = $1::uuid",
            job_id,
            json.dumps(_READY_SANDBOX),
        )
    admitted, _ = await db.admit_stateless_worker_job(
        job_id, fair_key=None, priority=5, **_guard(commands_enabled)
    )
    assert admitted
    claim = await _claim(db, commands_enabled=commands_enabled)
    assert claim is not None and str(claim.unit_id) == job_id
    return job_id, claim


async def _holder_stops(db: PostgresDB, claim) -> str | None:
    """The leased worker observes ``paused`` on renewal and closes its lease."""
    async with db.acquire() as conn:
        return await complete_worker_batch(
            conn,
            unit_id=claim.unit_id,
            lease_token=claim.lease_token,
            consumed_seq=claim.unit.input_seq,
        )


async def _stateless_pause(db: PostgresDB, job_id: str, *, commands_enabled: bool):
    return await _operations(db, commands_enabled=commands_enabled).pause(
        job_id, job=await db.get_job(job_id)
    )


@pytest.mark.parametrize("commands_enabled", [True, False])
@pytest.mark.asyncio
async def test_stateless_public_pause_is_not_readmitted(db, commands_enabled):
    job_id, claim = await _running_stateless_job(db, commands_enabled=commands_enabled)

    result = await _stateless_pause(db, job_id, commands_enabled=commands_enabled)
    await _holder_stops(db, claim)

    assert result == {"status": "paused", "job_id": job_id}
    assert (await _row(db, job_id))["status"] == "paused"
    assert not await _admittable(db, job_id, commands_enabled=commands_enabled)
    # An admission pass that selected the row before the pause landed.
    admitted, _ = await db.admit_stateless_worker_job(
        job_id, fair_key=None, priority=5, **_guard(commands_enabled)
    )
    assert not admitted
    assert (await _queue_row(db, job_id))["state"] != "queued"
    assert await _claim(db, commands_enabled=commands_enabled) is None
    assert (await _row(db, job_id))["status"] == "paused"


@pytest.mark.parametrize("commands_enabled", [True, False])
@pytest.mark.asyncio
async def test_stateless_claim_refuses_a_held_row_requeued_mid_turn(
    db, commands_enabled
):
    """Pause mid-turn, a wake lands, the holder's closure requeues the unit."""
    job_id, claim = await _running_stateless_job(db, commands_enabled=commands_enabled)
    await _stateless_pause(db, job_id, commands_enabled=commands_enabled)
    async with db.acquire() as conn:
        async with conn.transaction():
            await enqueue_worker_batch_wake(conn, job_id=job_id)
    assert await _holder_stops(db, claim) == "queued"

    assert await _claim(db, commands_enabled=commands_enabled, pod="worker-b") is None

    row = await _row(db, job_id)
    assert row["status"] == "paused"
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY in row["context"]
    # The stale unit is closed rather than left runnable-looking in the queue
    # (which would also hold a KEDA replica for as long as the job is held).
    assert (await _queue_row(db, job_id))["state"] == "done"


@pytest.mark.asyncio
async def test_stateless_internal_resume_exposes_no_runnable_unit(db):
    job_id, claim = await _running_stateless_job(db, commands_enabled=True)
    await _stateless_pause(db, job_id, commands_enabled=True)
    await _holder_stops(db, claim)

    assert await db.queue_stateless_job_for_resume(
        job_id,
        {"queued_feedback": "urgent steer"},
        expected_status="paused",
        completion_commands_enabled=True,
    )

    row = await _row(db, job_id)
    assert row["status"] == "paused"
    assert row["context"]["queued_feedback"] == "urgent steer"
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY in row["context"]
    assert (await _queue_row(db, job_id))["state"] != "queued"
    assert await _claim(db, commands_enabled=True) is None


@pytest.mark.parametrize("commands_enabled", [True, False])
@pytest.mark.asyncio
async def test_stateless_explicit_resume_lifts_and_requeues(db, commands_enabled):
    job_id, claim = await _running_stateless_job(db, commands_enabled=commands_enabled)
    await _stateless_pause(db, job_id, commands_enabled=commands_enabled)
    await _holder_stops(db, claim)
    token = operator_pause_lift_token(await db.get_job(job_id))
    assert token

    assert await db.queue_stateless_job_for_resume(
        job_id,
        {"queued_feedback": "focused feedback"},
        expected_status="paused",
        lift_operator_pause_hold=token,
        **_guard(commands_enabled),
    )

    row = await _row(db, job_id)
    assert OPERATOR_PAUSE_HOLD_CONTEXT_KEY not in row["context"]
    assert row["context"]["last_operator_pause_hold"]["hold_id"] == token
    assert (await _queue_row(db, job_id))["state"] == "queued"
    resumed = await _claim(db, commands_enabled=commands_enabled, pod="worker-b")
    assert resumed is not None and resumed.resume
    assert (await _row(db, job_id))["status"] == "processing"


@pytest.mark.asyncio
async def test_stateless_stale_resume_loses_to_a_newer_pause(db):
    job_id, claim = await _running_stateless_job(db, commands_enabled=True)
    await _stateless_pause(db, job_id, commands_enabled=True)
    await _holder_stops(db, claim)
    first = operator_pause_lift_token(await db.get_job(job_id))
    assert await db.queue_stateless_job_for_resume(
        job_id,
        expected_status="paused",
        lift_operator_pause_hold=first,
        completion_commands_enabled=True,
    )
    second_claim = await _claim(db, commands_enabled=True, pod="worker-b")
    assert second_claim is not None
    await _stateless_pause(db, job_id, commands_enabled=True)
    await _holder_stops(db, second_claim)
    second = operator_pause_lift_token(await db.get_job(job_id))
    assert second and second != first

    for stale in (first, ""):
        assert not await db.queue_stateless_job_for_resume(
            job_id,
            {"queued_feedback": "stale"},
            expected_status="paused",
            lift_operator_pause_hold=stale,
            completion_commands_enabled=True,
        )
    row = await _row(db, job_id)
    assert row["context"][OPERATOR_PAUSE_HOLD_CONTEXT_KEY]["hold_id"] == second
    assert "queued_feedback" not in row["context"]
    assert (await _queue_row(db, job_id))["state"] != "queued"

    assert await db.queue_stateless_job_for_resume(
        job_id,
        expected_status="paused",
        lift_operator_pause_hold=second,
        completion_commands_enabled=True,
    )
    assert await _claim(db, commands_enabled=True, pod="worker-c") is not None


@pytest.mark.asyncio
async def test_stateless_duplicate_pause_keeps_the_first_hold(db):
    job_id, _claim_row = await _running_stateless_job(db, commands_enabled=True)
    await _stateless_pause(db, job_id, commands_enabled=True)
    token = operator_pause_lift_token(await db.get_job(job_id))

    with pytest.raises(HTTPException) as raised:
        await _stateless_pause(db, job_id, commands_enabled=True)

    assert raised.value.status_code == 400
    assert operator_pause_lift_token(await db.get_job(job_id)) == token


@pytest.mark.asyncio
async def test_stateless_system_pause_still_readmits(db):
    """Worker release (preemption/drain) writes no hold and stays runnable."""
    job_id, claim = await _running_stateless_job(db, commands_enabled=True)

    assert await db.pause_stateless_job(
        job_id,
        completion_commands_enabled=True,
        expected_lease_token=claim.lease_token,
    )
    await _holder_stops(db, claim)

    assert await _admittable(db, job_id, commands_enabled=True)
    admitted, _ = await db.admit_stateless_worker_job(
        job_id, fair_key=None, priority=5, completion_commands_enabled=True
    )
    assert admitted
    assert await _claim(db, commands_enabled=True, pod="worker-b") is not None


@pytest.mark.asyncio
async def test_stateless_hold_survives_an_orchestrator_restart(db, pg_dsn):
    job_id, claim = await _running_stateless_job(db, commands_enabled=True)
    await _stateless_pause(db, job_id, commands_enabled=True)
    await _holder_stops(db, claim)

    restarted = PostgresDB(connection_string=pg_dsn)
    await restarted.connect()
    try:
        assert not await _admittable(restarted, job_id, commands_enabled=True)
        admitted, _ = await restarted.admit_stateless_worker_job(
            job_id, fair_key=None, priority=5, completion_commands_enabled=True
        )
        assert not admitted
        assert await _claim(restarted, commands_enabled=True) is None
    finally:
        await restarted.close()


# ---------------------------------------------------------------------------
# Review follow-ups: nothing queued behind a hold is lost (D1); children of a
# held job stay parked (D2); an already-paused job can still be held (N2).
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_feedback_queued_behind_a_pinned_hold_is_appended_in_order(db):
    job_id, _agent_id = await _dispatched_job(db)
    await _public_pause(db, job_id, commands_enabled=True)
    for message in ("first urgent reply", "second urgent reply"):
        assert await db.queue_job_for_resume(
            job_id,
            {"queued_feedback": message, "queued_feedback_reason": "urgent"},
            expected_status="paused",
            completion_commands_enabled=True,
        )
    token = operator_pause_lift_token(await db.get_job(job_id))

    assert await db.queue_job_for_resume(
        job_id,
        {"queued_feedback": "operator resume feedback"},
        expected_status="paused",
        lift_operator_pause_hold=token,
        completion_commands_enabled=True,
    )

    context = (await _row(db, job_id))["context"]
    feedback = context["queued_feedback"]
    assert (
        feedback.index("first urgent reply")
        < feedback.index("second urgent reply")
        < feedback.index("operator resume feedback")
    )
    assert context["queued_feedback_reason"] == HELD_FEEDBACK_REASON


@pytest.mark.asyncio
async def test_feedback_queued_behind_a_stateless_hold_is_appended_in_order(db):
    job_id, claim = await _running_stateless_job(db, commands_enabled=True)
    await _stateless_pause(db, job_id, commands_enabled=True)
    await _holder_stops(db, claim)
    for message in ("first urgent reply", "second urgent reply"):
        assert await db.queue_stateless_job_for_resume(
            job_id,
            {"queued_feedback": message},
            expected_status="paused",
            completion_commands_enabled=True,
        )
    token = operator_pause_lift_token(await db.get_job(job_id))

    # Resume without new feedback still delivers everything that queued.
    assert await db.queue_stateless_job_for_resume(
        job_id,
        expected_status="paused",
        lift_operator_pause_hold=token,
        completion_commands_enabled=True,
    )

    feedback = (await _row(db, job_id))["context"]["queued_feedback"]
    assert feedback.index("first urgent reply") < feedback.index("second urgent reply")
    resumed = await _claim(db, commands_enabled=True, pod="worker-b")
    assert resumed is not None and resumed.resume


async def _stateless_child(db: PostgresDB, parent_id: str, *, status: str) -> str:
    async with db.acquire() as conn:
        child_id = str(
            await conn.fetchval(
                "INSERT INTO jobs (description, status, execution_lane, "
                "parent_job_id) VALUES ('held child', $1, 'stateless', $2::uuid) "
                "RETURNING id",
                status,
                parent_id,
            )
        )
        await seed_previous_release_row(
            conn,
            "jobs",
            "UPDATE jobs SET context = $2::jsonb WHERE id = $1::uuid",
            child_id,
            json.dumps(_READY_SANDBOX),
        )
    return child_id


@pytest.mark.parametrize("child_status", ["processing", "waiting_for_reply"])
@pytest.mark.asyncio
async def test_stateless_child_of_a_held_parent_stays_parked(db, child_status):
    parent_id, parent_claim = await _running_stateless_job(db, commands_enabled=True)
    if child_status == "processing":
        child_id = await _stateless_child(db, parent_id, status="created")
        admitted, _ = await db.admit_stateless_worker_job(
            child_id, fair_key=None, priority=5, completion_commands_enabled=True
        )
        assert admitted
        child_claim = await _claim(db, commands_enabled=True, pod="worker-child")
        assert child_claim is not None and str(child_claim.unit_id) == child_id
    else:
        child_claim = None
        child_id = await _stateless_child(db, parent_id, status="waiting_for_reply")

    await _stateless_pause(db, parent_id, commands_enabled=True)
    await _holder_stops(db, parent_claim)
    if child_claim is not None:
        await _holder_stops(db, child_claim)

    # An urgent reply to the child: an internal resume that enqueues a wake.
    assert await db.queue_stateless_job_for_resume(
        child_id,
        {"queued_feedback": "reply to the child"},
        expected_status="paused" if child_claim else "waiting_for_reply",
        completion_commands_enabled=True,
    )
    assert (await _queue_row(db, child_id))["state"] != "queued"
    # Even a unit that reached the queue some other way is refused in SQL.
    async with db.acquire() as conn:
        async with conn.transaction():
            await enqueue_worker_batch_wake(conn, job_id=child_id)
    assert await _claim(db, commands_enabled=True, pod="worker-x") is None
    child = await _row(db, child_id)
    assert child["status"] == "paused"
    assert child["context"]["queued_feedback"] == "reply to the child"

    # Resuming the parent releases the child through ordinary admission.
    token = operator_pause_lift_token(await db.get_job(parent_id))
    assert await db.queue_stateless_job_for_resume(
        parent_id,
        expected_status="paused",
        lift_operator_pause_hold=token,
        completion_commands_enabled=True,
    )
    assert await _claim(db, commands_enabled=True, pod="worker-p") is not None
    assert await _admittable(db, child_id, commands_enabled=True)


@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.asyncio
async def test_operator_pause_holds_a_job_a_system_pause_already_parked(db, lane):
    """Agent release / lease recovery won the race; the operator's pause holds."""
    if lane == "pinned":
        job_id, agent_id = await _dispatched_job(db)
        assert await db.pause_job(
            job_id, completion_commands_enabled=True, expected_agent_id=agent_id
        )
        assert await _dispatchable(db, job_id, commands_enabled=True)
    else:
        job_id, claim = await _running_stateless_job(db, commands_enabled=True)
        assert await db.pause_stateless_job(
            job_id,
            completion_commands_enabled=True,
            expected_lease_token=claim.lease_token,
        )
        await _holder_stops(db, claim)
        admitted, _ = await db.admit_stateless_worker_job(
            job_id, fair_key=None, priority=5, completion_commands_enabled=True
        )
        assert admitted

    result = await _operations(db, commands_enabled=True).pause(
        job_id, job=await db.get_job(job_id), paused_by=None
    )

    assert result == {"status": "paused", "job_id": job_id}
    assert operator_pause_lift_token(await db.get_job(job_id))
    if lane == "pinned":
        assert not await _dispatchable(db, job_id, commands_enabled=True)
    else:
        assert not await _admittable(db, job_id, commands_enabled=True)
        assert (await _queue_row(db, job_id))["state"] != "queued"
        assert await _claim(db, commands_enabled=True, pod="worker-b") is None


_PUBLIC_PAUSE = {"version": 1, "source": "public_pause", "hold_id": "h1"}


@pytest.mark.parametrize(
    ("context", "current"),
    [
        ({OPERATOR_PAUSE_HOLD_CONTEXT_KEY: _PUBLIC_PAUSE}, True),
        (
            {
                OPERATOR_PAUSE_HOLD_CONTEXT_KEY: _PUBLIC_PAUSE,
                "_worker_execution_hold": {"reason": "unknown"},
            },
            False,
        ),
        (
            {
                OPERATOR_PAUSE_HOLD_CONTEXT_KEY: {
                    **_PUBLIC_PAUSE,
                    "source": "workspace_recovery_exhausted",
                }
            },
            False,
        ),
        ({OPERATOR_PAUSE_HOLD_CONTEXT_KEY: {**_PUBLIC_PAUSE, "version": 2}}, False),
        (
            {OPERATOR_PAUSE_HOLD_CONTEXT_KEY: {**_PUBLIC_PAUSE, "version": True}},
            False,
        ),
        ({OPERATOR_PAUSE_HOLD_CONTEXT_KEY: {**_PUBLIC_PAUSE, "hold_id": ""}}, False),
        (
            {OPERATOR_PAUSE_HOLD_CONTEXT_KEY: {"version": 1, "source": "public_pause"}},
            False,
        ),
        ({OPERATOR_PAUSE_HOLD_CONTEXT_KEY: "public_pause"}, False),
        ({}, False),
        ("not a context", False),
    ],
)
def test_public_pause_hold_current_is_only_a_well_formed_public_pause(context, current):
    assert public_pause_hold_current(context) is current


@pytest.mark.asyncio
async def test_the_public_pause_writes_a_current_public_pause_hold(db):
    """The writer and the reader agree; a system pause is no such hold."""
    paused, _agent_id = await _dispatched_job(db)
    await _public_pause(db, paused, commands_enabled=True)
    assert public_pause_hold_current((await _row(db, paused))["context"])

    released, released_agent = await _dispatched_job(db)
    assert await db.pause_job(
        released, completion_commands_enabled=True, expected_agent_id=released_agent
    )
    assert not public_pause_hold_current((await _row(db, released))["context"])


# --- the text of a hold ------------------------------------------------------


REASON = "The VM of this job stopped answering."


async def _held_by_its_workspace(db: PostgresDB, lane: str, *, source: str) -> str:
    if lane == "pinned":
        job_id, _agent_id = await _dispatched_job(db)
    else:
        job_id, claim = await _running_stateless_job(db, commands_enabled=False)
    assert await db.pause_job(
        job_id, operator_hold=True, hold_source=source, reason=REASON
    )
    if lane == "stateless":
        await _holder_stops(db, claim)
    assert await _error(db, job_id) == REASON
    return job_id


async def _error(db: PostgresDB, job_id: str) -> str | None:
    return (await db.get_job(job_id))["error_message"]


async def _set_error(db: PostgresDB, job_id: str, text: str | None) -> None:
    await db.execute("UPDATE jobs SET error_message=$2 WHERE id=$1::uuid", job_id, text)


async def _lift(db: PostgresDB, job_id: str, lane: str) -> bool:
    queue = (
        db.queue_job_for_resume
        if lane == "pinned"
        else db.queue_stateless_job_for_resume
    )
    return await queue(
        job_id,
        expected_status="paused",
        lift_operator_pause_hold=operator_pause_lift_token(await db.get_job(job_id)),
    )


@pytest.mark.parametrize(
    "source",
    [
        "workspace_recovery_unavailable",
        "workspace_recovery_exhausted",
        "workspace_disk_full",
    ],
)
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.asyncio
async def test_a_resume_that_lifts_a_hold_takes_its_text_away(db, lane, source):
    job_id = await _held_by_its_workspace(db, lane, source=source)

    # A message for the held Job changes neither.
    await db.queue_job_for_resume(job_id, {"queued_feedback": "later"})
    assert await _error(db, job_id) == REASON

    assert await _lift(db, job_id, lane)

    assert await _error(db, job_id) is None


@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.asyncio
async def test_a_resume_after_a_persons_pause_keeps_another_error(db, lane):
    """That pause writes no text, so what stands there is something else."""
    job_id = await _held_by_its_workspace(db, lane, source="public_pause")
    await _set_error(db, job_id, "a provider refused")

    assert await _lift(db, job_id, lane)

    assert await _error(db, job_id) == "a provider refused"


# --- the error of the last run ------------------------------------------------


LAST_ERROR = "The harness reported an error."


async def _stopped_with_an_error(db: PostgresDB, lane: str, status: str) -> str:
    if lane == "pinned":
        job_id, _agent_id = await _dispatched_job(db)
    else:
        job_id, claim = await _running_stateless_job(db, commands_enabled=False)
        await _holder_stops(db, claim)
    await db.execute(
        "UPDATE jobs SET status=$2, assigned_agent_id=NULL, error_message=$3, "
        'error_details=\'{"type":"harness"}\'::jsonb, failed_at=now() '
        "WHERE id=$1::uuid",
        job_id,
        status,
        LAST_ERROR,
    )
    return job_id


async def _resume(db: PostgresDB, job_id: str, lane: str, expected: str) -> bool:
    queue = (
        db.queue_job_for_resume
        if lane == "pinned"
        else db.queue_stateless_job_for_resume
    )
    return await queue(job_id, expected_status=expected)


async def _listed(db: PostgresDB, job_id: str) -> dict:
    return {str(row["id"]): row for row in (await db.query_jobs()).jobs}[job_id]


LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])


@LANES
@pytest.mark.parametrize(
    "status", ["failed", "cancelled", "pending_review", "reviewing"]
)
@pytest.mark.asyncio
async def test_a_resume_takes_the_error_of_the_last_run_away(db, lane, status):
    """From then on the text of the paused Job says what it waits for now."""
    job_id = await _stopped_with_an_error(db, lane, status)
    job, listed = await db.get_job(job_id), await _listed(db, job_id)
    assert listed["error_message"] == LAST_ERROR

    assert await _resume(db, job_id, lane, status)

    now = {"status": "paused", "error_message": None}
    assert await _listed(db, job_id) == {**listed, **now}
    after = await db.get_job(job_id)
    # When it failed first stays, as it does when an agent takes the Job.
    written = {"context", "updated_at"}
    assert {k: v for k, v in after.items() if k not in written} == {
        k: v
        for k, v in {**job, **now, "error_details": None}.items()
        if k not in written
    }


@LANES
@pytest.mark.parametrize("status", ["failed", "cancelled"])
@pytest.mark.asyncio
async def test_a_resume_that_did_not_happen_keeps_the_error(db, lane, status):
    job_id = await _stopped_with_an_error(db, lane, status)
    before = await db.get_job(job_id)

    # Somebody else changed the Job first.
    assert not await _resume(db, job_id, lane, "pending_review")
    assert await db.get_job(job_id) == before

    with pytest.raises(ConnectionError):
        async with db.acquire() as conn, conn.transaction():
            row = await db._queue_job_for_resume_on_conn(
                conn, before["id"], None, void_completion_decision=True
            )
            assert row is not None
            raise ConnectionError
    assert await db.get_job(job_id) == before


@LANES
@pytest.mark.parametrize("status", ["created", "paused"])
@pytest.mark.parametrize("text", [VM_IS_REPLACED, VM_DISK_IS_UNPROVEN])
@pytest.mark.asyncio
async def test_what_a_waiting_job_says_stays_when_it_is_queued_again(
    db, lane, status, text
):
    """A message or an Assign queues it again, and it still waits for that."""
    job_id = await _stopped_with_an_error(db, lane, status)
    await _set_error(db, job_id, text)

    assert await _resume(db, job_id, lane, status)

    assert await _error(db, job_id) == text


async def _cancel(db: PostgresDB, job_id: str, by: str) -> bool:
    if by == "linearize_pinned_cancel":
        return await db.linearize_pinned_cancel(job_id, expected_status="paused")
    if by == "cancel_stateless_job":
        return (await db.cancel_stateless_job(job_id))[0]
    return await db.cancel_job(job_id)


CANCELS = pytest.mark.parametrize(
    "by, lane",
    [
        ("linearize_pinned_cancel", "pinned"),
        ("cancel_stateless_job", "stateless"),
        ("cancel_job", "pinned"),
    ],
)


@CANCELS
@pytest.mark.asyncio
async def test_a_cancel_takes_the_text_of_a_hold_away(db, by, lane):
    job_id = await _held_by_its_workspace(db, lane, source="workspace_disk_full")

    assert await _cancel(db, job_id, by)

    assert await _error(db, job_id) is None


@CANCELS
@pytest.mark.parametrize(
    "text",
    [
        VM_IS_REPLACED,
        VM_WITHOUT_DISK_IS_REPLACED,
        VM_IS_ASKED_AGAIN,
        VM_CANNOT_BE_REPLACED,
        VM_CANNOT_BE_ASKED,
        VM_IS_BEING_DELETED,
    ],
)
@pytest.mark.asyncio
async def test_a_cancel_takes_away_what_is_said_while_a_vm_is_replaced(
    db, by, lane, text
):
    job_id = await _held_by_its_workspace(db, lane, source="public_pause")
    await _set_error(db, job_id, text)

    assert await _cancel(db, job_id, by)

    assert await _error(db, job_id) is None


@CANCELS
@pytest.mark.asyncio
async def test_a_cancel_takes_the_text_of_a_lost_worker_away(db, by, lane):
    """A person had paused the Job, so the hold is theirs, and the text is not."""
    job_id = await _held_by_its_workspace(db, lane, source="public_pause")
    await _set_error(db, job_id, WORKER_EXECUTION_HOLD_MESSAGE)
    await db.execute(
        "UPDATE jobs SET context=context || "
        "jsonb_build_object('_worker_execution_hold','{}'::jsonb) WHERE id=$1::uuid",
        job_id,
    )

    assert await _cancel(db, job_id, by)

    assert await _error(db, job_id) is None


@CANCELS
@pytest.mark.asyncio
async def test_a_cancel_keeps_another_error(db, by, lane):
    job_id = await _held_by_its_workspace(db, lane, source="public_pause")
    await _set_error(db, job_id, "a provider refused")

    assert await _cancel(db, job_id, by)

    assert await _error(db, job_id) == "a provider refused"
