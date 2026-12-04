"""The seams' start rows on real PostgreSQL (run record WP4).

Against ``schema_current.sql``: the stateless writer records one row per
batch claim and per session turn, keyed by the lease token, with the model
routes read from the real catalog and endpoint tables; a pinned start and its
resume are two rows of one job, keyed by the claim's dispatch authority;
nothing seeded as a secret reaches a stored row; and a row the database
refuses never fails a dispatch that the agent accepted, which leaves the job
``processing``.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import pytest

from orchestrator.database.repositories.run_record_starts import (
    RunRecordStartsRepository,
)
from orchestrator.services import run_record_capture as capture
from orchestrator.services import run_record_starts as starts
from orchestrator.services.job_control_delivery import (
    JobDeliveryDependencies,
    dispatch_job_to_agent,
)
from orchestrator.services.job_mutation_target import PinnedJobMutationTarget
from orchestrator.schemas.job_runtime import JobStartRequest
from shared import run_record_executor_identity as wire
from shared.pinned_session_identity import PinnedJobRecipient
from tests.test_run_record_start_capture import (
    MODEL_KEY,
    RECORD_SECRETS,
    _attestation,
    _observation,
    _snapshot_facts,
)
from tests.test_run_record_starts_real_postgres import (  # noqa: F401
    _job,
    _schema_applied,
    _thread,
    db,
    pg_dsn,
)


async def _catalog(db) -> tuple[UUID, UUID]:
    """A catalog row for ``deepseek-v4`` anchored to an endpoint row."""
    endpoint_id, model_row = uuid4(), uuid4()
    await db.execute(
        "INSERT INTO llm_endpoints (id, label, base_url, api_key) "
        "VALUES ($1, $2, 'http://router:8080/v1', 'enc:secret')",
        endpoint_id,
        f"router-{endpoint_id}",
    )
    await db.execute(
        "INSERT INTO models (id, provider_kind, provider_ref, model_id, "
        "display_label, capabilities, family) "
        "VALUES ($1, 'endpoint', $2, 'deepseek-v4', 'DeepSeek', "
        "ARRAY['chat'], 'deepseek') ON CONFLICT (model_id) DO NOTHING",
        model_row,
        str(endpoint_id),
    )
    row = await db.fetchrow(
        "SELECT id, provider_ref FROM models WHERE model_id = 'deepseek-v4'"
    )
    return row["id"], UUID(row["provider_ref"])


def _identity():
    return capture.parse_executor_identity(
        wire.encode_executor_identity(
            {
                "build_sha": "abc1234",
                "image": "ghcr.io/srw/agent:sha-abc1234",
                "product_provenance": {"provenance_status": "unavailable"},
            }
        )
    )


async def _batch(db, job_id, lease_token):
    return await capture.record_stateless_batch_start(
        db,
        job={"id": str(job_id), "context": {}},
        lease_token=lease_token,
        pod_name="executor-0",
        pod_uid="55555555-5555-4555-8555-555555555555",
        identity=_identity(),
        executor_images=(
            _observation("stateless_executor", "agent", "sha256:" + "a" * 64),
        ),
        workspace_attestation=_attestation(),
        workspace_backend="sandbox",
        facts=_snapshot_facts(),
    )


@pytest.mark.asyncio
async def test_the_stateless_writer_records_one_row_per_batch_claim(db):
    job_id = await _job(db)
    model_row, endpoint_id = await _catalog(db)

    assert await _batch(db, job_id, 7)
    assert not await _batch(db, job_id, 7)  # the same claim again
    assert await _batch(db, job_id, 8)  # the next batch

    rows = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert [row["start_key"] for row in rows] == [
        starts.start_key("7"),
        starts.start_key("8"),
    ]
    first = rows[0]
    assert (first["lane"], first["start_kind"]) == ("stateless", "batch")
    assert first["agent"]["reported_by"] == "claim_request"
    assert first["agent"]["build_sha"] == "abc1234"
    assert first["images"][0]["role"] == "stateless_executor"
    assert first["workspace"]["pod_uid"] == "pod-uid-1"
    assert first["delivery_path"] == "snapshot"
    route = first["model_routes"][0]
    assert (route["slot"], route["model"]) == ("llm", "deepseek-v4")
    assert route["model_row_id"] == str(model_row)
    assert route["endpoint_id"] == str(endpoint_id)
    assert route["model_updated_at"] and route["endpoint_updated_at"]
    assert first["capture_errors"] == []
    assert starts.counters() == {}


@pytest.mark.asyncio
async def test_the_stateless_writer_records_one_row_per_session_turn(db):
    thread_id = await _thread(db)

    async def observe():
        return (_observation("stateless_executor", "agent", "sha256:" + "b" * 64),)

    for lease_token in (3, 3, 4):
        await capture.record_stateless_session_turn(
            db,
            thread_id=str(thread_id),
            lease_token=lease_token,
            pod_name="executor-1",
            pod_uid="55555555-5555-4555-8555-555555555555",
            identity=None,
            observe_executor=observe,
            attach={
                "workspace_generation": "wg",
                "workspace_runtime_incarnation": "wr",
            },
            workspace_backend="sandbox",
            facts=_snapshot_facts(),
        )

    rows = await RunRecordStartsRepository(db.acquire).list_thread_starts(thread_id)
    assert [(row["lane"], row["start_kind"]) for row in rows] == [
        ("session_stateless", "turn"),
        ("session_stateless", "turn"),
    ]
    assert rows[0]["agent"]["reported_by"] == "none"
    assert rows[0]["images"][0]["digest"] == "sha256:" + "b" * 64


async def _claimed(db, job_id, agent_id, generation):
    await db.execute(
        "UPDATE jobs SET status='created', assigned_agent_id=NULL, "
        "execution_lane='pinned' WHERE id=$1",
        job_id,
    )
    await db.execute(
        "UPDATE agents SET status='ready', current_job_id=NULL WHERE id=$1",
        agent_id,
    )
    assert await db.claim_job_for_agent(str(job_id), str(agent_id))


async def _pinned_job(db):
    job_id = await _job(db)
    agent_id, generation = uuid4(), uuid4()
    await db.execute(
        "INSERT INTO agents (id, config_name, hostname, status, pod_uid, image, metadata) "
        "VALUES ($1, 'worker_base', 'agent-pod-a', 'ready', $2, $3, $4::jsonb)",
        agent_id,
        str(uuid4()),
        "ghcr.io/srw/agent:sha-1234567",
        json.dumps(
            {"dispatch_process_generation": str(generation), "build_sha": "1234567"}
        ),
    )
    await _claimed(db, job_id, agent_id, generation)
    return job_id, agent_id, generation


def _pinned_target(job_id, agent_id, generation):
    return PinnedJobMutationTarget(
        agent={
            "id": str(agent_id),
            "hostname": "agent-pod-a",
            "pod_ip": "10.0.0.2",
            "pod_port": 8001,
            "metadata": {
                "build_sha": "1234567",
                "dispatch_process_generation": str(generation),
            },
        },
        recipient=PinnedJobRecipient(
            expected_agent_id=str(agent_id),
            expected_pod_uid=None,
            expected_process_generation=str(generation),
            expected_job_id=str(job_id),
        ),
    )


@pytest.mark.asyncio
async def test_a_pinned_start_and_its_resume_are_two_rows_of_one_job(db):
    job_id, agent_id, generation = await _pinned_job(db)
    target = _pinned_target(job_id, agent_id, generation)
    first_marker = await db.fetchval(
        "SELECT context->'_workspace_dispatch_authority' FROM jobs WHERE id=$1",
        job_id,
    )

    async def record(kind):
        return await capture.record_pinned_job_start(
            db,
            job={"id": str(job_id), "context": {}},
            start_kind=kind,
            target=target,
            facts=_snapshot_facts(),
            ownership_confirmed=True,
            workspace_backend="sandbox",
            workspace_authority=SimpleNamespace(attestation=_attestation()),
            workspace_provisioner="k8s",
        )

    assert await record("start")
    assert not await record("start")  # an exact retry of the same claim
    await _claimed(db, job_id, agent_id, generation)  # paused, claimed again
    assert await record("resume")

    rows = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert [row["start_kind"] for row in rows] == ["start", "resume"]
    assert rows[0]["start_key"] == starts.start_key(json.loads(first_marker))
    assert rows[0]["start_key"] != rows[1]["start_key"]
    agent = rows[1]["agent"]
    assert agent["image"] == "ghcr.io/srw/agent:sha-1234567"
    assert agent["build_sha"] == "1234567"
    assert agent["ownership_confirmed"] is True


@pytest.mark.asyncio
async def test_no_seeded_secret_is_stored_in_a_start_row(db):
    job_id = await _job(db)
    await _catalog(db)
    facts = _snapshot_facts()
    for entry in facts.connector_payload or []:
        entry.setdefault("credentials", {})["lease_token"] = "lease-token-in-entry"
    assert await capture.record_stateless_batch_start(
        db,
        job={"id": str(job_id), "context": {}},
        lease_token=9,
        pod_name="executor-0",
        pod_uid="55555555-5555-4555-8555-555555555555",
        identity=_identity(),
        executor_images=(),
        workspace_attestation=_attestation(),
        workspace_backend="sandbox",
        facts=facts,
    )
    stored = await db.fetchval(
        "SELECT row_to_json(r)::text FROM run_record_starts r WHERE job_id=$1", job_id
    )
    for secret in (*RECORD_SECRETS, "lease-token-in-entry", "enc:secret"):
        assert secret not in stored, secret
    assert MODEL_KEY not in stored
    assert "models.example:8443" in stored


def _accepting_delivery(db, job, target, *, record_facts=None):
    client = SimpleNamespace(
        post=AsyncMock(return_value=SimpleNamespace(status_code=202))
    )

    class _Client:
        async def __aenter__(self):
            return client

        async def __aexit__(self, *_args):
            return False

    async def build(_job, *, persist_dispatch_state, run_record):
        return JobStartRequest(job_id=str(job["id"]), description="real dispatch")

    values = {
        field: MagicMock() for field in JobDeliveryDependencies.__dataclass_fields__
    }
    values.update(
        store=db,
        logger=logging.getLogger(__name__),
        completion_commands_enabled=lambda: True,
        pause_pending_job_ids=set(),
        prepare_job_workspace_runtime=AsyncMock(
            side_effect=lambda job: ("proceed", job, None)
        ),
        attest_pinned_k8s_job_workspace=AsyncMock(side_effect=lambda job: (job, None)),
        build_job_start_request=build,
        pinned_k8s_job_workspace_authority_is_current=AsyncMock(return_value=True),
        prepare_pinned_job_mutation_target=AsyncMock(return_value=target),
        redispatch_livelock_trip=lambda _job: None,
        bind_log_context=lambda **_kwargs: None,
        reset_log_context=lambda _token: None,
        http_client_factory=lambda **_kwargs: _Client(),
    )
    return JobDeliveryDependencies(**values)


@pytest.mark.asyncio
async def test_a_refused_row_never_fails_an_accepted_dispatch(db, monkeypatch):
    job_id, agent_id, generation = await _pinned_job(db)
    job = {"id": str(job_id), "execution_lane": "pinned", "runtime_kind": "srw"}
    target = _pinned_target(job_id, agent_id, generation)

    async def refuse(self, values):
        raise RuntimeError("the database refused the row")

    monkeypatch.setattr(RunRecordStartsRepository, "insert", refuse)

    assert await dispatch_job_to_agent(
        job,
        {"id": str(agent_id), "pod_ip": "10.0.0.2"},
        dependencies=_accepting_delivery(db, job, target),
    )

    row = await db.fetchrow(
        "SELECT status, assigned_agent_id FROM jobs WHERE id=$1", job_id
    )
    assert row["status"] == "processing"
    assert str(row["assigned_agent_id"]) == str(agent_id)
    assert starts.counters() == {starts.WRITE_FAILED: 1}
    assert (
        await db.fetchval(
            "SELECT count(*) FROM run_record_starts WHERE job_id=$1", job_id
        )
        == 0
    )


@pytest.mark.asyncio
async def test_an_accepted_dispatch_writes_its_row_after_the_confirm(db):
    job_id, agent_id, generation = await _pinned_job(db)
    job = {"id": str(job_id), "execution_lane": "pinned", "runtime_kind": "srw"}
    target = _pinned_target(job_id, agent_id, generation)

    assert await dispatch_job_to_agent(
        job,
        {"id": str(agent_id), "pod_ip": "10.0.0.2"},
        dependencies=_accepting_delivery(db, job, target),
    )

    rows = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert [(row["lane"], row["start_kind"]) for row in rows] == [("pinned", "start")]
    row = rows[0]
    marker = await db.fetchval(
        "SELECT context->'_workspace_dispatch_authority' FROM jobs WHERE id=$1",
        job_id,
    )
    assert row["start_key"] == starts.start_key(json.loads(marker))
    assert row["agent"]["ownership_confirmed"] is True
    assert row["agent"]["image"] == "ghcr.io/srw/agent:sha-1234567"
    assert await db.fetchval("SELECT status FROM jobs WHERE id=$1", job_id) == (
        "processing"
    )
