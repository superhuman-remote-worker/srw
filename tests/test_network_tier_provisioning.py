"""A workspace is created on its job's or session's network, or not at all.

The Pod label ``srw.io/network-tier`` selects the NetworkPolicy that holds a
workspace to its network. It is never guessed: a database error, broken chart
values, a missing row or a tier the installation renders no policy for raise
``WorkspaceNetworkUnavailable``; nothing is created, attestation refuses, and
each caller retries on its own path. A VM is never created on, and work is
never moved onto a VM with, a network without internet.
"""

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services.container_provisioner import (
    ContainerProvisioner,
    WorkspaceRuntimeAuthorityError,
)
from orchestrator.services.workspace_lifecycle import (
    WorkspaceNetworkUnavailable,
    WorkspaceOwner,
    run_session_workspace_creation,
)
from shared.network_tiers import (
    NetworkTierRefused,
    decide_network_tier,
    network_settings,
)
from tests import test_container_provisioner as provisioner_tests
from tests import test_manifest_native_full_schema as full_schema

postgres_url = full_schema.postgres_url
database = full_schema.database

JOB = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
THREE_TIERS = json.dumps(
    {
        "no-internet": {"public": False},
        "internet-only": {"public": True},
        "home-allowed": {"public": True},
    }
)


@pytest.fixture(autouse=True)
def chart(monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE_TIERS)
    monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)


def _vm_refusal(tier: str) -> str:
    """Admission's own text for a VM workspace on ``tier``."""
    with pytest.raises(NetworkTierRefused) as refused:
        decide_network_tier(
            work="job",
            settings=network_settings(),
            has_project=False,
            project_tier=None,
            requested=tier,
            workspace_backend="vm",
        )
    assert refused.value.reason == "vm"
    return str(refused.value)


# The PVC tests' Pod-capturing provisioner (not imported by name: pytest would
# collect its class here too).
_CREATE = provisioner_tests.TestCreateWorkspacePvc


def _container_provisioner(**network) -> ContainerProvisioner:
    provisioner = _CREATE._provisioner(pvc_enabled=False)
    provisioner._db.get_workspace_network_tier = AsyncMock(**network)
    provisioner._core_api = MagicMock()
    return provisioner


# =============================================================================
# Creation: no Pod, and the typed error for the caller's retry
# =============================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "network",
    [
        {"side_effect": RuntimeError("connection lost")},
        {"return_value": None},
    ],
    ids=["database error", "missing row"],
)
async def test_a_network_that_cant_be_read_creates_no_pod(network):
    provisioner = _container_provisioner(**network)
    with pytest.raises(WorkspaceNetworkUnavailable):
        await provisioner.create_workspace(WorkspaceOwner.job(JOB))
    provisioner._core_api.create_namespaced_pod.assert_not_called()
    provisioner._core_api.create_namespaced_persistent_volume_claim.assert_not_called()
    # Raised before the durable creation reservation: nothing to settle, and
    # the dispatcher's next pass (or the next ensure) reads the network again.
    assert provisioner._db._creation_reservation is None


@pytest.mark.asyncio
async def test_broken_chart_values_create_no_pod(monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_DEFAULT", "nowhere")
    provisioner = _container_provisioner(return_value="internet-only")
    with pytest.raises(WorkspaceNetworkUnavailable, match="WORKSPACE_NETWORK_DEFAULT"):
        await provisioner.create_workspace(WorkspaceOwner.job(JOB))
    provisioner._core_api.create_namespaced_pod.assert_not_called()


@pytest.mark.asyncio
async def test_a_tier_without_a_policy_creates_no_pod(monkeypatch):
    # An operator dropped the tier from the chart after the work was admitted:
    # a Pod with its label would match no tier policy.
    monkeypatch.setenv(
        "WORKSPACE_NETWORK_TIERS", json.dumps({"internet-only": {"public": True}})
    )
    provisioner = _container_provisioner(return_value="home-allowed")
    with pytest.raises(
        WorkspaceNetworkUnavailable,
        match="This installation has no `home-allowed` network policy.",
    ):
        await provisioner.create_workspace(WorkspaceOwner.job(JOB))
    provisioner._core_api.create_namespaced_pod.assert_not_called()


# =============================================================================
# Attestation: refuse and retry, never an uncaught error
# =============================================================================


@pytest.mark.asyncio
async def test_workspace_attestation_refuses_when_the_network_cant_be_read():
    provisioner = _container_provisioner(side_effect=RuntimeError("connection lost"))
    with pytest.raises(WorkspaceRuntimeAuthorityError, match="network"):
        await provisioner.attest_workspace_runtime(WorkspaceOwner.job(JOB))
    provisioner._core_api.read_namespaced_pod.assert_not_called()


@pytest.mark.asyncio
async def test_ide_attestation_refuses_when_the_network_cant_be_read():
    provisioner = _container_provisioner(return_value=None)
    with pytest.raises(WorkspaceRuntimeAuthorityError, match="network"):
        await provisioner.attest_ide_runtime(
            JOB, expected_runtime_incarnation=str(uuid4())
        )
    provisioner._core_api.read_namespaced_pod.assert_not_called()


# =============================================================================
# First session creation: the background tasks log, a later ensure retries
# =============================================================================


@pytest.mark.asyncio
async def test_the_session_admission_task_logs_instead_of_raising(caplog):
    from orchestrator.services import thread_admission

    create = AsyncMock(side_effect=WorkspaceNetworkUnavailable("connection lost"))
    dependencies = SimpleNamespace(
        container_provisioner=SimpleNamespace(create_pinned_thread_workspace=create)
    )
    with caplog.at_level(logging.ERROR, logger=thread_admission.logger.name):
        await thread_admission._provision_thread_workspace_container(
            "thread-1", dependencies=dependencies
        )
    create.assert_awaited_once_with("thread-1")
    assert "not created: connection lost" in caplog.text


@pytest.mark.asyncio
async def test_the_agent_session_task_logs_instead_of_raising(caplog):
    """``agent_create_thread`` runs its creation through this wrapper."""

    async def create():
        raise WorkspaceNetworkUnavailable("connection lost")

    with caplog.at_level(logging.ERROR):
        await run_session_workspace_creation(create())
    assert "Session workspace not created: connection lost" in caplog.text


# =============================================================================
# VM: no fallback, and never a network without internet
# =============================================================================


def _http_vm_provisioner(**network):
    from orchestrator.services.vm_provisioner import VMProvisioner

    with patch.dict("os.environ", {"VM_MODE": "off"}):
        provisioner = VMProvisioner()
    provisioner._db = MagicMock()
    provisioner._db.get_workspace_network_tier = AsyncMock(**network)
    provisioner._set_vm_context = AsyncMock()
    provisioner._http_client = MagicMock()
    provisioner._http_client.post = AsyncMock()
    return provisioner


async def _create_http(provisioner):
    return await provisioner._create_http(
        job_id="job-vm",
        agent_config="worker_base",
        vm_image=None,
        cpu_cores=4,
        memory="8Gi",
        description="",
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("network", "message"),
    [
        ({"side_effect": RuntimeError("connection lost")}, "connection lost"),
        ({"return_value": None}, "no such job"),
        ({"return_value": "no-internet"}, "VM workspace can't run"),
    ],
    ids=["database error", "missing row", "no internet"],
)
async def test_a_vm_is_never_created_on_a_guessed_or_offline_network(network, message):
    provisioner = _http_vm_provisioner(**network)
    with pytest.raises(WorkspaceNetworkUnavailable, match=message):
        await _create_http(provisioner)
    provisioner._http_client.post.assert_not_awaited()
    provisioner._set_vm_context.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_vm_is_created_on_its_jobs_network():
    provisioner = _http_vm_provisioner(return_value="home-allowed")
    response = MagicMock()
    response.json.return_value = {"status": "created", "vm_name": "agent-vm-j"}
    provisioner._http_client.post.return_value = response
    await _create_http(provisioner)
    payload = provisioner._http_client.post.await_args.kwargs["json"]
    assert payload["network_tier"] == "home-allowed"


@pytest.mark.asyncio
async def test_the_vm_refusal_is_admissions_text():
    provisioner = _http_vm_provisioner(return_value="no-internet")
    with pytest.raises(WorkspaceNetworkUnavailable) as refused:
        await provisioner._resolve_network_tier("job-vm", "job")
    assert str(refused.value) == _vm_refusal("no-internet")


# =============================================================================
# Moving work onto a VM is refused for a network without internet
# =============================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize("role", ["worker", "session"])
async def test_an_upgrade_to_a_vm_is_refused_on_a_network_without_internet(role):
    from orchestrator.services.workspace_defaults_resolution import upgrade_record

    db = SimpleNamespace(
        get_workspace_network_tier=AsyncMock(return_value="no-internet")
    )
    with pytest.raises(HTTPException) as refused:
        await upgrade_record(
            db,
            None,
            role=role,
            project_id=None,
            current_backend="sandbox",
            requested_backend="vm",
            work_id=JOB,
        )
    assert refused.value.status_code == 422
    assert refused.value.detail == _vm_refusal("no-internet")
    db.get_workspace_network_tier.assert_awaited_once_with(
        JOB, "job" if role == "worker" else "thread"
    )


@pytest.mark.asyncio
async def test_an_upgrade_to_a_container_or_on_an_online_network_is_not():
    from orchestrator.services.workspace_defaults_resolution import upgrade_record

    offline = SimpleNamespace(
        get_workspace_network_tier=AsyncMock(return_value="no-internet")
    )
    mode, _ = await upgrade_record(
        offline,
        None,
        role="session",
        project_id=None,
        current_backend="virtual",
        requested_backend="sandbox",
        work_id=JOB,
    )
    assert mode == "container"
    offline.get_workspace_network_tier.assert_not_awaited()
    online = SimpleNamespace(
        get_workspace_network_tier=AsyncMock(return_value="internet-only")
    )
    mode, _ = await upgrade_record(
        online,
        None,
        role="worker",
        project_id=None,
        current_backend="sandbox",
        requested_backend="vm",
        work_id=JOB,
    )
    assert mode == "vm"


@pytest.mark.asyncio
async def test_an_offline_jobs_vm_upgrade_writes_nothing(tmp_path):
    from tests import test_job_control_operations as controls

    store = MagicMock()
    store.get_job = AsyncMock(return_value={**controls._frozen_job(), "user_id": None})
    store.get_workspace_network_tier = AsyncMock(return_value="no-internet")
    store.acquire = MagicMock(side_effect=AssertionError("nothing is written"))
    operations = controls._operations(
        tmp_path, store=store, completion_control=controls._completion_control()
    )
    operations.dependencies.vm_provisioner.is_available = True
    with pytest.raises(HTTPException) as refused:
        await operations.upgrade_job_to_vm_internal(controls.JOB_ID)
    assert refused.value.status_code == 422
    assert refused.value.detail == _vm_refusal("no-internet")
    operations.dependencies.trigger_dispatch.assert_not_called()


@pytest.mark.asyncio
async def test_an_offline_session_is_offered_no_vm_and_its_upgrade_is_refused():
    from orchestrator.services import thread_config_update as tcu
    from tests import test_b06_lane_b_thread_config_update as sessions

    deps = sessions._deps(
        store={"get_workspace_network_tier": AsyncMock(return_value="no-internet")}
    )
    offered = await tcu.agent_thread_upgrade_availability(
        MagicMock(), sessions.THREAD, dependencies=deps
    )
    assert offered["vm"] == {"available": False, "reason": _vm_refusal("no-internet")}
    with pytest.raises(HTTPException) as refused:
        await tcu.agent_upgrade_thread_to_vm(
            MagicMock(), sessions.THREAD, dependencies=deps
        )
    assert refused.value.status_code == 422
    deps.store.merge_thread_vm_context.assert_not_awaited()
    deps.vm_provisioner.create_thread_vm.assert_not_awaited()


# =============================================================================
# The label is the job's own network, not its project's
# =============================================================================


@pytest.mark.asyncio
async def test_the_pod_label_is_the_jobs_own_network(database):
    project = await database.fetchval(
        "INSERT INTO projects (name, network_tier) VALUES ('online', 'home-allowed') "
        "RETURNING id"
    )
    job = await database.fetchval(
        "INSERT INTO jobs (description, project_id, network_tier) "
        "VALUES ('offline work in an online project', $1, 'no-internet') "
        "RETURNING id",
        project,
    )
    provisioner = _CREATE._provisioner(pvc_enabled=False)
    assert isinstance(provisioner._db, provisioner_tests._PinnedSessionContainerDB)
    # The resolution is the real one, on the real rows.
    provisioner._db.get_workspace_network_tier = database.get_workspace_network_tier
    pod_body: dict = {}
    provisioner._core_api = _CREATE._capture_core(pod_body)
    with patch.object(provisioner, "_wait_for_ready", new_callable=AsyncMock) as ready:
        ready.return_value = "10.42.0.100"
        assert await provisioner.create_workspace(WorkspaceOwner.job(str(job)))
    assert pod_body["metadata"]["labels"]["srw.io/network-tier"] == "no-internet"
