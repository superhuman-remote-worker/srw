"""VM physical identity survives delivery, polling, and persistent SSH setup."""

from agent.api import session_attach
from agent.api import session_workspace
import asyncio
import logging
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from agent.api.session_identity import pinned_status_identity_advertised
import pytest_asyncio
from fastapi import HTTPException

from agent.api import persistent_app, persistent_session
from orchestrator.services import thread_workspace_delivery as delivery
from orchestrator.services.session_runtime_admission import thread_runtime_is_preparable
from orchestrator.services.vm_provisioner import VMProvisioner
from orchestrator.services.workspace_tier_policy import thread_workspace_backend
from shared.runtime.core.backends.remote import RemoteBackend
from shared.runtime.core.workspace_backend import WorkspaceUnavailableError
from shared.vm_creation_issuance import canonical_configuration_digest
from shared.vm_creation_retry import canonical_request_digest
from tests.test_persistent_session import _make_config
from tests.test_vm_resource_configuration import whole_launcher_configuration

THREAD = "11111111-1111-4111-8111-111111111111"
AGENT = "22222222-2222-4222-8222-222222222222"
RUNTIME = "33333333-3333-4333-8333-333333333333"
ATTACH = "44444444-4444-4444-8444-444444444444"
GENERATION = "55555555-5555-4555-8555-555555555555"
LAUNCHER = "66666666-6666-4666-8666-666666666666"
SUCCESSOR = "77777777-7777-4777-8777-777777777777"
FINGERPRINT = "SHA256:" + "A" * 43


@pytest.fixture
def vm_delivery(monkeypatch):
    monkeypatch.setenv("VM_MODE", "same-cluster")
    vm = {
        "status": "ready",
        "provision_generation": GENERATION,
        "identity_authenticated": True,
        "identity_provision_generation": GENERATION,
        "vm_uid": "vm-uid",
        "vmi_uid": "88888888-8888-4888-8888-888888888888",
        "rootdisk_pvc_uid": "99999999-9999-4999-8999-999999999999",
        "active_pod_uid": LAUNCHER,
        "ssh_registration_id": "registration-1",
        "ssh_ready_source": "provisioner_probe",
        "ssh_host_key_fingerprint": FINGERPRINT,
        "ssh_host": "10.42.1.23",
        "ssh_port": 22,
    }
    thread = {
        "id": THREAD,
        "status": "created",
        "execution_lane": "pinned",
        "agent_id": AGENT,
        "runtime_generation": RUNTIME,
        "runtime_attach_token": ATTACH,
        "runtime_retirement_token": None,
        "metadata": {"vm": vm, "config_override": {"workspace": {"backend": "vm"}}},
    }
    store = SimpleNamespace(
        get_thread=AsyncMock(side_effect=lambda _id: deepcopy(thread)),
        pinned_thread_agent_is_reciprocal=AsyncMock(return_value=True),
        list_thread_mounts=AsyncMock(return_value=[]),
        managed_repository_authorities_are_current=AsyncMock(return_value=True),
        get_workspace_network_tier=AsyncMock(return_value="internet-only"),
    )
    observed = {
        "_identity_authenticated": True,
        "ready": True,
        "provision_generation": GENERATION,
        "vm_uid": "vm-uid",
        "active_pod_uid": LAUNCHER,
        "pod_ip": "10.42.1.23",
        "vmi_uid": vm["vmi_uid"],
        "rootdisk_pvc_uid": vm["rootdisk_pvc_uid"],
    }
    provisioner = VMProvisioner()
    provisioner._db = store
    provisioner._controller_url = "http://vm-controller:8080"
    provisioner._http_client = MagicMock()
    provisioner._lifecycle_hmac_secret = b"test-only-attestation-secret-32bytes"
    provisioner._query_http = AsyncMock(side_effect=lambda *a, **kw: deepcopy(observed))
    deps = delivery.ThreadWorkspaceDeliveryDependencies(
        store=store,
        vm_provisioner=provisioner,
        cloud_router=SimpleNamespace(active=SimpleNamespace(is_initialized=False)),
        gitea_client=SimpleNamespace(),
        container_provisioner=None,
        GrantDenied=RuntimeError,
        LiteWorkspaceConfigError=ValueError,
        backend_from_override=lambda co: co["workspace"]["backend"],
        build_agent_cloud_mount=AsyncMock(return_value=None),
        build_agent_cloud_sync=lambda *a, **kw: None,
        build_protected_cloud_mount=lambda *a, **kw: None,
        cloud_workspace_driver=lambda: "sync",
        grant_violations_detail=lambda values: values,
        inject_lite_workspace_config=lambda co, **kw: co,
        inject_thread_dispatch_credentials=AsyncMock(side_effect=lambda co, **kw: co),
        protected_cloud_delivery_state=AsyncMock(return_value=("ready", None)),
        protected_workspace_wait_payload=lambda **kw: kw,
        require_pinned_status_identity=lambda: True,
        resolve_session_config=AsyncMock(return_value=None),
        resolve_thread_datasources=AsyncMock(return_value=[]),
        resolve_thread_repositories=AsyncMock(return_value=[]),
        revalidate_thread_project_ids=AsyncMock(return_value=[]),
        ro_mount_matches_protected_selection=lambda *a, **kw: True,
        schedule_stateless_workspace_ensure=lambda *a, **kw: None,
        thread_accepts_runtime=thread_runtime_is_preparable,
        thread_project_ids=AsyncMock(return_value=[]),
        thread_workspace_backend=thread_workspace_backend,
        virtual_workspace_rclone_spec=lambda: None,
        vm_workspaces_on_pod_network=lambda: True,
    )
    return SimpleNamespace(
        thread=thread,
        vm=vm,
        observed=observed,
        store=store,
        provisioner=provisioner,
        dependencies=deps,
    )


async def _deliver(fixture):
    return await delivery.agent_get_thread_workspace_locked(
        THREAD,
        presented_agent_id=AGENT,
        presented_runtime_generation=RUNTIME,
        presented_attach_token=ATTACH,
        dependencies=fixture.dependencies,
    )


async def _normalize(payload):
    return await session_workspace.poll_workspace_ready(
        SimpleNamespace(get_thread_workspace=AsyncMock(return_value=payload)),
        THREAD,
        timeout=1,
        require_vm=True,
        session_runtime_generation=None,
    )


@pytest.mark.asyncio
async def test_attested_vm_delivery_reaches_real_remote_backend(
    vm_delivery, monkeypatch
):
    """Dropping any physical field must break SSH setup for the server contract."""
    payload = await _deliver(vm_delivery)
    normalized = await _normalize(payload)
    monkeypatch.setattr(
        persistent_app._session_identity, "_session_generation", RUNTIME
    )
    monkeypatch.setattr(persistent_app._session_identity, "_runtime_contract", True)
    assert (
        persistent_app._session_identity.adopt_workspace_payload(
            normalized, protected_required=False
        )
        == RUNTIME
    )
    assert pinned_status_identity_advertised(normalized)
    session = persistent_session.PersistentSession(
        thread_id=THREAD,
        config=_make_config(ws_backend="vm"),
        pinned_runtime_identity_required=True,
    )
    # Keep construction/validation and identity consumers real; replace only
    # remote I/O and filesystem materialization after the SSH boundary.
    monkeypatch.setattr(RemoteBackend, "connect", lambda self: None)
    monkeypatch.setattr(RemoteBackend, "exists", lambda self, path: False)
    monkeypatch.setattr(RemoteBackend, "list_dir", lambda self, path: [])
    monkeypatch.setattr(persistent_session, "WorkspaceManager", MagicMock())
    await session._setup_workspace(workspace_override=normalized)

    remote = session._workspace_backend_for_cleanup
    assert isinstance(remote, RemoteBackend)
    assert remote.managed_repository_runtime_authority == (GENERATION, LAUNCHER)
    assert remote._expected_host_key_fingerprint == FINGERPRINT
    assert remote.host == "10.42.1.23"
    assert remote._port == 22
    assert remote._workspace_tier == "vm"
    # A controller-authenticated same-cluster VM gets the file Canvas; the
    # live-app proxy has no VM path, and the browser follows its own flag.
    assert remote.supports_canvas_presentation
    assert not remote.supports_canvas_live_apps
    assert not remote.supports_canvas_shared_browser
    assert session.workspace_generation == GENERATION
    assert session.workspace_runtime_incarnation == LAUNCHER


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("browser_flag", "expected"),
    [("true", (True, False, True)), (None, (True, False, False))],
)
async def test_vm_canvas_capabilities_reach_the_agent_backend(
    vm_delivery, monkeypatch, browser_flag, expected
):
    # A tailnet VM (VM_MODE=external) is covered at the gate itself in
    # tests/test_canvas_vm_workspace.py: its delivery needs the NATS bridge.
    monkeypatch.setenv("CANVAS_LIVE_PREVIEW_ENABLED", "true")
    if browser_flag is None:
        monkeypatch.delenv("CANVAS_SHARED_BROWSER_ENABLED", raising=False)
    else:
        monkeypatch.setenv("CANVAS_SHARED_BROWSER_ENABLED", browser_flag)
    payload = await _deliver(vm_delivery)
    assert (
        payload["canvas_presentation_available"],
        payload["canvas_live_apps_available"],
        payload["canvas_shared_browser_available"],
    ) == expected

    normalized = await _normalize(payload)

    assert normalized["backend"] == "vm"
    assert (
        normalized["canvas_presentation_available"],
        normalized["canvas_live_apps_available"],
        normalized["canvas_shared_browser_available"],
    ) == expected


@pytest.mark.asyncio
async def test_canvas_vm_attestation_uses_the_real_provisioner_proof(
    vm_delivery, monkeypatch
):
    """The Canvas proof is the provisioner's own signed attestation."""
    from orchestrator.services import canvas_ssh
    from orchestrator.services import vm_provisioner as vm_provisioner_module

    monkeypatch.setattr(
        vm_provisioner_module, "vm_provisioner", vm_delivery.provisioner
    )
    target = canvas_ssh.resolve_canvas_workspace_target(
        vm_delivery.thread, canvas_ssh.canvas_workspace_generation(vm_delivery.thread)
    )

    assert target.vm_runtime == (
        GENERATION,
        "vm-uid",
        LAUNCHER,
        vm_delivery.vm["rootdisk_pvc_uid"],
    )
    assert await canvas_ssh.attest_vm_workspace_target(target) == "current"

    # The controller now sees another launcher Pod for the same VM.
    vm_delivery.observed["active_pod_uid"] = SUCCESSOR
    assert await canvas_ssh.attest_vm_workspace_target(target) == "changed"

    # The controller cannot answer: never a positive proof.
    vm_delivery.provisioner._query_http = AsyncMock(side_effect=OSError("down"))
    assert await canvas_ssh.attest_vm_workspace_target(target) == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lanes", "fanout"),
    [(set(), False), ({"stateless"}, False), ({"stateless", "pinned"}, True)],
)
async def test_vm_ready_payload_carries_the_fanout_advertisement(
    vm_delivery, lanes, fanout
):
    """parallel_subagents.md §12 (WP3c): a pinned pod that attaches itself
    learns the batch-settle capability and the operator's switch for its lane
    only from this pull. The ready payload carries both and the agent's
    normalization keeps them; the initial VM wait payload carries neither, so
    the agent reads them once the VM is ready."""
    from orchestrator.services.vm_thread_initial import initial_vm_wait_payload

    vm_delivery.dependencies = replace(
        vm_delivery.dependencies,
        session_subagent_fanout=lambda lane: lane in lanes,
    )
    payload = await _deliver(vm_delivery)
    assert payload["session_subagent_batch_settle_contract"] == 1
    assert payload["session_subagent_fanout"] is fanout

    waiting = initial_vm_wait_payload(
        {**vm_delivery.thread, "metadata": {"vm": {"status": "provisioning"}}}
    )
    assert "session_subagent_batch_settle_contract" not in waiting
    assert "session_subagent_fanout" not in waiting
    client = SimpleNamespace(
        get_thread_workspace=AsyncMock(side_effect=[waiting, payload])
    )
    normalized = await session_workspace.poll_workspace_ready(
        client,
        THREAD,
        timeout=5,
        poll_interval=0,
        require_vm=True,
        session_runtime_generation=None,
    )
    assert client.get_thread_workspace.await_count == 2
    assert normalized["session_subagent_batch_settle_contract"] == 1
    assert normalized["session_subagent_fanout"] is fanout
    assert session_attach.session_subagent_advertisement(
        None, None, (normalized,), from_workspace=True
    ) == (True, fanout)


@pytest.mark.asyncio
async def test_a_pod_that_attaches_itself_learns_the_sessions_memories(vm_delivery):
    """memory_connector.md §4.4. The pushed attach body and the claim bundle
    carry the grant; a Pod of the session's own (a VM, a protected folder) reads
    it here. Without it the session had neither its memory nor the person's
    notes."""
    grant = {"memory": True, "past_sessions": True, "picked": "write", "shared": True}
    asked = AsyncMock(return_value=grant)
    vm_delivery.dependencies = replace(
        vm_delivery.dependencies, session_memory_grant=asked
    )
    payload = await _deliver(vm_delivery)
    assert payload["personal_memory_grant"] == grant
    assert str(asked.await_args.args[0]["id"]) == THREAD
    client = SimpleNamespace(get_thread_workspace=AsyncMock(return_value=payload))
    ready = await session_workspace.poll_workspace_ready(
        client,
        THREAD,
        timeout=5,
        poll_interval=0,
        require_vm=True,
        session_runtime_generation=None,
    )
    resolve = session_attach.session_memory_grant
    assert resolve(None, (None, ready), from_workspace=True) == grant
    # What was pushed counts first, and a stateless attach never falls back.
    assert resolve({"memory": False}, (ready,), from_workspace=True) == {
        "memory": False
    }
    assert resolve(None, (ready,), from_workspace=False) is None

    asked.side_effect = RuntimeError("no database")
    assert "personal_memory_grant" not in await _deliver(vm_delivery)


def test_initial_vm_wait_payload_carries_only_typed_startup_hint():
    from orchestrator.services.vm_thread_initial import initial_vm_wait_payload

    startup = {
        "contract_version": 1,
        "phase": "resource_wait",
        "request_id": "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
        "provision_generation": GENERATION,
        "runtime_generation": RUNTIME,
    }
    thread = {
        "runtime_generation": RUNTIME,
        "metadata": {"vm": {"status": "waiting_capacity"}},
    }
    payload = initial_vm_wait_payload(thread, startup_view=startup)
    assert payload["vm_startup"] == startup
    assert payload["vm_status"] == "waiting_capacity"
    assert payload["session_runtime_generation"] == RUNTIME
    assert "vm_startup" not in initial_vm_wait_payload(thread)


def _frozen_startup_source_fields():
    configuration = whole_launcher_configuration()
    request = {
        "job_id": THREAD,
        "entity_type": "thread",
        "provision_generation": GENERATION,
    }
    return {
        "controller_configuration": configuration,
        "controller_configuration_digest": canonical_configuration_digest(
            configuration
        ),
        "canonical_request": request,
        "request_digest": canonical_request_digest(request),
        "has_waiter": True,
        "controller_admission_at": None,
    }


@pytest.mark.asyncio
async def test_current_initial_vm_ready_delivery_carries_admitted_age(vm_delivery):
    request = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    vm_delivery.vm.update(
        {
            "creation_request_id": request,
            "initial_runtime": {
                "runtime_generation": RUNTIME,
                "agent_id": AGENT,
                "runtime_attach_token": ATTACH,
            },
        }
    )
    read_at = datetime(2026, 10, 1, tzinfo=timezone.utc)
    vm_delivery.store.fetchrow = AsyncMock(
        return_value={
            **_frozen_startup_source_fields(),
            "request_id": request,
            "provision_generation": GENERATION,
            "state": "succeeded",
            "reason": None,
            "boot_counted": True,
            "observed_vm_uid": "vm-uid",
            "observed_pvc_uid": vm_delivery.vm["rootdisk_pvc_uid"],
            "creation_admission_id": None,
            "waiter_state": "admitted",
            "first_reservation_at": read_at - timedelta(seconds=901),
            "issued_effects": 1,
            "read_at": read_at,
        }
    )
    payload = await _deliver(vm_delivery)
    assert payload["vm_startup"] == {
        "contract_version": 1,
        "phase": "admitted",
        "request_id": request,
        "provision_generation": GENERATION,
        "runtime_generation": RUNTIME,
        "admission_elapsed_s": 901.0,
    }
    assert payload["vm_ssh_host"] == "10.42.1.23"


@pytest.mark.asyncio
async def test_initial_ready_rechecks_physical_identity_after_startup_read(vm_delivery):
    request = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    vm_delivery.vm.update(
        {
            "creation_request_id": request,
            "initial_runtime": {
                "runtime_generation": RUNTIME,
                "agent_id": AGENT,
                "runtime_attach_token": ATTACH,
            },
        }
    )
    read_at = datetime(2026, 10, 1, tzinfo=timezone.utc)

    async def rotate_during_startup_read(*_args):
        # The immutable source is still current, but its physical runtime has
        # changed since the prior attestation and credential preparation.
        vm_delivery.vm["active_pod_uid"] = SUCCESSOR
        return {
            **_frozen_startup_source_fields(),
            "state": "succeeded",
            "reason": None,
            "boot_counted": True,
            "observed_vm_uid": "vm-uid",
            "observed_pvc_uid": vm_delivery.vm["rootdisk_pvc_uid"],
            "creation_admission_id": None,
            "waiter_state": "admitted",
            "first_reservation_at": read_at - timedelta(seconds=30),
            "issued_effects": 1,
            "read_at": read_at,
        }

    vm_delivery.store.fetchrow = AsyncMock(side_effect=rotate_during_startup_read)
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code == 409
    assert refused.value.detail == {"code": "workspace_runtime_identity_changed"}


@pytest.mark.asyncio
async def test_an_unwired_delivery_advertises_fanout_off(vm_delivery):
    """A composition that does not wire the switch fails closed."""
    payload = await _deliver(vm_delivery)
    assert payload["session_subagent_fanout"] is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    [
        "provision_generation",
        "active_pod_uid",
        "ssh_host_key_fingerprint",
        "identity_authenticated",
    ],
)
async def test_incomplete_admitted_vm_identity_is_refused(vm_delivery, field):
    vm_delivery.vm.pop(field)
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code in {409, 503}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field,value",
    [
        ("ready", False),
        ("_identity_authenticated", False),
        ("active_pod_uid", SUCCESSOR),
        ("provision_generation", SUCCESSOR),
    ],
)
async def test_unattested_or_rotated_controller_identity_is_refused(
    vm_delivery, field, value
):
    vm_delivery.observed[field] = value
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code in {409, 503}


@pytest.mark.asyncio
async def test_controller_rotation_during_payload_build_is_refused(vm_delivery):
    async def rotate(_project_ids):
        vm_delivery.observed["active_pod_uid"] = SUCCESSOR
        return []

    vm_delivery.dependencies.resolve_thread_repositories.side_effect = rotate
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code in {409, 503}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change", ["vm", "malformed_vm", "agent", "runtime", "attach", "ended", "backend"]
)
async def test_delivery_boundary_refuses_successor_authority(vm_delivery, change):
    async def rotate(_project_ids):
        if change == "vm":
            vm_delivery.vm["active_pod_uid"] = SUCCESSOR
            vm_delivery.observed["active_pod_uid"] = SUCCESSOR
        elif change == "malformed_vm":
            vm_delivery.thread["metadata"]["vm"] = "malformed"
        elif change == "agent":
            vm_delivery.thread["agent_id"] = SUCCESSOR
        elif change == "runtime":
            vm_delivery.thread["runtime_generation"] = SUCCESSOR
        elif change == "attach":
            vm_delivery.store.pinned_thread_agent_is_reciprocal.return_value = False
        elif change == "ended":
            vm_delivery.thread["status"] = "ended"
        else:
            vm_delivery.thread["metadata"]["config_override"]["workspace"][
                "backend"
            ] = "none"
        return []

    vm_delivery.dependencies.resolve_thread_repositories.side_effect = rotate
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code in {409, 503}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "field",
    [
        "workspace_generation",
        "workspace_runtime_incarnation",
        "workspace_ssh_host_key_fingerprint",
    ],
)
async def test_partial_vm_payload_cannot_start_ssh(vm_delivery, monkeypatch, field):
    payload = await _deliver(vm_delivery)
    payload.pop(field)
    normalized = await _normalize(payload)
    session = persistent_session.PersistentSession(
        thread_id=THREAD,
        config=_make_config(ws_backend="vm"),
        pinned_runtime_identity_required=True,
    )
    connect = MagicMock()
    monkeypatch.setattr(RemoteBackend, "connect", connect)
    with pytest.raises(WorkspaceUnavailableError, match="orchestrator-attested"):
        await session._setup_workspace(workspace_override=normalized)
    connect.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change", ["vm", "lane", "backend", "agent", "runtime", "ended"]
)
async def test_final_read_after_attestation_refuses_changed_authority(
    vm_delivery, change
):
    async def capture(*args, **kwargs):
        if change == "vm":
            vm_delivery.vm["active_pod_uid"] = SUCCESSOR
        elif change == "lane":
            vm_delivery.thread["execution_lane"] = "stateless"
        elif change == "backend":
            vm_delivery.thread["metadata"]["config_override"]["workspace"][
                "backend"
            ] = "none"
        elif change == "agent":
            vm_delivery.thread["agent_id"] = SUCCESSOR
        elif change == "runtime":
            vm_delivery.thread["runtime_generation"] = SUCCESSOR
        else:
            vm_delivery.thread["status"] = "ended"
        return None

    vm_delivery.dependencies = replace(
        vm_delivery.dependencies, capture_session_config=capture
    )
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code == 409


@pytest.mark.asyncio
async def test_unavailable_vm_attestor_refuses_credentials(vm_delivery):
    vm_delivery.dependencies = replace(vm_delivery.dependencies, vm_provisioner=None)
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code == 503


@pytest.mark.asyncio
async def test_snapshot_rotation_before_first_attestation_is_refused(vm_delivery):
    first = deepcopy(vm_delivery.thread)
    vm_delivery.vm["active_pod_uid"] = SUCCESSOR
    vm_delivery.observed["active_pod_uid"] = SUCCESSOR
    reads = iter([first])

    async def read(_id):
        return deepcopy(next(reads, vm_delivery.thread))

    vm_delivery.store.get_thread.side_effect = read
    with pytest.raises(HTTPException) as refused:
        await _deliver(vm_delivery)
    assert refused.value.status_code == 409


@pytest_asyncio.fixture
async def vm_attach_setup(vm_delivery, monkeypatch):
    from shared.runtime.core.loader import AgentConfig
    from tests.test_managed_repository_authority import _authority, _runtime_payload

    payload = await _deliver(vm_delivery)
    credential = _runtime_payload(_authority(repo_name="thread-11111111"))
    payload["git_remote_url"] = credential["clone_url"]
    payload["managed_repository_credentials"] = [credential]
    client = SimpleNamespace(
        get_thread_workspace=AsyncMock(return_value=payload),
        adopt_session_runtime_identity=MagicMock(return_value=True),
    )
    config = AgentConfig(agent_id="test-agent", display_name="Test agent")
    config.workspace.backend = "vm"
    config.workspace.git_versioning = False
    agent = SimpleNamespace(
        config=config,
        _llm=MagicMock(),
        _tactical_llm=None,
        _auxiliary_llm=None,
        postgres_conn=None,
        vector_conn=None,
    )
    monkeypatch.setattr(persistent_app, "_agent", agent)
    monkeypatch.setattr(persistent_app, "_orchestrator_client", client)
    monkeypatch.setattr(persistent_app, "_session", None)
    monkeypatch.setattr(persistent_app._session_identity, "_thread_id", None)
    monkeypatch.setattr(persistent_app, "_event_writer", None)
    monkeypatch.setattr(persistent_app._session_attach, "_cleanup_context", None)
    monkeypatch.setattr(
        persistent_app._session_termination, "session_side_tasks", set()
    )
    monkeypatch.setattr(persistent_app._session_identity, "_session_generation", None)
    monkeypatch.setattr(persistent_app._session_identity, "_attach_token", None)
    monkeypatch.setattr(persistent_app._session_identity, "_runtime_contract", False)
    return credential


@pytest.mark.asyncio
async def test_vm_attach_setup_materializes_repository_bundle(
    vm_attach_setup, monkeypatch, caplog
):
    """The setup wrapper consumes credentials carried inside the VM payload."""
    credential = vm_attach_setup
    private_material = credential["private_key"]
    monkeypatch.setattr(RemoteBackend, "connect", lambda self: None)
    monkeypatch.setattr(RemoteBackend, "exists", lambda self, path: False)
    monkeypatch.setattr(RemoteBackend, "list_dir", lambda self, path: [])
    monkeypatch.setattr(
        RemoteBackend,
        "resolve_home_path",
        lambda self, path: f"/home/agent-host/{path}",
    )
    transferred = []

    def secret_transport(self, command, secret, **kwargs):
        assert private_material not in command
        if secret:
            transferred.append(bytes(secret) == private_material.encode())
        return True

    monkeypatch.setattr(RemoteBackend, "execute_with_secret_stdin", secret_transport)
    manager = MagicMock()
    monkeypatch.setattr(persistent_session, "WorkspaceManager", manager)

    class WorkspaceSetupComplete(Exception):
        pass

    async def stop_after_workspace(self, postgres_conn):
        raise WorkspaceSetupComplete

    # Stop at the first stage after real setup()/workspace creation; unrelated
    # model/tool setup and real failed-attach retirement are outside this test.
    monkeypatch.setattr(
        persistent_session.PersistentSession,
        "_seed_workspace_baseline_commit",
        stop_after_workspace,
    )
    monkeypatch.setattr(
        persistent_app._session_attach, "cleanup_failed_attach", AsyncMock()
    )
    with pytest.raises(WorkspaceSetupComplete):
        await persistent_app._session_attach.attach(
            THREAD,
            pinned_status_identity_contract=1,
            pinned_runtime_generation_contract=1,
            session_runtime_generation=RUNTIME,
            session_runtime_attach_token=ATTACH,
        )

    session = persistent_app._session
    remote = session._workspace_backend_for_cleanup
    assert remote.managed_repository_runtime_authority == (GENERATION, LAUNCHER)
    assert remote._expected_host_key_fingerprint == FINGERPRINT
    assert transferred == [True]
    assert "private_key" not in credential
    assert private_material not in caplog.text
    assert manager.call_args.kwargs["config"].git_remote_url == credential["clone_url"]


@pytest.mark.asyncio
async def test_ready_vm_payload_carries_connector_ssh_identities(vm_delivery):
    """C1: both halves of an SSH connector come from one authorization."""

    identity = {"authority_id": "22222222-2222-4222-8222-222222222222"}
    datasource = {"type": "ssh_key", "name": "Bastion", "ssh_identity": {}}
    resolve = AsyncMock(return_value=([datasource], [identity]))
    vm_delivery.dependencies = replace(
        vm_delivery.dependencies, resolve_thread_datasource_delivery=resolve
    )

    payload = await _deliver(vm_delivery)

    assert payload["datasources"] == [datasource]
    assert payload["workspace_ssh_identities"] == [identity]
    resolve.assert_awaited_once()
    normalized = await _normalize(payload)
    assert normalized["workspace_ssh_identities"] == [identity]


@pytest.mark.asyncio
@pytest.mark.parametrize("load_ok", [True, False])
async def test_vm_attach_setup_loads_connector_ssh_identity(
    vm_attach_setup, monkeypatch, caplog, load_ok
):
    """The session pops connector keys with the managed bundle and loads them.

    A delivered identity whose load failed is still kept by the prune: a
    transient failure must not retire the healthy agent (and the learned
    host key) an earlier attach left for it.
    """
    from tests.test_workspace_ssh_identity_agent import _payload

    identity = _payload(kind="ssh_key", host=None, port=None, user=None)
    private_material = identity["private_key"]
    vm_attach_setup_payload = persistent_app._orchestrator_client.get_thread_workspace
    vm_attach_setup_payload.return_value["workspace_ssh_identities"] = [identity]
    monkeypatch.setattr(RemoteBackend, "connect", lambda self: None)
    monkeypatch.setattr(RemoteBackend, "exists", lambda self, path: False)
    monkeypatch.setattr(RemoteBackend, "list_dir", lambda self, path: [])
    monkeypatch.setattr(
        RemoteBackend,
        "resolve_home_path",
        lambda self, path: f"/home/agent-host/{path}",
    )
    transferred = []
    commands = []

    def secret_transport(self, command, secret, **kwargs):
        assert private_material not in command
        commands.append(command)
        if secret:
            transferred.append(bytes(secret))
            # Only the connector identity (it writes known_hosts.d) fails.
            return load_ok or "known_hosts.d" not in command
        return True

    monkeypatch.setattr(RemoteBackend, "execute_with_secret_stdin", secret_transport)
    monkeypatch.setattr(persistent_session, "WorkspaceManager", MagicMock())

    class WorkspaceSetupComplete(Exception):
        pass

    async def stop_after_workspace(self, postgres_conn):
        raise WorkspaceSetupComplete

    monkeypatch.setattr(
        persistent_session.PersistentSession,
        "_seed_workspace_baseline_commit",
        stop_after_workspace,
    )
    monkeypatch.setattr(
        persistent_app._session_attach, "cleanup_failed_attach", AsyncMock()
    )
    with pytest.raises(WorkspaceSetupComplete):
        await persistent_app._session_attach.attach(
            THREAD,
            pinned_status_identity_contract=1,
            pinned_runtime_generation_contract=1,
            session_runtime_generation=RUNTIME,
            session_runtime_attach_token=ATTACH,
        )

    session = persistent_app._session
    assert private_material.encode() in transferred
    assert "private_key" not in identity
    assert private_material not in caplog.text
    assert session.workspace_ssh_identity_status == {
        identity["authority_id"]: (
            "ready" if load_ok else "workspace_ssh_identity_load_failed"
        )
    }
    # The attach prunes every connector identity it did not deliver (a
    # stateless session applies a detach here) and keeps the delivered one.
    (prune,) = [command for command in commands if "_srw_keep=" in command]
    assert f"_srw_keep=' {identity['authority_id'].replace('-', '')} '" in prune


@pytest.mark.asyncio
@pytest.mark.parametrize("cleanup_fails", [False, True])
async def test_vm_setup_failure_is_logged_before_cleanup_settles(
    vm_attach_setup, monkeypatch, caplog, cleanup_fails
):
    """The original failure stays observable even when cleanup replaces it."""
    original = WorkspaceUnavailableError("https://user:secret-password@workspace")
    cause = RuntimeError("-----BEGIN PRIVATE KEY----- secret-cause")
    cleanup_failure = persistent_app.EventJournalUnavailable("secret-cleanup")
    cleanup_entered = asyncio.Event()
    cleanup_released = asyncio.Event()
    cleanup_calls = 0

    async def fail_workspace(self, **kwargs):
        raise original from cause

    async def cleanup(thread_id, **kwargs):
        nonlocal cleanup_calls
        cleanup_calls += 1
        if cleanup_fails and cleanup_calls <= 2:
            raise cleanup_failure
        cleanup_entered.set()
        await cleanup_released.wait()

    monkeypatch.setattr(
        persistent_session.PersistentSession, "_setup_workspace", fail_workspace
    )
    monkeypatch.setattr(
        persistent_app._session_attach, "cleanup_failed_attach", cleanup
    )
    retry_sleep = AsyncMock()
    monkeypatch.setattr(session_attach.asyncio, "sleep", retry_sleep)
    monkeypatch.setattr(session_attach, "EXACT_SETTLEMENT_RETRY_DELAYS", (0.0,))
    caplog.set_level(logging.WARNING, logger=persistent_app.__name__)
    task = asyncio.create_task(
        persistent_app._session_attach.attach(
            THREAD,
            pinned_status_identity_contract=1,
            pinned_runtime_generation_contract=1,
            session_runtime_generation=RUNTIME,
            session_runtime_attach_token=ATTACH,
        )
    )
    try:
        await asyncio.wait_for(cleanup_entered.wait(), timeout=2)
        assert all(call.args[0] == 0 for call in retry_sleep.await_args_list)
        records = [r for r in caplog.records if "stage=session_setup" in r.getMessage()]
        assert len(records) == 1
        record = records[0]
        assert record.levelno == logging.WARNING
        assert f"thread={THREAD}" in record.getMessage()
        assert "type=WorkspaceUnavailableError" in record.getMessage()
        assert record.args == (THREAD, "WorkspaceUnavailableError")
        assert record.exc_info is None
        assert record.exc_text is None
        assert record.stack_info is None
        for secret in (
            str(original),
            str(cause),
            str(cleanup_failure),
            vm_attach_setup["private_key"],
        ):
            assert secret not in repr(record.__dict__)
            assert secret not in caplog.text
        assert not task.done()
        assert persistent_app._session is not None
        assert persistent_app._session_identity.thread_id == THREAD
        assert persistent_app._session_identity.session_generation == RUNTIME
        assert persistent_app._session_identity.attach_token == ATTACH
        assert persistent_app._session_attach.pool_heartbeat_status() == "session"
        if cleanup_fails:
            assert cleanup_calls == 3
            assert "cleanup remains unproven" in caplog.text
    finally:
        cleanup_released.set()
        expected = cleanup_failure if cleanup_fails else original
        with pytest.raises(type(expected)) as raised:
            await asyncio.wait_for(task, timeout=2)
        assert raised.value is expected

    assert sum("stage=session_setup" in r.getMessage() for r in caplog.records) == 1


@pytest.mark.asyncio
async def test_cancelled_vm_setup_keeps_cancellation_without_failure_warning(
    vm_attach_setup, monkeypatch, caplog
):
    setup_entered = asyncio.Event()

    async def blocked_workspace(self, **kwargs):
        setup_entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(
        persistent_session.PersistentSession, "_setup_workspace", blocked_workspace
    )
    monkeypatch.setattr(
        persistent_app._session_attach, "cleanup_failed_attach", AsyncMock()
    )
    task = asyncio.create_task(
        persistent_app._session_attach.attach(
            THREAD,
            pinned_status_identity_contract=1,
            pinned_runtime_generation_contract=1,
            session_runtime_generation=RUNTIME,
            session_runtime_attach_token=ATTACH,
        )
    )
    try:
        await asyncio.wait_for(setup_entered.wait(), timeout=2)
    finally:
        task.cancel("test-cancellation")
        with pytest.raises(asyncio.CancelledError) as cancelled:
            await task
    assert cancelled.value.args == ("test-cancellation",)
    assert not any("stage=session_setup" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# Run record: a pinned session's workspace poll is a delivery of its
# connectors and configuration (run record WP4, seam 6)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_pinned_poll_hands_its_delivery_to_the_run_record(
    vm_delivery, monkeypatch
):
    from orchestrator.services import run_record_capture

    record = AsyncMock(return_value=True)
    monkeypatch.setattr(run_record_capture, "record_session_delivery", record)

    payload = await _deliver(vm_delivery)

    record.assert_awaited_once()
    kwargs = record.await_args.kwargs
    assert (kwargs["thread_id"], kwargs["attach_token"], kwargs["agent_id"]) == (
        THREAD,
        ATTACH,
        AGENT,
    )
    assert kwargs["payload"] is payload
    assert kwargs["workspace_backend"] == "vm"
    facts = kwargs["facts"]
    # The connector sink went to the resolver; the flat delivery and the
    # network were kept for the diff.
    resolver = vm_delivery.dependencies.resolve_thread_datasources
    assert resolver.await_args.kwargs["facts"] is facts.connector_rows
    assert facts.delivery_path == "flat"
    assert facts.network == {"tier": "internet-only", "public_internet": True}


@pytest.mark.asyncio
async def test_a_poll_whose_record_fails_still_delivers(vm_delivery, monkeypatch):
    from orchestrator.services import run_record_capture

    monkeypatch.setattr(
        run_record_capture,
        "record_session_delivery",
        AsyncMock(side_effect=RuntimeError("writer bug")),
    )
    payload = await _deliver(vm_delivery)
    assert payload["vm_ssh_host"] == "10.42.1.23"


@pytest.mark.asyncio
async def test_a_poll_without_an_attach_identity_records_nothing(
    vm_delivery, monkeypatch
):
    from orchestrator.services import run_record_capture

    record = AsyncMock(return_value=True)
    monkeypatch.setattr(run_record_capture, "record_session_delivery", record)
    vm_delivery.dependencies = replace(
        vm_delivery.dependencies, require_pinned_status_identity=lambda: False
    )

    await delivery.agent_get_thread_workspace_locked(
        THREAD,
        presented_agent_id=None,
        presented_runtime_generation=None,
        presented_attach_token=None,
        dependencies=vm_delivery.dependencies,
    )

    record.assert_not_awaited()
    assert "facts" not in (
        vm_delivery.dependencies.resolve_thread_datasources.await_args.kwargs
    )
