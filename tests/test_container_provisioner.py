"""Tests for the container provisioner service."""

import asyncio
import json
import os
import re
import subprocess
import threading
from contextlib import asynccontextmanager
from dataclasses import replace
from http.client import RemoteDisconnected
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import ProtocolError

from orchestrator.services.job_workspace_quiesce import QuiesceResult
from orchestrator.services.workspace_lifecycle import WorkspaceOwner


_TEST_POD_UID = "11111111-1111-4111-8111-111111111111"
_TEST_RESOURCE_UID = "22222222-2222-4222-8222-222222222222"


class _QuiesceRecorder:
    """The job-end quiesce as the teardown sees it; no SSH."""

    def __init__(self):
        self.calls: list[dict] = []
        self.result = QuiesceResult(True, "ok", 0)
        # Shared with other recorders when a test pins an order.
        self.events: list[str] = []

    async def __call__(self, *, host, port, host_key_fingerprint, **_kwargs):
        self.calls.append(
            {"host": host, "port": port, "host_key_fingerprint": host_key_fingerprint}
        )
        self.events.append("quiesce")
        return self.result


@pytest.fixture(autouse=True)
def job_end_quiesce(monkeypatch):
    """No test here runs the real quiesce, its program or its remote command."""
    recorder = _QuiesceRecorder()
    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.quiesce_job_workspace",
        recorder,
    )
    yield recorder


@pytest.mark.asyncio
async def test_staged_ready_rejects_ssh_peer_with_wrong_pod_host_key():
    """An authenticated key on another route cannot publish this Pod Ready."""

    from datetime import datetime, timedelta, timezone

    from orchestrator.services import container_provisioner as provider_module
    from orchestrator.services.container_provisioner import ContainerProvisioner

    owner = WorkspaceOwner.job(str(uuid4()))
    pod_uid = str(uuid4())
    receipt_id = str(uuid4())
    fingerprint = "SHA256:" + "A" * 43
    now = datetime.now(timezone.utc)
    scheduled_at = now - timedelta(seconds=5)
    ready_at = now - timedelta(seconds=2)
    pod = SimpleNamespace(
        metadata=SimpleNamespace(
            uid=pod_uid,
            creation_timestamp=scheduled_at - timedelta(seconds=1),
            deletion_timestamp=None,
        ),
        spec=SimpleNamespace(node_name="node-1"),
        status=SimpleNamespace(
            phase="Running",
            pod_ip="10.42.0.50",
            conditions=[
                SimpleNamespace(
                    type="PodScheduled",
                    status="True",
                    last_transition_time=scheduled_at,
                ),
                SimpleNamespace(
                    type="Ready", status="True", last_transition_time=ready_at
                ),
            ],
            container_statuses=[
                SimpleNamespace(
                    name="workspace", ready=True, state=SimpleNamespace(waiting=None)
                )
            ],
        ),
    )
    receipt = {
        "id": receipt_id,
        "claim_token": 1,
        "runtime_incarnation": pod_uid,
        "phase": "runtime_bound",
        "settled_at": None,
        "cancel_requested_at": None,
        "startup_protocol_version": 1,
        "startup_state": "starting",
        "scheduled_at": scheduled_at,
        "ready_budget_seconds": 120,
        "pull_budget_seconds": None,
        "ssh_budget_seconds": 30,
        "startup_first_ready_at": ready_at,
    }

    class ObservationDB:
        async def observe_container_startup(self, *args, **kwargs):
            return True

    provisioner = ContainerProvisioner()
    provisioner._db = ObservationDB()
    provisioner._core_api = MagicMock()
    provisioner._core_api.read_namespaced_pod.return_value = pod
    provisioner.get_current_workspace_creation_result = AsyncMock(return_value=receipt)
    provisioner._require_workspace_pod_connection_identity = MagicMock()
    provisioner._require_workspace_creation_reservation_annotation = MagicMock()
    provisioner._trusted_pod_ssh_identity = AsyncMock(
        return_value=(f"k8s-pod:{pod_uid}", fingerprint, pod_uid)
    )

    async def wrong_peer_probe(*args, **kwargs):
        return (
            (False, 1, "wrong host key")
            if kwargs.get("expected_host_key_fingerprint")
            else (True, 1, "")
        )

    with (
        patch.object(
            provider_module, "resolve_ssh_key_path", return_value="/run/test-key"
        ),
        patch.object(
            provider_module,
            "workspace_private_key_fingerprint",
            return_value=fingerprint,
        ),
        patch.object(
            provider_module,
            "wait_for_agent_ssh",
            new=AsyncMock(side_effect=wrong_peer_probe),
        ) as probe,
    ):
        result = await provisioner._observe_container_startup_stage(
            owner.pod_name,
            owner=owner,
            reservation=receipt,
            expected_runtime_incarnation=pod_uid,
            expected_creation_generation=None,
            expected_network_tier=None,
            expected_pvc_name=None,
            expected_seed_configmap=None,
            timeout=120,
            pull_image=None,
            observation_check=None,
            authority_check=None,
        )

    assert result is None
    provisioner._trusted_pod_ssh_identity.assert_awaited_once_with(
        owner.pod_name,
        pvc_name=None,
        expected_owner=owner,
        expected_runtime_incarnation=pod_uid,
        expected_creation_generation=None,
        expected_network_tier=None,
        expected_seed_configmap=None,
    )
    assert probe.await_args.kwargs["expected_host_key_fingerprint"] == fingerprint


@pytest.mark.asyncio
async def test_bounded_kubernetes_call_joins_worker_after_repeated_cancellation():
    """No cancellation count may release authority around a live sync call."""

    from orchestrator.services.container_provisioner import ContainerProvisioner

    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()
    observed: dict[str, object] = {}

    def mutate(**kwargs):
        observed.update(kwargs)
        started.set()
        release.wait(timeout=5)
        finished.set()
        return "created"

    task = asyncio.create_task(ContainerProvisioner._bounded_kubernetes_call(mutate))
    assert await asyncio.to_thread(started.wait, 2)
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished.is_set()
    assert observed["_request_timeout"] == (5, 30)


class _PinnedWorkspaceIntentDB:
    THREAD_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    GENERATION = "11111111-2222-4333-8444-555555555555"

    def __init__(self, events):
        self.events = events
        self.intent = None
        self.published = {}
        self.workspace = {"status": "deleted"}

    @asynccontextmanager
    async def thread_advisory_lock(self, thread_id):
        self.events.append(("lock", thread_id))
        yield True

    async def get_thread(self, thread_id):
        self.events.append(("thread", thread_id))
        return {
            "id": self.THREAD_ID,
            "status": "active",
            "execution_lane": "pinned",
            "runtime_generation": self.GENERATION,
            "runtime_retirement_token": None,
            "agent_id": None,
            "runtime_attach_token": None,
            "metadata": {
                "workspace_container": dict(self.workspace),
            },
        }

    async def stateless_thread_workspace_creation_requires_authority(self, thread_id):
        return False

    async def get_workspace_network_tier(self, work_id, kind):
        return "internet-only"

    async def reserve_pinned_thread_workspace_provision_intent(
        self, thread_id, **kwargs
    ):
        self.events.append(("reserve", kwargs))
        if self.intent is not None:
            return dict(self.intent)
        self.intent = {
            "attempt_id": kwargs["attempt_id"],
            "thread_id": thread_id,
            "runtime_generation": kwargs["expected_runtime_generation"],
            "created_agent_id": kwargs["expected_agent_id"],
            "created_attach_token": kwargs["expected_attach_token"],
            "namespace": kwargs["namespace"],
            "pod_name": kwargs["pod_name"],
            "pvc_name": kwargs["pvc_name"],
            "seed_configmap_name": kwargs["seed_configmap_name"],
            "service_name": kwargs["service_name"],
            "network_tier": kwargs["network_tier"],
            "manifest_fingerprint": kwargs["manifest_fingerprint"],
            "previous_binding": {},
            "retained_pvc_uid": None,
            "retained_service_uid": None,
            "status": "planned",
        }
        self.workspace = {
            "status": "pending",
            "provisioner": "k8s",
            "_workspace_provision_attempt": self.intent["attempt_id"],
            "_workspace_provision_generation": self.GENERATION,
        }
        return dict(self.intent)

    async def publish_pinned_thread_workspace_provision_resource(
        self, thread_id, **kwargs
    ):
        self.events.append(("publish", kwargs))
        current = self.published.get(kwargs["resource"])
        if current is not None:
            return current == kwargs["resource_uid"]
        self.published[kwargs["resource"]] = kwargs["resource_uid"]
        return True

    async def record_pinned_workspace_provision_create_receipt(
        self, thread_id, **kwargs
    ):
        assert thread_id == self.THREAD_ID
        assert kwargs["runtime_generation"] == self.GENERATION
        assert kwargs["attempt_id"] == self.intent["attempt_id"]
        self.events.append(("receipt", kwargs))
        return True

    async def complete_pinned_thread_workspace_provision_intent(
        self, thread_id, **kwargs
    ):
        self.events.append(("complete", kwargs))
        assert kwargs["expected_pod_uid"] == self.published["pod"]
        assert kwargs["expected_pvc_uid"] == self.published.get("pvc")
        assert kwargs["expected_seed_configmap_uid"] == self.published.get(
            "seed_configmap"
        )
        assert kwargs["expected_service_uid"] == self.published.get("service")
        self.workspace = {
            "status": "ready",
            "provisioner": "k8s",
            "pod_ip": kwargs["pod_ip"],
            "_runtime_incarnation": kwargs["expected_pod_uid"],
        }
        backing_id = (
            f"k8s-pvc:{self.intent['namespace']}:{kwargs['expected_pvc_uid']}"
            if kwargs["expected_pvc_uid"] is not None
            else f"k8s-pod:{self.intent['namespace']}:{kwargs['expected_pod_uid']}"
        )
        return {
            "runtime_incarnation": kwargs["expected_pod_uid"],
            "workspace_generation": "33333333-4444-4555-8666-777777777777",
            "backing_id": backing_id,
        }


def _pod_from_manifest(body, *, uid=_TEST_POD_UID, phase="Running"):
    metadata = body["metadata"]
    spec = body["spec"]
    container_status = SimpleNamespace(
        name="workspace",
        ready=True,
        state=SimpleNamespace(terminated=None),
    )
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=metadata["name"],
            namespace=metadata["namespace"],
            uid=uid,
            labels=dict(metadata.get("labels") or {}),
            annotations=dict(metadata.get("annotations") or {}),
            deletion_timestamp=None,
        ),
        spec=SimpleNamespace(
            volumes=list(spec.get("volumes") or []),
            containers=list(spec.get("containers") or []),
            init_containers=list(spec.get("initContainers") or []),
            ephemeral_containers=list(spec.get("ephemeralContainers") or []),
        ),
        status=SimpleNamespace(
            phase=phase,
            pod_ip="10.42.0.100",
            container_statuses=[container_status],
            init_container_statuses=[],
            ephemeral_container_statuses=[],
        ),
    )


def _pvc_from_manifest(body, *, uid=_TEST_RESOURCE_UID):
    metadata = body["metadata"]
    spec = body["spec"]
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=metadata["name"],
            namespace=metadata["namespace"],
            uid=uid,
            labels=dict(metadata.get("labels") or {}),
            annotations=dict(metadata.get("annotations") or {}),
            deletion_timestamp=None,
        ),
        spec=SimpleNamespace(
            access_modes=list(spec["accessModes"]),
            storage_class_name=spec["storageClassName"],
            volume_mode=spec.get("volumeMode", "Filesystem"),
            selector=spec.get("selector"),
            data_source=spec.get("dataSource"),
            data_source_ref=spec.get("dataSourceRef"),
        ),
    )


def _service_from_manifest(body, *, uid=_TEST_RESOURCE_UID):
    metadata = body["metadata"]
    spec = body["spec"]
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=metadata["name"],
            namespace=metadata["namespace"],
            uid=uid,
            labels=dict(metadata.get("labels") or {}),
            annotations=dict(metadata.get("annotations") or {}),
            deletion_timestamp=None,
        ),
        spec=SimpleNamespace(
            cluster_ip=spec["clusterIP"],
            selector=dict(spec["selector"]),
            type="ClusterIP",
            ports=[
                SimpleNamespace(
                    name=port["name"],
                    port=port["port"],
                    target_port=port["targetPort"],
                    protocol=port.get("protocol", "TCP"),
                )
                for port in spec["ports"]
            ],
        ),
    )


def _configmap_from_manifest(body, *, uid=_TEST_RESOURCE_UID):
    metadata = body["metadata"]
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=metadata["name"],
            namespace=metadata["namespace"],
            uid=uid,
            labels=dict(metadata.get("labels") or {}),
            annotations=dict(metadata.get("annotations") or {}),
            deletion_timestamp=None,
            resource_version="1",
            owner_references=[],
        ),
        data=dict(body.get("data") or {}),
    )


def _owned_pod(
    owner,
    *,
    uid=_TEST_POD_UID,
    namespace="superhuman-remote-worker",
    component=None,
    pod_name=None,
    deleting=False,
):
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name=pod_name or owner.pod_name,
            namespace=namespace,
            uid=uid,
            deletion_timestamp="now" if deleting else None,
            labels={
                "app": "srw-workspace",
                "srw/component": component or owner.component_label,
                "srw.io/component": "agent-workspace",
                owner.label_key: owner.id,
            },
        ),
        status=SimpleNamespace(
            phase="Running",
            pod_ip="10.42.0.100",
            container_statuses=[SimpleNamespace(ready=True)],
        ),
    )


class TestWorkspaceRuntimeAttestation:
    OWNER = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    RUNTIME = "11111111-1111-4111-8111-111111111111"
    FINGERPRINT = "SHA256:" + ("A" * 43)

    @classmethod
    def _provisioner(cls):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()
        provisioner._resolve_network_tier = AsyncMock(return_value="internet-only")
        manifest = provisioner._build_pod_manifest(
            cls.OWNER.pod_name,
            cls.OWNER,
            "workspace:test",
            "500m",
            "1Gi",
            "2",
            "4Gi",
            network_tier="internet-only",
        )
        provisioner._core_api.read_namespaced_pod.return_value = _pod_from_manifest(
            manifest,
            uid=cls.RUNTIME,
        )
        return provisioner

    @pytest.mark.asyncio
    async def test_attests_exact_job_backing_runtime_endpoint_and_host_key(self):
        provisioner = self._provisioner()
        backing_id = (
            "k8s-pod:superhuman-remote-worker:11111111-1111-4111-8111-111111111111"
        )
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(backing_id, self.FINGERPRINT, self.RUNTIME)
        )

        attested = await provisioner.attest_workspace_runtime(self.OWNER)

        assert attested.backing_id == backing_id
        assert attested.workspace_generation == self.RUNTIME
        assert attested.runtime_incarnation == self.RUNTIME
        assert attested.ssh_host_key_fingerprint == self.FINGERPRINT
        assert attested.host == "10.42.0.100"
        assert attested.pod_ip == "10.42.0.100"
        assert attested.port == 30022
        provisioner._trusted_pod_ssh_identity.assert_awaited_once_with(
            self.OWNER.pod_name,
            pvc_name=None,
            expected_owner=self.OWNER,
            expected_runtime_incarnation=self.RUNTIME,
            expected_network_tier="internet-only",
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("backing_id", "fingerprint", "confirmed_runtime"),
        [
            (
                "k8s-pod:wrong:11111111-1111-4111-8111-111111111111",
                FINGERPRINT,
                RUNTIME,
            ),
            (
                "k8s-pod:superhuman-remote-worker:not-a-uuid",
                FINGERPRINT,
                RUNTIME,
            ),
            (
                "k8s-pod:superhuman-remote-worker:11111111-1111-4111-8111-111111111111",
                "SHA256:short",
                RUNTIME,
            ),
            (
                "k8s-pod:superhuman-remote-worker:11111111-1111-4111-8111-111111111111",
                FINGERPRINT,
                "22222222-2222-4222-8222-222222222222",
            ),
        ],
    )
    async def test_refuses_malformed_or_drifting_attestation(
        self, backing_id, fingerprint, confirmed_runtime
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        provisioner = self._provisioner()
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(backing_id, fingerprint, confirmed_runtime)
        )

        with pytest.raises(WorkspaceRuntimeAuthorityError):
            await provisioner.attest_workspace_runtime(self.OWNER)


class TestContainerProvisionerInit:
    """Tests for ContainerProvisioner initialization."""

    def test_not_available_without_k8s(self):
        """Provisioner reports unavailable when kubernetes is not installed."""
        from orchestrator.services import container_provisioner as mod

        # Keep the missing-client simulation scoped. Reloading this shared
        # module changes the identity of WorkspaceRuntimeAuthorityError while
        # modules such as vm_provisioner still retain the prior class object,
        # making later exception assertions depend on xdist file order.
        with patch.object(mod, "K8S_AVAILABLE", False):
            provisioner = mod.ContainerProvisioner()
            provisioner.connect(MagicMock())
            assert provisioner.is_available is False

    def test_default_env_values(self):
        """Provisioner uses correct default environment values."""
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("WORKSPACE_NAMESPACE", None)
            os.environ.pop("WORKSPACE_IMAGE", None)
            os.environ.pop("WORKSPACE_FUSE_ENABLED", None)
            os.environ.pop("WORKSPACE_FUSE_PRIVILEGED", None)

            from orchestrator.services.container_provisioner import (
                ContainerProvisioner,
            )

            provisioner = ContainerProvisioner()
            assert provisioner._namespace == "superhuman-remote-worker"
            assert "workspace" in provisioner._workspace_image
            assert provisioner._fuse_enabled is True
            assert provisioner._fuse_privileged is True

    def test_custom_env_values(self):
        """Provisioner picks up custom environment variables."""
        with patch.dict(
            os.environ,
            {
                "WORKSPACE_NAMESPACE": "custom-ns",
                "WORKSPACE_IMAGE": "my-registry/workspace:v1",
                "WORKSPACE_SSH_SECRET": "my-ssh-key",
                "WORKSPACE_FUSE_ENABLED": "false",
            },
        ):
            from orchestrator.services.container_provisioner import (
                ContainerProvisioner,
            )

            provisioner = ContainerProvisioner()
            assert provisioner._namespace == "custom-ns"
            assert provisioner._workspace_image == "my-registry/workspace:v1"
            assert provisioner._ssh_secret_name == "my-ssh-key"
            assert provisioner._fuse_enabled is False
            assert provisioner._fuse_privileged is False

    def test_connect_initializes_k8s(self):
        """connect() initializes the K8s client and stores db reference."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        mock_db = MagicMock()

        with patch.object(provisioner, "_init_k8s") as mock_init:
            provisioner.connect(db=mock_db)
            mock_init.assert_called_once()
            assert provisioner._db is mock_db


class TestPinnedWorkspaceProvisionFingerprint:
    @staticmethod
    def _fingerprint(provisioner, **overrides):
        values = {
            "owner": WorkspaceOwner.session("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            "pod_name": "ws-thread-aaaaaaaa-bbb",
            "pvc_name": "pvc-ws-thread-aaaaaaaa-bbb",
            "seed_configmap_name": "code-server-config-ws-thread-aaaaaaaa-bbb",
            "service_name": "ws-thread-aaaaaaaa-bbb",
            "network_tier": "internet-only",
            "workspace_image": "workspace:sha-current",
            "cpu": "500m",
            "memory": "1Gi",
            "cpu_limit": "2",
            "memory_limit": "4Gi",
            "seed_files": {"settings.json": "{}"},
            "seed_extensions": {"publisher.extension": {"source": "market"}},
            "seed_needs_state": True,
        }
        values.update(overrides)
        return provisioner._pinned_workspace_provision_fingerprint(**values)

    @pytest.mark.parametrize(
        ("attribute", "replacement"),
        [
            ("_ssh_secret_name", "rotated-workspace-ssh-key"),
            ("_workspace_image", "workspace:sha-label-drift"),
            ("_storage_class", "different-storage-class"),
            ("_pvc_size", "20Gi"),
            ("_fuse_enabled", None),
        ],
    )
    def test_every_manifest_affecting_provisioner_setting_changes_digest(
        self, attribute, replacement
    ):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        before = self._fingerprint(provisioner)

        setattr(
            provisioner,
            attribute,
            not getattr(provisioner, attribute) if replacement is None else replacement,
        )

        assert self._fingerprint(provisioner) != before

    @pytest.mark.parametrize(
        "override",
        [
            {"workspace_image": "workspace:sha-other"},
            {"cpu_limit": "3"},
            {"network_tier": "allowlisted"},
            {"seed_files": {"settings.json": '{"theme":"other"}'}},
            {"seed_extensions": {}},
            {"seed_needs_state": False},
        ],
    )
    def test_every_dynamic_render_input_changes_digest(self, override):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()

        assert self._fingerprint(provisioner, **override) != self._fingerprint(
            provisioner
        )


class TestPinnedWorkspaceProvisionIntentFlow:
    @pytest.mark.asyncio
    async def test_reserve_precedes_create_and_ready_carries_every_exact_uid(self):
        from orchestrator.services.container_provisioner import (
            PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS,
            ContainerProvisioner,
        )

        events = []
        db = _PinnedWorkspaceIntentDB(events)
        provisioner = ContainerProvisioner()
        provisioner._db = db
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()
        provisioner._pvc_enabled = True
        provisioner._resolve_network_tier = AsyncMock(return_value="internet-only")
        provisioner._resolve_ide_seed_files = AsyncMock(
            return_value={"settings.json": {"content": "{}"}}
        )
        provisioner._resolve_ide_extensions = AsyncMock(return_value={})
        provisioner._resolve_ide_needs_state = AsyncMock(return_value=False)
        provisioner._wait_for_ready = AsyncMock(return_value="10.42.0.100")
        seed_uid = "44444444-5555-4666-8777-888888888888"
        service_uid = "55555555-6666-4777-8888-999999999999"
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pvc:{provisioner._namespace}:{_TEST_RESOURCE_UID}",
                "SHA256:" + ("A" * 43),
                _TEST_POD_UID,
            )
        )

        def create_pvc(**kwargs):
            events.append(("create-pvc", kwargs))
            return _pvc_from_manifest(kwargs["body"])

        def create_configmap(**kwargs):
            events.append(("create-configmap", kwargs))
            return _configmap_from_manifest(kwargs["body"], uid=seed_uid)

        def create_pod(**kwargs):
            events.append(("create-pod", kwargs))
            return _pod_from_manifest(kwargs["body"], uid=_TEST_POD_UID)

        def create_service(**kwargs):
            events.append(("create-service", kwargs))
            return _service_from_manifest(kwargs["body"], uid=service_uid)

        pvc = None
        configmap = None
        pod = None
        service = None

        def observed(value):
            if value is None:
                missing = Exception("not found")
                missing.status = 404
                raise missing
            return value

        def remember(resource, creator, **kwargs):
            nonlocal pvc, configmap, pod, service
            value = creator(**kwargs)
            if resource == "pvc":
                pvc = value
            elif resource == "configmap":
                configmap = value
            elif resource == "pod":
                pod = value
            else:
                service = value
            return value

        async def adopt_configmap(_cm_name, pod_obj, **_kwargs):
            configmap.metadata.owner_references = [
                SimpleNamespace(
                    name=pod_obj.metadata.name,
                    uid=pod_obj.metadata.uid,
                    controller=True,
                )
            ]
            return True

        provisioner._adopt_configmap = AsyncMock(side_effect=adopt_configmap)

        provisioner._core_api.create_namespaced_persistent_volume_claim.side_effect = (
            lambda **kwargs: remember("pvc", create_pvc, **kwargs)
        )
        provisioner._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            lambda **_kwargs: observed(pvc)
        )
        provisioner._core_api.create_namespaced_config_map.side_effect = (
            lambda **kwargs: remember("configmap", create_configmap, **kwargs)
        )
        provisioner._core_api.read_namespaced_config_map.side_effect = (
            lambda **_kwargs: observed(configmap)
        )
        provisioner._core_api.create_namespaced_pod.side_effect = (
            lambda **kwargs: remember("pod", create_pod, **kwargs)
        )
        provisioner._core_api.read_namespaced_pod.side_effect = (
            lambda **_kwargs: observed(pod)
        )
        provisioner._core_api.create_namespaced_service.side_effect = (
            lambda **kwargs: remember("service", create_service, **kwargs)
        )
        provisioner._core_api.read_namespaced_service.side_effect = (
            lambda **_kwargs: observed(service)
        )

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            result = await provisioner.create_pinned_thread_workspace(db.THREAD_ID)
            assert result, events

        names = [event[0] for event in events]
        assert names.index("reserve") < names.index("create-pvc")
        assert names.index("create-pvc") < names.index("create-configmap")
        assert (
            names.index("create-pvc") < names.index("receipt") < names.index("publish")
        )
        assert names.index("create-configmap") < names.index("create-pod")
        assert names.index("create-pod") < names.index("create-service")
        assert names.index("create-service") < names.index("complete")
        create_events = [
            payload for name, payload in events if name.startswith("create-")
        ]
        assert len(create_events) == 4
        for payload in create_events:
            assert payload["_request_timeout"] == (
                5,
                PINNED_K8S_MUTATION_REQUEST_TIMEOUT_SECONDS,
            )
            labels = payload["body"]["metadata"]["labels"]
            assert (
                labels["srw.io/workspace-provision-attempt"] == db.intent["attempt_id"]
            )
            assert labels["srw.io/runtime-generation"] == db.GENERATION
        complete = next(event[1] for event in events if event[0] == "complete")
        assert complete == {
            "expected_runtime_generation": db.GENERATION,
            "attempt_id": db.intent["attempt_id"],
            "expected_pod_uid": _TEST_POD_UID,
            "expected_pvc_uid": _TEST_RESOURCE_UID,
            "expected_seed_configmap_uid": seed_uid,
            "expected_service_uid": service_uid,
            "pod_ip": "10.42.0.100",
            "ssh_host_key_fingerprint": "SHA256:" + ("A" * 43),
            "port": 30022,
        }

    @pytest.mark.asyncio
    async def test_readiness_timeout_reenters_same_exact_attempt_and_completes(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        events = []
        db = _PinnedWorkspaceIntentDB(events)
        provisioner = ContainerProvisioner()
        provisioner._db = db
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()
        provisioner._pvc_enabled = False
        provisioner._resolve_network_tier = AsyncMock(return_value="internet-only")
        provisioner._resolve_ide_seed_files = AsyncMock(return_value={})
        provisioner._resolve_ide_extensions = AsyncMock(return_value={})
        provisioner._resolve_ide_needs_state = AsyncMock(return_value=False)
        provisioner._wait_for_ready = AsyncMock(side_effect=[None, "10.42.0.100"])
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{provisioner._namespace}:{_TEST_POD_UID}",
                "SHA256:" + ("A" * 43),
                _TEST_POD_UID,
            )
        )
        created_pod = None

        def create_pod(**kwargs):
            nonlocal created_pod
            events.append(("create-pod", kwargs))
            if created_pod is not None:
                conflict = Exception("already exists")
                conflict.status = 409
                raise conflict
            created_pod = _pod_from_manifest(kwargs["body"], uid=_TEST_POD_UID)
            return created_pod

        provisioner._core_api.create_namespaced_pod.side_effect = create_pod
        provisioner._core_api.read_namespaced_pod.side_effect = (
            lambda **_kwargs: created_pod
        )

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            assert not await provisioner.create_pinned_thread_workspace(db.THREAD_ID)

            first_attempt = db.intent["attempt_id"]
            assert await provisioner.create_pinned_thread_workspace(db.THREAD_ID)

        assert db.intent is not None
        assert db.intent["attempt_id"] == first_attempt
        assert db.published == {"pod": _TEST_POD_UID}
        assert [event[0] for event in events].count("create-pod") == 2
        assert [event[0] for event in events].count("complete") == 1
        provisioner._trusted_pod_ssh_identity.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_pvc_retry_does_not_reclassify_attempt_service_as_retained(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        events = []
        db = _PinnedWorkspaceIntentDB(events)
        provisioner = ContainerProvisioner()
        provisioner._db = db
        provisioner._k8s_available = True
        provisioner._pvc_enabled = True
        provisioner._core_api = MagicMock()
        provisioner._resolve_network_tier = AsyncMock(return_value="internet-only")
        provisioner._resolve_ide_seed_files = AsyncMock(return_value={})
        provisioner._resolve_ide_extensions = AsyncMock(return_value={})
        provisioner._resolve_ide_needs_state = AsyncMock(return_value=False)
        provisioner._wait_for_ready = AsyncMock(side_effect=[None, "10.42.0.100"])
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pvc:{provisioner._namespace}:{_TEST_RESOURCE_UID}",
                "SHA256:" + ("A" * 43),
                _TEST_POD_UID,
            )
        )
        resources = {}
        service_uid = "33333333-4444-4555-8666-777777777777"

        def create_once(resource, factory, **kwargs):
            if resource in resources:
                conflict = Exception("already exists")
                conflict.status = 409
                raise conflict
            created = factory(kwargs["body"])
            resources[resource] = created
            return created

        provisioner._core_api.create_namespaced_persistent_volume_claim.side_effect = (
            lambda **kwargs: create_once("pvc", _pvc_from_manifest, **kwargs)
        )
        provisioner._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            lambda **_kwargs: resources["pvc"]
        )
        provisioner._core_api.create_namespaced_pod.side_effect = (
            lambda **kwargs: create_once("pod", _pod_from_manifest, **kwargs)
        )
        provisioner._core_api.read_namespaced_pod.side_effect = (
            lambda **_kwargs: resources["pod"]
        )
        provisioner._core_api.create_namespaced_service.side_effect = (
            lambda **kwargs: create_once(
                "service",
                lambda body: _service_from_manifest(body, uid=service_uid),
                **kwargs,
            )
        )

        def read_service(**_kwargs):
            if "service" not in resources:
                missing = Exception("not found")
                missing.status = 404
                raise missing
            return resources["service"]

        provisioner._core_api.read_namespaced_service.side_effect = read_service

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            assert not await provisioner.create_pinned_thread_workspace(db.THREAD_ID)
            first_attempt = db.intent["attempt_id"]
            assert await provisioner.create_pinned_thread_workspace(db.THREAD_ID)

        assert db.intent["attempt_id"] == first_attempt
        reserve_calls = [payload for kind, payload in events if kind == "reserve"]
        assert [call["retained_service_uid"] for call in reserve_calls] == [None, None]
        assert db.published == {
            "pvc": _TEST_RESOURCE_UID,
            "pod": _TEST_POD_UID,
            "service": service_uid,
        }
        assert [kind for kind, _payload in events].count("complete") == 1

    @pytest.mark.asyncio
    async def test_permanent_retained_cleanup_uses_the_persisted_namespace(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._namespace = "new-configured-namespace"
        provisioner._delete_workspace_provision_resource_exact = AsyncMock(
            return_value=True
        )
        provisioner._wait_workspace_provision_resource_absent = AsyncMock(
            return_value=True
        )
        intent = {
            "attempt_id": "12345678-1234-4234-8234-123456789abc",
            "thread_id": _PinnedWorkspaceIntentDB.THREAD_ID,
            "runtime_generation": _PinnedWorkspaceIntentDB.GENERATION,
            "namespace": "captured-old-namespace",
            "network_tier": "internet-only",
            "pod_name": "ws-thread-aaaaaaaa-bbb",
            "pvc_name": "pvc-ws-thread-aaaaaaaa-bbb",
            "seed_configmap_name": None,
            "service_name": "ws-thread-aaaaaaaa-bbb",
            "retained_pvc_uid": "44444444-5555-4666-8777-888888888888",
            "retained_service_uid": "55555555-6666-4777-8888-999999999999",
            "status": "retired",
            "fence_pod_uid": "66666666-7777-4888-8999-aaaaaaaaaaaa",
            "fence_pvc_uid": None,
            "fence_configmap_uid": None,
            "fence_service_uid": None,
        }

        assert await provisioner.fence_pinned_workspace_provision_intent(
            intent, permanent=True
        ) == {
            "fence_pod_uid": intent["fence_pod_uid"],
            "fence_pvc_uid": None,
            "fence_configmap_uid": None,
            "fence_service_uid": None,
        }

        assert {
            (call.kwargs["resource"], call.kwargs["namespace"])
            for call in provisioner._delete_workspace_provision_resource_exact.await_args_list
        } == {
            ("pvc", "captured-old-namespace"),
            ("service", "captured-old-namespace"),
        }
        assert {
            (call.kwargs["resource"], call.kwargs["namespace"])
            for call in provisioner._wait_workspace_provision_resource_absent.await_args_list
        } == {
            ("pvc", "captured-old-namespace"),
            ("service", "captured-old-namespace"),
        }

    @pytest.mark.asyncio
    async def test_fence_labels_are_excluded_from_live_workspace_authority(self):
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
            WorkspaceRuntimeAuthorityError,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()
        owner = WorkspaceOwner.session(_PinnedWorkspaceIntentDB.THREAD_ID)
        attempt = "12345678-1234-4234-8234-123456789abc"
        manifest = provisioner._workspace_provision_fence_manifest(
            owner=owner,
            resource="pod",
            name=owner.pod_name,
            namespace=provisioner._namespace,
            runtime_generation=_PinnedWorkspaceIntentDB.GENERATION,
            attempt_id=attempt,
        )
        fence = _pod_from_manifest(manifest)
        provisioner._core_api.read_namespaced_pod.return_value = fence

        observed = await provisioner._workspace_provision_resource_authority(
            owner=owner,
            resource="pod",
            name=owner.pod_name,
            namespace=provisioner._namespace,
            runtime_generation=_PinnedWorkspaceIntentDB.GENERATION,
            attempt_id=attempt,
            network_tier="internet-only",
        )

        assert observed == {"state": "exact_fence", "uid": _TEST_POD_UID}
        assert fence.metadata.labels["srw.io/component"] == (
            "workspace-provision-fence"
        )
        assert fence.metadata.labels["app"] != "srw-workspace"
        with pytest.raises(WorkspaceRuntimeAuthorityError):
            provisioner._require_workspace_pod_owner(
                fence,
                owner=owner,
                allow_owner_unlabeled=False,
            )

        fence.metadata.labels["app"] = "srw-workspace"
        assert await provisioner._workspace_provision_resource_authority(
            owner=owner,
            resource="pod",
            name=owner.pod_name,
            namespace=provisioner._namespace,
            runtime_generation=_PinnedWorkspaceIntentDB.GENERATION,
            attempt_id=attempt,
            network_tier="internet-only",
        ) == {"state": "replacement", "uid": None}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("replacement", [False, True])
    async def test_post_horizon_fence_delete_is_uid_exact_and_uses_persisted_namespace(
        self, replacement
    ):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._namespace = "new-configured-namespace"
        provisioner._core_api = MagicMock()
        expected_uid = "66666666-7777-4888-8999-aaaaaaaaaaaa"
        intent = {
            "attempt_id": "12345678-1234-4234-8234-123456789abc",
            "thread_id": _PinnedWorkspaceIntentDB.THREAD_ID,
            "runtime_generation": _PinnedWorkspaceIntentDB.GENERATION,
            "namespace": "captured-old-namespace",
            "pod_name": "ws-thread-aaaaaaaa-bbb",
            "pvc_name": None,
            "seed_configmap_name": None,
            "service_name": None,
            "fence_pod_uid": expected_uid,
            "fence_pvc_uid": None,
            "fence_configmap_uid": None,
            "fence_service_uid": None,
        }
        if replacement:
            conflict = Exception("UID precondition failed")
            conflict.status = 409
            provisioner._core_api.delete_namespaced_pod.side_effect = conflict
        else:
            absent = Exception("not found")
            absent.status = 404
            provisioner._core_api.read_namespaced_pod.side_effect = absent

        deleted = await provisioner.delete_pinned_workspace_provision_fences_exact(
            intent
        )

        assert deleted is (not replacement)
        delete_call = provisioner._core_api.delete_namespaced_pod.call_args
        assert delete_call.kwargs == {
            "name": intent["pod_name"],
            "namespace": "captured-old-namespace",
            "body": {"preconditions": {"uid": expected_uid}},
            "grace_period_seconds": 0,
            "_request_timeout": (5, 30),
        }
        # One read decides the delete's grace (a Pod running the cloud mount
        # opener gets time to detach, connector drivers D7); the absent case
        # reads once more to observe the deletion.
        reads = provisioner._core_api.read_namespaced_pod.call_args_list
        assert len(reads) == (1 if replacement else 2)
        for read in reads:
            assert read.kwargs == {
                "name": intent["pod_name"],
                "namespace": "captured-old-namespace",
                "_request_timeout": (5, 30),
            }


class TestWorkspacePodLive:
    """Drift probe: workspace_pod_live(owner) — True=live, False=confirmed
    dead/gone, None=can't tell (must be treated as 'assume live')."""

    def _provisioner(self, k8s=True):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = k8s
        p._core_api = MagicMock()
        return p

    @staticmethod
    def _owned(pod, owner=None):
        owner = owner or WorkspaceOwner.session("t1")
        pod.metadata.name = owner.pod_name
        pod.metadata.namespace = "superhuman-remote-worker"
        pod.metadata.labels = {
            "app": "srw-workspace",
            "srw/component": owner.component_label,
            "srw.io/component": "agent-workspace",
            owner.label_key: owner.id,
        }
        pod.metadata.uid = str(
            getattr(pod.metadata, "uid", None)
            if isinstance(getattr(pod.metadata, "uid", None), str)
            else "11111111-1111-4111-8111-111111111111"
        )
        return pod

    @pytest.mark.asyncio
    async def test_none_without_k8s(self):
        p = self._provisioner(k8s=False)
        assert await p.workspace_pod_live(WorkspaceOwner.session("t1")) is None

    @pytest.mark.asyncio
    async def test_false_on_404(self):
        p = self._provisioner()

        class _ApiExc(Exception):
            status = 404

        p._core_api.read_namespaced_pod = MagicMock(side_effect=_ApiExc())
        assert await p.workspace_pod_live(WorkspaceOwner.session("t1")) is False

    @pytest.mark.asyncio
    async def test_true_when_running(self):
        p = self._provisioner()
        pod = MagicMock()
        pod.status.phase = "Running"
        pod.metadata.deletion_timestamp = None
        p._core_api.read_namespaced_pod = MagicMock(return_value=self._owned(pod))
        assert await p.workspace_pod_live(WorkspaceOwner.session("t1")) is True

    @pytest.mark.asyncio
    async def test_true_only_for_expected_running_pod_uid(self):
        p = self._provisioner()
        pod = MagicMock()
        pod.status.phase = "Running"
        pod.metadata.deletion_timestamp = None
        pod.metadata.uid = "11111111-1111-4111-8111-111111111111"
        p._core_api.read_namespaced_pod = MagicMock(return_value=self._owned(pod))

        assert (
            await p.workspace_pod_live(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            )
            is True
        )

    @pytest.mark.asyncio
    async def test_false_for_same_name_replacement_pod_uid(self):
        p = self._provisioner()
        pod = MagicMock()
        pod.status.phase = "Running"
        pod.metadata.deletion_timestamp = None
        pod.metadata.uid = "22222222-2222-4222-8222-222222222222"
        p._core_api.read_namespaced_pod = MagicMock(return_value=self._owned(pod))

        assert (
            await p.workspace_pod_live(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            )
            is False
        )

    @pytest.mark.asyncio
    async def test_ambiguous_when_running_pod_is_terminating(self):
        p = self._provisioner()
        pod = MagicMock()
        pod.status.phase = "Running"
        pod.metadata.deletion_timestamp = "2026-08-11T09:00:00Z"
        pod.metadata.uid = "11111111-1111-4111-8111-111111111111"
        p._core_api.read_namespaced_pod = MagicMock(return_value=self._owned(pod))

        assert (
            await p.workspace_pod_live(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            )
            is None
        )

    @pytest.mark.asyncio
    async def test_false_on_failed_tombstone(self):
        p = self._provisioner()
        pod = MagicMock()
        pod.status.phase = "Failed"
        pod.metadata.deletion_timestamp = None
        p._core_api.read_namespaced_pod = MagicMock(return_value=self._owned(pod))
        assert await p.workspace_pod_live(WorkspaceOwner.session("t1")) is False

    @pytest.mark.asyncio
    async def test_none_on_transient_error(self):
        p = self._provisioner()

        class _ApiExc(Exception):
            status = 503

        p._core_api.read_namespaced_pod = MagicMock(side_effect=_ApiExc())
        assert await p.workspace_pod_live(WorkspaceOwner.session("t1")) is None


class TestWorkspacePodAuthority:
    RUNTIME = "11111111-1111-4111-8111-111111111111"

    @staticmethod
    def _status(name: str, *, terminated: bool):
        return SimpleNamespace(
            name=name,
            state=SimpleNamespace(
                terminated=SimpleNamespace(exit_code=0) if terminated else None,
                running=None if terminated else SimpleNamespace(started_at="now"),
            ),
        )

    def _pod(
        self,
        *,
        regular_terminated: bool = True,
        init_terminated: bool | None = None,
        ephemeral_terminated: bool | None = None,
        deleting: bool = False,
    ):
        owner = WorkspaceOwner.session("t1")
        containers = [SimpleNamespace(name="workspace")]
        init_containers = (
            [SimpleNamespace(name="restartable-init")]
            if init_terminated is not None
            else []
        )
        ephemeral_containers = (
            [SimpleNamespace(name="debugger")]
            if ephemeral_terminated is not None
            else []
        )
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=owner.pod_name,
                namespace="superhuman-remote-worker",
                uid=self.RUNTIME,
                labels={
                    "app": "srw-workspace",
                    "srw/component": owner.component_label,
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner.id,
                },
                deletion_timestamp="now" if deleting else None,
            ),
            spec=SimpleNamespace(
                containers=containers,
                init_containers=init_containers,
                ephemeral_containers=ephemeral_containers,
            ),
            status=SimpleNamespace(
                phase="Failed",
                container_statuses=[
                    self._status("workspace", terminated=regular_terminated)
                ],
                init_container_statuses=(
                    [self._status("restartable-init", terminated=init_terminated)]
                    if init_terminated is not None
                    else []
                ),
                ephemeral_container_statuses=(
                    [self._status("debugger", terminated=ephemeral_terminated)]
                    if ephemeral_terminated is not None
                    else []
                ),
            ),
        )

    @staticmethod
    def _provisioner():
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()
        return provisioner

    @pytest.mark.asyncio
    async def test_all_regular_init_and_ephemeral_containers_terminal_is_proof(self):
        provisioner = self._provisioner()
        provisioner._core_api.read_namespaced_pod.return_value = self._pod(
            init_terminated=True,
            ephemeral_terminated=True,
            deleting=True,
        )

        assert (
            await provisioner.workspace_pod_authority(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=self.RUNTIME,
            )
            == "exact_terminal"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("init_terminated", "ephemeral_terminated"),
        [(False, None), (True, False)],
        ids=["restartable-init-running", "ephemeral-running"],
    )
    async def test_running_extra_container_keeps_terminal_authority_unknown(
        self, init_terminated, ephemeral_terminated
    ):
        provisioner = self._provisioner()
        provisioner._core_api.read_namespaced_pod.return_value = self._pod(
            init_terminated=init_terminated,
            ephemeral_terminated=ephemeral_terminated,
            deleting=True,
        )

        assert (
            await provisioner.workspace_pod_authority(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=self.RUNTIME,
            )
            == "unknown"
        )

    @pytest.mark.asyncio
    async def test_missing_status_for_declared_ephemeral_container_is_unknown(self):
        provisioner = self._provisioner()
        pod = self._pod(ephemeral_terminated=True)
        pod.status.ephemeral_container_statuses = []
        provisioner._core_api.read_namespaced_pod.return_value = pod

        assert (
            await provisioner.workspace_pod_authority(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=self.RUNTIME,
            )
            == "unknown"
        )

    @pytest.mark.asyncio
    async def test_deleting_exact_uid_never_scheduled_is_process_zero(self):
        provisioner = self._provisioner()
        pod = self._pod(regular_terminated=False, deleting=True)
        pod.status.phase = "Pending"
        pod.status.container_statuses = []
        pod.spec.node_name = None
        provisioner._core_api.read_namespaced_pod.return_value = pod

        assert (
            await provisioner.workspace_pod_authority(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=self.RUNTIME,
            )
            == "exact_terminal"
        )

    @pytest.mark.asyncio
    async def test_podgc_failed_unscheduled_pod_is_still_process_zero(self):
        # PodGC's unscheduled-terminating sweep flips a deleting Pod that never
        # got a node to Failed before force-deleting it; the finalizer keeps
        # the object, and a Pending-only rule would then retain it forever.
        provisioner = self._provisioner()
        pod = self._pod(regular_terminated=False, deleting=True)
        pod.status.phase = "Failed"
        pod.status.container_statuses = []
        pod.spec.node_name = None
        provisioner._core_api.read_namespaced_pod.return_value = pod

        assert (
            await provisioner.workspace_pod_authority(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=self.RUNTIME,
            )
            == "exact_terminal"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "ambiguity",
        ["assigned", "running", "ready"],
    )
    async def test_deleting_pending_pod_with_runtime_ambiguity_is_unknown(
        self, ambiguity
    ):
        provisioner = self._provisioner()
        pod = self._pod(regular_terminated=False, deleting=True)
        pod.status.phase = "Pending"
        pod.spec.node_name = "worker-a" if ambiguity == "assigned" else None
        if ambiguity == "assigned":
            pod.status.container_statuses = []
        elif ambiguity == "ready":
            pod.status.container_statuses[0].state.running = None
            pod.status.container_statuses[0].ready = True
        provisioner._core_api.read_namespaced_pod.return_value = pod

        assert (
            await provisioner.workspace_pod_authority(
                WorkspaceOwner.session("t1"),
                expected_runtime_incarnation=self.RUNTIME,
            )
            == "unknown"
        )


class TestReadWorkspacePod:
    """``read_workspace_pod`` reads the owner's Pod by name, as the
    attestation does, and reports its UID, phase and deletion; a missing Pod
    is None and every other failure of the read is raised."""

    RUNTIME = "22222222-2222-4222-8222-222222222222"

    @staticmethod
    def _provisioner():
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()
        provisioner._namespace = "srw"
        return provisioner

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("phase", "deleted"), [("Pending", None), ("Failed", "2026-12-02T10:00:00Z")]
    )
    async def test_the_pod_is_described(self, phase, deleted):
        from orchestrator.services.container_provisioner import (
            WorkspacePodObservation,
        )

        provisioner = self._provisioner()
        provisioner._core_api.read_namespaced_pod.return_value = SimpleNamespace(
            metadata=SimpleNamespace(uid=self.RUNTIME, deletion_timestamp=deleted),
            status=SimpleNamespace(phase=phase),
        )
        owner = WorkspaceOwner.job("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")

        assert await provisioner.read_workspace_pod(owner) == (
            WorkspacePodObservation(
                runtime_incarnation=self.RUNTIME,
                phase=phase,
                terminating=deleted is not None,
                # Finished, and no node ever had it: nothing of it runs.
                stopped=phase == "Failed",
            )
        )
        provisioner._core_api.read_namespaced_pod.assert_called_once_with(
            name=owner.pod_name, namespace="srw", _request_timeout=(5, 30)
        )

    @pytest.mark.asyncio
    async def test_a_pod_that_still_stops_names_its_node(self):
        provisioner = self._provisioner()
        provisioner._core_api.read_namespaced_pod.return_value = SimpleNamespace(
            metadata=SimpleNamespace(
                uid=self.RUNTIME, deletion_timestamp="2026-12-02T10:00:00Z"
            ),
            spec=SimpleNamespace(node_name="node-7"),
            status=SimpleNamespace(phase="Running"),
        )

        pod = await provisioner.read_workspace_pod(
            WorkspaceOwner.job("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
        )

        assert (pod.still_stopping, pod.stopped, pod.node) == (True, False, "node-7")

    @pytest.mark.asyncio
    async def test_a_missing_pod_is_none(self):
        provisioner = self._provisioner()
        provisioner._core_api.read_namespaced_pod.side_effect = ApiException(status=404)

        assert (
            await provisioner.read_workspace_pod(WorkspaceOwner.job(str(uuid4())))
            is None
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "failure",
        [ApiException(status=500), ProtocolError("connection aborted"), TimeoutError()],
        ids=["api", "transport", "time-out"],
    )
    async def test_a_failed_read_is_raised(self, failure):
        provisioner = self._provisioner()
        provisioner._core_api.read_namespaced_pod.side_effect = failure

        with pytest.raises(type(failure)):
            await provisioner.read_workspace_pod(WorkspaceOwner.job(str(uuid4())))


class TestReleaseWorkspace:
    """Owner-keyed release_workspace: snapshot (if ready) then delete pod, and —
    only when the caller says the work is truly over — its PVC."""

    def _prov(self):
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
            RuntimeDeletionOutcome,
        )

        p = ContainerProvisioner()
        p._k8s_available = True
        runtime = "11111111-1111-4111-8111-111111111111"
        p.get_workspace_status = AsyncMock(
            return_value={
                "pod_ip": "10.0.0.5",
                "ready": True,
                "runtime_incarnation": runtime,
            }
        )
        p.workspace_pod_live = AsyncMock(return_value=True)
        p.delete_workspace_with_outcome = AsyncMock(
            return_value=RuntimeDeletionOutcome("current_deleted")
        )
        p.release_absent_workspace = AsyncMock(return_value=True)
        snap = MagicMock()
        snap.is_available = True
        snap.capture_vm_snapshot = AsyncMock()
        p._snapshot_service = snap
        return p

    @pytest.mark.asyncio
    async def test_session_snapshots_then_deletes(self):
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        assert await p.release_workspace(owner) is True
        p._snapshot_service.capture_vm_snapshot.assert_awaited_once()
        assert (
            p._snapshot_service.capture_vm_snapshot.call_args.kwargs["entity_type"]
            == "threads"
        )
        p.delete_workspace_with_outcome.assert_awaited_once_with(
            owner,
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
        )
        p.release_absent_workspace.assert_awaited_once_with(
            owner,
            reclaim_volume=True,
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            strict=False,
        )

    @pytest.mark.asyncio
    async def test_job_uses_jobs_entity_type(self):
        p = self._prov()
        assert await p.release_workspace(WorkspaceOwner.job("j1")) is True
        assert (
            p._snapshot_service.capture_vm_snapshot.call_args.kwargs["entity_type"]
            == "jobs"
        )

    @pytest.mark.asyncio
    async def test_skips_snapshot_when_not_ready(self):
        p = self._prov()
        p.get_workspace_status = AsyncMock(
            return_value={
                "pod_ip": None,
                "ready": False,
                "runtime_incarnation": ("11111111-1111-4111-8111-111111111111"),
            }
        )
        owner = WorkspaceOwner.session("t1")
        assert await p.release_workspace(owner) is True
        p._snapshot_service.capture_vm_snapshot.assert_not_awaited()
        p.delete_workspace_with_outcome.assert_awaited_once_with(
            owner,
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
        )

    @pytest.mark.asyncio
    async def test_returns_false_without_k8s(self):
        p = self._prov()
        p._k8s_available = False
        assert await p.release_workspace(WorkspaceOwner.session("t1")) is False
        p.delete_workspace_with_outcome.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reclaim_volume_false_keeps_the_pvc(self):
        """The resumable-session contract: snapshot + drop the pod, keep the volume.

        ``end_thread`` without ?permanent leaves the thread in 'ended', which
        ``resume_thread`` accepts — so destroying the volume here would hand the
        user an empty workspace the next time they reopen a session they never
        deleted. The pod and Service go (both are cheap to recreate); the data
        stays.
        """
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        assert await p.release_workspace(owner, reclaim_volume=False) is True
        # Still snapshotted + torn down — only the volume is spared.
        p._snapshot_service.capture_vm_snapshot.assert_awaited_once()
        p.delete_workspace_with_outcome.assert_awaited_once_with(
            owner,
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
        )
        p.release_absent_workspace.assert_awaited_once_with(
            owner,
            reclaim_volume=False,
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            strict=False,
        )

    @pytest.mark.asyncio
    async def test_reclaim_volume_defaults_to_true(self):
        """The permanent-delete path is the default — a caller that means
        "this work is over" needs no extra argument to reclaim storage."""
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        assert await p.release_workspace(owner) is True
        p.release_absent_workspace.assert_awaited_once_with(
            owner,
            reclaim_volume=True,
            expected_runtime_incarnation=("11111111-1111-4111-8111-111111111111"),
            strict=False,
        )

    @pytest.mark.asyncio
    async def test_strict_release_waits_for_exact_uid_absence_before_cleanup(self):
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        runtime = "11111111-1111-4111-8111-111111111111"
        p.workspace_pod_live = AsyncMock(return_value=True)
        p.get_workspace_status.return_value = {
            "pod_ip": "10.0.0.5",
            "ready": True,
            "runtime_incarnation": runtime,
        }

        assert (
            await p.release_workspace(
                owner,
                reclaim_volume=False,
                capture_snapshot=False,
                expected_runtime_incarnation=runtime,
                strict=True,
            )
            is True
        )

        p.delete_workspace_with_outcome.assert_awaited_once_with(
            owner,
            expected_runtime_incarnation=runtime,
            wait_for_exact_absence=True,
            exact_absence_timeout_seconds=30.0,
        )
        p.release_absent_workspace.assert_awaited_once_with(
            owner,
            reclaim_volume=False,
            expected_runtime_incarnation=runtime,
            strict=True,
        )


class TestReleaseAbsentWorkspace:
    """Absent cleanup requires a Kubernetes 404, never an ambiguous None."""

    def _prov(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = True
        p._core_api = MagicMock()
        p._db = MagicMock()
        p._set_context = AsyncMock()
        p.delete_workspace = AsyncMock(return_value=True)
        p.delete_workspace_pvc = AsyncMock(return_value=True)
        p._delete_service = AsyncMock(return_value=True)
        p._delete_seed_configmap = AsyncMock(return_value=True)
        return p

    @pytest.mark.asyncio
    @pytest.mark.parametrize("expected_runtime", ["runtime-a", None])
    async def test_exact_absent_cleans_context_metering_service_and_pvc(
        self, expected_runtime
    ):
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        error = Exception("Not Found")
        error.status = 404
        p._core_api.read_namespaced_pod = MagicMock(side_effect=error)

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new_callable=AsyncMock,
        ) as close_interval:
            assert (
                await p.release_absent_workspace(
                    owner,
                    reclaim_volume=True,
                    expected_runtime_incarnation=expected_runtime,
                    strict=True,
                )
                is True
            )

        p._set_context.assert_awaited_once_with(
            owner,
            {
                "status": "deleted",
                "pod_ip": None,
                "_runtime_incarnation": None,
            },
        )
        close_interval.assert_awaited_once_with(p._db, owner)
        p.delete_workspace.assert_not_awaited()
        p._delete_seed_configmap.assert_awaited_once_with(
            owner.pod_name,
            expected_owner=owner,
            expected_pod_uid=expected_runtime,
        )
        p.delete_workspace_pvc.assert_awaited_once_with(
            owner,
            require_exact_owner=True,
        )
        p._delete_service.assert_awaited_once_with(
            owner,
            require_exact_owner=True,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "authority",
        ["exact_live", "exact_terminal", "replacement", "unknown"],
    )
    async def test_non_absent_authority_has_no_cleanup_effects(self, authority):
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        p.workspace_pod_authority = AsyncMock(return_value=authority)

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new_callable=AsyncMock,
        ) as close_interval:
            assert (
                await p.release_absent_workspace(
                    owner,
                    reclaim_volume=True,
                    expected_runtime_incarnation="runtime-a",
                    strict=True,
                )
                is False
            )

        p.workspace_pod_authority.assert_awaited_once_with(
            owner,
            expected_runtime_incarnation="runtime-a",
        )
        p._set_context.assert_not_awaited()
        close_interval.assert_not_awaited()
        p.delete_workspace.assert_not_awaited()
        p._delete_seed_configmap.assert_not_awaited()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error", [Exception("API 500"), TimeoutError()])
    async def test_api_failure_has_zero_mutations(self, error):
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        if not isinstance(error, TimeoutError):
            error.status = 500
        p._core_api.read_namespaced_pod = MagicMock(side_effect=error)

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new_callable=AsyncMock,
        ) as close_interval:
            assert (
                await p.release_absent_workspace(
                    owner,
                    reclaim_volume=True,
                    expected_runtime_incarnation="runtime-a",
                    strict=True,
                )
                is False
            )

        p._set_context.assert_not_awaited()
        close_interval.assert_not_awaited()
        p.delete_workspace.assert_not_awaited()
        p._delete_seed_configmap.assert_not_awaited()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_seed_cleanup_failure_keeps_absent_cleanup_retryable(self):
        p = self._prov()
        owner = WorkspaceOwner.session("t1")
        p.workspace_pod_authority = AsyncMock(return_value="exact_absent")
        p._delete_seed_configmap.return_value = False

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new_callable=AsyncMock,
        ) as close_interval:
            assert (
                await p.release_absent_workspace(
                    owner,
                    reclaim_volume=True,
                    expected_runtime_incarnation="runtime-a",
                    strict=True,
                )
                is False
            )

        p._delete_seed_configmap.assert_awaited_once_with(
            owner.pod_name,
            expected_owner=owner,
            expected_pod_uid="runtime-a",
        )
        p._set_context.assert_not_awaited()
        close_interval.assert_not_awaited()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()


class TestPodManifest:
    """Tests for pod manifest generation."""

    def test_manifest_structure(self):
        """Generated manifest has correct structure and labels."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123-full-uuid"),
            image="test-image:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

        assert manifest["apiVersion"] == "v1"
        assert manifest["kind"] == "Pod"
        assert manifest["metadata"]["name"] == "workspace-abc123"

        labels = manifest["metadata"]["labels"]
        assert labels["app"] == "srw-workspace"
        assert labels["srw/job-id"] == "abc123-full-uuid"
        assert labels["srw/component"] == "workspace"
        # PR 3: default tier label always present so the network policy
        # selector can match. Pods without a resolvable project tier fall
        # back to internet-only.
        assert labels["srw.io/network-tier"] == "internet-only"

    def test_manifest_has_lifecycle_annotation(self):
        """Pods carry a lifecycle-managed annotation as a GC backstop hook."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123-full-uuid"),
            image="test-image:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )
        ann = manifest["metadata"].get("annotations", {})
        assert ann.get("srw.io/managed-by") == "lifecycle-reconciler"
        assert manifest["metadata"]["finalizers"] == [
            "lifecycle.srw.dev/stateless-process-zero"
        ]

    @pytest.mark.asyncio
    async def test_the_save_pods_manifest(self, monkeypatch):
        """The Pod that saves the volume of an ended job has the job's claim,
        network and image, and nothing else of its workspace."""
        from orchestrator.services import container_provisioner as module

        monkeypatch.setattr(module, "ide_credential", lambda **_: "an-ide-key")
        provisioner = module.ContainerProvisioner()
        assert provisioner._fuse_privileged is True
        owner = WorkspaceOwner.job("11111111-2222-4333-8444-555555555555")
        profile = await provisioner._sandbox_profile(
            owner, **module._SAVE_POD_RESOURCES, image=None
        )
        profile = replace(profile, image="registry.example/of-the-job:1")

        manifest = provisioner._build_job_save_pod_manifest(
            owner, profile, network_tier="home-allowed"
        )

        assert manifest["metadata"] == {
            "name": "workspace-save-11111111-222",
            "namespace": provisioner._namespace,
            "labels": {
                "app": "srw-workspace",
                "srw.io/component": "agent-workspace",
                "srw.io/network-tier": "home-allowed",
                "srw/save-for-job": owner.id,
            },
            "annotations": {},
            "finalizers": [],
        }
        spec = manifest["spec"]
        assert spec["terminationGracePeriodSeconds"] == 10
        assert spec["automountServiceAccountToken"] is False
        assert "initContainers" not in spec
        [container] = spec["containers"]
        assert container["image"] == "registry.example/of-the-job:1"
        security = container["securityContext"]
        assert "privileged" not in security
        assert "SYS_ADMIN" not in security["capabilities"]["add"]
        assert spec["securityContext"]["seccompProfile"]["type"] == "RuntimeDefault"
        assert "an-ide-key" not in json.dumps(manifest)
        assert container["resources"] == {
            "requests": {"cpu": "250m", "memory": "512Mi"},
            "limits": {"cpu": "2", "memory": "2Gi"},
        }
        volumes = {volume["name"]: volume for volume in spec["volumes"]}
        assert volumes["workspace-data"]["persistentVolumeClaim"] == {
            "claimName": "pvc-workspace-11111111-222"
        }
        # The public SSH keys are the one Secret, and no cloud folder's.
        assert [name for name, volume in volumes.items() if "secret" in volume] == [
            "ssh-pubkey"
        ]
        assert "dev-fuse" not in volumes

    @pytest.mark.asyncio
    async def test_the_lifecycle_manager_ignores_a_save_pod(self):
        from orchestrator.services import container_provisioner as module
        from orchestrator.services.lifecycle import WorkspaceInstanceManager

        provisioner = module.ContainerProvisioner()
        provisioner._k8s_available, provisioner._core_api = True, MagicMock()
        owner = WorkspaceOwner.job("11111111-2222-4333-8444-555555555555")
        body = provisioner._build_job_save_pod_manifest(
            owner,
            await provisioner._sandbox_profile(
                owner, **module._SAVE_POD_RESOURCES, image=None
            ),
            network_tier="internet-only",
        )
        provisioner._core_api.list_namespaced_pod.return_value = SimpleNamespace(
            items=[_pod_from_manifest(body)]
        )
        manager = WorkspaceInstanceManager(
            container_provisioner=provisioner,
            suspension_service=MagicMock(),
            snapshot_service=MagicMock(),
            db=MagicMock(),
        )

        assert await manager.list_instances() == []

        # An ordinary Pod of the same job is still listed.
        body["metadata"]["labels"] = provisioner._build_workspace_labels(
            owner, "internet-only"
        )
        body["metadata"]["name"] = owner.pod_name
        provisioner._core_api.list_namespaced_pod.return_value = SimpleNamespace(
            items=[_pod_from_manifest(body)]
        )
        manager._fetch_job = AsyncMock(return_value=None)
        assert [i.bound_to for i in await manager.list_instances()] == [owner.id]

    def test_stateless_manifest_uses_universal_process_zero_finalizer(self):
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="ws-thread-aaaaaaaa-bbb",
            owner=WorkspaceOwner.session("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"),
            image="test-image:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            stateless_creation_generation=("11111111-2222-4333-8444-555555555555"),
            network_tier="internet-only",
        )

        assert manifest["metadata"]["finalizers"] == [
            "lifecycle.srw.dev/stateless-process-zero"
        ]

    def test_manifest_tier_label_home_allowed(self):
        """Explicitly passing network_tier='home-allowed' propagates to the pod label."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc",
            owner=WorkspaceOwner.job("abc"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="home-allowed",
        )
        assert manifest["metadata"]["labels"]["srw.io/network-tier"] == "home-allowed"

    def test_manifest_container_spec(self):
        """Container spec has correct ports, resources, and probes."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123-full-uuid"),
            image="test-image:v2",
            cpu="1000m",
            memory="2Gi",
            cpu_limit="4000m",
            memory_limit="8Gi",
            network_tier="internet-only",
        )

        container = manifest["spec"]["containers"][0]
        assert container["name"] == "workspace"
        assert container["image"] == "test-image:v2"

        env = {item["name"]: item for item in container["env"]}
        assert env["SRW_WORKSPACE_OWNER_KIND"]["value"] == "job"
        assert env["SRW_WORKSPACE_OWNER_ID"]["value"] == "abc123-full-uuid"
        assert env["SRW_WORKSPACE_RUNTIME_UID"]["valueFrom"]["fieldRef"] == {
            "fieldPath": "metadata.uid"
        }

        # Ports
        ports = {p["name"]: p["containerPort"] for p in container["ports"]}
        assert ports["ssh"] == 30022
        assert ports["code-server"] == 38080

        # Resources
        assert container["resources"]["requests"]["cpu"] == "1000m"
        assert container["resources"]["requests"]["memory"] == "2Gi"
        assert container["resources"]["limits"]["cpu"] == "4000m"
        assert container["resources"]["limits"]["memory"] == "8Gi"

        # Probes
        assert container["readinessProbe"]["tcpSocket"]["port"] == 30022
        assert "livenessProbe" not in container

    def test_manifest_volumes(self):
        """Pod has workspace emptyDir and SSH public key secret volumes."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._ssh_secret_name = "test-ssh-secret"

        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

        volumes = {v["name"]: v for v in manifest["spec"]["volumes"]}
        assert "workspace-data" in volumes
        assert "emptyDir" in volumes["workspace-data"]
        assert volumes["workspace-data"]["emptyDir"]["sizeLimit"] == "10Gi"

        assert "ssh-pubkey" in volumes
        assert volumes["ssh-pubkey"]["secret"]["secretName"] == "test-ssh-secret"

    def test_manifest_restart_policy(self):
        """Pod has restartPolicy: Never."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

        assert manifest["spec"]["restartPolicy"] == "Never"

    def test_manifest_termination_grace_period(self):
        """Pod has terminationGracePeriodSeconds for graceful artifact upload."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

        assert manifest["spec"]["terminationGracePeriodSeconds"] == 120

    def test_manifest_volume_mounts(self):
        """Container has correct volume mounts for workspace and SSH key."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

        container = manifest["spec"]["containers"][0]
        mounts = {m["name"]: m for m in container["volumeMounts"]}

        assert mounts["workspace-data"]["mountPath"] == "/home/agent-host"
        # SSH pubkey mounted to staging path — entrypoint copies to authorized_keys
        assert mounts["ssh-pubkey"]["mountPath"] == "/tmp/ssh-pubkey"
        assert mounts["ssh-pubkey"]["readOnly"] is True

    def test_manifest_security_context(self):
        """Pod and container security contexts are properly hardened."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

        # Pod-level: FUSE-capable default relaxes seccomp for rclone mount.
        pod_sc = manifest["spec"]["securityContext"]
        assert pod_sc["seccompProfile"]["type"] == "Unconfined"

        # Container-level: drop ALL, add back SSHD essentials plus FUSE.
        container = manifest["spec"]["containers"][0]
        container_sc = container["securityContext"]

        assert container_sc["capabilities"]["drop"] == ["ALL"]
        added = set(container_sc["capabilities"]["add"])
        # SSHD needs these to function
        assert {"SETUID", "SETGID", "NET_BIND_SERVICE", "SYS_CHROOT"} <= added
        # rclone mount needs FUSE support in the workspace runtime.
        assert "SYS_ADMIN" in added
        assert container_sc["privileged"] is True
        # Unrelated dangerous capabilities must NOT be present.
        assert "NET_RAW" not in added
        assert "SYS_PTRACE" not in added
        assert "MKNOD" not in added

        # allowPrivilegeEscalation must be true (SSHD setuid requirement)
        # but sudo is not installed, so agent-host cannot escalate
        assert container_sc["allowPrivilegeEscalation"] is True

    def test_workspace_container_is_ready_about_a_second_after_sshd_listens(self):
        """A startup probe looks at the SSH port every second.

        Without it the readiness probe finds the port only on its 5 s beat
        and after its start delay, which kept a started container unready
        for about 7 s. Readiness waits for the startup probe, so a start
        delay on it would only add that wait back.
        """
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        manifest = provisioner._build_pod_manifest(
            pod_name="workspace-abc123",
            owner=WorkspaceOwner.job("abc123-full-uuid"),
            image="test-image:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )
        (workspace,) = [
            c for c in manifest["spec"]["containers"] if c["name"] == "workspace"
        ]
        ssh = {"tcpSocket": {"port": 30022}}

        assert workspace["startupProbe"] == {
            **ssh,
            "periodSeconds": 1,
            "failureThreshold": 120,
        }
        assert workspace["readinessProbe"] == {**ssh, "periodSeconds": 5}
        # A liveness probe could only kill the Pod for good: a stalled node or
        # network looks the same to it as a dead sshd, and a dead sshd ends
        # the container by itself (docker/workspace-entrypoint.sh).
        assert "livenessProbe" not in workspace

        # The kubelet gives up on a container that never listens only after
        # the time a create is given to become Ready.
        startup = workspace["startupProbe"]
        assert startup["periodSeconds"] * startup["failureThreshold"] == 120
        # Workspace Pods are not restarted in place: a failed start ends the
        # Pod and the provisioner's own handling takes over.
        assert manifest["spec"]["restartPolicy"] == "Never"


class TestNetworkTierResolution:
    """_resolve_network_tier: the job's or session's network, or no Pod.

    The label it returns selects the Pod's NetworkPolicy, so it never guesses:
    every failure is one typed error, and the caller retries later.
    """

    @staticmethod
    def _provisioner(**db_answer):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        mock_db = MagicMock()
        mock_db.get_workspace_network_tier = AsyncMock(**db_answer)
        provisioner._db = mock_db
        return provisioner, mock_db

    @pytest.mark.asyncio
    async def test_no_database_is_no_network(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner
        from orchestrator.services.workspace_lifecycle import (
            WorkspaceNetworkUnavailable,
        )

        provisioner = ContainerProvisioner()
        # _db starts as None: no connect() call here.
        with pytest.raises(WorkspaceNetworkUnavailable):
            await provisioner._resolve_network_tier("any-id", kind="job")

    @pytest.mark.asyncio
    async def test_a_missing_row_is_no_network(self):
        from orchestrator.services.workspace_lifecycle import (
            WorkspaceNetworkUnavailable,
        )

        provisioner, mock_db = self._provisioner(return_value=None)
        with pytest.raises(WorkspaceNetworkUnavailable, match="no such job"):
            await provisioner._resolve_network_tier("job-id", kind="job")
        mock_db.get_workspace_network_tier.assert_awaited_once_with("job-id", "job")

    @pytest.mark.asyncio
    async def test_returns_resolved_tier(self):
        """The row's effective network is the tier emitted to the Pod label."""
        provisioner, mock_db = self._provisioner(return_value="home-allowed")

        tier = await provisioner._resolve_network_tier("thread-id", kind="thread")
        assert tier == "home-allowed"
        mock_db.get_workspace_network_tier.assert_awaited_once_with(
            "thread-id", "thread"
        )

    @pytest.mark.asyncio
    async def test_a_database_error_raises_instead_of_guessing(self):
        from orchestrator.services.workspace_lifecycle import (
            WorkspaceNetworkUnavailable,
        )

        provisioner, _ = self._provisioner(side_effect=RuntimeError("connection lost"))
        with pytest.raises(WorkspaceNetworkUnavailable, match="connection lost"):
            await provisioner._resolve_network_tier("job-id", kind="job")

    @pytest.mark.asyncio
    async def test_broken_chart_values_raise(self, monkeypatch):
        from orchestrator.services.workspace_lifecycle import (
            WorkspaceNetworkUnavailable,
        )

        monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", "{not json")
        provisioner, mock_db = self._provisioner(return_value="internet-only")
        with pytest.raises(WorkspaceNetworkUnavailable, match="WORKSPACE_NETWORK"):
            await provisioner._resolve_network_tier("job-id", kind="job")

    @pytest.mark.asyncio
    async def test_a_tier_the_installation_renders_no_policy_for_raises(
        self, monkeypatch
    ):
        """A Pod labelled with it would match no tier policy: refused, with
        admission's text."""
        from orchestrator.services.workspace_lifecycle import (
            WorkspaceNetworkUnavailable,
        )

        # The shipped chart before the third tier: no no-internet policy.
        monkeypatch.delenv("WORKSPACE_NETWORK_TIERS", raising=False)
        provisioner, _ = self._provisioner(return_value="no-internet")
        with pytest.raises(
            WorkspaceNetworkUnavailable,
            match="This installation has no `no-internet` network policy.",
        ):
            await provisioner._resolve_network_tier("job-id", kind="job")


class TestSecurityHardening:
    """Tests verifying workspace container security hardening (Phase 1).

    These tests ensure the pod manifest and container image enforce
    the security posture described in knowledge-base/knowledge/features/hardened_container.md.
    """

    @staticmethod
    def _build_manifest():
        """Helper to build a manifest with default params."""
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        return provisioner._build_pod_manifest(
            pod_name="workspace-test",
            owner=WorkspaceOwner.job("test-job-id"),
            image="test:latest",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            network_tier="internet-only",
        )

    def test_fuse_default_uses_privileged_container(self):
        """Default rclone/FUSE runtime needs privileged mode on k3d."""
        manifest = self._build_manifest()
        container = manifest["spec"]["containers"][0]
        sc = container.get("securityContext", {})
        assert sc.get("privileged") is True

    def test_no_host_namespaces(self):
        """Pod must not share host namespaces (network, PID, IPC)."""
        manifest = self._build_manifest()
        spec = manifest["spec"]
        assert spec.get("hostNetwork") is not True
        assert spec.get("hostPID") is not True
        assert spec.get("hostIPC") is not True

    def test_only_fuse_host_path_volume(self):
        """/dev/fuse is the only hostPath volume allowed by default."""
        manifest = self._build_manifest()
        for vol in manifest["spec"]["volumes"]:
            if "hostPath" not in vol:
                continue
            assert vol["name"] == "dev-fuse"
            assert vol["hostPath"] == {"path": "/dev/fuse", "type": "CharDevice"}

    def test_capabilities_drop_all(self):
        """Container must drop ALL capabilities before adding specific ones."""
        manifest = self._build_manifest()
        container_sc = manifest["spec"]["containers"][0]["securityContext"]
        assert container_sc["capabilities"]["drop"] == ["ALL"]

    def test_only_sshd_and_fuse_capabilities_added(self):
        """Only SSHD essentials plus FUSE mount support are added back."""
        manifest = self._build_manifest()
        container_sc = manifest["spec"]["containers"][0]["securityContext"]
        added = set(container_sc["capabilities"]["add"])
        # Exact expected set — nothing more, nothing less
        expected = {
            "CHOWN",
            "DAC_OVERRIDE",
            "FOWNER",
            "SETGID",
            "SETUID",
            "NET_BIND_SERVICE",
            "SYS_CHROOT",
            "KILL",
            "AUDIT_WRITE",
            "SYS_ADMIN",
        }
        assert added == expected, f"Unexpected capabilities: {added - expected}"

    def test_unrelated_dangerous_capabilities_excluded(self):
        """Only the FUSE-required elevated capability is added."""
        manifest = self._build_manifest()
        container_sc = manifest["spec"]["containers"][0]["securityContext"]
        added = set(container_sc["capabilities"]["add"])
        dangerous = {
            "NET_RAW",
            "SYS_PTRACE",
            "MKNOD",
            "DAC_READ_SEARCH",
            "SYS_RAWIO",
            "SYS_MODULE",
            "SYS_BOOT",
        }
        overlap = added & dangerous
        assert not overlap, f"Dangerous capabilities present: {overlap}"
        assert "SYS_ADMIN" in added

    def test_fuse_can_be_disabled(self):
        """Restricted clusters can opt out of the FUSE runtime profile."""
        with patch.dict(os.environ, {"WORKSPACE_FUSE_ENABLED": "false"}):
            from orchestrator.services.container_provisioner import ContainerProvisioner

            provisioner = ContainerProvisioner()
            manifest = provisioner._build_pod_manifest(
                pod_name="workspace-test",
                owner=WorkspaceOwner.job("test-job-id"),
                image="test:latest",
                cpu="500m",
                memory="1Gi",
                cpu_limit="2000m",
                memory_limit="4Gi",
                network_tier="internet-only",
            )

        container = manifest["spec"]["containers"][0]
        added = set(container["securityContext"]["capabilities"]["add"])
        volumes = {v["name"]: v for v in manifest["spec"]["volumes"]}
        mounts = {m["name"]: m for m in container["volumeMounts"]}
        assert "SYS_ADMIN" not in added
        assert "dev-fuse" not in volumes
        assert "dev-fuse" not in mounts
        assert container["securityContext"].get("privileged") is not True
        assert manifest["spec"]["securityContext"]["seccompProfile"]["type"] == (
            "RuntimeDefault"
        )

    def test_fuse_privileged_profile_can_be_disabled(self):
        """Clusters that support non-privileged FUSE can keep the narrower profile."""
        with patch.dict(os.environ, {"WORKSPACE_FUSE_PRIVILEGED": "false"}):
            from orchestrator.services.container_provisioner import ContainerProvisioner

            provisioner = ContainerProvisioner()
            manifest = provisioner._build_pod_manifest(
                pod_name="workspace-test",
                owner=WorkspaceOwner.job("test-job-id"),
                image="test:latest",
                cpu="500m",
                memory="1Gi",
                cpu_limit="2000m",
                memory_limit="4Gi",
                network_tier="internet-only",
            )

        container = manifest["spec"]["containers"][0]
        added = set(container["securityContext"]["capabilities"]["add"])
        volumes = {v["name"]: v for v in manifest["spec"]["volumes"]}
        assert "SYS_ADMIN" in added
        assert "dev-fuse" in volumes
        assert container["securityContext"].get("privileged") is not True
        assert manifest["spec"]["securityContext"]["seccompProfile"]["type"] == (
            "RuntimeDefault"
        )

    def test_fuse_default_uses_unconfined_seccomp(self):
        """Default rclone/FUSE runtime relaxes seccomp for FUSE mounts."""
        manifest = self._build_manifest()
        pod_sc = manifest["spec"]["securityContext"]
        assert pod_sc["seccompProfile"]["type"] == "Unconfined"

    def test_single_container_only(self):
        """Pod must have exactly one container (no sidecars with elevated privs)."""
        manifest = self._build_manifest()
        assert len(manifest["spec"]["containers"]) == 1

    def test_workspace_data_defaults_to_emptydir_without_a_claim(self):
        """A manifest built with no PVC gets emptyDir — the flag-off default.

        NOT a statement that workspace storage must be ephemeral: under
        ``WORKSPACE_PVC_ENABLED`` both jobs and sessions are PVC-backed and the
        builder mounts the claim instead (see TestCreateWorkspacePvc). The
        security posture this class pins is about privilege and host access, and
        is indifferent to which of the two volume kinds is mounted; what it does
        pin is that a workspace never silently gets *some other* volume source
        when the caller asked for no claim.
        """
        manifest = self._build_manifest()
        volumes = {v["name"]: v for v in manifest["spec"]["volumes"]}
        assert "emptyDir" in volumes["workspace-data"]
        assert "persistentVolumeClaim" not in volumes["workspace-data"]

    def test_ssh_key_volume_is_readonly(self):
        """SSH key volume mount must be read-only."""
        manifest = self._build_manifest()
        container = manifest["spec"]["containers"][0]
        mounts = {m["name"]: m for m in container["volumeMounts"]}
        assert mounts["ssh-pubkey"]["readOnly"] is True

    def test_ssh_key_staged_not_direct(self):
        """SSH key must mount to staging path, not directly to authorized_keys.

        Direct mount results in root-owned authorized_keys which breaks
        OpenSSH StrictModes. The entrypoint copies with correct ownership.
        """
        manifest = self._build_manifest()
        container = manifest["spec"]["containers"][0]
        mounts = {m["name"]: m for m in container["volumeMounts"]}
        mount_path = mounts["ssh-pubkey"]["mountPath"]
        assert mount_path == "/tmp/ssh-pubkey"
        assert ".ssh/authorized_keys" not in mount_path

    def test_restart_policy_never(self):
        """Pod must not restart (ephemeral — created per-job, deleted after)."""
        manifest = self._build_manifest()
        assert manifest["spec"]["restartPolicy"] == "Never"


class TestDockerfileHardening:
    """Static analysis tests for workspace Dockerfile and entrypoint.

    These verify the image itself enforces security, independent of K8s.
    """

    @staticmethod
    def _read_file(path):
        import pathlib

        return pathlib.Path(path).read_text()

    def test_dockerfile_no_sudo_package(self):
        """Dockerfile must not install the sudo package."""
        content = self._read_file("docker/Dockerfile.workspace")
        lines = content.splitlines()
        for line in lines:
            stripped = line.strip()
            # Skip comments
            if stripped.startswith("#"):
                continue
            # Check apt-get install lines for 'sudo' as a standalone package
            if "apt-get install" in stripped or (
                stripped.endswith("\\") and not stripped.startswith("#")
            ):
                # Look for 'sudo' as a standalone word (not 'pseudo' or 'libsudo')
                tokens = stripped.replace("\\", "").split()
                assert "sudo" not in tokens, (
                    "sudo package found in Dockerfile apt-get install"
                )

    def test_dockerfile_no_sudoers_entry(self):
        """Dockerfile must not create a sudoers entry."""
        content = self._read_file("docker/Dockerfile.workspace")
        assert "NOPASSWD" not in content
        assert "sudoers.d" not in content

    def test_dockerfile_no_sudo_commands(self):
        """Dockerfile must not use sudo in RUN commands (uses su -c instead)."""
        content = self._read_file("docker/Dockerfile.workspace")
        lines = content.splitlines()
        for i, line in enumerate(lines, 1):
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            if stripped.startswith("RUN") or (
                stripped and not stripped.startswith("#") and "sudo " in stripped
            ):
                # Allow the comment about sudo being excluded
                if "intentionally excluded" in stripped:
                    continue
                assert "sudo " not in stripped, (
                    f"Line {i}: sudo command found in Dockerfile: {stripped}"
                )

    def test_dockerfile_has_user_writable_pip(self):
        """pip may install for the agent; as a non-root user it uses ~/.local."""
        content = self._read_file("docker/Dockerfile.workspace")
        assert "PIP_BREAK_SYSTEM_PACKAGES=1" in content
        assert "PIP_TARGET" not in content

    def test_dockerfile_has_user_writable_npm(self):
        """Dockerfile must set npm_config_prefix for user-space npm installs."""
        content = self._read_file("docker/Dockerfile.workspace")
        assert "npm_config_prefix=" in content

    def test_dockerfile_creates_local_dirs(self):
        """Dockerfile must pre-create .local, .npm-global, .cache directories."""
        content = self._read_file("docker/Dockerfile.workspace")
        assert ".local/bin" in content
        assert ".npm-global" in content
        assert ".cache" in content

    def test_entrypoint_copies_ssh_key(self):
        """Entrypoint must copy SSH key from staging path to /etc/ssh/authorized_keys/."""
        content = self._read_file("docker/workspace-entrypoint.sh")
        assert "/tmp/ssh-pubkey" in content
        assert "/etc/ssh/authorized_keys/agent-host" in content

    def test_entrypoint_does_not_run_as_user(self):
        """Entrypoint must run SSHD as root (required for user session management).

        sshd is launched directly by the (root) entrypoint and the container is
        anchored on it via `wait` (it is backgrounded before the state-sentinel
        wait, not `exec`-ed as PID 1). code-server is the only thing dropped to
        the unprivileged agent-host user via su -c.
        """
        content = self._read_file("docker/workspace-entrypoint.sh")
        # sshd is launched directly — runs as root, never wrapped in su.
        assert "/usr/sbin/sshd -D" in content
        assert "agent-host -c" in content
        # The only su -c drop is for code-server; sshd must not run under su.
        for line in content.splitlines():
            if "agent-host -c" in line:
                assert "sshd" not in line, (
                    f"sshd must run as root, not under su: {line!r}"
                )

    def test_entrypoint_tags_code_server_and_terminal_descendants(self):
        content = self._read_file("docker/workspace-entrypoint.sh")
        assert "SRW_WORKSPACE_OWNER_ID" in content
        assert "SRW_WORKSPACE_RUNTIME_UID" in content
        assert 'export SRW_WORKSPACE_PROCESS_TAG="v1:' in content
        assert (
            'CODE_SERVER_PROCESS_PREFIX="exec env SRW_WORKSPACE_PROCESS_TAG=' in content
        )

    def _entrypoint_authority_prefix(self) -> str:
        content = self._read_file("docker/workspace-entrypoint.sh")
        return content.split(
            "# ---------------------------------------------------------------------------\n# 1.",
            maxsplit=1,
        )[0]

    def test_legacy_entrypoint_without_authority_remains_untagged(self):
        script = self._entrypoint_authority_prefix()
        completed = subprocess.run(
            [
                "bash",
                "-c",
                script + '\nprintf "%s" "${SRW_WORKSPACE_PROCESS_TAG-unset}"',
            ],
            env={"PATH": os.environ.get("PATH", "")},
            text=True,
            capture_output=True,
            check=False,
        )

        assert completed.returncode == 0
        assert completed.stdout == "unset"

    def test_entrypoint_refuses_partial_process_authority(self):
        script = self._entrypoint_authority_prefix()
        completed = subprocess.run(
            ["bash", "-c", script],
            env={
                "PATH": os.environ.get("PATH", ""),
                "SRW_WORKSPACE_OWNER_KIND": "session",
            },
            text=True,
            capture_output=True,
            check=False,
        )

        assert completed.returncode == 78

    def test_entrypoint_exports_complete_process_authority(self):
        script = self._entrypoint_authority_prefix()
        owner = "11111111-1111-4111-8111-111111111111"
        runtime = "22222222-2222-4222-8222-222222222222"
        completed = subprocess.run(
            ["bash", "-c", script + '\nprintf "%s" "$SRW_WORKSPACE_PROCESS_TAG"'],
            env={
                "PATH": os.environ.get("PATH", ""),
                "SRW_WORKSPACE_OWNER_KIND": "session",
                "SRW_WORKSPACE_OWNER_ID": owner,
                "SRW_WORKSPACE_RUNTIME_UID": runtime,
            },
            text=True,
            capture_output=True,
            check=False,
        )

        assert completed.returncode == 0
        assert completed.stdout == f"v1:session:{owner}:{runtime}"

    @pytest.mark.parametrize(
        "malformed",
        [
            "deadbeef-",
            "deadbeef-1111-4111-8111-11111111111",
            "deadbeef-1111-4111-8111-1111111111111",
            "deadbeef-1111-4111-8111-11111111111g",
            "DEADBEEF-1111-4111-8111-111111111111",
        ],
    )
    def test_entrypoint_refuses_noncanonical_process_authority(self, malformed):
        script = self._entrypoint_authority_prefix()
        canonical = "11111111-1111-4111-8111-111111111111"
        for owner, runtime in (
            (malformed, canonical),
            (canonical, malformed),
        ):
            completed = subprocess.run(
                ["bash", "-c", script],
                env={
                    "PATH": os.environ.get("PATH", ""),
                    "SRW_WORKSPACE_OWNER_KIND": "session",
                    "SRW_WORKSPACE_OWNER_ID": owner,
                    "SRW_WORKSPACE_RUNTIME_UID": runtime,
                },
                text=True,
                capture_output=True,
                check=False,
            )
            assert completed.returncode == 78


class _CreationReservationDBDouble:
    """Minimal real-class creation ledger used by provisioner unit tests."""

    def _init_creation_reservation(self):
        self._creation_reservation = None

    async def job_workspace_claim_is_foreign(self, job_id, *, pvc_uid, made_by=None):
        return False  # no record of the job names another claim

    async def reserve_managed_repository_workspace_creation(self, owner_id, **kwargs):
        claimant = kwargs["claimant"]
        if self._creation_reservation is None:
            self._creation_reservation = {
                "id": "33333333-3333-4333-8333-333333333333",
                "owner_id": owner_id,
                "owner_kind": kwargs["owner_kind"],
                "scope": kwargs["scope"],
                "reservation_generation": 1,
                "claim_token": 1,
                "claimed_by": claimant,
                "operation_kind": kwargs.get("operation_kind", "create"),
                "desired_manifest_digest": kwargs.get(
                    "desired_manifest_digest", "0" * 64
                ),
                "external_effects": {},
                "phase": "reserved",
                "runtime_incarnation": None,
                "external_mutation_started_at": None,
                "settled_at": None,
                "cancel_requested_at": None,
            }
        if self._creation_reservation["claimed_by"] != claimant:
            return None
        return dict(self._creation_reservation)

    @asynccontextmanager
    async def workspace_runtime_mutation_lock(self, *_args, **_kwargs):
        yield True

    async def begin_managed_repository_workspace_creation_effect(
        self, _owner_id, **kwargs
    ):
        if not self._creation_claim_matches(kwargs):
            return None
        self._creation_reservation["phase"] = "mutating"
        self._creation_reservation["external_mutation_started_at"] = "now"
        self._creation_reservation["external_effects"][kwargs["resource_kind"]] = {
            "issued_at": "now",
            "observed_uid": None,
        }
        return dict(self._creation_reservation)

    async def mark_managed_repository_workspace_creation_started(
        self, _owner_id, **kwargs
    ):
        if not self._creation_claim_matches(kwargs):
            return None
        self._creation_reservation["phase"] = "mutating"
        self._creation_reservation["external_mutation_started_at"] = "now"
        return dict(self._creation_reservation)

    async def managed_repository_workspace_creation_claim_is_current(
        self, _owner_id, **kwargs
    ):
        return self._creation_claim_matches(kwargs)

    async def authorize_managed_repository_workspace_creation_runtime(
        self, _owner_id, **kwargs
    ):
        if not self._creation_claim_matches(kwargs):
            return False
        runtime = kwargs["runtime_incarnation"]
        current = self._creation_reservation.get("runtime_incarnation")
        if current not in {None, runtime}:
            return False
        self._creation_reservation["runtime_incarnation"] = runtime
        self._creation_reservation["pod_uid"] = runtime
        self._creation_reservation["phase"] = "runtime_bound"
        return True

    async def record_managed_repository_workspace_creation_resource(
        self, _owner_id, **kwargs
    ):
        return self._creation_claim_matches(kwargs)

    async def record_managed_repository_workspace_creation_resources(
        self, _owner_id, **kwargs
    ):
        return self._creation_claim_matches(kwargs)

    async def settle_managed_repository_workspace_creation_reservation(
        self, _owner_id, **kwargs
    ):
        if not self._creation_claim_matches(kwargs):
            return False
        self._creation_reservation["phase"] = "settled"
        self._creation_reservation["settled_at"] = "now"
        return True

    async def abort_managed_repository_workspace_creation_reservation(
        self, _owner_id, **kwargs
    ):
        if not self._creation_claim_matches(kwargs):
            return False
        self._creation_reservation["phase"] = "aborted"
        self._creation_reservation["settled_at"] = "now"
        return True

    def _creation_claim_matches(self, kwargs):
        row = self._creation_reservation
        return bool(
            row
            and row.get("settled_at") is None
            and int(row["reservation_generation"])
            == int(kwargs["reservation_generation"])
            and row["claimed_by"] == kwargs["claimant"]
            and int(row["claim_token"]) == int(kwargs["claim_token"])
        )


class _PendingCleanupDB:
    def __init__(self, rows):
        self.rows = rows

    async def list_pending_managed_repository_workspace_cleanup_intents(self, *, limit):
        return list(self.rows[:limit])


@pytest.mark.asyncio
@pytest.mark.parametrize("contender", ("cancel", "reconcile"))
async def test_workspace_mutation_guard_blocks_cancel_and_reconcile(contender):
    class _GuardDB:
        def __init__(self):
            self.lock = asyncio.Lock()
            self.cancel_called = asyncio.Event()

        @asynccontextmanager
        async def workspace_runtime_mutation_lock(self, *_args, **_kwargs):
            async with self.lock:
                yield True

        async def request_managed_repository_workspace_creation_cancellation(
            self, *_args, **_kwargs
        ):
            self.cancel_called.set()
            return None

    from orchestrator.services.container_provisioner import (
        ContainerProvisioner,
        WorkspaceCleanupOutcome,
    )

    owner = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    provisioner = ContainerProvisioner()
    provisioner._db = _GuardDB()
    provisioner._k8s_available = True
    provisioner._reconcile_workspace_cleanup_intent_guarded = AsyncMock(
        return_value=WorkspaceCleanupOutcome("retryable", 0)
    )

    async with provisioner._workspace_mutation_guard(
        owner, scope="workspace_container"
    ) as held:
        assert held
        if contender == "cancel":
            task = asyncio.create_task(
                provisioner.request_workspace_creation_cancellation(
                    owner,
                    target_disposition="deleted",
                    reclaim_shared_resources=False,
                )
            )
        else:
            task = asyncio.create_task(
                provisioner.reconcile_workspace_cleanup_intent(
                    owner,
                    expected_runtime_incarnation=(
                        "11111111-1111-4111-8111-111111111111"
                    ),
                )
            )
        await asyncio.sleep(0)
        assert not task.done()

    await task
    if contender == "cancel":
        assert provisioner._db.cancel_called.is_set()
    else:
        provisioner._reconcile_workspace_cleanup_intent_guarded.assert_awaited_once()


@pytest.mark.asyncio
async def test_automatic_cleanup_inventory_failure_precedes_cancellation():
    class _UnsafeInventoryDB(_StrictCreationDB):
        async def managed_repository_workspace_cleanup_activation_inventory(self):
            return {
                "managed_runtime_count": 1,
                "unannotated_runtime_count": 1,
                "ambiguous_effect_count": 0,
                "safe": False,
            }

    from orchestrator.services.container_provisioner import ContainerProvisioner

    provisioner = ContainerProvisioner()
    provisioner._db = _UnsafeInventoryDB()
    provisioner._k8s_available = True
    provisioner._workspace_cleanup_reconciliation_enabled = True
    provisioner.request_workspace_creation_cancellation = AsyncMock()

    assert (
        await provisioner.prepare_workspace_cleanup_intent(
            WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
            expected_runtime_incarnation="11111111-1111-4111-8111-111111111111",
            target_disposition="deleted",
            reclaim_shared_resources=False,
            admission_source="automatic",
        )
        is None
    )
    provisioner.request_workspace_creation_cancellation.assert_not_awaited()


@pytest.mark.asyncio
async def test_refused_idle_cleanup_does_not_request_earlier_creation_cancellation():
    from orchestrator.services.container_provisioner import ContainerProvisioner

    class IdleRefusalDB:
        idle_precondition = False

        async def managed_repository_workspace_cleanup_activation_inventory(self):
            return {"safe": True}

        async def prepare_managed_repository_workspace_cleanup_intent(
            self, _owner, **kwargs
        ):
            self.idle_precondition = kwargs.get("require_idle_owner", False)
            return None

    provisioner = ContainerProvisioner()
    provisioner._db = IdleRefusalDB()
    provisioner._k8s_available = True
    provisioner._workspace_cleanup_reconciliation_enabled = True
    provisioner.request_workspace_creation_cancellation = AsyncMock(return_value=None)
    assert (
        await provisioner.prepare_workspace_cleanup_intent(
            WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"),
            expected_runtime_incarnation="11111111-1111-4111-8111-111111111111",
            target_disposition="deleted",
            reclaim_shared_resources=False,
            admission_source="automatic",
            require_idle_owner=True,
        )
        is None
    )
    assert provisioner._db.idle_precondition is True
    provisioner.request_workspace_creation_cancellation.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_idle_release_settle_is_answered_only_by_the_database_fence():
    from orchestrator.services.container_provisioner import ContainerProvisioner

    release = ("33333333-3333-4333-8333-333333333333", 4)

    class FencedDB:
        fence = "not asked"

        async def get_managed_repository_workspace_cleanup_intent(
            self, _owner, **_kwargs
        ):
            # An earlier captured intent for the same Pod and disposition.
            return {
                "id": "earlier",
                "resources_captured_at": "2026-12-02T00:00:00+00:00",
                "target_disposition": "suspended",
                "reclaim_shared_resources": False,
            }

        async def prepare_managed_repository_workspace_cleanup_intent(
            self, _owner, **kwargs
        ):
            self.fence = kwargs.get("expected_idle_release")
            return None

    provisioner = ContainerProvisioner()
    provisioner._db = FencedDB()
    provisioner._k8s_available = True
    provisioner.request_workspace_creation_cancellation = AsyncMock(return_value=None)
    arguments = {
        "expected_runtime_incarnation": _TEST_POD_UID,
        "target_disposition": "suspended",
        "reclaim_shared_resources": False,
    }
    owner = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")

    # Without the fence the earlier intent is answered at once.
    earlier = await provisioner.prepare_workspace_cleanup_intent(owner, **arguments)
    assert earlier["id"] == "earlier"
    assert provisioner._db.fence == "not asked"

    # With it, the database decides, and no creation is cancelled before.
    assert (
        await provisioner.prepare_workspace_cleanup_intent(
            owner, **arguments, expected_idle_release=release
        )
        is None
    )
    assert provisioner._db.fence == release
    provisioner.request_workspace_creation_cancellation.assert_not_awaited()


class _PerOwnerInventoryDB:
    """Inventory with legacy rows elsewhere plus the per-owner query."""

    def __init__(self, *, ambiguous=0, owner_unannotated=False, safe=False):
        self.ambiguous = ambiguous
        self.owner_unannotated = owner_unannotated
        self.safe = safe
        self.owner_queries: list[tuple[str, str, str]] = []

    async def managed_repository_workspace_cleanup_activation_inventory(self):
        return {
            "managed_runtime_count": 3,
            "unannotated_runtime_count": 0 if self.safe else 2,
            "ambiguous_effect_count": self.ambiguous,
            "safe": self.safe,
        }

    async def managed_repository_workspace_runtime_is_unannotated(
        self, owner_id, *, owner_kind, scope
    ):
        self.owner_queries.append((owner_id, owner_kind, scope))
        return self.owner_unannotated


def _gated_provisioner(db, *, enabled=True):
    from orchestrator.services.container_provisioner import ContainerProvisioner

    provisioner = ContainerProvisioner()
    provisioner._db = db
    provisioner._k8s_available = True
    provisioner._workspace_cleanup_reconciliation_enabled = enabled
    return provisioner


@pytest.mark.asyncio
async def test_annotated_owner_is_admitted_despite_legacy_rows_elsewhere():
    db = _PerOwnerInventoryDB()
    provisioner = _gated_provisioner(db)
    job = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    session = WorkspaceOwner.session("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")

    assert await provisioner._workspace_cleanup_automatic_admission_is_safe(job)
    assert await provisioner._workspace_cleanup_automatic_admission_is_safe(
        job, scope="ide"
    )
    assert await provisioner._workspace_cleanup_automatic_admission_is_safe(session)
    assert db.owner_queries == [
        (job.id, "job", "workspace_container"),
        (job.id, "job", "ide"),
        (session.id, "thread", "workspace_container"),
    ]


@pytest.mark.asyncio
async def test_unannotated_owner_is_refused_its_own_automatic_cleanup():
    provisioner = _gated_provisioner(_PerOwnerInventoryDB(owner_unannotated=True))
    owner = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    provisioner.request_workspace_creation_cancellation = AsyncMock()

    assert not await provisioner._workspace_cleanup_automatic_admission_is_safe(owner)
    assert (
        await provisioner.prepare_workspace_cleanup_intent(
            owner,
            expected_runtime_incarnation="11111111-1111-4111-8111-111111111111",
            target_disposition="deleted",
            reclaim_shared_resources=False,
            admission_source="automatic",
        )
        is None
    )
    provisioner.request_workspace_creation_cancellation.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("ambiguous", [1, None])
async def test_any_ambiguous_creation_effect_refuses_every_owner(ambiguous):
    db = _PerOwnerInventoryDB(ambiguous=ambiguous)
    provisioner = _gated_provisioner(db)
    owner = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")

    assert not await provisioner._workspace_cleanup_automatic_admission_is_safe(owner)
    assert db.owner_queries == []


@pytest.mark.asyncio
async def test_ownerless_admission_keeps_the_whole_inventory():
    provisioner = _gated_provisioner(_PerOwnerInventoryDB())
    assert not await provisioner._workspace_cleanup_automatic_admission_is_safe()
    clean = _gated_provisioner(_PerOwnerInventoryDB(safe=True))
    assert await clean._workspace_cleanup_automatic_admission_is_safe()


@pytest.mark.asyncio
async def test_clean_inventory_admits_without_the_owner_query():
    db = _PerOwnerInventoryDB(safe=True, owner_unannotated=True)
    provisioner = _gated_provisioner(db)
    owner = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    assert await provisioner._workspace_cleanup_automatic_admission_is_safe(owner)
    assert db.owner_queries == []


@pytest.mark.asyncio
async def test_dark_flag_refuses_an_annotated_owner():
    db = _PerOwnerInventoryDB(safe=True)
    provisioner = _gated_provisioner(db, enabled=False)
    owner = WorkspaceOwner.job("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
    assert not await provisioner._workspace_cleanup_automatic_admission_is_safe(owner)


@pytest.mark.asyncio
async def test_dark_reconciler_finishes_every_committed_generation():
    """The rollout flag gates discovery, not crash recovery already committed."""

    from orchestrator.services.container_provisioner import (
        ContainerProvisioner,
        WorkspaceCleanupOutcome,
    )

    job_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    runtime = "11111111-1111-4111-8111-111111111111"
    current = {
        "owner_id": job_id,
        "owner_kind": "job",
        "scope": "workspace_container",
        "runtime_incarnation": runtime,
        "intent_generation": 1,
        "intent_source": "current",
    }
    historical = {
        **current,
        "intent_generation": 2,
        "intent_source": "historical",
    }
    provisioner = ContainerProvisioner()
    provisioner._db = _PendingCleanupDB([current, historical])
    provisioner._k8s_available = True
    provisioner._workspace_cleanup_reconciliation_enabled = False
    provisioner.reconcile_pending_workspace_creation_reservations = AsyncMock(
        return_value={"handed_off": 0, "aborted": 1, "retryable": 0}
    )
    provisioner._reconcile_stale_or_orphan_workspace_finalizers = AsyncMock()
    provisioner.reconcile_workspace_cleanup_intent = AsyncMock(
        return_value=WorkspaceCleanupOutcome("settled", 1)
    )

    result = await provisioner.reconcile_pending_workspace_cleanup_intents(limit=10)

    assert result == {"settled": 2, "superseded": 0, "retryable": 0}
    provisioner.reconcile_pending_workspace_creation_reservations.assert_awaited_once_with(
        limit=10
    )
    provisioner._reconcile_stale_or_orphan_workspace_finalizers.assert_not_awaited()
    assert provisioner.reconcile_workspace_cleanup_intent.await_count == 2
    cleanup_call = provisioner.reconcile_workspace_cleanup_intent.await_args_list[0]
    assert cleanup_call.args[0].kind == "job"
    assert cleanup_call.args[0].id == job_id
    assert cleanup_call.kwargs == {
        "expected_runtime_incarnation": runtime,
        "intent_generation": 1,
        "respect_end_snapshot_hold": True,
    }


@pytest.mark.asyncio
async def test_a_provisioner_that_was_never_connected_says_so(caplog):
    """A Delete of the job answers 503 then, and only the log can say why."""
    from orchestrator.services.container_provisioner import ContainerProvisioner

    job = str(uuid4())
    with caplog.at_level("WARNING", "orchestrator.services.container_provisioner"):
        assert not await ContainerProvisioner().reclaim_kept_job_volume(
            WorkspaceOwner.job(job), without_save=True
        )
    [line] = [record.getMessage() for record in caplog.records]
    assert job in line and "not connected" in line


@pytest.mark.asyncio
async def test_a_guard_wait_that_times_out_does_not_stop_the_other_intents(caplog):
    """A request that holds one owner's guard longer than the pass waits for
    it costs that owner a pass, not every intent listed after it."""
    import logging

    from orchestrator.services.container_provisioner import (
        ContainerProvisioner,
        WorkspaceCleanupOutcome,
    )

    held = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    free = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
    intents = [
        {
            "owner_id": owner_id,
            "owner_kind": "job",
            "scope": "workspace_container",
            "runtime_incarnation": "11111111-1111-4111-8111-111111111111",
            "intent_generation": 1,
            "intent_source": "current",
        }
        for owner_id in (held, free)
    ]
    provisioner = ContainerProvisioner()
    provisioner._db = _PendingCleanupDB(intents)
    provisioner._k8s_available = True
    provisioner._workspace_cleanup_reconciliation_enabled = False
    provisioner.reconcile_pending_workspace_creation_reservations = AsyncMock(
        return_value={"handed_off": 0, "aborted": 0, "retryable": 0}
    )
    provisioner._reconcile_stale_or_orphan_workspace_finalizers = AsyncMock()

    async def reconcile(owner, **_kwargs):
        if owner.id == held:
            raise TimeoutError
        return WorkspaceCleanupOutcome("settled", 1)

    provisioner.reconcile_workspace_cleanup_intent = AsyncMock(side_effect=reconcile)

    with caplog.at_level(
        logging.INFO, logger="orchestrator.services.container_provisioner"
    ):
        result = await provisioner.reconcile_pending_workspace_cleanup_intents(limit=10)

    assert result == {"settled": 1, "superseded": 0, "retryable": 1}
    assert [
        call.args[0].id
        for call in provisioner.reconcile_workspace_cleanup_intent.await_args_list
    ] == [held, free]
    assert [
        record.getMessage()
        for record in caplog.records
        if "timed out" in record.getMessage()
    ] == [f"Workspace cleanup of job {held} timed out; it is retried on the next pass"]


@pytest.mark.asyncio
async def test_one_failing_creation_reconciliation_does_not_stop_the_others():
    """A generation whose reconciliation raises is retried later; the rest run.

    One such row used to abort every sweep before the cleanup intents ran.
    """
    from orchestrator.services.container_provisioner import ContainerProvisioner

    class _PendingCreationDB:
        async def list_pending_managed_repository_workspace_creation_reservations(
            self, *, limit
        ):
            return [
                {"id": "r1", "cancel_requested_at": "t"},
                {"id": "r2", "cancel_requested_at": "t"},
            ]

        async def claim_managed_repository_workspace_creation_reconciliation(
            self, reservation_id, *, claimant, lease_seconds
        ):
            return {"id": reservation_id}

    provisioner = ContainerProvisioner()
    provisioner._db = _PendingCreationDB()
    provisioner._k8s_available = True

    async def reconcile(reservation):
        if reservation["id"] == "r1":
            raise RuntimeError("projection refused")
        return "aborted"

    provisioner._reconcile_claimed_workspace_creation_reservation = AsyncMock(
        side_effect=reconcile
    )

    counts = await provisioner.reconcile_pending_workspace_creation_reservations(
        limit=25
    )

    assert counts == {"handed_off": 0, "aborted": 1, "retryable": 1}
    assert (
        provisioner._reconcile_claimed_workspace_creation_reservation.await_count == 2
    )


class TestCreateWorkspace:
    """Tests for workspace creation."""

    @pytest.mark.asyncio
    async def test_create_workspace_success(self):
        """Successful workspace creation provisions pod and waits for IP."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = _PinnedSessionContainerDB()

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        mock_core_api.read_namespaced_pod.side_effect = lambda **kw: (
            _pod_from_manifest(
                mock_core_api.create_namespaced_pod.call_args.kwargs["body"]
            )
        )
        provisioner._core_api = mock_core_api

        with patch.object(
            provisioner, "_wait_for_ready", new_callable=AsyncMock
        ) as mock_wait:
            mock_wait.return_value = "10.42.0.100"
            result = await provisioner.create_workspace(
                WorkspaceOwner.job("test-job-id-123456")
            )

        assert result is True
        # Verify pod was created
        mock_core_api.create_namespaced_pod.assert_called_once()
        # Verify context was updated (created + ready)
        assert provisioner._db.merge_workspace_container_context.call_count == 2
        context_updates = [
            call.args[1]
            for call in provisioner._db.merge_workspace_container_context.call_args_list
        ]
        assert [update["status"] for update in context_updates] == ["created", "ready"]
        assert all(update["provisioner"] == "k8s" for update in context_updates)

    @pytest.mark.asyncio
    async def test_create_workspace_not_available(self):
        """Returns False when K8s is not available."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = False

        result = await provisioner.create_workspace(
            WorkspaceOwner.job("test-job-id-123456")
        )
        assert result is False

    @pytest.mark.asyncio
    async def test_create_workspace_pod_name(self):
        """Pod name uses first 12 chars of job_id."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = _PinnedSessionContainerDB()

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        provisioner._core_api = mock_core_api

        with patch.object(
            provisioner, "_wait_for_ready", new_callable=AsyncMock
        ) as mock_wait:
            mock_wait.return_value = "10.42.0.100"
            await provisioner.create_workspace(
                WorkspaceOwner.job("abcdef123456-rest-of-uuid")
            )

        # Verify via the context update — pod_name should be workspace-abcdef12345
        context_calls = provisioner._db.merge_workspace_container_context.call_args_list
        first_call = context_calls[0]
        assert first_call[0][1]["pod_name"] == "workspace-abcdef123456"

    @pytest.mark.asyncio
    async def test_create_workspace_custom_resources(self):
        """Custom CPU/memory values are passed through."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = _PinnedSessionContainerDB()

        captured_body = {}

        def capture_create(**kwargs):
            captured_body.update(kwargs.get("body", {}))

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = capture_create
        provisioner._core_api = mock_core_api

        with patch.object(
            provisioner, "_wait_for_ready", new_callable=AsyncMock
        ) as mock_wait:
            mock_wait.return_value = "10.42.0.100"
            await provisioner.create_workspace(
                WorkspaceOwner.job("test-job-123456"),
                cpu="1000m",
                memory="2Gi",
                cpu_limit="4000m",
                memory_limit="8Gi",
            )

        container = captured_body["spec"]["containers"][0]
        assert container["resources"]["requests"]["cpu"] == "1000m"
        assert container["resources"]["requests"]["memory"] == "2Gi"
        assert container["resources"]["limits"]["cpu"] == "4000m"
        assert container["resources"]["limits"]["memory"] == "8Gi"

    @pytest.mark.asyncio
    async def test_create_workspace_failure_sets_failed_context(self):
        """Failed creation sets status to 'failed' in context."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = _PinnedSessionContainerDB()

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(
            side_effect=Exception("API error")
        )
        provisioner._core_api = mock_core_api

        result = await provisioner.create_workspace(
            WorkspaceOwner.job("test-job-123456")
        )

        assert result is False
        # Failure remains attached to the durable reservation.  Rewriting the
        # owner could reactivate a settled predecessor runtime.
        assert not any(
            call.args[1].get("status") == "failed"
            for call in provisioner._db.merge_workspace_container_context.call_args_list
        )


_SAVED_THREAD = "66666666-7777-4888-8999-aaaaaaaaaaaa"
_SAVED_GENERATION = "11111111-2222-4333-8444-555555555555"
_SAVED_RESERVATION = "33333333-3333-4333-8333-333333333333"


class _SavedWorkspaceDB:
    """The three records a Session's saved workspace is read from."""

    def __init__(self, *, predecessor=None, metadata=None, retained=None):
        self.predecessor = predecessor
        self.thread = {"metadata": metadata or {}}
        self.retained = retained
        self.reads = []

    async def get_stateless_thread_workspace_restore_predecessor(
        self, thread_id, *, generation
    ):
        self.reads.append(("predecessor", thread_id, generation))
        return self.predecessor

    async def get_thread(self, thread_id):
        self.reads.append(("thread", thread_id))
        return self.thread

    async def get_retained_initial_workspace_storage(self, thread_id):
        self.reads.append(("retained", thread_id))
        return self.retained


_SAVED_JOB = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"
_SAVED_RUNTIME = "44444444-5555-4666-8777-888888888888"
_SAVED_SUSPENSION = "55555555-6666-4777-8888-999999999999"
_HELD_JOB_WORKSPACE = {
    "status": "deleted",
    "provisioner": "k8s",
    "_runtime_incarnation": _SAVED_RUNTIME,
    "recovery_cleanup": {"phase": "settled"},
}
_LET_GO_JOB_WORKSPACE = {
    "status": "deleted",
    "provisioner": "k8s",
    "_runtime_incarnation": _SAVED_RUNTIME,
}
_SUSPENSION_READ = (
    "intent_by_id",
    _SAVED_SUSPENSION,
    _SAVED_JOB,
    "job",
    "workspace_container",
)
_JOB_READ = ("job", _SAVED_JOB)
_RECOVERY_STORAGE_READ = ("recovery_storage", _SAVED_JOB)
_LET_GO_INTENT_READ = (
    "intent",
    _SAVED_JOB,
    "job",
    "workspace_container",
    _SAVED_RUNTIME,
)


def _cleanup_intent(*, pvc_uid, policy="preserve", settled=True):
    """A cleanup intent's fields that say whether it counts."""
    return {
        "resource_policy": policy,
        "result_kind": "settled" if settled else None,
        "settled_at": "2026-12-07T00:00:00+00:00" if settled else None,
        "pvc_uid": pvc_uid,
    }


class _SavedJobWorkspaceDB:
    """The records a job's saved workspace is read from."""

    def __init__(
        self, *, intent=None, workspace=None, storage=None, context_as_text=False
    ):
        context = {} if workspace is None else {"workspace_container": workspace}
        self.job = {
            "id": _SAVED_JOB,
            "status": "paused",
            "context": json.dumps(context) if context_as_text else context,
        }
        self.intent = intent
        self.storage = storage
        self.reads = []

    async def get_managed_repository_workspace_cleanup_intent_by_id(
        self, intent_id, *, owner_id, owner_kind, scope
    ):
        self.reads.append(("intent_by_id", intent_id, owner_id, owner_kind, scope))
        return self.intent

    async def get_job(self, job_id):
        self.reads.append(("job", job_id))
        return self.job

    async def get_workspace_recovery_storage(self, job_id):
        self.reads.append(("recovery_storage", job_id))
        return self.storage

    async def get_managed_repository_workspace_cleanup_intent(
        self,
        owner_id,
        *,
        owner_kind,
        scope,
        runtime_incarnation,
        intent_generation=None,
    ):
        self.reads.append(("intent", owner_id, owner_kind, scope, runtime_incarnation))
        return self.intent


class TestRecreatedWorkspaceVolume:
    """A workspace that is brought back gets the kind of storage it was saved
    with; workspace.pvcEnabled decides only for a new workspace."""

    @staticmethod
    def _provisioner(monkeypatch, *, pvc_enabled, db=None):
        from orchestrator.services.container_provisioner import ContainerProvisioner
        from tests.test_sandbox_workspace_provisioner import stub_plan_inputs

        provisioner = ContainerProvisioner()
        provisioner._pvc_enabled = pvc_enabled
        provisioner._storage_class = "test-storage"
        provisioner._pvc_size = "10Gi"
        provisioner._db = db
        stub_plan_inputs(monkeypatch, provisioner)
        return provisioner

    @staticmethod
    def _profile():
        from orchestrator.services.sandbox_workspace_settings import (
            SandboxPodProfile,
        )

        return SandboxPodProfile(
            image="registry.example/team/workspace:1",
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            pull_policy=None,
            storage=None,
            fuse_enabled=False,
            fuse_privileged=False,
            templated=False,
        )

    @pytest.mark.asyncio
    async def test_creation_plan_takes_the_given_volume_over_the_setting(
        self, monkeypatch
    ):
        owner = WorkspaceOwner.session(_SAVED_THREAD)

        async def plan(*, setting, pvc_enabled):
            provisioner = self._provisioner(monkeypatch, pvc_enabled=setting)
            return await provisioner._workspace_creation_plan(
                owner,
                profile=self._profile(),
                stateless_creation_generation=_SAVED_GENERATION,
                pvc_enabled=pvc_enabled,
            )

        volume_with_setting_off = await plan(setting=False, pvc_enabled=True)
        no_volume_with_setting_on = await plan(setting=True, pvc_enabled=False)
        assert volume_with_setting_off["pvc"] == {
            "enabled": True,
            "size": "10Gi",
            "storage_class": "test-storage",
        }
        assert no_volume_with_setting_on["pvc"] == {
            "enabled": False,
            "size": None,
            "storage_class": None,
        }
        # A workspace's plan is the same under either setting, so a creation
        # continued after the setting changed keeps its reservation's digest.
        assert (
            volume_with_setting_off["digest"]
            == (await plan(setting=True, pvc_enabled=None))["digest"]
        )
        assert (
            no_volume_with_setting_on["digest"]
            == (await plan(setting=False, pvc_enabled=None))["digest"]
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("owner_kind", "operation_kind", "generation", "db", "expected"),
        [
            pytest.param(
                "session",
                "restore",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(predecessor={"pvc_uid": _TEST_RESOURCE_UID}),
                True,
                id="restore-predecessor-with-a-volume",
            ),
            pytest.param(
                "session",
                "restore",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(predecessor={"pvc_uid": None}),
                False,
                id="restore-predecessor-without-a-volume",
            ),
            pytest.param(
                "session",
                "restore",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(predecessor=None),
                None,
                id="restore-without-a-predecessor",
            ),
            pytest.param(
                "session",
                "create",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(
                    metadata={
                        "_workspace_binding": {
                            "backing_id": (
                                f"k8s-pvc:agent-workspaces:{_TEST_RESOURCE_UID}"
                            )
                        }
                    }
                ),
                True,
                id="create-bound-to-a-claim",
            ),
            pytest.param(
                "session",
                "create",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(
                    metadata={
                        "_workspace_binding": {
                            "backing_id": (f"k8s-pod:agent-workspaces:{_TEST_POD_UID}")
                        }
                    }
                ),
                False,
                id="create-bound-to-a-pod",
            ),
            pytest.param(
                "session",
                "create",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(
                    metadata={
                        "workspace_container": {
                            "status": "deleted",
                            "_creation_reservation_id": _SAVED_RESERVATION,
                        }
                    },
                    retained={"pvc_uid": _TEST_RESOURCE_UID},
                ),
                True,
                id="create-retained-initial-with-a-volume",
            ),
            pytest.param(
                "session",
                "create",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(
                    metadata={
                        "workspace_container": {
                            "status": "deleted",
                            "_creation_reservation_id": _SAVED_RESERVATION,
                        }
                    },
                    retained={"pvc_uid": None},
                ),
                False,
                id="create-retained-initial-without-a-volume",
            ),
            pytest.param(
                "session",
                "create",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(
                    metadata={"workspace_container": {"status": "pending"}},
                    retained={"pvc_uid": _TEST_RESOURCE_UID},
                ),
                None,
                id="create-new-session",
            ),
            pytest.param(
                "session",
                "restore",
                None,
                lambda: _SavedWorkspaceDB(predecessor={"pvc_uid": _TEST_RESOURCE_UID}),
                None,
                id="no-generation",
            ),
            pytest.param(
                "session",
                "restore",
                _SAVED_GENERATION,
                SimpleNamespace,
                None,
                id="a-store-without-these-reads",
            ),
            pytest.param(
                "job",
                "restore",
                _SAVED_GENERATION,
                lambda: _SavedWorkspaceDB(predecessor={"pvc_uid": _TEST_RESOURCE_UID}),
                None,
                id="a-job",
            ),
        ],
    )
    async def test_a_session_re_creation_follows_its_saved_workspace(
        self, monkeypatch, owner_kind, operation_kind, generation, db, expected
    ):
        store = db()
        provisioner = self._provisioner(monkeypatch, pvc_enabled=False, db=store)
        owner = (
            WorkspaceOwner.session(_SAVED_THREAD)
            if owner_kind == "session"
            else WorkspaceOwner.job(_SAVED_THREAD)
        )
        answer = await provisioner._recreated_workspace_volume(
            owner,
            operation_kind=operation_kind,
            stateless_creation_generation=generation,
            operation_id=generation,
        )
        assert answer is expected
        if expected is not None and operation_kind == "restore":
            assert store.reads == [("predecessor", _SAVED_THREAD, _SAVED_GENERATION)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("operation_kind", "operation_id", "db", "expected", "reads"),
        [
            pytest.param(
                "restore",
                _SAVED_SUSPENSION,
                lambda: _SavedJobWorkspaceDB(
                    intent=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID)
                ),
                True,
                [_SUSPENSION_READ],
                id="restore-suspension-with-a-volume",
            ),
            pytest.param(
                "restore",
                _SAVED_SUSPENSION,
                lambda: _SavedJobWorkspaceDB(intent=_cleanup_intent(pvc_uid=None)),
                False,
                [_SUSPENSION_READ],
                id="restore-suspension-without-a-volume",
            ),
            pytest.param(
                "restore",
                _SAVED_SUSPENSION,
                lambda: _SavedJobWorkspaceDB(
                    intent=_cleanup_intent(
                        pvc_uid=_TEST_RESOURCE_UID, policy="terminal_reclaim"
                    )
                ),
                None,
                [_SUSPENSION_READ],
                id="restore-terminal-reclaim",
            ),
            pytest.param(
                "restore",
                _SAVED_SUSPENSION,
                lambda: _SavedJobWorkspaceDB(
                    intent=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID, settled=False)
                ),
                None,
                [_SUSPENSION_READ],
                id="restore-unsettled",
            ),
            pytest.param(
                "restore",
                None,
                lambda: _SavedJobWorkspaceDB(
                    intent=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID)
                ),
                None,
                [],
                id="restore-without-an-operation",
            ),
            pytest.param(
                "create",
                None,
                lambda: _SavedJobWorkspaceDB(
                    workspace=_HELD_JOB_WORKSPACE,
                    storage={"pvc_uid": _TEST_RESOURCE_UID},
                ),
                True,
                [_JOB_READ, _RECOVERY_STORAGE_READ],
                id="recovery-with-a-volume",
            ),
            pytest.param(
                "create",
                None,
                lambda: _SavedJobWorkspaceDB(
                    workspace=_HELD_JOB_WORKSPACE, storage={"pvc_uid": None}
                ),
                False,
                [_JOB_READ, _RECOVERY_STORAGE_READ],
                id="recovery-without-a-volume",
            ),
            pytest.param(
                "create",
                None,
                # The held runtime's own cleanup counts, but a recovery
                # follows its retained storage only.
                lambda: _SavedJobWorkspaceDB(
                    workspace=_HELD_JOB_WORKSPACE,
                    storage=None,
                    intent=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID),
                ),
                None,
                [_JOB_READ, _RECOVERY_STORAGE_READ],
                id="recovery-without-retained-storage",
            ),
            pytest.param(
                "create",
                None,
                lambda: _SavedJobWorkspaceDB(
                    workspace=_LET_GO_JOB_WORKSPACE,
                    intent=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID),
                    context_as_text=True,
                ),
                True,
                [_JOB_READ, _LET_GO_INTENT_READ],
                id="let-go-with-a-volume",
            ),
            pytest.param(
                "create",
                None,
                lambda: _SavedJobWorkspaceDB(
                    workspace=_LET_GO_JOB_WORKSPACE,
                    intent=_cleanup_intent(pvc_uid=None),
                ),
                False,
                [_JOB_READ, _LET_GO_INTENT_READ],
                id="let-go-without-a-volume",
            ),
            pytest.param(
                "create",
                None,
                lambda: _SavedJobWorkspaceDB(
                    workspace=_LET_GO_JOB_WORKSPACE,
                    intent=_cleanup_intent(
                        pvc_uid=_TEST_RESOURCE_UID, policy="terminal_reclaim"
                    ),
                ),
                None,
                [_JOB_READ, _LET_GO_INTENT_READ],
                id="let-go-terminal-reclaim",
            ),
            pytest.param(
                "create",
                None,
                lambda: _SavedJobWorkspaceDB(
                    workspace={"status": "deleted", "provisioner": "k8s"},
                    intent=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID),
                ),
                None,
                [_JOB_READ],
                id="no-runtime",
            ),
            pytest.param(
                "create",
                None,
                SimpleNamespace,
                None,
                None,
                id="a-store-without-these-reads",
            ),
        ],
    )
    async def test_a_job_re_creation_follows_its_saved_workspace(
        self, monkeypatch, operation_kind, operation_id, db, expected, reads
    ):
        store = db()
        provisioner = self._provisioner(monkeypatch, pvc_enabled=False, db=store)
        provisioner.read_volume_claim = AsyncMock(return_value=("gone", None))
        answer = await provisioner._recreated_workspace_volume(
            WorkspaceOwner.job(_SAVED_JOB),
            operation_kind=operation_kind,
            stateless_creation_generation=None,
            operation_id=operation_id,
        )
        assert answer is expected
        if reads is not None:
            assert store.reads == reads

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("claim", "expected"),
        [("present", True), ("deleting", None), ("replaced", None), ("unknown", None)],
    )
    async def test_a_job_goes_on_with_the_claim_its_end_kept(
        self, monkeypatch, claim, expected
    ):
        """Its files are not saved. One read that fails is no answer."""
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        store = _SavedJobWorkspaceDB(
            workspace=_LET_GO_JOB_WORKSPACE,
            intent=_cleanup_intent(
                pvc_uid=_TEST_RESOURCE_UID, policy="terminal_reclaim"
            ),
        )
        provisioner = self._provisioner(monkeypatch, pvc_enabled=False, db=store)
        provisioner.read_volume_claim = AsyncMock(return_value=(claim, None))

        async def volume():
            return await provisioner._recreated_workspace_volume(
                WorkspaceOwner.job(_SAVED_JOB),
                operation_kind="create",
                stateless_creation_generation=None,
                operation_id=None,
            )

        if claim == "unknown":
            with pytest.raises(WorkspaceRuntimeAuthorityError):
                await volume()
        else:
            assert await volume() is expected
        provisioner.read_volume_claim.assert_awaited_once_with(
            WorkspaceOwner.job(_SAVED_JOB), pvc_uid=_TEST_RESOURCE_UID
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "pvc_enabled", [False, True], ids=["volumes_off", "volumes_on"]
)
async def test_a_recovery_source_without_a_claim_is_valid_whatever_the_setting(
    pvc_enabled,
):
    """A held job whose last Pod had no claim is resumed onto a Pod without
    one (the creation follows its retained storage), so the setting does not
    refuse its Resume."""
    from orchestrator.services.container_provisioner import ContainerProvisioner

    p = ContainerProvisioner()
    p._k8s_available = True
    p._pvc_enabled = pvc_enabled
    p._core_api = MagicMock()
    p._db = SimpleNamespace(
        get_workspace_recovery_storage=AsyncMock(
            return_value={
                "pvc_uid": None,
                "resource_location": {"namespace": p._namespace},
            }
        )
    )

    assert await p.validate_workspace_recovery_storage(_SAVED_JOB) is True
    p._db.get_workspace_recovery_storage.assert_awaited_once_with(_SAVED_JOB)
    p._core_api.read_namespaced_persistent_volume_claim.assert_not_called()


class _StrictCreationDB(_CreationReservationDBDouble):
    def __init__(self, events=None):
        self._init_creation_reservation()
        self.thread = {"user_id": None, "metadata": {}}
        self.events = events if events is not None else []
        self.valid = True
        self.claimed = True
        self.published = True
        self.completed = {
            "workspace_generation": "44444444-4444-4444-8444-444444444444"
        }
        self.process_zero_recorded = True
        self.stale_process_zero_recorded = False
        self.process_zero_uid = None
        self.cleanup_intent = None

    async def stateless_thread_workspace_creation_requires_authority(self, _thread_id):
        return True

    async def validate_stateless_thread_workspace_creation_attempt(
        self, thread_id, **kwargs
    ):
        self.events.append(("validate", thread_id, kwargs))
        return self.valid

    async def claim_stateless_thread_workspace_creation_attempt(
        self, thread_id, **kwargs
    ):
        self.events.append(("claim", thread_id, kwargs))
        return self.claimed

    async def publish_stateless_thread_workspace_runtime(self, thread_id, **kwargs):
        self.events.append(("publish", thread_id, kwargs))
        if self.published:
            self.thread["runtime_generation"] = kwargs["generation"]
            self.thread["metadata"]["workspace_container"] = {
                "status": "created",
                "_runtime_incarnation": kwargs["runtime_incarnation"],
                "_creation_reservation_id": kwargs["creation_reservation_id"],
                "_creation_claim_token": str(kwargs["creation_claim_token"]),
                "_runtime_creation": {"attempted": True},
            }
        return self.published

    async def complete_stateless_thread_workspace_creation(self, thread_id, **kwargs):
        self.events.append(("complete", thread_id, kwargs))
        if self.completed:
            self._creation_reservation.update(
                phase="settled",
                result_kind="settled",
                settled_at="now",
                thread_runtime_generation=kwargs["generation"],
            )
            self.thread["execution_lane"] = "stateless"
            self.thread["runtime_generation"] = kwargs["generation"]
            self.thread["metadata"]["workspace_container"] = {
                "status": "ready",
                "_runtime_incarnation": kwargs["runtime_incarnation"],
                "_creation_reservation_id": kwargs["creation_reservation_id"],
                "_creation_claim_token": str(kwargs["creation_claim_token"]),
            }
        return self.completed

    async def get_current_managed_repository_workspace_creation_result(
        self, _thread_id, **_kwargs
    ):
        return dict(self._creation_reservation)

    async def clear_stateless_thread_workspace_runtime_for_recreation(
        self, thread_id, **kwargs
    ):
        self.events.append(("clear", thread_id, kwargs))
        return True

    async def prepare_stateless_thread_workspace_creation(self, thread_id, **kwargs):
        self.events.append(("prepare", thread_id, kwargs))
        return {
            "state": "prepared",
            "creation": {
                "generation": kwargs["proposed_generation"],
                "mode": kwargs["mode"],
                "attempted": False,
                "replaces_uid": kwargs.get("expected_runtime_incarnation"),
            },
        }

    async def get_workspace_network_tier(self, *_args):
        return "internet-only"

    async def get_thread(self, *_args):
        return self.thread

    async def record_stateless_thread_workspace_process_zero(self, thread_id, **kwargs):
        self.events.append(("record_process_zero", thread_id, kwargs))
        if self.process_zero_recorded:
            self.process_zero_uid = kwargs["runtime_incarnation"]
        return self.process_zero_recorded

    async def get_stateless_thread_workspace_process_zero(self, _thread_id, **kwargs):
        expected = kwargs.get("expected_runtime_incarnation")
        if expected is not None and expected != self.process_zero_uid:
            return None
        return self.process_zero_uid

    async def claim_managed_repository_workspace_retirement(self, owner_id, **kwargs):
        self.events.append(("claim_managed_process_zero", owner_id, kwargs))
        return True

    async def record_managed_repository_workspace_process_zero(
        self, owner_id, **kwargs
    ):
        self.events.append(("record_managed_process_zero", owner_id, kwargs))
        if self.process_zero_recorded:
            self.process_zero_uid = kwargs["runtime_incarnation"]
        return self.process_zero_recorded

    async def record_orphan_managed_repository_workspace_process_zero(
        self, owner_id, **kwargs
    ):
        self.events.append(("record_orphan_process_zero", owner_id, kwargs))
        recorded = bool(getattr(self, "orphan_process_zero_recorded", False))
        if recorded:
            self.process_zero_uid = kwargs["runtime_incarnation"]
        return recorded

    async def record_stale_managed_repository_workspace_process_zero(
        self, owner_id, **kwargs
    ):
        self.events.append(("record_stale_process_zero", owner_id, kwargs))
        if self.stale_process_zero_recorded:
            self.process_zero_uid = kwargs["runtime_incarnation"]
        return self.stale_process_zero_recorded

    async def managed_repository_workspace_process_zero_is_current(
        self, _owner_id, **kwargs
    ):
        return bool(
            self.process_zero_recorded
            and kwargs.get("runtime_incarnation") == self.process_zero_uid
        )

    async def stale_managed_repository_workspace_process_zero_is_current(
        self, _owner_id, **kwargs
    ):
        return bool(
            self.stale_process_zero_recorded
            and kwargs.get("runtime_incarnation") == self.process_zero_uid
        )

    async def get_managed_repository_workspace_cleanup_intent(
        self, _owner_id, **kwargs
    ):
        if self.cleanup_intent is None:
            return None
        if str(self.cleanup_intent["runtime_incarnation"]) != str(
            kwargs.get("runtime_incarnation")
        ):
            return None
        return dict(self.cleanup_intent)

    async def prepare_managed_repository_workspace_cleanup_intent(
        self, _owner_id, **kwargs
    ):
        if self.cleanup_intent is None:
            self.cleanup_intent = {
                "id": uuid4(),
                "intent_generation": 1,
                "runtime_incarnation": kwargs["runtime_incarnation"],
                "target_disposition": kwargs["target_disposition"],
                "resource_policy": (
                    "terminal_reclaim"
                    if kwargs["reclaim_shared_resources"]
                    else "preserve"
                ),
                "reclaim_shared_resources": kwargs["reclaim_shared_resources"],
                "resources_captured_at": None,
                "claimed_by": None,
                "claim_token": 0,
                "result_kind": None,
            }
        return dict(self.cleanup_intent)

    async def claim_managed_repository_workspace_cleanup_intent(
        self, _intent_id, **kwargs
    ):
        if self.cleanup_intent is None:
            return None
        self.cleanup_intent["claimed_by"] = kwargs["claimant"]
        self.cleanup_intent["claim_token"] = 7
        return dict(self.cleanup_intent)

    async def record_managed_repository_workspace_cleanup_resources(
        self, _intent_id, **kwargs
    ):
        if (
            self.cleanup_intent is None
            or self.cleanup_intent.get("claimed_by") != kwargs["claimant"]
            or int(self.cleanup_intent.get("claim_token") or 0)
            != int(kwargs["claim_token"])
        ):
            return None
        self.cleanup_intent.update(
            {
                "resources_captured_at": "now",
                "pod_uid": kwargs["pod_uid"],
                "seed_configmap_uid": kwargs.get("seed_configmap_uid"),
                "pvc_uid": kwargs.get("pvc_uid"),
                "service_uid": kwargs.get("service_uid"),
            }
        )
        return dict(self.cleanup_intent)

    async def managed_repository_workspace_cleanup_claim_is_current(
        self, _intent_id, **kwargs
    ):
        return bool(
            self.cleanup_intent
            and self.cleanup_intent.get("claimed_by") == kwargs["claimant"]
            and int(self.cleanup_intent.get("claim_token") or 0)
            == int(kwargs["claim_token"])
        )

    async def terminal_workspace_cleanup_claim_is_current(self, intent_id, **kwargs):
        return await self.managed_repository_workspace_cleanup_claim_is_current(
            intent_id, **kwargs
        )

    async def settle_managed_repository_workspace_cleanup_intent(
        self, _owner_id, **kwargs
    ):
        if (
            self.cleanup_intent is None
            or int(self.cleanup_intent["intent_generation"])
            != int(kwargs["intent_generation"])
            or self.cleanup_intent.get("claimed_by") != kwargs["claimant"]
            or int(self.cleanup_intent.get("claim_token") or 0)
            != int(kwargs["claim_token"])
        ):
            return False
        self.cleanup_intent["result_kind"] = "settled"
        return True

    async def supersede_managed_repository_workspace_cleanup_intent(
        self, _owner_id, **kwargs
    ):
        if (
            self.cleanup_intent is None
            or self.cleanup_intent.get("claimed_by") != kwargs["claimant"]
            or int(self.cleanup_intent.get("claim_token") or 0)
            != int(kwargs["claim_token"])
        ):
            return False
        self.cleanup_intent["result_kind"] = "superseded"
        return True

    def install_captured_cleanup_intent(self, runtime_incarnation):
        self.cleanup_intent = {
            "id": uuid4(),
            "intent_generation": 1,
            "runtime_incarnation": runtime_incarnation,
            "target_disposition": "deleted",
            "resource_policy": "preserve",
            "reclaim_shared_resources": False,
            "resources_captured_at": "now",
            "pod_uid": runtime_incarnation,
            "seed_configmap_uid": None,
            "pvc_uid": None,
            "service_uid": None,
            "claimed_by": "lost-response-cleanup",
            "claim_token": 7,
            "result_kind": None,
        }


class _DirectSessionLaneDB:
    def __init__(self, requires_authority):
        self.requires_authority = requires_authority

    async def stateless_thread_workspace_creation_requires_authority(self, _thread_id):
        return self.requires_authority


class _PinnedSessionContainerDB(_CreationReservationDBDouble):
    """Exact-authority DB double for pinned session workspace provisioning."""

    GENERATION = "11111111-2222-4333-8444-555555555555"
    ATTEMPT = "22222222-3333-4444-8555-666666666666"
    BINDING_GENERATION = "33333333-4444-4555-8666-777777777777"

    def __init__(self):
        self._init_creation_reservation()
        self.merge_workspace_container_context = AsyncMock(return_value=True)
        self.merge_thread_workspace_context = AsyncMock(return_value=True)
        self.merge_ide_session_context = AsyncMock(return_value=True)
        self.execute = AsyncMock(return_value=None)
        self.fetchval = AsyncMock(return_value=False)
        self.get_workspace_network_tier = AsyncMock(return_value="internet-only")
        self.intent = None
        self.published = {}
        self.ready = None

    async def get_job(self, job_id):
        # The same double also covers fresh Job creation. No retained recovery
        # predecessor exists in those cases.
        return {"id": job_id, "status": "paused", "context": {}}

    @asynccontextmanager
    async def thread_advisory_lock(self, _thread_id):
        yield True

    async def get_thread(self, thread_id):
        return {
            "id": thread_id,
            "user_id": None,
            "status": "active",
            "execution_lane": "pinned",
            "runtime_generation": self.GENERATION,
            "runtime_retirement_token": None,
            "agent_id": None,
            "runtime_attach_token": None,
            "metadata": {"workspace_container": {"status": "deleted"}},
        }

    async def stateless_thread_workspace_creation_requires_authority(self, _thread_id):
        return False

    async def reserve_pinned_thread_workspace_provision_intent(
        self, thread_id, **kwargs
    ):
        self.intent = {
            "attempt_id": self.ATTEMPT,
            "thread_id": thread_id,
            "runtime_generation": kwargs["expected_runtime_generation"],
            "created_agent_id": kwargs["expected_agent_id"],
            "created_attach_token": kwargs["expected_attach_token"],
            "namespace": kwargs["namespace"],
            "pod_name": kwargs["pod_name"],
            "pvc_name": kwargs["pvc_name"],
            "seed_configmap_name": kwargs["seed_configmap_name"],
            "service_name": kwargs["service_name"],
            "network_tier": kwargs["network_tier"],
            "manifest_fingerprint": kwargs["manifest_fingerprint"],
            "previous_binding": {},
            "retained_pvc_uid": None,
            "retained_service_uid": kwargs["retained_service_uid"],
            "status": "planned",
        }
        return dict(self.intent)

    async def publish_pinned_thread_workspace_provision_resource(
        self, _thread_id, **kwargs
    ):
        self.published[kwargs["resource"]] = kwargs["resource_uid"]
        return True

    async def complete_pinned_thread_workspace_provision_intent(
        self, thread_id, **kwargs
    ):
        expected = {
            "pod": kwargs["expected_pod_uid"],
            "pvc": kwargs["expected_pvc_uid"],
            "seed_configmap": kwargs["expected_seed_configmap_uid"],
            "service": kwargs["expected_service_uid"],
        }
        if any(
            expected[resource] != self.published.get(resource) for resource in expected
        ):
            return None
        pvc_uid = expected["pvc"]
        backing_id = (
            f"k8s-pvc:{self.intent['namespace']}:{pvc_uid}"
            if pvc_uid is not None
            else f"k8s-pod:{self.intent['namespace']}:{expected['pod']}"
        )
        self.ready = {
            "status": "ready",
            "provisioner": "k8s",
            "pod_name": self.intent["pod_name"],
            "namespace": self.intent["namespace"],
            "pod_ip": kwargs["pod_ip"],
            "port": kwargs["port"],
            "host": (
                f"{self.intent['service_name']}.{self.intent['namespace']}.svc.cluster.local"
                if self.intent["service_name"] is not None
                else None
            ),
            "_runtime_incarnation": expected["pod"],
            "_canvas_workspace_generation": self.BINDING_GENERATION,
        }
        await self.merge_thread_workspace_context(thread_id, dict(self.ready))
        return {
            "runtime_incarnation": expected["pod"],
            "workspace_generation": self.BINDING_GENERATION,
            "backing_id": backing_id,
            "host": self.ready["host"],
        }


class TestStrictStatelessWorkspaceCreation:
    THREAD_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    IDE_JOB_ID = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
    GENERATION = "11111111-2222-4333-8444-555555555555"
    RUNTIME = "66666666-7777-4888-8999-aaaaaaaaaaaa"

    @classmethod
    def _owner(cls):
        return WorkspaceOwner.session(cls.THREAD_ID)

    @classmethod
    def _pod(
        cls,
        *,
        generation=None,
        runtime=None,
        owner_id=None,
        pvc_name=None,
        seed_name=None,
        network_tier="internet-only",
    ):
        owner = cls._owner()
        container = SimpleNamespace(
            name="workspace",
            ready=True,
            state=SimpleNamespace(terminated=None),
            volume_mounts=[
                SimpleNamespace(
                    name="workspace-data",
                    mount_path="/home/agent-host",
                    read_only=False,
                    sub_path=None,
                    sub_path_expr=None,
                    mount_propagation=None,
                ),
                *(
                    [
                        SimpleNamespace(
                            name="code-server-config",
                            mount_path="/mnt/code-server-config",
                            read_only=True,
                            sub_path=None,
                            sub_path_expr=None,
                        )
                    ]
                    if seed_name
                    else []
                ),
            ],
            volume_devices=[],
            resources=SimpleNamespace(
                requests={"cpu": "500m", "memory": "1Gi"},
            ),
        )
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=owner.pod_name,
                namespace="superhuman-remote-worker",
                uid=runtime or cls.RUNTIME,
                labels={
                    "app": "srw-workspace",
                    owner.label_key: owner_id or owner.id,
                    "srw/component": owner.component_label,
                    "srw.io/component": "agent-workspace",
                    "srw.io/network-tier": network_tier,
                },
                annotations={
                    "srw.io/runtime-creation-generation": (
                        generation or cls.GENERATION
                    ),
                    "srw.io/workspace-creation-reservation": (
                        "33333333-3333-4333-8333-333333333333"
                    ),
                },
                deletion_timestamp=None,
            ),
            spec=SimpleNamespace(
                containers=[container],
                init_containers=[],
                ephemeral_containers=[],
                volumes=[
                    SimpleNamespace(
                        name="workspace-data",
                        persistent_volume_claim=(
                            SimpleNamespace(claim_name=pvc_name, read_only=False)
                            if pvc_name
                            else None
                        ),
                        empty_dir=(SimpleNamespace() if not pvc_name else None),
                    ),
                    *(
                        [
                            SimpleNamespace(
                                name="code-server-config",
                                config_map=SimpleNamespace(name=seed_name),
                            )
                        ]
                        if seed_name
                        else []
                    ),
                ],
            ),
            status=SimpleNamespace(
                phase="Running",
                pod_ip="10.42.0.8",
                container_statuses=[container],
            ),
        )

    @classmethod
    def _claim(
        cls,
        provisioner,
        *,
        owner_id=None,
        component="workspace-pvc",
        deleting=False,
        access_modes=None,
        uid="77777777-8888-4999-8aaa-bbbbbbbbbbbb",
        owner=None,
    ):
        from orchestrator.services.container_provisioner import _pvc_name_for

        owner = owner or cls._owner()
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=_pvc_name_for(owner),
                namespace=provisioner._namespace,
                uid=uid,
                labels={
                    "app": "srw-workspace",
                    "srw/component": component,
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner_id or owner.id,
                },
                deletion_timestamp="now" if deleting else None,
            ),
            spec=SimpleNamespace(
                access_modes=access_modes or ["ReadWriteOnce"],
                storage_class_name=provisioner._storage_class,
                volume_mode="Filesystem",
                selector=None,
                data_source=None,
                data_source_ref=None,
            ),
        )

    @classmethod
    def _seed(cls, provisioner, *, owner_id=None, generation=None, pod_uid=None):
        owner = cls._owner()
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=f"code-server-config-{owner.pod_name}",
                namespace=provisioner._namespace,
                uid="99999999-aaaa-4bbb-8ccc-dddddddddddd",
                resource_version="7",
                labels={
                    "app": "srw-workspace",
                    "srw/component": "workspace-seed",
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner_id or owner.id,
                },
                annotations={
                    "srw.io/runtime-creation-generation": (
                        generation or cls.GENERATION
                    ),
                    "srw.io/workspace-creation-reservation": (
                        "33333333-3333-4333-8333-333333333333"
                    ),
                },
                deletion_timestamp=None,
                owner_references=[
                    SimpleNamespace(
                        name=owner.pod_name,
                        uid=pod_uid or cls.RUNTIME,
                        controller=True,
                    )
                ],
            )
        )

    @classmethod
    def _service(cls, provisioner, *, owner_id=None, protocol="TCP"):
        owner = cls._owner()
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=owner.pod_name,
                namespace=provisioner._namespace,
                uid="aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff",
                deletion_timestamp=None,
                labels={
                    "app": "srw-workspace",
                    "srw/component": "workspace-svc",
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner_id or owner.id,
                },
            ),
            spec=SimpleNamespace(
                cluster_ip="None",
                selector={"app": "srw-workspace", owner.label_key: owner.id},
                type="ClusterIP",
                ports=[
                    SimpleNamespace(
                        name=name,
                        port=port,
                        target_port=port,
                        protocol=protocol,
                    )
                    for name, port in (
                        ("ssh", 30022),
                        ("code-server", 38080),
                        ("cdp", 9222),
                    )
                ],
            ),
        )

    @classmethod
    def _provisioner(cls, db=None):
        from orchestrator.services.container_provisioner import ContainerProvisioner
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = ContainerProvisioner()
        p._k8s_available = True
        p._db = db or _StrictCreationDB()
        p._core_api = MagicMock()
        p._pvc_enabled = False
        p._resolve_network_tier = AsyncMock(return_value="internet-only")
        p._resolve_ide_seed_files = AsyncMock(return_value={})
        p._resolve_ide_extensions = AsyncMock(return_value=[])
        p._resolve_ide_needs_state = AsyncMock(return_value=True)
        p._create_seed_configmap = AsyncMock(return_value=None)
        p._delete_seed_configmap = AsyncMock(return_value=True)
        p._adopt_configmap = AsyncMock(return_value=True)
        p._seed_workspace_state = AsyncMock(return_value=None)
        p.capture_workspace_teardown_identity = AsyncMock(
            return_value=WorkspaceTeardownIdentity(
                pod_uid=cls.RUNTIME,
                pvc_uid=None,
                service_uid=None,
                seed_configmap_uid=None,
            )
        )
        return p

    @classmethod
    def _ide_attestation_objects(cls, provisioner):
        """A Job IDE Pod and its seed, distinct from the Job workspace Pod."""
        owner = WorkspaceOwner.job(cls.IDE_JOB_ID)
        pod_name = f"ide-{owner.id[:12]}"
        seed_name = f"code-server-config-{pod_name}"
        pod = cls._pod(seed_name=seed_name)
        pod.metadata.name = pod_name
        pod.metadata.labels = {
            "app": "srw-workspace",
            owner.label_key: owner.id,
            "srw/component": "ide-session",
            "srw.io/component": "agent-workspace",
            "srw.io/network-tier": "internet-only",
        }
        seed = cls._seed(provisioner)
        seed.metadata.name = seed_name
        seed.metadata.labels.pop(cls._owner().label_key)
        seed.metadata.labels[owner.label_key] = owner.id
        seed.metadata.owner_references[0].name = pod_name
        return owner, pod_name, seed_name, pod, seed

    @pytest.mark.asyncio
    async def test_ide_host_key_attests_seed_named_for_ide_pod(self):
        p = self._provisioner()
        owner, pod_name, seed_name, pod, seed = self._ide_attestation_objects(p)
        p._core_api.read_namespaced_pod.side_effect = [pod, pod]
        p._core_api.read_namespaced_config_map.side_effect = [seed, seed]

        with patch(
            "orchestrator.services.container_provisioner.k8s_stream",
            return_value="256 SHA256:trusted host (ED25519)",
        ):
            backing_id, fingerprint, runtime = await p._trusted_pod_ssh_identity(
                pod_name,
                expected_owner=owner,
                expected_runtime_incarnation=self.RUNTIME,
                expected_network_tier="internet-only",
                expected_seed_configmap=seed_name,
                expected_pod_name=pod_name,
                expected_component="ide-session",
            )

        assert backing_id == f"k8s-pod:{p._namespace}:{self.RUNTIME}"
        assert fingerprint == "SHA256:trusted"
        assert runtime == self.RUNTIME
        assert p._core_api.read_namespaced_config_map.call_count == 2

    @pytest.mark.asyncio
    async def test_ide_host_key_rejects_foreign_seed_owner(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        owner, pod_name, seed_name, pod, seed = self._ide_attestation_objects(p)
        seed.metadata.labels[owner.label_key] = self.THREAD_ID
        p._core_api.read_namespaced_pod.return_value = pod
        p._core_api.read_namespaced_config_map.return_value = seed

        with pytest.raises(
            WorkspaceRuntimeAuthorityError,
            match="workspace seed ConfigMap owner authority changed",
        ):
            await p._trusted_pod_ssh_identity(
                pod_name,
                expected_owner=owner,
                expected_runtime_incarnation=self.RUNTIME,
                expected_network_tier="internet-only",
                expected_seed_configmap=seed_name,
                expected_pod_name=pod_name,
                expected_component="ide-session",
            )

    @pytest.mark.asyncio
    async def test_ide_host_key_rejects_seed_uid_change_after_exec(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        owner, pod_name, seed_name, pod, seed = self._ide_attestation_objects(p)
        confirmed_seed = self._seed(p)
        confirmed_seed.metadata.name = seed_name
        confirmed_seed.metadata.labels.pop(self._owner().label_key)
        confirmed_seed.metadata.labels[owner.label_key] = owner.id
        confirmed_seed.metadata.owner_references[0].name = pod_name
        confirmed_seed.metadata.uid = "99999999-aaaa-4bbb-8ccc-eeeeeeeeeeee"
        p._core_api.read_namespaced_pod.side_effect = [pod, pod]
        p._core_api.read_namespaced_config_map.side_effect = [seed, confirmed_seed]

        with patch(
            "orchestrator.services.container_provisioner.k8s_stream",
            return_value="256 SHA256:trusted host (ED25519)",
        ):
            with pytest.raises(
                WorkspaceRuntimeAuthorityError,
                match="workspace seed ConfigMap UID changed",
            ):
                await p._trusted_pod_ssh_identity(
                    pod_name,
                    expected_owner=owner,
                    expected_runtime_incarnation=self.RUNTIME,
                    expected_network_tier="internet-only",
                    expected_seed_configmap=seed_name,
                    expected_pod_name=pod_name,
                    expected_component="ide-session",
                )

    @classmethod
    async def _active_reservation(cls, db):
        reservation = await db.reserve_managed_repository_workspace_creation(
            cls.THREAD_ID,
            owner_kind="thread",
            scope="workspace_container",
            claimant=f"container-create:{cls.GENERATION}",
            operation_kind="create",
        )
        assert isinstance(reservation, dict)
        started = await db.mark_managed_repository_workspace_creation_started(
            cls.THREAD_ID,
            owner_kind="thread",
            scope="workspace_container",
            reservation_generation=int(reservation["reservation_generation"]),
            claimant=str(reservation["claimed_by"]),
            claim_token=int(reservation["claim_token"]),
        )
        assert isinstance(started, dict)
        reservation.update(started)
        return reservation

    @pytest.mark.asyncio
    async def test_attest_workspace_runtime_returns_exact_pvc_authority(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAttestation,
        )

        p = self._provisioner()
        owner = self._owner()
        pvc_name = f"pvc-ws-thread-{self.THREAD_ID[:12]}"
        backing_uid = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"
        fingerprint = f"SHA256:{'A' * 43}"
        p._core_api.read_namespaced_pod.return_value = self._pod(pvc_name=pvc_name)
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pvc:{p._namespace}:{backing_uid}",
                fingerprint,
                self.RUNTIME,
            )
        )

        attestation = await p.attest_workspace_runtime(owner)

        assert attestation == WorkspaceRuntimeAttestation(
            backing_id=f"k8s-pvc:{p._namespace}:{backing_uid}",
            workspace_generation=backing_uid,
            runtime_incarnation=self.RUNTIME,
            ssh_host_key_fingerprint=fingerprint,
            host=f"{owner.pod_name}.{p._namespace}.svc.cluster.local",
            pod_ip="10.42.0.8",
        )
        p._trusted_pod_ssh_identity.assert_awaited_once_with(
            owner.pod_name,
            pvc_name=pvc_name,
            expected_owner=owner,
            expected_runtime_incarnation=self.RUNTIME,
            expected_network_tier="internet-only",
        )

    @pytest.mark.asyncio
    async def test_attest_workspace_runtime_rejects_post_probe_pod_uid_drift(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        pvc_name = f"pvc-ws-thread-{self.THREAD_ID[:12]}"
        p._core_api.read_namespaced_pod.return_value = self._pod(pvc_name=pvc_name)
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pvc:{p._namespace}:77777777-8888-4999-8aaa-bbbbbbbbbbbb",
                f"SHA256:{'A' * 43}",
                "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff",
            )
        )

        with pytest.raises(WorkspaceRuntimeAuthorityError, match="Pod UID changed"):
            await p.attest_workspace_runtime(self._owner())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("drift", ["owner", "phase", "pod-ip", "readiness"])
    async def test_attest_workspace_runtime_rejects_pod_authority_drift(self, drift):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        pod = self._pod(
            pvc_name=f"pvc-ws-thread-{self.THREAD_ID[:12]}",
            owner_id=(
                "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff" if drift == "owner" else None
            ),
        )
        if drift == "phase":
            pod.status.phase = "Pending"
        elif drift == "pod-ip":
            pod.status.pod_ip = ""
        elif drift == "readiness":
            pod.status.container_statuses[0].ready = False
        p._core_api.read_namespaced_pod.return_value = pod
        p._trusted_pod_ssh_identity = AsyncMock()

        with pytest.raises(WorkspaceRuntimeAuthorityError):
            await p.attest_workspace_runtime(self._owner())

        p._trusted_pod_ssh_identity.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("backing_id", "fingerprint", "message"),
        [
            (
                "k8s-pod:superhuman-remote-worker:77777777-8888-4999-8aaa-bbbbbbbbbbbb",
                f"SHA256:{'A' * 43}",
                "backing identity is malformed",
            ),
            (
                "k8s-pvc:superhuman-remote-worker:not-a-uuid",
                f"SHA256:{'A' * 43}",
                "workspace backing UID is invalid",
            ),
            (
                "k8s-pvc:superhuman-remote-worker:77777777-8888-4999-8aaa-bbbbbbbbbbbb",
                "SHA256:short",
                "fingerprint is malformed",
            ),
        ],
    )
    async def test_attest_workspace_runtime_rejects_malformed_identity_material(
        self, backing_id, fingerprint, message
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        pvc_name = f"pvc-ws-thread-{self.THREAD_ID[:12]}"
        p._core_api.read_namespaced_pod.return_value = self._pod(pvc_name=pvc_name)
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(backing_id, fingerprint, self.RUNTIME)
        )

        with pytest.raises(WorkspaceRuntimeAuthorityError, match=message):
            await p.attest_workspace_runtime(self._owner())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("authority", [True, None])
    async def test_direct_session_create_without_nonce_refuses_before_effects(
        self, authority
    ):
        p = self._provisioner(_DirectSessionLaneDB(authority))

        assert await p.create_workspace(self._owner()) is False

        p._resolve_network_tier.assert_not_awaited()
        p._create_seed_configmap.assert_not_awaited()
        p._core_api.create_namespaced_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_strict_stateless_fresh_never_deletes_truncated_pvc_name(self):
        p = self._provisioner()
        p._pvc_enabled = True
        p._delete_pvc_and_wait = AsyncMock()

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
                fresh=True,
            )
            is False
        )

        p._delete_pvc_and_wait.assert_not_awaited()
        p._resolve_network_tier.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_fresh_create_claims_once_then_publishes_uid_before_ready(self):
        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        pod = self._pod()
        created_body = {}

        def create_namespaced_pod(**kwargs):
            events.append(("create",))
            created_body.update(kwargs["body"])
            return pod

        p._core_api.create_namespaced_pod = create_namespaced_pod

        async def wait(*_args, **kwargs):
            events.append(("wait", kwargs))
            return "10.42.0.8"

        p._wait_for_ready = AsyncMock(side_effect=wait)
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{p._namespace}:{self.RUNTIME}",
                "SHA256:trusted",
                self.RUNTIME,
            )
        )

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ) as open_interval:
            assert (
                await p.create_workspace(
                    self._owner(),
                    cpu="9",
                    memory="99Gi",
                    stateless_creation_generation=self.GENERATION,
                    allow_stateless_create=True,
                )
                is True
            )

        open_interval.assert_awaited_once_with(
            p._db,
            self._owner(),
            tier="sandbox",
            cpu="500m",
            memory="1Gi",
        )

        names = [event[0] for event in events]
        assert names.index("validate") < names.index("claim")
        assert names.index("claim") + 1 == names.index("create")
        assert names.index("create") < names.index("publish") < names.index("wait")
        assert (
            created_body["metadata"]["annotations"][
                "srw.io/runtime-creation-generation"
            ]
            == self.GENERATION
        )
        assert created_body["metadata"]["finalizers"] == [
            "lifecycle.srw.dev/stateless-process-zero"
        ]
        publish = next(event for event in events if event[0] == "publish")
        assert publish[2]["runtime_incarnation"] == self.RUNTIME
        wait_kwargs = p._wait_for_ready.await_args.kwargs
        assert wait_kwargs["expected_runtime_incarnation"] == self.RUNTIME
        assert wait_kwargs["expected_creation_generation"] == self.GENERATION
        p._resolve_ide_needs_state.assert_not_awaited()
        p._seed_workspace_state.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_requires_exact_terminal_uid(self):
        p = self._provisioner()
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = [
            "foreign.example/keep",
            "lifecycle.srw.dev/stateless-process-zero",
        ]
        pod.status.phase = "Failed"
        pod.status.container_statuses[0].state.terminated = SimpleNamespace(exit_code=0)
        p._core_api.read_namespaced_pod.return_value = pod

        assert await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )

        patch_call = p._core_api.patch_namespaced_pod.call_args
        assert patch_call.kwargs["name"] == self._owner().pod_name
        assert patch_call.kwargs["body"] == [
            {"op": "test", "path": "/metadata/uid", "value": self.RUNTIME},
            {
                "op": "test",
                "path": "/metadata/finalizers/1",
                "value": "lifecycle.srw.dev/stateless-process-zero",
            },
            {"op": "remove", "path": "/metadata/finalizers/1"},
        ]
        # The generated CoreV1 client selects JSON Patch from the list body.
        # `_content_type` is not an accepted kwarg in the deployed client and
        # would fail after the durable receipt while retaining the finalizer.
        assert "_content_type" not in patch_call.kwargs
        assert p._db.events[-1] == (
            "record_process_zero",
            self.THREAD_ID,
            {"runtime_incarnation": self.RUNTIME},
        )

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_releases_never_scheduled_pending_pod(self):
        p = self._provisioner()
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        pod.spec.node_name = None
        pod.status.phase = "Pending"
        pod.status.container_statuses = []
        p._core_api.read_namespaced_pod.return_value = pod

        assert await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )

        p._core_api.patch_namespaced_pod.assert_called_once()
        assert p._db.events[-1] == (
            "record_process_zero",
            self.THREAD_ID,
            {"runtime_incarnation": self.RUNTIME},
        )

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_releases_a_pod_ended_while_it_started(
        self,
    ):
        """An End seconds after the create meets a sidecar Pod still starting:
        the kubelet stops it with the supervisor and the workspace never
        created, and the release must not wait for them forever."""
        p = self._provisioner()
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        pod.spec.node_name = "k3d-srw-server-0"
        pod.spec.init_containers = [
            SimpleNamespace(name="srw-fuse-opener"),
            SimpleNamespace(name="srw-cloud-mount"),
        ]
        never = dict(
            state=SimpleNamespace(
                waiting=SimpleNamespace(reason="PodInitializing"),
                running=None,
                terminated=None,
            ),
            last_state=SimpleNamespace(waiting=None, running=None, terminated=None),
            container_id=None,
            started=False,
            ready=False,
            restart_count=0,
        )
        pod.status.phase = "Failed"
        pod.status.conditions = [
            SimpleNamespace(type="Initialized", status="False", reason=None)
        ]
        pod.status.container_statuses = [SimpleNamespace(name="workspace", **never)]
        pod.status.init_container_statuses = [
            SimpleNamespace(
                name="srw-fuse-opener",
                state=SimpleNamespace(
                    terminated=SimpleNamespace(exit_code=0, reason="Completed"),
                    running=None,
                    waiting=None,
                ),
                container_id="containerd://opener",
            ),
            SimpleNamespace(name="srw-cloud-mount", **never),
        ]
        p._core_api.read_namespaced_pod.return_value = pod

        assert await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )
        p._core_api.patch_namespaced_pod.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_refuses_without_durable_receipt(self):
        db = _StrictCreationDB()
        db.process_zero_recorded = False
        p = self._provisioner(db)
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        pod.status.phase = "Failed"
        pod.status.container_statuses[0].state.terminated = SimpleNamespace(exit_code=0)
        p._core_api.read_namespaced_pod.return_value = pod

        assert not await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )
        p._core_api.patch_namespaced_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_records_exact_terminal_orphan(self):
        db = _StrictCreationDB()
        db.process_zero_recorded = False
        db.orphan_process_zero_recorded = True
        p = self._provisioner(db)
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        pod.status.phase = "Failed"
        pod.status.container_statuses[0].state.terminated = SimpleNamespace(exit_code=0)
        p._core_api.read_namespaced_pod.return_value = pod

        assert await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )
        assert db.events[-2:] == [
            (
                "record_orphan_process_zero",
                self.THREAD_ID,
                {
                    "owner_kind": "thread",
                    "scope": "workspace_container",
                    "provisioner": "k8s",
                    "runtime_incarnation": self.RUNTIME,
                },
            ),
            (
                "record_process_zero",
                self.THREAD_ID,
                {"runtime_incarnation": self.RUNTIME},
            ),
        ]
        p._core_api.patch_namespaced_pod.assert_called_once()

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_records_exact_terminal_stale_runtime(self):
        db = _StrictCreationDB()
        db.process_zero_recorded = False
        db.stale_process_zero_recorded = True
        p = self._provisioner(db)
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        pod.status.phase = "Failed"
        pod.status.container_statuses[0].state.terminated = SimpleNamespace(exit_code=0)
        p._core_api.read_namespaced_pod.return_value = pod

        assert await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )
        assert db.events[-4:] == [
            (
                "record_managed_process_zero",
                self.THREAD_ID,
                {
                    "owner_kind": "thread",
                    "scope": "workspace_container",
                    "provisioner": "k8s",
                    "runtime_incarnation": self.RUNTIME,
                },
            ),
            (
                "record_orphan_process_zero",
                self.THREAD_ID,
                {
                    "owner_kind": "thread",
                    "scope": "workspace_container",
                    "provisioner": "k8s",
                    "runtime_incarnation": self.RUNTIME,
                },
            ),
            (
                "record_stale_process_zero",
                self.THREAD_ID,
                {
                    "owner_kind": "thread",
                    "scope": "workspace_container",
                    "provisioner": "k8s",
                    "runtime_incarnation": self.RUNTIME,
                },
            ),
            (
                "record_process_zero",
                self.THREAD_ID,
                {"runtime_incarnation": self.RUNTIME},
            ),
        ]
        p._core_api.patch_namespaced_pod.assert_called_once()

    @pytest.mark.asyncio
    async def test_dynamic_mock_method_cannot_forge_process_zero_receipt(self):
        p = self._provisioner(MagicMock())
        pod = self._pod()
        pod.metadata.deletion_timestamp = "now"
        pod.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        pod.status.phase = "Failed"
        pod.status.container_statuses[0].state.terminated = SimpleNamespace(exit_code=0)
        p._core_api.read_namespaced_pod.return_value = pod

        assert not await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )
        p._core_api.patch_namespaced_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_delete_recovers_lost_finalizer_response_from_durable_receipt(self):
        class _NotFound(Exception):
            status = 404

        db = _StrictCreationDB()
        db.process_zero_uid = self.RUNTIME
        db.install_captured_cleanup_intent(self.RUNTIME)
        p = self._provisioner(db)
        p._core_api.read_namespaced_pod.side_effect = _NotFound()
        p._set_context = AsyncMock()

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new=AsyncMock(return_value=None),
        ):
            outcome = await p.delete_workspace_with_outcome(
                self._owner(),
                expected_runtime_incarnation=self.RUNTIME,
                _mutation_guard_held=True,
            )
            assert outcome.current_deleted

        p._core_api.delete_namespaced_pod.assert_not_called()
        p._delete_seed_configmap.assert_awaited_once_with(
            self._owner().pod_name,
            expected_owner=self._owner(),
            expected_pod_uid=self.RUNTIME,
            expected_configmap_uid=None,
        )
        p._set_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_process_zero_finalizer_refuses_live_or_replacement_pod(self):
        p = self._provisioner()
        live = self._pod()
        live.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        p._core_api.read_namespaced_pod.return_value = live

        assert not await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
        )
        assert not await p.release_stateless_workspace_process_zero_finalizer(
            self._owner(),
            expected_runtime_incarnation="bbbbbbbb-cccc-4ddd-8eee-ffffffffffff",
        )
        p._core_api.patch_namespaced_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_strict_delete_waits_for_terminal_then_removes_finalizer(self):
        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        live = self._pod()
        live.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        terminal = self._pod()
        terminal.metadata.deletion_timestamp = "now"
        terminal.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        terminal.status.phase = "Failed"
        terminal.status.container_statuses[0].state.terminated = SimpleNamespace(
            exit_code=0
        )
        p._core_api.read_namespaced_pod.side_effect = [
            live,
            terminal,
            terminal,
            _NotFound(),
        ]
        p._set_context = AsyncMock()
        release_finalizer = AsyncMock(wraps=p._release_process_zero_finalizer)
        p._release_process_zero_finalizer = release_finalizer

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new=AsyncMock(return_value=None),
        ):
            outcome = await p.delete_workspace_with_outcome(
                self._owner(),
                expected_runtime_incarnation=self.RUNTIME,
                wait_for_exact_absence=True,
                exact_absence_timeout_seconds=1,
                _mutation_guard_held=True,
            )
            assert outcome.current_deleted

        p._core_api.delete_namespaced_pod.assert_called_once()
        p._core_api.patch_namespaced_pod.assert_called_once()
        assert release_finalizer.await_args.kwargs["_mutation_guard_held"] is True
        p._set_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cleanup_reconciler_forwards_captured_uid_to_bounded_delete(self):
        from orchestrator.services.container_provisioner import (
            RuntimeDeletionOutcome,
        )

        db = _StrictCreationDB()
        db.install_captured_cleanup_intent(self.RUNTIME)
        p = self._provisioner(db)
        p.delete_workspace_with_outcome = AsyncMock(
            return_value=RuntimeDeletionOutcome("current_deleted")
        )

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.close_interval",
            new=AsyncMock(return_value=None),
        ):
            outcome = await p._reconcile_workspace_cleanup_intent_guarded(
                self._owner(),
                expected_runtime_incarnation=self.RUNTIME,
                intent_generation=1,
            )

        assert outcome.settled
        delete_call = p.delete_workspace_with_outcome.await_args
        assert delete_call.args == (self._owner(),)
        assert delete_call.kwargs["expected_runtime_incarnation"] == self.RUNTIME
        assert delete_call.kwargs["captured_teardown_uid"] == self.RUNTIME
        assert delete_call.kwargs["wait_for_exact_absence"] is True
        assert delete_call.kwargs["cleanup_intent"]["pod_uid"] == self.RUNTIME
        assert delete_call.kwargs["_mutation_guard_held"] is True

    @pytest.mark.asyncio
    async def test_create_conflict_adopts_only_matching_nonce_pod_once(self):
        class _Conflict(Exception):
            status = 409

        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)

        def conflict(**_kwargs):
            events.append(("create",))
            raise _Conflict()

        p._core_api.create_namespaced_pod.side_effect = conflict
        p._core_api.read_namespaced_pod.return_value = self._pod()

        async def wait(*_args, **_kwargs):
            events.append(("wait",))
            return "10.42.0.8"

        p._wait_for_ready = AsyncMock(side_effect=wait)
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{p._namespace}:{self.RUNTIME}",
                "SHA256:trusted",
                self.RUNTIME,
            )
        )

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ) as open_interval:
            assert (
                await p.create_workspace(
                    self._owner(),
                    cpu="9",
                    memory="99Gi",
                    stateless_creation_generation=self.GENERATION,
                    allow_stateless_create=True,
                )
                is True
            )

        assert p._core_api.create_namespaced_pod.call_count == 1
        assert p._core_api.read_namespaced_pod.call_count == 1
        names = [event[0] for event in events]
        assert names.index("create") < names.index("publish") < names.index("wait")
        open_interval.assert_awaited_once_with(
            p._db,
            self._owner(),
            tier="sandbox",
            cpu="500m",
            memory="1Gi",
        )

    @pytest.mark.asyncio
    async def test_malformed_accepted_pod_requests_fail_before_runtime_publish(self):
        events = []
        p = self._provisioner(_StrictCreationDB(events))
        pod = self._pod()
        pod.spec.containers[0].resources.requests = {"cpu": "500m"}
        p._core_api.create_namespaced_pod.return_value = pod
        p._wait_for_ready = AsyncMock()

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
            )
            is False
        )
        assert not any(event[0] == "publish" for event in events)
        p._wait_for_ready.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "drift",
        [
            "generation",
            "owner",
            "deleting",
            "missing-uid",
            "malformed-uid",
            "gone-after-conflict",
        ],
    )
    async def test_create_conflict_never_adopts_ambiguous_name(self, drift):
        class _Conflict(Exception):
            status = 409

        class _NotFound(Exception):
            status = 404

        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p._core_api.create_namespaced_pod.side_effect = _Conflict()
        pod = self._pod()
        if drift == "generation":
            pod.metadata.annotations["srw.io/runtime-creation-generation"] = (
                "22222222-3333-4444-8555-666666666666"
            )
        elif drift == "owner":
            pod.metadata.labels[self._owner().label_key] = (
                "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
            )
        elif drift == "deleting":
            pod.metadata.deletion_timestamp = "now"
        elif drift == "missing-uid":
            pod.metadata.uid = None
        elif drift == "malformed-uid":
            pod.metadata.uid = "not-a-uuid"
        if drift == "gone-after-conflict":
            p._core_api.read_namespaced_pod.side_effect = _NotFound()
        else:
            p._core_api.read_namespaced_pod.return_value = pod
        p._wait_for_ready = AsyncMock()

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
            )
            is False
        )

        assert p._core_api.create_namespaced_pod.call_count == 1
        assert not any(event[0] == "publish" for event in events)
        p._wait_for_ready.assert_not_awaited()
        p._delete_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_timeout_after_pod_acceptance_retains_seed_for_exact_retry(self):
        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        seed_name = f"code-server-config-{self._owner().pod_name}"
        p._create_seed_configmap.return_value = seed_name
        pod = self._pod(seed_name=seed_name)
        p._core_api.read_namespaced_config_map.return_value = self._seed(p)

        def accepted_then_timeout(**_kwargs):
            events.append(("create",))
            p._core_api.read_namespaced_pod.return_value = pod
            raise TimeoutError("response lost after apiserver acceptance")

        p._core_api.create_namespaced_pod.side_effect = accepted_then_timeout
        p._wait_for_ready = AsyncMock(return_value="10.42.0.8")
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{p._namespace}:{self.RUNTIME}",
                "SHA256:trusted",
                self.RUNTIME,
            )
        )

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
            )
            is False
        )
        assert p._core_api.create_namespaced_pod.call_count == 1
        p._delete_seed_configmap.assert_not_awaited()

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            assert (
                await p.create_workspace(
                    self._owner(),
                    stateless_creation_generation=self.GENERATION,
                    allow_stateless_create=False,
                )
                is True
            )

        assert p._core_api.create_namespaced_pod.call_count == 1
        names = [event[0] for event in events]
        assert names.count("claim") == 1
        assert names.index("create") < names.index("publish") < names.index("complete")
        p._delete_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_cutover_pre_revoke_create_is_adopted_only_by_exact_reservation(self):
        """The already-authorized CREATE boundary is the lost-response path.

        A request accepted immediately before the ServiceAccount/RBAC cutover
        may finish after migration and Recreate. The successor must use the
        durable reservation/nonce to adopt it, never issue a duplicate create.
        """

        await self.test_timeout_after_pod_acceptance_retains_seed_for_exact_retry()

    @pytest.mark.asyncio
    async def test_pvc_service_failure_holds_ready_then_continuation_retries(self):
        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p._pvc_enabled = True
        p._create_pvc = AsyncMock(return_value="created")
        p._create_service = AsyncMock(side_effect=[False, True])
        pod = self._pod(pvc_name=f"pvc-ws-thread-{self.THREAD_ID[:12]}")
        p._core_api.create_namespaced_pod.return_value = pod
        p._core_api.read_namespaced_pod.return_value = pod
        p._core_api.read_namespaced_persistent_volume_claim.return_value = self._claim(
            p
        )
        p._core_api.read_namespaced_service.return_value = self._service(p)
        p._wait_for_ready = AsyncMock(return_value="10.42.0.8")
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                "k8s-pvc:agent-workspaces:pvc-uid",
                "SHA256:trusted",
                self.RUNTIME,
            )
        )

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
            )
            is False
        )
        assert p._core_api.create_namespaced_pod.call_count == 1
        p._wait_for_ready.assert_not_awaited()
        assert not any(event[0] == "complete" for event in events)

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            assert (
                await p.create_workspace(
                    self._owner(),
                    stateless_creation_generation=self.GENERATION,
                    allow_stateless_create=False,
                )
                is True
            )

        assert p._core_api.create_namespaced_pod.call_count == 1
        assert p._create_seed_configmap.await_count == 1
        assert p._create_service.await_count == 2
        p._wait_for_ready.assert_awaited_once()
        assert [event[0] for event in events].count("complete") == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "drift",
        [
            "owner",
            "opposite-owner",
            "component",
            "deleting",
            "spec",
            "uid",
            "read-error",
        ],
    )
    # 403: the quota is full, and Kubernetes checks that before the name.
    @pytest.mark.parametrize("answer", [409, 403])
    async def test_pvc_name_collision_never_reaches_one_shot_pod_claim(
        self, answer, drift
    ):
        class _Conflict(Exception):
            status = answer

        class _ReadError(Exception):
            status = 503

        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p._pvc_enabled = True
        p._core_api.create_namespaced_persistent_volume_claim.side_effect = _Conflict()
        claim_kwargs = {}
        if drift == "owner":
            claim_kwargs["owner_id"] = "aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff"
        elif drift == "component":
            claim_kwargs["component"] = "other-component"
        elif drift == "deleting":
            claim_kwargs["deleting"] = True
        elif drift == "spec":
            claim_kwargs["access_modes"] = ["ReadWriteMany"]
        elif drift == "uid":
            claim_kwargs["uid"] = "not-a-uuid"
        if drift == "read-error":
            p._core_api.read_namespaced_persistent_volume_claim.side_effect = (
                _ReadError()
            )
        else:
            claim = self._claim(p, **claim_kwargs)
            if drift == "opposite-owner":
                claim.metadata.labels["srw/job-id"] = self.THREAD_ID
            p._core_api.read_namespaced_persistent_volume_claim.return_value = claim

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
            )
            is False
        )

        assert not any(event[0] == "claim" for event in events)
        p._core_api.create_namespaced_pod.assert_not_called()
        p._create_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", [409, 403])
    async def test_exact_reused_pvc_owner_is_accepted_before_pod_claim(self, answer):
        class _Conflict(Exception):
            status = answer

        p = self._provisioner()
        p._core_api.create_namespaced_persistent_volume_claim.side_effect = _Conflict()
        p._core_api.read_namespaced_persistent_volume_claim.return_value = self._claim(
            p
        )

        assert (
            await p._create_pvc(
                f"pvc-ws-thread-{self.THREAD_ID[:12]}",
                labels={self._owner().label_key: self.THREAD_ID},
                expected_owner=self._owner(),
            )
            == "reused"
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("answer", [409, 403])
    @pytest.mark.parametrize("still_ours", [True, False])
    async def test_a_claim_that_is_there_is_reused_only_with_the_authority(
        self, answer, still_ours, caplog
    ):
        p = self._provisioner()
        core = p._core_api
        core.create_namespaced_persistent_volume_claim.side_effect = ApiException(
            status=answer
        )
        claim = self._claim(p)
        claim.spec.resources = SimpleNamespace(requests={"storage": "10Gi"})
        core.read_namespaced_persistent_volume_claim.return_value = claim
        authority = AsyncMock(side_effect=[True, still_ours])

        with caplog.at_level("WARNING"):
            status = await p._create_pvc(
                f"pvc-ws-thread-{self.THREAD_ID[:12]}",
                size="40Gi",
                expected_owner=self._owner(),
                mutation_authority=authority,
            )

        assert status == ("reused" if still_ours else None)
        assert authority.await_count == 2
        assert core.create_namespaced_persistent_volume_claim.call_count == 1
        assert ("never resized" in caplog.text) is still_ours
        assert ("Refusing stateless PVC reuse" in caplog.text) is not still_ours
        assert "capacity quota exceeded" not in caplog.text

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owned", [True, False])
    @pytest.mark.parametrize("read", [404, 403, 503])
    async def test_a_full_quota_refuses_a_claim_that_nobody_saw(
        self, read, owned, caplog
    ):
        p = self._provisioner()
        core = p._core_api
        core.create_namespaced_persistent_volume_claim.side_effect = ApiException(
            status=403
        )
        core.read_namespaced_persistent_volume_claim.side_effect = ApiException(
            status=read
        )

        with caplog.at_level("WARNING"):
            status = await p._create_pvc(
                f"pvc-ws-thread-{self.THREAD_ID[:12]}",
                expected_owner=self._owner() if owned else None,
            )

        assert status is None
        assert "capacity quota exceeded" in caplog.text
        assert ("Could not read whether PVC" in caplog.text) is (read != 404)

    @pytest.mark.asyncio
    async def test_cancellation_after_attempt_submission_retains_seed(self):
        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p._create_seed_configmap.return_value = "seed-config"
        p._core_api.read_namespaced_config_map.return_value = self._seed(p)
        entered = threading.Event()
        release = threading.Event()

        def blocked_create(**_kwargs):
            events.append(("create",))
            entered.set()
            release.wait(timeout=5)
            return self._pod()

        p._core_api.create_namespaced_pod.side_effect = blocked_create
        task = asyncio.create_task(
            p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=True,
            )
        )
        assert await asyncio.to_thread(entered.wait, 2)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        release.set()
        await asyncio.sleep(0)

        assert p._core_api.create_namespaced_pod.call_count == 1
        p._delete_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_post_cas_readiness_authority_error_retains_seed(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        p._core_api.create_namespaced_pod.return_value = self._pod()
        p._wait_for_ready = AsyncMock(
            side_effect=WorkspaceRuntimeAuthorityError("UID changed while waiting")
        )

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            assert (
                await p.create_workspace(
                    self._owner(),
                    stateless_creation_generation=self.GENERATION,
                    allow_stateless_create=True,
                )
                is False
            )

        p._delete_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_attempted_404_never_reissues_create(self):
        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = _NotFound()

        assert (
            await p.create_workspace(
                self._owner(),
                stateless_creation_generation=self.GENERATION,
                allow_stateless_create=False,
            )
            is False
        )

        p._core_api.create_namespaced_pod.assert_not_called()
        p._create_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("drift", ["generation", "owner", "runtime"])
    async def test_attempted_replacement_or_annotation_drift_never_adopts(self, drift):
        db = _StrictCreationDB()
        p = self._provisioner(db)
        pod_kwargs = {}
        if drift == "generation":
            pod_kwargs["generation"] = "22222222-3333-4444-8555-666666666666"
        elif drift == "owner":
            pod_kwargs["owner_id"] = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
        elif drift == "runtime":
            pod_kwargs["runtime"] = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
        p._core_api.read_namespaced_pod.return_value = self._pod(**pod_kwargs)
        reservation = await self._active_reservation(db)

        expected_runtime = self.RUNTIME if drift == "runtime" else None
        assert (
            await p.continue_stateless_workspace_creation(
                self._owner(),
                generation=self.GENERATION,
                expected_runtime_incarnation=expected_runtime,
                _creation_reservation=reservation,
            )
            is False
        )
        p._core_api.create_namespaced_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_matching_attempted_pod_is_published_and_continued_without_create(
        self,
    ):
        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p._core_api.read_namespaced_pod.return_value = self._pod()

        async def wait(*_args, **_kwargs):
            events.append(("wait",))
            return "10.42.0.8"

        p._wait_for_ready = AsyncMock(side_effect=wait)
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{p._namespace}:{self.RUNTIME}",
                "SHA256:trusted",
                self.RUNTIME,
            )
        )
        reservation = await self._active_reservation(db)

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ):
            assert (
                await p.continue_stateless_workspace_creation(
                    self._owner(),
                    generation=self.GENERATION,
                    expected_runtime_incarnation=None,
                    _creation_reservation=reservation,
                )
                is True
            )

        names = [event[0] for event in events]
        assert names.index("publish") < names.index("wait") < names.index("complete")
        p._core_api.create_namespaced_pod.assert_not_called()
        p._seed_workspace_state.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_exact_terminal_delete_reaches_404_before_uid_clear(self):
        from orchestrator.services.container_provisioner import WorkspaceCleanupOutcome

        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p.workspace_pod_authority = AsyncMock(return_value="exact_terminal")
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            return_value=WorkspaceCleanupOutcome("settled", 1)
        )

        generation = await p.prepare_stateless_workspace_recreation(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
            mode="create",
        )

        assert isinstance(generation, str)
        names = [event[0] for event in events]
        assert names == ["prepare", "validate", "clear"]
        p.reconcile_workspace_cleanup_intent.assert_awaited_once_with(
            self._owner(),
            expected_runtime_incarnation=self.RUNTIME,
            intent_generation=1,
        )
        clear = next(event for event in events if event[0] == "clear")
        assert clear[2] == {
            "generation": generation,
            "expected_runtime_incarnation": self.RUNTIME,
        }
        assert "claim" not in names

    @pytest.mark.asyncio
    async def test_terminal_delete_timeout_retains_uid_until_exact_absent_retry(self):
        from orchestrator.services.container_provisioner import WorkspaceCleanupOutcome

        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            side_effect=[
                WorkspaceCleanupOutcome("retryable", 1),
                WorkspaceCleanupOutcome("settled", 1),
            ]
        )

        assert (
            await p._delete_prepared_terminal_workspace_runtime(
                self._owner(),
                generation=self.GENERATION,
                expected_runtime_incarnation=self.RUNTIME,
            )
            is False
        )
        assert not any(event[0] == "clear" for event in events)

        p.workspace_pod_authority = AsyncMock(return_value="exact_absent")
        assert await p.finalize_stateless_workspace_recreation_deletion(
            self._owner(),
            generation=self.GENERATION,
            expected_runtime_incarnation=self.RUNTIME,
        )
        assert [event[0] for event in events].count("clear") == 1

    @pytest.mark.asyncio
    async def test_ready_probe_rejects_uid_replacement_after_ssh(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = [
            self._pod(),
            self._pod(runtime="bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"),
        ]
        with (
            patch(
                "orchestrator.services.container_provisioner.resolve_ssh_key_path",
                return_value="/run/secrets/key",
            ),
            patch(
                "orchestrator.services.container_provisioner.workspace_private_key_fingerprint",
                return_value="SHA256:key",
            ),
            patch(
                "orchestrator.services.container_provisioner.wait_for_agent_ssh",
                new=AsyncMock(return_value=(True, 1, "")),
            ),
        ):
            with pytest.raises(WorkspaceRuntimeAuthorityError):
                await p._wait_for_ready(
                    self._owner().pod_name,
                    timeout=1,
                    expected_owner=self._owner(),
                    expected_runtime_incarnation=self.RUNTIME,
                    expected_creation_generation=self.GENERATION,
                )

    @pytest.mark.asyncio
    async def test_host_key_probe_rejects_uid_replacement_after_exec(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = [
            self._pod(),
            self._pod(runtime="bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"),
        ]
        with patch(
            "orchestrator.services.container_provisioner.k8s_stream",
            return_value="256 SHA256:trusted host (ED25519)",
        ):
            with pytest.raises(WorkspaceRuntimeAuthorityError):
                await p._trusted_pod_ssh_identity(
                    self._owner().pod_name,
                    expected_owner=self._owner(),
                    expected_runtime_incarnation=self.RUNTIME,
                    expected_creation_generation=self.GENERATION,
                )

    @pytest.mark.asyncio
    async def test_host_key_probe_isolates_websocket_transport_from_shared_client(self):
        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = [self._pod(), self._pod()]
        isolated_client = MagicMock()
        isolated_api = MagicMock()

        with (
            patch(
                "orchestrator.services.container_provisioner.k8s_client.ApiClient",
                return_value=isolated_client,
            ) as api_client_factory,
            patch(
                "orchestrator.services.container_provisioner.k8s_client.CoreV1Api",
                return_value=isolated_api,
            ) as core_api_factory,
            patch(
                "orchestrator.services.container_provisioner.k8s_stream",
                return_value="256 SHA256:trusted host (ED25519)",
            ) as stream,
        ):
            await p._trusted_pod_ssh_identity(
                self._owner().pod_name,
                expected_owner=self._owner(),
                expected_runtime_incarnation=self.RUNTIME,
                expected_creation_generation=self.GENERATION,
            )

        api_client_factory.assert_called_once_with()
        core_api_factory.assert_called_once_with(isolated_client)
        assert stream.call_args.args[0] is isolated_api.connect_get_namespaced_pod_exec
        assert (
            stream.call_args.args[0] is not p._core_api.connect_get_namespaced_pod_exec
        )
        # It runs as root, and a bare name would be looked up on the image's
        # PATH, which starts with a folder the agent writes.
        assert stream.call_args.kwargs["command"][0] == "/usr/bin/ssh-keygen"
        isolated_client.close.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_host_key_probe_rechecks_full_pvc_owner_and_uid_after_exec(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        pvc_name = f"pvc-ws-thread-{self.THREAD_ID[:12]}"
        p._core_api.read_namespaced_pod.side_effect = [
            self._pod(pvc_name=pvc_name),
            self._pod(pvc_name=pvc_name),
        ]
        exact_claim = self._claim(p)
        replacement_claim = self._claim(
            p,
            owner_id="aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff",
            uid="88888888-9999-4aaa-8bbb-cccccccccccc",
        )
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = [
            exact_claim,
            replacement_claim,
        ]
        with patch(
            "orchestrator.services.container_provisioner.k8s_stream",
            return_value="256 SHA256:trusted host (ED25519)",
        ):
            with pytest.raises(WorkspaceRuntimeAuthorityError):
                await p._trusted_pod_ssh_identity(
                    self._owner().pod_name,
                    pvc_name=pvc_name,
                    expected_owner=self._owner(),
                    expected_runtime_incarnation=self.RUNTIME,
                    expected_creation_generation=self.GENERATION,
                )

    @pytest.mark.parametrize(
        "drift",
        [
            "pvc-readonly",
            "mount-readonly",
            "subpath",
            "subpath-expr",
            "mount-propagation",
            "workspace-device",
            "pvc-alias",
            "seed-alias",
            "sidecar-mount",
            "init-device",
            "ephemeral-seed-mount",
        ],
    )
    def test_exact_pod_storage_rejects_aliases_and_secondary_consumers(self, drift):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        pvc_name = f"pvc-ws-thread-{self.THREAD_ID[:12]}"
        seed_name = f"code-server-config-{self._owner().pod_name}"
        pod = self._pod(pvc_name=pvc_name, seed_name=seed_name)
        workspace = pod.spec.containers[0]
        workspace_volume = pod.spec.volumes[0]
        if drift == "pvc-readonly":
            workspace_volume.persistent_volume_claim.read_only = True
        elif drift == "mount-readonly":
            workspace.volume_mounts[0].read_only = True
        elif drift == "subpath":
            workspace.volume_mounts[0].sub_path = "foreign"
        elif drift == "subpath-expr":
            workspace.volume_mounts[0].sub_path_expr = "$(FOREIGN)"
        elif drift == "mount-propagation":
            workspace.volume_mounts[0].mount_propagation = "HostToContainer"
        elif drift == "workspace-device":
            workspace.volume_devices.append(SimpleNamespace(name="workspace-data"))
        elif drift == "pvc-alias":
            pod.spec.volumes.append(
                SimpleNamespace(
                    name="steal",
                    persistent_volume_claim=SimpleNamespace(
                        claim_name=pvc_name,
                        read_only=False,
                    ),
                )
            )
        elif drift == "seed-alias":
            pod.spec.volumes.append(
                SimpleNamespace(
                    name="seed-steal",
                    config_map=SimpleNamespace(name=seed_name),
                )
            )
        else:
            secondary = SimpleNamespace(
                name="sidecar",
                volume_mounts=[],
                volume_devices=[],
            )
            if drift == "sidecar-mount":
                secondary.volume_mounts.append(SimpleNamespace(name="workspace-data"))
                pod.spec.containers.append(secondary)
            elif drift == "init-device":
                secondary.volume_devices.append(SimpleNamespace(name="workspace-data"))
                pod.spec.init_containers.append(secondary)
            else:
                secondary.volume_mounts.append(
                    SimpleNamespace(name="code-server-config")
                )
                pod.spec.ephemeral_containers.append(secondary)

        with pytest.raises(WorkspaceRuntimeAuthorityError):
            p._require_stateless_pod_storage_binding(
                pod,
                owner=self._owner(),
                expected_pvc_name=pvc_name,
                expected_seed_configmap=seed_name,
            )

    def test_exact_pod_storage_allows_unrelated_sidecar_volume(self):
        p = self._provisioner()
        pod = self._pod()
        pod.spec.volumes.append(
            SimpleNamespace(name="scratch", empty_dir=SimpleNamespace())
        )
        pod.spec.containers.append(
            SimpleNamespace(
                name="metrics",
                volume_mounts=[SimpleNamespace(name="scratch")],
                volume_devices=[],
            )
        )

        assert (
            p._require_stateless_pod_storage_binding(
                pod,
                owner=self._owner(),
                expected_pvc_name=None,
                expected_seed_configmap=None,
            )
            is None
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("configured_pvc", [False, True])
    async def test_attempted_continuation_uses_immutable_pod_storage_plan(
        self, configured_pvc
    ):
        events = []
        db = _StrictCreationDB(events)
        p = self._provisioner(db)
        actual_pvc = (
            f"pvc-ws-thread-{self.THREAD_ID[:12]}" if not configured_pvc else None
        )
        p._pvc_enabled = configured_pvc
        pod = self._pod(pvc_name=actual_pvc)
        p._core_api.read_namespaced_pod.return_value = pod
        if actual_pvc:
            claim = self._claim(p)
            claim.spec.storage_class_name = "old-storage-class"
            p._storage_class = "new-storage-class"
            p._core_api.read_namespaced_persistent_volume_claim.return_value = claim
            p._core_api.read_namespaced_service.return_value = self._service(p)
        p._create_service = AsyncMock(return_value=True)
        p._wait_for_ready = AsyncMock(return_value="10.42.0.8")
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                (
                    f"k8s-pvc:{p._namespace}:{_TEST_RESOURCE_UID}"
                    if actual_pvc
                    else f"k8s-pod:{p._namespace}:{self.RUNTIME}"
                ),
                "SHA256:trusted",
                self.RUNTIME,
            )
        )
        reservation = await self._active_reservation(db)

        with patch(
            "orchestrator.services.container_provisioner.workspace_metering.open_interval",
            new=AsyncMock(return_value=None),
        ) as open_interval:
            assert await p.continue_stateless_workspace_creation(
                self._owner(),
                generation=self.GENERATION,
                expected_runtime_incarnation=self.RUNTIME,
                cpu="9",
                memory="99Gi",
                _creation_reservation=reservation,
            )

        p._core_api.create_namespaced_pod.assert_not_called()
        open_interval.assert_awaited_once_with(
            p._db,
            self._owner(),
            tier="sandbox",
            cpu="500m",
            memory="1Gi",
        )
        if actual_pvc:
            p._create_service.assert_awaited_once()
            assert (
                p._trusted_pod_ssh_identity.await_args.kwargs[
                    "expected_pvc_storage_class"
                ]
                == "old-storage-class"
            )
        else:
            p._create_service.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("replaced_resource", ["pvc", "seed_configmap", "service"])
    async def test_pinned_ready_attestation_rejects_resource_uid_replacement(
        self, replaced_resource
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        attempt = "12345678-1234-4234-8234-123456789abc"
        pvc_uid = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"
        seed_uid = "99999999-aaaa-4bbb-8ccc-dddddddddddd"
        service_uid = "aaaaaaaa-bbbb-4ccc-8ddd-ffffffffffff"
        replacement_uid = "bbbbbbbb-cccc-4ddd-8eee-ffffffffffff"
        p = self._provisioner()
        pvc_name = (
            f"pvc-ws-thread-{self.THREAD_ID[:12]}"
            if replaced_resource in {"pvc", "service"}
            else None
        )
        seed_name = (
            f"code-server-config-{self._owner().pod_name}"
            if replaced_resource == "seed_configmap"
            else None
        )

        def pin(resource):
            resource.metadata.labels.update(
                {
                    "srw.io/workspace-provision-attempt": attempt,
                    "srw.io/runtime-generation": self.GENERATION,
                }
            )
            return resource

        exact_pod = pin(self._pod(pvc_name=pvc_name, seed_name=seed_name))
        confirmed_pod = pin(self._pod(pvc_name=pvc_name, seed_name=seed_name))
        p._core_api.read_namespaced_pod.side_effect = [exact_pod, confirmed_pod]
        if pvc_name is not None:
            exact_claim = pin(self._claim(p, uid=pvc_uid))
            confirmed_claim = pin(
                self._claim(
                    p,
                    uid=(replacement_uid if replaced_resource == "pvc" else pvc_uid),
                )
            )
            exact_service = pin(self._service(p))
            confirmed_service = pin(self._service(p))
            if replaced_resource == "service":
                confirmed_service.metadata.uid = replacement_uid
            p._core_api.read_namespaced_persistent_volume_claim.side_effect = [
                exact_claim,
                confirmed_claim,
            ]
            p._core_api.read_namespaced_service.side_effect = [
                exact_service,
                confirmed_service,
            ]
        if seed_name is not None:
            exact_seed = pin(self._seed(p))
            confirmed_seed = pin(self._seed(p))
            confirmed_seed.metadata.uid = replacement_uid
            p._core_api.read_namespaced_config_map.side_effect = [
                exact_seed,
                confirmed_seed,
            ]

        with patch(
            "orchestrator.services.container_provisioner.k8s_stream",
            return_value="256 SHA256:trusted host (ED25519)",
        ):
            with pytest.raises(WorkspaceRuntimeAuthorityError, match="UID changed"):
                await p._trusted_pod_ssh_identity(
                    self._owner().pod_name,
                    pvc_name=pvc_name,
                    expected_owner=self._owner(),
                    expected_runtime_incarnation=self.RUNTIME,
                    expected_network_tier="internet-only",
                    expected_seed_configmap=seed_name,
                    expected_pvc_uid=(pvc_uid if pvc_name is not None else None),
                    expected_provision_attempt=attempt,
                    expected_runtime_generation=self.GENERATION,
                    expected_seed_configmap_uid=(
                        seed_uid if seed_name is not None else None
                    ),
                    expected_service_uid=(
                        service_uid if pvc_name is not None else None
                    ),
                )


class TestAuthenticatedWorkspaceReadiness:
    """Kubernetes readiness is not enough; the configured key must log in."""

    @staticmethod
    def _ready_pod():
        pod = MagicMock()
        pod.status.phase = "Running"
        pod.status.pod_ip = "10.42.0.50"
        container = MagicMock()
        container.ready = True
        pod.status.container_statuses = [container]
        return pod

    @pytest.mark.asyncio
    async def test_wait_for_ready_requires_authenticated_probe(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._core_api = MagicMock()
        provisioner._core_api.read_namespaced_pod.return_value = self._ready_pod()

        with (
            patch(
                "orchestrator.services.container_provisioner.resolve_ssh_key_path",
                return_value="/run/secrets/test-key",
            ),
            patch(
                "orchestrator.services.container_provisioner.workspace_private_key_fingerprint",
                return_value="SHA256:test",
            ),
            patch(
                "orchestrator.services.container_provisioner.wait_for_agent_ssh",
                new=AsyncMock(return_value=(True, 2, "")),
            ) as probe,
        ):
            result = await provisioner._wait_for_ready("workspace-test", timeout=1)

        assert result == "10.42.0.50"
        probe.assert_awaited_once_with(
            "10.42.0.50",
            30022,
            deadline_s=provisioner._ssh_auth_ready_timeout,
            connect_timeout_s=provisioner._ssh_auth_connect_timeout,
            interval_s=provisioner._ssh_auth_poll_interval,
            key_path="/run/secrets/test-key",
        )

    @pytest.mark.asyncio
    async def test_auth_rejection_is_not_published_as_ready(self):
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
            WorkspaceSSHAuthenticationError,
        )

        provisioner = ContainerProvisioner()
        provisioner._core_api = MagicMock()
        provisioner._core_api.read_namespaced_pod.return_value = self._ready_pod()

        with (
            patch(
                "orchestrator.services.container_provisioner.resolve_ssh_key_path",
                return_value="/run/secrets/test-key",
            ),
            patch(
                "orchestrator.services.container_provisioner.workspace_private_key_fingerprint",
                return_value="SHA256:test",
            ),
            patch(
                "orchestrator.services.container_provisioner.wait_for_agent_ssh",
                new=AsyncMock(return_value=(False, 3, "Permission denied (publickey)")),
            ),
        ):
            with pytest.raises(
                WorkspaceSSHAuthenticationError, match="rejected.*SSH key"
            ):
                await provisioner._wait_for_ready("workspace-test", timeout=1)

    @pytest.mark.asyncio
    async def test_create_workspace_records_auth_failure_instead_of_ready(self):
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
            WorkspaceSSHAuthenticationError,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = _PinnedSessionContainerDB()
        provisioner._core_api = MagicMock()
        provisioner._core_api.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )

        with patch.object(
            provisioner,
            "_wait_for_ready",
            new=AsyncMock(
                side_effect=WorkspaceSSHAuthenticationError(
                    "workspace rejected configured public key"
                )
            ),
        ):
            result = await provisioner.create_workspace(
                WorkspaceOwner.job("test-job-auth-123456")
            )

        assert result is False
        updates = [
            call.args[1]
            for call in provisioner._db.merge_workspace_container_context.call_args_list
        ]
        assert not any(update.get("status") == "failed" for update in updates)
        assert not any(update.get("status") == "ready" for update in updates)


class TestCreateWorkspacePvc:
    """Branch (a): PVC-backed workspaces (WORKSPACE_PVC_ENABLED).

    Covers BOTH owner kinds. Sessions were scoped out of v1 on the theory that
    they rehydrate from Postgres, but Postgres holds the conversation, not the
    working tree — and a session's pod is idle-reaped while the thread stays
    resumable, so emptyDir quietly destroyed files a user could still reopen.
    """

    @staticmethod
    def _provisioner(pvc_enabled: bool):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = True
        p._pvc_enabled = pvc_enabled
        p._pvc_size = "10Gi"
        p._db = _PinnedSessionContainerDB()
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                "k8s-pod:superhuman-remote-worker:11111111-1111-4111-8111-111111111111",
                "SHA256:trusted",
                _TEST_POD_UID,
            )
        )
        return p

    @staticmethod
    def _capture_core(pod_body: dict, pvc_body: dict | None = None):
        core = MagicMock()
        service_body = {}

        def create_pod(**kw):
            pod_body.update(kw.get("body", {}))
            return _pod_from_manifest(kw["body"])

        core.create_namespaced_pod = create_pod
        core.read_namespaced_pod.side_effect = lambda **kw: _pod_from_manifest(pod_body)
        if pvc_body is not None:

            def create_claim(**kw):
                pvc_body.update(kw.get("body", {}))
                return _pvc_from_manifest(kw["body"])

            core.create_namespaced_persistent_volume_claim = create_claim

        def create_service(**kw):
            service_body.update(kw["body"])
            return _service_from_manifest(kw["body"])

        core.create_namespaced_service = create_service
        core.read_namespaced_persistent_volume_claim = lambda **kw: (
            _pvc_from_manifest(pvc_body)
        )
        core.read_namespaced_service = lambda **kw: _service_from_manifest(service_body)
        return core

    @pytest.mark.asyncio
    async def test_pvc_mode_creates_and_mounts_pvc_for_job(self):
        p = self._provisioner(pvc_enabled=True)
        pod_body, pvc_body = {}, {}
        p._core_api = self._capture_core(pod_body, pvc_body)

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            result = await p.create_workspace(
                WorkspaceOwner.job("abcdef123456-rest-uuid")
            )

        assert result is True
        # Deterministic UUID-keyed PVC name + owner label + RWO access mode
        assert pvc_body["metadata"]["name"] == "pvc-workspace-abcdef123456"
        assert pvc_body["metadata"]["labels"]["srw/job-id"] == "abcdef123456-rest-uuid"
        assert pvc_body["spec"]["accessModes"] == ["ReadWriteOnce"]
        # The pod mounts the PVC, not an emptyDir
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert (
            vols["workspace-data"]["persistentVolumeClaim"]["claimName"]
            == "pvc-workspace-abcdef123456"
        )
        assert "emptyDir" not in vols["workspace-data"]

    @staticmethod
    def _released_job_db():
        """A job whose idle Pod was released with its claim kept: its record
        names the let-go Pod, whose settled preserve cleanup captured the
        claim."""

        class _ReleasedJobDB(_PinnedSessionContainerDB):
            def __init__(self):
                super().__init__()
                self.intent_reads = []

            async def get_job(self, job_id):
                return {
                    "id": job_id,
                    "status": "pending_review",
                    "context": {
                        "workspace_container": {
                            "status": "deleted",
                            "provisioner": "k8s",
                            "_runtime_incarnation": _SAVED_RUNTIME,
                        }
                    },
                }

            async def get_managed_repository_workspace_cleanup_intent(
                self,
                owner_id,
                *,
                owner_kind,
                scope,
                runtime_incarnation,
                intent_generation=None,
            ):
                self.intent_reads.append(
                    (owner_id, owner_kind, scope, runtime_incarnation)
                )
                return _cleanup_intent(pvc_uid=_TEST_RESOURCE_UID)

        return _ReleasedJobDB()

    @staticmethod
    def _new_claim_warnings(caplog):
        return [
            record.getMessage()
            for record in caplog.records
            if record.name == "orchestrator.services.container_provisioner"
            and record.levelname == "WARNING"
            and "a new, empty claim was made" in record.getMessage()
        ]

    @pytest.mark.asyncio
    async def test_a_job_whose_idle_pod_was_released_gets_its_claim_back_when_volumes_are_off(
        self, caplog
    ):
        owner = WorkspaceOwner.job("abcdef123456-rest-uuid")
        p = self._provisioner(pvc_enabled=False)
        p._db = self._released_job_db()
        pod_body = {}
        pvc_body = {
            "metadata": {
                "name": "pvc-workspace-abcdef123456",
                "namespace": p._namespace,
                "labels": {
                    "app": "srw-workspace",
                    "srw/component": "workspace-pvc",
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner.id,
                },
            },
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": p._storage_class,
            },
        }
        core = self._capture_core(pod_body, pvc_body)
        core.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=ApiException(status=409, reason="AlreadyExists")
        )
        p._core_api = core
        caplog.set_level(
            "WARNING", logger="orchestrator.services.container_provisioner"
        )

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            assert await p.create_workspace(owner) is True

        assert p._db.intent_reads == [
            (owner.id, "job", "workspace_container", _SAVED_RUNTIME)
        ]
        core.create_namespaced_persistent_volume_claim.assert_called_once()
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert (
            vols["workspace-data"]["persistentVolumeClaim"]["claimName"]
            == "pvc-workspace-abcdef123456"
        )
        assert self._new_claim_warnings(caplog) == []

    @pytest.mark.asyncio
    async def test_a_job_whose_claim_is_gone_gets_a_new_empty_one_and_a_warning(
        self, caplog
    ):
        owner = WorkspaceOwner.job("abcdef123456-rest-uuid")
        p = self._provisioner(pvc_enabled=False)
        p._db = self._released_job_db()
        pod_body, pvc_body = {}, {}
        p._core_api = self._capture_core(pod_body, pvc_body)
        caplog.set_level(
            "WARNING", logger="orchestrator.services.container_provisioner"
        )

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            assert await p.create_workspace(owner) is True

        assert pvc_body["metadata"]["name"] == "pvc-workspace-abcdef123456"
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert (
            vols["workspace-data"]["persistentVolumeClaim"]["claimName"]
            == "pvc-workspace-abcdef123456"
        )
        (warning,) = self._new_claim_warnings(caplog)
        assert "pvc-workspace-abcdef123456" in warning
        assert f"job {owner.id}" in warning

    @staticmethod
    async def _create_watching_the_git_arm(p, owner, **kwargs):
        """Create ``owner``'s workspace with the Git notice's arm replaced by
        a mock; the creation's answer and the mock."""
        with (
            patch.object(
                p, "_wait_for_ready", new_callable=AsyncMock, return_value="10.42.0.100"
            ),
            patch(
                "orchestrator.services.container_provisioner.arm_git_rebuild_notice",
                new_callable=AsyncMock,
            ) as arm,
        ):
            created = await p.create_workspace(owner, **kwargs)
        return created, arm

    @pytest.mark.asyncio
    async def test_a_job_whose_claim_is_gone_arms_the_git_notice(self):
        owner = WorkspaceOwner.job("abcdef123456-rest-uuid")
        p = self._provisioner(pvc_enabled=False)
        p._db = self._released_job_db()
        p._core_api = self._capture_core({}, {})

        created, arm = await self._create_watching_the_git_arm(p, owner)

        assert created is True
        # The row the creation read under its guard, before it wrote anything.
        arm.assert_awaited_once_with(
            p._db,
            job=await p._db.get_job(owner.id),
            path="ContainerProvisioner._prepare_workspace_reserved",
            volume_lost=True,
        )

    @pytest.mark.asyncio
    async def test_a_reattached_claim_arms_no_git_notice(self, caplog):
        owner = WorkspaceOwner.job("abcdef123456-rest-uuid")
        p = self._provisioner(pvc_enabled=False)
        p._db = self._released_job_db()
        pvc_body = {
            "metadata": {
                "name": "pvc-workspace-abcdef123456",
                "namespace": p._namespace,
                "labels": {
                    "app": "srw-workspace",
                    "srw/component": "workspace-pvc",
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner.id,
                },
            },
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": p._storage_class,
            },
        }
        core = self._capture_core({}, pvc_body)
        core.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=ApiException(status=409, reason="AlreadyExists")
        )
        p._core_api = core
        caplog.set_level(
            "WARNING", logger="orchestrator.services.container_provisioner"
        )

        created, arm = await self._create_watching_the_git_arm(p, owner)

        assert created is True
        assert self._new_claim_warnings(caplog) == []
        arm.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("accepted", [None, "another-claim", _TEST_RESOURCE_UID])
    async def test_a_job_restore_makes_a_new_claim_only_for_an_accepted_loss(
        self, caplog, accepted
    ):
        # A restore arms its own notice, whatever the volume setting says now.
        owner = WorkspaceOwner.job("abcdef123456-rest-uuid")
        p = self._provisioner(pvc_enabled=False)
        p._db = self._released_job_db()
        p._db.get_managed_repository_workspace_cleanup_intent_by_id = AsyncMock(
            return_value=_cleanup_intent(pvc_uid=_TEST_RESOURCE_UID)
        )
        job = await p._db.get_job(owner.id)
        job["context"]["workspace_restore"] = {"volume_loss_accepted": accepted}
        p._db.get_job = AsyncMock(return_value=job)
        pod_body, pvc_body = {}, {}
        p._core_api = core = self._capture_core(pod_body, pvc_body)

        def read_claim(**_kwargs):
            if not pvc_body:
                raise ApiException(status=404, reason="Not Found")
            return _pvc_from_manifest(pvc_body)

        core.read_namespaced_persistent_volume_claim = read_claim
        caplog.set_level(
            "WARNING", logger="orchestrator.services.container_provisioner"
        )

        created, arm = await self._create_watching_the_git_arm(
            p, owner, operation_kind="restore", operation_id=_SAVED_SUSPENSION
        )

        assert p._db._creation_reservation["operation_kind"] == "restore"
        arm.assert_not_awaited()
        if accepted != _TEST_RESOURCE_UID:
            assert created is False
            assert (pod_body, pvc_body) == ({}, {})
            assert self._new_claim_warnings(caplog) == []
            return
        (warning,) = self._new_claim_warnings(caplog)
        assert f"job {owner.id}" in warning
        assert pvc_body["metadata"]["name"] == "pvc-workspace-abcdef123456"

    @pytest.mark.asyncio
    async def test_a_session_whose_claim_is_gone_arms_no_git_notice(self, caplog):
        # A Session has no Git notice; its binding names the lost claim.
        strict = TestStrictStatelessWorkspaceCreation
        owner = strict._owner()
        db = _StrictCreationDB()
        db.thread["metadata"]["_workspace_binding"] = {
            "backing_id": f"k8s-pvc:superhuman-remote-worker:{_TEST_RESOURCE_UID}"
        }
        p = strict._provisioner(db)
        p._core_api = self._capture_core({}, {})
        caplog.set_level(
            "WARNING", logger="orchestrator.services.container_provisioner"
        )

        _created, arm = await self._create_watching_the_git_arm(
            p,
            owner,
            stateless_creation_generation=strict.GENERATION,
            allow_stateless_create=True,
        )

        (warning,) = self._new_claim_warnings(caplog)
        assert f"session {owner.id}" in warning
        arm.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("drift", "transport"),
        [
            ("exact", "timeout"),
            ("exact", "protocol"),
            ("retained_class", "protocol"),
            ("retained_uid_drift", "protocol"),
            ("retained_uid_after_bind", "protocol"),
            ("reservation", "timeout"),
            ("digest", "timeout"),
            ("effect_token", "timeout"),
            ("malformed_effect", "timeout"),
            ("pvc", "timeout"),
            ("pvc_uid", "timeout"),
            ("seed", "timeout"),
            ("seed_uid", "timeout"),
            ("image", "timeout"),
            ("network", "timeout"),
            ("owner", "timeout"),
            ("generation", "timeout"),
            ("stale_claim", "timeout"),
            ("cancelled", "timeout"),
            ("cancel_after_read", "timeout"),
        ],
    )
    async def test_job_accepted_pod_create_lost_response_requires_exact_adoption(
        self, drift, transport
    ):
        """An ordinary Job has no Session generation to rescue a lost 201.

        The apiserver accepts one PVC-backed Pod and loses only its response.
        The current reservation/effect, manifest digest, Pod UID and captured
        PVC UID must authorize exact read/adoption, or refuse success;
        another owner's/same-name Pod cannot count as successful creation.
        """

        class _CapturedJobDB(_PinnedSessionContainerDB):
            current = True

            def _creation_claim_matches(self, kwargs):
                return bool(
                    self.current
                    and self._creation_reservation.get("cancel_requested_at") is None
                    and super()._creation_claim_matches(kwargs)
                )

            async def begin_managed_repository_workspace_creation_effect(
                self, owner_id, **kwargs
            ):
                row = await super().begin_managed_repository_workspace_creation_effect(
                    owner_id, **kwargs
                )
                if row is not None:
                    effect = self._creation_reservation["external_effects"][
                        kwargs["resource_kind"]
                    ]
                    effect["claim_token"] = kwargs["claim_token"]
                    effect["ambiguity_until"] = "future"
                    # asyncpg's default jsonb decoder returns text in the
                    # live reservation row, not a Python mapping.
                    encoded_effects = json.dumps(
                        self._creation_reservation["external_effects"]
                    )
                    if kwargs["resource_kind"] == "pod":
                        if drift == "malformed_effect":
                            encoded_effects = "{"
                        elif drift == "effect_token":
                            decoded = json.loads(encoded_effects)
                            decoded["pod"]["claim_token"] += 1
                            encoded_effects = json.dumps(decoded)
                        elif drift == "digest":
                            row["desired_manifest_digest"] = "f" * 64
                    row["external_effects"] = encoded_effects
                return row

            async def record_managed_repository_workspace_creation_resource(
                self, owner_id, **kwargs
            ):
                if not self._creation_claim_matches(kwargs):
                    return False
                if kwargs["resource_kind"] in {"pvc", "seed"}:
                    key = (
                        "pvc_uid"
                        if kwargs["resource_kind"] == "pvc"
                        else "seed_configmap_uid"
                    )
                    self._creation_reservation[key] = kwargs["resource_uid"]
                return True

        owner = WorkspaceOwner.job("abcdef12-3456-4abc-8abc-123456789abc")
        p = self._provisioner(pvc_enabled=True)
        p._db = _CapturedJobDB()
        pod_body, pvc_body = {}, {}
        core = self._capture_core(pod_body, pvc_body)
        if drift in {"retained_class", "retained_uid_drift", "retained_uid_after_bind"}:
            from orchestrator.services.container_provisioner import _pvc_name_for

            retained_pvc_name = _pvc_name_for(owner)
            p._db.get_job = AsyncMock(
                return_value={
                    "id": owner.id,
                    "status": "paused",
                    "context": {"workspace_container": {"recovery_cleanup": {}}},
                }
            )
            p._db.get_workspace_recovery_storage = AsyncMock(
                return_value={
                    "pvc_uid": _TEST_RESOURCE_UID,
                    "resource_location": {"namespace": p._namespace},
                }
            )
            pvc_body.update(
                {
                    "metadata": {
                        "name": retained_pvc_name,
                        "namespace": p._namespace,
                        "labels": {
                            "app": "srw-workspace",
                            "srw/component": "workspace-pvc",
                            "srw.io/component": "agent-workspace",
                            owner.label_key: owner.id,
                        },
                    },
                    "spec": {
                        "accessModes": ["ReadWriteOnce"],
                        "storageClassName": "retained-historical-class",
                    },
                }
            )
            core.create_namespaced_persistent_volume_claim = MagicMock()
        seed_name = f"code-server-config-{owner.pod_name}"
        seed_uid = "33333333-4444-4555-8666-777777777777"
        p._resolve_ide_seed_files = AsyncMock(return_value={"settings.json": "{}"})
        p._create_seed_configmap = AsyncMock(return_value=seed_name)
        seed_configmap = _configmap_from_manifest(
            {
                "metadata": {
                    "name": seed_name,
                    "namespace": p._namespace,
                    "labels": {
                        "app": "srw-workspace",
                        "srw/component": "workspace-seed",
                        "srw.io/component": "agent-workspace",
                        owner.label_key: owner.id,
                    },
                    "annotations": {
                        "srw.io/workspace-creation-reservation": "33333333-3333-4333-8333-333333333333"
                    },
                },
                "data": {},
            },
            uid=seed_uid,
        )
        core.read_namespaced_config_map = MagicMock(return_value=seed_configmap)

        async def adopt_seed(*_args, **_kwargs):
            seed_configmap.metadata.owner_references = [
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "name": owner.pod_name,
                    "uid": _TEST_POD_UID,
                    "controller": True,
                }
            ]
            return True

        p._adopt_configmap = AsyncMock(side_effect=adopt_seed)
        accepted = {}

        def accepted_then_timeout(**kwargs):
            pod_body.update(kwargs["body"])
            accepted["pod"] = _pod_from_manifest(kwargs["body"])
            if drift == "reservation":
                accepted["pod"].metadata.annotations[
                    "srw.io/workspace-creation-reservation"
                ] = "99999999-9999-4999-8999-999999999999"
            elif drift == "pvc":
                next(
                    volume
                    for volume in accepted["pod"].spec.volumes
                    if volume["name"] == "workspace-data"
                )["persistentVolumeClaim"]["claimName"] = "pvc-workspace-other"
            elif drift == "seed":
                next(
                    volume
                    for volume in accepted["pod"].spec.volumes
                    if volume["name"] == "code-server-config"
                )["configMap"]["name"] = "code-server-config-other"
            elif drift in {"pvc_uid", "retained_uid_drift"}:
                core.read_namespaced_persistent_volume_claim = MagicMock(
                    return_value=_pvc_from_manifest(
                        pvc_body, uid="99999999-9999-4999-8999-999999999999"
                    )
                )
            elif drift == "seed_uid":
                seed_configmap.metadata.uid = "99999999-9999-4999-8999-999999999999"
            elif drift == "image":
                next(
                    container
                    for container in accepted["pod"].spec.containers
                    if container["name"] == "workspace"
                )["image"] = "untrusted:image"
            elif drift == "network":
                accepted["pod"].metadata.labels["srw.io/network-tier"] = "private"
            elif drift == "owner":
                accepted["pod"].metadata.labels[owner.label_key] = (
                    "99999999-9999-4999-8999-999999999999"
                )
            elif drift == "generation":
                accepted["pod"].metadata.annotations[
                    "srw.io/runtime-creation-generation"
                ] = "99999999-9999-4999-8999-999999999999"
            elif drift == "stale_claim":
                p._db.current = False
            elif drift == "cancelled":
                p._db._creation_reservation["cancel_requested_at"] = "now"
            if transport == "protocol":
                raise ProtocolError(
                    "Connection aborted.",
                    RemoteDisconnected("Remote end closed connection without response"),
                )
            raise TimeoutError("apiserver accepted Pod but response was lost")

        core.create_namespaced_pod = MagicMock(side_effect=accepted_then_timeout)

        def read_accepted_pod(**_kwargs):
            if drift == "cancel_after_read":
                p._db._creation_reservation["cancel_requested_at"] = "now"
            return accepted["pod"]

        core.read_namespaced_pod = MagicMock(side_effect=read_accepted_pod)
        p._core_api = core
        if drift in {"retained_class", "retained_uid_drift", "retained_uid_after_bind"}:
            assert await p.validate_workspace_recovery_storage(owner.id)
        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as wait:
            if drift == "retained_uid_after_bind":

                async def replace_retained_uid_after_bind(*_args, **_kwargs):
                    core.read_namespaced_persistent_volume_claim = MagicMock(
                        return_value=_pvc_from_manifest(
                            pvc_body, uid="99999999-9999-4999-8999-999999999999"
                        )
                    )
                    return "10.42.0.100"

                wait.side_effect = replace_retained_uid_after_bind
            else:
                wait.return_value = "10.42.0.100"
            result = await p.create_workspace(owner, fail_on_exited_container=True)

        reservation = p._db._creation_reservation
        assert reservation["owner_kind"] == "job"
        assert reservation["operation_kind"] == "create"
        assert reservation["scope"] == "workspace_container"
        assert reservation["claim_token"] == 1
        assert re.fullmatch(r"[0-9a-f]{64}", reservation["desired_manifest_digest"])
        assert reservation["external_effects"]["pod"]["issued_at"] is not None
        assert reservation["external_effects"]["pod"]["claim_token"] == 1
        assert reservation["external_effects"]["pod"]["observed_uid"] is None or (
            reservation["external_effects"]["pod"]["observed_uid"] == _TEST_POD_UID
        )
        assert reservation["pvc_uid"] == _TEST_RESOURCE_UID
        assert reservation["seed_configmap_uid"] == seed_uid
        assert pod_body["metadata"]["name"] == owner.pod_name
        assert (
            "srw.io/runtime-creation-generation"
            not in pod_body["metadata"]["annotations"]
        )
        assert (
            pod_body["metadata"]["annotations"][  # exact durable token
                "srw.io/workspace-creation-reservation"
            ]
            == reservation["id"]
        )
        assert core.create_namespaced_pod.call_count == 1
        assert result is (drift in {"exact", "retained_class"})
        if drift == "retained_uid_after_bind":
            wait.assert_awaited_once()
            assert reservation["pod_uid"] == _TEST_POD_UID
            assert not any(
                call.args[1].get("status") == "ready"
                for call in p._db.merge_workspace_container_context.await_args_list
            )
        elif drift not in {"exact", "retained_class"}:
            wait.assert_not_awaited()
            if drift in {
                "stale_claim",
                "cancelled",
                "digest",
                "effect_token",
                "malformed_effect",
            }:
                core.read_namespaced_pod.assert_not_called()
            p._db.merge_workspace_container_context.assert_not_awaited()
        else:
            assert reservation["runtime_incarnation"] == _TEST_POD_UID
            assert reservation["pod_uid"] == _TEST_POD_UID
            core.read_namespaced_pod.assert_called()
        if drift in {"retained_class", "retained_uid_drift", "retained_uid_after_bind"}:
            core.create_namespaced_persistent_volume_claim.assert_not_called()

    @pytest.mark.asyncio
    async def test_job_definite_pod_create_rejection_never_adopts_by_name(self):
        owner = WorkspaceOwner.job("abcdef12-3456-4abc-8abc-123456789abc")
        p = self._provisioner(pvc_enabled=False)
        p._core_api = MagicMock()
        p._core_api.create_namespaced_pod.side_effect = ApiException(status=403)

        assert await p.create_workspace(owner) is False
        p._core_api.create_namespaced_pod.assert_called_once()
        p._core_api.read_namespaced_pod.assert_not_called()
        assert p._db._creation_reservation.get("pod_uid") is None

    @pytest.mark.asyncio
    async def test_job_unissued_pod_effect_never_reads_or_creates_by_name(self):
        class _NoPodEffectDB(_PinnedSessionContainerDB):
            async def begin_managed_repository_workspace_creation_effect(
                self, owner_id, **kwargs
            ):
                if kwargs["resource_kind"] == "pod":
                    return None
                return await super().begin_managed_repository_workspace_creation_effect(
                    owner_id, **kwargs
                )

        owner = WorkspaceOwner.job("abcdef12-3456-4abc-8abc-123456789abc")
        p = self._provisioner(pvc_enabled=False)
        p._db = _NoPodEffectDB()
        p._core_api = MagicMock()

        assert await p.create_workspace(owner) is False
        p._core_api.create_namespaced_pod.assert_not_called()
        p._core_api.read_namespaced_pod.assert_not_called()
        assert "pod" not in p._db._creation_reservation["external_effects"]

    @pytest.mark.asyncio
    async def test_disabled_uses_emptydir_and_creates_no_pvc(self):
        p = self._provisioner(pvc_enabled=False)
        pod_body = {}
        core = self._capture_core(pod_body)
        core.create_namespaced_persistent_volume_claim = MagicMock()
        p._core_api = core

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        core.create_namespaced_persistent_volume_claim.assert_not_called()
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert "emptyDir" in vols["workspace-data"]
        assert "persistentVolumeClaim" not in vols["workspace-data"]

    @pytest.mark.asyncio
    async def test_pvc_mode_creates_and_mounts_pvc_for_session(self):
        """Sessions are PVC-backed on the same flag as jobs, under their own name.

        The mirror of test_pvc_mode_creates_and_mounts_pvc_for_job, and the
        create-side half of the invariant the reclaim rules protect: an ended
        session can only come back to its files if those files were on a volume
        in the first place.
        """
        p = self._provisioner(pvc_enabled=True)
        pod_body, pvc_body = {}, {}
        p._core_api = self._capture_core(pod_body, pvc_body)

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            result = await p.create_workspace(
                WorkspaceOwner.session("abcdef123456-thread-uuid")
            )

        assert result is True
        # Session prefix (mirrors the ws-thread-* pod split so `kubectl get
        # pod,pvc` reads straight), thread label, RWO access mode.
        assert pvc_body["metadata"]["name"] == "pvc-ws-thread-abcdef123456"
        assert (
            pvc_body["metadata"]["labels"]["srw/thread-id"]
            == "abcdef123456-thread-uuid"
        )
        assert pvc_body["spec"]["accessModes"] == ["ReadWriteOnce"]
        # The pod mounts the PVC, not an emptyDir
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert (
            vols["workspace-data"]["persistentVolumeClaim"]["claimName"]
            == "pvc-ws-thread-abcdef123456"
        )
        assert "emptyDir" not in vols["workspace-data"]

    def test_session_name_never_collides_with_a_job_name(self):
        """Distinct prefixes, so a job and a session sharing an id prefix can
        never be handed each other's volume."""
        from orchestrator.services.container_provisioner import _pvc_name_for

        shared = "abcdef123456-rest"
        assert _pvc_name_for(WorkspaceOwner.job(shared)) == "pvc-workspace-abcdef123456"
        assert (
            _pvc_name_for(WorkspaceOwner.session(shared))
            == "pvc-ws-thread-abcdef123456"
        )

    @pytest.mark.asyncio
    async def test_session_disabled_uses_emptydir_and_creates_no_pvc(self):
        """Mixed-fleet safety: one flag governs both kinds, and a cluster that
        hasn't flipped it keeps today's emptyDir behavior for sessions too."""
        p = self._provisioner(pvc_enabled=False)
        pod_body = {}
        core = self._capture_core(pod_body)
        core.create_namespaced_persistent_volume_claim = MagicMock()
        p._core_api = core

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            await p.create_workspace(WorkspaceOwner.session("abcdef123456-thread"))

        core.create_namespaced_persistent_volume_claim.assert_not_called()
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert "emptyDir" in vols["workspace-data"]
        assert "persistentVolumeClaim" not in vols["workspace-data"]

    @pytest.mark.asyncio
    async def test_session_pvc_create_failure_aborts_before_pod(self):
        """Fail closed for sessions too — never downgrade to emptyDir on a PVC
        error, which would trade a visible failure for silent data loss."""
        p = self._provisioner(pvc_enabled=True)
        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=Exception("PVC API down")
        )
        p._core_api = core

        result = await p.create_workspace(WorkspaceOwner.session("abcdef123456-thread"))

        assert result is False
        core.create_namespaced_pod.assert_not_called()
        # Pre-runtime failures remain on the durable reservation.  Projecting
        # ``failed`` onto the owner could rewrite a settled predecessor UID.
        p._db.merge_thread_workspace_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_pvc_create_failure_aborts_before_pod(self):
        p = self._provisioner(pvc_enabled=True)
        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=Exception("PVC API down")
        )
        p._core_api = core

        result = await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        assert result is False
        # No pod (or ConfigMap) provisioned once the prerequisite PVC failed
        core.create_namespaced_pod.assert_not_called()
        p._db.merge_workspace_container_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_pvc_quota_403_fails_closed_with_capacity_log(self, caplog):
        # Capacity guard (Phase 3a): a ResourceQuota rejection surfaces as a 403.
        # It must fail closed (no pod, no emptyDir fallback — capacity exhaustion
        # never silently drops durability) AND log a distinct capacity-exceeded
        # line so an operator/alert can tell "fleet at capacity" from a genuine
        # infra failure (which logs the generic "Failed to create PVC").
        import logging

        p = self._provisioner(pvc_enabled=True)

        class _QuotaExc(Exception):
            status = 403
            body = "exceeded quota: srw-workspace-storage, requested: ..."

        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=_QuotaExc()
        )
        core.read_namespaced_persistent_volume_claim = MagicMock(
            side_effect=ApiException(status=404)
        )
        p._core_api = core

        with caplog.at_level(logging.ERROR):
            result = await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        assert result is False
        core.create_namespaced_pod.assert_not_called()
        p._db.merge_workspace_container_context.assert_not_awaited()
        # Distinct, greppable capacity signal (not the generic "Failed to create")
        assert "capacity quota exceeded" in caplog.text.lower()

    @pytest.mark.asyncio
    async def test_a_full_quota_does_not_keep_a_session_from_its_volume(self):
        p = self._provisioner(pvc_enabled=True)
        pod_body, pvc_body = {}, {}
        p._core_api = self._capture_core(pod_body, pvc_body)

        def quota_is_full(**kw):
            # The claim that is there was made with the same manifest.
            pvc_body.update(kw["body"])
            raise ApiException(status=403, reason="Forbidden")

        p._core_api.create_namespaced_persistent_volume_claim = quota_is_full

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            result = await p.create_workspace(
                WorkspaceOwner.session("abcdef123456-thread-uuid")
            )

        assert result is True
        vols = {v["name"]: v for v in pod_body["spec"]["volumes"]}
        assert (
            vols["workspace-data"]["persistentVolumeClaim"]["claimName"]
            == "pvc-ws-thread-abcdef123456"
        )

    @pytest.mark.asyncio
    async def test_create_pvc_returns_status_created_reused_none(self):
        # The recreate path keys the single-replica fallback on this: "reused"
        # (409, or 403 with a claim there) = a reattach (can wedge on a dead
        # node), "created" = fresh.
        p = self._provisioner(pvc_enabled=True)

        class _Exc(Exception):
            def __init__(self, status):
                self.status = status

        p._core_api = MagicMock()
        p._core_api.create_namespaced_persistent_volume_claim = MagicMock()
        assert await p._create_pvc("pvc-x") == "created"
        p._core_api.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=_Exc(409)
        )
        assert await p._create_pvc("pvc-x") == "reused"
        p._core_api.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=_Exc(403)
        )
        assert await p._create_pvc("pvc-x") == "reused"
        p._core_api.read_namespaced_persistent_volume_claim = MagicMock(
            side_effect=_Exc(404)
        )
        assert await p._create_pvc("pvc-x") is None
        p._core_api.create_namespaced_persistent_volume_claim = MagicMock(
            side_effect=_Exc(500)
        )
        assert await p._create_pvc("pvc-x") is None

    @pytest.mark.asyncio
    async def test_pod_volume_attach_failing_matches_attach_events(self):
        p = self._provisioner(pvc_enabled=True)
        p._core_api = MagicMock()

        def _events(reason="", message=""):
            ev = MagicMock()
            ev.reason, ev.message = reason, message
            res = MagicMock()
            res.items = [ev]
            return res

        p._core_api.list_namespaced_event = MagicMock(
            return_value=_events(reason="FailedAttachVolume")
        )
        assert await p._pod_volume_attach_failing("pod-x") is True
        p._core_api.list_namespaced_event = MagicMock(
            return_value=_events(message="Multi-Attach error for volume pvc-...")
        )
        assert await p._pod_volume_attach_failing("pod-x") is True
        # An unrelated event must NOT look like a volume failure (no false discard)
        p._core_api.list_namespaced_event = MagicMock(
            return_value=_events(reason="Scheduled")
        )
        assert await p._pod_volume_attach_failing("pod-x") is False

    @pytest.mark.asyncio
    async def test_reattach_wedged_on_dead_node_defers_without_fresh_authority(self):
        # Destructive fresh recovery remains dark until a distinct process-zero
        # and exact-volume rollover protocol exists.
        from orchestrator.services.container_provisioner import RuntimeDeletionOutcome

        p = self._provisioner(pvc_enabled=True)
        pod_body = {}
        pvc_body = {
            "metadata": {
                "name": "pvc-workspace-abcdef123456",
                "namespace": p._namespace,
                "labels": {
                    "app": "srw-workspace",
                    "srw/component": "workspace-pvc",
                    "srw.io/component": "agent-workspace",
                    "srw/job-id": "abcdef123456-rest",
                },
            },
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": p._storage_class,
                "volumeMode": "Filesystem",
            },
        }
        p._core_api = self._capture_core(pod_body, pvc_body)
        p._create_pvc = AsyncMock(side_effect=["reused", "created"])  # reattach→fresh
        p._delete_pvc_and_wait = AsyncMock()
        p.delete_workspace_with_outcome = AsyncMock(
            return_value=RuntimeDeletionOutcome("current_deleted")
        )
        p.release_absent_workspace = AsyncMock(return_value=True)
        p._pod_volume_attach_failing = AsyncMock(return_value=True)

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.side_effect = [None, "10.42.0.5"]  # wedged reattach, then fresh ready
            result = await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        # The existing attempt remains a retryable creating generation, but
        # no destructive fresh-PVC fallback is entered.
        assert result is True
        assert p._create_pvc.await_count == 1
        p._delete_pvc_and_wait.assert_not_awaited()
        p.delete_workspace_with_outcome.assert_not_awaited()
        p.release_absent_workspace.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reattach_not_ready_but_volume_ok_does_not_discard(self):
        # Guard: a slow/odd reattach that is NOT a volume-attach failure must keep
        # the existing PVC (status=creating), never discard data.
        p = self._provisioner(pvc_enabled=True)
        p._core_api = self._capture_core({})
        p._create_pvc = AsyncMock(return_value="reused")
        p._delete_pvc_and_wait = AsyncMock()
        p.delete_workspace = AsyncMock(return_value=True)
        p._pod_volume_attach_failing = AsyncMock(return_value=False)

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = None
            result = await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        assert result is False
        p._delete_pvc_and_wait.assert_not_awaited()
        p.delete_workspace.assert_not_awaited()
        assert p._create_pvc.await_count == 1  # no fresh recreate
        assert not any(
            c[0][1].get("status") == "failed"
            for c in p._db.merge_workspace_container_context.call_args_list
        )

    @pytest.mark.asyncio
    async def test_fresh_create_timeout_never_discards(self):
        # A first-time create ("created", not a reattach) that times out must
        # NEVER hit the fallback — there is no prior data to preserve/discard.
        p = self._provisioner(pvc_enabled=True)
        p._core_api = self._capture_core({})
        p._create_pvc = AsyncMock(return_value="created")
        p._pod_volume_attach_failing = AsyncMock(return_value=True)
        p._delete_pvc_and_wait = AsyncMock()

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = None
            await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        p._pod_volume_attach_failing.assert_not_awaited()  # gated off (not reattach)
        p._delete_pvc_and_wait.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_fallback_kill_switch_disables_discard(self):
        # WORKSPACE_REATTACH_FRESH_FALLBACK=false → pure reattach-or-creating,
        # never discards (operator kill-switch for the data-destructive path).
        p = self._provisioner(pvc_enabled=True)
        p._fresh_fallback_enabled = False
        p._core_api = self._capture_core({})
        p._create_pvc = AsyncMock(return_value="reused")
        p._pod_volume_attach_failing = AsyncMock(return_value=True)
        p._delete_pvc_and_wait = AsyncMock()

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = None
            await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        p._pod_volume_attach_failing.assert_not_awaited()  # short-circuited by flag
        p._delete_pvc_and_wait.assert_not_awaited()


class TestWorkspaceService:
    """Option 1: stable headless Service so reattach/recovery reconnects to a
    constant DNS name instead of an ephemeral pod IP."""

    @staticmethod
    def _provisioner(pvc_enabled: bool):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = True
        p._pvc_enabled = pvc_enabled
        p._pvc_size = "10Gi"
        p._db = _PinnedSessionContainerDB()
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                "k8s-pvc:superhuman-remote-worker:22222222-2222-4222-8222-222222222222",
                "SHA256:trusted",
                _TEST_POD_UID,
            )
        )
        return p

    @staticmethod
    def _ready_ctx(p):
        """The updates dict from the status=ready _set_context call."""
        for call in p._db.merge_workspace_container_context.call_args_list:
            updates = call[0][1]
            if updates.get("status") == "ready":
                return updates
        return {}

    @staticmethod
    def _ready_thread_ctx(p):
        """_ready_ctx for a session — _set_context routes threads to the other
        merge helper."""
        for call in p._db.merge_thread_workspace_context.call_args_list:
            updates = call[0][1]
            if updates.get("status") == "ready":
                return updates
        return {}

    @pytest.mark.asyncio
    async def test_pvc_mode_creates_headless_service_and_sets_dns_host(self):
        p = self._provisioner(pvc_enabled=True)
        svc_body = {}
        pvc_body = {}
        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_persistent_volume_claim = lambda **kw: (
            pvc_body.update(kw["body"]) or _pvc_from_manifest(kw["body"])
        )
        core.create_namespaced_service = lambda **kw: (
            svc_body.update(kw["body"]) or _service_from_manifest(kw["body"])
        )
        core.read_namespaced_persistent_volume_claim = lambda **_kw: (
            _pvc_from_manifest(pvc_body)
        )
        core.read_namespaced_service = lambda **_kw: _service_from_manifest(svc_body)
        core.read_namespaced_pod.side_effect = lambda **kw: (
            _pod_from_manifest(core.create_namespaced_pod.call_args.kwargs["body"])
        )
        p._core_api = core

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            ok = await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        assert ok is True
        # Headless Service named after the pod, selecting the workspace pod, ssh port
        assert svc_body["metadata"]["name"] == "workspace-abcdef123456"
        assert svc_body["spec"]["clusterIP"] == "None"
        assert svc_body["spec"]["selector"]["srw/job-id"] == "abcdef123456-rest"
        assert svc_body["spec"]["selector"]["app"] == "srw-workspace"
        assert 30022 in {pp["port"] for pp in svc_body["spec"]["ports"]}
        # The agent is handed the stable DNS, not the ephemeral IP
        assert (
            self._ready_ctx(p).get("host")
            == f"workspace-abcdef123456.{p._namespace}.svc.cluster.local"
        )
        assert self._ready_ctx(p).get("_runtime_incarnation") == _TEST_POD_UID

    @pytest.mark.asyncio
    async def test_pvc_mode_creates_headless_service_for_sessions_too(self):
        """A PVC-backed session outlives its pod by design, so it needs the
        stable DNS at least as much as a job: the agent caches its SSH dial
        target, and every idle-reap-then-resume hands it a new pod IP."""
        p = self._provisioner(pvc_enabled=True)
        svc_body = {}
        pvc_body = {}
        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_persistent_volume_claim = lambda **kw: (
            pvc_body.update(kw["body"]) or _pvc_from_manifest(kw["body"])
        )
        core.create_namespaced_service = lambda **kw: (
            svc_body.update(kw["body"]) or _service_from_manifest(kw["body"])
        )
        core.read_namespaced_persistent_volume_claim = lambda **_kw: (
            _pvc_from_manifest(pvc_body)
        )
        core.read_namespaced_service = lambda **_kw: _service_from_manifest(svc_body)
        p._core_api = core

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            ok = await p.create_workspace(WorkspaceOwner.session("abcdef123456-thread"))

        assert ok is True
        assert svc_body["metadata"]["name"] == "ws-thread-abcdef123456"
        assert svc_body["spec"]["clusterIP"] == "None"
        assert svc_body["spec"]["selector"]["srw/thread-id"] == "abcdef123456-thread"
        assert (
            self._ready_thread_ctx(p).get("host")
            == f"ws-thread-abcdef123456.{p._namespace}.svc.cluster.local"
        )

    @pytest.mark.asyncio
    async def test_disabled_creates_no_service_and_no_host(self):
        p = self._provisioner(pvc_enabled=False)
        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_service = MagicMock()
        p._core_api = core

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            await p.create_workspace(WorkspaceOwner.job("abcdef123456-rest"))

        core.create_namespaced_service.assert_not_called()
        # emptyDir workspaces keep the IP path (no stable host)
        assert "host" not in self._ready_ctx(p)

    @pytest.mark.asyncio
    async def test_disabled_creates_no_service_for_sessions_either(self):
        p = self._provisioner(pvc_enabled=False)
        core = MagicMock()
        core.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        core.create_namespaced_service = MagicMock()
        p._core_api = core

        with patch.object(p, "_wait_for_ready", new_callable=AsyncMock) as w:
            w.return_value = "10.42.0.100"
            await p.create_workspace(WorkspaceOwner.session("abcdef123456-thread"))

        core.create_namespaced_service.assert_not_called()
        assert "host" not in self._ready_thread_ctx(p)

    @pytest.mark.asyncio
    async def test_delete_service_idempotent_on_404(self):
        p = self._provisioner(pvc_enabled=True)
        core = MagicMock()
        not_found = type("ApiErr", (Exception,), {"status": 404})()
        core.delete_namespaced_service = MagicMock(side_effect=not_found)
        p._core_api = core
        assert await p._delete_service(WorkspaceOwner.job("abcdef123456-rest")) is True

    @pytest.mark.asyncio
    async def test_create_service_idempotent_on_409(self):
        p = self._provisioner(pvc_enabled=True)
        core = MagicMock()
        conflict = type("ApiErr", (Exception,), {"status": 409})()
        core.create_namespaced_service = MagicMock(side_effect=conflict)
        p._core_api = core
        assert await p._create_service(WorkspaceOwner.job("abcdef123456-rest")) is True


class TestDeleteWorkspace:
    """Tests for workspace deletion."""

    @staticmethod
    def _intent(runtime):
        return {
            "id": "22222222-2222-4222-8222-222222222222",
            "intent_generation": 1,
            "runtime_incarnation": runtime,
            "resource_policy": "preserve",
            "reclaim_shared_resources": False,
            "resources_captured_at": "now",
            "claimed_by": "unit-cleanup",
            "claim_token": 7,
            "seed_configmap_uid": None,
        }

    @pytest.mark.parametrize(
        "state", ("current_deleted", "stale_target_settled", "refused")
    )
    def test_runtime_deletion_outcome_requires_explicit_state(self, state):
        from orchestrator.services.container_provisioner import (
            RuntimeDeletionOutcome,
        )

        outcome = RuntimeDeletionOutcome(state)

        with pytest.raises(TypeError, match="must be inspected explicitly"):
            bool(outcome)

    @pytest.mark.asyncio
    async def test_delete_workspace_success(self):
        """Exact deletion removes only the pod and its seed."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = MagicMock()
        provisioner._db.merge_workspace_container_context = AsyncMock(return_value=True)
        provisioner._ensure_managed_repository_process_zero_before_delete = AsyncMock(
            return_value=True
        )
        provisioner._cleanup_claim_is_current = AsyncMock(return_value=True)
        provisioner._managed_repository_process_zero_replay_authority = AsyncMock(
            return_value="current"
        )
        provisioner._delete_seed_configmap = AsyncMock(return_value=True)

        mock_core_api = MagicMock()
        mock_core_api.delete_namespaced_pod = MagicMock()
        owner = WorkspaceOwner.job("test-job-123456")
        mock_core_api.read_namespaced_pod = MagicMock(return_value=_owned_pod(owner))
        provisioner._core_api = mock_core_api

        result = await provisioner.delete_workspace_with_outcome(
            owner,
            expected_runtime_incarnation=_TEST_POD_UID,
            cleanup_intent=self._intent(_TEST_POD_UID),
            _mutation_guard_held=True,
        )

        assert result.current_deleted
        mock_core_api.delete_namespaced_pod.assert_called_once()
        provisioner._db.merge_workspace_container_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_delete_workspace_already_gone(self):
        """An exact 404 settles only Pod/seed; context remains fenced."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = MagicMock()
        provisioner._db.merge_workspace_container_context = AsyncMock(return_value=True)
        provisioner._db.managed_repository_workspace_process_zero_is_current = (
            AsyncMock(return_value=True)
        )
        provisioner._cleanup_claim_is_current = AsyncMock(return_value=True)
        provisioner._managed_repository_process_zero_replay_authority = AsyncMock(
            return_value="current"
        )
        provisioner._delete_seed_configmap = AsyncMock(return_value=True)

        mock_404 = MagicMock()
        mock_404.status = 404
        mock_core_api = MagicMock()
        mock_core_api.delete_namespaced_pod = MagicMock(side_effect=mock_404)
        provisioner._core_api = mock_core_api

        # Simulate K8s ApiException with status 404

        error = Exception("Not Found")
        error.status = 404
        mock_core_api.delete_namespaced_pod = MagicMock(side_effect=error)
        mock_core_api.read_namespaced_pod = MagicMock(side_effect=error)

        runtime = "11111111-1111-4111-8111-111111111111"
        result = await provisioner.delete_workspace_with_outcome(
            WorkspaceOwner.job("test-job-123456"),
            expected_runtime_incarnation=runtime,
            cleanup_intent=self._intent(runtime),
            _mutation_guard_held=True,
        )
        assert result.current_deleted
        provisioner._db.merge_workspace_container_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_legacy_delete_wrapper_refuses_before_kubernetes_mutation(self):
        """The bool API cannot partially delete and then report failure."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._core_api = MagicMock()

        result = await provisioner.delete_workspace(
            WorkspaceOwner.job("test-job-123456")
        )
        assert result is False
        provisioner._core_api.read_namespaced_pod.assert_not_called()
        provisioner._core_api.delete_namespaced_pod.assert_not_called()

    @pytest.mark.asyncio
    async def test_strict_delete_acceptance_does_not_clear_uid_before_404(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        runtime = "11111111-1111-4111-8111-111111111111"
        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = MagicMock()
        provisioner._db.merge_thread_workspace_context = AsyncMock(return_value=True)
        provisioner._ensure_managed_repository_process_zero_before_delete = AsyncMock(
            return_value=True
        )
        provisioner._cleanup_claim_is_current = AsyncMock(return_value=True)
        provisioner._managed_repository_process_zero_replay_authority = AsyncMock(
            return_value="current"
        )
        provisioner._core_api = MagicMock()
        provisioner._wait_for_exact_workspace_pod_absent = AsyncMock(return_value=False)
        owner = WorkspaceOwner.session("test-thread-123456")
        provisioner._core_api.read_namespaced_pod.return_value = _owned_pod(
            owner,
            uid=runtime,
        )

        assert (
            await provisioner.delete_workspace_with_outcome(
                owner,
                expected_runtime_incarnation=runtime,
                wait_for_exact_absence=True,
                cleanup_intent=self._intent(runtime),
                _mutation_guard_held=True,
            )
        ).state == "refused"

        provisioner._wait_for_exact_workspace_pod_absent.assert_awaited_once_with(
            owner,
            expected_runtime_incarnation=runtime,
            timeout=30,
        )
        provisioner._db.merge_thread_workspace_context.assert_not_awaited()
        provisioner._core_api.delete_namespaced_config_map.assert_not_called()

    @pytest.mark.asyncio
    async def test_strict_delete_leaves_uid_fenced_after_exact_404(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        runtime = "11111111-1111-4111-8111-111111111111"
        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = MagicMock()
        provisioner._db.merge_thread_workspace_context = AsyncMock(return_value=True)
        provisioner._ensure_managed_repository_process_zero_before_delete = AsyncMock(
            return_value=True
        )
        provisioner._cleanup_claim_is_current = AsyncMock(return_value=True)
        provisioner._managed_repository_process_zero_replay_authority = AsyncMock(
            return_value="current"
        )
        provisioner._core_api = MagicMock()
        provisioner._wait_for_exact_workspace_pod_absent = AsyncMock(return_value=True)
        provisioner._delete_seed_configmap = AsyncMock(return_value=True)
        owner = WorkspaceOwner.session("test-thread-123456")
        provisioner._core_api.read_namespaced_pod.return_value = _owned_pod(
            owner,
            uid=runtime,
        )

        assert (
            await provisioner.delete_workspace_with_outcome(
                owner,
                expected_runtime_incarnation=runtime,
                wait_for_exact_absence=True,
                cleanup_intent=self._intent(runtime),
                _mutation_guard_held=True,
            )
        ).current_deleted
        provisioner._db.merge_thread_workspace_context.assert_not_awaited()
        provisioner._delete_seed_configmap.assert_awaited_once_with(
            owner.pod_name,
            expected_owner=owner,
            expected_pod_uid=runtime,
            expected_configmap_uid=None,
        )

    @pytest.mark.asyncio
    async def test_strict_delete_seed_failure_keeps_runtime_context_for_retry(self):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        runtime = "11111111-1111-4111-8111-111111111111"
        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._db = MagicMock()
        provisioner._db.merge_thread_workspace_context = AsyncMock(return_value=True)
        provisioner._core_api = MagicMock()
        provisioner._wait_for_exact_workspace_pod_absent = AsyncMock(return_value=True)
        provisioner._delete_seed_configmap = AsyncMock(return_value=False)
        provisioner._ensure_managed_repository_process_zero_before_delete = AsyncMock(
            return_value=True
        )
        provisioner._cleanup_claim_is_current = AsyncMock(return_value=True)
        provisioner._managed_repository_process_zero_replay_authority = AsyncMock(
            return_value="current"
        )
        owner = WorkspaceOwner.session("test-thread-123456")
        provisioner._core_api.read_namespaced_pod.return_value = _owned_pod(
            owner,
            uid=runtime,
        )

        assert (
            await provisioner.delete_workspace_with_outcome(
                owner,
                expected_runtime_incarnation=runtime,
                wait_for_exact_absence=True,
                cleanup_intent=self._intent(runtime),
                _mutation_guard_held=True,
            )
        ).state == "refused"

        provisioner._db.merge_thread_workspace_context.assert_not_awaited()


class TestGetWorkspaceStatus:
    """Tests for workspace status queries."""

    @pytest.mark.asyncio
    async def test_status_running_pod(self):
        """Returns correct status for a running pod."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True

        mock_pod = MagicMock()
        mock_pod.status.phase = "Running"
        mock_pod.status.pod_ip = "10.42.0.50"
        mock_cs = MagicMock()
        mock_cs.ready = True
        mock_pod.status.container_statuses = [mock_cs]
        mock_pod = _owned_pod(WorkspaceOwner.job("test-job-123456"))
        mock_pod.status.pod_ip = "10.42.0.50"

        mock_core_api = MagicMock()
        mock_core_api.read_namespaced_pod = MagicMock(return_value=mock_pod)
        provisioner._core_api = mock_core_api

        # Mock asyncio.to_thread to execute the function synchronously
        async def fake_to_thread(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        with patch(
            "orchestrator.services.container_provisioner.asyncio.to_thread",
            side_effect=fake_to_thread,
        ):
            result = await provisioner.get_workspace_status(
                WorkspaceOwner.job("test-job-123456")
            )

        assert result is not None
        assert result["phase"] == "Running"
        assert result["pod_ip"] == "10.42.0.50"
        assert result["ready"] is True
        assert result["pod_name"] == "workspace-test-job-123"

    @pytest.mark.asyncio
    async def test_status_not_found(self):
        """Returns None for a non-existent pod."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True

        error = Exception("Not Found")
        error.status = 404
        mock_core_api = MagicMock()
        mock_core_api.read_namespaced_pod = MagicMock(side_effect=error)
        provisioner._core_api = mock_core_api

        result = await provisioner.get_workspace_status(
            WorkspaceOwner.job("test-job-123456")
        )
        assert result is None

    @pytest.mark.asyncio
    async def test_status_not_available(self):
        """Returns None when K8s is not available."""
        from orchestrator.services.container_provisioner import (
            ContainerProvisioner,
        )

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = False

        result = await provisioner.get_workspace_status(
            WorkspaceOwner.job("test-job-123456")
        )
        assert result is None


class TestDispatchHelpers:
    """Tests for the dispatch helper logic.

    These test the logic directly rather than importing from orchestrator.main,
    which requires database and service dependencies that aren't available in
    the test environment. The logic is simple enough to test inline.
    """

    @staticmethod
    def _parse_config_override(job: dict) -> dict:
        """Replicate config_override parsing from orchestrator/main.py."""
        import json

        co = job.get("config_override") or {}
        if isinstance(co, str):
            try:
                co = json.loads(co)
            except (json.JSONDecodeError, TypeError):
                co = {}
        return co

    @staticmethod
    def _get_backend(job: dict) -> str | None:
        """Extract workspace backend from config_override."""
        import json

        co = job.get("config_override") or {}
        if isinstance(co, str):
            try:
                co = json.loads(co)
            except (json.JSONDecodeError, TypeError):
                co = {}
        return co.get("workspace", {}).get("backend")

    @staticmethod
    def _get_container_context(job: dict) -> dict:
        """Replicate _get_container_context from orchestrator/main.py."""
        import json

        ctx = job.get("context") or {}
        if isinstance(ctx, str):
            try:
                ctx = json.loads(ctx)
            except (json.JSONDecodeError, TypeError):
                ctx = {}
        return ctx.get("workspace_container", {})

    def test_job_needs_container_explicit(self):
        """Job with backend: container is detected."""
        import json

        job = {
            "config_override": json.dumps({"workspace": {"backend": "container"}}),
        }
        assert self._get_backend(job) == "container"

    def test_job_needs_container_explicit_sandbox(self):
        """Job with backend: sandbox is detected."""
        import json

        job = {
            "config_override": json.dumps({"workspace": {"backend": "sandbox"}}),
        }
        assert self._get_backend(job) == "sandbox"

    def test_job_no_explicit_backend(self):
        """Job with no backend returns None (default behavior)."""
        job = {"config_override": "{}"}
        assert self._get_backend(job) is None

    def test_get_container_context_present(self):
        """Extracts workspace_container from job context."""
        import json

        job = {
            "context": json.dumps(
                {
                    "workspace_container": {
                        "status": "ready",
                        "pod_ip": "10.42.0.100",
                    }
                }
            )
        }
        ctx = self._get_container_context(job)
        assert ctx["status"] == "ready"
        assert ctx["pod_ip"] == "10.42.0.100"

    def test_get_container_context_missing(self):
        """Returns empty dict when workspace_container not in context."""
        job = {"context": "{}"}
        ctx = self._get_container_context(job)
        assert ctx == {}

    def test_get_container_context_dict_input(self):
        """Handles context as dict (not JSON string)."""
        job = {
            "context": {
                "workspace_container": {"status": "creating"},
            }
        }
        ctx = self._get_container_context(job)
        assert ctx["status"] == "creating"

    def test_get_container_context_none(self):
        """Handles None context gracefully."""
        job = {"context": None}
        ctx = self._get_container_context(job)
        assert ctx == {}

    def test_get_container_context_invalid_json(self):
        """Handles malformed JSON context gracefully."""
        job = {"context": "not-valid-json"}
        ctx = self._get_container_context(job)
        assert ctx == {}


class TestCreateWorkspaceTeardownRace:
    """Restore-path 409 resolution — the suspend→resume teardown race.

    Issue: session_agent_drift_drain_kills_idle_sessions (option c). A
    just-suspended session leaves its old pod (same deterministic name)
    Terminating inside its delete grace; a fast resume 409s on create.
    """

    @staticmethod
    def _conflict() -> Exception:
        err = Exception("Conflict")
        err.status = 409
        return err

    @staticmethod
    async def _sync_to_thread(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    def _provisioner(self, monkeypatch):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._namespace = "test-ns"
        provisioner._db = _PinnedSessionContainerDB()
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{provisioner._namespace}:{_TEST_POD_UID}",
                "SHA256:trusted",
                _TEST_POD_UID,
            )
        )
        monkeypatch.setattr(
            provisioner,
            "_resolve_network_tier",
            AsyncMock(return_value="internet-only"),
        )
        monkeypatch.setattr(
            provisioner,
            "_adopt_configmap",
            AsyncMock(return_value=True),
        )
        monkeypatch.setattr(
            provisioner, "_wait_for_ready", AsyncMock(return_value="10.0.0.9")
        )
        return provisioner

    @pytest.mark.asyncio
    async def test_terminating_pod_waits_then_recreates(self, monkeypatch):
        """409 + incumbent Terminating → wait for teardown, then recreate fresh."""
        provisioner = self._provisioner(monkeypatch)

        create_seq = [self._conflict(), "fresh"]

        def fake_create(**kwargs):
            item = create_seq.pop(0)
            if isinstance(item, Exception):
                raise item
            return _pod_from_manifest(kwargs["body"])

        owner = WorkspaceOwner.session("thread-abc12345")
        terminating = _owned_pod(owner, namespace="test-ns", deleting=True)

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(side_effect=fake_create)
        mock_core_api.read_namespaced_pod = MagicMock(return_value=terminating)
        provisioner._core_api = mock_core_api

        monkeypatch.setattr(
            provisioner, "_wait_for_pod_gone", AsyncMock(return_value=True)
        )
        with patch(
            "orchestrator.services.container_provisioner.asyncio.to_thread",
            side_effect=self._sync_to_thread,
        ):
            ok = await provisioner.create_pinned_thread_workspace(owner.id)

        assert ok is True
        # First create 409'd, second (post-teardown) succeeded.
        assert mock_core_api.create_namespaced_pod.call_count == 2
        provisioner._wait_for_pod_gone.assert_awaited_once()
        # Fresh pod → ConfigMap adopted.
        provisioner._adopt_configmap.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_live_pod_is_idempotent_adopt(self, monkeypatch):
        """409 + incumbent live (no deletion ts) → idempotent, no recreate/adopt."""
        provisioner = self._provisioner(monkeypatch)

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(side_effect=self._conflict())
        owner = WorkspaceOwner.session("thread-abc12345")
        live = _pod_from_manifest(
            provisioner._build_pod_manifest(
                pod_name=owner.pod_name,
                owner=owner,
                image=provisioner._workspace_image,
                cpu="500m",
                memory="1Gi",
                cpu_limit="2000m",
                memory_limit="4Gi",
                network_tier="internet-only",
                pinned_runtime_generation=_PinnedSessionContainerDB.GENERATION,
                pinned_provision_attempt=_PinnedSessionContainerDB.ATTEMPT,
            )
        )
        live.metadata.namespace = "test-ns"
        mock_core_api.read_namespaced_pod = MagicMock(return_value=live)
        provisioner._core_api = mock_core_api

        gone = AsyncMock(return_value=True)
        monkeypatch.setattr(provisioner, "_wait_for_pod_gone", gone)
        with patch(
            "orchestrator.services.container_provisioner.asyncio.to_thread",
            side_effect=self._sync_to_thread,
        ):
            ok = await provisioner.create_pinned_thread_workspace(owner.id)

        assert ok is True
        # No recreate (incumbent is live), no teardown wait.
        assert mock_core_api.create_namespaced_pod.call_count == 1
        gone.assert_not_awaited()
        # The incumbent UID remains authoritative through ConfigMap adoption.
        provisioner._adopt_configmap.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_malformed_live_incumbent_never_triggers_seed_cleanup(
        self, monkeypatch
    ):
        """A failed identity check must not mutate resources mounted by 409 U1."""

        provisioner = self._provisioner(monkeypatch)
        owner = WorkspaceOwner.session("thread-abc12345")
        live = _pod_from_manifest(
            provisioner._build_pod_manifest(
                pod_name=owner.pod_name,
                owner=owner,
                image=provisioner._workspace_image,
                cpu="500m",
                memory="1Gi",
                cpu_limit="2000m",
                memory_limit="4Gi",
                network_tier="internet-only",
            )
        )
        live.metadata.namespace = "test-ns"
        live.spec.volumes.append(
            {
                "name": "workspace-alias",
                "persistentVolumeClaim": {
                    "claimName": "pvc-ws-thread-foreign",
                },
            }
        )
        # Make the alias target the incumbent's canonical source so the exact
        # storage predicate rejects before any adoption/cleanup.
        live.spec.volumes[0] = {
            "name": "workspace-data",
            "persistentVolumeClaim": {
                "claimName": "pvc-ws-thread-thread-abc12",
            },
        }
        live.spec.volumes[-1]["persistentVolumeClaim"]["claimName"] = (
            "pvc-ws-thread-thread-abc12"
        )

        core = MagicMock()
        core.create_namespaced_pod.side_effect = self._conflict()
        core.read_namespaced_pod.return_value = live
        provisioner._core_api = core
        provisioner._pvc_enabled = True
        provisioner._create_pvc = AsyncMock(return_value="reused")
        provisioner._create_service = AsyncMock(return_value=True)
        provisioner._delete_seed_configmap = AsyncMock(return_value=True)

        with patch(
            "orchestrator.services.container_provisioner.asyncio.to_thread",
            side_effect=self._sync_to_thread,
        ):
            assert not await provisioner.create_pinned_thread_workspace(owner.id)

        provisioner._delete_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_teardown_timeout_fails_cleanly(self, monkeypatch):
        """409 + incumbent never finishes terminating → failed, no infinite retry."""
        provisioner = self._provisioner(monkeypatch)

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(side_effect=self._conflict())
        owner = WorkspaceOwner.session("thread-abc12345")
        terminating = _owned_pod(owner, namespace="test-ns", deleting=True)
        mock_core_api.read_namespaced_pod = MagicMock(return_value=terminating)
        provisioner._core_api = mock_core_api

        monkeypatch.setattr(
            provisioner, "_wait_for_pod_gone", AsyncMock(return_value=False)
        )
        with patch(
            "orchestrator.services.container_provisioner.asyncio.to_thread",
            side_effect=self._sync_to_thread,
        ):
            ok = await provisioner.create_pinned_thread_workspace(owner.id)

        assert ok is False
        # Single create attempt — we never recreate over a stuck terminator.
        assert mock_core_api.create_namespaced_pod.call_count == 1
        assert provisioner._db.intent is not None
        assert provisioner._db.intent["status"] == "planned"
        provisioner._db.merge_thread_workspace_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_non_409_error_still_fails(self, monkeypatch):
        """A non-conflict API error keeps the original failure semantics."""
        provisioner = self._provisioner(monkeypatch)

        boom = Exception("API down")
        boom.status = 500
        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(side_effect=boom)
        mock_core_api.read_namespaced_pod = MagicMock()
        provisioner._core_api = mock_core_api

        with patch(
            "orchestrator.services.container_provisioner.asyncio.to_thread",
            side_effect=self._sync_to_thread,
        ):
            ok = await provisioner.create_pinned_thread_workspace("thread-abc12345")

        assert ok is False
        # We never even looked at the incumbent — non-409 re-raises immediately.
        mock_core_api.read_namespaced_pod.assert_not_called()
        assert provisioner._db.intent is not None
        assert provisioner._db.intent["status"] == "planned"
        provisioner._db.merge_thread_workspace_context.assert_not_awaited()


class TestOwnerKeyedWorkspace:
    """Tests for WorkspaceOwner-keyed provisioning (Task 2 refactor)."""

    @pytest.mark.asyncio
    async def test_create_workspace_session_uses_thread_naming_and_store(
        self, monkeypatch
    ):
        """The pinned wrapper renders the session name and owner labels."""
        from orchestrator.services.container_provisioner import ContainerProvisioner

        provisioner = ContainerProvisioner()
        provisioner._k8s_available = True
        provisioner._namespace = "test-ns"
        provisioner._db = _PinnedSessionContainerDB()
        provisioner._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{provisioner._namespace}:{_TEST_POD_UID}",
                "SHA256:trusted",
                _TEST_POD_UID,
            )
        )

        mock_core_api = MagicMock()
        mock_core_api.create_namespaced_pod = MagicMock(
            side_effect=lambda **kw: _pod_from_manifest(kw["body"])
        )
        provisioner._core_api = mock_core_api

        monkeypatch.setattr(
            provisioner, "_wait_for_ready", AsyncMock(return_value="10.0.0.5")
        )

        ok = await provisioner.create_pinned_thread_workspace("thread-abc")

        assert ok is True
        body = mock_core_api.create_namespaced_pod.call_args.kwargs["body"]
        assert body["metadata"]["name"] == "ws-thread-thread-abc"
        assert body["metadata"]["labels"]["srw/thread-id"] == "thread-abc"
        assert body["metadata"]["labels"]["srw/component"] == "thread-workspace"
        assert "srw/job-id" not in body["metadata"]["labels"]
        provisioner._db.merge_thread_workspace_context.assert_awaited()
        provisioner._db.merge_workspace_container_context.assert_not_called()


class TestWorkspaceNamedResourceAuthority:
    OWNER = WorkspaceOwner.session("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
    GENERATION = "11111111-2222-4333-8444-555555555555"
    POD_UID = "66666666-7777-4888-8999-aaaaaaaaaaaa"
    RESOURCE_UID = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"

    @pytest.fixture(autouse=True)
    def saves(self, monkeypatch):
        """What the end of a job records about its volume needs PostgreSQL:
        ``test_job_final_save_real_postgres.py``. Here: that it is asked."""
        from orchestrator.services import container_provisioner as module
        from orchestrator.services.job_final_save import SaveBegan

        saves = AsyncMock(return_value=None)
        began = AsyncMock(return_value=SaveBegan("a-claim", {}))
        monkeypatch.setattr(module, "final_save_begins", began)
        monkeypatch.setattr(module, "forget_final_save", AsyncMock())
        monkeypatch.setattr(module, "prove_and_record_final_save", saves)
        return saves

    @classmethod
    def _provisioner(cls):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = True
        p._core_api = MagicMock()
        p._db = _StrictCreationDB()
        p._db.process_zero_uid = cls.POD_UID
        p._retire_managed_repository_agents = AsyncMock(return_value=True)
        p._workspace_process_zero_cleanup_state = AsyncMock(return_value="current")
        p._settle_current_workspace_context_after_process_zero = AsyncMock(
            return_value=True
        )
        return p

    @classmethod
    def _seed(cls, p, **overrides):
        labels = {
            "app": "srw-workspace",
            "srw/component": "workspace-seed",
            "srw.io/component": "agent-workspace",
            cls.OWNER.label_key: cls.OWNER.id,
        }
        labels.update(overrides.pop("labels", {}))
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=p._seed_configmap_name(cls.OWNER.pod_name),
                namespace=p._namespace,
                uid=overrides.pop("uid", cls.RESOURCE_UID),
                resource_version=overrides.pop("resource_version", "7"),
                labels=labels,
                annotations=overrides.pop(
                    "annotations",
                    {"srw.io/runtime-creation-generation": cls.GENERATION},
                ),
                deletion_timestamp=overrides.pop("deletion_timestamp", None),
                owner_references=overrides.pop("owner_references", []),
                **overrides,
            )
        )

    @classmethod
    def _service(cls, p, **overrides):
        labels = {
            "app": "srw-workspace",
            "srw/component": "workspace-svc",
            "srw.io/component": "agent-workspace",
            cls.OWNER.label_key: cls.OWNER.id,
        }
        labels.update(overrides.pop("labels", {}))
        protocol = overrides.pop("protocol", "TCP")
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=cls.OWNER.pod_name,
                namespace=p._namespace,
                uid=overrides.pop("uid", cls.RESOURCE_UID),
                labels=labels,
                deletion_timestamp=overrides.pop("deletion_timestamp", None),
            ),
            spec=SimpleNamespace(
                cluster_ip=overrides.pop("cluster_ip", "None"),
                selector=overrides.pop(
                    "selector",
                    {"app": "srw-workspace", cls.OWNER.label_key: cls.OWNER.id},
                ),
                type=overrides.pop("service_type", "ClusterIP"),
                ports=[
                    SimpleNamespace(
                        name=name,
                        port=port,
                        target_port=port,
                        protocol=protocol,
                    )
                    for name, port in (
                        ("ssh", 30022),
                        ("code-server", 38080),
                        ("cdp", 9222),
                    )
                ],
            ),
        )

    @pytest.mark.asyncio
    async def test_s36_capture_records_exact_pod_pvc_and_service_uids(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        pvc_name = f"pvc-ws-thread-{self.OWNER.id[:12]}"
        p._core_api.read_namespaced_pod.return_value = (
            TestStrictStatelessWorkspaceCreation._pod(pvc_name=pvc_name)
        )
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p)
        )
        p._core_api.read_namespaced_service.return_value = self._service(p)
        p._core_api.read_namespaced_config_map.return_value = self._seed(
            p,
            owner_references=[
                SimpleNamespace(
                    name=self.OWNER.pod_name,
                    uid=self.POD_UID,
                    controller=True,
                )
            ],
        )

        captured = await p.capture_workspace_teardown_identity(self.OWNER)

        assert captured == WorkspaceTeardownIdentity(
            pod_uid=self.POD_UID,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
            seed_configmap_uid=self.RESOURCE_UID,
        )
        assert p._core_api.read_namespaced_pod.call_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("answer", "state"),
        [
            ("present", "present"),
            (404, "missing"),
            ("another_uid", "missing"),
            ("another_uid_and_owner", "missing"),
            ("deleting", "missing"),
            ("another_owner", "unknown"),
            ("no_uid", "unknown"),
            (403, "unknown"),
            ("timeout", "unknown"),
        ],
    )
    async def test_saved_volume_state(self, answer, state):
        p = self._provisioner()
        read = p._core_api.read_namespaced_persistent_volume_claim
        uid = "12345678-aaaa-4bbb-8ccc-dddddddddddd"
        claim = TestStrictStatelessWorkspaceCreation._claim
        if isinstance(answer, int):
            read.side_effect = ApiException(status=answer)
        elif answer == "timeout":
            read.side_effect = TimeoutError("the API did not answer")
        else:
            read.return_value = {
                "present": lambda: claim(p),
                "another_uid": lambda: claim(p, uid=uid),
                "another_uid_and_owner": lambda: claim(p, uid=uid, owner_id="other"),
                "deleting": lambda: claim(p, deleting=True),
                "another_owner": lambda: claim(p, owner_id="other"),
                "no_uid": lambda: claim(p, uid=None),
            }[answer]()

        assert await p.saved_volume_state(self.OWNER, pvc_uid=self.RESOURCE_UID) == (
            state
        )

        # One read, and nothing else.
        assert [call[0] for call in p._core_api.method_calls] == [
            "read_namespaced_persistent_volume_claim"
        ]
        assert read.call_args.kwargs["name"] == f"pvc-ws-thread-{self.OWNER.id[:12]}"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("answer", "state", "seen"),
        [
            ("present", "present", "own"),
            (404, "gone", None),
            ("another_uid", "replaced", "other"),
            ("another_uid_deleting", "replaced", "other"),
            ("deleting", "deleting", "own"),
            ("another_owner", "unknown", None),
            (403, "unknown", None),
        ],
    )
    async def test_read_volume_claim_tells_the_cases_apart(self, answer, state, seen):
        p = self._provisioner()
        read = p._core_api.read_namespaced_persistent_volume_claim
        uid = str(uuid4())
        claim = TestStrictStatelessWorkspaceCreation._claim
        if isinstance(answer, int):
            read.side_effect = ApiException(status=answer)
        else:
            read.return_value = {
                "present": lambda: claim(p),
                "another_uid": lambda: claim(p, uid=uid),
                "another_uid_deleting": lambda: claim(p, uid=uid, deleting=True),
                "deleting": lambda: claim(p, deleting=True),
                "another_owner": lambda: claim(p, owner_id="other"),
            }[answer]()

        assert await p.read_volume_claim(self.OWNER, pvc_uid=self.RESOURCE_UID) == (
            state,
            {"own": self.RESOURCE_UID, "other": uid, None: None}[seen],
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("foreign", "deleting", "state"),
        [
            (True, False, "replaced"),
            (False, False, "present"),
            (False, True, "deleting"),
        ],
    )
    async def test_the_new_claim_a_job_made_for_a_lost_one_is_its_own(
        self, foreign, deleting, state
    ):
        job = WorkspaceOwner.job("12345678-1111-4111-8111-aaaaaaaaaaaa")
        uid, creation = str(uuid4()), str(uuid4())
        asked = []

        class Database:
            async def job_workspace_claim_is_foreign(self, job_id, *, pvc_uid, made_by):
                asked.append((job_id, pvc_uid, made_by))
                return foreign

        p = self._provisioner()
        p._db = Database()
        there = TestStrictStatelessWorkspaceCreation._claim(
            p, owner=job, uid=uid, deleting=deleting
        )
        there.metadata.annotations = {"srw.io/workspace-creation-reservation": creation}
        p._core_api.read_namespaced_persistent_volume_claim.return_value = there

        assert await p.read_volume_claim(job, pvc_uid=self.RESOURCE_UID) == (state, uid)
        assert asked == [(job.id, uid, creation)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("answer", "state"),
        [
            ("another_uid", "present"),
            (404, "missing"),
            ("deleting", "missing"),
            ("another_uid_and_owner", "unknown"),
            ("no_uid", "unknown"),
            (503, "unknown"),
        ],
    )
    async def test_saved_volume_state_of_the_owners_claim_whatever_its_uid(
        self, answer, state
    ):
        """After a restore from a backup the claim has a new UID."""
        p = self._provisioner()
        read = p._core_api.read_namespaced_persistent_volume_claim
        uid = "12345678-aaaa-4bbb-8ccc-dddddddddddd"
        claim = TestStrictStatelessWorkspaceCreation._claim
        if isinstance(answer, int):
            read.side_effect = ApiException(status=answer)
        else:
            read.return_value = {
                "another_uid": lambda: claim(p, uid=uid),
                "deleting": lambda: claim(p, uid=uid, deleting=True),
                "another_uid_and_owner": lambda: claim(p, uid=uid, owner_id="other"),
                "no_uid": lambda: claim(p, uid=None),
            }[answer]()

        assert await p.saved_volume_state(self.OWNER, pvc_uid=None) == state

    @pytest.mark.asyncio
    async def test_a_missing_volume_names_the_claim_that_has_its_name(self):
        p = self._provisioner()
        read = p._core_api.read_namespaced_persistent_volume_claim
        uid = "12345678-aaaa-4bbb-8ccc-dddddddddddd"
        claim = TestStrictStatelessWorkspaceCreation._claim

        async def saved():
            return await p.read_saved_volume(self.OWNER, pvc_uid=self.RESOURCE_UID)

        read.return_value = claim(p, uid=uid)
        assert await saved() == ("missing", uid)
        read.return_value = claim(p, deleting=True)
        assert await saved() == ("missing", None)
        read.return_value = claim(p)
        assert await saved() == ("present", None)
        read.side_effect = ApiException(status=404)
        assert await saved() == ("missing", None)

    @pytest.mark.asyncio
    async def test_saved_volume_state_in_another_namespace_is_unknown(self):
        p = self._provisioner()
        read = p._core_api.read_namespaced_persistent_volume_claim
        read.return_value = TestStrictStatelessWorkspaceCreation._claim(p)

        async def state(namespace):
            return await p.saved_volume_state(
                self.OWNER, pvc_uid=self.RESOURCE_UID, namespace=namespace
            )

        assert await state("another-namespace") == "unknown"
        read.assert_not_called()
        assert await state(p._namespace) == "present"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "said"),
        [
            (ApiException(status=403), "ApiException (status 403)"),
            (TimeoutError("no answer"), "TimeoutError (status None)"),
        ],
    )
    async def test_saved_volume_state_says_why_it_does_not_know(
        self, error, said, caplog
    ):
        caplog.set_level("INFO")
        p = self._provisioner()
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = error

        assert (
            await p.saved_volume_state(self.OWNER, pvc_uid=self.RESOURCE_UID)
            == "unknown"
        )

        (line,) = [m for m in caplog.messages if "could not be checked" in m]
        assert f"pvc-ws-thread-{self.OWNER.id[:12]}" in line
        assert said in line

    @pytest.mark.asyncio
    async def test_saved_volume_state_of_a_job(self):
        from orchestrator.services.container_provisioner import _pvc_name_for

        p = self._provisioner()
        job = WorkspaceOwner.job(self.OWNER.id)
        read = p._core_api.read_namespaced_persistent_volume_claim
        read.return_value = TestStrictStatelessWorkspaceCreation._claim(p, owner=job)

        assert await p.saved_volume_state(job, pvc_uid=self.RESOURCE_UID) == "present"
        assert read.call_args.kwargs["name"] == _pvc_name_for(job)
        # A Session of the same id is another owner.
        assert (
            await p.saved_volume_state(self.OWNER, pvc_uid=self.RESOURCE_UID)
            == "unknown"
        )

    @pytest.mark.asyncio
    async def test_saved_volume_state_is_unknown_without_kubernetes(self):
        p = self._provisioner()
        p._k8s_available = False

        assert (
            await p.saved_volume_state(self.OWNER, pvc_uid=self.RESOURCE_UID)
            == "unknown"
        )

    @pytest.mark.asyncio
    async def test_a_cleanup_whose_volume_claim_is_being_deleted_says_so_once(
        self, caplog
    ):
        # Someone deleted the claim of a running workspace by hand: the capture
        # is refused on every pass, so the log has to say why, but only once.
        import logging

        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        prepared = {"id": "intent", "claimed_by": None, "resources_captured_at": None}

        class _PreparedDB:
            async def prepare_managed_repository_workspace_cleanup_intent(
                self, _owner_id, **_kwargs
            ):
                return dict(prepared)

            async def claim_managed_repository_workspace_cleanup_intent(
                self, _intent_id, **_kwargs
            ):
                return {**prepared, "claim_token": 1}

            async def record_managed_repository_workspace_cleanup_resources(
                self, _intent_id, **_kwargs
            ):
                raise AssertionError("a refused capture must record nothing")

        p = self._provisioner()
        p._db = _PreparedDB()
        p.request_workspace_creation_cancellation = AsyncMock(return_value=None)
        claim = f"pvc-ws-thread-{self.OWNER.id[:12]}"
        p._core_api.read_namespaced_pod.return_value = (
            TestStrictStatelessWorkspaceCreation._pod(pvc_name=claim)
        )
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p, deleting=True)
        )
        p._core_api.read_namespaced_config_map.side_effect = type(
            "_NotFound", (Exception,), {"status": 404}
        )()

        with caplog.at_level(
            logging.WARNING, logger="orchestrator.services.container_provisioner"
        ):
            for _ in range(2):
                intent = await p.prepare_workspace_cleanup_intent(
                    self.OWNER,
                    expected_runtime_incarnation=self.POD_UID,
                    target_disposition="suspended",
                    reclaim_shared_resources=False,
                )
                assert intent["resources_captured_at"] is None

        reason = f"workspace volume claim {claim} is being deleted"
        assert [record.getMessage() for record in caplog.records] == [
            f"Workspace cleanup of session {self.OWNER.id} cannot start: {reason}"
        ]
        with pytest.raises(WorkspaceRuntimeAuthorityError, match=reason):
            await p.capture_workspace_teardown_identity(self.OWNER)

    @pytest.mark.asyncio
    async def test_s36_terminal_capture_combines_uid_and_ssh_attestations(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAttestation,
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        fingerprint = "SHA256:" + ("A" * 43)
        p.attest_workspace_runtime = AsyncMock(
            return_value=WorkspaceRuntimeAttestation(
                backing_id=f"k8s-pod:test:{self.POD_UID}",
                workspace_generation=self.POD_UID,
                runtime_incarnation=self.POD_UID,
                ssh_host_key_fingerprint=fingerprint,
                host="10.0.0.8",
                pod_ip="10.0.0.8",
            )
        )
        p.capture_workspace_teardown_identity = AsyncMock(
            return_value=WorkspaceTeardownIdentity(
                pod_uid=self.POD_UID,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
            )
        )
        p.workspace_pod_authority = AsyncMock(return_value="exact_live")

        captured = await p.capture_terminal_workspace_identity(self.OWNER)

        assert captured == WorkspaceTeardownIdentity(
            pod_uid=self.POD_UID,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
            pod_ip="10.0.0.8",
            ssh_host_key_fingerprint=fingerprint,
            ssh_port=30022,
        )

    @pytest.mark.asyncio
    async def test_s36_capture_after_pod_404_records_residual_resource_uids(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = _NotFound()
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p)
        )
        p._core_api.read_namespaced_service.return_value = self._service(p)
        p._core_api.read_namespaced_config_map.side_effect = _NotFound()

        captured = await p.capture_workspace_teardown_identity(self.OWNER)

        assert captured == WorkspaceTeardownIdentity(
            pod_uid=None,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
        )
        assert p._core_api.read_namespaced_pod.call_count == 2
        assert (
            p._core_api.read_namespaced_persistent_volume_claim.call_args.kwargs["name"]
            == f"pvc-ws-thread-{self.OWNER.id[:12]}"
        )

    @pytest.mark.asyncio
    async def test_s36_pod_404_capture_rejects_pod_appearing_during_residual_reads(
        self,
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = [
            _NotFound(),
            TestStrictStatelessWorkspaceCreation._pod(),
        ]
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p)
        )
        p._core_api.read_namespaced_service.return_value = self._service(p)
        p._core_api.read_namespaced_config_map.side_effect = _NotFound()

        with pytest.raises(WorkspaceRuntimeAuthorityError, match="appeared"):
            await p.capture_workspace_teardown_identity(self.OWNER)

    @pytest.mark.asyncio
    async def test_s36_release_without_pod_uid_refuses_process_zero_inference(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p._captured_teardown_pod_is_absent = AsyncMock(return_value=True)
        p.workspace_pod_authority = AsyncMock()
        p.delete_workspace = AsyncMock()
        p.delete_workspace_pvc = AsyncMock(return_value=True)
        p._delete_service = AsyncMock(return_value=True)
        identity = WorkspaceTeardownIdentity(
            pod_uid=None,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
        )

        assert not await p.release_workspace(
            self.OWNER,
            teardown_identity=identity,
            capture_snapshot=False,
            strict=True,
        )

        assert p._captured_teardown_pod_is_absent.await_count == 1
        p.workspace_pod_authority.assert_not_awaited()
        p.delete_workspace.assert_not_awaited()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_s36_release_without_pod_uid_refuses_when_pod_name_reappears(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p._captured_teardown_pod_is_absent = AsyncMock(return_value=False)
        p.delete_workspace_pvc = AsyncMock()
        p._delete_service = AsyncMock()

        assert not await p.release_workspace(
            self.OWNER,
            teardown_identity=WorkspaceTeardownIdentity(
                pod_uid=None,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
            ),
            capture_snapshot=False,
            strict=True,
        )
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_s36_release_preserves_same_name_replacement_and_all_attached_resources(
        self,
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p._snapshot_service = MagicMock(is_available=True)
        p._snapshot_service.capture_vm_snapshot = AsyncMock()
        p.workspace_pod_authority = AsyncMock(
            side_effect=["replacement", "replacement"]
        )
        p.delete_workspace = AsyncMock(return_value=True)
        p.delete_workspace_pvc = AsyncMock(return_value=True)
        p._delete_service = AsyncMock(return_value=True)
        captured = WorkspaceTeardownIdentity(
            pod_uid=self.POD_UID,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
        )

        assert not await p.release_workspace(
            self.OWNER,
            teardown_identity=captured,
            capture_snapshot=False,
            strict=True,
        )

        p.delete_workspace.assert_not_awaited()
        p._snapshot_service.capture_vm_snapshot.assert_not_awaited()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_s36_classifier_proves_pod_replacement_is_superseded(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p.workspace_pod_authority = AsyncMock(return_value="replacement")

        disposition = await p.classify_workspace_teardown_identity(
            self.OWNER,
            WorkspaceTeardownIdentity(
                pod_uid=self.POD_UID,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
            ),
        )

        assert disposition == "identity_superseded"
        p._core_api.read_namespaced_persistent_volume_claim.assert_not_called()
        p._core_api.read_namespaced_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_s36_classifier_proves_pvc_replacement_is_superseded(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p.workspace_pod_authority = AsyncMock(return_value="exact_absent")
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(
                p,
                uid="aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee",
            )
        )

        disposition = await p.classify_workspace_teardown_identity(
            self.OWNER,
            WorkspaceTeardownIdentity(
                pod_uid=self.POD_UID,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
            ),
        )

        assert disposition == "identity_superseded"
        p._core_api.read_namespaced_service.assert_not_called()

    @pytest.mark.asyncio
    async def test_s36_release_aborts_all_deletes_when_replacement_appears_at_handoff(
        self,
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p._snapshot_service = MagicMock(is_available=False)
        p.workspace_pod_authority = AsyncMock(
            side_effect=["exact_live", "exact_live", "replacement"]
        )
        p.get_workspace_status = AsyncMock(
            return_value={
                "runtime_incarnation": self.POD_UID,
                "pod_ip": "10.0.0.2",
                "ready": True,
            }
        )
        p.delete_workspace = AsyncMock()
        p.delete_workspace_pvc = AsyncMock()
        p._delete_service = AsyncMock()

        assert not await p.release_workspace(
            self.OWNER,
            teardown_identity=WorkspaceTeardownIdentity(
                pod_uid=self.POD_UID,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
            ),
            capture_snapshot=False,
            strict=True,
        )

        p.delete_workspace.assert_not_awaited()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_s36_release_preserves_residuals_when_pod_delete_finds_replacement(
        self,
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceCleanupOutcome,
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p._snapshot_service = MagicMock(is_available=False)
        p.workspace_pod_authority = AsyncMock(
            side_effect=["exact_live", "exact_terminal", "exact_terminal"]
        )
        p.get_workspace_status = AsyncMock(
            return_value={
                "runtime_incarnation": self.POD_UID,
                "pod_ip": "10.0.0.2",
                "ready": True,
            }
        )
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            return_value=WorkspaceCleanupOutcome("retryable", 1)
        )
        p.delete_workspace_pvc = AsyncMock()
        p._delete_service = AsyncMock()

        assert not await p.release_workspace(
            self.OWNER,
            teardown_identity=WorkspaceTeardownIdentity(
                pod_uid=self.POD_UID,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
            ),
            capture_snapshot=False,
            strict=True,
        )

        p.reconcile_workspace_cleanup_intent.assert_awaited_once()
        p.delete_workspace_pvc.assert_not_awaited()
        p._delete_service.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_s36_absence_timeout_finishes_after_default_window_first_try(
        self,
    ):
        """S36 hands the captured generation to the durable reconciler."""
        from orchestrator.services.container_provisioner import (
            WorkspaceCleanupOutcome,
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p.workspace_pod_authority = AsyncMock(
            side_effect=["exact_live", "exact_terminal", "exact_terminal"]
        )
        p.get_workspace_status = AsyncMock(
            return_value={
                "runtime_incarnation": self.POD_UID,
                "pod_ip": "10.0.0.8",
                "ready": True,
            }
        )
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            return_value=WorkspaceCleanupOutcome("settled", 1)
        )

        released = await p.release_workspace(
            self.OWNER,
            teardown_identity=WorkspaceTeardownIdentity(
                pod_uid=self.POD_UID,
                pvc_uid=self.RESOURCE_UID,
                service_uid=self.RESOURCE_UID,
                pod_ip="10.0.0.8",
            ),
            capture_snapshot=False,
            strict=True,
            exact_absence_timeout_seconds=45.0,
        )

        assert released is True
        p.reconcile_workspace_cleanup_intent.assert_awaited_once_with(
            self.OWNER,
            expected_runtime_incarnation=self.POD_UID,
            intent_generation=1,
        )

    @pytest.mark.asyncio
    async def test_s36_strict_release_captures_command_keyed_terminal_snapshot(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceCleanupOutcome,
            WorkspaceTeardownIdentity,
        )

        generation = "12345678-1234-4678-9abc-123456789abc"
        created_at = "2026-08-13T01:02:03+00:00"
        fingerprint = "SHA256:" + ("A" * 43)
        p = self._provisioner()
        p._snapshot_service = MagicMock(is_available=True)
        p._snapshot_service.reconcile_terminal_snapshot_generation = AsyncMock(
            return_value=(False, "missing")
        )
        p._snapshot_service.capture_vm_snapshot = AsyncMock(return_value=True)
        p.workspace_pod_authority = AsyncMock(
            side_effect=["exact_live", "exact_terminal", "exact_terminal"]
        )
        p.get_workspace_status = AsyncMock(
            return_value={
                "runtime_incarnation": self.POD_UID,
                "pod_ip": "10.0.0.8",
                "ready": True,
            }
        )
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            return_value=WorkspaceCleanupOutcome("settled", 1)
        )
        p.delete_workspace_pvc = AsyncMock(return_value=True)
        p._delete_service = AsyncMock(return_value=True)
        identity = WorkspaceTeardownIdentity(
            pod_uid=self.POD_UID,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
            pod_ip="10.0.0.8",
            ssh_host_key_fingerprint=fingerprint,
        )

        assert await p.release_workspace(
            self.OWNER,
            teardown_identity=identity,
            require_snapshot=True,
            expected_runtime_incarnation=self.POD_UID,
            expected_host_key_fingerprint=fingerprint,
            strict_terminal_snapshot=True,
            terminal_snapshot_generation=generation,
            terminal_snapshot_created_at=created_at,
            strict=True,
        )

        p._snapshot_service.capture_vm_snapshot.assert_awaited_once_with(
            job_id=self.OWNER.id,
            ssh_host="10.0.0.8",
            ssh_port=30022,
            source_type="pod",
            entity_type="threads",
            expected_host_key_fingerprint=fingerprint,
            strict_terminal=True,
            terminal_generation=generation,
            terminal_created_at=created_at,
            expected_runtime_incarnation=self.POD_UID,
        )

    JOB_OWNER = WorkspaceOwner.job("bbbbbbbb-cccc-4ddd-8eee-ffffffffffff")
    FINGERPRINT = "SHA256:" + ("A" * 43)

    def _live_release(self, *, capture=None, events=None):
        """A provisioner over one live, ready Pod whose teardown succeeds."""
        from orchestrator.services.container_provisioner import (
            WorkspaceCleanupOutcome,
            WorkspaceTeardownIdentity,
        )

        p = self._provisioner()
        p._snapshot_service = MagicMock(is_available=True)
        p._snapshot_service.reconcile_terminal_snapshot_generation = AsyncMock(
            return_value=(False, "missing")
        )
        if capture is None:

            async def capture(**_kwargs):
                if events is not None:
                    events.append("capture")
                return True

        p._snapshot_service.capture_vm_snapshot = AsyncMock(side_effect=capture)
        p.workspace_pod_authority = AsyncMock(
            side_effect=["exact_live", "exact_terminal", "exact_terminal"]
        )
        p.get_workspace_status = AsyncMock(
            return_value={
                "runtime_incarnation": self.POD_UID,
                "pod_ip": "10.0.0.8",
                "ready": True,
            }
        )
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            return_value=WorkspaceCleanupOutcome("settled", 1)
        )
        p.delete_workspace_pvc = AsyncMock(return_value=True)
        p._delete_service = AsyncMock(return_value=True)
        identity = WorkspaceTeardownIdentity(
            pod_uid=self.POD_UID,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
            pod_ip="10.0.0.8",
            ssh_host_key_fingerprint=self.FINGERPRINT,
        )
        return p, identity

    def _job_end_capture_kwargs(self, **extra):
        return {
            "job_id": self.JOB_OWNER.id,
            "ssh_host": "10.0.0.8",
            "ssh_port": 30022,
            "source_type": "pod",
            "entity_type": "jobs",
            "expected_host_key_fingerprint": self.FINGERPRINT,
            "report": ANY,
            **extra,
        }

    @pytest.mark.asyncio
    async def test_job_capture_is_quiesced_before_a_strict_snapshot(
        self, job_end_quiesce, saves
    ):
        p, identity = self._live_release(events=job_end_quiesce.events)

        assert await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
            non_strict_retry=True,
        )

        assert job_end_quiesce.events == ["quiesce", "capture"]
        assert job_end_quiesce.calls == [
            {
                "host": "10.0.0.8",
                "port": 30022,
                "host_key_fingerprint": self.FINGERPRINT,
            }
        ]
        p._snapshot_service.capture_vm_snapshot.assert_awaited_once_with(
            **self._job_end_capture_kwargs(strict_terminal=True)
        )
        [save] = saves.await_args_list
        assert (save.kwargs["pvc_uid"], save.kwargs["runtime_incarnation"]) == (
            self.RESOURCE_UID,
            self.POD_UID,
        )

    @pytest.mark.asyncio
    async def test_the_job_end_hold_is_taken_before_the_quiesce(self, job_end_quiesce):
        """The quiesce talks to the Pod: the background clean-up must already
        be held off when it starts, and the one hold covers the capture."""
        from datetime import datetime, timedelta, timezone

        from orchestrator.database.job_end_snapshot_hold import (
            JobEndCleanupHoldWrite,
        )
        from orchestrator.services.job_end_snapshot_hold import JobEndSnapshotHold

        events = job_end_quiesce.events

        class _LeaseDB:
            async def hold_job_end_workspace_cleanup(self, job_id, **_kwargs):
                events.append("hold")
                return JobEndCleanupHoldWrite(
                    held_until=datetime.now(timezone.utc) + timedelta(seconds=60),
                    was_held=True,
                )

            async def release_job_end_workspace_cleanup_hold(self, job_id, **_kw):
                events.append("put_back")

        p, identity = self._live_release(events=events)
        p._job_end_snapshot_hold = MagicMock(
            side_effect=lambda owner, captured: JobEndSnapshotHold(
                _LeaseDB(), job_id=owner.id, runtime_incarnation=captured.pod_uid
            )
        )

        assert await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
            non_strict_retry=True,
        )

        assert events == ["hold", "quiesce", "capture", "put_back"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reason", ["ssh_failed", "credentials"])
    async def test_a_failed_quiesce_does_not_block_job_end(
        self, job_end_quiesce, caplog, reason
    ):
        import logging

        job_end_quiesce.result = QuiesceResult(False, reason, 0)
        p, identity = self._live_release(capture=AsyncMock(return_value=False))

        with caplog.at_level(
            logging.WARNING, logger="orchestrator.services.container_provisioner"
        ):
            released = await p.release_workspace(
                self.JOB_OWNER,
                teardown_identity=identity,
                strict=True,
                strict_terminal_snapshot=True,
                non_strict_retry=True,
            )

        assert released is True
        warnings = [
            record.getMessage()
            for record in caplog.records
            if record.name == "orchestrator.services.container_provisioner"
            and record.levelno == logging.WARNING
            and "quiesce" in record.getMessage()
        ]
        assert warnings == [
            f"Job-end quiesce of job {self.JOB_OWNER.id} did not finish "
            f"({reason}); the snapshot is taken without the repositories"
        ]
        # Ruling X5: without a finished quiesce the capture is taken once in
        # the non-strict mode, with no second try.
        p._snapshot_service.capture_vm_snapshot.assert_awaited_once_with(
            **self._job_end_capture_kwargs()
        )
        assert len(job_end_quiesce.calls) == 1

    @pytest.mark.asyncio
    async def test_session_capture_is_not_quiesced_here(self, job_end_quiesce):
        p, identity = self._live_release()

        assert await p.release_workspace(
            self.OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
            non_strict_retry=True,
        )

        assert job_end_quiesce.calls == []
        p._snapshot_service.capture_vm_snapshot.assert_awaited_once()
        capture_kwargs = p._snapshot_service.capture_vm_snapshot.await_args.kwargs
        assert capture_kwargs["entity_type"] == "threads"
        # Not quiesced here, and still strict.
        assert capture_kwargs["strict_terminal"] is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize("volume", (True, False))
    @pytest.mark.parametrize("stopped", (True, False))
    async def test_s36_capture_is_quiesced_when_it_frees_a_volume(
        self, job_end_quiesce, saves, volume, stopped
    ):
        """A failed stop changes nothing for the end of the job: the required
        capture stays strict, and only does not count as the volume's save."""
        generation = "12345678-1234-4678-9abc-123456789abc"
        created_at = "2026-08-13T01:02:03+00:00"
        p, identity = self._live_release(events=job_end_quiesce.events)
        if not volume:
            identity = replace(identity, pvc_uid=None)
        if not stopped:
            job_end_quiesce.result = QuiesceResult(False, "ssh_failed", 0)

        assert await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            require_snapshot=True,
            expected_runtime_incarnation=self.POD_UID,
            expected_host_key_fingerprint=self.FINGERPRINT,
            strict_terminal_snapshot=True,
            terminal_snapshot_generation=generation,
            terminal_snapshot_created_at=created_at,
            strict=True,
        )

        assert job_end_quiesce.events == ["quiesce", "capture"][not volume :]
        expected = self._job_end_capture_kwargs(
            strict_terminal=True,
            terminal_generation=generation,
            terminal_created_at=created_at,
            expected_runtime_incarnation=self.POD_UID,
        )
        if not volume:
            del expected["report"]
        p._snapshot_service.capture_vm_snapshot.assert_awaited_once_with(**expected)
        assert saves.await_count == (volume and stopped)

    async def _second_try(self, job_end_quiesce, first):
        p, identity = self._live_release(capture=AsyncMock(side_effect=[first, True]))

        assert await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
            non_strict_retry=True,
        )

        capture = p._snapshot_service.capture_vm_snapshot
        assert [call.kwargs for call in capture.await_args_list] == [
            self._job_end_capture_kwargs(strict_terminal=True),
            self._job_end_capture_kwargs(),
        ]
        assert len(job_end_quiesce.calls) == 1

    @pytest.mark.asyncio
    async def test_a_failed_strict_job_end_capture_is_tried_once_non_strict(
        self, job_end_quiesce
    ):
        await self._second_try(job_end_quiesce, False)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("first", [False, True], ids=["strict-failed", "strict-ok"])
    async def test_the_second_try_is_logged_when_it_starts(
        self, job_end_quiesce, caplog, first
    ):
        import logging

        p, identity = self._live_release(capture=AsyncMock(side_effect=[first, True]))

        with caplog.at_level(
            logging.INFO, logger="orchestrator.services.container_provisioner"
        ):
            assert await p.release_workspace(
                self.JOB_OWNER,
                teardown_identity=identity,
                strict=True,
                strict_terminal_snapshot=True,
                non_strict_retry=True,
            )

        second_try = [
            record.getMessage()
            for record in caplog.records
            if record.name == "orchestrator.services.container_provisioner"
            and record.levelno == logging.INFO
            and "trying once" in record.getMessage()
        ]
        assert second_try == (
            []
            if first
            else [
                f"Job-end strict snapshot of job {self.JOB_OWNER.id} failed; "
                "trying once without the repositories"
            ]
        )

    @pytest.mark.asyncio
    async def test_a_raising_strict_capture_is_tried_once_non_strict(
        self, job_end_quiesce
    ):
        await self._second_try(job_end_quiesce, RuntimeError("x"))

    @pytest.mark.asyncio
    async def test_a_non_strict_second_try_that_fails_still_releases(
        self, job_end_quiesce
    ):
        """Two tries at most; the Pod is then deleted as it is today."""
        p, identity = self._live_release(capture=AsyncMock(side_effect=[False, False]))

        assert await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
            non_strict_retry=True,
        )

        assert p._snapshot_service.capture_vm_snapshot.await_count == 2

    @pytest.mark.asyncio
    async def test_a_failed_required_s36_capture_is_taken_once_and_refuses_the_release(
        self, job_end_quiesce
    ):
        """A required capture never gets the second try, which leaves the
        repositories out: one capture, and without a volume the release is
        refused."""
        p, identity = self._live_release(capture=AsyncMock(return_value=False))
        identity = replace(identity, pvc_uid=None)

        assert not await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            require_snapshot=True,
            expected_runtime_incarnation=self.POD_UID,
            expected_host_key_fingerprint=self.FINGERPRINT,
            strict_terminal_snapshot=True,
            terminal_snapshot_generation="12345678-1234-4678-9abc-123456789abc",
            terminal_snapshot_created_at="2026-08-13T01:02:03+00:00",
            non_strict_retry=True,
            strict=True,
        )

        p._snapshot_service.capture_vm_snapshot.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("saved", (True, False))
    async def test_a_capture_beside_the_current_snapshot_must_work_before_the_release(
        self, job_end_quiesce, saved, caplog
    ):
        """The current snapshot is of the VM that the job went on in, so this
        container, which has no volume, has the only copy of its own files."""
        p, identity = self._live_release(capture=AsyncMock(return_value=saved))
        identity = replace(identity, pvc_uid=None)

        released = await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
            non_strict_retry=True,
            history_only=True,
        )

        assert released is saved
        captures = p._snapshot_service.capture_vm_snapshot.await_args_list
        assert [call.kwargs["history_only"] for call in captures] == [True] * (
            1 if saved else 2
        )
        assert p.reconcile_workspace_cleanup_intent.await_count == saved
        loud = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
        assert [str(self.JOB_OWNER.id) in line for line in loud] == [True] * (not saved)

    @pytest.mark.asyncio
    async def test_no_retry_without_the_flag(self, job_end_quiesce):
        p, identity = self._live_release(capture=AsyncMock(side_effect=[False, True]))

        assert await p.release_workspace(
            self.JOB_OWNER,
            teardown_identity=identity,
            strict=True,
            strict_terminal_snapshot=True,
        )

        p._snapshot_service.capture_vm_snapshot.assert_awaited_once_with(
            **self._job_end_capture_kwargs(strict_terminal=True)
        )
        assert len(job_end_quiesce.calls) == 1

    @pytest.mark.asyncio
    async def test_s36_replay_uses_proven_snapshot_after_pod_disappears(self):
        from orchestrator.services.container_provisioner import (
            WorkspaceCleanupOutcome,
            WorkspaceTeardownIdentity,
        )

        generation = "12345678-1234-4678-9abc-123456789abc"
        fingerprint = "SHA256:" + ("A" * 43)
        p = self._provisioner()
        p._snapshot_service = MagicMock(is_available=True)
        p._snapshot_service.reconcile_terminal_snapshot_generation = AsyncMock(
            return_value=(True, "complete")
        )
        p._snapshot_service.capture_vm_snapshot = AsyncMock()
        p.workspace_pod_authority = AsyncMock(return_value="exact_absent")
        p.reconcile_workspace_cleanup_intent = AsyncMock(
            return_value=WorkspaceCleanupOutcome("settled", 1)
        )
        identity = WorkspaceTeardownIdentity(
            pod_uid=self.POD_UID,
            pvc_uid=self.RESOURCE_UID,
            service_uid=self.RESOURCE_UID,
            pod_ip="10.0.0.8",
            ssh_host_key_fingerprint=fingerprint,
        )

        assert await p.release_workspace(
            self.OWNER,
            teardown_identity=identity,
            require_snapshot=True,
            expected_runtime_incarnation=self.POD_UID,
            expected_host_key_fingerprint=fingerprint,
            strict_terminal_snapshot=True,
            terminal_snapshot_generation=generation,
            terminal_snapshot_created_at="2026-08-13T01:02:03+00:00",
            strict=True,
        )

        p._snapshot_service.capture_vm_snapshot.assert_not_awaited()
        p.reconcile_workspace_cleanup_intent.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_s36_pvc_uid_mismatch_proves_old_object_gone_without_delete(self):
        p = self._provisioner()
        replacement_uid = "88888888-9999-4aaa-8bbb-cccccccccccc"
        replacement = TestStrictStatelessWorkspaceCreation._claim(
            p, uid=replacement_uid
        )
        p._core_api.read_namespaced_persistent_volume_claim.return_value = replacement

        assert await p.delete_workspace_pvc(
            self.OWNER,
            require_exact_owner=True,
            expected_uid=self.RESOURCE_UID,
        )
        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()

    @pytest.mark.asyncio
    async def test_terminal_pvc_delete_reports_replacement_not_absence(self):
        p = self._provisioner()
        replacement_uid = "88888888-9999-4aaa-8bbb-cccccccccccc"
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p, uid=replacement_uid)
        )

        outcome = await p._delete_pvc_outcome(
            f"pvc-ws-thread-{self.OWNER.id[:12]}",
            expected_owner=self.OWNER,
            expected_uid=self.RESOURCE_UID,
        )

        assert outcome.state == "replacement_present"
        assert outcome.captured_absent is False
        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()

    @pytest.mark.asyncio
    async def test_terminal_pvc_delete_waits_for_its_own_terminating_claim(self):
        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = [
            claim(p),
            claim(p, deleting=True),
            claim(p, deleting=True),
            ApiException(status=404),
        ]
        sleep = AsyncMock()

        with patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "captured_absent"
        p._core_api.delete_namespaced_persistent_volume_claim.assert_called_once()
        assert p._core_api.delete_namespaced_persistent_volume_claim.call_args.kwargs[
            "body"
        ] == {"preconditions": {"uid": self.RESOURCE_UID}}
        assert sleep.await_count == 2

    @pytest.mark.asyncio
    async def test_terminal_pvc_delete_gives_up_after_the_bound(self, caplog):
        import logging

        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        reads = [claim(p)]

        def read(**_kwargs):
            # The first read proves the claim; every later one sees it
            # still being deleted.
            return reads.pop() if reads else claim(p, deleting=True)

        p._core_api.read_namespaced_persistent_volume_claim.side_effect = read
        sleep = AsyncMock()

        with (
            patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep),
            caplog.at_level(
                logging.WARNING, logger="orchestrator.services.container_provisioner"
            ),
        ):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "refused"
        assert sleep.await_count == 20
        assert sleep.await_args_list == [((0.5,),)] * 20
        assert p._core_api.read_namespaced_persistent_volume_claim.call_count == 22
        assert [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
        ] == [
            f"Workspace PVC pvc-ws-thread-{self.OWNER.id[:12]} (UID "
            f"{self.RESOURCE_UID}) is still being deleted 10 seconds after its "
            "delete; its clean-up finishes later"
        ]

    @pytest.mark.asyncio
    async def test_a_successor_claim_after_the_delete_is_not_waited_for(self):
        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = [
            claim(p),
            claim(p, uid="88888888-9999-4aaa-8bbb-cccccccccccc"),
        ]
        sleep = AsyncMock()

        with patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "replacement_present"
        p._core_api.delete_namespaced_persistent_volume_claim.assert_called_once()
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_terminal_pvc_delete_without_a_wait_keeps_todays_answer(self):
        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        reads = p._core_api.read_namespaced_persistent_volume_claim
        reads.side_effect = [claim(p), claim(p, deleting=True)]
        sleep = AsyncMock()

        with patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
            )
            assert outcome.state == "replacement_present"
            assert reads.call_count == 2

            # The pinned lane's wrapper still counts its own terminating
            # claim as done (pinned Session permanent End).
            reads.side_effect = [claim(p), claim(p, deleting=True)]
            assert await p.delete_workspace_pvc(
                self.OWNER,
                require_exact_owner=True,
                expected_uid=self.RESOURCE_UID,
            )

        sleep.assert_not_awaited()
        assert p._core_api.delete_namespaced_persistent_volume_claim.call_count == 2

    @pytest.mark.asyncio
    async def test_a_claim_already_being_deleted_is_logged_as_info_not_error(
        self, caplog
    ):
        import logging

        p = self._provisioner()
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p, deleting=True)
        )
        sleep = AsyncMock()

        with (
            patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep),
            caplog.at_level(
                logging.INFO, logger="orchestrator.services.container_provisioner"
            ),
        ):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "refused"
        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        sleep.assert_not_awaited()
        assert not [
            record
            for record in caplog.records
            if record.levelno == logging.ERROR
            and "Refusing stateless PVC cleanup" in record.getMessage()
        ]
        assert [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.INFO
            and "is already being deleted" in record.getMessage()
        ] == [
            f"Workspace PVC pvc-ws-thread-{self.OWNER.id[:12]} (UID "
            f"{self.RESOURCE_UID}) is already being deleted; its clean-up is "
            "checked again later"
        ]

    @pytest.mark.asyncio
    async def test_a_terminating_claim_of_another_uid_is_still_refused_as_an_authority_change(
        self, caplog
    ):
        import logging

        p = self._provisioner()
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(
                p, deleting=True, uid="88888888-9999-4aaa-8bbb-cccccccccccc"
            )
        )

        with caplog.at_level(
            logging.INFO, logger="orchestrator.services.container_provisioner"
        ):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
            )

        assert outcome.state == "refused"
        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        assert [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.ERROR
        ] == [
            f"Refusing stateless PVC cleanup for session {self.OWNER.id}: "
            "workspace PVC owner authority changed"
        ]
        assert not [
            record
            for record in caplog.records
            if "is already being deleted" in record.getMessage()
        ]

    @staticmethod
    def _pvc_reads(*answers):
        """A claim read side effect; the last answer repeats.

        A wrong extra poll then reads the last answer again instead of
        exhausting a list (a ``StopIteration`` from a worker thread never
        reaches the waiting coroutine).
        """
        pending = list(answers)

        def read(**_kwargs):
            answer = pending.pop(0) if len(pending) > 1 else pending[0]
            if isinstance(answer, BaseException):
                raise answer
            return answer

        return read

    @pytest.mark.asyncio
    async def test_terminal_pvc_delete_stops_at_its_deadline_when_reads_are_slow(
        self, caplog
    ):
        import logging

        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        loop = asyncio.get_running_loop()
        clock = {"now": loop.time()}
        answers = [claim(p)]

        def slow_read(**_kwargs):
            # Every read succeeds, after 31 s: inside the client's timeout.
            clock["now"] += 31.0
            return answers.pop() if answers else claim(p, deleting=True)

        p._core_api.read_namespaced_persistent_volume_claim.side_effect = slow_read
        sleep = AsyncMock()

        with (
            patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep),
            patch.object(loop, "time", lambda: clock["now"]),
            caplog.at_level(
                logging.WARNING, logger="orchestrator.services.container_provisioner"
            ),
        ):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "refused"
        # The first read, the read after the delete, and one poll.
        assert p._core_api.read_namespaced_persistent_volume_claim.call_count == 3
        assert sleep.await_count == 1
        assert [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
        ] == [
            f"Workspace PVC pvc-ws-thread-{self.OWNER.id[:12]} (UID "
            f"{self.RESOURCE_UID}) is still being deleted 10 seconds after its "
            "delete; its clean-up finishes later"
        ]

    @pytest.mark.asyncio
    async def test_a_terminating_successor_after_the_delete_is_not_waited_for(self):
        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            self._pvc_reads(
                claim(p),
                claim(p, deleting=True, uid="88888888-9999-4aaa-8bbb-cccccccccccc"),
            )
        )
        sleep = AsyncMock()

        with patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "replacement_present"
        p._core_api.delete_namespaced_persistent_volume_claim.assert_called_once()
        sleep.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_read_error_during_the_wait_is_not_taken_for_gone(self, caplog):
        import logging

        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            self._pvc_reads(claim(p), claim(p, deleting=True), ApiException(status=500))
        )
        sleep = AsyncMock()

        with (
            patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep),
            caplog.at_level(
                logging.WARNING, logger="orchestrator.services.container_provisioner"
            ),
        ):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "refused"
        assert sleep.await_count == 1
        assert p._core_api.read_namespaced_persistent_volume_claim.call_count == 3
        # The refusal is explained.
        assert [
            record.getMessage()
            for record in caplog.records
            if record.levelno == logging.WARNING
        ] == [
            f"Workspace PVC pvc-ws-thread-{self.OWNER.id[:12]} (UID "
            f"{self.RESOURCE_UID}) could not be read while its delete was "
            "awaited (ApiException); its clean-up is checked again later"
        ]

    @pytest.mark.asyncio
    async def test_a_successor_that_appears_during_the_wait_is_reported_as_one(self):
        p = self._provisioner()
        claim = TestStrictStatelessWorkspaceCreation._claim
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            self._pvc_reads(
                claim(p),
                claim(p, deleting=True),
                claim(p, uid="88888888-9999-4aaa-8bbb-cccccccccccc"),
            )
        )
        sleep = AsyncMock()

        with patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep):
            outcome = await p._delete_pvc_outcome(
                f"pvc-ws-thread-{self.OWNER.id[:12]}",
                expected_owner=self.OWNER,
                expected_uid=self.RESOURCE_UID,
                wait_for_absence_seconds=10.0,
            )

        assert outcome.state == "replacement_present"
        assert sleep.await_count == 1
        assert p._core_api.read_namespaced_persistent_volume_claim.call_count == 3

    @pytest.mark.asyncio
    async def test_terminal_service_delete_reports_post_delete_replacement(self):
        p = self._provisioner()
        replacement = self._service(p)
        replacement.metadata.uid = "88888888-9999-4aaa-8bbb-cccccccccccc"
        p._core_api.read_namespaced_service.side_effect = [
            self._service(p),
            replacement,
        ]

        outcome = await p._delete_service_outcome(
            self.OWNER,
            require_exact_owner=True,
            expected_uid=self.RESOURCE_UID,
        )

        assert outcome.state == "replacement_present"
        assert outcome.captured_absent is False

    @pytest.mark.asyncio
    async def test_cutover_pre_revoke_delete_lost_response_preserves_replacement(self):
        """A DELETE accepted before RBAC revocation is reconciled by exact UID."""

        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        captured = TestStrictStatelessWorkspaceCreation._claim(p)

        def accepted_then_timeout(**_kwargs):
            raise TimeoutError("response lost after apiserver accepted DELETE")

        p._core_api.read_namespaced_persistent_volume_claim.return_value = captured
        p._core_api.delete_namespaced_persistent_volume_claim.side_effect = (
            accepted_then_timeout
        )
        first = await p._delete_pvc_outcome(
            f"pvc-ws-thread-{self.OWNER.id[:12]}",
            expected_owner=self.OWNER,
            expected_uid=self.RESOURCE_UID,
        )
        assert first.state == "refused"

        replacement_uid = "88888888-9999-4aaa-8bbb-cccccccccccc"
        replacement = TestStrictStatelessWorkspaceCreation._claim(
            p, uid=replacement_uid
        )
        p._core_api.read_namespaced_persistent_volume_claim.return_value = replacement
        p._core_api.delete_namespaced_persistent_volume_claim.reset_mock()
        second = await p._delete_pvc_outcome(
            f"pvc-ws-thread-{self.OWNER.id[:12]}",
            expected_owner=self.OWNER,
            expected_uid=self.RESOURCE_UID,
        )
        assert second.state == "replacement_present"
        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()

    @pytest.mark.asyncio
    async def test_s36_pvc_uid_precondition_conflict_preserves_replacement(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p)
        )
        p._core_api.delete_namespaced_persistent_volume_claim.side_effect = _Conflict()

        assert await p.delete_workspace_pvc(
            self.OWNER,
            require_exact_owner=True,
            expected_uid=self.RESOURCE_UID,
        )
        assert p._core_api.delete_namespaced_persistent_volume_claim.call_args.kwargs[
            "body"
        ] == {"preconditions": {"uid": self.RESOURCE_UID}}

    @pytest.mark.asyncio
    async def test_s36_service_uid_precondition_conflict_preserves_replacement(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.read_namespaced_service.return_value = self._service(p)
        p._core_api.delete_namespaced_service.side_effect = _Conflict()

        assert await p._delete_service(
            self.OWNER,
            require_exact_owner=True,
            expected_uid=self.RESOURCE_UID,
        )
        assert p._core_api.delete_namespaced_service.call_args.kwargs["body"] == {
            "preconditions": {"uid": self.RESOURCE_UID}
        }

    @pytest.mark.asyncio
    async def test_s36_pod_uid_precondition_conflict_preserves_replacement(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.read_namespaced_pod.return_value = (
            TestStrictStatelessWorkspaceCreation._pod()
        )
        p._core_api.delete_namespaced_pod.side_effect = _Conflict()
        p._set_context = AsyncMock()
        p._db.install_captured_cleanup_intent(self.POD_UID)

        outcome = await p.delete_workspace_with_outcome(
            self.OWNER,
            expected_runtime_incarnation=self.POD_UID,
            wait_for_exact_absence=True,
            captured_teardown_uid=self.POD_UID,
            cleanup_intent=p._db.cleanup_intent,
            _mutation_guard_held=True,
        )
        assert outcome.state == "refused"
        assert p._core_api.delete_namespaced_pod.call_args.kwargs == {
            "name": self.OWNER.pod_name,
            "namespace": p._namespace,
            "_request_timeout": (5, 30),
            "grace_period_seconds": 10,
            "body": {
                "gracePeriodSeconds": 10,
                "preconditions": {"uid": self.POD_UID},
            },
        }
        p._set_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_legacy_pod_delete_conflict_remains_a_failure(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.read_namespaced_pod.return_value = (
            TestStrictStatelessWorkspaceCreation._pod()
        )
        p._core_api.delete_namespaced_pod.side_effect = _Conflict()
        p._set_context = AsyncMock()
        p._db.install_captured_cleanup_intent(self.POD_UID)

        outcome = await p.delete_workspace_with_outcome(
            self.OWNER,
            expected_runtime_incarnation=self.POD_UID,
            wait_for_exact_absence=True,
            cleanup_intent=p._db.cleanup_intent,
            _mutation_guard_held=True,
        )
        assert outcome.state == "refused"
        assert p._core_api.delete_namespaced_pod.call_args.kwargs["body"] == {
            "preconditions": {"uid": self.POD_UID}
        }
        p._set_context.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_legacy_pvc_delete_conflict_remains_a_failure(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.read_namespaced_persistent_volume_claim.return_value = (
            TestStrictStatelessWorkspaceCreation._claim(p)
        )
        p._core_api.delete_namespaced_persistent_volume_claim.side_effect = _Conflict()

        assert not await p.delete_workspace_pvc(
            self.OWNER,
            require_exact_owner=True,
        )

    @pytest.mark.asyncio
    async def test_legacy_service_delete_conflict_remains_a_failure(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.read_namespaced_service.return_value = self._service(p)
        p._core_api.delete_namespaced_service.side_effect = _Conflict()

        assert not await p._delete_service(
            self.OWNER,
            require_exact_owner=True,
        )

    @pytest.mark.parametrize(
        "drift",
        [
            "owner",
            "opposite-owner",
            "component",
            "generation",
            "uid",
            "deleting",
            "labels-malformed",
        ],
    )
    def test_seed_identity_rejects_every_owner_authority_drift(self, drift):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        seed = self._seed(p)
        if drift == "owner":
            seed.metadata.labels[self.OWNER.label_key] = "foreign"
        elif drift == "opposite-owner":
            seed.metadata.labels["srw/job-id"] = self.OWNER.id
        elif drift == "component":
            seed.metadata.labels["srw/component"] = "foreign"
        elif drift == "generation":
            seed.metadata.annotations["srw.io/runtime-creation-generation"] = (
                "22222222-3333-4444-8555-666666666666"
            )
        elif drift == "uid":
            seed.metadata.uid = "not-a-uuid"
        elif drift == "deleting":
            seed.metadata.deletion_timestamp = "now"
        else:
            seed.metadata.labels = []

        with pytest.raises(WorkspaceRuntimeAuthorityError):
            p._require_stateless_seed_configmap_identity(
                seed,
                owner=self.OWNER,
                generation=self.GENERATION,
            )

    @pytest.mark.asyncio
    async def test_exact_seed_conflict_uses_resource_version_cas(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        existing = self._seed(p)
        replaced = self._seed(p)
        p._core_api.create_namespaced_config_map.side_effect = _Conflict()
        p._core_api.read_namespaced_config_map.return_value = existing
        p._core_api.replace_namespaced_config_map.return_value = replaced

        assert await p._create_seed_configmap(
            self.OWNER.pod_name,
            {"settings.json": {"content": "{}"}},
            expected_owner=self.OWNER,
            expected_creation_generation=self.GENERATION,
        ) == p._seed_configmap_name(self.OWNER.pod_name)
        body = p._core_api.replace_namespaced_config_map.call_args.kwargs["body"]
        assert body["metadata"]["resourceVersion"] == "7"
        assert body["metadata"]["labels"][self.OWNER.label_key] == self.OWNER.id

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reference_case", ("exact", "foreign", "pod_replaced"))
    async def test_seed_conflict_keeps_only_exact_pod_owner_reference(
        self, reference_case
    ):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        referenced_uid = str(uuid4()) if reference_case == "foreign" else self.POD_UID
        seed = self._seed(
            p,
            owner_references=[
                SimpleNamespace(
                    api_version="v1",
                    kind="Pod",
                    name=self.OWNER.pod_name,
                    uid=referenced_uid,
                    controller=True,
                    block_owner_deletion=False,
                )
            ],
        )
        p._core_api.create_namespaced_config_map.side_effect = _Conflict()
        p._core_api.read_namespaced_config_map.side_effect = lambda **_kwargs: seed
        incumbent = TestStrictStatelessWorkspaceCreation._pod()
        replacement = TestStrictStatelessWorkspaceCreation._pod(runtime=str(uuid4()))
        if reference_case == "pod_replaced":
            p._core_api.read_namespaced_pod.side_effect = [incumbent, replacement]
        else:
            p._core_api.read_namespaced_pod.return_value = incumbent

        def replace_seed(*, body, **_kwargs):
            seed.metadata.owner_references = [
                SimpleNamespace(
                    api_version=ref["apiVersion"],
                    kind=ref["kind"],
                    name=ref["name"],
                    uid=ref["uid"],
                    controller=ref["controller"],
                    block_owner_deletion=ref["blockOwnerDeletion"],
                )
                for ref in body["metadata"].get("ownerReferences", [])
            ]
            return seed

        p._core_api.replace_namespaced_config_map.side_effect = replace_seed
        request = p._create_seed_configmap(
            self.OWNER.pod_name,
            {"settings.json": {"content": "{}"}},
            expected_owner=self.OWNER,
            expected_creation_generation=self.GENERATION,
        )
        if reference_case != "exact":
            with pytest.raises(WorkspaceRuntimeAuthorityError):
                await request
            if reference_case == "foreign":
                p._core_api.replace_namespaced_config_map.assert_not_called()
                assert seed.metadata.owner_references[0].uid == referenced_uid
            else:
                p._core_api.replace_namespaced_config_map.assert_called_once()
        else:
            assert await request == p._seed_configmap_name(self.OWNER.pod_name)
            assert len(seed.metadata.owner_references) == 1
            assert seed.metadata.owner_references[0].uid == self.POD_UID

    @pytest.mark.asyncio
    async def test_seed_adoption_and_delete_are_uid_preconditioned(self):
        p = self._provisioner()
        pod = TestStrictStatelessWorkspaceCreation._pod(
            seed_name=p._seed_configmap_name(self.OWNER.pod_name)
        )
        initial = self._seed(p)
        adopted = self._seed(
            p,
            owner_references=[
                SimpleNamespace(
                    name=self.OWNER.pod_name,
                    uid=self.POD_UID,
                    controller=True,
                )
            ],
        )
        p._core_api.read_namespaced_config_map.side_effect = [initial, adopted]
        assert await p._adopt_configmap(
            p._seed_configmap_name(self.OWNER.pod_name),
            pod,
            expected_owner=self.OWNER,
            expected_creation_generation=self.GENERATION,
        )
        patch_body = p._core_api.patch_namespaced_config_map.call_args.kwargs["body"]
        assert patch_body["metadata"]["resourceVersion"] == "7"
        assert patch_body["metadata"]["ownerReferences"][0]["uid"] == self.POD_UID

        not_found = type("ApiErr", (Exception,), {"status": 404})()
        p._core_api.read_namespaced_config_map.side_effect = [adopted, not_found]
        assert await p._delete_seed_configmap(
            self.OWNER.pod_name,
            expected_owner=self.OWNER,
            expected_pod_uid=self.POD_UID,
        )
        assert p._core_api.delete_namespaced_config_map.call_args.kwargs["body"] == {
            "preconditions": {"uid": self.RESOURCE_UID}
        }

    @pytest.mark.asyncio
    async def test_labeled_seed_delete_requires_exact_pod_controller_uid(self):
        p = self._provisioner()
        successor_seed = self._seed(
            p,
            owner_references=[
                SimpleNamespace(
                    name=self.OWNER.pod_name,
                    uid="99999999-9999-4999-8999-999999999999",
                    controller=True,
                )
            ],
        )
        p._core_api.read_namespaced_config_map.return_value = successor_seed

        assert not await p._delete_seed_configmap(
            self.OWNER.pod_name,
            expected_owner=self.OWNER,
            expected_pod_uid=self.POD_UID,
        )
        p._core_api.delete_namespaced_config_map.assert_not_called()

    @classmethod
    def _legacy_seed(cls, p, *, pod_uid=None, labels=None, annotations=None):
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=p._seed_configmap_name(cls.OWNER.pod_name),
                namespace=p._namespace,
                uid=cls.RESOURCE_UID,
                resource_version="5",
                labels={} if labels is None else labels,
                annotations={} if annotations is None else annotations,
                deletion_timestamp=None,
                owner_references=(
                    []
                    if pod_uid is None
                    else [
                        SimpleNamespace(
                            name=cls.OWNER.pod_name,
                            uid=pod_uid,
                            controller=True,
                        )
                    ]
                ),
            )
        )

    @pytest.mark.asyncio
    async def test_legacy_seed_migration_requires_exact_controller_and_pod_owner(self):
        p = self._provisioner()
        legacy = self._legacy_seed(p, pod_uid=self.POD_UID)
        p._core_api.read_namespaced_pod.return_value = _owned_pod(
            self.OWNER,
            uid=self.POD_UID,
        )

        await p._require_legacy_seed_configmap_migration(
            legacy,
            owner=self.OWNER,
            pod_name=self.OWNER.pod_name,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "drift",
        ["no-ref", "wrong-ref", "foreign-pod", "labels", "annotations", "api"],
    )
    async def test_legacy_seed_migration_refuses_ambiguous_authority(self, drift):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        legacy = self._legacy_seed(
            p,
            pod_uid=(
                None
                if drift == "no-ref"
                else (
                    "99999999-9999-4999-8999-999999999999"
                    if drift == "wrong-ref"
                    else self.POD_UID
                )
            ),
            labels={"legacy": "unexpected"} if drift == "labels" else None,
            annotations=({"legacy": "unexpected"} if drift == "annotations" else None),
        )
        pod = _owned_pod(self.OWNER, uid=self.POD_UID)
        if drift == "foreign-pod":
            pod.metadata.labels[self.OWNER.label_key] = "foreign"
        if drift == "api":
            p._core_api.read_namespaced_pod.side_effect = RuntimeError("api down")
        else:
            p._core_api.read_namespaced_pod.return_value = pod

        with pytest.raises((WorkspaceRuntimeAuthorityError, RuntimeError)):
            await p._require_legacy_seed_configmap_migration(
                legacy,
                owner=self.OWNER,
                pod_name=self.OWNER.pod_name,
            )

    @pytest.mark.asyncio
    async def test_legacy_seed_delete_uses_exact_captured_pod_and_cm_uids(self):
        p = self._provisioner()
        legacy = self._legacy_seed(p, pod_uid=self.POD_UID)
        not_found = type("ApiErr", (Exception,), {"status": 404})()
        p._core_api.read_namespaced_config_map.side_effect = [legacy, not_found]

        assert await p._delete_seed_configmap(
            self.OWNER.pod_name,
            expected_owner=self.OWNER,
            expected_pod_uid=self.POD_UID,
        )
        assert p._core_api.delete_namespaced_config_map.call_args.kwargs["body"] == {
            "preconditions": {"uid": self.RESOURCE_UID}
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize("drift", ["no-ref", "wrong-ref", "metadata"])
    async def test_legacy_seed_delete_refuses_unproven_incumbent(self, drift):
        p = self._provisioner()
        legacy = self._legacy_seed(
            p,
            pod_uid=(
                None
                if drift == "no-ref"
                else (
                    "99999999-9999-4999-8999-999999999999"
                    if drift == "wrong-ref"
                    else self.POD_UID
                )
            ),
            labels={"legacy": "unexpected"} if drift == "metadata" else None,
        )
        p._core_api.read_namespaced_config_map.return_value = legacy

        assert not await p._delete_seed_configmap(
            self.OWNER.pod_name,
            expected_owner=self.OWNER,
            expected_pod_uid=self.POD_UID,
        )
        p._core_api.delete_namespaced_config_map.assert_not_called()

    @pytest.mark.parametrize(
        "drift",
        [
            "owner",
            "opposite-owner",
            "component",
            "selector",
            "headless",
            "type",
            "udp",
            "uid",
            "deleting",
        ],
    )
    def test_service_identity_rejects_owner_and_exact_spec_drift(self, drift):
        from orchestrator.services.container_provisioner import (
            WorkspaceRuntimeAuthorityError,
        )

        p = self._provisioner()
        service = self._service(p)
        if drift == "owner":
            service.metadata.labels[self.OWNER.label_key] = "foreign"
        elif drift == "opposite-owner":
            service.metadata.labels["srw/job-id"] = self.OWNER.id
        elif drift == "component":
            service.metadata.labels["srw/component"] = "foreign"
        elif drift == "selector":
            service.spec.selector = {"app": "srw-workspace"}
        elif drift == "headless":
            service.spec.cluster_ip = "10.43.0.1"
        elif drift == "type":
            service.spec.type = "ExternalName"
        elif drift == "udp":
            service.spec.ports[0].protocol = "UDP"
        elif drift == "uid":
            service.metadata.uid = "not-a-uuid"
        else:
            service.metadata.deletion_timestamp = "now"

        with pytest.raises(WorkspaceRuntimeAuthorityError):
            p._require_stateless_service_identity(service, owner=self.OWNER)

    @pytest.mark.asyncio
    async def test_service_conflict_and_delete_require_exact_owner_uid(self):
        class _Conflict(Exception):
            status = 409

        not_found = type("ApiErr", (Exception,), {"status": 404})()
        p = self._provisioner()
        service = self._service(p)
        p._core_api.create_namespaced_service.side_effect = _Conflict()
        p._core_api.read_namespaced_service.return_value = service
        assert await p._create_service(self.OWNER, require_exact_owner=True)

        p._core_api.read_namespaced_service.side_effect = [service, not_found]
        assert await p._delete_service(self.OWNER, require_exact_owner=True)
        assert p._core_api.delete_namespaced_service.call_args.kwargs["body"] == {
            "preconditions": {"uid": self.RESOURCE_UID}
        }


_LEFTOVER_CLAIM_OWNERS = [
    pytest.param(WorkspaceOwner.job("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"), id="job"),
    pytest.param(
        WorkspaceOwner.session("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"), id="session"
    ),
]


class _LeftoverClaimDB(SimpleNamespace):
    async def job_workspace_claim_is_foreign(self, job_id, *, pvc_uid, made_by=None):
        return False  # some record of the job names it


class TestLeftoverWorkspaceClaim:
    """A terminal reclaim whose last Pod ran without a claim (an older version
    resumed the workspace without its volume) finds the claim an earlier Pod
    left behind. Only a claim an earlier Pod of the same workspace recorded is
    deleted, by its UID; any other claim is kept and blocks."""

    RECORDED = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"
    UNRECORDED = "88888888-9999-4aaa-8bbb-cccccccccccc"
    LOGGER = "orchestrator.services.container_provisioner"

    @pytest.fixture(autouse=True)
    def the_files_of_a_job_are_saved(self, monkeypatch):
        """Otherwise its claim stays: ``test_job_final_save_real_postgres.py``."""
        from orchestrator.services import container_provisioner as module

        for name, answer in (
            ("last_pod_on_claim", None),
            ("claim_was_never_used", False),
            ("volume_delete_allowed", "delete"),
            ("drop_final_save", True),
        ):
            monkeypatch.setattr(module, name, AsyncMock(return_value=answer))

    @staticmethod
    def _provisioner(db):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = True
        p._namespace = "agent-workspaces"
        p._storage_class = "test-storage"
        p._core_api = MagicMock()
        p._db = db
        return p

    @staticmethod
    def _db(*recorded):
        return _LeftoverClaimDB(
            get_preserved_workspace_pvc_uids=AsyncMock(return_value=frozenset(recorded))
        )

    @classmethod
    def _claim(cls, p, owner, *, deleting=False):
        return TestStrictStatelessWorkspaceCreation._claim(
            p, owner=owner, uid=cls.RECORDED, deleting=deleting
        )

    @staticmethod
    def _reads_before_the_delete(owner, claim):
        """One more for a job: whether the claim may go is asked of itself."""
        return [claim] * (3 if owner.kind == "job" else 2)

    @staticmethod
    def _messages(caplog, *, at_least):
        return [
            record.getMessage()
            for record in caplog.records
            if record.levelno >= at_least
        ]

    @classmethod
    def _deleted_warning(cls, owner):
        from orchestrator.services.container_provisioner import _pvc_name_for

        return (
            f"Deleted the volume claim {_pvc_name_for(owner)} (UID {cls.RECORDED}) "
            f"of {owner.kind} {owner.id} with its workspace: an earlier Pod of this "
            "workspace used it, and the last Pod ran without it."
        )

    @classmethod
    def _kept_warning(cls, owner):
        from orchestrator.services.container_provisioner import _pvc_name_for

        return (
            f"The workspace of {owner.kind} {owner.id} is not removed yet: a volume "
            f"claim {_pvc_name_for(owner)} (UID {cls.RECORDED}) exists that no "
            "recorded Pod of this workspace used. Check what it holds and delete it "
            "by hand."
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_a_claim_an_earlier_pod_recorded_is_deleted_by_its_uid(
        self, owner, caplog
    ):
        import logging

        db = self._db(self.RECORDED)
        p = self._provisioner(db)
        claim = self._claim(p, owner)
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            TestWorkspaceNamedResourceAuthority._pvc_reads(
                *self._reads_before_the_delete(owner, claim), ApiException(status=404)
            )
        )

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            assert await p._earlier_runtime_claim_is_absent(owner) is True

        db.get_preserved_workspace_pvc_uids.assert_awaited_once_with(
            owner.id,
            owner_kind="thread" if owner.kind == "session" else "job",
            namespace="agent-workspaces",
        )
        delete = p._core_api.delete_namespaced_persistent_volume_claim
        delete.assert_called_once()
        assert delete.call_args.kwargs["body"] == {
            "preconditions": {"uid": self.RECORDED}
        }
        assert self._messages(caplog, at_least=logging.WARNING) == [
            self._deleted_warning(owner)
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_a_claim_no_earlier_pod_recorded_is_kept(self, owner, caplog):
        import logging

        p = self._provisioner(self._db(self.UNRECORDED))
        p._core_api.read_namespaced_persistent_volume_claim.return_value = self._claim(
            p, owner
        )

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            assert await p._earlier_runtime_claim_is_absent(owner) is False

        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        assert self._messages(caplog, at_least=logging.WARNING) == [
            self._kept_warning(owner)
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_no_claim_is_absent_without_the_read(self, owner, caplog):
        import logging

        db = self._db(self.RECORDED)
        p = self._provisioner(db)
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = ApiException(
            status=404
        )

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            assert await p._earlier_runtime_claim_is_absent(owner) is True

        db.get_preserved_workspace_pvc_uids.assert_not_awaited()
        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        assert self._messages(caplog, at_least=logging.WARNING) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_an_unreadable_claim_is_not_absent(self, owner, caplog):
        import logging

        p = self._provisioner(self._db(self.RECORDED))
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = ApiException(
            status=500
        )

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            assert await p._earlier_runtime_claim_is_absent(owner) is False

        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        assert self._messages(caplog, at_least=logging.WARNING) == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_a_database_without_the_read_keeps_the_claim(self, owner, caplog):
        import logging

        p = self._provisioner(_LeftoverClaimDB())
        p._core_api.read_namespaced_persistent_volume_claim.return_value = self._claim(
            p, owner
        )

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            assert await p._earlier_runtime_claim_is_absent(owner) is False

        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        assert self._messages(caplog, at_least=logging.WARNING) == [
            self._kept_warning(owner)
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_the_delete_of_a_recorded_claim_waits_until_it_is_gone(
        self, owner, caplog
    ):
        import logging

        p = self._provisioner(self._db(self.RECORDED))
        claim = self._claim(p, owner)
        deleting = self._claim(p, owner, deleting=True)
        p._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            TestWorkspaceNamedResourceAuthority._pvc_reads(
                *self._reads_before_the_delete(owner, claim),
                deleting,
                deleting,
                ApiException(status=404),
            )
        )
        sleep = AsyncMock()

        with (
            patch("orchestrator.services.container_provisioner.asyncio.sleep", sleep),
            caplog.at_level(logging.INFO, logger=self.LOGGER),
        ):
            assert await p._earlier_runtime_claim_is_absent(owner) is True

        p._core_api.delete_namespaced_persistent_volume_claim.assert_called_once()
        assert sleep.await_args_list == [((0.5,),)] * 2
        assert self._messages(caplog, at_least=logging.WARNING) == [
            self._deleted_warning(owner)
        ]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("owner", _LEFTOVER_CLAIM_OWNERS)
    async def test_a_recorded_claim_that_is_already_being_deleted_is_not_reported_for_hand_deletion(
        self, owner, caplog
    ):
        import logging

        from orchestrator.services.container_provisioner import _pvc_name_for

        p = self._provisioner(self._db(self.RECORDED))
        p._core_api.read_namespaced_persistent_volume_claim.return_value = self._claim(
            p, owner, deleting=True
        )

        with caplog.at_level(logging.INFO, logger=self.LOGGER):
            assert await p._earlier_runtime_claim_is_absent(owner) is False

        p._core_api.delete_namespaced_persistent_volume_claim.assert_not_called()
        assert self._messages(caplog, at_least=logging.WARNING) == []
        assert [
            message
            for message in self._messages(caplog, at_least=logging.INFO)
            if "is already being deleted" in message
        ] == [
            f"Workspace PVC {_pvc_name_for(owner)} (UID {self.RECORDED}) is already "
            "being deleted; its clean-up is checked again later"
        ]


class TestIdePodResourceAuthority:
    JOB_ID = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee"
    RUNTIME = "11111111-1111-4111-8111-111111111111"

    @classmethod
    def _owner(cls):
        return WorkspaceOwner.job(cls.JOB_ID)

    @classmethod
    def _provisioner(cls):
        from orchestrator.services.container_provisioner import ContainerProvisioner

        p = ContainerProvisioner()
        p._k8s_available = True
        p._db = _PinnedSessionContainerDB()
        p._core_api = MagicMock()
        p._resolve_network_tier = AsyncMock(return_value="internet-only")
        p._resolve_ide_seed_files = AsyncMock(return_value={})
        p._resolve_ide_extensions = AsyncMock(return_value=[])
        p._resolve_ide_needs_state = AsyncMock(return_value=False)
        p._create_seed_configmap = AsyncMock(return_value=None)
        p._delete_seed_configmap = AsyncMock(return_value=True)
        p._adopt_configmap = AsyncMock(return_value=True)
        p._wait_for_ready = AsyncMock(return_value="10.42.0.30")
        p._trusted_pod_ssh_identity = AsyncMock(
            return_value=(
                f"k8s-pod:{p._namespace}:{cls.RUNTIME}",
                "SHA256:" + ("A" * 43),
                cls.RUNTIME,
            )
        )
        p._seed_workspace_state = AsyncMock(return_value=None)
        return p

    @classmethod
    def _pod(cls, p, *, seed_name=None):
        owner = cls._owner()
        manifest = p._build_pod_manifest(
            pod_name=f"ide-{cls.JOB_ID[:12]}",
            owner=owner,
            image=p._workspace_image,
            cpu="250m",
            memory="512Mi",
            cpu_limit="1000m",
            memory_limit="2Gi",
            network_tier="internet-only",
            seed_configmap=seed_name,
            creation_reservation_id=("33333333-3333-4333-8333-333333333333"),
        )
        manifest["metadata"]["labels"]["srw/component"] = "ide-session"
        return _pod_from_manifest(manifest, uid=cls.RUNTIME)

    @classmethod
    def _seed(cls, p):
        owner = cls._owner()
        return SimpleNamespace(
            metadata=SimpleNamespace(
                name=p._seed_configmap_name(f"ide-{cls.JOB_ID[:12]}"),
                namespace=p._namespace,
                uid="22222222-2222-4222-8222-222222222222",
                resource_version="9",
                labels={
                    "app": "srw-workspace",
                    "srw/component": "workspace-seed",
                    "srw.io/component": "agent-workspace",
                    owner.label_key: owner.id,
                },
                annotations={
                    "srw.io/workspace-creation-reservation": (
                        "33333333-3333-4333-8333-333333333333"
                    )
                },
                deletion_timestamp=None,
                owner_references=[
                    SimpleNamespace(
                        api_version="v1",
                        kind="Pod",
                        name=f"ide-{cls.JOB_ID[:12]}",
                        uid=cls.RUNTIME,
                        controller=True,
                        block_owner_deletion=False,
                    )
                ],
            )
        )

    @pytest.mark.asyncio
    async def test_exact_admitted_ide_receipt_skips_second_reservation(self):
        p = self._provisioner()
        plan = await p._ide_creation_plan(
            self.JOB_ID,
            cpu="250m",
            memory="512Mi",
            cpu_limit="1000m",
            memory_limit="2Gi",
        )
        receipt = {
            "id": "33333333-3333-4333-8333-333333333333",
            "owner_kind": "job",
            "owner_id": self.JOB_ID,
            "scope": "ide",
            "operation_kind": "restore",
            "reservation_generation": 1,
            "claimed_by": "ide-issuer:one",
            "claim_token": 1,
            "desired_manifest_digest": plan["digest"],
            "external_mutation_started_at": "2026-09-28T00:00:00Z",
        }
        p._create_ide_pod_reserved = AsyncMock(return_value=None)
        with patch.object(
            type(p._db),
            "reserve_managed_repository_workspace_creation",
            new=AsyncMock(side_effect=AssertionError("unexpected second reservation")),
        ):
            assert (
                await p.create_ide_pod(self.JOB_ID, creation_reservation=receipt)
                is None
            )
        passed = p._create_ide_pod_reserved.await_args.kwargs
        assert passed["_creation_reservation"] is receipt
        assert passed["_creation_plan"]["digest"] == plan["digest"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("incumbent_has_seed", "desired_has_seed"),
        [(True, False), (False, True), (True, True), (False, False)],
    )
    async def test_live_409_uses_incumbent_seed_plan_without_deleting_bound_cm(
        self, incumbent_has_seed, desired_has_seed
    ):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        pod_name = f"ide-{self.JOB_ID[:12]}"
        seed_name = p._seed_configmap_name(pod_name)
        p._create_seed_configmap.return_value = seed_name if desired_has_seed else None
        incumbent = self._pod(
            p,
            seed_name=seed_name if incumbent_has_seed else None,
        )
        p._core_api.create_namespaced_pod.side_effect = _Conflict()
        p._core_api.read_namespaced_pod.return_value = incumbent
        if incumbent_has_seed:
            p._core_api.read_namespaced_config_map.return_value = self._seed(p)

        result = await p.create_ide_pod(self.JOB_ID)

        if not incumbent_has_seed and desired_has_seed:
            # The seed create may have committed before the Pod 409 revealed
            # an incumbent with a different immutable mount plan.  Keep that
            # reservation generation retryable; never delete by stable name.
            assert result is None
            p._delete_seed_configmap.assert_not_awaited()
            return
        assert result == "10.42.0.30"

        p._adopt_configmap.assert_not_awaited()
        p._delete_seed_configmap.assert_not_awaited()
        # Phase-B state is never detached from the reservation. This fixture
        # has no state to stream, so no synchronous seed is created.
        p._seed_workspace_state.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("foreign_reference", (False, True))
    async def test_live_409_repairs_only_exact_unowned_seed(self, foreign_reference):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        pod_name = f"ide-{self.JOB_ID[:12]}"
        seed_name = p._seed_configmap_name(pod_name)
        p._create_seed_configmap.return_value = seed_name
        p._adopt_configmap = type(p)._adopt_configmap.__get__(p)
        p._core_api.create_namespaced_pod.side_effect = _Conflict()
        p._core_api.read_namespaced_pod.return_value = self._pod(p, seed_name=seed_name)
        seed = self._seed(p)
        seed.metadata.owner_references = []
        if foreign_reference:
            seed.metadata.owner_references = [
                SimpleNamespace(
                    name=pod_name,
                    uid=str(uuid4()),
                    controller=True,
                )
            ]
        p._core_api.read_namespaced_config_map.side_effect = lambda **_kwargs: seed

        def adopt_seed(*, body, **_kwargs):
            seed.metadata.owner_references = [
                SimpleNamespace(
                    name=ref["name"],
                    uid=ref["uid"],
                    controller=ref["controller"],
                )
                for ref in body["metadata"]["ownerReferences"]
            ]
            return seed

        p._core_api.patch_namespaced_config_map.side_effect = adopt_seed

        result = await p.create_ide_pod(self.JOB_ID)
        if foreign_reference:
            assert result is None
            p._core_api.patch_namespaced_config_map.assert_not_called()
            assert seed.metadata.owner_references[0].uid != self.RUNTIME
        else:
            assert result == "10.42.0.30"
            assert len(seed.metadata.owner_references) == 1
            assert seed.metadata.owner_references[0].uid == self.RUNTIME

    @pytest.mark.asyncio
    async def test_live_409_malformed_storage_refuses_without_seed_cleanup(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        pod = self._pod(p)
        pod.spec.containers.append(
            SimpleNamespace(
                name="sidecar",
                volume_mounts=[SimpleNamespace(name="workspace-data")],
                volume_devices=[],
            )
        )
        p._core_api.create_namespaced_pod.side_effect = _Conflict()
        p._core_api.read_namespaced_pod.return_value = pod

        assert await p.create_ide_pod(self.JOB_ID) is None
        p._delete_seed_configmap.assert_not_awaited()
        p._wait_for_ready.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_replacement_409_publishes_b_without_predecessor_attempt_marker(self):
        class _Conflict(Exception):
            status = 409

        p = self._provisioner()
        p._core_api.create_namespaced_pod.side_effect = _Conflict()
        p._core_api.read_namespaced_pod.return_value = self._pod(p)

        result = await p.create_ide_pod(
            self.JOB_ID,
            operation_id="33333333-3333-4333-8333-333333333333",
            replacement_restore_context={
                "status": "restoring",
                "source": "gitea",
                "snapshot_type": "gitea",
                "started_at": "2026-09-28T05:00:00+00:00",
                "last_activity": None,
                "code_server_url": None,
                "idle_timeout_minutes": 30,
                "max_lifetime_minutes": 240,
            },
        )

        assert result == "10.42.0.30"
        assert p._core_api.create_namespaced_pod.call_count == 1
        assert p._db.merge_ide_session_context.await_count == 2
        for call in p._db.merge_ide_session_context.await_args_list:
            updates = call.args[1]
            assert updates["_restore_attempt_id"] is None
            assert updates["status"] == "restoring"
            assert updates["source"] == "gitea"
            assert updates["snapshot_type"] == "gitea"
            assert updates["started_at"] == "2026-09-28T05:00:00+00:00"
            assert updates["last_activity"] is None
            assert updates["code_server_url"] is None
            assert updates["max_lifetime_minutes"] == 240
            assert updates["_runtime_incarnation"] == self.RUNTIME
            assert updates["_creation_reservation_id"] == (
                "33333333-3333-4333-8333-333333333333"
            )

    def test_ide_manifest_installs_universal_process_zero_finalizer(self):
        p = self._provisioner()
        manifest = p._build_pod_manifest(
            pod_name=f"ide-{self.JOB_ID[:12]}",
            owner=self._owner(),
            image=p._workspace_image,
            cpu="250m",
            memory="512Mi",
            cpu_limit="1000m",
            memory_limit="2Gi",
            network_tier="internet-only",
        )
        manifest["metadata"]["labels"]["srw/component"] = "ide-session"

        assert manifest["metadata"]["finalizers"] == [
            "lifecycle.srw.dev/stateless-process-zero"
        ]

    @pytest.mark.asyncio
    async def test_delete_ide_pod_releases_only_exact_terminal_uid(self):
        p = self._provisioner()
        live = self._pod(p)
        live.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        terminal = self._pod(p)
        terminal.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        terminal.metadata.deletion_timestamp = "now"
        terminal.status.phase = "Failed"
        terminal.spec.containers = [SimpleNamespace(name="workspace")]
        terminal.status.container_statuses[0].state.terminated = SimpleNamespace(
            exit_code=0
        )
        p._core_api.read_namespaced_pod.side_effect = [live, terminal]
        p._ide_pod_authority = AsyncMock(side_effect=["exact_terminal", "exact_absent"])
        p._db = _StrictCreationDB()
        p._db.process_zero_uid = self.RUNTIME
        p._db.install_captured_cleanup_intent(self.RUNTIME)

        outcome = await p.delete_ide_pod_with_outcome(
            self.JOB_ID,
            expected_runtime_incarnation=self.RUNTIME,
            cleanup_intent=p._db.cleanup_intent,
        )
        assert outcome.current_deleted

        delete_call = p._core_api.delete_namespaced_pod.call_args
        assert delete_call.kwargs["body"] == {"preconditions": {"uid": self.RUNTIME}}
        patch_call = p._core_api.patch_namespaced_pod.call_args
        assert patch_call.kwargs["body"] == [
            {"op": "test", "path": "/metadata/uid", "value": self.RUNTIME},
            {
                "op": "test",
                "path": "/metadata/finalizers/0",
                "value": "lifecycle.srw.dev/stateless-process-zero",
            },
            {"op": "remove", "path": "/metadata/finalizers/0"},
        ]
        assert p._db.process_zero_uid == self.RUNTIME

    @pytest.mark.asyncio
    async def test_delete_ide_pod_refuses_same_name_replacement_before_finalizer(self):
        p = self._provisioner()
        live = self._pod(p)
        live.metadata.finalizers = ["lifecycle.srw.dev/stateless-process-zero"]
        p._core_api.read_namespaced_pod.return_value = live
        p._ide_pod_authority = AsyncMock(return_value="replacement")
        p._db = SimpleNamespace()

        assert not await p.delete_ide_pod(self.JOB_ID)

        p._core_api.patch_namespaced_pod.assert_not_called()
        p._delete_seed_configmap.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_delete_initial_404_never_sends_name_only_pod_delete(self):
        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = _NotFound()
        p._db = _StrictCreationDB()
        p._db.process_zero_uid = self.RUNTIME
        p._db.install_captured_cleanup_intent(self.RUNTIME)
        p._db.get_job = AsyncMock(
            return_value={
                "context": {"ide_session": {"_runtime_incarnation": self.RUNTIME}}
            }
        )

        outcome = await p.delete_ide_pod_with_outcome(
            self.JOB_ID,
            expected_runtime_incarnation=self.RUNTIME,
            cleanup_intent=p._db.cleanup_intent,
        )
        assert outcome.current_deleted
        p._core_api.delete_namespaced_pod.assert_not_called()
        p._delete_seed_configmap.assert_awaited_once()
        cleanup = p._delete_seed_configmap.await_args
        assert cleanup.args == (f"ide-{self.JOB_ID[:12]}",)
        assert cleanup.kwargs["expected_owner"].id == self.JOB_ID
        assert cleanup.kwargs["expected_pod_uid"] == self.RUNTIME

    @pytest.mark.asyncio
    async def test_delete_initial_404_refuses_without_exact_durable_receipt(self):
        class _NotFound(Exception):
            status = 404

        p = self._provisioner()
        p._core_api.read_namespaced_pod.side_effect = _NotFound()
        p._db = _StrictCreationDB()
        p._db.process_zero_recorded = False
        p._db.install_captured_cleanup_intent(self.RUNTIME)
        p._db.get_job = AsyncMock(
            return_value={
                "context": {"ide_session": {"_runtime_incarnation": self.RUNTIME}}
            }
        )

        outcome = await p.delete_ide_pod_with_outcome(
            self.JOB_ID,
            expected_runtime_incarnation=self.RUNTIME,
            cleanup_intent=p._db.cleanup_intent,
        )
        assert outcome.state == "refused"
        p._core_api.delete_namespaced_pod.assert_not_called()
        p._delete_seed_configmap.assert_not_awaited()


_DROP = object()


class TestDeletedPodStoppedMidStart:
    """``_deleted_pod_stopped_before_its_containers_started`` on the status
    shape the k3d main-cloud gate left: a stateless session ended four
    seconds after its sidecar Pod was created (real client models)."""

    @staticmethod
    def _raw(**over):
        never = {
            "state": {"waiting": {"reason": "PodInitializing"}},
            "lastState": {},
            "ready": False,
            "restartCount": 0,
            "started": False,
            "image": "x",
            "imageID": "",
        }
        raw = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {
                "name": "ws-thread-02346676-bb5",
                "uid": "236673c7-cffd-47c6-b015-0c23f5f275ec",
                "deletionTimestamp": "2026-10-10T15:32:17Z",
                "deletionGracePeriodSeconds": 0,
                "finalizers": ["lifecycle.srw.dev/stateless-process-zero"],
            },
            "spec": {
                "nodeName": "k3d-srw-server-0",
                "containers": [{"name": "workspace", "image": "x"}],
                "initContainers": [
                    {
                        "name": "srw-fuse-opener",
                        "image": "x",
                        "restartPolicy": "Always",
                    },
                    {
                        "name": "srw-cloud-mount",
                        "image": "x",
                        "restartPolicy": "Always",
                    },
                ],
            },
            "status": {
                "phase": "Failed",
                "conditions": [
                    {"type": "PodReadyToStartContainers", "status": "False"},
                    {
                        "type": "Initialized",
                        "status": "False",
                        "reason": "ContainersNotInitialized",
                    },
                    {"type": "Ready", "status": "False"},
                    {"type": "PodScheduled", "status": "True"},
                ],
                "initContainerStatuses": [
                    {
                        "name": "srw-fuse-opener",
                        "containerID": "containerd://69903a76",
                        "state": {
                            "terminated": {
                                "exitCode": 0,
                                "reason": "Completed",
                                "startedAt": "2026-10-10T15:32:18Z",
                                "finishedAt": "2026-10-10T15:32:18Z",
                            }
                        },
                        "lastState": {},
                        "ready": False,
                        "restartCount": 0,
                        "started": False,
                        "image": "x",
                        "imageID": "",
                    },
                    {"name": "srw-cloud-mount", **never},
                ],
                "containerStatuses": [{"name": "workspace", **never}],
            },
        }
        for path, value in over.items():
            node = raw
            *parents, leaf = path.split(".")
            for key in parents:
                node = node[int(key)] if isinstance(node, list) else node[key]
            if value is _DROP:
                if isinstance(node, list):
                    node.pop(int(leaf))
                else:
                    node.pop(leaf)
            elif isinstance(node, list):
                node[int(leaf)] = value
            else:
                node[leaf] = value
        return raw

    @staticmethod
    def _pod(raw):
        from kubernetes.client import ApiClient

        return ApiClient()._ApiClient__deserialize(raw, "V1Pod")

    def test_the_gate_s_stuck_pod_is_process_zero(self):
        from orchestrator.services import container_provisioner as cp

        pod = self._pod(self._raw())
        assert not cp._all_pod_container_statuses_terminated(pod)
        assert cp._deleted_pod_stopped_before_its_containers_started(pod)
        assert cp._pod_has_exact_process_zero(pod)

    @pytest.mark.parametrize(
        ("why", "over"),
        [
            ("not deleted", {"metadata.deletionTimestamp": None}),
            ("not terminal", {"status.phase": "Running"}),
            (
                "PodGC marked it, not its kubelet",
                {
                    "status.conditions.3": {
                        "type": "DisruptionTarget",
                        "status": "True",
                        "reason": "DeletionByPodGC",
                    }
                },
            ),
            (
                "initialized: the workspace may have run",
                {"status.conditions.1": {"type": "Initialized", "status": "True"}},
            ),
            (
                "a created supervisor, not terminated",
                {"status.initContainerStatuses.1.containerID": "containerd://x"},
            ),
            (
                "a supervisor that restarted",
                {"status.initContainerStatuses.1.restartCount": 1},
            ),
            (
                "a supervisor with a last state",
                {
                    "status.initContainerStatuses.1.lastState": {
                        "terminated": {"exitCode": 1}
                    }
                },
            ),
            (
                "a running supervisor",
                {
                    "status.initContainerStatuses.1.state": {
                        "running": {"startedAt": "2026-10-10T15:32:18Z"}
                    }
                },
            ),
            ("a started workspace", {"status.containerStatuses.0.started": True}),
            (
                "a workspace with an ID",
                {"status.containerStatuses.0.containerID": "containerd://w"},
            ),
            ("a status missing", {"status.initContainerStatuses.1": _DROP}),
            ("not scheduled (the other proof's case)", {"spec.nodeName": None}),
        ],
    )
    def test_anything_less_than_proof_is_refused(self, why, over):
        from orchestrator.services import container_provisioner as cp

        pod = self._pod(self._raw(**over))
        assert not cp._deleted_pod_stopped_before_its_containers_started(pod), why

    def test_a_pod_without_init_containers_keeps_the_strict_workspace_proof(self):
        """No init container: nothing proves the workspace never ran but its
        own status, which is not enough for the tenant's container."""
        from orchestrator.services import container_provisioner as cp

        raw = self._raw()
        raw["spec"]["initContainers"] = []
        raw["status"]["initContainerStatuses"] = []
        pod = self._pod(raw)
        assert not cp._deleted_pod_stopped_before_its_containers_started(pod)

    def test_a_waiting_debug_container_is_refused(self):
        from orchestrator.services import container_provisioner as cp

        raw = self._raw()
        raw["spec"]["ephemeralContainers"] = [{"name": "debugger", "image": "x"}]
        raw["status"]["ephemeralContainerStatuses"] = [
            {
                "name": "debugger",
                "state": {"waiting": {"reason": "PodInitializing"}},
                "lastState": {},
                "ready": False,
                "restartCount": 0,
                "image": "x",
                "imageID": "",
            }
        ]
        pod = self._pod(raw)
        assert not cp._deleted_pod_stopped_before_its_containers_started(pod)
