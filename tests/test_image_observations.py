"""Run record WP2: what a start's pods report about their images.

``imageID`` shapes are the ones real runtimes report (Kubernetes/containerd and
the k3d and dev cluster probes of the run-record research), never the
``containerd://sha256:fixture-digest`` shape no runtime produces. Attestation
observations come from the pod read each attestation already makes; the
existing attestation suites cover the verdicts and stay unchanged.
"""

from __future__ import annotations

import ast
import pathlib
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

from kubernetes import client as k8s
import pytest

from orchestrator.services import orchestrator_identity
from orchestrator.services.generic_harness_runtime import (
    GenericRuntimeError,
    pinned_image,
)
from orchestrator.services.pod_image_observations import (
    LOCAL_REGISTRIES_ENV,
    local_registry_hosts,
    pod_image_observations,
)
from shared.image_identity import (
    REASON_EMPTY,
    REASON_NO_REGISTRY_DIGEST,
    REASON_UNRECOGNISED,
    ImageObservation,
    image_observation,
    normalise_image_id,
)
from tests import test_container_provisioner as container_tests

# Digests as the clusters reported them (dev agent, k3d agent and workspace).
DEV_AGENT = "sha256:6f1e713a8d8ed8c22191f9cd6105401a1c1aac2ce64376ee2ff45ff4b4184be3"
K3D_AGENT = "sha256:4e028fe0ac26462c25dbf84281c18b7e8b379028a704299b024025b8eb1cf57c"
K3D_WORKSPACE = (
    "sha256:b34459c547b96868d0e5a1f37c2b9d4e6a8f0c1d2e3f4a5b6c7d8e9f0a1b2c3d"
)
BUSYBOX = "sha256:8af5b527d6c2d1e0f4a3b2c1d0e9f8a7b6c5d4e3f2a1b0c9d8e7f6a5b4c89777"
SIDE_LOADED = "sha256:06384d4c1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f1a2b3c4d5e6f7a8b"

GHCR_AGENT = "ghcr.io/superhuman-remote-worker/srw-agent"
K3D_REGISTRY = "srw-registry:5000"


@pytest.fixture(autouse=True)
def _forget_orchestrator_identity():
    # The identity is process-wide: never leak one test's into another.
    orchestrator_identity.reset_orchestrator_identity()
    yield
    orchestrator_identity.reset_orchestrator_identity()


# ---------------------------------------------------------------------------
# normalise_image_id
# ---------------------------------------------------------------------------


def test_registry_digest_from_containerd_is_pullable_and_remote():
    raw = f"{GHCR_AGENT}@{DEV_AGENT}"
    identity = normalise_image_id(raw)
    assert identity.to_dict() == {
        "image_id": raw,
        "digest": DEV_AGENT,
        "repository": GHCR_AGENT,
        "pullable": True,
        "registry_scope": "remote",
        "reason": None,
    }


def test_dockershim_prefix_is_stripped_but_the_raw_value_kept():
    raw = f"docker-pullable://{GHCR_AGENT}@{DEV_AGENT}"
    identity = normalise_image_id(raw)
    assert identity.image_id == raw
    assert identity.digest == DEV_AGENT
    assert identity.repository == GHCR_AGENT
    assert identity.pullable is True
    assert identity.registry_scope == "remote"


@pytest.mark.parametrize("raw", [SIDE_LOADED, f"docker://{SIDE_LOADED}"])
def test_bare_image_id_reached_the_node_without_a_registry_digest(raw):
    identity = normalise_image_id(raw)
    assert identity.image_id == raw
    assert identity.digest == SIDE_LOADED
    assert identity.repository is None
    assert identity.pullable is False
    assert identity.registry_scope is None
    assert identity.reason == REASON_NO_REGISTRY_DIGEST


@pytest.mark.parametrize("raw", ["", "   ", None, 7])
def test_empty_image_id_has_no_digest(raw):
    identity = normalise_image_id(raw)
    assert identity.to_dict() == {
        "image_id": None,
        "digest": None,
        "repository": None,
        "pullable": False,
        "registry_scope": None,
        "reason": REASON_EMPTY,
    }


def test_k3d_registry_digest_is_local_with_and_without_the_chart_value():
    raw = f"{K3D_REGISTRY}/srw-agent@{K3D_AGENT}"
    for registries in ((), (K3D_REGISTRY,)):
        identity = normalise_image_id(raw, local_registries=registries)
        assert identity.digest == K3D_AGENT
        assert identity.repository == f"{K3D_REGISTRY}/srw-agent"
        assert identity.pullable is True
        assert identity.registry_scope == "local"


def test_a_named_private_registry_is_local_only_when_the_chart_names_it():
    raw = f"registry.lab.example:5000/srw-workspace@{K3D_WORKSPACE}"
    assert normalise_image_id(raw).registry_scope == "remote"
    assert (
        normalise_image_id(
            raw, local_registries=["Registry.Lab.Example:5000"]
        ).registry_scope
        == "local"
    )


@pytest.mark.parametrize(
    "host,scope",
    [
        ("localhost:5000", "local"),
        ("127.0.0.1:5000", "local"),
        ("10.43.0.12:5000", "local"),
        ("[::1]:5000", "local"),
        ("8.8.8.8:5000", "remote"),
        ("docker.io", "remote"),
        ("quay.io", "remote"),
    ],
)
def test_registry_scope_by_host(host, scope):
    identity = normalise_image_id(f"{host}/team/image@{BUSYBOX}")
    assert identity.registry_scope == scope


def test_repository_without_a_host_is_docker_hub():
    identity = normalise_image_id(f"busybox@{BUSYBOX}")
    assert identity.repository == "busybox"
    assert identity.registry_scope == "remote"


def test_a_tag_before_the_digest_is_dropped_from_the_repository():
    raw = f"{K3D_REGISTRY}/srw-agent:tilt-4e028fe0ac26462c@{K3D_AGENT}"
    identity = normalise_image_id(raw)
    assert identity.repository == f"{K3D_REGISTRY}/srw-agent"
    assert identity.digest == K3D_AGENT
    assert identity.pullable is True


@pytest.mark.parametrize(
    "raw",
    [
        f"{GHCR_AGENT}:sha-8b9c353",
        f"{GHCR_AGENT}@sha256:6f1e713a",
        f"{GHCR_AGENT}@{DEV_AGENT.upper()}",
    ],
)
def test_a_value_that_is_no_digest_reference_is_kept_unrecognised(raw):
    identity = normalise_image_id(raw)
    assert identity.image_id == raw
    assert identity.digest is None
    assert identity.pullable is False
    assert identity.reason == REASON_UNRECOGNISED


@pytest.mark.parametrize(
    "raw",
    [
        f"{GHCR_AGENT}@{DEV_AGENT}",
        f"docker-pullable://{GHCR_AGENT}@{DEV_AGENT}",
        f"{K3D_REGISTRY}/srw-agent:tilt-4e028fe0ac26462c@{K3D_AGENT}",
        SIDE_LOADED,
        f"docker://{SIDE_LOADED}",
        f"docker://{GHCR_AGENT}@{DEV_AGENT}",
        "",
        f"{GHCR_AGENT}:sha-8b9c353",
    ],
)
def test_pullable_follows_the_generic_harness_retry_rule(raw):
    """The rule's source: ``pinned_image`` re-launches exactly these."""
    try:
        pinned = pinned_image(raw, "example.invalid/mutable:tag")
    except GenericRuntimeError:
        pinned = None
    identity = normalise_image_id(raw)
    assert identity.pullable is (pinned is not None)
    if pinned is not None:
        assert pinned.endswith("@" + identity.digest)


def test_observation_entry_carries_who_and_what():
    entry = image_observation(
        role="agent",
        container="agent",
        requested_image=f"{GHCR_AGENT}:sha-8b9c353",
        image_id=f"{GHCR_AGENT}@{DEV_AGENT}",
        node_name="node4",
    )
    assert entry.to_dict() == {
        "role": "agent",
        "container": "agent",
        "requested_image": f"{GHCR_AGENT}:sha-8b9c353",
        "image_id": f"{GHCR_AGENT}@{DEV_AGENT}",
        "digest": DEV_AGENT,
        "repository": GHCR_AGENT,
        "pullable": True,
        "registry_scope": "remote",
        "reason": None,
        "source": "observed",
        "node_name": "node4",
    }


# ---------------------------------------------------------------------------
# pod_image_observations
# ---------------------------------------------------------------------------


def _status(name, image, image_id, *, ready=True):
    return k8s.V1ContainerStatus(
        name=name,
        image=image,
        image_id=image_id,
        ready=ready,
        restart_count=0,
    )


def _workspace_pod():
    """A workspace pod with the network gate and the cloud-folder sidecars,
    which are init containers."""
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name="ws-thread-aaaaaaaabbbb", uid="pod-uid"),
        spec=k8s.V1PodSpec(
            node_name="k3d-srw-agent-0",
            init_containers=[
                k8s.V1Container(name="canary-wait", image=f"busybox@{BUSYBOX}"),
                k8s.V1Container(
                    name="opener", image=f"{K3D_REGISTRY}/srw-fuse-opener@{K3D_AGENT}"
                ),
            ],
            containers=[
                k8s.V1Container(
                    name="workspace",
                    image=f"{K3D_REGISTRY}/srw-workspace:tilt-b34459c547b96868",
                )
            ],
        ),
        status=k8s.V1PodStatus(
            phase="Running",
            init_container_statuses=[
                _status(
                    "canary-wait",
                    "docker.io/library/busybox:1.36",
                    f"docker.io/library/busybox@{BUSYBOX}",
                    ready=False,
                ),
                _status(
                    "opener", SIDE_LOADED, f"{K3D_REGISTRY}/srw-fuse-opener@{K3D_AGENT}"
                ),
            ],
            container_statuses=[
                _status(
                    "workspace",
                    f"{K3D_REGISTRY}/srw-workspace:tilt-b34459c547b96868",
                    f"{K3D_REGISTRY}/srw-workspace@{K3D_WORKSPACE}",
                )
            ],
        ),
    )


def test_pod_observations_cover_init_and_regular_containers_in_order():
    observations = pod_image_observations(_workspace_pod(), role="workspace")
    assert [item.container for item in observations] == [
        "canary-wait",
        "opener",
        "workspace",
    ]
    canary, opener, workspace = observations
    assert canary.requested_image == f"busybox@{BUSYBOX}"
    assert canary.repository == "docker.io/library/busybox"
    assert canary.registry_scope == "remote"
    # ``status.image`` (a node-local id here) is never the source.
    assert opener.digest == K3D_AGENT
    assert opener.registry_scope == "local"
    assert workspace.requested_image == (
        f"{K3D_REGISTRY}/srw-workspace:tilt-b34459c547b96868"
    )
    assert workspace.digest == K3D_WORKSPACE
    assert {item.role for item in observations} == {"workspace"}
    assert {item.node_name for item in observations} == {"k3d-srw-agent-0"}
    assert {item.source for item in observations} == {"observed"}


def test_pod_observations_read_the_json_shape_too():
    pod = k8s.ApiClient().sanitize_for_serialization(_workspace_pod())
    assert "initContainerStatuses" in pod["status"]
    assert [
        item.to_dict() for item in pod_image_observations(pod, role="workspace")
    ] == [
        item.to_dict()
        for item in pod_image_observations(_workspace_pod(), role="workspace")
    ]


def test_a_container_not_started_yet_is_observed_without_a_digest():
    pod = _workspace_pod()
    pod.status.container_statuses[0].image_id = ""
    workspace = pod_image_observations(pod, role="workspace")[-1]
    assert workspace.digest is None
    assert workspace.reason == REASON_EMPTY


def test_pod_observations_never_raise_and_skip_what_they_cannot_read():
    assert pod_image_observations(None, role="agent") == ()
    assert pod_image_observations(MagicMock(), role="agent") == ()
    statuses = SimpleNamespace(
        status=SimpleNamespace(container_statuses=[MagicMock(image_id=MagicMock())])
    )
    (entry,) = pod_image_observations(statuses, role="agent")
    assert entry.digest is None and entry.container is None


def test_local_registries_come_from_the_chart_value(monkeypatch):
    monkeypatch.setenv(LOCAL_REGISTRIES_ENV, f" {K3D_REGISTRY}, registry.lab:5000 ,")
    assert local_registry_hosts() == {K3D_REGISTRY, "registry.lab:5000"}
    pod = _workspace_pod()
    pod.status.container_statuses[
        0
    ].image_id = f"registry.lab:5000/srw-workspace@{K3D_WORKSPACE}"
    assert pod_image_observations(pod, role="workspace")[-1].registry_scope == "local"


# ---------------------------------------------------------------------------
# Attestations return what their read saw
# ---------------------------------------------------------------------------


def _agent_pod(
    *, name="srw-agent-j-8775c532", purpose="job", labels=None, container_ready=True
):
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name=name,
            namespace="test-ns",
            uid="pod-a",
            labels={
                "srw/component": "agent",
                "srw/managed-by": "agent-provisioner",
                "srw/purpose": purpose,
                **(labels or {}),
            },
            finalizers=[],
        ),
        spec=k8s.V1PodSpec(
            node_name="node4",
            containers=[
                k8s.V1Container(name="agent", image=f"{GHCR_AGENT}:sha-8b9c353")
            ],
        ),
        status=k8s.V1PodStatus(
            phase="Running",
            pod_ip="10.42.0.17",
            container_statuses=[
                _status(
                    "agent",
                    f"{GHCR_AGENT}:sha-8b9c353",
                    f"{GHCR_AGENT}@{DEV_AGENT}",
                    ready=container_ready,
                )
            ],
        ),
    )


def _agent_provisioner(pod):
    from orchestrator.services.agent_provisioner import AgentProvisioner

    provisioner = AgentProvisioner()
    provisioner._k8s_available = True
    provisioner._namespace = "test-ns"
    provisioner._core_api = MagicMock()
    provisioner._core_api.read_namespaced_pod.return_value = pod
    return provisioner


@pytest.mark.asyncio
async def test_pinned_job_recipient_fills_observations_only_when_attested():
    provisioner = _agent_provisioner(_agent_pod())
    observations: list[ImageObservation] = [MagicMock()]
    assert await provisioner.attest_pinned_job_recipient(
        "srw-agent-j-8775c532",
        expected_pod_uid="pod-a",
        expected_pod_ip="10.42.0.17",
        observations=observations,
    )
    (agent,) = observations
    assert agent.role == "agent"
    assert agent.container == "agent"
    assert agent.digest == DEV_AGENT
    assert agent.node_name == "node4"
    assert agent.requested_image == f"{GHCR_AGENT}:sha-8b9c353"
    # One read: the observation needs no second Kubernetes call.
    assert provisioner._core_api.read_namespaced_pod.call_count == 1

    # A refused read leaves nothing, not the previous read's images.
    assert not await provisioner.attest_pinned_job_recipient(
        "srw-agent-j-8775c532",
        expected_pod_uid="pod-a",
        expected_pod_ip="10.42.0.99",
        observations=observations,
    )
    assert observations == []

    provisioner._core_api.read_namespaced_pod.return_value = _agent_pod(
        container_ready=False
    )
    assert not await provisioner.attest_pinned_job_recipient(
        "srw-agent-j-8775c532",
        expected_pod_uid="pod-a",
        expected_pod_ip="10.42.0.17",
        observations=observations,
    )
    assert observations == []


@pytest.mark.asyncio
async def test_pinned_job_recipient_without_a_list_keeps_its_contract():
    provisioner = _agent_provisioner(_agent_pod())
    assert (
        await provisioner.attest_pinned_job_recipient(
            "srw-agent-j-8775c532",
            expected_pod_uid="pod-a",
            expected_pod_ip="10.42.0.17",
        )
        is True
    )


@pytest.mark.asyncio
async def test_pinned_session_recipient_on_an_agent_pod_fills_observations():
    thread_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    generation = "22222222-2222-4222-8222-222222222222"
    pod = _agent_pod(
        purpose="session",
        labels={
            "srw.io/thread-id": thread_id,
            "srw.io/runtime-generation": generation,
        },
    )
    provisioner = _agent_provisioner(pod)
    observations: list[ImageObservation] = []
    assert await provisioner.attest_pinned_session_recipient(
        "srw-agent-j-8775c532",
        thread_id=thread_id,
        expected_runtime_generation=generation,
        expected_pod_uid="pod-a",
        expected_pod_ip="10.42.0.17",
        namespace="test-ns",
        observations=observations,
    )
    assert [(item.role, item.digest) for item in observations] == [
        ("session_agent", DEV_AGENT)
    ]


@pytest.mark.asyncio
async def test_dedicated_session_pod_fills_observations():
    from orchestrator.services.persistent_provisioner import PersistentProvisioner

    thread_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
    generation = "22222222-2222-4222-8222-222222222222"
    pod = _agent_pod(
        name="persistent-aaaaaaaaaaaa",
        labels={
            "srw/component": "persistent-agent",
            "srw/thread-id": thread_id,
            "srw.io/runtime-generation": generation,
        },
    )
    provisioner = PersistentProvisioner()
    provisioner._k8s_available = True
    provisioner._read_pod = AsyncMock(return_value=pod)
    observations: list[ImageObservation] = []
    assert await provisioner.attest_pinned_session_recipient(
        "persistent-aaaaaaaaaaaa",
        thread_id=thread_id,
        expected_runtime_generation=generation,
        expected_pod_uid="pod-a",
        expected_pod_ip="10.42.0.17",
        namespace="test-ns",
        observations=observations,
    )
    assert [(item.role, item.container) for item in observations] == [
        ("session_agent", "agent")
    ]
    pod.status.container_statuses[0].ready = False
    assert not await provisioner.attest_pinned_session_recipient(
        "persistent-aaaaaaaaaaaa",
        thread_id=thread_id,
        expected_runtime_generation=generation,
        expected_pod_uid="pod-a",
        expected_pod_ip="10.42.0.17",
        namespace="test-ns",
        observations=observations,
    )
    assert observations == []


@pytest.mark.asyncio
async def test_stateless_executor_attestation_returns_its_observations():
    from orchestrator.services import stateless_claimant_attestation as sca

    uid = "aaaaaaaa-1111-2222-3333-bbbbbbbbbbbb"
    pod = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="srw-agent-stateless-5bf48bf59d-4s968",
            uid=uid,
            labels={
                "srw/class": "agent-stateless",
                "app.kubernetes.io/name": "superhuman-remote-worker",
                "app.kubernetes.io/instance": "srw",
                "app.kubernetes.io/component": "agent-stateless",
            },
        ),
        spec=k8s.V1PodSpec(
            node_name="k3d-srw-server-0",
            init_containers=[
                k8s.V1Container(
                    name="wait-for-orchestrator", image=f"busybox@{BUSYBOX}"
                )
            ],
            containers=[
                k8s.V1Container(
                    name="agent",
                    image=f"{K3D_REGISTRY}/srw-agent:tilt-4e028fe0ac26462c",
                )
            ],
        ),
        status=k8s.V1PodStatus(
            phase="Running",
            init_container_statuses=[
                _status(
                    "wait-for-orchestrator",
                    "docker.io/library/busybox:1.36",
                    f"docker.io/library/busybox@{BUSYBOX}",
                    ready=False,
                )
            ],
            # A busy executor is not Ready; it is still attested.
            container_statuses=[
                _status(
                    "agent",
                    f"{K3D_REGISTRY}/srw-agent:tilt-4e028fe0ac26462c",
                    f"{K3D_REGISTRY}/srw-agent@{K3D_AGENT}",
                    ready=False,
                )
            ],
        ),
    )
    api = MagicMock()
    api.read_namespaced_pod.return_value = pod
    observations = await sca.attest_stateless_executor_pod(
        pod.metadata.name,
        uid,
        core_api=api,
        namespace="srw",
        expected_name="superhuman-remote-worker",
        expected_instance="srw",
    )
    assert [(item.role, item.container, item.digest) for item in observations] == [
        ("stateless_executor", "wait-for-orchestrator", BUSYBOX),
        ("stateless_executor", "agent", K3D_AGENT),
    ]
    assert observations[1].registry_scope == "local"
    assert api.read_namespaced_pod.call_count == 1

    attest = sca.build_claimant_attestor(
        core_api_factory=lambda: api,
        namespace_factory=lambda: "srw",
        identity_factory=lambda: ("superhuman-remote-worker", "srw"),
    )
    assert await attest(pod.metadata.name, uid) == observations


@pytest.mark.asyncio
async def test_workspace_attestation_carries_observations_outside_its_identity():
    from orchestrator.services.container_provisioner import (
        WorkspaceRuntimeAttestation,
    )

    helpers = container_tests.TestStrictStatelessWorkspaceCreation
    provisioner = helpers._provisioner()
    owner = helpers._owner()
    pvc_name = f"pvc-ws-thread-{helpers.THREAD_ID[:12]}"
    pod = helpers._pod(pvc_name=pvc_name)
    pod.spec.node_name = "k3d-srw-agent-0"
    pod.spec.containers[0].image = f"{K3D_REGISTRY}/srw-workspace:tilt-b34459c547b96868"
    pod.status.container_statuses[
        0
    ].image_id = f"{K3D_REGISTRY}/srw-workspace@{K3D_WORKSPACE}"
    pod.status.init_container_statuses = [
        SimpleNamespace(
            name="canary-wait",
            ready=False,
            image_id=f"docker.io/library/busybox@{BUSYBOX}",
        )
    ]
    provisioner._core_api.read_namespaced_pod.return_value = pod
    backing_uid = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"
    fingerprint = f"SHA256:{'A' * 43}"
    provisioner._trusted_pod_ssh_identity = AsyncMock(
        return_value=(
            f"k8s-pvc:{provisioner._namespace}:{backing_uid}",
            fingerprint,
            helpers.RUNTIME,
        )
    )

    attestation = await provisioner.attest_workspace_runtime(owner)

    assert [
        (item.role, item.container, item.digest)
        for item in attestation.image_observations
    ] == [
        ("workspace", "canary-wait", BUSYBOX),
        ("workspace", "workspace", K3D_WORKSPACE),
    ]
    assert attestation.image_observations[1].node_name == "k3d-srw-agent-0"
    assert provisioner._core_api.read_namespaced_pod.call_count == 1
    # The delivery-boundary recheck compares attestations by equality: images
    # are no part of the identity, and the value stays hashable.
    bare = WorkspaceRuntimeAttestation(
        backing_id=attestation.backing_id,
        workspace_generation=attestation.workspace_generation,
        runtime_incarnation=attestation.runtime_incarnation,
        ssh_host_key_fingerprint=attestation.ssh_host_key_fingerprint,
        host=attestation.host,
        pod_ip=attestation.pod_ip,
    )
    assert bare.image_observations == ()
    assert attestation == bare
    assert hash(attestation) == hash(bare)


@pytest.mark.asyncio
async def test_workspace_recheck_equality_ignores_a_changed_observation():
    """``pinned_k8s_job_workspace_authority_is_current`` keeps its meaning: an
    image read differently at the boundary neither makes nor breaks it."""
    from orchestrator.services.container_provisioner import (
        WorkspaceRuntimeAttestation,
    )
    from orchestrator.services.job_workspace_authority import (
        PinnedK8sJobWorkspaceAuthority,
        pinned_k8s_job_workspace_authority_is_current,
    )
    from orchestrator.services.workspace_lifecycle import WorkspaceOwner

    job_id = "22222222-2222-4222-8222-222222222222"
    owner = WorkspaceOwner.job(job_id)
    identity = dict(
        backing_id="k8s-pod:ns:77777777-8888-4999-8aaa-bbbbbbbbbbbb",
        workspace_generation="77777777-8888-4999-8aaa-bbbbbbbbbbbb",
        runtime_incarnation="66666666-7777-4888-8999-aaaaaaaaaaaa",
        ssh_host_key_fingerprint=f"SHA256:{'A' * 43}",
        host="10.42.0.8",
        pod_ip="10.42.0.8",
    )
    first = WorkspaceRuntimeAttestation(
        **identity,
        image_observations=pod_image_observations(_workspace_pod(), role="workspace"),
    )
    moved = WorkspaceRuntimeAttestation(**identity, image_observations=())
    other = WorkspaceRuntimeAttestation(**{**identity, "pod_ip": "10.42.0.9"})

    def dependencies(confirmed):
        provisioner = SimpleNamespace(
            attest_workspace_runtime=AsyncMock(return_value=confirmed)
        )
        store = SimpleNamespace(get_job=AsyncMock(return_value={"id": job_id}))
        return SimpleNamespace(
            store=store,
            workspace_provisioner=provisioner,
            workspace_runtime_unchanged_before_delivery=AsyncMock(return_value=True),
        )

    authority = PinnedK8sJobWorkspaceAuthority(owner=owner, attestation=first)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            "orchestrator.services.job_workspace_authority."
            "stateless_worker_workspace_owner",
            lambda _job: owner,
        )
        assert await pinned_k8s_job_workspace_authority_is_current(
            {"id": job_id}, authority, dependencies=dependencies(moved)
        )
        assert not await pinned_k8s_job_workspace_authority_is_current(
            {"id": job_id}, authority, dependencies=dependencies(other)
        )


# ---------------------------------------------------------------------------
# The orchestrator's own identity
# ---------------------------------------------------------------------------


ORCHESTRATOR_IMAGE = (
    "sha256:91b0031f2a3b4c5d6e7f8091a2b3c4d5e6f708192a3b4c5d6e7f8091a2b452db"
)


def _environment(**extra):
    return {
        "SRW_RELEASE_VERSION": "0.5.0",
        "SRW_SOURCE_REVISION": "810987fc5",
        "HOSTNAME": "srw-orchestrator-7d9c8b6f5-x2x9q",
        **extra,
    }


def _own_pod(image_id):
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name="srw-orchestrator-7d9c8b6f5-x2x9q"),
        spec=k8s.V1PodSpec(
            containers=[
                k8s.V1Container(name="orchestrator", image="srw-orchestrator:v0.5.0")
            ]
        ),
        status=k8s.V1PodStatus(
            container_statuses=[
                _status("orchestrator", "srw-orchestrator:v0.5.0", image_id)
            ]
        ),
    )


def test_identity_before_startup_is_stable_and_says_it_was_not_read(monkeypatch):
    monkeypatch.delenv("SRW_RELEASE_VERSION", raising=False)
    monkeypatch.delenv("SRW_SOURCE_REVISION", raising=False)
    first = orchestrator_identity.current_orchestrator_identity()
    assert first == {
        "release": "development",
        "revision": "unavailable",
        "image_id": None,
        "digest": None,
        "pullable": False,
        "registry_scope": None,
        "reason": orchestrator_identity.REASON_NOT_READ,
    }
    first["release"] = "changed by a caller"
    assert orchestrator_identity.current_orchestrator_identity()["release"] == (
        "development"
    )


@pytest.mark.asyncio
async def test_startup_reads_the_own_pod_once_and_keeps_it(tmp_path):
    namespace_file = tmp_path / "namespace"
    namespace_file.write_text("srw\n")
    api = MagicMock()
    api.read_namespaced_pod.return_value = _own_pod(
        f"ghcr.io/superhuman-remote-worker/srw-orchestrator@{ORCHESTRATOR_IMAGE}"
    )
    observed = await orchestrator_identity.observe_orchestrator_identity(
        environment=_environment(),
        core_api_factory=lambda: api,
        namespace_path=namespace_file,
    )
    assert observed == {
        "release": "0.5.0",
        "revision": "810987fc5",
        "image_id": (
            f"ghcr.io/superhuman-remote-worker/srw-orchestrator@{ORCHESTRATOR_IMAGE}"
        ),
        "digest": ORCHESTRATOR_IMAGE,
        "pullable": True,
        "registry_scope": "remote",
        "reason": None,
    }
    assert api.read_namespaced_pod.call_args.kwargs["name"] == (
        "srw-orchestrator-7d9c8b6f5-x2x9q"
    )
    assert api.read_namespaced_pod.call_args.kwargs["namespace"] == "srw"
    assert orchestrator_identity.current_orchestrator_identity() == observed
    assert api.read_namespaced_pod.call_count == 1


@pytest.mark.asyncio
async def test_startup_identity_on_k3d_names_the_local_registry(tmp_path):
    api = MagicMock()
    api.read_namespaced_pod.return_value = _own_pod(
        f"{K3D_REGISTRY}/srw-orchestrator@{K3D_AGENT}"
    )
    observed = await orchestrator_identity.observe_orchestrator_identity(
        environment=_environment(WORKSPACE_NAMESPACE="srw"),
        local_registries=[K3D_REGISTRY],
        core_api_factory=lambda: api,
        namespace_path=tmp_path / "absent",
    )
    assert observed["digest"] == K3D_AGENT
    assert observed["registry_scope"] == "local"
    assert api.read_namespaced_pod.call_args.kwargs["namespace"] == "srw"


class _ApiError(Exception):
    def __init__(self, status):
        super().__init__(f"api {status}")
        self.status = status


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "factory,environment,pod_or_error,reason",
    [
        ("none", _environment(), None, orchestrator_identity.REASON_NO_KUBERNETES),
        (
            "api",
            {k: v for k, v in _environment().items() if k != "HOSTNAME"},
            None,
            orchestrator_identity.REASON_NO_POD_NAME,
        ),
        (
            "api",
            _environment(),
            _ApiError(403),
            "reading its own pod failed (HTTP 403)",
        ),
        (
            "api",
            _environment(),
            TimeoutError(),
            "reading its own pod failed (TimeoutError)",
        ),
        (
            "api",
            _environment(),
            k8s.V1Pod(status=k8s.V1PodStatus(container_statuses=[])),
            orchestrator_identity.REASON_NO_CONTAINER,
        ),
        ("api", _environment(), _own_pod(""), REASON_EMPTY),
        ("api", _environment(), _own_pod(SIDE_LOADED), REASON_NO_REGISTRY_DIGEST),
        ("raises", _environment(), None, "reading its own pod failed (RuntimeError)"),
    ],
)
async def test_startup_identity_never_fails_and_says_why(
    tmp_path, factory, environment, pod_or_error, reason
):
    namespace_file = tmp_path / "namespace"
    namespace_file.write_text("srw")
    api = MagicMock()
    if isinstance(pod_or_error, Exception):
        api.read_namespaced_pod.side_effect = pod_or_error
    else:
        api.read_namespaced_pod.return_value = pod_or_error

    def broken():
        raise RuntimeError("client construction failed")

    core_api_factory = {"none": lambda: None, "api": lambda: api, "raises": broken}[
        factory
    ]
    observed = await orchestrator_identity.observe_orchestrator_identity(
        environment=environment,
        core_api_factory=core_api_factory,
        namespace_path=namespace_file,
    )
    assert observed["reason"] == reason
    assert observed["release"] == "0.5.0"
    assert observed["pullable"] is False
    assert orchestrator_identity.current_orchestrator_identity() == observed


@pytest.mark.asyncio
async def test_without_kubernetes_the_default_client_says_so(monkeypatch, tmp_path):
    monkeypatch.delenv("KUBERNETES_SERVICE_HOST", raising=False)
    observed = await orchestrator_identity.observe_orchestrator_identity(
        environment=_environment(), namespace_path=tmp_path / "absent"
    )
    assert observed["image_id"] is None
    assert observed["reason"] == orchestrator_identity.REASON_NO_KUBERNETES


def test_startup_reads_the_identity_before_anything_can_capture_a_snapshot():
    lifecycle = (
        pathlib.Path(__file__).resolve().parents[1]
        / "src/orchestrator/application/lifecycle.py"
    )
    start = next(
        node
        for node in ast.parse(lifecycle.read_text()).body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "start_application"
    )
    source = ast.unparse(start)
    assert source.index(
        "await orchestrator_identity.observe_orchestrator_identity("
    ) < source.index("await open_stores(resources)")
