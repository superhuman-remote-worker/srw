"""The workspace start-up gate: nothing of a workspace runs before its
network policy is seen in force.

Every container workspace Pod (job, session, IDE) starts with ``canary-wait``
as its first init container while ``WORKSPACE_STARTUP_GATE`` is set: before
the cloud-mount sidecars and before the workspace. A Pod that fails the check
is classified from its own status (the shape measured on k3s v1.31, in
``fixtures/workspace_startup_gate_measured_pods.json``), recorded as start-up
attention for jobs and sessions, raised as a typed error on the legacy wait,
and proven process zero so its cleanup needs no SSH.
"""

from __future__ import annotations

import copy
import json
import logging
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from kubernetes.client import ApiClient
from kubernetes.client.exceptions import ApiException

from orchestrator.database.container_startup_stage import (
    BoundPodObserved,
    ReadyObservedAt,
    ScheduledAt,
    StartupAttention,
)
from orchestrator.services.container_provisioner import (
    ContainerProvisioner,
    _deleted_pod_stopped_before_its_containers_started,
    _plan_network_gate,
    _pod_has_exact_process_zero,
    _pod_stopped_by_its_network_gate,
)
from orchestrator.services.sandbox_workspace_settings import SandboxPodProfile
from orchestrator.services.workspace_lifecycle import (
    WorkspaceNetworkUnavailable,
    WorkspaceOwner,
)
from orchestrator.services.workspace_startup_gate import (
    InvalidWorkspaceStartupGate,
    NetworkGateFailure,
    WorkspaceNetworkGateError,
    WorkspaceStartupGate,
    WorkspaceStartupGateUnavailable,
    canary_wait_container,
    network_gate_failure,
    network_gate_passed_at,
    parse_startup_gate,
)
from tests.test_container_provisioner import (
    TestStrictStatelessWorkspaceCreation as Fixture,
    _pod_from_manifest,
)
from tests.test_container_startup_provider import (
    JobFixture,
    JobStageDB,
    StageDB,
    observe,
    pod as stage_pod,
    provider,
    recent_schedule,
)
from tests.test_in_pod_mount import OPENER, PLAN, RCLONE

SHIM = "ghcr.io/superhuman-remote-worker/srw-driver-shim@sha256:" + "a" * 64
GATE = {
    "image": SHIM,
    "service": "srw-workspace-gate",
    "allow_port": 8090,
    "deny_port": 8091,
    "timeout_seconds": 60,
}
PROBE_IP = "10.43.7.9"
ENTRY = {
    "image": SHIM,
    "image_pull_policy": "IfNotPresent",
    "allow": "10.43.7.9:8090",
    "deny": "10.43.7.9:8091",
    "consecutive": 3,
    "timeout_seconds": 60,
}
# The container the start-up gate design specifies, field for field.
CANARY_WAIT = {
    "name": "canary-wait",
    "image": SHIM,
    "imagePullPolicy": "IfNotPresent",
    "command": ["/srw-driver-shim"],
    "args": [
        "canary-wait",
        "--allow",
        "10.43.7.9:8090",
        "--deny",
        "10.43.7.9:8091",
        "--consecutive",
        "3",
        "--timeout",
        "60s",
    ],
    "resources": {
        "requests": {"cpu": "10m", "memory": "16Mi", "ephemeral-storage": "16Mi"},
        "limits": {"cpu": "100m", "memory": "32Mi"},
    },
    "securityContext": {
        "allowPrivilegeEscalation": False,
        "privileged": False,
        "capabilities": {"drop": ["ALL"]},
        "readOnlyRootFilesystem": True,
        "runAsNonRoot": True,
        "runAsUser": 65532,
        "runAsGroup": 65532,
        "seccompProfile": {"type": "RuntimeDefault"},
    },
    "terminationMessagePolicy": "FallbackToLogsOnError",
}
JOB_ID = "77777777-8888-4999-8aaa-bbbbbbbbbbbb"
RESERVATION = "33333333-3333-4333-8333-333333333333"

MEASURED = json.loads(
    (
        Path(__file__).parent / "fixtures/workspace_startup_gate_measured_pods.json"
    ).read_text()
)


def measured(name: str, *, deleting: bool = False, **status_changes):
    """A measured Pod as the Kubernetes client returns it."""
    document = copy.deepcopy(MEASURED[name])
    if deleting:
        document["metadata"]["deletionTimestamp"] = "2026-12-03T09:43:08Z"
        document["metadata"]["deletionGracePeriodSeconds"] = 0
    document["status"].update(status_changes)
    return ApiClient().deserialize(SimpleNamespace(data=json.dumps(document)), "V1Pod")


def _gate_terminated(document_pod, **changes):
    status = document_pod.status.init_container_statuses[0]
    for key, value in changes.items():
        setattr(status.state.terminated, key, value)
    return document_pod


def gated(monkeypatch, value=None, db=None) -> ContainerProvisioner:
    monkeypatch.setenv(
        "WORKSPACE_STARTUP_GATE", json.dumps(GATE) if value is None else value
    )
    p = Fixture._provisioner(db)
    p._core_api.read_namespaced_service.return_value = SimpleNamespace(
        spec=SimpleNamespace(cluster_ip=PROBE_IP)
    )
    return p


def build(p: ContainerProvisioner, **kwargs) -> dict:
    owner = kwargs.pop("owner", WorkspaceOwner.job(JOB_ID))
    return p._build_pod_manifest(
        pod_name=owner.pod_name,
        owner=owner,
        image=p._workspace_image,
        cpu="500m",
        memory="1Gi",
        cpu_limit="2000m",
        memory_limit="4Gi",
        network_tier="internet-only",
        creation_reservation_id=RESERVATION,
        **kwargs,
    )


class _Built(Exception):
    """Stops a creation at its manifest, which the test then reads."""


def capture_manifest(p: ContainerProvisioner) -> dict:
    seen: dict = {}

    def build_pod_manifest(**kwargs):
        seen.update(kwargs)
        raise _Built

    p._build_pod_manifest = build_pod_manifest
    return seen


def keep_manifest(p: ContainerProvisioner) -> list[dict]:
    """The manifest a creation really builds; the creation stops there."""
    built: list[dict] = []
    build_pod_manifest = p._build_pod_manifest

    def keep(**kwargs):
        built.append(build_pod_manifest(**kwargs))
        raise _Built

    p._build_pod_manifest = keep
    return built


# --------------------------------------------------------------------------- #
# Settings
# --------------------------------------------------------------------------- #


def test_the_chart_value_is_the_gate():
    gate = parse_startup_gate(json.dumps(GATE))
    assert gate == WorkspaceStartupGate(
        image=SHIM,
        service="srw-workspace-gate",
        allow_port=8090,
        deny_port=8091,
        timeout_seconds=60,
    )
    assert gate.plan_entry(PROBE_IP) == ENTRY


@pytest.mark.parametrize("raw", [None, "", "   "])
def test_an_unset_or_empty_value_is_the_gate_off(raw):
    assert parse_startup_gate(raw) is None


@pytest.mark.parametrize(
    "raw",
    [
        "{not json",
        "[]",
        json.dumps({key: value for key, value in GATE.items() if key != "service"}),
        json.dumps({**GATE, "extra": 1}),
        json.dumps({**GATE, "image": " "}),
        json.dumps({**GATE, "allow_port": "8090"}),
        json.dumps({**GATE, "allow_port": True}),
        json.dumps({**GATE, "deny_port": 70000}),
        json.dumps({**GATE, "deny_port": 8090}),
        json.dumps({**GATE, "timeout_seconds": 5}),
        json.dumps({**GATE, "timeout_seconds": 111}),
    ],
    ids=[
        "not-json",
        "not-object",
        "missing-key",
        "extra-key",
        "blank-image",
        "text-port",
        "bool-port",
        "port-range",
        "same-ports",
        "timeout-short",
        "timeout-long",
    ],
)
def test_a_value_the_chart_never_renders_is_refused(raw):
    with pytest.raises(InvalidWorkspaceStartupGate):
        parse_startup_gate(raw)


@pytest.mark.parametrize(
    ("image", "policy"),
    [
        (SHIM, "IfNotPresent"),
        ("ghcr.io/superhuman-remote-worker/srw-driver-shim:latest", "Always"),
        ("ghcr.io/superhuman-remote-worker/srw-driver-shim", "Always"),
        ("localhost:5000/srw-driver-shim", "Always"),
        ("ghcr.io/superhuman-remote-worker/srw-driver-shim:0.4.1", "IfNotPresent"),
        ("localhost:5000/srw-driver-shim:tilt-0123abcd", "IfNotPresent"),
    ],
)
def test_the_pull_policy_is_what_kubernetes_gives_the_reference(image, policy):
    gate = WorkspaceStartupGate(image, "srw-workspace-gate", 8090, 8091, 60)
    assert gate.image_pull_policy == policy
    assert gate.plan_entry(PROBE_IP)["image_pull_policy"] == policy


def test_an_ipv6_probe_address_is_bracketed():
    gate = WorkspaceStartupGate(SHIM, "srw-workspace-gate", 8090, 8091, 60)
    entry = gate.plan_entry("fd00:10:43::9")
    assert (entry["allow"], entry["deny"]) == (
        "[fd00:10:43::9]:8090",
        "[fd00:10:43::9]:8091",
    )


# --------------------------------------------------------------------------- #
# The init container
# --------------------------------------------------------------------------- #


def test_the_init_container_is_exactly_the_check_and_first(monkeypatch):
    p = gated(monkeypatch)
    manifest = build(p, network_gate=ENTRY)
    assert manifest["spec"]["initContainers"] == [CANARY_WAIT]
    # No mounts and no environment: it reads nothing of the workspace.
    assert "volumeMounts" not in manifest["spec"]["initContainers"][0]
    assert "env" not in manifest["spec"]["initContainers"][0]


def test_with_a_cloud_plan_the_check_runs_before_the_mount_sidecars(monkeypatch):
    monkeypatch.setenv("CONNECTOR_IN_POD_OPENER_IMAGE", OPENER)
    monkeypatch.setenv("CONNECTOR_IN_POD_RCLONE_IMAGE", RCLONE)
    p = gated(monkeypatch)
    profile = p._profile_for_cloud_plan(
        SandboxPodProfile(
            image=p._workspace_image,
            cpu="500m",
            memory="1Gi",
            cpu_limit="2000m",
            memory_limit="4Gi",
            pull_policy=None,
            storage=None,
            fuse_enabled=True,
            fuse_privileged=True,
            templated=False,
        ),
        PLAN,
    )
    manifest = build(
        p,
        owner=WorkspaceOwner.session(Fixture.THREAD_ID),
        profile=profile,
        cloud_plan=PLAN,
        network_gate=ENTRY,
    )
    assert [item["name"] for item in manifest["spec"]["initContainers"]] == [
        "canary-wait",
        "srw-fuse-opener",
        "srw-cloud-mount",
    ]
    assert manifest["spec"]["initContainers"][0] == CANARY_WAIT


def test_the_network_gate_does_not_cap_the_workspace_pods_disk():
    # A Pod's disk limit is the larger of its containers' sum and its largest
    # init container's limit. The workspace sets none, so a limit here would
    # be the whole Pod's: the kubelet evicted Pods past 32Mi of /tmp.
    resources = canary_wait_container(ENTRY)["resources"]
    assert "ephemeral-storage" not in resources["limits"]
    assert resources == {
        "requests": {"cpu": "10m", "memory": "16Mi", "ephemeral-storage": "16Mi"},
        "limits": {"cpu": "100m", "memory": "32Mi"},
    }


def test_the_gate_off_gives_exactly_todays_manifest(monkeypatch):
    monkeypatch.delenv("WORKSPACE_STARTUP_GATE", raising=False)
    p = Fixture._provisioner()
    manifest = build(p)
    assert "initContainers" not in manifest["spec"]
    assert build(p, network_gate=None) == manifest


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, ""], ids=["absent", "empty"])
async def test_the_gate_off_adds_nothing_to_a_plan_and_reads_no_service(
    monkeypatch, value
):
    if value is None:
        monkeypatch.delenv("WORKSPACE_STARTUP_GATE", raising=False)
    else:
        monkeypatch.setenv("WORKSPACE_STARTUP_GATE", value)
    p = Fixture._provisioner()
    owner = WorkspaceOwner.job(JOB_ID)
    profile = await p._sandbox_profile(
        owner,
        cpu="500m",
        memory="1Gi",
        cpu_limit="2000m",
        memory_limit="4Gi",
        image=None,
    )
    plan = await p._workspace_creation_plan(
        owner, profile=profile, stateless_creation_generation=None
    )
    ide = await p._ide_creation_plan(
        JOB_ID, cpu="250m", memory="512Mi", cpu_limit="1000m", memory_limit="2Gi"
    )
    for recorded in (plan, ide):
        assert set(recorded["runtime_policy"]) == {
            "ssh_secret_name",
            "fuse_enabled",
            "fuse_privileged",
        }
        assert _plan_network_gate(recorded) is None
    p._core_api.read_namespaced_service.assert_not_called()


# --------------------------------------------------------------------------- #
# Plans: the digest covers the gate, and a recorded plan replays as recorded
# --------------------------------------------------------------------------- #


async def _job_plan(p):
    owner = WorkspaceOwner.job(JOB_ID)
    profile = await p._sandbox_profile(
        owner,
        cpu="500m",
        memory="1Gi",
        cpu_limit="2000m",
        memory_limit="4Gi",
        image=None,
    )
    return (
        owner,
        profile,
        await p._workspace_creation_plan(
            owner, profile=profile, stateless_creation_generation=None
        ),
    )


@pytest.mark.asyncio
async def test_the_plan_digest_covers_the_gate(monkeypatch):
    p = gated(monkeypatch)
    _, _, plan = await _job_plan(p)
    assert plan["runtime_policy"]["network_gate"] == ENTRY
    p._core_api.read_namespaced_service.assert_called_once()
    assert p._core_api.read_namespaced_service.call_args.kwargs["name"] == (
        "srw-workspace-gate"
    )

    monkeypatch.delenv("WORKSPACE_STARTUP_GATE")
    _, _, ungated = await _job_plan(Fixture._provisioner())
    assert ungated["digest"] != plan["digest"]

    moved = gated(monkeypatch)
    moved._core_api.read_namespaced_service.return_value = SimpleNamespace(
        spec=SimpleNamespace(cluster_ip="10.43.7.10")
    )
    _, _, elsewhere = await _job_plan(moved)
    assert elsewhere["digest"] not in {plan["digest"], ungated["digest"]}


@pytest.mark.asyncio
async def test_the_probe_address_is_read_once_and_kept(monkeypatch):
    p = gated(monkeypatch)
    await _job_plan(p)
    await _job_plan(p)
    p._core_api.read_namespaced_service.assert_called_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("recorded_gate", [True, False], ids=["gated", "pre-gate"])
async def test_a_job_pod_is_built_from_its_recorded_plan(monkeypatch, recorded_gate):
    # The gate is on now; a plan recorded before it was builds no check.
    p = gated(monkeypatch)
    owner, profile, plan = await _job_plan(p)
    if not recorded_gate:
        del plan["runtime_policy"]["network_gate"]
    p._db.get_job = AsyncMock(return_value={"context": {}})
    p._start_workspace_creation_reservation = AsyncMock(return_value=True)
    p._workspace_creation_reservation_is_current = AsyncMock(return_value=True)
    seen = capture_manifest(p)
    with pytest.raises(_Built):
        await p._prepare_workspace_reserved(
            owner,
            _creation_reservation={
                "id": RESERVATION,
                "claim_token": 1,
                "operation_kind": "create",
                "desired_manifest_digest": plan["digest"],
            },
            _creation_plan=plan,
            _creation_profile=profile,
        )
    assert seen["network_gate"] == (ENTRY if recorded_gate else None)


@pytest.mark.asyncio
async def test_the_ide_plan_and_pod_carry_the_check(monkeypatch):
    p = gated(monkeypatch)
    plan = await p._ide_creation_plan(
        JOB_ID, cpu="250m", memory="512Mi", cpu_limit="1000m", memory_limit="2Gi"
    )
    assert plan["runtime_policy"]["network_gate"] == ENTRY
    p._start_workspace_creation_reservation = AsyncMock(return_value=True)
    p._workspace_creation_reservation_is_current = AsyncMock(return_value=True)
    seen = capture_manifest(p)
    with pytest.raises(_Built):
        await p._create_ide_pod_reserved(
            JOB_ID,
            _creation_reservation={
                "id": RESERVATION,
                "claim_token": 1,
                "desired_manifest_digest": plan["digest"],
            },
            _creation_plan=plan,
        )
    assert seen["network_gate"] == ENTRY
    assert seen["pod_name"] == f"ide-{JOB_ID[:12]}"


@pytest.mark.asyncio
async def test_the_legacy_ide_pod_carries_the_check(monkeypatch):
    p = gated(monkeypatch)
    seen = capture_manifest(p)
    with pytest.raises(_Built):
        await p._create_ide_pod_legacy(p, JOB_ID)
    assert seen["network_gate"] == ENTRY


async def _job_pod(p):
    owner, profile, plan = await _job_plan(p)
    p._db.get_job = AsyncMock(return_value={"context": {}})
    p._start_workspace_creation_reservation = AsyncMock(return_value=True)
    p._workspace_creation_reservation_is_current = AsyncMock(return_value=True)
    await p._prepare_workspace_reserved(
        owner,
        _creation_reservation={
            "id": RESERVATION,
            "claim_token": 1,
            "operation_kind": "create",
            "desired_manifest_digest": plan["digest"],
        },
        _creation_plan=plan,
        _creation_profile=profile,
    )


async def _session_pod(p):
    await p.create_workspace(
        Fixture._owner(),
        stateless_creation_generation=Fixture.GENERATION,
        allow_stateless_create=True,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("creation", ["job", "session", "session-with-cloud-mounts"])
async def test_no_container_of_a_workspace_pod_plan_limits_ephemeral_storage(
    monkeypatch, creation
):
    # Its own disk use is all a workspace Pod has outside a volume (/tmp,
    # installs, a home without a volume): any one container's limit on it
    # would be the whole Pod's, and the kubelet evicts the Pod past it.
    if creation == "session-with-cloud-mounts":
        monkeypatch.setenv("CONNECTOR_IN_POD_OPENER_IMAGE", OPENER)
        monkeypatch.setenv("CONNECTOR_IN_POD_RCLONE_IMAGE", RCLONE)
    p = gated(monkeypatch)
    if creation == "session-with-cloud-mounts":
        p._cloud_mount_planner = AsyncMock(return_value=PLAN)
    built = keep_manifest(p)
    with pytest.raises(_Built):
        await (_job_pod(p) if creation == "job" else _session_pod(p))
    [manifest] = built
    containers = manifest["spec"]["containers"] + manifest["spec"]["initContainers"]
    assert [item["name"] for item in manifest["spec"]["initContainers"]] == [
        "canary-wait",
        *(
            ["srw-fuse-opener", "srw-cloud-mount"]
            if creation == "session-with-cloud-mounts"
            else []
        ),
    ]
    assert {
        item["name"]: item["resources"].get("limits", {}).get("ephemeral-storage")
        for item in containers
    } == {item["name"]: None for item in containers}


def test_the_pinned_fingerprint_covers_the_gate_only_when_on(monkeypatch):
    p = gated(monkeypatch)
    owner = WorkspaceOwner.session(Fixture.THREAD_ID)
    inputs = dict(
        owner=owner,
        pod_name=owner.pod_name,
        pvc_name=None,
        seed_configmap_name=None,
        service_name=None,
        network_tier="internet-only",
        workspace_image=p._workspace_image,
        cpu="500m",
        memory="1Gi",
        cpu_limit="2000m",
        memory_limit="4Gi",
        seed_files={},
        seed_extensions={},
        seed_needs_state=False,
    )
    before = p._pinned_workspace_provision_fingerprint(**inputs)
    assert p._pinned_workspace_provision_fingerprint(**inputs, network_gate=None) == (
        before
    )
    assert (
        p._pinned_workspace_provision_fingerprint(**inputs, network_gate=ENTRY)
        != before
    )


@pytest.mark.parametrize(
    "network_gate", [ENTRY, None], ids=["with-the-check", "from-before-the-check"]
)
def test_a_pod_attests_with_or_without_the_check(monkeypatch, network_gate):
    # No identity check compares a Pod's init containers with today's gate:
    # a Pod created before the gate was switched on keeps attesting.
    p = gated(monkeypatch)
    owner = WorkspaceOwner.job(JOB_ID)
    pod = _pod_from_manifest(
        build(p, owner=owner, network_gate=network_gate), uid=Fixture.RUNTIME
    )
    assert (
        p._require_workspace_pod_connection_identity(
            pod,
            owner=owner,
            expected_runtime_incarnation=Fixture.RUNTIME,
            expected_creation_generation=None,
            expected_network_tier="internet-only",
            expected_pvc_name=None,
            expected_seed_configmap=None,
        )
        == Fixture.RUNTIME
    )


# --------------------------------------------------------------------------- #
# Fail closed
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
async def test_a_malformed_value_creates_no_workspace(monkeypatch, caplog):
    with caplog.at_level(logging.ERROR):
        p = gated(monkeypatch, value="{not json")
    assert "WORKSPACE_STARTUP_GATE" in caplog.text
    owner = WorkspaceOwner.job(JOB_ID)
    profile = await p._sandbox_profile(
        owner,
        cpu="500m",
        memory="1Gi",
        cpu_limit="2000m",
        memory_limit="4Gi",
        image=None,
    )
    with pytest.raises(WorkspaceStartupGateUnavailable) as raised:
        await p._workspace_creation_plan(
            owner, profile=profile, stateless_creation_generation=None
        )
    # The provisioners' callers already treat this as "create nothing, retry".
    assert isinstance(raised.value, WorkspaceNetworkUnavailable)
    with pytest.raises(WorkspaceStartupGateUnavailable):
        await p._ide_creation_plan(
            JOB_ID, cpu="250m", memory="512Mi", cpu_limit="1000m", memory_limit="2Gi"
        )
    with pytest.raises(WorkspaceStartupGateUnavailable):
        await p._create_ide_pod_legacy(p, JOB_ID)
    p._core_api.create_namespaced_pod.assert_not_called()


@pytest.mark.asyncio
async def test_a_session_create_with_a_malformed_value_reserves_nothing(monkeypatch):
    p = gated(monkeypatch, value=json.dumps({**GATE, "deny_port": 8090}))
    with pytest.raises(WorkspaceStartupGateUnavailable):
        await p.create_workspace(Fixture._owner())
    assert p._db._creation_reservation is None
    p._core_api.create_namespaced_pod.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "service",
    [
        ApiException(status=403),
        ApiException(status=404),
        SimpleNamespace(spec=SimpleNamespace(cluster_ip="None")),
        SimpleNamespace(spec=SimpleNamespace(cluster_ip=None)),
    ],
    ids=["forbidden", "missing", "headless", "no-address"],
)
async def test_an_unreadable_probe_service_creates_no_workspace(monkeypatch, service):
    p = gated(monkeypatch)
    if isinstance(service, Exception):
        p._core_api.read_namespaced_service.side_effect = service
    else:
        p._core_api.read_namespaced_service.return_value = service
    with pytest.raises(WorkspaceStartupGateUnavailable):
        await p._network_gate_entry()
    with pytest.raises(WorkspaceStartupGateUnavailable):
        await p.create_workspace(Fixture._owner())
    assert p._db._creation_reservation is None
    p._core_api.create_namespaced_pod.assert_not_called()


# --------------------------------------------------------------------------- #
# The classifier, on the measured statuses
# --------------------------------------------------------------------------- #


def test_the_measured_policy_failure_is_network_policy_unenforced():
    failure = network_gate_failure(measured("exit-1"))
    assert failure == NetworkGateFailure(
        exit_code=1,
        reason_code="network_policy_unenforced",
        message="srw-driver-shim: canary-wait: measured verdict, exit 1",
    )
    assert "did not enforce its network policy" in failure.text


def test_the_measured_probe_failure_is_network_gate_unreachable():
    failure = network_gate_failure(measured("exit-3"))
    assert (failure.exit_code, failure.reason_code) == (3, "network_gate_unreachable")
    assert "srw-workspace-gate" in failure.text


def test_a_later_init_container_does_not_change_the_verdict():
    assert network_gate_failure(measured("two-inits")).reason_code == (
        "network_policy_unenforced"
    )


def test_a_usage_error_is_an_invalid_configuration():
    pod = _gate_terminated(measured("exit-1"), exit_code=2)
    assert network_gate_failure(pod).reason_code == "invalid_configuration"


def test_the_last_line_alone_is_kept():
    pod = _gate_terminated(
        measured("exit-1"),
        message="round 1: 10.43.7.9:8091 reachable\nround 2: …\nthe deny is not enforced\n",
    )
    assert network_gate_failure(pod).message == "the deny is not enforced"


@pytest.mark.parametrize(
    "change",
    [
        lambda pod: _gate_terminated(pod, exit_code=0, reason="Completed"),
        lambda pod: _gate_terminated(pod, exit_code=137, reason="OOMKilled"),
        lambda pod: _gate_terminated(pod, exit_code=1, reason="OOMKilled"),
        lambda pod: _gate_terminated(pod, exit_code=70),
        lambda pod: setattr(pod.status, "reason", "Evicted") or pod,
        lambda pod: setattr(pod.status, "phase", "Pending") or pod,
        lambda pod: setattr(pod.spec, "restart_policy", "OnFailure") or pod,
        lambda pod: setattr(pod.spec.init_containers[0], "name", "other") or pod,
        lambda pod: setattr(pod.status.init_container_statuses[0], "restart_count", 1)
        or pod,
    ],
    ids=[
        "passed",
        "oom-killed",
        "oom-reason",
        "unknown-exit",
        "evicted",
        "still-pending",
        "restartable",
        "not-the-gate",
        "restarted",
    ],
)
def test_anything_else_keeps_the_deadline_path(change):
    assert network_gate_failure(change(measured("exit-1"))) is None


def test_a_running_check_is_no_verdict():
    pod = measured("exit-1")
    pod.status.phase = "Pending"
    gate = pod.status.init_container_statuses[0]
    gate.state.terminated = None
    gate.state.running = SimpleNamespace(started_at=None)
    assert network_gate_failure(pod) is None
    assert network_gate_passed_at(pod) is None


def test_a_passed_check_is_dated_by_its_finish():
    pod = _gate_terminated(measured("exit-1"), exit_code=0, reason="Completed")
    finished = pod.status.init_container_statuses[0].state.terminated.finished_at
    assert network_gate_passed_at(pod) == finished
    assert network_gate_passed_at(measured("exit-1")) is None


# --------------------------------------------------------------------------- #
# Process zero, on the measured statuses
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("name", ["exit-1", "exit-3", "two-inits"])
@pytest.mark.parametrize("deleting", [False, True], ids=["failed", "deleted"])
def test_a_pod_that_failed_its_check_is_exact_process_zero(name, deleting):
    # Before its deletion too: its cleanup may delete it without SSH only
    # once it is proven, and the finalizer is released on the same status.
    pod = measured(name, deleting=deleting)
    assert _pod_has_exact_process_zero(pod)
    assert _pod_stopped_by_its_network_gate(pod)


@pytest.mark.parametrize("name", ["exit-1", "exit-3"])
def test_the_deleted_pod_proof_alone_would_hold_the_finalizer(name):
    # Without a later init container no init container stays uncreated, so
    # the proof for a Pod stopped mid-start never accepts the measured shape.
    pod = measured(name, deleting=True)
    assert not _deleted_pod_stopped_before_its_containers_started(pod)
    assert _pod_has_exact_process_zero(pod)


def test_the_cloud_mount_sidecars_after_a_failed_check_never_start():
    # Not measured: the kubelet starts init containers in order and none after
    # a failed one, sidecars (restartPolicy Always) included.
    document = copy.deepcopy(MEASURED["exit-1"])
    for name in ("srw-fuse-opener", "srw-cloud-mount"):
        document["spec"]["initContainers"].append(
            {"name": name, "image": "busybox:1.36", "restartPolicy": "Always"}
        )
        document["status"]["initContainerStatuses"].append(
            {
                "image": "busybox:1.36",
                "imageID": "",
                "lastState": {},
                "name": name,
                "ready": False,
                "restartCount": 0,
                "started": False,
                "state": {"waiting": {"reason": "PodInitializing"}},
            }
        )
    for deleting in (False, True):
        if deleting:
            document["metadata"]["deletionTimestamp"] = "2026-12-03T09:43:08Z"
        pod = ApiClient().deserialize(
            SimpleNamespace(data=json.dumps(document)), "V1Pod"
        )
        assert _pod_has_exact_process_zero(pod)
        assert network_gate_failure(pod).reason_code == "network_policy_unenforced"


@pytest.mark.parametrize(
    "change",
    [
        # Without the gate's name this is today's shape: a terminated init
        # container and no uncreated one prove nothing.
        lambda pod: setattr(pod.spec.init_containers[0], "name", "other-init")
        or setattr(pod.status.init_container_statuses[0], "name", "other-init")
        or pod,
        lambda pod: _gate_terminated(pod, exit_code=0, reason="Completed"),
        lambda pod: setattr(pod.spec, "restart_policy", "OnFailure") or pod,
        lambda pod: setattr(
            pod.status.container_statuses[0], "container_id", "containerd://started"
        )
        or pod,
        lambda pod: pod.status.conditions.append(
            SimpleNamespace(
                type="DisruptionTarget", status="True", reason="DeletionByPodGC"
            )
        )
        or pod,
    ],
    ids=["not-the-gate", "passed", "restartable", "workspace-created", "podgc"],
)
def test_process_zero_needs_the_whole_measured_shape(change):
    for deleting in (False, True):
        pod = change(measured("exit-1", deleting=deleting))
        assert not _pod_has_exact_process_zero(pod)


# --------------------------------------------------------------------------- #
# The tracked start-up stage records it, for jobs and sessions
# --------------------------------------------------------------------------- #


def gate_failed_pod(owner_fixture=Fixture, *, exit_code=1):
    """A bound fixture Pod in the measured gate-failed shape."""
    scheduled = recent_schedule()
    result = stage_pod(scheduled=scheduled, owner_fixture=owner_fixture)
    result.spec.restart_policy = "Never"
    result.spec.init_containers = [SimpleNamespace(name="canary-wait")]
    result.status.phase = "Failed"
    result.status.reason = None
    result.status.conditions += [
        SimpleNamespace(type="Initialized", status="False", reason=None),
        SimpleNamespace(type="Ready", status="False", reason="PodFailed"),
    ]
    (workspace,) = result.status.container_statuses
    workspace.ready = False
    workspace.started = False
    workspace.restart_count = 0
    workspace.container_id = None
    workspace.last_state = None
    workspace.state = SimpleNamespace(
        waiting=SimpleNamespace(reason="PodInitializing"), running=None, terminated=None
    )
    result.status.init_container_statuses = [
        SimpleNamespace(
            name="canary-wait",
            ready=False,
            started=False,
            restart_count=0,
            container_id="containerd://gate",
            last_state=None,
            state=SimpleNamespace(
                waiting=None,
                running=None,
                terminated=SimpleNamespace(
                    exit_code=exit_code,
                    reason="Error",
                    message=f"srw-driver-shim: canary-wait: verdict {exit_code}\n",
                    finished_at=scheduled + timedelta(seconds=1),
                ),
            ),
        )
    ]
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exit_code", "reason"),
    [(1, "network_policy_unenforced"), (3, "network_gate_unreachable")],
)
@pytest.mark.parametrize("owner", ["job", "session"])
async def test_the_stage_records_a_failed_check_at_once(
    monkeypatch, caplog, exit_code, reason, owner
):
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")
    fixture, db = (JobFixture, JobStageDB()) if owner == "job" else (Fixture, StageDB())
    ssh = AsyncMock(return_value=(True, 1, None))
    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.wait_for_agent_ssh", ssh
    )
    p = provider(db, gate_failed_pod(fixture, exit_code=exit_code))

    with caplog.at_level(logging.WARNING):
        assert await observe(p, db, fixture) is None

    assert [type(event) for event, _, _ in db.observations] == [
        BoundPodObserved,
        ScheduledAt,
        StartupAttention,
    ]
    assert db.observations[-1][0] == StartupAttention(reason)
    assert db._creation_reservation["startup_exit_code"] is None
    ssh.assert_not_awaited()
    pod_name = fixture._owner().pod_name
    assert f"Workspace Pod {pod_name} did not pass its network start-up check" in (
        caplog.text
    )
    assert f"canary-wait: verdict {exit_code}" in caplog.text


@pytest.mark.asyncio
async def test_a_passed_check_is_recorded_with_the_first_ready(monkeypatch):
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")
    db = JobStageDB()
    scheduled = recent_schedule()
    passed_at = scheduled + timedelta(seconds=2)
    ready_at = scheduled + timedelta(seconds=4)
    ready = stage_pod(scheduled=scheduled, ready=ready_at, owner_fixture=JobFixture)
    ready.spec.restart_policy = "Never"
    ready.spec.init_containers = [SimpleNamespace(name="canary-wait")]
    ready.status.init_container_statuses = [
        SimpleNamespace(
            name="canary-wait",
            restart_count=0,
            container_id="containerd://gate",
            state=SimpleNamespace(
                terminated=SimpleNamespace(
                    exit_code=0, reason="Completed", finished_at=passed_at
                )
            ),
        )
    ]
    p = provider(db, ready)
    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.wait_for_agent_ssh",
        AsyncMock(return_value=(True, 1, None)),
    )
    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.resolve_ssh_key_path",
        lambda: "/fake/key",
    )
    monkeypatch.setattr(
        "orchestrator.services.container_provisioner.workspace_private_key_fingerprint",
        lambda _key: "SHA256:trusted",
    )

    assert await observe(p, db, JobFixture) == "10.42.0.8"

    (first_ready,) = [
        event for event, _, _ in db.observations if isinstance(event, ReadyObservedAt)
    ]
    assert first_ready == ReadyObservedAt(ready_at, network_verified_at=passed_at)


# --------------------------------------------------------------------------- #
# The legacy wait (the IDE, pinned sessions, jobs with the stage off)
# --------------------------------------------------------------------------- #


@pytest.mark.asyncio
@pytest.mark.parametrize("fail_on_exited_container", [False, True])
async def test_the_legacy_wait_raises_the_typed_error(
    monkeypatch, caplog, fail_on_exited_container
):
    monkeypatch.delenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", raising=False)
    p = provider(StageDB(), gate_failed_pod(JobFixture, exit_code=1))
    owner = JobFixture._owner()
    with caplog.at_level(logging.WARNING):
        with pytest.raises(WorkspaceNetworkGateError) as raised:
            await p._wait_for_ready(
                owner.pod_name,
                timeout=5,
                expected_owner=owner,
                expected_runtime_incarnation=Fixture.RUNTIME,
                expected_network_tier="internet-only",
                expected_pvc_name=None,
                expected_seed_configmap=None,
                fail_on_exited_container=fail_on_exited_container,
            )
    assert raised.value.pod_name == owner.pod_name
    assert raised.value.failure.reason_code == "network_policy_unenforced"
    assert str(raised.value).startswith("The workspace was not started")
    assert owner.pod_name in caplog.text


@pytest.mark.asyncio
async def test_a_jobs_failed_check_becomes_its_error(monkeypatch):
    p = gated(monkeypatch)
    p._workspace_creation_reservation_is_current = AsyncMock(return_value=True)
    p._set_context = AsyncMock(return_value=True)
    error = WorkspaceNetworkGateError(
        "workspace-77777777-888",
        network_gate_failure(measured("exit-3")),
    )
    await p._record_creation_diagnostic(
        WorkspaceOwner.job(JOB_ID), {"id": RESERVATION}, error, strict_stateless=False
    )
    p._set_context.assert_awaited_once_with(
        WorkspaceOwner.job(JOB_ID), {"error": str(error)}
    )
