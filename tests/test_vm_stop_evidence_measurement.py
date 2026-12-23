"""Real retained-launcher observations before and after VM Halted in local k3d."""

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from kubernetes.client import ApiClient, V1PodStatus

from vm_controller.controller import (
    _container_entries,
    _exact_terminal_container_evidence,
)


def measurement():
    return json.loads(
        (
            Path(__file__).parent
            / "fixtures/vm_stop_evidence/kubevirt-1.6.6-native-sidecar.json"
        ).read_text()
    )["observations"]


def test_retained_manual_launcher_has_current_native_sidecar_stop_evidence():
    manual, _ = measurement()
    assert manual["strategy"] == "Manual"
    pod = manual["pod"]
    assert pod["spec"]["initContainers"] == [
        {"name": "guest-console-log", "restartPolicy": "Always"}
    ]
    assert "deletionGracePeriodSeconds" not in pod["metadata"]
    evidence = _exact_terminal_container_evidence(pod)
    assert evidence is not None
    assert evidence["declared_containers"] == {
        "init": ["guest-console-log"],
        "regular": ["compute"],
    }
    assert len(evidence["containers"]) == 2
    assert all(item["restart_count"] == 0 for item in evidence["containers"])


def test_halted_terminal_launcher_cannot_supply_fresh_stop_proof_after_grace_zero():
    _, halted = measurement()
    assert halted["strategy"] == "Halted"
    pod = halted["pod"]
    assert pod["status"]["phase"] == "Succeeded"
    assert pod["metadata"]["deletionGracePeriodSeconds"] == 0
    assert _exact_terminal_container_evidence(pod) is None


def sdk_pod_wire(*, native_sidecar=True):
    """Supply required SDK status fields on the existing sanitized observation."""
    pod = measurement()[0]["pod"]
    for group in ("containerStatuses", "initContainerStatuses"):
        for status in pod["status"][group]:
            status.update(image="test-image", imageID="test-image-id", ready=False)
    if not native_sidecar:
        pod["spec"].pop("initContainers")
        pod["status"].pop("initContainerStatuses")
    return pod


@pytest.mark.parametrize("native_sidecar", [False, True])
def test_real_sdk_optional_absence_preserves_exact_terminal_evidence(native_sidecar):
    wire = sdk_pod_wire(native_sidecar=native_sidecar)
    pod = ApiClient()._ApiClient__deserialize(wire, "V1Pod")  # noqa: SLF001
    assert pod.spec.ephemeral_containers is None
    assert pod.status.ephemeral_container_statuses is None
    if not native_sidecar:
        assert pod.spec.init_containers is None
        assert pod.status.init_container_statuses is None

    evidence = _exact_terminal_container_evidence(pod)

    assert evidence is not None
    assert evidence["declared_containers"] == {
        "init": ["guest-console-log"] if native_sidecar else [],
        "regular": ["compute"],
    }
    assert {(item["kind"], item["name"]) for item in evidence["containers"]} == (
        {("regular", "compute"), ("init", "guest-console-log")}
        if native_sidecar
        else {("regular", "compute")}
    )
    assert all(
        item["state"] == "terminated" and item["restart_count"] == 0
        for item in evidence["containers"]
    )


@pytest.mark.parametrize(
    "section,field",
    [
        ("spec", "initContainers"),
        ("spec", "init_containers"),
        ("spec", "ephemeralContainers"),
        ("spec", "ephemeral_containers"),
        ("status", "initContainerStatuses"),
        ("status", "init_container_statuses"),
        ("status", "ephemeralContainerStatuses"),
        ("status", "ephemeral_container_statuses"),
    ],
)
def test_raw_null_optional_lists_do_not_supply_terminal_proof(section, field):
    pod = sdk_pod_wire(native_sidecar=False)
    pod[section][field] = None
    assert _exact_terminal_container_evidence(pod) is None


@pytest.mark.parametrize(
    "value", [SimpleNamespace(ephemeral_containers=None), object()]
)
def test_unknown_object_absence_is_not_an_empty_sdk_container_group(value):
    assert (
        _container_entries(value, "ephemeralContainers", "ephemeral_containers") is None
    )


@pytest.mark.parametrize(
    "value,camel,snake",
    [
        ({}, "containers", "containers"),
        ({}, "containerStatuses", "container_statuses"),
        ({"containers": None}, "containers", "containers"),
        ({"containerStatuses": None}, "containerStatuses", "container_statuses"),
        (V1PodStatus(), "containerStatuses", "container_statuses"),
    ],
)
def test_required_regular_container_lists_remain_unproven_when_absent(
    value, camel, snake
):
    assert _container_entries(value, camel, snake) is None


@pytest.mark.parametrize(
    "change",
    [
        "running_sidecar",
        "missing_sidecar",
        "restarted_sidecar",
        "ephemeral",
        "missing_regular_status",
    ],
)
def test_real_sdk_incomplete_or_unsafe_terminal_vector_is_refused(change):
    wire = sdk_pod_wire()
    if change == "running_sidecar":
        wire["status"]["initContainerStatuses"][0]["state"] = {"running": {}}
    elif change == "missing_sidecar":
        wire["status"].pop("initContainerStatuses")
    elif change == "restarted_sidecar":
        wire["status"]["initContainerStatuses"][0]["restartCount"] = 1
    elif change == "ephemeral":
        wire["spec"]["ephemeralContainers"] = [{"name": "debugger"}]
    else:
        wire["status"].pop("containerStatuses")
    pod = ApiClient()._ApiClient__deserialize(wire, "V1Pod")  # noqa: SLF001
    assert _exact_terminal_container_evidence(pod) is None
