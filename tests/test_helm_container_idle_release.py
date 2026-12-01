"""The container idle release switch and wait period reach the orchestrator."""

import pytest

from tests.test_helm_vm_workspace_recovery import _env, _orchestrator
from tests.test_manifest_hosting_helm import render

ENABLED = "CONTAINER_IDLE_RELEASE_ENABLED"
WAIT = "CONTAINER_IDLE_RELEASE_WAIT_MINUTES"


def test_switch_is_off_and_wait_is_fifteen_by_default():
    rendered = render()
    env = _env(rendered, _orchestrator(rendered))
    assert env[ENABLED] == "false"
    assert env[WAIT] == "15"


def test_values_reach_the_orchestrator():
    rendered = render(
        "orchestrator.containerIdleRelease.enabled=true",
        "orchestrator.containerIdleRelease.waitMinutes=3",
    )
    env = _env(rendered, _orchestrator(rendered))
    assert env[ENABLED] == "true"
    assert env[WAIT] == "3"


def test_switch_does_not_turn_on_other_flags():
    rendered = render("orchestrator.containerIdleRelease.enabled=true")
    env = _env(rendered, _orchestrator(rendered))
    assert env["WORKSPACE_CLEANUP_RECONCILIATION_ENABLED"] == "false"
    assert env["WORKSPACE_IDLE_RELEASE_ENABLED"] == "false"


def _checksum(rendered):
    deployment = _orchestrator(rendered)
    return deployment["spec"]["template"]["metadata"]["annotations"][
        "checksum/container-idle-release"
    ]


def test_a_change_replaces_the_orchestrator_pod():
    default = render()
    changed = render("orchestrator.containerIdleRelease.waitMinutes=3")
    assert _checksum(default) != _checksum(changed)


@pytest.mark.parametrize(
    ("settings", "expected"),
    [
        (["orchestrator.containerIdleRelease.waitMinutes=0"], ("false", "15")),
        (["orchestrator.containerIdleRelease=null"], ("false", "15")),
        (
            [
                "orchestrator.containerIdleRelease.enabled=null",
                "orchestrator.containerIdleRelease.waitMinutes=3",
            ],
            ("false", "3"),
        ),
    ],
    ids=["wait_zero", "block_null", "enabled_unset"],
)
def test_missing_or_zero_values_render_the_defaults(settings, expected):
    rendered = render(*settings)
    env = _env(rendered, _orchestrator(rendered))
    assert (env[ENABLED], env[WAIT]) == expected


def _snapshot_tmp(rendered):
    pod = _orchestrator(rendered)["spec"]["template"]["spec"]
    volumes = [v for v in pod["volumes"] if "emptyDir" in v and "snapshot" in v["name"]]
    assert len(volumes) == 1
    mounts = [
        m
        for m in pod["containers"][0]["volumeMounts"]
        if m["name"] == volumes[0]["name"]
    ]
    assert len(mounts) == 1
    return volumes[0], mounts[0]


def test_orchestrator_has_a_bounded_snapshot_tmp_volume():
    rendered = render()
    volume, mount = _snapshot_tmp(rendered)
    assert volume["emptyDir"]["sizeLimit"] == "32Gi"
    assert mount["mountPath"] == "/var/lib/srw-snapshot-tmp"
    env = _env(rendered, _orchestrator(rendered))
    assert env["SNAPSHOT_TMPDIR"] == "/var/lib/srw-snapshot-tmp"
    changed = render("orchestrator.snapshotTmp.sizeLimit=8Gi")
    assert _snapshot_tmp(changed)[0]["emptyDir"]["sizeLimit"] == "8Gi"
