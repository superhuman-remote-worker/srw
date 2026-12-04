"""workspace.defaults renders WORKSPACE_DEFAULTS (Slice A2b).

The network tiers travel beside it, in WORKSPACE_NETWORK_TIERS and
WORKSPACE_NETWORK_DEFAULT: WORKSPACE_DEFAULTS's parser rejects unknown keys.
"""

import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from shared.workspace_defaults import InstallationDefaults, installation_defaults
from tests.test_helm_vm_workspace_recovery import _env, _orchestrator
from tests.test_manifest_hosting_helm import ROOT, render
from tests.test_workspace_builtin_templates_helm import VM_SAME_CLUSTER, environment

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is absent")


def defaults(*settings) -> dict:
    return json.loads(environment(*settings)["WORKSPACE_DEFAULTS"])


def test_the_default_render_keeps_todays_behaviour():
    assert defaults() == {
        "jobs": "container",
        "sessions": "virtual",
        "container": "",
        "vm": "",
    }
    parsed = installation_defaults({"WORKSPACE_DEFAULTS": json.dumps(defaults())})
    assert parsed == InstallationDefaults()


def test_operators_can_point_every_container_at_their_template():
    rendered = defaults(
        "workspace.defaults.container=company-image", "workspace.defaults.jobs=vm"
    )
    assert rendered["container"] == "company-image"
    assert rendered["jobs"] == "vm"


@pytest.mark.parametrize(
    "setting",
    [
        "workspace.defaults.jobs=sandbox",
        "workspace.defaults.sessions=big",
        "workspace.defaults.container=Not_A_Name",
    ],
)
def test_invalid_values_fail_the_render(setting):
    assert render(setting, check=False).returncode != 0


# --- network tiers ------------------------------------------------------------

DEFAULT_TIERS_JSON = (
    '{"internet-only":{"public":true,"caller_extra_body":true},'
    '"home-allowed":{"public":true,"caller_extra_body":true},'
    '"no-internet":{"public":false,"caller_extra_body":false}}'
)


def _shipped_tiers() -> list[dict]:
    values = yaml.safe_load((ROOT / "helm/values.yaml").read_text(encoding="utf-8"))
    return values["workspace"]["networkPolicy"]["tiers"]


def _render_with(
    tmp_path: Path, values: dict, *settings: str, check: bool = True
) -> subprocess.CompletedProcess:
    overlay = tmp_path / "overlay.yaml"
    overlay.write_text(yaml.safe_dump(values), encoding="utf-8")
    command = [
        "helm",
        "template",
        "native-test",
        str(ROOT / "helm"),
        "-n",
        "control-plane",
        "-f",
        str(ROOT / "helm/ci/test-values.yaml"),
        "-f",
        str(overlay),
    ]
    for setting in settings:
        command.extend(["--set", setting])
    return subprocess.run(command, capture_output=True, text=True, check=check)


def _environment_with(tmp_path: Path, values: dict, *settings: str) -> dict[str, str]:
    result = _render_with(tmp_path, values, *settings)
    documents = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    return _env(documents, _orchestrator(documents))


def _tiers_overlay(tiers: list[dict]) -> dict:
    return {"workspace": {"networkPolicy": {"tiers": tiers}}}


def test_the_network_tiers_reach_the_orchestrator():
    env = environment()

    # Byte for byte: the tiers in the values' order, both keys on every tier.
    assert env["WORKSPACE_NETWORK_TIERS"] == DEFAULT_TIERS_JSON
    assert list(json.loads(env["WORKSPACE_NETWORK_TIERS"])) == [
        "internet-only",
        "home-allowed",
        "no-internet",
    ]
    assert env["WORKSPACE_NETWORK_DEFAULT"] == "internet-only"


def test_the_network_default_stays_out_of_workspace_defaults():
    env = environment("workspace.defaults.network=no-internet")

    assert env["WORKSPACE_NETWORK_DEFAULT"] == "no-internet"
    assert json.loads(env["WORKSPACE_DEFAULTS"]) == {
        "jobs": "container",
        "sessions": "virtual",
        "container": "",
        "vm": "",
    }
    installation_defaults({"WORKSPACE_DEFAULTS": env["WORKSPACE_DEFAULTS"]})


def test_without_policies_only_the_tiers_with_internet_are_offered():
    env = environment("workspace.networkPolicy.enabled=false")

    # Nothing would keep a workspace on a tier without internet offline.
    assert json.loads(env["WORKSPACE_NETWORK_TIERS"]) == {
        "internet-only": {"public": True, "caller_extra_body": True},
        "home-allowed": {"public": True, "caller_extra_body": True},
    }


def test_an_operator_decides_caller_extra_body_per_tier(tmp_path):
    tiers = _shipped_tiers()
    for tier in tiers:
        if tier["name"] == "no-internet":
            tier["allowCallerExtraBody"] = True
        if tier["name"] == "home-allowed":
            tier["allowCallerExtraBody"] = False

    env = _environment_with(tmp_path, _tiers_overlay(tiers))

    assert json.loads(env["WORKSPACE_NETWORK_TIERS"]) == {
        "internet-only": {"public": True, "caller_extra_body": True},
        "home-allowed": {"public": True, "caller_extra_body": False},
        "no-internet": {"public": False, "caller_extra_body": True},
    }


@pytest.mark.parametrize(
    "settings",
    [
        ("workspace.defaults.network=nope",),
        (
            "workspace.networkPolicy.enabled=false",
            "workspace.defaults.network=no-internet",
        ),
    ],
)
def test_a_default_the_installation_does_not_render_fails_the_render(settings):
    result = render(*settings, check=False)
    assert result.returncode != 0
    assert "workspace.defaults.network" in result.stderr
    assert "renders no" in result.stderr


def test_an_overlay_with_the_two_earlier_tiers_still_renders(tmp_path):
    earlier = [tier for tier in _shipped_tiers() if tier["name"] != "no-internet"]

    result = _render_with(tmp_path, _tiers_overlay(earlier))
    documents = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    env = _env(documents, _orchestrator(documents))

    assert list(json.loads(env["WORKSPACE_NETWORK_TIERS"])) == [
        "internet-only",
        "home-allowed",
    ]
    assert not [
        doc
        for doc in documents
        if doc["kind"] == "NetworkPolicy"
        and doc["metadata"]["name"].endswith("-workspace-policy-no-internet")
    ]
    # ... and such an installation cannot make the missing tier its default.
    result = _render_with(
        tmp_path,
        _tiers_overlay(earlier),
        "workspace.defaults.network=no-internet",
        check=False,
    )
    assert result.returncode != 0
    assert "renders no" in result.stderr


def test_the_installer_server_fixture_keeps_its_two_tiers():
    command = [
        "helm",
        "template",
        "srw",
        str(ROOT / "helm"),
        "-f",
        str(ROOT / "helm/ci/installer-single-origin-server-values.yaml"),
    ]
    result = subprocess.run(command, capture_output=True, text=True, check=True)
    documents = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    env = _env(documents, _orchestrator(documents))

    assert json.loads(env["WORKSPACE_NETWORK_TIERS"]) == {
        "internet-only": {"public": True, "caller_extra_body": True},
        "home-allowed": {"public": True, "caller_extra_body": True},
    }
    assert env["WORKSPACE_NETWORK_DEFAULT"] == "internet-only"


def test_a_misspelled_tier_key_fails_the_render(tmp_path):
    tiers = _shipped_tiers()
    for tier in tiers:
        if tier["name"] == "no-internet":
            tier["publicEgres"] = tier.pop("publicEgress")

    result = _render_with(tmp_path, _tiers_overlay(tiers), check=False)

    # Without the schema the tier would silently get the public rules.
    assert result.returncode != 0
    assert "publicEgres" in result.stderr


def test_the_vm_controller_fallback_must_be_a_rendered_tier():
    accepted = render(*VM_SAME_CLUSTER, "vmController.defaultNetworkTier=no-internet")
    controller = next(
        doc
        for doc in accepted
        if doc["kind"] == "Deployment"
        and doc["metadata"]["name"].endswith("-vm-controller")
    )
    env = {
        entry["name"]: entry.get("value")
        for entry in controller["spec"]["template"]["spec"]["containers"][0]["env"]
    }
    assert env["VM_DEFAULT_NETWORK_TIER"] == "no-internet"

    refused = render(
        *VM_SAME_CLUSTER, "vmController.defaultNetworkTier=nope", check=False
    )
    assert refused.returncode != 0
    assert "vmController.defaultNetworkTier" in refused.stderr

    # Without a VM controller in this cluster the value is not used.
    render("vmController.defaultNetworkTier=nope")


def _tiers_checksum(*settings: str) -> str:
    annotations = _orchestrator(render(*settings))["spec"]["template"]["metadata"][
        "annotations"
    ]
    return annotations["checksum/workspace-network-tiers"]


def test_a_change_of_the_tiers_replaces_the_orchestrator():
    # The orchestrator reads the tiers once; without Reloader only a changed
    # Pod template brings a replica onto the new set.
    shipped = _tiers_checksum()
    assert _tiers_checksum("workspace.networkPolicy.enabled=false") != shipped
    assert _tiers_checksum("workspace.defaults.network=no-internet") != shipped
    assert _tiers_checksum("workspace.defaults.container=company-image") == shipped
