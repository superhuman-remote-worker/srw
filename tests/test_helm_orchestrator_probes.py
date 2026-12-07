"""The orchestrator's health probes are chart values with safe defaults."""

import subprocess

import pytest
import yaml

from tests.test_helm_vm_workspace_recovery import _orchestrator
from tests.test_manifest_hosting_helm import ROOT, render

# (periodSeconds, timeoutSeconds, failureThreshold)
STARTUP = (5, 3, 30)
LIVENESS = (10, 5, 6)
READINESS = (5, 3, 2)


def _probes(rendered) -> dict[str, dict]:
    deployment = _orchestrator(rendered)
    container = next(
        c
        for c in deployment["spec"]["template"]["spec"]["containers"]
        if c["name"] == "orchestrator"
    )
    return {
        name: container[name]
        for name in ("startupProbe", "livenessProbe", "readinessProbe")
    }


def _numbers(probe: dict) -> tuple:
    return (
        probe["periodSeconds"],
        probe["timeoutSeconds"],
        probe["failureThreshold"],
    )


def test_default_probes():
    probes = _probes(render())
    assert _numbers(probes["startupProbe"]) == STARTUP
    assert _numbers(probes["livenessProbe"]) == LIVENESS
    assert _numbers(probes["readinessProbe"]) == READINESS
    for probe in probes.values():
        assert probe["httpGet"] == {"path": "/api/health", "port": 8085}
        assert set(probe) == {
            "httpGet",
            "periodSeconds",
            "timeoutSeconds",
            "failureThreshold",
        }


def test_probe_values_reach_the_pod():
    probes = _probes(
        render(
            "orchestrator.probes.liveness.failureThreshold=12",
            "orchestrator.probes.readiness.timeoutSeconds=7",
            "orchestrator.probes.startup.periodSeconds=2",
        )
    )
    assert _numbers(probes["startupProbe"]) == (2, 3, 30)
    assert _numbers(probes["livenessProbe"]) == (10, 5, 12)
    assert _numbers(probes["readinessProbe"]) == (5, 7, 2)


@pytest.mark.parametrize(
    "setting",
    [
        "orchestrator.probes=null",
        "orchestrator.probes=soon",
        "orchestrator.probes.liveness=null",
        "orchestrator.probes.liveness=soon",
        "orchestrator.probes.liveness.timeoutSeconds=0",
        "orchestrator.probes.liveness.timeoutSeconds=-1",
        "orchestrator.probes.liveness.timeoutSeconds=null",
        "orchestrator.probes.liveness.timeoutSeconds=soon",
        "orchestrator.probes.liveness.timeoutSeconds=2.5",
        # Above what the API server accepts for a probe number (int32).
        "orchestrator.probes.liveness.timeoutSeconds=3000000000",
    ],
)
def test_an_unusable_probe_value_renders_the_default(setting):
    probes = _probes(render(setting))
    assert _numbers(probes["livenessProbe"]) == LIVENESS
    assert _numbers(probes["startupProbe"]) == STARTUP
    assert _numbers(probes["readinessProbe"]) == READINESS


def test_a_values_file_number_reaches_the_pod(tmp_path):
    """A values file hands whole numbers over as floats, and a quoted number
    as text; both are that number."""

    values = tmp_path / "probes.yaml"
    values.write_text(
        yaml.safe_dump(
            {
                "orchestrator": {
                    "probes": {
                        "liveness": {"failureThreshold": 9, "timeoutSeconds": "8"}
                    }
                }
            }
        )
    )
    result = subprocess.run(
        [
            "helm",
            "template",
            "native-test",
            str(ROOT / "helm"),
            "-n",
            "control-plane",
            "-f",
            str(ROOT / "helm/ci/test-values.yaml"),
            "-f",
            str(values),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    rendered = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    assert _numbers(_probes(rendered)["livenessProbe"]) == (10, 8, 9)


@pytest.mark.parametrize(
    "values_file",
    sorted(
        path.name
        for path in (ROOT / "helm/ci").glob("*.yaml")
        if path.name != "invalid-values.yaml"
    ),
)
def test_the_chart_ci_values_render_the_probes(values_file):
    result = subprocess.run(
        [
            "helm",
            "template",
            "native-test",
            str(ROOT / "helm"),
            "-n",
            "control-plane",
            "-f",
            str(ROOT / "helm/ci" / values_file),
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    rendered = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    assert _numbers(_probes(rendered)["livenessProbe"]) == LIVENESS
