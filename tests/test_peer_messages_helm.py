"""``orchestrator.peerMessagesPerHour`` reaches the orchestrator, which reads no
ConfigMap as a whole: without its own reference the setting would do nothing."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1] / "helm"
NAME = "PEER_MESSAGES_PER_HOUR"

pytestmark = pytest.mark.skipif(
    shutil.which("helm") is None, reason="Helm is not installed"
)


@pytest.mark.parametrize(
    ("settings", "value"),
    [([], "20"), (["--set", "orchestrator.peerMessagesPerHour=0"], "0")],
)
def test_the_limit_reaches_the_orchestrator(settings, value):
    command = ["helm", "template", "peers", str(CHART)]
    command += ["-f", str(CHART / "ci/test-values.yaml"), *settings]
    for template in ("orchestrator/deployment.yaml", "configmap.yaml"):
        command += ["--show-only", f"templates/{template}"]
    done = subprocess.run(command, check=True, capture_output=True, text=True)
    documents = [d for d in yaml.safe_load_all(done.stdout) if d]
    (env,) = [
        container["env"]
        for d in documents
        if d["kind"] == "Deployment" and d["metadata"]["name"].endswith("-orchestrator")
        for container in d["spec"]["template"]["spec"]["containers"]
        if container["name"] == "orchestrator"
    ]
    (entry,) = [item for item in env if item["name"] == NAME]
    ref = entry["valueFrom"]["configMapKeyRef"]
    (data,) = [
        d["data"]
        for d in documents
        if d["kind"] == "ConfigMap" and d["metadata"]["name"] == ref["name"]
    ]
    assert data[ref["key"]] == value
