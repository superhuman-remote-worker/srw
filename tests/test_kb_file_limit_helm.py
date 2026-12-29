"""Keep the chart, environment and API on the same file limit."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from orchestrator.application.settings import DeploymentSettings

CHART = Path(__file__).resolve().parents[1] / "helm"
NAME = "KNOWLEDGE_FILE_MAX_MB"


@pytest.mark.parametrize("size", [None, 1, 100, 0, 101])
@pytest.mark.skipif(shutil.which("helm") is None, reason="Helm is not installed")
def test_chart_limit(size, monkeypatch):
    command = [
        "helm",
        "template",
        "kb",
        str(CHART),
        "-f",
        str(CHART / "ci/test-values.yaml"),
    ]
    for template in ("orchestrator/deployment.yaml", "configmap.yaml"):
        command += ["--show-only", f"templates/{template}"]
    if size is not None:
        command += ["--set", f"orchestrator.knowledgeFileMaxMb={size}"]
    result = subprocess.run(command, capture_output=True, text=True)
    if size in (0, 101):
        assert result.returncode and "knowledgeFileMaxMb" in result.stderr
        return
    assert not result.returncode, result.stderr
    docs = [d for d in yaml.safe_load_all(result.stdout) if d]
    (entry,) = [
        item
        for d in docs
        if d["kind"] == "Deployment"
        for c in d["spec"]["template"]["spec"]["containers"]
        if c["name"] == "orchestrator"
        for item in c["env"]
        if item["name"] == NAME
    ]
    ref = entry["valueFrom"]["configMapKeyRef"]
    (value,) = [
        d["data"][ref["key"]]
        for d in docs
        if d["kind"] == "ConfigMap" and d["metadata"]["name"] == ref["name"]
    ]
    assert value == str(size or 25)
    monkeypatch.setenv(NAME, value)
    assert (
        DeploymentSettings.from_environment().knowledge_file_max_bytes
        == (size or 25) * 1024 * 1024
    )
