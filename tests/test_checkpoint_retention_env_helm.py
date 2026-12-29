"""Render assertions: ``checkpointer.retention`` reaches the orchestrator's sweep.

The orchestrator's checkpoint sweep reads five settings from env: the kept
count, the interval, the time per sweep, the bytes per delete and the WAL pace.
The chart sets them under ``checkpointer.retention``, renders them into the
shared ConfigMap next to ``CHECKPOINTER_BACKEND``, and the orchestrator, which
does not read that ConfigMap through ``envFrom``, references each key.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
CHART = ROOT / "helm"
RELEASE = "checkpoint-retention-test"

# values key under checkpointer.retention -> ConfigMap / env name
SETTINGS = {
    "keep": "CHECKPOINT_RETENTION_KEEP",
    "intervalSeconds": "CHECKPOINT_RETENTION_INTERVAL_S",
    "passBudgetSeconds": "CHECKPOINT_RETENTION_PASS_BUDGET_S",
    "batchBytes": "CHECKPOINT_PRUNE_BATCH_BYTES",
    "walRateBytesPerSecond": "CHECKPOINT_PRUNE_WAL_RATE_BYTES_S",
}

DEFAULTS = {
    "CHECKPOINT_RETENTION_KEEP": "3",
    "CHECKPOINT_RETENTION_INTERVAL_S": "600",
    "CHECKPOINT_RETENTION_PASS_BUDGET_S": "300",
    "CHECKPOINT_PRUNE_BATCH_BYTES": "33554432",
    "CHECKPOINT_PRUNE_WAL_RATE_BYTES_S": "0",
}

# A distinct value per key, so a template that reads its neighbour's key fails.
CUSTOM = {
    "keep": 5,
    "intervalSeconds": 900,
    "passBudgetSeconds": 120,
    "batchBytes": 8388608,
    "walRateBytesPerSecond": 2000000,
}

pytestmark = pytest.mark.skipif(
    shutil.which("helm") is None, reason="Helm is not installed"
)


def _command(*settings: str) -> list[str]:
    command = [
        "helm",
        "template",
        RELEASE,
        str(CHART),
        "-f",
        str(CHART / "ci/test-values.yaml"),
        "--show-only",
        "templates/orchestrator/deployment.yaml",
        "--show-only",
        "templates/configmap.yaml",
    ]
    for setting in settings:
        command.extend(["--set", setting])
    return command


def _render(*settings: str) -> list[dict]:
    rendered = subprocess.run(
        _command(*settings), check=True, capture_output=True, text=True
    ).stdout
    return [document for document in yaml.safe_load_all(rendered) if document]


def _orchestrator_env(documents: list[dict]) -> list[dict]:
    (deployment,) = [
        d
        for d in documents
        if d["kind"] == "Deployment" and d["metadata"]["name"].endswith("-orchestrator")
    ]
    (container,) = [
        c
        for c in deployment["spec"]["template"]["spec"]["containers"]
        if c["name"] == "orchestrator"
    ]
    return container["env"]


def _config_maps(documents: list[dict]) -> dict[str, dict]:
    return {
        d["metadata"]["name"]: d.get("data") or {}
        for d in documents
        if d["kind"] == "ConfigMap"
    }


def _retention_data(documents: list[dict]) -> tuple[dict, dict[str, dict]]:
    """The ConfigMap the orchestrator's CHECKPOINTER_BACKEND reads, and its env."""
    env = {entry["name"]: entry for entry in _orchestrator_env(documents)}
    ref = env["CHECKPOINTER_BACKEND"]["valueFrom"]["configMapKeyRef"]
    return _config_maps(documents)[ref["name"]], env


def test_orchestrator_gets_the_five_retention_env_from_the_configmap():
    documents = _render()
    data, env = _retention_data(documents)
    backend_map = env["CHECKPOINTER_BACKEND"]["valueFrom"]["configMapKeyRef"]["name"]
    for name in SETTINGS.values():
        ref = env[name]["valueFrom"]["configMapKeyRef"]
        assert ref == {"name": backend_map, "key": name}, name
        assert name in data, name
    # The five sit next to CHECKPOINTER_BACKEND, and each appears once.
    names = [entry["name"] for entry in _orchestrator_env(documents)]
    start = names.index("CHECKPOINTER_BACKEND")
    assert names[start + 1 : start + 6] == list(SETTINGS.values())
    for name in SETTINGS.values():
        assert names.count(name) == 1, name


def test_configmap_renders_the_defaults():
    data, _ = _retention_data(_render())
    assert {name: data[name] for name in DEFAULTS} == DEFAULTS


def test_custom_values_reach_the_configmap():
    data, _ = _retention_data(
        _render(
            *(f"checkpointer.retention.{key}={value}" for key, value in CUSTOM.items())
        )
    )
    assert {name: data[name] for name in SETTINGS.values()} == {
        SETTINGS[key]: str(value) for key, value in CUSTOM.items()
    }


def test_missing_retention_block_renders_the_defaults():
    """An upgrade that reuses values from a release without the block."""
    documents = _render("checkpointer.retention=null")
    data, env = _retention_data(documents)
    assert {name: data[name] for name in DEFAULTS} == DEFAULTS
    for name in SETTINGS.values():
        assert env[name]["valueFrom"]["configMapKeyRef"]["key"] == name


def test_schema_rejects_a_batch_below_one_mebibyte():
    result = subprocess.run(
        _command("checkpointer.retention.batchBytes=1048575"),
        capture_output=True,
        text=True,
    )
    assert result.returncode != 0
    assert "batchBytes" in result.stderr
