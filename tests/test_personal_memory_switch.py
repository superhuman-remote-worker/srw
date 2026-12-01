"""The installation's switch for personal memory (WP1).

``personalMemory.enabled`` in the chart becomes ``PERSONAL_MEMORY_ENABLED``
for the orchestrator, off by default while the feature is built; the
orchestrator enforces it (eligibility rule 1) and tells the Cockpit through
``features.personal_memory`` of ``GET /api/users/me/capabilities``.
"""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from orchestrator.services import deployment_gates, user_administration

CHART = Path(__file__).resolve().parents[1] / "helm"
BASE = [
    "--set",
    "global.domain=example.test",
    "--set",
    "license.acceptTerms=true",
    "--set",
    "sessionRouter.jwtSecret=chart-test-not-a-real-key",
]


@pytest.mark.parametrize(
    "value,expected",
    [
        (None, False),
        ("", False),
        ("false", False),
        ("on", False),
        ("true", True),
        (" YES ", True),
        ("1", True),
    ],
)
def test_the_gate_reads_the_environment_and_is_off_by_default(
    monkeypatch, value, expected
):
    if value is None:
        monkeypatch.delenv("PERSONAL_MEMORY_ENABLED", raising=False)
    else:
        monkeypatch.setenv("PERSONAL_MEMORY_ENABLED", value)
    assert deployment_gates.personal_memory_enabled() is expected


def _rendered(*extra: str) -> str:
    done = subprocess.run(
        ["helm", "template", "srw", str(CHART), *BASE, *extra],
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr[-500:]
    return done.stdout


@pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")
def test_the_chart_renders_the_switch_off_unless_set():
    assert 'PERSONAL_MEMORY_ENABLED: "false"' in _rendered()
    assert 'PERSONAL_MEMORY_ENABLED: "true"' in _rendered(
        "--set", "personalMemory.enabled=true"
    )


@pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")
def test_the_orchestrator_reads_the_switch_from_the_config_map():
    """The orchestrator lists its config variables one by one, so a key in
    the ConfigMap alone never reaches it (found on k3d, 2026-11-23)."""
    import yaml

    docs = [d for d in yaml.safe_load_all(_rendered()) if d]
    (deployment,) = [
        d
        for d in docs
        if d.get("kind") == "Deployment"
        and d["metadata"]["name"].endswith("-orchestrator")
    ]
    env = {
        e["name"]: e
        for c in deployment["spec"]["template"]["spec"]["containers"]
        if c["name"] == "orchestrator"
        for e in c.get("env", [])
    }
    ref = env["PERSONAL_MEMORY_ENABLED"]["valueFrom"]["configMapKeyRef"]
    assert ref["key"] == "PERSONAL_MEMORY_ENABLED"
    review = env["PERSONAL_MEMORY_AUTO_REVIEW"]["valueFrom"]["configMapKeyRef"]
    assert review["key"] == "PERSONAL_MEMORY_AUTO_REVIEW"


@pytest.mark.skipif(shutil.which("helm") is None, reason="helm is not installed")
def test_the_automatic_review_is_off_unless_set():
    assert 'PERSONAL_MEMORY_AUTO_REVIEW: "false"' in _rendered()
    assert 'PERSONAL_MEMORY_AUTO_REVIEW: "true"' in _rendered(
        "--set", "personalMemory.autoReview=true"
    )


@pytest.mark.parametrize(
    ("value", "on"), [("", False), ("false", False), ("true", True)]
)
def test_the_automatic_review_gate_reads_its_variable(monkeypatch, value, on):
    from orchestrator.services import deployment_gates

    monkeypatch.setenv("PERSONAL_MEMORY_AUTO_REVIEW", value)
    assert deployment_gates.personal_memory_auto_review_enabled() is on


@pytest.mark.asyncio
@pytest.mark.parametrize("on", [False, True])
async def test_the_cockpit_is_told_through_the_features(on):
    dependencies = SimpleNamespace(
        is_protected_cloud_mode_enabled=lambda: False,
        datasource_scope_auto_attach_v1_enabled=lambda: False,
        datasource_defaults_on_omission=lambda: False,
        personal_memory_enabled=lambda: on,
    )
    result = await user_administration.my_capabilities(
        user={"id": "u", "is_admin": True}, dependencies=dependencies
    )
    assert result["features"]["personal_memory"] is on
