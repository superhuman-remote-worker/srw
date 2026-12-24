"""What the orchestrator Pod waits for before it starts, and for how long."""

import subprocess

import pytest

from tests.test_helm_vm_workspace_recovery import _orchestrator
from tests.test_manifest_hosting_helm import render


@pytest.fixture(scope="module")
def gates() -> dict[str, str]:
    pod = _orchestrator(render("databases.audit.internal=true"))["spec"]["template"]
    return {
        container["name"]: container["command"][-1]
        for container in pod["spec"]["initContainers"]
        if container["name"].startswith("wait-for-")
    }


def _run(script: str, tmp_path, *, answers: bool) -> subprocess.CompletedProcess:
    """Run a gate with a clock that moves a minute per look, and a fake nc."""
    for name, body in {
        "nc": f"exit {0 if answers else 1}",
        "sleep": "exit 0",
        "date": (
            f'n=$(cat {tmp_path}/now 2>/dev/null || echo 1000); echo "$n"; '
            f"echo $((n + 60)) > {tmp_path}/now"
        ),
    }.items():
        tool = tmp_path / name
        tool.write_text(f"#!/bin/sh\n{body}\n")
        tool.chmod(0o755)
    return subprocess.run(
        ["sh", "-c", script],
        env={"PATH": f"{tmp_path}:/usr/bin:/bin"},
        capture_output=True,
        text=True,
        timeout=20,
    )


def test_the_audit_gate_gives_up_and_says_so(gates, tmp_path):
    """The audit store is optional; its outage must not keep SRW down."""
    result = _run(gates["wait-for-auditdb"], tmp_path, answers=False)
    assert result.returncode == 0, result.stderr
    assert "Starting without the audit store" in result.stdout
    assert int((tmp_path / "now").read_text()) >= 1000 + 300


def test_the_audit_gate_passes_silently_when_the_database_answers(gates, tmp_path):
    result = _run(gates["wait-for-auditdb"], tmp_path, answers=True)
    assert (result.returncode, result.stdout) == (0, "")


def test_every_other_gate_waits_without_a_limit(gates):
    others = {name: script for name, script in gates.items() if "audit" not in name}
    assert {"wait-for-postgres", "wait-for-gitea"} <= set(others)
    for name, script in others.items():
        assert "exit 0" not in script, name
