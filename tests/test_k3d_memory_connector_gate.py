"""Safety contract of the local k3d gate for named memories
(``scripts/k3d-memory-connector-gate.py``; never run here)."""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-memory-connector-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_memory_connector_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.base.LOCAL_CONFIRMATION]


@pytest.fixture
def no_cluster(monkeypatch):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "main"],
        ["--namespace", "default"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.base.LOCAL_CONFIRMATION],
        [*CONFIRMED, "--admin", "x'; DROP TABLE users; --"],
        [*CONFIRMED, "--gate-id", "nmg-nothex!"],
        [*CONFIRMED, "--parts", "sessions,all"],
        [*CONFIRMED, "--crowd", "20;50"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    assert "leaks" in capsys.readouterr().out


def test_the_search_finds_a_marker_a_run_should_not_have():
    markers = {"anna": "a1", "ben": "b2", "owner": "c3"}
    sent = ["system ... a1", "system ... a1 ... b2", "b2"]
    assert gate.leaks(sent, markers, {"anna"}) == {"ben": 2}
    assert gate.leaks(sent, markers, {"anna", "ben"}) == {}


def test_setup_writes_hashes_only():
    run = gate.NamedMemoryGate(gate.parser().parse_args(CONFIRMED))
    sql = run.setup_text()
    assert not any(token in sql for token in run.tokens.values())
    assert len(re.findall(r"'[0-9a-f]{64}'", sql)) == len(run.tokens)
    assert "false, '" in sql, "the people start unapproved"
