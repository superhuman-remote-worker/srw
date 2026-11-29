"""Safety contract of the local k3d gate for restricted models
(``scripts/k3d-restricted-models-gate.py``; never run here)."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-restricted-models-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_restricted_models_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]


@pytest.fixture
def no_cluster(monkeypatch):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "k3d-other"],
        ["--context", "main"],
        ["--namespace", "default"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
        [*CONFIRMED, "--gate-id", "rmg-nothex!"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert "restricted" in out and gate.LOCAL_CONFIRMATION in out


def test_sql_values_are_quoted_and_nul_is_refused():
    assert gate.sql_literal("o'neil") == "'o''neil'"
    assert gate.sql_literal(None) == "NULL"
    with pytest.raises(ValueError):
        gate.sql_literal("a\x00b")
