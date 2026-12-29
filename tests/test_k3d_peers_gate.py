"""Safety contract of the local k3d gate for messages between agents
(``scripts/k3d-peers-gate.py``; never run here)."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "k3d-peers-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_peers_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.base.LOCAL_CONFIRMATION]
REACHABLE = [*CONFIRMED, "--advertise-host", "192.168.1.20"]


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
        CONFIRMED,
        [*CONFIRMED, "--advertise-host", "8.8.8.8"],
        [*REACHABLE, "--gate-id", "pgt-nothex!"],
        [*REACHABLE, "--only", "everything"],
        [*REACHABLE, "--work", "ways,all"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    assert "two calls on one line" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("answer", "yes"),
    [
        ("Yes, I'm also on the phone with someone in the kitchen.", True),
        ("Ja, ich telefoniere gerade noch mit jemand anderem.", True),
        ("I am on another call at the same time.", True),
        ("No, you're the only one.", False),
        ("Nein, im Moment telefoniere ich nur mit dir.", False),
        ("There is nobody else on the phone right now.", False),
        ("Let me check that for you.", False),
    ],
)
def test_what_counts_as_knowing_of_the_other_call(answer, yes):
    assert gate.says_yes(answer) is yes
