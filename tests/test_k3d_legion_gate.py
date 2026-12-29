"""What the local k3d gate of the legion view (``scripts/k3d-legion-gate.py``)
checks before it seeds, and how it takes its pictures (never run here)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-legion-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_legion_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]


def test_an_unknown_model_is_refused_before_anything_is_written(
    monkeypatch, tmp_path, capsys
):
    ran: list[str] = []

    def psql(self, sql):
        ran.append(sql)
        return "cheap-model\nother-model"

    monkeypatch.setattr(gate.Gate, "psql", psql)
    # The first login may create a Keycloak client: not before the check.
    monkeypatch.setattr(
        gate.Gate, "admin_token", lambda self: pytest.fail("must not log in")
    )
    argv = [*CONFIRMED, "--model", "nope", "--shots", str(tmp_path)]
    assert gate.main(argv) == 2
    (read,) = ran
    assert read.startswith("SELECT model_id FROM models WHERE enabled")
    refused = capsys.readouterr().err
    assert "nope" in refused and "cheap-model, other-model" in refused


def test_every_picture_waits_for_the_fade_in(tmp_path):
    calls: list[tuple[str, str]] = []

    class Page:
        def evaluate(self, script):
            calls.append(("evaluate", script))

        def screenshot(self, path):
            calls.append(("screenshot", path))

    args = gate.parser().parse_args(["--shots", str(tmp_path)])
    gate.Gate(args).shoot(Page(), "landing")
    (waited, script), taken = calls
    assert waited == "evaluate" and "getAnimations()" in script
    assert taken == ("screenshot", str(tmp_path / "landing.png"))
    # No picture is taken any other way.
    assert _SCRIPT.read_text().count("page.screenshot(") == 1
