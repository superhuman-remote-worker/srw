"""Safety contract and readers of the local Canvas charts gate
(vault canvas_native_visuals.md, "Live check"; never run here)."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-canvas-visuals-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_canvas_visuals_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)


@pytest.fixture
def no_cluster(monkeypatch):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "k3d-other"],
        ["--namespace", "default"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
        ["--gate-id", "cfc-0123456789"],
        ["--gate-id", "cvg-xyz"],
        ["--container-model", "bad model; rm -rf /"],
        ["--virtual-model", "bad model; rm -rf /"],
        ["--user", "Robert'); DROP"],
        ["--turn-timeout", "5"],
        ["--sweep"],
        ["--run", "--confirm", gate.LOCAL_CONFIRMATION, "--sweep"],
    ],
)
def test_refuses_anything_outside_the_local_disposable_boundary(argv, no_cluster):
    assert gate.main(argv) == 2


def test_dry_run_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    for step in (
        "preflight",
        "sessions",
        "chart",
        "browser (container)",
        "number / define",
        "refine",
        "edited (container)",
        "busy (container)",
        "cleanup",
    ):
        assert f"  - {step}:" in out


def test_the_served_files_exist_and_carry_their_markers():
    for path in gate.SERVED:
        assert (ROOT / path).is_file(), path
    for path, marker in gate.AGENT_SERVED.items():
        assert marker in (ROOT / path).read_text(), path


def test_the_template_and_the_floor_are_the_ones_the_product_names():
    from shared.runtime.core.loader import CANVAS_VISUALS_FLOOR

    assert CANVAS_VISUALS_FLOOR.startswith(gate.FLOOR_TAG)
    assert (ROOT / "config" / gate.TEMPLATE).is_file()
    assert gate.STAMP_META.split('"')[1] == "srw-canvas-page"


@pytest.mark.parametrize("script", ["EDIT_SCRIPT", "NOTES_SCRIPT"])
def test_the_shell_scripts_parse(script):
    subprocess.run(["sh", "-n", "-c", getattr(gate, script)], check=True)


def test_the_edit_script_appends_to_the_page_and_names_it(tmp_path):
    page = tmp_path / "ws" / "output" / "charts" / "lunch.html"
    page.parent.mkdir(parents=True)
    page.write_text("<html></html>")
    script = gate.EDIT_SCRIPT.replace("find / ", f"find {tmp_path} ")
    out = subprocess.run(
        ["sh", "-c", script, "gate", "output/charts/lunch.html", gate.USER_EDIT],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert out.strip() == str(page)
    assert page.read_text().endswith(f"\n{gate.USER_EDIT}\n")


def test_set_canvas_calls_are_read_from_the_responses():
    responses = [
        {"content": "Lunch fell by a quarter.", "tool_calls": []},
        {
            "content": "",
            "tool_calls": [
                {"id": "a", "name": "use_skill", "args": {"name": "charts"}},
                {
                    "id": "b",
                    "name": "set_canvas",
                    "args": {"path": "output/charts/lunch.html", "data": {"x": [1]}},
                },
            ],
        },
        {
            "content": "",
            "tool_calls": [{"id": "c", "name": "set_canvas", "args": "{}"}],
        },
    ]
    calls = gate.tool_calls(responses, "set_canvas")
    assert [c["id"] for c in calls] == ["b", "c"]
    assert calls[0]["args"]["path"] == "output/charts/lunch.html"
    assert calls[1]["args"] == {}


def test_tool_results_are_read_by_call_id():
    request = {
        "messages": [
            {"role": "user", "content": "hi"},
            {"role": "tool", "tool_call_id": "b", "content": '{"page_written": "x"}'},
            {"role": "tool", "tool_call_id": "c", "content": [{"type": "text"}]},
        ]
    }
    results = gate.tool_results(request)
    assert results["b"] == '{"page_written": "x"}'
    assert json.loads(results["c"]) == [{"type": "text"}]


def test_the_answer_joins_text_and_text_blocks():
    responses = [
        {"content": "Lunch fell from 37.6 to 27.9."},
        {"content": [{"type": "text", "text": "The chart is on the Canvas."}]},
        {"content": ""},
    ]
    assert gate.answer_text(responses) == (
        "Lunch fell from 37.6 to 27.9.\nThe chart is on the Canvas."
    )


@pytest.mark.parametrize(
    ("text", "drawn"),
    [
        (
            '{"source_type": "workspace_file", "page_written": "output/charts/a.html"}',
            True,
        ),
        ('{"source_type": "workspace_file", "path": "notes.md"}', False),
        ("Error: the page was changed since set_canvas wrote it", False),
        ("error: template needs data", False),
        ('{"error": "canvas_svg_unsupported"}', False),
        ("{'canvas_id': 'main', 'page_written': 'output/charts/a.html'}", True),
        ("{'error': 'canvas_svg_unsupported'}", False),
        ("", False),
    ],
)
def test_a_drawn_page_is_told_from_a_refusal(text, drawn):
    assert gate.drew_page(text) is drawn


def test_the_canvas_path_is_read_from_the_source():
    assert (
        gate.canvas_path({"type": "workspace_file", "path": "./notes.md"}) == "notes.md"
    )
    assert (
        gate.canvas_path('{"path": "output/charts/a.html"}') == "output/charts/a.html"
    )
    assert gate.canvas_path({"type": "browser"}) == ""
    assert gate.canvas_path("not json") == ""


def test_numbers_are_found_in_either_notation():
    assert gate.mentions_number("July: 27.1 covers", "27.1")
    assert gate.mentions_number("Juli: 27,1 Gedecke", "27.1")
    assert not gate.mentions_number("July: 27 covers", "27.1")
