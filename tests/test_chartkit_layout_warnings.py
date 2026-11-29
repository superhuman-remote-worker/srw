"""``chartkit.save`` says what a reader would notice, so a chart in a report
needs no look of its own (canvas_native_visuals part 5, WP1)."""

from __future__ import annotations

import types
from pathlib import Path

import pytest

pytest.importorskip("matplotlib")

SCRIPT = (
    Path(__file__).resolve().parents[1]
    / "config"
    / "skills"
    / "charts"
    / "scripts"
    / "chartkit.py"
)


@pytest.fixture(scope="module")
def ck():
    # Executed from source, not imported: an import would leave a
    # __pycache__ in the skill folder, which must ship text only.
    module = types.ModuleType("chartkit_under_test")
    module.__file__ = str(SCRIPT)
    exec(
        compile(SCRIPT.read_text(encoding="utf-8"), str(SCRIPT), "exec"),
        module.__dict__,
    )
    module.use()
    return module


def test_overlapping_tick_labels_and_a_missing_title_are_warned(ck, tmp_path, capsys):
    fig, ax = ck.plt.subplots(figsize=(3, 2))
    ax.bar([f"Category number {i}" for i in range(12)], range(12))

    ck.save(fig, str(tmp_path / "crowded"))

    out = capsys.readouterr().out
    assert "WARNING: x tick labels overlap" in out
    assert "WARNING: the chart has no title" in out
    assert "no layout warnings" not in out
    assert (tmp_path / "crowded.svg").is_file() and (tmp_path / "crowded.png").is_file()


def test_overlapping_value_labels_are_warned(ck, tmp_path, capsys):
    fig, ax = ck.plt.subplots(figsize=(2, 2))
    bars = ax.bar([str(i) for i in range(20)], [1000 + i for i in range(20)])
    ck.label_bars(ax, bars)
    ax.set_title("Crowded")

    ck.save(fig, str(tmp_path / "labels"))

    assert "WARNING: labels overlap" in capsys.readouterr().out


def test_a_clean_chart_says_so(ck, tmp_path, capsys):
    fig, ax = ck.plt.subplots()
    bars = ax.bar(["Jan", "Feb", "Mar"], [3, 4, 5])
    ck.label_bars(ax, bars)
    ax.set_title("Sales grew in spring")

    ck.save(fig, str(tmp_path / "clean"))

    out = capsys.readouterr().out
    assert "WARNING" not in out
    assert out.strip().endswith("no layout warnings")
