"""Safety contract of the local session search gate (vault session_search.md,
WP 5; never run here)."""

from __future__ import annotations

import importlib.util
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-session-search-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_session_search_gate", _SCRIPT)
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
        ["--gate-id", "lvg-01234567"],
        ["--gate-id", "ssg-0'; DROP"],
        ["--cockpit", "/nowhere"],
    ],
)
def test_refuses_anything_outside_the_local_disposable_boundary(argv, no_cluster):
    assert gate.main(argv) == 2


def test_without_run_it_prints_what_it_would_do(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert "touches nothing" in out
    assert gate.LOCAL_CONFIRMATION in out


def _gate() -> gate.Gate:
    return gate.Gate(gate.parser().parse_args(["--gate-id", "ssg-01234567"]))


def test_cleanup_goes_on_after_a_failed_step(monkeypatch):
    run = _gate()
    run.threads, run.people = ["t-1"], {"u": {"id": "u-1"}}
    run.view_mode = "me"
    done: list[str] = []

    def psql(sql: str) -> str:
        done.append(sql)
        if "FROM threads" in sql:
            raise RuntimeError("no")
        return ""

    monkeypatch.setattr(run, "psql", psql)
    monkeypatch.setattr(run, "set_view", done.append)
    run.cleanup()
    assert done[0] == "me"
    assert "DELETE FROM auth_tokens WHERE user_id IN ('u-1')" in done[2]
    assert "is_approved = false" in done[3]
    assert [ok for _, ok in run.results] == [False]


def test_cleanup_deletes_nothing_when_nothing_was_made(monkeypatch):
    run = _gate()
    monkeypatch.setattr(run, "psql", lambda sql: pytest.fail(sql))
    monkeypatch.setattr(run, "set_view", lambda mode: pytest.fail(mode))
    run.cleanup()
