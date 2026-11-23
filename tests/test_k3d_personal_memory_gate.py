"""Safety contract of the local k3d gate for personal memory
(``scripts/k3d-personal-memory-gate.py``; never run here)."""

from __future__ import annotations

import importlib.util
import re
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-personal-memory-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_personal_memory_gate", _SCRIPT)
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
        [*CONFIRMED, "--admin", "x'; DROP TABLE users; --"],
        [*CONFIRMED, "--colleague", "../srw-admin"],
        [*CONFIRMED, "--gate-id", "pmg-nothex!"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    assert "squat" in capsys.readouterr().out


def test_sql_values_are_quoted_and_nul_is_refused():
    assert gate.sql_literal("o'neil") == "'o''neil'"
    with pytest.raises(ValueError):
        gate.sql_literal("a\x00b")


def test_setup_writes_hashes_only_and_an_unapproved_user():
    sql = gate.setup_sql(
        "pmg-0123abcd",
        user_id="u",
        project_id="p",
        sub="s",
        email="pmg-0123abcd-new@example.invalid",
        login="pmg-0123abcd-new",
        admin_email="admin@localhost",
        digests={"owner": "a" * 64, "admin": "b" * 64},
    )
    # A token is ``ak_`` and 43 URL-safe characters; only its hash is written.
    assert not re.search(r"ak_[A-Za-z0-9_-]{20,}", sql)
    assert "'" + "a" * 64 + "'" in sql
    assert ", false, 'p');" in sql, "the user starts unapproved"
    assert "is_default) VALUES ('p'" in sql and "true);" in sql


def test_cleanup_revokes_the_runs_tokens_and_suspends_the_user():
    sql = gate.cleanup_sql("pmg-0123abcd", "u")
    assert "name LIKE 'pmg-0123abcd-%'" in sql
    assert "is_approved = false WHERE id = 'u'" in sql
