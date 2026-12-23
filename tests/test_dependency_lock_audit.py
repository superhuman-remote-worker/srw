"""The audit of what the images install (scripts/audit_dependency_locks.py)."""

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "audit_dependency_locks", ROOT / "scripts/audit_dependency_locks.py"
)
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)
locks = audit.locks

# Records the requirements it was given and reports a finding for "badpkg".
FAKE_PIP_AUDIT = """#!{python}
import pathlib, sys
arguments = sys.argv[1:]
requirements = pathlib.Path(arguments[arguments.index("--requirement") + 1])
pathlib.Path("{seen}", requirements.name).write_text(
    requirements.read_text() + "#" + " ".join(arguments)
)
sys.exit(1 if "badpkg==" in requirements.read_text() else 0)
"""


@pytest.fixture
def pip_audit(tmp_path, monkeypatch):
    seen = tmp_path / "seen"
    seen.mkdir()
    fake = tmp_path / "bin" / "pip-audit"
    fake.parent.mkdir()
    fake.write_text(FAKE_PIP_AUDIT.format(python=sys.executable, seen=seen))
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{fake.parent}{os.pathsep}{os.environ['PATH']}")
    return seen


def test_every_lock_is_audited_with_the_given_ignores(pip_audit):
    assert audit.main(["--ignore-vuln", "PYSEC-2026-4403"]) == 0

    assert {path.stem for path in pip_audit.iterdir()} == set(locks.ROLES)
    for role in locks.ROLES:
        text = (pip_audit / f"{role}.txt").read_text()
        pins, _ = audit.audited_pins(role)
        assert text.splitlines()[:-1] == [f"{n}=={v}" for n, v in pins.items()]
        assert text.endswith("--ignore-vuln PYSEC-2026-4403")


def test_a_finding_in_one_lock_fails_the_audit_and_names_the_role(
    pip_audit, monkeypatch, capsys
):
    real = locks.pinned_versions
    monkeypatch.setattr(
        locks,
        "pinned_versions",
        lambda path: {
            **real(path),
            **({"badpkg": "1.0"} if "vm-controller" in path.name else {}),
        },
    )
    assert audit.main([]) == 1
    assert "lock audit failed: vm-controller\n" in capsys.readouterr().err


@pytest.mark.parametrize("holder_version, held", [("1.0", ["slow"]), ("1.1", [])])
def test_a_held_back_pin_is_audited_again_once_its_holder_moves(
    tmp_path, monkeypatch, holder_version, held
):
    monkeypatch.setattr(
        audit, "HELD_BACK", {"vm-controller": {"slow": ("holder", "1.0")}}
    )
    lock = tmp_path / locks.paths("vm-controller")[1]
    lock.parent.mkdir(parents=True)
    lock.write_text(f"holder=={holder_version}\nslow==2.0\n")

    pins, held_back = audit.audited_pins("vm-controller", tmp_path)
    assert held_back == held
    assert ("slow" in pins) is (not held)


def test_the_held_back_table_names_pins_the_locks_really_have():
    """An entry that no longer applies is removed, not left behind."""
    for role, entries in audit.HELD_BACK.items():
        assert audit.audited_pins(role)[1] == list(entries)


@pytest.mark.parametrize("workflow", ["develop.yml", "main.yml"])
def test_both_workflows_run_the_audit_in_the_blocking_job(workflow):
    jobs = yaml.safe_load((ROOT / ".github/workflows" / workflow).read_text())["jobs"]
    runs = [step.get("run", "") for step in jobs["dependency-audit"]["steps"]]
    assert sum("scripts/audit_dependency_locks.py" in run for run in runs) == 1


def test_the_script_runs_as_ci_starts_it(pip_audit):
    """CI sets PYTHONSAFEPATH, which hides a script's neighbours from it."""
    result = subprocess.run(
        [sys.executable, "scripts/audit_dependency_locks.py"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env={**os.environ, "PYTHONSAFEPATH": "1"},
    )
    assert result.returncode == 0, result.stderr
