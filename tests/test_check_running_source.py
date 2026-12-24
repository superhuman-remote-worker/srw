"""scripts/check-running-source.py names the files the k3d cluster lacks."""

import hashlib
import importlib.util
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "check_running_source", ROOT / "scripts/check-running-source.py"
)
check = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check)


@pytest.fixture
def tree(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    for name, text in {
        "src/agent/a.py": "a",
        "src/shared/b.py": "b",
        "config/c.yaml": "c",
        "src/agent/__pycache__/a.pyc": "x",
        "tests/t.py": "t",
    }.items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return tmp_path


def _listing(**files: str) -> str:
    return "".join(
        f"{hashlib.md5(text.encode()).hexdigest()}  {name}\n"
        for name, text in files.items()
    )


@pytest.fixture
def image(monkeypatch):
    """The cluster's side: what the agent image holds, and the calls made."""
    state = {"files": {}, "calls": []}
    real = check._run

    def run(command):
        if command[0] == "git":
            return real(command)
        state["calls"].append(command)
        if command[0] == "kubectl":
            assert "--context=k3d-srw" in command
            return "srw-registry:5000/srw-agent:tilt-1"
        return _listing(**state["files"])

    monkeypatch.setattr(check, "_run", run)
    return state


SAME = {"src/agent/a.py": "a", "src/shared/b.py": "b", "config/c.yaml": "c"}


def _main(tree):
    return check.main(["--tree", str(tree), "--only", "agent image"])


def test_the_same_source_passes(tree, image, capsys):
    image["files"] = SAME
    assert _main(tree) == 0
    assert "runs this tree" in capsys.readouterr().out
    # The image is read on the host, under the name the host pushed it with.
    assert "localhost:5005/srw-agent:tilt-1" in image["calls"][-1]


def test_every_kind_of_difference_is_named(tree, image, capsys):
    image["files"] = {**SAME, "src/agent/a.py": "older", "src/agent/gone.py": "g"}
    del image["files"]["config/c.yaml"]
    assert _main(tree) == 1
    out = capsys.readouterr().out
    assert "old there:     src/agent/a.py" in out
    assert "still there:   src/agent/gone.py" in out
    assert "missing there: config/c.yaml" in out
    assert "src/shared/b.py" not in out


def test_a_cluster_that_does_not_answer_is_not_reported_as_the_same(
    tree, monkeypatch, capsys
):
    def refuse(command):
        raise check.CannotLook("connection refused")

    monkeypatch.setattr(check, "_run", refuse)
    assert _main(tree) == 2
    assert "connection refused" in capsys.readouterr().err
