"""The Git restore paths carry the deprecation mark, and only the ones that
really rebuild a workspace from Git, or tell its agent so, log their use."""

from __future__ import annotations

import ast
import logging
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from shared.git_restore_deprecation import (
    GIT_RESTORE_DEPRECATION_MARK,
    GIT_RESTORE_PATHS,
    log_git_restore,
)

ROOT = Path(__file__).resolve().parent.parent

_FILES = {
    "src/orchestrator/services/ide_session.py",
    "src/orchestrator/services/container_provisioner.py",
    "src/orchestrator/services/job_controls.py",
    "src/orchestrator/services/job_workspace_runtime.py",
    "src/orchestrator/database/postgres.py",
    "src/agent/agent.py",
    "src/agent/core/workspace.py",
    "src/agent/api/persistent_session.py",
    "src/orchestrator/services/snapshot_service.py",
    "src/orchestrator/services/job_workspace_restore_record.py",
}


def _function_source(path: str, qualified: str) -> str:
    """The source lines of ``qualified`` (``Class.method`` or a bare name)
    in ``path``, from its ``def`` line to its last line."""
    text = (ROOT / path).read_text(encoding="utf-8")
    body = ast.parse(text).body
    node = None
    for name in qualified.split("."):
        node = next(
            (
                child
                for child in body
                if isinstance(
                    child, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)
                )
                and child.name == name
            ),
            None,
        )
        assert node is not None, f"{path}: {qualified} not found"
        body = node.body
    assert isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)), qualified
    lines = text.splitlines()
    return "\n".join(lines[node.lineno - 1 : node.end_lineno])


_IDS = [f"{path}::{symbol}" for path, symbol, _logs in GIT_RESTORE_PATHS]


@pytest.mark.parametrize(("path", "symbol", "logs"), GIT_RESTORE_PATHS, ids=_IDS)
def test_every_listed_symbol_carries_the_mark(path, symbol, logs):
    assert GIT_RESTORE_DEPRECATION_MARK in _function_source(path, symbol)


@pytest.mark.parametrize(("path", "symbol", "logs"), GIT_RESTORE_PATHS, ids=_IDS)
def test_every_logging_path_calls_the_helper(path, symbol, logs):
    assert ("log_git_restore(" in _function_source(path, symbol)) is logs


def test_the_list_covers_the_seventeen_paths():
    assert {path for path, _symbol, _logs in GIT_RESTORE_PATHS} == _FILES
    assert len(GIT_RESTORE_PATHS) >= 17


def test_log_line(caplog):
    with caplog.at_level(logging.WARNING, logger="shared.git_restore_deprecation"):
        log_git_restore("X.y", owner="j1")

    assert [(record.levelno, record.getMessage()) for record in caplog.records] == [
        (logging.WARNING, "git_restore_used path=X.y owner=j1")
    ]


def _git(*command: str, cwd: Path | None = None) -> None:
    done = subprocess.run(
        ["git", *command], cwd=cwd, capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr


@pytest.mark.skipif(shutil.which("git") is None, reason="git is not installed")
def test_a_first_start_logs_no_git_restore(tmp_path, monkeypatch, caplog):
    """A new job's workspace is cloned from its repository on every first
    start: that clone is not a restore, and it logs none."""
    from agent.core.workspace import WorkspaceManager, WorkspaceManagerConfig
    from tests._fs_backend import FilesystemTestBackend

    # Git confined to tmp_path: no user or system configuration.
    for key in [key for key in os.environ if key.startswith("GIT_")]:
        monkeypatch.delenv(key)
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))

    remote = tmp_path / "remote.git"
    seed = tmp_path / "seed"
    _git("init", "-q", "--bare", "-b", "main", str(remote))
    _git("init", "-q", "-b", "main", str(seed))
    (seed / "a.txt").write_text("a\n")
    _git("add", "a.txt", cwd=seed)
    author = ("-c", "user.name=t", "-c", "user.email=t@t")
    _git(*author, "commit", "-q", "-m", "one", cwd=seed)
    _git("remote", "add", "origin", str(remote), cwd=seed)
    _git("push", "-q", "origin", "main", cwd=seed)

    workspace = tmp_path / "workspace"
    workspace.mkdir()
    manager = WorkspaceManager(
        job_id="first-start",
        config=WorkspaceManagerConfig(
            structure=["archive/", "output/"],
            git_versioning=True,
            git_remote_url=str(remote),
        ),
        base_path=workspace,
        backend=FilesystemTestBackend(workspace),
    )

    with caplog.at_level(logging.DEBUG):
        manager.initialize()

    # The first start did clone the repository.
    assert (workspace / "a.txt").read_text() == "a\n"
    assert manager.git_manager is not None
    assert not [
        record for record in caplog.records if "git_restore_used" in record.getMessage()
    ]
