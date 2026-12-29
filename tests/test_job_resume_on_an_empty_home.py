"""A job that is resumed on an empty home goes on from Git.

The real agent functions (``UniversalAgent._setup_job_workspace``,
``WorkspaceManager``, ``GitManager``, ``PhaseSnapshotManager``) and real Git
repositories in a temporary directory. Only the SSH transport is replaced: the
backend runs the same shell commands in a local folder, and a clone that is cut
off is a real ``git`` that gets SIGKILL.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import signal
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from agent.agent import UniversalAgent
from agent.core.phase_snapshot import PhaseSnapshotManager
from tests._fs_backend import FilesystemTestBackend

pytestmark = pytest.mark.skipif(
    shutil.which("git") is None, reason="git is not installed"
)

JOB_ID = "a22e03da-0000-4000-8000-000000000001"
BRANCH = "job/a22e03da"
MARKER = ".git/srw-setup-unfinished"

CONTAINER_AND_VM = pytest.mark.parametrize("kind", ["sandbox", "vm"])
LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
IN_A_PROJECT = pytest.mark.parametrize(
    "project", [False, True], ids=["alone", "project"]
)


def git(cwd: Path, *args: str) -> str:
    done = subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args],
        cwd=cwd,
        capture_output=True,
        text=True,
    )
    assert done.returncode == 0, done.stderr
    return done.stdout


class AgentDied(BaseException):
    """The agent went together with the command it was running."""


class HomeBackend(FilesystemTestBackend):
    """The workspace's home as a local folder, with a real shell in it."""

    supports_shell = True

    def __init__(self, root: Path):
        super().__init__(root)
        self.kill_at: tuple[Path, dict[str, str]] | None = None
        self.crash_on_write: str | None = None

    def connect(self) -> None:
        pass

    def set_shell_owner_token(self, token) -> None:
        pass

    def claim_shell_owner(self) -> None:
        pass

    def write_file(self, path, content) -> None:
        if path == self.crash_on_write:
            raise AgentDied(path)
        super().write_file(path, content)

    def shell_run(self, command, timeout=None, tab_name="default", working_dir=None):
        cwd = Path(self.root, working_dir) if working_dir else Path(self.root)
        env = dict(os.environ)
        if self.kill_at is not None:
            env.update(self.kill_at[1])
        shell = subprocess.Popen(
            ["bash", "-c", command],
            cwd=cwd,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
        while self.kill_at is not None and shell.poll() is None:
            if self.kill_at[0].exists():
                os.killpg(shell.pid, signal.SIGKILL)
                shell.communicate()
                raise AgentDied(command)
            time.sleep(0.02)
        output, _ = shell.communicate(timeout=60)
        return f"Exit code: {shell.returncode}\n--- stdout ---\n{output}"


@pytest.fixture(autouse=True)
def git_of_its_own(tmp_path, monkeypatch):
    """Git without the configuration of this machine."""
    for key in [key for key in os.environ if key.startswith("GIT_")]:
        monkeypatch.delenv(key)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CEILING_DIRECTORIES", str(tmp_path))


@pytest.fixture
def work(tmp_path):
    """A clone that pushes to the job's repository, as an earlier run did."""
    work = tmp_path / "work"
    work.mkdir()
    git(work, "init", "-q", "-b", "main")
    (work / "README.md").write_text("job\n")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "init")
    git(work, "checkout", "-q", "-b", BRANCH)
    (work / ".srw_seeded").write_text("seeded\n")
    (work / "plan.md").write_text("plan, first\n")
    (work / "result.txt").write_text("work\n")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "phase 1")
    (work / "plan.md").write_text("plan, second\n")
    git(work, "commit", "-q", "-a", "-m", "phase 2")
    bare = tmp_path / "job-a22e03da.git"
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(bare))
    git(work, "remote", "add", "origin", f"file://{bare}")
    git(work, "push", "-q", "origin", "main", BRANCH)
    return work


@pytest.fixture
def remote(work):
    return git(work, "remote", "get-url", "origin").strip()


@pytest.fixture
def library(tmp_path):
    """A source repository of the project."""
    source = tmp_path / "library"
    source.mkdir()
    git(source, "init", "-q", "-b", "main")
    (source / "lib.py").write_text("lib\n")
    git(source, "add", "-A")
    git(source, "commit", "-q", "-m", "lib")
    return f"file://{source}"


@pytest.fixture
def home(tmp_path, monkeypatch):
    monkeypatch.setenv("WORKSPACE_PATH", str(tmp_path / "agent-pod"))
    root = tmp_path / "agent-host" / "workspace"
    root.mkdir(parents=True)
    return root


def hold_snapshot(tmp_path, files, *, phase=0):
    """The agent Pod ran the job before: its own disk has the phase snapshot."""
    folder = tmp_path / "agent-pod" / "phase_snapshots" / f"job_{JOB_ID}"
    folder = folder / f"phase_{phase}"
    for name, content in files.items():
        (folder / name).parent.mkdir(parents=True, exist_ok=True)
        (folder / name).write_text(content)
    (folder / "metadata.json").write_text(
        json.dumps(
            {
                "phase_number": phase,
                "is_strategic_phase": True,
                "iteration": 3,
                "message_count": 1,
                "timestamp": "2026-12-08T21:20:00+00:00",
            }
        )
    )
    return folder


def files_in(folder: Path) -> dict[str, str]:
    return {
        path.relative_to(folder).as_posix(): path.read_text()
        for path in sorted(folder.rglob("*"))
        if path.is_file() and ".git" not in path.relative_to(folder).parts
    }


class Setup:
    """One try to set the job's workspace up, by a new agent process."""

    def __init__(self, monkeypatch, home, remote, *, library=None):
        self._monkeypatch = monkeypatch
        self.home = home
        self.backend = HomeBackend(home)
        self.metadata = {"description": "x", "branch_name": BRANCH}
        if remote:
            self.metadata["git_remote_url"] = remote
        if library:
            self.metadata["repositories"] = [
                {"name": "lib", "role": "source", "repo_url": library}
            ]

    async def run(self, *, resume=True, kind="sandbox", lane="pinned"):
        patch = self._monkeypatch.setattr
        patch(
            "shared.runtime.core.backends.remote.RemoteBackend",
            lambda **_: self.backend,
        )
        patch("agent.agent._remote_workspace_authority", lambda *_, **__: {})
        patch("agent.core.workspace._CLONE_BACKOFF_SECONDS", (0.0, 0.0))
        self._monkeypatch.setenv("VM_MODE", "same-cluster")
        agent = UniversalAgent.__new__(UniversalAgent)
        agent._agent_seed_files = {}
        agent._job_metadata = self.metadata
        agent._resolved_instructions_md = None
        agent._worker_lease_token = 7 if lane == "stateless" else None
        agent.postgres_conn = None
        agent._workspace_manager = None
        agent._create_phase_llms = lambda: None
        agent._resolve_uploaded_instructions = AsyncMock(return_value=None)
        agent._hydrate_dispatched_config = AsyncMock(return_value=True)
        agent.config = SimpleNamespace(
            agent_id="a",
            llm=SimpleNamespace(model="test-model"),
            extra={},
            phase_settings=SimpleNamespace(min_todos=1, max_todos=20),
            workspace=SimpleNamespace(
                backend=kind,
                remote={"host": "workspace"},
                structure=["archive", "output"],
                git_versioning=True,
                initial_files={},
            ),
        )
        await agent._setup_job_workspace(JOB_ID, dict(self.metadata), resume=resume)
        return agent


def assert_goes_on_from_git(home):
    assert git(home, "rev-parse", "--abbrev-ref", "HEAD").strip() == BRANCH
    assert (home / "result.txt").read_text() == "work\n"
    assert (home / "plan.md").read_text() == "plan, second\n"
    assert not (home / MARKER).exists()
    assert not (home / ".git" / "index.lock").exists()
    assert [entry.name for entry in home.parent.iterdir()] == ["workspace"]


# --- A resume ---


@pytest.mark.asyncio
@CONTAINER_AND_VM
@LANES
@IN_A_PROJECT
@pytest.mark.parametrize("held", [False, True], ids=["new-pod", "same-pod"])
async def test_a_resume_on_an_empty_home_goes_on_from_git(
    tmp_path, monkeypatch, remote, library, home, kind, lane, project, held, caplog
):
    if held:
        hold_snapshot(
            tmp_path,
            {
                "plan.md": "plan, first\n",
                "todos.yaml": "todos: []\n",
                "archive/todos_phase_0.md": "done\n",
            },
        )
    folder = home.stat().st_ino
    setup = Setup(monkeypatch, home, remote, library=library if project else None)
    with caplog.at_level(logging.INFO):
        agent = await setup.run(kind=kind, lane=lane)

    assert_goes_on_from_git(home)
    # Shells and the IDE stand in this folder; it is the same one.
    assert home.stat().st_ino == folder
    assert agent._workspace_manager.git_manager is not None
    assert (home / "repos/lib/lib.py").exists() is project
    assert "workspace_init_path=clone" in caplog.text
    # The snapshot brings what Git does not have, and only that.
    assert (home / "todos.yaml").exists() is held
    assert (home / "archive/todos_phase_0.md").exists() is held
    # Its older plan is a commit of the repository: nothing is lost.
    assert "in no pushed commit" not in caplog.text


@pytest.mark.asyncio
async def test_a_seeded_home_without_git_is_kept(tmp_path, monkeypatch, remote, home):
    (home / ".srw_seeded").write_text("seeded\n")
    (home / "plan.md").write_text("the job's own plan\n")
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n"})

    await Setup(monkeypatch, home, remote).run()

    assert (home / "plan.md").read_text() == "the job's own plan\n"


@pytest.mark.asyncio
@CONTAINER_AND_VM
@LANES
async def test_an_empty_disk_without_a_repository_takes_the_snapshot(
    tmp_path, monkeypatch, home, kind, lane
):
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n", "todos.yaml": "todos: []\n"})

    await Setup(monkeypatch, home, None).run(kind=kind, lane=lane)

    assert (home / "plan.md").read_text() == "plan, first\n"
    assert (home / "todos.yaml").read_text() == "todos: []\n"


@pytest.mark.asyncio
async def test_a_kept_home_is_not_written_over_by_a_snapshot(
    tmp_path, monkeypatch, remote, home
):
    """The volume is still there. Its files are the job's latest, also when the
    repository came without the seeded marker."""
    git(home.parent, "clone", "-q", "--branch", BRANCH, remote, str(home))
    (home / ".srw_seeded").unlink()
    (home / "plan.md").write_text("plan, not committed yet\n")
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n", "todos.yaml": "todos: []\n"})

    await Setup(monkeypatch, home, remote).run()

    assert (home / "plan.md").read_text() == "plan, not committed yet\n"
    assert not (home / "todos.yaml").exists()


@pytest.mark.asyncio
@IN_A_PROJECT
@pytest.mark.parametrize("held", [False, True], ids=["new-pod", "same-pod"])
async def test_a_home_with_foreign_files_is_refused_untouched(
    tmp_path, monkeypatch, remote, library, home, project, held
):
    (home / "plan.md").write_text("somebody's plan\n")
    (home / "README.md").write_text("somebody's readme\n")
    (home / "notes").mkdir()
    (home / "notes/a.txt").write_text("a\n")
    before = files_in(home)
    if held:
        hold_snapshot(tmp_path, {"plan.md": "plan, first\n", "todos.yaml": "t\n"})

    setup = Setup(monkeypatch, home, remote, library=library if project else None)
    with pytest.raises(RuntimeError) as refused:
        await setup.run()

    assert_refused_untouched(home, before, refused, "README.md, plan.md")


def as_in_the_repository(home):
    (home / "result.txt").write_text("work\n")


def as_in_an_older_commit(home):
    (home / "plan.md").write_text("plan, first\n")


def empty_files(home):
    for name in ("result.txt", "a file"):
        (home / name).write_text("")


def a_folder_of_known_files(home):
    (home / "plan.md/deep/empty").mkdir(parents=True)
    (home / "plan.md/deep/a b.txt").write_text("work\n")


def the_same_link(home):
    (home / "link").symlink_to("result.txt")


@pytest.mark.asyncio
@IN_A_PROJECT
@pytest.mark.parametrize(
    "known",
    [
        as_in_the_repository,
        as_in_an_older_commit,
        empty_files,
        a_folder_of_known_files,
        the_same_link,
    ],
)
async def test_a_file_that_the_repository_has_is_not_in_the_way(
    monkeypatch, work, remote, library, home, project, known
):
    """The ``initialize`` steps of a VM template write their files again on every
    new VM, and the job pushed them long ago. Nothing is lost with them."""
    (work / "link").symlink_to("result.txt")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "a link")
    git(work, "push", "-q", "origin", BRANCH)
    known(home)
    (home / "beside.txt").write_text("somebody's\n")

    await Setup(monkeypatch, home, remote, library=library if project else None).run()

    assert_goes_on_from_git(home)
    assert (home / "link").is_symlink() and not (home / "plan.md").is_symlink()
    assert (home / "beside.txt").read_text() == "somebody's\n"
    assert git(home, "status", "--porcelain", "result.txt", "plan.md") == ""


@pytest.mark.asyncio
async def test_the_log_names_a_file_that_was_replaced(
    monkeypatch, remote, home, caplog
):
    """Somebody may have put an older version back on purpose."""
    as_in_an_older_commit(home)
    (home / "beside.txt").write_text("somebody's\n")

    with caplog.at_level(logging.INFO):
        await Setup(monkeypatch, home, remote).run()

    assert_goes_on_from_git(home)
    (line,) = [
        r
        for r in map(logging.LogRecord.getMessage, caplog.records)
        if "were replaced" in r
    ]
    assert "plan.md" in line and "beside.txt" not in line


@pytest.mark.asyncio
@pytest.mark.skipif(os.geteuid() == 0, reason="root may write everywhere")
async def test_a_refusal_after_some_files_were_replaced_claims_no_more_than_is_true(
    monkeypatch, work, remote, home, caplog
):
    (work / "docs").mkdir()
    (work / "docs/a.md").write_text("a\n")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "docs")
    git(work, "push", "-q", "origin", BRANCH)
    as_in_the_repository(home)
    (home / "docs").mkdir()
    (home / "docs/a.md").write_text("a\n")
    (home / "docs").chmod(0o555)
    try:
        with caplog.at_level(logging.INFO), pytest.raises(RuntimeError) as refused:
            await Setup(monkeypatch, home, remote).run()
    finally:
        (home / "docs").chmod(0o755)

    assert files_in(home) == {"docs/a.md": "a\n"}
    assert "Nothing was changed" not in str(refused.value)
    assert "workspace: docs/a.md. No file was lost" in str(refused.value)
    (line,) = [
        r
        for r in map(logging.LogRecord.getMessage, caplog.records)
        if "were replaced" in r
    ]
    assert "result.txt" in line and "docs/a.md" not in line

    await Setup(monkeypatch, home, remote).run()
    assert_goes_on_from_git(home)


@pytest.mark.asyncio
async def test_one_file_in_the_way_keeps_the_known_ones_too(monkeypatch, remote, home):
    (home / "result.txt").write_text("work\n")
    (home / "plan.md").write_text("somebody's plan\n")
    before = files_in(home)

    with pytest.raises(RuntimeError) as refused:
        await Setup(monkeypatch, home, remote).run()

    assert_refused_untouched(home, before, refused, "plan.md")


@pytest.mark.asyncio
@pytest.mark.skipif(os.geteuid() == 0, reason="root may write everywhere")
async def test_a_folder_that_cannot_be_written_does_not_count_as_checked_out(
    monkeypatch, work, remote, home
):
    """``git checkout`` ends with 0 when it could not write a file, on a full disk
    too, and the next commit would delete that file."""
    (work / "docs").mkdir()
    (work / "docs/a.md").write_text("a\n")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "docs")
    git(work, "push", "-q", "origin", BRANCH)
    (home / "docs").mkdir(mode=0o555)
    try:
        with pytest.raises(RuntimeError, match="could not be checked out"):
            await Setup(monkeypatch, home, remote).run()
        head = git(home, "rev-parse", "HEAD")
        assert (home / MARKER).read_text() == f"{head}refs/heads/{BRANCH}\n"
    finally:
        (home / "docs").chmod(0o755)

    await Setup(monkeypatch, home, remote).run()

    assert_goes_on_from_git(home)
    assert (home / "docs/a.md").read_text() == "a\n"


def assert_refused_untouched(home, before, refused, names):
    assert files_in(home) == before
    assert not (home / ".git").exists()
    assert [entry.name for entry in home.parent.iterdir()] == ["workspace"]
    assert f": {names}. " in str(refused.value)
    assert "Move them away" in str(refused.value)


def ignored_file(home):
    """Git writes over an ignored file without a word, if it may."""
    (home / ".gitignore").write_text("*.md\n")
    (home / "plan.md").write_text("somebody's plan\n")


def ignored_file_for_a_folder(home):
    (home / ".gitignore").write_text("/docs\n")
    (home / "docs").write_text("somebody's notes\n")


def ignored_folder_for_a_file(home):
    (home / ".gitignore").write_text("plan.md/a.txt\n")
    folder_for_a_file(home)


def link(home):
    (home / "plan.md").symlink_to("nowhere")


def a_file_somebody_shortened(home):
    (home / "plan.md").write_text("plan, sec")


def a_folder_with_one_new_file(home):
    folder_for_a_file(home)
    (home / "plan.md/b.txt").write_text("plan, first\n")


def file_for_a_folder(home):
    (home / "docs").write_text("somebody's notes\n")


def folder_for_a_file(home):
    (home / "plan.md").mkdir()
    (home / "plan.md/a.txt").write_text("somebody's\n")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "foreign, name",
    [
        (ignored_file, "plan.md"),
        (ignored_file_for_a_folder, "docs"),
        (ignored_folder_for_a_file, "plan.md/a.txt"),
        (file_for_a_folder, "docs"),
        (folder_for_a_file, "plan.md/a.txt"),
        (a_folder_with_one_new_file, "plan.md/a.txt"),
        (link, "plan.md"),
        (a_file_somebody_shortened, "plan.md"),
    ],
)
async def test_every_kind_of_file_in_the_way_is_refused(
    monkeypatch, work, remote, home, foreign, name
):
    (work / "docs").mkdir()
    (work / "docs/a.md").write_text("a\n")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "docs")
    git(work, "push", "-q", "origin", BRANCH)
    foreign(home)
    before = files_in(home)

    with pytest.raises(RuntimeError) as refused:
        await Setup(monkeypatch, home, remote).run()

    assert_refused_untouched(home, before, refused, name)


@pytest.mark.asyncio
@CONTAINER_AND_VM
@IN_A_PROJECT
@pytest.mark.parametrize("held", [False, True], ids=["new-pod", "same-pod"])
async def test_files_that_are_not_in_the_way_stay_beside_the_clone(
    tmp_path, monkeypatch, remote, library, home, kind, project, held
):
    """The ``initialize`` steps of a VM template and the worktree of a sub-job
    write into the root before the job's agent does."""
    (home / "data").mkdir()
    (home / "data/input.csv").write_text("1\n")
    (home / "worktrees/critic").mkdir(parents=True)
    (home / "archive").mkdir()
    (home / "archive/b.md").write_text("b\n")
    if held:
        hold_snapshot(tmp_path, {"todos.yaml": "t\n", "archive/a.md": "a\n"})

    setup = Setup(monkeypatch, home, remote, library=library if project else None)
    await setup.run(kind=kind)

    assert_goes_on_from_git(home)
    assert (home / "data/input.csv").read_text() == "1\n"
    assert (home / "worktrees/critic").is_dir()
    assert (home / "archive/b.md").read_text() == "b\n"
    assert (home / "archive/a.md").exists() is held
    assert (home / "repos/lib/lib.py").exists() is project


@pytest.mark.asyncio
async def test_a_snapshot_does_not_write_over_foreign_files_either(
    tmp_path, monkeypatch, remote, home
):
    """The repository does not answer, so Git cannot say what is in the way."""
    (home / "plan.md").write_text("somebody's plan\n")
    before = files_in(home)
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n"})

    with pytest.raises(RuntimeError) as refused:
        await Setup(monkeypatch, home, remote + "-gone").run()

    assert_refused_untouched(home, before, refused, "plan.md")


@pytest.mark.asyncio
async def test_what_the_snapshot_would_write_as_it_is_there_is_not_refused(
    tmp_path, monkeypatch, remote, home
):
    """The last try got this far while the repository was away. A file that the
    snapshot does not have is not touched either."""
    (home / "plan.md").write_text("plan, first\n")
    (home / "workspace.md").write_text("somebody's\n")
    (home / ".gitignore").write_text("somebody's\n")
    (home / "archive").mkdir()
    (home / "archive/a.md").write_text("one\ntwo\n")
    (home / "archive/b.md").write_text("somebody's\n")
    before = files_in(home)
    snapshot = hold_snapshot(
        tmp_path,
        {"plan.md": "plan, first\n", "todos.yaml": "t\n", "archive/a.md": ""},
    )
    (snapshot / "archive/a.md").write_bytes(b"one\r\ntwo\r\n")

    await Setup(monkeypatch, home, remote + "-gone").run()

    now = files_in(home)
    assert {name: now[name] for name in before} == before
    assert now["todos.yaml"] == "t\n"


@pytest.mark.asyncio
async def test_without_a_snapshot_the_files_of_a_home_are_in_nobodys_way(
    monkeypatch, remote, home
):
    for name in ("plan.md", ".gitignore"):
        (home / name).write_text("somebody's\n")
    before = files_in(home)

    await Setup(monkeypatch, home, remote + "-gone").run()

    now = files_in(home)
    assert {name: now[name] for name in before} == before


@pytest.mark.asyncio
async def test_a_file_in_the_archive_is_not_written_over_by_a_snapshot(
    tmp_path, monkeypatch, remote, home
):
    (home / "archive").mkdir()
    (home / "archive/a.md").write_text("somebody's\n")
    before = files_in(home)
    hold_snapshot(tmp_path, {"plan.md": "p\n", "archive/a.md": "a\n"})

    with pytest.raises(RuntimeError) as refused:
        await Setup(monkeypatch, home, remote + "-gone").run()

    assert_refused_untouched(home, before, refused, "archive/a.md")


@pytest.mark.asyncio
@IN_A_PROJECT
async def test_beside_other_files_an_unreachable_repository_is_as_on_an_empty_home(
    tmp_path, monkeypatch, remote, library, home, project
):
    (home / "data").mkdir()
    (home / "data/input.csv").write_text("1\n")
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n"})
    library = library if project else None
    setup = Setup(monkeypatch, home, remote + "-gone", library=library)

    if project:
        with pytest.raises(RuntimeError, match="Failed to clone job workspace repo"):
            await setup.run()
    else:
        await setup.run()
        assert (home / "plan.md").read_text() == "plan, first\n"
    assert (home / "data/input.csv").read_text() == "1\n"


@pytest.mark.asyncio
@IN_A_PROJECT
@pytest.mark.parametrize("resume", [True, False], ids=["resume", "first-start"])
async def test_a_file_that_is_saved_while_the_clone_runs_is_kept(
    tmp_path, monkeypatch, remote, library, home, project, resume
):
    """The IDE and shells are open in the root while the objects come."""
    hook = tmp_path / "save-a-file"
    hook.write_text(f'#!/bin/sh\necho "somebody\'s plan" > {home}/plan.md\nexec "$@"\n')
    hook.chmod(0o755)
    config = tmp_path / "gitconfig-save"
    config.write_text(f"[uploadpack]\n\tpackObjectsHook = {hook}\n")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    setup = Setup(monkeypatch, home, remote, library=library if project else None)

    if resume or project:
        with pytest.raises(RuntimeError) as refused:
            await setup.run(resume=resume)
        assert not (home / ".git").exists()
        assert resume is ("Move them away" in str(refused.value))
    else:
        await setup.run(resume=resume)

    assert (home / "plan.md").read_text() == "somebody's plan\n"
    assert not (home / "result.txt").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("how", [("rm", "-q"), ("rm", "-q", "--cached")])
async def test_a_file_that_was_deleted_in_git_does_not_come_back(
    tmp_path, monkeypatch, work, remote, home, how, caplog
):
    git(work, *how, "plan.md")
    git(work, "commit", "-q", "-m", "no plan any more")
    git(work, "push", "-q", "origin", BRANCH)
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n", "todos.yaml": "todos: []\n"})

    with caplog.at_level(logging.INFO):
        await Setup(monkeypatch, home, remote).run()

    assert not (home / "plan.md").exists()
    assert (home / "todos.yaml").read_text() == "todos: []\n"
    # The history has it, also where only Git was told to forget it.
    (line,) = [r.getMessage() for r in caplog.records if "left out" in r.getMessage()]
    assert "phase 0" in line and "plan.md" in line and "todos.yaml" not in line


def push_moved_plan(work):
    git(work, "mv", "plan.md", "old-plan.md")


def push_untracked_plan(work):
    git(work, "rm", "-q", "--cached", "plan.md")
    (work / ".gitignore").write_text("plan.md\n")


@pytest.mark.asyncio
@pytest.mark.parametrize("change", [push_moved_plan, push_untracked_plan])
async def test_a_file_that_was_written_after_its_deletion_in_git_comes_back(
    tmp_path, monkeypatch, work, remote, home, change, caplog
):
    """A commit took the path away, but this content was never pushed."""
    change(work)
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "no plan any more")
    git(work, "push", "-q", "origin", BRANCH)
    hold_snapshot(tmp_path, {"plan.md": "plan, third\n"})

    await Setup(monkeypatch, home, remote).run()

    assert (home / "plan.md").read_text() == "plan, third\n"
    assert "no pushed commit" not in caplog.text


def no_answer():
    return "Tab 'git' did not answer within 60 s"


def no_connection():
    raise TimeoutError()


@pytest.mark.asyncio
@pytest.mark.parametrize("silence", [no_answer, no_connection])
async def test_without_an_answer_from_git_nothing_is_left_out_or_claimed(
    tmp_path, monkeypatch, work, remote, home, silence, caplog
):
    git(work, "rm", "-q", "plan.md")
    (work / "todos.yaml").write_text("pushed\n")
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "no plan any more")
    git(work, "push", "-q", "origin", BRANCH)
    hold_snapshot(tmp_path, {"plan.md": "plan, second\n", "todos.yaml": "held\n"})
    setup = Setup(monkeypatch, home, remote)
    run = setup.backend.shell_run
    setup.backend.shell_run = lambda command, *args, **kwargs: (
        silence() if "cat-file -e" in command else run(command, *args, **kwargs)
    )

    await setup.run()

    assert (home / "plan.md").read_text() == "plan, second\n"
    assert (home / "todos.yaml").read_text() == "pushed\n"
    assert "no pushed commit" not in caplog.text
    (line,) = [r.getMessage() for r in caplog.records if "todos.yaml" in r.getMessage()]
    assert "could not be checked" in line and "phase 0" in line


@pytest.mark.asyncio
async def test_a_repository_without_a_commit_takes_every_file_of_the_snapshot(
    tmp_path, monkeypatch, home
):
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(tmp_path / "new.git"))
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n", "archive/a.md": "a\n"})

    await Setup(monkeypatch, home, f"file://{tmp_path / 'new.git'}").run()

    assert (home / "plan.md").read_text() == "plan, first\n"
    assert (home / "archive/a.md").read_text() == "a\n"


@pytest.mark.asyncio
async def test_a_file_of_the_snapshot_arrives_byte_by_byte(
    tmp_path, monkeypatch, remote, home
):
    folder = hold_snapshot(tmp_path, {"todos.yaml": ""})
    (folder / "todos.yaml").write_bytes(b"todos:\r\n- caf\xe9\r\n")

    await Setup(monkeypatch, home, remote).run()

    assert (home / "todos.yaml").read_bytes() == b"todos:\r\n- caf\xe9\r\n"


@pytest.mark.asyncio
async def test_a_version_that_was_never_pushed_is_named_in_the_log(
    tmp_path, monkeypatch, remote, home, caplog
):
    """The last push did not get through, so the snapshot has the newer plan.
    Git's stays in the tree; the log says where the other one is."""
    folder = hold_snapshot(tmp_path, {"plan.md": "plan, third\n"}, phase=3)

    with caplog.at_level(logging.WARNING):
        await Setup(monkeypatch, home, remote).run()

    assert_goes_on_from_git(home)
    (line,) = [r.getMessage() for r in caplog.records if "no pushed" in r.getMessage()]
    assert "phase 3" in line and "plan.md" in line and str(folder) in line
    assert (folder / "plan.md").read_text() == "plan, third\n"


# --- A crash in between ---


def kill_in_the_clone(tmp_path) -> tuple[Path, dict[str, str]]:
    """SIGKILL while the objects are still coming."""
    flag = tmp_path / "in-the-clone"
    hook = tmp_path / "hang-pack"
    hook.write_text(f"#!/bin/sh\n: > {flag}\nsleep 60\n")
    hook.chmod(0o755)
    config = tmp_path / "gitconfig-clone"
    config.write_text(f"[uploadpack]\n\tpackObjectsHook = {hook}\n")
    return flag, {"GIT_CONFIG_GLOBAL": str(config)}


def kill_in_the_checkout(tmp_path) -> tuple[Path, dict[str, str]]:
    """SIGKILL while the files are written: some are there, one in part."""
    flag = tmp_path / "in-the-checkout"
    smudge = tmp_path / "hang-smudge"
    smudge.write_text(f"#!/bin/sh\nhead -c 2\n: > {flag}\nsleep 60\n")
    smudge.chmod(0o755)
    attributes = tmp_path / "attributes"
    attributes.write_text("result.txt filter=hang\n")
    config = tmp_path / "gitconfig-checkout"
    config.write_text(
        f"[core]\n\tattributesFile = {attributes}\n"
        f'[filter "hang"]\n\tsmudge = {smudge}\n'
    )
    return flag, {"GIT_CONFIG_GLOBAL": str(config)}


KILLED = pytest.mark.parametrize("kill", [kill_in_the_clone, kill_in_the_checkout])


@pytest.mark.asyncio
@KILLED
@IN_A_PROJECT
@pytest.mark.parametrize("resume", [True, False], ids=["resume", "first-start"])
async def test_a_clone_that_was_killed_is_finished_by_the_next_try(
    tmp_path, monkeypatch, remote, library, home, kill, project, resume
):
    library = library if project else None
    hold_snapshot(tmp_path, {"todos.yaml": "todos: []\n"})
    first = Setup(monkeypatch, home, remote, library=library)
    first.backend.kill_at = kill(tmp_path)
    with pytest.raises(AgentDied):
        await first.run(resume=resume)
    assert first.backend.kill_at[0].exists()

    await Setup(monkeypatch, home, remote, library=library).run(resume=resume)

    assert_goes_on_from_git(home)
    assert (home / "repos/lib/lib.py").exists() is project
    assert (home / "todos.yaml").exists() is resume


@pytest.mark.asyncio
async def test_a_file_that_is_saved_right_before_the_checkout_is_kept(
    monkeypatch, remote, home
):
    """Too late for the look before the ``.git`` comes in: Git refuses. The
    next try must not take that for a checkout that was cut off."""
    setup = Setup(monkeypatch, home, remote)
    run = setup.backend.shell_run

    def save_a_file(command, *args, **kwargs):
        late = command.replace("&& mv -T", "&& echo mine > plan.md && mv -T", 1)
        assert late != command or "git clone" not in command
        return run(late, *args, **kwargs)

    setup.backend.shell_run = save_a_file
    for _ in range(2):
        with pytest.raises(RuntimeError) as refused:
            await setup.run()
        assert_refused_untouched(home, {"plan.md": "mine\n"}, refused, "plan.md")


@pytest.mark.asyncio
async def test_a_clone_is_refused_also_when_nobody_waits_for_its_answer(
    monkeypatch, remote, home
):
    """It took longer than one call, or the connection broke."""
    monkeypatch.setattr("agent.managers.git_manager._CLONE_POLL_INTERVAL_SECONDS", 0)
    (home / "plan.md").write_text("somebody's plan\n")
    before = files_in(home)
    setup = Setup(monkeypatch, home, remote)
    run, calls = setup.backend.shell_run, []

    def outlives_its_call(command, *args, **kwargs):
        calls.append(command)
        output = run(command, *args, **kwargs)
        if len(calls) > 1:
            return output
        assert "Exit code: 0" not in output and not (home / ".git").exists()
        return STILL_RUNNING

    setup.backend.shell_run = outlives_its_call

    with pytest.raises(RuntimeError) as refused:
        await setup.run()

    assert_refused_untouched(home, before, refused, "plan.md")


@pytest.mark.asyncio
async def test_a_file_in_the_way_is_found_in_every_language(
    tmp_path, monkeypatch, remote, home
):
    """A stand-in for a translated Git: this machine may have no other language."""
    real = shutil.which("git")
    folder = tmp_path / "bin"
    folder.mkdir()
    (folder / "git").write_text(
        f"""#!/bin/sh
out=$({real} "$@" 2>&1); rc=$?
[ "$LC_ALL" = C ] || out=$(printf '%s\\n' "$out" | sed 's/^error:/Fehler:/')
[ -z "$out" ] || printf '%s\\n' "$out"
exit $rc
"""
    )
    (folder / "git").chmod(0o755)
    monkeypatch.delenv("LC_ALL", raising=False)
    setup = Setup(monkeypatch, home, remote)
    run = setup.backend.shell_run

    def in_german(command, *args, **kwargs):
        late = command.replace("&& mv -T", "&& echo mine > plan.md && mv -T", 1)
        return run(f"PATH={folder}:$PATH; {late}", *args, **kwargs)

    setup.backend.shell_run = in_german
    with pytest.raises(RuntimeError) as refused:
        await setup.run()

    assert_refused_untouched(home, {"plan.md": "mine\n"}, refused, "plan.md")


async def die_in_the_checkout(tmp_path, monkeypatch, home, remote):
    first = Setup(monkeypatch, home, remote)
    first.backend.kill_at = kill_in_the_checkout(tmp_path)
    with pytest.raises(AgentDied):
        await first.run()
    assert not (home / ".git/index").exists()


BUSY = (
    "Tab 'git' has a previous command still running; your new command was NOT executed."
)
STILL_RUNNING = "Exit code: -1\n--- still running ---\nCommand on tab 'git' …"


@pytest.mark.asyncio
async def test_a_checkout_waits_for_the_command_an_earlier_agent_left_running(
    tmp_path, monkeypatch, remote, home
):
    monkeypatch.setattr("agent.managers.git_manager._CLONE_POLL_INTERVAL_SECONDS", 0)
    await die_in_the_checkout(tmp_path, monkeypatch, home, remote)
    setup = Setup(monkeypatch, home, remote)
    run, busy = setup.backend.shell_run, [BUSY, BUSY]
    setup.backend.shell_run = lambda *args, **kwargs: (
        busy.pop() if busy else run(*args, **kwargs)
    )

    await setup.run()

    assert_goes_on_from_git(home)


@pytest.mark.asyncio
async def test_a_damaged_clone_is_no_repository_without_a_commit(
    tmp_path, monkeypatch, work, remote, home
):
    """Taken for one, the next commit would delete every file of the job."""
    long = "a line of the job\n" * 500
    (work / "long.txt").write_text(long)
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "a long file")
    git(work, "push", "-q", "origin", BRANCH)
    await die_in_the_checkout(tmp_path, monkeypatch, home, remote)
    (home / ".git/refs/heads" / BRANCH).write_text("")

    with pytest.raises(RuntimeError, match="could not be checked out") as refused:
        await Setup(monkeypatch, home, remote).run()

    assert (home / MARKER).exists()
    # What a person can do, and that it works.
    assert "delete the folder .git and the file .srw_seeded" in str(refused.value)
    shutil.rmtree(home / ".git")
    (home / ".srw_seeded").unlink()
    # Git may have cut this one short: a full disk ends a file at a block.
    (home / "long.txt").write_text(long[:4096])
    await Setup(monkeypatch, home, remote).run()
    assert_goes_on_from_git(home)
    assert (home / "long.txt").read_text() == long


@pytest.mark.asyncio
async def test_a_file_that_is_staged_in_half_a_checkout_does_not_finish_it(
    tmp_path, monkeypatch, remote, home
):
    """The next commit would delete every file that is still missing."""
    await die_in_the_checkout(tmp_path, monkeypatch, home, remote)
    (home / ".git/index.lock").unlink(missing_ok=True)
    (home / "notes.txt").write_text("somebody's\n")
    git(home, "add", "notes.txt")
    assert (home / ".git/index").exists() and not (home / "result.txt").exists()

    await Setup(monkeypatch, home, remote).run()

    assert_goes_on_from_git(home)
    assert (home / "notes.txt").read_text() == "somebody's\n"


def commit_a_file(home):
    (home / "plan.md").write_text("somebody's plan\n")
    (home / "own.txt").write_text("somebody's\n")
    git(home, "add", "plan.md", "own.txt")
    git(home, "commit", "-q", "-m", "my plan")
    return git(home, "rev-parse", "HEAD").strip()


def commit_and_push(home):
    """What "Sync" in the IDE does: the upstream is no witness any more."""
    commit_a_file(home)
    git(home, "push", "-q", "origin", f"HEAD:{BRANCH}")
    assert git(home, "rev-parse", "HEAD") == git(home, "rev-parse", "@{u}")


def commit_without_an_upstream(home):
    git(home, "branch", "--unset-upstream")
    commit_a_file(home)


def commit_everything_with_a_file_cut_short(home):
    long = home / "long.txt"
    long.write_text(long.read_text()[:4096])
    git(home, "add", "-A")
    commit_a_file(home)


async def half_a_checkout(monkeypatch, work, remote, home, folder, library=None):
    """All files are there but the one in ``folder``. Returns the next resume."""
    (work / folder).mkdir()
    (work / folder / "ü *'a.md").write_text("a\n")
    (work / "long.txt").write_text("a line of the job\n" * 500)
    git(work, "add", "-A")
    git(work, "commit", "-q", "-m", "more files")
    git(work, "push", "-q", "origin", BRANCH)
    (home / folder).mkdir(mode=0o555)

    async def resume():
        await Setup(monkeypatch, home, remote, library=library).run()

    with pytest.raises(RuntimeError, match="could not be checked out"):
        await resume()
    assert not (home / ".git/index").exists()
    return resume


NOT_AS_ROOT = pytest.mark.skipif(os.geteuid() == 0, reason="root may write everywhere")


@pytest.mark.asyncio
@IN_A_PROJECT
@NOT_AS_ROOT
@pytest.mark.parametrize("folder", ["docs", "zz-last"])
@pytest.mark.parametrize(
    "act",
    [
        commit_a_file,
        commit_and_push,
        commit_without_an_upstream,
        commit_everything_with_a_file_cut_short,
    ],
)
async def test_a_commit_in_half_a_checkout_stays_and_the_files_come_back(
    tmp_path, monkeypatch, caplog, work, remote, library, home, project, folder, act
):
    """The commit has only the files that somebody staged, so for Git all the
    others are deleted, and a push deletes them on the branch."""
    resume = await half_a_checkout(
        monkeypatch, work, remote, home, folder, library if project else None
    )
    cloned = git(home, "rev-parse", "HEAD").strip()
    (home / folder).chmod(0o755)
    act(home)
    commit = git(home, "rev-parse", "HEAD")
    noted = (home / MARKER).read_text()
    os.link(home / MARKER, tmp_path / "mark")
    caplog.clear()

    await resume()

    assert git(home, "rev-parse", "HEAD", "--abbrev-ref", "HEAD") == (
        f"{commit}{BRANCH}\n"
    )
    assert not (home / MARKER).exists()
    # Never emptied: a cut there would leave a mark that says nothing.
    assert (tmp_path / "mark").read_text() == noted
    [warning] = [r for r in caplog.records if "these files are back" in r.getMessage()]
    assert warning.levelname == "WARNING"
    names = warning.getMessage().rsplit(": ", 1)[1].split(", ")
    cut = ["long.txt"] if act is commit_everything_with_a_file_cut_short else []
    assert names == sorted([f"{folder}/ü *'a.md", *cut])

    # What the job does next, and what somebody then gets from the repository.
    git(home, "add", "-A")
    git(home, "commit", "-q", "-m", "next")
    git(home, "push", "-q", "origin", f"HEAD:{BRANCH}")
    git(tmp_path, "clone", "-q", "-b", BRANCH, str(remote), "whole")
    for root in (home, tmp_path / "whole"):
        assert (root / "own.txt").read_text() == "somebody's\n"
        assert (root / "plan.md").read_text() == "somebody's plan\n"
    assert (
        git(
            tmp_path / "whole",
            "diff",
            "--name-status",
            "--diff-filter=DM",
            cloned,
            "HEAD",
        )
        == "M\tplan.md\n"
    )


@pytest.mark.asyncio
@NOT_AS_ROOT
async def test_files_that_cannot_be_brought_back_are_no_whole_checkout(
    monkeypatch, work, remote, home
):
    resume = await half_a_checkout(monkeypatch, work, remote, home, "docs")
    commit_a_file(home)
    commit = git(home, "rev-parse", "HEAD")

    with pytest.raises(RuntimeError, match="could not bring the missing files back"):
        await resume()
    assert git(home, "rev-parse", "HEAD") == commit and (home / MARKER).exists()

    (home / "docs").chmod(0o755)
    await resume()
    assert git(home, "rev-parse", "HEAD") == commit
    assert (home / "docs/ü *'a.md").read_text() == "a\n"


def leave_the_branch(home):
    """To the commit that was cloned, and on no branch, like ``git checkout``."""
    cloned = (home / MARKER).read_text().split()[0]
    git(home, "update-ref", "--no-deref", "HEAD", cloned)


def commit_on_another_branch(home):
    git(home, "branch", "other")
    git(home, "symbolic-ref", "HEAD", "refs/heads/other")
    return commit_a_file(home)


def commit_on_no_branch(home):
    leave_the_branch(home)
    return commit_a_file(home)


def commit_and_leave_the_branch(home):
    commit = commit_a_file(home)
    leave_the_branch(home)
    return commit


def commit_on_the_renamed_branch(home):
    git(home, "branch", "-m", "mine")
    return commit_a_file(home)


def rewrite_the_last_commit(home):
    (home / "own.txt").write_text("somebody's\n")
    git(home, "add", "own.txt")
    git(home, "commit", "-q", "--amend", "-m", "mine")
    return git(home, "rev-parse", "HEAD").strip()


@pytest.mark.asyncio
@NOT_AS_ROOT
@pytest.mark.parametrize(
    "act",
    [
        commit_on_another_branch,
        commit_on_no_branch,
        commit_and_leave_the_branch,
        commit_on_the_renamed_branch,
        rewrite_the_last_commit,
    ],
)
async def test_other_work_with_git_in_half_a_checkout_is_refused_and_kept(
    monkeypatch, work, remote, home, act
):
    resume = await half_a_checkout(monkeypatch, work, remote, home, "docs")
    (home / "docs").chmod(0o755)
    commit = act(home)
    refs = git(home, "rev-parse", "HEAD") + git(home, "for-each-ref")
    before = files_in(home)

    for _ in range(2):
        with pytest.raises(RuntimeError, match="No file was lost") as refused:
            await resume()
        assert git(home, "rev-parse", "HEAD") + git(home, "for-each-ref") == refs
        assert files_in(home) == before and (home / MARKER).exists()

    # The job has failed then: its workspace is saved and deleted, and the next
    # resume clones again.
    text = str(refused.value)
    assert f"({commit[:12]}) is in the saved files of this job" in text
    assert f"pushed to the branch {BRANCH}, revert it there first" in text
    assert "shell" not in text and "git " not in text

    # The guide, for a workspace that is still there.
    guide = (Path(__file__).parents[1] / "docs/troubleshooting.md").read_text()
    [commands] = re.findall(r"```bash\n(git branch kept-1\n.*?)```", guide, re.S)
    subprocess.run(["sh", "-c", commands], cwd=home)
    await resume()

    assert_goes_on_from_git(home)
    assert (home / "docs/ü *'a.md").read_text() == "a\n"
    kept = git(home, "for-each-ref", "--format=%(objectname)", "refs/heads/kept-*")
    assert commit in kept.split()


@pytest.mark.asyncio
async def test_half_a_checkout_is_finished_without_an_upstream(
    tmp_path, monkeypatch, remote, home
):
    """The clone wrote down which commit it is, so nothing else is asked."""
    await die_in_the_checkout(tmp_path, monkeypatch, home, remote)
    git(home, "branch", "--unset-upstream")

    await Setup(monkeypatch, home, remote).run()

    assert_goes_on_from_git(home)


@pytest.mark.asyncio
async def test_without_a_note_of_the_commit_half_a_checkout_is_refused(
    tmp_path, monkeypatch, remote, home
):
    await die_in_the_checkout(tmp_path, monkeypatch, home, remote)
    (home / MARKER).write_text("")

    with pytest.raises(RuntimeError, match="could not be checked out"):
        await Setup(monkeypatch, home, remote).run()

    assert (home / MARKER).read_text() == "" and not (home / "result.txt").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("running", [False, True], ids=["left", "in-use"])
async def test_a_lock_that_was_left_goes_away_before_the_job_goes_on(
    monkeypatch, remote, home, running
):
    """Killed in a Git command between the checkout and the end of the setup."""
    await Setup(monkeypatch, home, remote).run()
    (home / MARKER).write_text("done\n")
    lock = home / ".git/index.lock"
    lock.write_text("")
    somebody = running and subprocess.Popen(
        ["git", "cat-file", "--batch"], cwd=home, stdin=subprocess.PIPE
    )
    try:
        await Setup(monkeypatch, home, remote).run()
        assert lock.exists() == running
    finally:
        if somebody:
            somebody.communicate()

    if not running:
        git(home, "add", "-A")
        assert_goes_on_from_git(home)


def full_disk(tmp_path) -> dict[str, str]:
    """The checkout of ``result.txt`` fails, as on a full disk."""
    attributes = tmp_path / "attributes-full"
    attributes.write_text("result.txt filter=full\n")
    config = tmp_path / "gitconfig-full"
    config.write_text(
        f"[core]\n\tattributesFile = {attributes}\n"
        '[filter "full"]\n\tsmudge = false\n\trequired = true\n'
    )
    return {"GIT_CONFIG_GLOBAL": str(config)}


@pytest.mark.asyncio
@IN_A_PROJECT
@pytest.mark.parametrize("resume", [True, False], ids=["resume", "first-start"])
async def test_a_checkout_that_failed_does_not_count_as_finished(
    tmp_path, monkeypatch, remote, library, home, project, resume
):
    library = library if project else None
    with monkeypatch.context() as full:
        full.setenv(*full_disk(tmp_path).popitem())
        with pytest.raises(RuntimeError):
            await Setup(monkeypatch, home, remote, library=library).run(resume=resume)
    assert (home / MARKER).exists()

    await Setup(monkeypatch, home, remote, library=library).run(resume=resume)

    assert_goes_on_from_git(home)


@pytest.mark.asyncio
@IN_A_PROJECT
async def test_a_long_clone_whose_checkout_failed_is_finished_after_the_wait(
    tmp_path, monkeypatch, remote, library, home, project
):
    monkeypatch.setattr("agent.managers.git_manager._CLONE_POLL_INTERVAL_SECONDS", 0)
    setup = Setup(monkeypatch, home, remote, library=library if project else None)
    run, calls = setup.backend.shell_run, []

    def outlives_its_call(command, *args, **kwargs):
        calls.append(command)
        if len(calls) > 1:
            return run(command, *args, **kwargs)
        with monkeypatch.context() as full:
            full.setenv(*full_disk(tmp_path).popitem())
            assert "Exit code: 0" not in run(command, *args, **kwargs)
        return STILL_RUNNING

    setup.backend.shell_run = outlives_its_call

    await setup.run()

    assert_goes_on_from_git(home)


@pytest.mark.asyncio
async def test_a_crash_between_the_clone_and_the_snapshot_is_finished(
    tmp_path, monkeypatch, remote, home
):
    hold_snapshot(
        tmp_path,
        {"plan.md": "plan, first\n", "todos.yaml": "t\n", "archive/a.md": "a\n"},
    )
    first = Setup(monkeypatch, home, remote)
    first.backend.crash_on_write = "archive/a.md"
    with pytest.raises(AgentDied):
        await first.run()
    assert not (home / "archive/a.md").exists()

    await Setup(monkeypatch, home, remote).run()

    assert_goes_on_from_git(home)
    assert (home / "todos.yaml").read_text() == "t\n"
    assert (home / "archive/a.md").read_text() == "a\n"


@pytest.mark.asyncio
async def test_a_source_repository_that_was_cloned_in_part_is_cloned_again(
    tmp_path, monkeypatch, remote, library, home
):
    first = Setup(monkeypatch, home, remote, library=library)
    kill = kill_in_the_clone(tmp_path)
    run = first.backend.shell_run

    def die_in_the_second_clone(command, *args, **kwargs):
        if "repos/lib" in command:
            first.backend.kill_at = kill
        return run(command, *args, **kwargs)

    first.backend.shell_run = die_in_the_second_clone
    with pytest.raises(AgentDied):
        await first.run()
    assert not (home / "repos/lib").exists()

    await Setup(monkeypatch, home, remote, library=library).run()

    assert_goes_on_from_git(home)
    assert (home / "repos/lib/lib.py").read_text() == "lib\n"
    assert os.listdir(home / "repos") == ["lib"]


@pytest.mark.asyncio
async def test_files_in_an_empty_source_repository_are_kept(
    tmp_path, monkeypatch, remote, library, home
):
    """Its clone has no index either, and somebody put files into it before the
    setup was finished."""
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(tmp_path / "empty.git"))
    empty = {
        "name": "empty",
        "role": "source",
        "repo_url": f"file://{tmp_path / 'empty.git'}",
    }

    def setup():
        one = Setup(monkeypatch, home, remote, library=library)
        one.metadata["repositories"].insert(0, empty)
        return one

    first = setup()
    run = first.backend.shell_run

    def die_in_the_library(command, *args, **kwargs):
        if "repos/lib" in command or ".lib." in command:
            raise AgentDied(command)
        return run(command, *args, **kwargs)

    first.backend.shell_run = die_in_the_library
    with pytest.raises(AgentDied):
        await first.run()
    (home / "repos/empty/notes.txt").write_text("somebody's notes\n")

    await setup().run()

    assert_goes_on_from_git(home)
    assert (home / "repos/empty/notes.txt").read_text() == "somebody's notes\n"
    assert (home / "repos/lib/lib.py").read_text() == "lib\n"


# --- A first start ---


@pytest.mark.asyncio
@CONTAINER_AND_VM
@LANES
@IN_A_PROJECT
async def test_a_first_start_clones_and_takes_no_snapshot(
    tmp_path, monkeypatch, remote, library, home, kind, lane, project, caplog
):
    hold_snapshot(tmp_path, {"todos.yaml": "todos: []\n"})
    setup = Setup(monkeypatch, home, remote, library=library if project else None)

    await setup.run(resume=False, kind=kind, lane=lane)

    assert_goes_on_from_git(home)
    assert not (home / "todos.yaml").exists()
    assert "git_restore_used" not in caplog.text


@pytest.mark.asyncio
async def test_the_branch_may_be_missing_in_the_repository(monkeypatch, remote, home):
    """Provisioning can fail to create the branch and still name it."""
    setup = Setup(monkeypatch, home, remote)
    setup.metadata["branch_name"] = "job/never-made"
    await setup.run()
    assert git(home, "rev-parse", "--abbrev-ref", "HEAD").strip() == "job/never-made"
    assert (home / "README.md").exists()


@pytest.mark.asyncio
async def test_a_repository_without_a_commit(tmp_path, monkeypatch, home):
    git(tmp_path, "init", "-q", "--bare", "-b", "main", str(tmp_path / "new.git"))
    setup = Setup(monkeypatch, home, f"file://{tmp_path / 'new.git'}")
    await setup.run()
    assert (home / ".git").is_dir()
    assert not (home / MARKER).exists()


# --- The later recovery of a failed job (pinned lane) ---


async def resume_from_snapshot(agent):
    agent._graph = SimpleNamespace(
        aget_state=AsyncMock(return_value=SimpleNamespace(values={"a": 1}))
    )
    config = {"configurable": {"thread_id": JOB_ID}}
    snapshots = PhaseSnapshotManager(
        JOB_ID, workspace_backend=agent._workspace_manager.backend
    )
    return await agent._resume_from_snapshot(
        JOB_ID, snapshots, JOB_ID, config, None, {}
    )


@pytest.mark.asyncio
async def test_after_a_clone_the_recovery_restores_the_checkpoint_only(
    tmp_path, monkeypatch, remote, home
):
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n", "checkpoint.db": "cp"})
    agent = await Setup(monkeypatch, home, remote).run()

    graph_input, _, _ = await resume_from_snapshot(agent)

    assert graph_input is None
    checkpoint = tmp_path / "agent-pod" / "checkpoints" / f"job_{JOB_ID}.db"
    assert checkpoint.read_text() == "cp"
    assert_goes_on_from_git(home)


@pytest.mark.asyncio
async def test_on_a_kept_home_the_recovery_goes_back_to_the_phase(
    tmp_path, monkeypatch, remote, home
):
    git(home.parent, "clone", "-q", "--branch", BRANCH, remote, str(home))
    hold_snapshot(tmp_path, {"plan.md": "plan, first\n"})
    agent = await Setup(monkeypatch, home, remote).run()

    await resume_from_snapshot(agent)

    assert (home / "plan.md").read_text() == "plan, first\n"
