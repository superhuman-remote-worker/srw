"""Which copy of a job's files a resume starts from, for every resume source.

``UniversalAgent._setup_job_workspace`` finds a resumed job's workspace in one
of these states: the volume is there, the volume is empty and the job has a
repository, or a VM disk is empty and there is no repository. The agent that
takes the job may still hold a phase snapshot of it. What the job pushed wins
over that snapshot; the snapshot only adds what the clone does not have, and it
never takes the graph checkpoint back.
"""

import subprocess
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from agent.agent import UniversalAgent
from agent.core.backends.seed import SEEDED_MARKER
from agent.core.phase_snapshot import PhaseSnapshotManager
from agent.graph import hydrate_todo_manager_from_state
from shared.runtime.core.loader import load_agent_config_from_dict
from tests._fs_backend import FilesystemTestBackend

JOB = "a22e03da-0000-4000-8000-000000000001"
BRANCH = "job/a22e03da"
PUSHED = {
    "plan.md": "plan as pushed\n",
    "todos.yaml": "todos: [as pushed]\n",
    "workspace.md": "notes as pushed\n",
    "archive/todos_phase_0_strategic.md": "archive as pushed\n",
    "output/report.md": "the report\n",
    SEEDED_MARKER: "seeded\n",
}


class ShellBackend(FilesystemTestBackend):
    """A workspace whose shell runs here, with the remote shell's output format."""

    supports_shell = True

    def connect(self):
        pass

    def shell_run(self, command, timeout=None, tab_name="default", working_dir=None):
        result = subprocess.run(
            command,
            shell=True,
            cwd=self.root_path / (working_dir or ""),
            capture_output=True,
            text=True,
        )
        body = result.stdout + result.stderr
        return f"Exit code: {result.returncode}\n--- stdout ---\n{body}"

    def _exec(self, command, timeout=None):
        return self.shell_run(command)


def _git(*args, cwd):
    subprocess.run(
        ["git", "-c", "user.name=t", "-c", "user.email=t@t", *args],
        cwd=cwd,
        check=True,
        capture_output=True,
    )


def _write(root: Path, files):
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


@pytest.fixture
def agent_disk(tmp_path, monkeypatch):
    """The agent Pod's own disk: checkpoints and phase snapshots."""
    disk = tmp_path / "agent"
    disk.mkdir()
    monkeypatch.setenv("WORKSPACE_PATH", str(disk))
    monkeypatch.setattr("agent.core.workspace._CLONE_BACKOFF_SECONDS", (0.0, 0.0))
    return disk


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    """The workspace's disk, empty until a test fills it."""
    root = tmp_path / "volume"
    root.mkdir()
    monkeypatch.setattr(
        "shared.runtime.core.backends.remote.RemoteBackend",
        lambda **kwargs: ShellBackend(root),
    )
    return root


@pytest.fixture
def repo(tmp_path):
    """The job's repository, holding what the job pushed last."""
    bare = tmp_path / "job-a22e03da.git"
    _git("init", "--bare", "-b", "main", str(bare), cwd=tmp_path)
    work = tmp_path / "pushed"
    _git("clone", str(bare), str(work), cwd=tmp_path)
    _git("checkout", "-b", BRANCH, cwd=work)
    _write(work, PUSHED)
    _git("add", "-A", "-f", cwd=work)
    _git("commit", "-m", "work", cwd=work)
    _git("push", "origin", BRANCH, cwd=work)
    return bare


def _hold_snapshot(agent_disk, tmp_path, files=None, phase=1):
    """Give this agent Pod a phase snapshot of the job, and a newer checkpoint."""
    source = tmp_path / "at-the-phase-boundary"
    _write(
        source,
        files
        or {
            "plan.md": "plan at the boundary\n",
            "todos.yaml": "todos: [at the boundary]\n",
            "workspace.md": "notes at the boundary\n",
            "archive/todos_phase_0_strategic.md": "archive at the boundary\n",
            "archive/todos_phase_1_tactical.md": "only on the agent\n",
        },
    )
    checkpoint = agent_disk / "checkpoints" / f"job_{JOB}.db"
    checkpoint.parent.mkdir(exist_ok=True)
    checkpoint.write_bytes(b"checkpoint at the boundary")
    PhaseSnapshotManager(JOB, workspace_backend=ShellBackend(source)).create_snapshot(
        phase_number=phase, iteration=3
    )
    checkpoint.write_bytes(b"checkpoint now")
    return checkpoint


async def _resume(repo_url=None, repositories=None):
    agent = UniversalAgent.__new__(UniversalAgent)
    agent.config = load_agent_config_from_dict(
        {
            "agent_id": "a",
            "display_name": "A",
            "llm": {"model": "test-model"},
            "workspace": {
                "backend": "sandbox",
                "remote": {"host": "workspace"},
                "structure": ["archive/", "output/"],
            },
        }
    )
    agent.postgres_conn = None
    agent._worker_lease_token = None
    agent._workspace_manager = None
    agent._resolve_uploaded_instructions = AsyncMock(return_value=None)
    metadata = {
        "workspace_provisioner": "docker",
        "git_remote_url": str(repo_url) if repo_url else None,
        "branch_name": BRANCH,
        "repositories": repositories,
    }
    await agent._setup_job_workspace(JOB, metadata, resume=True)
    return agent


def _files(root: Path):
    return {
        str(path.relative_to(root)): path.read_text()
        for path in root.rglob("*")
        if path.is_file() and ".git" not in path.relative_to(root).parts
    }


def _intact_volume(workspace, repo):
    """A volume that is ahead of both the repository and the snapshot."""
    _git("clone", "-b", BRANCH, str(repo), str(workspace), cwd=workspace.parent)
    _write(workspace, {"plan.md": "plan as edited since\n"})


class TestResumeSources:
    @pytest.mark.asyncio
    async def test_same_pod_with_the_volume(
        self, agent_disk, workspace, repo, tmp_path
    ):
        checkpoint = _hold_snapshot(agent_disk, tmp_path)
        _intact_volume(workspace, repo)

        await _resume(repo)

        assert _files(workspace)["plan.md"] == "plan as edited since\n"
        assert checkpoint.read_bytes() == b"checkpoint now"

    @pytest.mark.asyncio
    async def test_same_pod_with_a_volume_that_lost_only_its_marker(
        self, agent_disk, workspace, repo, tmp_path
    ):
        """A working tree is there, so nothing goes back to the snapshot."""
        checkpoint = _hold_snapshot(agent_disk, tmp_path)
        _intact_volume(workspace, repo)
        (workspace / SEEDED_MARKER).unlink()

        await _resume(repo)

        assert _files(workspace)["plan.md"] == "plan as edited since\n"
        assert checkpoint.read_bytes() == b"checkpoint now"

    @pytest.mark.asyncio
    async def test_new_pod_with_the_volume(self, agent_disk, workspace, repo):
        _intact_volume(workspace, repo)

        await _resume(repo)

        assert _files(workspace)["plan.md"] == "plan as edited since\n"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "repositories", [None, [{"name": "kb", "role": "knowledge"}]]
    )
    async def test_same_pod_with_an_empty_volume(
        self, agent_disk, workspace, repo, tmp_path, repositories
    ):
        checkpoint = _hold_snapshot(agent_disk, tmp_path)

        agent = await _resume(repo, repositories)

        files = _files(workspace)
        # Everything the job pushed, and only what it had not pushed is added.
        assert {name: files[name] for name in PUSHED} == PUSHED
        assert files["archive/todos_phase_1_tactical.md"] == "only on the agent\n"
        assert agent._workspace_manager.git_manager.current_branch() == BRANCH
        # The job does not go back to the phase boundary.
        assert checkpoint.read_bytes() == b"checkpoint now"

    @pytest.mark.asyncio
    async def test_new_pod_with_an_empty_volume(self, agent_disk, workspace, repo):
        await _resume(repo)

        files = _files(workspace)
        assert {name: files[name] for name in PUSHED} == PUSHED

    @pytest.mark.asyncio
    async def test_vm_with_an_empty_disk_and_no_repository(
        self, agent_disk, workspace, tmp_path
    ):
        """The case the snapshot was written for: files and checkpoint go back
        to the same phase boundary together."""
        checkpoint = _hold_snapshot(agent_disk, tmp_path)

        await _resume(None)

        files = _files(workspace)
        assert files["plan.md"] == "plan at the boundary\n"
        assert files["archive/todos_phase_1_tactical.md"] == "only on the agent\n"
        assert checkpoint.read_bytes() == b"checkpoint at the boundary"

    @pytest.mark.asyncio
    async def test_the_snapshot_takes_over_when_the_clone_fails(
        self, agent_disk, workspace, tmp_path
    ):
        _hold_snapshot(agent_disk, tmp_path)

        await _resume(tmp_path / "gone.git")

        assert _files(workspace)["plan.md"] == "plan at the boundary\n"

    @pytest.mark.asyncio
    async def test_a_project_job_whose_clone_fails_names_the_reason(
        self, agent_disk, workspace, tmp_path
    ):
        """It never works without its repository, so the snapshot must not
        turn "the repository is unreachable" into "the root is not empty"."""
        _hold_snapshot(agent_disk, tmp_path)

        with pytest.raises(RuntimeError, match="Failed to clone job workspace repo"):
            await _resume(tmp_path / "gone.git", [{"name": "kb", "role": "knowledge"}])

    @pytest.mark.asyncio
    async def test_a_repository_that_answers_on_the_second_try_is_used(
        self, agent_disk, workspace, repo, tmp_path, monkeypatch
    ):
        from agent.managers.git_manager import GitManager

        _hold_snapshot(agent_disk, tmp_path)
        clone = GitManager.clone
        answers = iter([lambda *a, **k: None, clone])
        monkeypatch.setattr(GitManager, "clone", lambda *a, **k: next(answers)(*a, **k))

        await _resume(repo)

        assert _files(workspace)["plan.md"] == "plan as pushed\n"


class TestTodoStateAfterAClone:
    @pytest.mark.asyncio
    async def test_the_checkpoint_keeps_the_todo_list(
        self, agent_disk, workspace, repo, tmp_path
    ):
        """``todos.yaml`` in the clone may be older or newer than the graph's
        own list. The list of the checkpoint counts, finished to-dos included."""
        _hold_snapshot(agent_disk, tmp_path)
        agent = await _resume(repo)

        hydrate_todo_manager_from_state(
            agent._todo_manager,
            {
                "todos": [
                    {"id": "todo_1", "content": "read", "status": "completed"},
                    {"id": "todo_2", "content": "write", "status": "in_progress"},
                    {"id": "todo_3", "content": "check", "status": "pending"},
                ],
                "staged_todos": [],
                "todo_next_id": 4,
                "phase_number": 2,
                "is_strategic_phase": False,
            },
        )

        assert [t.status.value for t in agent._todo_manager.list_all()] == [
            "completed",
            "in_progress",
            "pending",
        ]
        assert agent._todo_manager.phase_number == 2
        assert _files(workspace)["todos.yaml"] == PUSHED["todos.yaml"]

    @pytest.mark.asyncio
    async def test_crash_recovery_after_a_clone_keeps_the_pushed_files(
        self, agent_disk, workspace, repo, tmp_path
    ):
        """A pinned agent goes back to the boundary checkpoint after a crash.
        The clone's files stay as pushed."""
        checkpoint = _hold_snapshot(agent_disk, tmp_path)
        agent = await _resume(repo)

        class Graph:
            async def aget_state(self, config):
                return type("State", (), {"values": {"todos": []}})()

        agent._graph = Graph()
        snapshots = PhaseSnapshotManager(
            JOB, workspace_backend=agent._workspace_manager.backend
        )
        await agent._resume_from_snapshot(JOB, snapshots, JOB, {}, None, {})

        assert checkpoint.read_bytes() == b"checkpoint at the boundary"
        assert _files(workspace)["plan.md"] == "plan as pushed\n"

    @pytest.mark.asyncio
    async def test_crash_recovery_on_the_volume_still_restores_the_files(
        self, agent_disk, workspace, repo, tmp_path
    ):
        checkpoint = _hold_snapshot(agent_disk, tmp_path)
        _intact_volume(workspace, repo)
        agent = await _resume(repo)

        class Graph:
            async def aget_state(self, config):
                return type("State", (), {"values": {"todos": []}})()

        agent._graph = Graph()
        snapshots = PhaseSnapshotManager(
            JOB, workspace_backend=agent._workspace_manager.backend
        )
        await agent._resume_from_snapshot(JOB, snapshots, JOB, {}, None, {})

        assert checkpoint.read_bytes() == b"checkpoint at the boundary"
        assert _files(workspace)["plan.md"] == "plan at the boundary\n"
