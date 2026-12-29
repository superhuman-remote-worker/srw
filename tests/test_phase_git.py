"""Unit tests for phase transition git operations.

Tests that phase transitions correctly create git tags and commit changes.
"""

import logging
import pytest
import shutil
import tempfile
from pathlib import Path
from unittest.mock import MagicMock

from agent.core.workspace import WorkspaceManager, WorkspaceManagerConfig  # noqa: E402
from agent.core.phase import (  # noqa: E402
    _complete_phase_with_git,
    on_strategic_phase_complete,
    on_tactical_phase_complete,
)
from agent.managers.todo import TodoManager  # noqa: E402
from tests._fs_backend import FilesystemTestBackend  # noqa: E402


def git_available():
    """Check if git is available on the system."""
    return shutil.which("git") is not None


# Skip all tests if git is not available
pytestmark = pytest.mark.skipif(
    not git_available(), reason="Git not available on system"
)


@pytest.fixture
def temp_base():
    """Create a temporary directory for workspace base path."""
    with tempfile.TemporaryDirectory() as tmpdir:
        yield Path(tmpdir)


@pytest.fixture
def workspace_with_git(temp_base):
    """Create a workspace with git enabled."""
    ws = WorkspaceManager(
        job_id="test-job",
        config=WorkspaceManagerConfig(
            structure=["archive/", "output/"],
            git_versioning=True,
        ),
        base_path=temp_base,
        backend=FilesystemTestBackend(temp_base),
    )
    ws.initialize()
    # Commit initial state to have a clean baseline
    ws.git_manager.commit("Initial state")
    return ws


@pytest.fixture
def todo_manager(workspace_with_git):
    """Create a TodoManager with workspace."""
    return TodoManager(workspace=workspace_with_git)


class TestCompletePhaseWithGit:
    """Tests for the _complete_phase_with_git helper function."""

    def test_creates_tag_for_strategic_phase(self, workspace_with_git):
        """Test that git tag is created for completed strategic phase."""
        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=1,
            phase_type="strategic",
            todos_archived=4,
            job_id="test-job-1234",
        )

        tags = workspace_with_git.git_manager.list_tags("test-job*")
        assert "test-job-phase-1-strategic-complete" in tags

    def test_creates_tag_for_tactical_phase(self, workspace_with_git):
        """Test that git tag is created for completed tactical phase."""
        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=1,
            phase_type="tactical",
            todos_archived=10,
            job_id="test-job-1234",
        )

        tags = workspace_with_git.git_manager.list_tags("test-job*")
        assert "test-job-phase-1-tactical-complete" in tags

    def test_creates_commit_with_phase_info(self, workspace_with_git):
        """Test that a commit is created with phase information."""
        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=2,
            phase_type="tactical",
            todos_archived=8,
        )

        log = workspace_with_git.git_manager.log(max_count=1, oneline=True)
        assert "[Phase 2 Tactical]" in log
        assert "Complete" in log
        assert "8 todos" in log

    def test_tag_points_at_completion_commit(self, workspace_with_git):
        """The phase tag dereferences to the completion commit (commit-then-tag)."""
        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=3,
            phase_type="tactical",
            todos_archived=2,
            job_id="test-job-1234",
        )

        gm = workspace_with_git.git_manager
        tag_commit = gm.resolve_tag_commit("test-job-phase-3-tactical-complete")
        assert tag_commit is not None
        assert tag_commit == gm.get_current_commit()
        log = gm.log(max_count=1, oneline=True)
        assert "[Phase 3 Tactical]" in log

    def test_double_completion_keeps_first_tag(self, workspace_with_git, caplog):
        """A repeated completion never moves the audit tag; both commits exist."""
        gm = workspace_with_git.git_manager
        tag_name = "test-job-phase-1-tactical-complete"

        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=1,
            phase_type="tactical",
            todos_archived=1,
            job_id="test-job-1234",
        )
        first_commit = gm.resolve_tag_commit(tag_name)
        assert first_commit is not None

        with caplog.at_level(logging.ERROR, logger="agent.managers.git_manager"):
            _complete_phase_with_git(
                workspace=workspace_with_git,
                phase_number=1,
                phase_type="tactical",
                todos_archived=1,
                job_id="test-job-1234",
            )

        assert "Phase tag invariant violation" in caplog.text
        assert gm.list_tags(tag_name) == [tag_name]
        assert gm.resolve_tag_commit(tag_name) == first_commit
        # Second completion commit exists; the tag stays on the first
        assert gm.get_current_commit() != first_commit
        log = gm.log(max_count=5, oneline=True)
        assert log.count("[Phase 1 Tactical] Complete") == 2

    def test_failed_commit_leaves_no_tag_and_says_so(self, workspace_with_git, caplog):
        """A phase commit that did not land must not get its phase tag."""
        gm = workspace_with_git.git_manager
        head = gm.get_current_commit()
        workspace_with_git.write_file("output/report.md", "finished work")
        (gm.workspace_path / ".git" / "index.lock").touch()

        with caplog.at_level(logging.WARNING, logger="agent.core.phase"):
            _complete_phase_with_git(
                workspace=workspace_with_git,
                phase_number=1,
                phase_type="tactical",
                todos_archived=2,
                job_id="test-job-1234",
            )

        assert gm.get_current_commit() == head
        assert gm.list_tags("test-job*") == []
        assert "Phase 1 tactical: the completion commit did not land" in caplog.text

    def test_failed_commit_still_pushes_earlier_commits(self):
        git_mgr = MagicMock()
        git_mgr.is_active = True
        git_mgr.get_current_commit.return_value = "a" * 40
        git_mgr.commit.return_value = False

        _complete_phase_with_git(
            workspace=MagicMock(git_manager=git_mgr),
            phase_number=1,
            phase_type="tactical",
            job_id="test-job-1234",
        )

        git_mgr.tag.assert_not_called()
        git_mgr.push.assert_called_once_with()
        git_mgr.push_ref.assert_not_called()

    def test_handles_missing_git_manager(self, workspace_with_git):
        """Test that function handles workspace without git gracefully."""
        workspace_with_git._git_manager = None

        # Should not raise an error
        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=1,
            phase_type="strategic",
            todos_archived=4,
        )

    def test_handles_inactive_git_manager(self, workspace_with_git):
        """Test that function handles inactive git manager gracefully."""
        mock_git = MagicMock()
        mock_git.is_active = False
        workspace_with_git._git_manager = mock_git

        # Should not call any git operations
        _complete_phase_with_git(
            workspace=workspace_with_git,
            phase_number=1,
            phase_type="strategic",
            todos_archived=4,
        )

        mock_git.tag.assert_not_called()
        mock_git.commit.assert_not_called()


class TestOnStrategicPhaseComplete:
    """Tests for on_strategic_phase_complete with git integration."""

    def test_creates_git_tag_on_transition(self, workspace_with_git, todo_manager):
        """Test that strategic phase completion creates git tag."""
        # Stage some todos (minimum 5 required)
        todo_manager.stage_tactical_todos(
            [
                "First task to complete with enough content",
                "Second task to complete with enough content",
                "Third task to complete with enough content",
                "Fourth task to complete with enough content",
                "Fifth task to complete with enough content",
            ],
            phase_name="Test Phase",
        )

        state = {
            "job_id": "test-job",
            "phase_number": 1,
            "is_strategic_phase": True,
        }

        result = on_strategic_phase_complete(
            state=state,
            workspace=workspace_with_git,
            todo_manager=todo_manager,
            min_todos=5,
            max_todos=20,
        )

        assert result.success is True
        tags = workspace_with_git.git_manager.list_tags("test-job*")
        assert "test-job-phase-1-strategic-complete" in tags


class TestOnTacticalPhaseComplete:
    """Tests for on_tactical_phase_complete with git integration."""

    def test_creates_git_tag_on_transition(self, workspace_with_git, todo_manager):
        """Test that tactical phase completion creates git tag."""
        # Set up some completed todos
        todo_manager.add("First task completed")
        todo_manager.complete("todo_1")

        state = {
            "job_id": "test-job",
            "phase_number": 1,
            "is_strategic_phase": False,
        }

        result = on_tactical_phase_complete(
            state=state,
            workspace=workspace_with_git,
            todo_manager=todo_manager,
        )

        assert result.success is True
        tags = workspace_with_git.git_manager.list_tags("test-job*")
        assert "test-job-phase-1-tactical-complete" in tags

    def test_commits_phase_completion(self, workspace_with_git, todo_manager):
        """Test that phase completion creates a commit."""
        # Set up completed todos to get an accurate count
        todo_manager.add("Task one")
        todo_manager.add("Task two")
        todo_manager.complete("todo_1")
        todo_manager.complete("todo_2")

        state = {
            "job_id": "test-job",
            "phase_number": 1,
            "is_strategic_phase": False,
        }

        on_tactical_phase_complete(
            state=state,
            workspace=workspace_with_git,
            todo_manager=todo_manager,
        )

        log = workspace_with_git.git_manager.log(max_count=1, oneline=True)
        assert "[Phase 1 Tactical]" in log
        assert "Complete" in log
