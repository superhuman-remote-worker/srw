"""Phase snapshot management for agent recovery.

This module provides snapshot creation and recovery at phase boundaries,
allowing agents to roll back to a previous phase if corruption occurs.

Snapshots are stored on the agent pod: workspace/phase_snapshots/job_<id>/
Each snapshot includes:
- phase_<n>/checkpoint.db: Copy of the LangGraph checkpoint at phase end
- phase_<n>/metadata.json: Snapshot metadata (iteration, timestamp, etc.)
- phase_<n>/workspace.md: Copy of workspace.md at phase end
- phase_<n>/plan.md: Copy of plan.md at phase end
- phase_<n>/todos.yaml: Copy of todos.yaml at phase end
- phase_<n>/archive/: Copy of archived todos from previous phases
"""

import json
import logging
import shutil
from dataclasses import dataclass, asdict
from datetime import datetime, UTC
from pathlib import Path, PurePosixPath
from typing import List, Optional, TYPE_CHECKING

if TYPE_CHECKING:
    from agent.core.workspace import WorkspaceManager
    from agent.managers.git_manager import GitManager

logger = logging.getLogger(__name__)

# The workspace files a snapshot carries, next to the archive/ directory.
SNAPSHOT_FILES = ("workspace.md", "plan.md", "todos.yaml")


@dataclass
class PhaseSnapshot:
    """Metadata for a phase snapshot."""

    phase_number: int
    is_strategic_phase: bool
    iteration: int
    message_count: int
    timestamp: str
    todos_completed: int = 0
    todos_total: int = 0
    thread_id: Optional[str] = None  # LangGraph thread_id for checkpoint lookup

    @classmethod
    def from_dict(cls, data: dict) -> "PhaseSnapshot":
        """Create from dictionary."""
        return cls(
            phase_number=data["phase_number"],
            is_strategic_phase=data.get("is_strategic_phase", True),
            iteration=data["iteration"],
            message_count=data["message_count"],
            timestamp=data["timestamp"],
            todos_completed=data.get("todos_completed", 0),
            todos_total=data.get("todos_total", 0),
            thread_id=data.get("thread_id"),  # May be None for old snapshots
        )

    def to_dict(self) -> dict:
        """Convert to dictionary."""
        return asdict(self)


def discover_thread_id_from_checkpoint(
    checkpoint_path: Path, job_id: str
) -> Optional[str]:
    """Discover the thread_id used in a checkpoint database.

    For backward compatibility with old snapshots that don't store thread_id,
    this function queries the checkpoint database to find the thread_id.

    Args:
        checkpoint_path: Path to the checkpoint.db file
        job_id: The job ID to match against

    Returns:
        The thread_id with most checkpoints, or None if not found
    """
    import sqlite3

    if not checkpoint_path.exists():
        return None

    try:
        conn = sqlite3.connect(checkpoint_path)
        cursor = conn.cursor()

        # Find all thread_ids and their checkpoint counts
        cursor.execute(
            "SELECT thread_id, COUNT(*) as count FROM checkpoints GROUP BY thread_id ORDER BY count DESC"
        )
        rows = cursor.fetchall()
        conn.close()

        if not rows:
            return None

        # Filter to thread_ids that contain this job_id
        matching = [(tid, count) for tid, count in rows if job_id in tid]

        if not matching:
            return None

        # Return the one with most checkpoints (most likely the real one)
        return matching[0][0]

    except Exception as e:
        logger.warning(f"Failed to discover thread_id from checkpoint: {e}")
        return None


def get_phase_snapshots_path() -> Path:
    """Get base path for phase snapshots.

    Returns:
        Path to phase_snapshots directory (created if needed)
    """
    from agent.core.workspace import get_workspace_base_path

    base = get_workspace_base_path()
    snapshots_dir = base / "phase_snapshots"
    snapshots_dir.mkdir(parents=True, exist_ok=True)
    return snapshots_dir


class PhaseSnapshotManager:
    """Manages phase snapshots for job recovery.

    Creates snapshots at phase boundaries that can be used to recover
    from corrupted states without losing all progress.

    When a workspace_backend is provided (remote VM), snapshot creation
    pulls workspace files from the VM to pod-local storage, and recovery
    pushes snapshot files back to the VM. This ensures snapshots survive
    VM destruction.

    Example:
        ```python
        manager = PhaseSnapshotManager(job_id="abc123")

        # Create snapshot at phase transition
        manager.create_snapshot(
            phase_number=2,
            iteration=150,
            checkpoint_path=Path("workspace/checkpoints/job_abc123.db"),
            workspace_manager=ws,
            message_count=45,
            is_strategic_phase=False,
        )

        # List available snapshots
        snapshots = manager.list_snapshots()
        for s in snapshots:
            print(f"Phase {s.phase_number}: iteration {s.iteration}")

        # Recover to a specific phase
        manager.recover_to_phase(
            phase_number=2,
            checkpoint_path=Path("workspace/checkpoints/job_abc123.db"),
            workspace_manager=ws,
        )
        ```
    """

    def __init__(
        self,
        job_id: str,
        base_path: Optional[Path] = None,
        workspace_backend=None,
    ):
        """Initialize snapshot manager.

        Args:
            job_id: Unique job identifier
            base_path: Override base path (for testing)
            workspace_backend: Optional WorkspaceBackend for remote file access.
                When set and supports_shell, workspace files are pulled from
                the remote VM instead of copied from the local filesystem.
        """
        self.job_id = job_id

        if base_path is None:
            from agent.core.workspace import get_workspace_base_path

            base_path = get_workspace_base_path()

        self._base_path = base_path
        self._snapshots_dir = get_phase_snapshots_path() / f"job_{job_id}"
        # Workspace path IS the base path — no job_{id} subdirectory.
        # Isolation is provided by the container/VM boundary.
        self._workspace_path = base_path
        self._checkpoint_path = base_path / "checkpoints" / f"job_{job_id}.db"
        self._backend = workspace_backend

    @property
    def snapshots_dir(self) -> Path:
        """Get the snapshots directory for this job."""
        return self._snapshots_dir

    def create_snapshot(
        self,
        phase_number: int,
        iteration: int,
        checkpoint_path: Optional[Path] = None,
        workspace_manager: Optional["WorkspaceManager"] = None,
        message_count: int = 0,
        is_strategic_phase: bool = True,
        todos_completed: int = 0,
        todos_total: int = 0,
        thread_id: Optional[str] = None,
    ) -> Optional["PhaseSnapshot"]:
        """Create a phase snapshot.

        Should be called BEFORE handle_transition clears messages.

        Args:
            phase_number: Current phase number
            iteration: Current iteration count
            checkpoint_path: Path to LangGraph checkpoint DB (uses default if None)
            workspace_manager: WorkspaceManager for file access (uses paths directly if None)
            message_count: Number of messages in conversation
            is_strategic_phase: Whether in strategic phase
            todos_completed: Number of completed todos
            todos_total: Total number of todos
            thread_id: LangGraph thread_id for checkpoint lookup on resume

        Returns:
            PhaseSnapshot with metadata, or None if failed
        """
        checkpoint_path = checkpoint_path or self._checkpoint_path

        try:
            # Create snapshot directory
            snapshot_dir = self._snapshots_dir / f"phase_{phase_number}"
            snapshot_dir.mkdir(parents=True, exist_ok=True)

            # 1. Copy checkpoint database (flush WAL first to avoid corruption)
            if checkpoint_path.exists():
                import sqlite3

                try:
                    wal_conn = sqlite3.connect(str(checkpoint_path))
                    wal_conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                    wal_conn.close()
                except Exception as e:
                    logger.warning(
                        f"[{self.job_id}] WAL checkpoint failed, copying anyway: {e}"
                    )
                shutil.copy2(checkpoint_path, snapshot_dir / "checkpoint.db")
                logger.debug(f"[{self.job_id}] Snapshot: copied checkpoint.db")
            else:
                logger.warning(
                    f"[{self.job_id}] Snapshot: checkpoint.db not found at {checkpoint_path}"
                )

            # 2. Copy workspace files (remote: pull from VM; local: copy from disk)
            workspace_path = self._workspace_path
            if workspace_manager:
                workspace_path = workspace_manager.path

            files_to_copy = list(SNAPSHOT_FILES)
            if self._backend and self._backend.supports_shell:
                # Remote backend: read files over SSH/SFTP and save locally
                for filename in files_to_copy:
                    try:
                        content = self._backend.read_file(filename)
                        (snapshot_dir / filename).write_text(content, encoding="utf-8")
                        logger.debug(
                            f"[{self.job_id}] Snapshot: pulled {filename} from VM"
                        )
                    except Exception as e:
                        logger.debug(
                            f"[{self.job_id}] Snapshot: {filename} not on VM: {e}"
                        )
            else:
                for filename in files_to_copy:
                    src = workspace_path / filename
                    if src.exists():
                        shutil.copy2(src, snapshot_dir / filename)
                        logger.debug(f"[{self.job_id}] Snapshot: copied {filename}")

            # 3. Copy archive directory
            archive_dst = snapshot_dir / "archive"
            if self._backend and self._backend.supports_shell:
                # Remote: pull archive files from VM
                try:
                    archive_files = self._backend.list_dir("archive")
                    if archive_files:
                        archive_dst.mkdir(parents=True, exist_ok=True)
                        for remote_path in archive_files:
                            # Listed relative to the workspace root.
                            name = PurePosixPath(remote_path).name
                            try:
                                content = self._backend.read_file(f"archive/{name}")
                                (archive_dst / name).write_text(
                                    content, encoding="utf-8"
                                )
                            except Exception:
                                pass  # Skip binary or unreadable files
                        logger.debug(
                            f"[{self.job_id}] Snapshot: pulled archive/ from VM"
                        )
                except Exception as e:
                    logger.debug(f"[{self.job_id}] Snapshot: archive/ not on VM: {e}")
            else:
                archive_src = workspace_path / "archive"
                if archive_src.exists() and any(archive_src.iterdir()):
                    if archive_dst.exists():
                        shutil.rmtree(archive_dst)
                    shutil.copytree(archive_src, archive_dst)
                    logger.debug(f"[{self.job_id}] Snapshot: copied archive/")

            # 4. Write metadata
            snapshot = PhaseSnapshot(
                phase_number=phase_number,
                is_strategic_phase=is_strategic_phase,
                iteration=iteration,
                message_count=message_count,
                timestamp=datetime.now(UTC).isoformat(),
                todos_completed=todos_completed,
                todos_total=todos_total,
                thread_id=thread_id,
            )

            metadata_path = snapshot_dir / "metadata.json"
            with open(metadata_path, "w") as f:
                json.dump(snapshot.to_dict(), f, indent=2)

            logger.info(
                f"[{self.job_id}] Created phase {phase_number} snapshot "
                f"(iteration={iteration}, messages={message_count})"
            )

            return snapshot

        except Exception as e:
            logger.error(f"[{self.job_id}] Failed to create phase snapshot: {e}")
            return None

    def list_snapshots(self) -> List[PhaseSnapshot]:
        """List all available snapshots for this job.

        Returns:
            List of PhaseSnapshot objects, sorted by phase_number
        """
        snapshots = []

        if not self._snapshots_dir.exists():
            return snapshots

        for phase_dir in sorted(self._snapshots_dir.iterdir()):
            if not phase_dir.is_dir():
                continue
            if not phase_dir.name.startswith("phase_"):
                continue

            metadata_path = phase_dir / "metadata.json"
            if metadata_path.exists():
                try:
                    with open(metadata_path) as f:
                        data = json.load(f)
                    snapshots.append(PhaseSnapshot.from_dict(data))
                except (json.JSONDecodeError, KeyError) as e:
                    logger.warning(f"Invalid snapshot metadata at {phase_dir}: {e}")

        return sorted(snapshots, key=lambda s: s.phase_number)

    def get_snapshot(self, phase_number: int) -> Optional[PhaseSnapshot]:
        """Get snapshot metadata for a specific phase.

        Args:
            phase_number: Phase number to retrieve

        Returns:
            PhaseSnapshot if found, None otherwise
        """
        metadata_path = self._snapshots_dir / f"phase_{phase_number}" / "metadata.json"

        if not metadata_path.exists():
            return None

        try:
            with open(metadata_path) as f:
                data = json.load(f)
                return PhaseSnapshot.from_dict(data)
        except (json.JSONDecodeError, KeyError) as e:
            logger.error(f"Failed to read snapshot {metadata_path}: {e}")
            return None

    def recover_to_phase(
        self,
        phase_number: int,
        checkpoint_path: Optional[Path] = None,
        workspace_manager: Optional["WorkspaceManager"] = None,
        keep_existing_files: bool = False,
    ) -> bool:
        """Recover job state to a specific phase snapshot.

        This restores:
        - The LangGraph checkpoint DB
        - workspace.md, plan.md, todos.yaml
        - archive/ directory

        Args:
            phase_number: Phase to recover to
            checkpoint_path: Path to LangGraph checkpoint DB to restore
            workspace_manager: WorkspaceManager for file restoration
            keep_existing_files: Only add the workspace files that are missing
                (a workspace cloned from the job's repository: what was pushed
                wins). The checkpoint DB is restored either way.

        Returns:
            True if recovery succeeded, False otherwise
        """
        snapshot = self.get_snapshot(phase_number)
        if not snapshot:
            logger.error(f"[{self.job_id}] No snapshot found for phase {phase_number}")
            return False

        checkpoint_path = checkpoint_path or self._checkpoint_path
        workspace_path = self._workspace_path
        if workspace_manager:
            workspace_path = workspace_manager.path

        snapshot_dir = self._snapshots_dir / f"phase_{phase_number}"

        try:
            # 1. Restore checkpoint database
            snapshot_checkpoint = snapshot_dir / "checkpoint.db"
            if snapshot_checkpoint.exists():
                # Backup current checkpoint before overwriting
                if checkpoint_path.exists():
                    backup_path = checkpoint_path.with_suffix(".db.backup")
                    shutil.copy2(checkpoint_path, backup_path)
                    logger.info(
                        f"[{self.job_id}] Backed up current checkpoint to {backup_path}"
                    )

                # Ensure checkpoints directory exists
                checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
                # Remove stale WAL/SHM files to avoid journal conflicts
                for suffix in ("-wal", "-shm"):
                    stale = checkpoint_path.parent / (checkpoint_path.name + suffix)
                    if stale.exists():
                        stale.unlink()
                shutil.copy2(snapshot_checkpoint, checkpoint_path)
                logger.info(
                    f"[{self.job_id}] Restored checkpoint.db from phase {phase_number}"
                )
            else:
                logger.warning(
                    f"[{self.job_id}] No checkpoint.db in phase {phase_number} snapshot"
                )

            if keep_existing_files:
                self.fill_missing_files(phase_number, workspace_path=workspace_path)
                logger.info(
                    f"[{self.job_id}] Recovered to phase {phase_number} "
                    f"(iteration={snapshot.iteration}), workspace files kept"
                )
                return True

            # 2. Restore workspace files (remote: push to VM; local: copy to disk)
            files_to_restore = list(SNAPSHOT_FILES)
            if self._backend and self._backend.supports_shell:
                # Remote backend: push snapshot files to VM
                for filename in files_to_restore:
                    src = snapshot_dir / filename
                    if src.exists():
                        content = src.read_text(encoding="utf-8")
                        try:
                            self._backend.write_file(filename, content)
                            logger.debug(f"[{self.job_id}] Pushed {filename} to VM")
                        except Exception as e:
                            logger.warning(
                                f"[{self.job_id}] Failed to push {filename} to VM: {e}"
                            )
            else:
                for filename in files_to_restore:
                    src = snapshot_dir / filename
                    dst = workspace_path / filename
                    if src.exists():
                        shutil.copy2(src, dst)
                        logger.debug(f"[{self.job_id}] Restored {filename}")
                    elif dst.exists():
                        # File doesn't exist in snapshot but exists now - keep it
                        pass

            # 3. Restore archive directory
            archive_src = snapshot_dir / "archive"
            if self._backend and self._backend.supports_shell:
                # Remote: push archive files to VM
                if archive_src.exists():
                    try:
                        self._backend.mkdir("archive")
                    except Exception:
                        pass
                    for af in archive_src.iterdir():
                        if af.is_file():
                            content = af.read_text(encoding="utf-8")
                            try:
                                self._backend.write_file(f"archive/{af.name}", content)
                            except Exception:
                                pass
                    logger.debug(f"[{self.job_id}] Pushed archive/ to VM")
            else:
                archive_dst = workspace_path / "archive"
                if archive_src.exists():
                    if archive_dst.exists():
                        shutil.rmtree(archive_dst)
                    shutil.copytree(archive_src, archive_dst)
                    logger.debug(f"[{self.job_id}] Restored archive/")
                elif archive_dst.exists():
                    # Clear archive if snapshot has no archive
                    shutil.rmtree(archive_dst)
                    archive_dst.mkdir()
                    logger.debug(
                        f"[{self.job_id}] Cleared archive/ (empty in snapshot)"
                    )

            logger.info(
                f"[{self.job_id}] Successfully recovered to phase {phase_number} "
                f"(iteration={snapshot.iteration})"
            )
            return True

        except Exception as e:
            logger.error(
                f"[{self.job_id}] Failed to recover to phase {phase_number}: {e}"
            )
            return False

    def _workspace_files(self, phase_number: int) -> List[str]:
        """The workspace-relative paths of the files a snapshot holds."""
        snapshot_dir = self._snapshots_dir / f"phase_{phase_number}"
        names = [name for name in SNAPSHOT_FILES if (snapshot_dir / name).is_file()]
        archive_dir = snapshot_dir / "archive"
        if archive_dir.is_dir():
            names += sorted(
                f"archive/{entry.name}"
                for entry in archive_dir.iterdir()
                if entry.is_file()
            )
        return names

    def files_it_would_replace(self, phase_number: int) -> List[str]:
        """The files of the remote workspace that :meth:`recover_to_phase` would
        replace with other content."""
        snapshot_dir = self._snapshots_dir / f"phase_{phase_number}"
        files = []
        for name in self._workspace_files(phase_number):
            if not self._backend.exists(name):
                continue
            wanted = (snapshot_dir / name).read_bytes()
            try:
                there = self._backend.read_file(name, binary=True)
                # By lines: it restores text, so the line ends may differ.
                same = there.splitlines() == wanted.splitlines()
            except Exception:  # A folder, or a file it cannot read.
                same = False
            if not same:
                files.append(name)
        return files

    def fill_missing_files(
        self, phase_number: int, workspace_path: Optional[Path] = None
    ) -> List[str]:
        """Add a snapshot's workspace files where the workspace has none.

        For a workspace that was just cloned from the job's repository: the
        clone is what the job pushed last, so nothing in it is replaced, and
        the checkpoint DB is not touched. A file that the workspace does not
        have stays away only if the repository has exactly this content: it
        was pushed and deleted later, or taken out of Git; the log names it.
        Where the workspace has another version, that one stays, and the log
        names the snapshot's if it is in no pushed commit (the last push did not
        get through) and where it is. Never raises.

        Returns:
            The workspace-relative paths that were written.
        """
        snapshot_dir = self._snapshots_dir / f"phase_{phase_number}"
        remote = bool(self._backend and self._backend.supports_shell)
        root = workspace_path or self._workspace_path

        added: List[str] = []
        left_out: List[str] = []
        unpushed: List[str] = []
        unchecked: List[str] = []
        git = self._workspace_git() if remote else None
        for name in self._workspace_files(phase_number):
            try:
                if remote:
                    content = (snapshot_dir / name).read_bytes()
                    there = self._backend.exists(name)
                    if there and content == self._backend.read_file(name, binary=True):
                        continue
                    pushed = git.has_file_version(content) if git else None
                    if there:
                        if pushed is None:
                            unchecked.append(name)
                        elif not pushed:
                            unpushed.append(name)
                        continue
                    if pushed:
                        left_out.append(name)
                        continue
                    if "/" in name:
                        self._backend.mkdir(name.rsplit("/", 1)[0])
                    self._backend.write_file(name, content)
                else:
                    dst = root / name
                    if dst.exists():
                        continue
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(snapshot_dir / name, dst)
                added.append(name)
            except Exception as e:
                # An unreadable probe counts as "it is there": never replace.
                logger.warning(
                    f"[{self.job_id}] Could not add {name} from the phase "
                    f"{phase_number} snapshot: {e}"
                )
        for versions, which in (
            (unpushed, "are in no pushed commit"),
            (unchecked, "could not be checked against the pushed commits"),
        ):
            if versions:
                logger.warning(
                    f"[{self.job_id}] The phase {phase_number} snapshot has "
                    f"versions that {which}: {versions}. The job goes on with "
                    "the repository's; "
                    f"the copies stay in {snapshot_dir} on this agent until that "
                    "phase ends again or the agent is replaced"
                )
        if left_out:
            logger.info(
                f"[{self.job_id}] Files of the phase {phase_number} snapshot that "
                f"were left out: {left_out}. The branch has them no longer, and its "
                "history has this content"
            )
        if added:
            logger.info(
                f"[{self.job_id}] Added {len(added)} file(s) the workspace did not "
                f"have from the phase {phase_number} snapshot: {added}"
            )
        return added

    def _workspace_git(self) -> Optional["GitManager"]:
        """Git in the remote workspace, or None when it has no repository."""
        from agent.managers.git_manager import GitManager

        git = GitManager(Path(self._backend.root), backend=self._backend)
        return git if git.is_active else None

    def delete_snapshots_after(self, phase_number: int) -> int:
        """Delete all snapshots after a given phase number.

        Useful after recovery to avoid confusion with stale snapshots.

        Args:
            phase_number: Delete snapshots with phase > this number

        Returns:
            Number of snapshots deleted
        """
        deleted = 0

        for snapshot in self.list_snapshots():
            if snapshot.phase_number > phase_number:
                snapshot_dir = self._snapshots_dir / f"phase_{snapshot.phase_number}"
                if snapshot_dir.exists():
                    shutil.rmtree(snapshot_dir)
                    deleted += 1
                    logger.info(
                        f"[{self.job_id}] Deleted snapshot for phase {snapshot.phase_number}"
                    )

        return deleted

    def cleanup(self) -> bool:
        """Remove all snapshots for this job.

        Returns:
            True if cleanup succeeded, False otherwise
        """
        if not self._snapshots_dir.exists():
            return True

        try:
            shutil.rmtree(self._snapshots_dir)
            logger.info(f"[{self.job_id}] Cleaned up all phase snapshots")
            return True
        except Exception as e:
            logger.error(f"[{self.job_id}] Failed to cleanup snapshots: {e}")
            return False

    def get_latest_snapshot(self) -> Optional[PhaseSnapshot]:
        """Get the most recent snapshot.

        Returns:
            Latest PhaseSnapshot, or None if no snapshots exist
        """
        snapshots = self.list_snapshots()
        return snapshots[-1] if snapshots else None

    def __repr__(self) -> str:
        return f"PhaseSnapshotManager(job_id='{self.job_id}')"


def format_snapshots_table(snapshots: List[PhaseSnapshot]) -> str:
    """Format snapshots as a human-readable table.

    Args:
        snapshots: List of snapshots to format

    Returns:
        Formatted table string
    """
    if not snapshots:
        return "No phase snapshots available."

    lines = [
        "",
        "=" * 75,
        "PHASE SNAPSHOTS",
        "=" * 75,
        f"{'Phase':<8}{'Type':<12}{'Iter':<10}{'Messages':<12}{'Todos':<12}{'Timestamp':<22}",
        "-" * 75,
    ]

    for s in snapshots:
        phase_type = "strategic" if s.is_strategic_phase else "tactical"
        todos_str = f"{s.todos_completed}/{s.todos_total}" if s.todos_total > 0 else "-"
        # Parse timestamp and format nicely
        try:
            ts = s.timestamp[:19].replace("T", " ")
        except (TypeError, IndexError):
            ts = str(s.timestamp)[:19]
        lines.append(
            f"{s.phase_number:<8}{phase_type:<12}{s.iteration:<10}{s.message_count:<12}{todos_str:<12}{ts:<22}"
        )

    lines.append("=" * 75)
    lines.append(f"Total: {len(snapshots)} snapshot(s)")
    lines.append("")

    return "\n".join(lines)
