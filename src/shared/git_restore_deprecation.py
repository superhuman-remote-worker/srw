"""The Git restore paths are deprecated (owner decision 3, 2026-12-01).

The S3 snapshot is the primary way a workspace is saved and restored. The
functions that bring a workspace back from Git, choose Git or describe it stay
until Git restore is reviewed again. Each carries
:data:`GIT_RESTORE_DEPRECATION_MARK` in a comment above its Git lines; the two
that really rebuild a workspace from Git, and the one that tells a job's agent
its workspace was rebuilt from Git, call :func:`log_git_restore`.

Standard library only: the agent and the orchestrator both import it.
"""

from __future__ import annotations

import logging

logger = logging.getLogger(__name__)

GIT_RESTORE_DEPRECATION_MARK = "DEPRECATED (2026-12-01, owner decision 3)"

_IDE = "src/orchestrator/services/ide_session.py"
_PROVISIONER = "src/orchestrator/services/container_provisioner.py"
_WORKSPACE = "src/agent/core/workspace.py"
_SNAPSHOT = "src/orchestrator/services/snapshot_service.py"

#: Every Git restore path: (repo-relative file, qualified symbol, logs). A
#: qualified symbol is ``Class.method`` for a method and the bare name for a
#: module-level function; ``logs`` says whether it calls
#: :func:`log_git_restore`.
GIT_RESTORE_PATHS: tuple[tuple[str, str, bool], ...] = (
    (_IDE, "IdeSessionService.start_session", False),
    (_IDE, "IdeSessionService._resolve_session_status", False),
    (_IDE, "IdeSessionService._restore_gitea_container", False),
    (_IDE, "IdeSessionService._restore_k8s_ide_container", False),
    (_IDE, "IdeSessionService._install_and_sync_managed_repository_over_ssh", False),
    (_IDE, "IdeSessionService._managed_git_command", False),
    (_IDE, "IdeSessionService._repair_git_after_snapshot", False),
    (_IDE, "IdeSessionService._restore_local_ide_container", False),
    (_IDE, "IdeSessionService._restore_session", True),
    (_PROVISIONER, "ContainerProvisioner.create_workspace", False),
    (_PROVISIONER, "ContainerProvisioner._complete_prepared_workspace", False),
    (_PROVISIONER, "ContainerProvisioner._create_pinned_workspace_legacy", False),
    (
        "src/orchestrator/services/job_controls.py",
        "JobControlOperations._resume_job_internal",
        False,
    ),
    (
        "src/orchestrator/services/job_workspace_runtime.py",
        "resume_missing_workspace",
        False,
    ),
    (
        "src/orchestrator/database/postgres.py",
        "PostgresDB.shed_workspace_context",
        False,
    ),
    ("src/agent/agent.py", "UniversalAgent._setup_job_workspace", True),
    (_WORKSPACE, "WorkspaceManager._initialize_git", False),
    (_WORKSPACE, "WorkspaceManager._clone_auxiliary_repos", False),
    (_WORKSPACE, "WorkspaceManager.initialize_project_workspace", False),
    (
        "src/agent/api/persistent_session.py",
        "PersistentSession._setup_workspace",
        False,
    ),
    (_SNAPSHOT, "SnapshotService.capture_vm_snapshot", False),
    (_SNAPSHOT, "_snapshot_exclude_patterns", False),
    (
        "src/orchestrator/services/job_workspace_restore_record.py",
        "arm_git_rebuild_notice",
        True,
    ),
)


def log_git_restore(path: str, *, owner: str) -> None:
    """Log one use of a Git restore path ``path`` for ``owner`` (a job id):
    one WARNING, ``git_restore_used path=<path> owner=<owner>``."""
    logger.warning("git_restore_used path=%s owner=%s", path, owner)
