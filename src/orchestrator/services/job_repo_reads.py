"""Job file reads from the workspace store or the job's committed Git branch.

The HTTP adapter supplies the authorized job. Upgraded jobs continue to read
Git; virtual jobs read their own durable prefix. History stays with Git.
"""

from __future__ import annotations

import base64
from collections.abc import Awaitable, Callable, Iterator
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from orchestrator.services.virtual_workspace import with_virtual_workspace_store
from shared.job_file_visibility import virtual_job_file_visible
from shared.workspace_contract import WorkspaceContractError, resolve_workspace_contract

from fastapi import HTTPException


class RepoForge(Protocol):
    """The Gitea client surface these reads need, and nothing more."""

    @property
    def is_initialized(self) -> bool: ...

    async def list_contents(
        self, repo_name: str, path: str, *, ref: str | None = None
    ) -> list[dict[str, Any]] | None: ...

    async def get_file_bytes(
        self, repo_name: str, path: str, *, ref: str | None = None
    ) -> bytes | None: ...

    async def get_commits_between(
        self, repo_name: str, base: str, head: str
    ) -> dict[str, Any] | None: ...

    async def get_commits(
        self, repo_name: str, *, sha: str, page: int, limit: int
    ) -> list[dict[str, Any]] | None: ...

    async def get_diff(self, repo_name: str, base: str, head: str) -> str | None: ...

    async def get_tags(self, repo_name: str) -> list[dict[str, Any]] | None: ...


@dataclass(frozen=True)
class JobRepoReadDependencies:
    """Collaborators for one repo read, resolved per invocation.

    ``forge`` is rebound during ``lifespan`` and ``resolve_job_repo`` reads
    the store, so the application rebuilds this dataclass per request rather
    than capturing it at import.
    """

    forge: RepoForge
    resolve_job_repo: Callable[[str], Awaitable[tuple[str, str | None]]]
    get_job: Callable[[str], Awaitable[dict[str, Any] | None]] | None = None


# Match the session download ceiling, including files that grow during a read.
MAX_JOB_FILE_BYTES = 50 * 1024 * 1024
MAX_JOB_LIST_BYTES = 4 * 1024 * 1024
MAX_JOB_LIST_ENTRIES = 10_000


def uses_virtual_job_files(job: dict[str, Any]) -> bool:
    import json

    try:
        contract = resolve_workspace_contract(job)
    except WorkspaceContractError:
        raise HTTPException(409, "Job workspace assignment is unavailable") from None
    context = job.get("context") or {}
    if isinstance(context, str):
        context = json.loads(context)
    # Older upgrades may retain the virtual request in config_override.
    # Even a released container leaves a durable record of the upgrade.
    return contract.assigned_backend == "virtual" and not (
        context.get("workspace_container") or context.get("vm")
    )


def _virtual_path_syntax(path: str) -> str:
    from orchestrator.services.canvas_files import (
        CanvasFileError,
        canonical_workspace_path,
    )

    try:
        path = canonical_workspace_path(path)
    except CanvasFileError:
        raise HTTPException(422, "File path must be a relative POSIX path") from None
    return path


def _virtual_path(path: str, *, directory: bool = False) -> str:
    if directory and path == "":
        return ""
    path = _virtual_path_syntax(path)
    if not virtual_job_file_visible(path):
        raise HTTPException(404, "File not found")
    return path


def _virtual_prefix(job_id: str) -> str:
    try:
        return f"jobs/{UUID(job_id)}/"
    except ValueError:
        raise HTTPException(422, "Invalid job ID") from None


async def _check_file_source(
    job_id: str, dependencies: JobRepoReadDependencies
) -> None:
    if dependencies.get_job is not None:
        fresh = await dependencies.get_job(job_id)
        if fresh is None or not uses_virtual_job_files(fresh):
            raise HTTPException(409, "Job workspace changed; reload its files")


def _check_virtual_ref(ref: str | None) -> None:
    if ref is not None:
        raise HTTPException(400, "Virtual workspace files have no Git revisions")


def _visible_virtual_files(
    store: Any, prefix: str, directory: str
) -> Iterator[tuple[str, int]]:
    """``(path in the workspace, size)`` of every file a reader may see."""
    for entry in store.list_bounded(
        directory, MAX_JOB_LIST_BYTES, MAX_JOB_LIST_ENTRIES
    ):
        if not entry.key.startswith(directory):
            raise HTTPException(503, "Workspace storage returned an invalid path")
        relative = entry.key[len(prefix) :]
        if ".." in relative.split("/"):
            raise HTTPException(503, "Workspace storage returned an invalid path")
        try:
            _virtual_path_syntax(relative)
        except HTTPException:
            continue
        if virtual_job_file_visible(relative):
            yield relative, entry.size


async def list_virtual_job_tree(job_id: str) -> list[dict[str, Any]]:
    """Every visible file of a virtual job, in the shape of a Git tree listing."""
    prefix = _virtual_prefix(job_id)
    return await with_virtual_workspace_store(
        lambda store: [
            {"type": "blob", "path": path, "size": size}
            for path, size in _visible_virtual_files(store, prefix, prefix)
        ]
    )


async def read_virtual_job_file(job_id: str, path: str) -> bytes:
    """One visible file of a virtual job, up to :data:`MAX_JOB_FILE_BYTES`."""
    key = _virtual_prefix(job_id) + _virtual_path(path)
    raw = await with_virtual_workspace_store(
        lambda store: store.get_bounded(key, MAX_JOB_FILE_BYTES)
    )
    if len(raw) > MAX_JOB_FILE_BYTES:
        raise HTTPException(413, "File is too large")
    return raw


async def _list_virtual_files(job_id: str, path: str) -> list[dict[str, Any]]:
    path = _virtual_path(path, directory=True)
    prefix = _virtual_prefix(job_id)
    directory = prefix + (path + "/" if path else "")

    def list_files(store: Any) -> list[dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        # Descendants are needed to omit directories containing only hidden files.
        for relative, size in _visible_virtual_files(store, prefix, directory):
            tail = relative[len(directory) - len(prefix) :]
            name, separator, _rest = tail.partition("/")
            child = (path + "/" if path else "") + name
            result[name] = {
                "name": name,
                "path": child,
                "type": "dir" if separator else "file",
                "size": 0 if separator else size,
            }
        return sorted(result.values(), key=lambda entry: entry["path"])

    return await with_virtual_workspace_store(list_files)


async def _read_job_bytes(
    *,
    job_id: str,
    path: str,
    ref: str | None,
    authorized_job: dict[str, Any] | None,
    dependencies: JobRepoReadDependencies,
) -> tuple[str, bytes]:
    if authorized_job is not None and uses_virtual_job_files(authorized_job):
        _check_virtual_ref(ref)
        path = _virtual_path(path)
        raw = await read_virtual_job_file(job_id, path)
        await _check_file_source(job_id, dependencies)
        return path, raw
    if not dependencies.forge.is_initialized:
        raise HTTPException(503, "Gitea not available")
    repo_name, job_branch = await dependencies.resolve_job_repo(job_id)
    raw = await dependencies.forge.get_file_bytes(
        repo_name, path, ref=ref or job_branch
    )
    if raw is None:
        raise HTTPException(
            404,
            f"File '{path}' not found in repo for job '{job_id}', or too large to read",
        )
    return path, raw


async def download_job_file(
    *,
    job_id: str,
    path: str,
    ref: str | None,
    authorized_job: dict[str, Any],
    dependencies: JobRepoReadDependencies,
) -> tuple[str, bytes]:
    path, raw = await _read_job_bytes(
        job_id=job_id,
        path=path,
        ref=ref,
        authorized_job=authorized_job,
        dependencies=dependencies,
    )

    if not raw and not uses_virtual_job_files(authorized_job):
        # Gitea can omit a large file's content while still answering 200.
        # Its listing distinguishes that case from a real empty file.
        repo_name, job_branch = await dependencies.resolve_job_repo(job_id)
        parent = path.rsplit("/", 1)[0] if "/" in path else ""
        entries = await dependencies.forge.list_contents(
            repo_name, parent, ref=ref or job_branch
        )
        if entries is None:
            raise HTTPException(503, "File size could not be verified")
        if any(
            entry.get("path") == path and entry.get("size", 0) > 0 for entry in entries
        ):
            raise HTTPException(413, "File content was not served by Git")
    return path, raw


async def list_repo_contents(
    *,
    job_id: str,
    path: str,
    ref: str | None,
    dependencies: JobRepoReadDependencies,
    authorized_job: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """List directory contents of a job's Gitea repository.

    Proxies the Gitea contents API so the cockpit doesn't need Gitea credentials.

    Returns:
        List of entries, each with: name, path, type ("file"|"dir"), size
    """
    if authorized_job is not None and uses_virtual_job_files(authorized_job):
        _check_virtual_ref(ref)
        contents = await _list_virtual_files(job_id, path)
        await _check_file_source(job_id, dependencies)
        return contents

    if not dependencies.forge.is_initialized:
        raise HTTPException(
            status_code=503,
            detail="Gitea not available",
        )

    repo_name, job_branch = await dependencies.resolve_job_repo(job_id)
    contents = await dependencies.forge.list_contents(
        repo_name, path, ref=ref or job_branch
    )

    if contents is None:
        raise HTTPException(
            status_code=404,
            detail=f"Path '{path or '/'}' not found in repo for job '{job_id}'",
        )

    return contents


async def get_repo_file(
    *,
    job_id: str,
    path: str,
    ref: str | None,
    dependencies: JobRepoReadDependencies,
    authorized_job: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Get file content from a job's Gitea repository.

    Returns:
        Dict with path, content, encoding and size. ``encoding`` is
        ``"utf-8"`` (``content`` is the text, ``size`` its length) or
        ``"base64"`` (``content`` is a binary file's bytes base64-encoded,
        ``size`` the byte count).
    """
    path, raw = await _read_job_bytes(
        job_id=job_id,
        path=path,
        ref=ref,
        authorized_job=authorized_job,
        dependencies=dependencies,
    )

    try:
        content = raw.decode("utf-8")
    except UnicodeDecodeError:
        return {
            "path": path,
            "content": base64.b64encode(raw).decode("ascii"),
            "encoding": "base64",
            "size": len(raw),
        }

    return {
        "path": path,
        "content": content,
        "encoding": "utf-8",
        "size": len(content),
    }


async def list_repo_commits(
    *,
    job_id: str,
    sha: str,
    since_ref: str | None,
    page: int,
    limit: int,
    dependencies: JobRepoReadDependencies,
) -> dict[str, Any]:
    """List git commits for a job's repository.

    If since_ref is provided, returns only commits between since_ref and sha
    using git compare. Otherwise lists commits from sha.

    Returns:
        Dict with commits list and total count
    """
    if not dependencies.forge.is_initialized:
        raise HTTPException(status_code=503, detail="Gitea not available")

    repo_name, job_branch = await dependencies.resolve_job_repo(job_id)
    effective_sha = sha if sha != "main" else (job_branch or sha)

    if since_ref:
        # Commits-endpoint pagination with a client-side cut, not the compare
        # API: Gitea 1.22 compare 404s on SHA bases and always pays a
        # per-commit `git diff` server-side (ignores `stat=false`).
        compare = await dependencies.forge.get_commits_between(
            repo_name, since_ref, effective_sha
        )
        if compare is None:
            raise HTTPException(
                status_code=404,
                detail=f"Could not compare {since_ref}...{effective_sha} in repo for job '{job_id}'",
            )
        return compare
    else:
        commits = await dependencies.forge.get_commits(
            repo_name, sha=effective_sha, page=page, limit=limit
        )
        if commits is None:
            raise HTTPException(
                status_code=404,
                detail=f"No commits found in repo for job '{job_id}'",
            )
        return {"total_commits": len(commits), "commits": commits}


async def get_repo_diff(
    *,
    job_id: str,
    base: str,
    head: str,
    dependencies: JobRepoReadDependencies,
) -> dict[str, str]:
    """Get unified diff between two refs in a job's repository.

    Returns:
        Dict with base, head, and diff text
    """
    if not dependencies.forge.is_initialized:
        raise HTTPException(status_code=503, detail="Gitea not available")

    repo_name, _job_branch = await dependencies.resolve_job_repo(job_id)
    diff_text = await dependencies.forge.get_diff(repo_name, base, head)

    if diff_text is None:
        raise HTTPException(
            status_code=404,
            detail=f"Could not get diff {base}...{head} in repo for job '{job_id}'",
        )

    return {"base": base, "head": head, "diff": diff_text}


async def list_repo_tags(
    *,
    job_id: str,
    all_jobs: bool,
    dependencies: JobRepoReadDependencies,
) -> list[dict[str, Any]]:
    """List tags in a job's repository.

    By default, only returns tags for the specified job (namespaced by
    job short ID prefix). Set all_jobs=True to return all tags in the repo.

    Returns:
        List of tags with name, sha, and message
    """
    if not dependencies.forge.is_initialized:
        raise HTTPException(status_code=503, detail="Gitea not available")

    repo_name, _job_branch = await dependencies.resolve_job_repo(job_id)
    tags = await dependencies.forge.get_tags(repo_name)

    if tags is None:
        raise HTTPException(
            status_code=404,
            detail=f"No tags found in repo for job '{job_id}'",
        )

    # Filter to this job's tags unless all_jobs requested
    if not all_jobs:
        short_id = job_id[:8]
        tags = [t for t in tags if t["name"].startswith(f"{short_id}-")]

    return tags
