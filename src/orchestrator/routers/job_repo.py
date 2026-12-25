"""Authorized job file browsing and Git history.

Every route uses the existing job access and project scope gate.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from starlette.responses import JSONResponse

from orchestrator.security.access import require_job_access
from orchestrator.services import job_repo_reads
from orchestrator.services.canvas_files import (
    MATERIALIZATION_QUEUE_TIMEOUT,
    MAX_BUFFERED_RESPONSES,
    CanvasFileError,
    CanvasResponseLease,
    acquire_canvas_response_lease,
)

router = APIRouter()


# Job files share the response buffers with Canvas and session downloads. They
# may take half, so slow job downloads leave room for the other two.
_JOB_FILE_SLOTS = asyncio.Semaphore(max(1, MAX_BUFFERED_RESPONSES // 2))


class _JobFileLease:
    """A job file slot and a shared response buffer, released together."""

    def __init__(self, buffer: CanvasResponseLease):
        self._leases = (buffer, CanvasResponseLease(_JOB_FILE_SLOTS))

    @classmethod
    async def acquire(cls) -> _JobFileLease:
        try:
            await asyncio.wait_for(
                _JOB_FILE_SLOTS.acquire(), max(0.1, MATERIALIZATION_QUEUE_TIMEOUT)
            )
        except TimeoutError:
            raise HTTPException(503, "Workspace storage is busy") from None
        try:
            return cls(await acquire_canvas_response_lease())
        except BaseException:
            _JOB_FILE_SLOTS.release()
            raise

    def release(self) -> None:
        for lease in self._leases:
            lease.release()


class _LeasedFileResponse(Response):
    """Keep file response capacity until ASGI sends the body or fails."""

    def __init__(self, *args: Any, lease: _JobFileLease, **kwargs: Any):
        super().__init__(*args, **kwargs)
        self._lease = lease

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._lease.release()


@dataclass(frozen=True)
class JobRepoDependencies:
    """Per-app auth store and repo-read operations; no store ownership here."""

    store: Any
    repo_reads: job_repo_reads.JobRepoReadDependencies
    require_job_access: Callable[..., Awaitable[Any]] = require_job_access


def get_job_repo_dependencies(request: Request) -> JobRepoDependencies:
    """Resolve collaborators only from the application handling this request."""
    return request.app.state.job_repo_dependencies_factory()


# =============================================================================
# Workspace Browser Endpoints (Gitea proxy)
# =============================================================================


@router.get("/api/jobs/{job_id}/repo/contents")
async def list_repo_contents(
    request: Request,
    job_id: str,
    path: str = Query(default="", description="Directory path within the repo"),
    ref: str | None = Query(default=None, description="Branch, tag, or commit SHA"),
    *,
    dependencies: JobRepoDependencies = Depends(get_job_repo_dependencies),
) -> list[dict[str, Any]]:
    """List files from the job's workspace store or committed Git branch.

    Proxies the Gitea contents API so the cockpit doesn't need Gitea credentials.

    Returns:
        List of entries, each with: name, path, type ("file"|"dir"), size
    """
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    result = await job_repo_reads.list_repo_contents(
        job_id=job_id,
        authorized_job=job,
        path=path,
        ref=ref,
        dependencies=dependencies.repo_reads,
    )

    await dependencies.require_job_access(request, dependencies.store, job_id)
    return result


@router.get("/api/jobs/{job_id}/repo/file")
async def get_repo_file(
    request: Request,
    job_id: str,
    path: str = Query(..., description="File path within the repo"),
    ref: str | None = Query(default=None, description="Branch, tag, or commit SHA"),
    download: bool = Query(default=False, description="Download as an attachment"),
    *,
    dependencies: JobRepoDependencies = Depends(get_job_repo_dependencies),
) -> Any:
    """Read a job file as JSON, or download it as an inert attachment.

    Returns:
        Dict with path, content (text), and size
    """
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    lease: _JobFileLease | None = None
    try:
        if job_repo_reads.uses_virtual_job_files(job):
            lease = await _JobFileLease.acquire()
        if download is True:
            path, raw = await job_repo_reads.download_job_file(
                job_id=job_id,
                path=path,
                ref=ref,
                authorized_job=job,
                dependencies=dependencies.repo_reads,
            )
            await dependencies.require_job_access(request, dependencies.store, job_id)
            content = raw
            media_type = "application/octet-stream"
            headers = {
                "Content-Disposition": "attachment; filename*=UTF-8''"
                + quote(path.rsplit("/", 1)[-1], safe=""),
                "Cache-Control": "private, no-store",
                "X-Content-Type-Options": "nosniff",
                "Referrer-Policy": "no-referrer",
                "Content-Security-Policy": "default-src 'none'; sandbox",
            }
        else:
            result = await job_repo_reads.get_repo_file(
                job_id=job_id,
                authorized_job=job,
                path=path,
                ref=ref,
                dependencies=dependencies.repo_reads,
            )
            await dependencies.require_job_access(request, dependencies.store, job_id)
            if lease is None:
                return result
            content = JSONResponse(result).body
            media_type = "application/json"
            headers = {}
        if lease is None:
            return Response(content=content, media_type=media_type, headers=headers)
        response = _LeasedFileResponse(
            content=content, media_type=media_type, headers=headers, lease=lease
        )
        lease = None
        return response
    except CanvasFileError as exc:
        raise HTTPException(exc.status_code, "Workspace storage is busy") from exc
    finally:
        if lease is not None:
            lease.release()


@router.get("/api/jobs/{job_id}/repo/commits")
async def list_repo_commits(
    request: Request,
    job_id: str,
    sha: str = Query(
        default="main", description="Branch, tag, or commit SHA to list from"
    ),
    since_ref: str | None = Query(
        default=None, description="Only show commits after this ref"
    ),
    page: int = Query(default=1, ge=1, description="Page number"),
    limit: int = Query(default=20, ge=1, le=100, description="Max commits per page"),
    *,
    dependencies: JobRepoDependencies = Depends(get_job_repo_dependencies),
) -> dict[str, Any]:
    """List git commits for a job's repository.

    If since_ref is provided, returns only commits between since_ref and sha
    using git compare. Otherwise lists commits from sha.

    Returns:
        Dict with commits list and total count
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_repo_reads.list_repo_commits(
        job_id=job_id,
        sha=sha,
        since_ref=since_ref,
        page=page,
        limit=limit,
        dependencies=dependencies.repo_reads,
    )


@router.get("/api/jobs/{job_id}/repo/diff")
async def get_repo_diff(
    request: Request,
    job_id: str,
    base: str = Query(..., description="Base ref (commit SHA, tag, or branch)"),
    head: str = Query(default="HEAD", description="Head ref"),
    *,
    dependencies: JobRepoDependencies = Depends(get_job_repo_dependencies),
) -> dict[str, str]:
    """Get unified diff between two refs in a job's repository.

    Returns:
        Dict with base, head, and diff text
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_repo_reads.get_repo_diff(
        job_id=job_id,
        base=base,
        head=head,
        dependencies=dependencies.repo_reads,
    )


@router.get("/api/jobs/{job_id}/repo/tags")
async def list_repo_tags(
    request: Request,
    job_id: str,
    all_jobs: bool = False,
    *,
    dependencies: JobRepoDependencies = Depends(get_job_repo_dependencies),
) -> list[dict[str, Any]]:
    """List tags in a job's repository.

    By default, only returns tags for the specified job (namespaced by
    job short ID prefix). Set all_jobs=True to return all tags in the repo.

    Returns:
        List of tags with name, sha, and message
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_repo_reads.list_repo_tags(
        job_id=job_id,
        all_jobs=all_jobs,
        dependencies=dependencies.repo_reads,
    )
