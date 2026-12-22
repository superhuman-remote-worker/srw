"""HTTP adapters for job artifacts with per-app dependencies.

Access on every route goes through ``require_job_access``, which enforces both
user visibility AND the MCP/officer ``project:<uuid>`` scope
(``_scope_permits_project``) — an opaque evidence ID alone conveys no access,
and a guessed ID from another project 403s before the manifest is touched.
"""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from orchestrator.security.access import require_job_access
from orchestrator.services import job_artifacts

router = APIRouter()


@dataclass(frozen=True)
class JobArtifactDependencies:
    store: Any
    artifacts: job_artifacts.JobArtifactDependencies
    require_job_access: Callable[..., Awaitable[Any]] = require_job_access


def get_job_artifact_dependencies(request: Request) -> JobArtifactDependencies:
    return request.app.state.job_artifacts_dependencies_factory()


@router.get("/api/jobs/{job_id}/evidence")
async def list_job_evidence_route(
    request: Request,
    job_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """List the typed evidence manifest recorded at completion."""
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.list_job_evidence_route(
        job_id=job_id, authorized_job=job, dependencies=dependencies.artifacts
    )


@router.get("/api/jobs/{job_id}/completion-report")
async def get_job_completion_report_route(
    request: Request,
    job_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """The server-recorded completion report entry (404 when none exists)."""
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.get_job_completion_report_route(
        job_id=job_id, authorized_job=job, dependencies=dependencies.artifacts
    )


@router.get("/api/jobs/{job_id}/evidence/{evidence_id}")
async def read_job_evidence_route(
    request: Request,
    job_id: str,
    evidence_id: str,
    offset: int = Query(default=0, ge=0),
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """Read one evidence entry by opaque ID, resolved at its pinned revision.

    The ID is authorized against (caller project, job project, evidence job)
    on every read; the server never accepts a model-supplied path and never
    reads a revision other than the one pinned in the manifest.
    """
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.read_job_evidence_route(
        job_id=job_id,
        evidence_id=evidence_id,
        offset=offset,
        authorized_job=job,
        dependencies=dependencies.artifacts,
    )


@router.get("/api/jobs/{job_id}/result")
async def get_job_result(
    request: Request,
    job_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """What the job handed in and what the server found (404 before its first
    completion).

    The verdict with its reasons, every named deliverable as found in the job's
    repository at the completion commit, the evidence, the agent's own checks
    and the reviewer's open findings. Works for finished jobs too.
    """
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.get_job_result(
        job_id=job_id, authorized_job=job, dependencies=dependencies.artifacts
    )


@router.get("/api/jobs/{job_id}/result/items/{item_id}/content")
async def get_job_result_item_content(
    request: Request,
    job_id: str,
    item_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> Response:
    """The bytes of one deliverable or evidence item, by its ID in the result.

    The server decides the type from the bytes. All text, HTML included, is
    sent as plain text, and what the page cannot show is an attachment, so
    nothing an agent wrote can run on this origin. Secret-shaped values are
    removed from evidence text; ``X-Redacted-Count`` says how many.
    """
    _, job = await dependencies.require_job_access(request, dependencies.store, job_id)
    artifacts = dependencies.artifacts
    try:
        item = await artifacts.results.open_result_item(
            job, item_id, store=artifacts.store, forge=artifacts.forge
        )
    except job_artifacts.ItemUnavailable as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc
    disposition = "inline" if item.inline else "attachment"
    headers = {
        "Content-Disposition": (
            f"{disposition}; filename*=UTF-8''{quote(item.filename, safe='')}"
        ),
        "Content-Type": item.media_type,
        "Content-Security-Policy": "sandbox; default-src 'none'",
        "X-Content-Type-Options": "nosniff",
        "Cache-Control": "private, no-store",
        "Referrer-Policy": "no-referrer",
    }
    if item.redacted_count:
        headers["X-Redacted-Count"] = str(item.redacted_count)
    return Response(content=item.data, headers=headers)


@router.get("/api/jobs/{job_id}/todos")
async def get_job_todos(
    request: Request,
    job_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """Get all todos for a job (current + archives) from its Gitea repo.

    Reads the committed state as of the worker's last phase-boundary push:
    ``todos.yaml`` at the job branch head plus ``archive/todos_*.md`` phase
    archives.

    Gracefully degrades — Gitea unavailable or repo/files missing yields the
    empty shape instead of an error, because the cockpit todo view renders
    this response directly.

    Returns:
        Dict with:
        - job_id: Job UUID
        - current: Current todos from todos.yaml (if the worker pushed one)
        - archives: List of archived todo files
        - has_workspace: Whether the job's Gitea repo was reachable
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.get_job_todos(
        job_id=job_id, dependencies=dependencies.artifacts
    )


@router.get("/api/jobs/{job_id}/todos/current")
async def get_current_todos(
    request: Request,
    job_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """Get current active todos from todos.yaml in the job's Gitea repo.

    Committed state as of the worker's last phase-boundary push.

    Returns:
        Dict with todos list and metadata, or 404 if not found
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.get_current_todos(
        job_id=job_id, dependencies=dependencies.artifacts
    )


@router.get("/api/jobs/{job_id}/todos/archives")
async def list_todo_archives(
    request: Request,
    job_id: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> list[dict[str, Any]]:
    """List archived todo files from the job repo's ``archive/`` directory.

    Committed state as of the worker's last phase-boundary push. Empty list
    when Gitea is unavailable or the repo has no archives yet.

    Returns:
        List of archive metadata (filename, phase_name, timestamp)
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.list_todo_archives(
        job_id=job_id, dependencies=dependencies.artifacts
    )


@router.get("/api/jobs/{job_id}/todos/archives/{filename}")
async def get_archived_todos(
    request: Request,
    job_id: str,
    filename: str,
    *,
    dependencies: JobArtifactDependencies = Depends(get_job_artifact_dependencies),
) -> dict[str, Any]:
    """Get parsed content of an archived todo file from the job's Gitea repo.

    Committed state as of the worker's last phase-boundary push.

    Args:
        job_id: Job UUID
        filename: Archive filename (e.g., "todos_phase1_20260124_183618.md")

    Returns:
        Dict with parsed todos, summary, and metadata
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_artifacts.get_archived_todos(
        job_id=job_id, filename=filename, dependencies=dependencies.artifacts
    )
