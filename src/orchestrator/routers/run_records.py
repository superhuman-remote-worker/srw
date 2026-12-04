"""Run record downloads: one job, one session, or a project page by page.

Every route serves pre-built bytes (``Response(content=...)``): the default
JSON response class would serialise the document again and change the bytes
whose digest a reader cites. Gates are the ones the job and session reads
use; the record itself is the same for every reader who passes them.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import StreamingResponse

from orchestrator.database.audit_store import AuditReadError
from orchestrator.security.access import (
    require_job_access,
    require_personal_scope,
    require_project_member,
    require_thread_owner,
    require_token_scopes,
)
from orchestrator.services import run_record

router = APIRouter()

AUDIT_UNREADABLE = (
    "The audit store is configured but could not be read, so no run record "
    "was served: one built now would leave out what the model received. "
    "Try again later."
)
#: A run record names a job's configuration and inputs: never cached.
_NO_STORE = "private, no-store"


@dataclass(frozen=True)
class RunRecordDependencies:
    """Per-app store, record reads and the gates of the routes."""

    store: Any
    records: run_record.RunRecordReadDependencies
    require_job_access: Callable[..., Awaitable[Any]] = require_job_access
    require_thread_owner: Callable[..., Awaitable[Any]] = require_thread_owner
    require_project_member: Callable[..., Awaitable[Any]] = require_project_member
    require_personal_scope: Callable[..., Awaitable[Any]] = require_personal_scope
    require_token_scopes: Callable[..., Awaitable[Any]] = require_token_scopes


def get_run_record_dependencies(request: Request) -> RunRecordDependencies:
    return request.app.state.run_record_dependencies_factory()


def _download(record: run_record.RunRecord) -> Response:
    return Response(
        content=record.body(),
        media_type="application/json",
        headers={
            "Cache-Control": _NO_STORE,
            "ETag": f'"{record.digest}"',
            "Content-Disposition": (
                f'attachment; filename="run-record-{record.work_id}.json"'
            ),
        },
    )


@router.get("/api/jobs/{job_id}/run-record")
async def get_job_run_record(
    request: Request,
    job_id: str,
    *,
    dependencies: RunRecordDependencies = Depends(get_run_record_dependencies),
) -> Response:
    """Download the job's run record (auth: anyone who can read the job).

    One canonical JSON document (RFC 8785) that says how the job ran, built
    from what SRW recorded when it decided each fact: the configuration as
    requested and as resolved with the orchestrator build that rendered it,
    every start with its agent, pod image digests, orchestrator, workspace,
    network, connectors as delivered and the values added at dispatch, what
    the model received as the audit store holds it, and a ``not_recorded``
    list of what SRW cannot know. Credentials are never in it, and every
    reader gets the same bytes.

    The body is ``{"digest", "record", "texts"}``: ``digest`` is
    ``sha256:<hex>`` of the canonical bytes of ``record``, which appear
    verbatim in the body; strings of 1 KiB or more are replaced in ``record``
    by ``{"$text": "sha256:<hex>", "bytes": N}`` and listed once in ``texts``.
    ``ETag`` is the digest. A job that is still running has
    ``record.work.final`` false and its record still changes.

    503 when the audit store is configured but cannot be read: a record
    without the model inputs would differ from the one served once it is
    back.
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    try:
        record = await run_record.read_job_run_record(
            job_id, dependencies=dependencies.records
        )
    except AuditReadError as exc:
        raise HTTPException(status_code=503, detail=AUDIT_UNREADABLE) from exc
    if record is None:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
    return _download(record)


@router.get("/api/persistent/threads/{thread_id}/run-record")
async def get_thread_run_record(
    request: Request,
    thread_id: str,
    *,
    dependencies: RunRecordDependencies = Depends(get_run_record_dependencies),
) -> Response:
    """Download the session's run record (auth: owner).

    The same document as a job's run record: each generation of the
    session's frozen configuration (a settings change publishes a new one),
    each attach and stateless turn as a start, and the model inputs the
    audit store holds under the session. Sessions write no audit receipt, so
    the record cannot say whether every model call was archived.

    503 when the audit store is configured but cannot be read.
    """
    await dependencies.require_thread_owner(request, dependencies.store, thread_id)
    try:
        record = await run_record.read_thread_run_record(
            thread_id, dependencies=dependencies.records
        )
    except AuditReadError as exc:
        raise HTTPException(status_code=503, detail=AUDIT_UNREADABLE) from exc
    if record is None:
        raise HTTPException(status_code=404, detail="Thread not found")
    return _download(record)


@router.get("/api/projects/{project_id}/run-records")
async def list_project_run_records(
    request: Request,
    project_id: str,
    since: datetime | None = Query(
        default=None, description="Only work created at or after this time"
    ),
    until: datetime | None = Query(
        default=None,
        description=(
            "Only work created before this time; the first page fixes it "
            "(default: now) into the cursor"
        ),
    ),
    limit: int = Query(
        default=run_record.PAGE_LIMIT_DEFAULT,
        ge=1,
        le=run_record.PAGE_LIMIT_MAX,
        description="Records in this page",
    ),
    cursor: str | None = Query(
        default=None, description="The previous page's X-Next-Cursor"
    ),
    kind: Literal["job", "session"] = Query(
        default="job",
        description="job: the project's jobs; session: your sessions in it",
    ),
    *,
    dependencies: RunRecordDependencies = Depends(get_run_record_dependencies),
) -> Response:
    """Export the run records of a project's jobs or sessions, one page per
    request (auth: project member).

    Works come in creation order, at most ``limit`` (default 200) per page.
    The body is newline-delimited JSON (``application/x-ndjson``), each line
    canonical JSON (RFC 8785): ``{"type": "text", "sha256", "body"}`` for each
    long text the page has not sent yet, then
    ``{"type": "record", "digest", "record"}``, whose ``record`` bytes are
    exactly those of the single-record download. A text is sent once per
    page; its key is the ``$text`` value records use.

    The ``X-Next-Cursor`` response header carries the cursor of the next page
    and is absent on the last. The first page fixes ``until`` (default: now),
    so work created during the export never shifts its pages; repeating
    ``since``, ``until`` or ``kind`` with a different value than the cursor
    holds is refused (400). Nothing is held open between pages: an
    interrupted export resumes from the last cursor it received.

    ``kind=session`` lists the caller's own sessions in the project (an
    admin's: everyone's) and also needs the ``chat:read`` token scope.

    503 when the audit store is configured but cannot be read; a page whose
    audit read fails after it started ends early, and the client asks for
    the same page again.
    """
    user, _project = await dependencies.require_project_member(
        request, dependencies.store, project_id
    )
    owner_id = None
    if kind == "session":
        # A session is personal: the session read's own rules apply here.
        await dependencies.require_personal_scope(
            request,
            dependencies.store,
            user,
            resource_type="project",
            resource_id=project_id,
        )
        await dependencies.require_token_scopes(
            request,
            dependencies.store,
            user,
            "chat:read",
            resource_type="project",
            resource_id=project_id,
        )
        if not user.get("is_admin"):
            owner_id = user["id"]
    try:
        position = run_record.page_position(
            project_id,
            kind=kind,
            since=since,
            until=until,
            cursor=cursor,
            now=dependencies.records.now(),
        )
    except run_record.CursorError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    page = await run_record.open_project_page(
        position, limit=limit, owner_id=owner_id, dependencies=dependencies.records
    )
    lines = run_record.iter_page_lines(page, dependencies=dependencies.records)
    # The first record is built before the response starts, so an audit
    # store that is down answers 503 instead of an empty page.
    try:
        first = await anext(lines, None)
    except AuditReadError as exc:
        raise HTTPException(status_code=503, detail=AUDIT_UNREADABLE) from exc

    async def body() -> AsyncIterator[bytes]:
        if first is not None:
            yield first
        async for line in lines:
            yield line

    headers = {"Cache-Control": _NO_STORE}
    if page.next_cursor is not None:
        headers["X-Next-Cursor"] = page.next_cursor
    return StreamingResponse(body(), media_type="application/x-ndjson", headers=headers)
