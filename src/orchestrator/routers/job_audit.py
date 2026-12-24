"""HTTP adapters for job audit with per-app dependencies."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Any, Literal, Optional

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import AfterValidator
from pydantic_core import PydanticCustomError

from orchestrator.database.audit_store import AuditKind, AuditReadError, FilterCategory
from orchestrator.security.access import (
    require_job_access,
    require_job_access_or_thread_owner,
    require_thread_owner,
)
from orchestrator.security.auth import require_approved_user
from orchestrator.services import job_audit

router = APIRouter()


def _page_number(page: int) -> int:
    if page == 0:
        raise PydanticCustomError(
            "page_number", "Pages start at 1; -1 is the last page."
        )
    return page


PageNumber = Annotated[int, Query(ge=-1), AfterValidator(_page_number)]


@dataclass(frozen=True)
class JobAuditDependencies:
    store: Any
    audit_reader: job_audit.JobAuditReader
    require_admin: Callable[..., Awaitable[Any]]
    require_approved_user: Callable[..., Awaitable[Any]] = require_approved_user
    require_job_access: Callable[..., Awaitable[Any]] = require_job_access
    require_thread_owner: Callable[..., Awaitable[Any]] = require_thread_owner


def get_job_audit_dependencies(request: Request) -> JobAuditDependencies:
    return request.app.state.job_audit_dependencies_factory()


@router.get("/api/jobs/{job_id}/audit")
async def get_job_audit(
    request: Request,
    job_id: str,
    page: PageNumber = 1,
    page_size: int = Query(default=50, ge=1, le=200, alias="pageSize"),
    offset: Optional[int] = Query(default=None, ge=0),
    limit: Optional[int] = Query(default=None, ge=1, le=200),
    order: Literal["asc", "desc"] = Query(default="asc"),
    filter: FilterCategory = Query(default="all"),
    lean: bool = Query(default=False),
    after_id: Optional[int] = Query(default=None, ge=0),
    before_id: Optional[int] = Query(default=None, ge=1),
    kinds: Optional[list[AuditKind]] = Query(default=None),
    tool: Optional[list[str]] = Query(default=None, max_length=200),
    tool_except: Optional[list[str]] = Query(default=None, max_length=200),
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, Any]:
    """Get paginated audit entries for a job from the audit store.

    Two pagination styles are supported; use whichever you prefer:
        - offset/limit (REST-style): ?offset=50&limit=50
        - page/pageSize (legacy):    ?page=2&pageSize=50
    If both are provided, offset/limit wins. The response echoes both styles.

    A third style follows a job that is still running: ``after_id`` and
    ``before_id`` are exclusive bounds on the entry id (keyset paging). With
    either one set, offset and page are ignored, the page is the next
    ``limit`` entries inside the bounds in ``order``, and ``hasMore`` says
    whether entries remain inside the bounds. Entries written while a reader
    pages cannot repeat or hide a row, which they do under an offset:
        - newest page:            ?order=desc&after_id=0
        - the page of older rows: ?order=desc&before_id=<oldest id shown>
        - rows written since:     ?order=asc&after_id=<newest id shown>

    Which entries are read is a set of kinds, each repeatable:
        - ``kinds``: llm (model calls), tool (tool calls), memory (memory and
          knowledge steps), error (error and warning steps, and tool calls
          that failed), system (every other step: start, phase changes,
          checks, receipts). An entry is read when it is of one of them:
          ``?kinds=llm&kinds=tool`` is everything except memory, system steps
          and errors.
        - ``tool`` / ``tool_except`` narrow the tool calls among them to the
          named tools, or to every tool but the named ones. A failed call
          still counts as an error whatever its tool.
    ``total``, the pages and ``hasMore`` are of the filtered list;
    ``step_number`` stays the entry's number in the whole job. Without
    ``kinds``, ``filter`` (one category) applies as before.

    Query params:
        offset: Entries to skip (overrides page if set)
        limit: Max entries to return, max 200 (overrides pageSize if set)
        page: 1-indexed page number; -1 = last page
        pageSize: Entries per page, max 200
        order: asc (oldest first, default) or desc (newest first)
        filter: all, messages (llm), tools (tool), or errors (error)
        kinds: llm, tool, memory, error, system (repeatable; overrides filter)
        tool: With the tool kind, only calls of these tools (repeatable)
        tool_except: With the tool kind, no calls of these tools (repeatable)
        after_id: Only entries with a larger id (0 = from the start)
        before_id: Only entries with a smaller id
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_audit.get_job_audit(
        job_id=job_id,
        page=page,
        page_size=page_size,
        offset=offset,
        limit=limit,
        order=order,
        filter=filter,
        lean=lean,
        after_id=after_id,
        before_id=before_id,
        kinds=kinds,
        tool=tool,
        tool_except=tool_except,
        audit_reader=dependencies.audit_reader,
    )


@router.get("/api/jobs/{job_id}/audit/step/{step_id}")
async def get_audit_step(
    request: Request,
    job_id: str,
    step_id: int,
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, Any]:
    """Full detail for a single audit step (heavy payload + metadata).

    The lean list projection (``/audit?lean=true``) omits per-row arguments,
    tracebacks, state, and metadata; the debug UI fetches them on demand here when
    a row is expanded. The distinct ``/step/`` segment avoids colliding with the
    ``/audit/timerange`` route.
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_audit.get_audit_step(
        job_id=job_id, step_id=step_id, audit_reader=dependencies.audit_reader
    )


@router.get("/api/requests/{doc_id}")
async def get_request(
    request: Request,
    doc_id: str,
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, Any]:
    """Get a single LLM request by its audit-store request ID.

    Gated by the caller's access to the request's underlying job — admins
    pass; otherwise the embedded `job_id` is run through `require_job_access`.
    A session's request carries the thread ID there: its owner and admins read
    it, and an access token also needs `chat:read`.
    Requests without a `job_id` (legacy) are admin-only.
    """
    if not dependencies.audit_reader.is_available:
        raise HTTPException(status_code=503, detail="Audit store not available")

    try:
        llm_doc = await job_audit.read_request_document(
            doc_id=doc_id, audit_reader=dependencies.audit_reader
        )
        if llm_doc is None:
            # The store must be queried first; auth still precedes disclosure.
            await dependencies.require_approved_user(request, dependencies.store)
            raise HTTPException(status_code=404, detail=f"Request '{doc_id}' not found")
        job_id = llm_doc.get("job_id")
        if job_id:
            await require_job_access_or_thread_owner(
                request,
                dependencies.store,
                str(job_id),
                job_gate=dependencies.require_job_access,
                thread_gate=dependencies.require_thread_owner,
            )
        else:
            await dependencies.require_admin(request)
        return llm_doc
    except HTTPException:
        raise
    except AuditReadError as e:
        raise HTTPException(status_code=503, detail=job_audit.AUDIT_READ_FAILED) from e
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


@router.get("/api/jobs/{job_id}/audit/timerange")
async def get_audit_time_range(
    request: Request,
    job_id: str,
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, str] | None:
    """Get first and last timestamps for job audit entries.

    Returns:
        Dict with 'start' and 'end' ISO timestamps, or null if no entries / audit store unavailable
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_audit.get_audit_time_range(
        job_id=job_id, audit_reader=dependencies.audit_reader
    )


@router.get("/api/jobs/{job_id}/chat")
async def get_job_chat_history(
    request: Request,
    job_id: str,
    page: PageNumber = 1,
    page_size: int = Query(default=50, ge=1, le=200, alias="pageSize"),
    offset: Optional[int] = Query(default=None, ge=0),
    limit: Optional[int] = Query(default=None, ge=1, le=200),
    lean: bool = Query(default=False),
    order: Literal["asc", "desc"] = Query(default="asc"),
    after_id: Optional[int] = Query(default=None, ge=0),
    before_id: Optional[int] = Query(default=None, ge=1),
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, Any]:
    """Get paginated chat history for a job.

    Returns a clean sequential view of conversation turns without duplicates.
    Each entry contains the input message(s) that triggered an LLM response
    and the response itself.

    Two pagination styles are supported (mirrors ``/audit``):
        - offset/limit (REST-style): ?offset=50&limit=50
        - page/pageSize (legacy):    ?page=2&pageSize=50
    If both are provided, offset/limit wins. The response echoes both styles.

    Query params:
        offset: Entries to skip (overrides page if set)
        limit: Max entries to return, max 200 (overrides pageSize if set)
        page: Page number (1-indexed). Use -1 to request the last page.
        pageSize: Number of entries per page (max 200)
        lean: Strip full message bodies (previews + truncated markers only);
            hydrate single turns via ``/chat/entry/{entry_id}``.
        order: asc (oldest first, default) or desc (newest first)
        after_id: Only turns with a larger id (0 = from the start)
        before_id: Only turns with a smaller id

    ``after_id`` / ``before_id`` page by id exactly as on ``/audit`` (see
    there), for a job that is still running; each turn then carries its
    ``turn_number`` in the job.
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_audit.get_job_chat_history(
        job_id=job_id,
        page=page,
        page_size=page_size,
        offset=offset,
        limit=limit,
        lean=lean,
        order=order,
        after_id=after_id,
        before_id=before_id,
        audit_reader=dependencies.audit_reader,
    )


@router.get("/api/jobs/{job_id}/chat/entry/{entry_id}")
async def get_job_chat_entry(
    request: Request,
    job_id: str,
    entry_id: int,
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, Any]:
    """Full detail for a single chat turn (complete inputs/response bodies).

    The lean listing (``/chat?lean=true``) carries previews only; the debug
    chat panel hydrates a turn here when the user expands a message or tool
    result. The distinct ``/entry/`` segment mirrors ``/audit/step/{id}``.
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_audit.get_job_chat_entry(
        job_id=job_id, entry_id=entry_id, audit_reader=dependencies.audit_reader
    )


@router.get("/api/jobs/{job_id}/version")
async def get_job_version(
    request: Request,
    job_id: str,
    *,
    dependencies: JobAuditDependencies = Depends(get_job_audit_dependencies),
) -> dict[str, Any] | None:
    """Get job data version info for cache invalidation.

    Returns counts and timestamps that can be compared to cached values
    to determine if the cache needs to be refreshed.

    Returns:
        Dict with version, auditEntryCount, chatEntryCount, graphDeltaCount, lastUpdate
        Returns null if job has no audit data or the audit store is unavailable
    """
    await dependencies.require_job_access(request, dependencies.store, job_id)
    return await job_audit.get_job_version(
        job_id=job_id, audit_reader=dependencies.audit_reader
    )
