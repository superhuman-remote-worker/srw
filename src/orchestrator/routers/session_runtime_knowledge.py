"""Open and find files as the session or job behind a runtime credential."""

import json
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response

from orchestrator.routers.knowledge_bases import (
    KnowledgeBasesDependencies,
    get_knowledge_bases_dependencies,
)
from orchestrator.schemas.knowledge_bases import KnowledgeSearch
from orchestrator.security.access import require_internal_service
from orchestrator.services import (
    kb_files,
    kb_history,
    knowledge_bases,
    knowledge_runtime,
)

router = APIRouter(prefix="/api/session-runtime/knowledge")


@router.get("/file")
async def read_file(
    request: Request,
    kb: UUID,
    path: str,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> Response:
    await require_internal_service(request)
    service = dependencies.service
    try:
        bases = await knowledge_runtime.file_bases(
            request, request.app.state.runtime_connectors_factory(), [kb]
        )
        if (
            not bases
            or path.lower().endswith(".md")
            or any(part.startswith(".") for part in path.split("/"))
        ):
            raise kb_files.missing(path)
        kb_files.check_path(path)
        history = await kb_history.history(bases[0], service, dependencies.feeds)
        ref, files = await history.file_at(path, None)
        data = await history.read_bytes(ref, files, path, kb_files.AGENT_READ_LIMIT)
    except HTTPException as error:
        if error.status_code in (403, 404, 409, 422):
            raise kb_files.missing(path) from None
        raise
    response = kb_files.response(
        path, files.versions[path], data, kb_files.media_type(path, data)
    )
    notes = await knowledge_runtime.showing_notes(service.vector_db, kb, path)
    response.headers["X-Knowledge-Notes"] = json.dumps(notes)
    return response


@router.post("/search-files")
async def search_files(
    request: Request,
    body: KnowledgeSearch,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict:
    await require_internal_service(request)
    bases = await knowledge_runtime.file_bases(
        request, request.app.state.runtime_connectors_factory(), body.bases
    )
    if not bases:
        return {"files": []}
    narrowed = body.model_copy(
        update={"bases": [kb.id for kb in bases], "limit": min(5, body.limit)}
    )
    files = await knowledge_bases.search_files(
        bases, narrowed, dependencies=dependencies.service
    )
    return {"files": files[:5]}
