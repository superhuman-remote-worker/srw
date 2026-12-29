"""The knowledge bases a running agent can still open files in."""

from uuid import UUID

from fastapi import HTTPException, Request

from orchestrator.security.knowledge_access import KnowledgeBase
from orchestrator.services import runtime_actor
from orchestrator.services.implied_project_knowledge import (
    with_implied_project_knowledge,
)
from orchestrator.services.thread_project_authorization import (
    ThreadProjectAuthorizationDependencies,
    revalidate_thread_project_ids,
)
from shared.knowledge_bindings import build_knowledge_bindings


async def file_bases(
    request: Request,
    connectors: runtime_actor.RuntimeConnectors,
    requested: list[UUID],
) -> list[KnowledgeBase]:
    db = connectors.store
    actor = await runtime_actor.authorize_connector_runtime(
        db, request, action="knowledge"
    )
    if actor.caller_kind == "worker":
        grant = await runtime_actor.live_worker_job(db, actor)
        run = await db.get_job(str(grant["id"])) if grant else None
        projects = [actor.project_id] if actor.project_id else []
    else:
        run = await db.get_thread(actor.thread_id)
        projects = await runtime_actor._thread_project_ids(db, run) if run else []
    if not run:
        raise HTTPException(403, "Run unavailable")

    # An implied connector needs the membership check too, even on a job
    # whose stored selection is empty.
    projects = await revalidate_thread_project_ids(
        run, projects, dependencies=ThreadProjectAuthorizationDependencies(db)
    )
    if actor.caller_kind == "worker":
        rows = await connectors.job_connectors(run)
    else:
        ids = runtime_actor._metadata(run).get("datasource_ids")
        rows = await connectors.thread_connectors(run, ids, target_project_ids=projects)
    rows = await with_implied_project_knowledge(
        rows, store=db, project_ids=projects, created_at=run.get("created_at")
    )
    bindings = build_knowledge_bindings(project_ids=projects, datasources=rows or [])
    # Connected repositories index notes only.
    return [
        KnowledgeBase(binding.kb_id, binding.name, "viewer")
        for binding in bindings
        if binding.is_native and binding.kb_id in requested
    ]


async def showing_notes(db, kb_id: UUID, path: str) -> list[str]:
    rows = await db.fetch(
        """SELECT n.note_id
           FROM knowledge_file_links l JOIN knowledge_index n ON n.id=l.source_note_row
           WHERE l.kb_id=$1 AND n.kb_id=$1 AND l.file_path=$2
           GROUP BY n.id ORDER BY (n.status='active') DESC, n.note_id LIMIT 10""",
        kb_id,
        path,
    )
    return [row["note_id"] for row in rows]
