"""Translate project requests and answers at the note command boundary."""

from uuid import UUID

from fastapi import HTTPException

from orchestrator.schemas.knowledge import KnowledgeNoteUpdate
from orchestrator.security.access import project_is_archived
from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_graph, kb_note_commands as commands
from orchestrator.services.kb_materialize import note_repo_path
from orchestrator.services.kb_note_operations import check_owner
from orchestrator.services.kb_reindex import VALID_STATUSES
from orchestrator.services.knowledge_operations import KnowledgeOperationDependencies
from shared.runtime.services.knowledge_store import KnowledgeStore


async def write(
    project: dict,
    note_id: str,
    body: KnowledgeNoteUpdate | None,
    *,
    user: dict,
    dependencies: KnowledgeOperationDependencies,
) -> dict:
    kb = KnowledgeBase(
        UUID(str(project["id"])),
        project.get("name", ""),
        project["role"],
        archived=project_is_archived(project),
    )
    try:
        return await _write(kb, note_id, body, commands.Actor.of(user), dependencies)
    except KnowledgeApiError as error:
        if error.status_code == 412:
            raise HTTPException(
                409, "The note changed. Read it again before deleting it."
            ) from error
        raise HTTPException(
            error.status_code, error.detail["message"], headers=error.headers
        ) from error


async def _write(kb, note_id, body, actor, dependencies):
    db = dependencies.vector_db
    row = None
    if body is None:
        # Keep the version from before Git's check so cleanup cannot remove a new edit.
        row = await db.fetchrow(
            "SELECT note_type AS type, tags, path, blob_sha FROM knowledge_index "
            "WHERE project_id = $1 AND note_id = $2",
            kb.id,
            note_id,
        )
        version = row["blob_sha"] if row else None
        command = commands.Delete(
            note_id,
            guard=commands.Guard(version),
            indexed_path=row["path"] if row else None,
            pin_first_version=version is None,
        )
    else:
        if body.status and body.status not in VALID_STATUSES:
            raise HTTPException(
                400, f"Invalid status '{body.status}'. Must be one of: {VALID_STATUSES}"
            )
        if not (body.status or body.add_tags or body.remove_tags):
            return {"status": "no_changes"}
        command = commands.Change(
            note_id,
            fields={"status": body.status} if body.status else {},
            tags_add=tuple(body.add_tags or ()),
            tags_remove=tuple(body.remove_tags or ()),
        )

    try:
        result = await commands.run(command, kb, actor=actor, dependencies=dependencies)
    except KnowledgeApiError as error:
        code = error.detail["code"]
        if code == "not_found" and body is None and row:
            return await _delete_fileless(kb, note_id, row, dependencies)
        if code == "not_found" or (body is None and code == "no_repository"):
            raise _missing(kb, note_id) from error
        raise

    if body is None:
        return {
            "status": "deleted",
            "file_removed": True,
            "row_deleted": not await db.fetchval(
                "SELECT 1 FROM knowledge_index WHERE project_id = $1 AND note_id = $2",
                kb.id,
                note_id,
            ),
            "path": result["path"],
        }
    indexed = result["index"]["text"] == "ready"
    return {
        "status": "updated",
        "canonical_state": "canonical",
        "projection_state": "synced" if indexed else "pending",
        "intent_id": None,
    }


async def _delete_fileless(kb, note_id, row, dependencies):
    """Git found no note. Only the matching index entry can still go."""
    check_owner(kb, row, {})
    store = KnowledgeStore(db=dependencies.vector_db, embedding_service=None)
    path = row["path"]
    if path:
        dropped = await store.delete_kb_note(kb.id, path, expected=row["blob_sha"])
    else:
        dropped = await store.delete_pathless_note(kb.id, note_id)
    if not dropped:
        raise _missing(kb, note_id)
    kb_graph.schedule(dependencies, kb.id, removed=(note_id,))
    return {
        "status": "deleted",
        "file_removed": False,
        "row_deleted": True,
        "path": path or note_repo_path(note_id),
    }


def _missing(kb, note_id):
    return HTTPException(404, f"Note '{note_id}' not found in project '{kb.id}'")
