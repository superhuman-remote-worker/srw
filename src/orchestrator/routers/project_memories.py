"""A project's memories, for people.

* ``GET  /api/projects/{id}/memories``: who there is, and what the caller may do
* ``POST /api/projects/{id}/memories``: make one, or copy one
* ``GET``, ``PATCH``, ``DELETE …/memories/{memory}``: read, rename, delete
* ``POST …/{memory}/edits``, ``GET …/{memory}/history[/{commit}]``,
  ``POST …/{memory}/restore``: as for a person's own notes (``/api/me/memory``)

``{memory}`` is an ID or a name. Every member of the project reads; owners and
editors make and change memories; owners rename and delete them. In somebody's
personal project only they get in, an administrator does not. A person's own
notes are not here. An MCP caller is refused: the text of a memory reaches an
agent through its session or job.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response, status
from pydantic import BaseModel, Field

import shared.personal_memory as lines
from orchestrator.security.access import require_project_member
from orchestrator.services import memories, project_memories, run_memories
from orchestrator.services.memories import Access
from orchestrator.services.personal_memory import PersonalMemoryDependencies

router = APIRouter(prefix="/api/projects/{project_id}/memories")

MCP_REFUSED = "Memories are not available through the MCP server."
OWNERS_ONLY = "Only a project owner may do this."


@dataclass(frozen=True)
class ProjectMemoriesDependencies:
    store: Any
    memory: PersonalMemoryDependencies
    require_project_member: Callable[..., Awaitable[Any]] = require_project_member


def get_project_memories_dependencies(request: Request) -> ProjectMemoriesDependencies:
    return request.app.state.project_memories_dependencies_factory()


class MemoryCreate(BaseModel):
    name: str = Field(..., max_length=200, description="Unique in the project")
    copy_of: str | None = Field(
        None, description="A memory of the project to start from (ID or name)"
    )


class MemoryRename(BaseModel):
    name: str = Field(..., max_length=200)


class ProjectMemoryEdits(BaseModel):
    operations: list[dict[str, Any]] = Field(
        ..., description='Line operations: {"op": "add"|"replace"|"remove", ...}'
    )
    base_blob: str | None = Field(
        None, description="The version the edit is based on (the note's blob)"
    )


class ProjectMemoryRestore(BaseModel):
    commit: str | None = Field(
        None, description="The version to restore; empty writes the mirror back"
    )


@dataclass(frozen=True)
class _Caller:
    user_id: str
    role: str

    @property
    def writes(self) -> bool:
        return self.role in run_memories.WRITING_ROLES

    @property
    def manages(self) -> bool:
        return self.role == "owner"


async def _role(store: Any, user: dict[str, Any], project_id: str) -> str:
    """The caller's role for the project's memories, or why they have none.

    With the rights of this request, not of the account: a token without the
    ``admin`` scope and "view as user" act as an ordinary member."""
    if user.get("auth_method") == "mcp":
        raise HTTPException(403, MCP_REFUSED)
    role = await run_memories.role_in_project(
        store, str(user["id"]), project_id, is_admin=bool(user.get("is_admin"))
    )
    if role is None:
        raise HTTPException(403, "These memories belong to somebody else.")
    return role


async def require_memory_manager(
    store: Any, user: dict[str, Any], project_id: str
) -> None:
    """Who may delete a memory of the project, however they ask for it."""
    if await _role(store, user, project_id) != "owner":
        raise HTTPException(403, OWNERS_ONLY)


async def _caller(
    request: Request,
    project_id: str,
    dependencies: ProjectMemoriesDependencies,
    *,
    writing: bool = False,
    managing: bool = False,
) -> _Caller:
    user, _project = await dependencies.require_project_member(
        request,
        dependencies.store,
        project_id,
        allow_archived=not (writing or managing),
    )
    caller = _Caller(str(user["id"]), await _role(dependencies.store, user, project_id))
    if managing and not caller.manages:
        raise HTTPException(403, OWNERS_ONLY)
    if writing and not caller.writes:
        raise HTTPException(403, "You can only read the memories of this project.")
    return caller


async def _access(
    project_id: str,
    ref: str,
    dependencies: ProjectMemoriesDependencies,
    *,
    writable: bool,
) -> Access:
    memory = await memories.named(project_id, ref, dependencies.memory)
    if memory is None:
        raise project_memories.not_found()
    return await memories.access_to(memory, dependencies.memory, writable=writable)


@router.get("")
async def list_project_memories(
    project_id: str,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    caller = await _caller(request, project_id, dependencies)
    rows = await dependencies.store.list_memories(project_id)
    vault = await memories.vault_of(project_id, dependencies.memory)
    reason = vault if isinstance(vault, str) else None
    active = await run_memories.project_is_active(dependencies.store, project_id)
    project = await dependencies.store.get_project(project_id) or {}
    return {
        "memories": [project_memories.list_item(row) for row in rows],
        "available": reason is None,
        "reason": reason,
        "reason_text": memories.REASONS.get(reason) if reason else None,
        # Whether people other than the caller can read them.
        "shared": not project.get("is_default"),
        "permissions": {
            "create": active and reason is None and caller.writes,
            "write": active and caller.writes,
            "manage": active and caller.manages,
        },
    }


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_project_memory(
    project_id: str,
    body: MemoryCreate,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """Make a memory, empty or as a copy. 409 names the memory that has the
    name already."""
    caller = await _caller(request, project_id, dependencies, writing=True)
    access, note = await project_memories.create(
        project_id,
        body.name,
        created_by=caller.user_id,
        copy_of=body.copy_of,
        deps=dependencies.memory,
    )
    return project_memories.memory_view(access, note)


@router.get("/{memory}")
async def get_project_memory(
    project_id: str,
    memory: str,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """The text, after the mirror was compared with the repository, and the
    officers and automations that have it."""
    caller = await _caller(request, project_id, dependencies)
    writes = caller.writes and await run_memories.project_is_active(
        dependencies.store, project_id
    )
    access = await _access(project_id, memory, dependencies, writable=writes)
    note = await memories.open_page(access, dependencies.memory)
    users = await dependencies.store.memory_users(access.memory.id)  # type: ignore[union-attr]
    return {**project_memories.memory_view(access, note), **users}


@router.patch("/{memory}")
async def rename_project_memory(
    project_id: str,
    memory: str,
    body: MemoryRename,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """Another name for the same memory. Work that has it keeps it."""
    await _caller(request, project_id, dependencies, managing=True)
    access = await _access(project_id, memory, dependencies, writable=True)
    renamed = await project_memories.rename(
        access.memory,  # type: ignore[arg-type]
        body.name,
        dependencies.memory,
    )
    return {"id": renamed.id, "project_id": renamed.project_id, "name": renamed.name}


@router.delete("/{memory}", status_code=status.HTTP_204_NO_CONTENT, response_model=None)
async def delete_project_memory(
    project_id: str,
    memory: str,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> Response:
    """The text goes at once, the file right after. Earlier versions stay in
    the repository's history. 409 while an officer or automation has it."""
    await _caller(request, project_id, dependencies, managing=True)
    access = await _access(project_id, memory, dependencies, writable=True)
    await project_memories.delete(access.memory, dependencies.memory)  # type: ignore[arg-type]
    await memories.clear_deleted_files(dependencies.memory)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post("/{memory}/edits")
async def edit_project_memory(
    project_id: str,
    memory: str,
    body: ProjectMemoryEdits,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """Line operations as one commit. 409 with the current text when
    ``base_blob`` is not the current version."""
    await _caller(request, project_id, dependencies, writing=True)
    access = await _access(project_id, memory, dependencies, writable=True)
    try:
        saved = await project_memories.answered(
            lambda: memories.edit(
                access,
                lines.operations_from(body.operations),
                writer="user",
                deps=dependencies.memory,
                base_blob=body.base_blob,
                check_base=body.base_blob is not None,
            )
        )
    except memories.StaleBase as stale:
        raise HTTPException(
            409,
            {
                "code": "stale",
                "message": "This memory changed while you were editing.",
                "note": project_memories.memory_view(access, stale.note),
            },
        ) from stale
    return {
        **project_memories.memory_view(access, saved.note),
        "result": saved.text,
        "added": list(saved.edit.added) if saved.edit else [],
        "removed": list(saved.edit.removed) if saved.edit else [],
    }


@router.get("/{memory}/history")
async def get_project_memory_history(
    project_id: str,
    memory: str,
    request: Request,
    page: int = Query(1, ge=1, le=1000),
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """The file's log, newest first: who changed it, how, and from which
    session or job."""
    await _caller(request, project_id, dependencies)
    access = await _access(project_id, memory, dependencies, writable=False)
    entries = await project_memories.answered(
        lambda: memories.history(access, page=page, deps=dependencies.memory)
    )
    return {"page": page, "entries": entries}


@router.get("/{memory}/history/{commit}")
async def get_project_memory_version(
    project_id: str,
    memory: str,
    commit: str,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """The text as it was at one commit."""
    await _caller(request, project_id, dependencies)
    access = await _access(project_id, memory, dependencies, writable=False)
    content = await project_memories.answered(
        lambda: memories.version(access, commit, deps=dependencies.memory)
    )
    if content is None:
        raise HTTPException(404, "No such version of this memory.")
    return {"commit": commit, "content": content}


@router.post("/{memory}/restore")
async def restore_project_memory(
    project_id: str,
    memory: str,
    body: ProjectMemoryRestore,
    request: Request,
    *,
    dependencies: ProjectMemoriesDependencies = Depends(
        get_project_memories_dependencies
    ),
) -> dict[str, Any]:
    """With ``commit``, that version becomes the text. Without, the mirror is
    written back to the repository (for a missing or unreadable file)."""
    await _caller(request, project_id, dependencies, writing=True)
    access = await _access(project_id, memory, dependencies, writable=True)
    try:
        note = await project_memories.answered(
            lambda: memories.restore(access, body.commit, deps=dependencies.memory)
        )
    except LookupError as error:
        raise HTTPException(404, "No such version of this memory.") from error
    return project_memories.memory_view(access, note)
