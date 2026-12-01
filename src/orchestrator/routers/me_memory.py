"""HTTP adapters for the caller's own personal memory note.

Design: knowledge-base/knowledge/features/personal_memory.md §4.11.

Every route acts on the caller's own note: there is no user id in any path,
and no admin route reads another user's note (§11 D5). The signed-in user or
a personal access token (scopes ``memory:read`` / ``memory:write``) may call
them; a project-scoped token is refused, and so is the MCP path, whose
forwarded headers any pod holding the shared internal key can set.

* ``GET /api/me/memory``: the note after repair, with its size and limits,
  and the reason when memory is not available;
* ``POST /api/me/memory/edits``: line operations, as the agent sends them,
  applied as one commit; 409 when ``base_blob`` is stale;
* ``GET /api/me/memory/history``, ``/history/{commit}``: the file's git log
  and one version;
* ``POST /api/me/memory/restore``: a version becomes the note, or the mirror
  is written back to the vault;
* ``POST /api/me/memory/pause``: the user's own switch for all sessions;
* ``DELETE /api/me/memory``: "Delete all".
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from pydantic import BaseModel, Field

import shared.personal_memory as lines
from orchestrator.security.access import require_personal_scope
from orchestrator.security.auth import require_approved_user
from orchestrator.services import personal_memory as memory
from orchestrator.services.gitea import repo_web_url

router = APIRouter(prefix="/api/me/memory")

MCP_REFUSED = "Personal memory is not available through the MCP server."


@dataclass(frozen=True)
class MeMemoryDependencies:
    """The store for the caller gate, and the memory service's collaborators."""

    store: Any
    memory: memory.PersonalMemoryDependencies
    require_approved_user: Callable[[Request, Any], Awaitable[dict[str, Any]]] = (
        require_approved_user
    )


def get_me_memory_dependencies(request: Request) -> MeMemoryDependencies:
    return request.app.state.me_memory_dependencies_factory()


class MemoryEdits(BaseModel):
    operations: list[dict[str, Any]] = Field(
        ..., description='Line operations: {"op": "add"|"replace"|"remove", ...}'
    )
    base_blob: str | None = Field(
        None, description="The version the edit is based on (the note's blob)"
    )


class MemoryRestore(BaseModel):
    commit: str | None = Field(
        None,
        description="The version to restore; empty writes the mirror back to the vault",
    )


class MemoryPause(BaseModel):
    paused: bool


async def _caller(request: Request, dependencies: MeMemoryDependencies) -> dict:
    user = await dependencies.require_approved_user(request, dependencies.store)
    if user.get("auth_method") == "mcp":
        raise HTTPException(status_code=403, detail=MCP_REFUSED)
    await require_personal_scope(
        request, dependencies.store, user, resource_type="personal_memory"
    )
    return user


def view(note: memory.Note) -> dict[str, Any]:
    used_lines, used_chars = lines.usage(note.content)
    return {
        "available": note.available,
        "reason": note.reason,
        "reason_text": memory.REASONS.get(note.reason) if note.reason else None,
        "paused": note.paused,
        "content": note.content,
        "blob": note.blob,
        "used": {"lines": used_lines, "characters": used_chars},
        "limits": {
            "lines": lines.MAX_LINES,
            "characters": lines.MAX_CHARS,
            "line_characters": lines.LINE_CHARS,
        },
        "over_limits": lines.over_caps(note.content),
        "updated_at": note.updated_at.isoformat() if note.updated_at else None,
        "last_writer": note.last_writer,
        "vault_url": repo_web_url(note.vault.name) if note.vault else None,
    }


def _unavailable(error: memory.MemoryUnavailable) -> HTTPException:
    return HTTPException(
        status_code=409,
        detail={
            "code": "memory_unavailable",
            "reason": error.reason,
            "message": f"Memory is not available: {memory.REASONS.get(error.reason, error.reason)}.",
        },
    )


def _not_saved() -> HTTPException:
    return HTTPException(
        status_code=503,
        detail={
            "code": "not_saved",
            "message": "Not saved: your vault could not be reached. Try again later.",
        },
    )


@router.get("")
async def get_memory(
    request: Request,
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """The caller's note. Opening it repairs the mirror from the vault when
    they differ (§4.1); when the vault does not answer, the mirror is shown."""
    user = await _caller(request, dependencies)
    return view(await memory.open_page(str(user["id"]), dependencies.memory))


@router.post("/edits")
async def edit_memory(
    body: MemoryEdits,
    request: Request,
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """Apply line operations as one commit, dated and capped as for the agent.

    422 with the reason when an operation does not apply; 409 with the
    current note when ``base_blob`` is stale; 503 when the vault did not take
    the commit. Without ``base_blob`` the operations apply to the current
    note, as the agent's do."""
    user = await _caller(request, dependencies)
    try:
        operations = lines.operations_from(body.operations)
        saved = await memory.edit(
            str(user["id"]),
            operations,
            writer="user",
            deps=dependencies.memory,
            base_blob=body.base_blob,
            # Line operations need no base: they apply to whatever is there.
            # A page that sends the version it shows gets 409 when it moved.
            check_base=body.base_blob is not None,
        )
    except lines.Refused as refused:
        raise HTTPException(
            status_code=422, detail={"code": refused.case, "message": refused.text}
        ) from refused
    except memory.StaleBase as stale:
        raise HTTPException(
            status_code=409,
            detail={
                "code": "stale",
                "message": "Your notes changed while you were editing.",
                "note": view(stale.note),
            },
        ) from stale
    except memory.MemoryUnavailable as error:
        raise _unavailable(error) from error
    except memory.NotSaved as error:
        raise _not_saved() from error
    result = view(saved.note)
    result["result"] = saved.text
    result["added"] = list(saved.edit.added) if saved.edit else []
    result["removed"] = list(saved.edit.removed) if saved.edit else []
    return result


@router.get("/history")
async def get_memory_history(
    request: Request,
    page: int = Query(1, ge=1, le=1000),
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """The file's git log, newest first: who changed it (``writer``), how
    (``action``) and from which session. A commit SRW did not write is
    ``outside``."""
    user = await _caller(request, dependencies)
    try:
        entries = await memory.history(
            str(user["id"]), page=page, deps=dependencies.memory
        )
    except memory.MemoryUnavailable as error:
        raise _unavailable(error) from error
    except memory.NotSaved as error:
        raise _not_saved() from error
    return {"page": page, "entries": entries}


@router.get("/history/{commit}")
async def get_memory_version(
    commit: str,
    request: Request,
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """The note as it was at one commit."""
    user = await _caller(request, dependencies)
    try:
        content = await memory.version(
            str(user["id"]), commit, deps=dependencies.memory
        )
    except memory.MemoryUnavailable as error:
        raise _unavailable(error) from error
    except memory.NotSaved as error:
        raise _not_saved() from error
    if content is None:
        raise HTTPException(status_code=404, detail="No such version of the note")
    return {"commit": commit, "content": content}


@router.post("/restore")
async def restore_memory(
    body: MemoryRestore,
    request: Request,
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """With ``commit``, that version becomes the note. Without, the mirror is
    written back to the vault (for a missing or unreadable file)."""
    user = await _caller(request, dependencies)
    try:
        note = await memory.restore(
            str(user["id"]), body.commit, deps=dependencies.memory
        )
    except LookupError as error:
        raise HTTPException(
            status_code=404, detail="No such version of the note"
        ) from error
    except memory.MemoryUnavailable as error:
        raise _unavailable(error) from error
    except memory.NotSaved as error:
        raise _not_saved() from error
    return view(note)


@router.post("/pause")
async def pause_memory(
    body: MemoryPause,
    request: Request,
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """The caller's own switch: while paused, none of their sessions sees or
    changes the note or searches past sessions. The page still works."""
    user = await _caller(request, dependencies)
    paused = await memory.set_paused(
        str(user["id"]), body.paused, deps=dependencies.memory
    )
    return {"paused": paused}


@router.delete("")
async def delete_memory(
    request: Request,
    *,
    dependencies: MeMemoryDependencies = Depends(get_me_memory_dependencies),
) -> dict[str, Any]:
    """ "Delete all": a commit removes the file and the mirror is emptied.
    Earlier versions stay in the vault's history."""
    user = await _caller(request, dependencies)
    try:
        note = await memory.clear(str(user["id"]), deps=dependencies.memory)
    except memory.MemoryUnavailable as error:
        raise _unavailable(error) from error
    except memory.NotSaved as error:
        raise _not_saved() from error
    return view(note)
