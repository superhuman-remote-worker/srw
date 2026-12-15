"""The routes a session's agent uses for its user's personal memory.

Design: knowledge-base/knowledge/features/personal_memory.md §4.2, §4.11.

They authorize with the runtime-actor credential (``X-SRW-Runtime-Actor``),
which the orchestrator minted for this session, and take the user and the
session from it: no request carries a user id, a thread id or a message seq.
The shared internal key is required as well, as on the other runtime-actor
routes, but it is never enough: any pod holds it. A delegated MCP user
(``X-MCP-User-Id``) is refused. A worker, an officer, a conference or a subagent never gets
this far: the credential's caller must be a human session.

Every read and save checks the switches again (the installation's, the
project's, the user's pause) and the user's eligibility, so a switch turned
off reaches running sessions at once while their tool list stays as it was.

* ``GET /api/session-runtime/personal-memory``: the note, read at turn start;
* ``POST /api/session-runtime/personal-memory/edits``: line operations as one
  commit, answered with the result text of Appendix A.3;
* ``POST /api/session-runtime/past-sessions/search|list|read``: the user's
  earlier sessions in the session's project (§4.5), answered with the text
  the model reads. The scope is the credential's user and project; the
  arguments only narrow it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

import shared.personal_memory as lines
from orchestrator.database.repositories.past_sessions import PastSessionScope
from orchestrator.security.access import require_internal_service
from orchestrator.services import officer_memory, past_sessions
from orchestrator.services import personal_memory as memory
from orchestrator.services.runtime_actor import (
    authorize_runtime_actor_session,
    authorize_officer_memory,
)

router = APIRouter(prefix="/api/session-runtime")


@dataclass(frozen=True)
class SessionRuntimeMemoryDependencies:
    store: Any
    memory: memory.PersonalMemoryDependencies
    authorize_officer: Callable[..., Awaitable[Any]] = authorize_officer_memory
    authorize: Callable[..., Awaitable[Any]] = authorize_runtime_actor_session
    require_internal_service: Callable[..., Awaitable[Any]] = require_internal_service


def get_session_runtime_memory_dependencies(
    request: Request,
) -> SessionRuntimeMemoryDependencies:
    return request.app.state.session_runtime_memory_dependencies_factory()


class MemoryToolEdits(BaseModel):
    operations: list[dict[str, Any]] = Field(
        ..., description='Line operations: {"op": "add"|"replace"|"remove", ...}'
    )


class PastSessionSearch(BaseModel):
    pattern: str | None = None
    literal: bool | None = None
    after: str | None = None
    before: str | None = None
    max_matches: int | None = None


class PastSessionList(BaseModel):
    after: str | None = None
    before: str | None = None


class PastSessionRead(BaseModel):
    session: str | None = None
    message_seq: int | None = None
    messages_before: int | None = None
    messages_after: int | None = None


async def _caller(
    request: Request, dependencies: SessionRuntimeMemoryDependencies, action: str
) -> memory.SessionCaller:
    await dependencies.require_internal_service(request)
    actor = await dependencies.authorize(dependencies.store, request, action=action)
    return memory.SessionCaller(
        user_id=str(actor.user_id),
        thread_id=str(actor.thread_id),
        project_id=str(actor.project_id) if actor.project_id else None,
    )


def _state(note: memory.Note) -> dict[str, Any]:
    used_lines, used_chars = lines.usage(note.content)
    return {
        "content": note.content,
        "blob": note.blob,
        "used": {"lines": used_lines, "characters": used_chars},
    }


@router.get("/personal-memory")
async def read_personal_memory(
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """The note for this session's user, from the mirror (no forge call).
    ``granted`` false, with the reason as the tool would read it, when the
    session may not see it now."""
    caller = await _caller(request, dependencies, "personal_memory_read")
    refusal = await memory.session_refusal(caller, dependencies.memory)
    if refusal is not None:
        return {"granted": False, "reason": refusal, "content": "", "blob": None}
    note = await memory.read(caller.user_id, dependencies.memory)
    return {"granted": True, **_state(note)}


@router.post("/personal-memory/edits")
async def edit_personal_memory(
    body: MemoryToolEdits,
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """Apply the agent's line operations as one commit. Always 200 for an
    authorized session: ``saved`` and ``text`` say what happened, in the
    words the tool returns to the model."""
    caller = await _caller(request, dependencies, "personal_memory_edit")
    refusal = await memory.session_refusal(caller, dependencies.memory, writing=True)
    if refusal is not None:
        return {"saved": False, "text": refusal}
    try:
        operations = lines.operations_from(body.operations)
        seq = await dependencies.store.newest_human_message_seq(caller.thread_id)
        saved = await memory.edit(
            caller.user_id,
            operations,
            writer="agent",
            deps=dependencies.memory,
            session_id=caller.thread_id,
            seq=seq,
        )
    except lines.Refused as refused:
        return {"saved": False, "text": refused.text, "case": refused.case}
    except memory.MemoryUnavailable:
        return {"saved": False, "text": lines.NOT_AVAILABLE}
    except memory.NotSaved:
        return {"saved": False, "text": lines.VAULT_UNREACHABLE}
    return {
        "saved": True,
        "changed": bool(saved.edit and saved.edit.changed),
        "text": saved.text,
        **_state(saved.note),
    }


@router.get("/officer-memory")
async def read_officer_memory(
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """The current delivery chooses one file. No request parameter can select a file."""
    await dependencies.require_internal_service(request)
    actor = await dependencies.authorize_officer(
        dependencies.store, request, action="officer_memory_read"
    )
    subject = await officer_memory.subject_for_actor(dependencies.store, actor)
    note = await memory.open_page(subject, dependencies.memory)
    if not note.available:
        return {"granted": False, "reason": note.reason}
    return {
        "granted": True,
        "officer": subject.name,
        "source": subject.path,
        "writer": note.last_writer,
        "writable": subject.writable,
        **_state(note),
    }


@router.post("/officer-memory/edits")
async def edit_officer_memory(
    body: MemoryToolEdits,
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """Only the worker or a project owner's or administrator's talk can save."""
    await dependencies.require_internal_service(request)
    actor = await dependencies.authorize_officer(
        dependencies.store, request, action="officer_memory_edit"
    )
    subject = await officer_memory.subject_for_actor(
        dependencies.store, actor, writing=True
    )
    try:
        saved = await memory.edit(
            subject,
            lines.operations_from(body.operations),
            writer="agent",
            deps=dependencies.memory,
            session_id=actor.thread_id,
        )
    except lines.Refused as refused:
        return {"saved": False, "text": refused.text, "case": refused.case}
    except (memory.MemoryUnavailable, memory.NotSaved):
        return {"saved": False, "text": "Officer memory could not be saved."}
    return {
        "saved": True,
        "changed": bool(saved.edit and saved.edit.changed),
        "text": saved.text,
        **_state(saved.note),
    }


async def _past(
    request: Request, dependencies: SessionRuntimeMemoryDependencies, action: str
) -> tuple[memory.SessionCaller, str | None]:
    caller = await _caller(request, dependencies, action)
    return caller, await memory.past_sessions_refusal(caller, dependencies.memory)


def _scope(caller: memory.SessionCaller) -> PastSessionScope:
    return PastSessionScope(user_id=caller.user_id, project_id=caller.project_id)


@router.post("/past-sessions/search")
async def search_past_sessions(
    body: PastSessionSearch,
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """``chat_search``: matching lines of the user's earlier sessions in this
    project, newest first, with the lines around them."""
    caller, refusal = await _past(request, dependencies, "past_sessions_search")
    if refusal is not None:
        return {"text": refusal}
    return {
        "text": await past_sessions.search(
            dependencies.store,
            _scope(caller),
            pattern=body.pattern,
            literal=bool(body.literal),
            after=body.after,
            before=body.before,
            max_matches=body.max_matches,
            current=caller.thread_id,
        )
    }


@router.post("/past-sessions/list")
async def list_past_sessions(
    body: PastSessionList,
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """``chat_list``: the user's earlier sessions in this project, most recent
    first, with how each starts."""
    caller, refusal = await _past(request, dependencies, "past_sessions_list")
    if refusal is not None:
        return {"text": refusal}
    return {
        "text": await past_sessions.list_sessions(
            dependencies.store,
            _scope(caller),
            after=body.after,
            before=body.before,
            current=caller.thread_id,
        )
    }


@router.post("/past-sessions/read")
async def read_past_session(
    body: PastSessionRead,
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """``chat_read``: messages of one earlier session, around a message or
    from the start."""
    caller, refusal = await _past(request, dependencies, "past_sessions_read")
    if refusal is not None:
        return {"text": refusal}
    return {
        "text": await past_sessions.read_session(
            dependencies.store,
            _scope(caller),
            session=body.session,
            message_seq=body.message_seq,
            messages_before=body.messages_before,
            messages_after=body.messages_after,
            current=caller.thread_id,
        )
    }
