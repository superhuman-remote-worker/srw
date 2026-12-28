"""The routes a running session or job uses for its memories.

Design: knowledge-base/knowledge/features/memory_connector.md §4.4, §4.5, and
personal_memory.md §4.2, §4.11 for the person's own notes and earlier sessions.

They authorize with the runtime-actor credential (``X-SRW-Runtime-Actor``),
which the orchestrator minted for this session or for this delivery of the
job. No request carries a user, a session, a job or a memory: which memories
there are, and which one is written, comes from what the run was started with
(``services.run_memories``), and is asked again at every call. The shared
internal key is required as well, as on the other runtime-actor routes, but it
is never enough: any pod holds it. An officer of the old kind, a conference or
a subagent never gets this far.

* ``GET /api/session-runtime/memories``: every memory of this run with its
  text, read at a turn's or a job step's start. ``starting`` is sent until one
  answer came: work without a person then compares the file first.
* ``POST /api/session-runtime/memories/edits``: line operations on the one
  that is written, as one commit, answered with the text the tool returns.
* ``GET /personal-memory``, ``GET /officer-memory`` and their ``/edits``: the
  same for an agent image of the version before, one kind each.
* ``POST /api/session-runtime/past-sessions/search|list|read``: the user's
  earlier sessions in the session's project (§4.5), answered with the text
  the model reads. The scope is the credential's user and project; the
  arguments only narrow it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, Field

import shared.personal_memory as lines
from orchestrator.database.repositories.past_sessions import PastSessionScope
from orchestrator.security.access import require_internal_service
from orchestrator.services import memories, past_sessions, run_memories
from orchestrator.services import personal_memory as memory
from orchestrator.services.runtime_actor import (
    authorize_run_memory,
    authorize_runtime_actor_session,
)

router = APIRouter(prefix="/api/session-runtime")


@dataclass(frozen=True)
class SessionRuntimeMemoryDependencies:
    store: Any
    memory: memory.PersonalMemoryDependencies
    authorize_run: Callable[..., Awaitable[Any]] = authorize_run_memory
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


async def _run(
    request: Request, dependencies: SessionRuntimeMemoryDependencies, action: str
) -> tuple[Any, run_memories.RunMemories]:
    await dependencies.require_internal_service(request)
    actor = await dependencies.authorize_run(dependencies.store, request, action=action)
    return actor, await run_memories.for_actor(actor, dependencies.memory)


@router.get("/memories")
async def read_run_memories(
    request: Request,
    starting: bool = False,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """The run's memories, the one it was started with first. ``kind`` is
    ``person`` for the user's own notes and ``agent`` for every other one."""
    _actor, run = await _run(request, dependencies, "memories_read")
    answer = []
    for access in run.all:
        note = await run_memories.note_of(
            access, dependencies.memory, starting=starting
        )
        assert access.memory is not None
        answer.append(
            {
                "id": access.memory.id,
                "kind": access.memory.kind,
                "name": access.memory.name,
                "source": access.memory.path,
                "writable": access.ok and access.writable,
                "available": note.available,
                "reason": memories.REASONS.get(note.reason) if note.reason else None,
                "gone": note.reason in run_memories.GONE,
                "officer": run.officer and access is run.picked,
                "last_writer": note.last_writer,
                **_state(note),
            }
        )
    return {"memories": answer}


async def _save(
    access: memories.Access,
    body: "MemoryToolEdits",
    actor: Any,
    dependencies: SessionRuntimeMemoryDependencies,
) -> dict[str, Any]:
    assert access.memory is not None
    person = access.memory.kind == memories.PERSON
    try:
        seq = (
            await dependencies.store.newest_human_message_seq(actor.thread_id)
            if actor.thread_id
            else None
        )
        saved = await memories.edit(
            access,
            lines.operations_from(body.operations),
            writer="agent",
            deps=dependencies.memory,
            session_id=actor.thread_id,
            seq=seq,
        )
    except lines.Refused as refused:
        return {"saved": False, "text": refused.text, "case": refused.case}
    except memories.MemoryUnavailable:
        text = lines.NOT_AVAILABLE if person else lines.MEMORY_NOT_AVAILABLE
        return {"saved": False, "text": text}
    except memories.NotSaved:
        text = lines.VAULT_UNREACHABLE if person else lines.MEMORY_NOT_REACHED
        return {"saved": False, "text": text}
    return {
        "saved": True,
        "changed": bool(saved.edit and saved.edit.changed),
        "memory_id": access.memory.id,
        "text": saved.text,
        **_state(saved.note),
    }


@router.post("/memories/edits")
async def edit_run_memory(
    body: MemoryToolEdits,
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """Apply the agent's line operations to the memory this run writes.
    Always 200 for an authorized run: ``saved`` and ``text`` say what
    happened, in the words the tool returns to the model."""
    actor, run = await _run(request, dependencies, "memories_edit")
    if run.written is None:
        if run.picked is None and run.own is None and run.own_refusal:
            return {"saved": False, "text": run.own_refusal}
        return {"saved": False, "text": lines.MEMORY_READ_ONLY}
    return await _save(run.written, body, actor, dependencies)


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
    """An older agent's save to the user's own notes. Refused while the
    session has another memory to write, whatever that agent believes."""
    caller = await _caller(request, dependencies, "personal_memory_edit")
    refusal = await memory.session_refusal(caller, dependencies.memory, writing=True)
    if refusal is not None:
        return {"saved": False, "text": refusal}
    return await _save(
        await memory.own(caller.user_id, dependencies.memory),
        body,
        caller,
        dependencies,
    )


@router.get("/officer-memory")
async def read_officer_memory(
    request: Request,
    *,
    dependencies: SessionRuntimeMemoryDependencies = Depends(
        get_session_runtime_memory_dependencies
    ),
) -> dict[str, Any]:
    """The memory this run was started with, for an older agent."""
    actor, run = await _run(request, dependencies, "officer_memory_read")
    if run.picked is None or run.picked.reason == "no_access":
        raise HTTPException(403, "This run has no memory of its own.")
    note = await run_memories.note_of(run.picked, dependencies.memory, starting=True)
    if not note.available:
        return {"granted": False, "reason": note.reason}
    return {
        "granted": True,
        "officer": run.picked.memory.name if run.picked.memory else None,
        "source": run.picked.memory.path if run.picked.memory else None,
        "writer": note.last_writer,
        "writable": run.picked.writable,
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
    """The same for an older agent's save."""
    actor, run = await _run(request, dependencies, "officer_memory_edit")
    if run.picked is None or not run.picked.writable:
        raise HTTPException(403, "This run cannot change that memory.")
    return await _save(run.picked, body, actor, dependencies)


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
