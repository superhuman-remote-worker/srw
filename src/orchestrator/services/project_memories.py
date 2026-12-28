"""What people see and do with a project's memories.

knowledge-base/knowledge/features/memory_connector.md §4.7, §4.8: the views of
the memory routes, and making, renaming, copying and deleting one.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from typing import Any

import asyncpg
from fastapi import HTTPException

import shared.personal_memory as lines
from orchestrator.database.repositories.agent_memories import MemoryInUse
from orchestrator.services import memories
from orchestrator.services.gitea import repo_web_url
from orchestrator.services.memories import Access, Memory, MemoryDependencies


def note_view(note: memories.Note) -> dict[str, Any]:
    used_lines, used_chars = lines.usage(note.content)
    return {
        "available": note.available,
        "reason": note.reason,
        "reason_text": memories.REASONS.get(note.reason) if note.reason else None,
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


def memory_view(access: Access, note: memories.Note) -> dict[str, Any]:
    """One memory with its text."""
    memory = access.memory
    assert memory is not None
    return {
        "id": memory.id,
        "project_id": memory.project_id,
        "name": memory.name,
        "source": memory.path,
        "writable": access.ok and access.writable,
        **note_view(note),
    }


def list_item(row: dict[str, Any]) -> dict[str, Any]:
    """One memory in a list: who it is and who has it, not its text."""
    used_lines, used_chars = lines.usage(row.get("content") or "")
    return {
        "id": row["id"],
        "project_id": row["project_id"],
        "name": row["name"],
        "used": {"lines": used_lines, "characters": used_chars},
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
        "last_writer": row.get("last_writer"),
        "officers": list(row.get("officers") or []),
        "automations": list(row.get("automations") or []),
    }


async def answered(call: Callable[[], Awaitable[Any]]) -> Any:
    """``call()``, with the service's refusals as HTTP answers."""
    try:
        return await call()
    except lines.Refused as refused:
        raise HTTPException(
            422, {"code": refused.case, "message": refused.text}
        ) from refused
    except memories.MemoryUnavailable as error:
        reason = memories.REASONS.get(error.reason, error.reason)
        raise HTTPException(
            409,
            {
                "code": "memory_unavailable",
                "reason": error.reason,
                "message": f"This memory is not available: {reason}.",
            },
        ) from error
    except memories.NotSaved as error:
        raise HTTPException(
            503,
            {
                "code": "not_saved",
                "message": "Not saved: the repository could not be reached. "
                "Try again later.",
            },
        ) from error


def _name_taken(memory: Memory) -> HTTPException:
    return HTTPException(
        409,
        {
            "code": "memory_name_taken",
            "message": f"The project has a memory named {memory.name!r} already.",
            "memory": {"id": memory.id, "name": memory.name},
        },
    )


def _clean(name: str) -> str:
    try:
        return memories.clean_name(name)
    except ValueError as error:
        raise HTTPException(
            422, {"code": "memory_name_invalid", "message": str(error)}
        ) from error


async def create(
    project_id: str,
    name: str,
    *,
    created_by: str | None,
    copy_of: str | None,
    deps: MemoryDependencies,
) -> tuple[Access, memories.Note]:
    """A new memory; with ``copy_of``, one that starts with that one's text."""
    source = None
    if copy_of is not None:
        source = await memories.named(project_id, copy_of, deps)
        if source is None:
            raise not_found()
    vault = await memories.vault_of(project_id, deps)
    if isinstance(vault, str):
        raise HTTPException(
            409,
            {
                "code": "memory_unavailable",
                "reason": vault,
                "message": "This project cannot keep a memory: "
                f"{memories.REASONS[vault]}.",
            },
        )
    try:
        memory = await memories.make(
            project_id, _clean(name), created_by=created_by, deps=deps
        )
    except memories.NameTaken as taken:
        raise _name_taken(taken.memory) from taken
    access = await memories.access_to(memory, deps, writable=True)
    if source is None:
        return access, await memories.read(access, deps)
    text = (await memories.read(await memories.access_to(source, deps), deps)).content
    if not text.strip():
        return access, await memories.read(access, deps)
    try:
        return access, await answered(
            lambda: memories.copy_text(access, text, deps=deps)
        )
    except HTTPException:
        # No half of a copy: an empty "anna" under the new name would look
        # like one that worked.
        await deps.store.delete_memory(memory.id)
        raise


async def rename(memory: Memory, name: str, deps: MemoryDependencies) -> Memory:
    """Another name, also in the Project's document where an officer names it:
    the next apply would look for the old one."""
    from orchestrator.services.manifest_officers import officer_edit

    name = _clean(name)
    users = await deps.store.memory_users(memory.id)
    try:
        async with AsyncExitStack() as edits:
            for officer in users["officers"]:
                await edits.enter_async_context(
                    officer_edit(deps.store, memory.project_id, officer)
                )
            row = await deps.store.rename_memory(memory.id, name)
    except asyncpg.UniqueViolationError as error:
        other = await memories.named(memory.project_id, name, deps)
        raise _name_taken(other or memory) from error
    if row is None:
        raise not_found()
    return Memory.from_row(row)


async def delete(memory: Memory, deps: MemoryDependencies) -> None:
    """Empty it, and remove its file. Refused while an officer or an
    automation has it: its next run would start without what it knows."""
    try:
        deleted = await deps.store.delete_memory(memory.id)
    except MemoryInUse as error:
        users = await deps.store.memory_users(memory.id)
        raise _in_use(memory, users) from error
    if not deleted:
        raise not_found()


def _in_use(memory: Memory, users: dict[str, list[str]]) -> HTTPException:
    names = [f"the officer {name}" for name in users["officers"]] + [
        f"the automation {name}" for name in users["automations"]
    ]
    return HTTPException(
        409,
        {
            "code": "memory_in_use",
            "message": f"{memory.name!r} is the memory of "
            f"{', '.join(names) or 'an automation'}. "
            "Remove it there, or give it another memory, first.",
            **users,
        },
    )


def not_found() -> HTTPException:
    return HTTPException(404, "No such memory in this project.")
