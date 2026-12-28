"""The memory of an officer, by the officer's name.

An officer names its memory (``automations.memory_id``, the same for both of
its halves). What may be done with it is what may be done with any memory of
the project: ``services.run_memories`` for its jobs and its talks, and
``routers.project_memories`` for people. This module keeps the two routes that
find it by the officer's name.
"""

from __future__ import annotations

from typing import Any

from fastapi import HTTPException

from orchestrator.database.repositories import officers
from orchestrator.services import memories
from orchestrator.services.memories import Access, Memory


async def access_by_officer(
    deps: memories.MemoryDependencies, project_id: str, name: str, *, writable: bool
) -> Access:
    """The memory an officer names now. The caller has checked the person."""
    db = deps.store
    async with db.acquire() as conn:
        pair = await officers.officer_rows(conn, project_id, name)
    if not pair:
        raise HTTPException(404, "No such officer in this project.")
    memory_id = next((row["memory_id"] for row in pair if row.get("memory_id")), None)
    row = await db.get_memory(str(memory_id)) if memory_id else None
    if row is None:
        raise HTTPException(404, "This officer has no memory.")
    return await memories.access_to(Memory.from_row(row), deps, writable=writable)


def view(name: str, access: Access, note: memories.Note) -> dict[str, Any]:
    """The answer these two routes always gave."""
    from orchestrator.services.project_memories import note_view

    answer = note_view(note)
    return {
        "officer": name,
        "memory_id": access.memory.id if access.memory else None,
        "source": access.memory.path if access.memory else None,
        **{
            key: answer[key]
            for key in (
                "available",
                "reason",
                "content",
                "blob",
                "used",
                "limits",
                "last_writer",
                "updated_at",
            )
        },
        "reason_text": "The officer's project needs a reachable managed knowledge repository."
        if not note.available
        else None,
    }
