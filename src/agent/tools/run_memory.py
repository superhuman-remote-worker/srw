"""The memories of this session or job, read for its context.

knowledge-base/knowledge/features/memory_connector.md §4.4, §4.5. The
orchestrator says which memories the run has and which one it writes; the
agent asks with its credential and never names one. How they reach the model
is ``agent.core.context_injection``: entries that are added once and never
move.
"""

from __future__ import annotations

from typing import Any, Optional

from agent.core.context_injection import AgentMemory
from agent.tools.personal_memory import read_memory_body

READ_PATH = "/api/session-runtime/memories"

#: What the run may do with the memory it was started with.
MODES = ("write", "read", "unavailable")


def picked_mode(grant: Any) -> Optional[str]:
    """The mode a session's grant names, or None without a picked memory. An
    orchestrator of the version before names it in the terms of a talk."""
    if not isinstance(grant, dict):
        return None
    if grant.get("picked") in MODES:
        return grant["picked"]
    if grant.get("officer_talk") is not True:
        return None
    if grant.get("officer_read") is not True:
        return "unavailable"
    return "write" if grant.get("officer_write") is True else "read"


def has_picked_memory(context: Any) -> bool:
    return getattr(context, "picked_memory", None) in MODES


async def read_run_memories(
    context: Any, *, own: bool, timeout: float = 15.0
) -> tuple[Optional[AgentMemory], Optional[str]]:
    """The memory this run was started with, and with ``own`` the user's own
    notes. None for one the run does not have; notes that cannot be read now
    are None as well.

    The first read of a run asks for a comparison with the repository
    (``starting``), later ones take the orchestrator's mirror. Never raises:
    a read that fails says "not available", never "empty".
    """
    picked = has_picked_memory(context)
    if not picked and not own:
        return None, None
    started = getattr(context, "memory_was_read", False) is True
    path = READ_PATH if started or not picked else f"{READ_PATH}?starting=true"
    body = await read_memory_body(context, path, timeout=timeout)
    found = body.get("memories") if isinstance(body, dict) else None
    rows = [row for row in found or () if isinstance(row, dict)]
    mine = next((row for row in rows if row.get("kind") == "agent"), None)
    notes = next((row for row in rows if row.get("kind") == "person"), None)
    text = None
    if own and notes is not None and notes.get("available") is True:
        text = notes.get("content") if isinstance(notes.get("content"), str) else None
    if not picked:
        return None, text
    if mine is None or not isinstance(mine.get("content"), str):
        return AgentMemory(), text
    memory = AgentMemory(
        name=str(mine.get("name") or ""),
        source=mine.get("source"),
        content=mine["content"] if mine.get("available") is True else None,
        last_writer=mine.get("last_writer"),
        officer=mine.get("officer") is True,
        gone=mine.get("gone") is True,
    )
    if memory.content is not None:
        try:
            context.memory_was_read = True
        except AttributeError:
            pass
    return memory, text


__all__ = ["MODES", "has_picked_memory", "picked_mode", "read_run_memories"]
