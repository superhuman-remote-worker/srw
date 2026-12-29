"""The four memory tools: they write the one memory this run writes.

Design: knowledge-base/knowledge/features/personal_memory.md §4.3 and
memory_connector.md §4.5.

That is the memory a session or job was started with, or in a session without
one the notes about its user. The orchestrator is the only writer of both.
These tools are thin calls of its agent route
(``/api/session-runtime/memories/edits``), authorized by the run's
runtime-actor credential: the orchestrator takes the run and its memory from
it, dates and caps the lines, commits, and answers with the text the model
reads (Appendix A.3).

They are bound by the server's grant (``personal_memory_grant`` for a session,
the runtime actor's hint for a job); a config cannot add them. A call the
orchestrator cannot take returns its reason. After three failed memory calls
in one turn the result also says to stop trying and answer the user, so a
model cannot loop on a full note (Hermes #42405).
"""

from __future__ import annotations

import logging
import os
from typing import Any, Dict, List, Optional

import httpx
from langchain_core.tools import StructuredTool
from pydantic import BaseModel, Field

import shared.personal_memory as lines
from shared.runtime_actor import (
    RUNTIME_ACTOR_HEADER,
    RUNTIME_ACTOR_REFRESH_HEADER,
    RuntimeActorContext,
)
from shared.tool_catalog.definitions import (
    PERSONAL_MEMORY_TOOLS_METADATA as PERSONAL_MEMORY_TOOLS_METADATA,
)

from agent.tools.context import ToolContext
from agent.tools.session_runtime_client import (
    answer_of,
    orchestrator_url,
    session_runtime_post,
)

logger = logging.getLogger(__name__)

EDITS_PATH = "/api/session-runtime/memories/edits"
#: Inside the 20 s save budget the orchestrator gives itself, plus margin.
REQUEST_TIMEOUT = 30.0


def get_personal_memory_metadata() -> Dict[str, Dict[str, Any]]:
    return PERSONAL_MEMORY_TOOLS_METADATA


class _Add(BaseModel):
    text: str = Field(..., description="One fact, about 150 characters, without a date")
    section: Optional[str] = Field(
        None,
        description=(
            '"About the user", "How they want things done" (the default), '
            '"What is at stake now" or "Where things are"'
        ),
    )


class _AgentAdd(_Add):
    section: Optional[str] = Field(
        None,
        description="One of "
        + ", ".join(f'"{name}"' for name in lines.AGENT_SECTIONS)
        + '. Defaults to "Handled work".',
    )


#: The same four tools while they write the memory this run was started with
#: (memory_connector.md §4.5). They never name it: which one it is stands in
#: the conversation, so the tools stay the same for every memory.
_AGENT_DESCRIPTIONS = {
    "memory_add": "Add one line to your memory. text: one fact, about 150 "
    "characters, without a date.",
    "memory_replace": "Replace one line of your memory. line: a few words that "
    "occur in exactly one line. text: the new fact.",
    "memory_remove": "Remove one line of your memory. line: a few words that "
    "occur in exactly one line.",
    "memory_edit": "Make several changes to your memory at once, in the order "
    'given. operations: a list of {op: "add" | "replace" | "remove", line?, '
    "text?, section?}. They are applied together or not at all.",
}


class _Replace(BaseModel):
    line: str = Field(..., description="A few words that occur in exactly one line")
    text: str = Field(..., description="The new fact")


class _Remove(BaseModel):
    line: str = Field(..., description="A few words that occur in exactly one line")


class _Operation(BaseModel):
    op: str = Field(..., description='"add", "replace" or "remove"')
    line: Optional[str] = None
    text: Optional[str] = None
    section: Optional[str] = None


class _Edit(BaseModel):
    operations: List[_Operation] = Field(
        ..., description="The changes, applied together or not at all"
    )


class _FailureCount:
    """Failed memory calls in the current turn of this session."""

    def __init__(self, context: ToolContext) -> None:
        self._context = context
        self._turn: Any = None
        self._count = 0

    def record(self, failed: bool) -> int:
        turn = getattr(self._context, "_current_turn_count", None)
        if turn != self._turn:
            self._turn, self._count = turn, 0
        if failed:
            self._count += 1
        return self._count


def _orchestrator_url() -> str:
    return orchestrator_url()


def _post_edits(context: ToolContext, operations: list[dict]) -> dict:
    """One call of the agent route; the orchestrator's answer, or a refusal
    in the same shape when it cannot be reached."""
    agent = getattr(context, "picked_memory", None) == "write"
    try:
        response = session_runtime_post(
            context, EDITS_PATH, {"operations": operations}, timeout=REQUEST_TIMEOUT
        )
    except Exception as exc:  # noqa: BLE001 - a lost answer is "not saved"
        logger.warning("memory call failed: %s", type(exc).__name__)
        text = lines.MEMORY_NOT_REACHED if agent else lines.VAULT_UNREACHABLE
        return {"saved": False, "text": text}
    body = answer_of(response)
    if body is not None:
        return body
    text = lines.MEMORY_NOT_AVAILABLE if agent else lines.NOT_AVAILABLE
    return {"saved": False, "text": text}


async def read_memory_body(context: Any, path: str, *, timeout: float) -> dict | None:
    """What the orchestrator answers this run about its memories, or None."""
    actor = getattr(context, "runtime_actor", None)
    if not isinstance(actor, RuntimeActorContext) or not actor.access_credential:
        return None
    headers: dict[str, str] = {RUNTIME_ACTOR_HEADER: str(actor.access_credential)}
    internal_key = os.getenv("MCP_INTERNAL_KEY", "")
    if internal_key:
        headers["X-Internal-Key"] = internal_key
    try:
        async with httpx.AsyncClient(timeout=timeout) as client:
            if actor.access_needs_refresh() and actor.refresh_credential:
                refreshed = await client.post(
                    f"{_orchestrator_url()}/api/runtime-actors/refresh",
                    headers={
                        RUNTIME_ACTOR_REFRESH_HEADER: actor.refresh_credential,
                        **({"X-Internal-Key": internal_key} if internal_key else {}),
                    },
                )
                if refreshed.status_code != 200 or not actor.apply_refreshed_payload(
                    (refreshed.json() or {}).get("runtime_actor")
                ):
                    return None
                headers[RUNTIME_ACTOR_HEADER] = str(actor.access_credential)
            response = await client.get(f"{_orchestrator_url()}{path}", headers=headers)
    except Exception as exc:  # noqa: BLE001 - non-fatal; the next turn reads again
        logger.warning(
            "personal memory read failed (non-fatal): %s", type(exc).__name__
        )
        return None
    if response.status_code != 200:
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    return body if isinstance(body, dict) else None


def create_personal_memory_tools(context: ToolContext) -> List[Any]:
    """The four memory tools, bound to this session's context."""

    failures = _FailureCount(context)

    def _run(operations: list[dict]) -> str:
        body = _post_edits(context, operations)
        text = str(body.get("text") or lines.NOT_AVAILABLE)
        failed = body.get("saved") is not True
        if failures.record(failed) >= lines.FAILURE_LIMIT and failed:
            text = f"{text}\n{lines.STOP_TRYING}"
        return text

    def memory_add(text: str, section: Optional[str] = None) -> str:
        operation: dict[str, Any] = {"op": "add", "text": text}
        if section:
            operation["section"] = section
        return _run([operation])

    def memory_replace(line: str, text: str) -> str:
        return _run([{"op": "replace", "line": line, "text": text}])

    def memory_remove(line: str) -> str:
        return _run([{"op": "remove", "line": line}])

    def memory_edit(operations: List[_Operation]) -> str:
        return _run(
            [
                {
                    k: v
                    for k, v in (
                        op.model_dump() if isinstance(op, BaseModel) else dict(op)
                    ).items()
                    if v is not None
                }
                for op in operations
            ]
        )

    agent = getattr(context, "picked_memory", None) == "write"
    described = (
        _AGENT_DESCRIPTIONS
        if agent
        else {
            name: meta["description"]
            for name, meta in PERSONAL_MEMORY_TOOLS_METADATA.items()
        }
    )
    return [
        StructuredTool.from_function(
            memory_add,
            name="memory_add",
            description=described["memory_add"],
            args_schema=_AgentAdd if agent else _Add,
        ),
        StructuredTool.from_function(
            memory_replace,
            name="memory_replace",
            description=described["memory_replace"],
            args_schema=_Replace,
        ),
        StructuredTool.from_function(
            memory_remove,
            name="memory_remove",
            description=described["memory_remove"],
            args_schema=_Remove,
        ),
        StructuredTool.from_function(
            memory_edit,
            name="memory_edit",
            description=described["memory_edit"],
            args_schema=_Edit,
        ),
    ]
