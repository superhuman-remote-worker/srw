"""The session agent's notes about its user (personal memory).

Design: knowledge-base/knowledge/features/personal_memory.md §4.3.

The note is ``memory/MEMORY.md`` in the user's personal vault, and the
orchestrator is its only writer. These tools are thin calls of the session's
agent routes (``/api/session-runtime/personal-memory/edits``), authorized by
the session's runtime-actor credential: the orchestrator takes the user and
the session from it, dates and caps the lines, commits, and answers with the
text the model reads (Appendix A.3).

They are bound only in a human session whose stored grant includes personal
memory (``personal_memory_grant``); a config cannot add them. A call the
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

logger = logging.getLogger(__name__)

EDITS_PATH = "/api/session-runtime/personal-memory/edits"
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
    return os.getenv("ORCHESTRATOR_URL", "http://localhost:8085").rstrip("/")


def _post_edits(context: ToolContext, operations: list[dict]) -> dict:
    """One call of the agent route; the orchestrator's answer, or a refusal
    in the same shape when it cannot be reached."""
    actor = getattr(context, "runtime_actor", None)
    if not isinstance(actor, RuntimeActorContext) or not actor.access_credential:
        return {"saved": False, "text": lines.NOT_AVAILABLE}
    base = _orchestrator_url()
    headers: dict[str, str] = {}
    internal_key = os.getenv("MCP_INTERNAL_KEY", "")
    if internal_key:
        headers["X-Internal-Key"] = internal_key
    try:
        with httpx.Client(timeout=REQUEST_TIMEOUT, headers=headers) as client:
            if actor.access_needs_refresh() and actor.refresh_credential:
                refreshed = client.post(
                    f"{base}/api/runtime-actors/refresh",
                    headers={RUNTIME_ACTOR_REFRESH_HEADER: actor.refresh_credential},
                )
                if refreshed.status_code != 200 or not actor.apply_refreshed_payload(
                    (refreshed.json() or {}).get("runtime_actor")
                ):
                    return {"saved": False, "text": lines.NOT_AVAILABLE}
            response = client.post(
                f"{base}{EDITS_PATH}",
                headers={RUNTIME_ACTOR_HEADER: str(actor.access_credential)},
                json={"operations": operations},
            )
    except Exception as exc:  # noqa: BLE001 - a lost answer is "not saved"
        logger.warning("personal memory call failed: %s", type(exc).__name__)
        return {"saved": False, "text": lines.VAULT_UNREACHABLE}
    if response.status_code != 200:
        logger.warning("personal memory call answered %s", response.status_code)
        return {"saved": False, "text": lines.NOT_AVAILABLE}
    try:
        body = response.json()
    except ValueError:
        return {"saved": False, "text": lines.NOT_AVAILABLE}
    return (
        body
        if isinstance(body, dict)
        else {"saved": False, "text": lines.NOT_AVAILABLE}
    )


READ_PATH = "/api/session-runtime/personal-memory"


async def read_personal_memory(context: Any, *, timeout: float = 5.0) -> Optional[str]:
    """The note as the orchestrator's mirror holds it, for the turn's context
    entries; None when the session may not see it now or the read failed.

    Non-fatal and short: no turn waits for the vault (the orchestrator reads
    its mirror). Called only when ``memory_add`` is bound.
    """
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
            response = await client.get(
                f"{_orchestrator_url()}{READ_PATH}", headers=headers
            )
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
    if not isinstance(body, dict) or body.get("granted") is not True:
        return None
    content = body.get("content")
    return content if isinstance(content, str) else None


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

    meta = PERSONAL_MEMORY_TOOLS_METADATA
    return [
        StructuredTool.from_function(
            memory_add,
            name="memory_add",
            description=meta["memory_add"]["description"],
            args_schema=_Add,
        ),
        StructuredTool.from_function(
            memory_replace,
            name="memory_replace",
            description=meta["memory_replace"]["description"],
            args_schema=_Replace,
        ),
        StructuredTool.from_function(
            memory_remove,
            name="memory_remove",
            description=meta["memory_remove"]["description"],
            args_schema=_Remove,
        ),
        StructuredTool.from_function(
            memory_edit,
            name="memory_edit",
            description=meta["memory_edit"]["description"],
            args_schema=_Edit,
        ),
    ]
