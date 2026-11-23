"""The session agent's search over its user's earlier sessions.

Design: knowledge-base/knowledge/features/personal_memory.md §4.5.

``chat_search``, ``chat_list`` and ``chat_read`` are thin calls of the
session's agent routes (``/api/session-runtime/past-sessions/...``),
authorized by its runtime-actor credential: the orchestrator takes the user
and the project from it, runs the search and answers with the text the model
reads. The arguments only narrow what the scope allows.

They are bound only in a human session whose stored grant includes past
sessions (``personal_memory_grant``); a config cannot add them.
"""

from __future__ import annotations

import logging
from typing import Any, Dict, List, Optional

from langchain_core.tools import StructuredTool
from pydantic import BaseModel, Field

import shared.personal_memory as lines
from shared.tool_catalog.definitions import PAST_SESSIONS_TOOLS_METADATA

from agent.tools.context import ToolContext
from agent.tools.session_runtime_client import answer_of, session_runtime_post

logger = logging.getLogger(__name__)

BASE_PATH = "/api/session-runtime/past-sessions"
#: The search's own statement timeout is five seconds.
REQUEST_TIMEOUT = 20.0


def get_past_sessions_metadata() -> Dict[str, Dict[str, Any]]:
    return PAST_SESSIONS_TOOLS_METADATA


class _Search(BaseModel):
    pattern: str = Field(
        ...,
        description=(
            "A regular expression, case-insensitive, matched per line "
            '(e.g. "lisbon|lissabon", "\\bcat\\b"); with literal, a text'
        ),
    )
    literal: Optional[bool] = Field(
        None, description="True to search for the text as it is"
    )
    after: Optional[str] = Field(
        None, description="From this date or time on (ISO, UTC), e.g. 2026-11-03"
    )
    before: Optional[str] = Field(
        None, description="Until before this date or time (ISO, UTC)"
    )
    max_matches: Optional[int] = Field(
        None, description="Matching lines to show (default 30, at most 100)"
    )


class _List(BaseModel):
    after: Optional[str] = Field(
        None, description="Sessions with messages from this date on (ISO, UTC)"
    )
    before: Optional[str] = Field(
        None, description="Sessions with messages before this date (ISO, UTC)"
    )


class _Read(BaseModel):
    session: str = Field(
        ..., description="The session's id, from chat_search or chat_list"
    )
    message_seq: Optional[int] = Field(
        None,
        description="A message number from chat_search, to read around it; "
        "without it, the session from the start",
    )
    messages_before: Optional[int] = Field(
        None, description="Messages before it (default 3; at most 30 in all)"
    )
    messages_after: Optional[int] = Field(
        None, description="Messages after it (default 8, or 10 from the start)"
    )


def _call(context: ToolContext, action: str, body: dict[str, Any]) -> str:
    try:
        response = session_runtime_post(
            context, f"{BASE_PATH}/{action}", body, timeout=REQUEST_TIMEOUT
        )
    except Exception as exc:  # noqa: BLE001 - the model gets a plain refusal
        logger.warning("past-session call failed: %s", type(exc).__name__)
        return lines.PAST_SESSIONS_NOT_AVAILABLE
    answer = answer_of(response)
    text = (answer or {}).get("text")
    return str(text) if text else lines.PAST_SESSIONS_NOT_AVAILABLE


def _given(**values: Any) -> dict[str, Any]:
    return {key: value for key, value in values.items() if value is not None}


def create_past_session_tools(context: ToolContext) -> List[Any]:
    """The three past-session tools, bound to this session's context."""

    def chat_search(
        pattern: str,
        literal: Optional[bool] = None,
        after: Optional[str] = None,
        before: Optional[str] = None,
        max_matches: Optional[int] = None,
    ) -> str:
        return _call(
            context,
            "search",
            _given(
                pattern=pattern,
                literal=literal,
                after=after,
                before=before,
                max_matches=max_matches,
            ),
        )

    def chat_list(after: Optional[str] = None, before: Optional[str] = None) -> str:
        return _call(context, "list", _given(after=after, before=before))

    def chat_read(
        session: str,
        message_seq: Optional[int] = None,
        messages_before: Optional[int] = None,
        messages_after: Optional[int] = None,
    ) -> str:
        return _call(
            context,
            "read",
            _given(
                session=session,
                message_seq=message_seq,
                messages_before=messages_before,
                messages_after=messages_after,
            ),
        )

    meta = PAST_SESSIONS_TOOLS_METADATA
    return [
        StructuredTool.from_function(
            chat_search,
            name="chat_search",
            description=meta["chat_search"]["description"],
            args_schema=_Search,
        ),
        StructuredTool.from_function(
            chat_list,
            name="chat_list",
            description=meta["chat_list"]["description"],
            args_schema=_List,
        ),
        StructuredTool.from_function(
            chat_read,
            name="chat_read",
            description=meta["chat_read"]["description"],
            args_schema=_Read,
        ),
    ]
