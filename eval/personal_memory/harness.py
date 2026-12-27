"""What the personal memory evals share: the model route, the product's texts
and tools, and an in-memory note with the product's line rules.

Design: knowledge-base/knowledge/features/personal_memory.md §8 (Offline evals).
The note is changed through ``shared.personal_memory`` (the same parsing, caps,
dates and result texts as the product); the save rules are the session floor
(``PERSONAL_MEMORY_FLOOR``); the note reaches the model as the product's
``personal_memory`` context entry; the tools have the product's names,
descriptions and argument schemas. Only the rest of the session system prompt
is a short stand-in.
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Optional

import shared.personal_memory as lines
from shared.runtime.core.context_entries import PERSONAL_MEMORY_KIND, wrap
from shared.runtime.core.loader import PERSONAL_MEMORY_FLOOR
from shared.tool_catalog.definitions import PERSONAL_MEMORY_TOOLS_METADATA

#: The stand-in for the rest of a session's system prompt.
ASSISTANT_PROMPT = (
    "You are Assistant, an interactive assistant for one user. Answer what the user "
    "asks, briefly and directly. You have no workspace or other tools in this "
    "conversation."
)

MEMORY_TOOLS = tuple(PERSONAL_MEMORY_TOOLS_METADATA)


@dataclass(frozen=True)
class Route:
    """An OpenAI-compatible route; credentials come only from the environment."""

    model: str
    api_key: str
    base_url: Optional[str] = None

    @classmethod
    def from_env(cls) -> "Route":
        model = os.environ.get("PERSONAL_MEMORY_EVAL_MODEL")
        api_key = os.environ.get("PERSONAL_MEMORY_EVAL_API_KEY")
        if not model or not api_key:
            raise RuntimeError(
                "set PERSONAL_MEMORY_EVAL_MODEL and PERSONAL_MEMORY_EVAL_API_KEY "
                "(and PERSONAL_MEMORY_EVAL_BASE_URL for a router) for a live run"
            )
        return cls(
            model=model,
            api_key=api_key,
            base_url=os.environ.get("PERSONAL_MEMORY_EVAL_BASE_URL") or None,
        )

    def client(self, *, timeout: float = 120.0):
        from openai import AsyncOpenAI

        return AsyncOpenAI(
            api_key=self.api_key,
            base_url=self.base_url,
            timeout=timeout,
            # A router that is loading the model answers 503 for a while.
            max_retries=6,
        )


def tool_schemas() -> list[dict[str, Any]]:
    """The four memory tools as the product binds them."""
    from agent.tools import personal_memory as product

    models = {
        "memory_add": product._Add,
        "memory_replace": product._Replace,
        "memory_remove": product._Remove,
        "memory_edit": product._Edit,
    }
    return [
        {
            "type": "function",
            "function": {
                "name": name,
                "description": PERSONAL_MEMORY_TOOLS_METADATA[name]["description"],
                "parameters": models[name].model_json_schema(),
            },
        }
        for name in MEMORY_TOOLS
    ]


def session_system_prompt(with_memory: bool) -> str:
    """The stand-in prompt, with the save rules when memory is granted."""
    return ASSISTANT_PROMPT + (f"\n\n{PERSONAL_MEMORY_FLOOR}" if with_memory else "")


def note_entry(content: str) -> str:
    """The note as the session's first context entry (§4.4)."""
    return wrap(PERSONAL_MEMORY_KIND, lines.snapshot_body(content))


@dataclass
class Note:
    """An in-memory note changed by the product's line rules."""

    content: str = ""
    today: date = date(2026, 11, 1)
    calls: list[dict[str, Any]] = field(default_factory=list)
    #: A review's removal budget (net lines lost); None for a session.
    removal_cap: Optional[int] = None
    lost: int = 0
    #: A memory of a project, with the headings of its kind.
    agent: bool = False

    def run(self, name: str, arguments: dict[str, Any]) -> str:
        """Apply one tool call; the result text the model reads."""
        record: dict[str, Any] = {"tool": name, "arguments": arguments}
        self.calls.append(record)
        if name not in MEMORY_TOOLS:
            record["result"] = f"Unknown tool {name}."
            return record["result"]
        try:
            if name == "memory_edit":
                raw = arguments.get("operations") or []
            else:
                op = {
                    "memory_add": "add",
                    "memory_replace": "replace",
                    "memory_remove": "remove",
                }[name]
                raw = [
                    {"op": op, **{k: v for k, v in arguments.items() if v is not None}}
                ]
            operations = lines.operations_from(raw)
            edit = lines.apply(
                self.content, operations, today=self.today, agent=self.agent
            )
            if self.removal_cap is not None:
                net = len(edit.removed) - len(edit.added)
                if net > 0 and self.lost + net > self.removal_cap:
                    raise lines.Refused(
                        "review_cap",
                        f"Not saved: a review may remove at most {self.removal_cap} "
                        "line(s) of these notes. Nothing was changed.",
                    )
        except lines.Refused as refused:
            record["result"] = refused.text
            record["saved"] = False
            return refused.text
        if edit.changed:
            self.content = edit.content
            self.lost += max(0, len(edit.removed) - len(edit.added))
        record["saved"] = edit.changed
        record["added"], record["removed"] = list(edit.added), list(edit.removed)
        record["result"] = lines.saved_text(edit)
        return record["result"]


def _usage(response: Any) -> dict[str, int]:
    usage = getattr(response, "usage", None)
    if usage is None:
        return {}
    return {
        key: int(getattr(usage, key, 0) or 0)
        for key in ("prompt_tokens", "completion_tokens", "total_tokens")
    }


async def converse(
    client: Any,
    model: str,
    messages: list[dict[str, Any]],
    *,
    note: Optional[Note],
    max_rounds: int = 4,
    tools: Optional[list[dict[str, Any]]] = None,
) -> tuple[str, dict[str, int]]:
    """Run the model until it answers in text, applying memory tool calls to
    ``note`` (no tools when ``note`` is None). ``messages`` grows in place."""
    usage: dict[str, int] = {}
    for round_index in range(max_rounds + 1):
        kwargs: dict[str, Any] = {"model": model, "messages": messages}
        if note is not None:
            kwargs["tools"] = tools or tool_schemas()
            kwargs["tool_choice"] = "auto"
        response = await client.chat.completions.create(**kwargs)
        for key, value in _usage(response).items():
            usage[key] = usage.get(key, 0) + value
        message = response.choices[0].message
        content = message.content or ""
        calls = list(getattr(message, "tool_calls", None) or [])
        if not calls or note is None or round_index >= max_rounds:
            messages.append({"role": "assistant", "content": content})
            return str(content).strip(), usage
        messages.append(
            {
                "role": "assistant",
                "content": content,
                "tool_calls": [
                    {
                        "id": call.id,
                        "type": "function",
                        "function": {
                            "name": call.function.name,
                            "arguments": call.function.arguments,
                        },
                    }
                    for call in calls
                ],
            }
        )
        for call in calls:
            try:
                arguments = json.loads(call.function.arguments or "{}")
            except (TypeError, ValueError):
                arguments = {}
            result = note.run(
                call.function.name, arguments if isinstance(arguments, dict) else {}
            )
            messages.append(
                {"role": "tool", "tool_call_id": call.id, "content": result}
            )
    return "", usage
