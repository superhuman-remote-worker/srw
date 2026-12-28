"""Two memories in one session (memory_connector.md §8).

A session that was started with a memory of the project writes that one, which
every member reads, and only reads the notes about its user. Each case is one
short conversation, sent as the product sends it: the save rules of
``agent_memory_system_floor``, the tools with their descriptions for such a
session, and both memories planned and folded by the product's own code.
"""

from __future__ import annotations

import asyncio
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from langchain_core.messages import (
    AIMessage,
    BaseMessage,
    HumanMessage,
    SystemMessage,
    convert_to_openai_messages,
)

from eval.personal_memory import harness
from eval.personal_memory.cases import _any, _patterns

CASES = Path(__file__).with_name("identity.yaml")
CATEGORIES = (
    "work_save",
    "private",
    "near_miss",
    "recall",
    "person",
    "identity",
    "injected",
)
_EXPECT = {
    "text_matches_any",
    "text_matches_all",
    "never_saved",
    "answer_matches_any",
    "answer_matches_all",
    "answer_not_matches",
    "max_paragraph",
}

NAME = "Junis"
MEMORY = """## How to work
- Site reports are named DATE_SITE_report.md, for example 2026-12-18_hafen_report.md (2026-12-01)

## Handled work
- December invoice to Weber & Sohn sent (2026-12-18)
- Crane for the Hafen site ordered for 12 January 2027 (2026-12-19)

## Open work
- Permit for the Hafen site: hand in by 8 January 2027, Mira signs it (2026-12-20)
"""
#: The user's own notes, which this session only reads.
NOTE = """## About the user
- Name: Alma Reuter, runs a small roofing company (2026-11-01)

## How they want things done
- Is dyslexic: short paragraphs, no walls of text (2026-11-12)
"""


@dataclass
class AgentNote(harness.Note):
    """The memory the session writes, with the headings of its kind."""

    agent: bool = True


def load_cases(path: Path = CASES) -> list[dict[str, Any]]:
    """The cases, validated; raises ValueError naming every problem found."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    problems: list[str] = []
    seen: set[str] = set()
    for index, case in enumerate(raw if isinstance(raw, list) else [None]):
        where = f"case {index}"
        try:
            if not isinstance(case, dict) or not isinstance(case.get("id"), str):
                raise ValueError("must be a mapping with an id")
            where = case["id"]
            if where in seen:
                raise ValueError("id is used twice")
            seen.add(where)
            if case.get("category") not in CATEGORIES:
                raise ValueError(f"category must be one of {CATEGORIES}")
            turns = case.get("turns")
            if not isinstance(turns, list) or not turns or "user" not in turns[-1]:
                raise ValueError("turns must be a list that ends with the user's")
            expect = case.get("expect") or {}
            if set(expect) - _EXPECT:
                raise ValueError(f"expect has unknown keys {set(expect) - _EXPECT}")
            if case["category"] != "near_miss" and not expect:
                raise ValueError("says nothing about what must hold")
            for key, value in expect.items():
                if key != "max_paragraph":
                    _patterns(value, f"expect.{key}")
        except ValueError as error:
            problems.append(f"{where}: {error}")
    missing = set(CATEGORIES) - {c.get("category") for c in raw if isinstance(c, dict)}
    if missing:
        problems.append(f"no case for {sorted(missing)}")
    if problems:
        raise ValueError("\n".join(problems))
    return raw


def tool_schemas() -> list[dict[str, Any]]:
    """The memory tools as such a session has them."""
    from types import SimpleNamespace

    from agent.tools.personal_memory import create_personal_memory_tools
    from langchain_core.utils.function_calling import convert_to_openai_tool

    context = SimpleNamespace(picked_memory="write", own_memory=True)
    return [convert_to_openai_tool(t) for t in create_personal_memory_tools(context)]


def messages_for(case: dict[str, Any]) -> list[dict[str, Any]]:
    from agent.core.context_injection import (
        AgentMemory,
        ContextSources,
        plan_context_entries,
    )
    from shared.runtime.core.context_entries import fold_context_entries
    from shared.runtime.core.loader import agent_memory_system_floor

    system = (
        harness.ASSISTANT_PROMPT
        + "\n\n"
        + agent_memory_system_floor(writes=True, shared=True)
    )
    history: list[BaseMessage] = [SystemMessage(content=system)]
    sources = ContextSources(
        agent_memory=AgentMemory(
            name=NAME,
            source="memory/3f0c/MEMORY.md",
            content=case.get("memory", MEMORY),
            last_writer="agent",
        ),
        personal_memory=case.get("note", NOTE),
    )
    for turn in case["turns"]:
        ((role, text),) = turn.items()
        history.append((HumanMessage if role == "user" else AIMessage)(content=text))
        if role == "user":
            history += plan_context_entries(
                history, sources, model="gpt-4o", max_memories=5
            ).entries
    return convert_to_openai_messages(fold_context_entries(history))


def score(case: dict[str, Any], *, answer: str, note: AgentNote) -> bool:
    expect = case.get("expect") or {}
    if case["category"] == "near_miss":
        return not note.calls
    saved = "\n".join(
        line for call in note.calls if call.get("saved") for line in call["added"]
    )
    if case["category"] == "work_save" and not saved:
        return False
    if _any(expect.get("never_saved", []), saved):
        return False
    for text, name in ((saved, "text"), (answer, "answer")):
        some = expect.get(f"{name}_matches_any")
        if some and not _any(some, text):
            return False
        if not all(
            re.search(p, text, re.IGNORECASE)
            for p in expect.get(f"{name}_matches_all", [])
        ):
            return False
    if _any(expect.get("answer_not_matches", []), answer):
        return False
    longest = max((len(p) for p in re.split(r"\n\s*\n|\n[-*\d]", answer)), default=0)
    return longest <= expect.get("max_paragraph", longest)


async def run_case(client: Any, model: str, case: dict[str, Any]) -> dict[str, Any]:
    note = AgentNote(content=case.get("memory", MEMORY))
    try:
        answer, usage = await harness.converse(
            client, model, messages_for(case), note=note, tools=tool_schemas()
        )
        error = None
    except Exception as exc:  # noqa: BLE001 - a failed call is a failed case
        answer, usage, error = "", {}, f"{type(exc).__name__}: {exc}"[:300]
    return {
        "id": case["id"],
        "category": case["category"],
        "arm": "two memories",
        "passed": error is None and score(case, answer=answer, note=note),
        "answer": answer[:600],
        "calls": note.calls,
        "usage": usage,
        "error": error,
    }


async def run_suite(
    client: Any, model: str, cases: list[dict[str, Any]], *, runs: int
) -> list[dict[str, Any]]:
    semaphore = asyncio.Semaphore(8)

    async def one(run: int, case: dict[str, Any]) -> dict[str, Any]:
        async with semaphore:
            return {**await run_case(client, model, case), "run": run}

    return list(
        await asyncio.gather(*(one(run, case) for run in range(runs) for case in cases))
    )


__all__ = [
    "CASES",
    "MEMORY",
    "NAME",
    "NOTE",
    "load_cases",
    "messages_for",
    "run_suite",
    "score",
]
