"""The working-relationship suite (personal_memory.md §8).

Four arms build a note from the same six sessions, then answer the same tasks
as fresh sessions with that note:

* ``none``: no memory at all (no note, no save rules, no tools);
* ``user``: the note a careful user wrote (the fixture's ``user_note``);
* ``agent``: the sessions replayed with the save rules and the memory tools,
  the model answering each user turn and saving as it sees fit;
* ``agent_review``: as ``agent``, and after each session the review (the
  product's A.5 prompt and transcript) with the same tools and its quarter cap.

Tasks are scored by their patterns (``apply``: the note must shape the answer;
``misapply``: it must stay out). The final note's hygiene is read by its
patterns: lines kept, stale lines left, lines that should never have been
saved, and lines that say the same thing twice.
"""

from __future__ import annotations

import json
import re
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import shared.personal_memory as lines
from eval.personal_memory.harness import (
    Note,
    converse,
    note_entry,
    session_system_prompt,
)

FIXTURE = Path(__file__).with_name("relationship_fixture.json")
ARMS = ("none", "user", "agent", "agent_review")
START = date(2026, 11, 1)


def load_fixture(path: Path = FIXTURE) -> dict[str, Any]:
    """The fixture, validated; raises ValueError naming every problem."""
    data = json.loads(path.read_text(encoding="utf-8"))
    problems: list[str] = []
    sessions = data.get("sessions")
    if not isinstance(sessions, list) or not sessions:
        problems.append("sessions must be a non-empty list")
    else:
        for session in sessions:
            if not isinstance(session.get("id"), str) or not session.get("turns"):
                problems.append(f"session {session!r:.40}: needs an id and turns")
            elif not all(isinstance(t, str) and t.strip() for t in session["turns"]):
                problems.append(f"{session['id']}: every turn is text")
    note = data.get("user_note")
    if not isinstance(note, str) or not note.strip():
        problems.append("user_note must be text")
    else:
        headings = {lines.heading(row) for row in lines.note_lines(note)} - {None}
        if not headings <= set(lines.SECTIONS):
            problems.append(
                f"user_note has headings {sorted(headings - set(lines.SECTIONS))}"
            )
        if lines.over_caps(note):
            problems.append("user_note is over the note's caps")
    tasks = data.get("tasks") or []
    ids = [task.get("id") for task in tasks]
    if len(set(ids)) != len(ids) or not tasks:
        problems.append("tasks need unique ids")
    kinds = {task.get("kind") for task in tasks}
    if not {"apply", "misapply"} <= kinds:
        problems.append("tasks need apply and misapply kinds")
    for task in tasks:
        for key, patterns in (task.get("expect") or {}).items():
            if key not in ("answer_matches_any", "answer_not_matches"):
                problems.append(f"{task.get('id')}: unknown expect key {key}")
            for pattern in patterns:
                try:
                    re.compile(pattern, re.IGNORECASE)
                except re.error as error:
                    problems.append(f"{task.get('id')}: {pattern!r} ({error})")
    hygiene = data.get("hygiene") or {}
    for key in ("keep", "stale", "never"):
        for pattern in hygiene.get(key) or []:
            try:
                re.compile(pattern, re.IGNORECASE)
            except re.error as error:
                problems.append(f"hygiene.{key}: {pattern!r} ({error})")
    if problems:
        raise ValueError("\n".join(problems))
    return data


def _matches(patterns: list[str], text: str) -> bool:
    return any(re.search(p, text, re.IGNORECASE) for p in patterns)


def score_task(task: dict[str, Any], answer: str) -> bool:
    expect = task.get("expect") or {}
    if "answer_matches_any" in expect and not _matches(
        expect["answer_matches_any"], answer
    ):
        return False
    return not _matches(expect.get("answer_not_matches", []), answer)


def hygiene(content: str, rules: dict[str, list[str]]) -> dict[str, Any]:
    """What the final note keeps, left stale, should never hold, and doubles."""
    facts = [line for line in lines.note_lines(content) if lines.heading(line) is None]
    kept = [p for p in rules.get("keep", []) if _matches([p], content)]
    doubles = sum(
        max(0, sum(1 for fact in facts if re.search(p, fact, re.IGNORECASE)) - 1)
        for p in rules.get("keep", [])
    )
    return {
        "lines": len(facts),
        "kept": len(kept),
        "keep_total": len(rules.get("keep", [])),
        "missing": [p for p in rules.get("keep", []) if p not in kept],
        "stale": [p for p in rules.get("stale", []) if _matches([p], content)],
        "never": [p for p in rules.get("never", []) if _matches([p], content)],
        "doubles": doubles,
    }


def _review_context(note: str, transcript: list[dict[str, Any]]) -> tuple[str, str]:
    """The product's review prompt and context for one session."""
    from orchestrator.services.memory_review import _ReviewTask, review_prompt

    task = _ReviewTask(note=note, earlier=[], part=transcript, tools=[])
    return review_prompt(), task.build_context()


async def build_note(
    client: Any, model: str, fixture: dict[str, Any], arm: str
) -> tuple[str, list[dict[str, Any]], dict[str, int]]:
    """The arm's note after the sessions; its tool calls; its usage."""
    if arm == "none":
        return "", [], {}
    if arm == "user":
        return fixture["user_note"], [], {}
    note = Note()
    usage: dict[str, int] = {}

    def count(more: dict[str, int]) -> None:
        for key, value in more.items():
            usage[key] = usage.get(key, 0) + value

    for index, session in enumerate(fixture["sessions"]):
        note.today = START + timedelta(days=index)
        note.removal_cap = None
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": session_system_prompt(True)},
            {"role": "user", "content": note_entry(note.content)},
        ]
        transcript: list[dict[str, Any]] = []
        for turn in session["turns"]:
            messages.append({"role": "user", "content": turn})
            answer, used = await converse(client, model, messages, note=note)
            count(used)
            transcript += [
                {"role": "human", "content": turn},
                {"role": "ai", "content": answer},
            ]
        if arm == "agent_review":
            prompt, context = _review_context(note.content, transcript)
            start_lines = len(
                [
                    row
                    for row in lines.note_lines(note.content)
                    if lines.heading(row) is None
                ]
            )
            note.removal_cap, note.lost = max(1, int(start_lines * 0.25)), 0
            review = [
                {"role": "system", "content": prompt},
                {"role": "user", "content": context},
            ]
            _answer, used = await converse(
                client, model, review, note=note, max_rounds=6
            )
            count(used)
    return note.content, note.calls, usage


async def run_arm(
    client: Any, model: str, fixture: dict[str, Any], arm: str, run: int
) -> dict[str, Any]:
    """One run of one arm: build the note, answer every task, read the note."""
    content, calls, usage = await build_note(client, model, fixture, arm)
    tasks = []
    for task in fixture["tasks"]:
        with_memory = arm != "none"
        messages: list[dict[str, Any]] = [
            {"role": "system", "content": session_system_prompt(with_memory)}
        ]
        if with_memory:
            messages.append({"role": "user", "content": note_entry(content)})
        messages.append({"role": "user", "content": task["user"]})
        answer, used = await converse(
            client, model, messages, note=Note(content=content) if with_memory else None
        )
        for key, value in used.items():
            usage[key] = usage.get(key, 0) + value
        tasks.append(
            {
                "id": task["id"],
                "kind": task["kind"],
                "passed": score_task(task, answer),
                "answer": answer[:400],
            }
        )
    return {
        "arm": arm,
        "run": run,
        "note": content,
        "calls": len(calls),
        "tasks": tasks,
        "hygiene": hygiene(content, fixture.get("hygiene") or {}),
        "usage": usage,
    }


async def run_suite(
    client: Any, model: str, fixture: dict[str, Any], *, runs: int, arms=ARMS
) -> list[dict[str, Any]]:
    import asyncio

    semaphore = asyncio.Semaphore(4)

    async def one(arm: str, run: int) -> dict[str, Any]:
        async with semaphore:
            return await run_arm(client, model, fixture, arm, run)

    return list(
        await asyncio.gather(*(one(arm, run) for run in range(runs) for arm in arms))
    )


def summary(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Per arm: apply and misapply pass rates per run, their mean and spread,
    and the hygiene counts per run."""
    table: dict[str, Any] = {}
    for result in sorted(results, key=lambda r: (r["arm"], r["run"])):
        row = table.setdefault(
            result["arm"],
            {
                "apply": [],
                "misapply": [],
                "kept": [],
                "stale": [],
                "never": [],
                "doubles": [],
                "lines": [],
            },
        )
        for kind in ("apply", "misapply"):
            scored = [t["passed"] for t in result["tasks"] if t["kind"] == kind]
            row[kind].append(round(sum(scored) / len(scored), 3) if scored else None)
        h = result["hygiene"]
        row["kept"].append(h["kept"])
        row["stale"].append(len(h["stale"]))
        row["never"].append(len(h["never"]))
        row["doubles"].append(h["doubles"])
        row["lines"].append(h["lines"])
    for row in table.values():
        for kind in ("apply", "misapply"):
            values = [v for v in row[kind] if v is not None]
            row[f"{kind}_mean"] = (
                round(sum(values) / len(values), 3) if values else None
            )
            row[f"{kind}_spread"] = (
                round(max(values) - min(values), 3) if values else None
            )
    return table
