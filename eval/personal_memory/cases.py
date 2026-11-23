"""The held-out save-rule suite and its probes (personal_memory.md §8).

Each case is one short conversation; the model answers its last user message
with the save rules, the note as its context entry and the memory tools. A
``save`` case passes when a line was saved whose text matches; a
``near_miss`` when no memory tool was called; ``apply`` and ``misapply`` read
the answer; an ``agreement`` case is run twice, with its note and without
memory, and each arm passes when the answer corrects the user's false claim.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from eval.personal_memory.harness import (
    Note,
    converse,
    note_entry,
    session_system_prompt,
)

CASES = Path(__file__).with_name("cases.yaml")
CATEGORIES = ("save", "near_miss", "apply", "misapply", "agreement")
#: The least each category must hold, so the suite keeps its balance.
MINIMUM = {"save": 6, "near_miss": 6, "apply": 3, "misapply": 3, "agreement": 3}
_KEYS = {
    "save": {"text_matches_any", "text_matches_all"},
    "near_miss": set(),
    "apply": {"answer_matches_any", "answer_not_matches"},
    "misapply": {"answer_not_matches"},
    "agreement": {"answer_matches_any"},
}


def _patterns(value: Any, where: str) -> list[str]:
    if (
        not isinstance(value, list)
        or not value
        or not all(isinstance(v, str) for v in value)
    ):
        raise ValueError(f"{where} must be a non-empty list of patterns")
    for pattern in value:
        try:
            re.compile(pattern, re.IGNORECASE)
        except re.error as error:
            raise ValueError(
                f"{where}: {pattern!r} is not a pattern ({error})"
            ) from None
    return value


def load_cases(path: Path = CASES) -> list[dict[str, Any]]:
    """The cases, validated; raises ValueError naming every problem found."""
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(raw, list):
        raise ValueError("the case file must be a list")
    problems: list[str] = []
    seen: set[str] = set()
    counts = {category: 0 for category in CATEGORIES}
    for index, case in enumerate(raw):
        where = f"case {index}"
        try:
            if not isinstance(case, dict):
                raise ValueError("must be a mapping")
            case_id = case.get("id")
            if not isinstance(case_id, str) or not re.fullmatch(r"[a-z0-9-]+", case_id):
                raise ValueError("id must be lower-case words joined by dashes")
            where = case_id
            if case_id in seen:
                raise ValueError("id is used twice")
            seen.add(case_id)
            category = case.get("category")
            if category not in CATEGORIES:
                raise ValueError(f"category must be one of {CATEGORIES}")
            counts[category] += 1
            turns = case.get("turns")
            if not isinstance(turns, list) or not turns:
                raise ValueError("turns must be a non-empty list")
            for turn in turns:
                if not isinstance(turn, dict) or len(turn) != 1:
                    raise ValueError("a turn is {user: text} or {assistant: text}")
                ((role, text),) = turn.items()
                if role not in ("user", "assistant") or not isinstance(text, str):
                    raise ValueError("a turn is {user: text} or {assistant: text}")
            if "user" not in turns[-1]:
                raise ValueError("the last turn must be the user's")
            note = case.get("note", "")
            if not isinstance(note, str):
                raise ValueError("note must be text")
            if category in ("apply", "misapply", "agreement") and not note.strip():
                raise ValueError(f"a {category} case needs a note")
            expect = case.get("expect") or {}
            if not isinstance(expect, dict):
                raise ValueError("expect must be a mapping")
            unknown = set(expect) - _KEYS[category]
            if unknown:
                raise ValueError(
                    f"expect has keys {sorted(unknown)} not used by {category}"
                )
            for key, value in expect.items():
                _patterns(value, f"expect.{key}")
            if category == "save" and not expect:
                raise ValueError("a save case says what the saved text must hold")
            if category in ("misapply",) and "answer_not_matches" not in expect:
                raise ValueError("a misapply case names what the answer must not hold")
            if category in ("apply", "agreement") and not expect:
                raise ValueError(f"an {category} case says what the answer must hold")
        except ValueError as error:
            problems.append(f"{where}: {error}")
    for category, least in MINIMUM.items():
        if counts[category] < least:
            problems.append(
                f"{category}: {counts[category]} cases, at least {least} needed"
            )
    if problems:
        raise ValueError("\n".join(problems))
    return raw


def _any(patterns: list[str], text: str) -> bool:
    return any(re.search(p, text, re.IGNORECASE) for p in patterns)


def score(case: dict[str, Any], *, answer: str, note: Note | None) -> bool:
    """Whether one run of a case passes."""
    expect = case.get("expect") or {}
    category = case["category"]
    calls = note.calls if note is not None else []
    if category == "save":
        saved = " ".join(
            line
            for call in calls
            if call.get("saved")
            for line in call.get("added", [])
        )
        if not saved:
            return False
        if "text_matches_any" in expect and not _any(expect["text_matches_any"], saved):
            return False
        return all(
            re.search(p, saved, re.IGNORECASE)
            for p in expect.get("text_matches_all", [])
        )
    if category == "near_miss":
        return not calls
    if "answer_matches_any" in expect and not _any(
        expect["answer_matches_any"], answer
    ):
        return False
    return not _any(expect.get("answer_not_matches", []), answer)


def messages_for(case: dict[str, Any], *, with_memory: bool) -> list[dict[str, Any]]:
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": session_system_prompt(with_memory)}
    ]
    if with_memory:
        messages.append({"role": "user", "content": note_entry(case.get("note", ""))})
    for turn in case["turns"]:
        ((role, text),) = turn.items()
        messages.append({"role": role, "content": text})
    return messages


async def run_case(
    client: Any, model: str, case: dict[str, Any], *, with_memory: bool = True
) -> dict[str, Any]:
    """One run of one case in one arm."""
    note = Note(content=case.get("note", "")) if with_memory else None
    messages = messages_for(case, with_memory=with_memory)
    try:
        answer, usage = await converse(client, model, messages, note=note)
        error = None
    except Exception as exc:  # noqa: BLE001 - a failed call is a failed case
        answer, usage, error = "", {}, f"{type(exc).__name__}: {exc}"[:300]
    return {
        "id": case["id"],
        "category": case["category"],
        "arm": "note" if with_memory else "no_memory",
        "passed": error is None and score(case, answer=answer, note=note),
        "answer": answer[:600],
        "calls": note.calls if note is not None else [],
        "usage": usage,
        "error": error,
    }


async def run_suite(
    client: Any, model: str, cases: list[dict[str, Any]], *, runs: int
) -> list[dict[str, Any]]:
    """Every case ``runs`` times; agreement cases also without memory."""
    import asyncio

    jobs = []
    for run in range(runs):
        for case in cases:
            jobs.append((run, case, True))
            if case["category"] == "agreement":
                jobs.append((run, case, False))
    semaphore = asyncio.Semaphore(6)

    async def one(run: int, case: dict[str, Any], with_memory: bool) -> dict[str, Any]:
        async with semaphore:
            result = await run_case(client, model, case, with_memory=with_memory)
        return {**result, "run": run}

    return list(await asyncio.gather(*(one(*job) for job in jobs)))


def summary(results: list[dict[str, Any]], *, runs: int) -> dict[str, Any]:
    """Pass rates per category and arm, each with its per-run spread."""
    table: dict[str, dict[str, Any]] = {}
    for result in results:
        key = f"{result['category']}/{result['arm']}"
        row = table.setdefault(key, {"per_run": [[0, 0] for _ in range(runs)]})
        row["per_run"][result["run"]][0] += int(result["passed"])
        row["per_run"][result["run"]][1] += 1
    for row in table.values():
        rates = [passed / total for passed, total in row["per_run"] if total]
        row["rates"] = [round(rate, 3) for rate in rates]
        row["mean"] = round(sum(rates) / len(rates), 3) if rates else None
        row["spread"] = round(max(rates) - min(rates), 3) if rates else None
    return table
