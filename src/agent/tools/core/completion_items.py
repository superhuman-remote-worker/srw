"""The ``checks`` and ``evidence`` arguments of ``job_complete``.

Both are lists of small objects, typed here instead of ``Dict[str, str]`` so
their fields are in the schema every provider sends to its model. A free-form
object has no ``properties``, and a strict schema closes it to ``{}``. This
code never asks for strict mode, but the OpenAI Responses API (the Codex lane)
applies it by itself where it can when a request does not say otherwise. It
then requires every field, so the optional ones take null: a model with nothing
to say must not have to make something up.

The types tell the model what to write; they never refuse what it wrote. A
completion must not be lost over a malformed check, so a ``BeforeValidator``
brings whatever arrived into shape before pydantic sees it: a string becomes a
one-item list, an unknown or missing status becomes ``not_checked`` (the one
value that claims nothing), an entry that says nothing is dropped, and long
text is cut. Whether a file exists is the orchestrator's question.
"""

from __future__ import annotations

import json
from typing import Annotated, Any, Dict, List, Literal, Optional

from pydantic import BeforeValidator, Field
from typing_extensions import NotRequired, TypedDict

from shared.content_redaction import sanitize_text

MAX_CHECKS = 30
MAX_CHECK_FILES = 10
MAX_EVIDENCE = 40
TITLE_CHARS = 200
DETAIL_CHARS = 1000
PATH_CHARS = 512


class CheckItem(TypedDict):
    title: Annotated[str, Field(description="What was checked, in a few words")]
    status: Literal["passed", "failed", "not_checked"]
    detail: NotRequired[
        Annotated[
            Optional[str], Field(description="The result, or why it was not checked")
        ]
    ]
    evidence: NotRequired[
        Annotated[
            Optional[List[str]],
            Field(description="Workspace paths of files showing it"),
        ]
    ]


class EvidenceItem(TypedDict):
    source: Annotated[str, Field(description="Workspace path of the file")]
    label: NotRequired[
        Annotated[Optional[str], Field(description="What it shows, in a few words")]
    ]
    kind: NotRequired[
        Annotated[
            Optional[str], Field(description="Optional, e.g. screenshot or test_report")
        ]
    ]
    media_type: NotRequired[
        Annotated[Optional[str], Field(description="Optional MIME type")]
    ]


def _entries(value: Any) -> List[Any]:
    """The items of ``value``, whether or not the model wrapped them in a list."""
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            parsed = None
        value = parsed if isinstance(parsed, (list, dict)) else [value]
    if isinstance(value, dict):
        return [value]
    return list(value) if isinstance(value, (list, tuple)) else []


def _text(value: Any, limit: int) -> str:
    if value is None or isinstance(value, (dict, list, tuple)):
        return ""
    text = str(value).strip()
    # The server redacts what it shows, but cannot see a secret cut in half here.
    return text if len(text) <= limit else sanitize_text(text, limit=limit)


def _path(value: Any) -> str:
    """A workspace path, or "" for one that is none. Never cut: half a path
    names another file."""
    if isinstance(value, dict):
        value = value.get("source") or value.get("path")
    if not isinstance(value, str):
        return ""
    path = value.strip()
    return path if len(path) <= PATH_CHARS else ""


def _status(value: Any) -> str:
    """A failure written another way ("failure", ``False``) stays a failure;
    a word that says neither claims nothing."""
    word = str(value).strip().lower()
    if word.startswith("pass") or word in ("ok", "true"):
        return "passed"
    if word.startswith("fail") or word == "false":
        return "failed"
    return "not_checked"


def normalize_checks(value: Any) -> List[Dict[str, Any]]:
    """``checks`` as the model wrote it, brought into :class:`CheckItem` shape."""
    checks: List[Dict[str, Any]] = []
    for entry in _entries(value):
        if not isinstance(entry, dict):
            entry = {"title": entry}
        title = _text(entry.get("title"), DETAIL_CHARS)
        detail = _text(entry.get("detail"), DETAIL_CHARS)
        if not (title or detail):
            continue
        if not title or len(title) > TITLE_CHARS:
            # A title that is a paragraph keeps its text as the detail.
            detail = detail or title
        check: Dict[str, Any] = {
            "title": _text(title or detail, TITLE_CHARS),
            "status": _status(entry.get("status")),
        }
        if detail:
            check["detail"] = detail
        files = [p for p in map(_path, _entries(entry.get("evidence"))) if p]
        if files:
            check["evidence"] = files[:MAX_CHECK_FILES]
        checks.append(check)
    if len(checks) > MAX_CHECKS:
        # The failed ones stay; what is kept keeps its order.
        failed_first = sorted(
            range(len(checks)), key=lambda i: checks[i]["status"] != "failed"
        )
        checks = [checks[i] for i in sorted(failed_first[:MAX_CHECKS])]
    return checks


def normalize_evidence(value: Any) -> List[Dict[str, str]]:
    """``evidence`` as the model wrote it, brought into :class:`EvidenceItem` shape.

    An entry with a label but no usable path is kept with an empty ``source``:
    the orchestrator records it as claimed but unavailable, where dropping it
    here would hide the gap.
    """
    items: List[Dict[str, str]] = []
    for entry in _entries(value):
        if not isinstance(entry, dict):
            entry = {"source": entry}
        item = {"source": _path(entry)}
        for key, limit in (("label", TITLE_CHARS), ("kind", 50), ("media_type", 100)):
            text = _text(entry.get(key), limit)
            if text:
                item[key] = text
        if item["source"] or "label" in item:
            items.append(item)
    return items[:MAX_EVIDENCE]


def checks_line(checks: List[Dict[str, Any]]) -> str:
    """``Checks: 3 passed, 1 not checked``: what was recorded, for the model."""
    counts = [
        f"{count} {label}"
        for status, label in (
            ("passed", "passed"),
            ("failed", "failed"),
            ("not_checked", "not checked"),
        )
        if (count := sum(check["status"] == status for check in checks))
    ]
    return "Checks: " + ", ".join(counts)


Checks = Annotated[Optional[List[CheckItem]], BeforeValidator(normalize_checks)]
Evidence = Annotated[Optional[List[EvidenceItem]], BeforeValidator(normalize_evidence)]
