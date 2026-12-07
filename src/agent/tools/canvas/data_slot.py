"""Fill a page's data slot for ``set_canvas`` (canvas_native_visuals, part 1).

A template is a self-contained HTML page under ``skills/`` with exactly one
data slot, ``<script type="application/json" data-srw-data>``. ``set_canvas``
copies it to a path under ``output/charts/``, writes the agent's ``data`` into
the slot as escaped JSON, stamps the page, and presents it. The page's own
script draws from the slot, so no placeholder anywhere else in the HTML needs
its own escaping rule.

The stamp, ``<meta name="srw-canvas-page" content="template=…; sha256=…">``,
records the template and a hash of the page's text with the hash value left
empty. A refill goes ahead only while the hash still matches, so a page that
anyone changed since ``set_canvas`` wrote it (a save on the Canvas, an
``edit_file``) is refused rather than overwritten. The stamp needs no state in
the agent and survives restarts; a read never counts.

These limits are what keep the fill ``bookkeeping`` in every permission mode
(D6): it writes only its own pages, in one folder, from a skill's template.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from pathlib import PurePosixPath
from typing import Any, Iterable

CHART_PAGE_DIR = "output/charts"
TEMPLATE_DIR = "skills"
# Mirrors the orchestrator's default ``MAX_TEXT_BYTES`` (2 MiB), which the
# agent cannot import. An operator who lowers ``CANVAS_MAX_TEXT_BYTES`` gets
# the orchestrator's refusal after the write.
MAX_PAGE_BYTES = 2 * 1024 * 1024
STAMP_NAME = "srw-canvas-page"
SLOT_ATTRIBUTE = "data-srw-data"
# A template's schema may name arrays that must be equally long, which JSON
# Schema itself cannot say: ``[["x"], ["series", "*", "values"]]``.
EQUAL_LENGTHS_KEYWORD = "x-srw-equal-lengths"
MAX_REPORTED_ERRORS = 8
# How deep and how often wrap_single_values looks: deeper than any template.
_MAX_WRAP_DEPTH = 8
_MAX_WRAP_PASSES = 4

_TEMPLATE_PATH_CHARS = re.compile(r"[A-Za-z0-9._/-]+")
_STAMP_RE = re.compile(
    r'<meta name="srw-canvas-page" content="template=(?P<template>[A-Za-z0-9._/-]+);'
    r' sha256=(?P<digest>[0-9a-f]{64})">'
)
_ANY_STAMP_RE = re.compile(r'<meta\s[^>]*name="srw-canvas-page"[^>]*>', re.IGNORECASE)
_SLOT_OPEN_RE = re.compile(r"<script\b[^>]*\bdata-srw-data\b[^>]*>", re.IGNORECASE)
_SCRIPT_CLOSE_RE = re.compile(r"</script", re.IGNORECASE)
_CHARSET_RE = re.compile(r"<meta\s+charset\s*=[^>]*>", re.IGNORECASE)
_HEAD_OPEN_RE = re.compile(r"<head\b[^>]*>", re.IGNORECASE)
_HTML_OPEN_RE = re.compile(r"<html\b[^>]*>", re.IGNORECASE)


class PageFillRefused(ValueError):
    """A fill that was refused before anything was written; the message is
    what the model reads."""


@dataclass(frozen=True)
class PageStamp:
    template: str
    digest: str


def _canonical(path: str, what: str) -> str:
    if (
        not isinstance(path, str)
        or not path
        or path.startswith("/")
        or "\\" in path
        or any(ord(char) < 32 or ord(char) == 127 for char in path)
    ):
        raise PageFillRefused(f"{what} '{path}' is not a workspace-relative path.")
    pure = PurePosixPath(path)
    if any(part in {"", ".", ".."} for part in path.split("/")) or str(pure) != path:
        raise PageFillRefused(
            f"{what} '{path}' must be a plain relative path, without '.', '..' "
            "or doubled slashes."
        )
    return path


def check_page_path(path: str) -> str:
    """The page a fill may write: an ``.html`` file under ``output/charts/``."""
    _canonical(path, "path")
    parts = PurePosixPath(path).parts
    if (
        len(parts) < 3
        or "/".join(parts[:2]) != CHART_PAGE_DIR
        or PurePosixPath(path).suffix.lower() != ".html"
    ):
        raise PageFillRefused(
            "set_canvas writes chart pages only under output/charts/, as an .html "
            f"file (for example output/charts/sales-by-month.html); '{path}' is "
            "not one. Nothing was written."
        )
    return path


def check_template_path(template: str) -> str:
    """A template a fill may copy: an ``.html`` file under ``skills/``.

    A filled page is shown with ``html-interactive``, so it must never run
    scripts the agent did not take from a skill (a cloud folder, a download).
    """
    _canonical(template, "template")
    parts = PurePosixPath(template).parts
    if (
        len(parts) < 3
        or parts[0] != TEMPLATE_DIR
        or PurePosixPath(template).suffix.lower() != ".html"
        or not _TEMPLATE_PATH_CHARS.fullmatch(template)
    ):
        raise PageFillRefused(
            "template must be a page template from a skill, under skills/ (for "
            f"example skills/charts/templates/chart.html); '{template}' is not one."
        )
    return template


def schema_path_for(template: str) -> str:
    """``skills/x/templates/chart.html`` → ``skills/x/templates/chart.schema.json``."""
    pure = PurePosixPath(template)
    return str(pure.with_name(f"{pure.stem}.schema.json"))


class _SlotCounter(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.slots: list[str | None] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "script":
            return
        names = dict(attrs)
        if SLOT_ATTRIBUTE in names:
            self.slots.append((names.get("type") or "").strip().lower())


def _slot_body_span(html: str) -> tuple[int, int]:
    """Where the one slot's content starts and ends, or a refusal."""
    counter = _SlotCounter()
    counter.feed(html)
    counter.close()
    opens = list(_SLOT_OPEN_RE.finditer(html))
    if not counter.slots or not opens:
        raise PageFillRefused(
            "This page has no data slot "
            '(<script type="application/json" data-srw-data>), so data cannot be '
            "filled in. Nothing was written."
        )
    if len(counter.slots) != 1 or len(opens) != 1:
        raise PageFillRefused(
            "This page has more than one data slot; a fillable page has exactly "
            "one. Nothing was written."
        )
    if counter.slots[0] != "application/json":
        raise PageFillRefused(
            'The data slot must be <script type="application/json" data-srw-data>. '
            "Nothing was written."
        )
    start = opens[0].end()
    close = _SCRIPT_CLOSE_RE.search(html, start)
    if close is None:
        raise PageFillRefused("The data slot is not closed. Nothing was written.")
    return start, close.start()


def encode_slot_data(data: Any) -> str:
    """JSON for inside ``<script>``: ``<``, ``>`` and ``&`` as ``\\u003c``,
    ``\\u003e`` and ``\\u0026`` (the WHATWG rule Django's ``json_script``
    applies), so no value can close the element or open a comment."""
    try:
        text = json.dumps(
            data, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        )
    except ValueError as exc:
        raise PageFillRefused(
            "data must be plain JSON (no NaN or Infinity; use null for a missing "
            "value). Nothing was written."
        ) from exc
    return text.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")


def fill_slot(html: str, data: Any) -> str:
    start, end = _slot_body_span(html)
    return html[:start] + encode_slot_data(data) + html[end:]


def _stamp_tag(template: str, digest: str) -> str:
    return f'<meta name="{STAMP_NAME}" content="template={template}; sha256={digest}">'


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def read_stamp(html: str) -> PageStamp | None:
    """The page's stamp, or None when it has none (or more than one)."""
    matches = list(_STAMP_RE.finditer(html))
    if len(matches) != 1 or len(_ANY_STAMP_RE.findall(html)) != 1:
        return None
    return PageStamp(matches[0].group("template"), matches[0].group("digest"))


def stamp_is_intact(html: str) -> bool:
    """Whether the page is still exactly what ``set_canvas`` wrote."""
    matches = list(_STAMP_RE.finditer(html))
    if len(matches) != 1 or len(_ANY_STAMP_RE.findall(html)) != 1:
        return False
    match = matches[0]
    unhashed = (
        html[: match.start()]
        + _stamp_tag(match.group("template"), "")
        + html[match.end() :]
    )
    return _digest(unhashed) == match.group("digest")


def stamp_page(html: str, template: str) -> str:
    """Drop any old stamp, add a fresh one in the head (after the charset
    declaration when there is one), then hash."""
    text = _ANY_STAMP_RE.sub("", html)
    slot_start = _SLOT_OPEN_RE.search(text)
    limit = slot_start.start() if slot_start else len(text)
    anchor = (
        _CHARSET_RE.search(text, 0, limit)
        or _HEAD_OPEN_RE.search(text, 0, limit)
        or _HTML_OPEN_RE.search(text, 0, limit)
    )
    at = anchor.end() if anchor else 0
    unhashed = text[:at] + _stamp_tag(template, "") + text[at:]
    return text[:at] + _stamp_tag(template, _digest(unhashed)) + text[at:]


def _format_path(path: Iterable[Any]) -> str:
    out = "data"
    for part in path:
        out += f"[{part}]" if isinstance(part, int) else f".{part}"
    return out


def _select(value: Any, pointer: list[Any]) -> list[tuple[list[Any], Any]]:
    """Values at a path whose ``*`` steps fan out over a list."""
    found: list[tuple[list[Any], Any]] = [([], value)]
    for step in pointer:
        nxt: list[tuple[list[Any], Any]] = []
        for path, current in found:
            if step == "*" and isinstance(current, list):
                nxt.extend((path + [i], item) for i, item in enumerate(current))
            elif isinstance(current, dict) and step in current:
                nxt.append((path + [step], current[step]))
        found = nxt
    return found


def _replace_at(value: Any, path: list[Any], new: Any) -> Any:
    if not path:
        return new
    head, rest = path[0], path[1:]
    value[head] = _replace_at(value[head], rest, new)
    return value


def _wrap_in(validator: Any, value: Any, depth: int) -> Any:
    if depth > _MAX_WRAP_DEPTH:
        return value
    for _ in range(_MAX_WRAP_PASSES):
        fixes: list[tuple[list[Any], Any]] = []
        for error in validator.iter_errors(value):
            if error.validator != "type" or not error.absolute_path:
                continue
            expected = error.validator_value
            if "array" not in (expected if isinstance(expected, list) else [expected]):
                continue
            items = error.schema.get("items")
            if (
                error.instance is None
                or isinstance(error.instance, list)
                or not isinstance(items, dict)
            ):
                continue
            item_validator = validator.evolve(schema=items)
            item = _wrap_in(item_validator, copy.deepcopy(error.instance), depth + 1)
            if item_validator.is_valid(item):
                fixes.append((list(error.absolute_path), [item]))
        if not fixes:
            break
        # Deepest first: a list that wraps a fixed value replaces it whole.
        for path, wrapped in sorted(fixes, key=lambda fix: -len(fix[0])):
            value = _replace_at(value, path, wrapped)
    return value


def wrap_single_values(data: Any, schema: dict[str, Any]) -> Any:
    """``data`` with one value put in a list wherever the schema asks for a
    list of such values, so ``highlight_x: "Jun 26"`` fills the page as
    ``["Jun 26"]`` instead of being refused (seen on camera, demo take 4).

    Works from the schema, for every template. A value that would not be a
    valid item (an object where strings are listed), and ``null``, stay as
    they are for :func:`validate_data` to report. ``data`` is not changed.
    """
    from jsonschema import Draft202012Validator

    return _wrap_in(Draft202012Validator(schema), copy.deepcopy(data), 0)


def validate_data(data: Any, schema: dict[str, Any]) -> list[str]:
    """Errors in ``data`` against the template's schema, each with its JSON
    path, at most ``MAX_REPORTED_ERRORS``; empty when it is valid."""
    from jsonschema import Draft202012Validator

    validator = Draft202012Validator(schema)
    errors = sorted(validator.iter_errors(data), key=lambda e: list(e.absolute_path))
    messages = [
        f"{_format_path(error.absolute_path)}: {error.message}"
        for error in errors[:MAX_REPORTED_ERRORS]
    ]
    if messages:
        return messages
    groups = schema.get(EQUAL_LENGTHS_KEYWORD) or []
    lengths: list[tuple[str, int]] = []
    for pointer in groups:
        for path, value in _select(data, list(pointer)):
            if isinstance(value, list):
                lengths.append((_format_path(path), len(value)))
    if lengths and len({length for _, length in lengths}) > 1:
        first_path, first_length = lengths[0]
        for path, length in lengths[1:]:
            if length != first_length:
                messages.append(
                    f"{path} has {length} items, {first_path} has {first_length}; "
                    "they must be equally long."
                )
    return messages[:MAX_REPORTED_ERRORS]


def check_schema(schema: Any, schema_path: str) -> dict[str, Any]:
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import SchemaError

    if not isinstance(schema, dict):
        raise PageFillRefused(f"The template's schema {schema_path} is not an object.")
    try:
        Draft202012Validator.check_schema(schema)
    except SchemaError as exc:
        raise PageFillRefused(
            f"The template's schema {schema_path} is invalid: {exc.message}"
        ) from exc
    return schema


__all__ = [
    "CHART_PAGE_DIR",
    "EQUAL_LENGTHS_KEYWORD",
    "MAX_PAGE_BYTES",
    "PageFillRefused",
    "PageStamp",
    "check_page_path",
    "check_schema",
    "check_template_path",
    "encode_slot_data",
    "fill_slot",
    "read_stamp",
    "schema_path_for",
    "stamp_is_intact",
    "stamp_page",
    "validate_data",
    "wrap_single_values",
]
