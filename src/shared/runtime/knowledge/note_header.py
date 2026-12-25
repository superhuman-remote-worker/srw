"""The header (YAML front matter) of a note: read it, and change single fields.

A note's file is the truth, byte for byte. A program that changes one field
must leave every other byte alone: fields it does not know, comments, quotes,
the order, ``18:30``. That is also what the Open Knowledge Format asks of a
producer (v0.3 §4: it "MUST keep the keys that it does not know" and "SHOULD
NOT re-serialize values that it did not change").

So there is one reader and one editor, and nothing here writes a whole header
anew. The editor lets the YAML parser say where a field starts and ends and
replaces only that range. It checks its own result and refuses
(:class:`HeaderError`) rather than writing something else than it was asked to.

Values are read by the rules of YAML 1.2, which the format demands: ``18:30``,
``no`` and ``2027-06-12`` are text. PyYAML alone reads YAML 1.1, where they are
the number 1110, ``False`` and a date object.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.3, §6.3.
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, replace
from datetime import date, datetime
from typing import Any, Iterable, Mapping, Optional

import yaml

#: A header whose values take more room than this is indexed without its free
#: fields. Nested anchors can turn 230 bytes into half a megabyte.
MAX_HEADER_CHARS = 64 * 1024
_MAX_DEPTH = 50

_BOM = "\ufeff"
_OPENING_RE = re.compile(r"\ufeff?---[ \t]*\r?\n")
_CLOSING_RE = re.compile(r"^---[ \t]*(?:\r?\n|\Z)", re.MULTILINE)
_LINE_END_RE = re.compile(r"\r?\n")
#: A day or a point in time as ISO text. Written without quotes: that is what
#: Obsidian and people write, and other tools read it as a date.
_ISO_TIME_RE = re.compile(
    r"\d{4}-\d\d-\d\d(?:[T ]\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)?)?"
)


class HeaderError(ValueError):
    """The header cannot be read, or not be changed without touching more."""


# =============================================================================
# Reading
# =============================================================================


@dataclass(frozen=True)
class NoteParts:
    """A note's text in four pieces that add up to exactly that text.

    A note without a header has only a ``body``.
    """

    opening: str
    header: str
    closing: str
    body: str

    @property
    def has_header(self) -> bool:
        return bool(self.opening)

    @property
    def line_end(self) -> str:
        found = _LINE_END_RE.search(self.opening or self.body)
        return found.group() if found else "\n"

    def join(self) -> str:
        return self.opening + self.header + self.closing + self.body


def split_note(text: str) -> NoteParts:
    """Take a note apart, without looking into its header."""
    opening = _OPENING_RE.match(text)
    if opening:
        closing = _CLOSING_RE.search(text, opening.end())
        if closing:
            return NoteParts(
                opening.group(),
                text[opening.end() : closing.start()],
                closing.group(),
                text[closing.end() :],
            )
    return NoteParts("", "", "", text)


def body_line(text: str) -> int:
    """The line of the file on which its text begins, counted from 1."""
    return text.count("\n", 0, len(text) - len(split_note(text).body)) + 1


class _Loader(yaml.SafeLoader):
    """YAML 1.2 core values on PyYAML's parser."""


_Loader.yaml_implicit_resolvers = {
    first: [
        (tag, pattern) for tag, pattern in resolvers if tag.endswith((":merge", ":str"))
    ]
    for first, resolvers in yaml.SafeLoader.yaml_implicit_resolvers.items()
}
for _tag, _pattern, _first in (
    ("null", r"~|null|Null|NULL|", ["~", "n", "N", ""]),
    ("bool", r"true|True|TRUE|false|False|FALSE", list("tTfF")),
    ("int", r"[-+]?[0-9]+|0o[0-7]+|0x[0-9a-fA-F]+", list("-+0123456789")),
    (
        "float",
        r"[-+]?(?:\.[0-9]+|[0-9]+(?:\.[0-9]*)?)(?:[eE][-+]?[0-9]+)?"
        r"|[-+]?\.(?:inf|Inf|INF)|\.(?:nan|NaN|NAN)",
        list("-+0123456789."),
    ),
):
    _Loader.add_implicit_resolver(
        f"tag:yaml.org,2002:{_tag}", re.compile(rf"(?:{_pattern})\Z"), _first
    )


def _construct_int(loader: _Loader, node: yaml.ScalarNode) -> Any:
    text = str(loader.construct_scalar(node))
    base = {"0o": 8, "0x": 16}.get(text[:2])
    try:
        return int(text[2:], base) if base else int(text)
    except ValueError:  # an explicit !!int on a word, or more than 4,300 digits
        return text


def _construct_text(loader: _Loader, node: yaml.ScalarNode) -> str:
    return storable_text(str(loader.construct_scalar(node)))


_Loader.add_constructor("tag:yaml.org,2002:int", _construct_int)
_Loader.add_constructor("tag:yaml.org,2002:str", _construct_text)


def storable_text(text: str) -> str:
    r"""``text`` without what PostgreSQL cannot hold: NUL and half characters,
    which a quoted value can spell as ``"\0"`` or ``"\ud800"``."""
    if "\x00" in text:
        text = text.replace("\x00", "\ufffd")
    if any("\ud800" <= char <= "\udfff" for char in text):
        text = text.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
    return text


def load_header(header: str) -> dict[Any, Any]:
    """The fields of a header; raises :class:`HeaderError` when it is none."""
    try:
        fields = yaml.load(header, Loader=_Loader)  # noqa: S506 — a SafeLoader
    except (yaml.YAMLError, ValueError, TypeError, OverflowError) as error:
        raise HeaderError(f"invalid frontmatter YAML: {error}") from error
    except RecursionError:
        raise HeaderError("invalid frontmatter YAML: nested too deeply") from None
    if fields is None and not _has_content(header):
        return {}
    if not isinstance(fields, dict):
        raise HeaderError("frontmatter must be a mapping")
    return fields


def _has_content(header: str) -> bool:
    return any(
        line.strip() and not line.lstrip().startswith("#")
        for line in header.splitlines()
    )


def parse_note(text: str) -> tuple[Optional[dict[Any, Any]], str]:
    """``(fields, body)``; ``(None, text)`` for a note without a header."""
    parts = split_note(text)
    if not parts.has_header:
        return None, text
    return load_header(parts.header), parts.body


def header_json(fields: Optional[Mapping[Any, Any]]) -> Optional[dict[str, Any]]:
    """A header as JSON values, for the index and the API.

    Every key becomes text; a day or a point in time ISO text; what JSON has no
    number for (infinity) its YAML word. None when the header is larger than
    :data:`MAX_HEADER_CHARS`.
    """
    room = MAX_HEADER_CHARS

    def convert(value: Any, depth: int) -> Any:
        nonlocal room
        room -= len(value) if isinstance(value, str) else 4
        if room < 0 or depth > _MAX_DEPTH:
            raise OverflowError
        if value is None or isinstance(value, (bool, int, str)):
            return value
        if isinstance(value, float):
            return value if math.isfinite(value) else _token(value)
        if isinstance(value, (datetime, date)):
            return value.isoformat()
        if isinstance(value, Mapping):
            return {
                convert(_key_text(key), depth + 1): convert(item, depth + 1)
                for key, item in value.items()
            }
        if isinstance(value, (list, tuple, set)):
            return [convert(item, depth + 1) for item in value]
        return convert(storable_text(str(value)), depth)

    try:
        return convert(dict(fields or {}), 0)
    except OverflowError:
        return None


def _key_text(key: Any) -> str:
    return key if isinstance(key, str) else _token(key)


# =============================================================================
# Writing one value
# =============================================================================


class _Dumper(yaml.SafeDumper):
    """Values as one line that YAML 1.1 and 1.2 readers read alike."""

    def ignore_aliases(self, data: Any) -> bool:
        return True


def _is_iso_time(value: str) -> bool:
    if not _ISO_TIME_RE.fullmatch(value):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:  # 2027-02-31
        return False
    return True


def _represent_text(dumper: _Dumper, value: str) -> yaml.ScalarNode:
    if _is_iso_time(value):
        return dumper.represent_scalar("tag:yaml.org,2002:timestamp", value)
    style = None
    if len(value.splitlines()) > 1 or value.endswith(("\n", "\r")):
        style = '"'
    elif any(
        pattern.match(value)
        for _tag, pattern in _Loader.yaml_implicit_resolvers.get(value[:1], ())
    ):
        style = "'"  # PyYAML's writer only knows what YAML 1.1 takes for a number
    return dumper.represent_scalar("tag:yaml.org,2002:str", value, style=style)


_Dumper.add_representer(str, _represent_text)


def _token(value: Any) -> str:
    """One value as YAML on a single line."""
    if isinstance(value, (datetime, date)):
        value = value.isoformat()
    try:
        text = yaml.dump(
            value,
            Dumper=_Dumper,
            allow_unicode=True,
            width=float("inf"),
            default_flow_style=True,
            sort_keys=False,
        )
    except (yaml.YAMLError, RecursionError) as error:
        raise HeaderError(f"a value cannot be written: {error}") from error
    # PyYAML ends a bare word with the document's end mark.
    return re.sub(r"\n(?:\.\.\.\n)?\Z", "", text)


# =============================================================================
# Changing fields
# =============================================================================


@dataclass(frozen=True)
class _Field:
    """Where one top-level field stands in the header, as character positions."""

    name: str
    key_start: int
    key_end: int
    column: int
    value: yaml.Node

    @property
    def start(self) -> int:
        return self.value.start_mark.index

    @property
    def end(self) -> int:
        return self.value.end_mark.index


def _fields(header: str) -> list[_Field]:
    """The header's top-level fields in their order.

    Refuses what cannot be changed one field at a time: a field named twice
    (which of them counts depends on the reader) and a header in braces.
    """
    try:
        root = yaml.compose(header, Loader=_Loader)
    except (yaml.YAMLError, ValueError) as error:
        raise HeaderError(f"invalid frontmatter YAML: {error}") from error
    except RecursionError:
        raise HeaderError("invalid frontmatter YAML: nested too deeply") from None
    if root is None:
        return []
    if not isinstance(root, yaml.MappingNode):
        raise HeaderError("frontmatter must be a mapping")
    if root.flow_style:
        raise HeaderError("a header written in braces cannot be changed field by field")
    found: dict[str, _Field] = {}
    for key, value in root.value:
        if not isinstance(key, yaml.ScalarNode):
            continue
        if key.value in found:
            raise HeaderError(f"the header names {key.value!r} more than once")
        found[key.value] = _Field(
            key.value,
            key.start_mark.index,
            key.end_mark.index,
            key.start_mark.column,
            value,
        )
    return list(found.values())


def _written_end(header: str, start: int, end: int) -> int:
    """Where a value really ends: the parser counts the blank lines and the
    comments below a list or a longer text to it."""
    lines = header[start:end].splitlines(keepends=True)
    while len(lines) > 1 and (
        not lines[-1].strip() or lines[-1].lstrip().startswith("#")
    ):
        lines.pop()
    return start + sum(map(len, lines))


def _line_end(header: str, position: int) -> int:
    """The position behind the line that holds ``position``."""
    found = header.find("\n", position)
    return len(header) if found < 0 else found + 1


def _refuse_shared_value(header: str, field: _Field, start: int, end: int) -> None:
    """A value other fields repeat (``&name`` / ``*name``) belongs to them too."""
    if field.start < field.key_end:
        raise HeaderError(f"{field.name!r} repeats another field's value (*…)")
    named: set[str] = set()
    for token in yaml.scan(header, Loader=_Loader):
        position = token.start_mark.index
        if isinstance(token, yaml.AnchorToken) and start <= position < end:
            named.add(token.value)
        if isinstance(token, yaml.AliasToken) and token.value in named:
            if not start <= position < end:
                raise HeaderError(f"other fields repeat the value of {field.name!r}")


def _set_field(header: str, name: str, value: Any, line_end: str) -> str:
    fields = _fields(header)
    field = next((f for f in fields if f.name == name), None)
    token = _token(value)
    if field is None:
        if header and not header.endswith("\n"):
            header += line_end
        indent = " " * (fields[0].column if fields else 0)
        return f"{header}{indent}{_token(name)}: {token}{line_end}"

    start, end = field.start, field.end
    _refuse_shared_value(header, field, start, max(start, end))
    colon = header.index(":", field.key_end) + 1
    if end <= start:  # "name:" without a value
        return f"{header[:colon]} {token}{header[colon:]}"
    if "\n" not in header[colon:start]:
        end = _written_end(header, start, end)
        kept = line_end if header[start:end].endswith("\n") else ""
        return header[:start] + token + kept + header[end:]
    # The value starts below its name. A comment behind the name stays.
    first_line = header[colon : _line_end(header, colon)]
    comment = first_line.rstrip() if first_line.lstrip().startswith("#") else ""
    end = _written_end(header, start, end)
    if not header[start:end].endswith("\n"):
        end = _line_end(header, end)
    return f"{header[:colon]} {token}{comment}{line_end}{header[end:]}"


def _drop_field(header: str, name: str) -> str:
    field = next((f for f in _fields(header) if f.name == name), None)
    if field is None:
        return header
    start = field.key_start - field.column
    end = _written_end(header, field.key_start, max(field.end, field.key_end))
    if field.start >= field.key_end:
        _refuse_shared_value(header, field, start, end)
    if not header[start:end].endswith("\n"):
        end = _line_end(header, end)
    return header[:start] + header[end:]


def as_list(value: Any) -> list[Any]:
    """A field that holds a list, or a single value that stands for one."""
    if value is None:
        return []
    return list(value) if isinstance(value, (list, tuple)) else [value]


def _edit_items(header: str, name: str, keep: list[bool], added: list[Any]) -> str:
    """Drop and append items of a list, each on its own, in the list's style."""
    field = next((f for f in _fields(header) if f.name == name), None)
    if field is None or not isinstance(field.value, yaml.SequenceNode):
        raise HeaderError("not one by one")
    node = field.value
    _refuse_shared_value(header, field, field.start, field.end)
    items = node.value
    if len(items) != len(keep) or not any(keep):
        raise HeaderError("not one by one")
    if any(item.start_mark.index < field.start for item in items):
        raise HeaderError("not one by one")
    spans = [(item.start_mark.index, item.end_mark.index) for item in items]
    if node.flow_style:
        pieces = [header[s:e] for (s, e), kept in zip(spans, keep) if kept]
        if all(keep):
            last = spans[-1][1]
            more = "".join(f", {_token(item)}" for item in added)
            return header[:last] + more + header[last:]
        pieces += [_token(item) for item in added]
        return header[: spans[0][0]] + ", ".join(pieces) + header[spans[-1][1] :]
    lines = []
    for start, end in spans:
        line_start = header.rfind("\n", 0, start) + 1
        mark = header[line_start:start]
        if not re.fullmatch(r"[ ]*-[ ]+", mark) or "\n" in header[start:end]:
            raise HeaderError("not one by one")
        lines.append((line_start, _line_end(header, end), mark))
    out, position = "", 0
    for (start, end, mark), kept in zip(lines, keep):
        out += header[position:start] + (header[start:end] if kept else "")
        position = end
        last_mark, last_end = mark, len(out)
    line_end = "\r\n" if out.endswith("\r\n") else "\n"
    new = "".join(f"{last_mark}{_token(item)}{line_end}" for item in added)
    return out[:last_end] + new + out[last_end:] + header[position:]


def edit_header(
    text: str,
    *,
    set: Optional[Mapping[str, Any]] = None,
    remove: Iterable[str] = (),
    tags_add: Iterable[str] = (),
    tags_remove: Iterable[str] = (),
) -> str:
    """The note with these fields changed and every other byte as it was.

    ``set`` gives fields a value and ``remove`` takes them out; a field that
    already has that value stays as it is written. ``tags_add`` and
    ``tags_remove`` change single tags and compare them without regard to upper
    and lower case; the others stay as their author wrote them. A note without
    a header gets one when there is something to put into it.

    Raises :class:`HeaderError` when the header cannot be read, names a field
    twice, or cannot be changed this way. Nothing is ever written anew instead.
    """
    parts = split_note(text)
    before = load_header(parts.header)
    known = {_key_text(key): value for key, value in before.items()}
    header, line_end = parts.header, parts.line_end
    wanted: dict[str, Any] = {}

    for name, value in (set or {}).items():
        if name not in known or _plain(known[name]) != _plain(value):
            wanted[name] = value
            header = _set_field(header, name, value, line_end)
    gone = [name for name in remove if name in known]
    for name in gone:
        header = _drop_field(header, name)

    tags = as_list(wanted["tags"] if "tags" in wanted else known.get("tags"))
    folded = [str(tag).strip().lower() for tag in tags]
    unwanted = {str(tag).strip().lower() for tag in tags_remove}
    keep = [tag not in unwanted for tag in folded]
    added: list[str] = []
    for tag in tags_add:
        tag = str(tag).strip().lower()
        if tag and tag not in unwanted and tag not in folded and tag not in added:
            added.append(tag)
    if added or not all(keep):
        result = [tag for tag, kept in zip(tags, keep) if kept] + added
        wanted["tags"] = result
        try:
            changed = _edit_items(header, "tags", keep, added)
            if _plain(load_header(changed).get("tags")) != _plain(result):
                raise HeaderError("not one by one")
            header = changed
        except HeaderError:
            header = _set_field(header, "tags", result, line_end)

    if not wanted and not gone:
        return text
    if not parts.has_header and _OPENING_RE.match(text):
        # A second header on top would bury what stands in the broken one.
        raise HeaderError("the header has no closing '---' line")
    _check(header, parts.header, wanted, gone)
    if parts.has_header:
        return replace(parts, header=header).join()
    mark, body = (_BOM, text[1:]) if text.startswith(_BOM) else ("", text)
    return f"{mark}---{line_end}{header}---{line_end}{body}"


def _plain(value: Any) -> Any:
    """A value for comparing: what a reader of the file would get."""
    converted = header_json({"value": value})
    if converted is None:
        raise HeaderError("the header is too large to be changed")
    return converted["value"]


def _check(after: str, before: str, wanted: Mapping[str, Any], gone: list[str]) -> None:
    """The new header says what was asked for, and the rest is untouched."""
    fields = {f.name: f for f in _fields(after)}
    values = {_key_text(key): value for key, value in load_header(after).items()}
    for name, value in wanted.items():
        if name not in values or _plain(values[name]) != _plain(value):
            raise HeaderError(f"{name!r} cannot be written into this header")
    if any(name in values for name in gone):
        raise HeaderError(f"{', '.join(gone)} cannot be taken out of this header")
    old = {f.name: f for f in _fields(before)}
    if fields.keys() - wanted.keys() != old.keys() - wanted.keys() - {*gone}:
        raise HeaderError("the change would touch other fields")
    for name in fields.keys() - wanted.keys():
        if _source(after, fields[name]) != _source(before, old[name]):
            raise HeaderError("the change would touch other fields")


def _source(header: str, field: _Field) -> str:
    """How a field stands in the file, without what follows it."""
    end = _line_end(header, max(field.end, field.key_end) - 1)
    if field.start < field.key_end:  # repeats another field's value
        end = _line_end(header, field.key_end)
    return header[field.key_start : _written_end(header, field.key_start, end)]


__all__ = [
    "MAX_HEADER_CHARS",
    "HeaderError",
    "NoteParts",
    "as_list",
    "edit_header",
    "header_json",
    "load_header",
    "parse_note",
    "split_note",
    "storable_text",
]
