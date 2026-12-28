"""Apply one change to the text a note has now.

A writer says what it wants changed, not what the whole file should look like:
new text, text at the end, links, single header fields, single tags. The change
is applied to the newest file, so whatever the writer did not know about stays:
fields, comments, a tag somebody added a second ago.

Only replacing the text can overwrite what somebody else wrote. Who does that
names the version they read; the caller of this module checks it.

Pure functions. The agent's tools build a change, the orchestrator applies it.
Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.6, §6.2.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from typing import Any, Mapping, Optional, Sequence
from urllib.parse import quote, unquote

from shared.backlog_tags import READY_TAG, normalize_tags
from shared.runtime.knowledge.note_header import (
    as_list,
    edit_header,
    load_header,
    split_note,
)

# =============================================================================
# Fields
# =============================================================================

#: Fields that mean something to SRW. They have parameters of their own, which
#: check the value and the right to set it, so ``properties`` refuses them:
#: ``{"tags": ["ready"]}`` would otherwise release a ticket for work.
RESERVED_FIELDS = frozenset(
    {
        "id",
        "title",
        "type",
        "description",
        "tags",
        "status",
        "superseded_by",
        "aliases",
        "related",
        "created",
        "modified",
        "updated",
        "ready_at",
        "job",
        "branch",
    }
)


#: Fields a reader gets a place of their own for.
_SHOWN_FIELDS = RESERVED_FIELDS - {"updated", "ready_at", "job", "branch"}


def free_fields(
    header: Optional[Mapping[str, Any]], *, note_type: str, status: str
) -> dict[str, Any]:
    """What a header says beyond the fields with a meaning.

    A type or status SRW has no use for is among them: such a note is read as
    ``active``, and the word its author wrote would be seen nowhere else.
    """
    shown = {
        name: value
        for name, value in (header or {}).items()
        if name not in _SHOWN_FIELDS
    }
    for name, used in (("type", note_type), ("status", status)):
        written = (header or {}).get(name)
        if written is not None and str(written).strip().lower() != used:
            shown[name] = written
    return shown


def reserved_fields_in(properties: Optional[Mapping[str, Any]]) -> list[str]:
    """The names ``properties`` may not set, in order."""
    return sorted(
        name
        for name in (properties or {})
        if str(name).strip().lower() in RESERVED_FIELDS
    )


# =============================================================================
# Text
# =============================================================================


def derive_description(content: str) -> str:
    """One-sentence description from a note body (OKF progressive disclosure).

    Skips heading lines; takes the first sentence of the first prose line,
    capped at 200 characters.
    """
    for line in (content or "").splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        match = re.match(r"(.+?[.!?])(\s|$)", line)
        desc = match.group(1) if match else line
        return desc[:200].strip()
    return ""


# What SRW writes around the authored text, recognised on the way back.
_RELATIONSHIPS_HEADING = "## Relationships"
_REL_LINE_RE = re.compile(r"\*\*([^*\n]+):\*\* (.+)")
_REL_LINKS_RE = re.compile(
    r"\[[^\]\n]*\]\([^)\n]+?\.md\)(?:, \[[^\]\n]*\]\([^)\n]+?\.md\))*"
)
_REL_TARGET_RE = re.compile(r"\[([^\]\n]*)\]\(([^)\n]+?)\.md\)")


def _relationship_line(line: str) -> Optional[list[dict[str, str]]]:
    """The links on one ``**TYPE:** [t](t.md), ...`` line, or None if it is not one."""
    match = _REL_LINE_RE.fullmatch(line.strip())
    if not match or not _REL_LINKS_RE.fullmatch(match.group(2)):
        return None
    rel_type = match.group(1).strip()
    links = []
    for label, destination in _REL_TARGET_RE.findall(match.group(2)):
        target = unquote(destination)
        link = {"type": rel_type, "target": target}
        if label != target:
            link["label"] = label
        links.append(link)
    return links


def split_relationships(content: str) -> tuple[str, list[dict[str, str]]]:
    """Separate the generated ``## Relationships`` block(s) from a note body.

    Re-rendering a body that still carried its block appended a second one,
    with ``append`` text landing between the two. Only a block in exactly the
    generated shape is taken: the heading, then one or more link lines, ending
    at a blank line, another heading or the end of the note. A section an
    author wrote under that heading in their own words stays where it is.

    Returns the body without the block(s), and their links in order. A body
    without one comes back unchanged.
    """
    lines = (content or "").split("\n")
    kept: list[str] = []
    links: list[dict[str, str]] = []
    i = 0
    while i < len(lines):
        if lines[i].strip() == _RELATIONSHIPS_HEADING:
            j = i + 1
            found: list[dict[str, str]] = []
            while j < len(lines):
                parsed = _relationship_line(lines[j])
                if parsed is None:
                    break
                found.extend(parsed)
                j += 1
            ends_cleanly = (
                j == len(lines)
                or not lines[j].strip()
                or lines[j].lstrip().startswith("#")
            )
            if found and ends_cleanly:
                links.extend(found)
                # Close the gap the block leaves to a single blank line.
                while kept and not kept[-1].strip():
                    kept.pop()
                while j < len(lines) and not lines[j].strip():
                    j += 1
                if kept and j < len(lines):
                    kept.append("")
                i = j
                continue
        kept.append(lines[i])
        i += 1
    if not links:
        return content or "", []
    return "\n".join(kept), links


def merge_relationships(
    *groups: Optional[Sequence[Mapping[str, Any]]],
) -> list[dict[str, Any]]:
    """Concatenate relationship lists, dropping repeats of the same (type, target)."""
    merged: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for group in groups:
        for rel in group or []:
            if not isinstance(rel, Mapping) or not rel.get("target"):
                continue
            key = (str(rel.get("type") or "REFERENCES"), str(rel["target"]))
            if key in seen:
                continue
            seen.add(key)
            merged.append(dict(rel))
    return merged


def relationship_lines(relationships: Sequence[Mapping[str, Any]]) -> list[str]:
    """The generated block: standard markdown links, grouped by type."""
    if not relationships:
        return []
    by_type: dict[str, list[str]] = {}
    for rel in relationships:
        target = rel.get("target", "?")
        label = rel.get("label", target)
        by_type.setdefault(rel.get("type") or "REFERENCES", []).append(
            f"[{label}]({quote(target)}.md)"
        )
    return [_RELATIONSHIPS_HEADING] + [
        f"**{rel_type}:** {', '.join(links)}" for rel_type, links in by_type.items()
    ]


# =============================================================================
# The change
# =============================================================================


@dataclass(frozen=True)
class NoteChange:
    """What one write asks for. Everything not named stays as it is."""

    #: Replaces the text. The note's own first heading and its links stay when
    #: the new text brings none.
    content: Optional[str] = None
    #: Goes to the end of the text, before the generated links.
    append: Optional[str] = None
    #: Links to add: ``[{"type": …, "target": …}]``.
    links: tuple[Mapping[str, Any], ...] = ()
    #: Header fields to set; None takes one out.
    fields: Mapping[str, Any] = field(default_factory=dict)
    tags_add: tuple[str, ...] = ()
    tags_remove: tuple[str, ...] = ()
    #: ``ready`` is granted anew although the tag is there already.
    release_again: bool = False

    @property
    def touches_text(self) -> bool:
        """Doing it twice is not the same as doing it once."""
        return bool(self.content is not None or self.append is not None or self.links)

    def to_json(self) -> dict[str, Any]:
        asked = {
            "content": self.content,
            "append": self.append,
            "links": [dict(link) for link in self.links],
            "fields": dict(self.fields),
            "add_tags": list(self.tags_add),
            "remove_tags": list(self.tags_remove),
            "release_again": self.release_again,
        }
        return {name: value for name, value in asked.items() if value not in (None, [])}

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> "NoteChange":
        """Also reads the ledger's older rows, which name a ``status``."""
        fields = dict(data.get("fields") or {})
        if data.get("status") is not None:
            fields["status"] = data["status"]
        return cls(
            content=data.get("content"),
            append=data.get("append"),
            links=tuple(data.get("links") or ()),
            fields=fields,
            tags_add=tuple(map(str, data.get("add_tags") or ())),
            tags_remove=tuple(map(str, data.get("remove_tags") or ())),
            release_again=bool(data.get("release_again")),
        )


def changed_body(body: str, change: NoteChange) -> str:
    """The text below the header after the change."""
    if not change.touches_text:
        return body
    windows = "\r\n" in body and "\n" not in body.replace("\r\n", "")
    plain = body.replace("\r\n", "\n") if windows else body

    stored, stored_links = split_relationships(plain)
    if change.content is not None:
        composed = change.content
        heading = stored.strip().split("\n", 1)[0]
        if heading.startswith("# ") and not composed.lstrip().startswith("# "):
            composed = f"{heading}\n\n{composed}"
        composed = stored[: len(stored) - len(stored.lstrip("\n"))] + composed
    elif change.append is not None:
        composed = f"{stored.rstrip()}\n\n{change.append}"
    else:
        composed = stored
    text, inline_links = split_relationships(composed)
    links = merge_relationships(stored_links, inline_links, change.links)
    if links:
        text = "\n".join([text.rstrip(), "", *relationship_lines(links)])
    text = text.rstrip("\n") + "\n"
    return text.replace("\r\n", "\n").replace("\n", "\r\n") if windows else text


_DAY_RE = re.compile(r"\d{4}-\d\d-\d\d")


def apply_note_change(
    text: str,
    change: NoteChange,
    *,
    base: Optional[str] = None,
    now: Optional[datetime] = None,
) -> str:
    """The file after the change; the same text when nothing would differ.

    Three fields follow by themselves: ``ready_at`` comes and goes with the
    tag ``ready``; a description that is the text's first sentence follows a
    new text; and ``modified`` or ``updated`` gets the time of this change when
    the file has such a line, in the form it has there. None of them is ever
    added to a file that had none, except ``ready_at``.

    ``base`` is the file with changes the caller has made to its text already;
    they count as part of this one.

    Raises :class:`shared.runtime.knowledge.note_header.HeaderError` when the
    header cannot be read or not be changed field by field.
    """
    now = now or datetime.now(timezone.utc)
    parts = split_note(text)
    fields = load_header(parts.header)
    changed = base
    if changed is None:
        changed = replace(parts, body=changed_body(parts.body, change)).join()

    set_fields = {name: v for name, v in change.fields.items() if v is not None}
    remove = [name for name, value in change.fields.items() if value is None]
    description = fields.get("description")
    if (
        change.content is not None
        and "description" not in change.fields
        and description
        and str(description).strip() == derive_description(parts.body)
    ):
        derived = derive_description(change.content)
        if derived:
            set_fields["description"] = derived

    if change.tags_add or change.tags_remove or "tags" in change.fields:
        before = normalize_tags(map(str, as_list(fields.get("tags"))))
        dropped = normalize_tags(change.tags_remove)
        after = {
            *normalize_tags(map(str, as_list(change.fields.get("tags", before)))),
            *normalize_tags(change.tags_add),
        }.difference(dropped)
        if READY_TAG not in after:
            remove.append("ready_at")
        elif READY_TAG not in before or change.release_again:
            set_fields["ready_at"] = now.isoformat()

    edits: dict[str, Any] = {
        "set": set_fields,
        "remove": remove,
        "tags_add": change.tags_add,
        "tags_remove": change.tags_remove,
    }
    changed = edit_header(changed, **edits)
    if changed == text:
        return text
    stamped = next((n for n in ("modified", "updated") if fields.get(n)), None)
    if stamped and stamped not in change.fields:
        day_only = _DAY_RE.fullmatch(str(fields[stamped]).strip())
        stamp = now.date().isoformat() if day_only else now.isoformat()
        changed = edit_header(changed, set={stamped: stamp})
    return changed


__all__ = [
    "RESERVED_FIELDS",
    "NoteChange",
    "apply_note_change",
    "changed_body",
    "derive_description",
    "free_fields",
    "merge_relationships",
    "relationship_lines",
    "reserved_fields_in",
    "split_relationships",
]
