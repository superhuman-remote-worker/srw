"""Small changes to a note's text, as an application asks for them.

An application that ticks a line or adds one says just that, and it is applied
to the newest text. Two people who change different lines at the same moment
both win, which saving the whole text cannot do.

Everything not named stays as it is, byte for byte. Pure functions; the write
command (``orchestrator.services.kb_note_commands``) applies them.
Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.6.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Optional, Sequence

from shared.runtime.knowledge.note_changes import (
    relationship_lines,
    split_relationships,
)
from shared.runtime.knowledge.note_header import edit_header, load_header, split_note


class EditError(ValueError):
    """A change that does not fit the text. ``code`` is for the application."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class TextEdit:
    """Replace ``old`` with ``new``. It must stand there once, unless ``all``.

    ``whole_line`` compares complete lines: ``- [ ] Milk`` then does not match
    inside ``- [ ] Milk chocolate``.
    """

    old: str
    new: str
    all: bool = False
    whole_line: bool = False


def _line_end(text: str) -> str:
    """The line end this text uses: Windows' if it uses that everywhere."""
    windows = text.count("\r\n")
    return "\r\n" if windows and windows == text.count("\n") else "\n"


def _shown(text: str) -> str:
    first = text.strip().split("\n", 1)[0]
    return repr(first if len(first) <= 60 else first[:57] + "…")


def _replace(text: str, edit: TextEdit) -> tuple[str, bool]:
    """``(new text, whether it said so already)``."""
    old, new = edit.old, edit.new
    if edit.whole_line:
        old, new = old.rstrip("\n"), new.rstrip("\n")
        found = [
            m.start()
            for m in re.finditer(rf"^{re.escape(old)}$", text, flags=re.MULTILINE)
        ]
    else:
        found = [m.start() for m in re.finditer(re.escape(old), text)]
    if not found:
        if edit.whole_line and re.search(
            rf"^{re.escape(new)}$", text, flags=re.MULTILINE
        ):
            return text, True
        raise EditError("edit_no_match", f"The text has no {_shown(edit.old)}")
    if len(found) > 1 and not edit.all:
        raise EditError(
            "edit_not_unique",
            f"{_shown(edit.old)} stands in the text {len(found)} times. Send more of "
            "the text around it, or all: true",
        )
    for start in reversed(found):
        end = start + len(old)
        if edit.whole_line and not new:  # An empty line instead means: no line.
            end += text[end : end + 1] == "\n"
        text = text[:start] + new + text[end:]
    return text, False


_FENCE = re.compile(r" {0,3}(`{3,}|~{3,})")
_HEADING = re.compile(r" {0,3}(#{1,6})[ \t]+(.*?)[ \t]*(?:#+[ \t]*)?$")


def _headings(lines: Sequence[str]) -> list[tuple[int, str]]:
    """``(line index, heading text)``, without those inside code blocks."""
    found, fence = [], ""
    for index, line in enumerate(lines):
        mark = _FENCE.match(line)
        if mark and not fence:
            fence = mark.group(1)
        elif mark and mark.group(1).startswith(fence):
            fence = ""
        elif not fence and (heading := _HEADING.match(line)):
            found.append((index, heading.group(2)))
    return found


def _add(text: str, added: str, *, section: Optional[str], at_end: bool) -> str:
    """Put ``added`` on lines of its own; nothing else is added.

    Into a section: below its heading, or behind its last line before the next
    heading. Without one: below the note's first heading when the text begins
    with it, or at the end, before the links SRW keeps there.
    """
    generated: list[str] = []
    if section is None and at_end:
        text, links = split_relationships(text)
        if links:
            generated = ["", *relationship_lines(links)]
    lines = text.split("\n")
    headings = _headings(lines)
    first = next((i for i, line in enumerate(lines) if line.strip()), 0)
    if section is None:
        start = first + 1 if headings and headings[0][0] == first else 0
        end = len(lines)
    else:
        wanted = section.lstrip("#").strip().casefold()
        named = [i for i, name in headings if name.strip().casefold() == wanted]
        if not named:
            raise EditError("section_not_found", f"There is no heading {section!r}")
        if len(named) > 1:
            raise EditError(
                "section_not_unique", f"{len(named)} headings are named {section!r}"
            )
        start = named[0] + 1
        end = next((i for i, _ in headings if i >= start), len(lines))
    if at_end:
        while end > start and not lines[end - 1].strip():
            end -= 1
        place = end
        # The first line of a section keeps its distance from the heading.
        if place == start and start and lines[start - 1].strip():
            added = "\n" + added
    else:
        place = start
        if start and place < len(lines) and not lines[place].strip():
            place += 1
        elif start:
            added = "\n" + added
    lines[place:place] = added.split("\n")
    if generated:
        while lines and not lines[-1].strip():
            lines.pop()
        lines += generated
    changed = "\n".join(lines)
    return changed if changed.endswith("\n") else changed + "\n"


def edit_text(
    body: str,
    *,
    edits: Sequence[TextEdit] = (),
    prepend: Optional[str] = None,
    append: Optional[str] = None,
    section: Optional[str] = None,
) -> tuple[str, bool]:
    """The text after all of it, and whether every edit was there already.

    Edits come first, one after the other, then ``prepend`` and ``append``.
    """
    ending = _line_end(body)

    def plain(text: str) -> str:
        return text.replace("\r\n", "\n")

    text = plain(body) if ending == "\r\n" else body
    applied = False
    for edit in edits:
        text, already = _replace(
            text, TextEdit(plain(edit.old), plain(edit.new), edit.all, edit.whole_line)
        )
        applied = applied or not already
    for added, at_end in ((prepend, False), (append, True)):
        if added is not None:
            text = _add(text, plain(added).rstrip("\n"), section=section, at_end=at_end)
            applied = True
    if ending == "\r\n":
        text = text.replace("\n", "\r\n")
    return text, not applied


_FIRST_H1 = re.compile(r"^#[ \t]+(.+?)[ \t\r]*$", re.MULTILINE)


def set_title(text: str, title: str, *, body: str | None = None) -> str:
    """Rename the original title without replacing a heading supplied by the caller."""
    parts = split_note(text)
    header = text[: len(text) - len(parts.body)]
    if "title" not in load_header(parts.header):
        original = _FIRST_H1.search(parts.body)
        heading = original if body is None else _FIRST_H1.match(body)
        if original and heading and heading.group(1) == original.group(1):
            content = parts.body if body is None else body
            return (
                header + content[: heading.start(1)] + title + content[heading.end(1) :]
            )
    if body is None:
        return edit_header(text, set={"title": title})
    if body and header and not header.endswith("\n"):
        header += parts.line_end
    return edit_header(header, set={"title": title}) + body


def new_note(body: str, fields: dict[str, Any]) -> str:
    """The file of a new note: a header with ``fields``, then ``body`` as sent."""
    header = edit_header("", set={k: v for k, v in fields.items() if v is not None})
    return header + body


__all__ = ["EditError", "TextEdit", "edit_text", "new_note", "set_title"]
