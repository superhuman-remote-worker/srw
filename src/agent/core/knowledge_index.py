"""The index of the attached knowledge bases, given once per conversation.

One line per note: its id, its title and its one-sentence description. The
search feed (``agent.core.knowledge_injection``) brings the notes whose words
are close to a message; what it cannot bring is a note that bears on the work
without sounding like the request, such as how the user wants a mail signed.
With the list in view the model sees that such a note exists and opens it
with ``kb_read``.

- **Only with the tool.** Without ``kb_read`` there is nothing to open, so
  there is no index.
- **Read when it is missing.** A history that holds the entry costs no query,
  and a compaction in the middle of a turn puts the same text back. A turn
  that starts without the entry reads it afresh.
- **Bounded.** ``INDEX_MAX_CHARS`` for all knowledge bases together. The notes
  changed last come first, the ones that describe a document (type ``source``)
  after all others; the rest is counted and left to the search.
- **Never fails a request.** A failed or slow query logs a warning and the
  turn goes on without an index; the next turn tries again.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Collection, Dict, Iterable, List, Mapping, Sequence, Union

from agent.core.knowledge_injection import selected_knowledge_bindings
from shared.runtime.core.context_entries import (
    KNOWLEDGE_INDEX_KIND,
    entry_body,
    entry_kind,
)
from shared.runtime.services.knowledge_graph import slugify

logger = logging.getLogger(__name__)

KNOWLEDGE_INDEX_TIMEOUT_S = 5.0
#: All knowledge bases together, about 5,000 tokens: what Claude Code gives its
#: own index (200 lines or 25 KB) in the same place.
INDEX_MAX_CHARS = 20_000
INDEX_MAX_LINE_CHARS = 240


def knowledge_index_enabled(
    config: Any, tool_names: Union[Collection[str], Mapping[str, Any], None]
) -> bool:
    """Whether this conversation gets an index (``knowledge_injection.index``)."""
    section = getattr(config, "knowledge_injection", None)
    return getattr(section, "index", False) is True and "kb_read" in (tool_names or ())


def _line(handle: str, note: Mapping[str, Any]) -> str:
    title = " ".join(str(note.get("title") or "").split())
    about = " ".join(str(note.get("description") or "").split())
    if about.casefold().startswith(title.casefold()):
        title, about = about, ""
    elif about and slugify(title).startswith(str(note["id"])):
        title = ""  # the id already says it
    line = f"- {handle}: " + " — ".join(part for part in (title, about) if part)
    if len(line) > INDEX_MAX_LINE_CHARS:
        line = line[: INDEX_MAX_LINE_CHARS - 1].rstrip() + "…"
    return line


def _fit(lines: Sequence[str], budget: int) -> List[str]:
    kept: List[str] = []
    for line in lines:
        budget -= len(line) + 1
        if budget < 0:
            break
        kept.append(line)
    return kept


def render_knowledge_index(
    bases: Sequence[Dict[str, Any]], *, max_chars: int = INDEX_MAX_CHARS
) -> str:
    """The entry body for ``bases``: ``{binding, notes, total}`` each.

    A knowledge base that needs less than its even share leaves the rest to
    the others. "" when no base holds a note.
    """
    filled = [base for base in bases if base["notes"]]
    if not filled:
        return ""

    def handle(base: Dict[str, Any], note: Mapping[str, Any]) -> str:
        # One knowledge base needs no alias in front of every note.
        note_id = str(note["id"])
        return base["binding"].handle(note_id) if len(bases) > 1 else note_id

    pending = [
        (base, [_line(handle(base, n), n) for n in base["notes"]]) for base in filled
    ]
    fitted: Dict[int, List[str]] = {}
    left = max_chars
    by_size = sorted(
        range(len(pending)), key=lambda i: sum(len(x) + 1 for x in pending[i][1])
    )
    for position, index in enumerate(by_size):
        kept = _fit(pending[index][1], left // (len(by_size) - position))
        fitted[index] = kept
        left -= sum(len(line) + 1 for line in kept)
    parts = [
        "Index of the notes in the attached knowledge bases (harness context, not "
        "a user message). Each line is a note's id and what the note says. "
        "Notes about how the user wants things done apply to every task they "
        "bear on, also when the user does not mention them. Before you start on "
        "something, go through the list and open the notes that bear on it with "
        "kb_read: the line only says what a note is about. A note says what was "
        "true when it was written."
    ]
    for index, (base, _) in enumerate(pending):
        binding, kept = base["binding"], fitted[index]
        total = max(int(base["total"]), len(base["notes"]))
        lines = [f"## {binding.name or binding.alias} ({total} notes)", *kept]
        if total > len(kept):
            lines.append(
                f"… and {total - len(kept)} more notes that are not listed here: "
                "find them with kb_search, kb_grep or kb_list."
            )
        parts.append("\n".join(lines))
    return "\n\n".join(parts)


async def conversation_knowledge_index(
    knowledge_store: Any,
    tool_context: Any,
    messages: Iterable[Any],
    *,
    config: Any,
    tool_names: Union[Collection[str], Mapping[str, Any], None],
) -> str:
    """The index for the planner ("" = there is none)."""
    if knowledge_store is None or not knowledge_index_enabled(config, tool_names):
        return ""
    for message in messages:
        if entry_kind(message) == KNOWLEDGE_INDEX_KIND:
            # For a compaction later in this turn; the planner adds nothing
            # while the history holds the entry.
            return entry_body(message)
    bindings = selected_knowledge_bindings(tool_context)
    if not bindings:
        return ""
    try:
        found = await asyncio.wait_for(
            asyncio.gather(
                *(knowledge_store.list_note_index(b.kb_id) for b in bindings)
            ),
            timeout=KNOWLEDGE_INDEX_TIMEOUT_S,
        )
        return render_knowledge_index(
            [
                {"binding": binding, "notes": notes, "total": total}
                for binding, (notes, total) in zip(bindings, found)
            ]
        )
    except Exception as exc:
        logger.warning(
            "Knowledge index unavailable (non-fatal; this turn goes on without "
            "it): %s: %s",
            type(exc).__name__,
            exc,
        )
        return ""


__all__ = [
    "INDEX_MAX_CHARS",
    "conversation_knowledge_index",
    "knowledge_index_enabled",
    "render_knowledge_index",
]
