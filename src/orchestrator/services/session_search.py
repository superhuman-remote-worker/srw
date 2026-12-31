"""Session search: find a session by its title or by what was said in it.

knowledge-base/knowledge/features/session_search.md §4 and §5. ``POST
/api/sessions/search`` (``routers/session_search.py``) searches the caller's
own sessions, or, for an admin on "All data", everyone else's. The two are
separate requests, so an admin's own results never wait for the wide search.
"""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any, Literal, Protocol

import asyncpg
from fastapi import HTTPException

from shared.search_words import search_words

logger = logging.getLogger(__name__)

Scope = Literal["mine", "others"]

LIMIT_DEFAULT = 10
LIMIT_MAX = 100

#: A search ends after this long and answers 503, and so does the wait for its
#: turn.
STATEMENT_TIMEOUT_MS = 5000

TOO_SLOW = {
    "code": "session_search_too_slow",
    "message": "The search took too long. Add a word to narrow it, or try again.",
}
#: Nobody reads this answer (nginx's number for it).
CLIENT_LEFT = 499
OTHERS_REFUSED = 'Only an admin with "All data" on can search other people\'s sessions.'

# How many searches one orchestrator runs at once; the rest wait their turn.
# The pool has 10 connections, and the wide search has a slot of its own so
# that it never holds up somebody's search of their own sessions.
_SLOTS: dict[str, asyncio.Semaphore] = {
    "mine": asyncio.Semaphore(2),
    "others": asyncio.Semaphore(1),
}


@asynccontextmanager
async def _turn(scope: Scope) -> AsyncIterator[None]:
    """One of the scope's slots, or ``TimeoutError`` when none gets free."""
    slots = _SLOTS[scope]
    async with asyncio.timeout(STATEMENT_TIMEOUT_MS / 1000):
        await slots.acquire()
    try:
        yield
    finally:
        slots.release()


class SessionSearchStore(Protocol):
    async def search_sessions(
        self,
        user_id: str,
        words: Sequence[str],
        *,
        others: bool,
        limit: int,
        timeout_ms: int,
    ) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class SessionSearchDependencies:
    store: SessionSearchStore


_MARKDOWN = (
    (re.compile(r"!?\[([^\]\n]*)\]\([^()\s]*(?:\([^()\s]*\)[^()\s]*)*\)"), r"\1"),
    # A line's own mark: heading, quote, list item, rule, table separator.
    (re.compile(r"^[ \t]*(?:#{1,6}[ \t]+|(?:>[ \t]?)+|[-*+][ \t]+)", re.M), ""),
    (re.compile(r"^[ \t]*[-*_|:][-*_|: \t]{2,}$", re.M), ""),
    (re.compile(r"```[\w+-]*|`|~~|\*\*+"), ""),
    # Single stars around words; `a * b` keeps its star.
    (re.compile(r"(?<!\S)\*(?=\S)|(?<=\S)\*(?!\S)"), ""),
    (re.compile(r"[ \t]*\|[ \t]*"), " "),
)


def readable_passage(
    raw: str, words: Sequence[str], *, before: bool, after: bool
) -> str:
    """One line of plain text for a result row, with ``…`` where it was cut.

    ``raw`` is a piece of a message, so a mark can miss its partner. Marks
    that belong to a searched word (``**kwargs``, a link's address) stay:
    a passage never loses a word it was chosen for.
    """
    flat = " ".join(raw.split())
    text = raw
    for pattern, replacement in _MARKDOWN:
        text = pattern.sub(replacement, text)
    text = " ".join(text.split())
    held = [word for word in words if word.lower() in flat.lower()]
    if any(word.lower() not in text.lower() for word in held):
        text = flat
    if text.endswith("]") and text.count("]") > text.count("["):
        text = text[:-1]  # the end of the hint that names attached files
    text = _trim(text, held, before=before, after=after)
    return f"{'…' if before else ''}{text}{'…' if after else ''}"


def _trim(text: str, held: Sequence[str], *, before: bool, after: bool) -> str:
    """Drop the half words a cut left at either end, unless they are searched."""
    if before:
        head, _, rest = text.partition(" ")
        if rest and not any(w.lower() in f"{head} ".lower() for w in held):
            if all(w.lower() in rest.lower() for w in held):
                text = rest
    if after:
        rest, _, tail = text.rpartition(" ")
        if rest and all(w.lower() in rest.lower() for w in held):
            text = rest
    return text


def _session(row: Mapping[str, Any], words: Sequence[str]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "user_id": str(row["user_id"]) if row["user_id"] else None,
        "title": row["title"],
        "project_id": str(row["project_id"]) if row["project_id"] else None,
        "status": row["status"],
        "shown_at": row["shown_at"],
        "match": None
        if row["message_id"] is None
        else {
            "message_id": str(row["message_id"]),
            "turn_number": row["turn_number"],
            "role": row["role"],
            "passage": readable_passage(
                row["passage"] or "",
                words,
                before=bool(row["cut_before"]),
                after=bool(row["cut_after"]),
            ),
        },
    }


async def search_sessions(
    user: Mapping[str, Any],
    *,
    query: str,
    scope: Scope = "mine",
    limit: int = LIMIT_DEFAULT,
    dependencies: SessionSearchDependencies,
    hung_up: Callable[[], Awaitable[bool]] | None = None,
) -> dict[str, Any]:
    """The answer of ``POST /api/sessions/search``.

    ``user`` is the request's own view of the caller: ``is_admin`` is already
    off for an admin on "Only my data" and for a token without the ``admin``
    scope, so neither reaches other people's sessions.

    ``hung_up`` says that nobody listens any more: the Cockpit drops a request
    when the text changes, and dropped ones must not keep others waiting.
    """
    if scope == "others" and user.get("is_admin") is not True:
        raise HTTPException(status_code=403, detail=OTHERS_REFUSED)
    words = search_words(query)
    if not words:
        raise HTTPException(status_code=422, detail="Type something to search for.")
    try:
        async with _turn(scope):
            if hung_up is not None and await hung_up():
                raise HTTPException(status_code=CLIENT_LEFT, detail="Nobody listens.")
            rows = await dependencies.store.search_sessions(
                str(user["id"]),
                words,
                others=scope == "others",
                limit=limit + 1,
                timeout_ms=STATEMENT_TIMEOUT_MS,
            )
    except (asyncpg.QueryCanceledError, TimeoutError) as error:
        # Never the words: they are what somebody wrote in private.
        logger.warning(
            "a session search (%s) took longer than %s ms", scope, STATEMENT_TIMEOUT_MS
        )
        raise HTTPException(status_code=503, detail=TOO_SLOW) from error
    return {
        "words": [word.lower() for word in words],
        "sessions": [_session(row, words) for row in rows[:limit]],
        "has_more": len(rows) > limit,
    }


__all__ = [
    "LIMIT_DEFAULT",
    "LIMIT_MAX",
    "OTHERS_REFUSED",
    "STATEMENT_TIMEOUT_MS",
    "TOO_SLOW",
    "Scope",
    "SessionSearchDependencies",
    "readable_passage",
    "search_sessions",
]
