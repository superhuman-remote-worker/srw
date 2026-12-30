"""The session search's one statement: sessions by title and by what was said.

knowledge-base/knowledge/features/session_search.md §5.2. It needs no index:
it walks the sessions in scope through ``idx_thread_messages_thread_seq`` and
tests a message's role before it reads the text, so tool output (most of the
bytes) is never unpacked. Two things look removable and are not:

* ``OFFSET 0`` keeps the planner from pulling the text test down beside the
  role test, where it would run first.
* ``jit = off``: with it on, one search took 1.5 s instead of 0.07 s.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import AbstractAsyncContextManager
from typing import Any
from uuid import UUID

from shared.thread_conversation import INCLUDED_CORRECTION_SQL

#: Hidden text around the names of attached files, as the Cockpit writes it
#: (``cockpit/src/app/core/services/upload-stage.ts``). The names are found,
#: the text around them is not.
ATTACHMENT_HINT = "[Attached files in uploads/: "
RECORDING_HINT = (
    "[Transcribed from a voice recording; the original audio is in uploads/: "
)

#: What counts as said. A correction is what the user typed while the agent
#: worked; ``INCLUDED_CORRECTION_SQL`` keeps those the agent really read.
SAID_ROLES = ("human", "user", "ai", "correction")

#: A passage starts this many characters before the first word it shows, so
#: that the word stands within the first two lines on a phone.
PASSAGE_LEAD = 40
PASSAGE_CHARS = 300

_MINE = "t.user_id = $1::uuid"
_OTHERS = "t.user_id IS DISTINCT FROM $1::uuid"

_ROLES = ", ".join(f"'{role}'" for role in SAID_ROLES)


def _without_hints(column: str) -> str:
    return (
        f"replace(replace({column}, '{ATTACHMENT_HINT}', ''), '{RECORDING_HINT}', '')"
    )


def _statement(whose: str) -> str:
    """$1 the caller, $2 the words as typed, $3 the most rows to return."""
    return f"""
WITH q AS MATERIALIZED (
  SELECT array_agg(DISTINCT lower(w)) AS words FROM unnest($2::text[]) AS w
), mine AS MATERIALIZED (               -- the sessions, and which words the title lacks
  SELECT t.id, t.user_id, t.title, t.project_id, t.status, t.created_at,
         ARRAY(SELECT w FROM unnest(q.words) AS w
               WHERE strpos(lower(coalesce(t.title, '')), w) = 0) AS missing
  FROM q CROSS JOIN threads AS t
  WHERE t.kind = 'session' AND {whose}
    AND t.runtime_retirement_permanent IS NOT TRUE
), hit AS MATERIALIZED (                -- every message that holds at least one of the words
  SELECT s.id AS thread_id, said.id, said.seq, said.created_at, found.words
  FROM mine AS s CROSS JOIN q
  CROSS JOIN LATERAL (
    SELECT message.id, message.seq, message.created_at,
           lower({_without_hints("message.content")}) AS body
    FROM thread_messages AS message
    WHERE message.thread_id = s.id
      AND message.rewound_at IS NULL
      AND message.role IN ({_ROLES})
      AND btrim(message.content) <> ''
      AND {INCLUDED_CORRECTION_SQL}
    OFFSET 0                            -- keep: the role is tested before the text is read
  ) AS said
  CROSS JOIN LATERAL (
    SELECT array_agg(w) AS words FROM unnest(q.words) AS w WHERE strpos(said.body, w) > 0
  ) AS found
  WHERE found.words IS NOT NULL
), covered AS (
  SELECT hit.thread_id, array_agg(DISTINCT w) AS words
  FROM hit CROSS JOIN LATERAL unnest(hit.words) AS w GROUP BY hit.thread_id
), best AS (                            -- the message to show: most of the words, then the newest
  SELECT DISTINCT ON (thread_id) thread_id, id AS message_id, created_at, cardinality(words) AS n
  FROM hit ORDER BY thread_id, cardinality(words) DESC, seq DESC
), page AS MATERIALIZED (
  SELECT s.id, s.user_id, s.title, s.project_id, s.status, b.message_id,
         CASE WHEN cardinality(s.missing) = 0 THEN 0
              WHEN b.n = cardinality(q.words) THEN 1 ELSE 2 END AS tier,
         coalesce(b.created_at, newest.created_at, s.created_at) AS shown_at
  FROM mine AS s CROSS JOIN q
  LEFT JOIN best AS b ON b.thread_id = s.id
  LEFT JOIN covered AS c ON c.thread_id = s.id
  LEFT JOIN LATERAL (                   -- only the title matched: the session's newest message
    SELECT message.created_at FROM thread_messages AS message
    WHERE b.thread_id IS NULL AND message.thread_id = s.id
      AND message.rewound_at IS NULL
      AND message.role IN ({_ROLES})
      AND btrim(message.content) <> ''
    ORDER BY message.seq DESC LIMIT 1
  ) AS newest ON TRUE
  WHERE s.missing <@ coalesce(c.words, '{{}}')
  ORDER BY tier, shown_at DESC, s.id
  LIMIT $3
)
SELECT page.id, page.user_id, page.title, page.project_id, page.status, page.shown_at,
       m.id AS message_id, m.role, m.turn_number,
       passage.text AS passage, passage.cut_before, passage.cut_after
FROM page CROSS JOIN q
LEFT JOIN thread_messages AS m ON m.id = page.message_id
LEFT JOIN LATERAL (
  SELECT substr(clean.body, clean.first, {PASSAGE_CHARS}) AS text,
         clean.first > 1 AS cut_before,
         clean.first + {PASSAGE_CHARS} <= length(clean.body) AS cut_after
  FROM (
    SELECT whole.body, greatest(1, (
             SELECT min(strpos(lower(whole.body), w)) FROM unnest(q.words) AS w
             WHERE strpos(lower(whole.body), w) > 0) - {PASSAGE_LEAD}) AS first
    FROM (SELECT {_without_hints("m.content")} AS body OFFSET 0) AS whole
  ) AS clean
) AS passage ON m.id IS NOT NULL
ORDER BY page.tier, page.shown_at DESC, page.id
"""


_SEARCH_MINE = _statement(_MINE)
_SEARCH_OTHERS = _statement(_OTHERS)


class SessionSearchRepository:
    """Read-only; the facade owns the pool."""

    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire

    async def search_sessions(
        self,
        user_id: str,
        words: Sequence[str],
        *,
        others: bool,
        limit: int,
        timeout_ms: int,
    ) -> list[dict[str, Any]]:
        """The sessions whose title and messages together hold every word.

        ``others`` searches everyone's sessions but the caller's, those
        without an owner included; the caller of this method decides who may.
        First the sessions with all words in the title, then those with all
        of them in one message, then the rest; the newest message first
        within each. Each row names the message to show and a raw passage
        around its first word; ``message_id`` is null when only the title
        matched. Raises ``asyncpg.QueryCanceledError`` after ``timeout_ms``.
        """
        async with self.acquire() as conn:
            async with conn.transaction(readonly=True):
                await conn.execute(
                    "SET LOCAL jit = off; "
                    f"SET LOCAL statement_timeout = {int(timeout_ms)}"
                )
                rows = await conn.fetch(
                    _SEARCH_OTHERS if others else _SEARCH_MINE,
                    UUID(str(user_id)),
                    list(words),
                    int(limit),
                )
        return [dict(row) for row in rows]


__all__ = [
    "ATTACHMENT_HINT",
    "RECORDING_HINT",
    "SAID_ROLES",
    "SessionSearchRepository",
]
