"""The link walk behind ``kb_related`` and the note view's linked notes.

A breadth-first walk over ``knowledge_links``, driven from Python: one
statement per hop, which returns the frontier's links to active notes in both
directions, and one check statement that counts the links of the notes found
last. Python keeps the distances, the scores and the cut.

The rules:

- A neighbour counts only when its ``knowledge_index`` row is active and a file
  backs it (``path IS NOT NULL``). Dead links drop out at the join; a link in
  both directions counts once; a self-link not at all. The start note may have
  any status.
- A note with more than ``HUB_LINKS`` distinct neighbours is a hub. A hub at
  distance 1 is listed like any direct link. A hub further away is not listed,
  and the walk never passes through a hub other than the start note; every hub
  met and not walked through is returned in ``hubs``.
- The order is distance, then score (highest first), then title without
  regard to case, then note id. A direct link scores 1; a note further away
  gets ``score(w) / links(w)`` from each connecting note ``w`` one link closer
  (resource allocation at distance 2). Scores are exact fractions.
- When the notes found so far fill ``limit``, the next hop is not walked: with
  closer notes first it could not change what is shown.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from fractions import Fraction
from typing import Any, Dict, List, Optional, Tuple

HUB_LINKS = 50
MAX_HOPS = 3

# $1 the knowledge base, $2 the frontier, $3 HUB_LINKS, $4 the start note.
_HOP_SQL = """
WITH x AS (
  SELECT x.src, x.dst, bool_or(x.fwd) AS fwd, bool_or(NOT x.fwd) AS back,
         min(ki.title) AS title, min(ki.note_type) AS note_type,
         min(ki.derived_type) AS derived_type
  FROM (
    SELECT source_id AS src, target_id AS dst, true AS fwd FROM knowledge_links
     WHERE kb_id = $1 AND source_id = ANY($2::text[])
    UNION ALL
    SELECT target_id, source_id, false FROM knowledge_links
     WHERE kb_id = $1 AND target_id = ANY($2::text[])
  ) x
  JOIN knowledge_index ki ON ki.kb_id = $1 AND ki.note_id = x.dst
   AND ki.status = 'active' AND ki.path IS NOT NULL
  WHERE x.dst <> x.src
  GROUP BY x.src, x.dst
), d AS (SELECT src, count(*) AS deg FROM x GROUP BY src)
SELECT x.src, x.dst, d.deg, x.fwd, x.back, x.title, x.note_type,
       x.derived_type
  FROM x JOIN d USING (src) WHERE d.deg <= $3 OR x.src = $4
UNION ALL
SELECT d.src, NULL, d.deg, NULL, NULL, NULL, NULL, NULL FROM d WHERE d.deg > $3 AND d.src <> $4
"""

# $1 the knowledge base, $2 the notes found last, $3 HUB_LINKS.
_HUB_CHECK_SQL = """
SELECT x.src, count(*) AS deg FROM (
  SELECT DISTINCT x.src, x.dst FROM (
    SELECT source_id AS src, target_id AS dst FROM knowledge_links
     WHERE kb_id = $1 AND source_id = ANY($2::text[])
    UNION ALL
    SELECT target_id, source_id FROM knowledge_links
     WHERE kb_id = $1 AND target_id = ANY($2::text[])
  ) x
  JOIN knowledge_index ki ON ki.kb_id = $1 AND ki.note_id = x.dst
   AND ki.status = 'active' AND ki.path IS NOT NULL
  WHERE x.dst <> x.src
) x GROUP BY x.src HAVING count(*) > $3
"""


@dataclass(frozen=True)
class RelatedNote:
    id: str
    title: str
    type: str  # knowledge_index.note_type: what the note's file says
    distance: int  # 1..3
    direction: Optional[str] = None  # "outgoing" | "incoming" | "both"; distance 1 only
    via: Tuple[str, ...] = ()  # at most 2 connecting note ids, largest share first
    via_more: int = 0  # further connecting notes, not named
    # What the tag or folder of a file without a type names; for display only.
    derived_type: Optional[str] = None


@dataclass(frozen=True)
class RelatedHub:
    id: str
    links: int


@dataclass(frozen=True)
class RelatedNotes:
    notes: Tuple[RelatedNote, ...]  # ordered, at most `limit`
    hubs: Tuple[
        RelatedHub, ...
    ]  # met and not walked through; most links first, then id
    not_shown: int  # found and listable, cut by `limit`
    stopped_early: bool  # the list was full before max_hops was reached


async def walk_related(
    db: Any, kb_id: uuid.UUID, note_id: str, *, max_hops: int = 1, limit: int = 20
) -> RelatedNotes:
    """The notes within ``max_hops`` (1-3) links of ``note_id``, at most ``limit``.

    ``db`` is anything with ``async fetch(sql, *args)`` returning rows that are
    read by key. A call sends at most five statements: three hops, and the
    check after the second and after the third.
    """
    max_hops = max(1, min(MAX_HOPS, int(max_hops)))
    start = note_id
    distance: Dict[str, int] = {start: 0}
    info: Dict[str, Tuple[str, str, Optional[str]]] = {}
    direction: Dict[str, str] = {}
    score: Dict[str, Fraction] = {}
    via: Dict[str, Dict[str, Fraction]] = {}
    hubs: Dict[str, int] = {}
    frontier: List[str] = [start]
    stopped_early = False

    def listed() -> List[str]:
        return [n for n, d in distance.items() if d == 1 or (d >= 2 and n not in hubs)]

    for d in range(1, max_hops + 1):
        if not frontier:
            break
        rows = await db.fetch(_HOP_SQL, kb_id, frontier, HUB_LINKS, start)
        level: List[str] = []
        for row in rows:
            src, dst = row["src"], row["dst"]
            if dst is None:
                hubs[src] = int(row["deg"])
                continue
            if dst not in distance:
                distance[dst] = d
                level.append(dst)
                info[dst] = (row["title"], row["note_type"], row["derived_type"])
                score[dst] = Fraction(0)
                via[dst] = {}
            if distance[dst] != d:
                continue
            if d == 1:
                score[dst] = Fraction(1)
                if row["fwd"] and row["back"]:
                    direction[dst] = "both"
                elif row["fwd"]:
                    direction[dst] = "outgoing"
                else:
                    direction[dst] = "incoming"
            else:
                share = score[src] / int(row["deg"])
                score[dst] += share
                via[dst][src] = share
        if not level:
            break
        if d == max_hops or len(listed()) >= limit:
            if d >= 2:
                for row in await db.fetch(_HUB_CHECK_SQL, kb_id, level, HUB_LINKS):
                    hubs[row["src"]] = int(row["deg"])
            walkable = [n for n in level if n not in hubs]
            if d == max_hops:
                break
            if len(listed()) >= limit:
                stopped_early = bool(walkable)
                break
            frontier = walkable
        else:
            frontier = level

    def title_key(n: str) -> str:
        return info.get(n, ("", "", None))[0].casefold()

    found = sorted(listed(), key=lambda n: (distance[n], -score[n], title_key(n), n))
    notes = []
    for n in found[:limit]:
        connecting = sorted(
            via[n].items(), key=lambda kv: (-kv[1], title_key(kv[0]), kv[0])
        )
        notes.append(
            RelatedNote(
                id=n,
                title=info[n][0],
                type=info[n][1],
                distance=distance[n],
                direction=direction.get(n),
                via=tuple(k for k, _ in connecting[:2]),
                via_more=max(0, len(connecting) - 2),
                derived_type=info[n][2],
            )
        )
    return RelatedNotes(
        notes=tuple(notes),
        hubs=tuple(
            RelatedHub(h, links)
            for h, links in sorted(hubs.items(), key=lambda hl: (-hl[1], hl[0]))
        ),
        not_shown=max(0, len(found) - limit),
        stopped_early=stopped_early,
    )
