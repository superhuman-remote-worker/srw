"""Reading the knowledge index: filters, search, lines and lists.

One set of filters and one search for everybody who reads notes: the agents'
tools (through :class:`~shared.runtime.services.knowledge_store.KnowledgeStore`)
and the REST API. A caller therefore gets the same hits in the same order,
whichever door it comes through.

The statements are built here and not in a database function, so the filters
stand inside each part of the search, and an agent of one version works with a
database of another. Names and values always travel as parameters.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.4, §5.5, §6.8.
"""

from __future__ import annotations

import re
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Iterable, Mapping, Optional, Sequence

#: What a person or a search is shown as a note's type.
#: ``note_type`` is what the note's file says, or ``learning`` when it says
#: nothing; the backlog, loops, officers, lifetimes and gardening rules read it
#: alone. ``derived_type`` is what the tag or folder of such a file names. Never
#: use this expression to decide what is work or what expires.
SHOWN_NOTE_TYPE_SQL = "COALESCE(derived_type, note_type)"

#: When a note last changed. ``changed_at`` is what SRW saw in Git; the other
#: two stand in until the next look at the repository has filled it.
CHANGED_SQL = "COALESCE(ki.changed_at, ki.modified_at, ki.indexed_at)"

#: Everything of a row except its vector and its word list, which nobody reads.
NOTE_COLUMNS = """
    ki.id, ki.kb_id, ki.project_id, ki.note_id, ki.path, ki.title, ki.note_type,
    ki.derived_type, ki.status, ki.superseded_by, ki.description, ki.priority,
    ki.confidence, ki.tags, ki.keywords, ki.properties, ki.job_id, ki.phase,
    ki.content, ki.retrieval_messages, ki.created_at, ki.modified_at,
    ki.changed_at, ki.indexed_at, ki.content_hash, ki.blob_sha, ki.body_line,
    ki.embedding_version, ki.embed_attempts, ki.embed_after, ki.embed_error
"""

# Keep possible attachment names for later resolution, but only show them
# when a note actually answers to that name.
LINK_TARGET_SQL = """CASE
    WHEN t.id IS NOT NULL OR l.target_ref IS NULL THEN l.target_id
    WHEN l.target_key LIKE '%.%' AND lower(right(l.target_ref, 3)) <> '.md' THEN NULL
    ELSE l.target_ref END"""

#: The longest pattern of a line search.
PATTERN_MAX = 256
#: How long PostgreSQL may work on one line search.
LINE_SEARCH_TIMEOUT_MS = 5000

_NUMBER = re.compile(r"-?[0-9]+(?:\.[0-9]+)?\Z")


def escape_like(text: str) -> str:
    r"""``text`` as a literal inside ``LIKE … ESCAPE '\'``."""
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


@dataclass(frozen=True)
class PropertyFilter:
    """One condition on a header field: ``eq``, ``gte``, ``lte`` or ``exists``."""

    name: str
    op: str
    value: str = ""


@dataclass(frozen=True)
class NoteFilter:
    """Which notes a caller wants. Empty: all of them."""

    types: tuple[str, ...] = ()
    statuses: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    all_tags: bool = False
    path_prefix: Optional[str] = None
    modified_after: Optional[datetime] = None
    modified_before: Optional[datetime] = None
    properties: tuple[PropertyFilter, ...] = ()

    def sql(self, params: list[Any]) -> str:
        """The conditions on ``knowledge_index AS ki``; values go to ``params``."""

        def bind(value: Any) -> str:
            params.append(value)
            return f"${len(params)}"

        parts = ["ki.path IS NOT NULL"]
        if self.types:
            shown = "COALESCE(ki.derived_type, ki.note_type)"
            parts.append(f"{shown} = ANY({bind(list(self.types))}::text[])")
        if self.statuses:
            parts.append(f"ki.status = ANY({bind(list(self.statuses))}::text[])")
        if self.tags:
            how = "@>" if self.all_tags else "&&"
            parts.append(f"ki.tags {how} {bind(list(self.tags))}::text[]")
        if self.path_prefix:
            parts.append(f"starts_with(ki.path, {bind(self.path_prefix)}::text)")
        if self.modified_after:
            parts.append(f"{CHANGED_SQL} >= {bind(self.modified_after)}::timestamptz")
        if self.modified_before:
            parts.append(f"{CHANGED_SQL} < {bind(self.modified_before)}::timestamptz")
        parts.extend(_property_sql(item, bind) for item in self.properties)
        return " AND ".join(parts)


def _property_sql(item: PropertyFilter, bind: Any) -> str:
    """A condition on one header field, compared the way it is written.

    ``eq`` finds the value itself or a list that holds it. A range compares
    numbers as numbers and everything else as text, which orders dates
    correctly as long as a field uses one form.
    """
    name = bind(item.name)
    if item.op == "exists":
        there = f"ki.properties ? {name}::text"
        return there if item.value != "false" else f"NOT COALESCE({there}, FALSE)"
    value = bind(item.value)
    text = f"(ki.properties ->> {name}::text)"
    if item.op == "eq":
        return (
            f"({text} = {value}::text OR "
            f"(jsonb_typeof(ki.properties -> {name}::text) = 'array' AND EXISTS ("
            f"SELECT 1 FROM jsonb_array_elements_text(ki.properties -> {name}::text) "
            f"AS e(item) WHERE e.item = {value}::text)))"
        )
    sign = {"gte": ">=", "lte": "<="}[item.op]
    scalar = f"jsonb_typeof(ki.properties -> {name}::text)"
    as_text = f"{scalar} = 'string' AND {text} COLLATE \"C\" {sign} {value}::text"
    if not _NUMBER.match(item.value):
        return f"({as_text})"
    return (
        f"CASE WHEN {scalar} = 'number' "
        f"THEN {text}::numeric {sign} {value}::text::numeric ELSE {as_text} END"
    )


# =============================================================================
# Lists
# =============================================================================

_SORTS = {
    "modified_at": CHANGED_SQL,
    "created_at": "ki.created_at",
    "title": "LOWER(ki.title)",
    "path": 'ki.path COLLATE "C"',
}


async def list_notes_page(
    db: Any,
    kb_id: uuid.UUID,
    note_filter: NoteFilter,
    *,
    sort: str = "modified_at",
    descending: bool = True,
    limit: int = 50,
    offset: int = 0,
) -> tuple[list[dict[str, Any]], int]:
    """One page of a knowledge base's notes, and how many match in all.

    ``sort`` is a key of the note or ``property.<name>``. Notes without the
    value come last in both directions, and the id decides between equals.
    """
    params: list[Any] = [kb_id]
    where = f"ki.kb_id = $1 AND {note_filter.sql(params)}"
    total = await db.fetchval(
        f"SELECT COUNT(*) FROM knowledge_index ki WHERE {where}", *params
    )
    way = "DESC" if descending else "ASC"
    if sort.startswith("property."):
        params.append(sort.removeprefix("property."))
        field_sql = f"ki.properties -> ${len(params)}::text"
        text = f"ki.properties ->> ${len(params)}::text"
        order = (
            f"CASE WHEN jsonb_typeof({field_sql}) = 'number' "
            f"THEN ({text})::numeric END {way} NULLS LAST, "
            f'({text}) COLLATE "C" {way} NULLS LAST'
        )
    else:
        order = f"{_SORTS[sort]} {way} NULLS LAST"
    params.extend((limit, offset))
    rows = await db.fetch(
        f"SELECT {NOTE_COLUMNS} FROM knowledge_index ki WHERE {where} "
        f"ORDER BY {order}, ki.note_id "
        f"LIMIT ${len(params) - 1} OFFSET ${len(params)}",
        *params,
    )
    return [dict(row) for row in rows], int(total or 0)


async def read_note(
    db: Any, kb_id: uuid.UUID, note_id: str
) -> Optional[dict[str, Any]]:
    """The row of one note that has a file."""
    row = await db.fetchrow(
        f"SELECT {NOTE_COLUMNS} FROM knowledge_index ki "
        "WHERE ki.kb_id = $1 AND ki.note_id = $2 AND ki.path IS NOT NULL",
        kb_id,
        note_id,
    )
    return None if row is None else dict(row)


@dataclass(frozen=True)
class NoteLinks:
    """The links of one note: ``(id, title)`` of both ends, and what is open."""

    outgoing: list[tuple[str, str]] = field(default_factory=list)
    incoming: list[tuple[str, str]] = field(default_factory=list)
    #: Names it links to that no note has.
    unresolved: list[str] = field(default_factory=list)


async def read_links(
    db: Any, kb_id: uuid.UUID, notes: Sequence[Mapping[str, Any]]
) -> dict[uuid.UUID, NoteLinks]:
    """The links of these rows, by row. A link of a note to itself is none."""
    links = {note["id"]: NoteLinks() for note in notes}
    row_of = {note["note_id"]: note["id"] for note in notes}
    for row in await db.fetch(
        f"""
        SELECT DISTINCT l.source_note_row AS source, {LINK_TARGET_SQL} AS target_id, t.title, t.id
        FROM knowledge_links l
        LEFT JOIN knowledge_index t ON t.kb_id = l.kb_id
             AND t.note_id = l.target_id AND t.path IS NOT NULL
        WHERE l.kb_id = $1 AND l.source_note_row = ANY($2::uuid[])
          AND t.id IS DISTINCT FROM l.source_note_row
        ORDER BY target_id
        """,
        kb_id,
        list(links),
    ):
        found = links[row["source"]]
        if row["id"] is None:
            if row["target_id"] is not None:
                found.unresolved.append(row["target_id"])
        else:
            found.outgoing.append((row["target_id"], row["title"]))
    for row in await db.fetch(
        """
        SELECT DISTINCT l.target_id, s.note_id, s.title
        FROM knowledge_links l
        JOIN knowledge_index s ON s.id = l.source_note_row
        WHERE l.kb_id = $1 AND l.target_id = ANY($2::text[])
          AND s.path IS NOT NULL AND s.note_id <> l.target_id
        ORDER BY s.note_id
        """,
        kb_id,
        list(row_of),
    ):
        links[row_of[row["target_id"]]].incoming.append((row["note_id"], row["title"]))
    return links


async def unknown_properties(
    db: Any, kb_ids: Sequence[uuid.UUID], names: Iterable[str]
) -> list[str]:
    """Those of ``names`` that no note of these knowledge bases has."""
    wanted = sorted(set(names))
    if not wanted:
        return []
    rows = await db.fetch(
        "SELECT name FROM unnest($2::text[]) AS name WHERE NOT EXISTS ("
        "SELECT 1 FROM knowledge_index ki WHERE ki.kb_id = ANY($1::uuid[]) "
        "AND ki.properties ? name) ORDER BY name",
        list(kb_ids),
        wanted,
    )
    return [row["name"] for row in rows]


# =============================================================================
# Search
# =============================================================================


@dataclass(frozen=True)
class SearchWeights:
    """How much each part of the search counts in the fusion."""

    dense: float = 0.6
    sparse: float = 0.3
    recency: float = 0.1
    exact: float = 0.6
    tag: float = 0.2
    rrf_k: int = 60


@dataclass(frozen=True)
class SearchHit:
    """A note the search found, before its row is read."""

    note_row: uuid.UUID
    score: float
    #: Which parts found it: dense, sparse, recency, exact, tag.
    arms: list[str] = field(default_factory=list)
    #: The section that fits best; None when only the note as a whole matched.
    chunk: Optional[uuid.UUID] = None


_DISTANCE = (
    "subvector(c.embedding, 1, 4000)::halfvec(4000) "
    "<=> subvector($2::vector, 1, 4000)::halfvec(4000)"
)


async def fetch_vector_search(db: Any, statement: str, *params: Any) -> list[Any]:
    async with db.acquire() as conn, conn.transaction(readonly=True):
        # A filter must not leave the vector index with too few hits, and
        # each call deserves the plan for its own filters.
        await conn.execute(
            "SET LOCAL hnsw.iterative_scan = 'relaxed_order'; "
            "SET LOCAL plan_cache_mode = 'force_custom_plan'"
        )
        return await conn.fetch(statement, *params)


async def search_notes(
    db: Any,
    kb_ids: Sequence[uuid.UUID],
    query: str,
    query_embedding: Optional[Sequence[float]],
    note_filter: NoteFilter,
    *,
    embedding_version: Optional[str] = None,
    exact: Sequence[str] = (),
    tags: Sequence[str] = (),
    limit: int = 50,
    weights: SearchWeights = SearchWeights(),
) -> list[SearchHit]:
    """Notes by meaning, words, exact text and tags, best first.

    Reciprocal rank fusion of five lists: the sections nearest to the query's
    vector, the sections with its words, the newest notes, the notes with one
    of the ``exact`` texts, and the notes with one of the ``tags`` (a nudge,
    not a filter). ``note_filter`` applies inside each of them.

    **A section without a vector** (just written, or made by another model)
    cannot be in the first list. When its words match, its place there counts
    for the missing one too; otherwise the newest note would rank behind every
    embedded one although it is the only one with the word. When all sections
    have their vector this changes nothing.
    """
    params: list[Any] = [
        query,
        query_embedding,
        list(kb_ids),
        embedding_version,
        limit,
        list(exact),
        list(tags),
        weights.dense,
        weights.sparse,
        weights.recency,
        weights.exact,
        weights.tag,
        weights.rrf_k,
    ]
    wanted = f"ki.kb_id = ANY($3::uuid[]) AND {note_filter.sql(params)}"
    usable = "c.embedding IS NOT NULL AND (c.embedding_version = $4) IS TRUE"
    words = "websearch_to_tsquery('english', $1::text)"
    word_rank = f"ts_rank_cd(c.search_doc, {words}) DESC, c.id"
    statement = f"""
    WITH dense AS (
        SELECT DISTINCT ON (mid) mid, chunk, rank_ix FROM (
            SELECT c.note_row AS mid, c.id AS chunk,
                   ROW_NUMBER() OVER (ORDER BY {_DISTANCE}) AS rank_ix
            FROM knowledge_chunks c
            JOIN knowledge_index ki ON ki.id = c.note_row
            WHERE $2::vector IS NOT NULL
              AND c.kb_id = ANY($3::uuid[]) AND {usable} AND {wanted}
            ORDER BY {_DISTANCE}
            LIMIT $5::int * 4
        ) ranked ORDER BY mid, rank_ix
    ),
    sparse AS (
        SELECT DISTINCT ON (mid) mid, chunk, rank_ix, bare FROM (
            SELECT c.note_row AS mid, c.id AS chunk, NOT ({usable}) AS bare,
                   ROW_NUMBER() OVER (ORDER BY {word_rank}) AS rank_ix
            FROM knowledge_chunks c
            JOIN knowledge_index ki ON ki.id = c.note_row
            WHERE $1::text <> '' AND c.kb_id = ANY($3::uuid[])
              AND c.search_doc @@ {words} AND {wanted}
            ORDER BY {word_rank}
            LIMIT $5::int * 4
        ) ranked ORDER BY mid, rank_ix
    ),
    recent AS (
        SELECT ki.id AS mid, ROW_NUMBER() OVER (
                   ORDER BY ki.modified_at DESC NULLS LAST, ki.id) AS rank_ix
        FROM knowledge_index ki
        WHERE ($1::text <> '' OR $2::vector IS NOT NULL) AND {wanted}
          AND EXISTS (SELECT 1 FROM knowledge_chunks c WHERE c.note_row = ki.id)
        ORDER BY rank_ix LIMIT $5::int
    ),
    exact AS (
        SELECT x.id AS mid, ROW_NUMBER() OVER (ORDER BY x.best DESC, x.id) AS rank_ix
        FROM (
            SELECT ki.id, MAX(GREATEST(similarity(ki.content, t.term),
                                       similarity(ki.title, t.term))) AS best
            FROM knowledge_index ki, unnest($6::text[]) AS t(term)
            WHERE {wanted}
              AND (ki.content ILIKE '%' || t.term || '%'
                   OR ki.title ILIKE '%' || t.term || '%')
            GROUP BY ki.id
        ) x
        ORDER BY rank_ix LIMIT $5::int * 4
    ),
    tagged AS (
        SELECT ki.id AS mid, ROW_NUMBER() OVER (
                   ORDER BY ki.modified_at DESC NULLS LAST, ki.id) AS rank_ix
        FROM knowledge_index ki
        WHERE cardinality($7::text[]) > 0 AND ki.tags && $7::text[] AND {wanted}
        ORDER BY rank_ix LIMIT $5::int * 4
    )
    SELECT mid, COALESCE(s.chunk, d.chunk) AS chunk,
           GREATEST(
               COALESCE(1.0 / ($13::int + d.rank_ix), 0.0),
               CASE WHEN s.bare AND $2::vector IS NOT NULL
                    THEN 1.0 / ($13::int + s.rank_ix) ELSE 0.0 END
           ) * $8::float8
           + COALESCE(1.0 / ($13::int + s.rank_ix), 0.0) * $9::float8
           + COALESCE(1.0 / ($13::int + r.rank_ix), 0.0) * $10::float8
           + COALESCE(1.0 / ($13::int + e.rank_ix), 0.0) * $11::float8
           + COALESCE(1.0 / ($13::int + g.rank_ix), 0.0) * $12::float8 AS score,
           ARRAY_REMOVE(ARRAY[
               CASE WHEN d.rank_ix IS NOT NULL THEN 'dense' END,
               CASE WHEN s.rank_ix IS NOT NULL THEN 'sparse' END,
               CASE WHEN r.rank_ix IS NOT NULL THEN 'recency' END,
               CASE WHEN e.rank_ix IS NOT NULL THEN 'exact' END,
               CASE WHEN g.rank_ix IS NOT NULL THEN 'tag' END], NULL) AS arms
    FROM dense d
         FULL OUTER JOIN sparse s USING (mid)
         FULL OUTER JOIN recent r USING (mid)
         FULL OUTER JOIN exact e USING (mid)
         FULL OUTER JOIN tagged g USING (mid)
    ORDER BY score DESC, mid
    LIMIT $5::int
    """
    rows = await fetch_vector_search(db, statement, *params)
    return [
        SearchHit(row["mid"], float(row["score"]), list(row["arms"]), row["chunk"])
        for row in rows
    ]


async def read_sections(
    db: Any, chunk_ids: Sequence[uuid.UUID], query: str
) -> dict[uuid.UUID, tuple[Optional[str], str]]:
    """``{chunk: (section, snippet)}``: where a hit is, and its text there.

    The snippet is the part with the query's words, else the section's start.
    """
    rows = await db.fetch(
        """
        SELECT c.id, c.heading_path,
               CASE WHEN c.search_doc @@ q.words THEN ts_headline(
                        'english', c.content, q.words,
                        'StartSel="", StopSel="", MaxWords=50, MinWords=25')
                    ELSE LEFT(c.content, 300) END AS snippet
        FROM knowledge_chunks c, websearch_to_tsquery('english', $2::text) AS q(words)
        WHERE c.id = ANY($1::uuid[])
        """,
        list(chunk_ids),
        query,
    )
    return {row["id"]: (row["heading_path"], row["snippet"]) for row in rows}


# =============================================================================
# Lines
# =============================================================================


@dataclass(frozen=True)
class LineHit:
    """One line that matched. ``line_no`` counts from the start of the text."""

    note_row: uuid.UUID
    kb_id: uuid.UUID
    note_id: str
    title: str
    line_no: int
    line: str
    before: list[str]
    after: list[str]


def line_search_sql(
    note_filter: NoteFilter, params: list[Any], *, regex: bool = False
) -> str:
    """The statement of :func:`search_lines`; $1 to $4 are the knowledge bases,
    the pattern, the number of lines and the neighbours."""
    # `(?n)`: `^` and `$` mean a line, and `.` stops at its end, for the whole
    # text as for the single line. The whole text comes first because one look
    # at it, with an index for a literal, saves taking apart every note.
    match = "~* ('(?n)' || $2::text)" if regex else "ILIKE $2::text"
    unix = r"replace(ki.content, E'\r\n', E'\n')"
    whole = unix if regex else "ki.content"
    return f"""
    WITH lines AS (
        SELECT ki.id, ki.kb_id, ki.note_id, ki.title, t.lines,
               l.no::int AS no, l.line
        FROM knowledge_index ki
        CROSS JOIN LATERAL (
            SELECT string_to_array({unix}, E'\\n')
        ) AS t(lines)
        CROSS JOIN LATERAL unnest(t.lines) WITH ORDINALITY AS l(line, no)
        WHERE ki.kb_id = ANY($1::uuid[]) AND {note_filter.sql(params)}
          AND {whole} {match} AND l.line {match}
    )
    SELECT id, kb_id, note_id, title, no, line,
           lines[GREATEST(1, no - $4::int):no - 1] AS before,
           lines[no + 1:no + $4::int] AS after,
           (SELECT COUNT(*) FROM lines) AS all_lines,
           (SELECT COUNT(DISTINCT id) FROM lines) AS all_notes
    FROM lines ORDER BY kb_id, note_id, no LIMIT $3::int
    """


def search_pattern(pattern: str, regex: bool) -> str:
    pattern = (pattern or "").strip()
    if not pattern:
        raise ValueError("pattern must not be empty")
    if len(pattern) > PATTERN_MAX:
        raise ValueError(f"pattern longer than {PATTERN_MAX} characters")
    return pattern if regex else f"%{escape_like(pattern)}%"


async def search_lines(
    db: Any,
    kb_ids: Sequence[uuid.UUID],
    pattern: str,
    note_filter: NoteFilter,
    *,
    regex: bool = False,
    limit: int = 50,
    context: int = 1,
    timeout_ms: int = LINE_SEARCH_TIMEOUT_MS,
) -> tuple[list[LineHit], int, int]:
    """Every line with ``pattern``, in any upper or lower case.

    Returns the first ``limit`` lines, by knowledge base, note and line, and
    how many lines and notes match in all. PostgreSQL does all of it under
    ``timeout_ms``: a regular expression that never ends would hold up
    whatever process runs it. Its error for a bad or a slow pattern is the
    caller's to explain.
    """
    params: list[Any] = [
        list(kb_ids),
        search_pattern(pattern, regex),
        limit,
        context,
    ]
    statement = line_search_sql(note_filter, params, regex=regex)
    async with db.acquire() as conn, conn.transaction(readonly=True):
        await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
        rows = await conn.fetch(statement, *params)
    if not rows:
        return [], 0, 0
    hits = [
        LineHit(
            row["id"],
            row["kb_id"],
            row["note_id"],
            row["title"] or "",
            row["no"],
            row["line"],
            row["before"],
            row["after"],
        )
        for row in rows
    ]
    return hits, int(rows[0]["all_lines"]), int(rows[0]["all_notes"])


# =============================================================================
# Files
# =============================================================================

_PICTURE = r"\.(jpe?g|png|gif|webp)$"

# UNION counts a word only once per file, however many labels repeat it.
# Count frequencies only in the bases the caller can read. Here array_position
# lets PostgreSQL use the word indexes even just after a large import, when an
# index scan by kb_id alone would stem every name and label again.
_FILE_WORDS = rf"""
    WITH question AS MATERIALIZED (
        SELECT ix, knowledge_file_terms(word) AS terms
        FROM unnest($2::text[]) WITH ORDINALITY AS q(word, ix)
        WHERE cardinality(knowledge_file_terms(word)) > 0
    ), matches AS (
        SELECT f.kb_id, f.path COLLATE "C", q.ix
        FROM question q JOIN knowledge_files f ON knowledge_file_terms(f.words) && q.terms
        WHERE array_position($1::uuid[], f.kb_id) IS NOT NULL
        UNION
        SELECT l.kb_id, l.file_path COLLATE "C", q.ix
        FROM question q JOIN knowledge_file_links l
          ON knowledge_file_terms(l.words) && q.terms
        WHERE l.file_path IS NOT NULL AND array_position($1::uuid[], l.kb_id) IS NOT NULL
    ), frequencies AS (
        SELECT kb_id, path, count(*) OVER (PARTITION BY ix) AS frequency
        FROM matches
    ), ranked AS (
        SELECT kb_id, path COLLATE "default", count(*) AS matched,
               sum(1::float8 / frequency) AS rarity
        FROM frequencies GROUP BY kb_id, path
        HAVING count(*) * 2 >= (SELECT count(*) FROM question)
            OR ($8::boolean AND NOT ($9::boolean AND path ~* '{_PICTURE}'))
    )
"""


_FILE_FILTER = """
    f.kb_id = ANY($1::uuid[])
    AND ($4::text IS NULL OR starts_with(f.path, $4))
    AND ($5::timestamptz IS NULL OR f.changed_at >= $5)
    AND ($6::timestamptz IS NULL OR f.changed_at < $6)
    AND ($7::bigint IS NULL OR f.size IS NULL OR f.size <= $7)
"""


async def find_files(
    db: Any,
    kb_ids: Sequence[uuid.UUID],
    query: str | list[str],
    wanted: NoteFilter,
    *,
    max_bytes: int | None = None,
    regex: bool = False,
    files_only: bool = False,
    pictures_seen: bool = False,
    limit: int = 5,
) -> list:
    """Rank by question words or match one literal or pattern below the root.

    A file needs half of the question's words. If only files are wanted, one is
    enough, except for pictures when their content is compared too: a label
    like "picture" would beat the picture that shows what is asked for.
    """
    words = isinstance(query, list)
    params = [
        list(kb_ids),
        query if words else search_pattern(query, regex),
        limit,
        wanted.path_prefix,
        wanted.modified_after,
        wanted.modified_before,
        max_bytes,
    ]
    if words:
        params += [files_only, pictures_seen]
        source = "JOIN ranked USING (kb_id, path)"
        order = "matched DESC, rarity DESC,"
        condition = ""
    else:
        source = order = ""
        match = "~* ('(?n)' || $2::text)" if regex else "ILIKE $2::text"
        condition = f"""
            AND (substr(f.path, strpos(f.path, '/') + 1) {match}
                OR (f.kb_id, f.path) IN (
                    SELECT kb_id, file_path FROM knowledge_file_links
                    WHERE kb_id = ANY($1::uuid[]) AND file_path IS NOT NULL
                      AND label {match}
                ))
        """
    statement = f"""
        {_FILE_WORDS if words else ""}
        SELECT f.kb_id, f.path, f.blob_sha, f.size, f.changed_at
        FROM knowledge_files f {source}
        WHERE {_FILE_FILTER}
          {condition}
        ORDER BY {order} f.changed_at DESC NULLS LAST, f.kb_id, f.path COLLATE "C"
        LIMIT $3::int
    """
    async with db.acquire() as conn, conn.transaction(readonly=True):
        await conn.execute(f"SET LOCAL statement_timeout = {LINE_SEARCH_TIMEOUT_MS}")
        if regex:
            # Even an empty index must reject a bad expression.
            await conn.fetchval("SELECT '' ~* ('(?n)' || $1::text)", params[1])
        return await conn.fetch(statement, *params)


# Each stamp has its own vector length. Keep distance out of WHERE, where
# PostgreSQL may evaluate it before checking the stamp. Materialize only the
# small result columns so the window counts need not buffer the embeddings.
_PICTURES = rf"""
    WITH pictures AS MATERIALIZED (
        SELECT f.kb_id, f.path, f.blob_sha, f.size, f.changed_at,
               v.embedding <=> $3::halfvec AS distance,
               v.embedding IS NULL AND v.final IS NOT TRUE AS pending
        FROM knowledge_files f
        LEFT JOIN knowledge_file_vectors v
          ON v.kb_id = f.kb_id AND v.blob_sha = f.blob_sha
         AND v.kb_id = ANY($1::uuid[]) AND v.part = 0 AND v.stamp = $2
        WHERE {_FILE_FILTER}
          AND f.path ~* '{_PICTURE}'
    )
    SELECT *, count(distance) OVER () AS compared,
           count(*) FILTER (WHERE pending) OVER () AS pending_files
    FROM pictures
    ORDER BY distance, kb_id, path COLLATE "C"
    LIMIT $8
"""


async def find_pictures(
    db: Any,
    kb_ids: Sequence[uuid.UUID],
    stamp: str,
    vector: list[float] | None,
    wanted: NoteFilter,
    limit: int,
    *,
    max_bytes: int | None = None,
) -> list:
    """With no query vector, only count pictures still waiting for this model."""
    return await db.fetch(
        _PICTURES,
        list(kb_ids),
        stamp,
        vector,
        wanted.path_prefix,
        wanted.modified_after,
        wanted.modified_before,
        max_bytes,
        limit if vector is not None else 1,
    )


async def read_file_links(db: Any, files: Sequence[tuple[uuid.UUID, str]]) -> dict:
    """Count distinct notes per file and show up to ten, active notes first."""
    if not files:
        return {}
    rows = await db.fetch(
        """
        WITH notes AS (
            SELECT l.kb_id, l.file_path, n.note_id, n.title, n.status, min(l.label) AS label
            FROM unnest($1::uuid[], $2::text[]) AS f(kb_id, path)
            JOIN knowledge_file_links l ON l.kb_id = f.kb_id AND l.file_path = f.path
            JOIN knowledge_index n ON n.id = l.source_note_row AND n.kb_id = l.kb_id
            WHERE n.path IS NOT NULL
            GROUP BY l.kb_id, l.file_path, n.id
        ), numbered AS (
            SELECT *, count(*) OVER (PARTITION BY kb_id, file_path) AS total,
                   row_number() OVER (PARTITION BY kb_id, file_path
                                      ORDER BY (status = 'active') DESC NULLS LAST, note_id) AS place
            FROM notes
        )
        SELECT * FROM numbered WHERE place <= 10 ORDER BY place
        """,
        *zip(*files),
    )
    links = {key: {"in": 0, "incoming": []} for key in files}
    for row in rows:
        entry = links[row["kb_id"], row["file_path"]]
        entry["in"] = row["total"]
        entry["incoming"].append(
            {"id": row["note_id"], "title": row["title"], "label": row["label"]}
        )
    return links


__all__ = [
    "CHANGED_SQL",
    "LineHit",
    "NOTE_COLUMNS",
    "NoteFilter",
    "NoteLinks",
    "PATTERN_MAX",
    "PropertyFilter",
    "SHOWN_NOTE_TYPE_SQL",
    "SearchHit",
    "SearchWeights",
    "escape_like",
    "find_files",
    "find_pictures",
    "line_search_sql",
    "list_notes_page",
    "read_file_links",
    "read_links",
    "read_note",
    "read_sections",
    "search_lines",
    "search_notes",
    "unknown_properties",
]
