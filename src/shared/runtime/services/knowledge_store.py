"""KnowledgeStore — pgvector search index for project knowledge base.

Write-through companion to KnowledgeGraphDB. Every kb_write/kb_update
call writes to Neo4j (source of truth) first, then upserts into this
search index. Never edited directly — rebuilt from Neo4j if needed.

See knowledge-base/knowledge/features/project_knowledge_base.md for full architecture.

Usage:
    ```python
    from shared.runtime.services.knowledge_store import KnowledgeStore
    from shared.runtime.services.embedding_service import get_embedding_service

    store = KnowledgeStore(
        db=postgres_db,
        embedding_service=get_embedding_service(),
    )

    # Write-through after Neo4j write
    await store.upsert_note(
        note_id="chose-jwt-over-oauth",
        project_id=project_uuid,
        title="Chose JWT over OAuth",
        note_type="decision",
        content="After evaluating both...",
        tags=["authentication"],
        keywords=["JWT", "OAuth"],
        retrieval_messages=["What auth approach?"],
    )

    # Hybrid search
    results = await store.hybrid_search(
        project_id=project_uuid,
        query="authentication approach",
    )
    ```
"""

import asyncio
import hashlib
import json
import logging
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple, Union

from shared.backlog_tags import strip_machine_tags
from shared.runtime.knowledge.chunker import embedding_version_for_service
from shared.runtime.knowledge.note_header import as_list
from shared.runtime.knowledge.note_links import (
    Link,
    Named,
    Names,
    body_links,
    file_words,
    property_links,
)
from shared.runtime.services.knowledge_queries import (
    LINK_TARGET_SQL,
    NOTE_COLUMNS,
    SHOWN_NOTE_TYPE_SQL,
    NoteFilter,
    SearchHit,
    SearchWeights,
    escape_like,
    fetch_vector_search,
    search_lines,
    search_notes,
)
from shared.runtime.core.context_entries import (
    UPDATED_ITEM_MARKER,
    knowledge_item_key,
)
from shared.runtime.services.knowledge_graph import slugify
from shared.runtime.services.knowledge_related import RelatedNotes, walk_related

logger = logging.getLogger(__name__)


# knowledge_index.note_id, superseded_by and knowledge_links.source_id.
NOTE_ID_MAX = 100


# Consecutive `partial` sweeps carrying the same error fingerprint before the
# wedge detector alarms (spec WP3, H3). Bound as a parameter into the
# set_watermark_status UPSERT.
WEDGE_STREAK_THRESHOLD = 4

# Note types the system projects into knowledge_index itself, with no file in
# any vault and so never a path: ``datasource`` is the per-connector note the
# orchestrator's knowledge projection writes (``ds-<id8>``) for every
# connector a project can reach. A pathless row of one of these is never a
# legacy or orphaned *user* note.
GENERATED_PATHLESS_NOTE_TYPES: Tuple[str, ...] = ("datasource",)


# TTL (in loop cycles) by note_type for KB convergence — see
# knowledge-base/knowledge/features/kb_convergence_ttl_reverification.md. ``None`` = no TTL (durable
# facts never expire on a clock; they're only retired by an explicit newer note).
# Moving-target governance notes get a short TTL and are re-verified by the
# knowledge-assembler aux pass when the counter runs out. Unknown types default to
# ``None`` (conservative: never auto-expire something we don't recognise).
#
# Only a loop has cycles, so only a loop gives a note its TTL, and it does so
# when a cycle completes (:func:`age_moving_notes`), never at write time:
#   - a project without a loop: no note has a TTL;
#   - a loop starts: its first completed cycle gives one to every moving-target
#     note, also to those written before the loop;
#   - a loop stops: the counters stand still, and go on if it runs again.
KB_TTL_BY_NOTE_TYPE: Dict[str, Optional[int]] = {
    # moving-target — expire + re-verify
    "state": 2,
    "goal": 3,
    "plan": 3,
    "question": 3,
    # durable — no TTL
    "decision": None,
    "learning": None,
    "code": None,
    "retrospective": None,
    "source": None,
    # Backlog tickets — durable by design. A ticket is work that still needs
    # doing; expiring it on a clock would delete the queue.
    "feature": None,
    "issue": None,
    "idea": None,
    # Officer types (centurion.md §5). The charter is infinite by definition;
    # reports are retired by the officer's gardening (supersede), not a clock —
    # officer projects skip the loop's cycle-based TTL ticking anyway.
    "charter": None,
    "report": None,
}
KB_TTL_DEFAULT: Optional[int] = None

#: For a write that does not mind which version it replaces.
ANY_VERSION: Any = object()

#: A note whose text is stored and whose vectors are not, in SQL.
_NEEDS_VECTORS = (
    "path IS NOT NULL AND blob_sha IS NOT NULL AND embedding_version IS NULL"
)


@dataclass(frozen=True)
class StoredNote:
    """What :meth:`KnowledgeStore.store_note_text` did.

    ``blob_sha`` is the version the row holds now: the caller's, or the other
    one that kept it from storing. ``embedded`` says that no vector is missing.
    """

    stored: bool
    blob_sha: str
    embedded: bool = False


@dataclass(frozen=True)
class FoundNotes:
    """What :meth:`KnowledgeStore.find_notes` found, best first."""

    #: Each hit with its row.
    notes: List[Tuple[SearchHit, Dict[str, Any]]] = field(default_factory=list)
    #: The query could not be embedded, so its words decided alone.
    by_words: bool = False


def json_object(value: Any) -> Optional[Dict[str, Any]]:
    """A ``jsonb`` column's object; asyncpg hands it over as text."""
    if isinstance(value, str):
        value = json.loads(value)
    return value if isinstance(value, dict) else None


def shown_note_type(note_type: Optional[str], derived_type: Optional[str]) -> str:
    """The type an agent is shown for a note, e.g. ``issue`` or ``issue, derived``.

    ``derived`` tells it that no one gave the note this type: such an issue is
    no backlog ticket, and such a plan never expires.
    """
    return f"{derived_type}, derived" if derived_type else str(note_type or "")


async def age_moving_notes(conn: Any, project_id: Union[uuid.UUID, str]) -> int:
    """One completed loop cycle: count the project's moving-target notes down.

    A note without a counter gets its type's TTL first, so a note written
    during the cycle ages by that cycle like any other. Durable types have no
    counter and are left alone. A note at ``<= 0`` is in the stale queue
    (:meth:`KnowledgeStore.get_stale_notes`). Runs on ``conn``, so the caller
    can put it in the transaction that records the cycle. Returns the number of
    notes counted down.
    """
    moving = {t: ttl for t, ttl in KB_TTL_BY_NOTE_TYPE.items() if ttl is not None}
    rows = await conn.fetch(
        """
        UPDATE knowledge_index AS ki
        SET remaining_cycles = COALESCE(ki.remaining_cycles, moving.ttl) - 1
        FROM unnest($2::text[], $3::int[]) AS moving(note_type, ttl)
        WHERE ki.project_id = $1::uuid
          AND ki.note_type = moving.note_type
          AND ki.status = 'active'
        RETURNING ki.id
        """,
        project_id,
        list(moving),
        list(moving.values()),
    )
    return len(rows)


@dataclass
class KnowledgeRecord:
    """A single knowledge note from the search index."""

    id: Optional[uuid.UUID] = None
    note_id: str = ""
    project_id: Optional[uuid.UUID] = None
    kb_id: Optional[uuid.UUID] = None
    title: str = ""
    note_type: str = ""
    # What the tag or folder of a file without a type names; for display only.
    derived_type: Optional[str] = None
    status: str = "active"
    priority: int = 1
    confidence: Optional[str] = None
    tags: List[str] = field(default_factory=list)
    keywords: List[str] = field(default_factory=list)
    job_id: Optional[uuid.UUID] = None
    phase: Optional[int] = None
    content: str = ""
    retrieval_messages: List[str] = field(default_factory=list)
    created_at: Optional[datetime] = None
    modified_at: Optional[datetime] = None
    indexed_at: Optional[datetime] = None
    content_hash: Optional[str] = None
    # Which parts of the search found this note (dense, sparse, recency, exact,
    # tag). Set by search_chunks for a search with exact or tags, or by words
    # alone; no column of knowledge_index.
    matched_arms: List[str] = field(default_factory=list)

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "KnowledgeRecord":
        """Create a KnowledgeRecord from a database row dict."""
        return cls(
            id=row.get("id"),
            note_id=row.get("note_id", ""),
            project_id=row.get("project_id"),
            kb_id=row.get("kb_id") or row.get("project_id"),
            title=row.get("title", ""),
            note_type=row.get("note_type", ""),
            derived_type=row.get("derived_type"),
            status=row.get("status", "active"),
            # Indexed, not .get(): a query that forgets the column must fail
            # instead of calling every ticket "normal".
            priority=row["priority"],
            confidence=row.get("confidence"),
            tags=row.get("tags") or [],
            keywords=row.get("keywords") or [],
            job_id=row.get("job_id"),
            phase=row.get("phase"),
            content=row.get("content", ""),
            retrieval_messages=row.get("retrieval_messages") or [],
            created_at=row.get("created_at"),
            modified_at=row.get("modified_at"),
            indexed_at=row.get("indexed_at"),
            content_hash=row.get("content_hash"),
        )

    @property
    def shown_type(self) -> str:
        """:func:`shown_note_type` of this note."""
        return shown_note_type(self.note_type, self.derived_type)


class KnowledgeSearchResults(list[KnowledgeRecord]):
    """List-compatible search results with per-call degradation metadata.

    Keep the notice even for zero hits, without mutable state on a store shared
    by concurrent tool calls and automatic context retrieval.
    """

    def __init__(
        self,
        records: Iterable[KnowledgeRecord] = (),
        *,
        lexical_fallback: bool = False,
    ):
        super().__init__(records)
        self.lexical_fallback = lexical_fallback

    @property
    def notice(self) -> str:
        if not self.lexical_fallback:
            return ""
        return (
            "⚠️ Embeddings unavailable — using lexical fallback (full-text and "
            "literal matching). Semantic matches may be missed. "
            "Use kb_grep(pattern=...) for matching lines."
        )


@dataclass
class KbWatermark:
    """The as-of git commit a KB's index was built from (slice 3, §5.1).

    One row per KB in ``kb_index_watermark``. The incremental reindexer (PR3)
    diffs the repo HEAD against ``indexed_commit`` and re-embeds only the changed
    blobs; ``pipeline_version`` (model id + dims + chunker version) invalidates the
    whole KB when it changes, forcing a full rebuild.
    """

    kb_id: Optional[uuid.UUID] = None
    repo_name: Optional[str] = None
    branch: Optional[str] = None
    indexed_commit: Optional[str] = None
    pipeline_version: Optional[str] = None
    source_head: Optional[str] = None
    status: str = "ready"
    last_attempt_at: Optional[datetime] = None
    last_success_at: Optional[datetime] = None
    last_error: Optional[str] = None
    updated_at: Optional[datetime] = None
    # Per-run progress (advisory; migration 0012) for a determinate Cockpit bar.
    notes_done: Optional[int] = None
    notes_total: Optional[int] = None
    # Wedge detector state (migration 0022, spec WP3/H3). error_fingerprint
    # identifies the run's per-note error set; error_streak counts consecutive
    # `partial` sweeps carrying that same fingerprint; wedged_since is when the
    # streak first crossed WEDGE_STREAK_THRESHOLD. advisory carries a line for
    # conditions that are skipped rather than failed (H2).
    error_fingerprint: Optional[str] = None
    error_streak: int = 0
    wedged_since: Optional[datetime] = None
    advisory: Optional[str] = None
    # When the rows indexed before `properties` existed got theirs; None until
    # then (migration 0032).
    headers_read_at: Optional[datetime] = None
    files_commit: Optional[str] = None

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "KbWatermark":
        """Create a KbWatermark from a database row dict."""
        return cls(
            kb_id=row.get("kb_id"),
            repo_name=row.get("repo_name"),
            branch=row.get("branch"),
            indexed_commit=row.get("indexed_commit"),
            pipeline_version=row.get("pipeline_version"),
            source_head=row.get("source_head"),
            status=row.get("status") or "ready",
            last_attempt_at=row.get("last_attempt_at"),
            last_success_at=row.get("last_success_at"),
            last_error=row.get("last_error"),
            updated_at=row.get("updated_at"),
            notes_done=row.get("notes_done"),
            notes_total=row.get("notes_total"),
            error_fingerprint=row.get("error_fingerprint"),
            error_streak=row.get("error_streak") or 0,
            wedged_since=row.get("wedged_since"),
            advisory=row.get("advisory"),
            headers_read_at=row.get("headers_read_at"),
            files_commit=row.get("files_commit"),
        )


@dataclass
class KnowledgeChunk:
    """A single heading-aware chunk of a note (slice 3, §5.1).

    In the chunk-granular model the dense vector lives on chunk rows
    (``knowledge_chunks``), not the note row. ``heading_path`` is the breadcrumb
    (``"Design > Storage > Chunking"``) prepended to the embed text; ``chunk_ix``
    is the 0-based position within the note. The raw ``embedding`` is not carried
    on the dataclass (mirrors KnowledgeRecord — vectors stay in the DB).
    """

    id: Optional[uuid.UUID] = None
    note_row: Optional[uuid.UUID] = None
    kb_id: Optional[uuid.UUID] = None
    chunk_ix: int = 0
    heading_path: Optional[str] = None
    content: str = ""
    embedding_version: Optional[str] = None
    created_at: Optional[datetime] = None

    @classmethod
    def from_row(cls, row: Dict[str, Any]) -> "KnowledgeChunk":
        """Create a KnowledgeChunk from a database row dict."""
        return cls(
            id=row.get("id"),
            note_row=row.get("note_row"),
            kb_id=row.get("kb_id"),
            chunk_ix=row.get("chunk_ix", 0),
            heading_path=row.get("heading_path"),
            content=row.get("content", ""),
            embedding_version=row.get("embedding_version"),
            created_at=row.get("created_at"),
        )


@dataclass
class GrepMatch:
    """One matched line from :meth:`KnowledgeStore.grep_notes` (spec WP7, D9).

    The lexical enumeration channel: a literal/regex hit an agent can act on by
    exact text, which stemmed full-text search cannot do for identifiers like
    ``sales_page_2026_09`` or a commit sha. ``line_no`` is 1-based within the
    note body; ``before``/``after`` are the surrounding context lines (their
    length is bounded by the caller's ``context`` argument, and can be shorter
    at a note's head/tail).
    """

    kb_id: uuid.UUID
    note_id: str
    title: str
    line_no: int
    line: str
    before: List[str]
    after: List[str]


def _link_rows(
    source_note_row: uuid.UUID,
    kb_id: uuid.UUID,
    source_id: str,
    targets: Iterable[Link | str],
    rel_type: str,
) -> list[tuple[Any, ...]]:
    source_id = str(source_id)[:NOTE_ID_MAX]
    rows = []
    seen = set()
    for target in targets:
        if isinstance(target, str):
            target = Link(target, False)
        # A dotted wiki name may turn out to be a note, even on a later write.
        spelling = (target.ref, target.markdown)
        if spelling in seen or (target.markdown and not target.looks_like_note):
            continue
        seen.add(spelling)
        rows.append(
            (
                source_note_row,
                kb_id,
                source_id,
                target.ref[:NOTE_ID_MAX],
                rel_type,
                target.ref,
                target.markdown,
                target.key,
            )
        )
    return rows


def _file_key(link: Link) -> str:
    # Even a dangling reference must fit the B-tree key. Names always
    # compares the full spelling after this candidate lookup.
    key = link.key
    return (
        key
        if len(key.encode()) <= 2676
        else "." + hashlib.sha256(key.encode()).hexdigest()
    )


class FileNames(Names):
    """The same candidates as a move, but only indexed files can receive links."""

    def __init__(self, files: Iterable[str], other: Iterable[str], *, root: str):
        self.indexed = set(files)
        super().__init__([*self.indexed, *other], (), root=root)

    def path_of(self, ref: str, *, at: str, markdown: bool) -> str | None:
        path = super().path_of(ref, at=at, markdown=markdown)
        return path if path in self.indexed else None


def _file_links(
    path: str, targets: Iterable[Link | str], root_path: str, names: Names | None
) -> list[tuple]:
    rows = []
    seen = set()
    for link in targets:
        if isinstance(link, str):
            link = Link(link, False)
        key = (link.ref, link.markdown, link.label)
        if (
            key in seen
            or link.code
            or link.looks_like_note
            or not link.inside(path, root_path)
        ):
            continue
        seen.add(key)
        target = (
            names.path_of(link.ref, at=path, markdown=link.markdown) if names else None
        )
        rows.append((*key, _file_key(link), target))
    return rows


async def _write_file_links(
    conn: Any, kb_id: uuid.UUID, notes: dict[uuid.UUID, tuple[str, str, list[tuple]]]
) -> None:
    links = [(row, *link) for row, (_, _, targets) in notes.items() for link in targets]
    await conn.execute(
        """WITH removed AS (
               DELETE FROM knowledge_file_links WHERE source_note_row = ANY($1::uuid[])
           ), marked AS (
               INSERT INTO knowledge_file_link_notes (kb_id, note_row, blob_sha, path, target_key)
               SELECT $2, * FROM unnest($1::uuid[], $3::text[], $4::text[], $5::text[])
               ON CONFLICT (note_row) DO UPDATE SET blob_sha = EXCLUDED.blob_sha,
                   path = EXCLUDED.path, target_key = EXCLUDED.target_key
           )
           INSERT INTO knowledge_file_links
               (kb_id, source_note_row, target_ref, target_markdown, label,
                target_key, file_path, words)
           SELECT $2, * FROM unnest($6::uuid[], $7::text[], $8::boolean[],
                                    $9::text[], $10::text[], $11::text[], $12::text[])""",
        list(notes),
        kb_id,
        [sha for sha, _, _ in notes.values()],
        [path for _, path, _ in notes.values()],
        [_file_key(Link(path, False)) for _, path, _ in notes.values()],
        *(zip(*links) if links else ([], [], [], [], [], [])),
        [file_words(label) if label else None for _, _, _, label, _, _ in links],
    )


def _link_names(
    rows: Sequence[Any], changed: Iterable[str] | None, root_path: str
) -> tuple[Callable, list[str], list[str]]:
    """Build the lookup once and select references that could change."""
    by_id = {}
    changed_names = set(changed or ())
    keys = {Link(name, False).key for name in changed_names}
    for path, note_id, raw in rows:
        aliases = tuple(str(a) for a in as_list(json.loads(raw))) if raw else ()
        by_id[note_id] = Named(path, note_id, aliases)
        if path in changed_names or note_id in changed_names:
            changed_names.add(note_id)
            keys.update(Link(name, False).key for name in (path, note_id, *aliases))

    def resolve(links: Sequence[Any]) -> list[tuple[uuid.UUID, str]]:
        if not links:
            return []
        ids = {n.path: n.id for n in by_id.values()}
        names = Names(ids, by_id.values(), root=root_path)
        result = []
        for row_id, source, target, ref, markdown in links:
            if source not in by_id:
                continue
            path = names.path_of(ref, at=by_id[source].path, markdown=markdown)
            resolved = ids[path] if path else ref[:NOTE_ID_MAX]
            if resolved != target:
                result.append((row_id, resolved))
        return result

    return resolve, list(changed_names), list(keys)


class KnowledgeStore:
    """pgvector search index for project knowledge base.

    Provides write-through upserts and hybrid search (RRF over
    dense vector + sparse keyword + recency).
    """

    def __init__(self, db, embedding_service):
        """Initialize KnowledgeStore.

        Args:
            db: PostgresDB instance (async, with execute/fetch/fetchval/fetchrow)
            embedding_service: EmbeddingService for generating vectors
        """
        self.db = db
        self.embedding_service = embedding_service

    @staticmethod
    def _ttl_for_note_type(note_type: str) -> Optional[int]:
        """Initial TTL (loop cycles) for a new note of this type.

        ``None`` = durable (no countdown). See KB_TTL_BY_NOTE_TYPE.
        """
        return KB_TTL_BY_NOTE_TYPE.get(
            (note_type or "").strip().lower(), KB_TTL_DEFAULT
        )

    @staticmethod
    def _content_hash(content: str) -> str:
        """SHA-256 hash of content for change detection."""
        return hashlib.sha256(content.encode()).hexdigest()

    @staticmethod
    def _prepare_embedding(embedding: Union[List[float], str]) -> List[float]:
        """Prepare embedding for asyncpg with pgvector codec.

        The pgvector asyncpg codec (registered via register_vector on
        connection init) expects List[float] or numpy arrays — not strings.
        If a string is passed (legacy), convert it back to a list.
        """
        if isinstance(embedding, list):
            return embedding
        if isinstance(embedding, str):
            # Legacy string format "[0.1,0.2,...]" — parse back to list
            cleaned = embedding.strip("[]")
            return [float(v) for v in cleaned.split(",") if v.strip()]
        return list(embedding)

    async def upsert_note(
        self,
        note_id: str,
        project_id: uuid.UUID,
        title: str,
        note_type: str,
        content: str,
        status: str = "active",
        confidence: Optional[str] = None,
        tags: Optional[List[str]] = None,
        keywords: Optional[List[str]] = None,
        job_id: Optional[uuid.UUID] = None,
        phase: Optional[int] = None,
        retrieval_messages: Optional[List[str]] = None,
        created_at: Optional[datetime] = None,
        modified_at: Optional[datetime] = None,
        priority: Optional[int] = 1,
        ready: Optional[bool] = None,
        ready_at: Optional[datetime] = None,
    ) -> uuid.UUID:
        """Upsert a note into the search index (write-through from Neo4j).

        Reuse a legacy note's vector only for the same content and model.

        Args:
            note_id: Note slug from Neo4j
            project_id: Project UUID
            title: Note title
            note_type: Note type
            content: Full note body
            status: Note status
            confidence: Confidence level
            tags: Tag list
            keywords: Keyword list
            job_id: Creating job UUID
            phase: Phase number
            retrieval_messages: Retrieval query strings
            created_at: Original creation timestamp
            modified_at: Last modification timestamp
            priority: Backlog rank — 0=high, 1=normal (default), 2=low. A
                non-binding label; see PRIORITY_RANKS in knowledge_graph.py.
                ``None`` means "unknown, leave it as-is" (project-backlog-
                pipeline task 3 fix round 1): callers that could not
                determine a note's current priority (e.g. a failed lookback
                in the Neo4j-enabled kb_update path) pass ``None`` rather
                than guessing — both SQL branches below ``COALESCE`` it
                against the row's own existing value, and only fall back to
                1 for a genuinely new row, which has no prior value to
                clobber in the first place.
            ready: Whether THIS write authorizes the ticket for dispatch.
                Tri-state, and the distinction is load-bearing (see
                ``knowledge_index.ready_at``, vector migration 0020):
                ``True`` stamps ``ready_at = now`` — the officer explicitly
                (re-)armed the ticket in this call; ``False`` clears it — he
                withdrew the authorization; ``None`` leaves it alone.
                Every write that merely happens to carry a ``ready`` tag in
                its tag list MUST pass ``None``. Bumping the timestamp on an
                ordinary content edit would re-arm a ticket that is already
                claimed, and the tick would dispatch a second job for work
                already in flight.
            ready_at: Canonical READY timestamp to project when ``ready`` is
                true. Callers that just committed the canonical note pass the
                timestamp parsed from that file so projection cannot create a
                second logical authorization generation. Falls back to the
                database clock for legacy callers.

        Returns:
            UUID of the upserted row
        """
        new_hash = self._content_hash(content)
        tags_list = tags or []
        keywords_list = keywords or []
        retrieval_list = retrieval_messages or []

        # Only the chunk worker can finish a note backed by a file.
        stamp = embedding_version_for_service(self.embedding_service)
        existing_hash = await self.db.fetchval(
            """
            SELECT content_hash FROM knowledge_index
            WHERE project_id = $1 AND note_id = $2
              AND (path IS NOT NULL OR embedding_version = $3)
            """,
            project_id,
            note_id,
            stamp,
        )

        if existing_hash == new_hash:
            # Content unchanged — update metadata only, skip embedding.
            # This is the branch a re-ready lands in: stamping `ready` on a
            # ticket touches tags and nothing else, so ready_at has to be
            # handled here or the officer's one re-arm action would be a no-op
            # and the ticket would stay parked forever.
            # priority = COALESCE($13, priority): this branch only ever runs
            # against a row that was just confirmed to exist (the
            # existing_hash lookup above), so a NULL $13 ("unknown, leave
            # unchanged") correctly falls back to the row's own current
            # value instead of overwriting it.
            row_id = await self.db.fetchval(
                """
                UPDATE knowledge_index
                SET title = $3, note_type = $4, derived_type = NULL,
                    status = $5, confidence = $6,
                    tags = $7, keywords = $8, job_id = $9, phase = $10,
                    retrieval_messages = $11, modified_at = $12,
                    indexed_at = NOW(), priority = COALESCE($13, priority),
                    ready_at = CASE
                        WHEN $14::boolean IS NULL THEN ready_at
                        WHEN $14::boolean THEN COALESCE($15, NOW())
                        ELSE NULL
                    END
                WHERE project_id = $1 AND note_id = $2
                RETURNING id
                """,
                project_id,
                note_id,
                title,
                note_type,
                status,
                confidence,
                tags_list,
                keywords_list,
                job_id,
                phase,
                retrieval_list,
                modified_at,
                priority,
                ready,
                ready_at,
            )
            logger.debug(f"Updated knowledge index (metadata only): {note_id}")
            return row_id

        # Embed content + retrieval messages together for better recall
        embed_text = content
        if retrieval_list:
            embed_text += "\n\n" + "\n".join(retrieval_list)

        embedding_raw = await self.embedding_service.embed(embed_text)
        embedding_vec = self._prepare_embedding(embedding_raw)

        # Build tsvector text from all searchable fields. Machine tags are
        # excluded: `category:researcher` is dispatch metadata, and a search for
        # "researcher" that surfaces every ticket in a pool buries the notes that
        # are actually about research. This is the only write path that puts tags
        # into search_doc at all (the reindexer indexes content alone), and only
        # on a content change — the metadata-only branch above leaves search_doc
        # untouched, so a row polluted before this landed stays polluted until
        # its content is edited or the vault is reindexed.
        search_text = " ".join(
            [
                title,
                content,
                " ".join(strip_machine_tags(tags_list)),
                " ".join(keywords_list),
                " ".join(retrieval_list),
            ]
        )

        # remaining_cycles is not written here: only a completed loop cycle
        # gives a note its TTL (age_moving_notes), and a note's countdown
        # survives its edits.
        #
        # priority is bound as $18 and referenced twice below, each with a
        # different COALESCE fallback: the VALUES list needs *some* concrete,
        # NOT-NULL value for a genuinely new row (nothing to preserve, so 1 —
        # DEFAULT_PRIORITY_RANK — is an honest default, not a guess), while
        # the ON CONFLICT branch is a real existing row and must fall back to
        # ITS current value, not 1, when $18 is NULL ("unknown, leave
        # unchanged"). Referencing EXCLUDED.priority there instead would be
        # wrong: it would already be the coalesced-to-1 VALUES-list result,
        # never NULL, so the "leave unchanged" case could never trigger.
        #
        # ready ($19) splits the same way for a different reason: a brand-new
        # row has no authorization to preserve, so NULL and False both mean
        # "not ready" there, while the ON CONFLICT branch must distinguish
        # them — NULL preserves an existing ready_at (this write said nothing
        # about readiness), False clears it (the officer withdrew it).
        row_id = await self.db.fetchval(
            """
            INSERT INTO knowledge_index (
                note_id, project_id, title, note_type, status, confidence,
                tags, keywords, job_id, phase, content, retrieval_messages,
                embedding, search_doc, created_at, modified_at, indexed_at,
                content_hash, priority, ready_at, embedding_version
            ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, $10, $11, $12,
                $13, to_tsvector('english', $14), $15, $16, NOW(),
                $17, COALESCE($18, 1),
                CASE WHEN $19::boolean THEN COALESCE($20, NOW()) ELSE NULL END, $21
            )
            ON CONFLICT (project_id, note_id) DO UPDATE SET
                title = EXCLUDED.title,
                note_type = EXCLUDED.note_type,
                derived_type = NULL,
                status = EXCLUDED.status,
                confidence = EXCLUDED.confidence,
                tags = EXCLUDED.tags,
                keywords = EXCLUDED.keywords,
                job_id = EXCLUDED.job_id,
                phase = EXCLUDED.phase,
                blob_sha = CASE WHEN knowledge_index.content IS NOT DISTINCT FROM EXCLUDED.content
                                     AND knowledge_index.title IS NOT DISTINCT FROM EXCLUDED.title
                                THEN knowledge_index.blob_sha END,
                content = EXCLUDED.content,
                retrieval_messages = EXCLUDED.retrieval_messages,
                embedding = EXCLUDED.embedding,
                embedding_version = CASE WHEN knowledge_index.path IS NULL
                                         THEN EXCLUDED.embedding_version END,
                search_doc = EXCLUDED.search_doc,
                modified_at = EXCLUDED.modified_at,
                indexed_at = NOW(),
                content_hash = EXCLUDED.content_hash,
                priority = COALESCE($18, knowledge_index.priority),
                ready_at = CASE
                    WHEN $19::boolean IS NULL THEN knowledge_index.ready_at
                    WHEN $19::boolean THEN COALESCE($20, NOW())
                    ELSE NULL
                END
            RETURNING id
            """,
            note_id,
            project_id,
            title,
            note_type,
            status,
            confidence,
            tags_list,
            keywords_list,
            job_id,
            phase,
            content,
            retrieval_list,
            embedding_vec,
            search_text,
            created_at,
            modified_at,
            new_hash,
            priority,
            ready,
            ready_at,
            stamp,
        )

        logger.debug(f"Upserted knowledge index: {note_id} (new embedding)")
        return row_id

    async def delete_pathless_note(self, project_id: uuid.UUID, note_id: str) -> bool:
        """Delete a legacy born-pathless row (no file backs it) by note id.

        The purge's cleanup of the index-only era. A row with a ``path`` is
        the sweep's to manage by ``(kb_id, path)``: dropping it by note id
        while its file is still on the branch only gets it resurrected.
        """
        result = await self.db.fetchval(
            """
            DELETE FROM knowledge_index
            WHERE project_id = $1 AND note_id = $2 AND path IS NULL
            RETURNING id
            """,
            project_id,
            note_id,
        )
        return result is not None

    async def delete_note(self, project_id: uuid.UUID, note_id: str) -> bool:
        """Delete a note from the search index.

        Args:
            project_id: Project UUID
            note_id: Note slug

        Returns:
            True if a row was deleted
        """
        result = await self.db.fetchval(
            """
            DELETE FROM knowledge_index
            WHERE project_id = $1 AND note_id = $2
            RETURNING id
            """,
            project_id,
            note_id,
        )
        return result is not None

    async def get_note_revisions(
        self,
        project_id: uuid.UUID,
        note_id: str,
        limit: int = 20,
    ) -> List[Dict[str, Any]]:
        """What a trigger kept of a note before it was changed or deleted.

        The text of a note with a file is in Git: a change of it leaves nothing
        here, and a delete (or another id for the file) only what it was called
        and where it was, with ``content`` None. A note without a file keeps
        its old text here, for a change as well. Newest first, each with its
        ``action`` ('update'|'delete'), ``changed_at`` and, for a change,
        ``replaced_by_job_id``.

        Args:
            project_id: Project UUID
            note_id: Note slug
            limit: Max revisions returned (newest first)

        Returns:
            List of revision dicts, most recent change first
        """
        rows = await self.db.fetch(
            """
            SELECT id, project_id, note_id, title, note_type, status,
                   confidence, tags, keywords, job_id, phase, content,
                   created_at, modified_at, action, replaced_by_job_id,
                   changed_at
            FROM knowledge_note_revisions
            WHERE project_id = $1 AND note_id = $2
            ORDER BY changed_at DESC
            LIMIT $3
            """,
            project_id,
            note_id,
            limit,
        )
        return [
            {
                "id": r["id"],
                "note_id": r["note_id"],
                "project_id": r["project_id"],
                "title": r["title"],
                "note_type": r["note_type"],
                "status": r["status"],
                "confidence": r["confidence"],
                "tags": r["tags"] or [],
                "keywords": r["keywords"] or [],
                "job_id": r["job_id"],
                "phase": r["phase"],
                "content": r["content"],
                "created_at": r["created_at"],
                "modified_at": r["modified_at"],
                "action": r["action"],
                "replaced_by_job_id": r["replaced_by_job_id"],
                "changed_at": r["changed_at"],
            }
            for r in rows
        ]

    # =========================================================================
    # Chunk-granular index — OKF files-canonical KB slice 3 (§5.1)
    #
    # Inert persistence primitives: the git-tree reindexer (PR3) writes these and
    # the retrieval cutover (PR4) reads them. Nothing in the running system calls
    # them yet — the schema (0008_kb_index_chunking.sql) and this surface land
    # together so PR3/PR4 are pure query code.
    # =========================================================================

    async def get_watermark(self, kb_id: uuid.UUID) -> Optional[KbWatermark]:
        """The index watermark for a KB, or ``None`` if never indexed.

        PR3 reads this to learn the commit the index was built as-of, then diffs
        the repo HEAD against it.
        """
        row = await self.db.fetchrow(
            "SELECT * FROM kb_index_watermark WHERE kb_id = $1",
            kb_id,
        )
        return KbWatermark.from_row(dict(row)) if row else None

    @asynccontextmanager
    async def try_reindex_lock(self, kb_id: uuid.UUID):
        """Claim a cross-replica session lock for one KB reindex run.

        The orchestrator already serializes runs inside one process. This lock
        closes the remaining HA race where an operator request reaches a
        different replica while the leader sweeper is rebuilding the same KB.
        It is deliberately a non-blocking claim: callers can report
        ``already-indexing`` instead of tying up a request or sweep worker.
        """
        lock_key = self._reindex_lock_key(kb_id)
        async with self.db.acquire() as conn:
            claimed = bool(
                await conn.fetchval("SELECT pg_try_advisory_lock($1)", lock_key)
            )
            try:
                yield claimed
            finally:
                if claimed:
                    await conn.fetchval("SELECT pg_advisory_unlock($1)", lock_key)

    @asynccontextmanager
    async def reindex_lock(self, kb_id: uuid.UUID):
        """Wait for exclusive ownership of one KB's disposable index.

        Reindex requests use :meth:`try_reindex_lock` so an API request or
        sweep never queues behind another replica. Destructive lifecycle work
        is different: datasource deletion must wait for an in-flight rebuild
        to finish before removing the final vector rows. Both contexts derive
        the same session advisory-lock key, so they coordinate across
        orchestrator replicas as well as within one process.
        """
        lock_key = self._reindex_lock_key(kb_id)
        async with self.db.acquire() as conn:
            await conn.fetchval("SELECT pg_advisory_lock($1)", lock_key)
            try:
                # Destructive callers must reuse this connection for their
                # vector transaction. Acquiring a second pool connection while
                # holding the session lock deadlocks when the pool size is one.
                yield conn
            finally:
                await conn.fetchval("SELECT pg_advisory_unlock($1)", lock_key)

    @staticmethod
    def _reindex_lock_key(kb_id: uuid.UUID) -> int:
        """Stable signed bigint key shared by reindex and deletion claims."""
        return int.from_bytes(
            hashlib.sha256(kb_id.bytes).digest()[:8], "big", signed=True
        )

    @staticmethod
    def _converge_lock_key(kb_id: uuid.UUID) -> int:
        """Advisory-lock key for the KB convergence pass — distinct from the
        reindex key on purpose: a converge run is minutes of aux-LLM time,
        and holding the *reindex* lock that long would defer every inline
        index in the project (``deferred:reindex-running``)."""
        return int.from_bytes(
            hashlib.sha256(kb_id.bytes + b":converge").digest()[:8],
            "big",
            signed=True,
        )

    @asynccontextmanager
    async def try_converge_lock(self, kb_id: uuid.UUID):
        """Non-blocking claim of the per-KB convergence lock (kb_gardening G4).

        Yields True when this caller is the single consolidator for the KB
        right now, False when another pass (another fan-out member, another
        replica) holds it — the caller then skips its run; the stale queue is
        still there next time. Session-scoped like the reindex lock, so it
        coordinates across orchestrator replicas and agent pods alike.
        """
        lock_key = self._converge_lock_key(kb_id)
        async with self.db.acquire() as conn:
            claimed = bool(
                await conn.fetchval("SELECT pg_try_advisory_lock($1)", lock_key)
            )
            try:
                yield claimed
            finally:
                if claimed:
                    await conn.fetchval("SELECT pg_advisory_unlock($1)", lock_key)

    async def upsert_watermark(
        self,
        kb_id: uuid.UUID,
        repo_name: Optional[str],
        branch: Optional[str],
        indexed_commit: Optional[str],
        pipeline_version: Optional[str],
        *,
        source_head: Optional[str] = None,
        status: str = "ready",
        last_error: Optional[str] = None,
        advisory: Optional[str] = None,
    ) -> None:
        """Record (or advance) the as-of commit for a KB's index.

        The as-of commit advances only at the END of a reindex, after every
        changed row is written, so an interrupted run leaves the old commit and
        the next run re-diffs from there (per-row ``blob_sha`` skips the
        already-current rows).

        A *rebuild* also calls this once up front, with ``indexed_commit`` left
        at its previous value and ``status='indexing'``, purely to record the
        ``pipeline_version`` it is rebuilding to. That write is what makes the
        rebuild resumable: the version is the flag the next run reads to decide
        whether to force a full pass, and recording it only on success meant an
        interrupted rebuild always started over (see
        :meth:`clear_note_stamps`). Because it never carries the new commit, the
        "a failed run must not advance the index" invariant is unchanged — but
        assert it on ``indexed_commit``, not on this method's call count.

        The ``::varchar`` casts on $4/$6 are load-bearing, not decoration. Both
        parameters feed ``VARCHAR(64)`` columns *and* appear inside
        ``COALESCE($6, $4)``. Left uncast, that COALESCE has two untyped
        arguments, so Postgres resolves it to its preferred unknown type
        ``text`` and records $4 as ``text``; the direct ``indexed_commit = $4``
        then wants ``character varying`` and the whole statement is rejected at
        parse time with ``inconsistent types deduced for parameter $4``. That
        killed *every* watermark write — the reindex wrote all its rows and then
        died on this last statement, so ``indexed_commit`` never advanced and
        each run re-embedded the whole vault
        (knowledge-history/done/kb_reindex_watermark_never_advances.md). Casting at every
        occurrence pins both parameters to the column type regardless of which
        use Postgres resolves first. ``::varchar`` (unqualified) rather than
        ``::varchar(64)`` deliberately: a cast to a length-qualified type
        silently truncates, whereas assignment to the column keeps its length
        check and errors loudly on an over-long commit id.
        ``set_watermark_status`` below needs no such cast — its COALESCE's
        second argument is a column, which pins the type on its own.

        ``advisory`` (migration 0022) is a line for conditions that were
        skipped rather than failed (spec H2, e.g. duplicate note ids). Like the
        wedge fields it is only *replaced* on a ``ready`` write (final review,
        M1). The same resumable-rebuild call that must not reset the streak
        passes no ``advisory`` at all, so an unconditional ``advisory = $9``
        blanked the last sweep's "1 note skipped (duplicate id)" line the
        moment a rebuild started — deleting exactly the explanation a reader
        needs for the note that is missing from the index. The INSERT branch
        keeps the plain ``$9``: there is no prior row to preserve.

        This method is also the wedge detector's reset, but only when ``status`` is
        ``'ready'``: that clears ``error_fingerprint``/``error_streak``/
        ``wedged_since``, because reaching a ``ready`` write means the run
        finished far enough to advance the watermark, which is not the "same
        failure repeating" state ``set_watermark_status`` tracks. A
        resumable-rebuild caller (``kb_reindex.py``) also calls this with
        ``status="indexing"`` up front, purely to record ``pipeline_version``
        before re-diffing — that write must NOT reset the streak, or a
        mid-rebuild wedge would be silently wiped every time the rebuild
        resumes (Controller addendum, S0 re-review 2026-09-04; same reset
        class the S0 review caught in ``set_watermark_status``).
        """
        await self.db.execute(
            """
            INSERT INTO kb_index_watermark
                (kb_id, repo_name, branch, indexed_commit, pipeline_version,
                 source_head, status, last_attempt_at, last_success_at,
                 last_error, updated_at, advisory)
            VALUES ($1, $2, $3, $4::varchar, $5,
                    COALESCE($6::varchar, $4::varchar), $7, NOW(),
                    CASE WHEN $7 = 'ready' THEN NOW() ELSE NULL END, $8, NOW(), $9)
            ON CONFLICT (kb_id) DO UPDATE
               SET repo_name = $2,
                   branch = $3,
                   indexed_commit = $4::varchar,
                   pipeline_version = $5,
                   source_head = COALESCE($6::varchar, $4::varchar),
                   status = $7,
                   last_attempt_at = NOW(),
                   last_success_at = CASE
                       WHEN $7 = 'ready' THEN NOW()
                       ELSE kb_index_watermark.last_success_at
                   END,
                   last_error = $8,
                   updated_at = NOW(),
                   advisory = CASE
                       WHEN $7 = 'ready' THEN $9
                       ELSE kb_index_watermark.advisory
                   END,
                   error_fingerprint = CASE
                       WHEN $7 = 'ready' THEN NULL
                       ELSE kb_index_watermark.error_fingerprint
                   END,
                   error_streak = CASE
                       WHEN $7 = 'ready' THEN 0
                       ELSE kb_index_watermark.error_streak
                   END,
                   wedged_since = CASE
                       WHEN $7 = 'ready' THEN NULL
                       ELSE kb_index_watermark.wedged_since
                   END
            """,
            kb_id,
            repo_name,
            branch,
            indexed_commit,
            pipeline_version,
            source_head,
            status,
            last_error,
            advisory,
        )

    async def set_watermark_status(
        self,
        kb_id: uuid.UUID,
        status: str,
        *,
        source_head: Optional[str] = None,
        last_error: Optional[str] = None,
        repo_name: Optional[str] = None,
        branch: Optional[str] = None,
        error_fingerprint: Optional[str] = None,
        conn: Any = None,
    ) -> None:
        """Record an index attempt without advancing ``indexed_commit``.

        Also the wedge detector's streak arithmetic (migration 0022, spec
        WP3/H3): a ``partial`` run whose ``error_fingerprint`` matches the row
        already on file is the *same* failure repeating, so the streak
        increments and ``wedged_since`` stamps the first time it crosses
        ``WEDGE_STREAK_THRESHOLD``; a different fingerprint starts a new
        streak at 1. Per spec H3 the three wedge fields reset ONLY on
        ``ready`` or a fingerprint change — every other status (``indexing``,
        ``failed``, ``pending``, ...) leaves them untouched. This matters
        because ``kb_reindex.py`` writes an ``indexing`` status at the start
        of every sweep, before that sweep's own terminal write; an earlier
        version reset the streak on any non-``partial`` status, so that
        ``indexing`` write silently wiped the streak every single run and the
        counter could never reach the threshold. All of this is computed
        inside the statement so two concurrent sweeps can't race the counter
        with a read-modify-write in Python.
        """
        executor = conn if conn is not None else self.db
        await executor.execute(
            """
            INSERT INTO kb_index_watermark
                (kb_id, repo_name, branch, source_head, status,
                 last_attempt_at, last_error, updated_at,
                 error_fingerprint, error_streak, wedged_since)
            VALUES ($1, $2, $3, $4, $5, NOW(), $6, NOW(),
                    CASE WHEN $5 = 'partial' THEN $7 ELSE NULL END,
                    CASE WHEN $5 = 'partial' THEN 1 ELSE 0 END, NULL)
            ON CONFLICT (kb_id) DO UPDATE
               SET repo_name = COALESCE($2, kb_index_watermark.repo_name),
                   branch = COALESCE($3, kb_index_watermark.branch),
                   source_head = COALESCE($4, kb_index_watermark.source_head),
                   status = $5,
                   last_attempt_at = NOW(),
                   last_error = $6,
                   updated_at = NOW(),
                   error_fingerprint = CASE
                       WHEN $5 = 'ready' THEN NULL
                       WHEN $5 = 'partial' THEN $7
                       ELSE kb_index_watermark.error_fingerprint END,
                   error_streak = CASE
                       WHEN $5 = 'ready' THEN 0
                       WHEN $5 = 'partial'
                            AND $7 IS NOT DISTINCT FROM kb_index_watermark.error_fingerprint
                           THEN kb_index_watermark.error_streak + 1
                       WHEN $5 = 'partial' THEN 1
                       ELSE kb_index_watermark.error_streak END,
                   wedged_since = CASE
                       WHEN $5 = 'ready' THEN NULL
                       WHEN $5 = 'partial'
                            AND $7 IS NOT DISTINCT FROM kb_index_watermark.error_fingerprint
                            AND kb_index_watermark.error_streak + 1 >= $8
                           THEN COALESCE(kb_index_watermark.wedged_since, NOW())
                       WHEN $5 = 'partial' THEN NULL
                       ELSE kb_index_watermark.wedged_since END
            """,
            kb_id,
            repo_name,
            branch,
            source_head,
            status,
            last_error,
            error_fingerprint,
            WEDGE_STREAK_THRESHOLD,
        )

    async def update_index_progress(
        self,
        kb_id: uuid.UUID,
        notes_done: int,
        notes_total: Optional[int] = None,
        *,
        conn: Any = None,
    ) -> None:
        """Update the current run's progress counters on an existing watermark row.

        Cockpit renders a determinate progress bar from ``notes_done``/``notes_total``
        while a KB indexes. This is a deliberately narrow UPDATE: it never creates a
        row and never touches ``status``/``indexed_commit`` (the status writers own
        those), so a stray progress write can neither resurrect a deleted KB nor
        advance the as-of commit. ``notes_total`` is only overwritten when provided.
        """
        executor = conn if conn is not None else self.db
        await executor.execute(
            """
            UPDATE kb_index_watermark
               SET notes_done = $2,
                   notes_total = COALESCE($3, notes_total),
                   updated_at = NOW()
             WHERE kb_id = $1
            """,
            kb_id,
            notes_done,
            notes_total,
        )

    async def delete_kb_index(self, kb_id: uuid.UUID, *, conn: Any = None) -> None:
        """Delete one disposable KB index; chunk/link rows cascade.

        ``conn`` is supplied by :meth:`reindex_lock` for coordinated datasource
        deletion so the session advisory lock and cleanup transaction share one
        pool connection. Standalone callers retain the normal acquire path.
        """

        async def delete_with_connection(active_conn: Any) -> None:
            async with active_conn.transaction():
                await active_conn.execute(
                    "DELETE FROM knowledge_index WHERE kb_id = $1",
                    kb_id,
                )
                await active_conn.execute(
                    "DELETE FROM kb_index_watermark WHERE kb_id = $1",
                    kb_id,
                )

        if conn is not None:
            await delete_with_connection(conn)
            return

        async with self.db.acquire() as acquired_conn:
            await delete_with_connection(acquired_conn)

    async def get_indexed_blob_shas(self, kb_id: uuid.UUID) -> Dict[str, str]:
        """``{path: blob_sha}`` for every indexed note in a KB.

        The tree-diff reindexer (PR3) compares this against the git tree's
        ``{path: blob_sha}`` map to decide which notes changed, were added, or were
        removed — the per-row self-heal that makes interrupted re-runs cheap.
        """
        rows = await self.db.fetch(
            """
            SELECT path, blob_sha FROM knowledge_index
            WHERE kb_id = $1 AND path IS NOT NULL
            """,
            kb_id,
        )
        return {r["path"]: r["blob_sha"] for r in rows}

    async def adopt_legacy_row(
        self,
        kb_id: uuid.UUID,
        note_id: str,
        path: str,
        *,
        movable_paths: Optional[List[str]] = None,
        conn: Any = None,
    ) -> Optional[uuid.UUID]:
        """Claim a pre-slice-3 row or move a stable note id to its new path.

        Legacy rows (written by the DB-first ``upsert_note`` path) carry
        ``(project_id, note_id)`` but no ``path``. A reindex INSERT for the same
        slug would violate ``uq_knowledge_project_note`` — an arbiter
        ``ON CONFLICT (kb_id, path)`` can't absorb a conflict on a *different*
        unique constraint. So the reindexer first adopts: set ``kb_id`` + ``path``
        on the pathless row (project-scoped KB: ``project_id`` doubles as the kb
        id), after which :meth:`upsert_kb_note` hits the ``(kb_id, path)`` arbiter
        normally.

        The same identity-first update also handles a Git rename whose OKF
        frontmatter keeps the same ``id`` when the old path is in this run's
        deletion set: move that existing row before the path-keyed upsert,
        otherwise the old row still owns the unique ``(project_id, note_id)``
        key and the first rename pass fails. Requiring an explicitly movable old
        path prevents a second file with a duplicate frontmatter id from
        stealing the still-canonical row. The destination guard likewise leaves
        path replacement/collision handling to the normal path-keyed upsert.
        Returns the adopted/moved row id, or ``None`` when no row was eligible.
        """
        movable_paths = movable_paths or []
        return await (conn or self.db).fetchval(
            """
            UPDATE knowledge_index AS note
            SET kb_id = $1, path = $3
            WHERE note.project_id = $1
              AND note.note_id = $2
              AND note.path IS DISTINCT FROM $3
              AND (note.path IS NULL OR note.path = ANY($4::text[]))
              AND NOT EXISTS (
                  SELECT 1
                  FROM knowledge_index AS destination
                  WHERE destination.kb_id = $1
                    AND destination.path = $3
                    AND destination.id <> note.id
              )
            RETURNING note.id
            """,
            kb_id,
            note_id,
            path,
            movable_paths,
        )

    async def find_note_id_owner(
        self,
        kb_id: uuid.UUID,
        note_id: str,
    ) -> Optional[Dict[str, Any]]:
        """The row that currently owns ``(project_id, note_id)``, if any.

        A writer can adopt its path after a push, and a delete needs to
        know whether it has the version the row is about to record.
        """
        row = await self.db.fetchrow(
            """
            SELECT id, path, status, indexed_at, blob_sha
              FROM knowledge_index
             WHERE project_id = $1 AND note_id = $2
             LIMIT 1
            """,
            kb_id,
            note_id,
        )
        return dict(row) if row else None

    async def upsert_kb_note(
        self,
        kb_id: uuid.UUID,
        note_id: str,
        path: str,
        title: str,
        note_type: str,
        content: str,
        blob_sha: Optional[str],
        embedding_version: Optional[str],
        *,
        status: str = "active",
        confidence: Optional[str] = None,
        tags: Optional[List[str]] = None,
        keywords: Optional[List[str]] = None,
        retrieval_messages: Optional[List[str]] = None,
        superseded_by: Optional[str] = None,
        invalidated_at: Optional[datetime] = None,
        job_id: Optional[uuid.UUID] = None,
        phase: Optional[int] = None,
        created_at: Optional[datetime] = None,
        modified_at: Optional[datetime] = None,
        priority: Optional[int] = 1,
        ready_at: Optional[datetime] = None,
        description: Optional[str] = None,
        derived_type: Optional[str] = None,
        properties: Optional[Dict[str, Any]] = None,
        body_line: Optional[int] = None,
        changed_at: Optional[datetime] = None,
        conn: Any = None,
    ) -> uuid.UUID:
        """Upsert a note-level row keyed by ``(kb_id, path)``.

        The metadata half of a reindex write — the dense vectors live on
        ``knowledge_chunks`` (see :meth:`replace_note_chunks`), so this INSERT never
        touches the ``embedding`` column. It does write ``search_doc``: that is the
        *note-level* sparse index the orchestrator's ``/knowledge/search`` endpoint
        queries, and it is separate from the chunk-level arm ``kb_search`` uses.
        Without it here, a vault seeded by pushing files indexes fine and stays
        invisible to note-level search — the agent finds it, a human browsing the
        cockpit does not. It is one step of :meth:`store_note_text`; the row
        also carries ``project_id = kb_id`` so legacy project-scoped queries keep
        working through the transition. ``priority`` is the backlog rank parsed
        by ``note_fields`` from frontmatter (0=high/1=normal/2=low) — this is
        the file-edit path onto ``knowledge_index.priority``, the counterpart to
        :meth:`upsert_note`'s agent-write path.

        ``priority=None`` means "the file had no ``priority:`` line, leave
        the stored rank as-is" (fix round 2, Finding 3) — the counterpart to
        :meth:`upsert_note`'s own sentinel. Every pre-existing note lacks
        that line, and this runs on every merge and via the sweeper, so
        writing a concrete default here on every reindex would silently
        overwrite any priority set through the agent-write path. Both
        ``COALESCE``s below fall back to the row's existing value on
        conflict, and to 1 only for a genuinely new row (nothing to
        preserve there).

        ``ready_at`` follows the same sentinel, and for a sharper reason. It
        is an ABSOLUTE timestamp here, not the action flag
        :meth:`upsert_note` takes: a file replay is not an authorization
        event, it is a replay of one that already happened, so the value
        comes off the frontmatter rather than the clock. ``None`` means the
        file had no stamp. Keep a grant only while the ready tag remains.
        Stamping ``now()`` here instead would re-arm every ready ticket in
        the vault on the next reindex and re-dispatch work already done.

        ``retrieval_messages`` takes the same sentinel too, for a third
        reason again: OKF frontmatter has no ``retrieval_messages:`` field
        (:func:`_render_note_md` never emits one), so a reindex has no
        opinion of its own. ``None`` means "leave the stored value alone" —
        the counterpart to :meth:`upsert_note`'s own agent-write path, and
        the only way a value set through the inline materialize call
        (Slice A) survives the very next sweep instead of being wiped back
        to empty.

        ``job_id`` and ``phase`` take the same sentinel, for the sharpest
        version of the reason yet: the note file cannot carry either (OKF
        frontmatter has no job or phase field), so the *sweep* — which
        re-indexes notes it did not write — has no opinion and passed None,
        while this statement wrote both unconditionally. Every note therefore
        lost its provenance on the first sweep after it was written. That
        matters because ``job_id`` backs a shipped filter:
        :meth:`list_notes` builds a real ``job_id = $n`` WHERE clause behind
        ``kb_list(job_id=...)``, so a NULLed column is the difference between
        "which notes did job X write?" answering and answering nothing.
        ``None`` now means "leave the stored value alone"; only the inline
        materialize call, which knows the writing job, has a value to set.
        ``phase`` gets the sentinel too even though nothing supplies one yet —
        it costs one line and it is what stops the next writer's value from
        being swept away the same way.

        ``modified_at`` takes the sentinel too. It orders the search
        function's recency arm — a bare ``ORDER BY ki.modified_at DESC``
        (vector_schema_current.sql), with no ``NULLS LAST`` — and a file with
        no ``modified:`` line has no opinion about it, so a replay must leave
        the stored value alone rather than blank it. Blanking is worse than
        it sounds: Postgres sorts NULLs FIRST under ``DESC``, so a NULLed row
        does not drop to the bottom of that arm, it jumps to the top of it.
        ``created_at`` needs no sentinel for the opposite reason: it is
        absent from this branch entirely, which is what stops a second write
        from moving a note's creation time.

        ``remaining_cycles`` is not written: only a completed loop cycle gives
        a note its TTL (:func:`age_moving_notes`), and a reindex is a replay
        that must not reset a countdown.

        ``description`` is written on both branches with NO sentinel, unlike
        the fields above: the file's frontmatter is its only source, so a
        file without a ``description:`` line means the note has none, and the
        row must say so. It is what lets ``kb_update`` carry an explicit
        description across the rewrite instead of re-deriving it from the
        body (:meth:`get_note_by_slug` reads it back).

        ``derived_type`` has no sentinel either: a file that names its type has
        none, so the first write with a ``type:`` line takes the mark away.
        ``properties``, the header as JSON, is the same: what the file says.

        ``changed_at`` counts when the file is another one than the row held;
        for the same file the known time stays. None: the sweep looks it up.

        Returns the row id (for the chunk FK).
        """
        content_hash = self._content_hash(content)
        # priority ($21) is referenced twice below with two different
        # COALESCE fallbacks, mirroring upsert_note's INSERT branch (see the
        # comment there): the VALUES list needs a concrete NOT-NULL value for
        # a genuinely new row (1 — nothing to preserve), while ON CONFLICT is
        # a real existing row and must fall back to ITS current value, not 1,
        # when $21 is NULL. That fallback deliberately references the raw
        # $21 parameter, not EXCLUDED.priority: EXCLUDED.priority is already
        # the VALUES-list's coalesced-to-1 result and can never itself be
        # NULL, so using it here would silently reintroduce the clobber.
        #
        # retrieval_messages ($11) gets the identical treatment for the same
        # reason, against the column's own empty-array default — ``TEXT[]
        # DEFAULT '{}'``, vector/0001_initial.sql:495 — rather than a
        # literal 1. The explicit ``::text[]`` casts are load-bearing: both
        # sides of a bare ``COALESCE($11, '{}')`` are otherwise untyped, and
        # Postgres's fallback type for an all-unknown COALESCE is scalar
        # ``text``, not ``text[]`` (this mock-based suite cannot catch that
        # mistake — it never executes real SQL).
        return await (conn or self.db).fetchval(
            """
            INSERT INTO knowledge_index
                (kb_id, project_id, note_id, path, title, note_type, content,
                 search_doc,
                 status, confidence, tags, keywords, retrieval_messages,
                 blob_sha, embedding_version, superseded_by, invalidated_at,
                 job_id, phase, content_hash, created_at, modified_at, indexed_at,
                 priority, ready_at, description, derived_type, properties,
                 body_line, changed_at)
            VALUES
                ($1, $1, $2, $3, $4, $5, $6,
                 to_tsvector('english', $6),
                 $7, $8, $9, $10, COALESCE($11::text[], '{}'::text[]),
                 $12, $13, $14, $15,
                 $16, $17, $18, $19, $20, NOW(),
                 COALESCE($21, 1), $22, $23, $24, $25::text::jsonb, $26, $27)
            ON CONFLICT (kb_id, path) WHERE kb_id IS NOT NULL AND path IS NOT NULL
            DO UPDATE SET
                note_id = $2, title = $4, note_type = $5, content = $6,
                status = $7, confidence = $8, tags = $9, keywords = $10,
                retrieval_messages = COALESCE($11::text[], knowledge_index.retrieval_messages),
                blob_sha = $12, embedding_version = $13,
                superseded_by = $14, invalidated_at = $15,
                job_id = COALESCE($16, knowledge_index.job_id),
                phase = COALESCE($17, knowledge_index.phase),
                content_hash = $18,
                modified_at = COALESCE($20, knowledge_index.modified_at),
                indexed_at = NOW(),
                search_doc = EXCLUDED.search_doc,
                priority = COALESCE($21, knowledge_index.priority),
                ready_at = CASE WHEN 'ready' = ANY(EXCLUDED.tags)
                                THEN COALESCE($22, knowledge_index.ready_at) END,
                description = $23,
                derived_type = $24,
                properties = EXCLUDED.properties,
                body_line = EXCLUDED.body_line,
                changed_at = CASE
                    WHEN knowledge_index.blob_sha IS DISTINCT FROM EXCLUDED.blob_sha
                    THEN EXCLUDED.changed_at
                    ELSE COALESCE(knowledge_index.changed_at, EXCLUDED.changed_at)
                END,
                embed_attempts = NULL, embed_after = NULL, embed_error = NULL
            RETURNING id
            """,
            kb_id,
            note_id,
            path,
            title,
            note_type,
            content,
            status,
            confidence,
            tags or [],
            keywords or [],
            retrieval_messages,
            blob_sha,
            embedding_version,
            superseded_by,
            invalidated_at,
            job_id,
            phase,
            content_hash,
            created_at,
            modified_at,
            priority,
            ready_at,
            description,
            derived_type,
            None if properties is None else json.dumps(properties),
            body_line,
            changed_at,
        )

    async def list_notes_without_properties(
        self, kb_id: uuid.UUID
    ) -> Dict[str, Optional[str]]:
        """``{path: blob_sha}`` of the notes whose header is not stored yet."""
        rows = await self.db.fetch(
            """
            SELECT path, blob_sha FROM knowledge_index
            WHERE kb_id = $1 AND path IS NOT NULL
              AND (properties IS NULL OR body_line IS NULL)
            """,
            kb_id,
        )
        return {r["path"]: r["blob_sha"] for r in rows}

    async def store_headers(
        self, kb_id: uuid.UUID, headers: List[Dict[str, Any]]
    ) -> None:
        """Store what the files of already indexed notes say in their headers.

        Each entry is ``note_fields`` with the ``path``, the ``blob_sha`` it was
        read from and the ``body_line``. A row that no longer holds that blob is left alone:
        whoever wrote it since has stored the new header. A date only fills a
        gap, because SRW may have changed the note since the file's date.
        """
        await self.db.execute(
            """
            UPDATE knowledge_index AS ki
               SET properties = v.properties::jsonb,
                   body_line = v.body_line,
                   title = v.title,
                   derived_type = v.derived_type,
                   created_at = COALESCE(ki.created_at, v.created_at),
                   modified_at = COALESCE(ki.modified_at, v.modified_at)
              FROM unnest($2::text[], $3::text[], $4::text[], $5::text[],
                          $6::text[], $7::timestamptz[], $8::timestamptz[],
                          $9::int[])
                   AS v(path, blob_sha, properties, title, derived_type,
                        created_at, modified_at, body_line)
             WHERE ki.kb_id = $1
               AND ki.path = v.path
               AND ki.blob_sha = v.blob_sha
            """,
            kb_id,
            [h["path"] for h in headers],
            [h["blob_sha"] for h in headers],
            [
                None if h["properties"] is None else json.dumps(h["properties"])
                for h in headers
            ],
            [h["title"] for h in headers],
            [h["derived_type"] for h in headers],
            [h["created_at"] for h in headers],
            [h["modified_at"] for h in headers],
            [h["body_line"] for h in headers],
        )

    async def mark_headers_read(self, kb_id: uuid.UUID) -> None:
        """Record that every row of this KB has its header."""
        await self.db.execute(
            "UPDATE kb_index_watermark SET headers_read_at = NOW(), "
            "types_derived_at = NOW() WHERE kb_id = $1",
            kb_id,
        )

    async def has_notes_without_body_line(self, kb_id: uuid.UUID) -> bool:
        """Whether some note was stored before ``body_line`` existed."""
        return bool(
            await self.db.fetchval(
                "SELECT EXISTS (SELECT 1 FROM knowledge_index "
                "WHERE kb_id = $1 AND path IS NOT NULL AND body_line IS NULL)",
                kb_id,
            )
        )

    async def store_body_line(
        self, kb_id: uuid.UUID, path: str, blob_sha: str, line: int
    ) -> None:
        """Say where the text begins in a file whose header says nothing else."""
        await self.db.execute(
            "UPDATE knowledge_index SET body_line = $4 "
            "WHERE kb_id = $1 AND path = $2 AND blob_sha = $3",
            kb_id,
            path,
            blob_sha,
            line,
        )

    async def has_notes_without_change_date(self, kb_id: uuid.UUID) -> bool:
        """Whether some note's last change is not known yet."""
        return bool(
            await self.db.fetchval(
                "SELECT EXISTS (SELECT 1 FROM knowledge_index "
                "WHERE kb_id = $1 AND path IS NOT NULL AND changed_at IS NULL)",
                kb_id,
            )
        )

    async def list_notes_without_change_date(
        self, kb_id: uuid.UUID
    ) -> Dict[str, Tuple[Optional[datetime], datetime]]:
        """``{path: (the date in its header, when it was indexed)}`` of those."""
        rows = await self.db.fetch(
            "SELECT path, modified_at, indexed_at FROM knowledge_index "
            "WHERE kb_id = $1 AND path IS NOT NULL AND changed_at IS NULL",
            kb_id,
        )
        return {r["path"]: (r["modified_at"], r["indexed_at"]) for r in rows}

    async def store_change_dates(
        self, kb_id: uuid.UUID, dates: Dict[str, datetime]
    ) -> None:
        """Fill in when notes last changed; a time that is known stays."""
        await self.db.execute(
            "UPDATE knowledge_index AS ki SET changed_at = v.changed_at "
            "FROM unnest($2::text[], $3::timestamptz[]) AS v(path, changed_at) "
            "WHERE ki.kb_id = $1 AND ki.path = v.path AND ki.changed_at IS NULL",
            kb_id,
            list(dates),
            list(dates.values()),
        )

    async def replace_skipped_files(
        self, kb_id: uuid.UUID, files: List[Tuple[str, str, str]]
    ) -> None:
        """Keep which files the last sweep could not take in as notes.

        Each entry is ``(path, blob_sha, reason)``; the reason is for people.
        """
        async with self.db.acquire() as conn, conn.transaction():
            await conn.execute(
                "DELETE FROM knowledge_skipped_files WHERE kb_id = $1", kb_id
            )
            await conn.executemany(
                "INSERT INTO knowledge_skipped_files (kb_id, path, blob_sha, reason) "
                "VALUES ($1, $2, $3, $4) ON CONFLICT (kb_id, path) DO NOTHING",
                [(kb_id, *entry) for entry in files],
            )

    async def indexed_files(
        self, kb_id: uuid.UUID
    ) -> dict[str, tuple[str, datetime | None]]:
        rows = await self.db.fetch(
            "SELECT path, blob_sha, changed_at FROM knowledge_files WHERE kb_id = $1",
            kb_id,
        )
        return {path: (sha, date) for path, sha, date in rows}

    async def excluded_file_names(self, kb_id: uuid.UUID) -> set[str]:
        rows = await self.db.fetch(
            "SELECT path FROM knowledge_file_exclusions WHERE kb_id = $1", kb_id
        )
        return {r[0] for r in rows}

    async def replace_files(
        self,
        kb_id: uuid.UUID,
        commit: str,
        files: dict[str, tuple[str, int | None, str]],
        dates: dict[str, datetime | None],
        *,
        root_path: str = "knowledge",
        other: Iterable[str] = (),
    ) -> None:
        """Publish the tree, resolved links and mark together under the sweep lock.

        A missing date key means history could not be read. An explicit None
        dates an older blob by the first time we saw it, even after a retry.
        """
        async with self.db.acquire() as conn, conn.transaction():
            await conn.execute(
                "DELETE FROM knowledge_files WHERE kb_id = $1 AND NOT (path = ANY($2::text[]))",
                kb_id,
                list(files),
            )
            if files:
                await conn.execute(
                    """INSERT INTO knowledge_files AS f
                           (kb_id, path, blob_sha, size, words, target_key, first_seen_at, changed_at)
                       SELECT $1, v.path, v.sha, COALESCE(v.size, old.size), v.words, v.key,
                              COALESCE(old.first_seen_at, now()),
                              CASE WHEN known THEN COALESCE(changed, old.first_seen_at, now())
                                   ELSE old.changed_at END
                       FROM unnest($2::text[], $3::text[], $4::bigint[], $5::text[],
                                   $6::text[], $7::timestamptz[], $8::boolean[])
                            AS v(path, sha, size, words, key, changed, known)
                       LEFT JOIN knowledge_files old
                         ON old.kb_id = $1 AND old.path = v.path AND old.blob_sha = v.sha
                       ON CONFLICT (kb_id, path) DO UPDATE
                       SET blob_sha = EXCLUDED.blob_sha, size = EXCLUDED.size,
                           words = EXCLUDED.words,
                           first_seen_at = EXCLUDED.first_seen_at, changed_at = EXCLUDED.changed_at
                       WHERE f.blob_sha <> EXCLUDED.blob_sha
                          OR (f.size IS NULL AND EXCLUDED.size IS NOT NULL)
                          OR (f.changed_at IS NULL AND EXCLUDED.changed_at IS NOT NULL)""",
                    kb_id,
                    list(files),
                    *zip(*files.values()),
                    [_file_key(Link(p, False)) for p in files],
                    [dates.get(p) for p in files],
                    [p in dates for p in files],
                )
            notes = await conn.fetch(
                "SELECT path FROM knowledge_file_link_notes WHERE kb_id = $1", kb_id
            )
            excluded = set(other).difference(r[0] for r in notes)
            await conn.execute(
                "DELETE FROM knowledge_file_exclusions WHERE kb_id = $1", kb_id
            )
            if excluded:
                await conn.execute(
                    """INSERT INTO knowledge_file_exclusions (kb_id, path, target_key)
                       SELECT $1, * FROM unnest($2::text[], $3::text[])""",
                    kb_id,
                    list(excluded),
                    [_file_key(Link(p, False)) for p in excluded],
                )
            await self.resolve_file_links(kb_id, root_path=root_path, conn=conn)
            await conn.execute(
                "UPDATE kb_index_watermark SET files_commit = $2 WHERE kb_id = $1",
                kb_id,
                commit,
            )

    async def resolve_file_links(
        self,
        kb_id: uuid.UUID,
        *,
        root_path: str = "knowledge",
        conn: Any = None,
        changed: Iterable[str] | None = None,
        pending: tuple[uuid.UUID, str, list[tuple]] | None = None,
    ) -> int:
        """Update incoming links to changed names and the pending note's own links.

        The sweep resolves the whole tree. A writer needs just the basenames
        in its links and any dotted note names it added or removed.
        """
        if conn is None:
            async with self.db.acquire() as own, own.transaction():
                return await self.resolve_file_links(
                    kb_id, root_path=root_path, conn=own, changed=changed
                )
        source, path, outgoing = pending or (None, None, [])
        affected = (
            None
            if changed is None
            else [key for p in changed if "." in (key := _file_key(Link(p, False)))]
        )
        if affected == [] and not outgoing:
            return 0
        while True:
            revision = await conn.fetchval(
                "SELECT file_link_revision FROM kb_index_watermark WHERE kb_id = $1",
                kb_id,
            )
            incoming = []
            if affected is None or affected:
                incoming = await conn.fetch(
                    """SELECT l.id, m.path, l.target_ref, l.target_markdown, l.file_path
                       FROM knowledge_file_links l JOIN knowledge_file_link_notes m
                         ON m.note_row = l.source_note_row
                       WHERE l.kb_id = $1 AND l.source_note_row IS DISTINCT FROM $2
                         AND ($3::text[] IS NULL OR l.target_key = ANY($3))""",
                    kb_id,
                    source,
                    affected,
                )
            changes = []
            if incoming or outgoing:
                keys = (
                    None
                    if affected is None
                    else [*affected, *(link[3] for link in outgoing)]
                )
                paths = await conn.fetch(
                    """SELECT path, true FROM knowledge_files WHERE kb_id = $1
                         AND ($2::text[] IS NULL OR target_key = ANY($2))
                       UNION ALL
                       SELECT path, false FROM knowledge_file_exclusions WHERE kb_id = $1
                         AND ($2::text[] IS NULL OR target_key = ANY($2))
                       UNION ALL
                       SELECT path, false FROM knowledge_file_link_notes WHERE kb_id = $1
                         AND ($2::text[] IS NULL OR target_key = ANY($2))
                         AND note_row IS DISTINCT FROM $3""",
                    kb_id,
                    keys,
                    source,
                )

                def resolve():
                    other = [p for p, indexed in paths if not indexed]
                    if path:
                        other.append(path)
                    names = FileNames(
                        (p for p, indexed in paths if indexed), other, root=root_path
                    )
                    updates = []
                    for row, at, ref, markdown, old in incoming:
                        target = names.path_of(ref, at=at, markdown=markdown)
                        if target != old:
                            updates.append((row, target))
                    new = [
                        (ref, md, label, key, names.path_of(ref, at=path, markdown=md))
                        for ref, md, label, key, _ in outgoing
                    ]
                    return updates, new

                changes, new = await asyncio.to_thread(resolve)

            # A writer can commit while the sweep is resolving thousands of
            # links, or vice versa. Publish only if the lookup is still current.
            if revision is not None and not await conn.fetchval(
                """UPDATE kb_index_watermark SET file_link_revision = file_link_revision + 1
                   WHERE kb_id = $1 AND file_link_revision = $2 RETURNING true""",
                kb_id,
                revision,
            ):
                continue
            if changes or outgoing:
                await self._lock_links(conn, kb_id)
            if outgoing:
                outgoing[:] = new
            if changes:
                await conn.execute(
                    """UPDATE knowledge_file_links l SET file_path = v.path
                       FROM unnest($1::uuid[], $2::text[]) AS v(id, path)
                       WHERE l.id = v.id""",
                    *zip(*changes),
                )
            return len(changes)

    async def has_unread_file_links(self, kb_id: uuid.UUID) -> bool:
        return await self.db.fetchval(
            """SELECT EXISTS (
                   SELECT 1 FROM knowledge_index n
                   LEFT JOIN knowledge_file_link_notes m ON m.note_row = n.id
                   WHERE n.kb_id = $1 AND n.path IS NOT NULL AND n.blob_sha IS NOT NULL
                     AND (m.blob_sha IS DISTINCT FROM n.blob_sha OR m.path IS DISTINCT FROM n.path))""",
            kb_id,
        )

    async def read_indexed_file_links(self, kb_id: uuid.UUID, names: Names) -> None:
        """Catch up after an older writer, without reading Git or touching vectors."""
        # On the first pass there is no need to look up marks we just wrote.
        has_marks = bool(
            await self.db.fetch(
                "SELECT 1 FROM knowledge_file_link_notes WHERE kb_id = $1 LIMIT 1",
                kb_id,
            )
        )
        after = ""
        while True:
            rows = await self.db.fetch(
                """WITH page AS MATERIALIZED (
                       SELECT id, path, blob_sha, content, properties FROM knowledge_index
                       WHERE kb_id = $1 AND path > $2 AND blob_sha IS NOT NULL
                       ORDER BY path LIMIT 200
                   ), marked AS MATERIALIZED (
                       SELECT note_row, path, blob_sha FROM knowledge_file_link_notes
                       WHERE $3 AND note_row = ANY(ARRAY(SELECT id FROM page))
                   )
                   SELECT p.id, p.path, p.blob_sha,
                          CASE WHEN m.note_row IS NULL THEN p.content END AS content,
                          CASE WHEN m.note_row IS NULL THEN p.properties::text END
                   FROM page p LEFT JOIN marked m
                     ON m.note_row = p.id AND m.path = p.path AND m.blob_sha = p.blob_sha
                   ORDER BY p.path""",
                kb_id,
                after,
                has_marks,
            )
            if not rows:
                return
            after = rows[-1]["path"]
            unread = [row for row in rows if row["content"] is not None]
            if not unread:
                continue

            def read():
                notes = {}
                for row, path, sha, body, properties in unread:
                    targets = body_links(body)
                    if properties:
                        targets.extend(property_links(json.loads(properties)))
                    notes[row] = (
                        sha,
                        path,
                        _file_links(path, targets, names.root, names),
                    )
                return notes

            notes = await asyncio.to_thread(read)
            # An inline edit may have replaced the text while we parsed it.
            async with self.db.acquire() as conn, conn.transaction():
                held = await conn.fetch(
                    """SELECT id, path, blob_sha FROM knowledge_index
                       WHERE kb_id = $1 AND id = ANY($2::uuid[]) FOR UPDATE""",
                    kb_id,
                    list(notes),
                )
                current = {
                    row: notes[row]
                    for row, path, sha in held
                    if notes[row][:2] == (sha, path)
                }
                if current:
                    await _write_file_links(conn, kb_id, current)

    async def store_note_text(
        self,
        *,
        kb_id: uuid.UUID,
        path: str,
        fields: Dict[str, Any],
        body: str,
        blob_sha: str,
        chunks: Sequence[Any],
        links: Sequence[Link | str],
        embedding_version: Optional[str],
        expected: Any = ANY_VERSION,
        movable_paths: Optional[List[str]] = None,
        retrieval_messages: Optional[List[str]] = None,
        job_id: Optional[uuid.UUID] = None,
        body_line: Optional[int] = None,
        changed_at: Optional[datetime] = None,
        keep_vectors: bool = True,
        root_path: str = "knowledge",
        file_names: Names | None = None,
    ) -> StoredNote:
        """Store everything about one note that needs no embedding server.

        Row, chunks and links in one transaction, so a reader sees the old
        note or the new one. The note can be read, listed and found by its
        words afterwards; :class:`orchestrator.services.kb_embedder.KbEmbedder`
        adds the vectors.

        ``blob_sha`` names the file the text is from. ``expected`` is the one
        the caller believes the row holds (None: no row): when it holds
        another, somebody stored a text since that the caller does not know,
        and nothing is written (``stored`` False, ``blob_sha`` the row's).

        A chunk keeps its vector while the text that was embedded for it is
        the same, so an edit costs one or two embeddings, not the note's. New
        chunks carry ``embedding_version`` without a vector: the search
        functions filter by it, and it is what lets the words be found.
        ``keep_vectors=False`` drops all of them.
        """
        file_links = await asyncio.to_thread(
            _file_links, path, links, root_path, file_names
        )
        async with self.db.acquire() as conn, conn.transaction():
            held = await conn.fetchrow(
                "SELECT blob_sha FROM knowledge_index "
                "WHERE kb_id = $1 AND path = $2 FOR UPDATE",
                kb_id,
                path,
            )
            held_sha = held["blob_sha"] if held else None
            if (
                expected is not ANY_VERSION
                and held_sha is not None
                and held_sha not in (expected, blob_sha)
            ):
                return StoredNote(stored=False, blob_sha=held_sha)
            if held and movable_paths:
                # The destination has a row already. Release its incoming id
                # before changing the destination, in the same transaction.
                await conn.execute(
                    "DELETE FROM knowledge_index WHERE kb_id = $1 AND note_id = $2 "
                    "AND path = ANY($3::text[]) AND path <> $4",
                    kb_id,
                    fields["note_id"],
                    movable_paths,
                    path,
                )
            await self.adopt_legacy_row(
                kb_id, fields["note_id"], path, movable_paths=movable_paths, conn=conn
            )
            before = await conn.fetchrow(
                "SELECT id, title, note_type, tags FROM knowledge_index "
                "WHERE kb_id = $1 AND path = $2 FOR UPDATE",
                kb_id,
                path,
            )
            old_chunks = []
            if before is not None:
                old_chunks = await conn.fetch(
                    "SELECT id, chunk_ix, heading_path, content, "
                    "embedding IS NOT NULL AND embedding_version = $2 AS embedded "
                    "FROM knowledge_chunks WHERE note_row = $1 ORDER BY chunk_ix",
                    before["id"],
                    embedding_version,
                )
            # Title, type and tags stand in the embedded text of every chunk.
            same_note = before is not None and (
                before["title"],
                before["note_type"],
                list(before["tags"] or []),
            ) == (fields["title"], fields["note_type"], list(fields["tags"]))
            reusable: Dict[Tuple[Optional[str], str], List[Any]] = {}
            if same_note and keep_vectors:
                for chunk in old_chunks:
                    if chunk["embedded"]:
                        key = (chunk["heading_path"], chunk["content"])
                        reusable.setdefault(key, []).append(chunk)
            kept: List[Tuple[uuid.UUID, int, int]] = []
            added = []
            for chunk in chunks:
                same = reusable.get((chunk.heading_path, chunk.content))
                if same:
                    old = same.pop(0)
                    kept.append((old["id"], old["chunk_ix"], chunk.chunk_ix))
                else:
                    added.append(chunk)
            embedded = embedding_version is not None and not added

            note_row = await self.upsert_kb_note(
                kb_id=kb_id,
                note_id=fields["note_id"],
                path=path,
                title=fields["title"],
                note_type=fields["note_type"],
                content=body,
                blob_sha=blob_sha,
                embedding_version=embedding_version if embedded else None,
                status=fields["status"],
                confidence=fields["confidence"],
                tags=fields["tags"],
                keywords=fields["keywords"],
                retrieval_messages=retrieval_messages,
                superseded_by=fields["superseded_by"],
                job_id=job_id,
                priority=fields["priority"],
                created_at=fields["created_at"],
                modified_at=fields["modified_at"],
                ready_at=fields["ready_at"],
                description=fields["description"],
                derived_type=fields["derived_type"],
                properties=fields["properties"],
                body_line=body_line,
                changed_at=changed_at,
                conn=conn,
            )
            await conn.execute(
                "DELETE FROM knowledge_skipped_files WHERE kb_id = $1 AND path = $2",
                kb_id,
                path,
            )
            keep_ids = [row_id for row_id, _, _ in kept]
            if len(keep_ids) < len(old_chunks):
                await conn.execute(
                    "DELETE FROM knowledge_chunks "
                    "WHERE note_row = $1 AND NOT (id = ANY($2::uuid[]))",
                    note_row,
                    keep_ids,
                )
            moved = [(row_id, new) for row_id, old, new in kept if old != new]
            if moved:
                # Out of the way first: (note_row, chunk_ix) is unique.
                await conn.execute(
                    "UPDATE knowledge_chunks SET chunk_ix = -1 - chunk_ix "
                    "WHERE id = ANY($1::uuid[])",
                    [row_id for row_id, _ in moved],
                )
                await conn.execute(
                    "UPDATE knowledge_chunks AS c SET chunk_ix = v.chunk_ix "
                    "FROM unnest($1::uuid[], $2::int[]) AS v(id, chunk_ix) "
                    "WHERE c.id = v.id",
                    [row_id for row_id, _ in moved],
                    [new for _, new in moved],
                )
            if added:
                await conn.executemany(
                    """
                    INSERT INTO knowledge_chunks
                        (note_row, kb_id, chunk_ix, heading_path, content,
                         search_doc, embedding_version)
                    VALUES ($1, $2, $3, $4, $5, to_tsvector('english', $5), $6)
                    """,
                    [
                        (
                            note_row,
                            kb_id,
                            chunk.chunk_ix,
                            chunk.heading_path,
                            chunk.content,
                            embedding_version,
                        )
                        for chunk in added
                    ],
                )
            elif len(keep_ids) < len(old_chunks):
                await self._store_centroid(conn, note_row)
            await self.replace_note_links(
                source_note_row=note_row,
                kb_id=kb_id,
                source_id=fields["note_id"],
                targets=(
                    link
                    for link in links
                    if isinstance(link, str) or link.inside(path, root_path)
                ),
                conn=conn,
            )
            if file_names is None:
                changed = list(movable_paths or ())
                if held is None:
                    changed.append(path)
                await self.resolve_file_links(
                    kb_id,
                    root_path=root_path,
                    conn=conn,
                    changed=changed,
                    pending=(note_row, path, file_links),
                )
            await _write_file_links(
                conn, kb_id, {note_row: (blob_sha, path, file_links)}
            )
        return StoredNote(stored=True, blob_sha=blob_sha, embedded=embedded)

    @staticmethod
    async def _store_centroid(conn: Any, note_row: uuid.UUID) -> None:
        """The note's own vector, the mean of its chunks': what the search for
        near duplicates compares. A note without text has none."""
        await conn.execute(
            "UPDATE knowledge_index SET embedding = "
            "(SELECT AVG(embedding) FROM knowledge_chunks WHERE note_row = $1) "
            "WHERE id = $1",
            note_row,
        )

    async def has_notes_to_embed(self) -> bool:
        """Whether some note waits for its vectors and is due."""
        return bool(
            await self.db.fetchval(
                "SELECT EXISTS (SELECT 1 FROM knowledge_index "
                f"WHERE {_NEEDS_VECTORS} AND COALESCE(embed_after, NOW()) <= NOW())"
            )
        )

    async def claim_notes_to_embed(
        self, *, limit: int, claim_seconds: float
    ) -> List[Dict[str, Any]]:
        """Take notes that are due; nobody else gets them for ``claim_seconds``."""
        rows = await self.db.fetch(
            f"""
            WITH due AS (
                SELECT id FROM knowledge_index
                 WHERE {_NEEDS_VECTORS} AND COALESCE(embed_after, NOW()) <= NOW()
                 ORDER BY embed_after NULLS FIRST, indexed_at
                 LIMIT $1
                 FOR UPDATE SKIP LOCKED
            )
            UPDATE knowledge_index AS ki
               SET embed_attempts = COALESCE(embed_attempts, 0) + 1,
                   embed_after = NOW() + make_interval(secs => $2)
              FROM due
             WHERE ki.id = due.id
            RETURNING ki.id, ki.kb_id, ki.path, ki.blob_sha, ki.title,
                      ki.note_type, ki.tags, ki.embed_attempts, ki.embed_after
            """,
            limit,
            float(claim_seconds),
        )
        return [dict(row) for row in rows]

    async def list_chunks_to_embed(
        self, note_row: uuid.UUID, embedding_version: str
    ) -> List[Dict[str, Any]]:
        """The chunks of a note without a vector of this embedding version."""
        rows = await self.db.fetch(
            "SELECT id, heading_path, content FROM knowledge_chunks "
            "WHERE note_row = $1 AND (embedding IS NULL "
            "OR embedding_version IS DISTINCT FROM $2) ORDER BY chunk_ix",
            note_row,
            embedding_version,
        )
        return [dict(row) for row in rows]

    async def store_chunk_vectors(
        self,
        note_row: uuid.UUID,
        claim_until: datetime,
        embedding_version: str,
        vectors: List[Tuple[uuid.UUID, List[float]]],
    ) -> bool:
        """Lock the claim before writing. Even a same-text rebuild clears it."""
        async with self.db.acquire() as conn, conn.transaction():
            if not await conn.fetchval(
                "SELECT 1 FROM knowledge_index WHERE id = $1 AND embed_after = $2 "
                "AND embed_after > clock_timestamp() FOR UPDATE",
                note_row,
                claim_until,
            ):
                return False
            await conn.executemany(
                "UPDATE knowledge_chunks SET embedding = $2, embedding_version = $3 "
                "WHERE id = $1 AND note_row = $4",
                [
                    (
                        chunk,
                        self._prepare_embedding(vector),
                        embedding_version,
                        note_row,
                    )
                    for chunk, vector in vectors
                ],
            )
        return True

    async def finish_note_embedding(
        self, note_row: uuid.UUID, claim_until: datetime, embedding_version: str
    ) -> bool:
        """Publish the centroid only when all current sections are ready."""
        async with self.db.acquire() as conn, conn.transaction():
            finished = await conn.fetchval(
                """
                UPDATE knowledge_index SET embedding_version = $3,
                       embed_attempts = NULL, embed_after = NULL, embed_error = NULL
                 WHERE id = $1 AND embed_after = $2 AND embed_after > clock_timestamp()
                   AND NOT EXISTS (
                       SELECT FROM knowledge_chunks WHERE note_row = $1
                         AND (embedding IS NULL OR embedding_version IS DISTINCT FROM $3)
                   )
                RETURNING id
                """,
                note_row,
                claim_until,
                embedding_version,
            )
            if not finished:
                return False
            await self._store_centroid(conn, note_row)
        return True

    async def defer_note_embedding(
        self, note_row: uuid.UUID, claim_until: datetime, seconds: float, reason: str
    ) -> None:
        """Try this text again later, and keep why it failed."""
        await self.db.execute(
            "UPDATE knowledge_index SET embed_error = $4, "
            "embed_after = NOW() + make_interval(secs => $3) "
            "WHERE id = $1 AND embed_after = $2 AND embed_after > clock_timestamp()",
            note_row,
            claim_until,
            float(seconds),
            reason,
        )

    async def release_notes_to_embed(self, notes: List[Dict[str, Any]]) -> None:
        """Give back only claims still held by this worker."""
        if notes:
            await self.db.execute(
                "UPDATE knowledge_index SET embed_after = NULL, "
                "embed_attempts = GREATEST(COALESCE(embed_attempts, 0) - 1, 0) "
                "FROM unnest($1::uuid[], $2::timestamptz[]) AS claim(note_row, deadline) "
                "WHERE id = claim.note_row AND embed_after = claim.deadline "
                "AND embed_after > clock_timestamp()",
                [n["id"] for n in notes],
                [n["embed_after"] for n in notes],
            )

    async def mark_notes_for_embedding(
        self, kb_id: uuid.UUID, embedding_version: str, *, batch_size: int = 200
    ) -> int:
        """Have the notes embedded again that another model embedded.

        Their old vectors stay until the new ones are there. In batches:
        ``knowledge_index`` carries an HNSW and several GIN indexes, about 9 ms
        a row on dev, so one statement over a large KB runs past the pool's
        command timeout and is cancelled with an empty error message.
        """
        total = 0
        while True:
            rows = await self.db.fetch(
                """
                UPDATE knowledge_index
                   SET embedding_version = NULL, embed_attempts = NULL,
                       embed_after = NULL, embed_error = NULL
                 WHERE id IN (
                       SELECT id FROM knowledge_index
                        WHERE kb_id = $1 AND path IS NOT NULL
                          AND embedding_version <> $2
                        LIMIT $3
                 )
                RETURNING id
                """,
                kb_id,
                embedding_version,
                batch_size,
            )
            total += len(rows)
            if len(rows) < batch_size:
                return total

    async def delete_kb_note(
        self,
        kb_id: uuid.UUID,
        path: str,
        *,
        expected: Any = ANY_VERSION,
        defer_links: bool = False,
    ) -> bool:
        """Remove a note by ``(kb_id, path)``; its chunks cascade away.

        The reindexer calls this for notes that vanished from the git tree. The
        ``ON DELETE CASCADE`` on ``knowledge_chunks.note_row`` reaps the chunk rows.
        With ``expected`` only a row that still holds that version goes; one
        that was written since stays. Only the sweep defers link resolution
        until it has applied all deletions. Returns True if a row was deleted.
        """
        guard, args = "", [kb_id, path]
        if expected is not ANY_VERSION:
            guard = "AND blob_sha IS NOT DISTINCT FROM $3"
            args.append(expected)
        result = await self.db.fetchval(
            f"""
            DELETE FROM knowledge_index
            WHERE kb_id = $1 AND path = $2 {guard}
            RETURNING id
            """,
            *args,
        )
        if result is not None and not defer_links:
            await self.resolve_note_links(kb_id, {path})
            await self.resolve_file_links(kb_id, changed=[path])
        return result is not None

    async def reconcile_orphans(
        self,
        project_id: uuid.UUID,
        tree_slugs: List[str],
        grace: timedelta = timedelta(hours=1),
    ) -> int:
        """Archive pathless active rows that have no file in the tree (R-1).

        A row written by the agent write-through (:meth:`upsert_note`) carries
        ``(project_id, note_id)`` but no ``kb_id``/``path``; the reindexer adopts
        it once a file with ``note_id``'s slug appears in the tree
        (:meth:`adopt_legacy_row`). A pathless *active* row whose ``note_id``
        matches no current tree slug, and which has sat unadopted past the
        adoption ``grace``, is an orphan (failed/squashed commit, slug mismatch,
        create-then-delete). Soft-archive it — reversible, and it drops out of
        every functional surface (search/near-dup via status, list/read via the
        path guard); ``invalidated_at`` leaves an audit trail.

        This changes the row and nothing else, which is right only because
        there is no file: the reindexer takes ``status`` from the file, so a
        row whose file exists would come back ``active`` with the next sweep.
        ``tree_slugs`` must therefore hold the note id of every file in the
        tree, not only the file names.

        Keyed on ``project_id``, **not** ``kb_id``: un-adopted ghosts have
        ``kb_id IS NULL``, so a ``kb_id`` filter would match none of them. The
        ``grace`` (anchored on ``indexed_at``, the last write) protects a
        just-written provisional row whose file is committed but not yet in the
        fetched HEAD. Returns the number of rows archived.

        A row of a :data:`GENERATED_PATHLESS_NOTE_TYPES` type is no orphan: it
        never has a file to wait for. Without the exclusion every connector
        note (``ds-<id8>``) in a project with a vault was archived an hour
        after it was written, and the projection's upsert never revives it.
        """
        rows = await self.db.fetch(
            """
            UPDATE knowledge_index
               SET status = 'archived', invalidated_at = now()
             WHERE project_id = $1
               AND path IS NULL
               AND status = 'active'
               AND note_type <> ALL($4::text[])
               AND note_id <> ALL($2::text[])
               AND indexed_at < now() - $3::interval
            RETURNING id
            """,
            project_id,
            list(tree_slugs),
            grace,
            list(GENERATED_PATHLESS_NOTE_TYPES),
        )
        return len(rows)

    async def replace_note_links(
        self,
        source_note_row: uuid.UUID,
        kb_id: uuid.UUID,
        source_id: str,
        targets: Iterable[Link | str],
        rel_type: str = "references",
        conn: Any = None,
    ) -> int:
        """Keep distinct spellings even when they currently name the same file."""
        rows = await asyncio.to_thread(
            _link_rows, source_note_row, kb_id, source_id, targets, rel_type
        )

        async def write(active: Any) -> None:
            await active.execute(
                "DELETE FROM knowledge_links WHERE source_note_row = $1",
                source_note_row,
            )
            await active.executemany(
                """
                INSERT INTO knowledge_links
                    (source_note_row, kb_id, source_id, target_id, rel_type,
                     target_ref, target_markdown, target_key)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                """,
                rows,
            )

        if conn is not None:
            await write(conn)
        else:
            async with self.db.acquire() as own, own.transaction():
                await write(own)
        return len(rows)

    @staticmethod
    async def _lock_links(conn: Any, kb_id: uuid.UUID) -> None:
        # A sweep and a writer can finish together. Serialize their reads
        # and updates so an older name map cannot be applied last.
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended('links:' || $1, 0))",
            str(kb_id),
        )

    async def resolve_note_links(
        self,
        kb_id: uuid.UUID,
        changed: Iterable[str] | None = None,
        *,
        root_path: str = "knowledge",
    ) -> int:
        """Reconsider changed names and their sources, or the whole graph."""
        async with self.db.acquire() as conn, conn.transaction():
            await self._lock_links(conn, kb_id)
            notes = await conn.fetch(
                """SELECT path, note_id, (properties -> 'aliases')::text AS aliases
                   FROM knowledge_index WHERE kb_id = $1 AND path IS NOT NULL
                   AND EXISTS (SELECT 1 FROM knowledge_links WHERE kb_id = $1)""",
                kb_id,
            )
            if not notes:
                return 0
            resolve, ids, keys = await asyncio.to_thread(
                _link_names, notes, changed, root_path
            )
            # Include open links: deleting one of two holders of an alias
            # can make that alias unique. Its old owner is already gone.
            links = await conn.fetch(
                """SELECT id, source_id, target_id, COALESCE(target_ref, target_id), target_markdown
                   FROM knowledge_links
                   WHERE kb_id = $1
                     AND ($2::text[] IS NULL OR source_id = ANY($2)
                          OR target_id = ANY($2) OR target_key = ANY($3::text[])
                          OR target_key IS NULL
                          OR target_id NOT IN (
                              SELECT note_id FROM knowledge_index
                              WHERE kb_id = $1 AND path IS NOT NULL
                          ))""",
                kb_id,
                ids if changed is not None else None,
                keys,
            )
            changes = await asyncio.to_thread(resolve, links)
            if changes:
                await conn.execute(
                    """UPDATE knowledge_links AS l
                       SET target_ref = COALESCE(l.target_ref, l.target_id), target_id = v.target
                       FROM unnest($1::uuid[], $2::text[]) AS v(id, target)
                       WHERE l.id = v.id AND l.target_id <> v.target""",
                    *zip(*changes),
                )
            return len(changes)

    async def walk_related_notes(
        self,
        kb_id: uuid.UUID,
        note_id: str,
        *,
        max_hops: int = 1,
        limit: int = 20,
    ) -> RelatedNotes:
        """The link neighbours of a note up to ``max_hops`` links away.

        For native and datasource knowledge bases alike: both fill
        ``knowledge_links`` through the reindexer. See
        :func:`shared.runtime.services.knowledge_related.walk_related` for the
        rules (which notes count, hubs, the order, the early stop).
        """
        return await walk_related(
            self.db, kb_id, note_id, max_hops=max_hops, limit=limit
        )

    async def get_gardening_health(
        self, kb_id: uuid.UUID, *, grace: timedelta = timedelta(days=14)
    ) -> Dict[str, Any]:
        """Corpus-level hygiene counters (kb_gardening G10).

        The numbers that turn "the KB is getting worse" from a feeling into a
        graph: how much is retired but still on disk, how much of the active
        corpus nothing durable reaches, how old the oldest tombstone is. One
        query; cheap enough for the summary endpoint. Near-duplicate density
        stays in ``kb_lint`` (it is an O(n²) self-join).
        """
        row = await self.db.fetchrow(
            """
            WITH scoped AS (
                SELECT * FROM knowledge_index WHERE kb_id = $1 AND path IS NOT NULL
            ),
            active_src AS (
                SELECT DISTINCT kl.target_id
                FROM knowledge_links kl
                JOIN scoped src ON src.note_id = kl.source_id
                WHERE kl.kb_id = $1 AND src.status = 'active'
            )
            SELECT
                COUNT(*) FILTER (WHERE status = 'active') AS active,
                COUNT(*) FILTER (WHERE status IN ('archived', 'superseded')) AS retired,
                COUNT(*) FILTER (
                    WHERE status IN ('archived', 'superseded')
                      AND COALESCE(invalidated_at, modified_at, indexed_at)
                            < now() - $2::interval
                ) AS retired_past_grace,
                COUNT(*) FILTER (
                    WHERE status = 'active'
                      AND note_type IN ('learning', 'retrospective', 'state')
                      AND note_id NOT IN (SELECT target_id FROM active_src)
                ) AS nursery_orphans,
                COUNT(*) FILTER (
                    WHERE status = 'active'
                      AND note_type IN ('learning', 'retrospective', 'state')
                ) AS nursery_active,
                EXTRACT(EPOCH FROM (
                    now() - MIN(COALESCE(invalidated_at, modified_at, indexed_at))
                        FILTER (WHERE status IN ('archived', 'superseded'))
                )) / 86400.0 AS oldest_retired_days
            FROM scoped
            """,
            kb_id,
            grace,
        )
        r = dict(row) if row else {}
        oldest = r.get("oldest_retired_days")
        return {
            "active": int(r.get("active") or 0),
            "retired": int(r.get("retired") or 0),
            "retired_past_grace": int(r.get("retired_past_grace") or 0),
            "nursery_active": int(r.get("nursery_active") or 0),
            "nursery_orphans": int(r.get("nursery_orphans") or 0),
            "oldest_retired_days": round(float(oldest), 1)
            if oldest is not None
            else None,
            "grace_days": grace.days,
        }

    async def list_unreachable_nursery(
        self,
        kb_id: uuid.UUID,
        *,
        root_types: List[str],
        nursery_types: List[str],
        protected_tags: List[str],
        min_age: timedelta,
        limit: int = 25,
    ) -> List[Dict[str, Any]]:
        """Active nursery notes no active durable note reaches, even transitively.

        kb_gardening G7 rule **R4** — the GC mark-and-sweep: roots are the
        active notes of ``root_types`` (decision/goal/plan/charter/tickets/…);
        marking follows links out of *active* notes only; an active note of a
        ``nursery_type`` that is never marked is a candidate. E1b on the Better
        Resavio dump: 644 of 1,719 active history notes, zero anchor
        violations. Protected tags and a minimum age are applied here so the
        caller never even sees a note the guard would refuse. Oldest first,
        bounded.
        """
        rows = await self.db.fetch(
            """
            WITH RECURSIVE roots AS (
                SELECT note_id
                FROM knowledge_index
                WHERE kb_id = $1 AND path IS NOT NULL AND status = 'active'
                  AND note_type = ANY($2::text[])
            ),
            reach AS (
                SELECT note_id FROM roots
                UNION
                SELECT kl.target_id
                FROM knowledge_links kl
                JOIN reach r ON r.note_id = kl.source_id
                JOIN knowledge_index src
                  ON src.kb_id = kl.kb_id AND src.note_id = kl.source_id
                WHERE kl.kb_id = $1 AND src.status = 'active'
            )
            SELECT ki.note_id, ki.path, ki.blob_sha, ki.note_type, ki.title,
                   ki.created_at, ki.modified_at
            FROM knowledge_index ki
            WHERE ki.kb_id = $1
              AND ki.path IS NOT NULL
              AND ki.status = 'active'
              AND ki.note_type = ANY($3::text[])
              AND NOT (COALESCE(ki.tags, '{}'::text[]) && $4::text[])
              AND ki.ready_at IS NULL
              AND COALESCE(ki.created_at, ki.indexed_at) < now() - $5::interval
              AND NOT EXISTS (SELECT 1 FROM reach r WHERE r.note_id = ki.note_id)
            ORDER BY COALESCE(ki.modified_at, ki.created_at, ki.indexed_at) ASC NULLS FIRST,
                     ki.note_id
            LIMIT $6
            """,
            kb_id,
            [str(t) for t in root_types],
            [str(t) for t in nursery_types],
            [str(t) for t in protected_tags],
            min_age,
            limit,
        )
        return [dict(r) for r in rows]

    async def set_note_status(
        self,
        kb_id: uuid.UUID,
        note_id: str,
        status: str,
        *,
        invalidated: bool = False,
    ) -> bool:
        """Flip a row's status after the canonical file already says so.

        The file is the truth and the sweep would converge the row anyway;
        this makes the projection agree immediately (search and injection
        stop returning the note now, not in 15 minutes). ``invalidated``
        stamps ``invalidated_at`` so the purge lane's grace period starts at
        the retirement, not at the note's last edit. Returns True if a row
        changed.
        """
        result = await self.db.execute(
            """
            UPDATE knowledge_index
               SET status = $3,
                   invalidated_at = CASE WHEN $4 THEN now() ELSE invalidated_at END
             WHERE kb_id = $1 AND note_id = $2 AND status <> $3
            """,
            kb_id,
            note_id,
            status,
            invalidated,
        )
        return str(result).endswith(" 1")

    async def list_purge_candidates(
        self,
        kb_id: uuid.UUID,
        *,
        grace: timedelta,
        limit: int = 25,
        excluded_types: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Retired notes that have earned physical removal (kb_gardening G2).

        Three signals must agree: the row has been non-active for at least
        ``grace`` (measured from ``invalidated_at`` when the retirement
        stamped it, else the file's ``modified_at``, else ``indexed_at``); no
        *active* note links to it; and its type is not excluded. Oldest first,
        bounded by ``limit`` so one tick cannot purge a whole vault. Only
        path-backed rows qualify — a pathless legacy row has no file to remove
        and is the reconciler's business.
        """
        excluded = [str(t) for t in (excluded_types or [])]
        rows = await self.db.fetch(
            """
            SELECT ki.note_id, ki.path, ki.blob_sha, ki.status, ki.note_type,
                   COALESCE(ki.invalidated_at, ki.modified_at, ki.indexed_at) AS retired_at
            FROM knowledge_index ki
            WHERE ki.kb_id = $1
              AND ki.path IS NOT NULL
              AND ki.status IN ('archived', 'superseded')
              AND NOT (ki.note_type = ANY($2::text[]))
              AND COALESCE(ki.invalidated_at, ki.modified_at, ki.indexed_at)
                    < now() - $3::interval
              AND NOT EXISTS (
                    SELECT 1
                    FROM knowledge_links kl
                    JOIN knowledge_index src
                      ON src.kb_id = kl.kb_id AND src.note_id = kl.source_id
                    WHERE kl.kb_id = ki.kb_id
                      AND kl.target_id = ki.note_id
                      AND src.status = 'active'
              )
            ORDER BY retired_at ASC NULLS LAST, ki.note_id
            LIMIT $4
            """,
            kb_id,
            excluded,
            grace,
            limit,
        )
        return [dict(r) for r in rows]

    async def list_link_targets(self, kb_id: uuid.UUID) -> Dict[str, List[str]]:
        """Each note's stored link targets in one knowledge base, by source id.

        ``kb_lint`` uses the resolved ids and the names of open links to
        reconstruct a note's related field.
        """
        rows = await self.db.fetch(
            f"""
            SELECT DISTINCT l.source_id, {LINK_TARGET_SQL} AS target_id
            FROM knowledge_links l
            LEFT JOIN knowledge_index t ON t.kb_id = l.kb_id
                AND t.note_id = l.target_id AND t.path IS NOT NULL
            WHERE l.kb_id = $1
            ORDER BY l.source_id, target_id
            """,
            kb_id,
        )
        links: Dict[str, List[str]] = {}
        for row in rows:
            if row["target_id"] is not None:
                links.setdefault(str(row["source_id"]), []).append(
                    str(row["target_id"])
                )
        return links

    async def get_inbound_links(
        self,
        kb_id: uuid.UUID,
        note_id: str,
        *,
        active_only: bool = True,
        note_types: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        """Notes that link *to* ``note_id`` (the retirement guard's evidence).

        kb_gardening G5: a note an active decision/goal/plan/ticket links to
        is load-bearing and must not be retired by an agent. This is the
        inbound side of :meth:`walk_related_notes` at distance 1, with the filters
        the guard needs — ``active_only`` drops retired sources (a link from
        an archived note protects nothing), ``note_types`` narrows to the
        durable root types. Returns ``[{id, title, type, status}]``.
        """
        clauses = ["kl.kb_id = $1", "kl.target_id = $2"]
        params: List[Any] = [kb_id, note_id]
        if active_only:
            clauses.append("ki.status = 'active'")
        if note_types:
            params.append([str(t) for t in note_types])
            clauses.append(f"ki.note_type = ANY(${len(params)}::text[])")
        rows = await self.db.fetch(
            f"""
            SELECT DISTINCT ki.note_id AS id, ki.title AS title,
                   ki.note_type AS type, ki.status AS status
            FROM knowledge_links kl
            JOIN knowledge_index ki
              ON ki.kb_id = kl.kb_id AND ki.note_id = kl.source_id
            WHERE {" AND ".join(clauses)}
            ORDER BY ki.title
            LIMIT 50
            """,
            *params,
        )
        return [
            {
                "id": r["id"],
                "title": r["title"],
                "type": r["type"],
                "status": r["status"],
            }
            for r in rows
        ]

    async def get_note_by_slug(
        self, kb_id: uuid.UUID, note_id: str
    ) -> Optional[Dict[str, Any]]:
        """A full note read from the index (the kg-less ``kb_read`` backend).

        Returns the note in the same dict shape ``KnowledgeGraphDB.read_note``
        produces (``id``/``type`` rather than ``note_id``/``note_type``) so the
        tool formats both worlds identically. Status-agnostic — a direct read
        must surface superseded/archived notes too, unlike search. Neo4j-only
        fields (``relationships``) are absent; linked notes come from
        :meth:`walk_related_notes`. Returns None if the slug isn't in the KB.

        Files-canonical (symmetry with :meth:`list_notes`): only rows a file
        backs are read (``path IS NOT NULL``) — a pathless ghost row from the
        DELETE dual-write gap must never resolve. Status stays unfiltered.
        """
        row = await self.db.fetchrow(
            """
            SELECT note_id, title, note_type, status, content, confidence,
                   tags, keywords, job_id, phase, created_at, modified_at,
                   priority, ready_at, blob_sha, description, superseded_by,
                   derived_type, properties
            FROM knowledge_index
            WHERE kb_id = $1 AND note_id = $2 AND path IS NOT NULL
            LIMIT 1
            """,
            kb_id,
            note_id,
        )
        if row is None:
            return None
        r = dict(row)
        return {
            "id": r.get("note_id"),
            "title": r.get("title", ""),
            "type": r.get("note_type", ""),
            # Set when the file names no type. A rewrite must then leave the
            # `type:` line out again instead of turning a guess into the
            # file's word.
            "derived_type": r.get("derived_type"),
            "status": r.get("status", ""),
            "content": r.get("content", ""),
            "confidence": r.get("confidence"),
            "tags": r.get("tags") or [],
            "keywords": r.get("keywords") or [],
            "job_id": r.get("job_id"),
            "phase": r.get("phase"),
            "created": r.get("created_at"),
            "modified": r.get("modified_at"),
            # The compare-and-swap token for rewrites/deletes (kb_gardening
            # G3): the git blob the row was indexed from. NULL while an inline
            # index is still deferred — callers then write unconditionally.
            "blob_sha": r.get("blob_sha"),
            # Backlog rank (project-backlog-pipeline task 3) — read back so
            # kb_update can preserve an existing ticket's priority when the
            # caller doesn't specify a new one.
            "priority": r["priority"],
            # Dispatch authorization (B2) — read back for the same reason:
            # every kb_update rewrites the canonical OKF file, and a file that
            # silently dropped ready_at would lose the ticket's authorization
            # on the next full vault rebuild.
            "ready_at": r.get("ready_at"),
            # The file's frontmatter description, for the same reason again:
            # kb_update re-renders the file from this dict, and without it an
            # explicit description became the body's first sentence.
            "description": r.get("description"),
            # The note that replaced this one, carried the same way.
            "superseded_by": r.get("superseded_by"),
            # The file's whole header; None when it has not been read yet.
            "properties": json_object(r.get("properties")),
        }

    async def find_note_in_force_by_title(
        self, kb_id: uuid.UUID, title_slug: str
    ) -> Optional[Dict[str, Any]]:
        """The note under a suffixed id that carries this title today, if any.

        A title whose plain id belongs to an archived or superseded note is
        written as ``<slug>-<six hex digits>``. Without this lookup a third
        write of the title would see only the retired note and add another
        active twin. The title is compared too: ``foo-facade`` can be a note of
        its own. Same shape as :meth:`get_note_by_slug`.
        """
        rows = await self.db.fetch(
            """
            SELECT note_id, title
            FROM knowledge_index
            WHERE kb_id = $1
              AND path IS NOT NULL
              AND status NOT IN ('archived', 'superseded')
              AND note_id ~ ('^' || $2::text || '-[0-9a-f]{6}$')
            ORDER BY modified_at DESC NULLS LAST, note_id
            """,
            kb_id,
            title_slug,
        )
        for row in rows:
            if slugify(row["title"] or "") == title_slug:
                return await self.get_note_by_slug(kb_id, row["note_id"])
        return None

    async def note_is_indexed(self, kb_id: uuid.UUID, note_id: str) -> bool:
        """Whether this note's text is stored: it can be read and found by words.

        A row from before the write stored the text itself (or one a full
        rebuild has not reached) has no ``blob_sha``. Whether the note is found
        by meaning too is another question (``embedding_version``).

        Files-canonical like :meth:`get_note_by_slug`: a pathless ghost row from
        the DELETE dual-write gap is not an indexed note. Returns False for an
        unknown slug, so callers can treat "absent" and "unindexed" alike.
        """
        row = await self.db.fetchrow(
            """
            SELECT blob_sha IS NOT NULL AS indexed
            FROM knowledge_index
            WHERE kb_id = $1 AND note_id = $2 AND path IS NOT NULL
            LIMIT 1
            """,
            kb_id,
            note_id,
        )
        return bool(row and row["indexed"])

    async def get_charter_note(self, project_id: uuid.UUID) -> Optional[Dict[str, Any]]:
        """The project's ACTIVE charter note, if one exists (centurion.md §5).

        Dedicated fetch by (project_id, note_type='charter') — the charter is
        injected unconditionally into officer/conference turns and must never
        depend on winning a relevance ranking. Keyed on ``project_id`` with NO
        path filter, deliberately unlike :meth:`get_note_by_slug`: officer and
        conference sessions run the lite (gitless) tier, so their charter is a
        pathless pgvector row — the one durable write they have.

        Returns the ``id``/``type`` dict shape shared with the other readers,
        or None when the project has no active charter. Newest-modified wins
        if bad data ever yields more than one.
        """
        row = await self.db.fetchrow(
            """
            SELECT note_id, title, note_type, status, content,
                   job_id, created_at, modified_at
            FROM knowledge_index
            WHERE project_id = $1 AND note_type = 'charter' AND status = 'active'
            ORDER BY modified_at DESC NULLS LAST
            LIMIT 1
            """,
            project_id,
        )
        if row is None:
            return None
        r = dict(row)
        return {
            "id": r.get("note_id"),
            "title": r.get("title", ""),
            "type": r.get("note_type", ""),
            "status": r.get("status", ""),
            "content": r.get("content", ""),
            "job_id": r.get("job_id"),
            "created": r.get("created_at"),
            "modified": r.get("modified_at"),
        }

    async def list_notes(
        self,
        kb_id: uuid.UUID,
        note_type: Optional[str] = None,
        tag: Optional[str] = None,
        status: Optional[str] = None,
        job_id: Optional[str] = None,
        limit: int = 50,
        properties: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """List note summaries in a KB (the kg-less ``kb_list`` backend).

        Same filter surface and summary-dict shape as
        ``KnowledgeGraphDB.list_notes`` (``id``/``type``); ``tag`` matches against
        the ``tags`` array column. No status filter is applied unless requested,
        so an unfiltered list spans every status like the Neo4j version.

        ``note_type`` matches the type a note is shown with, so it finds notes
        whose type comes from their tag or folder too. Those come after the
        notes whose file names the type: they are no backlog tickets, and a
        vault kept by hand can hold hundreds, which would push the tickets out
        of a limited list. Each summary keeps ``type`` (the file's) and
        ``derived_type`` apart.

        ``properties`` filters by any header field, for equality; a field that
        holds a list matches when the value is in it.

        Files-canonical: only rows a file backs are listed (``path IS NOT NULL``).
        Pathless ghost rows from the DELETE dual-write gap are excluded — a
        durable guard independent of any one-off ghost cleanup.
        """
        conditions = ["kb_id = $1", "path IS NOT NULL"]
        params: List[Any] = [kb_id]
        if note_type:
            params.append(note_type)
            conditions.append(f"{SHOWN_NOTE_TYPE_SQL} = ${len(params)}")
        if status:
            params.append(status)
            conditions.append(f"status = ${len(params)}")
        if job_id:
            params.append(job_id)
            conditions.append(f"job_id = ${len(params)}")
        if tag:
            params.append(tag)
            conditions.append(f"${len(params)} = ANY(tags)")
        for name, value in (properties or {}).items():
            # The field holds this value, or a list with it.
            params.extend((json.dumps({name: value}), json.dumps({name: [value]})))
            conditions.append(
                f"(properties @> ${len(params) - 1}::text::jsonb "
                f"OR properties @> ${len(params)}::text::jsonb)"
            )
        params.append(limit)
        where = " AND ".join(conditions)
        named_first = "derived_type IS NOT NULL, " if note_type else ""
        rows = await self.db.fetch(
            f"""
            SELECT note_id, title, note_type, derived_type, status, confidence,
                   priority
            FROM knowledge_index
            WHERE {where}
            ORDER BY {named_first}modified_at DESC NULLS LAST
            LIMIT ${len(params)}
            """,
            *params,
        )
        return [
            {
                "id": r["note_id"],
                "title": r["title"],
                "type": r["note_type"],
                "derived_type": r["derived_type"],
                "status": r["status"],
                "confidence": r["confidence"],
                "priority": r["priority"],
            }
            for r in rows
        ]

    async def list_note_index(
        self, kb_id: uuid.UUID, limit: int = 400
    ) -> Tuple[List[Dict[str, Any]], int]:
        """``(notes, how many there are)`` for a session's index of a KB.

        Notes in force only, the ones changed last first, and those that only
        describe a document after the others. ``description`` is the note's
        own sentence, else the start of its text.
        """
        rows = await self.db.fetch(
            rf"""
            SELECT note_id, title, count(*) OVER () AS total,
                   COALESCE(
                       NULLIF(btrim(description), ''),
                       left(regexp_replace(content, '^\s*#[^\n]*\n', ''), 300)
                   ) AS description
            FROM knowledge_index
            WHERE kb_id = $1 AND path IS NOT NULL
              AND status NOT IN ('archived', 'superseded')
            ORDER BY COALESCE({SHOWN_NOTE_TYPE_SQL}, '') = 'source',
                     COALESCE(changed_at, modified_at) DESC NULLS LAST, note_id
            LIMIT $2
            """,
            kb_id,
            limit,
        )
        notes = [
            {"id": r["note_id"], "title": r["title"], "description": r["description"]}
            for r in rows
        ]
        return notes, int(rows[0]["total"]) if rows else 0

    async def list_notes_full(
        self,
        kb_id: uuid.UUID,
        limit: int = 5000,
    ) -> List[Dict[str, Any]]:
        """Every row of a KB, bodies included — the gardener (kb_lint/kb_index) backend.

        Deliberately NOT ``list_notes`` with a bigger limit. Two differences,
        both load-bearing for a maintenance surface
        (knowledge-base/knowledge/features/knowledge_base_repo_separation.md §5a):

        1. **No ``path IS NOT NULL`` gate.** The read path (``kb_read``/
           ``kb_list``) is files-canonical and hides pathless rows on purpose.
           A linter must see exactly what the read path cannot: a row the agent
           wrote that no file backs is not "absent", it is a *defect* — invisible
           to every reader and a candidate for :meth:`reconcile_orphans`. Gating
           the linter the same way would let a KB whose materialisation is broken
           lint "clean" while being unreadable, which is the silent-empty failure
           this surface exists to catch. Callers report the pathless ones.
        2. **Ghost-inclusive scoping.** ``upsert_note`` (the agent write-through)
           sets ``project_id`` but never ``kb_id``/``path`` — those arrive when
           the reindexer adopts the row. Keying on ``kb_id`` alone would miss
           every just-written note, so un-adopted rows are matched through
           ``project_id`` as well (same reasoning as :meth:`reconcile_orphans`
           keying on ``project_id``). Safe for external KBs: their rows always
           carry a ``kb_id``, so they can only match the first branch.

        Returns the ``id``/``type`` dict shape the other readers use, plus
        ``path`` (None when unmaterialised) and ``superseded_by`` (which the
        lint supersede-chain rule needs). ``limit`` is a guard against pulling
        an unbounded number of note bodies into agent memory; callers must
        report truncation loudly rather than silently linting a prefix.
        """
        rows = await self.db.fetch(
            """
            SELECT note_id, path, title, note_type, status, confidence,
                   priority, tags, keywords, job_id, phase, content,
                   superseded_by, created_at, modified_at, description
            FROM knowledge_index
            WHERE (kb_id = $1 OR (kb_id IS NULL AND project_id = $1))
            ORDER BY note_id
            LIMIT $2
            """,
            kb_id,
            limit,
        )
        return [
            {
                "id": r["note_id"],
                "path": r["path"],
                "title": r["title"],
                "type": r["note_type"],
                "status": r["status"],
                "content": r["content"],
                "confidence": r["confidence"],
                "priority": r["priority"],
                "tags": r["tags"] or [],
                "keywords": r["keywords"] or [],
                "job_id": r["job_id"],
                "phase": r["phase"],
                "superseded_by": dict(r).get("superseded_by"),
                "created": r["created_at"],
                "modified": r["modified_at"],
                "description": dict(r).get("description"),
            }
            for r in rows
        ]

    # =========================================================================
    # Lexical enumeration channel — grep + tag vocabulary (spec WP7, D9/D11)
    # =========================================================================

    async def grep_notes(
        self,
        kb_ids: List[uuid.UUID],
        pattern: str,
        *,
        regex: bool = False,
        max_matches: int = 50,
        context: int = 1,
    ) -> Tuple[List[GrepMatch], int]:
        """Every line of the active notes with ``pattern``: the agents' ``kb_grep``.

        The only channel besides stemmed English full-text search, which cannot
        match an identifier like ``sales_page_2026_09`` or a commit sha. See
        :func:`shared.runtime.services.knowledge_queries.search_lines`; a bad
        regular expression raises from PostgreSQL and the tool shows the error.
        Returns the first ``max_matches`` lines and how many notes match in all.
        """
        if max_matches < 1:
            raise ValueError("max_matches must be at least 1")
        hits, _lines, notes = await search_lines(
            self.db,
            kb_ids,
            pattern,
            NoteFilter(statuses=("active",)),
            regex=regex,
            limit=max_matches,
            context=context,
        )
        return [
            GrepMatch(
                kb_id=hit.kb_id,
                note_id=hit.note_id,
                title=hit.title,
                line_no=hit.line_no,
                line=hit.line,
                before=hit.before,
                after=hit.after,
            )
            for hit in hits
        ], notes

    async def tag_vocabulary(
        self, kb_id: uuid.UUID, limit: int = 20
    ) -> List[Tuple[str, int]]:
        """Distinct tags in a KB with usage counts, most-used first (D11).

        Backs ``kb_list``'s tag-vocabulary hint. Same visibility rule as
        :meth:`grep_notes` (active + materialised notes only); ties break
        alphabetically so the result is stable across calls.
        """
        rows = await self.db.fetch(
            """
            SELECT tag, COUNT(*) AS n
            FROM knowledge_index, LATERAL unnest(tags) AS tag
            WHERE kb_id = $1 AND status = 'active' AND path IS NOT NULL
            GROUP BY tag
            ORDER BY n DESC, tag ASC
            LIMIT $2
            """,
            kb_id,
            limit,
        )
        return [(r["tag"], int(r["n"])) for r in rows]

    # =========================================================================
    # TTL lifecycle — KB convergence
    # (knowledge-base/knowledge/features/kb_convergence_ttl_reverification.md)
    # =========================================================================

    async def decrement_ttl(self, project_id: uuid.UUID) -> int:
        """:func:`age_moving_notes` on this store's connection."""
        return await age_moving_notes(self.db, project_id)

    async def get_stale_notes(
        self, project_id: uuid.UUID, limit: int = 50
    ) -> List[KnowledgeRecord]:
        """Active notes whose TTL has run out (``remaining_cycles <= 0``).

        The stale queue the knowledge-assembler re-verifies. Oldest-modified
        first, so the most-likely-stale are handled first under a limit.
        """
        rows = await self.db.fetch(
            """
            SELECT * FROM knowledge_index
            WHERE project_id = $1
              AND remaining_cycles <= 0
              AND status = 'active'
            ORDER BY modified_at ASC NULLS FIRST
            LIMIT $2
            """,
            project_id,
            limit,
        )
        return [KnowledgeRecord.from_row(dict(r)) for r in rows]

    async def refresh_ttl(
        self,
        project_id: uuid.UUID,
        notes: List[KnowledgeRecord],
        current_cycle: Optional[int] = None,
    ) -> int:
        """Reset the TTL of notes that survived re-verification.

        Called by the assembler runner AFTER the agent pass. Only notes still
        ``active`` are refreshed (the WHERE clause skips any the agent superseded
        or archived), each back to its note_type's initial TTL. Durable notes are
        ignored. ``current_cycle`` is the loop's job count at the pass; without
        one (a job outside a loop) the last known cycle stays. Returns the
        number of notes refreshed.
        """
        refreshed = 0
        for note in notes:
            ttl = self._ttl_for_note_type(note.note_type)
            if ttl is None:
                continue
            rows = await self.db.fetch(
                """
                UPDATE knowledge_index
                SET remaining_cycles = $1,
                    last_verified_cycle = COALESCE($2::int, last_verified_cycle)
                WHERE project_id = $3 AND note_id = $4 AND status = 'active'
                RETURNING id
                """,
                ttl,
                current_cycle,
                project_id,
                note.note_id,
            )
            refreshed += len(rows)
        return refreshed

    # =========================================================================
    # Search
    # =========================================================================

    async def hybrid_search(
        self,
        project_id: Optional[uuid.UUID] = None,
        query: str = "",
        match_count: int = 10,
        dense_weight: float = 0.6,
        sparse_weight: float = 0.3,
        recency_weight: float = 0.1,
        project_ids: Optional[List[uuid.UUID]] = None,
    ) -> List[KnowledgeRecord]:
        """Execute hybrid search (RRF over dense + sparse + recency).

        Args:
            project_id: Single project UUID (backward compat)
            query: Search query text
            match_count: Max results
            dense_weight: Weight for vector similarity
            sparse_weight: Weight for keyword match
            recency_weight: Weight for recency
            project_ids: List of project UUIDs for multi-project search

        Returns:
            List of KnowledgeRecord objects ranked by RRF score
        """
        # Normalize: project_ids takes priority, fall back to project_id
        effective_ids = project_ids or ([project_id] if project_id else [])
        # The legacy memory retriever needs a vector. Explicit KB searches
        # use search_chunks(), which also serves text-only profiles.
        if not effective_ids or self.embedding_service is None:
            return []

        query_embedding = await self.embedding_service.embed_query(query)

        # The old single- and multi-project functions rank before a caller
        # can filter by stamp. Only the dense vote depends on the model.
        rows = await fetch_vector_search(
            self.db,
            """
            WITH active AS NOT MATERIALIZED (
                SELECT * FROM knowledge_index
                 WHERE project_id = ANY($3::uuid[]) AND status = 'active'
            ), votes AS (
                (SELECT id, $5::float8 AS weight,
                        row_number() OVER (ORDER BY
                            subvector(embedding, 1, 4000)::halfvec(4000) <=>
                            subvector($2::vector, 1, 4000)::halfvec(4000)) AS pos
                   FROM active
                  WHERE embedding IS NOT NULL AND embedding_version = $8 AND $5 > 0
                  ORDER BY pos LIMIT $4::int * 2)
                UNION ALL
                (SELECT id, $6::float8,
                        row_number() OVER (ORDER BY ts_rank_cd(search_doc, websearch_to_tsquery('english', $1)) DESC) AS pos
                   FROM active
                  WHERE search_doc @@ websearch_to_tsquery('english', $1) AND $6 > 0
                  ORDER BY pos LIMIT $4 * 2)
                UNION ALL
                (SELECT id, $7::float8, row_number() OVER (ORDER BY modified_at DESC) AS pos
                   FROM active WHERE $7 > 0
                  ORDER BY pos LIMIT $4)
            ), ranked AS (
                SELECT id, sum(weight / (50 + pos)) AS score FROM votes GROUP BY id
            )
            SELECT ki.* FROM ranked JOIN knowledge_index ki USING (id)
             ORDER BY score DESC LIMIT $4
            """,
            query,
            query_embedding,
            effective_ids,
            match_count,
            dense_weight,
            sparse_weight,
            recency_weight,
            embedding_version_for_service(self.embedding_service),
        )

        return [KnowledgeRecord.from_row(dict(row)) for row in rows]

    async def find_similar_many(
        self,
        project_id: uuid.UUID,
        embedding: Union[List[float], str],
        k: int = 5,
        min_similarity: float = 0.6,
    ) -> List[KnowledgeRecord]:
        """Return the top-``k`` active neighbours above ``min_similarity``.

        The KB analog of ``RecallStore.find_similar_many`` — the neighbour fetch
        that feeds the ingestion verdict (slice 2 PR2). Only ``status = 'active'``
        rows are candidates: a verdict never compares a new note against an
        already superseded/archived one. Each returned record carries a transient
        ``.similarity`` (cosine, closest first) for the verdict prompt; an empty
        list is the cost-guard signal (no neighbour above the floor → straight
        ADD, no LLM call).
        """
        embedding_vec = self._prepare_embedding(embedding)
        rows = await self.db.fetch(
            """
            SELECT *, 1 - (embedding <=> $1) AS similarity
            FROM knowledge_index
            WHERE project_id = $2
              AND embedding IS NOT NULL
              AND status = 'active'
              AND embedding_version = $5
              AND 1 - (embedding <=> $1) >= $3
            ORDER BY similarity DESC
            LIMIT $4
            """,
            embedding_vec,
            project_id,
            min_similarity,
            k,
            embedding_version_for_service(self.embedding_service),
        )
        records: List[KnowledgeRecord] = []
        for row in rows:
            row_dict = dict(row)
            rec = KnowledgeRecord.from_row(row_dict)
            rec.similarity = row_dict.get("similarity")
            records.append(rec)
        return records

    async def find_near_duplicate_pairs(
        self,
        project_id: uuid.UUID,
        min_similarity: float = 0.9,
        limit: int = 50,
    ) -> List[Tuple[str, str, float]]:
        """All active note pairs whose embeddings are near-duplicates.

        One self-join over the index (each unordered pair once, via
        ``a.note_id < b.note_id``), feeding ``kb_lint``'s near-duplicate rule —
        detection for the bare-writer twins the verdict gate never adjudicates.
        Most-similar pairs first. The 0.9 default floor is deliberately far
        above the verdict fetch floor (0.6): lint flags only what a gardener
        should merge, not everything topically related. Pairs are constrained to
        a matching ``embedding_version`` — cosine distance across embedding
        models is meaningless, so mixed-version rows are never compared.
        """
        rows = await self.db.fetch(
            """
            SELECT a.note_id AS note_a, b.note_id AS note_b,
                   1 - (a.embedding <=> b.embedding) AS similarity
            FROM knowledge_index a
            JOIN knowledge_index b
              ON b.project_id = a.project_id
             AND a.note_id < b.note_id
            WHERE a.project_id = $1
              AND a.status = 'active'
              AND b.status = 'active'
              AND a.embedding IS NOT NULL
              AND b.embedding IS NOT NULL
              AND a.embedding_version = b.embedding_version
              AND 1 - (a.embedding <=> b.embedding) >= $2
            ORDER BY similarity DESC
            LIMIT $3
            """,
            project_id,
            min_similarity,
            limit,
        )
        return [
            (str(r["note_a"]), str(r["note_b"]), float(r["similarity"])) for r in rows
        ]

    async def search_chunks(
        self,
        kb_ids: List[uuid.UUID],
        query: str = "",
        *,
        exact: Optional[List[str]] = None,
        tags: Optional[List[str]] = None,
        exact_weight: float = 0.6,
        tag_weight: float = 0.2,
        embedding_version: Optional[str] = None,
        match_count: int = 15,
        over_fetch: int = 50,
        dense_weight: float = 0.6,
        sparse_weight: float = 0.3,
        recency_weight: float = 0.1,
        rrf_k: int = 60,
    ) -> List[KnowledgeRecord]:
        """The active notes that fit, best first: the search of ``kb_search``.

        :meth:`find_notes` for the agents: only active notes, as records. The
        returned list carries a ``notice`` when the words had to decide alone,
        also when it is empty.
        """
        found = await self.find_notes(
            kb_ids,
            query,
            NoteFilter(statuses=("active",)),
            exact=exact,
            tags=tags,
            embedding_version=embedding_version,
            limit=match_count,
            over_fetch=over_fetch,
            weights=SearchWeights(
                dense=dense_weight,
                sparse=sparse_weight,
                recency=recency_weight,
                exact=exact_weight,
                tag=tag_weight,
                rrf_k=rrf_k,
            ),
        )
        # An agent is told what found a note only where that says something:
        # when it asked in several ways, or when the words had to decide alone.
        tell = bool(exact or tags or found.by_words)
        records = []
        for hit, row in found.notes:
            record = KnowledgeRecord.from_row(row)
            record.matched_arms = hit.arms if tell else []
            records.append(record)
        return KnowledgeSearchResults(records, lexical_fallback=found.by_words)

    async def find_notes(
        self,
        kb_ids: Sequence[uuid.UUID],
        query: str,
        note_filter: NoteFilter,
        *,
        words_only: bool = False,
        exact: Optional[Sequence[str]] = None,
        tags: Optional[Sequence[str]] = None,
        embedding_version: Optional[str] = None,
        limit: int = 15,
        over_fetch: int = 50,
        weights: SearchWeights = SearchWeights(),
    ) -> FoundNotes:
        """Search by meaning, words and recency, and by ``exact`` texts and
        ``tags`` (a nudge, not a filter) when given.

        One engine for the agents and the REST API; how it ranks stands in
        :func:`shared.runtime.services.knowledge_queries.search_notes`.
        ``embedding_version`` keeps vectors of another model out of the
        comparison. By default it comes from the service that embeds the query.

        With ``words_only``, or without an embedding of the query (no service,
        or it failed: ``by_words``), the words decide alone. The query then also
        counts as a literal text, and notes that are only new are left out.

        ``over_fetch`` notes are ranked, handed to the reranker's place (which
        keeps the order today) and cut to ``limit``.
        """
        query = query.strip()
        exact_terms = [escape_like(t.strip()) for t in (exact or []) if t and t.strip()]
        tag_terms = [t.strip() for t in (tags or []) if t and t.strip()]
        if not kb_ids or not (query or exact_terms or tag_terms):
            return FoundNotes()

        query_embedding = None
        by_words = False
        if query and not words_only:
            if self.embedding_service is None:
                by_words = True
                logger.warning("KB embeddings unavailable; using lexical fallback")
            else:
                try:
                    if embedding_version is None:
                        embedding_version = embedding_version_for_service(
                            self.embedding_service
                        )
                    query_embedding = self._prepare_embedding(
                        await self.embedding_service.embed_query(query)
                    )
                except Exception as exc:
                    # Only embedding failures degrade. Database errors still
                    # propagate, and task cancellation must not start more work.
                    by_words = True
                    logger.warning(
                        "KB query embedding failed (%s); using lexical fallback",
                        type(exc).__name__,
                    )
        words_decide = bool(query) and query_embedding is None
        if words_decide:
            literal_query = escape_like(query)
            if literal_query not in exact_terms:
                exact_terms.append(literal_query)

        hits = await search_notes(
            self.db,
            kb_ids,
            query,
            query_embedding,
            note_filter,
            embedding_version=embedding_version,
            exact=exact_terms,
            tags=tag_terms,
            limit=over_fetch,
            weights=weights,
        )
        if words_decide:
            hits = [h for h in hits if set(h.arms) != {"recency"}]
        if not hits:
            return FoundNotes(by_words=by_words)
        # Another statement than the search: a note archived in between must
        # not come back as a live one, so the conditions are repeated.
        params: List[Any] = [[h.note_row for h in hits], list(kb_ids)]
        rows = await self.db.fetch(
            f"SELECT {NOTE_COLUMNS} FROM knowledge_index ki "
            "WHERE ki.id = ANY($1::uuid[]) AND ki.kb_id = ANY($2::uuid[]) "
            f"AND {note_filter.sql(params)}",
            *params,
        )
        by_id = {row["id"]: dict(row) for row in rows}
        notes = [(h, by_id[h.note_row]) for h in hits if h.note_row in by_id]
        return FoundNotes(self._rerank_chunks(notes)[:limit], by_words)

    @staticmethod
    def _rerank_chunks(records: List[Any]) -> List[Any]:
        """Reranker slot between RRF fusion and return (§5.1).

        v1 is a no-op passthrough that preserves the fusion order — the single
        biggest post-hybrid quality lever, but agents can grep-and-read after
        search, so a hosted/local cross-encoder reranker is a later ``rerank:
        true`` precision mode that slots in here without touching callers.
        """
        return records

    async def get_summary(
        self,
        project_id: Optional[uuid.UUID] = None,
        project_ids: Optional[List[uuid.UUID]] = None,
    ) -> Dict[str, Any]:
        """Get knowledge base summary for context injection.

        Args:
            project_id: Single project UUID (backward compat)
            project_ids: List of project UUIDs for multi-project summary

        Returns:
            Dict with note counts by type, total count, recent notes
        """
        effective_ids = project_ids or ([project_id] if project_id else [])
        if not effective_ids:
            return {"total": 0}

        if len(effective_ids) > 1:
            scope_clause = "project_id = ANY($1)"
            scope_val = effective_ids
        else:
            scope_clause = "project_id = $1"
            scope_val = effective_ids[0]

        row = await self.db.fetchrow(
            f"""
            SELECT
                COUNT(*) AS total,
                COUNT(*) FILTER (WHERE status = 'active') AS active,
                COUNT(*) FILTER (WHERE note_type = 'decision') AS decisions,
                COUNT(*) FILTER (WHERE note_type = 'learning') AS learnings,
                COUNT(*) FILTER (WHERE note_type = 'question' AND status = 'active') AS open_questions,
                COUNT(*) FILTER (WHERE note_type = 'goal') AS goals,
                COUNT(*) FILTER (WHERE note_type = 'code') AS code_notes,
                COUNT(*) FILTER (WHERE note_type = 'state') AS state_notes,
                MAX(modified_at) AS last_modified
            FROM knowledge_index
            WHERE {scope_clause}
            """,
            scope_val,
        )

        summary = dict(row) if row else {"total": 0}

        # Get 5 most recent notes
        recent = await self.db.fetch(
            f"""
            SELECT note_id, title, note_type, status, modified_at
            FROM knowledge_index
            WHERE {scope_clause} AND status = 'active'
            ORDER BY modified_at DESC
            LIMIT 5
            """,
            scope_val,
        )
        summary["recent_notes"] = [dict(r) for r in recent]

        return summary

    # =========================================================================
    # Rebuild (Recovery)
    # =========================================================================

    async def rebuild_from_notes(
        self,
        project_id: uuid.UUID,
        notes: List[Dict[str, Any]],
    ) -> int:
        """Rebuild the search index from Neo4j note data.

        Used for cold start or recovery when pgvector drifts from Neo4j.
        Nothing calls it today. Neo4j does not hold ``priority`` or
        ``ready_at``, so every rebuilt ticket comes back as normal and not
        ready; rebuild from the files (the KB reindex) to keep both.

        Args:
            project_id: Project UUID
            notes: List of note dicts from KnowledgeGraphDB.get_all_notes_for_export()

        Returns:
            Number of notes indexed
        """
        # Clear existing index for this project
        await self.db.execute(
            "DELETE FROM knowledge_index WHERE project_id = $1",
            project_id,
        )

        count = 0
        for note in notes:
            try:
                # Convert Neo4j DateTime to Python datetime if needed
                created = note.get("created")
                modified = note.get("modified")
                if hasattr(created, "to_native"):
                    created = created.to_native()
                if hasattr(modified, "to_native"):
                    modified = modified.to_native()

                await self.upsert_note(
                    note_id=note.get("id", ""),
                    project_id=project_id,
                    title=note.get("title", ""),
                    note_type=note.get("type", "learning"),
                    content=note.get("content", ""),
                    status=note.get("status", "active"),
                    confidence=note.get("confidence"),
                    tags=note.get("tags", []),
                    keywords=note.get("keywords", []),
                    job_id=uuid.UUID(note["job_id"]) if note.get("job_id") else None,
                    phase=note.get("phase"),
                    retrieval_messages=note.get("retrieval_messages", []),
                    created_at=created,
                    modified_at=modified,
                )
                count += 1
            except Exception as e:
                logger.warning(f"Failed to index note {note.get('id')}: {e}")

        logger.info(f"Rebuilt knowledge index for project {project_id}: {count} notes")
        return count

    # =========================================================================
    # Formatting
    # =========================================================================

    @staticmethod
    def format_note(
        note: KnowledgeRecord,
        index: int,
        source_alias: Optional[str] = None,
        updated: bool = False,
    ) -> str:
        """Format a single note for context injection.

        Args:
            note: KnowledgeRecord to format
            index: Display index (1-based)
            source_alias: Optional qualified KB alias for multi-KB injection
            updated: Mark the note as a newer version of one already in the
                history (append-only injection, D5)

        Returns:
            Formatted note string
        """
        meta_parts = [note.shown_type]
        if note.confidence:
            meta_parts.append(f"{note.confidence} confidence")
        if note.phase is not None:
            meta_parts.append(f"phase {note.phase}")

        meta = ", ".join(meta_parts)
        links = ""
        if note.tags:
            links = " Tags: " + ", ".join(note.tags)
        arms = getattr(note, "matched_arms", None)
        if isinstance(arms, list) and arms:
            links += f" ⟨{'+'.join(arms)}⟩"
        if updated:
            links += f" {UPDATED_ITEM_MARKER}"

        # Truncate content for injection
        content = note.content
        if len(content) > 500:
            content = content[:497] + "..."

        if source_alias:
            handle = f"{source_alias}:{note.note_id}"
            title = note.title or note.note_id
            return (
                f"[{index}] [{source_alias}] {handle} — {title} "
                f"({meta}){links}\n{content}"
            )
        return f"[{index}] ({meta}){links}\n{content}"

    @classmethod
    def assemble_knowledge_block(
        cls,
        notes: List[KnowledgeRecord],
        model: Optional[str] = None,
        bindings: Optional[List[Any]] = None,
        external_watermarks: Optional[Dict[str, Optional[str]]] = None,
        updated_keys: Optional[Iterable[str]] = None,
    ) -> str:
        """Assemble formatted knowledge block for context injection.

        Args:
            notes: List of KnowledgeRecord objects
            model: Model id used to resolve family-specific block headers
                / footer. Falls through to the default family if None.
            bindings: Optional authorized KB bindings used to source-label notes.
            external_watermarks: External alias → indexed commit used by retrieval.
            updated_keys: Presence keys (``knowledge_item_key``) of notes that
                replace an earlier version already in the history; they get
                the "(updated; ...)" marker (append-only injection, D5).

        Returns:
            Formatted knowledge block string
        """
        if not notes:
            return ""

        from shared.runtime.services.guardrails import format_nudge

        binding_by_id = {str(binding.kb_id): binding for binding in (bindings or [])}
        updated = set(updated_keys or ())
        lines = [format_nudge("knowledge_block_header", model=model), ""]
        for i, note in enumerate(notes, 1):
            kb_id = getattr(note, "kb_id", None) or getattr(note, "project_id", None)
            binding = binding_by_id.get(str(kb_id))
            source_alias = binding.alias if binding is not None else None
            lines.append(
                cls.format_note(
                    note,
                    i,
                    source_alias=source_alias,
                    updated=knowledge_item_key(note) in updated,
                )
            )
            lines.append("")

        tokens_est = sum(len(n.content) // 4 for n in notes)
        footer = format_nudge(
            "knowledge_block_footer",
            model=model,
            count=len(notes),
            tokens=f"{tokens_est:,}",
        )
        if external_watermarks:
            snapshots = ", ".join(
                f"[{alias}] {(commit or 'unavailable')}"
                for alias, commit in external_watermarks.items()
            )
            footer += f"\nExternal snapshots (as of): {snapshots}"
        lines.append(footer)
        return "\n".join(lines)


__all__ = ["KnowledgeStore", "KnowledgeRecord", "KnowledgeSearchResults"]
