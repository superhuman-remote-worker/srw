"""Reading knowledge bases for applications: the service behind ``/api/knowledge``.

The routes decide who may read; everything here works on knowledge bases the
caller was already let into. Lists and searches run on the index, which is what
Git held at the last look; the list of files is read from Git itself.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import mimetypes
import re
import uuid
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from time import perf_counter
from typing import Any

import asyncpg

from orchestrator.schemas.knowledge_bases import KnowledgeSearch, NoteFilters
from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services.kb_files import (
    AGENT_READ_LIMIT,
    MAX_NOTE_BYTES,
    MB,
    READ_LIMIT,
    FileBudget,
    Transfer,
    storage_unavailable,
)
from orchestrator.services import kb_pictures, knowledge_index as kb_index
from orchestrator.services.kb_forge import KbForgeConfigurationError, kb_client_for_repo
from orchestrator.services.kb_reindex import (
    indexable_file,
    knowledge_blob_map,
    resolve_kb_repo,
)
from shared.commit_turns import CommitTurns
from shared.runtime.knowledge.chunker import embedding_version_for_service
from shared.runtime.knowledge.note_header import as_list
from shared.runtime.knowledge.note_links import file_words
from shared.runtime.services.knowledge_queries import (
    NOTE_COLUMNS,
    NoteFilter,
    NoteLinks,
    PropertyFilter,
    SearchWeights,
    find_files,
    find_pictures,
    list_notes_page,
    read_file_links,
    read_links,
    read_note,
    read_sections,
    search_lines,
    unknown_properties,
)
from shared.runtime.services.knowledge_store import KnowledgeStore, json_object

logger = logging.getLogger(__name__)

#: How long a search waits for the embedding of its query before it goes on
#: with the words alone.
QUERY_EMBEDDING_TIMEOUT_SECONDS = 5.0
#: The folder of a project's repository that holds its notes.
ROOT = "knowledge"
_PREVIEW = 300
_SORTS = ("modified_at", "created_at", "title", "path")
_OPERATORS = ("gte", "lte", "exists")
_LINE_MODES = ("exact", "regex")


@dataclass(frozen=True)
class KnowledgeBaseDependencies:
    """Collaborators: the app database, the index and the forge."""

    store: Any
    vector_db: Any
    gitea_client: Any
    logger: Any
    knowledge_index: kb_index.KnowledgeIndexDependencies
    #: This application's waiting lines for writing, one per branch.
    turns: CommitTurns
    knowledge_file_max_bytes: int = 25 * MB
    file_budget: FileBudget = field(default_factory=FileBudget)
    transfer: Transfer | None = None

    async def hold(self, size: int) -> None:
        if self.transfer:
            await self.transfer.reserve(self.file_budget, size)


# =============================================================================
# What an answer looks like
# =============================================================================


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.astimezone(timezone.utc).isoformat()


def _index_state(row: Mapping[str, Any], *, model: bool) -> dict[str, Any]:
    state: dict[str, Any] = {"text": "ready" if row["blob_sha"] else "pending"}
    if row["embedding_version"]:
        state["embedding"] = "ready"
    elif not model:
        state["embedding"] = "off"
    elif row["embed_error"]:
        state["embedding"] = "failed"
        state["error"] = row["embed_error"]
        state["next_attempt_at"] = _iso(row["embed_after"])
    else:
        state["embedding"] = "pending"
    return state


def _links_json(links: NoteLinks, *, full: bool) -> dict[str, Any]:
    answer: dict[str, Any] = {
        "out": len(links.outgoing),
        "in": len(links.incoming),
        "open": len(links.unresolved),
    }
    if full:
        answer["outgoing"] = [{"id": i, "title": t} for i, t in links.outgoing]
        answer["incoming"] = [{"id": i, "title": t} for i, t in links.incoming]
        answer["unresolved"] = links.unresolved
    return answer


def note_json(kb: KnowledgeBase, row: Mapping[str, Any], *, model: bool) -> dict:
    """A note as the API shows it, without its text."""
    properties = json_object(row["properties"])
    can_write = kb.writable
    return {
        "id": row["note_id"],
        "kb_id": str(kb.id),
        "path": row["path"],
        "title": row["title"],
        "type": row["derived_type"] or row["note_type"],
        "type_derived": row["derived_type"] is not None,
        "status": row["status"],
        "superseded_by": row["superseded_by"],
        "description": row["description"],
        "tags": list(row["tags"] or []),
        "aliases": [str(a) for a in as_list((properties or {}).get("aliases"))],
        "properties": properties,
        "version": row["blob_sha"],
        "created_at": _iso(row["created_at"]),
        "modified_at": _iso(
            row["changed_at"] or row["modified_at"] or row["indexed_at"]
        ),
        "index": _index_state(row, model=model),
        "access": {
            "can_edit": can_write and not kb.archived,
            "can_delete": can_write,
        },
    }


# =============================================================================
# Filters
# =============================================================================


def _invalid(message: str, code: str = "invalid_parameter") -> KnowledgeApiError:
    return KnowledgeApiError(422, code, message)


def _text(value: Any) -> str:
    """A JSON value as the index compares it: what stands in the header."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def note_filter(filters: NoteFilters) -> NoteFilter:
    """The filters of a request as the queries take them."""
    properties: list[PropertyFilter] = []
    for name, wanted in filters.properties.items():
        if not isinstance(wanted, dict):
            properties.append(PropertyFilter(name, "eq", _text(wanted)))
            continue
        for op, value in wanted.items():
            if op not in _OPERATORS:
                raise _invalid(
                    f"'{op}' is no comparison for the field '{name}': use a value, "
                    "or an object with gte, lte or exists"
                )
            properties.append(PropertyFilter(name, op, _text(value)))

    def moment(value: datetime | None) -> datetime | None:
        if value is not None and value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value

    return NoteFilter(
        types=tuple(filters.type),
        statuses=tuple(filters.status),
        tags=tuple(tag.strip().lower() for tag in filters.tag),
        all_tags=filters.tag_mode == "all",
        path_prefix=filters.path_prefix,
        modified_after=moment(filters.modified_after),
        modified_before=moment(filters.modified_before),
        properties=tuple(properties),
    )


@dataclass(frozen=True)
class NoteListRequest:
    """``GET …/notes``: which notes, in which order, and how much of them."""

    filters: NoteFilters
    sort: str = "modified_at"
    descending: bool = True
    limit: int = 50
    cursor: str | None = None
    include: tuple[str, ...] = ()

    @property
    def digest(self) -> int:
        """Ties a cursor to the list it came from."""
        asked = [self.filters.model_dump(mode="json"), self.sort, self.descending]
        return binascii.crc32(json.dumps(asked, sort_keys=True).encode())


def parse_note_list(query: Sequence[tuple[str, str]]) -> NoteListRequest:
    """The parameters of ``GET …/notes``.

    Read by hand because the names of header fields are part of them
    (``property.due.gte=2027-01-01``), and so that a misspelled parameter is
    refused instead of ignored.
    """
    filters: dict[str, Any] = {"type": [], "status": [], "tag": [], "properties": {}}
    single: dict[str, str] = {}
    include: list[str] = []
    for name, value in query:
        if name in ("type", "status", "tag"):
            filters[name].append(value)
        elif name == "include":
            include += [part.strip() for part in value.split(",") if part.strip()]
        elif name.startswith("property.") and len(name) > len("property."):
            field, dot, op = name.removeprefix("property.").rpartition(".")
            asked = filters["properties"]
            if not dot or op not in _OPERATORS:
                field, op = name.removeprefix("property."), ""
            if field in asked and (not op or not isinstance(asked[field], dict)):
                raise _invalid(f"The field '{field}' is asked for twice")
            if op:
                asked.setdefault(field, {})[op] = value
            else:
                asked[field] = value
        elif name in (
            "tag_mode",
            "path_prefix",
            "modified_after",
            "modified_before",
            "sort",
            "order",
            "limit",
            "cursor",
        ):
            single[name] = value
        else:
            raise _invalid(f"There is no parameter '{name}'")

    sort = single.pop("sort", "modified_at")
    if sort not in _SORTS and not sort.startswith("property."):
        raise _invalid(f"sort is one of {', '.join(_SORTS)} or property.<name>")
    order = single.pop("order", None)
    if order not in (None, "asc", "desc"):
        raise _invalid("order is asc or desc")
    if unknown := sorted(set(include) - {"body", "links"}):
        raise _invalid(f"include knows body and links, not {', '.join(unknown)}")
    limit = single.pop("limit", "50")
    if not limit.isdecimal() or not 1 <= int(limit) <= 500:
        raise _invalid("limit is a number from 1 to 500")
    cursor = single.pop("cursor", None)
    for name in {"modified_after", "modified_before"} & set(single):
        # A plus sign means a space in an address, and few people escape it.
        single[name] = re.sub(r"(T.*) (\d\d:\d\d)$", r"\1+\2", single[name])
    try:
        parsed = NoteFilters.model_validate({**filters, **single})
    except ValueError as exc:
        first = exc.errors()[0]  # type: ignore[attr-defined]
        where = ".".join(str(part) for part in first["loc"][:1])
        raise _invalid(f"{where}: {first['msg']}") from exc
    return NoteListRequest(
        filters=parsed,
        sort=sort,
        # Newest first, but names from A to Z.
        descending=order == "desc" if order else sort.endswith("_at"),
        limit=int(limit),
        cursor=cursor,
        include=tuple(include),
    )


def _read_cursor(request: NoteListRequest) -> int:
    if request.cursor is None:
        return 0
    try:
        offset, digest = json.loads(base64.urlsafe_b64decode(request.cursor.encode()))
        if digest == request.digest and int(offset) > 0:
            return int(offset)
    except (ValueError, TypeError):
        pass
    raise _invalid(
        "This cursor does not belong to this list. Keep filters and order the "
        "same while paging, and leave the cursor out to begin",
        "invalid_cursor",
    )


def _next_cursor(request: NoteListRequest, offset: int) -> str:
    text = json.dumps([offset, request.digest], separators=(",", ":"))
    return base64.urlsafe_b64encode(text.encode()).decode()


# =============================================================================
# Notes
# =============================================================================


async def embedding_service(dependencies: KnowledgeBaseDependencies) -> Any | None:
    try:
        return await kb_index.build_kb_embedding_service(
            dependencies=dependencies.knowledge_index
        )
    except Exception as exc:
        dependencies.logger.warning("knowledge API: no embedding service: %s", exc)
        return None


async def picture_service(dependencies: KnowledgeBaseDependencies) -> Any | None:
    try:
        return await kb_index.build_kb_picture_service(dependencies.knowledge_index)
    except Exception as exc:
        dependencies.logger.warning("knowledge API: no picture service: %s", exc)
        return None


async def _has_model(
    rows: Sequence[Mapping[str, Any]], dependencies: KnowledgeBaseDependencies
) -> bool:
    """Whether vectors will come; only asked when some are missing."""
    if all(row["embedding_version"] for row in rows):
        return True
    return await embedding_service(dependencies) is not None


async def list_notes(
    kb: KnowledgeBase,
    request: NoteListRequest,
    *,
    dependencies: KnowledgeBaseDependencies,
) -> dict[str, Any]:
    db = dependencies.vector_db
    offset = _read_cursor(request)
    rows, total = await list_notes_page(
        db,
        kb.id,
        note_filter(request.filters),
        sort=request.sort,
        descending=request.descending,
        limit=request.limit,
        offset=offset,
    )
    model = await _has_model(rows, dependencies)
    links = await read_links(db, kb.id, rows) if "links" in request.include else {}
    notes = []
    for row in rows:
        note = note_json(kb, row, model=model)
        if "body" in request.include:
            note["body"] = row["content"]
        else:
            note["preview"] = row["content"][:_PREVIEW]
        if links:
            note["links"] = _links_json(links[row["id"]], full=True)
        notes.append(note)
    names = list(request.filters.properties)
    if request.sort.startswith("property."):
        names.append(request.sort.removeprefix("property."))
    seen = offset + len(rows)
    return {
        "notes": notes,
        "total": total,
        "cursor": _next_cursor(request, seen) if rows and seen < total else None,
        "unknown_properties": await unknown_properties(db, [kb.id], names),
    }


async def get_note(
    kb: KnowledgeBase,
    note_id: str,
    *,
    include: Sequence[str] = (),
    dependencies: KnowledgeBaseDependencies,
) -> dict[str, Any]:
    db = dependencies.vector_db
    row = await read_note(db, kb.id, note_id)
    if row is None:
        raise KnowledgeApiError(
            404, "not_found", f"There is no note '{note_id}' in this knowledge base"
        )
    note = note_json(kb, row, model=await _has_model([row], dependencies))
    note["body"] = row["content"]
    links = await read_links(db, kb.id, [row])
    note["links"] = _links_json(links[row["id"]], full="links" in include)
    return note


# =============================================================================
# Search
# =============================================================================


@dataclass
class _QueryEmbedding:
    """Let KnowledgeStore handle a failed request just as it does for agents."""

    service: Any
    result: list[float] | Exception | None = None

    async def embed_query(self, text: str) -> list[float]:
        if isinstance(self.result, Exception):
            raise self.result
        assert self.result is not None
        return self.result


async def search_embeddings(
    dependencies: KnowledgeBaseDependencies,
    query: str,
    *,
    notes: bool,
    files: bool,
    hybrid: bool,
    timeout: float,
) -> tuple[_QueryEmbedding | None, _QueryEmbedding | None]:
    """Start both requests together. A shared model still has two storage lengths."""
    text = await embedding_service(dependencies) if notes and hybrid else None
    pictures = None
    if files:
        try:
            pictures = await kb_index.build_kb_picture_service(
                dependencies.knowledge_index
            )
        except Exception as exc:
            dependencies.logger.warning("No picture embedding service: %s", exc)
    note = _QueryEmbedding(text) if text else None
    picture = _QueryEmbedding(pictures) if pictures else None
    if not hybrid:
        return note, picture
    deadline = asyncio.get_running_loop().time() + timeout

    async def embed(target: _QueryEmbedding) -> None:
        try:
            async with asyncio.timeout_at(deadline):
                target.result = await target.service.embed_query(query)
        except Exception as exc:
            target.result = exc

    if note and picture and pictures.same_model(text):
        await embed(note)
        picture.result = note.result
    else:
        await asyncio.gather(*(embed(target) for target in (note, picture) if target))
    return note, picture


def _excerpt(content: str, query: str) -> str:
    """The text around the query, for a hit without a section of its own."""
    at = content.lower().find(query.lower())
    start = max(0, at - _PREVIEW // 3)
    return content[start : start + _PREVIEW].strip()


async def _count_pending(db: Any, kb_ids: list[uuid.UUID], wanted: NoteFilter) -> int:
    params: list[Any] = [kb_ids]
    return int(
        await db.fetchval(
            "SELECT COUNT(*) FROM knowledge_index ki "
            "WHERE ki.kb_id = ANY($1::uuid[]) AND ki.embedding_version IS NULL "
            f"AND {wanted.sql(params)}",
            *params,
        )
        or 0
    )


async def search(
    bases: Sequence[KnowledgeBase],
    body: KnowledgeSearch,
    *,
    dependencies: KnowledgeBaseDependencies,
    agent: bool = False,
) -> dict[str, Any]:
    """Search ``bases``: by meaning and words, by words, or line by line.

    By meaning it is the agents' own search, so the same question brings the
    same notes in the same order. Without ``status`` only active notes count,
    as for the agents.
    """
    query = body.query.strip()
    if not query:
        raise _invalid("query must not be empty")
    filters = body if body.status else body.model_copy(update={"status": ["active"]})
    wanted = note_filter(filters)
    ids = _file_ids(bases, body)
    only = "note" not in body.kind
    note, picture = await search_embeddings(
        dependencies,
        query,
        notes=bool(bases) and not only and not agent,
        files=bool(ids),
        hybrid=body.mode == "hybrid",
        timeout=QUERY_EMBEDDING_TIMEOUT_SECONDS,
    )
    answer = {}
    if not agent:
        answer = await _search_notes(
            bases, body, wanted, note, dependencies=dependencies
        )
    files = await search_file_index(
        dependencies.vector_db,
        ids,
        body.query,
        mode=body.mode,
        wanted=wanted,
        files_only=only,
        limit=body.limit if only else 5,
        picture=picture,
        agent=agent,
    )
    return {**answer, **files.answer()}


async def _search_notes(
    bases: Sequence[KnowledgeBase],
    body: KnowledgeSearch,
    wanted: NoteFilter,
    embedding: _QueryEmbedding | None,
    *,
    dependencies: KnowledgeBaseDependencies,
) -> dict[str, Any]:
    query = body.query.strip()
    by_id = {kb.id: kb for kb in bases}
    answer: dict[str, Any] = {"mode": body.mode, "notice": None, "hits": []}
    if not by_id:
        return {**answer, "pending": 0, "unknown_properties": []}
    kb_ids = list(by_id)
    db = dependencies.vector_db
    answer["unknown_properties"] = await unknown_properties(db, kb_ids, body.properties)
    if "note" not in body.kind:
        if body.mode in _LINE_MODES:
            return {**answer, "total": 0, "matching_notes": 0}
        return {**answer, "pending": 0}
    if body.mode in _LINE_MODES:
        return {**answer, **await _search_lines(by_id, body, wanted, dependencies)}

    service = embedding.service if embedding else None
    store = KnowledgeStore(db=db, embedding_service=embedding)
    found = await store.find_notes(
        kb_ids,
        query,
        wanted,
        words_only=body.mode == "words",
        embedding_version=embedding_version_for_service(service) if service else None,
        limit=body.limit,
    )
    if found.by_words:
        answer["mode"] = "words"
        answer["notice"] = (
            "The search by meaning is not available now, so only words were compared"
            if service
            else "This installation has no embedding model, so only words were compared"
        )
    sections = await read_sections(
        db, [hit.chunk for hit, _ in found.notes if hit.chunk], query
    )
    model = service is not None or await _has_model(
        [row for _, row in found.notes], dependencies
    )
    for hit, row in found.notes:
        section, snippet = sections.get(
            hit.chunk, (None, _excerpt(row["content"], query))
        )
        answer["hits"].append(
            {
                "note": note_json(by_id[row["kb_id"]], row, model=model),
                "score": round(hit.score, 6),
                "section": section or None,
                "snippet": snippet,
            }
        )
    answer["pending"] = await _count_pending(db, kb_ids, wanted)
    return answer


@contextmanager
def _pattern_errors() -> Iterator[None]:
    try:
        yield
    except ValueError as exc:
        raise _invalid(str(exc)) from exc
    except asyncpg.InvalidRegularExpressionError as exc:
        raise _invalid(
            f"The regular expression cannot be read: {exc}", "invalid_pattern"
        ) from exc
    except asyncpg.QueryCanceledError as exc:
        raise _invalid(
            "This pattern takes too long. Make it simpler, or narrow the search "
            "with a filter",
            "search_too_slow",
        ) from exc


def _file_media_type(path: str) -> str:
    # Search has only the name. Downloads still check the bytes themselves.
    suffix = path.rsplit(".", 1)[-1].lower()
    if suffix in ("heic", "webp"):
        return "image/" + suffix
    return mimetypes.guess_type(path)[0] or "application/octet-stream"


class _FileResults(list[dict]):
    notice: str | None = None
    pending: int = 0

    def answer(self) -> dict:
        return {
            "files": self,
            "files_notice": self.notice,
            "pending_files": self.pending,
        }


def _file_ids(bases: Sequence[KnowledgeBase], body: KnowledgeSearch) -> list[uuid.UUID]:
    if (
        "file" not in body.kind
        or body.type
        or body.tag
        or body.properties
        or (body.status and "active" not in body.status)
    ):
        return []
    return [kb.id for kb in bases if kb.connector is None]


async def search_files(
    bases: Sequence[KnowledgeBase],
    body: KnowledgeSearch,
    *,
    dependencies: KnowledgeBaseDependencies,
) -> list[dict]:
    """Agents already search notes themselves, with their own model."""
    result = await search(bases, body, dependencies=dependencies, agent=True)
    return result["files"]


async def search_file_index(
    db: Any,
    ids: Sequence[uuid.UUID],
    query: str,
    *,
    mode: str = "words",
    wanted: NoteFilter = NoteFilter(),
    files_only: bool = False,
    limit: int = 5,
    picture: _QueryEmbedding | None = None,
    agent: bool = False,
) -> _FileResults:
    """The project route and the knowledge base API read the same index."""
    if not ids:
        return _FileResults()
    max_bytes = AGENT_READ_LIMIT if agent else READ_LIMIT
    pattern = mode in _LINE_MODES
    # Fuse before the final cut: second place in both lists can beat either first.
    depth = 50 if picture and mode == "hybrid" else limit
    try:
        with _pattern_errors():
            matches = await find_files(
                db,
                ids,
                query if pattern else sorted(set(file_words(query).split())),
                wanted,
                max_bytes=max_bytes,
                regex=mode == "regex",
                files_only=files_only,
                pictures_seen=mode == "hybrid"
                and picture is not None
                and not isinstance(picture.result, Exception),
                limit=depth,
            )
    except asyncpg.UndefinedTableError:
        return _FileResults()

    nearby = []
    notice = None
    pending = 0
    if picture:
        model = picture.service
        vector = None
        if mode == "hybrid":
            if isinstance(picture.result, Exception):
                notice = "Pictures were searched by name only, because the picture model did not answer"
            else:
                vector = model.short_query(picture.result)
                if model.min_score is None:
                    notice = "Closest pictures; this model has no lowest score"
        start = perf_counter()
        try:
            rows = await find_pictures(
                db,
                ids,
                kb_index.picture_stamp(model),
                vector,
                wanted,
                depth,
                max_bytes=max_bytes,
            )
        except asyncpg.UndefinedTableError:
            # During an upgrade the name index may predate the vector table.
            rows = []
        if rows:
            pending = rows[0]["pending_files"]
        if mode == "hybrid":
            logger.debug(
                "Picture search compared %d vectors in %.1f ms",
                rows[0]["compared"] if rows else 0,
                (perf_counter() - start) * 1000,
            )
            nearby = [
                row
                for row in rows
                if row["distance"] is not None
                and (
                    files_only
                    or model.min_score is None
                    or 1 - row["distance"] >= model.min_score
                )
            ]
    files = await _merge_files(db, [matches, nearby], limit, agent=agent)
    files.notice = notice
    files.pending = pending
    return files


async def _merge_files(
    db: Any, parts: Sequence[list], limit: int, *, agent: bool = False
) -> _FileResults:
    """Fuse the ranked lists by place, keeping paths in different bases apart."""
    results = {}
    scores = defaultdict(float)
    for part in parts:
        for rank, row in enumerate(part, 1):
            key = row["kb_id"], row["path"]
            results[key] = row
            scores[key] += 1 / (SearchWeights.rrf_k + rank)
    named = {(row["kb_id"], row["path"]) for row in parts[0]} if agent else set()
    keys = sorted(scores, key=scores.__getitem__, reverse=True)[:limit]
    links = await read_file_links(db, keys)
    files = _FileResults()
    for key in keys:
        row = results[key]
        files.append(
            {
                "path": row["path"],
                "version": row["blob_sha"],
                "size": row["size"],
                "kind": "file",
                "kb_id": str(row["kb_id"]),
                "media_type": _file_media_type(row["path"]),
                "modified_at": _iso(row["changed_at"]),
                "score": round(scores[key], 6),
                "links": links[key],
            }
        )
        if agent and key not in named:
            files[-1]["picture_only"] = True
    return files


async def _search_lines(
    by_id: dict[uuid.UUID, KnowledgeBase],
    body: KnowledgeSearch,
    wanted: NoteFilter,
    dependencies: KnowledgeBaseDependencies,
) -> dict[str, Any]:
    db = dependencies.vector_db
    with _pattern_errors():
        lines, total, notes = await search_lines(
            db,
            list(by_id),
            body.query,
            wanted,
            regex=body.mode == "regex",
            limit=body.limit,
            context=body.context,
        )
    rows = {
        row["id"]: dict(row)
        for row in await db.fetch(
            f"SELECT {NOTE_COLUMNS} FROM knowledge_index ki "
            "WHERE ki.id = ANY($1::uuid[])",
            list({hit.note_row for hit in lines}),
        )
    }
    model = await _has_model(list(rows.values()), dependencies)
    hits = []
    for hit in lines:
        row = rows.get(hit.note_row)
        if row is None:
            continue
        first = row["body_line"]
        hits.append(
            {
                "note": note_json(by_id[hit.kb_id], row, model=model),
                # In the file, header included; unknown until the next sweep
                # for a note stored by an older version.
                "line": first + hit.line_no - 1 if first else None,
                "text": hit.line,
                "before": hit.before,
                "after": hit.after,
            }
        )
    return {"hits": hits, "total": total, "matching_notes": notes}


# =============================================================================
# Knowledge bases
# =============================================================================

_COUNTS = """
    SELECT kb_id, COUNT(*) AS notes,
           COUNT(*) FILTER (WHERE embedding_version IS NOT NULL) AS embedded,
           COUNT(*) FILTER (WHERE embedding_version IS NULL
                              AND embed_error IS NOT NULL) AS failed
    FROM knowledge_index
    WHERE kb_id = ANY($1::uuid[]) AND path IS NOT NULL
    GROUP BY kb_id
"""


def _base_json(
    kb: KnowledgeBase, counts: Mapping[str, Any] | None, mark: Mapping[str, Any] | None
) -> dict[str, Any]:
    return {
        "id": str(kb.id),
        "name": kb.name,
        "kind": "project" if kb.connector is None else "connected",
        "role": kb.role,
        "member": kb.member,
        "archived": kb.archived,
        "access": {
            "can_edit": kb.writable and not kb.archived,
            "can_delete": kb.writable,
        },
        "notes": int(counts["notes"]) if counts else 0,
        "state": str(mark["status"]) if mark else "pending",
    }


async def list_bases(
    bases: Sequence[KnowledgeBase], *, dependencies: KnowledgeBaseDependencies
) -> dict[str, Any]:
    db, ids = dependencies.vector_db, [kb.id for kb in bases]
    counts = {row["kb_id"]: row for row in await db.fetch(_COUNTS, ids)}
    marks = {
        row["kb_id"]: row
        for row in await db.fetch(
            "SELECT kb_id, status FROM kb_index_watermark "
            "WHERE kb_id = ANY($1::uuid[])",
            ids,
        )
    }
    return {
        "bases": [_base_json(kb, counts.get(kb.id), marks.get(kb.id)) for kb in bases]
    }


async def get_base(
    kb: KnowledgeBase, *, dependencies: KnowledgeBaseDependencies
) -> dict[str, Any]:
    """One knowledge base with the state of its index and what is in it."""
    db = dependencies.vector_db
    counts = await db.fetchrow(_COUNTS, [kb.id])
    mark = await db.fetchrow("SELECT * FROM kb_index_watermark WHERE kb_id = $1", kb.id)
    skipped = await db.fetch(
        "SELECT path, reason FROM knowledge_skipped_files WHERE kb_id = $1 "
        "ORDER BY path",
        kb.id,
    )
    groups = await db.fetch(
        """
        SELECT 'types' AS kind, COALESCE(derived_type, note_type) AS name,
               COUNT(*) AS n
        FROM knowledge_index WHERE kb_id = $1 AND path IS NOT NULL GROUP BY 2
        UNION ALL
        SELECT 'statuses', status, COUNT(*)
        FROM knowledge_index WHERE kb_id = $1 AND path IS NOT NULL GROUP BY 2
        UNION ALL
        SELECT 'tags', tag, COUNT(*)
        FROM knowledge_index, unnest(tags) AS tag
        WHERE kb_id = $1 AND path IS NOT NULL GROUP BY 2
        ORDER BY 3 DESC, 2
        """,
        kb.id,
    )
    service = await embedding_service(dependencies)
    notes, embedded, failed = (
        (counts["notes"], counts["embedded"], counts["failed"]) if counts else (0, 0, 0)
    )
    answer = _base_json(kb, counts, mark)
    answer["limits"] = {
        "note_bytes": MAX_NOTE_BYTES,
        "file_bytes": dependencies.knowledge_file_max_bytes,
    }
    state = answer.pop("state")
    answer["index"] = {
        "state": state,
        "indexed_commit": mark["indexed_commit"] if mark else None,
        "newest_commit": mark["source_head"] if mark else None,
        "checked_at": _iso(mark["last_attempt_at"]) if mark else None,
        "last_error": mark["last_error"] if mark else None,
        "embedding": "on" if service is not None else "off",
        "model": getattr(service, "model", None),
        "embedded": embedded,
        "failed": failed,
        "pending": notes - embedded - failed,
        "skipped": [{"path": r["path"], "reason": r["reason"]} for r in skipped],
        "files": None
        if kb.connector is not None
        else await kb_pictures.summary(db, kb.id, await picture_service(dependencies)),
    }
    for kind in ("types", "statuses", "tags"):
        answer[kind] = {r["name"]: r["n"] for r in groups if r["kind"] == kind}
    return answer


async def refresh(
    kb: KnowledgeBase, *, full: bool, dependencies: KnowledgeBaseDependencies
) -> dict[str, Any]:
    """Have the index look at Git now; the work goes on after the answer."""
    index = dependencies.knowledge_index
    if kb.connector is not None:
        kb_index.schedule_kb_datasource_reindex(
            str(kb.id), force_full=full, dependencies=index
        )
        return {"status": "scheduled"}
    await repository(kb, dependencies)
    look_at_git(kb, full=full, dependencies=dependencies)
    return {"status": "scheduled"}


def look_at_git(
    kb: KnowledgeBase,
    *,
    full: bool = False,
    after_write: bool = False,
    dependencies: KnowledgeBaseDependencies,
) -> asyncio.Task[dict[str, Any]]:
    """Have the index of a project's own knowledge base take in what is new.

    The task goes on when its caller leaves. It never raises: a run that
    failed has the status ``failed``.
    """
    index = dependencies.knowledge_index
    logger = dependencies.logger

    async def run() -> dict[str, Any]:
        try:
            return await kb_index.reindex_project_kb(
                str(kb.id), force_full=full, dependencies=index
            )
        except Exception:
            logger.exception("knowledge API: reindex of %s failed", kb.id)
            return {"status": "failed"}

    if after_write:
        return index.tasks.refresh_after_write(str(kb.id), run)
    return index.tasks.schedule(str(kb.id), run(), name=f"kb-reindex-{str(kb.id)[:8]}")


# =============================================================================
# Files
# =============================================================================


async def repository(
    kb: KnowledgeBase, dependencies: KnowledgeBaseDependencies
) -> tuple[Any, Any]:
    """The project's repository and the client that reads it."""
    kb.require_project()
    ref = await resolve_kb_repo(dependencies.store, str(kb.id))
    if ref is None:
        raise KnowledgeApiError(
            409, "no_repository", "This project has no repository for its notes yet"
        )
    try:
        client = await kb_client_for_repo(
            dependencies.store, dependencies.gitea_client, ref
        )
    except KbForgeConfigurationError as exc:
        raise KnowledgeApiError(409, "no_repository", str(exc)) from exc
    return ref, client


async def list_files(
    kb: KnowledgeBase,
    *,
    path_prefix: str | None = None,
    links: bool = False,
    dependencies: KnowledgeBaseDependencies,
) -> dict[str, Any]:
    """Every file of the knowledge folder as Git has it now.

    A Markdown file that is no note says why: its header cannot be read, or
    its id belongs to another file. ``pending`` says that the index has not
    looked at this version yet.
    """
    ref, client = await repository(kb, dependencies)
    tree = await client.list_tree(ref.repo, ref.branch)
    if tree is None:
        raise storage_unavailable()
    db = dependencies.vector_db
    notes = {
        row["path"]: row
        for row in await db.fetch(
            "SELECT path, note_id, blob_sha FROM knowledge_index "
            "WHERE kb_id = $1 AND path IS NOT NULL",
            kb.id,
        )
    }
    skipped = {
        (row["path"], row["blob_sha"]): row["reason"]
        for row in await db.fetch(
            "SELECT path, blob_sha, reason FROM knowledge_skipped_files "
            "WHERE kb_id = $1",
            kb.id,
        )
    }
    service = await picture_service(dependencies)
    pictures = await kb_pictures.file_rows(
        db, kb.id, kb_index.picture_stamp(service) if service else None
    )
    markdown = knowledge_blob_map(tree, ROOT)
    files = []
    for entry in tree:
        path = str(entry.get("path") or "")
        if entry.get("type") != "blob" or not path.startswith(f"{ROOT}/"):
            continue
        if path_prefix and not path.startswith(path_prefix):
            continue
        version = str(entry.get("sha") or "")
        file = {
            "path": path,
            "version": version,
            "size": entry.get("size"),
            "kind": "note" if path in markdown else "file",
        }
        if path in markdown:
            row, reason = notes.get(path), skipped.get((path, version))
            file["note_id"] = row["note_id"] if row else None
            file["error"] = reason
            file["pending"] = reason is None and (
                row is None or row["blob_sha"] != version
            )
        elif indexable_file(entry) and (
            state := kb_pictures.file_state(
                path, version, pictures, service is not None
            )
        ):
            file["index"] = state
        files.append(file)
    if links:
        other = [file for file in files if file["kind"] == "file"]
        incoming = await read_file_links(db, [(kb.id, f["path"]) for f in other])
        for file in other:
            file["links"] = incoming[kb.id, file["path"]]
    files.sort(key=lambda file: file["path"])
    return {"files": files, "total": len(files)}


__all__ = [
    "KnowledgeBaseDependencies",
    "NoteListRequest",
    "get_base",
    "embedding_service",
    "get_note",
    "list_bases",
    "list_files",
    "list_notes",
    "look_at_git",
    "note_filter",
    "note_json",
    "storage_unavailable",
    "parse_note_list",
    "refresh",
    "repository",
    "search",
    "search_embeddings",
    "search_file_index",
    "search_files",
    "storage_unavailable",
]
