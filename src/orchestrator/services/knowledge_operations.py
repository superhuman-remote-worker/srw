"""Read project notes and serve internal knowledge operations."""

from __future__ import annotations

import asyncio
import logging
import uuid
from dataclasses import dataclass, field
from typing import Any

from fastapi import HTTPException

from orchestrator.schemas.knowledge import (
    KnowledgeDeleteRequest,
    KnowledgeMaterializeRequest,
    KnowledgeProjectionRequest,
    KnowledgeSearchRequest,
)
from orchestrator.services.knowledge_bases import (
    KnowledgeBaseDependencies,
    search_file_index,
)
from orchestrator.services.knowledge_projection import KnowledgeGraphHandle
from shared.commit_turns import CommitTurns
from shared.runtime.knowledge.note_changes import NoteChange
from shared.runtime.services.knowledge_store import SHOWN_NOTE_TYPE_SQL, json_object

# The note view lists at most this many direct links; the answer's
# ``relationships_total`` counts them all.
NOTE_VIEW_LINK_LIMIT = 100

# How long a search waits for the embedding of its query before it goes on with
# the words alone.
QUERY_EMBEDDING_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True)
class KnowledgeOperationDependencies(KnowledgeBaseDependencies):
    """Both HTTP surfaces share the same branch queue and optional graph."""

    graph: KnowledgeGraphHandle | None = None
    turns: CommitTurns = field(default_factory=CommitTurns, kw_only=True)


# =============================================================================
# Reads
# =============================================================================


def _with_shown_type(row: dict[str, Any]) -> dict[str, Any]:
    """A ``knowledge_index`` row as the API answers it.

    ``note_type`` is the type to show. When the note's file names none it comes
    from its tag or folder, and ``note_type_derived`` says so: such an issue is
    in no backlog, and such a plan does not expire. ``properties`` is the
    file's whole header.
    """
    if "properties" in row:
        row["properties"] = json_object(row["properties"])
    derived = row.pop("derived_type", None)
    row["note_type_derived"] = derived is not None
    if derived is not None:
        row["note_type"] = derived
    return row


async def get_knowledge_summary(
    project_id: str, *, dependencies: KnowledgeOperationDependencies
) -> dict[str, Any]:
    """Get knowledge base summary statistics for a project. F5: member-only."""
    try:
        async with dependencies.vector_db.acquire() as conn:
            # Counts by type
            type_rows = await conn.fetch(
                f"SELECT {SHOWN_NOTE_TYPE_SQL} AS note_type, COUNT(*) as cnt "
                "FROM knowledge_index "
                "WHERE project_id = $1 GROUP BY 1 ORDER BY cnt DESC",
                project_id,
            )
            by_type = {r["note_type"]: r["cnt"] for r in type_rows}

            # Counts by status
            status_rows = await conn.fetch(
                "SELECT status, COUNT(*) as cnt FROM knowledge_index "
                "WHERE project_id = $1 GROUP BY status ORDER BY cnt DESC",
                project_id,
            )
            by_status = {r["status"]: r["cnt"] for r in status_rows}

            # Total
            total = sum(by_type.values())

            # Recent notes (last 5)
            recent_rows = await conn.fetch(
                "SELECT note_id, title, note_type, derived_type, status, "
                "modified_at "
                "FROM knowledge_index WHERE project_id = $1 "
                "ORDER BY modified_at DESC LIMIT 5",
                project_id,
            )
            recent = [_with_shown_type(dict(r)) for r in recent_rows]

        # kb_gardening G10: hygiene counters beside the raw totals, so the
        # cockpit and MCP summary can show retired-but-on-disk, orphaned
        # nursery, and the oldest tombstone. Best-effort — never fails the
        # summary.
        gardening: dict[str, Any] | None = None
        try:
            from uuid import UUID as _UUID

            from shared.runtime.services.knowledge_store import KnowledgeStore

            gardening = await KnowledgeStore(
                db=dependencies.vector_db, embedding_service=None
            ).get_gardening_health(_UUID(project_id))
        except Exception:
            dependencies.logger.debug(
                "knowledge summary: gardening health unavailable for %s",
                project_id,
                exc_info=True,
            )

        return {
            "total": total,
            "by_type": by_type,
            "by_status": by_status,
            "recent": recent,
            "gardening": gardening,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def list_knowledge_notes(
    project_id: str,
    *,
    note_type: str | None,
    status: str | None,
    tag: str | None,
    job_id: str | None,
    limit: int,
    offset: int,
    dependencies: KnowledgeOperationDependencies,
) -> dict[str, Any]:
    """List knowledge notes for a project with optional filters. F5: member-only.

    ``note_type`` matches the type the answer shows (:func:`_with_shown_type`).
    """
    try:
        async with dependencies.vector_db.acquire() as conn:
            conditions = ["project_id = $1"]
            params: list[Any] = [project_id]
            idx = 2

            if note_type:
                conditions.append(f"{SHOWN_NOTE_TYPE_SQL} = ${idx}")
                params.append(note_type)
                idx += 1
            if status:
                conditions.append(f"status = ${idx}")
                params.append(status)
                idx += 1
            if tag:
                conditions.append(f"${idx} = ANY(tags)")
                params.append(tag)
                idx += 1
            if job_id:
                conditions.append(f"job_id = ${idx}::uuid")
                params.append(job_id)
                idx += 1

            where = " AND ".join(conditions)

            # Count total
            count_row = await conn.fetchrow(
                f"SELECT COUNT(*) as cnt FROM knowledge_index WHERE {where}",
                *params,
            )
            total = count_row["cnt"] if count_row else 0

            # Fetch page
            params.extend([limit, offset])
            rows = await conn.fetch(
                f"SELECT id, note_id, title, note_type, derived_type, status, "
                f"confidence, "
                f"tags, keywords, job_id, phase, "
                f"LEFT(content, 300) as content_preview, "
                f"created_at, modified_at "
                f"FROM knowledge_index WHERE {where} "
                f"ORDER BY modified_at DESC "
                f"LIMIT ${idx} OFFSET ${idx + 1}",
                *params,
            )
            notes = [_with_shown_type(dict(r)) for r in rows]

        return {"notes": notes, "total": total, "limit": limit, "offset": offset}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def get_knowledge_note(
    project_id: str, note_id: str, *, dependencies: KnowledgeOperationDependencies
) -> dict[str, Any]:
    """Get a single knowledge note with full content. F5: member-only."""
    try:
        async with dependencies.vector_db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM knowledge_index WHERE project_id = $1 AND note_id = $2",
                project_id,
                note_id,
            )
        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Note '{note_id}' not found in project '{project_id}'",
            )
        result = _with_shown_type(dict(row))
        # Remove binary/vector fields from response
        result.pop("embedding", None)
        result.pop("search_doc", None)

        # The note's direct links, from the link table on every install: the
        # same walk as the agent's kb_related, one hop. A legacy row without
        # kb_id reads its links by the project id.
        try:
            from shared.runtime.services.knowledge_store import KnowledgeStore

            kb_id = uuid.UUID(str(result.get("kb_id") or project_id))
            related = await KnowledgeStore(
                db=dependencies.vector_db, embedding_service=None
            ).walk_related_notes(kb_id, note_id, max_hops=1, limit=NOTE_VIEW_LINK_LIMIT)
            result["relationships"] = [
                {
                    "type": "references",
                    "direction": n.direction,
                    "target": n.id,
                    "target_title": n.title,
                    "target_type": n.derived_type or n.type,
                    "target_type_derived": n.derived_type is not None,
                }
                for n in related.notes
            ]
            result["relationships_total"] = len(related.notes) + related.not_shown
        except Exception as e:
            dependencies.logger.warning(
                "Could not read the links of note %s in project %s: %s",
                note_id,
                project_id,
                e,
            )
            result["relationships"] = []
            result["relationships_total"] = 0

        return result
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


# =============================================================================
# Commands
# =============================================================================


async def reindex_knowledge(
    project_id: str, *, full: bool, dependencies: KnowledgeOperationDependencies
) -> dict[str, Any]:
    """Rebuild/refresh the KB chunk index from the vault repo (slice 3 PR3).

    The ``kb reindex --full`` operator hatch (§5): ``full=true`` re-embeds the
    whole vault (model/chunker migration, corrupt-index recovery); the default
    incremental run only touches notes whose git blob changed. F5: member-only,
    same gate as the sibling knowledge endpoints.
    """
    from orchestrator.services.knowledge_index import reindex_project_kb

    try:
        return await reindex_project_kb(
            project_id, force_full=full, dependencies=dependencies.knowledge_index
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def materialize_knowledge_note(
    project_id: str,
    body: KnowledgeMaterializeRequest,
    *,
    dependencies: KnowledgeOperationDependencies,
) -> dict[str, Any]:
    """Commit one rendered note to ``knowledge/<slug>.md`` in the project's KB
    repo, or apply a change to an existing one. **Internal** (P4b) — requires
    ``X-Internal-Key``.

    Step 3 of knowledge-base/knowledge/features/knowledge_base_repo_separation.md: the agent used
    to write this file into its workspace checkout, which welded the vault to
    the jobs repo and skipped entirely wherever there was no git (persistent
    sessions, lite tiers, repo-less projects). The write is server-side now —
    one note, one commit, into whichever repo ``resolve_kb_repo`` picks.

    Always answers 200 with the service's ``{status, reason, repo, branch,
    path, operation, indexed, index_reason}``; the failure vocabulary lives in
    the body, not the HTTP code. ``indexed`` reports whether the note is
    searchable already — ``false`` with an ``index_reason`` means the commit
    landed and the sweep will finish the job.
    """
    from orchestrator.services.kb_materialize import (
        materialize_knowledge_change,
        materialize_knowledge_note as _materialize_note,
    )

    # The note's text is stored with the write, whatever becomes of its vectors:
    # an installation without an embedding model, or with a broken one, still
    # reads, lists and finds its notes by their words.
    from shared.runtime.services.knowledge_store import KnowledgeStore

    store = KnowledgeStore(db=dependencies.vector_db, embedding_service=None)
    svc = None
    try:
        from orchestrator.services.knowledge_index import build_kb_embedding_service

        svc = await build_kb_embedding_service(
            dependencies=dependencies.knowledge_index
        )
        if svc is None:
            dependencies.logger.info(
                "kb-materialize: no embedding service resolvable for project "
                "%s — the note is found by its words only "
                "(check the system embedding in Settings → Models)",
                project_id,
            )
    except Exception:
        dependencies.logger.warning(
            "kb-materialize: no embedding version for project %s — the note is "
            "found by its words until it is embedded",
            project_id,
            exc_info=True,
        )

    if body.change is not None:
        result = await materialize_knowledge_change(
            postgres_db=dependencies.store,
            gitea_client=dependencies.gitea_client,
            project_id=project_id,
            slug=body.slug,
            change=NoteChange.from_json(body.change.model_dump()),
            job_id=body.job_id,
            session_id=body.session_id,
            expected_blob_sha=body.expected_blob_sha,
            path_hint=await indexed_note_path(
                dependencies.vector_db, project_id, body.slug
            ),
            store=store,
            embedding_service=svc,
            retrieval_messages=body.retrieval_messages,
        )
        dependencies.knowledge_index.wake_embedder()
        return result
    result = await _materialize_note(
        postgres_db=dependencies.store,
        gitea_client=dependencies.gitea_client,
        project_id=project_id,
        slug=body.slug,
        content=body.content,
        job_id=body.job_id,
        session_id=body.session_id,
        store=store,
        embedding_service=svc,
        retrieval_messages=body.retrieval_messages,
        expected_blob_sha=body.expected_blob_sha,
        mode=body.mode,
    )
    dependencies.knowledge_index.wake_embedder()
    return result


async def record_knowledge_projection(
    project_id: str,
    intent_id: str,
    body: KnowledgeProjectionRequest,
    *,
    dependencies: KnowledgeOperationDependencies,
) -> dict[str, Any]:
    """Record projection truth after a canonical internal knowledge write."""
    result = await dependencies.store.finish_knowledge_projection(
        intent_id,
        project_id=project_id,
        synced=body.synced,
        error=body.error,
    )
    if result is None:
        raise HTTPException(status_code=404, detail="canonical intent not found")
    return result


class _TimedEmbeddings:
    """The embedding service with a limit on how long a query may wait for it.

    A person sits in front of this search. The provider client waits minutes for
    a stuck server; ``search_chunks`` turns the timeout into a search by words.
    """

    def __init__(self, service: Any):
        self._service = service

    async def embed_query(self, text: str) -> list[float]:
        return await asyncio.wait_for(
            self._service.embed_query(text), QUERY_EMBEDDING_TIMEOUT_SECONDS
        )


async def search_knowledge(
    project_id: str,
    body: KnowledgeSearchRequest,
    *,
    dependencies: KnowledgeOperationDependencies,
) -> dict[str, Any]:
    """Search a project's notes by meaning and words. F5: member-only.

    The engine is the agents' ``kb_search`` (``KnowledgeStore.search_chunks``)
    with the installation's embedding model from the catalog. Never the
    environment's: the orchestrator has no ``EMBEDDING_*``, and that service's
    default is api.openai.com, which would receive the text of every search.

    That engine knows active notes only. Notes that contain the words and are
    not among its hits, closed ones above all, get up to a quarter of the places.
    ``mode`` is ``words`` when no embedding model answered, else ``hybrid``.
    """
    from orchestrator.services.knowledge_index import build_kb_embedding_service
    from shared.runtime.knowledge.chunker import embedding_version_for_service
    from shared.runtime.services.knowledge_store import KnowledgeStore

    query = body.query.strip()
    if not query:
        return {
            "notes": [],
            "files": [],
            "query": body.query,
            "total": 0,
            "mode": "words",
        }
    try:
        service = await build_kb_embedding_service(
            dependencies=dependencies.knowledge_index
        )
    except Exception as e:
        dependencies.logger.warning(
            "Knowledge search in project %s runs by words only: %s", project_id, e
        )
        service = None
    try:
        kb_ids = [uuid.UUID(str(project_id))]
        found = await KnowledgeStore(
            db=dependencies.vector_db,
            embedding_service=_TimedEmbeddings(service) if service else None,
        ).search_chunks(
            kb_ids,
            query,
            embedding_version=(
                embedding_version_for_service(service) if service else None
            ),
            match_count=body.limit,
        )
        hits = [record.id for record in found]
        async with dependencies.vector_db.acquire() as conn:
            left_out = await conn.fetch(
                "SELECT id FROM knowledge_index "
                "WHERE project_id = $1 AND NOT (id = ANY($2::uuid[])) "
                "AND search_doc @@ websearch_to_tsquery('english', $3) "
                "ORDER BY ts_rank_cd(search_doc, "
                "websearch_to_tsquery('english', $3)) DESC, id "
                "LIMIT $4",
                project_id,
                hits,
                query,
                max(body.limit // 4, body.limit - len(hits)),
            )
            ids = hits[: body.limit - len(left_out)] + [r["id"] for r in left_out]
            rows = await conn.fetch(
                "SELECT * FROM knowledge_index WHERE id = ANY($1::uuid[]) "
                "ORDER BY array_position($1::uuid[], id)",
                ids,
            )
        notes = []
        for r in rows:
            d = _with_shown_type(dict(r))
            d.pop("embedding", None)
            d.pop("search_doc", None)
            notes.append(d)
        return {
            "notes": notes,
            "files": await search_file_index(dependencies.vector_db, kb_ids, query),
            "query": body.query,
            "total": len(notes),
            "mode": "words" if getattr(found, "lexical_fallback", False) else "hybrid",
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def indexed_note_path(
    vector_db: Any, project_id: str, note_id: str
) -> str | None:
    """Give the resolver a hint when a note's id differs from its filename."""
    try:
        return await vector_db.fetchval(
            "SELECT path FROM knowledge_index "
            "WHERE project_id = $1 AND note_id = $2 AND path IS NOT NULL "
            "LIMIT 1",
            project_id,
            note_id,
        )
    except Exception:  # The resolver can still find the file by name.
        logging.getLogger(__name__).debug(
            "indexed path lookup failed for %s/%s", project_id, note_id, exc_info=True
        )
        return None


async def delete_knowledge_note_internal(
    project_id: str,
    body: KnowledgeDeleteRequest,
    *,
    dependencies: KnowledgeOperationDependencies,
) -> dict[str, Any]:
    """Purge one note from the KB repo and its index. **Internal** — requires
    ``X-Internal-Key``. Same result vocabulary as the materialize endpoint
    (HTTP 200 always; ``status``/``reason`` carry the outcome) plus
    ``row_deleted``. Agents do not call this directly — ``kb_delete`` is a
    tombstone — it exists for the purge lane and for operator tooling.
    """
    from orchestrator.services.kb_materialize import materialize_knowledge_note_delete
    from shared.runtime.services.knowledge_store import KnowledgeStore

    store = KnowledgeStore(db=dependencies.vector_db, embedding_service=None)
    return await materialize_knowledge_note_delete(
        postgres_db=dependencies.store,
        gitea_client=dependencies.gitea_client,
        project_id=project_id,
        slug=body.slug,
        job_id=body.job_id,
        session_id=body.session_id,
        reason=body.reason,
        expected_blob_sha=body.expected_blob_sha,
        store=store,
    )
