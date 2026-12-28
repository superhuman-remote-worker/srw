"""Project knowledge-base reads and commands.

The canonical store for a project's knowledge is its KB git repo; the
``knowledge_index`` table in the vector pool is a projection of it and Neo4j is
an optional derived graph. Every mutation here therefore goes through the git
boundary first (``orchestrator.services.kb_materialize``) and only then
projects, which is why the write paths answer 409 ``pending_sync`` rather than
mutating the index behind a failed commit.

A note's links come from the link table; a failed link read costs the links,
not the note.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Mapping

from fastapi import HTTPException

from orchestrator.schemas.knowledge import (
    KnowledgeDeleteRequest,
    KnowledgeMaterializeRequest,
    KnowledgeNoteUpdate,
    KnowledgeProjectionRequest,
    KnowledgeSearchRequest,
)
from orchestrator.services.kb_reindex import derived_note_type
from orchestrator.services.knowledge_projection import KnowledgeGraphHandle
from shared.backlog_tags import OFFICER_ONLY_TAGS, normalize_tag
from shared.runtime.knowledge.note_changes import NoteChange
from shared.runtime.services.knowledge_store import SHOWN_NOTE_TYPE_SQL, json_object

if TYPE_CHECKING:  # pragma: no cover - import cycle-free typing only
    from orchestrator.services.kb_note_commands import Actor
    from orchestrator.services.knowledge_index import KnowledgeIndexDependencies

# The note view lists at most this many direct links; the answer's
# ``relationships_total`` counts them all.
NOTE_VIEW_LINK_LIMIT = 100

# How long a search waits for the embedding of its query before it goes on with
# the words alone.
QUERY_EMBEDDING_TIMEOUT_SECONDS = 5.0


@dataclass(frozen=True)
class KnowledgeOperationDependencies:
    """Collaborators for the project knowledge reads and commands.

    ``store`` is ``postgres_db`` (projection ledger + KB repo resolution),
    ``vector_db`` the pgvector pool holding ``knowledge_index``, and
    ``knowledge_index`` the nested dependency value for
    :mod:`orchestrator.services.knowledge_index`.
    """

    store: Any
    vector_db: Any
    gitea_client: Any
    logger: Any
    graph: KnowledgeGraphHandle
    knowledge_index: KnowledgeIndexDependencies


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

    async def embed(self, text: str) -> list[float]:
        return await asyncio.wait_for(
            self._service.embed(text), QUERY_EMBEDDING_TIMEOUT_SECONDS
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
        return {"notes": [], "query": body.query, "total": 0, "mode": "words"}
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
        found = await KnowledgeStore(
            db=dependencies.vector_db,
            embedding_service=_TimedEmbeddings(service) if service else None,
        ).search_chunks(
            [uuid.UUID(str(project_id))],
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
            "query": body.query,
            "total": len(notes),
            "mode": "words" if getattr(found, "lexical_fallback", False) else "hybrid",
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e


async def _not_owner() -> bool:
    return False


def _charter_forbidden() -> HTTPException:
    return HTTPException(
        status_code=403, detail="Only the project owner can change the charter note"
    )


async def _editable_note(
    dependencies: KnowledgeOperationDependencies,
    project_id: str,
    note_id: str,
    owner_authority: Callable[[], Awaitable[bool]],
) -> Mapping[str, Any] | None:
    """Check charter authority before opening a write intent."""
    async with dependencies.vector_db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT note_id, note_type, path FROM knowledge_index "
            "WHERE project_id = $1 AND note_id = $2 "
            "ORDER BY path IS NULL LIMIT 1",
            project_id,
            note_id,
        )
    if row and row.get("note_type") == "charter" and not await owner_authority():
        raise _charter_forbidden()
    return row


async def update_knowledge_note(
    project_id: str,
    note_id: str,
    body: KnowledgeNoteUpdate,
    *,
    dependencies: KnowledgeOperationDependencies,
    actor: Actor | None = None,
    owner_authority: Callable[[], Awaitable[bool]] = _not_owner,
) -> dict[str, Any]:
    """Update a knowledge note's status or tags (the router requires editor).

    ``owner_authority`` answers whether the caller holds the project's owner
    authority (owner or admin). It is asked only when the request adds or
    removes an officer-only tag or targets a charter note; without it, both
    are refused (403). ``ready`` arms backlog dispatch and the charter steers
    the project's officer, so neither is an editor's call (D9).
    """
    valid_statuses = {"active", "resolved", "superseded", "archived"}
    if body.status and body.status not in valid_statuses:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid status '{body.status}'. Must be one of: {valid_statuses}",
        )

    if not (body.status or body.add_tags or body.remove_tags):
        return {"status": "no_changes"}

    requested_tags = {
        normalize_tag(str(tag))
        for tag in [*(body.add_tags or []), *(body.remove_tags or [])]
    }
    officer_tags = sorted(requested_tags & OFFICER_ONLY_TAGS)
    if officer_tags and not await owner_authority():
        raise HTTPException(
            status_code=403,
            detail=(
                f"Only the project owner can add or remove the {', '.join(officer_tags)} "
                "tag: it controls backlog dispatch"
            ),
        )

    materialization: dict[str, Any] | None = None
    try:
        row = await _editable_note(dependencies, project_id, note_id, owner_authority)
        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Note '{note_id}' not found in project '{project_id}'",
            )

        from orchestrator.services.kb_materialize import (
            materialize_knowledge_metadata_update,
        )

        materialization = await materialize_knowledge_metadata_update(
            postgres_db=dependencies.store,
            gitea_client=dependencies.gitea_client,
            project_id=project_id,
            slug=note_id,
            actor=actor,
            status=body.status,
            add_tags=body.add_tags,
            remove_tags=body.remove_tags,
            # Where the row says the file is: a nested note, or one whose id
            # is not its filename, is changed in place (G14).
            path_hint=row.get("path"),
        )
        if materialization.get("canonical_state") != "canonical":
            raise HTTPException(
                status_code=409,
                detail={
                    "status": "pending_sync",
                    "reason": materialization.get("reason"),
                    "retry_state": materialization.get("retry_state"),
                    "intent_id": materialization.get("intent_id"),
                },
            )

        required_metadata = []
        if body.status:
            required_metadata.append("canonical_status")
        if body.add_tags or body.remove_tags:
            required_metadata.extend(("canonical_tags", "canonical_ready_at"))
        if materialization.get("canonical_metadata_complete") is not True or any(
            field not in materialization for field in required_metadata
        ):
            raise HTTPException(
                status_code=409,
                detail={
                    "status": "pending_sync",
                    "reason": materialization.get("reason")
                    or "canonical-metadata-unavailable",
                    "retry_state": materialization.get("retry_state"),
                    "intent_id": materialization.get("intent_id"),
                },
            )

        async with dependencies.vector_db.acquire() as conn:
            updates = []
            params: list[Any] = [project_id, note_id]
            idx = 3

            if body.status:
                canonical_status = materialization["canonical_status"]
                if canonical_status is None:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "status": "pending_sync",
                            "reason": "canonical-status-unavailable",
                            "retry_state": materialization.get("retry_state"),
                            "intent_id": materialization.get("intent_id"),
                        },
                    )
                updates.append(f"status = ${idx}")
                params.append(str(canonical_status))
                idx += 1
                if materialization.get("blob_sha"):
                    # The next kb_update sends the row's blob as its
                    # precondition. A row indexed from another blob keeps it,
                    # so the reindexer still sees the outside edit.
                    updates.append(
                        f"blob_sha = CASE WHEN blob_sha = ${idx} "
                        f"THEN ${idx + 1} ELSE blob_sha END"
                    )
                    params.extend(
                        (
                            materialization.get("replaced_blob_sha"),
                            materialization["blob_sha"],
                        )
                    )
                    idx += 2

            if body.add_tags or body.remove_tags:
                canonical_tags = materialization["canonical_tags"]
                if not isinstance(canonical_tags, list):
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "status": "pending_sync",
                            "reason": "canonical-tags-invalid",
                            "retry_state": materialization.get("retry_state"),
                            "intent_id": materialization.get("intent_id"),
                        },
                    )
                raw_ready_at = materialization["canonical_ready_at"]
                if isinstance(raw_ready_at, datetime):
                    canonical_ready_at = raw_ready_at
                elif raw_ready_at is None:
                    canonical_ready_at = None
                else:
                    raise HTTPException(
                        status_code=409,
                        detail={
                            "status": "pending_sync",
                            "reason": "canonical-ready-at-invalid",
                            "retry_state": materialization.get("retry_state"),
                            "intent_id": materialization.get("intent_id"),
                        },
                    )
                if canonical_ready_at is not None and canonical_ready_at.tzinfo is None:
                    canonical_ready_at = canonical_ready_at.replace(tzinfo=timezone.utc)
                updates.append(f"tags = ${idx}::text[]")
                params.append([str(tag) for tag in canonical_tags])
                idx += 1
                updates.append(f"ready_at = ${idx}::timestamptz")
                params.append(canonical_ready_at)
                idx += 1
                # A file without a type goes by its tags, and with a status
                # change in the same request the sweep has no reason to read
                # it again.
                updates.append(
                    "derived_type = CASE WHEN derived_type IS NULL THEN NULL "
                    f"ELSE ${idx} END"
                )
                params.append(
                    derived_note_type(
                        str(row.get("path") or ""),
                        [str(tag) for tag in canonical_tags],
                    )
                )
                idx += 1

            updates.append(f"properties = ${idx}::text::jsonb")
            properties = materialization.get("canonical_properties")
            params.append(None if properties is None else json.dumps(properties))
            idx += 1
            updates.append("modified_at = NOW()")
            set_clause = ", ".join(updates)
            projected = await conn.fetchval(
                f"UPDATE knowledge_index SET {set_clause} "
                f"WHERE project_id = $1 AND note_id = $2 RETURNING note_id",
                *params,
            )
            if projected is None:
                raise RuntimeError("knowledge projection row disappeared")

        # Neo4j is an optional derived graph. The durable projection leg is the
        # pgvector index above because the canonical Git reindexer can rebuild
        # it. Do not leave the intent permanently pending for an optional graph
        # outage the reindexer cannot repair.
        kg = dependencies.graph.get()
        if kg:
            try:
                update_kwargs: dict[str, Any] = {}
                if body.status:
                    update_kwargs["status"] = str(materialization["canonical_status"])
                if body.add_tags:
                    update_kwargs["add_tags"] = body.add_tags
                if body.remove_tags:
                    update_kwargs["remove_tags"] = body.remove_tags
                # Only agent-written notes have a graph copy (the reindexer
                # never writes Neo4j), so a miss is the normal case for a
                # hand-written note, not a failure.
                if update_kwargs and not kg.update_note(
                    project_id, note_id, **update_kwargs
                ):
                    dependencies.logger.debug(
                        "Neo4j has no copy of %s; nothing to update", note_id
                    )
            except Exception as e:
                dependencies.logger.warning(
                    "Neo4j update failed for %s: %s", note_id, e
                )

        projection = await dependencies.store.finish_knowledge_projection(
            str(materialization["intent_id"]),
            project_id=project_id,
            synced=True,
        )
        if projection is None:
            raise RuntimeError("knowledge projection ledger did not converge")

        return {
            "status": "updated",
            "canonical_state": "canonical",
            "projection_state": "synced",
            "intent_id": materialization.get("intent_id"),
        }
    except HTTPException:
        raise
    except Exception as e:
        if materialization and materialization.get("intent_id"):
            try:
                await dependencies.store.finish_knowledge_projection(
                    str(materialization["intent_id"]),
                    project_id=project_id,
                    synced=False,
                    error=str(e),
                )
            except Exception:
                dependencies.logger.exception(
                    "failed to persist knowledge projection failure"
                )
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


async def delete_knowledge_note(
    project_id: str,
    note_id: str,
    *,
    actor: Actor,
    dependencies: KnowledgeOperationDependencies,
    owner_authority: Callable[[], Awaitable[bool]] = _not_owner,
) -> dict[str, Any]:
    """Remove the file before dropping the note from the indexes."""
    from orchestrator.services.kb_materialize import materialize_knowledge_note_delete
    from shared.runtime.services.knowledge_store import KnowledgeStore

    store = KnowledgeStore(db=dependencies.vector_db, embedding_service=None)
    try:
        row = await _editable_note(dependencies, project_id, note_id, owner_authority)
        reason = {
            "cockpit": "deleted from the cockpit",
            "api": "deleted through the API",
            "mcp": "deleted through MCP",
        }[actor.via]
        result = await materialize_knowledge_note_delete(
            postgres_db=dependencies.store,
            gitea_client=dependencies.gitea_client,
            project_id=project_id,
            slug=note_id,
            actor=actor,
            owner_authority=owner_authority,
            reason=reason,
            store=store,
            path_hint=row.get("path") if row else None,
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e

    status, reason = result.get("status"), result.get("reason")
    if status == "failed":
        if reason == "owner-only":
            raise _charter_forbidden()
        if reason == "frontmatter-id-mismatch":
            raise HTTPException(
                status_code=404,
                detail=f"Note '{note_id}' not found in project '{project_id}'",
            )
        raise HTTPException(
            status_code=409 if reason == "precondition-failed" else 502,
            detail=f"Note '{note_id}' was not removed from the knowledge repo ({reason}).",
        )
    if status == "skipped" and reason not in {"absent", "already-canonical", "no-repo"}:
        raise HTTPException(
            status_code=409,
            detail=f"Note '{note_id}' delete is still in progress ({reason}).",
        )
    file_removed = status == "committed"
    row_deleted = bool(result.get("row_deleted"))
    if not file_removed and not row_deleted and reason in {"absent", "no-repo"}:
        raise HTTPException(
            status_code=404,
            detail=f"Note '{note_id}' not found in project '{project_id}'",
        )

    # Delete from Neo4j if available (optional projection; best-effort).
    kg = dependencies.graph.get()
    if kg:
        try:
            kg._db.execute_write(
                "MATCH (n:Note {project_id: $pid, id: $nid}) DETACH DELETE n",
                {"pid": project_id, "nid": note_id},
            )
        except Exception as e:
            dependencies.logger.warning(f"Neo4j delete failed for {note_id}: {e}")

    return {
        "status": "deleted",
        "file_removed": file_removed,
        "row_deleted": row_deleted,
        "path": result.get("path"),
    }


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


async def export_knowledge(
    project_id: str,
    project: dict[str, Any],
    *,
    dependencies: KnowledgeOperationDependencies,
) -> dict[str, Any]:
    """Export project knowledge base as Obsidian-compatible markdown files.

    F5: member-only. Same access requirement as the per-note read endpoint
    — the bulk export is equivalent to scraping the list and getting each
    note individually, so a tighter gate wouldn't close a real gap.
    """
    kg = dependencies.graph.get()
    if not kg:
        raise HTTPException(
            status_code=503,
            detail="Neo4j not available — cannot export knowledge base",
        )

    try:
        import tempfile

        export_dir = Path(tempfile.mkdtemp(prefix="kb_export_"))
        notes = kg.get_all_notes_for_export(project_id)

        for note in notes:
            # Build frontmatter
            fm_lines = ["---"]
            fm_lines.append(f"id: {note['id']}")
            fm_lines.append(f"type: {note['type']}")
            if note.get("tags"):
                fm_lines.append(f"tags: [{', '.join(note['tags'])}]")
            if note.get("keywords"):
                fm_lines.append(f"keywords: [{', '.join(note['keywords'])}]")
            if note.get("confidence"):
                fm_lines.append(f"confidence: {note['confidence']}")
            fm_lines.append(f"status: {note.get('status', 'active')}")
            if note.get("job_id"):
                fm_lines.append(f"job_id: {note['job_id']}")
            if note.get("phase"):
                fm_lines.append(f"phase: {note['phase']}")
            if note.get("created"):
                fm_lines.append(f"created: {note['created']}")
            if note.get("modified"):
                fm_lines.append(f"modified: {note['modified']}")
            fm_lines.append("---")
            fm_lines.append("")

            # Title and content
            fm_lines.append(f"# {note.get('title', note['id'])}")
            fm_lines.append("")
            if note.get("content"):
                fm_lines.append(note["content"])
                fm_lines.append("")

            # Relationships as wikilinks
            if note.get("relationships"):
                by_type: dict[str, list[str]] = {}
                for rel in note["relationships"]:
                    rtype = rel.get("type", "REFERENCES")
                    target = rel.get("target", "")
                    by_type.setdefault(rtype, []).append(target)
                for rtype, targets in by_type.items():
                    links = ", ".join(f"[[{t}]]" for t in targets)
                    fm_lines.append(f"**{rtype}:** {links}")

            file_name = f"{note['id']}.md"
            (export_dir / file_name).write_text("\n".join(fm_lines), encoding="utf-8")

        return {
            "status": "exported",
            "path": str(export_dir),
            "note_count": len(notes),
            "project_name": project.get("name", ""),
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e)) from e
