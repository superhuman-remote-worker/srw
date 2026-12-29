"""Mirror committed notes without waiting for the optional Neo4j connection."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from typing import TYPE_CHECKING
from uuid import UUID

from orchestrator.services.kb_reindex import note_fields
from shared.runtime.knowledge.gardener import parse_note_md

if TYPE_CHECKING:
    from orchestrator.services.kb_note_plan import FileChange
    from orchestrator.services.knowledge_bases import KnowledgeBaseDependencies

logger = logging.getLogger(__name__)


def schedule(
    dependencies: KnowledgeBaseDependencies,
    kb_id: UUID,
    changes: Sequence[FileChange] = (),
    *,
    removed: tuple[str, ...] = (),
) -> None:
    handle = getattr(dependencies, "graph", None)
    if handle is None or not (changes or removed):
        return
    project = str(kb_id)

    async def project_notes():
        try:
            # A slow update must not overtake a later deletion.
            async with dependencies.turns.take(f"graph:{project}", patience=30) as mine:
                if mine:
                    await asyncio.to_thread(_sync, handle, project, changes, removed)
                else:
                    logger.warning("Graph busy, skipping notes for %s", project)
        except Exception:
            logger.exception("Could not project notes for %s", project)

    work = project_notes()
    try:
        dependencies.knowledge_index.tasks.schedule(
            project, work, name=f"kb-graph-{project}"
        )
    except Exception:
        work.close()
        logger.exception("Could not schedule graph updates for %s", project)


def _sync(handle, project, changes, removed):
    graph = handle.get()
    if graph is None:
        return
    # A move removes a path, but the note and its graph edges live on.
    notes = {note_id: None for note_id in removed}
    notes.update({c.old_id: None for c in changes if c.old_id})
    notes.update({c.note_id: c.after for c in changes if c.note_id and c.after})
    for note_id, file in notes.items():
        try:
            if file is None:
                graph.delete_note(project, note_id)
            else:
                _store_note(graph, project, note_id, file)
        except Exception:
            logger.exception("Could not project note %s in %s", note_id, project)


def _store_note(graph, project, note_id, file):
    header, body = parse_note_md(file.text)
    fields = note_fields(file.path, header, body)
    title, kind = fields["title"], fields["derived_type"] or fields["note_type"]
    tags = {tag.lower() for tag in fields["tags"]}
    current = graph.read_note(project, note_id)
    if current is None:
        graph.create_note(
            project,
            title,
            kind,
            body,
            note_id=note_id,
            tags=sorted(tags),
            keywords=fields["keywords"],
        )
        if fields["status"] != "active":
            graph.update_note(project, note_id, status=fields["status"])
        return
    had = set(current["tags"])
    graph.update_note(
        project,
        note_id,
        title=title,
        note_type=kind,
        content=body,
        status=fields["status"],
        add_tags=sorted(tags - had),
        remove_tags=sorted(had - tags),
    )
