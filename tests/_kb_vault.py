"""The orchestrator's side of an agent's knowledge write, for tool tests.

``kb_write`` sends a rendered file, every other tool sends a change. What a
test wants to know is the same for both: what the note's file says afterwards.
``capture_vault`` stands in for the endpoint: it renders the file of the note
the index knows, applies the change as the orchestrator does, and records the
result.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Callable, Iterator, Optional
from unittest.mock import patch

from agent.tools.knowledge import knowledge_tools as kt
from shared.runtime.knowledge.note_changes import NoteChange, apply_note_change


def file_of(row: dict[str, Any]) -> str:
    """The file behind an index row, as SRW itself would have written it."""
    note = {**row, "type": None if row.get("derived_type") else row.get("type")}
    if note.get("priority") is not None and note["type"] not in kt._TICKET_TYPES:
        note.pop("priority")
    note.pop("relationships", None)
    # The row holds the whole text of the file, its last line end included.
    note["content"] = (row.get("content") or "").rstrip("\n")
    note["properties"] = {
        name: value
        for name, value in (row.get("properties") or {}).items()
        if name not in row
    }
    for name in ("created", "modified", "ready_at"):
        value = note.get(name)
        note[name] = value.isoformat() if hasattr(value, "isoformat") else value
    return kt._render_note_md(note)


@contextmanager
def capture_vault(
    row: Callable[[str], Any], result: Optional[dict[str, Any]] = None
) -> Iterator[list[dict[str, Any]]]:
    """Record every write. ``row`` gives the index row of a note by its id.

    Each entry has what the request carried, and ``content``: the whole file
    after the write.
    """
    calls: list[dict[str, Any]] = []

    def answer(slug: str, sent: dict[str, Any]) -> dict[str, Any]:
        calls.append(sent)
        return dict(result or {"status": "committed", "path": f"knowledge/{slug}.md"})

    def post_file(
        project_id,
        slug,
        content,
        job_id,
        retrieval_messages=None,
        expected_blob_sha=None,
        mode=None,
        session_id=None,
    ):
        return answer(
            slug,
            {
                "project_id": project_id,
                "slug": slug,
                "content": content,
                "job_id": job_id,
                "session_id": session_id,
                "retrieval_messages": retrieval_messages,
                "expected_blob_sha": expected_blob_sha,
                "mode": mode,
            },
        )

    def post_change(
        project_id, slug, change, job_id, expected_blob_sha=None, session_id=None
    ):
        # Over the wire and back, like the real one.
        change = NoteChange.from_json(change.to_json())
        existing = row(slug)
        before = file_of(existing) if isinstance(existing, dict) else ""
        return answer(
            slug,
            {
                "project_id": project_id,
                "slug": slug,
                "change": change,
                "before": before,
                "content": apply_note_change(before, change),
                "job_id": job_id,
                "session_id": session_id,
                "retrieval_messages": None,
                "expected_blob_sha": expected_blob_sha,
                "mode": "update",
            },
        )

    with (
        patch.object(kt, "_post_vault_file", side_effect=post_file),
        patch.object(kt, "_post_vault_change", side_effect=post_change),
    ):
        yield calls
