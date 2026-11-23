"""Tripwires: the knowledge base never reaches ``memory/MEMORY.md``.

personal_memory.md §4.1 rests on this: the note sits at the vault's root,
beside ``knowledge/``, and every knowledge-base path (the sweep, the index,
the note resolver behind kb_read/kb_update/delete and the backlog mirror)
looks only under ``knowledge/``. Should one of them widen its root, these
fail before a user's memory lands in a project's search index.
"""

from __future__ import annotations

import pytest

from orchestrator.services.kb_materialize import _SAFE_SLUG, _resolve_note_path
from orchestrator.services.kb_reindex import knowledge_blob_map
from orchestrator.services.personal_memory import MEMORY_PATH

TREE = [
    {"type": "tree", "path": "knowledge", "sha": "t1"},
    {"type": "blob", "path": "knowledge/index.md", "sha": "b0"},
    {"type": "blob", "path": "knowledge/notes/plan.md", "sha": "b1"},
    {"type": "tree", "path": "memory", "sha": "t2"},
    {"type": "blob", "path": MEMORY_PATH, "sha": "bm"},
]


class _Repo:
    async def list_tree(self, repo_name, branch):
        return TREE


def test_the_memory_file_is_at_the_root_beside_knowledge():
    assert MEMORY_PATH == "memory/MEMORY.md"


def test_the_sweep_never_lists_the_memory_file():
    found = knowledge_blob_map(TREE)
    assert MEMORY_PATH not in found and "bm" not in found.values()
    assert found == {"knowledge/notes/plan.md": "b1"}


@pytest.mark.parametrize(
    "slug", ["MEMORY", "memory", "memory/MEMORY", "../memory/MEMORY"]
)
@pytest.mark.asyncio
async def test_the_note_resolver_never_finds_it(slug):
    location = await _resolve_note_path(_Repo(), "vault", "main", slug)
    assert location.path != MEMORY_PATH
    assert location.blob_sha != "bm"
    pinned = await _resolve_note_path(
        _Repo(), "vault", "main", slug, expected_blob_sha="bm"
    )
    assert pinned.path != MEMORY_PATH
    hinted = await _resolve_note_path(
        _Repo(), "vault", "main", slug, path_hint=MEMORY_PATH
    )
    assert hinted.path != MEMORY_PATH


def test_a_slug_cannot_climb_out_of_knowledge():
    for slug in ("../memory/MEMORY", "memory/MEMORY", "/memory/MEMORY"):
        assert not _SAFE_SLUG.match(slug)
