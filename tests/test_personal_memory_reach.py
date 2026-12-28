"""Keep every memory outside the knowledge base.

personal_memory.md §4.1 rests on this: the note sits at the vault's root,
beside ``knowledge/``, and every knowledge-base path (the sweep, the index,
the note resolver behind kb_read/kb_update/delete and the backlog mirror)
looks only under ``knowledge/``. Should one of them widen its root, these
fail before a user's or officer's memory lands in a project's search index.
"""

from __future__ import annotations

import pytest

from orchestrator.services.kb_materialize import _SAFE_SLUG, _resolve_note_path
from orchestrator.services.kb_reindex import KbRepoRef, knowledge_blob_map
from orchestrator.services.memories import MEMORY_PATH, path_of

VAULT = KbRepoRef(forge="gitea", repo_url="", owner="", repo="vault", branch="main")
NAMED_PATH = path_of("22222222-2222-4222-8222-222222222222")
#: Officers from before memories had rows of their own.
OFFICER_PATH = "memory/officers/11111111-1111-4111-8111-111111111111/MEMORY.md"

TREE = [
    {"type": "tree", "path": "knowledge", "sha": "t1"},
    {"type": "blob", "path": "knowledge/index.md", "sha": "b0"},
    {"type": "blob", "path": "knowledge/notes/plan.md", "sha": "b1"},
    {"type": "tree", "path": "memory", "sha": "t2"},
    {"type": "blob", "path": MEMORY_PATH, "sha": "bm"},
    {"type": "blob", "path": OFFICER_PATH, "sha": "bo"},
    {"type": "blob", "path": NAMED_PATH, "sha": "bn"},
]


class _Repo:
    async def list_tree(self, repo_name, branch):
        return TREE


def test_the_memory_file_is_at_the_root_beside_knowledge():
    assert MEMORY_PATH == "memory/MEMORY.md"
    assert NAMED_PATH == "memory/22222222-2222-4222-8222-222222222222/MEMORY.md"


def test_the_sweep_never_lists_the_memory_file():
    found = knowledge_blob_map(TREE)
    assert MEMORY_PATH not in found and "bm" not in found.values()
    assert OFFICER_PATH not in found and "bo" not in found.values()
    assert found == {"knowledge/notes/plan.md": "b1"}


@pytest.mark.parametrize(
    ("path", "blob", "slug"),
    [
        (path, blob, slug)
        for path, blob in [(MEMORY_PATH, "bm"), (OFFICER_PATH, "bo")]
        for slug in (
            "MEMORY",
            "memory",
            path.removesuffix(".md"),
            "../" + path.removesuffix(".md"),
        )
    ],
)
@pytest.mark.asyncio
async def test_the_note_resolver_never_finds_it(path, blob, slug):
    location = await _resolve_note_path(_Repo(), VAULT, slug)
    assert location.path not in (MEMORY_PATH, OFFICER_PATH)
    assert location.blob_sha not in ("bm", "bo")
    pinned = await _resolve_note_path(_Repo(), VAULT, slug, expected_blob_sha=blob)
    assert pinned.path not in (MEMORY_PATH, OFFICER_PATH)
    hinted = await _resolve_note_path(_Repo(), VAULT, slug, path_hint=path)
    assert hinted.path not in (MEMORY_PATH, OFFICER_PATH)


def test_a_slug_cannot_climb_out_of_knowledge():
    for path in (MEMORY_PATH, OFFICER_PATH):
        for prefix in ("../", "", "/"):
            assert not _SAFE_SLUG.match(prefix + path.removesuffix(".md"))
