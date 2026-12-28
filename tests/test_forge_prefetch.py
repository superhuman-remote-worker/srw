"""Bulk reads over trees with large files."""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from orchestrator.services import kb_git_source as source
from shared.runtime.services import forge
from tests._forge_fake import ForgeFake, Symlink

MIB = 1024 * 1024
REPO = "recipes"
SOUP = "knowledge/soup.md"
BOWL = "knowledge/bowl.jpg"


def entry(path, size, sha="unused"):
    return {"path": path, "type": "blob", "size": size, "mode": "100644", "sha": sha}


@pytest.mark.asyncio
@pytest.mark.parametrize("listed", [True, False])
async def test_sequential_reads_use_eight_places_and_only_read_notes(listed):
    notes = {f"knowledge/{n:04}.md": f"# Soup {n}\n" for n in range(3000)}
    client = ForgeFake()
    client.add_repo(REPO)
    ref = client.push(
        REPO,
        {
            **notes,
            "knowledge/link.md": Symlink("../memory/x.md"),
            "memory/x.md": "Private",
        },
    )
    tree = await client.list_tree(REPO, ref)
    tree.extend([entry(BOWL, 45 * MIB), entry("elsewhere/garden", 5 * MIB + 1)])
    client.list_tree = AsyncMock(return_value=tree)
    client.download_repo_archive = AsyncMock(side_effect=AssertionError)
    calls = []
    active = peak = 0

    async def read(repo, path, *, ref, version, max_bytes):
        nonlocal active, peak
        assert repo == REPO
        calls.append((path, ref))
        active += 1
        peak = max(active, peak)
        await asyncio.sleep(0)
        active -= 1
        data = notes[path].encode()
        assert max_bytes == len(data)
        return forge.BlobRead.verified(data, version)

    client.read_blob = read
    async with source.GiteaKnowledgeGitSource(client, REPO).snapshot(ref) as snapshot:
        if listed:
            await snapshot.list_tree()
        assert await snapshot.prefetch()
        assert await snapshot.prefetch()
        assert await snapshot.get_file("knowledge/link.md") is None
        for path, text in notes.items():
            assert await snapshot.get_file(path) == text
    assert peak == 8
    assert calls == [(path, ref) for path in notes]
    client.list_tree.assert_awaited_once_with(REPO, ref)
    client.download_repo_archive.assert_not_called()


@pytest.mark.asyncio
async def test_out_of_order_reads_fit_the_cache_and_keep_their_commit(monkeypatch):
    client = ForgeFake()
    client.add_repo(REPO)
    notes = {f"knowledge/{n:03}.md": f"# Soup {n}" for n in range(80)}
    ref = client.push(REPO, notes)
    client.push(REPO, dict.fromkeys(notes, "new"))
    tree = await client.list_tree(REPO, ref)
    client.list_tree = AsyncMock(return_value=tree + [entry(BOWL, 51 * MIB)])
    monkeypatch.setattr(source, "_READ_AHEAD_BYTES", 256)
    async with source.GiteaKnowledgeGitSource(client, REPO).snapshot(ref) as snapshot:
        assert await snapshot.prefetch()
        paths = list(notes)
        for path in paths[::8]:
            assert await snapshot.get_file(path) == notes[path]
            assert snapshot._ahead_bytes <= 256
        result = await asyncio.gather(*(snapshot.get_file(p) for p in reversed(paths)))
        assert result == list(reversed(notes.values()))
    assert not snapshot._ahead


@pytest.mark.asyncio
@pytest.mark.parametrize("missing_tree", [True, False])
async def test_an_archive_still_works_at_the_limit_or_if_listing_fails(missing_tree):
    client = ForgeFake()
    client.add_repo(REPO)
    ref = client.push(REPO, {SOUP: "# Soup", "knowledge/index.md": None})
    tree = await client.list_tree(REPO, ref)
    tree.extend([entry(BOWL, 20 * MIB), entry("memory/garden", 30 * MIB)])
    client.list_tree = AsyncMock(return_value=None if missing_tree else tree)
    client.download_repo_archive = AsyncMock(wraps=client.download_repo_archive)
    async with source.GiteaKnowledgeGitSource(client, REPO).snapshot(ref) as snapshot:
        if missing_tree:
            with pytest.raises(source.KnowledgeGitSourceError):
                await snapshot.list_tree()
        assert await snapshot.prefetch()
        assert await snapshot.get_file(SOUP) == "# Soup"
    client.download_repo_archive.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("bulk", [True, False])
async def test_github_reads_a_note_without_downloading_pictures(monkeypatch, bulk):
    data = b"# Soup"
    sha = forge.git_blob_sha(data)
    paths = []

    def answer(request):
        path = request.url.path.removeprefix("/repos/kitchen/recipes/")
        paths.append(path)
        if path == "git/trees/old":
            tree = [entry(SOUP, len(data), sha), entry(BOWL, 51 * MIB)]
            return httpx.Response(200, json={"tree": tree})
        assert path == f"git/blobs/{sha}"
        return httpx.Response(200, content=data)

    monkeypatch.setattr(forge, "_transport", httpx.MockTransport(answer))
    client = forge.GitHubClient(
        forge.ForgeRepo("github", "https://api.github.com", "kitchen", REPO, "token")
    )
    async with source.GiteaKnowledgeGitSource(client, REPO).snapshot("old") as snapshot:
        if bulk:
            assert await snapshot.prefetch()
        assert await snapshot.get_file(SOUP) == "# Soup"
    assert paths == ["git/trees/old", f"git/blobs/{sha}"]


@pytest.mark.asyncio
async def test_a_failed_read_ahead_is_retried_when_wanted():
    from orchestrator.security.knowledge_access import KnowledgeApiError

    client = ForgeFake()
    client.add_repo(REPO)
    tea = "knowledge/tea.md"
    ref = client.push(REPO, {SOUP: b"Soup", tea: b"Tea"})
    tree = await client.list_tree(REPO, ref)
    client.list_tree = AsyncMock(return_value=tree + [entry(BOWL, 51 * MIB)])
    real_read = client.read_blob

    async def read(repo, path, **kwargs):
        if path == tea:
            return forge.BlobRead("unavailable")
        return await real_read(repo, path, **kwargs)

    client.read_blob = AsyncMock(side_effect=read)
    async with source.GiteaKnowledgeGitSource(client, REPO).snapshot(ref) as snapshot:
        assert await snapshot.prefetch()
        assert await snapshot.get_file(SOUP) == "Soup"
        with pytest.raises(KnowledgeApiError) as error:
            await snapshot.get_file(tea)
        assert error.value.status_code == 503
        assert client.read_blob.await_count == 3
