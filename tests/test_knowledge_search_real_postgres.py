"""The knowledge search of the Cockpit and the MCP server, on a real index.

It used to ask an embedding service built from the environment. The orchestrator
has none there, so the text of every search went to api.openai.com, was refused,
and the answer came from the words alone.
"""

from __future__ import annotations

import asyncio
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

pytest.importorskip("testcontainers.postgres")

import httpx  # noqa: E402

from orchestrator.schemas.knowledge import KnowledgeSearchRequest  # noqa: E402
from orchestrator.services import knowledge_operations as operations  # noqa: E402
from tests.test_kb_derived_note_type_real_postgres import (  # noqa: E402, F401
    Vault,
    pg_dsn,
    pool,
)

TOPICS = (("barbecue", "sausages"), ("boiler", "heating"), ("invoice", "tax"))


def meaning(text: str) -> list[float]:
    """A vector per topic: two texts about one topic share no word, only this."""
    vector = [0.0] * 4096
    vector[len(TOPICS)] = 0.01
    for index, words in enumerate(TOPICS):
        if any(word in text.lower() for word in words):
            vector[index] = 1.0
    return vector


@pytest.fixture
def make_vault(pool):  # noqa: F811
    def make(files, **service):
        vault = Vault(pool, files)

        async def embed_batch(texts):
            return [meaning(text) for text in texts]

        async def embed(text):
            return meaning(text)

        vault.embeddings.embed_batch = embed_batch
        vault.embeddings.embed = service.get("embed", embed)
        return vault

    return make


async def search(vault, query, limit=10, *, model=True):
    """The shipped search, with the catalog's embedding model or without one."""
    vault.operations.knowledge_index = SimpleNamespace(
        inject_system_kb_embedding_profile=AsyncMock(), logger=MagicMock()
    )
    chosen = (
        patch(
            "orchestrator.services.knowledge_index.build_kb_embedding_service",
            AsyncMock(return_value=vault.embeddings),
        )
        if model
        else patch.dict("os.environ")
    )
    with chosen:
        return await operations.search_knowledge(
            str(vault.kb),
            KnowledgeSearchRequest(query=query, limit=limit),
            dependencies=vault.operations,
        )


def ids(answer):
    return [note["note_id"] for note in answer["notes"]]


FILES = {
    "knowledge/party.md": "---\ntype: plan\n---\n# Saturday\n\nBuy sausages.\n",
    "knowledge/cellar.md": "---\ntype: learning\n---\n# Cellar\n\nThe boiler hums.\n",
    "knowledge/desk.md": "---\ntype: learning\n---\n# Desk\n\nOne invoice is open.\n",
}


@pytest.mark.asyncio
async def test_a_note_is_found_by_its_meaning(make_vault):
    vault = make_vault(FILES)
    await vault.reindex()

    answer = await search(vault, "barbecue")

    assert ids(answer)[0] == "party"
    assert answer["mode"] == "hybrid"
    assert answer["total"] == len(answer["notes"]) == 3
    first = answer["notes"][0]
    assert first["content"].startswith("# Saturday")
    assert "embedding" not in first and "search_doc" not in first
    assert ids(await search(vault, "barbecue", limit=1)) == ["party"]


@pytest.mark.asyncio
async def test_without_a_model_the_words_answer_and_nothing_leaves(
    make_vault, monkeypatch
):
    """No embedding model in the catalog, nothing in the environment."""
    for name in ("EMBEDDING_BASE_URL", "EMBEDDING_API_KEY", "OPENAI_API_KEY"):
        monkeypatch.delenv(name, raising=False)
    sent = AsyncMock(side_effect=AssertionError("a search left the installation"))
    monkeypatch.setattr(httpx.AsyncClient, "send", sent)
    vault = make_vault(FILES)
    await vault.reindex()

    answer = await search(vault, "boiler", model=False)
    other = await search(vault, "barbecue", model=False)

    sent.assert_not_called()
    assert (ids(answer), answer["mode"]) == (["cellar"], "words")
    assert ids(other) == []


@pytest.mark.asyncio
async def test_an_unreadable_catalog_does_not_stop_the_search(make_vault):
    vault = make_vault(FILES)
    await vault.reindex()
    with patch(
        "orchestrator.services.knowledge_index.build_kb_embedding_service",
        AsyncMock(side_effect=RuntimeError("no such credential")),
    ):
        answer = await search(vault, "boiler", model=False)
    assert (ids(answer), answer["mode"]) == (["cellar"], "words")


@pytest.mark.asyncio
async def test_a_stuck_embedding_server_does_not_hold_the_search(
    make_vault, monkeypatch
):
    async def stuck(_text):
        await asyncio.sleep(60)

    monkeypatch.setattr(operations, "QUERY_EMBEDDING_TIMEOUT_SECONDS", 0.05)
    vault = make_vault(FILES, embed=stuck)
    await vault.reindex()

    answer = await asyncio.wait_for(search(vault, "boiler"), 20)

    assert (ids(answer), answer["mode"]) == (["cellar"], "words")


@pytest.mark.asyncio
async def test_a_closed_note_with_the_words_is_still_found(make_vault):
    """The engine knows active notes only; a person looks for closed ones too."""
    vault = make_vault(
        {
            **{
                f"knowledge/open-{n}.md": f"---\ntype: learning\n---\n# Open {n}\n\nHeating.\n"
                for n in range(6)
            },
            "knowledge/done.md": (
                "---\ntype: issue\nstatus: resolved\n---\n# Boiler replaced\n\nDone.\n"
            ),
        }
    )
    await vault.reindex()

    found = ids(await search(vault, "boiler", limit=4))
    assert (len(found), found[-1]) == (4, "done")
    assert all(name.startswith("open-") for name in found[:3])
    # Nothing to add: every place belongs to the engine.
    found = ids(await search(vault, "heating", limit=4))
    assert len(found) == 4 and "done" not in found


@pytest.mark.asyncio
async def test_another_project_and_an_empty_query_answer_nothing(make_vault):
    vault = make_vault(FILES)
    await vault.reindex()
    assert (await search(vault, "   "))["notes"] == []
    vault.kb = uuid.uuid4()
    for model in (True, False):
        assert (await search(vault, "boiler", model=model))["notes"] == []
