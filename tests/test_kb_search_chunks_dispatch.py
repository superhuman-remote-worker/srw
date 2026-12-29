"""``KnowledgeStore.search_chunks``: what it asks the search for, and what it
says when there is no embedding of the query.

The search itself is replaced here; it runs on a real server in
tests/test_knowledge_queries_real_postgres.py.
"""

import asyncio
import uuid
from unittest.mock import AsyncMock

import pytest

from shared.runtime.services import knowledge_store
from shared.runtime.services.knowledge_queries import NoteFilter, SearchHit
from shared.runtime.services.knowledge_store import KnowledgeRecord, KnowledgeStore

KB = uuid.uuid4()
ACTIVE = NoteFilter(statuses=("active",))


class _Search:
    """The store with its search and its embedding service in the test's hand."""

    def __init__(self, monkeypatch, service: bool = True):
        self.run = AsyncMock(return_value=[])
        monkeypatch.setattr(knowledge_store, "search_notes", self.run)
        self.db = AsyncMock()
        self.db.fetch.return_value = []
        self.svc = AsyncMock() if service else None
        if service:
            self.svc.embed_query.return_value = [0.1] * 8
        self.store = KnowledgeStore(db=self.db, embedding_service=self.svc)

    def finds(self, *hits, rows=None):
        """``hits`` are ``(name, arms)``; ``rows`` the names still there."""
        ids = {name: uuid.uuid4() for name, _ in hits}
        self.run.return_value = [
            SearchHit(ids[name], 0.5, list(arms)) for name, arms in hits
        ]
        names = list(ids) if rows is None else rows
        self.db.fetch.return_value = [
            {
                "id": ids[name],
                "note_id": name,
                "title": name.upper(),
                "note_type": "learning",
                "status": "active",
                "priority": 1,
                "content": "body",
            }
            # Another order than the search's: a table has none.
            for name in reversed(names)
        ]
        return ids

    @property
    def asked(self):
        _db, kb_ids, query, vector, note_filter = self.run.await_args.args
        assert (kb_ids, note_filter) == ([KB], ACTIVE)
        return query, vector, self.run.await_args.kwargs


@pytest.fixture
def search(monkeypatch):
    return _Search(monkeypatch)


@pytest.fixture
def without_service(monkeypatch):
    return _Search(monkeypatch, service=False)


@pytest.mark.asyncio
async def test_what_the_search_is_asked_for(search):
    await search.store.search_chunks(
        [KB],
        " auth ",
        exact=[" a%b ", "", "  ", None],
        tags=[" hot_tag ", ""],
        exact_weight=0.7,
        embedding_version="v1",
        over_fetch=40,
        match_count=3,
    )
    query, vector, options = search.asked
    assert (query, vector) == ("auth", [0.1] * 8)
    # Texts are literal, so their wildcards are escaped; tags are compared whole.
    assert (options["exact"], options["tags"]) == ([r"a\%b"], ["hot_tag"])
    assert (options["embedding_version"], options["limit"]) == ("v1", 40)
    weights = options["weights"]
    assert (weights.dense, weights.exact, weights.rrf_k) == (0.6, 0.7, 60)


@pytest.mark.asyncio
async def test_nothing_to_search_for_or_in(search):
    assert await search.store.search_chunks([], "auth", exact=["x"]) == []
    assert await search.store.search_chunks([KB], "  ") == []
    search.run.assert_not_awaited()
    search.svc.embed_query.assert_not_awaited()


@pytest.mark.asyncio
async def test_exact_or_tags_alone_need_no_embedding(search):
    found = await search.store.search_chunks([KB], "  ", exact=["sales_page"])
    query, vector, options = search.asked
    assert (query, vector, options["exact"]) == ("", None, [r"sales\_page"])
    assert found.lexical_fallback is False
    search.svc.embed_query.assert_not_awaited()


@pytest.mark.asyncio
async def test_hits_keep_the_searchs_order_and_say_what_found_them(search):
    ids = search.finds(("a", ["exact"]), ("gone", ["tag"]), ("b", ["sparse", "tag"]))
    search.db.fetch.return_value = [
        r for r in search.db.fetch.return_value if r["note_id"] != "gone"
    ]
    found = await search.store.search_chunks([KB], "auth", exact=["x"], tags=["t"])
    assert [(r.note_id, r.matched_arms) for r in found] == [
        ("a", ["exact"]),
        ("b", ["sparse", "tag"]),
    ]
    # The rows come from another statement, which repeats the conditions: a
    # note archived in between must not come back as a live one.
    statement, wanted, kbs, *values = search.db.fetch.await_args.args
    assert (wanted, kbs, values) == ([*ids.values()], [KB], [["active"]])
    assert "ki.status = ANY($3::text[])" in statement
    # They carry no vector: 16 KB a note that nobody reads.
    assert "ki.*" not in statement and "ki.embedding," not in statement


@pytest.mark.asyncio
async def test_a_plain_search_does_not_say_what_found_a_note(search):
    """It would stand behind every note an agent is given."""
    search.finds(("a", ["dense", "sparse", "recency"]))
    (found,) = await search.store.search_chunks([KB], "auth")
    assert found.matched_arms == []


@pytest.mark.asyncio
async def test_more_is_ranked_than_returned(search):
    search.finds(*[(f"n{i}", ["dense"]) for i in range(10)])
    found = await search.store.search_chunks([KB], "auth", match_count=3)
    assert [r.note_id for r in found] == ["n0", "n1", "n2"]


@pytest.mark.asyncio
async def test_no_hit_reads_no_rows(search):
    assert await search.store.search_chunks([KB], "auth") == []
    search.db.fetch.assert_not_awaited()


def test_matched_arms_is_no_column():
    assert KnowledgeRecord().matched_arms == []
    row = {"note_id": "n", "priority": 1, "matched_arms": ["exact"]}
    assert KnowledgeRecord.from_row(row).matched_arms == []


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [ConnectionError, TimeoutError, RuntimeError])
@pytest.mark.parametrize("angles", [{}, {"exact": ["known_id"]}, {"tags": ["hot"]}])
async def test_a_failed_embedding_leaves_the_words(search, failure, angles, caplog):
    search.svc.embed_query.side_effect = failure(
        "provider details stay out of the notice"
    )
    search.finds(("first", ["sparse", "recency"]), ("new", ["recency"]))
    found = await search.store.search_chunks([KB], "auth", **angles)
    # A note that is only new is no answer to a question.
    assert [r.note_id for r in found] == ["first"]
    assert found.lexical_fallback is True
    assert "lexical fallback" in found.notice
    assert "provider details" not in found.notice + caplog.text
    search.svc.embed_query.assert_awaited_once_with("auth")
    query, vector, options = search.asked
    assert (query, vector) == ("auth", None)
    assert options["exact"] == (
        [r"known\_id", "auth"] if "exact" in angles else ["auth"]
    )


@pytest.mark.asyncio
async def test_without_a_service_it_says_so_even_without_hits(without_service):
    found = await without_service.store.search_chunks([KB], "auth")
    assert (found, found.lexical_fallback) == ([], True)
    assert "Embeddings unavailable" in found.notice


@pytest.mark.asyncio
async def test_the_query_as_a_literal_text_is_escaped_and_not_doubled(without_service):
    await without_service.store.search_chunks([KB], r"a_b%\c.*", exact=[r"a_b%\c.*"])
    assert without_service.asked[2]["exact"] == [r"a\_b\%\\c.*"]


@pytest.mark.asyncio
async def test_a_cancelled_search_starts_nothing_more(search):
    search.svc.embed_query.side_effect = asyncio.CancelledError()
    with pytest.raises(asyncio.CancelledError):
        await search.store.search_chunks([KB], "auth")
    search.run.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("embed_fails", [False, True])
async def test_a_database_error_is_no_reason_to_search_by_words(search, embed_fails):
    if embed_fails:
        search.svc.embed_query.side_effect = ConnectionError("offline")
    search.run.side_effect = RuntimeError("database unavailable")
    with pytest.raises(RuntimeError, match="database unavailable"):
        await search.store.search_chunks([KB], "auth")
    search.run.assert_awaited_once()


@pytest.mark.asyncio
async def test_the_notice_belongs_to_one_search(search):
    search.svc.embed_query.side_effect = [ConnectionError("offline"), [0.1] * 8]
    first = await search.store.search_chunks([KB], "auth")
    second = await search.store.search_chunks([KB], "auth")
    assert (first.lexical_fallback, second.lexical_fallback) == (True, False)
