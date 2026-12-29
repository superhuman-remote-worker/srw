"""Hybrid picture search with the real routes, pgvector and a local model."""

import asyncio
import json
import logging
import statistics
import time
from io import BytesIO
from unittest.mock import AsyncMock

import pytest
from PIL import Image

from orchestrator.schemas.knowledge import KnowledgeSearchRequest
from orchestrator.schemas.knowledge_bases import KnowledgeSearch
from orchestrator.security.knowledge_access import KnowledgeBase
from orchestrator.services import knowledge_bases as service
from orchestrator.services import knowledge_index, knowledge_operations
from orchestrator.services.kb_embedder import embed_due_notes
from orchestrator.services.kb_files import READ_LIMIT
from orchestrator.services.knowledge_index import picture_stamp
from shared.runtime.services import knowledge_queries
from shared.runtime.services.embedding_service import EmbeddingService
from tests._forge_fake import blob_id
from tests._kb_api import BEN, CONNECTED, HOME, REPO, WORK, postgres, stage  # noqa: F401
from tests._picture_model import PictureModel

pytestmark = pytest.mark.asyncio

UNAVAILABLE = (
    "Pictures were searched by name only, because the picture model did not answer"
)
NO_SCORE = "Closest pictures; this model has no lowest score"


@pytest.fixture
def model(monkeypatch, request):
    with PictureModel() as server:
        pictures = EmbeddingService(
            model="colours",
            base_url=server.base_url,
            api_key="fixture",
            expected_dimensions=48,
            picture_settings={
                "min_score": 0.8,
                "api": getattr(request, "param", "content"),
            },
        )
        monkeypatch.setattr(
            knowledge_index,
            "build_kb_picture_service",
            AsyncMock(return_value=pictures),
        )
        yield server, pictures


def square(colour):
    buf = BytesIO()
    Image.new("RGB", (16, 16), colour).save(buf, "PNG")
    return buf.getvalue()


async def store(
    api, pictures, data, *, kb=HOME, final=False, pending=False, stamp=None, part=0
):
    vector = (
        None if pending or final else await pictures.embed_picture(data, "image/png")
    )
    await api.pool.execute(
        """INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, dimensions, embedding, final, part)
           VALUES ($1, $2, $3, $4, $5, $6, $7)""",
        kb,
        blob_id(data),
        stamp or picture_stamp(pictures),
        pictures.expected_dimensions,
        vector,
        final,
        part,
    )


def paths(result):
    return [f["path"].removeprefix("knowledge/") for f in result["files"]]


async def test_meaning_scope_and_notes(api, model):
    server, pictures = model
    blue, red = square("blue"), square("red")
    api.forge.push(
        REPO,
        {
            "knowledge/a/14.PNG": blue,
            "knowledge/b/15.jpg": blue,
            "knowledge/old.gif": square((0, 0, 128)),
            "knowledge/walk.pdf": blue,
            "knowledge/16.jpeg": red,
            "knowledge/park.md": "# Park\n![Map](a/14.PNG)\n",
        },
    )
    await api.sweep(WORK)
    await api.sweep(CONNECTED)
    await api.sweep()
    await store(api, pictures, square((0, 0, 128)))
    api.forge.push(REPO, {"knowledge/old.gif": None})
    await api.sweep()
    for kb in (HOME, WORK, CONNECTED):
        await store(api, pictures, blue, kb=kb)
    await store(api, pictures, red, kb=WORK)
    await store(api, pictures, red, stamp="old")
    await store(api, pictures, red, part=1)
    token = api.people.token(BEN, f"knowledge:read:{HOME}")
    server.calls.clear()
    for question in ("a blue square", "ein blaues Quadrat"):
        found = await api.search(token, query=question)
        assert paths(found) == ["a/14.PNG", "b/15.jpg"]
        assert found["files_notice"] is None and found["pending_files"] == 2
        assert found["files"][0]["links"] == {
            "in": 1,
            "incoming": [{"id": "park", "title": "Park", "label": "Map"}],
        }
    assert paths(await api.search(token, query="red")) == []
    await api.search(token, query="red", bases=[str(WORK)], expect=404)
    assert paths(await api.search(BEN, query="red", bases=[str(WORK)])) == ["16.jpeg"]
    assert paths(await api.search(query="blue", bases=[str(CONNECTED)])) == []
    assert len(server.calls) == 4
    both = await api.search(BEN, query="red")
    assert [file["kb_id"] for file in both["files"]] == [str(WORK)]
    server.calls.clear()
    for mode in ("exact", "regex", "words"):
        result = await api.search(token, query="blue", mode=mode)
        assert (
            not result["files"]
            and result["files_notice"] is None
            and result["pending_files"] == 2
        )
    assert not server.calls
    api.embeddings.down = True
    result = await api.search(token, query="blue")
    assert result["mode"] == "words" and paths(result) == ["a/14.PNG", "b/15.jpg"]
    assert result["files_notice"] is None


async def test_pending_filters_and_model_change(api, model):
    server, pictures = model
    api.forge.push(
        REPO,
        {
            "knowledge/p/one.webp": square("blue"),
            "knowledge/p/two.jpeg": b"waiting",
            "knowledge/p/three.gif": b"failed",
            "knowledge/p/four.jpg": b"missing",
            "knowledge/p/five.png": b"missing",
            "knowledge/p/six.HEIC": b"unsupported",
            "knowledge/p/seven.svg": b"unsupported",
        },
    )
    await api.sweep()
    await store(api, pictures, square("blue"))
    await store(api, pictures, b"waiting", pending=True)
    await store(api, pictures, b"failed", final=True)
    await store(api, pictures, b"missing", final=True, stamp="old")
    found = await api.search(
        query="blue", status=["archived", "active"], path_prefix="knowledge/p/"
    )
    assert paths(found) == ["p/one.webp"] and found["pending_files"] == 3
    date = found["files"][0]["modified_at"]
    assert (await api.search(query="blue", modified_after=date))["pending_files"] == 3
    for kwargs in (
        {"modified_before": date, "path_prefix": "knowledge/p/"},
        {"modified_after": "2030-01-01"},
        {"path_prefix": "knowledge/P/"},
    ):
        found = await api.search(query="blue", **kwargs)
        assert not found["files"] and found["pending_files"] == 0
    server.calls.clear()
    for kwargs in (
        {"kind": "note"},
        {"type": "plan"},
        {"tag": "family"},
        {"status": "archived"},
        {"properties": {"name": "x"}},
    ):
        found = await api.search(query="blue", **kwargs)
        assert (
            not found["files"]
            and found["pending_files"] == 0
            and found["files_notice"] is None
        )
    assert not server.calls
    pictures.model = "another"
    found = await api.search(query="blue")
    assert not found["files"] and found["pending_files"] == 6


async def test_a_loose_name_does_not_beat_what_a_picture_shows(api, model):
    server, pictures = model
    api.forge.push(
        REPO,
        {
            "knowledge/1.jpg": square("blue"),
            "knowledge/2.jpg": square("red"),
            "knowledge/lake report.pdf": b"paper",
            "knowledge/trip.md": "# Trip\n\n![Picture](2.jpg)\n",
        },
    )
    await api.sweep()
    for colour in ("blue", "red"):
        await store(api, pictures, square(colour))
    query = "Which picture shows the blue lake at noon?"
    found = paths(await api.search(query=query, kind="file"))
    assert found.index("1.jpg") < found.index("2.jpg")
    # A PDF has nothing but its name.
    assert "lake report.pdf" in found
    assert "lake report.pdf" not in paths(await api.search(query=query))
    # Without the model's answer one word is better than nothing.
    server.failure = "500"
    assert "2.jpg" in paths(await api.search(query=query, kind="file"))


async def test_threshold_ranks_and_agent_marker(api, model):
    _, pictures = model
    api.forge.push(
        REPO,
        {
            "knowledge/first.jpg": square("blue"),
            "knowledge/blue.jpg": square((0, 3, 4)),
            "knowledge/last.jpg": square((0, 4, 3)),
        },
    )
    await api.sweep()
    api.forge.write_outside(REPO, "knowledge/blue.pdf", b"paper")
    await api.sweep()
    for colour in ("blue", (0, 3, 4), (0, 4, 3)):
        await store(api, pictures, square(colour))
    pictures.min_score = 0.79
    result = await api.search(query="blue")
    assert paths(result) == ["blue.jpg", "blue.pdf", "first.jpg"]
    assert [f["score"] for f in result["files"]] == [
        round(2 / 62, 6),
        round(1 / 61, 6),
        round(1 / 61, 6),
    ]
    assert all("picture_only" not in file for file in result["files"])
    agent = await service.search_files(
        [KnowledgeBase(HOME, "Home", "viewer")],
        KnowledgeSearch(query="blue"),
        dependencies=api.service(),
    )
    assert [f["path"] for f in agent if f.get("picture_only")] == [
        "knowledge/first.jpg"
    ]
    pictures.min_score = 1.0
    result = await api.search(query="blue")
    assert paths(result) == ["blue.pdf", "first.jpg", "blue.jpg"]
    only = await api.search(query="blue", kind=["file"], limit=1)
    assert paths(only) == ["blue.jpg"] and not only["hits"]
    assert (
        paths(await api.search(query="blue", kind="file", limit=10))[-1] == "last.jpg"
    )
    pictures.min_score = None
    for options in ({}, {"kind": "file"}):
        result = await api.search(query="blue", **options)
        assert result["files_notice"] == NO_SCORE and paths(result)[-1] == "last.jpg"


@pytest.mark.parametrize("metered", [False, True])
async def test_shared_query_keeps_text_retries(api, model, metered):
    server, pictures = model
    api.embeddings = EmbeddingService(
        model="colours",
        base_url=server.base_url,
        api_key="notes",
        expected_dimensions=48,
    )
    api.forge.push(
        REPO, {"knowledge/cup.md": "# Tea\nred cup", "knowledge/9.jpg": square("red")}
    )
    await api.sweep()
    await embed_due_notes(api.store, api.embeddings)
    await store(api, pictures, square("red"))
    expected = await api.search(query="red", kind="note")
    assert expected["mode"] == "hybrid" and expected["hits"]
    server.calls.clear()
    normal = server._embed

    def fail_once(*args):
        response = normal(*args)
        if len(server.calls) == 1:
            return 500, {"error": "Retry", "usage": {"total_tokens": 7}}
        return response

    server._embed = fail_once
    if metered:
        api.embeddings.record_usage = pictures.record_usage = AsyncMock()
    found = await api.search(query="red")
    assert found["mode"] == "hybrid" and found["hits"] == expected["hits"]
    assert paths(found) == ["9.jpg"] and found["files_notice"] is None
    assert [c["authorization"] for c in server.calls] == ["Bearer notes"] * 2
    if metered:
        assert [
            call.args[0]["usage"]["total_tokens"]
            for call in api.embeddings.record_usage.await_args_list
        ] == [7, 1]


@pytest.mark.parametrize("model", ["content", "messages"], indirect=True)
async def test_shared_short_query_and_project_route(api, model):
    server, pictures = model
    api.forge.write_outside(REPO, "knowledge/9.jpg", square("green"))
    await api.sweep()
    await store(api, pictures, square("green"))
    api.embeddings = EmbeddingService(
        model="colours",
        base_url=server.base_url,
        api_key="test",
        expected_dimensions=48,
        api=pictures.api,
    )
    api.embeddings.record_usage = pictures.record_usage = AsyncMock()
    server.calls.clear()
    found = await api.search(query="  green  ")
    assert len(server.calls) == 1 and server.calls[0]["text"].endswith("green")
    assert server.calls[0]["authorization"] == "Bearer test"
    assert server.calls[0]["form"] == (
        "messages" if pictures.api == "messages" else "text"
    )
    assert paths(found) == ["9.jpg"] and found["mode"] == "hybrid"
    found = await knowledge_operations.search_knowledge(
        str(HOME), KnowledgeSearchRequest(query="green"), dependencies=api.service()
    )
    assert (
        paths(found) == ["9.jpg"]
        and found["pending_files"] == 1
        and found["files_notice"] is None
    )
    assert len(server.calls) == 2
    server.failure = 500
    failed = await api.search(query="photo")
    assert failed["mode"] == "words" and paths(failed) == ["photo.png"]
    assert failed["files_notice"] == UNAVAILABLE
    assert len(server.calls) == (3 if pictures.api == "messages" else 5)
    assert api.embeddings.record_usage.await_count == len(server.calls)
    server.failure = None
    server.calls.clear()
    await api.search(query="green", kind="file")
    await service.search_files(
        [KnowledgeBase(HOME, "Home", "viewer")],
        KnowledgeSearch(query="green"),
        dependencies=api.service(),
    )
    assert [c["authorization"] for c in server.calls] == ["Bearer fixture"] * 2
    api.embeddings.catalog_model = "different"
    await api.search(query="green")
    assert len(server.calls) == 4


async def test_deadline_and_independent_fallback(api, model, monkeypatch):
    _, pictures = model
    assert service.QUERY_EMBEDDING_TIMEOUT_SECONDS == 5
    monkeypatch.setattr(service, "QUERY_EMBEDDING_TIMEOUT_SECONDS", 1)
    started = asyncio.Event()
    cancelled = set()

    async def stalled(name):
        try:
            if name == "picture":
                started.set()
            await asyncio.sleep(10)
        finally:
            cancelled.add(name)

    async def note(text):
        await started.wait()
        return [1.0] + [0.0] * 4095

    pictures.embed_query = lambda text: stalled("picture")
    api.embeddings.embed_query = note
    found = await api.search(query="photo")
    assert found["mode"] == "hybrid" and found["files_notice"] == UNAVAILABLE
    assert paths(found) == ["photo.png"] and cancelled == {"picture"}
    api.embeddings.embed_query = lambda text: stalled("note")
    start = time.monotonic()
    found = await api.search(query="photo")
    # Both wait at the same time; one after the other takes two seconds.
    assert time.monotonic() - start < 1.9
    assert cancelled == {"note", "picture"}
    assert found["mode"] == "words" and found["files_notice"] == UNAVAILABLE


async def test_stand_in_failures(api, model, monkeypatch):
    server, pictures = model
    api.forge.write_outside(REPO, "knowledge/9.jpg", square("blue"))
    await api.sweep()
    await store(api, pictures, square("blue"))
    for failure in (500, 429, "slow"):
        if failure == "slow":
            monkeypatch.setattr(service, "QUERY_EMBEDDING_TIMEOUT_SECONDS", 0.25)
        server.failure = failure
        server.calls.clear()
        result = await api.search(query="photo")
        assert len(server.calls) == 1
        assert paths(result) == ["photo.png"] and result["pending_files"] == 1
        assert result["files_notice"] == UNAVAILABLE and result["mode"] == "hybrid"
    # Upload-only faults do not affect a text query. Swapped colours do.
    server.calls.clear()
    for failure in (
        "wrong_length",
        "ignores",
        "refuses",
        "half_read",
        "invalid",
        "multiple",
        "swapped",
    ):
        server.failure = failure
        found = await api.search(query="red" if failure == "swapped" else "blue")
        assert found["files_notice"] is None and paths(found) == ["9.jpg"]
    assert all(c["form"] == "text" for c in server.calls)
    pictures.expected_dimensions = 49
    assert (await api.search(query="photo"))["files_notice"] == UNAVAILABLE


async def test_bad_text_reply_is_not_sent_to_postgres(api, model, monkeypatch):
    server, _ = model
    embed = server._embed
    for fault in ("invalid", "multiple"):

        def broken(body, auth):
            status, reply = embed(body, auth)
            if fault == "invalid":
                reply["data"][0]["embedding"][0] = float("nan")
            else:
                reply["data"] *= 2
            return status, reply

        monkeypatch.setattr(server, "_embed", broken)
        result = await api.search(query="photo")
        assert paths(result) == ["photo.png"] and result["files_notice"] == UNAVAILABLE


async def test_upgrade_before_vector_table(api, model):
    await api.pool.execute(
        "ALTER TABLE knowledge_file_vectors RENAME TO waiting_vectors"
    )
    try:
        found = await api.search(query="photo")
        assert paths(found) == ["photo.png"] and found["hits"]
    finally:
        await api.pool.execute(
            "ALTER TABLE waiting_vectors RENAME TO knowledge_file_vectors"
        )


async def test_mixed_lengths_and_plans(api, model):
    _, pictures = model
    vector = [1.0] + [0.0] * 47
    stamp = picture_stamp(pictures)
    async with api.pool.acquire() as db, db.transaction():
        await db.execute(
            """
            INSERT INTO knowledge_files(kb_id, path, words, target_key, blob_sha)
            SELECT $1, 'knowledge/' || i || '.jpg', 'jpg', i || '.jpg', i::text FROM generate_series(1, 1500) i
        """,
            HOME,
        )
        for dims, version, count in [
            (16, "old", 1500),
            (768, "other", 120),
            (48, stamp, 4),
        ]:
            await db.execute(
                """
                INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, dimensions, embedding)
                SELECT $1, i::text, $2, $3, $4::halfvec FROM generate_series(1, $5::int) i
            """,
                HOME,
                version,
                dims,
                [1.0] + [0.0] * (dims - 1),
                count,
            )
        await db.execute(
            "ANALYZE knowledge_file_vectors; ANALYZE knowledge_files; SET LOCAL jit = off"
        )
        plans = set()
        for join in ("hashjoin", "mergejoin", "nestloop"):
            for method in ("hashjoin", "mergejoin", "nestloop", "seqscan"):
                on = method == join or (method == "seqscan" and join == "hashjoin")
                await db.execute(f"SET LOCAL enable_{method} = {'on' if on else 'off'}")
            plan = await db.fetchval(
                "EXPLAIN (ANALYZE, VERBOSE, FORMAT JSON) "
                + knowledge_queries._PICTURES,
                [HOME],
                stamp,
                vector,
                None,
                None,
                None,
                READ_LIMIT,
                5,
            )

            # Read the actual expressions after planning, including any casts
            # or predicates pushed down to the scan by PostgreSQL.
            def inspect(node):
                if "Join Type" in node:
                    plans.add(node["Node Type"])
                for key, value in node.items():
                    if key == "Plans":
                        for child in value:
                            inspect(child)
                    elif "<=>" in str(value):
                        assert key in ("Output", "Sort Key")
                        assert "v.embedding <=>" in str(value)

            inspect(json.loads(plan)[0]["Plan"])
            rows = await knowledge_queries.find_pictures(
                db, [HOME], stamp, vector, knowledge_queries.NoteFilter(), 5
            )
            assert [r["blob_sha"] for r in rows if r["distance"] == 0] == [
                "1",
                "2",
                "3",
                "4",
            ]
            assert rows[0]["compared"] == 4 and rows[0]["pending_files"] == 1497
        assert plans == {"Hash Join", "Merge Join", "Nested Loop"}
        # A missing stamp cannot mean all models.
        rows = await knowledge_queries.find_pictures(
            db, [HOME], None, vector, knowledge_queries.NoteFilter(), 5
        )
        assert rows[0]["compared"] == 0


async def test_large_picture_base(api, model, caplog):
    """Local PG15 plan for 20,000 × 768 with warm buffers.

    Sequential scans, hash right join on base and blob, materialized picture
    rows, window counts, top-N heapsort and limit. EXPLAIN ANALYZE took 33 ms.
    The median HTTP search took 45 ms with a precomputed question vector.
    """
    _, pictures = model
    pictures.expected_dimensions = 768
    pictures.embed_query = AsyncMock(return_value=[1.0] + [0.0] * 4095)
    stamp = picture_stamp(pictures)
    await api.pool.execute("DELETE FROM knowledge_files")
    await api.pool.execute(
        """
        INSERT INTO knowledge_files(kb_id, path, words, target_key, blob_sha)
        SELECT $1, 'knowledge/' || i || '.jpg', 'jpg', i || '.jpg', md5(i::text) FROM generate_series(1, 20000) i
    """,
        HOME,
    )
    await api.pool.execute(
        """
        INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, dimensions, embedding)
        SELECT kb_id, blob_sha, $1, 768,
            (ARRAY[CASE WHEN path='knowledge/95.jpg' THEN 1 ELSE 0 END::real] ||
             array_fill(1::real, ARRAY[767]))::halfvec FROM knowledge_files
    """,
        stamp,
    )
    await api.pool.execute("ANALYZE knowledge_file_vectors; ANALYZE knowledge_files")
    times = []
    with caplog.at_level(logging.DEBUG, logger=service.__name__):
        for _ in range(7):
            start = time.perf_counter()
            result = await api.search(query="blue", kind="file", limit=10)
            times.append(1000 * (time.perf_counter() - start))
            assert paths(result)[0] == "95.jpg" and len(result["files"]) == 10
    print("20,000 pictures, ms", [round(n, 1) for n in times])
    plan = await api.pool.fetch(
        "EXPLAIN (ANALYZE, BUFFERS) " + knowledge_queries._PICTURES,
        [HOME],
        stamp,
        [1.0] + [0.0] * 767,
        None,
        None,
        None,
        READ_LIMIT,
        50,
    )
    print("\n".join(row[0] for row in plan))
    assert statistics.median(times) < 500  # room for a slow CI runner
    assert (
        sum(
            "20000 vectors" in message and "ms" in message
            for message in caplog.messages
        )
        == 7
    )
