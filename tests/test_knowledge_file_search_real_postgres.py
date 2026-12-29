"""File search from the HTTP request through the sweep to PostgreSQL."""

import asyncio
import hashlib
import json
import statistics
import time
from unittest.mock import AsyncMock

import pytest

from orchestrator.services import knowledge_bases, knowledge_index
from shared.runtime.services import knowledge_queries
from shared.runtime.services.embedding_service import EmbeddingService
from tests._forge_fake import blob_id
from tests._kb_api import (  # noqa: F401
    BASE,
    BEN,
    CONNECTED,
    HOME,
    REPO,
    WORK,
    postgres,
    stage,
)

pytestmark = pytest.mark.asyncio

# Compact JSON of the three original responses before file search, in order.
# Only the random base id changes. Give the recency ranking distinct Git dates.
BEFORE = {
    "hybrid": "ed4c2a536ca92e1904ac94a3eee376a404b6c7c27b5c162e2abc1d266abcac5b",
    "words": "113779c71d4d5941fd751e192399054986f9723f8a581d1b2ca786c245392550",
    "exact": "38aa697c82d3bb7097641deba988c79e81d5c76b25980ffdd82d384ec44a4c8d",
    "regex": "96aa52c88361f052e5794c60a2f1a1e0bf754d88f3064bc8dd276bb9157aaa0e",
}


@pytest.mark.parametrize("model", ["off", "ready", "slow", "dead"])
async def test_note_results(api, model, monkeypatch):
    async def ask(text):
        if model == "slow":
            await asyncio.sleep(10)
        if model == "dead":
            raise ConnectionError
        return [1.0, 0.0] + [0.0] * 4094

    if model != "off":
        picture = EmbeddingService(
            model="picture",
            api_key="fixture",
            expected_dimensions=2,
            picture_settings={"min_score": 0.5},
        )
        picture.embed_query = ask
        monkeypatch.setattr(
            knowledge_index, "build_kb_picture_service", AsyncMock(return_value=picture)
        )
        if model == "slow":
            monkeypatch.setattr(
                knowledge_bases, "QUERY_EMBEDDING_TIMEOUT_SECONDS", 0.04
            )
    api.forge.write_outside(REPO, "knowledge/milk bread party.jpg", b"picture")
    await api.sweep()
    if model != "off":
        await api.pool.execute(
            """INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, dimensions, embedding)
               SELECT kb_id, blob_sha, $1, 2, '[1,0]' FROM knowledge_files
               WHERE path = 'knowledge/photo.png'""",
            knowledge_index.picture_stamp(picture),
        )
    await api.pool.execute("UPDATE knowledge_index SET modified_at = changed_at")
    for mode, before in BEFORE.items():
        digest = hashlib.sha256()
        for query in ("milk", "party", "bread"):
            result = await api.search(query=query, mode=mode)
            files = result.pop("files")
            assert files[0]["path"] == "knowledge/milk bread party.jpg"
            assert len(files) == (2 if mode == "hybrid" and model == "ready" else 1)
            assert result.pop("pending_files") == (0 if model == "off" else 1)
            notice = result.pop("files_notice")
            assert bool(notice) == (mode == "hybrid" and model in ("slow", "dead"))
            notes = await api.search(query=query, mode=mode, kind="note")
            assert notes == {
                **result,
                "files": [],
                "files_notice": None,
                "pending_files": 0,
            }
            data = json.dumps(
                result, ensure_ascii=False, separators=(",", ":")
            ).replace(str(HOME), "HOME")
            digest.update(data.encode())
        assert digest.hexdigest() == before, mode


async def test_large_base(api):
    await api.pool.execute("DELETE FROM knowledge_files")
    await api.pool.execute(
        """
        INSERT INTO knowledge_files(kb_id, path, blob_sha, size, words, target_key, changed_at)
        SELECT $1, 'knowledge/pics/garden-' || i || '.jpg', md5(i::text), 123,
               'pics garden ' || i || ' jpg', 'garden-' || i || '.jpg', now() - i * interval '1 minute'
        FROM generate_series(1, 20000) i
    """,
        HOME,
    )
    await api.pool.execute(
        """
        INSERT INTO knowledge_file_links(kb_id, source_note_row, target_ref, target_key, label, words, file_path, target_markdown)
        SELECT $1, n.id, 'garden-' || i || '.jpg', 'garden-' || i || '.jpg',
               CASE WHEN i = 42 THEN 'Yellow roses' ELSE 'Plant ' || i END,
               CASE WHEN i = 42 THEN 'yellow roses' ELSE 'plant ' || i END,
               'knowledge/pics/garden-' || i || '.jpg', true
        FROM generate_series(1, 5000) i, knowledge_index n
        WHERE n.note_id = 'party' AND n.kb_id = $1
    """,
        HOME,
    )

    async def measure(mode, query, first):
        times = []
        for _ in range(5):
            start = time.perf_counter()
            result = await api.search(query=query, kind="file", mode=mode)
            times.append(1000 * (time.perf_counter() - start))
            assert result["files"][0]["path"] == f"knowledge/pics/garden-{first}.jpg"
        print(mode, query, "ms", [round(t, 1) for t in times])
        # About 40 ms, 110 ms on a slow CI runner. A plan that compares every
        # file with every link takes many seconds.
        assert statistics.median(times) < 500

    # Searches also have to work right after the first sweep, before ANALYZE.
    await measure("words", "garden yellow roses", 42)
    await api.pool.execute("ANALYZE knowledge_files; ANALYZE knowledge_file_links")
    for mode, query, first in (
        ("words", "yellow rose", 42),
        ("words", "garden yellow roses", 42),
        ("words", "garden", 1),
        ("exact", "yellow", 42),
        ("regex", r"^pics/garden-42\.", 42),
    ):
        await measure(mode, query, first)


async def paths(api, query, **fields):
    result = await api.search(query=query, **fields)
    return [f["path"].removeprefix("knowledge/") for f in result["files"]]


async def test_words(api):
    api.forge.push(
        REPO,
        {
            "knowledge/Grüße/receipt.jpg": b"bill",
            "knowledge/screens/loginFlow-v2.png": b"view",
            "knowledge/IMG_2041.jpg": b"scan",
            "knowledge/the-und.png": b"stop",
            "knowledge/running.jpg": b"runner",
            "knowledge/folder.md": "# Folder\n![Rechnung](IMG_2041.jpg)\n![[IMG_2041.jpg|BlueSky7]]\n",
        },
    )
    await api.sweep()
    for mode in ("hybrid", "words"):
        for question, match in (
            ("receipts", "Grüße/receipt.jpg"),
            ("run", "running.jpg"),
            ("Gru\u0308ße", "Grüße/receipt.jpg"),
            ("Rechnungen", "IMG_2041.jpg"),
            ("IMG_2041", "IMG_2041.jpg"),
            ("sky 7", "IMG_2041.jpg"),
            ("bluesky7", "IMG_2041.jpg"),
            ("flow", "screens/loginFlow-v2.png"),
            ("loginFlow-v2", "screens/loginFlow-v2.png"),
            ("the die and und receipts", "Grüße/receipt.jpg"),
        ):
            assert await paths(api, question, mode=mode) == [match], question
        for query in ("the und", "!!!", "recei", "knowledge"):
            assert await paths(api, query, mode=mode, kind="file") == []
        # The path and label of one file contribute together. A repeated word
        # and a label that repeats it cannot satisfy the threshold twice.
        assert await paths(api, "img Rechnungen missing", mode=mode) == ["IMG_2041.jpg"]
        assert await paths(api, "sky missing absent unknown", mode=mode) == []
        assert await paths(
            api, "sky missing absent unknown", mode=mode, kind=["file"]
        ) == ["IMG_2041.jpg"]
        assert await paths(api, "sky missing", mode=mode) == ["IMG_2041.jpg"]
        assert await paths(api, "img sky missing absent unknown", mode=mode) == []


async def test_order_threshold_limits_and_no_embedding(api, monkeypatch):
    for name in (
        "rare",
        "common",
        "common-b",
        "common-c",
        "common-d",
        "common-f",
        "common-g",
        "common-rare",
    ):
        api.forge.write_outside(REPO, f"knowledge/{name}.pdf", name)
    api.forge.write_outside(
        REPO,
        "knowledge/paper.md",
        "# Paper\n![common](common.pdf)\n![[common.pdf|Common]]",
    )
    await api.sweep()
    ask = "common rare"
    expected = [
        "common-rare.pdf",
        "rare.pdf",
        "common-g.pdf",
        "common-f.pdf",
        "common-d.pdf",
    ]
    assert await paths(api, ask, limit=1) == expected
    assert await paths(api, ask, kind=["file", "note"], limit=10) == expected
    assert await paths(api, ask + " absent") == ["common-rare.pdf"]
    assert await paths(api, "common common rare absent missing") == ["common-rare.pdf"]
    assert await paths(api, "common common rare absent") == ["common-rare.pdf"]
    # Two common words beat a single rare one even when it is newer.
    api.forge.write_outside(REPO, "knowledge/diamond.jpg", "jewel")
    await api.sweep()
    assert await paths(api, "common pdf diamond", kind="file", limit=1) == [
        "common-rare.pdf"
    ]
    monkeypatch.setattr(knowledge_bases, "embedding_service", AsyncMock())
    result = await api.search(query=ask, kind="file", limit=7)
    assert result["hits"] == [] and len(result["files"]) == 7
    assert [f["score"] for f in result["files"]] == [
        round(1 / i, 6) for i in range(61, 68)
    ]
    assert await paths(api, ask, kind=["file"], limit=1) == expected[:1]
    knowledge_bases.embedding_service.assert_not_awaited()
    for kind in ([], "picture", ["file", "other"]):
        await api.search(query=ask, kind=kind, expect=422)


async def test_patterns_and_filters(api, monkeypatch):
    api.forge.push(
        REPO,
        {
            "knowledge/pics/Tree_%.png": b"tree",
            "knowledge/pics/treeXYZ.png": b"tree",
            "knowledge/pics.md": "# Pictures\n![[Tree_%.png|Garden map]]\n",
        },
    )
    await api.sweep()
    tree = "pics/Tree_%.png"
    assert await paths(api, "TREE_%", mode="exact") == [tree]
    assert await paths(api, "dEn m", mode="exact") == [tree]
    assert await paths(api, r"^PICS/tree_%\.PNG$", mode="regex") == [tree]
    assert await paths(api, r"^Garden ma.$", mode="regex") == [tree]
    assert await paths(api, "^knowledge/", mode="regex") == []
    result = await api.search(query="tree", mode="exact", kind="file")
    assert result["total"] == result["matching_notes"] == 0 and result["hits"] == []
    assert len(result["files"]) == 2
    date = result["files"][0]["modified_at"]
    for mode in ("exact", "words"):
        for fields in (
            {"tag": "family"},
            {"type": "plan"},
            {"properties": {"missing": {"exists": False}}},
            {"status": ["resolved", "archived"]},
            {"modified_before": date},
            {"modified_after": "2030-01-01"},
            {"path_prefix": "knowledge/pics/tree_"},
        ):
            assert await paths(api, "tree", mode=mode, **fields) == []
        assert await paths(
            api,
            "tree",
            mode=mode,
            modified_after=date,
            modified_before="2030-01-01",
            path_prefix="knowledge/pics/Tree_",
            status=["archived", "active"],
        ) == [tree]
    for query, code in (("(", "invalid_pattern"), ("x" * 257, "invalid_parameter")):
        for kind in ("file", "note"):
            err = await api.search(query=query, kind=kind, mode="regex", expect=422)
            assert err["detail"]["code"] == code
    # PostgreSQL must stop backtracking, then return a usable connection.
    label = "a" * 240 + "x" + "a" * 239 + "y"
    api.forge.write_outside(REPO, "knowledge/slow.md", f"![{label}](photo.png)")
    await api.sweep()
    monkeypatch.setattr(knowledge_queries, "LINE_SEARCH_TIMEOUT_MS", 100)
    err = await api.search(
        query=r"^(a*)(a*)(a*)(a*)x\1\2\3\4y$", mode="regex", kind="file", expect=422
    )
    assert err["detail"]["code"] == "search_too_slow"
    assert await api.pool.fetchval("SHOW statement_timeout") == "0"


async def test_scope_and_files_without_notes(api):
    api.forge.recreate(REPO)
    api.forge.write_outside(REPO, "knowledge/photo.png", b"work only")
    await api.sweep(WORK)
    assert (
        await api.pool.fetchval(
            "SELECT count(*) FROM knowledge_index WHERE kb_id=$1", WORK
        )
        == 0
    )
    # A connected base cannot contribute even if a stale file row is present.
    await api.sweep(CONNECTED)
    assert await paths(api, "photo", bases=[str(CONNECTED)]) == []
    viewer = api.people.token(BEN, "knowledge:read")
    all_files = await api.search(viewer, query="photo")
    assert {f["kb_id"] for f in all_files["files"]} == {str(HOME), str(WORK)}
    single = api.people.token(BEN, f"knowledge:read:{HOME}")
    assert (await api.search(single, query="milk"))["hits"]
    for mode in ("words", "exact", "regex", "hybrid"):
        files = (await api.search(single, query="photo", mode=mode))["files"]
        assert [f["kb_id"] for f in files] == [str(HOME)]
        await api.search(
            single, query="photo", kind="file", bases=[str(WORK)], expect=404
        )
        found = await api.search(viewer, query="photo", mode=mode, bases=[str(WORK)])
        assert found["hits"] == [] and found["files"][0]["version"] == blob_id(
            b"work only"
        )
    del api.people.roles[HOME, BEN]
    assert (await api.search(single, query="photo"))["files"] == []


async def test_file_details_and_incoming_notes(api, monkeypatch):
    image = "knowledge/pics/IMG_2041.JPG"
    api.forge.push(
        REPO,
        {
            image: b"pic",
            "knowledge/park.md": "# Park\n![[IMG_2041.JPG|Receipt]]\n![[IMG_2041.JPG]]\n",
        },
    )
    await api.sweep()
    (file,) = (await api.search(query="receipts"))["files"]
    date = api.forge.repos[REPO].commits[-1].date.replace("Z", "+00:00")
    assert list(file) == [
        "path",
        "version",
        "size",
        "kind",
        "kb_id",
        "media_type",
        "modified_at",
        "score",
        "links",
    ]
    assert file == {
        "path": image,
        "version": blob_id(b"pic"),
        "size": 3,
        "kind": "file",
        "kb_id": str(HOME),
        "media_type": "image/jpeg",
        "modified_at": date,
        "score": 0.016393,
        "links": {
            "in": 1,
            "incoming": [{"id": "park", "title": "Park", "label": "Receipt"}],
        },
    }
    api.forge.push(
        REPO,
        {
            f"knowledge/a-{i}.md": "---\nstatus: archived\n---\n# Old\n![[IMG_2041.JPG]]\n"
            for i in range(12)
        },
    )
    await api.sweep()
    await api.pool.execute("UPDATE knowledge_index SET status=NULL WHERE note_id='a-0'")
    links = (await api.search(query="2041"))["files"][0]["links"]
    assert links["in"] == 13 and len(links["incoming"]) == 10
    assert links["incoming"][0] == file["links"]["incoming"][0]
    assert all(n["label"] is None for n in links["incoming"][1:])
    url = f"{BASE}/files"
    default = (await api.get(url))["files"]
    assert all("links" not in f for f in default)
    fetch = type(api.pool).fetch
    calls = []

    async def counted(pool, statement, *params, **kwargs):
        if "knowledge_file_links" in statement:
            calls.append(statement)
        return await fetch(pool, statement, *params, **kwargs)

    monkeypatch.setattr(type(api.pool), "fetch", counted)
    listed = (await api.get(url, include="links"))["files"]
    assert len(calls) == 1
    for f in listed:
        if f["kind"] == "file":
            assert f.pop("links") == (
                links if f["path"] == image else {"in": 0, "incoming": []}
            )
    assert default == listed


async def test_media_and_unknown_dates(api):
    types = {
        "jpg": "image/jpeg",
        "jpeg": "image/jpeg",
        "png": "image/png",
        "gif": "image/gif",
        "webp": "image/webp",
        "heic": "image/heic",
        "svg": "image/svg+xml",
        "pdf": "application/pdf",
        "csv": "text/csv",
        "xyzunknown": "application/octet-stream",
    }
    api.forge.push(REPO, {f"knowledge/map.{ext}": b"x" for ext in types})
    await api.sweep()
    await api.pool.execute(
        "UPDATE knowledge_files SET changed_at=NULL, size=NULL WHERE path='knowledge/map.csv'"
    )
    files = (await api.search(query="map", kind=["file"]))["files"]
    assert {f["path"].split(".")[-1]: f["media_type"] for f in files} == types
    assert files[-1]["size"] is files[-1]["modified_at"] is None


async def test_merge_uses_place_in_each_list(api):
    api.forge.write_outside(REPO, "knowledge/map.pdf", b"map")
    await api.sweep()
    rows = await api.pool.fetch(
        "SELECT * FROM knowledge_files WHERE kb_id=$1 ORDER BY path", HOME
    )
    plan, photo = rows
    merged = await knowledge_bases._merge_files(api.pool, [[plan, photo], [photo]], 2)
    assert [(f["path"], f["score"]) for f in merged] == [
        ("knowledge/photo.png", 0.032522),
        ("knowledge/map.pdf", 0.016393),
    ]
