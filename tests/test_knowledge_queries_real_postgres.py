"""Lists, search and line search over the knowledge index, on real PostgreSQL.

What a filter lets through, how a search ranks and when a pattern is stopped
are decided by the database, so nothing here is mocked but the vectors.
"""

from __future__ import annotations

import math
import random
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from pgvector.asyncpg import register_vector  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.services.kb_reindex import index_single_note  # noqa: E402
from shared.runtime.services.knowledge_queries import (  # noqa: E402
    NoteFilter,
    PropertyFilter,
    list_notes_page,
    read_sections,
    search_lines,
    search_notes,
    unknown_properties,
)
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402

VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/vector"
)
MODEL = "model-a"
WORDS = "garden river stone bridge lantern winter market boat candle forest".split()


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer("pgvector/pgvector:pg15")
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - environment without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest_asyncio.fixture
async def pool(pg_dsn):
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as migrating:
        await run_migrations(migrating, VECTOR_MIGRATIONS)
    async with asyncpg.create_pool(
        pg_dsn, min_size=1, max_size=3, init=register_vector
    ) as pool:
        yield pool


def _vector(*lead: float) -> list[float]:
    values = [*lead, *([0.0] * (4096 - len(lead)))]
    size = math.sqrt(sum(v * v for v in values)) or 1.0
    return [v / size for v in values]


async def _put(pool, kb, path, text, vector=None, model=MODEL):
    """Store one file as a write does, and give its sections a vector."""
    store = KnowledgeStore(db=pool, embedding_service=None)
    outcome = await index_single_note(
        store=store,
        kb_id=kb,
        path=path,
        text=text,
        blob_sha=uuid.uuid4().hex,
        embedding_stamp=model,
    )
    assert outcome.status == "indexed", outcome
    if vector is not None:
        await pool.execute(
            "UPDATE knowledge_chunks SET embedding = $2 WHERE note_row = "
            "(SELECT id FROM knowledge_index WHERE kb_id = $3 AND path = $1)",
            path,
            vector,
            kb,
        )
    return outcome.note_id


async def _ids(pool, kb, note_filter=NoteFilter(), **options) -> list[str]:
    rows, total = await list_notes_page(pool, kb, note_filter, **options)
    if "limit" not in options and "offset" not in options:
        assert total == len(rows)
    return [row["note_id"] for row in rows]


@pytest.mark.asyncio
async def test_filters_and_order_of_a_list(pool):
    kb, other = uuid.uuid4(), uuid.uuid4()
    await _put(
        pool,
        kb,
        "knowledge/home/party.md",
        "---\ntype: plan\ntitle: Summer party\ntags: [home, party]\n"
        "due: 2027-06-12\nperson: anna\neffort: 9\nx-app: {a: 1}\n---\nText\n",
    )
    await _put(
        pool,
        kb,
        "knowledge/home/roof.md",
        "---\ntype: issue\ntitle: a roof\ntags: [home]\nstatus: resolved\n"
        "due: 2027-01-05\nperson: [ben, anna]\neffort: 10\ndone: true\n---\nText\n",
    )
    await _put(pool, kb, "knowledge/issues/crash.md", "# Crash\n\nText\n")
    await _put(pool, other, "knowledge/else.md", "---\nperson: anna\n---\nText\n")

    def has(name, op, value=""):
        return NoteFilter(properties=(PropertyFilter(name, op, value),))

    assert await _ids(pool, kb, sort="title", descending=False) == [
        "roof",
        "crash",
        "party",
    ]
    assert await _ids(pool, kb, sort="path", descending=False) == [
        "party",
        "roof",
        "crash",
    ]
    # The type a note is shown with: `crash` has none and lies in `issues/`.
    assert await _ids(
        pool, kb, NoteFilter(types=("issue",)), sort="path", descending=False
    ) == ["roof", "crash"]
    assert await _ids(pool, kb, NoteFilter(statuses=("resolved",))) == ["roof"]
    assert set(await _ids(pool, kb, NoteFilter(tags=("party", "home")))) == {
        "party",
        "roof",
    }
    both = NoteFilter(tags=("party", "home"), all_tags=True)
    assert await _ids(pool, kb, both) == ["party"]
    assert await _ids(pool, kb, NoteFilter(path_prefix="knowledge/iss")) == ["crash"]

    # A value, a list with the value, a yes or no, a number and a day.
    assert set(await _ids(pool, kb, has("person", "eq", "anna"))) == {"party", "roof"}
    assert await _ids(pool, kb, has("done", "eq", "true")) == ["roof"]
    assert await _ids(pool, kb, has("effort", "eq", "9")) == ["party"]
    assert await _ids(pool, kb, has("due", "gte", "2027-02-01")) == ["party"]
    assert await _ids(pool, kb, has("due", "lte", "2027-02-01")) == ["roof"]
    assert await _ids(pool, kb, has("effort", "gte", "9.5")) == ["roof"]
    assert set(await _ids(pool, kb, has("due", "exists"))) == {"party", "roof"}
    assert await _ids(pool, kb, has("due", "exists", "false")) == ["crash"]
    assert await _ids(pool, kb, has("x-app", "gte", "0")) == []
    # A name is a value like any other, whatever it holds.
    assert await _ids(pool, kb, has("a' OR '1'='1", "exists")) == []

    # Notes without the field come last, both ways.
    for descending, wanted in (
        (False, ["party", "roof", "crash"]),
        (True, ["roof", "party", "crash"]),
    ):
        got = await _ids(pool, kb, sort="property.effort", descending=descending)
        assert got == wanted
    got = await _ids(pool, kb, sort="property.due", descending=False)
    assert got == ["roof", "party", "crash"]

    rows, total = await list_notes_page(
        pool, kb, NoteFilter(), sort="path", descending=False, limit=2, offset=1
    )
    assert ([r["note_id"] for r in rows], total) == (["roof", "crash"], 3)
    assert await unknown_properties(pool, [kb], ["due", "doo", "person"]) == ["doo"]


@pytest.mark.asyncio
async def test_changed_dates_filter_and_sort(pool):
    kb = uuid.uuid4()
    for name, day in (("old", 1), ("new", 20)):
        await _put(pool, kb, f"knowledge/{name}.md", f"# {name}\n")
        await pool.execute(
            "UPDATE knowledge_index SET changed_at = $3 WHERE kb_id = $1 "
            "AND note_id = $2",
            kb,
            name,
            datetime(2026, 12, day, tzinfo=timezone.utc),
        )
    assert await _ids(pool, kb) == ["new", "old"]
    middle = datetime(2026, 12, 10, tzinfo=timezone.utc)
    assert await _ids(pool, kb, NoteFilter(modified_after=middle)) == ["new"]
    assert await _ids(pool, kb, NoteFilter(modified_before=middle)) == ["old"]


async def _found(pool, kb, query, vector, **options):
    hits = await search_notes(
        pool, [kb], query, vector, options.pop("note_filter", NoteFilter()), **options
    )
    names = dict(
        await pool.fetch("SELECT id, note_id FROM knowledge_index WHERE kb_id = $1", kb)
    )
    return [(names[h.note_row], h) for h in hits]


@pytest.mark.asyncio
@pytest.mark.parametrize("angles", [{}, {"exact": ["bridge", "boat"], "tags": ["b"]}])
async def test_with_all_vectors_there_it_ranks_like_the_database_function(pool, angles):
    """The agents' search moved here from two database functions; nobody's
    results may change by that."""
    rng, kb = random.Random(7), uuid.uuid4()
    for number in range(40):
        body = "\n\n".join(
            f"## Part {part}\n\n"
            + " ".join([*rng.choices(WORDS, k=30), str(rng.random())])
            for part in range(rng.randint(1, 3))
        )
        await _put(
            pool,
            kb,
            f"knowledge/n{number:02}.md",
            f"---\ntags: [{rng.choice('abc')}]\n"
            f"modified: 2026-11-{number % 28 + 1:02}T10:00:{number:02}\n---\n{body}\n",
        )
    for row in await pool.fetch("SELECT id FROM knowledge_chunks WHERE kb_id = $1", kb):
        await pool.execute(
            "UPDATE knowledge_chunks SET embedding = $2 WHERE id = $1",
            row["id"],
            _vector(*(rng.uniform(-1, 1) for _ in range(6))),
        )
    vector = _vector(*(rng.uniform(-1, 1) for _ in range(6)))
    was = await pool.fetch(
        "SELECT * FROM knowledge_chunk_multi_angle_search($1, $2, $3, $4, 50, 0.6, "
        "0.3, 0.1, $5, 0.6, $6, 0.2, 60)",
        "stone lantern",
        vector,
        [kb],
        MODEL,
        angles.get("exact", []),
        angles.get("tags", []),
    )
    now = await search_notes(
        pool,
        [kb],
        "stone lantern",
        vector,
        NoteFilter(),
        embedding_version=MODEL,
        **angles,
    )
    assert len(now) == len(was) > 20
    assert {r["note_row"]: r["arms"] for r in was} == {h.note_row: h.arms for h in now}
    scores = {r["note_row"]: r["rrf_score"] for r in was}
    # Equal word ranks and similarities had no order in the function; a place
    # won or lost among equals is worth less than this.
    for hit in now:
        assert hit.score == pytest.approx(scores[hit.note_row], abs=2e-3)


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["no vector yet", "another model's vector"])
async def test_a_note_without_a_vector_is_found_by_its_word(pool, state):
    """Measured before: rank 19 of 745, although it alone had the word."""
    kb = uuid.uuid4()
    for number in range(60):
        await _put(
            pool,
            kb,
            f"knowledge/n{number}.md",
            f"# Note {number}\n\nabout stones\n",
            _vector(1.0, number / 100),
        )
    vector, model = (None, MODEL) if state == "no vector yet" else (_vector(1), "old")
    await _put(
        pool, kb, "knowledge/fresh.md", "# Fresh\n\nthe zeppelin\n", vector, model
    )
    found = await _found(pool, kb, "zeppelin", _vector(1.0), embedding_version=MODEL)
    assert found[0][0] == "fresh"
    assert "sparse" in found[0][1].arms and "dense" not in found[0][1].arms
    # By words alone everybody is in the same position: no head start.
    alone = await _found(pool, kb, "stones zeppelin", None)
    assert {n for n, h in alone if "sparse" in h.arms} == set()


@pytest.mark.asyncio
async def test_a_search_keeps_to_its_filter_and_names_the_section(pool):
    kb = uuid.uuid4()
    long = "\n\n".join(" ".join(["filler"] * 60) for _ in range(12))
    await _put(
        pool,
        kb,
        "knowledge/house.md",
        f"---\nperson: anna\n---\n# House\n\n{long}\n\n## Heating\n\n"
        f"{'and so on ' * 80}\n\nThe boiler hums at night.\n",
        _vector(1.0),
    )
    await _put(
        pool,
        kb,
        "knowledge/boat.md",
        "---\nperson: ben\nstatus: archived\n---\n# Boat\n\nA boiler for the boat.\n",
        _vector(1.0),
    )
    everything = await _found(pool, kb, "boiler", _vector(1.0))
    assert {name for name, _ in everything} == {"house", "boat"}
    anna = NoteFilter(properties=(PropertyFilter("person", "eq", "anna"),))
    ((name, hit),) = await _found(pool, kb, "boiler", _vector(1.0), note_filter=anna)
    assert name == "house"
    section, snippet = (await read_sections(pool, [hit.chunk], "boiler"))[hit.chunk]
    assert section.endswith("Heating")
    assert "The boiler hums at night" in snippet and len(snippet) < 500


@pytest.mark.asyncio
async def test_lines_with_their_neighbours(pool):
    kb = uuid.uuid4()
    await _put(
        pool,
        kb,
        "knowledge/list.md",
        "---\ntype: plan\n---\n# List\r\n- [ ] Milk\r\n- [ ] 100%_sure\r\n- [x] milk tea",
    )
    await _put(pool, kb, "knowledge/other.md", "Milk\n")
    hits, lines, notes = await search_lines(pool, [kb], "milk", NoteFilter(), limit=2)
    assert (lines, notes) == (3, 2)
    assert [(h.note_id, h.line_no, h.line) for h in hits] == [
        ("list", 2, "- [ ] Milk"),
        ("list", 4, "- [x] milk tea"),
    ]
    assert (hits[0].before, hits[0].after) == (["# List"], ["- [ ] 100%_sure"])
    assert (hits[1].before, hits[1].after) == (["- [ ] 100%_sure"], [])
    # Its place in the file: the header takes three lines.
    body_line = await pool.fetchval(
        "SELECT body_line FROM knowledge_index WHERE kb_id = $1 AND note_id = 'list'",
        kb,
    )
    assert body_line == 4

    async def found(pattern, regex=False, note_filter=NoteFilter()):
        hits, _, _ = await search_lines(pool, [kb], pattern, note_filter, regex=regex)
        return [(h.note_id, h.line_no) for h in hits]

    # Literal text has no wildcards; an expression works line by line.
    assert await found("0%_s") == [("list", 3)]
    assert await found("1_0") == []
    assert await found(r"^- \[ \]", regex=True) == [("list", 2), ("list", 3)]
    assert await found(r"milk$", regex=True) == [("list", 2), ("other", 1)]
    assert await found(r"milk.*sure", regex=True) == []
    assert await found("milk", note_filter=NoteFilter(types=("plan",))) == [
        ("list", 2),
        ("list", 4),
    ]


@pytest.mark.asyncio
async def test_a_bad_or_endless_expression_is_stopped(pool):
    kb = uuid.uuid4()
    await _put(pool, kb, "knowledge/a.md", "a" * 400 + "x" + "a" * 399 + "y")
    with pytest.raises(asyncpg.InvalidRegularExpressionError):
        await search_lines(pool, [kb], "(", NoteFilter(), regex=True)
    began = time.monotonic()
    with pytest.raises(asyncpg.QueryCanceledError):
        await search_lines(
            pool,
            [kb],
            r"^(a*)(a*)(a*)(a*)x\1\2\3\4y$",
            NoteFilter(),
            regex=True,
            timeout_ms=300,
        )
    assert time.monotonic() - began < 5
    # The connection goes back to the pool without the limit.
    assert await pool.fetchval("SHOW statement_timeout") == "0"
    for empty in ("", "  "):
        with pytest.raises(ValueError):
            await search_lines(pool, [kb], empty, NoteFilter())
    with pytest.raises(ValueError):
        await search_lines(pool, [kb], "x" * 257, NoteFilter())
