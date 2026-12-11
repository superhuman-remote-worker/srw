"""Real-Postgres proof for the link walk behind ``kb_related`` (multi-hop).

The walk sends one statement per hop over ``knowledge_links`` plus one check
for the notes found last, and ranks in Python. Which rows the statements
return — both directions, active notes with a file only, hubs collapsed to one
row — is exactly what a mock cannot validate, so every test here runs the
statements on a real server with the vector migrations applied.
"""

from __future__ import annotations

import re
import uuid
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from shared.runtime.services.knowledge_related import (  # noqa: E402
    RelatedHub,
    RelatedNotes,
    walk_related,
)
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402

PG_IMAGE = "pgvector/pgvector:pg15"
VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "vector"
)


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(PG_IMAGE)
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
async def vector_pool(pg_dsn):
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    try:
        await run_migrations(pool, VECTOR_MIGRATIONS)
        yield pool
    finally:
        await pool.close()


async def _seed(store, kb, links, *, status=None, titles=None, missing=()):
    """One note per id named in ``links`` (as a source or a target), written
    the way the reindexer writes it: upsert_kb_note, then replace_note_links.
    ``status`` / ``titles`` override per id; ids in ``missing`` get no note."""
    ids = sorted(set(links) | {t for targets in links.values() for t in targets})
    for nid in ids:
        if nid in missing:
            continue
        row = await store.upsert_kb_note(
            kb,
            nid,
            f"knowledge/{nid}.md",
            (titles or {}).get(nid, nid),
            "learning",
            "body",
            None,
            None,
            status=(status or {}).get(nid, "active"),
        )
        await store.replace_note_links(row, kb, nid, list(links.get(nid, [])))


def _store(pool):
    return KnowledgeStore(db=pool, embedding_service=None)


def _ids(result):
    return [n.id for n in result.notes]


class _Counting:
    """Counts the statements a walk sends."""

    def __init__(self, pool):
        self.pool, self.statements = pool, 0

    async def fetch(self, *args):
        self.statements += 1
        return await self.pool.fetch(*args)


CHAIN = {"a": ["b"], "b": ["c"], "c": ["d"], "d": ["e"]}
HUB = {"s": ["hub"], "hub": [f"h{i:02d}" for i in range(1, 52)]}  # hub: 52 links

ORDER = {
    "s": ["w1", "w2", "big"],
    "w1": ["x", "p1"],  # w1: 3 links
    "w2": ["x", "p2"],  # w2: 3 links
    "big": ["y"] + [f"f{i:02d}" for i in range(1, 39)],  # big: 40 links
    "x": ["z"],
}
MIDDLE = {
    "s": ["m"],
    "m": ["hub"],
    "hub": ["far"] + [f"h{i:02d}" for i in range(1, 52)],  # hub: 53 links
}


@pytest.mark.asyncio
async def test_a_chain_gives_distances_one_two_three(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, CHAIN)

    r = await store.walk_related_notes(kb, "a", max_hops=3)

    assert _ids(r) == ["b", "c", "d"]
    assert [n.distance for n in r.notes] == [1, 2, 3]
    assert r.notes[0].direction == "outgoing"
    assert r.notes[1].direction is None
    assert r.notes[1].via == ("b",)
    assert r.notes[2].via == ("c",)
    assert r.hubs == ()
    assert r.not_shown == 0
    assert r.stopped_early is False
    assert _ids(await store.walk_related_notes(kb, "a", max_hops=1)) == ["b"]
    assert _ids(await store.walk_related_notes(kb, "a", max_hops=2)) == ["b", "c"]


@pytest.mark.asyncio
async def test_a_direct_link_has_a_direction(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, {"x": ["a"], "a": ["y", "z"], "y": ["a"]})

    r = await store.walk_related_notes(kb, "a", max_hops=1)

    assert [(n.id, n.direction) for n in r.notes] == [
        ("x", "incoming"),
        ("y", "both"),
        ("z", "outgoing"),
    ]


@pytest.mark.asyncio
async def test_a_loop_a_self_link_and_a_dead_link(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(
        store,
        kb,
        {"a": ["b", "a", "ghost"], "b": ["c"], "c": ["a"]},
        missing=("ghost",),
    )

    r = await store.walk_related_notes(kb, "a", max_hops=3)

    assert _ids(r) == ["b", "c"]
    assert [n.distance for n in r.notes] == [1, 1]
    assert r.notes[1].direction == "incoming"


@pytest.mark.asyncio
async def test_retired_notes_are_not_listed_and_not_walked_through(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(
        store,
        kb,
        {"a": ["s", "r", "b"], "s": ["t"], "old": ["b2"]},
        status={"s": "superseded", "r": "resolved", "old": "archived"},
    )

    assert _ids(await store.walk_related_notes(kb, "a", max_hops=3)) == ["b"]
    # A retired start is walked.
    assert _ids(await store.walk_related_notes(kb, "old", max_hops=1)) == ["b2"]


@pytest.mark.asyncio
async def test_a_row_without_a_file_is_not_a_neighbour(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, {"a": ["g", "b"], "g": ["far"]})
    await vector_pool.execute(
        "UPDATE knowledge_index SET path = NULL WHERE kb_id = $1 AND note_id = 'g'",
        kb,
    )

    r = await store.walk_related_notes(kb, "a", max_hops=3)

    assert _ids(r) == ["b"]


@pytest.mark.asyncio
async def test_connecting_notes_are_weighted_by_their_link_count(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, ORDER)

    r = await store.walk_related_notes(kb, "s", max_hops=2)

    assert _ids(r)[:3] == ["big", "w1", "w2"]
    assert _ids(r)[3:6] == ["x", "p1", "p2"]
    assert _ids(r)[6:] == [f"f{i:02d}" for i in range(1, 15)]
    assert "y" not in _ids(r)
    assert r.notes[3].via == ("w1", "w2")
    assert r.notes[3].via_more == 0
    assert r.not_shown == 25
    assert r.stopped_early is False


@pytest.mark.asyncio
async def test_a_note_further_away_never_ranks_above_a_closer_one(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, ORDER)

    r = await store.walk_related_notes(kb, "s", max_hops=3, limit=50)

    assert len(r.notes) == 46
    distances = [n.distance for n in r.notes]
    assert distances == sorted(distances)
    assert r.notes[-1].id == "z"
    assert r.notes[-1].distance == 3
    assert r.notes[-1].via == ("x",)


@pytest.mark.asyncio
async def test_a_hub_at_the_last_distance_is_named_not_ranked(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, MIDDLE)

    r = await store.walk_related_notes(kb, "s", max_hops=2)

    assert _ids(r) == ["m"]
    assert r.hubs == (RelatedHub("hub", 53),)


@pytest.mark.asyncio
async def test_a_hub_in_the_middle_is_not_walked_through(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, MIDDLE)

    r = await store.walk_related_notes(kb, "s", max_hops=3)

    assert _ids(r) == ["m"]
    assert r.hubs == (RelatedHub("hub", 53),)
    assert "far" not in _ids(r)


@pytest.mark.asyncio
async def test_a_hub_as_a_direct_link_is_listed(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, HUB)

    one = await store.walk_related_notes(kb, "s", max_hops=1)
    two = await store.walk_related_notes(kb, "s", max_hops=2)

    assert _ids(one) == ["hub"]
    assert one.hubs == ()
    assert _ids(two) == ["hub"]
    assert two.hubs == (RelatedHub("hub", 52),)


@pytest.mark.asyncio
async def test_a_hub_as_the_start_is_walked_and_stops_early(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, HUB)
    first_twenty = [f"h{i:02d}" for i in range(1, 21)]

    c = _Counting(vector_pool)
    r = await walk_related(c, kb, "hub", max_hops=3)

    assert _ids(r) == first_twenty
    assert r.not_shown == 32
    assert r.stopped_early is True
    assert c.statements == 1

    one = await store.walk_related_notes(kb, "hub", max_hops=1)
    assert _ids(one) == first_twenty
    assert one.not_shown == 32
    assert one.stopped_early is False


@pytest.mark.asyncio
async def test_the_walk_goes_on_when_the_check_frees_a_slot(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(
        store,
        kb,
        {
            "s": ["a", "b"],
            "a": ["hub2", "c"],
            "hub2": [f"k{i:02d}" for i in range(1, 52)],
            "c": ["e"],
        },
    )

    c = _Counting(vector_pool)
    r = await walk_related(c, kb, "s", max_hops=3, limit=4)

    assert _ids(r) == ["a", "b", "c", "e"]
    assert r.hubs == (RelatedHub("hub2", 52),)
    assert r.stopped_early is False
    assert r.not_shown == 0
    assert c.statements == 5


@pytest.mark.asyncio
async def test_ties_follow_title_then_id_and_repeat(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(
        store,
        kb,
        {"s": ["w"], "w": ["n1", "n2", "n3"]},
        titles={"n1": "Same", "n2": "same", "n3": "Alpha"},
    )

    first = await store.walk_related_notes(kb, "s", max_hops=2)
    second = await store.walk_related_notes(kb, "s", max_hops=2)

    assert _ids(first) == ["w", "n3", "n1", "n2"]
    assert first == second


@pytest.mark.asyncio
async def test_another_knowledge_base_does_not_leak(vector_pool):
    store = _store(vector_pool)
    kb1, kb2 = uuid.uuid4(), uuid.uuid4()
    await _seed(store, kb1, {"a": ["b"]})
    await _seed(store, kb2, {"a": ["c"], "b": ["d"]})

    assert _ids(await store.walk_related_notes(kb1, "a", max_hops=3)) == ["b"]
    assert _ids(await store.walk_related_notes(kb2, "a", max_hops=1)) == ["c"]


@pytest.mark.asyncio
async def test_max_hops_is_clamped(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, CHAIN)

    for given, used in ((0, 1), (-5, 1), (9, 3)):
        assert await store.walk_related_notes(
            kb, "a", max_hops=given
        ) == await store.walk_related_notes(kb, "a", max_hops=used)


@pytest.mark.asyncio
async def test_an_unknown_start_gives_an_empty_result(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()

    r = await store.walk_related_notes(kb, "nope", max_hops=3)

    assert r == RelatedNotes(notes=(), hubs=(), not_shown=0, stopped_early=False)


@pytest.mark.asyncio
async def test_a_plain_walk_sends_four_statements(vector_pool):
    store = _store(vector_pool)
    kb = uuid.uuid4()
    await _seed(store, kb, CHAIN)

    c = _Counting(vector_pool)
    await walk_related(c, kb, "a", max_hops=3)

    # Three hops and the check.
    assert c.statements == 4


@pytest.mark.asyncio
async def test_the_link_table_lists_each_notes_targets_for_kb_lint(vector_pool):
    # kb_lint's normal mode lints the index, which keeps a note's body but not
    # its front matter; a `related:` target exists only in this table. Dead
    # targets stay listed, and another knowledge base's links never mix in.
    store = _store(vector_pool)
    kb, other = uuid.uuid4(), uuid.uuid4()
    await _seed(store, kb, {"a": ["c", "b", "ghost"], "b": ["a"]}, missing=("ghost",))
    await _seed(store, other, {"a": ["elsewhere"]})

    links = await store.list_link_targets(kb)

    assert links == {"a": ["b", "c", "ghost"], "b": ["a"]}
