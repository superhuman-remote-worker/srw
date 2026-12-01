"""Real-Postgres proof of the memory review's queue and transcript (WP6,
personal_memory.md §4.6, §4.11).

* A request is a ``completion_effects`` row of kind ``memory_review``; a
  second request while one is pending returns it; an automatic request with
  the same id is not queued twice.
* The session-memory drain loop runs review rows through the queue adapter:
  done with the counts in ``detail``, dead after a failure (one attempt), and
  the ``session_turn`` rows beside them are never touched.
* The transcript is the user's and the assistant's words after the watermark,
  without tool output, context entries, empty steps or rewound messages; the
  watermark only moves forward.
* The automatic scan finds a granted session whose newest human message is
  after the watermark and whose last message is old enough.
"""

from __future__ import annotations

import json
import uuid

import pytest

pytest.importorskip("testcontainers.postgres")

import pytest_asyncio  # noqa: E402

from orchestrator.database.postgres import PostgresDB  # noqa: E402
from orchestrator.database.repositories.memory_review import (  # noqa: E402
    EFFECT_GROUP,
    EFFECT_NAME,
)
from orchestrator.services import memory_review as mr  # noqa: E402
from orchestrator.services.session_memory_effects import (  # noqa: E402
    SessionMemoryEffectDrain,
)
from tests.test_past_sessions_real_postgres import World, at  # noqa: E402
from tests.test_personal_memory_real_postgres import pg_dsn, schema  # noqa: E402,F401


@pytest_asyncio.fixture
async def store(schema):  # noqa: F811
    db = PostgresDB(connection_string=schema, min_connections=1, max_connections=4)
    await db.connect()
    async with db.acquire() as conn:
        await conn.execute(
            "TRUNCATE completion_effects, thread_session_runtime_state, "
            "thread_messages, threads, project_officers, project_members, "
            "projects, users CASCADE"
        )
    try:
        yield db
    finally:
        await db.close()


@pytest_asyncio.fixture
async def session(store):
    w = World(store)
    w.ann = await w.user("ann")
    w.p = await w.project("P")
    w.thread = await w.thread(w.ann, w.p, "Talk")
    return w


def _drain(store, executor):
    return SessionMemoryEffectDrain(
        mr._ReviewQueue(store),
        executor,
        lease_seconds=60.0,
        heartbeat_seconds=5.0,
        identity=(EFFECT_NAME, EFFECT_GROUP),
    )


async def _request(store, thread, request_id=None):
    return await store.request_memory_review(
        request_id=request_id or str(uuid.uuid4()),
        thread_id=thread,
        detail={"requested_by": "user"},
        max_attempts=1,
    )


class TestRequests:
    @pytest.mark.asyncio
    async def test_a_pending_request_is_returned_not_doubled(self, store, session):
        first = await _request(store, session.thread)
        second = await _request(store, session.thread)
        assert first["created"] and not second["created"]
        assert first["producer_id"] == second["producer_id"]
        async with store.acquire() as conn:
            count = await conn.fetchval(
                "SELECT count(*) FROM completion_effects WHERE producer_kind = 'memory_review'"
            )
        assert count == 1

    @pytest.mark.asyncio
    async def test_an_automatic_id_is_queued_once(self, store, session):
        auto = mr.automatic_request_id(session.thread, 7)
        first = await _request(store, session.thread, auto)
        async with store.acquire() as conn:
            await conn.execute(
                "UPDATE completion_effects SET state = 'done' WHERE producer_id = $1",
                uuid.UUID(auto),
            )
        again = await _request(store, session.thread, auto)
        assert first["created"] and not again["created"]
        assert again["state"] == "done"


class TestTheDrain:
    @pytest.mark.asyncio
    async def test_done_with_counts_and_session_rows_untouched(self, store, session):
        async with store.acquire() as conn:
            await conn.execute(
                "INSERT INTO completion_effects (producer_kind, producer_id, scope_id, "
                "effect_name, effect_group) VALUES ('session_turn', $1, $2, "
                "'final_memory_extraction', 'memory_extraction')",
                uuid.uuid4(),
                uuid.UUID(session.thread),
            )
        request = await _request(store, session.thread)
        seen = []

        async def executor(effect):
            seen.append((effect.scope_id, effect.effect_name))
            return {"result": "reviewed", "added": 2, "removed": 1, "reviewed_until": 9}

        result = await _drain(store, executor).drain_once()
        assert (result.claimed, result.done) == (1, 1)
        assert seen == [(session.thread, "memory_review")]
        row = await store.get_memory_review(str(request["producer_id"]))
        assert mr.view(row) == {
            "request_id": str(request["producer_id"]),
            "session_id": session.thread,
            "state": "done",
            "requested_by": "user",
            "result": "reviewed",
            "added": 2,
            "removed": 1,
        }
        async with store.acquire() as conn:
            turn = await conn.fetchrow(
                "SELECT state, attempts FROM completion_effects "
                "WHERE producer_kind = 'session_turn'"
            )
        assert (turn["state"], turn["attempts"]) == ("pending", 0)

    @pytest.mark.asyncio
    async def test_a_failure_is_dead_after_its_one_attempt(self, store, session):
        request = await _request(store, session.thread)

        async def executor(effect):
            raise RuntimeError("provider down")

        result = await _drain(store, executor).drain_once()
        assert result.dead == 1
        row = await store.get_memory_review(str(request["producer_id"]))
        assert row["state"] == "dead" and row["attempts"] == 1
        detail = (
            row["detail"]
            if isinstance(row["detail"], dict)
            else json.loads(row["detail"])
        )
        assert detail == {"requested_by": "user"}, "no output, no line text"
        again = await _request(store, session.thread)
        assert again["created"], "the user can ask again"


class TestTranscriptAndWatermark:
    @pytest.mark.asyncio
    async def test_only_what_was_said_after_the_watermark(self, store, session):
        t = session.thread
        await session.say(t, "human", "First thing.", at(0))
        await session.say(t, "ai", "Got it.", at(0, 1))
        await session.say(t, "tool", "a tool result", at(0, 2))
        await session.say(t, "context", "a context entry", at(0, 3))
        await session.say(t, "ai", "", at(0, 4))
        await session.say(t, "human", "Rewound words.", at(0, 5), rewound=True)
        seq = await session.say(t, "human", "Second thing.", at(0, 6))

        earlier, new = await store.memory_review_messages(t, after_seq=None, context=4)
        assert earlier == [] and [m["content"] for m in new] == [
            "First thing.",
            "Got it.",
            "Second thing.",
        ]
        assert await store.advance_memory_reviewed_seq(t, 2) == 2
        assert await store.advance_memory_reviewed_seq(t, 1) == 2, "never back"
        earlier, new = await store.memory_review_messages(
            t, after_seq=await store.memory_reviewed_seq(t), context=1
        )
        assert [m["content"] for m in earlier] == ["Got it."]
        assert [m["seq"] for m in new] == [seq]

    @pytest.mark.asyncio
    async def test_the_scan_finds_a_quiet_granted_session(self, store, session):
        t = session.thread
        seq = await session.say(t, "human", "Something to keep.", at(0))
        async with store.acquire() as conn:
            await conn.execute(
                "INSERT INTO thread_session_runtime_state (thread_id, "
                "personal_memory_granted, past_sessions_granted) VALUES ($1, true, true)",
                uuid.UUID(t),
            )
        found = await store.memory_review_candidates(quiet_seconds=900, limit=10)
        assert [(str(r["thread_id"]), r["seq"]) for r in found] == [(t, seq)]
        assert (
            await store.memory_review_candidates(quiet_seconds=10**10, limit=10) == []
        )
        await store.advance_memory_reviewed_seq(t, seq)
        assert await store.memory_review_candidates(quiet_seconds=900, limit=10) == []
