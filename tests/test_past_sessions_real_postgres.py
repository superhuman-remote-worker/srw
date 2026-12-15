"""Real-Postgres proof of past-session search (WP5, personal_memory.md §4.5).

* Scope: only the caller's own human sessions, in the same project (and for
  a session without a project, only sessions without one); never an officer
  thread (current post, an enabled marker, or a retired officer known only
  from ``incarnations``), a conference thread, a subagent thread or another
  user's session. The current session is included. A deleted session is
  gone. Only what was said is searched: no tool output, context entry,
  summary or rewound message.
* The search: the regular-expression dialect, literal text, lines matched
  per line with the lines around them, the count in all, refusals, and a
  statement timeout that ends the search.
* List and read: order, how a session starts, windows, cuts, and one answer
  for a session that is not the caller's.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone

import pytest

pytest.importorskip("testcontainers.postgres")

import pytest_asyncio  # noqa: E402

from orchestrator.database.postgres import PostgresDB  # noqa: E402
from orchestrator.database.repositories.past_sessions import (  # noqa: E402
    PastSessionScope,
)
from orchestrator.services import past_sessions as ps  # noqa: E402
from tests.test_personal_memory_real_postgres import pg_dsn, schema  # noqa: E402,F401

T0 = datetime(2026, 11, 3, 10, 0, tzinfo=timezone.utc)
HUMAN_META = {"config_override": {"officer": {"enabled": False, "conference": False}}}


def at(day: int, minute: int = 0) -> datetime:
    return T0 + timedelta(days=day, minutes=minute)


@pytest_asyncio.fixture
async def store(schema):  # noqa: F811
    db = PostgresDB(connection_string=schema, min_connections=1, max_connections=4)
    await db.connect()
    async with db.acquire() as conn:
        await conn.execute(
            "TRUNCATE thread_messages, threads, project_officers, project_members, "
            "projects, users CASCADE"
        )
    try:
        yield db
    finally:
        await db.close()


class World:
    def __init__(self, db: PostgresDB):
        self.db = db
        self.seqs: dict[str, int] = {}

    async def user(self, name: str) -> str:
        async with self.db.acquire() as conn:
            return str(
                await conn.fetchval(
                    "INSERT INTO users (display_name, email, is_approved) "
                    "VALUES ($1, $2, true) RETURNING id",
                    name,
                    f"{name}@example.test",
                )
            )

    async def project(self, name: str) -> str:
        async with self.db.acquire() as conn:
            return str(
                await conn.fetchval(
                    "INSERT INTO projects (name) VALUES ($1) RETURNING id", name
                )
            )

    async def thread(
        self,
        user: str,
        project: str | None,
        title: str,
        *,
        meta: dict | None = None,
        kind: str = "session",
        parent: str | None = None,
        lane: str = "pinned",
    ) -> str:
        async with self.db.acquire() as conn:
            return str(
                await conn.fetchval(
                    "INSERT INTO threads (user_id, project_id, title, metadata, kind, "
                    "parent_thread_id, execution_lane) "
                    "VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7) RETURNING id",
                    uuid.UUID(user),
                    uuid.UUID(project) if project else None,
                    title,
                    json.dumps(HUMAN_META if meta is None else meta),
                    kind,
                    uuid.UUID(parent) if parent else None,
                    lane,
                )
            )

    async def say(
        self,
        thread: str,
        role: str,
        content: str,
        when: datetime,
        *,
        rewound: bool = False,
    ) -> int:
        seq = self.seqs[thread] = self.seqs.get(thread, 0) + 1
        async with self.db.acquire() as conn:
            await conn.execute(
                "INSERT INTO thread_messages (thread_id, role, content, created_at, "
                "seq, rewound_at) VALUES ($1, $2, $3, $4, $5, $6)",
                uuid.UUID(thread),
                role,
                content,
                when,
                seq,
                when if rewound else None,
            )
        return seq


@pytest_asyncio.fixture
async def world(store):
    w = World(store)
    w.ann, w.bob = await w.user("ann"), await w.user("bob")
    w.p, w.q = await w.project("P"), await w.project("Q")

    w.trip = await w.thread(w.ann, w.p, "Lisbon trip")
    await w.say(
        w.trip,
        "human",
        "We plan a trip to Lisbon in May.\nMy mother wants to come along.",
        at(0),
    )
    await w.say(w.trip, "ai", "Lissabon im Mai ist schön.\nA cat café too?", at(0, 1))
    await w.say(w.trip, "tool", "Lisbon from a tool result", at(0, 2))
    await w.say(w.trip, "context", "Lisbon in a context entry", at(0, 3))
    await w.say(w.trip, "summary", "Summary: planning Lisbon with mother", at(0, 4))
    await w.say(w.trip, "human", "Lisbon, said and rewound", at(0, 5), rewound=True)
    await w.say(w.trip, "ai", "", at(0, 6))  # a tool-calling step without text

    w.family = await w.thread(w.ann, w.p, "Family")
    await w.say(
        w.family,
        "human",
        "Meine Mutter hat Geburtstag.\nfirst line\nTODO: buy flowers",
        at(7),
    )
    await w.say(
        w.family, "ai", "Wie alt wird deine MUTTER? The category is gifts.", at(7, 1)
    )

    w.other_project = await w.thread(w.ann, w.q, "Elsewhere")
    await w.say(w.other_project, "human", "Lisbon in project Q", at(1))
    w.no_project = await w.thread(w.ann, None, "Loose")
    await w.say(w.no_project, "human", "Lisbon without a project", at(2))

    w.officer = await w.thread(
        w.ann, w.p, "Officer", meta={"config_override": {"officer": {"enabled": True}}}
    )
    await w.say(w.officer, "human", "Lisbon to the enabled officer", at(3))
    w.post = await w.thread(w.ann, w.p, "Officer post")
    await w.say(w.post, "human", "Lisbon to the current post", at(3, 1))
    w.retired = await w.thread(w.ann, w.p, "Retired officer")
    await w.say(w.retired, "human", "Lisbon to a retired officer", at(3, 2))
    marked = await w.thread(w.ann, w.p, "Past", meta={"former_officer": True})
    await w.say(marked, "human", "Lisbon after the post is removed", at(3, 5))
    w.conference = await w.thread(
        w.ann,
        w.p,
        "Conference",
        meta={"config_override": {"officer": {"enabled": False, "conference": True}}},
    )
    await w.say(w.conference, "human", "Lisbon in a conference", at(3, 3))
    w.child = await w.thread(
        w.ann, w.p, "Subagent", kind="subagent", parent=w.trip, meta={}
    )
    await w.say(w.child, "human", "Lisbon to a subagent", at(3, 4))
    w.bobs = await w.thread(w.bob, w.p, "Bob's")
    await w.say(w.bobs, "human", "Lisbon of another user", at(4))

    async with store.acquire() as conn:
        await conn.execute(
            "INSERT INTO project_officers (project_id, thread_id, incarnations) "
            "VALUES ($1, $2, $3::jsonb)",
            uuid.UUID(w.p),
            uuid.UUID(w.post),
            json.dumps([{"thread_id": w.retired, "reason": "replaced"}]),
        )
    w.scope = PastSessionScope(user_id=w.ann, project_id=w.p)
    return w


async def _lines(store, scope, pattern, *, literal=False, **options):
    hits, *_ = await store.search_past_sessions(
        scope,
        ps.search_regex(pattern, literal),
        after=options.get("after"),
        before=options.get("before"),
        limit=options.get("limit", 30),
        timeout_ms=5000,
    )
    return [" ".join(hit["body"].split()) for hit in hits]


class TestScope:
    @pytest.mark.asyncio
    async def test_only_what_the_user_said_in_their_sessions_of_this_project(
        self, store, world
    ):
        text = await ps.search(
            store, world.scope, pattern="lisbon", current=world.family
        )
        assert "We plan a trip to Lisbon in May." in text
        for absent in (
            "tool result",
            "context entry",
            "Summary:",
            "rewound",
            "project Q",
            "without a project",
            "enabled officer",
            "current post",
            "retired officer",
            "after the post is removed",
            "conference",
            "subagent",
            "another user",
        ):
            assert absent not in text, absent

    @pytest.mark.asyncio
    async def test_the_current_session_is_included_and_named(self, store, world):
        text = await ps.search(
            store, world.scope, pattern="mutter", current=world.family
        )
        assert f"Session {world.family} (this session)" in text
        assert "Meine Mutter hat Geburtstag." in text

    @pytest.mark.asyncio
    async def test_a_session_without_a_project_sees_only_those(self, store, world):
        loose = PastSessionScope(user_id=world.ann, project_id=None)
        assert await _lines(store, loose, "lisbon") == ["Lisbon without a project"]

    @pytest.mark.asyncio
    async def test_another_user_sees_only_their_own(self, store, world):
        bob = PastSessionScope(user_id=world.bob, project_id=world.p)
        assert await _lines(store, bob, "lisbon") == ["Lisbon of another user"]

    @pytest.mark.asyncio
    async def test_a_deleted_session_is_gone(self, store, world):
        # A permanent delete removes the thread and its messages. (A pinned
        # thread needs the retirement saga first; this one is stateless.)
        gone = await world.thread(world.ann, world.p, "Gone", lane="stateless")
        await world.say(gone, "human", "Lisbon in a deleted session", at(5))
        assert "Lisbon in a deleted session" in await _lines(
            store, world.scope, "lisbon"
        )
        async with store.acquire() as conn:
            await conn.execute("DELETE FROM threads WHERE id = $1", uuid.UUID(gone))
        assert await _lines(store, world.scope, "lisbon") == [
            "We plan a trip to Lisbon in May."
        ]
        assert "No session" in await ps.read_session(store, world.scope, session=gone)

    @pytest.mark.asyncio
    async def test_list_and_read_keep_the_same_scope(self, store, world):
        listed = await ps.list_sessions(store, world.scope)
        assert listed.startswith("2 session(s), most recent first:")
        for title in (
            "Officer",
            "Conference",
            "Retired",
            "Elsewhere",
            "Bob",
            "Subagent",
        ):
            assert f'"{title}' not in listed
        for other in (
            world.officer,
            world.post,
            world.retired,
            world.conference,
            world.child,
            world.bobs,
            world.other_project,
            "not-a-uuid",
            str(uuid.uuid4()),
        ):
            text = await ps.read_session(store, world.scope, session=other)
            assert text.startswith(f"No session {other!r} among your past sessions"), (
                other
            )


class TestSearch:
    @pytest.mark.asyncio
    async def test_the_dialect_models_write(self, store, world):
        s = world.scope
        assert await _lines(store, s, r"\bcat\b") == ["A cat café too?"]
        assert len(await _lines(store, s, "cat")) == 2, "a part of a word: category"
        assert await _lines(store, s, "(?i)lissabon|LISBON") == [
            "Lissabon im Mai ist schön.",
            "We plan a trip to Lisbon in May.",
        ]
        assert await _lines(store, s, "SCHÖN") == ["Lissabon im Mai ist schön."]
        assert await _lines(store, s, "^todo") == ["TODO: buy flowers"]
        assert await _lines(store, s, "line$") == ["first line"]

    @pytest.mark.asyncio
    async def test_literal_text(self, store, world):
        await world.say(world.family, "human", "I code in C++ and a.b.", at(8))
        await world.say(world.family, "human", "Not axb.", at(8, 1))
        assert await _lines(store, world.scope, "C++", literal=True) == [
            "I code in C++ and a.b."
        ]
        assert len(await _lines(store, world.scope, "a.b", literal=True)) == 1
        assert len(await _lines(store, world.scope, "a.b")) == 2

    @pytest.mark.asyncio
    async def test_lines_around_a_hit_and_the_cut_of_a_long_line(self, store, world):
        long_line = "word " * 200 + "NEEDLE in the middle " + "word " * 200
        await world.say(world.family, "ai", f"Intro\n\n\n{long_line}\n\nOutro", at(9))
        text = await ps.search(store, world.scope, pattern="needle")
        block = text[text.index("- message") :]
        assert "    Intro\n  > …" in block and "…\n    Outro" in block, block
        hit = next(line for line in block.splitlines() if line.startswith("  > "))
        assert "NEEDLE" in hit and len(hit) <= ps.LINE_CHARS + 6

    @pytest.mark.asyncio
    async def test_several_matching_lines_of_one_message_are_one_block(
        self, store, world
    ):
        text = await ps.search(store, world.scope, pattern="geburtstag|todo")
        assert text.count("- message 1 (user, 2026-11-10 10:00):") == 1
        assert (
            "  > Meine Mutter hat Geburtstag.\n    first line\n  > TODO: buy flowers"
            in text
        )

    @pytest.mark.asyncio
    async def test_the_count_in_all_and_the_period(self, store, world):
        text = await ps.search(
            store, world.scope, pattern="mother|mutter", max_matches=1
        )
        assert text.startswith(
            "1 matching line(s); 3 message(s) in 2 session(s) match in all"
        ), text
        after = await ps.search(
            store, world.scope, pattern="mother|mutter", after="2026-11-05"
        )
        assert "Lisbon trip" not in after and "Family" in after
        before = await ps.search(
            store, world.scope, pattern="mother|mutter", before="2026-11-05"
        )
        assert "Lisbon trip" in before and "Family" not in before

    @pytest.mark.asyncio
    async def test_refusals_are_texts_for_the_model(self, store, world):
        s = world.scope
        assert "not a valid regular expression" in await ps.search(
            store, s, pattern="(unclosed"
        )
        assert "too complex" in await ps.search(
            store, s, pattern="((((a{1,100}){1,100}){1,100}){1,100})"
        )
        assert "Back-references" in await ps.search(store, s, pattern=r"(\w)\1")
        assert "longer than 256" in await ps.search(store, s, pattern="x" * 257)
        assert "Give a pattern" in await ps.search(store, s, pattern="  ")
        assert "must be a date" in await ps.search(
            store, s, pattern="x", after="last week"
        )
        assert "earlier than before" in await ps.search(
            store, s, pattern="x", after="2026-11-05", before="2026-11-04"
        )
        assert (await ps.search(store, s, pattern="zebra")).startswith(
            "No messages match"
        )

    @pytest.mark.asyncio
    async def test_the_statement_timeout_ends_the_search(
        self, store, world, monkeypatch
    ):
        async with store.acquire() as conn:
            await conn.execute(
                "INSERT INTO thread_messages (thread_id, role, content, created_at, seq) "
                "SELECT $1, 'human', repeat('lorem ipsum dolor ', 60), $2, 100 + n "
                "FROM generate_series(1, 20000) AS n",
                uuid.UUID(world.trip),
                at(0, 30),
            )
        monkeypatch.setattr(ps, "STATEMENT_TIMEOUT_MS", 1)
        text = await ps.search(store, world.scope, pattern="(lorem|ipsum)+x")
        assert text.startswith("The search took too long."), text
        # The timeout was local to the search's own transaction.
        async with store.acquire() as conn:
            assert await conn.fetchval("SHOW statement_timeout") == "0"


class TestListAndRead:
    @pytest.mark.asyncio
    async def test_list_most_recent_first_with_how_each_starts(self, store, world):
        text = await ps.list_sessions(store, world.scope, current=world.family)
        family, trip = text.index('"Family"'), text.index('"Lisbon trip"')
        assert family < trip
        assert f"Session {world.family} (this session)" in text
        assert (
            "Starts: Meine Mutter hat Geburtstag. first line TODO: buy flowers" in text
        )
        assert (
            "Summary of its earlier part: Summary: planning Lisbon with mother" in text
        )
        assert '"Lisbon trip", 2026-11-03 10:00 to 10:01 UTC, 2 message(s)' in text
        dated = await ps.list_sessions(store, world.scope, after="2026-11-05")
        assert dated.startswith("1 session(s) in this period") and "Lisbon" not in dated
        assert await ps.list_sessions(store, world.scope, before="2026-11-01") == (
            "No sessions in this period."
        )

    @pytest.mark.asyncio
    async def test_read_from_the_start_and_around_a_message(self, store, world):
        talk = await world.thread(world.ann, world.p, "Long talk")
        seqs = [
            await world.say(
                talk, "human" if n % 2 == 0 else "ai", f"Message {n}", at(5, n)
            )
            for n in range(40)
        ]
        start = await ps.read_session(store, world.scope, session=talk)
        assert "Messages 1 to 11 of 40:" in start
        assert "Message 10" in start and "Message 11" not in start
        assert "29 later message(s)" in start and "earlier" not in start
        around = await ps.read_session(
            store, world.scope, session=talk, message_seq=seqs[20]
        )
        assert "Messages 18 to 29 of 40:" in around
        assert "17 earlier message(s)" in around and "11 later message(s)" in around
        wide = await ps.read_session(
            store,
            world.scope,
            session=talk,
            message_seq=seqs[20],
            messages_before=25,
            messages_after=25,
        )
        assert "Messages 1 to 30 of 40:" in wide
        missing = await ps.read_session(
            store, world.scope, session=talk, message_seq=999
        )
        assert "has no message 999" in missing

    @pytest.mark.asyncio
    async def test_long_messages_are_cut_and_read_alone_at_more_length(
        self, store, world
    ):
        talk = await world.thread(world.ann, world.p, "Long messages")
        seqs = [await world.say(talk, "ai", "x" * 20_000, at(6, n)) for n in range(8)]
        cut = await ps.read_session(
            store, world.scope, session=talk, message_seq=seqs[0], messages_before=0
        )
        assert cut.count("[… cut; the message has 20000 characters") == 5
        assert "3 later message(s)" in cut, "the 15,000 characters are spent"
        alone = await ps.read_session(
            store,
            world.scope,
            session=talk,
            message_seq=seqs[0],
            messages_before=0,
            messages_after=0,
        )
        assert (
            "x" * ps.READ_MAX_CHARS in alone
            and "x" * (ps.READ_MAX_CHARS + 1) not in alone
        )
