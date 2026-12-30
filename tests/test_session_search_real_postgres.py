"""The session search against a real PostgreSQL schema, through its route.

* What is found: titles, what the user wrote (also while the agent worked) and
  what the agent wrote; never tool output, events, context, rewound messages,
  a subagent's conversation or a session that is being deleted. The hidden
  text around attached files is not found, their names are.
* Whose sessions: the caller's own; everyone else's only for an admin on "All
  data"; no project token.
* The order, the message a result opens, the passage, and a random corpus
  compared with a plain Python reading of the same rules.
"""

from __future__ import annotations

import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

import httpx
import pytest

pytest.importorskip("testcontainers.postgres")

import pytest_asyncio  # noqa: E402

from orchestrator.database.postgres import PostgresDB  # noqa: E402
from orchestrator.database.repositories import session_search as store_module  # noqa: E402
from orchestrator.routers import session_search as route  # noqa: E402
from orchestrator.security import auth  # noqa: E402
from orchestrator.services import session_search  # noqa: E402
from tests._mounted_router import mount_router  # noqa: E402
from tests.test_personal_memory_real_postgres import pg_dsn, schema  # noqa: E402,F401

ROOT = Path(__file__).resolve().parents[1]
T0 = datetime(2026, 11, 3, 10, 0, tzinfo=timezone.utc)


def at(minute: float) -> datetime:
    return T0 + timedelta(minutes=minute)


@pytest_asyncio.fixture
async def store(schema):  # noqa: F811
    db = PostgresDB(connection_string=schema, min_connections=1, max_connections=4)
    await db.connect()
    async with db.acquire() as conn:
        await conn.execute(
            "TRUNCATE thread_submissions, thread_messages, threads, "
            "security_events, projects, users CASCADE"
        )
    try:
        yield db
    finally:
        await db.close()


class World:
    """Rows as the product writes them, without the product's triggers."""

    def __init__(self, db: PostgresDB):
        self.db = db
        self.seq: dict[str, int] = {}

    async def _write(self, sql: str, *args):
        async with self.db.acquire() as conn:
            async with conn.transaction():
                await conn.execute("SET LOCAL session_replication_role = replica")
                return await conn.fetchval(sql, *args)

    async def user(self, name: str) -> str:
        return str(
            await self._write(
                "INSERT INTO users (display_name, email, is_approved) "
                "VALUES ($1, $2, true) RETURNING id",
                name,
                f"{name}@example.test",
            )
        )

    async def session(self, user, title, *, created: float = 0, **columns) -> str:
        columns = {
            "user_id": uuid.UUID(user) if user else None,
            "title": title,
            "created_at": at(created),
            "execution_lane": "pinned",
            **columns,
        }
        names = ", ".join(columns)
        marks = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
        return str(
            await self._write(
                f"INSERT INTO threads ({names}) VALUES ({marks}) RETURNING id",
                *columns.values(),
            )
        )

    async def say(self, thread, role, content, when: float, *, turn=None, **columns):
        self.seq[thread] = self.seq.get(thread, 0) + 1
        columns = {
            "thread_id": uuid.UUID(thread),
            "role": role,
            "content": content,
            "created_at": at(when),
            "seq": self.seq[thread],
            "turn_number": turn,
            **columns,
        }
        names = ", ".join(columns)
        marks = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
        return str(
            await self._write(
                f"INSERT INTO thread_messages ({names}) VALUES ({marks}) RETURNING id",
                *columns.values(),
            )
        )

    async def correction(self, thread, content, when: float, *, state: str) -> str:
        """What the user typed while turn 1 ran, and whether the agent read it."""
        parent = await self.say(thread, "human", "Start.", when - 0.5, turn=1)
        message = await self.say(thread, "correction", content, when, turn=1)
        await self._write(
            "INSERT INTO thread_submissions (id, thread_id, actor_id, request_id, "
            "action, content, change_cursor, conversation_revision, turn_id, "
            "input_id, state, message_id) VALUES ($1, $2, $3, $4, 'steer', $5, 1, 1, "
            "1, $6, $7, $1)",
            uuid.UUID(message),
            uuid.UUID(thread),
            uuid.uuid4(),
            uuid.uuid4(),
            content,
            uuid.UUID(parent),
            state,
        )
        return message


@pytest_asyncio.fixture
async def world(store):
    w = World(store)
    w.ann, w.bob = await w.user("ann"), await w.user("bob")
    return w


def person(user_id, *, admin=False, **more):
    return {"id": user_id, "is_admin": admin, "is_approved": True, **more}


async def post(db, user, body, headers=None):
    """One request through the route and the real caller gate."""
    app = mount_router(
        route.router,
        factories={
            "session_search_dependencies_factory": lambda: (
                route.SessionSearchRouteDependencies(
                    store=db,
                    search=session_search.SessionSearchDependencies(store=db),
                )
            )
        },
    )
    with patch.object(auth, "get_current_user", AsyncMock(return_value=user)):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://search.test"
        ) as client:
            return await client.post("/api/sessions/search", json=body, headers=headers)


async def found(db, user_id, query, **body):
    response = await post(db, person(user_id), {"query": query, **body})
    assert response.status_code == 200, response.text
    return response.json()["sessions"]


async def ids(db, user_id, query, **body):
    return [row["id"] for row in await found(db, user_id, query, **body)]


class TestWhatIsFound:
    @pytest.mark.asyncio
    async def test_titles_and_what_either_side_said(self, world):
        by_title = await world.session(world.ann, "Lisbon trip")
        by_user = await world.session(world.ann, "A")
        await world.say(by_user, "human", "We fly to Lisbon", 1)
        by_agent = await world.session(world.ann, "B")
        await world.say(by_agent, "ai", "Lissabon, or Lisbon in English", 2)
        old_role = await world.session(world.ann, "C")
        await world.say(old_role, "user", "lisbon", 3)
        await world.session(world.ann, None)

        assert set(await ids(world.db, world.ann, "lisbon")) == {
            by_title,
            by_user,
            by_agent,
            old_role,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("role", "columns"),
        [
            ("tool", {}),
            ("event", {}),
            ("context", {}),
            ("summary", {}),
            ("thought", {}),
            ("human", {"rewound_at": T0}),
            ("ai", {"rewound_at": T0}),
        ],
    )
    async def test_nothing_that_was_not_said(self, world, role, columns):
        session = await world.session(world.ann, "S")
        await world.say(session, role, "a kumquat", 1, **columns)
        assert await ids(world.db, world.ann, "kumquat") == []
        await world.say(session, "ai", "a kumquat", 2)
        assert await ids(world.db, world.ann, "kumquat") == [session]

    @pytest.mark.asyncio
    async def test_what_the_user_typed_while_the_agent_worked(self, world):
        read = await world.session(world.ann, "read")
        message = await world.correction(read, "use the kumquat", 1, state="included")
        unread = await world.session(world.ann, "unread")
        await world.correction(unread, "use the kumquat", 1, state="removed")

        (row,) = await found(world.db, world.ann, "kumquat")
        assert (row["id"], row["match"]["message_id"]) == (read, message)
        assert row["match"]["role"] == "correction"

    @pytest.mark.asyncio
    async def test_file_names_but_not_the_text_around_them(self, world):
        session = await world.session(world.ann, "S")
        await world.say(
            session,
            "human",
            "Look at this\n\n[Transcribed from a voice recording; the original audio "
            "is in uploads/: memo.webm]\n\n[Attached files in uploads/: kappa.pdf]",
            1,
        )
        for hidden in ("attached", "uploads", "transcribed", "recording"):
            assert await ids(world.db, world.ann, hidden) == []
        (row,) = await found(world.db, world.ann, "kappa.pdf")
        assert row["match"]["passage"] == "Look at this memo.webm] kappa.pdf"
        assert await ids(world.db, world.ann, "memo.webm") == [session]

    def test_the_hints_are_the_cockpits(self):
        written = (ROOT / "cockpit/src/app/core/services/upload-stage.ts").read_text()
        assert store_module.ATTACHMENT_HINT in written
        assert store_module.RECORDING_HINT in written

    @pytest.mark.asyncio
    async def test_no_subagent_and_no_session_being_deleted(self, world):
        parent = await world.session(world.ann, "kumquat")
        await world.session(
            world.ann,
            "kumquat child",
            kind="subagent",
            parent_thread_id=uuid.UUID(parent),
        )
        retiring = {
            "runtime_retirement_token": uuid.uuid4(),
            "runtime_retirement_started_at": T0,
            "runtime_retirement_context": "{}",
        }
        await world.session(
            world.ann, "kumquat going", runtime_retirement_permanent=True, **retiring
        )
        kept = await world.session(
            world.ann, "kumquat ending", runtime_retirement_permanent=False, **retiring
        )
        assert set(await ids(world.db, world.ann, "kumquat")) == {parent, kept}

    @pytest.mark.asyncio
    async def test_words_are_ordinary_text(self, world):
        session = await world.session(world.ann, "S")
        await world.say(
            session, "ai", r"100% of my_file in C:\temp, C++ and ÜBER KI. (a|b)", 1
        )
        for word in ("100%", "my_file", r"c:\temp", "c++", "über", "ki", "(a|b)"):
            assert await ids(world.db, world.ann, word) == [session], word
        for word in ("1%0", "my.file", "my%file", "myxfile", "a|c", "strasse"):
            assert await ids(world.db, world.ann, word) == [], word


class TestEveryWord:
    @pytest.mark.asyncio
    async def test_across_the_title_and_messages(self, world):
        session = await world.session(world.ann, "Invoice run")
        await world.say(session, "human", "the export fails", 1)
        await world.say(session, "ai", "in the customer table", 2)

        assert await ids(world.db, world.ann, "customer invoice EXPORT") == [session]
        assert await ids(world.db, world.ann, "customer invoice refund") == []

    @pytest.mark.asyncio
    async def test_a_phrase_is_one_word(self, world):
        session = await world.session(world.ann, "S")
        await world.say(session, "human", "export of the invoice", 1)
        assert await ids(world.db, world.ann, '"invoice export"') == []
        assert await ids(world.db, world.ann, '"the invoice"') == [session]

    @pytest.mark.asyncio
    async def test_the_answer_says_what_it_searched_for(self, world):
        answer = await post(
            world.db, person(world.ann), {"query": 'Tax "Open Invoice" tax'}
        )
        assert answer.json() == {
            "words": ["tax", "open invoice"],
            "sessions": [],
            "has_more": False,
        }


class TestOrder:
    @pytest.mark.asyncio
    async def test_title_then_one_message_then_spread_and_newest_first(self, world):
        spread = await world.session(world.ann, "spread")
        await world.say(spread, "human", "invoice", 90)
        await world.say(spread, "human", "export", 91)
        old_title = await world.session(world.ann, "Invoice export, old")
        await world.say(old_title, "human", "hello", 1)
        new_title = await world.session(world.ann, "Invoice export, new")
        await world.say(new_title, "human", "hello", 2)
        old_message = await world.session(world.ann, "old")
        await world.say(old_message, "human", "invoice export", 3)
        new_message = await world.session(world.ann, "new")
        await world.say(new_message, "human", "invoice export", 4)

        assert await ids(world.db, world.ann, "invoice export") == [
            new_title,
            old_title,
            new_message,
            old_message,
            spread,
        ]

    @pytest.mark.asyncio
    async def test_the_message_with_most_words_then_the_newest(self, world):
        session = await world.session(world.ann, "S")
        await world.say(session, "human", "invoice export", 1, turn=1)
        both = await world.say(session, "ai", "export the invoice", 2, turn=1)
        await world.say(session, "human", "invoice", 3, turn=2)

        (row,) = await found(world.db, world.ann, "invoice export")
        assert row["match"] == {
            "message_id": both,
            "turn_number": 1,
            "role": "ai",
            "passage": "export the invoice",
        }
        assert datetime.fromisoformat(row["shown_at"]) == at(2)

    @pytest.mark.asyncio
    async def test_a_match_in_the_title_alone_has_no_message(self, world):
        talked = await world.session(
            world.ann, "Kumquat", created=1, last_activity=at(99)
        )
        await world.say(talked, "human", "hello", 5)
        await world.say(talked, "tool", "later output", 50)
        silent = await world.session(
            world.ann, "kumquats", created=3, last_activity=at(99)
        )

        rows = await found(world.db, world.ann, "kumquat")
        assert [(r["id"], r["match"]) for r in rows] == [(talked, None), (silent, None)]
        assert [datetime.fromisoformat(r["shown_at"]) for r in rows] == [at(5), at(3)]

    @pytest.mark.asyncio
    async def test_the_limit_and_whether_there_is_more(self, world):
        for n in range(3):
            await world.session(world.ann, f"kumquat {n}", created=n)
        for limit, expected, more in ((2, 2, True), (3, 3, False)):
            answer = await post(
                world.db, person(world.ann), {"query": "kumquat", "limit": limit}
            )
            assert (len(answer.json()["sessions"]), answer.json()["has_more"]) == (
                expected,
                more,
            )


class TestWhose:
    @pytest_asyncio.fixture
    async def three(self, world):
        world.a = await world.session(world.ann, "kumquat of ann")
        world.b = await world.session(world.bob, "kumquat of bob")
        world.orphan = await world.session(None, "kumquat of nobody")
        return world

    @pytest.mark.asyncio
    async def test_a_member_finds_their_own(self, three):
        assert await ids(three.db, three.ann, "kumquat") == [three.a]
        refused = await post(
            three.db, person(three.ann), {"query": "kumquat", "scope": "others"}
        )
        assert refused.status_code == 403
        assert refused.json()["detail"] == session_search.OTHERS_REFUSED

    @pytest.mark.asyncio
    async def test_an_admin_on_all_data_finds_everyone_elses(self, three):
        admin = person(three.ann, admin=True)
        own = await post(three.db, admin, {"query": "kumquat"})
        assert [r["id"] for r in own.json()["sessions"]] == [three.a]
        others = await post(three.db, admin, {"query": "kumquat", "scope": "others"})
        assert {(r["id"], r["user_id"]) for r in others.json()["sessions"]} == {
            (three.b, three.bob),
            (three.orphan, None),
        }

    @pytest.mark.asyncio
    async def test_an_admin_on_only_my_data_is_refused(self, three):
        refused = await post(
            three.db,
            person(three.ann, admin=True),
            {"query": "kumquat", "scope": "others"},
            headers={auth.VIEW_AS_HEADER: "user"},
        )
        assert refused.status_code == 403

    @pytest.mark.asyncio
    async def test_a_project_token_is_refused(self, three):
        token = person(three.ann, admin=True, scopes=[f"project:{uuid.uuid4()}"])
        for scope in ("mine", "others"):
            refused = await post(three.db, token, {"query": "kumquat", "scope": scope})
            assert refused.status_code == 403, scope


class TestTheRequest:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "body",
        [
            {},
            {"query": ""},
            {"query": "  "},
            {"query": "x" * 201},
            {"query": "x", "limit": 0},
            {"query": "x", "limit": 101},
            {"query": "x", "scope": "all"},
            {"query": "x", "user_id": "someone"},
        ],
    )
    async def test_is_refused_when_it_makes_no_sense(self, world, body):
        assert (await post(world.db, person(world.ann), body)).status_code == 422

    @pytest.mark.asyncio
    async def test_is_never_kept_by_a_cache(self, world):
        answer = await post(world.db, person(world.ann), {"query": "a\u0000b"})
        assert answer.status_code == 200
        assert answer.headers["cache-control"] == "private, no-store"

    @pytest.mark.asyncio
    async def test_ends_after_its_time_and_says_so(self, world, monkeypatch, caplog):
        session = await world.session(world.ann, "S")
        await world._write(
            "INSERT INTO thread_messages (thread_id, role, content, seq) "
            "SELECT $1, 'ai', repeat(md5(g::text), 400), g + 10 "
            "FROM generate_series(1, 3000) g",
            uuid.UUID(session),
        )
        monkeypatch.setattr(session_search, "STATEMENT_TIMEOUT_MS", 5)
        slow = await post(world.db, person(world.ann), {"query": "verysecretword"})
        assert slow.status_code == 503
        assert slow.json()["detail"]["code"] == "session_search_too_slow"
        assert "verysecretword" not in caplog.text

    @pytest.mark.asyncio
    async def test_runs_without_jit_and_leaves_the_connection_as_it_was(self, world):
        seen = {}

        class Spy:
            def __init__(self, conn):
                self.conn = conn

            def transaction(self, **options):
                seen["readonly"] = options.get("readonly")
                return self.conn.transaction(**options)

            async def execute(self, sql):
                return await self.conn.execute(sql)

            async def fetch(self, sql, *args):
                for name in ("jit", "statement_timeout"):
                    seen[name] = await self.conn.fetchval(f"SHOW {name}")
                return await self.conn.fetch(sql, *args)

        async with world.db.acquire() as conn:
            before = await conn.fetchval("SHOW statement_timeout")

            class Lent:
                async def __aenter__(self):
                    return Spy(conn)

                async def __aexit__(self, *_):
                    return False

            repository = store_module.SessionSearchRepository(Lent)
            await repository.search_sessions(
                world.ann, ["x"], others=False, limit=5, timeout_ms=4000
            )
            assert seen == {"readonly": True, "jit": "off", "statement_timeout": "4s"}
            assert await conn.fetchval("SHOW statement_timeout") == before


def expected(sessions, words, limit):
    """The rules of features/session_search.md §4, read in plain Python."""
    words = sorted({w.lower() for w in words})
    rows = []
    for s in sessions:
        title = (s["title"] or "").lower()
        hits = []
        for m in s["messages"]:
            held = [w for w in words if w in m["content"].lower()]
            if held:
                hits.append((len(held), m["seq"], m, held))
        covered = {w for w in words if w in title}.union(*(h[3] for h in hits))
        if covered != set(words):
            continue
        best = max(hits, key=lambda h: h[:2]) if hits else None
        in_title = all(w in title for w in words)
        tier = 0 if in_title else 1 if best[0] == len(words) else 2
        newest = s["messages"][-1]["when"] if s["messages"] else s["created"]
        shown = best[2]["when"] if best else newest
        rows.append((tier, -shown.timestamp(), s["id"], best and best[2]["id"]))
    return [(row[2], row[3]) for row in sorted(rows)][:limit]


@pytest.mark.asyncio
async def test_a_random_corpus_agrees_with_a_plain_reading_of_the_rules(world):
    rng = random.Random(7)
    words = ["alpha", "Beta", "gamma", "delta", "x_y", "50%", "über", "alphabet"]
    sessions, minute = [], 0
    for n in range(40):
        title = " ".join(rng.sample(words, rng.randint(0, 2))) or None
        session = {
            "id": await world.session(world.ann, title, created=n / 100),
            "title": title,
            "created": at(n / 100),
            "messages": [],
        }
        for _ in range(rng.randint(0, 6)):
            minute += 1
            role = rng.choice(["human", "ai", "ai", "tool", "event"])
            content = " ".join(rng.choices(words + ["filler"] * 12, k=5))
            rewound = rng.random() < 0.15
            message = await world.say(
                session["id"], role, content, minute, rewound_at=T0 if rewound else None
            )
            if role in ("human", "ai") and not rewound:
                session["messages"].append(
                    {
                        "id": message,
                        "seq": world.seq[session["id"]],
                        "content": content,
                        "when": at(minute),
                    }
                )
        sessions.append(session)

    hits = 0
    for _ in range(80):
        query = rng.choices(words + ["ALPH", "bet", "nothing"], k=rng.randint(1, 3))
        rows = await found(world.db, world.ann, " ".join(query), limit=15)
        got = [(r["id"], r["match"] and r["match"]["message_id"]) for r in rows]
        assert got == expected(sessions, query, 15), query
        hits += bool(got)
    assert hits > 40  # the corpus says something about the rules


class TestPassage:
    @pytest.mark.asyncio
    async def test_starts_shortly_before_the_first_word(self, world):
        session = await world.session(world.ann, "S")
        await world.say(
            session, "ai", "word " * 200 + "the kumquat is ripe " + "end " * 200, 1
        )
        (row,) = await found(world.db, world.ann, "kumquat")
        passage = row["match"]["passage"]
        assert passage.startswith("…word") and passage.endswith("end…")
        assert passage.index("kumquat") <= store_module.PASSAGE_LEAD + 2
        assert len(passage) <= store_module.PASSAGE_CHARS + 2

    @pytest.mark.parametrize(
        ("raw", "words", "text"),
        [
            ("Send the **invoice** *now*", ["invoice"], "Send the invoice now"),
            (
                "## Plan\n\n- first `x = 1`\n- second",
                ["first"],
                "Plan first x = 1 second",
            ),
            ("see [the docs](https://a.test/b(c)) here", ["docs"], "see the docs here"),
            ("![a chart](chart.png) shows it", ["chart"], "a chart shows it"),
            ("| Name | Sum |\n|---|---|\n| Tax | 5 |", ["tax"], "Name Sum Tax 5"),
            ("> quoted\n> text", ["text"], "quoted text"),
            ("```python\nprint(1)\n```", ["print"], "print(1)"),
            ("a * b * c and snake_case", ["snake"], "a * b * c and snake_case"),
            # A word that is itself a mark, or sits inside one, stays.
            ("call(**kwargs)", ["**kwargs"], "call(**kwargs)"),
            (
                "[docs](https://kumquat.test)",
                ["kumquat"],
                "[docs](https://kumquat.test)",
            ),
            ("<b>bold</b> & <script>", ["bold"], "<b>bold</b> & <script>"),
        ],
    )
    def test_is_plain_text(self, raw, words, text):
        assert (
            session_search.readable_passage(raw, words, before=False, after=False)
            == text
        )

    def test_shows_no_half_words_where_it_was_cut(self):
        passage = session_search.readable_passage(
            "alf a word about kumquats and mo", ["kumquat"], before=True, after=True
        )
        assert passage == "…a word about kumquats and…"
        # The searched word at the very edge is kept, cut or not.
        assert (
            session_search.readable_passage(
                "kumquat", ["kumquat"], before=True, after=True
            )
            == "…kumquat…"
        )
