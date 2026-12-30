"""The session list, run against a real PostgreSQL schema.

``PostgresDB.list_threads`` answers one page of the caller's sessions, the one
with the newest message first; for an admin's "All data" view
(``include_other_users=True``) a page has as many of everyone else's beside
them. The unit suite checks the statement's text; these cases run it against
``schema_current.sql`` in a throwaway PostgreSQL 15 container, so the order,
the pages, the parenthesised ``UNION ALL`` with its two caps, the shared bind
and the filters are checked by the server that parses them.
"""

from __future__ import annotations

import base64
import json
import secrets
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB, SessionListCursorError
from orchestrator.services import thread_admission

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def pg_dsn():
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"local PostgreSQL container unavailable: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
    finally:
        container.stop()


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=4)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute("TRUNCATE threads, users CASCADE")
    try:
        yield store
    finally:
        await store.close()


async def _user(db: PostgresDB) -> UUID:
    user_id = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (id, display_name, email) VALUES ($1, 'u', $2)",
            user_id,
            f"{user_id}@example.test",
        )
    return user_id


async def _session(
    db: PostgresDB,
    owner: UUID | None,
    minutes: int,
    *,
    status: str = "active",
) -> str:
    thread_id = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO threads (id, user_id, status, config_name, created_at) "
            "VALUES ($1, $2, $3, 'session_base', $4)",
            thread_id,
            owner,
            status,
            T0 + timedelta(minutes=minutes),
        )
    return str(thread_id)


async def _message(
    db: PostgresDB,
    thread_id: str,
    minutes: float,
    role: str = "human",
    content: str | None = "hello",
    *,
    rewound: bool = False,
) -> None:
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO thread_messages "
            "(thread_id, role, content, created_at, rewound_at) "
            "VALUES ($1::uuid, $2, $3, $4, $5)",
            thread_id,
            role,
            content,
            T0 + timedelta(minutes=minutes),
            T0 if rewound else None,
        )


async def _first(db: PostgresDB, user: UUID, **filters) -> list[dict]:
    return (await db.list_threads(user_id=str(user), **filters))["threads"]


async def _pages(db: PostgresDB, user: UUID, **filters) -> list[list[dict]]:
    """Every page of a list, by following the cursor to its end."""
    pages, cursor = [], None
    while True:
        page = await db.list_threads(user_id=str(user), cursor=cursor, **filters)
        pages.append(page["threads"])
        cursor = page["next_cursor"]
        if cursor is None:
            return pages
        assert len(pages) < 100, "the list does not end"


def _ids(rows: list[dict]) -> list[str]:
    return [str(row["id"]) for row in rows]


def _all_ids(pages: list[list[dict]]) -> list[str]:
    return [thread_id for page in pages for thread_id in _ids(page)]


def _cursor(value: object) -> str:
    return base64.urlsafe_b64encode(json.dumps(value).encode()).decode().rstrip("=")


@pytest.mark.asyncio
async def test_an_admin_gets_every_users_sessions_newest_first(db):
    admin, alice, bob = await _user(db), await _user(db), await _user(db)
    mine = await _session(db, admin, 1)
    alices = await _session(db, alice, 3)
    bobs = await _session(db, bob, 2)

    rows = await _first(db, admin, include_other_users=True)

    assert _ids(rows) == [alices, bobs, mine]
    # The default answer is still the caller's own.
    assert _ids(await _first(db, admin)) == [mine]


@pytest.mark.asyncio
async def test_a_busy_fleet_never_pushes_the_admins_own_sessions_out(db):
    admin, other = await _user(db), await _user(db)
    mine = [await _session(db, admin, minute) for minute in range(3)]
    for minute in range(100, 160):
        await _session(db, other, minute)

    rows = await _first(db, admin, include_other_users=True)

    owners = [str(row["user_id"]) for row in rows]
    assert owners.count(str(other)) == 50
    assert set(mine) <= set(_ids(rows))
    assert len(rows) == 53
    created = [row["created_at"] for row in rows]
    assert created == sorted(created, reverse=True)


@pytest.mark.asyncio
async def test_the_status_filter_narrows_both_halves(db):
    admin, other = await _user(db), await _user(db)
    mine_ended = await _session(db, admin, 1, status="ended")
    await _session(db, admin, 2)
    others_ended = await _session(db, other, 3, status="ended")
    await _session(db, other, 4)

    rows = await _first(db, admin, status="ended", include_other_users=True)

    assert _ids(rows) == [others_ended, mine_ended]


@pytest.mark.asyncio
async def test_an_ownerless_session_is_listed_once(db):
    admin, other = await _user(db), await _user(db)
    orphan = await _session(db, None, 2)
    mine = await _session(db, admin, 1)
    others = await _session(db, other, 3)

    rows = await _first(db, admin, include_other_users=True)

    assert _ids(rows) == [others, orphan, mine]


@pytest.mark.asyncio
async def test_an_ownerless_session_is_in_no_users_own_list(db):
    """``require_thread_owner`` lets only an admin open one, so a user's list
    must not show its title either."""
    deleted, user = await _user(db), await _user(db)
    orphan = await _session(db, deleted, 2)
    mine = await _session(db, user, 1)
    async with db.acquire() as conn:
        await conn.execute("DELETE FROM users WHERE id = $1", deleted)
        assert (
            await conn.fetchval(
                "SELECT user_id FROM threads WHERE id = $1::uuid", orphan
            )
            is None
        )

    assert _ids(await _first(db, user)) == [mine]


# =============================================================================
# The order: by the newest message
# =============================================================================


@pytest.mark.asyncio
async def test_an_old_session_with_a_new_message_is_on_the_first_page(db):
    user = await _user(db)
    old = await _session(db, user, 0)
    for minute in range(1, 61):
        newer = await _session(db, user, minute)
        await _message(db, newer, minute)

    assert old not in _ids(await _first(db, user))

    await _message(db, old, 100)

    rows = await _first(db, user)
    assert _ids(rows)[0] == old
    assert rows[0]["last_message_at"] == T0 + timedelta(minutes=100)
    assert len(rows) == 50


@pytest.mark.asyncio
async def test_last_activity_changes_nothing(db):
    """The system writes that column too, and so does opening a session."""
    user = await _user(db)
    for minute in range(6):
        thread = await _session(db, user, minute)
        if minute % 2:
            await _message(db, thread, 10 - minute)
    before = _all_ids(await _pages(db, user, limit=2))
    assert len(before) == 6

    async with db.acquire() as conn:
        # The other way round: the first one gets none, the last one the newest.
        for place, thread in enumerate(before):
            await conn.execute(
                "UPDATE threads SET last_activity = $2 WHERE id = $1::uuid",
                thread,
                T0 + timedelta(days=1, minutes=place) if place else None,
            )

    assert _all_ids(await _pages(db, user, limit=2)) == before


@pytest.mark.asyncio
async def test_a_session_without_a_message_is_placed_by_its_creation(db):
    user = await _user(db)
    said_early = await _session(db, user, 1)
    await _message(db, said_early, 5)
    empty = await _session(db, user, 10)
    said_late = await _session(db, user, 2)
    await _message(db, said_late, 20)

    rows = await _first(db, user)

    assert _ids(rows) == [said_late, empty, said_early]
    assert [row["last_message_at"] for row in rows] == [
        T0 + timedelta(minutes=20),
        None,
        T0 + timedelta(minutes=5),
    ]
    # What the statement sorts by is not part of a row.
    assert not {"listed_at", "half"} & set(rows[0])


@pytest.mark.parametrize("role", ["human", "user", "ai", "correction"])
@pytest.mark.asyncio
async def test_what_the_user_and_the_agent_say_counts(db, role):
    user = await _user(db)
    thread = await _session(db, user, 0)
    await _message(db, thread, 1)
    await _message(db, thread, 9, role)

    (row,) = await _first(db, user)
    assert row["last_message_at"] == T0 + timedelta(minutes=9)


@pytest.mark.parametrize(
    "later",
    [
        {"role": "tool", "content": "42 files"},
        {"role": "event", "content": "Job finished"},
        {"role": "summary", "content": "What happened so far"},
        {"role": "context", "content": "A note for the model"},
        {"role": "error", "content": "The model did not answer"},
        {"role": "human", "content": "taken back", "rewound": True},
        {"role": "ai", "content": "taken back", "rewound": True},
        # An agent message that only calls tools.
        {"role": "ai", "content": ""},
        {"role": "ai", "content": "  "},
        {"role": "ai", "content": None},
    ],
    ids=lambda later: f"{later['role']}-{later['content']}",
)
@pytest.mark.asyncio
async def test_what_nobody_said_does_not_count(db, later):
    user = await _user(db)
    said = await _session(db, user, 0)
    await _message(db, said, 5, "ai")
    await _message(db, said, 50, **later)
    never_said = await _session(db, user, 1)
    await _message(db, never_said, 60, **later)
    newest = await _session(db, user, 2)
    await _message(db, newest, 10)

    rows = await _first(db, user)

    assert _ids(rows) == [newest, said, never_said]
    assert [row["last_message_at"] for row in rows] == [
        T0 + timedelta(minutes=10),
        T0 + timedelta(minutes=5),
        None,
    ]


@pytest.mark.asyncio
async def test_no_tool_output_is_unpacked_on_the_way(pg_dsn, _schema_applied, db):
    """The role is looked at before the text. Long texts live in a side table
    (TOAST), whose reads PostgreSQL counts."""
    user = await _user(db)
    thread = await _session(db, user, 0)
    await _message(db, thread, 1)
    for minute in range(2, 12):
        await _message(db, thread, minute, "tool", secrets.token_hex(100_000))

    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=1)
    await store.connect()

    async def toast_reads() -> int:
        async with store.acquire() as conn:
            await conn.execute("SELECT pg_stat_force_next_flush()")
            return await conn.fetchval(
                "SELECT toast_blks_hit + toast_blks_read "
                "FROM pg_statio_user_tables WHERE relname = 'thread_messages'"
            )

    try:
        before = await toast_reads()
        (row,) = await _first(store, user)
        assert row["last_message_at"] == T0 + timedelta(minutes=1)
        assert await toast_reads() == before
        # The counter does see a read of such a text.
        async with store.acquire() as conn:
            await conn.fetch("SELECT btrim(content) FROM thread_messages")
        assert await toast_reads() > before
    finally:
        await store.close()


# =============================================================================
# The pages
# =============================================================================


@pytest.mark.parametrize("limit", [1, 4, 7, 23, 24, 50])
@pytest.mark.asyncio
async def test_a_users_pages_have_every_session_once(db, limit):
    user, other = await _user(db), await _user(db)
    expected = []
    for minute in range(23):
        thread = await _session(db, user, minute)
        said = minute % 3 == 0
        if said:
            await _message(db, thread, 100 - minute)
        expected.append((100 - minute if said else minute, thread))
        await _session(db, other, minute)
    expected.sort(reverse=True)

    pages = await _pages(db, user, limit=limit)

    assert _all_ids(pages) == [thread for _place, thread in expected]
    assert [len(page) for page in pages[:-1]] == [limit] * (len(pages) - 1)
    # No empty page at the end.
    assert len(pages) == -(-23 // limit)


@pytest.mark.parametrize("limit", [1, 3, 10])
@pytest.mark.asyncio
async def test_equal_times_lose_no_session(db, limit):
    user, other = await _user(db), await _user(db)
    mine, everyone = set(), set()
    for number in range(20):
        # Ten of the caller's and ten of another user's, half of each placed
        # by a message and half by their creation, all at the same moment;
        # and a few a microsecond apart, which a cursor must not round away.
        owner = user if number < 10 else other
        thread = await _session(db, owner, 0 if number % 2 else -5)
        if not number % 2:
            await _message(db, thread, 1e-6 / 60 * (number % 3))
        everyone.add(thread)
        if owner == user:
            mine.add(thread)

    listed = _all_ids(await _pages(db, user, limit=limit))
    assert len(listed) == 10 and set(listed) == mine

    listed = _all_ids(await _pages(db, user, limit=limit, include_other_users=True))
    assert len(listed) == 20 and set(listed) == everyone


@pytest.mark.asyncio
async def test_an_admins_pages_have_every_session_once_and_their_own_first_to_last(db):
    """Two halves with a place each: everyone else's are all newer here, and
    the admin's own are still on every page until they end."""
    admin, alice, bob = await _user(db), await _user(db), await _user(db)
    own = [await _session(db, admin, minute) for minute in range(7)]
    others = [
        await _session(db, owner, 100 + minute)
        for minute, owner in enumerate([alice, bob, None] * 4)
    ]
    await _message(db, own[0], 50)
    await _message(db, others[0], 500)

    pages = await _pages(db, admin, limit=3, include_other_users=True)

    listed = _all_ids(pages)
    assert len(listed) == 19 and set(listed) == {*own, *others}
    halves = [
        (
            sum(row["user_id"] == admin for row in page),
            sum(row["user_id"] != admin for row in page),
        )
        for page in pages
    ]
    assert halves == [(3, 3), (3, 3), (1, 3), (0, 3)]
    # Each half is in its own order over all pages.
    assert [i for i in listed if i in own] == [own[0], *reversed(own[1:])]
    assert [i for i in listed if i in others] == [others[0], *reversed(others[1:])]
    for page in pages:
        times = [row["last_message_at"] or row["created_at"] for row in page]
        assert times == sorted(times, reverse=True)


@pytest.mark.asyncio
async def test_the_filters_hold_on_every_page(db):
    admin, other = await _user(db), await _user(db)
    ended = [
        await _session(db, owner, minute, status="ended")
        for minute, owner in enumerate([admin, other] * 4)
    ]
    for minute in range(8):
        await _session(db, admin if minute % 2 else other, minute)

    pages = await _pages(db, admin, limit=3, status="ended", include_other_users=True)

    assert sorted(_all_ids(pages)) == sorted(ended)


@pytest.mark.asyncio
async def test_a_session_without_any_time_is_listed_last(db):
    """Both columns may be null in the schema."""
    user = await _user(db)
    threads = [await _session(db, user, minute) for minute in range(3)]
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE threads SET created_at = NULL WHERE id = ANY($1::uuid[])",
            threads[1:],
        )

    pages = await _pages(db, user, limit=1)

    assert _ids(pages[0]) == [threads[0]]
    assert sorted(_all_ids(pages)) == sorted(threads)


@pytest.mark.asyncio
async def test_a_session_that_moves_between_two_pages_is_on_page_one(db):
    """What the docstring promises: the later pages do not have it, page one
    does, and no other session is lost or repeated."""
    user = await _user(db)
    threads = [await _session(db, user, minute) for minute in range(6)]
    first = await db.list_threads(user_id=str(user), limit=2)
    assert _ids(first["threads"]) == [threads[5], threads[4]]

    await _message(db, threads[1], 100)

    second = await db.list_threads(
        user_id=str(user), limit=2, cursor=first["next_cursor"]
    )
    third = await db.list_threads(
        user_id=str(user), limit=2, cursor=second["next_cursor"]
    )
    assert _ids(second["threads"]) == [threads[3], threads[2]]
    assert _ids(third["threads"]) == [threads[0]]
    assert third["next_cursor"] is None
    assert _ids(await _first(db, user, limit=2)) == [threads[1], threads[5]]


PLACE = ["2026-12-01T00:00:00+00:00", "11111111-1111-4111-8111-111111111111"]


@pytest.mark.parametrize(
    ("cursor", "all_data"),
    [
        ("nonsense", False),
        ("ä", False),
        (_cursor([1]), False),
        (_cursor({}), False),
        (_cursor({"own": None}), False),
        (_cursor({"own": "ab"}), False),
        (_cursor({"own": [1, 2]}), False),
        (_cursor({"own": [PLACE[0], None]}), False),
        (_cursor({"own": [PLACE[0], 7]}), False),
        (_cursor({"own": [*PLACE, 1]}), False),
        (_cursor({"own": ["2026-12-01T00:00:00", PLACE[1]]}), False),
        (_cursor({"own": ["0001-01-01T00:00:00+14:00", PLACE[1]]}), False),
        (_cursor({"created_at": PLACE[0], "id": PLACE[1]}), False),
        # A user's cursor in the "All data" view, and the other way round.
        (_cursor({"own": PLACE}), True),
        (_cursor({"own": PLACE, "others": None}), False),
        (_cursor({"own": None, "others": None}), True),
    ],
)
@pytest.mark.asyncio
async def test_a_cursor_of_another_list_is_refused(db, cursor, all_data):
    user = await _user(db)
    await _session(db, user, 1)
    with pytest.raises(SessionListCursorError, match="Invalid pagination cursor"):
        await db.list_threads(
            user_id=str(user), cursor=cursor, include_other_users=all_data
        )

    with pytest.raises(HTTPException) as refused:
        await thread_admission.list_threads(
            MagicMock(),
            cursor=cursor,
            dependencies=SimpleNamespace(store=db),
            user={"id": user, "is_admin": all_data},
        )
    assert refused.value.status_code == 400
    assert refused.value.detail == "Invalid pagination cursor"


@pytest.mark.asyncio
async def test_the_service_hands_the_cursor_on(db):
    admin, other = await _user(db), await _user(db)
    everyone = {await _session(db, admin if n % 2 else other, n) for n in range(9)}
    dependencies = SimpleNamespace(
        store=db,
        resolve_cloud_session_url=lambda _thread: None,
        redact_thread_metadata=lambda thread: thread,
    )

    listed, cursor = [], None
    for _page in range(5):
        answer = await thread_admission.list_threads(
            MagicMock(),
            limit=1,
            cursor=cursor,
            dependencies=dependencies,
            user={"id": admin, "is_admin": True},
        )
        listed += _ids(answer["threads"])
        cursor = answer["next_cursor"]

    assert cursor is None
    assert len(listed) == 9 and set(listed) == everyone
