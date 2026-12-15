"""Real-PostgreSQL proof for the legion read's session and officer statements.

Only a real server proves what the statements decide: which of the caller's
sessions are units and why (the per-lane open-turn rule, the waiting kinds,
the expired approval, the window with an injected clock, the owner's End
marker, rewinds and parks), which officer posts show and in which state, and
what the session journal index buys an open turn of 10,000 frames
(knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md,
§ Sessions, § Officers, § Data "A second small index").

Times are printed (run with ``-s``), never asserted.
"""

from __future__ import annotations

import asyncio
import json
import re
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Iterator
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.database.repositories import legion_sessions
from orchestrator.database.repositories.legion import LegionViewer, sql_list
from orchestrator.database.repositories.legion_sessions import (
    ENDED_BY_USER_KEY,
    PHASE_OPEN,
    PHASE_PARKED,
    PHASE_QUEUED_INPUT,
    PHASE_RESTING,
    LegionOfficer,
    LegionSession,
)
from orchestrator.routers import thread_lifecycle
from orchestrator.services.session_state_snapshot import (
    TURN_END_KINDS,
    TURN_LIFECYCLE_KINDS,
)
from orchestrator.services.session_workspace_view import session_container_lifecycle

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_FILE = ROOT / "src" / "orchestrator" / "database" / "schema_current.sql"
INDEX_MIGRATION = (
    ROOT
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "app"
    / "0598_thread_events_turn_lifecycle_idx.notx.sql"
)
INDEX_NAME = "idx_thread_events_turn_lifecycle"
HOUR = timedelta(hours=1)
MINUTE = timedelta(minutes=1)


def _squash(text: str) -> str:
    return re.sub(r"\s+", " ", text).replace("( ", "(").replace(" )", ")").strip()


# --------------------------------------------------------------------------
# The texts stay in step with the index and the chat (no server needed)
# --------------------------------------------------------------------------


def test_the_index_and_the_statements_name_the_chats_turn_frames():
    index = _squash(INDEX_MIGRATION.read_text())
    assert f"WHERE kind IN {sql_list(TURN_LIFECYCLE_KINDS)}" in index
    assert (
        "ON public.thread_events (thread_id, epoch DESC, seq DESC) "
        "INCLUDE (kind, created_at)"
    ) in index
    assert TURN_END_KINDS == (
        "turn.completed",
        "turn.error",
        "turn.interrupted",
        "turn.parked",
    )

    viewer = LegionViewer(user_id=str(uuid4()), all_data=False)
    sessions = legion_sessions.sessions_statement(viewer)[0]
    officers = legion_sessions.officers_statement(viewer)[0]
    for sql in (sessions, officers):
        # Literal kind lists, never a bound list: a parameter cannot prove
        # the partial index's predicate.
        assert "= ANY" not in sql
        assert f"e.kind IN {sql_list(TURN_LIFECYCLE_KINDS)}" in sql
    assert f"e.kind IN {sql_list(TURN_END_KINDS)}" in sessions
    assert "e.kind = 'turn.started'" in sessions


def _viewers() -> Iterator[LegionViewer]:
    for all_data in (False, True):
        for scope in (None, str(uuid4())):
            yield LegionViewer(str(uuid4()), all_data, scope)


def test_every_bound_value_is_named_by_its_statement_for_every_input():
    """A value bound but never named has no type: PostgreSQL refuses it."""
    for viewer in _viewers():
        for since in (None, datetime(2026, 12, 7, 8, 0).astimezone()):
            for sql, values in (
                legion_sessions.sessions_statement(viewer, since=since),
                legion_sessions.officers_statement(viewer),
            ):
                named = {int(n) for n in re.findall(r"\$(\d+)", sql)}
                assert named == set(range(1, len(values) + 1)), (viewer, since)


# --------------------------------------------------------------------------
# Server fixtures
# --------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg_dsn():
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"local Postgres container unavailable: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
    finally:
        container.stop()


async def _build_index(conn) -> None:
    """The index as installations build it: from the migration."""
    await conn.execute(f"DROP INDEX IF EXISTS {INDEX_NAME}")
    await conn.execute(INDEX_MIGRATION.read_text())


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
        await _build_index(conn)
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied, monkeypatch):
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=3)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute(
            "TRUNCATE thread_events, thread_permission_requests, "
            "sudo_approval_requests, run_queue, session_wake_events, "
            "srw_execution_specs, project_officers, project_members, threads, "
            "agents, projects, users CASCADE"
        )
    try:
        yield store
    finally:
        await store.close()


# --------------------------------------------------------------------------
# Seeding (row triggers off: the read is under test, not the writers)
# --------------------------------------------------------------------------


async def _replica(conn, sql: str, *values: Any) -> Any:
    async with conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = replica")
        return await conn.fetchval(sql, *values)


async def _user(conn, name: str) -> UUID:
    return await conn.fetchval(
        "INSERT INTO users (display_name, is_approved) VALUES ($1, true) RETURNING id",
        name,
    )


async def _project(conn, name: str, *, status: str = "active") -> UUID:
    return await conn.fetchval(
        "INSERT INTO projects (name, status) VALUES ($1, $2) RETURNING id",
        name,
        status,
    )


async def _member(conn, project: UUID, user: UUID, role: str = "viewer") -> None:
    await conn.execute(
        "INSERT INTO project_members (project_id, user_id, role) VALUES ($1, $2, $3)",
        project,
        user,
        role,
    )


async def _session(
    conn,
    *,
    user: UUID | None,
    project: UUID | None = None,
    status: str = "active",
    lane: str = "pinned",
    turns: int = 3,
    idle: timedelta = timedelta(0),
    epoch: int = 0,
    kind: str = "session",
    parent: UUID | None = None,
    metadata: dict | None = None,
    title: str = "A session",
    agent: UUID | None = None,
    ending: bool = False,
) -> UUID:
    """A thread row; ``idle`` is how long ago ``last_activity`` was."""
    return await _replica(
        conn,
        """
        INSERT INTO threads (user_id, project_id, status, execution_lane, kind,
                             parent_thread_id, total_turns, last_activity,
                             events_epoch, metadata, title, agent_id,
                             runtime_retirement_token, runtime_retirement_permanent,
                             runtime_retirement_started_at,
                             runtime_retirement_authorized_at,
                             runtime_retirement_context)
        VALUES ($1, $2, $3, $4, $5, $6, $7, now() - $8::interval, $9, $10::jsonb,
                $11, $12,
                CASE WHEN $13 THEN gen_random_uuid() END,
                CASE WHEN $13 THEN false END,
                CASE WHEN $13 THEN now() END,
                CASE WHEN $13 THEN now() END,
                CASE WHEN $13 THEN '{"settle_status": "ended"}'::jsonb END)
        RETURNING id
        """,
        user,
        project,
        status,
        lane,
        kind,
        parent,
        turns,
        idle,
        epoch,
        json.dumps(metadata or {}),
        title,
        agent,
        ending,
    )


async def _frame(
    conn,
    thread: UUID,
    kind: str,
    *,
    age: timedelta = timedelta(0),
    epoch: int = 0,
) -> datetime:
    """Append one journal frame (next seq of its epoch) and return its time."""
    return await _replica(
        conn,
        """
        INSERT INTO thread_events (thread_id, epoch, seq, kind, payload, created_at)
        VALUES ($1, $2,
                COALESCE((SELECT max(seq) FROM thread_events
                           WHERE thread_id = $1 AND epoch = $2), 0) + 1,
                $3, '{}'::jsonb, now() - $4::interval)
        RETURNING created_at
        """,
        thread,
        epoch,
        kind,
        age,
    )


async def _turn(
    conn, thread: UUID, *, ended: timedelta, took: timedelta = MINUTE, epoch: int = 0
) -> datetime:
    """A finished turn whose ``turn.completed`` is ``ended`` ago."""
    await _frame(conn, thread, "turn.started", age=ended + took, epoch=epoch)
    await _frame(conn, thread, "token", age=ended + took / 2, epoch=epoch)
    done = await _frame(conn, thread, "turn.completed", age=ended, epoch=epoch)
    await _frame(conn, thread, "ready", age=ended, epoch=epoch)
    return done


async def _queue(
    conn,
    thread: UUID,
    state: str,
    *,
    input_seq: int | None = None,
    consumed_seq: int | None = None,
    parked: timedelta | None = None,
) -> None:
    await _replica(
        conn,
        """
        INSERT INTO run_queue (unit_id, unit_kind, state, input_seq, consumed_seq,
                               parked_at)
        VALUES ($1, 'session_turn', $2, $3, $4, now() - $5::interval)
        """,
        thread,
        state,
        input_seq,
        consumed_seq,
        parked,
    )


async def _permission(
    conn,
    thread: UUID,
    *,
    status: str = "pending",
    kind: str = "tool",
    decided_by: str | None = None,
    age: timedelta = timedelta(0),
) -> None:
    await _replica(
        conn,
        """
        INSERT INTO thread_permission_requests
            (thread_id, tool_call_id, tool_name, status, kind, decided_by,
             requested_at)
        VALUES ($1, $2, 'shell', $3, $4, $5, now() - $6::interval)
        """,
        thread,
        f"call-{uuid4()}",
        status,
        kind,
        decided_by,
        age,
    )


async def _sudo(conn, thread: UUID, *, expired: bool = False) -> None:
    await _replica(
        conn,
        """
        INSERT INTO sudo_approval_requests
            (thread_id, vm_name, command, requesting_user, status, expires_at)
        VALUES ($1, 'vm', 'apt-get install jq', 'agent', 'pending',
                now() + CASE WHEN $2 THEN interval '-1 minute'
                             ELSE interval '5 minutes' END)
        """,
        thread,
        expired,
    )


async def _spec(conn, thread: UUID, model: str, *, adapter: str = "srw/v1") -> None:
    resolved = {
        "spec": {
            "execution": {
                "expert": {
                    "inline": {
                        "runtime": {
                            "config": {"resolved": {"agent": {"llm": {"model": model}}}}
                        }
                    }
                }
            }
        }
    }
    await _replica(
        conn,
        """
        INSERT INTO srw_execution_specs (work_kind, work_id, document, resolved,
                                         revision, harness_adapter)
        VALUES ('Session', $1, '{}'::jsonb, $2::jsonb, 'r1', $3)
        """,
        thread,
        json.dumps(resolved),
        adapter,
    )


async def _agent(conn, thread: UUID) -> UUID:
    return await _replica(
        conn,
        "INSERT INTO agents (config_name, status, agent_mode, thread_id) "
        "VALUES ('centurion', 'session', 'persistent', $1) RETURNING id",
        thread,
    )


async def _now(db: PostgresDB) -> datetime:
    async with db.acquire() as conn:
        return await conn.fetchval("SELECT now()")


async def _read(
    db: PostgresDB, viewer: LegionViewer, *, since: datetime | None = None
) -> dict[str, LegionSession]:
    async with db.legion_snapshot() as conn:
        sessions = await db.get_legion_sessions(conn, viewer, since=since)
    return {session.id: session for session in sessions}


async def _officers(db: PostgresDB, viewer: LegionViewer) -> dict[str, LegionOfficer]:
    async with db.legion_snapshot() as conn:
        officers = await db.get_legion_officers(conn, viewer)
    return {officer.project_id: officer for officer in officers}


def _me(user: UUID, **kwargs: Any) -> LegionViewer:
    return LegionViewer(user_id=str(user), all_data=False, **kwargs)


def _nodes(plan: dict) -> Iterator[dict]:
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


async def _explain(conn, sql: str, values: list) -> dict:
    raw = await conn.fetchval("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, *values)
    return (json.loads(raw) if isinstance(raw, str) else raw)[0]


def _journal_scans(plan: dict) -> list[dict]:
    return [
        n for n in _nodes(plan["Plan"]) if n.get("Relation Name") == "thread_events"
    ]


def _journal_rows_read(plan: dict) -> int:
    """Rows every ``thread_events`` scan produced or filtered out, over all
    its loops."""
    return sum(
        (node["Actual Rows"] + node.get("Rows Removed by Filter", 0))
        * node["Actual Loops"]
        for node in _journal_scans(plan)
    )


# --------------------------------------------------------------------------
# The snapshot
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_reads_refuse_a_connection_outside_the_snapshot(db):
    viewer = _me(uuid4())
    async with db.acquire() as conn:
        with pytest.raises(RuntimeError):
            await db.get_legion_sessions(conn, viewer)
        with pytest.raises(RuntimeError):
            await db.get_legion_officers(conn, viewer)


@pytest.mark.asyncio
async def test_every_statement_runs_for_every_input(db):
    """The server accepts every text with its bound types, on every viewer
    shape, with and without an injected clock."""
    async with db.acquire() as conn:
        user = await _user(conn, "Ada")
        project = await _project(conn, "Scoped")
    now = await _now(db)
    async with db.legion_snapshot() as conn:
        for all_data in (False, True):
            for scope in (None, str(project)):
                viewer = LegionViewer(str(user), all_data, scope)
                for since in (None, now - HOUR):
                    assert await db.get_legion_sessions(conn, viewer, since=since) == []
                assert await db.get_legion_officers(conn, viewer) == []


# --------------------------------------------------------------------------
# Whether a turn is open: one rule per lane
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_open_turn_follows_the_journal_when_pinned_and_the_queue_when_stateless(
    db,
):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")

        # Pinned: the newest lifecycle frame of the current epoch, and a live
        # status.
        pinned_open = await _session(conn, user=me, status="active")
        await _turn(conn, pinned_open, ended=2 * HOUR)
        pinned_started = await _frame(conn, pinned_open, "turn.started", age=4 * MINUTE)
        for _ in range(3):
            await _frame(conn, pinned_open, "token", age=3 * MINUTE)

        untethered = await _session(conn, user=me, status="awaiting_user")
        await _frame(conn, untethered, "turn.started", age=2 * MINUTE)

        # A stale open edge on an ended thread is not an open turn.
        stale_end = await _session(conn, user=me, status="ended", idle=HOUR)
        stale_end_at = await _turn(conn, stale_end, ended=3 * HOUR)
        await _frame(conn, stale_end, "turn.started", age=HOUR)

        # An open edge in an older epoch is not the current one.
        old_epoch = await _session(conn, user=me, status="active", epoch=1)
        old_epoch_end = await _turn(conn, old_epoch, ended=2 * HOUR)
        await _frame(conn, old_epoch, "turn.started", age=HOUR)
        await _frame(conn, old_epoch, "session.attached", age=HOUR, epoch=1)

        # A pinned lane never trusts a queue row.
        pinned_queue = await _session(conn, user=me, status="active")
        pinned_queue_end = await _turn(conn, pinned_queue, ended=HOUR)
        await _queue(conn, pinned_queue, "leased")

        # Stateless: the queue decides; the journal only gives the start.
        leased = await _session(conn, user=me, status="active", lane="stateless")
        await _turn(conn, leased, ended=HOUR)
        leased_started = await _frame(conn, leased, "turn.started", age=MINUTE)
        await _queue(conn, leased, "leased")

        claimed = await _session(
            conn, user=me, status="active", lane="stateless", epoch=2
        )
        await _turn(conn, claimed, ended=HOUR, epoch=1)
        await _queue(conn, claimed, "leased")

        done = await _session(conn, user=me, status="active", lane="stateless")
        done_end = await _turn(conn, done, ended=2 * HOUR)
        await _frame(conn, done, "turn.started", age=HOUR)
        await _queue(conn, done, "done")

        waiting_input = await _session(
            conn, user=me, status="suspended", lane="stateless", idle=30 * HOUR
        )
        await _turn(conn, waiting_input, ended=30 * HOUR)
        await _queue(conn, waiting_input, "queued", input_seq=12, consumed_seq=10)

        answered = await _session(conn, user=me, status="active", lane="stateless")
        answered_end = await _turn(conn, answered, ended=HOUR)
        await _queue(conn, answered, "queued", input_seq=12, consumed_seq=12)

    units = await _read(db, _me(me))

    assert units[str(pinned_open)].phase == PHASE_OPEN
    assert units[str(pinned_open)].turn_started_at == pinned_started
    assert units[str(untethered)].phase == PHASE_OPEN

    assert units[str(stale_end)].phase == PHASE_RESTING
    assert units[str(stale_end)].last_turn_ended_at == stale_end_at
    assert units[str(old_epoch)].phase == PHASE_RESTING
    assert units[str(old_epoch)].last_turn_ended_at == old_epoch_end
    assert units[str(pinned_queue)].phase == PHASE_RESTING
    assert units[str(pinned_queue)].last_turn_ended_at == pinned_queue_end

    assert units[str(leased)].phase == PHASE_OPEN
    assert units[str(leased)].turn_started_at == leased_started
    # Claimed, its turn not journaled yet: open, no start to show.
    assert units[str(claimed)].phase == PHASE_OPEN
    assert units[str(claimed)].turn_started_at is None
    # A done queue row clears a stranded journal edge, as in the chat.
    assert units[str(done)].phase == PHASE_RESTING
    assert units[str(done)].last_turn_ended_at == done_end
    # A message waits for an executor: a unit whatever its last turn's age.
    assert units[str(waiting_input)].phase == PHASE_QUEUED_INPUT
    assert units[str(waiting_input)].turn_started_at is None
    assert units[str(answered)].phase == PHASE_RESTING
    assert units[str(answered)].last_turn_ended_at == answered_end

    for unit in units.values():
        if unit.phase != PHASE_OPEN:
            assert unit.turn_started_at is None


@pytest.mark.asyncio
async def test_an_open_turn_names_what_it_waits_for_and_a_closed_one_waits_for_nothing(
    db,
):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")

        async def open_session() -> UUID:
            thread = await _session(conn, user=me, status="active")
            await _frame(conn, thread, "turn.started", age=5 * MINUTE)
            return thread

        approval = await open_session()
        await _permission(conn, approval, kind="tool")
        question = await open_session()
        await _permission(conn, question, kind="question")
        sudo = await open_session()
        await _sudo(conn, sudo)
        overdue_sudo = await open_session()
        await _sudo(conn, overdue_sudo, expired=True)
        decided = await open_session()
        await _permission(conn, decided, status="approved", decided_by="ws_client")
        stateless = await _session(conn, user=me, status="active", lane="stateless")
        await _frame(conn, stateless, "turn.started", age=5 * MINUTE)
        await _queue(conn, stateless, "leased")
        await _permission(conn, stateless, kind="tool")

        # A Stop leaves the row pending after its turn: no longer a wait.
        stopped = await _session(conn, user=me, status="active")
        await _turn(conn, stopped, ended=MINUTE)
        await _permission(conn, stopped, kind="tool", age=2 * MINUTE)
        await _sudo(conn, stopped)

    units = await _read(db, _me(me))

    def flags(thread: UUID) -> tuple[bool, bool, bool]:
        unit = units[str(thread)]
        return unit.pending_approval, unit.pending_question, unit.pending_sudo

    assert flags(approval) == (True, False, False)
    assert flags(question) == (False, True, False)
    assert flags(sudo) == (False, False, True)
    assert flags(overdue_sudo) == (False, False, False)
    assert flags(decided) == (False, False, False)
    assert flags(stateless) == (True, False, False)
    assert units[str(stopped)].phase == PHASE_RESTING
    assert flags(stopped) == (False, False, False)


@pytest.mark.asyncio
async def test_a_turn_that_ended_on_an_unanswered_approval_says_so(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")

        async def gated(decided_by: str, *, asked: timedelta, end: str) -> UUID:
            thread = await _session(conn, user=me, status="active")
            await _frame(conn, thread, "turn.started", age=10 * MINUTE)
            await _frame(conn, thread, "token", age=9 * MINUTE)
            await _frame(conn, thread, end, age=4 * MINUTE)
            await _permission(
                conn, thread, status="expired", decided_by=decided_by, age=asked
            )
            return thread

        unanswered = await gated("system", asked=9 * MINUTE, end="turn.completed")
        ended_by_end = await gated("system/end", asked=9 * MINUTE, end="turn.completed")
        last_turns = await gated("system", asked=20 * MINUTE, end="turn.completed")
        stopped = await gated("system", asked=9 * MINUTE, end="turn.interrupted")
        failed = await gated("system", asked=9 * MINUTE, end="turn.error")

        still_open = await _session(conn, user=me, status="active")
        await _frame(conn, still_open, "turn.started", age=10 * MINUTE)
        await _permission(
            conn, still_open, status="expired", decided_by="system", age=9 * MINUTE
        )

    units = await _read(db, _me(me))

    assert units[str(unanswered)].approval_expired is True
    assert units[str(unanswered)].phase == PHASE_RESTING
    # End and retirement write system/<reason>; an older turn's expiry is not
    # this turn's; a Stop or an error retires the batch's other rows with
    # plain 'system' and is not an unanswered gate.
    for thread in (ended_by_end, last_turns, stopped, failed):
        assert units[str(thread)].approval_expired is False, thread
    assert units[str(still_open)].phase == PHASE_OPEN
    assert units[str(still_open)].approval_expired is False


# --------------------------------------------------------------------------
# The window and its clock
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_window_counts_from_the_injected_clock(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        day_old = await _session(conn, user=me, status="ended", idle=23 * HOUR)
        day_old_end = await _turn(conn, day_old, ended=23 * HOUR)
        too_old = await _session(conn, user=me, status="ended", idle=25 * HOUR)
        await _turn(conn, too_old, ended=25 * HOUR)
        # The last reply was saved two minutes before the frame that ended the
        # turn, just outside the window: the candidate slack keeps it.
        slack = await _session(
            conn, user=me, status="ended", idle=24 * HOUR + 2 * MINUTE
        )
        await _turn(conn, slack, ended=24 * HOUR - MINUTE)
        # A live status is a candidate whatever its activity, but a unit only
        # inside the window.
        tab_left_open = await _session(conn, user=me, status="active", idle=40 * HOUR)
        await _turn(conn, tab_left_open, ended=40 * HOUR)

    now = await _now(db)
    units = await _read(db, _me(me))
    assert set(units) == {str(day_old), str(slack)}
    assert units[str(day_old)].phase == PHASE_RESTING
    assert units[str(day_old)].last_turn_ended_at == day_old_end

    assert set(await _read(db, _me(me), since=now - 24 * HOUR)) == {
        str(day_old),
        str(slack),
    }
    assert set(await _read(db, _me(me), since=now - 22 * HOUR)) == set()
    assert set(await _read(db, _me(me), since=now - 26 * HOUR)) == {
        str(day_old),
        str(too_old),
        str(slack),
    }
    assert set(await _read(db, _me(me), since=now - 41 * HOUR)) == {
        str(day_old),
        str(too_old),
        str(slack),
        str(tab_left_open),
    }


@pytest.mark.asyncio
async def test_a_new_message_after_a_day_brings_the_session_back(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        pinned = await _session(conn, user=me, status="ended", idle=25 * HOUR)
        await _turn(conn, pinned, ended=25 * HOUR)
        stateless = await _session(
            conn, user=me, status="suspended", lane="stateless", idle=25 * HOUR
        )
        await _turn(conn, stateless, ended=25 * HOUR)
        await _queue(conn, stateless, "done", input_seq=4, consumed_seq=4)
    assert await _read(db, _me(me)) == {}

    async with db.acquire() as conn:
        # Pinned: sending resumes the ended session, and its turn starts.
        await _replica(
            conn,
            "UPDATE threads SET status = 'created', last_activity = now() "
            "WHERE id = $1",
            pinned,
        )
        started = await _frame(conn, pinned, "turn.started")
        # Stateless: the message waits for an executor.
        await _replica(
            conn,
            "UPDATE run_queue SET state = 'queued', input_seq = 5 WHERE unit_id = $1",
            stateless,
        )

    units = await _read(db, _me(me))
    assert units[str(pinned)].phase == PHASE_OPEN
    assert units[str(pinned)].turn_started_at == started
    assert units[str(stateless)].phase == PHASE_QUEUED_INPUT


@pytest.mark.asyncio
async def test_a_parked_stateless_session_stays_past_its_day(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        parked = await _session(
            conn, user=me, status="suspended", lane="stateless", idle=30 * HOUR
        )
        await _frame(conn, parked, "turn.started", age=31 * HOUR)
        await _frame(conn, parked, "turn.parked", age=30 * HOUR)
        await _queue(conn, parked, "parked", parked=30 * HOUR)

        # A park without its column (older rows) falls back to the frame.
        frame_only = await _session(
            conn, user=me, status="awaiting_user", lane="stateless", idle=50 * HOUR
        )
        await _frame(conn, frame_only, "turn.started", age=51 * HOUR)
        park_frame = await _frame(conn, frame_only, "turn.parked", age=50 * HOUR)
        await _queue(conn, frame_only, "parked")

        # A pinned thread's stale parked row is not a park.
        pinned = await _session(conn, user=me, status="ended", idle=30 * HOUR)
        await _turn(conn, pinned, ended=30 * HOUR)
        await _queue(conn, pinned, "parked", parked=30 * HOUR)

    now = await _now(db)
    units = await _read(db, _me(me))
    assert set(units) == {str(parked), str(frame_only)}
    assert units[str(parked)].phase == PHASE_PARKED
    assert abs(units[str(parked)].parked_at - (now - 30 * HOUR)) < MINUTE
    assert units[str(frame_only)].phase == PHASE_PARKED
    assert units[str(frame_only)].parked_at == park_frame


@pytest.mark.asyncio
async def test_a_rewound_session_keeps_its_last_turns_time(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        rewound = await _session(conn, user=me, status="ended", idle=HOUR, epoch=1)
        await _turn(conn, rewound, ended=5 * HOUR)
        last = await _turn(conn, rewound, ended=3 * HOUR)
        # The rewind bumps the epoch and journals only its own frame.
        await _frame(conn, rewound, "rewind.done", age=HOUR, epoch=1)

        reaped = await _session(
            conn, user=me, status="awaiting_user", lane="stateless", epoch=1
        )
        await _frame(conn, reaped, "turn.started", age=2 * HOUR)
        interrupted = await _frame(conn, reaped, "turn.interrupted", age=HOUR, epoch=1)
        await _queue(conn, reaped, "queued", input_seq=3, consumed_seq=3)

    units = await _read(db, _me(me))
    assert units[str(rewound)].phase == PHASE_RESTING
    assert units[str(rewound)].last_turn_ended_at == last
    assert units[str(reaped)].phase == PHASE_RESTING
    assert units[str(reaped)].last_turn_ended_at == interrupted


# --------------------------------------------------------------------------
# The owner's End (D24)
# --------------------------------------------------------------------------


async def _mark(db: PostgresDB, thread: UUID) -> bool:
    return await db.mark_thread_ended_by_user(str(thread)) is not None


async def _marker(conn, thread: UUID) -> str | None:
    return await conn.fetchval(
        "SELECT metadata ->> $2 FROM threads WHERE id = $1", thread, ENDED_BY_USER_KEY
    )


async def _settle(conn, thread: UUID, status: str = "ended") -> None:
    await _replica(
        conn,
        "UPDATE threads SET status = $2, ended_at = now() WHERE id = $1",
        thread,
        status,
    )


@pytest.mark.asyncio
async def test_the_marker_is_merged_atomically_and_a_refused_write_never_stops_end(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        thread = await _session(
            conn,
            user=me,
            status="active",
            idle=3 * HOUR,
            metadata={"config_override": {"llm": {"model": "m"}}, "keep": 1},
        )
        # An ended row that still names its agent Pod: a thread trigger
        # refuses every metadata write to it until Resume.
        fenced = await _session(
            conn,
            user=me,
            status="ended",
            metadata={"agent_pod": {"pod_name": "p", "pod_uid": "u"}},
        )
        before = await conn.fetchval(
            "SELECT last_activity FROM threads WHERE id = $1", thread
        )

    written = await db.mark_thread_ended_by_user(str(thread))
    assert written is not None
    assert await _mark(db, fenced) is False
    assert await db.mark_thread_ended_by_user(str(uuid4())) is None
    assert await db.mark_thread_ended_by_user("not-a-uuid") is None

    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT metadata, last_activity, now() AS now FROM threads WHERE id = $1",
            thread,
        )
        fenced_metadata = await conn.fetchval(
            "SELECT metadata FROM threads WHERE id = $1", fenced
        )
    metadata = json.loads(row["metadata"])
    assert metadata["keep"] == 1
    assert metadata["config_override"] == {"llm": {"model": "m"}}
    assert (
        abs(datetime.fromisoformat(metadata[ENDED_BY_USER_KEY]) - row["now"]) < MINUTE
    )
    assert row["last_activity"] == before
    assert ENDED_BY_USER_KEY not in json.loads(fenced_metadata)
    # The answer is the exact value in the row: the route's compare-and-delete
    # names it.
    assert metadata[ENDED_BY_USER_KEY] == written


@pytest.mark.asyncio
async def test_a_refused_end_takes_back_only_its_own_marker(db):
    """The route's compare-and-delete: it removes the value its own write
    answered, never a later End's, and is best effort like the write."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        thread = await _session(conn, user=me, status="active", metadata={"keep": 1})
        fenced = await _session(
            conn,
            user=me,
            status="ended",
            metadata={"agent_pod": {"pod_name": "p", "pod_uid": "u"}},
        )

    first = await db.mark_thread_ended_by_user(str(thread))
    later = await db.mark_thread_ended_by_user(str(thread))
    assert first is not None and later is not None and later != first

    assert await db.clear_thread_ended_by_user(str(thread), first) is False
    async with db.acquire() as conn:
        assert await _marker(conn, thread) == later
    assert await db.clear_thread_ended_by_user(str(thread), later) is True
    assert await db.clear_thread_ended_by_user(str(thread), later) is False
    async with db.acquire() as conn:
        metadata = json.loads(
            await conn.fetchval("SELECT metadata FROM threads WHERE id = $1", thread)
        )
    assert metadata == {"keep": 1}

    assert await db.clear_thread_ended_by_user(str(fenced), later) is False
    assert await db.clear_thread_ended_by_user("not-a-uuid", later) is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "failure",
    [
        TimeoutError("pool acquire timed out"),
        asyncpg.InterfaceError("connection is closed"),
        RuntimeError("pool is closing"),
    ],
)
async def test_a_failure_that_is_not_a_postgres_error_never_stops_end(
    db, monkeypatch, failure
):
    """Pool-acquire timeouts and interface errors are not
    ``asyncpg.PostgresError``: the write and the clear still answer
    "nothing written" instead of failing End; cancellation still cancels."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        thread = await _session(conn, user=me, status="active")
    acquire = db.acquire

    def failing_acquire():
        raise failure

    monkeypatch.setattr(db, "acquire", failing_acquire)
    assert await db.mark_thread_ended_by_user(str(thread)) is None
    assert await db.clear_thread_ended_by_user(str(thread), "x") is False

    def cancelled_acquire():
        raise asyncio.CancelledError

    monkeypatch.setattr(db, "acquire", cancelled_acquire)
    with pytest.raises(asyncio.CancelledError):
        await db.mark_thread_ended_by_user(str(thread))
    monkeypatch.setattr(db, "acquire", acquire)
    async with db.acquire() as conn:
        assert await _marker(conn, thread) is None


@pytest.mark.asyncio
async def test_the_marker_never_waits_long_for_a_locked_thread_row(db, pg_dsn):
    """A workspace creator holds the thread row through its readiness
    finalization, and End must reach the retirement flow to ask it to yield:
    the marker gives up after its short lock wait, and End goes on."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        thread = await _session(conn, user=me, status="active")
    holder = await asyncpg.connect(pg_dsn)
    try:
        async with holder.transaction():
            await holder.fetchrow(
                "SELECT id FROM threads WHERE id = $1 FOR UPDATE", thread
            )
            started = time.perf_counter()
            assert await _mark(db, thread) is False
            waited = time.perf_counter() - started
    finally:
        await holder.close()
    assert waited < 3, waited
    assert await _mark(db, thread) is True


@pytest.mark.asyncio
async def test_the_owners_end_hides_the_session_and_an_idle_end_does_not(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        idle_ended = await _session(conn, user=me, status="ended", idle=2 * HOUR)
        idle_end = await _turn(conn, idle_ended, ended=2 * HOUR)

        user_ended = await _session(conn, user=me, status="active", idle=2 * HOUR)
        await _turn(conn, user_ended, ended=2 * HOUR)

        # End forced mid-turn: the interrupted turn journals its end after
        # the marker, but started before it.
        forced = await _session(conn, user=me, status="active")
        await _frame(conn, forced, "turn.started", age=5 * MINUTE)

        pinned_ending = await _session(conn, user=me, status="active", ending=True)
        await _turn(conn, pinned_ending, ended=HOUR)

        stateless_ending = await _session(
            conn,
            user=me,
            status="awaiting_user",
            lane="stateless",
            metadata={
                "_stateless_workspace_retirement_pending": True,
                "_stateless_claim_retirement": {"disposition": "ended"},
            },
        )
        await _turn(conn, stateless_ending, ended=HOUR)

        idle_release = await _session(
            conn,
            user=me,
            status="awaiting_user",
            lane="stateless",
            metadata={
                "_stateless_workspace_retirement_pending": True,
                "_stateless_claim_retirement": {"disposition": "suspended"},
            },
        )
        await _turn(conn, idle_release, ended=HOUR)

    for thread in (user_ended, forced, pinned_ending, stateless_ending, idle_release):
        assert await _mark(db, thread) is True

    # Marked but still live (an End not settled, or refused): still a unit.
    units = await _read(db, _me(me))
    assert units[str(user_ended)].phase == PHASE_RESTING
    assert units[str(forced)].phase == PHASE_OPEN
    # Ending: gone at once. An idle release is the Session's own sleep, not
    # an End.
    assert str(pinned_ending) not in units
    assert str(stateless_ending) not in units
    assert units[str(idle_release)].phase == PHASE_RESTING

    async with db.acquire() as conn:
        await _settle(conn, user_ended)
        await _frame(conn, forced, "turn.completed")
        await _settle(conn, forced)

    units = await _read(db, _me(me))
    assert str(user_ended) not in units
    assert str(forced) not in units
    assert units[str(idle_ended)].phase == PHASE_RESTING
    assert units[str(idle_ended)].last_turn_ended_at == idle_end


@pytest.mark.asyncio
async def test_a_refused_end_or_a_resume_followed_by_a_turn_counts_again(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        declined = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, declined, ended=HOUR)
        retried = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, retried, ended=HOUR)
        retried_idle = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, retried_idle, ended=HOUR)
        resumed = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, resumed, ended=HOUR)
        resumed_idle = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, resumed_idle, ended=HOUR)

    markers = {}
    for thread in (declined, retried, retried_idle, resumed, resumed_idle):
        markers[thread] = await db.mark_thread_ended_by_user(str(thread))
        assert markers[thread] is not None

    # End refused before it started (a 409 turn in flight the owner chose
    # not to force, or a busy stateless unit): the route takes its own
    # marker back. The turn finishes; no turn follows; the idle end comes.
    assert await db.clear_thread_ended_by_user(str(declined), markers[declined])

    async with db.acquire() as conn:
        await _settle(conn, declined)
        # The stateless 503 "retry End" keeps the marker (End may have
        # begun). One gets a new turn first; the other is ended without one.
        new_turn_end = await _turn(conn, retried, ended=timedelta(0), took=timedelta(0))
        await _settle(conn, retried)
        await _settle(conn, retried_idle)
        # End accepted, then Resume. One gets a new turn; the other is left
        # and idle-ended again.
        await _settle(conn, resumed)
        await _settle(conn, resumed, status="created")
        await _turn(conn, resumed, ended=timedelta(0), took=timedelta(0))
        await _settle(conn, resumed_idle)
        await _settle(conn, resumed_idle, status="created")

    units = await _read(db, _me(me))
    # The owner declined to end it: its idle end keeps its day.
    assert units[str(declined)].phase == PHASE_RESTING
    # A turn started after the marker outdates it.
    assert units[str(retried)].phase == PHASE_RESTING
    assert units[str(retried)].last_turn_ended_at == new_turn_end
    assert units[str(resumed)].phase == PHASE_RESTING
    # Resumed and not ended: the marker applies only to ending or ended.
    assert units[str(resumed_idle)].phase == PHASE_RESTING
    # The owner's End may have begun and no turn came after: hidden once ended.
    assert str(retried_idle) not in units

    async with db.acquire() as conn:
        await _settle(conn, resumed_idle)
    assert str(resumed_idle) not in await _read(db, _me(me))


class _SettlingRetirement:
    """End's retirement, reduced to its settlement: the row ends."""

    def __init__(self, db: PostgresDB) -> None:
        self.db = db
        self.calls: list[tuple[str, bool]] = []

    async def end_thread_flow(self, thread_id, thread, *, permanent, force, **_):
        self.calls.append((thread_id, permanent))
        async with self.db.acquire() as conn:
            await _settle(conn, UUID(thread_id))
        return {"status": "ended"}


@pytest.mark.asyncio
async def test_the_end_route_and_the_cockpits_done_hide_the_session_and_delete_marks_nothing(
    db,
):
    """The End button and the Cockpit's /done both send DELETE
    /api/persistent/threads/{id}; the route marks before it retires."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        ended = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, ended, ended=HOUR)
        deleted = await _session(conn, user=me, status="active", idle=HOUR)
        await _turn(conn, deleted, ended=HOUR)
    retirement = _SettlingRetirement(db)

    async def owner(_request, store, thread_id):
        assert store is db
        return {"id": str(me)}, {"id": thread_id}

    dependencies = thread_lifecycle.ThreadLifecycleRouteDependencies(
        store=db,
        retirement=retirement,
        resume=None,
        require_thread_owner=owner,
    )
    for thread, permanent in ((ended, False), (deleted, True)):
        await thread_lifecycle.end_thread(
            str(thread), None, permanent, False, dependencies=dependencies
        )

    assert retirement.calls == [(str(ended), False), (str(deleted), True)]
    async with db.acquire() as conn:
        markers = {
            row["id"]: json.loads(row["metadata"]).get(ENDED_BY_USER_KEY)
            for row in await conn.fetch(
                "SELECT id, metadata FROM threads WHERE id = ANY($1::uuid[])",
                [ended, deleted],
            )
        }
    assert markers[ended] is not None
    assert markers[deleted] is None
    units = await _read(db, _me(me))
    assert str(ended) not in units
    # (A real permanent delete removes the row; this one only settled.)
    assert units[str(deleted)].phase == PHASE_RESTING


# --------------------------------------------------------------------------
# Whose sessions
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_only_the_callers_own_sessions_are_units_on_every_admin_setting(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        other = await _user(conn, "Bob")
        project = await _project(conn, "Platform")
        await _member(conn, project, me, "owner")
        await _member(conn, project, other, "editor")

        mine = await _session(conn, user=me, project=project)
        await _turn(conn, mine, ended=HOUR)
        projectless = await _session(conn, user=me)
        await _turn(conn, projectless, ended=HOUR)
        conference = await _session(
            conn,
            user=me,
            project=project,
            metadata={"config_override": {"officer": {"conference": True}}},
        )
        await _turn(conn, conference, ended=HOUR)

        not_units = {}
        not_units["theirs"] = await _session(conn, user=other, project=project)
        not_units["ownerless"] = await _session(conn, user=None, project=project)
        not_units["no turn yet"] = await _session(conn, user=me, turns=0)
        not_units["subagent"] = await _session(
            conn, user=me, project=project, kind="subagent", parent=mine
        )
        not_units["officer"] = await _session(
            conn,
            user=me,
            project=project,
            metadata={"config_override": {"officer": {"enabled": True}}},
        )
        not_units["officer, text flag"] = await _session(
            conn,
            user=me,
            project=project,
            metadata={"config_override": {"officer": {"enabled": "True"}}},
        )
        past = await _session(
            conn,
            user=me,
            project=project,
            metadata={"config_override": {"officer": {"enabled": False}}},
        )
        not_units["past incarnation"] = past
        not_units["former officer after the post is gone"] = await _session(
            conn, user=me, project=project, metadata={"former_officer": True}
        )
        for thread in not_units.values():
            await _frame(conn, thread, "turn.started", age=MINUTE)
        other_project = await _project(conn, "Other")
        await _replica(
            conn,
            "INSERT INTO project_officers (project_id, incarnations) "
            "VALUES ($1, jsonb_build_array(jsonb_build_object('thread_id', $2::text)))",
            other_project,
            str(past),
        )

    expected = {str(mine), str(projectless), str(conference)}
    for all_data in (False, True):
        units = await _read(db, LegionViewer(str(me), all_data))
        assert set(units) == expected, all_data
        assert units[str(conference)].phase == PHASE_RESTING
    assert units[str(mine)].project_id == str(project)
    assert units[str(projectless)].project_id is None

    # An MCP project: scope narrows to its project, on both settings.
    for all_data in (False, True):
        scoped = await _read(
            db, LegionViewer(str(me), all_data, project_scope=str(project))
        )
        assert set(scoped) == {str(mine), str(conference)}


@pytest.mark.asyncio
async def test_a_session_in_an_archived_or_deleting_project_is_not_a_unit(db):
    """Archived projects and projects being deleted are hidden (§ Whose
    units), and archiving touches no session: an open turn in one is still
    no unit, on every admin setting and under an MCP scope. A project-less
    session and a project whose status is unknown pass."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        active = await _project(conn, "Active")
        archived = await _project(conn, "Archived", status="archived")
        deleting = await _project(conn, "Deleting")
        unclassified = await _project(conn, "Unclassified")
        await _replica(
            conn,
            "UPDATE projects SET deletion_requested_at = now() WHERE id = $1",
            deleting,
        )
        await _replica(
            conn, "UPDATE projects SET status = NULL WHERE id = $1", unclassified
        )

        threads: dict[str, UUID] = {}
        for name, project in (
            ("active", active),
            ("archived", archived),
            ("deleting", deleting),
            ("unclassified", unclassified),
            ("project-less", None),
        ):
            pinned = await _session(conn, user=me, project=project)
            await _frame(conn, pinned, "turn.started", age=MINUTE)
            threads[f"{name}, pinned"] = pinned
            stateless = await _session(conn, user=me, project=project, lane="stateless")
            await _queue(conn, stateless, "leased")
            threads[f"{name}, stateless"] = stateless

    shown = {
        str(thread)
        for name, thread in threads.items()
        if not name.startswith(("archived", "deleting"))
    }
    for all_data in (False, True):
        units = await _read(db, LegionViewer(str(me), all_data))
        assert set(units) == shown, all_data
        assert {unit.phase for unit in units.values()} == {PHASE_OPEN}
        for project in (archived, deleting):
            scoped = await _read(
                db, LegionViewer(str(me), all_data, project_scope=str(project))
            )
            assert scoped == {}, project


@pytest.mark.asyncio
async def test_a_session_unit_carries_its_title_model_and_workspace_row(db):
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        frozen = await _session(
            conn,
            user=me,
            title="  Reranker comparison",
            metadata={"config_override": {"llm": {"model": "override-model"}}},
        )
        await _turn(conn, frozen, ended=HOUR)
        await _spec(conn, frozen, "claude-opus-5-5")
        override = await _session(
            conn,
            user=me,
            metadata={"config_override": {"llm": {"model": "deepseek-v4.1-flash"}}},
        )
        await _turn(conn, override, ended=HOUR)
        other_harness = await _session(
            conn,
            user=me,
            metadata={"config_override": {"llm": {"model": "fallback"}}},
        )
        await _turn(conn, other_harness, ended=HOUR)
        await _spec(conn, other_harness, "ignored", adapter="generic")
        unknown = await _session(conn, user=me, title=None)
        await _turn(conn, unknown, ended=HOUR)

        asleep = await _session(
            conn,
            user=me,
            status="suspended",
            lane="stateless",
            metadata={
                "workspace_container": {
                    "provisioner": "k8s",
                    "status": "suspended",
                    "_snapshot_restore_required": True,
                    "suspended_at": "2026-12-07T08:00:00+00:00",
                }
            },
        )
        await _turn(conn, asleep, ended=HOUR)

    units = await _read(db, _me(me))
    assert units[str(frozen)].title == "Reranker comparison"
    assert units[str(frozen)].model == "claude-opus-5-5"
    assert units[str(override)].model == "deepseek-v4.1-flash"
    assert units[str(other_harness)].model == "fallback"
    assert units[str(unknown)].model is None
    assert units[str(unknown)].title == ""

    workspace = session_container_lifecycle(units[str(asleep)].lifecycle_row())
    assert workspace is not None and workspace["state"] == "suspended"
    assert session_container_lifecycle(units[str(frozen)].lifecycle_row()) is None
    assert units[str(asleep)].lifecycle_row()["runtime_retirement_token"] is None


# --------------------------------------------------------------------------
# Volume: the candidate filter and the journal index
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_two_thousand_sessions_go_through_the_candidate_filter(db):
    """Only the candidates are probed: 2,000 of the caller's sessions, 1,980
    of them ended days ago, cost 20 sets of probes."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        other = await _user(conn, "Bob")
        await _replica(
            conn,
            """
            INSERT INTO threads (user_id, status, total_turns, last_activity,
                                 metadata, title)
            SELECT u, 'ended', 4, now() - interval '3 days' - g * interval '1 minute',
                   '{}'::jsonb, 'old ' || g
              FROM generate_series(1, 1980) AS g,
                   (VALUES ($1::uuid), ($2::uuid)) AS owner(u)
            """,
            me,
            other,
        )
        await _replica(
            conn,
            """
            INSERT INTO thread_events (thread_id, epoch, seq, kind, payload, created_at)
            SELECT t.id, 0, s.seq, s.kind, '{}'::jsonb,
                   t.last_activity - (5 - s.seq) * interval '10 seconds'
              FROM threads t,
                   (VALUES (1, 'turn.started'), (2, 'token'), (3, 'token'),
                           (4, 'turn.completed'), (5, 'ready')) AS s(seq, kind)
            """,
        )
        recent = set()
        for n in range(20):
            thread = await _session(
                conn, user=me, status="ended", idle=n * HOUR, title=f"recent {n}"
            )
            await _turn(conn, thread, ended=n * HOUR)
            recent.add(str(thread))
        await conn.execute("VACUUM ANALYZE")

    viewer = _me(me)
    sql, values = legion_sessions.sessions_statement(viewer)
    async with db.legion_snapshot() as conn:
        started = time.perf_counter()
        units = await db.get_legion_sessions(conn, viewer)
        wall = (time.perf_counter() - started) * 1000
        plan = await _explain(conn, sql, values)

    assert {unit.id for unit in units} == recent
    probe_loops = {node["Actual Loops"] for node in _journal_scans(plan)}
    # Two probes per candidate (the current epoch's newest frame, the newest
    # ending), each run once per candidate: 20, never 2,000.
    assert max(probe_loops) == 20, probe_loops
    print(
        f"\n2,000 sessions (+1,980 of another user), 20 candidates: wall {wall:.1f} ms, "
        f"server {plan['Execution Time']:.2f} ms, journal rows read "
        f"{_journal_rows_read(plan)}"
    )


@pytest.mark.asyncio
async def test_a_ten_thousand_frame_open_turn_with_and_without_the_index(db):
    """The open-turn probe and the last-ending probe walk back through every
    token frame of an open turn without the index; with it each is one
    lookup. Both times are recorded."""
    async with db.acquire() as conn:
        me = await _user(conn, "Ada")
        thread = await _session(conn, user=me, status="active")
        await _replica(
            conn,
            """
            INSERT INTO thread_events (thread_id, epoch, seq, kind, payload, created_at)
            SELECT $1, 0, g,
                   CASE g % 54 WHEN 1 THEN 'turn.started'
                               WHEN 52 THEN 'turn.completed'
                               WHEN 53 THEN 'ready' ELSE 'token' END,
                   '{"text": "a token"}'::jsonb,
                   now() - interval '3 hours' + g * interval '100 milliseconds'
              FROM generate_series(1, 54 * 20) AS g
            """,
            thread,
        )
        started = await _replica(
            conn,
            """
            INSERT INTO thread_events (thread_id, epoch, seq, kind, payload, created_at)
            VALUES ($1, 0, 54 * 20 + 1, 'turn.started', '{}'::jsonb,
                    now() - interval '20 minutes')
            RETURNING created_at
            """,
            thread,
        )
        await _replica(
            conn,
            """
            INSERT INTO thread_events (thread_id, epoch, seq, kind, payload, created_at)
            SELECT $1, 0, 54 * 20 + 1 + g, 'token', '{"text": "a token"}'::jsonb,
                   now() - interval '20 minutes' + g * interval '100 milliseconds'
              FROM generate_series(1, 10000) AS g
            """,
            thread,
        )
        await conn.execute("VACUUM ANALYZE thread_events")

    viewer = _me(me)
    sql, values = legion_sessions.sessions_statement(viewer)

    async def measure(label: str) -> tuple[float, dict]:
        times = []
        async with db.legion_snapshot() as conn:
            for _ in range(5):
                begin = time.perf_counter()
                units = await db.get_legion_sessions(conn, viewer)
                times.append((time.perf_counter() - begin) * 1000)
            plan = await _explain(conn, sql, values)
        assert [unit.id for unit in units] == [str(thread)]
        assert units[0].phase == PHASE_OPEN
        assert units[0].turn_started_at == started
        median = sorted(times)[2]
        print(
            f"\n10,000-frame open turn, {label}: wall median {median:.2f} ms "
            f"(runs {', '.join(f'{t:.2f}' for t in times)}), server "
            f"{plan['Execution Time']:.3f} ms, journal rows read "
            f"{_journal_rows_read(plan)}, scans "
            f"{sorted({n.get('Index Name', n['Node Type']) for n in _journal_scans(plan)})}"
        )
        return median, plan

    _, with_index = await measure("with idx_thread_events_turn_lifecycle")
    assert {n.get("Index Name") for n in _journal_scans(with_index)} == {INDEX_NAME}
    # The newest lifecycle frame (1), and the newest ending behind the open
    # turn's start and the last ready (3): no token frame is read.
    assert _journal_rows_read(with_index) <= 4

    async with db.acquire() as conn:
        await conn.execute(f"DROP INDEX {INDEX_NAME}")
        await conn.execute("ANALYZE thread_events")
    try:
        _, without_index = await measure("without the index")
        assert INDEX_NAME not in {
            n.get("Index Name") for n in _journal_scans(without_index)
        }
        # Two walks through the open turn (its newest lifecycle frame, its
        # newest ending), never a third: the turn.started probe is gated off
        # for an open turn.
        assert 2 * 10_000 < _journal_rows_read(without_index) < 3 * 10_000
    finally:
        async with db.acquire() as conn:
            await _build_index(conn)
            await conn.execute("ANALYZE thread_events")


# --------------------------------------------------------------------------
# Officers
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_officers_in_each_state_and_whose_posts_show(db):
    async with db.acquire() as conn:
        owner = await _user(conn, "Ada")
        member = await _user(conn, "Bob")
        stranger = await _user(conn, "Cy")
        projects: dict[str, UUID] = {}
        threads: dict[str, UUID] = {}

        async def post(
            name: str,
            *,
            status: str = "active",
            hold: Any = None,
            agent: bool = True,
            project_status: str = "active",
            vacant: bool = False,
        ) -> None:
            project = await _project(conn, name, status=project_status)
            projects[name] = project
            await _member(conn, project, owner, "owner")
            await _member(conn, project, member, "viewer")
            thread = None
            if not vacant:
                officer: dict[str, Any] = {"enabled": True}
                if hold is not None:
                    officer["hold"] = hold
                thread = await _session(
                    conn,
                    user=owner,
                    project=project,
                    status=status,
                    metadata={"config_override": {"officer": officer}},
                )
                threads[name] = thread
                if agent:
                    agent_id = await _agent(conn, thread)
                    await _replica(
                        conn,
                        "UPDATE threads SET agent_id = $2 WHERE id = $1",
                        thread,
                        agent_id,
                    )
            await _replica(
                conn,
                "INSERT INTO project_officers (project_id, thread_id) VALUES ($1, $2)",
                project,
                thread,
            )

        await post("Held", hold={"kind": "maintenance", "since": "x", "note": "y"})
        await post("Suspended", status="suspended", agent=False)
        await post("Unbound", agent=False)
        await post("Awake")
        await post("Asleep")
        await post("Vacant", vacant=True)
        await post("Retired", status="ended", agent=False)
        await post("Archived", project_status="archived")
        await post("Falsy hold", hold={})

        awake_started = await _frame(
            conn, threads["Awake"], "turn.started", age=2 * MINUTE
        )
        await _turn(conn, threads["Asleep"], ended=HOUR)
        fire_at = await conn.fetchval("SELECT now() + interval '25 minutes'")
        await conn.execute(
            """
            INSERT INTO session_wake_events (thread_id, source, dedup_key, fire_at, state)
            VALUES ($1, 'timer', 'timer', $2, 'pending'),
                   ($1, 'legate', 'note-1', NULL, 'pending'),
                   ($1, 'timer', 'old', now() - interval '1 hour', 'sent')
            """,
            threads["Asleep"],
            fire_at,
        )
        await _spec(conn, threads["Awake"], "claude-opus-5-5")

    shown = {"Held", "Suspended", "Unbound", "Awake", "Asleep", "Falsy hold"}
    by_name = {str(project): name for name, project in projects.items()}

    officers = await _officers(db, _me(owner))
    assert {by_name[pid] for pid in officers} == shown
    state = {by_name[pid]: officer for pid, officer in officers.items()}
    assert state["Held"].held is True
    assert state["Falsy hold"].held is False
    assert (state["Suspended"].thread_status, state["Suspended"].agent_bound) == (
        "suspended",
        False,
    )
    assert state["Unbound"].agent_bound is False
    assert state["Awake"].turn_open is True
    assert state["Awake"].turn_started_at == awake_started
    assert state["Awake"].model == "claude-opus-5-5"
    assert state["Asleep"].turn_open is False
    assert state["Asleep"].turn_started_at is None
    assert state["Asleep"].next_wake_at == fire_at
    assert state["Awake"].next_wake_at is None
    for officer in officers.values():
        assert officer.thread_id == str(threads[by_name[officer.project_id]])
        assert officer.owner_id == str(owner)
        assert officer.can_open_session is True

    # A member who is not the commissioner sees every post, opens none.
    as_member = await _officers(db, _me(member))
    assert {by_name[pid] for pid in as_member} == shown
    assert not any(officer.can_open_session for officer in as_member.values())
    # Not a member: nothing; on "All data": everything, and may open it.
    assert await _officers(db, _me(stranger)) == {}
    as_admin = await _officers(db, LegionViewer(str(stranger), all_data=True))
    assert {by_name[pid] for pid in as_admin} == shown
    assert all(officer.can_open_session for officer in as_admin.values())
    # An MCP scope narrows to its project and opens no personal thread.
    scoped = await _officers(
        db, LegionViewer(str(owner), False, project_scope=str(projects["Awake"]))
    )
    assert list(scoped) == [str(projects["Awake"])]
    assert scoped[str(projects["Awake"])].can_open_session is False

    # The officer's own thread is never also a session unit of its owner.
    assert not (set(await _read(db, _me(owner))) & {str(t) for t in threads.values()})
