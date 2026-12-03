"""Real-PostgreSQL proofs for ``run_record_starts`` and its writer (run record WP1).

Against ``schema_current.sql``: a row is immutable, goes with its job or
thread and with nothing else, is written once per claim, has exactly one
owner whose kind matches its lane; the writer never raises, counts every row
it could not write, and lists a work's starts in order with their JSON parts
decoded.
"""

from __future__ import annotations

import hashlib
import logging
from dataclasses import fields
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from enum import Enum
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.database.repositories.run_record_starts import (
    COLUMNS,
    RUN_RECORD_STARTS_MIGRATION,
    WRITTEN_COLUMNS,
    RunRecordStartsRepository,
)
from orchestrator.services import run_record_starts as starts
from orchestrator.services.run_record_starts import (
    WRITE_FAILED,
    StartRecord,
    record_start,
    start_key,
)

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)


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
        await conn.execute(
            "TRUNCATE run_record_starts, datasources, jobs, threads, "
            "schema_migrations CASCADE"
        )
    starts.reset_counters()
    try:
        yield store
    finally:
        await store.close()


async def _job(db) -> UUID:
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs (id, description, status) VALUES ($1, 'run record', 'processing')",
        job_id,
    )
    return job_id


async def _thread(db) -> UUID:
    thread_id = uuid4()
    await db.execute(
        # An ended session that never got a runtime: the pinned delete fence
        # lets a direct DELETE through, so the cascade is what is tested.
        "INSERT INTO threads (id, status, metadata) VALUES ($1, 'ended', '{}'::jsonb)",
        thread_id,
    )
    return thread_id


async def _connector(db) -> UUID:
    connector_id = uuid4()
    await db.execute(
        "INSERT INTO datasources (id, name, type) VALUES ($1, $2, 'postgresql')",
        connector_id,
        f"notes-{str(connector_id)[:8]}",
    )
    return connector_id


def _job_start(job_id, identity="dispatch-1", **changes) -> StartRecord:
    values = {
        "lane": "pinned",
        "start_kind": "start",
        "start_key": start_key(identity),
        "job_id": job_id,
    }
    values.update(changes)
    return StartRecord(**values)


def _session_start(thread_id, identity="attach-1", **changes) -> StartRecord:
    values = {
        "lane": "session_pinned",
        "start_kind": "attach",
        "start_key": start_key(identity),
        "thread_id": thread_id,
    }
    values.update(changes)
    return StartRecord(**values)


async def _count(db, **owner) -> int:
    ((column, value),) = owner.items()
    return await db.fetchval(
        f"SELECT count(*) FROM run_record_starts WHERE {column} = $1", value
    )


# --- The table ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_start_row_cannot_be_updated(db):
    job_id = await _job(db)
    assert await record_start(db, _job_start(job_id))

    with pytest.raises(asyncpg.PostgresError) as refused:
        await db.execute(
            "UPDATE run_record_starts SET lane = 'stateless' WHERE job_id = $1", job_id
        )
    assert refused.value.sqlstate == "55000"
    assert "immutable" in str(refused.value)
    # Even an update that changes nothing is refused.
    with pytest.raises(asyncpg.PostgresError):
        await db.execute(
            "UPDATE run_record_starts SET agent = agent WHERE job_id = $1", job_id
        )
    assert (await RunRecordStartsRepository(db.acquire).list_job_starts(job_id))[0][
        "lane"
    ] == "pinned"


@pytest.mark.asyncio
async def test_deleting_a_job_deletes_its_starts_and_nothing_else(db):
    job_id, other_job = await _job(db), await _job(db)
    thread_id = await _thread(db)
    assert await record_start(db, _job_start(job_id, "a"))
    assert await record_start(
        db, _job_start(job_id, "b", start_kind="resume", lane="pinned")
    )
    assert await record_start(db, _job_start(other_job, "a"))
    assert await record_start(db, _session_start(thread_id))

    await db.execute("DELETE FROM jobs WHERE id = $1", job_id)

    assert await _count(db, job_id=job_id) == 0
    assert await _count(db, job_id=other_job) == 1
    assert await _count(db, thread_id=thread_id) == 1


@pytest.mark.asyncio
async def test_deleting_a_thread_deletes_its_starts_and_nothing_else(db):
    thread_id, other_thread = await _thread(db), await _thread(db)
    job_id = await _job(db)
    assert await record_start(db, _session_start(thread_id, "attach"))
    assert await record_start(
        db,
        _session_start(thread_id, "turn", lane="session_stateless", start_kind="turn"),
    )
    assert await record_start(db, _session_start(other_thread))
    assert await record_start(db, _job_start(job_id))

    await db.execute("DELETE FROM threads WHERE id = $1", thread_id)

    assert await _count(db, thread_id=thread_id) == 0
    assert await _count(db, thread_id=other_thread) == 1
    assert await _count(db, job_id=job_id) == 1


@pytest.mark.asyncio
async def test_deleting_a_connector_touches_no_start(db):
    job_id = await _job(db)
    connector_id = await _connector(db)
    connectors = [{"connector_id": connector_id, "name": "notes", "delivered": True}]
    assert await record_start(db, _job_start(job_id, connectors=connectors))
    before = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)

    await db.execute("DELETE FROM datasources WHERE id = $1", connector_id)

    after = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert after == before
    assert after[0]["connectors"] == [
        {"connector_id": str(connector_id), "name": "notes", "delivered": True}
    ]


@pytest.mark.asyncio
async def test_a_repeated_start_key_is_ignored_per_owner(db):
    job_id, other_job = await _job(db), await _job(db)
    thread_id = await _thread(db)

    assert await record_start(db, _job_start(job_id, "claim"))
    # The same claim again (a retried write): no second row, not a failure.
    assert not await record_start(
        db, _job_start(job_id, "claim", agent={"pod_name": "different"})
    )
    # The same key belongs to another job's or a session's start freely.
    assert await record_start(db, _job_start(other_job, "claim"))
    assert await record_start(db, _session_start(thread_id, "claim"))
    assert not await record_start(db, _session_start(thread_id, "claim"))

    rows = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert len(rows) == 1 and rows[0]["agent"] == {}
    assert await _count(db, thread_id=thread_id) == 1
    assert starts.counters().get(WRITE_FAILED, 0) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("owner", "lane", "constraint"),
    [
        ("both", "pinned", "run_record_starts_owner_check"),
        ("none", "session_pinned", "run_record_starts_owner_check"),
        ("job", "session_pinned", "run_record_starts_lane_owner_check"),
        ("thread", "stateless", "run_record_starts_lane_owner_check"),
    ],
)
async def test_the_table_wants_one_owner_of_the_lanes_kind(db, owner, lane, constraint):
    job_id, thread_id = await _job(db), await _thread(db)
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await db.execute(
            "INSERT INTO run_record_starts (job_id, thread_id, lane, start_kind, start_key) "
            "VALUES ($1, $2, $3, 'start', $4)",
            job_id if owner in ("both", "job") else None,
            thread_id if owner in ("both", "thread") else None,
            lane,
            start_key("x"),
        )
    assert refused.value.constraint_name == constraint


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("column", "value", "constraint"),
    [
        ("lane", "officer", "run_record_starts_lane_check"),
        ("start_kind", "wake", "run_record_starts_start_kind_check"),
        (
            "start_key",
            "dispatch-authority-in-clear",
            "run_record_starts_start_key_check",
        ),
        ("delivery_path", "cached", "run_record_starts_delivery_path_check"),
    ],
)
async def test_the_table_refuses_values_outside_its_vocabulary(
    db, column, value, constraint
):
    job_id = await _job(db)
    row = {
        "lane": "pinned",
        "start_kind": "start",
        "start_key": start_key("x"),
        "delivery_path": "snapshot",
        column: value,
    }
    with pytest.raises(asyncpg.CheckViolationError) as refused:
        await db.execute(
            "INSERT INTO run_record_starts "
            "(job_id, lane, start_kind, start_key, delivery_path) "
            "VALUES ($1, $2, $3, $4, $5)",
            job_id,
            row["lane"],
            row["start_kind"],
            row["start_key"],
            row["delivery_path"],
        )
    assert refused.value.constraint_name == constraint


@pytest.mark.asyncio
async def test_the_table_wants_objects_and_arrays_where_the_record_has_them(db):
    job_id = await _job(db)
    for column, wrong in (("agent", "[]"), ("images", "{}"), ("delivered", '"x"')):
        with pytest.raises(asyncpg.CheckViolationError):
            await db.execute(
                "INSERT INTO run_record_starts "
                f"(job_id, lane, start_kind, start_key, {column}) "
                "VALUES ($1, 'pinned', 'start', $2, $3::jsonb)",
                job_id,
                start_key(column),
                wrong,
            )


# --- The writer -----------------------------------------------------------


@pytest.mark.asyncio
async def test_a_failed_insert_returns_false_and_is_counted(db, caplog):
    missing_job = uuid4()
    with caplog.at_level(logging.WARNING, logger=starts.__name__):
        written = await record_start(db, _job_start(missing_job))

    assert written is False
    assert starts.counters()[WRITE_FAILED] == 1
    assert await db.fetchval("SELECT count(*) FROM run_record_starts") == 0
    [line] = [r.getMessage() for r in caplog.records if r.name == starts.__name__]
    assert line.startswith(f"{WRITE_FAILED} job_id={missing_job}")
    assert "reason=write_error" in line
    assert "ForeignKeyViolationError" in line


@pytest.mark.asyncio
async def test_a_failed_insert_does_not_abort_the_callers_transaction(db):
    job_id = await _job(db)
    async with db.transaction_scope() as conn:
        assert not await record_start(db, _job_start(uuid4()))
        # The caller's transaction is still usable after the refused row.
        assert await conn.fetchval("SELECT id FROM jobs WHERE id = $1", job_id)
    assert starts.counters()[WRITE_FAILED] == 1


@pytest.mark.asyncio
async def test_the_writer_never_raises_when_the_database_is_gone(db):
    await db.close()
    assert not await record_start(db, _job_start(uuid4()))
    assert not await record_start(None, _job_start(uuid4()))
    assert starts.counters()[WRITE_FAILED] == 2
    await db.connect()


class _Odd:
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes",
    [
        {"lane": "officer"},
        {"start_kind": "wake"},
        {"delivery_path": "cached"},
        {"start_key": ""},
        {"start_key": "dispatch-authority-in-clear"},
        {"start_key": start_key("x").upper()},
        {"lane": "session_pinned"},
        {"thread_id": "00000000-0000-0000-0000-000000000001"},
        {"job_id": None},
        {"job_id": "not-a-uuid"},
        {"execution_generation": 0},
        {"execution_generation": True},
        {"execution_generation": "3"},
        {"execution_revision": 3},
        {"agent": []},
        {"images": {}},
        {"images": "sha256:abc"},
        {"connectors": [{"weight": float("nan")}]},
        {"connectors": [{"weight": Decimal("Infinity")}]},
        {"workspace": {"handle": _Odd()}},
        {"workspace": {"bytes": b"raw"}},
        {"network": {1: "tier"}},
    ],
)
async def test_the_writer_refuses_a_bad_row_before_the_database(db, changes):
    job_id = await _job(db)
    record = _job_start(**{"job_id": job_id, **changes})
    assert await record_start(db, record) is False
    assert starts.counters()[WRITE_FAILED] == 1
    assert await db.fetchval("SELECT count(*) FROM run_record_starts") == 0


@pytest.mark.asyncio
async def test_the_writer_refuses_what_is_not_a_start_record(db):
    assert await record_start(db, {"lane": "pinned"}) is False  # type: ignore[arg-type]
    assert starts.counters()[WRITE_FAILED] == 1


class _Source(Enum):
    OBSERVED = "observed"


@pytest.mark.asyncio
async def test_a_start_is_listed_with_every_column_and_its_json_decoded(db):
    job_id = await _job(db)
    execution_id = uuid4()
    seen = datetime(2026, 12, 3, 10, 0, 0, 123456, tzinfo=timezone(timedelta(hours=1)))
    record = StartRecord(
        lane="pinned",
        start_kind="start",
        start_key=start_key({"generation": 2, "token": "t"}),
        job_id=str(job_id),
        execution_id=execution_id,
        execution_generation=2,
        execution_revision="rev-2",
        delivery_path="snapshot",
        agent={
            "agent_id": uuid4(),
            "build_sha": "abc1234",
            "reported_by": "agents_row",
        },
        images=(
            {
                "role": "agent",
                "digest": "sha256:" + "a" * 64,
                "source": _Source.OBSERVED,
                "seen_at": seen,
            },
        ),
        orchestrator={"release": "0.5.0"},
        workspace={"backend": "k8s", "pvc_uid": uuid4()},
        network={"tier": "internet-only", "public_internet": True},
        delivered={"llm.provider": "openai", "llm.max_output_tokens": Decimal("8192")},
        model_routes=[{"slot": "llm", "model_updated_at": datetime(2026, 12, 1)}],
        connectors=[],
        capture_errors=[{"what": "vm_disk_digest", "why": "registry path"}],
    )
    assert await record_start(db, record)

    [row] = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert set(row) == set(COLUMNS)
    assert isinstance(row["id"], UUID)
    assert row["job_id"] == job_id and row["thread_id"] is None
    assert row["execution_id"] == execution_id
    assert row["execution_generation"] == 2
    assert row["execution_revision"] == "rev-2"
    assert row["delivery_path"] == "snapshot"
    assert row["start_key"] == start_key({"token": "t", "generation": 2})
    assert isinstance(row["started_at"], datetime) and row["started_at"].tzinfo
    assert row["agent"]["agent_id"] == str(record.agent["agent_id"])
    assert row["images"] == [
        {
            "role": "agent",
            "digest": "sha256:" + "a" * 64,
            "source": "observed",
            "seen_at": "2026-12-03T09:00:00.123456Z",
        }
    ]
    assert row["workspace"]["pvc_uid"] == str(record.workspace["pvc_uid"])
    assert row["network"] == {"tier": "internet-only", "public_internet": True}
    assert row["delivered"] == {
        "llm.provider": "openai",
        "llm.max_output_tokens": "8192",
    }
    assert row["model_routes"] == [
        {"slot": "llm", "model_updated_at": "2026-12-01T00:00:00.000000Z"}
    ]
    assert row["connectors"] == []
    assert row["capture_errors"] == [{"what": "vm_disk_digest", "why": "registry path"}]


@pytest.mark.asyncio
async def test_defaults_are_empty_parts(db):
    thread_id = await _thread(db)
    assert await record_start(db, _session_start(thread_id))
    [row] = await RunRecordStartsRepository(db.acquire).list_thread_starts(thread_id)
    assert row["delivery_path"] is None and row["execution_id"] is None
    assert [row[c] for c in ("agent", "orchestrator", "workspace", "network")] == [
        {},
        {},
        {},
        {},
    ]
    assert row["delivered"] == {}
    assert [row[c] for c in ("images", "model_routes", "connectors")] == [[], [], []]
    assert row["capture_errors"] == []


@pytest.mark.asyncio
async def test_starts_are_listed_in_start_order_per_work(db):
    job_id, thread_id = await _job(db), await _thread(db)
    for n in range(4):
        assert await record_start(
            db, _job_start(job_id, f"claim-{n}", start_kind="resume" if n else "start")
        )
    assert await record_start(db, _session_start(thread_id))

    rows = await RunRecordStartsRepository(db.acquire).list_job_starts(job_id)
    assert [r["start_key"] for r in rows] == [start_key(f"claim-{n}") for n in range(4)]
    assert [(r["started_at"], r["id"]) for r in rows] == sorted(
        (r["started_at"], r["id"]) for r in rows
    )
    # clock_timestamp(), not the transaction's start: each row its own time.
    assert len({r["started_at"] for r in rows}) == 4
    sessions = await RunRecordStartsRepository(db.acquire).list_thread_starts(thread_id)
    assert [r["thread_id"] for r in sessions] == [thread_id]
    assert await RunRecordStartsRepository(db.acquire).list_job_starts(uuid4()) == []


@pytest.mark.asyncio
async def test_coverage_starts_from_the_migration_else_the_first_row(db):
    repository = RunRecordStartsRepository(db.acquire)
    assert await repository.earliest_started_at() is None
    assert await repository.migration_applied_at() is None
    assert await repository.starts_recorded_from() is None

    job_id = await _job(db)
    assert await record_start(db, _job_start(job_id, "first"))
    assert await record_start(db, _job_start(job_id, "second"))
    rows = await repository.list_job_starts(job_id)
    assert await repository.earliest_started_at() == rows[0]["started_at"]
    # Without a ledger row (a database built from the schema snapshot).
    assert await repository.starts_recorded_from() == rows[0]["started_at"]

    applied = datetime(2026, 12, 4, 8, 0, tzinfo=timezone.utc)
    await db.execute(
        "INSERT INTO schema_migrations (filename, checksum, applied_at, execution_ms) "
        "VALUES ($1, 'x', $2, 1)",
        RUN_RECORD_STARTS_MIGRATION,
        applied,
    )
    assert await repository.migration_applied_at() == applied
    # The migration time wins: it does not move when the first job is deleted.
    assert await repository.starts_recorded_from() == applied
    await db.execute("DELETE FROM jobs WHERE id = $1", job_id)
    assert await repository.starts_recorded_from() == applied


@pytest.mark.asyncio
async def test_a_failed_migration_row_is_not_coverage(db):
    await db.execute(
        "INSERT INTO schema_migrations "
        "(filename, checksum, execution_ms, success) VALUES ($1, 'x', 1, FALSE)",
        RUN_RECORD_STARTS_MIGRATION,
    )
    assert await RunRecordStartsRepository(db.acquire).migration_applied_at() is None


# --- Pure ----------------------------------------------------------------------


def test_a_start_record_carries_every_written_column():
    assert {f.name for f in fields(StartRecord)} == set(WRITTEN_COLUMNS)
    assert set(COLUMNS) == set(WRITTEN_COLUMNS) | {"id", "started_at"}


def test_start_key_is_a_stable_digest_of_the_identity():
    assert start_key("lease") == hashlib.sha256(b"lease").hexdigest()
    assert start_key(17) == hashlib.sha256(b"17").hexdigest()
    token = uuid4()
    assert start_key(token) == hashlib.sha256(str(token).encode()).hexdigest()
    assert start_key({"b": 1, "a": [2, "x"]}) == start_key({"a": [2, "x"], "b": 1})
    assert start_key({"a": 1}) == hashlib.sha256(b'{"a":1}').hexdigest()
    assert start_key({"a": 1}) != start_key({"a": 2})


@pytest.mark.parametrize("identity", [None, "", {"a": float("nan")}, {"a": _Odd()}])
def test_start_key_never_raises_and_gives_nothing_for_no_identity(identity):
    assert start_key(identity) == ""


def test_a_start_record_is_frozen():
    record = _job_start(uuid4())
    with pytest.raises(AttributeError):
        record.lane = "stateless"  # type: ignore[misc]
