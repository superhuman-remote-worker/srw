"""The strict audit reader of the run record, on a real PostgreSQL 16.

Rows reach the store the way they do in production: through ``LLMArchiver``
over a real ``SyncAuditWriter``, into a database migrated by the real runner.
The reader must tell "no store", "store not readable" and "no rows" apart,
group a work's main calls into distinct (system message, tool list) pairs with
the date line masked, and stay on the ``(job_id, timestamp)`` index inside the
partitions after ``since``.

Skips cleanly without testcontainers[postgres] or a container runtime.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import asyncpg
import pytest

pytest.importorskip("testcontainers.postgres")

from langchain_core.messages import AIMessage, HumanMessage, SystemMessage  # noqa: E402

from agent.core.archiver import LLMArchiver  # noqa: E402
from agent.database.audit_writer import SyncAuditWriter  # noqa: E402
from orchestrator.database import audit_store as reader  # noqa: E402
from orchestrator.database.audit_store import (  # noqa: E402
    AuditReadError,
    AuditStore,
    AuditStoreOff,
    audit_read_since,
    mask_current_date,
)
from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.database.postgres import MIGRATIONS_AUDIT_DIR  # noqa: E402
from shared.runtime.llm.reasoning_chat import WIRE_ATTEMPTS_KEY  # noqa: E402

pytestmark = pytest.mark.asyncio
AUDIT_IMAGE = "postgres:16"

TOOLS_A = [
    {
        "type": "function",
        "function": {
            "name": "read_file",
            "description": "Read a file.",
            "parameters": {
                "type": "object",
                "properties": {"path": {"type": "string"}},
            },
        },
    }
]
TOOLS_B = TOOLS_A + [
    {
        "type": "function",
        "function": {
            "name": "write_file",
            "description": "Write a file.",
            "parameters": {
                "type": "object",
                "properties": {"path": {"type": "string"}},
            },
        },
    }
]
DAY_1 = "2026-12-03 (Thursday, UTC)"
DAY_2 = "2026-12-04 (Friday, UTC)"


def _swap_db(dsn: str, dbname: str) -> str:
    head, _, tail = dsn.rpartition("/")
    query = "?" + tail.split("?", 1)[1] if "?" in tail else ""
    return f"{head}/{dbname}{query}"


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(AUDIT_IMAGE)
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest.fixture
def audit_dsn(pg_dsn):
    """A fresh audit database, migrated by the real runner."""
    dbname = f"audit_rr_{uuid4().hex[:12]}"

    async def setup():
        admin = await asyncpg.connect(pg_dsn)
        try:
            await admin.execute(f'CREATE DATABASE "{dbname}"')
        finally:
            await admin.close()
        pool = await asyncpg.create_pool(
            _swap_db(pg_dsn, dbname), min_size=1, max_size=2
        )
        try:
            await run_migrations(pool, MIGRATIONS_AUDIT_DIR)
        finally:
            await pool.close()

    async def teardown():
        admin = await asyncpg.connect(pg_dsn)
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
        finally:
            await admin.close()

    asyncio.run(setup())
    yield _swap_db(pg_dsn, dbname)
    asyncio.run(teardown())


@pytest.fixture
def archiver(audit_dsn):
    writer = SyncAuditWriter(audit_dsn)
    yield LLMArchiver(writer=writer)
    writer.close()


async def _store(dsn: str) -> AuditStore:
    store = AuditStore(dsn)
    await store.connect()
    assert store.is_available and store.is_configured
    return store


def _system(day: str, body: str = "You are a careful worker.") -> SystemMessage:
    return SystemMessage(f"{body}\n\nCurrent date: {day}")


def _reply(
    returned: str = "deepseek-v4-flash-0928",
    finish: str = "tool_calls",
    wire: list | None = None,
) -> AIMessage:
    metadata = {"model_name": returned, "finish_reason": finish}
    if wire is not None:
        metadata[WIRE_ATTEMPTS_KEY] = wire
    return AIMessage("ok", response_metadata=metadata)


def _main(archiver, work, day=DAY_1, tools=TOOLS_A, **kwargs):
    rid = archiver.archive(
        work,
        kwargs.pop("agent_type", "universal"),
        [kwargs.pop("system", None) or _system(day), HumanMessage("go")],
        kwargs.pop("response", None) or _reply(),
        kwargs.pop("model", "deepseek-v4-flash"),
        tool_schemas=tools,
        **kwargs,
    )
    assert isinstance(rid, int) and rid > 0
    return rid


def _since() -> datetime:
    return audit_read_since(datetime.now(timezone.utc))


async def test_two_calls_differing_only_in_the_date_line_are_one_variant(
    audit_dsn, archiver
):
    work = str(uuid4())
    wire = [{"host": "llm", "params": {"model": "deepseek-v4-flash", "top_p": 0.9}}]
    first = _main(archiver, work, DAY_1, response=_reply(wire=wire))
    _main(archiver, work, DAY_2)

    store = await _store(audit_dsn)
    try:
        (variant,) = await store.list_main_input_variants_strict(work, since=_since())
    finally:
        await store.disconnect()

    assert variant["calls"] == 2
    assert variant["dates"] == [DAY_1, DAY_2]
    assert variant["system_message"] == (
        "You are a careful worker.\n\nCurrent date: <date>"
    )
    assert variant["tools"] == TOOLS_A
    assert variant["request_id"] == first
    assert variant["status"] == "ok"
    assert variant["model"] == "deepseek-v4-flash"
    assert variant["agent_type"] == "universal"
    assert variant["wire_params"] == {"model": "deepseek-v4-flash", "top_p": 0.9}
    assert variant["model_kwargs"] is None
    assert variant["first_at"] <= variant["last_at"]
    assert variant["first_at"].tzinfo is not None


async def test_a_changed_tool_list_is_a_second_variant(audit_dsn, archiver):
    work = str(uuid4())
    first = _main(archiver, work, tools=TOOLS_A)
    second = _main(archiver, work, tools=TOOLS_B)

    store = await _store(audit_dsn)
    try:
        variants = await store.list_main_input_variants_strict(work, since=_since())
    finally:
        await store.disconnect()

    assert [v["request_id"] for v in variants] == [first, second]
    assert [v["tools"] for v in variants] == [TOOLS_A, TOOLS_B]
    assert variants[0]["system_message"] == variants[1]["system_message"]


async def test_a_return_to_an_earlier_pair_counts_toward_that_pair(audit_dsn, archiver):
    work = str(uuid4())
    a_first = _main(archiver, work, tools=TOOLS_A)
    b_first = _main(archiver, work, tools=TOOLS_B)
    _main(archiver, work, DAY_2, tools=TOOLS_A)

    store = await _store(audit_dsn)
    try:
        a, b = await store.list_main_input_variants_strict(work, since=_since())
    finally:
        await store.disconnect()

    assert (a["request_id"], a["calls"], a["tools"]) == (a_first, 2, TOOLS_A)
    assert (b["request_id"], b["calls"], b["tools"]) == (b_first, 1, TOOLS_B)
    assert a["dates"] == [DAY_1, DAY_2]
    # A came back after B: its last call is the work's newest.
    assert a["last_at"] >= b["last_at"]


async def test_only_the_first_date_line_is_masked_like_the_loader_does(
    audit_dsn, archiver
):
    work = str(uuid4())
    texts = [
        # A session prompt: the product guide follows the date line, and a
        # later line that merely starts the same way is content.
        f"head\nCurrent date: {DAY_1}\nguide\nCurrent date: kept",
        f"head\nCurrent date: {DAY_2}\nguide\nCurrent date: kept",
        f"head\nCurrent date: {DAY_1}\nguide\nCurrent date: other",
        f"crlf\r\nCurrent date: {DAY_2}\r\nguide",
        f"indented\n Current date: {DAY_1}",
    ]
    for text in texts:
        _main(archiver, work, system=SystemMessage(text))

    store = await _store(audit_dsn)
    try:
        variants = await store.list_main_input_variants_strict(work, since=_since())
    finally:
        await store.disconnect()

    masked = [mask_current_date(text) for text in texts]
    assert [v["system_message"] for v in variants] == [
        masked[0][0],
        masked[2][0],
        masked[3][0],
        masked[4][0],
    ]
    assert [v["calls"] for v in variants] == [2, 1, 1, 1]
    assert [v["dates"] for v in variants] == [[DAY_1, DAY_2], [DAY_1], [DAY_2], []]
    assert masked[3] == ("crlf\r\nCurrent date: <date>\nguide", DAY_2)
    assert masked[4] == (texts[4], None)


async def test_error_and_rejected_calls_are_counted(audit_dsn, archiver):
    work = str(uuid4())
    error_id = archiver.archive_error(
        work,
        "universal",
        [_system(DAY_1), HumanMessage("go")],
        "deepseek-v4-flash",
        "upstream 502",
        "APIStatusError",
        tool_schemas=TOOLS_A,
    )
    _main(archiver, work)
    _main(archiver, work, rejected="empty_reply_guard", response=_reply(finish="stop"))
    archiver.archive(
        work,
        "universal",
        [HumanMessage("summarise")],
        AIMessage("short", response_metadata={"model_name": "aux-model"}),
        "aux-model",
        call_type="summarization",
    )
    archiver.archive_error(
        work,
        "memory",
        [HumanMessage("extract")],
        "aux-model",
        "timeout",
        "TimeoutError",
        call_type="memory_extraction",
    )

    store = await _store(audit_dsn)
    try:
        everything = await store.read_model_inputs_strict(work, since=_since())
        calls = await store.count_llm_calls_strict(work, since=_since())
        returned = await store.list_returned_models_strict(work, since=_since())
    finally:
        await store.disconnect()

    assert calls == everything["calls"]
    assert calls == {
        "total": 5,
        "by_call_type": {
            "main": {"total": 3, "ok": 1, "error": 1, "rejected": 1},
            "memory_extraction": {"total": 1, "ok": 0, "error": 1, "rejected": 0},
            "summarization": {"total": 1, "ok": 1, "error": 0, "rejected": 0},
        },
        "by_status": {"ok": 2, "error": 2, "rejected": 1},
        "replayed": 0,
    }
    # A failed try has no reply; the rejected one was answered and billed.
    assert returned == {
        "models": [
            {
                "requested": "deepseek-v4-flash",
                "returned": "deepseek-v4-flash-0928",
                "calls": 2,
            }
        ],
        "finish_reasons": [
            {"finish_reason": "tool_calls", "calls": 1},
            {"finish_reason": "stop", "calls": 1},
        ],
    }
    assert everything["returned_models"] == returned["models"]
    assert everything["finish_reasons"] == returned["finish_reasons"]
    # The failed try sent the same inputs as its retry: one variant, first
    # seen on the failed try.
    (variant,) = everything["main"]
    assert (variant["request_id"], variant["status"]) == (error_id, "error")
    assert variant["calls"] == 3
    assert everything["has_rows"] is True


async def test_receipts_are_summed_and_a_missing_one_is_unknown(audit_dsn, archiver):
    work = str(uuid4())
    _main(archiver, work)
    archiver.close_job_record(work, "universal", flush_timeout_s=0.1)
    _main(archiver, work)
    _main(archiver, work)
    archiver.close_job_record(work, "universal", flush_timeout_s=0.1)
    silent = str(uuid4())
    _main(archiver, silent)

    store = await _store(audit_dsn)
    try:
        receipts = await store.read_audit_receipts_strict(work, since=_since())
        none = await store.read_audit_receipts_strict(silent, since=_since())
    finally:
        await store.disconnect()

    assert receipts["state"] == "complete" and receipts["complete"] is True
    first, second = receipts["pieces"]
    assert first["receipt"]["rows"]["llm"]["written"] == 1
    assert second["receipt"]["rows"]["llm"]["written"] == 2
    assert first["agent_type"] == "universal" and first["closed_at"]
    assert receipts["totals"]["rows"]["llm"] == {
        "written": 3,
        "replayed": 0,
        "dropped": 0,
    }
    assert receipts["totals"]["rows"]["chat"]["written"] == 3
    assert (receipts["totals"]["dropped"], receipts["totals"]["spooled"]) == (0, 0)

    assert none == {"state": "unknown", "complete": None, "pieces": [], "totals": None}


async def test_a_dropped_row_makes_the_record_incomplete(audit_dsn, archiver):
    work = str(uuid4())
    _main(archiver, work)
    # The store refuses a row without a model (NOT NULL): dropped, not retried.
    archiver.archive(work, "universal", [HumanMessage("x")], _reply(), None)
    archiver.close_job_record(work, "universal", flush_timeout_s=0.1)

    store = await _store(audit_dsn)
    try:
        receipts = await store.read_audit_receipts_strict(work, since=_since())
    finally:
        await store.disconnect()

    assert receipts["state"] == "incomplete" and receipts["complete"] is False
    assert receipts["totals"]["dropped"] == 1
    assert receipts["totals"]["rows"]["llm"] == {
        "written": 1,
        "replayed": 0,
        "dropped": 1,
    }


async def test_a_session_reads_under_its_thread_id(audit_dsn, archiver):
    thread = str(uuid4())
    for day in (DAY_1, DAY_2):
        archiver.archive(
            thread,
            "persistent",
            [
                SystemMessage(f"You are the assistant.\nCurrent date: {day}\nGuide."),
                HumanMessage("hi"),
            ],
            _reply(finish="stop"),
            "deepseek-v4-flash",
            metadata={"thread_id": thread},
        )

    store = await _store(audit_dsn)
    try:
        everything = await store.read_model_inputs_strict(thread, since=_since())
    finally:
        await store.disconnect()

    (variant,) = everything["main"]
    assert variant["system_message"] == (
        "You are the assistant.\nCurrent date: <date>\nGuide."
    )
    assert variant["dates"] == [DAY_1, DAY_2]
    # Session rows archived before they carried tool schemas have none.
    assert variant["tools"] is None
    assert variant["agent_type"] == "persistent"
    assert everything["calls"]["by_call_type"]["main"]["total"] == 2
    assert everything["receipts"]["state"] == "unknown"


async def test_each_subagent_is_read_from_its_first_call(audit_dsn, archiver):
    work = str(uuid4())
    _main(archiver, work)

    def child(subagent_id, day, tools=None, **extra):
        return archiver.archive(
            work,
            "universal",
            [_system(day, body=f"You are {subagent_id}."), HumanMessage("task")],
            _reply(),
            "child-model",
            call_type="subagent",
            tool_schemas=tools,
            auxiliary_metadata={
                "subagent_id": subagent_id,
                "subagent_handle": f"{subagent_id}-1",
                "subagent_type": "researcher",
                **extra,
            },
        )

    s1_first = child("s1", DAY_1)
    child("s1", DAY_2)
    s2_first = child("s2", DAY_1, tools=TOOLS_B)

    store = await _store(audit_dsn)
    try:
        s1, s2 = await store.list_subagent_inputs_strict(work, since=_since())
    finally:
        await store.disconnect()

    assert (s1["subagent_id"], s1["request_id"], s1["calls"]) == ("s1", s1_first, 2)
    assert s1["system_message"] == "You are s1.\n\nCurrent date: <date>"
    assert s1["date"] == DAY_1
    assert (s1["subagent_type"], s1["subagent_handle"]) == ("researcher", "s1-1")
    assert s1["model"] == "child-model" and s1["tools"] is None
    assert (s2["subagent_id"], s2["request_id"], s2["calls"]) == ("s2", s2_first, 1)
    assert s2["tools"] == TOOLS_B


async def test_a_work_without_rows_reads_empty(audit_dsn):
    store = await _store(audit_dsn)
    try:
        everything = await store.read_model_inputs_strict(uuid4(), since=_since())
    finally:
        await store.disconnect()

    assert everything == {
        "has_rows": False,
        "main": [],
        "subagents": [],
        "returned_models": [],
        "finish_reasons": [],
        "calls": {
            "total": 0,
            "by_call_type": {},
            "by_status": {"ok": 0, "error": 0, "rejected": 0},
            "replayed": 0,
        },
        "receipts": {
            "state": "unknown",
            "complete": None,
            "pieces": [],
            "totals": None,
        },
    }


async def test_no_configured_store_is_off(monkeypatch):
    for name in ("AUDIT_POSTGRES_USER", "AUDIT_POSTGRES_PASSWORD", "AUDIT_DB_URL"):
        monkeypatch.delenv(name, raising=False)
    store = AuditStore(dsn=None)
    await store.connect()

    assert store.is_configured is False and store.is_available is False
    for read in (
        store.read_model_inputs_strict,
        store.list_main_input_variants_strict,
        store.list_subagent_inputs_strict,
        store.list_returned_models_strict,
        store.count_llm_calls_strict,
        store.read_audit_receipts_strict,
    ):
        with pytest.raises(AuditStoreOff):
            await read(uuid4(), since=None)


async def test_an_unreachable_store_raises():
    # Nothing listens on port 1: configured, but down since startup.
    store = AuditStore("postgresql://srw:secret@127.0.0.1:1/srw_audit")
    await store.connect()

    assert store.is_configured is True and store.is_available is False
    with pytest.raises(AuditReadError):
        await store.read_model_inputs_strict(uuid4(), since=_since())
    with pytest.raises(AuditReadError):
        await store.read_audit_receipts_strict(uuid4(), since=_since())


async def test_a_failing_query_raises_instead_of_reading_empty(pg_dsn):
    # The maintenance database answers but holds no audit tables.
    store = await _store(pg_dsn)
    try:
        with pytest.raises(AuditReadError) as raised:
            await store.read_model_inputs_strict(uuid4(), since=_since())
        assert isinstance(raised.value.__cause__, asyncpg.UndefinedTableError)
        with pytest.raises(AuditReadError):
            await store.count_llm_calls_strict(uuid4(), since=_since())
        # The lenient reader the debug views use reads the same failure as
        # "no requests"; the record must never use it.
        assert (await store.list_llm_requests(str(uuid4())))["entries"] == []
    finally:
        await store.disconnect()


async def test_a_non_uuid_work_id_is_the_callers_error(audit_dsn):
    store = await _store(audit_dsn)
    try:
        with pytest.raises(ValueError):
            await store.read_model_inputs_strict("not-a-job", since=None)
    finally:
        await store.disconnect()


def _plan_nodes(plan) -> list[dict]:
    nodes, stack = [], [plan[0]["Plan"]]
    while stack:
        node = stack.pop()
        nodes.append(node)
        stack.extend(node.get("Plans", []))
    return nodes


async def test_since_skips_older_partitions_and_reads_stay_on_the_indexes(
    audit_dsn, archiver
):
    work = str(uuid4())
    async with _admin(audit_dsn) as conn:
        await conn.execute(
            "CREATE TABLE llm_requests_p2020_01 PARTITION OF llm_requests "
            "FOR VALUES FROM ('2020-01-01') TO ('2020-02-01')"
        )
        await conn.execute(
            "CREATE TABLE agent_audit_p2020_01 PARTITION OF agent_audit "
            "FOR VALUES FROM ('2020-01-01') TO ('2020-02-01')"
        )
    archiver._writer.insert_llm_request(
        {
            "job_id": work,
            "agent_type": "universal",
            "call_type": "main",
            "model": "old-model",
            "iteration": 1,
            "timestamp": datetime(2020, 1, 15, tzinfo=timezone.utc),
            "latency_ms": 1,
            "request": {"messages": [{"role": "system", "content": "old"}]},
            "response": {},
            "metadata": None,
            "auxiliary_metadata": None,
            "metrics": {},
        }
    )
    _main(archiver, work)

    store = await _store(audit_dsn)
    try:
        bounded = await store.list_main_input_variants_strict(work, since=_since())
        unbounded = await store.list_main_input_variants_strict(work, since=None)
    finally:
        await store.disconnect()
    assert [v["model"] for v in bounded] == ["deepseek-v4-flash"]
    assert [v["model"] for v in unbounded] == ["old-model", "deepseek-v4-flash"]

    since = _since()
    bounded_sql = {
        "llm_requests": [
            reader._MAIN_VARIANTS_SQL,
            reader._SUBAGENT_FIRSTS_SQL,
            reader._RETURNED_MODELS_SQL,
            reader._CALL_COUNTS_SQL,
        ],
        "agent_audit": [reader._RECEIPTS_SQL],
    }
    async with _admin(audit_dsn) as conn:
        await conn.execute("SET enable_seqscan = off")
        for table, statements in bounded_sql.items():
            column = 'a."timestamp"' if table == "agent_audit" else 'r."timestamp"'
            for sql in statements:
                text = sql.format(since=reader._since_sql(column, True))
                nodes = _plan_nodes(
                    json.loads(
                        await conn.fetchval(
                            "EXPLAIN (FORMAT JSON) " + text, uuid4(), since
                        )
                    )
                )
                relations = {n["Relation Name"] for n in nodes if "Relation Name" in n}
                assert f"{table}_p2020_01" not in relations, text
                assert relations and all(
                    name.startswith(f"{table}_p") for name in relations
                )
                # Indexable as written: with sequential scans priced out, every
                # partition is read through an index.
                assert not [n for n in nodes if n["Node Type"] == "Seq Scan"], text
        # Fetching chosen rows by id touches only the partition of their time.
        rows_plan = _plan_nodes(
            json.loads(
                await conn.fetchval(
                    "EXPLAIN (FORMAT JSON) " + reader._REQUEST_ROWS_SQL,
                    uuid4(),
                    [1],
                    [since],
                )
            )
        )
        relations = {n["Relation Name"] for n in rows_plan if "Relation Name" in n}
        assert len(relations) == 1 and "llm_requests_p2020_01" not in relations
        assert not [n for n in rows_plan if n["Node Type"] == "Seq Scan"]


class _admin:
    """A plain connection to the audit database, outside the reader."""

    def __init__(self, dsn: str):
        self._dsn = dsn

    async def __aenter__(self) -> asyncpg.Connection:
        self._conn = await asyncpg.connect(self._dsn)
        return self._conn

    async def __aexit__(self, *exc) -> None:
        await self._conn.close()


async def test_the_date_mask_follows_the_loader():
    from shared.runtime.core import loader

    assert reader.CURRENT_DATE_PREFIX == loader._CURRENT_DATE_PREFIX
    stamped = loader.with_current_date("You are a worker.")
    masked, date = mask_current_date(stamped)
    assert masked == "You are a worker.\n\n" + reader.CURRENT_DATE_MASK
    assert loader.current_date_line() == f"{reader.CURRENT_DATE_PREFIX} {date}"
    # Re-stamping on another day changes nothing the mask keeps.
    assert mask_current_date(loader.with_current_date(masked))[0] == masked


async def test_the_read_window_starts_before_the_work():
    created = datetime(2026, 12, 1, 0, 10, tzinfo=timezone.utc)
    assert audit_read_since(created) == created - timedelta(hours=1)
    naive = datetime(2026, 12, 1, 0, 10)
    assert audit_read_since(naive) == created - timedelta(hours=1)


async def test_the_audit_table_comments_promise_no_retention_window():
    from pathlib import Path

    snapshot = (
        Path(__file__).resolve().parents[1]
        / "src/orchestrator/database/audit_schema_current.sql"
    ).read_text()
    comments = {
        match.group(1): match.group(2)
        for match in re.finditer(
            r"^COMMENT ON (?:TABLE|COLUMN) public\.(\S+) IS '(.*)';$",
            snapshot,
            re.MULTILINE,
        )
    }
    # Nothing deletes audit rows on a timer (retire_partitions is a no-op).
    for name in ("llm_requests", "agent_audit", "chat_history"):
        assert "Nothing deletes rows automatically" in comments[name]
    assert not [
        name
        for name, text in comments.items()
        if re.search(r"\d+-day|\d+d\b|ages out", text)
    ]
    # What the run record reads is named where a reader of the schema looks.
    assert "read_model_inputs_strict" in comments["llm_requests"]
    for step_type in ("audit_receipt", "claim_timing"):
        assert step_type in comments["agent_audit.step_type"]
    for call_type in ("main", "subagent", "knowledge_assembly", "image_generation"):
        assert call_type in comments["llm_requests.call_type"]
    assert '"persistent"' in comments["llm_requests.agent_type"]
