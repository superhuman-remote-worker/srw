"""Real-Postgres parity tests for AuditStore (PR3).

Seeds rows via SyncAuditWriter, reads them back through AuditStore, and asserts
the load-bearing translations: the pre/post logical-row stitch, global
step_number preserved under FilterCategory, the single-query version, and
list_llm_requests surfacing token_usage + the status/call_type filters.

Skips cleanly without testcontainers[postgres] or a container runtime.
"""

from __future__ import annotations

import asyncio
import re
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import asyncpg
import pytest

pytest.importorskip("testcontainers.postgres")

from orchestrator.application import background_tasks  # noqa: E402
from orchestrator.database.audit_store import (  # noqa: E402
    AuditReadError,
    AuditStore,
    connect_when_reachable,
)
from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.database.postgres import (  # noqa: E402
    MIGRATIONS_AUDIT_DIR,
    PostgresDB,
)
from agent.database.audit_writer import SyncAuditWriter  # noqa: E402

pytestmark = pytest.mark.asyncio
AUDIT_IMAGE = "postgres:16"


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


def _seed(dsn: str) -> dict:
    """Seed a known fixture set via the real writer. Returns ids/job."""
    now = datetime.now(timezone.utc)
    iso = now.isoformat().replace("+00:00", "Z")
    job = str(uuid4())
    w = SyncAuditWriter(dsn)
    rid_main = w.insert_llm_request(
        {
            "job_id": job,
            "agent_type": "universal",
            "call_type": "main",
            "model": "gpt",
            "iteration": 2,
            "timestamp": now,
            "latency_ms": 11,
            "request": {"messages": [], "message_count": 0},
            "response": {"content": "yo", "tool_calls": [{"name": "read_file"}]},
            "metadata": None,
            "auxiliary_metadata": None,
            "metrics": {"token_usage": {"total_tokens": 9}},
        }
    )
    w.insert_llm_request(
        {
            "job_id": job,
            "agent_type": "memory",
            "call_type": "auxiliary",
            "model": "aux",
            "iteration": None,
            "timestamp": now,
            "latency_ms": 1,
            "request": {"messages": [], "message_count": 0},
            "response": {},
            "metadata": {
                "status": "error",
                "error": {"type": "TimeoutError", "message": "boom"},
            },
            "auxiliary_metadata": None,
            "metrics": {"token_usage": {}},
        }
    )
    # codex/Responses-API shape: token_usage empty, counts only in the
    # LangChain-normalized usage_metadata (job c3fc9128 regression).
    w.insert_llm_request(
        {
            "job_id": job,
            "agent_type": "universal",
            "call_type": "codex",
            "model": "gpt-5.6-sol",
            "iteration": 3,
            "timestamp": now,
            "latency_ms": 5,
            "request": {"messages": [], "message_count": 0},
            "response": {"content": "hi", "tool_calls": []},
            "metadata": None,
            "auxiliary_metadata": None,
            "metrics": {
                "token_usage": {},
                "usage_metadata": {
                    "input_tokens": 15869,
                    "output_tokens": 461,
                    "total_tokens": 16330,
                    "input_token_details": {"cache_read": 0},
                    "output_token_details": {"reasoning": 89},
                },
            },
        }
    )
    # tool pre/post (stitch target)
    tpre = w.insert_audit_pre(
        {
            "job_id": job,
            "agent_type": "u",
            "iteration": 2,
            "step_type": "tool",
            "node_name": "tools",
            "phase": "tactical",
            "phase_number": 2,
            "timestamp": now,
            "latency_ms": None,
            "payload": {
                "tool": {"name": "read_file", "arguments": {"path": "/x"}},
                "started_at": iso,
            },
            "metadata": None,
        }
    )
    w.insert_audit_post(
        tpre,
        {"tool": {"result_preview": "done", "success": True}, "completed_at": iso},
        40,
        None,
    )
    # llm pre (no post)
    w.insert_audit_pre(
        {
            "job_id": job,
            "agent_type": "u",
            "iteration": 2,
            "step_type": "llm",
            "node_name": "execute",
            "phase": None,
            "phase_number": None,
            "timestamp": now,
            "latency_ms": None,
            "payload": {"llm": {"model": "gpt"}},
            "metadata": None,
        }
    )
    # error step
    w.insert_audit_pre(
        {
            "job_id": job,
            "agent_type": "u",
            "iteration": 2,
            "step_type": "error",
            "node_name": "execute",
            "phase": None,
            "phase_number": None,
            "timestamp": now,
            "latency_ms": None,
            "payload": {"error": {"message": "x"}},
            "metadata": None,
        }
    )
    w.close()
    return {"job": job, "rid_main": rid_main}


@pytest.fixture
def seeded(pg_dsn):
    dbname = f"audit_r_{uuid4().hex[:12]}"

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
    dsn = _swap_db(pg_dsn, dbname)
    info = _seed(dsn)
    info["dsn"] = dsn
    yield info
    asyncio.run(teardown())


async def _store(dsn) -> AuditStore:
    s = AuditStore(dsn)
    await s.connect()
    assert s.is_available
    return s


async def test_logical_row_stitch(seeded):
    s = await _store(seeded["dsn"])
    try:
        res = await s.get_job_audit(seeded["job"])
        assert res["total"] == 3  # 3 pre rows (tool, llm, error); post is not counted
        tool = next(
            e for e in res["entries"] if e.get("tool", {}).get("name") == "read_file"
        )
        # pre fields + post delta merged into one logical row
        assert tool["tool"]["name"] == "read_file"
        assert tool["tool"]["result_preview"] == "done"
        assert tool["tool"]["success"] is True
        assert tool["latency_ms"] == 40  # coalesced from post
        assert tool["started_at"].endswith("Z")
    finally:
        await s.disconnect()


async def test_strict_audit_counts_report_authoritative_pre_rows(seeded):
    s = await _store(seeded["dsn"])
    try:
        missing = str(uuid4())
        counts = await s.get_audit_counts_strict([seeded["job"], missing])
        assert counts == {seeded["job"]: 3, missing: 0}
    finally:
        await s.disconnect()


async def test_lean_projection_drops_metadata_and_heavy_subkeys(seeded):
    # Seed fat rows: boot metadata + heavy tool `arguments`/`state`, and a long
    # error traceback. The lean projection must strip all of these.
    now = datetime.now(timezone.utc)
    iso = now.isoformat().replace("+00:00", "Z")
    w = SyncAuditWriter(seeded["dsn"])
    w.insert_audit_pre(
        {
            "job_id": seeded["job"],
            "agent_type": "u",
            "iteration": 9,
            "step_type": "tool",
            "node_name": "tools",
            "phase": "tactical",
            "phase_number": 2,
            "timestamp": now,
            "latency_ms": None,
            "payload": {
                "tool": {
                    "name": "write_file",
                    "arguments": {"path": "/big", "content": "A" * 5000},
                },
                "state": {"message_count": 7},
                "started_at": iso,
            },
            "metadata": {
                "description": "d",
                "project_id": "p",
                "resolved_config": {"blob": "Z" * 5000},
            },
        }
    )
    w.insert_audit_pre(
        {
            "job_id": seeded["job"],
            "agent_type": "u",
            "iteration": 9,
            "step_type": "error",
            "node_name": "execute",
            "phase": None,
            "phase_number": None,
            "timestamp": now,
            "latency_ms": None,
            "payload": {
                "error": {"type": "Boom", "message": "kaboom", "traceback": "T" * 3000}
            },
            "metadata": None,
        }
    )
    w.close()

    s = await _store(seeded["dsn"])
    try:
        fat = await s.get_job_audit(seeded["job"], lean=False)
        lean = await s.get_job_audit(seeded["job"], lean=True)
        assert fat["total"] == lean["total"]  # same logical rows either way

        def pick(res, key, val):
            return next(
                e
                for e in res["entries"]
                if e.get(key, {}).get("name" if key == "tool" else "type") == val
            )

        wf_fat = pick(fat, "tool", "write_file")
        wf_lean = pick(lean, "tool", "write_file")
        err_lean = pick(lean, "error", "Boom")

        # Fat keeps boot metadata + heavy sub-keys.
        assert wf_fat["metadata"]["resolved_config"]
        assert wf_fat["tool"]["arguments"]["content"]
        assert wf_fat["state"]["message_count"] == 7

        # Lean drops metadata entirely + the expand-only heavy sub-keys, but keeps
        # the render fields (tool name, step_number, timestamp).
        assert "metadata" not in wf_lean
        assert "arguments" not in wf_lean["tool"]
        assert "state" not in wf_lean
        assert wf_lean["tool"]["name"] == "write_file"
        assert wf_lean["step_number"] == wf_fat["step_number"]
        # Error traceback stripped; type/message (rendered) kept.
        assert "traceback" not in err_lean["error"]
        assert err_lean["error"]["message"] == "kaboom"
    finally:
        await s.disconnect()


async def test_get_audit_step_returns_full_row(seeded):
    s = await _store(seeded["dsn"])
    try:
        listing = await s.get_job_audit(seeded["job"])
        first = listing["entries"][0]
        detail = await s.get_audit_step(seeded["job"], first["id"])
        assert detail is not None
        assert detail["id"] == first["id"]
        assert detail["step_number"] == first["step_number"]
        # Unknown id → None (not an exception).
        assert await s.get_audit_step(seeded["job"], 999999999) is None
    finally:
        await s.disconnect()


async def test_step_number_global_under_filter(seeded):
    s = await _store(seeded["dsn"])
    try:
        full = await s.get_job_audit(seeded["job"])
        assert [e["step_number"] for e in full["entries"]] == [1, 2, 3]
        # Filtering must NOT renumber: the tool row keeps its global step_number 1.
        tools = await s.get_job_audit(seeded["job"], filter_category="tools")
        assert [e["step_number"] for e in tools["entries"]] == [1]
        errors = await s.get_job_audit(seeded["job"], filter_category="errors")
        assert [e["step_number"] for e in errors["entries"]] == [3]
    finally:
        await s.disconnect()


async def test_version_counts_logical(seeded):
    s = await _store(seeded["dsn"])
    try:
        ver = await s.get_job_version(seeded["job"])
        assert ver["auditEntryCount"] == 3  # pre rows only
        assert ver["graphDeltaCount"] == 0
        assert isinstance(ver["version"], int)
        # Empty job -> None.
        assert await s.get_job_version(str(uuid4())) is None
    finally:
        await s.disconnect()


def _pre_row(job_id: str, step_type: str, timestamp: datetime) -> dict:
    return {
        "job_id": job_id,
        "agent_type": "worker",
        "iteration": 1,
        "step_type": step_type,
        "node_name": "n",
        "timestamp": timestamp,
        "payload": {},
    }


async def test_last_activity_is_newest_timestamp_not_newest_row(seeded):
    """Job 3677b309: a lease's ``claim_timing`` row is inserted when the lease
    ends but stamped with its claim time, so the newest row by id is not the
    newest step. ``end`` (and the version's ``lastUpdate``) must be the newest
    step; ``start`` stays the first-inserted row."""
    job_id = str(uuid4())
    now = datetime.now(timezone.utc).replace(microsecond=0)
    first_step = now - timedelta(minutes=5)
    last_step = now - timedelta(seconds=20)
    writer = SyncAuditWriter(seeded["dsn"])
    try:
        writer.insert_audit_pre(_pre_row(job_id, "llm", first_step))
        writer.insert_audit_pre(_pre_row(job_id, "tool", now - timedelta(minutes=2)))
        writer.insert_audit_pre(_pre_row(job_id, "tool", last_step))
        # Record-keeping rows inserted last, stamped earlier.
        writer.insert_audit_pre(
            _pre_row(job_id, "audit_receipt", now - timedelta(minutes=1))
        )
        writer.insert_audit_pre(
            _pre_row(job_id, "claim_timing", now - timedelta(minutes=4))
        )
    finally:
        writer.close()

    store = await _store(seeded["dsn"])
    try:
        time_range = await store.get_audit_time_range(job_id)
        version = await store.get_job_version(job_id)
        assert await store.get_audit_time_range(str(uuid4())) is None
    finally:
        await store.disconnect()

    def _iso(value: datetime) -> str:
        return value.strftime("%Y-%m-%dT%H:%M:%S.000Z")

    assert time_range == {"start": _iso(first_step), "end": _iso(last_step)}
    assert version["lastUpdate"] == _iso(last_step)


async def test_last_activity_never_later_than_database_clock(seeded):
    """Pre rows carry the agent's clock; one running ahead must not report
    activity in the future."""
    job_id = str(uuid4())
    before = datetime.now(timezone.utc)
    writer = SyncAuditWriter(seeded["dsn"])
    try:
        writer.insert_audit_pre(_pre_row(job_id, "tool", before + timedelta(hours=1)))
    finally:
        writer.close()

    store = await _store(seeded["dsn"])
    try:
        time_range = await store.get_audit_time_range(job_id)
    finally:
        await store.disconnect()
    after = datetime.now(timezone.utc)

    end = datetime.fromisoformat(time_range["end"].replace("Z", "+00:00"))
    assert before <= end <= after


async def test_list_llm_requests_token_usage_and_status(seeded):
    s = await _store(seeded["dsn"])
    try:
        lst = await s.list_llm_requests(seeded["job"])
        assert lst["total"] == 3
        main = next(e for e in lst["entries"] if e["call_type"] == "main")
        assert main["token_usage"] == {"total_tokens": 9}  # surfaced from metrics
        assert main["tool_calls"] == [{"name": "read_file"}]
        # Responses-API row: empty token_usage falls back to the normalized
        # usage_metadata, re-keyed to the Chat Completions names the formatter
        # and Cockpit debug view read.
        codex = next(e for e in lst["entries"] if e["call_type"] == "codex")
        assert codex["token_usage"] == {
            "prompt_tokens": 15869,
            "completion_tokens": 461,
            "total_tokens": 16330,
        }
        # status filter reads from metadata (where archive_error folds it).
        errs = await s.list_llm_requests(seeded["job"], status="error")
        assert errs["total"] == 1
        assert errs["entries"][0]["error"]["type"] == "TimeoutError"
    finally:
        await s.disconnect()


async def test_list_claim_timings_returns_payloads_in_claim_time_order(seeded):
    job_id = str(uuid4())
    now = datetime.now(timezone.utc)
    writer = SyncAuditWriter(seeded["dsn"])
    try:
        for timestamp, outcome in (
            (now, "terminal:completed"),
            (now - timedelta(seconds=30), "rotated"),
        ):
            writer.insert_audit_pre(
                {
                    "job_id": job_id,
                    "agent_type": "worker",
                    "iteration": 1,
                    "step_type": "claim_timing",
                    "node_name": "worker_claim",
                    "timestamp": timestamp,
                    "payload": {
                        "claimed_at": timestamp.isoformat(),
                        "outcome": outcome,
                    },
                }
            )
    finally:
        writer.close()

    store = await _store(seeded["dsn"])
    try:
        rows = await store.list_claim_timings(job_id)
    finally:
        await store.disconnect()

    assert [row["payload"]["outcome"] for row in rows] == [
        "rotated",
        "terminal:completed",
    ]
    assert all(row["timestamp"].endswith("Z") for row in rows)


async def test_get_request_and_non_uuid(seeded):
    s = await _store(seeded["dsn"])
    try:
        req = await s.get_request(seeded["rid_main"])
        assert req["id"] == seeded["rid_main"] and req["call_type"] == "main"
        assert await s.get_request("not-a-number") is None  # str route param parity
        assert await s.get_request(999999) is None
        # Non-UUID job_id must degrade to empty, never 500.
        bad = await s.get_job_audit("not-a-uuid")
        assert bad["total"] == 0 and bad["entries"] == []
        # Neither does a number past bigint: it names no row.
        beyond = 2**63
        assert await s.get_request(str(beyond)) is None
        assert await s.get_audit_step(seeded["job"], beyond) is None
        assert await s.get_chat_entry(seeded["job"], beyond) is None
        assert (await s.get_job_audit(seeded["job"], offset=beyond))["entries"] == []
    finally:
        await s.disconnect()


async def test_a_failed_read_is_not_an_empty_trail(pg_dsn):
    """This database has no audit tables, so every query fails."""
    job = str(uuid4())
    s = await _store(pg_dsn)
    try:
        for read in (
            lambda: s.get_job_audit(job),
            lambda: s.get_audit_step(job, 1),
            lambda: s.get_chat_history(job),
            lambda: s.get_chat_entry(job, 1),
            lambda: s.get_request(1),
            lambda: s.list_llm_requests(job),
        ):
            with pytest.raises(AuditReadError):
                await read()
        # What only decorates another answer still degrades.
        assert await s.get_audit_count(job) == 0
        assert await s.get_audit_counts([job]) == {job: 0}
        assert await s.get_audit_time_range(job) is None
    finally:
        await s.disconnect()


def _chat_row(job_id: str, n: int, timestamp: datetime) -> dict:
    return {
        "job_id": job_id,
        "agent_type": "worker",
        "iteration": n,
        "model": "m",
        "timestamp": timestamp,
        "latency_ms": 1,
        "phase": None,
        "phase_number": None,
        "request_id": None,
        "inputs": [{"type": "human", "content": f"q{n}", "content_preview": f"q{n}"}],
        "response": {
            "content": f"a{n}",
            "content_preview": f"a{n}",
            "has_tool_calls": False,
        },
        "reasoning": None,
    }


async def test_audit_keyset_pages_never_repeat_or_skip_while_the_job_writes(seeded):
    """Newest-first with a second page loaded while the job still writes.

    Under an offset the second page starts further back than the reader's
    place by the number of rows written in between (the workbench showed
    #234...#229 followed by #295...#288). An id bound is a place in the list
    itself, so the pages stay one descending run.
    """
    now = datetime.now(timezone.utc)
    job = str(uuid4())
    w = SyncAuditWriter(seeded["dsn"])
    for _ in range(7):
        w.insert_audit_pre(_pre_row(job, "tool", now))
    s = await _store(seeded["dsn"])
    try:
        first = await s.get_job_audit(job, order="desc", limit=3, after_id=0)
        assert [e["step_number"] for e in first["entries"]] == [7, 6, 5]
        assert first["hasMore"] is True
        assert first["total"] == 7

        # The job writes three more rows before the reader asks for page two.
        for _ in range(3):
            w.insert_audit_pre(_pre_row(job, "tool", now))

        by_offset = await s.get_job_audit(job, order="desc", limit=3, offset=3)
        assert [e["step_number"] for e in by_offset["entries"]] == [7, 6, 5]

        oldest_shown = first["entries"][-1]["id"]
        second = await s.get_job_audit(
            job, order="desc", limit=3, before_id=oldest_shown
        )
        assert [e["step_number"] for e in second["entries"]] == [4, 3, 2]
        assert second["hasMore"] is True
        assert second["total"] == 10
        last = await s.get_job_audit(
            job, order="desc", limit=3, before_id=second["entries"][-1]["id"]
        )
        assert [e["step_number"] for e in last["entries"]] == [1]
        assert last["hasMore"] is False

        # The rows written since: everything after the newest row shown.
        newest_shown = first["entries"][0]["id"]
        since = await s.get_job_audit(job, order="asc", limit=2, after_id=newest_shown)
        assert [e["step_number"] for e in since["entries"]] == [8, 9]
        assert since["hasMore"] is True
        rest = await s.get_job_audit(
            job, order="asc", limit=2, after_id=since["entries"][-1]["id"]
        )
        assert [e["step_number"] for e in rest["entries"]] == [10]
        assert rest["hasMore"] is False
    finally:
        w.close()
        await s.disconnect()


async def test_audit_keyset_keeps_the_filter_the_stitch_and_the_lean_shape(seeded):
    s = await _store(seeded["dsn"])
    try:
        # The seeded job: tool (with its post row), llm, error.
        tools = await s.get_job_audit(
            seeded["job"], filter_category="tools", after_id=0, lean=True
        )
        assert tools["total"] == 1
        assert [e["step_number"] for e in tools["entries"]] == [1]
        tool = tools["entries"][0]
        assert tool["tool"]["success"] is True  # the post row is merged in
        assert "arguments" not in tool["tool"]  # lean
        assert tools["hasMore"] is False

        # A row that completes after it was read is read again from just
        # before it: the bound is exclusive.
        again = await s.get_job_audit(seeded["job"], after_id=tool["id"] - 1, limit=1)
        assert again["entries"][0]["id"] == tool["id"]
        assert again["hasMore"] is True

        # Both bounds together are a window.
        every = await s.get_job_audit(seeded["job"], after_id=0)
        ids = [e["id"] for e in every["entries"]]
        middle = await s.get_job_audit(
            seeded["job"], after_id=ids[0], before_id=ids[-1]
        )
        assert [e["id"] for e in middle["entries"]] == ids[1:-1]
    finally:
        await s.disconnect()


def _tool_rows(writer, job, now, name, *, success=None):
    """One tool call: its pre row, and its post row when ``success`` is given."""
    pre = writer.insert_audit_pre(
        {
            **_pre_row(job, "tool", now),
            "payload": {"tool": {"name": name, "arguments": {"path": "x"}}},
        }
    )
    if success is not None:
        writer.insert_audit_post(
            pre,
            {"tool": {"success": success, "error": None if success else "no"}},
            5,
            None,
        )
    return pre


async def test_audit_kinds_filter_combines_and_keeps_total_and_cursor(seeded):
    """The workbench hides and shows row types that combine ("everything
    except memory"). The set is applied to the count, the pages and the id
    cursor alike, and ``step_number`` stays the row's number in the job."""
    now = datetime.now(timezone.utc)
    job = str(uuid4())
    w = SyncAuditWriter(seeded["dsn"])
    # step: 1 initialize, 2 memory_retrieve, 3 knowledge_inject, 4 llm,
    # 5 read_file ok, 6 edit_file FAILED, 7 shell_execute (still running),
    # 8 memory_inject, 9 llm, 10 cite_web ok, 11 warning, 12 error,
    # 13 phase_complete, 14 audit_receipt
    w.insert_audit_pre(_pre_row(job, "initialize", now))
    w.insert_audit_pre(_pre_row(job, "memory_retrieve", now))
    w.insert_audit_pre(_pre_row(job, "knowledge_inject", now))
    w.insert_audit_pre(_pre_row(job, "llm", now))
    _tool_rows(w, job, now, "read_file", success=True)
    _tool_rows(w, job, now, "edit_file", success=False)
    _tool_rows(w, job, now, "shell_execute")
    w.insert_audit_pre(_pre_row(job, "memory_inject", now))
    w.insert_audit_pre(_pre_row(job, "llm", now))
    _tool_rows(w, job, now, "cite_web", success=True)
    w.insert_audit_pre(_pre_row(job, "warning", now))
    w.insert_audit_pre(_pre_row(job, "error", now))
    w.insert_audit_pre(_pre_row(job, "phase_complete", now))
    w.insert_audit_pre(_pre_row(job, "audit_receipt", now))
    w.close()

    s = await _store(seeded["dsn"])

    async def steps(**filters):
        page = await s.get_job_audit(job, limit=200, **filters)
        numbers = [e["step_number"] for e in page["entries"]]
        assert page["total"] == len(numbers)
        return numbers

    try:
        everything = list(range(1, 15))
        assert await steps() == everything
        every_kind = ["llm", "tool", "memory", "system", "error"]
        assert await steps(kinds=every_kind) == everything

        # One kind each. Every row has exactly one kind by its step type.
        assert await steps(kinds=["llm"]) == [4, 9]
        assert await steps(kinds=["tool"]) == [5, 6, 7, 10]
        assert await steps(kinds=["memory"]) == [2, 3, 8]
        assert await steps(kinds=["system"]) == [1, 13, 14]
        # Errors: the error and warning steps, and the tool call that failed
        # (job 0b025e01: its one failed edit_file was not listed).
        assert await steps(kinds=["error"]) == [6, 11, 12]
        assert await steps(filter_category="errors") == [6, 11, 12]
        assert await steps(filter_category="messages") == [4, 9]
        assert await steps(filter_category="tools") == [5, 6, 7, 10]

        # They combine: everything except memory is one request.
        assert await steps(kinds=["llm", "tool", "system", "error"]) == [
            1,
            4,
            5,
            6,
            7,
            9,
            10,
            11,
            12,
            13,
            14,
        ]
        assert await steps(kinds=["llm", "tool"]) == [4, 5, 6, 7, 9, 10]
        assert await steps(kinds=[]) == []
        # kinds wins over the one-category filter.
        assert await steps(kinds=["llm"], filter_category="tools") == [4, 9]

        # Tool calls narrowed by name: only these, or every one but these.
        files = ["read_file", "edit_file", "write_file"]
        assert await steps(kinds=["tool"], tool_names=files) == [5, 6]
        assert await steps(kinds=["tool"], tool_names_except=files) == [7, 10]
        assert await steps(kinds=["tool"], tool_names_except=files + ["cite_web"]) == [
            7
        ]
        assert await steps(kinds=["tool"], tool_names=[]) == []
        # Without kinds the names narrow the tool calls among all rows; the
        # failed edit_file stays, as an error.
        assert await steps(tool_names=["cite_web"]) == [
            1,
            2,
            3,
            4,
            6,
            8,
            9,
            10,
            11,
            12,
            13,
            14,
        ]
        # A failed call is an error whatever its tool: file calls are hidden,
        # errors are shown, so the failed edit_file is there.
        assert await steps(kinds=["tool", "error"], tool_names=["cite_web"]) == [
            6,
            10,
            11,
            12,
        ]
        assert await steps(kinds=["llm", "error"]) == [4, 6, 9, 11, 12]

        # The id cursor pages the filtered list: no repeat, no gap, hasMore
        # and total of the filtered list, both directions.
        wanted = ["llm", "tool", "system", "error"]
        first = await s.get_job_audit(
            job, kinds=wanted, order="desc", limit=4, after_id=0
        )
        assert [e["step_number"] for e in first["entries"]] == [14, 13, 12, 11]
        assert first["total"] == 11 and first["hasMore"] is True
        second = await s.get_job_audit(
            job,
            kinds=wanted,
            order="desc",
            limit=4,
            before_id=first["entries"][-1]["id"],
        )
        assert [e["step_number"] for e in second["entries"]] == [10, 9, 7, 6]
        third = await s.get_job_audit(
            job,
            kinds=wanted,
            order="desc",
            limit=4,
            before_id=second["entries"][-1]["id"],
        )
        assert [e["step_number"] for e in third["entries"]] == [5, 4, 1]
        assert third["hasMore"] is False
        since = await s.get_job_audit(
            job,
            kinds=["memory"],
            order="asc",
            limit=1,
            after_id=first["entries"][-1]["id"],
        )
        assert since["entries"] == [] and since["total"] == 3

        # The stitch and the lean shape are the same under a filter.
        failed = await s.get_job_audit(job, kinds=["error"], after_id=0, lean=True)
        row = failed["entries"][0]
        assert row["tool"]["name"] == "edit_file"
        assert row["tool"]["success"] is False
        assert "arguments" not in row["tool"]
        # Offset paging takes the same filter.
        paged = await s.get_job_audit(job, kinds=wanted, offset=2, limit=3)
        assert [e["step_number"] for e in paged["entries"]] == [5, 6, 7]
        assert paged["total"] == 11 and paged["hasMore"] is True
    finally:
        await s.disconnect()


async def test_a_stored_memory_does_not_replace_the_row_id(seeded):
    """Job 7998eae8: ``memory_store`` writes the stored memory's id as ``id``
    in its payload, and the payload is merged over the row. The row's id is
    what the id cursor is asked with: the workbench sent ``after_id=NaN`` after
    such a row and its list stopped at the first page."""
    now = datetime.now(timezone.utc)
    job = str(uuid4())
    memory = str(uuid4())
    w = SyncAuditWriter(seeded["dsn"])
    w.insert_audit_pre(_pre_row(job, "llm", now))
    stored = w.insert_audit_pre(
        {
            **_pre_row(job, "memory_store", now),
            "payload": {"id": memory, "type": "factual", "tokens": 66},
        }
    )
    w.insert_audit_pre(_pre_row(job, "tool", now))
    w.close()

    s = await _store(seeded["dsn"])
    try:
        for lean in (False, True):
            page = await s.get_job_audit(job, after_id=0, limit=2, lean=lean)
            row = page["entries"][1]
            assert row["id"] == stored and isinstance(row["id"], int)
            assert row["memory_id"] == memory
            assert row["type"] == "factual" and row["tokens"] == 66
            # The page after that row is asked for by its id.
            rest = await s.get_job_audit(job, after_id=row["id"], limit=2, lean=lean)
            assert [e["step_number"] for e in rest["entries"]] == [3]

        step = await s.get_audit_step(job, stored)
        assert step["id"] == stored and step["memory_id"] == memory
        offset_paged = await s.get_job_audit(job)
        assert [e["id"] for e in offset_paged["entries"]] == sorted(
            e["id"] for e in offset_paged["entries"]
        )
    finally:
        await s.disconnect()


async def test_chat_keyset_pages_and_turn_numbers(seeded):
    now = datetime.now(timezone.utc)
    job = str(uuid4())
    w = SyncAuditWriter(seeded["dsn"])
    for n in range(1, 6):
        w.insert_chat_entry(_chat_row(job, n, now + timedelta(seconds=n)))
    s = await _store(seeded["dsn"])
    try:
        newest = await s.get_chat_history(job, order="desc", limit=2, after_id=0)
        assert [e["turn_number"] for e in newest["entries"]] == [5, 4]
        assert newest["hasMore"] is True
        assert newest["total"] == 5

        w.insert_chat_entry(_chat_row(job, 6, now + timedelta(seconds=6)))

        older = await s.get_chat_history(
            job, order="desc", limit=2, before_id=newest["entries"][-1]["id"]
        )
        assert [e["turn_number"] for e in older["entries"]] == [3, 2]
        since = await s.get_chat_history(
            job, order="asc", limit=5, after_id=newest["entries"][0]["id"], lean=True
        )
        assert [e["turn_number"] for e in since["entries"]] == [6]
        assert since["hasMore"] is False
        assert since["total"] == 6
        assert since["entries"][0]["response"]["content_preview"] == "a6"

        # A read without bounds is the page it always was, oldest first by
        # default and newest first on request.
        plain = await s.get_chat_history(job, limit=2)
        assert [e["iteration"] for e in plain["entries"]] == [1, 2]
        assert "turn_number" not in plain["entries"][0]
        reverse = await s.get_chat_history(job, limit=2, order="desc")
        assert [e["iteration"] for e in reverse["entries"]] == [6, 5]
    finally:
        w.close()
        await s.disconnect()


async def test_a_database_that_comes_up_after_the_start_is_read_without_a_restart(
    pg_dsn,
):
    dbname = f"audit_late_{uuid4().hex[:12]}"
    dsn = _swap_db(pg_dsn, dbname)
    store = AuditStore(dsn)
    audit_db = PostgresDB(dsn, migrations_dir=MIGRATIONS_AUDIT_DIR)
    admin = await asyncpg.connect(pg_dsn)
    stop = asyncio.Event()
    # The start: the database is not there.
    await store.connect()
    assert not store.is_available
    task = asyncio.create_task(
        connect_when_reachable(
            stop, store=store, audit_db=audit_db, interval_seconds=0.05
        )
    )
    try:
        await asyncio.sleep(0.2)
        assert not store.is_available and not task.done()

        await admin.execute(f'CREATE DATABASE "{dbname}"')
        await asyncio.wait_for(task, 30)

        assert store.is_available
        job = _seed(dsn)["job"]
        assert (await store.get_job_audit(job))["total"] > 0
    finally:
        stop.set()
        await task
        await store.disconnect()
        await audit_db.disconnect()
        await admin.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
        await admin.close()


async def test_shutdown_ends_the_wait_for_the_audit_database():
    store = AuditStore("postgresql://nobody@127.0.0.1:1/audit")
    stop = asyncio.Event()
    stop.set()
    await asyncio.wait_for(
        connect_when_reachable(stop, store=store, audit_db=None, interval_seconds=60),
        1,
    )
    assert not store.is_available
    assert "audit_store_connect" in background_tasks.BACKGROUND_TASK_SHUTDOWN_ORDER
