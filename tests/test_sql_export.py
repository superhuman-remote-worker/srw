"""sql_export writes a query's rows straight into a workspace file.

The rows never pass through the model: the agent process reads them from the
connector inside the same read-only transaction ``sql_query`` uses and writes
the file through the workspace backend. The first half runs the encoding, the
caps and the file handling against a temporary workspace; the second half runs
the tool against a real PostgreSQL.
"""

from __future__ import annotations

import csv
import io
import json
import threading
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import UUID

import psycopg
import pytest
from testcontainers.postgres import PostgresContainer

from agent.core.workspace import WorkspaceManager
from agent.subagents.child import WRITE_TOOLS, write_policy_violation
from agent.tools.context import ToolContext
from agent.tools.sql import export as export_module
from agent.tools.sql.export import ExportRefused, export_refusal, export_rows
from agent.tools.sql.postgresql import create_postgresql_tools
from shared.connectors.builtin import POSTGRESQL_SPEC
from shared.tool_catalog import TOOL_REGISTRY, tool_effect
from tests._fs_backend import FilesystemTestBackend


def _context(root, **kwargs) -> ToolContext:
    workspace = WorkspaceManager(
        job_id="sql-export", backend=FilesystemTestBackend(root), base_path=root
    )
    return ToolContext(workspace_manager=workspace, **kwargs)


@pytest.fixture
def context(tmp_path):
    return _context(tmp_path)


def _files(root) -> list[str]:
    return sorted(str(p.relative_to(root)) for p in root.rglob("*") if p.is_file())


class TestCsv:
    def test_values_are_written_as_sql_query_shows_them(self, context, tmp_path):
        rows = [
            (
                1,
                "plain",
                None,
                True,
                Decimal("12.50"),
                date(2026, 3, 1),
                datetime(2026, 3, 1, 9, 30, tzinfo=timezone.utc),
                b"\x00\xff",
                {"a": [1, "ü"]},
                UUID("00000000-0000-0000-0000-00000000000a"),
                1.5,
            ),
            (
                2,
                'comma, "quote"\nnewline',
                "",
                False,
                None,
                None,
                None,
                None,
                [],
                None,
                0.1,
            ),
        ]
        columns = ["id", "s", "n", "b", "amount", "d", "ts", "raw", "doc", "uid", "f"]

        export_rows(context, "work/out.csv", columns, iter(rows), fmt="csv")

        text = (tmp_path / "work/out.csv").read_text(encoding="utf-8")
        parsed = list(csv.reader(io.StringIO(text)))
        assert parsed[0] == columns
        assert parsed[1] == [
            "1",
            "plain",
            "",
            "true",
            "12.50",
            "2026-03-01",
            "2026-03-01 09:30:00+00:00",
            "\\x00ff",
            '{"a": [1, "ü"]}',
            "00000000-0000-0000-0000-00000000000a",
            "1.5",
        ]
        assert parsed[2][:5] == ["2", 'comma, "quote"\nnewline', "", "false", ""]
        assert parsed[2][8] == "[]"
        assert text.endswith("\n") and "\r" not in text

    def test_summary_gives_counts_path_and_first_lines_only(self, context, tmp_path):
        rows = ((i, f"name {i}") for i in range(1, 731))

        out = export_rows(context, "work/daily.csv", ["id", "name"], rows, fmt="csv")

        target = tmp_path / "work/daily.csv"
        assert out.splitlines() == [
            f"Wrote 730 rows, 2 columns to {target} (csv, {target.stat().st_size:,} bytes).",
            "First lines of the file:",
            "id,name",
            "1,name 1",
            "2,name 2",
            "3,name 3",
        ]
        assert len(target.read_text().splitlines()) == 731

    def test_a_long_sample_line_is_cut(self, context):
        out = export_rows(context, "wide.csv", ["t"], iter([("x" * 5000,)]), fmt="csv")

        assert out.startswith("Wrote 1 row, 1 column to ")
        assert out.splitlines()[-1] == "x" * 300 + "…"


class TestJsonl:
    def test_rows_keep_null_nesting_and_exact_numbers(self, context, tmp_path):
        rows = [
            (1, None, "", {"k": [1, 2]}, Decimal("12.50"), date(2026, 3, 1), True),
            (2, "ü", "x", None, Decimal("0.12345678901234567890123"), None, False),
        ]

        out = export_rows(
            context,
            "out.jsonl",
            ["id", "a", "b", "doc", "n", "d", "ok"],
            rows,
            fmt="jsonl",
        )

        lines = (tmp_path / "out.jsonl").read_text(encoding="utf-8").splitlines()
        assert [json.loads(line) for line in lines] == [
            {
                "id": 1,
                "a": None,
                "b": "",
                "doc": {"k": [1, 2]},
                "n": 12.5,
                "d": "2026-03-01",
                "ok": True,
            },
            {
                "id": 2,
                "a": "ü",
                "b": "x",
                "doc": None,
                "n": "0.12345678901234567890123",
                "d": None,
                "ok": False,
            },
        ]
        assert "ü" in lines[1]
        assert out.splitlines()[2] == lines[0]

    def test_two_columns_with_one_name_are_refused(self, context, tmp_path):
        with pytest.raises(ExportRefused, match="more than one column named 'id'"):
            export_rows(context, "out.jsonl", ["id", "id"], iter([(1, 2)]), fmt="jsonl")

        assert _files(tmp_path) == []


class TestCaps:
    def test_row_cap_writes_nothing_and_says_how_to_go_on(self, context, tmp_path):
        rows = ((i,) for i in range(11))

        with pytest.raises(ExportRefused) as refused:
            export_rows(context, "out.csv", ["i"], rows, fmt="csv", max_rows=10)

        text = str(refused.value)
        assert text.startswith("Error: the query returns more than 10 rows")
        assert "Nothing was written." in text
        assert "LIMIT and OFFSET" in text
        assert _files(tmp_path) == []

    def test_exactly_the_row_cap_is_written(self, context, tmp_path):
        export_rows(
            context, "out.csv", ["i"], ((i,) for i in range(10)), fmt="csv", max_rows=10
        )

        assert len((tmp_path / "out.csv").read_text().splitlines()) == 11

    def test_byte_cap_writes_nothing(self, context, tmp_path):
        rows = (("x" * 100,) for _ in range(100))

        with pytest.raises(ExportRefused) as refused:
            export_rows(context, "out.csv", ["t"], rows, fmt="csv", max_bytes=1000)

        assert str(refused.value).startswith(
            "Error: the result is larger than 1,000 bytes"
        )
        assert "reached after 10 rows" in str(refused.value)
        assert _files(tmp_path) == []

    def test_time_budget_stops_a_slow_export(self, context, tmp_path):
        def slow():
            for i in range(100):
                time.sleep(0.02)
                yield (i,)

        with pytest.raises(ExportRefused, match="ran for more than 0.05 s"):
            export_rows(context, "out.csv", ["i"], slow(), fmt="csv", max_seconds=0.05)

        assert _files(tmp_path) == []

    def test_the_rows_are_read_one_at_a_time(self, context):
        seen = []

        def rows():
            for i in range(1000):
                seen.append(i)
                yield (i,)

        with pytest.raises(ExportRefused):
            export_rows(context, "out.csv", ["i"], rows(), fmt="csv", max_rows=5)

        assert seen == [0, 1, 2, 3, 4, 5]


class TestChunkedWrite:
    @pytest.fixture(autouse=True)
    def _small_chunks(self, monkeypatch):
        monkeypatch.setattr(export_module, "_CHUNK_BYTES", 64)

    def test_a_large_result_is_appended_chunk_by_chunk(
        self, context, tmp_path, monkeypatch
    ):
        backend = context.workspace_manager.backend
        calls = []
        for name in ("write_file", "append_file", "replace_file"):
            real = getattr(backend, name)

            def spy(*args, _name=name, _real=real):
                calls.append((_name, args[0], len(args[1])))
                return _real(*args)

            monkeypatch.setattr(backend, name, spy)

        export_rows(
            context,
            "big.csv",
            ["i", "t"],
            ((i, "x" * 20) for i in range(50)),
            fmt="csv",
        )

        names = [name for name, _, _ in calls]
        assert names[0] == "write_file" and names[-1] == "replace_file"
        assert names.count("append_file") > 5
        part = calls[0][1]
        assert part.startswith("big.csv.part-")
        # No call carried more than a chunk and a row.
        assert max(size for name, _, size in calls if name != "replace_file") < 128
        lines = (tmp_path / "big.csv").read_text().splitlines()
        assert lines[0] == "i,t" and lines[-1] == "49," + "x" * 20
        assert len(lines) == 51
        assert _files(tmp_path) == ["big.csv"]

    def test_a_cap_removes_the_part_and_keeps_the_old_file(self, context, tmp_path):
        (tmp_path / "big.csv").write_text("old\n")

        with pytest.raises(ExportRefused):
            export_rows(
                context,
                "big.csv",
                ["i", "t"],
                ((i, "x" * 20) for i in range(50)),
                fmt="csv",
                max_rows=40,
            )

        assert _files(tmp_path) == ["big.csv"]
        assert (tmp_path / "big.csv").read_text() == "old\n"

    def test_an_error_of_the_row_source_removes_the_part(self, context, tmp_path):
        def rows():
            for i in range(30):
                yield (i, "x" * 20)
            raise RuntimeError("connection lost")

        with pytest.raises(RuntimeError, match="connection lost"):
            export_rows(context, "big.csv", ["i", "t"], rows(), fmt="csv")

        assert _files(tmp_path) == []


class TestWhereTheFileMayGo:
    def test_a_new_file_in_the_workspace_is_allowed(self, context):
        assert export_refusal(context, "work/new.csv", overwrite=False) is None

    @pytest.mark.parametrize(
        "path", ["../outside.csv", "/etc/outside.csv", "a/../../b.csv"]
    )
    def test_a_path_outside_the_workspace_is_refused(self, context, path):
        assert "escapes workspace boundary" in export_refusal(
            context, path, overwrite=True
        )

    @pytest.mark.parametrize("path", ["", "   ", "work/"])
    def test_a_path_that_names_no_file_is_refused(self, context, path):
        assert export_refusal(context, path, overwrite=False).startswith(
            "Error: path must name a file"
        )

    def test_a_directory_is_refused(self, context, tmp_path):
        (tmp_path / "work").mkdir()

        out = export_refusal(context, "work", overwrite=True)

        assert (
            out == f"Error: {tmp_path / 'work'} is a directory; path must name a file."
        )

    def test_an_existing_file_needs_overwrite(self, context, tmp_path):
        (tmp_path / "out.csv").write_text("old\n")

        out = export_refusal(context, "out.csv", overwrite=False)

        assert out == (
            f"Error: {tmp_path / 'out.csv'} already exists; nothing was written. "
            "Choose another path, or pass overwrite=true to replace it."
        )
        assert export_refusal(context, "out.csv", overwrite=True) is None

    def test_a_virtual_directory_is_refused(self, context, tmp_path):
        class GeneratedDir:
            prefix, is_dir, writable = "tools", True, False

            def entries(self):
                return {}

        context.workspace_manager.backend.register(GeneratedDir())

        with pytest.raises(ExportRefused, match="virtual directory 'tools'"):
            export_rows(context, "tools/out.csv", ["i"], iter([(1,)]), fmt="csv")

        assert _files(tmp_path) == []

    @pytest.mark.parametrize("path", ["out.xlsx", "work/out.PARQUET", "out.csv.gz"])
    def test_a_suffix_of_another_format_is_refused(self, context, path):
        assert "writes CSV or JSONL text" in export_refusal(
            context, path, overwrite=False
        )

    def test_an_agent_without_workspace_files_is_told_to_use_sql_query(self, tmp_path):
        class NoFileTools(FilesystemTestBackend):
            supports_file_tools = False

        no_workspace = ToolContext()
        no_file_tools = ToolContext(
            workspace_manager=WorkspaceManager(
                job_id="none", backend=NoFileTools(tmp_path), base_path=tmp_path
            )
        )

        for ctx in (no_workspace, no_file_tools):
            assert export_refusal(ctx, "out.csv", overwrite=False) == (
                "Error: this agent has no workspace files, so there is nowhere to "
                "write the rows. Use sql_query; it shows up to 100 rows."
            )

    def test_the_write_is_announced_to_undo_and_forgets_the_last_read(
        self, context, tmp_path
    ):
        (tmp_path / "out.csv").write_text("old\n")
        context.record_file_read("out.csv", "old\n")
        assert context.was_recently_read("out.csv")
        snapshots = []
        context._snapshot_callback = snapshots.append

        export_rows(context, "out.csv", ["i"], iter([(1,)]), fmt="csv")

        assert snapshots == ["out.csv"]
        assert not context.was_recently_read("out.csv")


class TestRegistration:
    def test_catalog_entry(self):
        meta = TOOL_REGISTRY["sql_export"]

        assert meta["category"] == "sql"
        assert meta["phases"] == TOOL_REGISTRY["sql_query"]["phases"]
        # Granted like sql_query: by the attached connector, never by a config.
        assert meta["grant"] == TOOL_REGISTRY["sql_query"]["grant"] == "code"
        assert meta["defer_to_workspace"] and meta["short_description"]
        # It reads the database but writes a workspace file, as webdav_read.
        assert tool_effect("sql_export") == tool_effect("webdav_read") == "write"

    def test_both_access_levels_of_the_postgresql_driver_bind_it(self):
        levels = {level.id: level.tools for level in POSTGRESQL_SPEC.access_levels}

        assert levels["ReadOnly"] == ("sql_query", "sql_export", "sql_schema")
        assert "sql_export" in levels["ReadWrite"]

    def test_a_subagents_write_policy_governs_it(self):
        assert "sql_export" in WRITE_TOOLS
        blocked = write_policy_violation(
            "sql_export",
            {"query": "SELECT 1", "path": "work/out.csv"},
            policy="scratch_only",
            globs=[".subagents/a/**"],
        )
        assert "outside this subagent's owned paths" in blocked


# ---------------------------------------------------------------------------
# Against a real PostgreSQL
# ---------------------------------------------------------------------------

_ROWS = list(range(1, 6))


@pytest.fixture(scope="module")
def pg_url():
    with PostgresContainer("postgres:16", driver=None) as pg:
        yield pg.get_connection_url()


@pytest.fixture
def table(pg_url):
    with psycopg.connect(pg_url, autocommit=True) as admin:
        admin.execute("DROP TABLE IF EXISTS t")
        admin.execute("CREATE TABLE t (id int PRIMARY KEY)")
        admin.execute("INSERT INTO t SELECT generate_series(1, 5)")
        admin.execute("DROP TABLE IF EXISTS daily")
        admin.execute(
            "CREATE TABLE daily (day date PRIMARY KEY, covers int, revenue "
            "numeric(10,2), note text, closed boolean, tags jsonb)"
        )
        admin.execute(
            "INSERT INTO daily SELECT d::date, 80 + (extract(doy from d)::int % 50), "
            "round((1000 + extract(doy from d) * 3.37)::numeric, 2), "
            "CASE WHEN extract(dow from d) = 1 THEN NULL ELSE 'open, \"busy\"' END, "
            "extract(dow from d) = 1, jsonb_build_object('week', extract(week from d)) "
            "FROM generate_series('2025-01-01'::date, '2026-12-31'::date, '1 day') d"
        )


@pytest.fixture
def pg(pg_url, table, tmp_path):
    """The tools on the connection shape of agent.connectors.connections."""
    conn = psycopg.connect(pg_url, autocommit=False)
    context = _context(tmp_path, datasources={"postgresql": conn})
    context._resolved_tool_names = ["sql_query", "sql_export", "sql_schema"]
    tools = {t.name: t for t in create_postgresql_tools(context)}
    yield tools
    conn.close()


def _ids(pg_url):
    with psycopg.connect(pg_url, autocommit=True) as admin:
        return [r[0] for r in admin.execute("SELECT id FROM t ORDER BY id")]


class TestSqlExportRefusesWrites:
    """The cases of test_sql_query_read_only.py: the export is no second way in."""

    @pytest.mark.parametrize(
        "query",
        [
            "COMMIT; DELETE FROM t WHERE id = 1",
            "COMMIT; DELETE FROM t WHERE id = 1; SELECT 1 AS x",
            "ROLLBACK; INSERT INTO t VALUES (99)",
            "SET TRANSACTION READ WRITE; DELETE FROM t WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
            "DELETE FROM t WHERE id = 1 RETURNING id",
            "WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) SELECT * FROM d",
        ],
    )
    def test_write_attempt_changes_nothing_and_writes_no_file(
        self, pg, pg_url, tmp_path, query
    ):
        out = pg["sql_export"].invoke({"query": query, "path": "out.csv"})

        assert _ids(pg_url) == _ROWS
        assert out.startswith(("Refused: sql_export", "Error executing query"))
        assert _files(tmp_path) == []

    def test_a_lone_commit_does_not_open_the_next_call(self, pg, pg_url, tmp_path):
        first = pg["sql_export"].invoke({"query": "COMMIT", "path": "out.csv"})
        out = pg["sql_export"].invoke(
            {
                "query": "WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) "
                "SELECT * FROM d",
                "path": "out.csv",
            }
        )

        assert first.startswith("Refused: sql_export runs one read-only query")
        assert "read-only transaction" in out
        assert _ids(pg_url) == _ROWS
        assert _files(tmp_path) == []


class TestSqlExportRunsNothingOnTheServer:
    @pytest.mark.parametrize(
        ("query", "path"),
        [
            ("COPY (SELECT 1) TO '/tmp/srw_export_copy'", "/tmp/srw_export_copy"),
            (
                "COPY (SELECT 1) TO PROGRAM 'touch /tmp/srw_export_program'",
                "/tmp/srw_export_program",
            ),
        ],
    )
    def test_copy_is_refused_and_writes_no_file_anywhere(
        self, pg, pg_url, tmp_path, query, path
    ):
        out = pg["sql_export"].invoke({"query": query, "path": "out.csv"})

        assert out.startswith("Refused: sql_export runs one read-only query"), out
        assert _files(tmp_path) == []
        with psycopg.connect(pg_url, autocommit=True) as admin:
            found = admin.execute("SELECT pg_stat_file(%s, true)", (path,)).fetchone()[
                0
            ]
        assert found is None

    def test_sql_query_points_a_copy_to_sql_export(self, pg):
        out = pg["sql_query"].invoke({"query": "COPY t TO STDOUT"})

        assert out.endswith("use sql_export.")


class TestOneCallAtATimeOnTheConnection:
    def test_a_write_in_the_same_batch_as_an_export_is_its_own_transaction(
        self, pg_url, table, tmp_path
    ):
        """The tools of one batch run in parallel threads on one connection.
        Without one call at a time, the write lands in the export's read-only
        transaction and is refused."""
        conn = psycopg.connect(pg_url, autocommit=False)
        context = _context(tmp_path, datasources={"postgresql": conn})
        tools = {t.name: t for t in create_postgresql_tools(context)}
        results = {}

        def export():
            results["export"] = tools["sql_export"].invoke(
                {
                    "query": "SELECT g, pg_sleep(0.01) FROM generate_series(1, 40) g",
                    "path": "slow.csv",
                }
            )

        thread = threading.Thread(target=export)
        thread.start()
        time.sleep(0.1)
        try:
            out = tools["sql_execute"].invoke(
                {"statement": "INSERT INTO t VALUES (99)"}
            )
        finally:
            thread.join()
            conn.close()

        assert results["export"].startswith("Wrote 40 rows")
        assert out == "Statement executed successfully. Rows affected: 1"
        assert _ids(pg_url) == [*_ROWS, 99]


class TestSqlExportWritesTheRows:
    def test_two_years_of_daily_rows_match_a_direct_query(self, pg, pg_url, tmp_path):
        out = pg["sql_export"].invoke(
            {"query": "SELECT * FROM daily ORDER BY day", "path": "work/daily.csv"}
        )

        target = tmp_path / "work/daily.csv"
        with psycopg.connect(pg_url) as direct:
            expected = direct.execute(
                "SELECT day, covers, revenue, note, closed, tags FROM daily ORDER BY day"
            ).fetchall()
        assert len(expected) == 730
        assert out.splitlines()[0] == (
            f"Wrote 730 rows, 6 columns to {target} (csv, "
            f"{target.stat().st_size:,} bytes)."
        )
        assert out.splitlines()[2] == "day,covers,revenue,note,closed,tags"
        assert len(out.splitlines()) == 6

        parsed = list(csv.DictReader(io.StringIO(target.read_text(encoding="utf-8"))))
        assert len(parsed) == 730
        for got, want in zip(parsed, expected):
            assert got["day"] == want[0].isoformat()
            assert int(got["covers"]) == want[1]
            assert Decimal(got["revenue"]) == want[2]
            assert got["note"] == (want[3] or "")
            assert got["closed"] == ("true" if want[4] else "false")
            assert json.loads(got["tags"]) == want[5]

    def test_jsonl(self, pg, tmp_path):
        out = pg["sql_export"].invoke(
            {
                "query": "SELECT day, note, tags FROM daily ORDER BY day LIMIT 200",
                "path": "daily.jsonl",
                "format": "jsonl",
            }
        )

        rows = [
            json.loads(line)
            for line in (tmp_path / "daily.jsonl").read_text().splitlines()
        ]
        assert out.startswith("Wrote 200 rows, 3 columns to ")
        assert rows[0] == {
            "day": "2025-01-01",
            "note": 'open, "busy"',
            "tags": {"week": 1},
        }
        assert rows[5]["note"] is None

    def test_no_rows_writes_no_file(self, pg, tmp_path):
        out = pg["sql_export"].invoke(
            {"query": "SELECT * FROM daily WHERE covers < 0", "path": "none.csv"}
        )

        assert out == "Query returned 0 rows; no file was written."
        assert _files(tmp_path) == []

    def test_an_existing_file_is_kept_unless_overwrite(self, pg, tmp_path):
        (tmp_path / "out.csv").write_text("old\n")
        call = {"query": "SELECT id FROM t ORDER BY id", "path": "out.csv"}

        refused = pg["sql_export"].invoke(call)
        replaced = pg["sql_export"].invoke({**call, "overwrite": True})

        assert "already exists; nothing was written" in refused
        assert replaced.startswith("Wrote 5 rows, 1 column to ")
        assert (tmp_path / "out.csv").read_text() == "id\n1\n2\n3\n4\n5\n"

    def test_an_unknown_format_is_refused_by_the_schema(self, pg):
        with pytest.raises(Exception, match="csv"):
            pg["sql_export"].invoke(
                {"query": "SELECT 1", "path": "out.xml", "format": "xml"}
            )

    def test_a_sql_error_names_no_connection_detail(self, pg, pg_url, tmp_path):
        out = pg["sql_export"].invoke(
            {"query": "SELECT * FROM no_such_table", "path": "out.csv"}
        )

        assert out.startswith("Error executing query")
        assert "no_such_table" in out
        password = psycopg.conninfo.conninfo_to_dict(pg_url)["password"]
        assert password not in out and "postgresql://" not in out
        assert _files(tmp_path) == []


class TestSqlExportCaps:
    def test_row_cap_cancels_the_query_and_leaves_the_connection_usable(
        self, pg, tmp_path, monkeypatch
    ):
        monkeypatch.setattr(export_module, "MAX_EXPORT_ROWS", 1000)
        started = time.monotonic()

        out = pg["sql_export"].invoke(
            {"query": "SELECT generate_series(1, 50000000) AS g", "path": "big.csv"}
        )

        assert out.startswith("Error: the query returns more than 1,000 rows")
        assert time.monotonic() - started < 20
        assert _files(tmp_path) == []
        # The cancelled stream left no open transaction or busy connection.
        again = pg["sql_query"].invoke({"query": "SELECT count(*) AS n FROM t"})
        assert again == 'Columns: n\n\nRow 1: {"n": 5}'

    def test_byte_cap(self, pg, tmp_path, monkeypatch):
        monkeypatch.setattr(export_module, "MAX_EXPORT_BYTES", 10_000)

        out = pg["sql_export"].invoke(
            {"query": "SELECT * FROM daily ORDER BY day", "path": "big.csv"}
        )

        assert out.startswith("Error: the result is larger than 10,000 bytes")
        assert "Nothing was written." in out
        assert _files(tmp_path) == []


class TestSqlQueryPointsAtTheExport:
    def test_the_truncation_note_names_sql_export_when_it_is_bound(self, pg):
        out = pg["sql_query"].invoke({"query": "SELECT generate_series(1, 150) AS g"})

        assert out.endswith(
            "... showing 100 of 150 rows. sql_export writes all of them to a "
            "workspace file."
        )

    def test_the_note_is_unchanged_without_it(self, pg_url, table, tmp_path):
        conn = psycopg.connect(pg_url, autocommit=False)
        context = _context(tmp_path, datasources={"postgresql": conn})
        context._resolved_tool_names = ["sql_query", "sql_schema"]
        sql_query = {t.name: t for t in create_postgresql_tools(context)}["sql_query"]
        try:
            out = sql_query.invoke({"query": "SELECT generate_series(1, 150) AS g"})
        finally:
            conn.close()

        assert out.endswith("... showing 100 of 150 rows")
