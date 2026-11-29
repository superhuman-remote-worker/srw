"""sql_query stays read-only against a real PostgreSQL.

The read-only guarantee is a ``SET TRANSACTION READ ONLY`` before the model's
text. A text carrying its own transaction control (``COMMIT; DELETE …``) used
to end that transaction and write through it, because a parameterless query
went over the simple protocol, which runs every statement it is given.
"""

import threading
import time
from types import SimpleNamespace

import psycopg
import pytest
from testcontainers.postgres import PostgresContainer

from agent.tools.sql.postgresql import create_postgresql_tools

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


@pytest.fixture
def sql_query(pg_url, table):
    # Same connection shape as agent.connectors.connections.
    conn = psycopg.connect(pg_url, autocommit=False)
    tools = create_postgresql_tools(SimpleNamespace(connection_for=lambda _: conn))
    yield {t.name: t for t in tools}["sql_query"]
    conn.close()


def _ids(pg_url):
    with psycopg.connect(pg_url, autocommit=True) as admin:
        return [r[0] for r in admin.execute("SELECT id FROM t ORDER BY id")]


class TestSqlQueryRefusesWrites:
    @pytest.mark.parametrize(
        "query",
        [
            "COMMIT; DELETE FROM t WHERE id = 1",
            "COMMIT; DELETE FROM t WHERE id = 1; SELECT 1 AS x",
            "ROLLBACK; INSERT INTO t VALUES (99)",
            "SET TRANSACTION READ WRITE; DELETE FROM t WHERE id = 1",
            "DELETE FROM t WHERE id = 1",
            "WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) SELECT * FROM d",
        ],
    )
    def test_write_attempt_changes_nothing(self, sql_query, pg_url, query):
        out = sql_query.invoke({"query": query})

        assert _ids(pg_url) == _ROWS
        assert out.startswith(("Refused: sql_query", "Error executing query"))

    def test_a_lone_commit_does_not_open_the_next_call(self, sql_query, pg_url):
        first = sql_query.invoke({"query": "COMMIT"})
        out = sql_query.invoke(
            {
                "query": "WITH d AS (DELETE FROM t WHERE id = 1 RETURNING id) "
                "SELECT * FROM d"
            }
        )

        assert first.startswith("Refused: sql_query")
        assert "read-only transaction" in out
        assert _ids(pg_url) == _ROWS


class TestSqlQueryStillReads:
    def test_select(self, sql_query):
        out = sql_query.invoke({"query": "SELECT count(*) AS n FROM t"})

        assert out == 'Columns: n\n\nRow 1: {"n": 5}'

    def test_trailing_semicolon(self, sql_query):
        out = sql_query.invoke({"query": "SELECT id FROM t WHERE id = 2;"})

        assert 'Row 1: {"id": 2}' in out

    def test_semicolon_and_percent_inside_literals(self, sql_query):
        out = sql_query.invoke({"query": "SELECT 'a;b' AS s, '100%' AS p"})

        assert 'Row 1: {"s": "a;b", "p": "100%"}' in out

    def test_read_cte(self, sql_query):
        out = sql_query.invoke(
            {"query": "WITH c AS (SELECT id FROM t WHERE id > 3) SELECT * FROM c"}
        )

        assert 'Row 2: {"id": 5}' in out

    def test_same_query_twice(self, sql_query):
        first = sql_query.invoke({"query": "SELECT max(id) AS m FROM t"})
        second = sql_query.invoke({"query": "SELECT max(id) AS m FROM t"})

        assert first == second == 'Columns: m\n\nRow 1: {"m": 5}'

    def test_truncation_note(self, sql_query):
        out = sql_query.invoke({"query": "SELECT generate_series(1, 150) AS g"})

        assert out.endswith("... showing 100 of 150 rows")

    @pytest.mark.parametrize(
        "query",
        [
            "(SELECT 2 AS id)",
            "/* the second row */ SELECT 2 AS id",
            "-- the second row\nSELECT 2 AS id",
            "select 2 as id",
            "VALUES (2)",
            "TABLE t",
            "EXPLAIN SELECT 2 AS id",
            "SHOW server_version_num",
        ],
    )
    def test_every_kind_of_query_still_runs(self, sql_query, query):
        out = sql_query.invoke({"query": query})

        assert out.startswith("Columns: "), out


def _server_file(pg_url, path):
    """What the database server's filesystem holds at ``path``, or None."""
    with psycopg.connect(pg_url, autocommit=True) as admin:
        return admin.execute("SELECT pg_stat_file(%s, true)", (path,)).fetchone()[0]


class TestSqlQueryRunsNothingOnTheServer:
    """A superuser login (the test container's) can write server files and run
    programs with COPY, inside a read-only transaction too. sql_query ran
    them (2026-11-27); it now runs only queries."""

    def test_the_read_only_transaction_alone_lets_copy_write(self, pg_url):
        with psycopg.connect(pg_url, autocommit=True) as admin:
            assert admin.execute(
                "SELECT rolsuper FROM pg_roles WHERE rolname = current_user"
            ).fetchone()[0]
            with admin.transaction():
                admin.execute("SET TRANSACTION READ ONLY")
                admin.execute("COPY (SELECT 1) TO '/tmp/srw_control'")

        assert _server_file(pg_url, "/tmp/srw_control") is not None

    @pytest.mark.parametrize(
        ("query", "path"),
        [
            ("COPY (SELECT 1) TO '/tmp/srw_copy_query'", "/tmp/srw_copy_query"),
            ("COPY t TO '/tmp/srw_copy_table'", "/tmp/srw_copy_table"),
            (
                "COPY (SELECT 1) TO PROGRAM 'touch /tmp/srw_copy_program'",
                "/tmp/srw_copy_program",
            ),
            (
                "DO $$ BEGIN EXECUTE 'COPY (SELECT 1) TO ''/tmp/srw_do'''; END $$",
                "/tmp/srw_do",
            ),
            (
                "/* SELECT */ COPY (SELECT 1) TO '/tmp/srw_block_comment'",
                "/tmp/srw_block_comment",
            ),
            (
                "/* /* */ SELECT */ COPY (SELECT 1) TO '/tmp/srw_nested'",
                "/tmp/srw_nested",
            ),
            (
                "-- SELECT\nCOPY (SELECT 1) TO '/tmp/srw_line_comment'",
                "/tmp/srw_line_comment",
            ),
            (
                "-- SELECT\rCOPY (SELECT 1) TO '/tmp/srw_cr_comment'",
                "/tmp/srw_cr_comment",
            ),
            ("  copy (select 1) to '/tmp/srw_lower_case'", "/tmp/srw_lower_case"),
        ],
    )
    def test_copy_and_do_are_refused_and_write_no_file(
        self, sql_query, pg_url, query, path
    ):
        out = sql_query.invoke({"query": query})

        assert out.startswith("Refused: sql_query runs one read-only query"), out
        assert _server_file(pg_url, path) is None

    @pytest.mark.parametrize(
        ("query", "word"),
        [("CALL p()", "CALL"), ("LOAD 'auto_explain'", "LOAD"), ("", "")],
    )
    def test_other_statements_are_refused_by_name(self, sql_query, query, word):
        out = sql_query.invoke({"query": query})

        assert out.startswith("Refused: sql_query")
        assert (f"starts with {word}." if word else "has no query") in out


class _SlowRollback:
    """The connection, with a pause before each rollback: the moment in which
    a parallel call's statement used to land in this call's transaction."""

    def __init__(self, conn):
        self._conn = conn

    def rollback(self):
        time.sleep(0.3)
        self._conn.rollback()

    def __getattr__(self, name):
        return getattr(self._conn, name)


class TestOneCallAtATimeOnTheConnection:
    def test_a_write_beside_a_query_is_its_own_transaction(self, pg_url, table):
        """The tools of one batch run in parallel threads on one connection.
        The write used to run inside the query's read-only transaction and be
        refused."""
        conn = psycopg.connect(pg_url, autocommit=False)
        slow = _SlowRollback(conn)
        tools = {
            t.name: t
            for t in create_postgresql_tools(
                SimpleNamespace(connection_for=lambda _: slow)
            )
        }
        results = {}

        def query():
            results["query"] = tools["sql_query"].invoke({"query": "SELECT 1 AS x"})

        thread = threading.Thread(target=query)
        thread.start()
        time.sleep(0.1)
        try:
            out = tools["sql_execute"].invoke(
                {"statement": "INSERT INTO t VALUES (99)"}
            )
        finally:
            thread.join()
            conn.close()

        assert results["query"] == 'Columns: x\n\nRow 1: {"x": 1}'
        assert out == "Statement executed successfully. Rows affected: 1"
        assert _ids(pg_url) == [*_ROWS, 99]
