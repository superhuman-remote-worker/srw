"""PostgreSQL tools for the Universal Agent.

Provides PostgreSQL operations:
- SQL query execution (read-only SELECT)
- Export of a query's rows into a workspace file (read-only SELECT)
- Schema inspection (tables, columns, types, constraints)
- SQL statement execution (INSERT, UPDATE, DELETE, DDL)

These tools are injected automatically when a PostgreSQL connector is
attached to a job. See knowledge-base/knowledge/datasources.md.
"""

import functools
import json
import logging
import threading
import weakref
from itertools import chain
from typing import Any, Callable, List, Literal

from langchain_core.tools import tool
from shared.runtime.core.workspace_backend import WorkspaceUnavailableError

from agent.tools.context import ToolContext
from agent.tools.sql.export import ExportRefused, export_refusal, export_rows

from shared.tool_catalog.definitions import (
    SQL_TOOLS_METADATA as SQL_TOOLS_METADATA,
)

logger = logging.getLogger(__name__)


# Tool metadata for registry
# Phase availability: domain tools are tactical-only

_CONNECTION_LOCKS: "weakref.WeakKeyDictionary[Any, threading.Lock]" = (
    weakref.WeakKeyDictionary()
)
_CONNECTION_LOCKS_GUARD = threading.Lock()
_SHARED_LOCK = threading.Lock()


def _connection_lock(conn: Any) -> threading.Lock:
    """The lock that makes one tool call's statements a unit on ``conn``.

    The tools of one batch run in parallel threads, and children share their
    parent's connection. Without it one call's statements land in another
    call's transaction: a write is refused because that transaction is
    read-only, or is undone by the other call's rollback.
    """
    with _CONNECTION_LOCKS_GUARD:
        try:
            lock = _CONNECTION_LOCKS.get(conn)
            if lock is None:
                lock = _CONNECTION_LOCKS[conn] = threading.Lock()
        except TypeError:
            # A connection object that cannot be weakly referenced.
            lock = _SHARED_LOCK
        return lock


def _begin_read_only(cur: Any) -> None:
    """Make the transaction that the next statement runs in read-only.

    The model's text must follow over the extended protocol
    (``execute(prepare=True)`` or ``stream()``), which accepts one statement
    only. The simple protocol would run "COMMIT; DELETE ..." and write after
    the read-only transaction.
    """
    cur.execute("SET TRANSACTION READ ONLY")


# What a read-only tool runs: one query. A read-only transaction refuses
# writes to the database, but not COPY to a server file or a program, nor a
# DO block, a procedure (CALL) or LOAD, which can do the same. With a login
# that has the rights (a superuser, pg_write_server_files,
# pg_execute_server_program) they wrote files and ran programs on the
# database server through sql_query. Those statements can only stand first:
# they cannot sit inside WITH, a subquery or EXPLAIN, and the extended
# protocol runs one statement. So the first word decides.
_READ_ONLY_FIRST_WORDS = ("SELECT", "WITH", "VALUES", "TABLE", "EXPLAIN", "SHOW")


def _first_word(text: str) -> str:
    """The statement's first keyword, as PostgreSQL's lexer reads it.

    Skips whitespace, opening parentheses, ``--`` comments (to a line end,
    ``\\n`` or ``\\r``) and ``/* */`` comments, which nest. Where this reads
    differently from PostgreSQL it finds no allowed word and refuses.
    """
    i, n = 0, len(text)
    while i < n:
        if text[i].isspace() or text[i] == "(":
            i += 1
        elif text.startswith("--", i):
            ends = [p for p in (text.find("\n", i), text.find("\r", i)) if p >= 0]
            i = min(ends) + 1 if ends else n
        elif text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < n and depth:
                if text.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif text.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
        else:
            break
    j = i
    while j < n and (text[j].isalnum() or text[j] == "_"):
        j += 1
    return text[i:j].upper()


def _read_only_refusal(tool_name: str, query: str, *, export_bound: bool) -> str:
    """Why a read-only tool will not run ``query``, or "" when it will."""
    word = _first_word(query)
    if word in _READ_ONLY_FIRST_WORDS:
        return ""
    refusal = (
        f"Refused: {tool_name} runs one read-only query, which starts with "
        f"{', '.join(_READ_ONLY_FIRST_WORDS[:-1])} or {_READ_ONLY_FIRST_WORDS[-1]}. "
        + (f"This one starts with {word}." if word else "This text has no query.")
    )
    if word == "COPY" and export_bound and tool_name != "sql_export":
        refusal += " To write a query's rows to a workspace file, use sql_export."
    return refusal


def _one_line(comment: str) -> str:
    """A table or column comment, which may hold line breaks, as one line."""
    return " ".join(comment.split())


def create_postgresql_tools(context: ToolContext) -> List[Any]:
    """Create PostgreSQL tools with injected context.

    Args:
        context: ToolContext with dependencies (must include a PostgreSQL connector)

    Returns:
        List of LangChain tool functions

    Raises:
        ValueError: If a PostgreSQL connector is not available in context
    """
    conn = context.connection_for("sql")
    if not conn:
        raise ValueError("PostgreSQL connector not available in context")

    def one_at_a_time(run: Callable[..., str]) -> Callable[..., str]:
        @functools.wraps(run)
        def wrapper(*args: Any, **kwargs: Any) -> str:
            with _connection_lock(conn):
                return run(*args, **kwargs)

        return wrapper

    def export_bound() -> bool:
        return "sql_export" in (getattr(context, "_resolved_tool_names", None) or ())

    @tool
    @one_at_a_time
    def sql_query(query: str) -> str:
        """Execute a read-only SQL query against the PostgreSQL connector.

        Args:
            query: A valid SQL SELECT query

        Returns:
            String representation of query results (up to 100 rows)

        Use this to explore data, run aggregations, and inspect records.
        Only SELECT queries are allowed. Use sql_execute for writes.
        """
        if not conn:
            return "Error: No PostgreSQL connection available"

        refusal = _read_only_refusal("sql_query", query, export_bound=export_bound())
        if refusal:
            return refusal

        try:
            with conn.cursor() as cur:
                _begin_read_only(cur)
                cur.execute(query, prepare=True)

                if cur.description is None:
                    conn.rollback()
                    return "Query executed but returned no result set. Use sql_execute for write operations."

                columns = [desc[0] for desc in cur.description]
                rows = cur.fetchmany(100)
                total_available = cur.rowcount if cur.rowcount >= 0 else len(rows)

                conn.rollback()  # End the read-only transaction

                if not rows:
                    return f"Query returned 0 rows.\nColumns: {', '.join(columns)}"

                # Format as table
                formatted = [f"Columns: {', '.join(columns)}", ""]
                for i, row in enumerate(rows, 1):
                    row_dict = dict(zip(columns, row))
                    # Convert non-serializable types to strings
                    for k, v in row_dict.items():
                        if not isinstance(v, (str, int, float, bool, type(None))):
                            row_dict[k] = str(v)
                    formatted.append(f"Row {i}: {json.dumps(row_dict, default=str)}")

                result_str = "\n".join(formatted)

                if total_available > 100:
                    result_str += f"\n\n... showing 100 of {total_available} rows"
                    if export_bound():
                        result_str += (
                            ". sql_export writes all of them to a workspace file."
                        )

                return result_str

        except Exception as e:
            # Ensure we don't leave a broken transaction
            try:
                conn.rollback()
            except Exception:
                pass
            return f"Error executing query: {str(e)}"

    @tool
    @one_at_a_time
    def sql_export(
        query: str,
        path: str,
        format: Literal["csv", "jsonl"] = "csv",
        overwrite: bool = False,
    ) -> str:
        """Run a read-only SQL query and write all of its rows to a workspace file.

        Use this instead of sql_query when you need the rows themselves and
        there are more than about 100 of them, for example to analyse them with
        pandas in the shell. The rows go straight from the database into the
        file; they do not pass through your context, so never copy query
        results into write_file by hand.

        Args:
            query: A valid SQL SELECT query. Only SELECT queries are allowed.
            path: Path for the file, relative to the workspace root
                (e.g., "work/daily_sales.csv"). Parent directories are created.
            format: "csv" (header row, NULL as an empty field) or "jsonl" (one
                JSON object per row, keeps NULL and nested JSON values).
            overwrite: Replace the file if it already exists. Without it an
                existing file is left alone and the call fails.

        Returns:
            The row and column count, the absolute path and the first lines of
            the file. The rows themselves are not returned.

        One file holds at most 1,000,000 rows and 100 MB. Past either limit
        nothing is written; export a part at a time then (a WHERE range, or
        ORDER BY with LIMIT and OFFSET) or aggregate in SQL. A query without
        rows writes no file.
        """
        if not conn:
            return "Error: No PostgreSQL connection available"

        refusal = _read_only_refusal(
            "sql_export", query, export_bound=True
        ) or export_refusal(context, path, overwrite=overwrite)
        if refusal:
            return refusal

        try:
            with conn.cursor() as cur:
                _begin_read_only(cur)
                # stream() fetches row by row instead of loading the result,
                # and sends the query over the extended protocol as
                # execute(prepare=True) does.
                rows = cur.stream(query)
                try:
                    first = next(rows, None)
                    if first is None:
                        return "Query returned 0 rows; no file was written."
                    columns = [desc[0] for desc in cur.description]
                    return export_rows(
                        context, path, columns, chain([first], rows), fmt=format
                    )
                finally:
                    # Before the rollback: an unfinished stream holds the
                    # connection, and closing it cancels the query.
                    rows.close()
        except ExportRefused as e:
            return str(e)
        except WorkspaceUnavailableError:
            raise
        except Exception as e:
            # The driver's own complaint (no SQLSTATE) about a statement that
            # ran but has no rows to stream, such as a lone COMMIT.
            if (
                type(e).__name__ == "ProgrammingError"
                and getattr(e, "sqlstate", "") is None
            ):
                return (
                    "Query executed but returned no result set. sql_export "
                    "needs a SELECT query."
                )
            return f"Error executing query: {str(e)}"
        finally:
            # End the read-only transaction; never leave a broken one.
            try:
                conn.rollback()
            except Exception:
                pass

    @tool
    @one_at_a_time
    def sql_schema(table_name: str = "") -> str:
        """Inspect the PostgreSQL datasource schema.

        Args:
            table_name: Optional table name. If empty, lists all tables.
                If provided, shows columns, types, and constraints for that table.

        Returns:
            Schema information as formatted text
        """
        if not conn:
            return "Error: No PostgreSQL connection available"

        try:
            with conn.cursor() as cur:
                if not table_name:
                    # List all tables in non-system schemas
                    cur.execute("""
                        SELECT t.table_schema, t.table_name, t.table_type,
                               obj_description(c.oid, 'pg_class')
                        FROM information_schema.tables t
                        LEFT JOIN pg_namespace n ON n.nspname = t.table_schema
                        LEFT JOIN pg_class c
                            ON c.relnamespace = n.oid AND c.relname = t.table_name
                        WHERE t.table_schema
                            NOT IN ('pg_catalog', 'information_schema')
                        ORDER BY t.table_schema, t.table_name
                    """)
                    rows = cur.fetchall()

                    if not rows:
                        return "No tables found in the database."

                    result = f"Tables ({len(rows)}):\n\n"
                    current_schema = None
                    for schema, name, ttype, comment in rows:
                        if schema != current_schema:
                            current_schema = schema
                            result += f"Schema: {schema}\n"
                        comment_str = f" -- {_one_line(comment)}" if comment else ""
                        result += f"  - {name} ({ttype.lower()}){comment_str}\n"

                    return result

                else:
                    # Describe specific table
                    # schema.table, or a bare name on the login's search path
                    # as in a query, else in public
                    if "." in table_name:
                        schema, tbl = table_name.split(".", 1)
                    else:
                        schema, tbl = "", table_name
                    cur.execute(
                        """
                        SELECT c.oid, n.nspname, obj_description(c.oid, 'pg_class')
                        FROM pg_class c
                        JOIN pg_namespace n ON n.oid = c.relnamespace
                        WHERE c.relname = %(tbl)s
                          AND CASE WHEN %(schema)s = ''
                              THEN pg_table_is_visible(c.oid) OR n.nspname = 'public'
                              ELSE n.nspname = %(schema)s END
                        ORDER BY pg_table_is_visible(c.oid) DESC
                        LIMIT 1
                    """,
                        {"schema": schema, "tbl": tbl},
                    )
                    found = cur.fetchone()
                    if not found:
                        return f"Table '{table_name}' not found."
                    oid, schema, table_comment = found

                    # Columns
                    cur.execute(
                        """
                        SELECT column_name, data_type, is_nullable,
                               column_default, character_maximum_length,
                               col_description(%s::oid, ordinal_position::int)
                        FROM information_schema.columns
                        WHERE table_schema = %s AND table_name = %s
                        ORDER BY ordinal_position
                    """,
                        (oid, schema, tbl),
                    )
                    columns = cur.fetchall()

                    if not columns:
                        return f"Table '{table_name}' not found."

                    result = f"Table: {schema}.{tbl}\n"
                    if table_comment:
                        result += f"Comment: {_one_line(table_comment)}\n"
                    result += f"\nColumns ({len(columns)}):\n"
                    for (
                        col_name,
                        dtype,
                        nullable,
                        default,
                        max_len,
                        comment,
                    ) in columns:
                        type_str = dtype
                        if max_len:
                            type_str += f"({max_len})"
                        null_str = "NULL" if nullable == "YES" else "NOT NULL"
                        default_str = f" DEFAULT {default}" if default else ""
                        comment_str = f" -- {_one_line(comment)}" if comment else ""
                        result += (
                            f"  - {col_name}: {type_str} {null_str}{default_str}"
                            f"{comment_str}\n"
                        )

                    # Constraints (primary key, foreign keys, unique), one row
                    # per column. From pg_constraint: information_schema lists
                    # only tables the login owns or may change, so a read-only
                    # login would see none.
                    cur.execute(
                        """
                        SELECT con.conname,
                               CASE con.contype WHEN 'p' THEN 'PRIMARY KEY'
                                                WHEN 'f' THEN 'FOREIGN KEY'
                                                ELSE 'UNIQUE' END AS contype,
                               att.attname,
                               ref_ns.nspname AS ref_schema,
                               ref.relname AS ref_table,
                               ref_att.attname AS ref_column
                        FROM pg_constraint con
                        CROSS JOIN LATERAL unnest(con.conkey, con.confkey)
                            WITH ORDINALITY AS key(attnum, ref_attnum, pos)
                        JOIN pg_attribute att
                            ON att.attrelid = con.conrelid
                            AND att.attnum = key.attnum
                        LEFT JOIN pg_class ref ON ref.oid = con.confrelid
                        LEFT JOIN pg_namespace ref_ns ON ref_ns.oid = ref.relnamespace
                        LEFT JOIN pg_attribute ref_att
                            ON ref_att.attrelid = con.confrelid
                            AND ref_att.attnum = key.ref_attnum
                        WHERE con.conrelid = %s AND con.contype IN ('p', 'f', 'u')
                        ORDER BY contype, con.conname, key.pos
                    """,
                        (oid,),
                    )
                    constraints = cur.fetchall()

                    if constraints:
                        result += f"\nConstraints ({len(constraints)}):\n"
                        for (
                            cname,
                            ctype,
                            col,
                            ref_schema,
                            ref_table,
                            ref_col,
                        ) in constraints:
                            if ctype == "FOREIGN KEY":
                                result += f"  - {cname} ({ctype}): {col} -> {ref_schema}.{ref_table}.{ref_col}\n"
                            else:
                                result += f"  - {cname} ({ctype}): {col}\n"

                    # Indexes
                    cur.execute(
                        """
                        SELECT indexname, indexdef
                        FROM pg_indexes
                        WHERE schemaname = %s AND tablename = %s
                    """,
                        (schema, tbl),
                    )
                    indexes = cur.fetchall()

                    if indexes:
                        result += f"\nIndexes ({len(indexes)}):\n"
                        for idx_name, idx_def in indexes:
                            result += f"  - {idx_name}: {idx_def}\n"

                    conn.rollback()  # Clean transaction state
                    return result

        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                pass
            return f"Error inspecting schema: {str(e)}"

    @tool
    @one_at_a_time
    def sql_execute(statement: str) -> str:
        """Execute a write SQL statement against the PostgreSQL datasource.

        Args:
            statement: A valid SQL statement (INSERT, UPDATE, DELETE, CREATE, ALTER, DROP, etc.)

        Returns:
            Result message with affected row count

        Use this for data modifications and DDL operations.
        For SELECT queries, use sql_query instead.
        """
        if not conn:
            return "Error: No PostgreSQL connection available"

        try:
            with conn.cursor() as cur:
                cur.execute(statement)
                rowcount = cur.rowcount
                conn.commit()

                if rowcount >= 0:
                    return f"Statement executed successfully. Rows affected: {rowcount}"
                else:
                    return "Statement executed successfully."

        except Exception as e:
            try:
                conn.rollback()
            except Exception:
                pass
            return f"Error executing statement: {str(e)}"

    return [
        sql_query,
        sql_export,
        sql_schema,
        sql_execute,
    ]
