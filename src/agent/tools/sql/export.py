"""Write the rows of a SQL query into a workspace file.

The driver-independent half of ``sql_export``. A SQL driver runs the query in
its own read-only transaction and hands over the column names and an iterator
of rows. This module encodes each row as it arrives, enforces the caps and
writes the file through the workspace backend chunk by chunk, so neither the
result nor the file is held in memory as a whole.

The connection and its credentials stay in the agent process: only the
encoded rows reach the workspace, and only a summary reaches the model.
"""

from __future__ import annotations

import csv
import json
import logging
import posixpath
import secrets
import time
from decimal import Decimal
from typing import Any, Callable, Iterable, List, Optional, Sequence

from agent.tools.context import ToolContext
from agent.tools.workspace.files import (
    _absolute,
    _cloud_cache_guard_for_path,
    _cloud_upperdir_guard_for_path,
)
from shared.runtime.core.workspace_backend import WorkspaceUnavailableError

logger = logging.getLogger(__name__)

EXPORT_FORMATS = ("csv", "jsonl")

#: The most one export writes. Past either cap nothing is written and the
#: model is told to export a part at a time.
MAX_EXPORT_ROWS = 1_000_000
MAX_EXPORT_BYTES = 100 * 1024 * 1024
#: How long reading and writing the rows may take. It sits under the worker's
#: default tool timeout (120 s): a tool the watchdog gives up on keeps running
#: in its thread, so a slow export has to end itself, with its own message.
MAX_EXPORT_SECONDS = 100

#: Rows are buffered up to this size, then appended to the file.
_CHUNK_BYTES = 8 * 1024 * 1024
_SAMPLE_ROWS = 3
_SAMPLE_LINE_CHARS = 300

#: Suffixes that promise a format this tool does not write.
_NOT_TEXT_SUFFIXES = frozenset(
    {
        ".xlsx",
        ".xls",
        ".ods",
        ".parquet",
        ".feather",
        ".db",
        ".sqlite",
        ".zip",
        ".gz",
        ".pdf",
        ".docx",
    }
)

_IN_PARTS = (
    "Export a part at a time (a WHERE range, or ORDER BY with LIMIT and OFFSET), "
    "select fewer columns, or aggregate in SQL."
)


class ExportRefused(Exception):
    """An export that was not written. The text is what the model is told."""


def export_refusal(
    context: ToolContext, path: str, *, overwrite: bool
) -> Optional[str]:
    """Why nothing may be exported to ``path``, or ``None``.

    The path rules of the file tools: relative to the workspace root, refused
    while a cloud folder is over its cache or overlay quota, and an existing
    file is replaced only with ``overwrite`` (as ``save_workspace_file``).
    Checked before the query runs.
    """
    workspace = getattr(context, "workspace_manager", None)
    backend = getattr(workspace, "backend", None)
    if backend is None or not getattr(backend, "supports_file_tools", True):
        return (
            "Error: this agent has no workspace files, so there is nowhere to "
            "write the rows. Use sql_query; it shows up to 100 rows."
        )
    if not path or not path.strip() or path.rstrip().endswith("/"):
        return (
            "Error: path must name a file in the workspace, for example "
            "work/result.csv."
        )
    suffix = posixpath.splitext(path.strip())[1].lower()
    if suffix in _NOT_TEXT_SUFFIXES:
        return (
            f"Error: sql_export writes CSV or JSONL text, so '{path}' would not "
            f"be a real {suffix} file. Export to a .csv or .jsonl path and "
            "convert that file in the shell."
        )
    for guard in (_cloud_cache_guard_for_path, _cloud_upperdir_guard_for_path):
        refusal = guard(context, path)
        if refusal:
            return refusal
    try:
        if backend.is_dir(path):
            return (
                f"Error: {_absolute(workspace, path)} is a directory; path must "
                "name a file."
            )
        if not overwrite and backend.exists(path):
            return (
                f"Error: {_absolute(workspace, path)} already exists; nothing was "
                "written. Choose another path, or pass overwrite=true to replace it."
            )
    except ValueError as e:
        return f"Error: {e}"
    return None


def _size(count: int) -> str:
    megabytes, rest = divmod(count, 1024 * 1024)
    return f"{megabytes:,} MB" if megabytes and not rest else f"{count:,} bytes"


def _text(value: Any) -> str:
    """A value neither format has a notation for, as ``sql_query`` shows it."""
    if isinstance(value, (bytes, bytearray, memoryview)):
        return "\\x" + bytes(value).hex()
    return str(value)


def _csv_cell(value: Any) -> Any:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (str, int, float, Decimal)):
        return value
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, default=_text, ensure_ascii=False)
    return _text(value)


def _json_default(value: Any) -> Any:
    if isinstance(value, Decimal):
        # A JSON number when the float is the same number, else the exact text.
        if value.is_finite():
            number = float(value)
            if Decimal(repr(number)) == value:
                return number
        return str(value)
    return _text(value)


class _Sink:
    """The file being written: encoded lines in, workspace chunks out.

    A result that fits one chunk is written to ``path`` in one call. A larger
    one goes chunk by chunk to a ``.part`` sibling, which replaces ``path``
    only when it is complete, so an export that stops leaves ``path`` as it
    was.
    """

    def __init__(self, backend: Any, path: str, head_lines: int) -> None:
        self._backend = backend
        self._path = path
        self._part: Optional[str] = None
        self._lines: List[str] = []
        self._pending = 0
        self._head_lines = head_lines
        self.head: List[str] = []
        self.size = 0

    def write(self, line: str) -> None:
        """Take one encoded line (the ``csv`` writer calls this per row)."""
        if len(self.head) < self._head_lines:
            self.head.append(line)
        size = len(line.encode("utf-8"))
        self.size += size
        self._pending += size
        self._lines.append(line)
        if self._pending >= _CHUNK_BYTES:
            self._flush()

    def _take(self) -> str:
        text = "".join(self._lines)
        self._lines.clear()
        self._pending = 0
        return text

    def _store(self, operation: Callable[..., None], *args: Any) -> None:
        try:
            operation(*args)
        except WorkspaceUnavailableError:
            raise
        except ValueError as e:
            raise ExportRefused(f"Error: {e}") from e
        except Exception as e:
            logger.error(
                "sql_export write error for %s: %s", self._path, type(e).__name__
            )
            raise ExportRefused(f"Error writing file: {type(e).__name__}") from e

    def _flush(self) -> None:
        if self._part is None:
            part = f"{self._path}.part-{secrets.token_hex(4)}"
            self._store(self._backend.write_file, part, self._take())
            self._part = part
        else:
            self._store(self._backend.append_file, self._part, self._take())

    def commit(self) -> None:
        if self._part is None:
            self._store(self._backend.write_file, self._path, self._take())
            return
        if self._lines:
            self._flush()
        self._store(self._backend.replace_file, self._part, self._path)
        self._part = None

    def discard(self) -> None:
        """Drop what was written so far. Never raises."""
        self._lines.clear()
        part, self._part = self._part, None
        if part is None:
            return
        try:
            self._backend.delete_file(part)
        except Exception as e:
            logger.warning("sql_export could not remove %s: %s", part, type(e).__name__)


def _sample(lines: Sequence[str]) -> List[str]:
    out = []
    for line in lines:
        line = line.rstrip("\n")
        if len(line) > _SAMPLE_LINE_CHARS:
            line = line[:_SAMPLE_LINE_CHARS] + "…"
        out.append(line)
    return out


def export_rows(
    context: ToolContext,
    path: str,
    columns: Sequence[str],
    rows: Iterable[Sequence[Any]],
    *,
    fmt: str,
    max_rows: Optional[int] = None,
    max_bytes: Optional[int] = None,
    max_seconds: Optional[float] = None,
) -> str:
    """Write ``rows`` to the workspace file ``path``; return the summary.

    ``rows`` is consumed one row at a time. Raises :class:`ExportRefused` when
    a cap is hit or the workspace refuses the write; the file at ``path`` is
    then unchanged. An error of the row source itself passes through. The
    caps default to the module's ``MAX_EXPORT_*`` values.
    """
    max_rows = MAX_EXPORT_ROWS if max_rows is None else max_rows
    max_bytes = MAX_EXPORT_BYTES if max_bytes is None else max_bytes
    max_seconds = MAX_EXPORT_SECONDS if max_seconds is None else max_seconds
    if fmt not in EXPORT_FORMATS:
        raise ExportRefused(
            f"Error: format must be one of {', '.join(EXPORT_FORMATS)}, not '{fmt}'."
        )
    names = [str(name) for name in columns]
    workspace = context.workspace_manager
    sink = _Sink(
        workspace.backend, path, head_lines=_SAMPLE_ROWS + (1 if fmt == "csv" else 0)
    )

    encode: Callable[[Sequence[Any]], Any]
    if fmt == "csv":
        writer = csv.writer(sink, lineterminator="\n")
        writer.writerow(names)

        def encode(row: Sequence[Any]) -> Any:
            return writer.writerow([_csv_cell(value) for value in row])

    else:
        repeated = sorted({name for name in names if names.count(name) > 1})
        if repeated:
            raise ExportRefused(
                f"Error: the query returns more than one column named "
                f"'{repeated[0]}', and a JSONL row needs a name per column. Give "
                'each column its own name with AS, or use format="csv". Nothing '
                "was written."
            )

        def encode(row: Sequence[Any]) -> Any:
            return sink.write(
                json.dumps(
                    dict(zip(names, row)), default=_json_default, ensure_ascii=False
                )
                + "\n"
            )

    started = time.monotonic()
    count = 0
    try:
        for row in rows:
            if count >= max_rows:
                raise ExportRefused(
                    f"Error: the query returns more than {max_rows:,} rows, the "
                    f"most sql_export writes to one file. Nothing was written. "
                    f"{_IN_PARTS}"
                )
            count += 1
            encode(row)
            if sink.size > max_bytes:
                raise ExportRefused(
                    f"Error: the result is larger than {_size(max_bytes)}, the "
                    f"most sql_export writes to one file (reached after {count:,} "
                    f"rows). Nothing was written. {_IN_PARTS}"
                )
            if time.monotonic() - started > max_seconds:
                raise ExportRefused(
                    f"Error: the export ran for more than {max_seconds:g} s and "
                    f"was stopped after {count:,} rows. Nothing was written. "
                    f"{_IN_PARTS}"
                )
        snapshot = getattr(context, "_snapshot_callback", None)
        if snapshot:
            snapshot(path)
        sink.commit()
        context.invalidate_recent_read(path)
    except BaseException:
        sink.discard()
        raise

    summary = (
        f"Wrote {count:,} row{'' if count == 1 else 's'}, {len(names)} "
        f"column{'' if len(names) == 1 else 's'} to {_absolute(workspace, path)} "
        f"({fmt}, {sink.size:,} bytes)."
    )
    return "\n".join([summary, "First lines of the file:", *_sample(sink.head)])
