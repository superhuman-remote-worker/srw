"""The queries of ``run_record_starts``: one immutable row per start of a job or session.

knowledge-base/knowledge/features/job_run_record.md § Design 2. Migration
``0591_run_record_starts.sql`` owns the table; the vocabularies below repeat
its CHECK constraints so the writer can refuse a bad row before it reaches
the database. The writer is ``orchestrator.services.run_record_starts``; the
record builder reads through :meth:`RunRecordStartsRepository.list_job_starts`
and :meth:`RunRecordStartsRepository.list_thread_starts`.

A listed row is a ``dict`` with every column of the table:

* ``id``, ``job_id``, ``thread_id``, ``execution_id``: ``uuid.UUID`` (the
  owner not set, and ``execution_id`` when no snapshot was delivered, are
  ``None``);
* ``lane``, ``start_kind``, ``start_key``: ``str``; ``execution_revision``,
  ``delivery_path``: ``str | None``; ``execution_generation``: ``int | None``;
* ``started_at``: an aware ``datetime`` (the database's ``clock_timestamp()``
  at the insert);
* the JSON parts, decoded: ``agent``, ``orchestrator``, ``workspace``,
  ``network``, ``delivered`` are ``dict``; ``images``, ``model_routes``,
  ``connectors``, ``capture_errors`` are ``list``.

Rows come ordered by ``(started_at, id)``, the order a record lists them in.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from datetime import datetime
from typing import Any
from uuid import UUID

#: The migration that created the table; its ledger row says from when
#: starts can have been recorded at all.
RUN_RECORD_STARTS_MIGRATION = "0591_run_record_starts.sql"

#: ``lane``: the two job lanes, then the two session lanes.
JOB_LANES = frozenset({"pinned", "stateless"})
SESSION_LANES = frozenset({"session_pinned", "session_stateless"})
LANES = JOB_LANES | SESSION_LANES
#: ``start_kind``.
START_KINDS = frozenset({"start", "resume", "batch", "attach", "turn", "delivery"})
#: ``delivery_path`` when known.
DELIVERY_PATHS = frozenset({"snapshot", "re_resolved", "flat"})

#: JSON parts that hold an object, and those that hold an array, in table order.
JSON_OBJECT_COLUMNS = ("agent", "orchestrator", "workspace", "network", "delivered")
JSON_ARRAY_COLUMNS = ("images", "model_routes", "connectors", "capture_errors")
_JSON_COLUMNS = (
    "agent",
    "images",
    "orchestrator",
    "workspace",
    "network",
    "delivered",
    "model_routes",
    "connectors",
    "capture_errors",
)
#: Every column a writer sets: all but ``id`` and ``started_at``, which the
#: database assigns.
WRITTEN_COLUMNS = (
    "job_id",
    "thread_id",
    "lane",
    "start_kind",
    "start_key",
    "execution_id",
    "execution_generation",
    "execution_revision",
    "delivery_path",
    *_JSON_COLUMNS,
)
#: Every column, in table order.
COLUMNS = (
    "id",
    "job_id",
    "thread_id",
    "lane",
    "start_kind",
    "start_key",
    "started_at",
    "execution_id",
    "execution_generation",
    "execution_revision",
    "delivery_path",
    *_JSON_COLUMNS,
)

_SELECT = f"SELECT {', '.join(COLUMNS)} FROM run_record_starts"

# Casts per written column; asyncpg has no JSON codec on the application pool,
# so the JSON parts travel as text.
_CASTS = {
    "job_id": "uuid",
    "thread_id": "uuid",
    "execution_id": "uuid",
    "execution_generation": "bigint",
    **{column: "jsonb" for column in _JSON_COLUMNS},
}
_INSERT = (
    f"INSERT INTO run_record_starts ({', '.join(WRITTEN_COLUMNS)}) VALUES ("
    + ", ".join(
        f"${n}::{_CASTS.get(column, 'text')}"
        for n, column in enumerate(WRITTEN_COLUMNS, start=1)
    )
    # No conflict target: the two partial unique indexes on (owner,
    # start_key) both mean "this start is already recorded".
    + ") ON CONFLICT DO NOTHING RETURNING id"
)


def _uuid(value: Any) -> UUID | None:
    if value is None or isinstance(value, UUID):
        return value
    return UUID(str(value))


def _decode(row: Any) -> dict[str, Any]:
    out = dict(row)
    for column in _JSON_COLUMNS:
        value = out[column]
        if isinstance(value, (str, bytes)):
            out[column] = json.loads(value)
    return out


class RunRecordStartsRepository:
    """Insert and read start rows; the caller owns the pool.

    ``acquire`` is ``PostgresDB.acquire`` (or an asyncpg pool's ``acquire``).
    """

    def __init__(self, acquire: Callable[[], AbstractAsyncContextManager[Any]]):
        self.acquire = acquire

    async def insert(self, values: Mapping[str, Any]) -> bool:
        """Insert one start in a transaction of its own; ``True`` when a row
        was written, ``False`` when the start was already recorded.

        ``values`` holds every name in :data:`WRITTEN_COLUMNS`; the JSON parts
        as JSON-safe Python values, which are encoded here. Raises on any
        database error: :func:`orchestrator.services.run_record_starts.record_start`
        is the caller that must never raise.
        """
        args: list[Any] = []
        for column in WRITTEN_COLUMNS:
            value = values[column]
            if column in _JSON_COLUMNS:
                value = json.dumps(value, ensure_ascii=False, allow_nan=False)
            elif column in ("job_id", "thread_id", "execution_id"):
                value = _uuid(value)
            args.append(value)
        async with self.acquire() as conn:
            # Inside a PostgresDB.transaction_scope this is a savepoint, so a
            # refused row never aborts the caller's transaction.
            async with conn.transaction():
                inserted = await conn.fetchval(_INSERT, *args)
        return inserted is not None

    async def list_job_starts(self, job_id: Any) -> list[dict[str, Any]]:
        """A job's starts, in ``(started_at, id)`` order."""
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"{_SELECT} WHERE job_id = $1::uuid ORDER BY started_at, id",
                _uuid(job_id),
            )
        return [_decode(row) for row in rows]

    async def list_thread_starts(self, thread_id: Any) -> list[dict[str, Any]]:
        """A session's starts, in ``(started_at, id)`` order."""
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"{_SELECT} WHERE thread_id = $1::uuid ORDER BY started_at, id",
                _uuid(thread_id),
            )
        return [_decode(row) for row in rows]

    async def list_starts_of_jobs(
        self, job_ids: Sequence[Any]
    ) -> dict[UUID, list[dict[str, Any]]]:
        """The starts of several jobs in one query (a bulk export's page),
        each job's in ``(started_at, id)`` order; a job without starts is
        absent from the result."""
        return await self._list_starts_of("job_id", job_ids)

    async def list_starts_of_threads(
        self, thread_ids: Sequence[Any]
    ) -> dict[UUID, list[dict[str, Any]]]:
        """:meth:`list_starts_of_jobs` for sessions."""
        return await self._list_starts_of("thread_id", thread_ids)

    async def _list_starts_of(
        self, column: str, owners: Sequence[Any]
    ) -> dict[UUID, list[dict[str, Any]]]:
        ids = [_uuid(owner) for owner in owners]
        if not ids:
            return {}
        async with self.acquire() as conn:
            rows = await conn.fetch(
                f"{_SELECT} WHERE {column} = ANY($1::uuid[]) "
                f"ORDER BY {column}, started_at, id",
                ids,
            )
        grouped: dict[UUID, list[dict[str, Any]]] = {}
        for row in rows:
            decoded = _decode(row)
            # A plain ``uuid.UUID`` key, whatever UUID type the driver returns.
            grouped.setdefault(UUID(str(decoded[column])), []).append(decoded)
        return grouped

    async def earliest_started_at(self) -> datetime | None:
        """The first start recorded for any work; ``None`` while there is none."""
        async with self.acquire() as conn:
            return await conn.fetchval("SELECT min(started_at) FROM run_record_starts")

    async def migration_applied_at(self) -> datetime | None:
        """When this installation applied the table's migration; ``None`` when
        the ledger has no successful row for it (a database built from a
        schema dump)."""
        async with self.acquire() as conn:
            return await conn.fetchval(
                "SELECT applied_at FROM schema_migrations "
                "WHERE filename = $1 AND success",
                RUN_RECORD_STARTS_MIGRATION,
            )

    async def starts_recorded_from(self) -> datetime | None:
        """``coverage.starts_recorded_from``: the migration's ``applied_at``,
        else the first recorded start; ``None`` when neither exists.

        The migration time comes first because it never moves: the first
        start would, when its job is deleted, and with it the coverage and
        the digest of every other record."""
        async with self.acquire() as conn:
            return await conn.fetchval(
                "SELECT COALESCE("
                "(SELECT applied_at FROM schema_migrations "
                "  WHERE filename = $1 AND success), "
                "(SELECT min(started_at) FROM run_record_starts))",
                RUN_RECORD_STARTS_MIGRATION,
            )


__all__ = [
    "COLUMNS",
    "DELIVERY_PATHS",
    "JOB_LANES",
    "JSON_ARRAY_COLUMNS",
    "JSON_OBJECT_COLUMNS",
    "LANES",
    "RUN_RECORD_STARTS_MIGRATION",
    "RunRecordStartsRepository",
    "SESSION_LANES",
    "START_KINDS",
    "WRITTEN_COLUMNS",
]
