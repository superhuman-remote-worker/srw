"""One short, bounded step of a LangGraph checkpoint prune.

A single ``DELETE`` over a large thread's ``checkpoint_blobs`` can run past
the pool's 60 s command timeout and roll back everything it did. A step
instead deletes, in the caller's one short transaction and under its own
statement and lock timeouts:

1. the checkpoints ranked past ``keep_n`` per namespace (all of them when
   ``keep_n == 0``);
2. the writes of exactly those checkpoints, by ID;
3. the orphan writes older than the oldest kept checkpoint (all orphans when
   ``keep_n == 0``);
4. one batch of blob versions, capped by stored bytes, that rank past
   ``keep_n`` per channel and that no remaining checkpoint references (the
   same join LangGraph's ``SELECT_SQL`` loads a checkpoint's values with).

The caller repeats steps until :attr:`CheckpointPruneStep.drained`, pacing the
WAL they write with :class:`CheckpointPrunePacer` and backing off while the
WAL archive lags (:func:`read_archive_state`).

The step reads and returns sizes and counts only: it never selects a blob, a
checkpoint body or its metadata, which can hold credentials.

The readers return ``None`` on any error. Each runs its statements inside
``conn.transaction()``: a savepoint when the connection is already in a
transaction, a short transaction otherwise, so a failing reader never aborts
the caller's transaction.

The module constants are read at call time, so tests can monkeypatch them.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

STEP_STATEMENT_TIMEOUT = "20s"
STEP_LOCK_TIMEOUT = "5s"
DEFAULT_BATCH_BYTES = 33554432
FALLBACK_WAL_RATE_BYTES_S = 1048576.0
WAL_RATE_SHARE = 0.5
ARCHIVE_BACKLOG_LIMIT_BYTES = 1073741824
ARCHIVE_WAIT_SLICE_S = 10.0

TERMINAL_PRUNE_STATUS_SQL = (
    "(j.status = 'completed' OR (j.status IN ('failed','cancelled') "
    "AND j.execution_lane IS DISTINCT FROM 'stateless'))"
)

_TIMEOUT_ERROR_NAMES = frozenset(
    {"QueryCanceledError", "LockNotAvailableError", "TimeoutError"}
)

_SET_STEP_TIMEOUTS_SQL = (
    "SELECT set_config('statement_timeout', $1, true), "
    "set_config('lock_timeout', $2, true)"
)

# Must start with "DELETE FROM checkpoints c": a test helper finds the step's
# lock wait in pg_stat_activity by that prefix.
_DELETE_CHECKPOINTS_SQL = """DELETE FROM checkpoints c USING (
  SELECT checkpoint_ns, checkpoint_id,
         row_number() OVER (PARTITION BY checkpoint_ns ORDER BY checkpoint_id DESC) AS rn
  FROM checkpoints WHERE thread_id = $1) r
WHERE c.thread_id = $1 AND c.checkpoint_ns = r.checkpoint_ns
  AND c.checkpoint_id = r.checkpoint_id AND r.rn > $2
RETURNING c.checkpoint_ns, c.checkpoint_id"""

_DELETE_WRITES_BY_ID_SQL = """DELETE FROM checkpoint_writes cw
USING unnest($2::text[], $3::text[]) AS d(checkpoint_ns, checkpoint_id)
WHERE cw.thread_id = $1 AND cw.checkpoint_ns = d.checkpoint_ns AND cw.checkpoint_id = d.checkpoint_id"""

# A write newer than the oldest kept checkpoint may belong to a checkpoint
# that has not committed yet, so only older orphans go (all when keep_n = 0).
_DELETE_OLD_ORPHAN_WRITES_SQL = """DELETE FROM checkpoint_writes cw
WHERE cw.thread_id = $1
  AND NOT EXISTS (SELECT 1 FROM checkpoints c WHERE c.thread_id = cw.thread_id
                  AND c.checkpoint_ns = cw.checkpoint_ns AND c.checkpoint_id = cw.checkpoint_id)
  AND ($2 = 0 OR cw.checkpoint_id < (SELECT min(k.checkpoint_id) FROM checkpoints k
                                     WHERE k.thread_id = cw.thread_id AND k.checkpoint_ns = cw.checkpoint_ns))"""

# The ::bigint casts keep every result an int8: sum() over a bigint is
# numeric, which asyncpg returns as Decimal.
_DELETE_BLOB_BATCH_SQL = """WITH ranked AS (
  SELECT checkpoint_ns, channel, version, coalesce(pg_column_size(blob), 0)::bigint AS bytes,
         row_number() OVER (PARTITION BY checkpoint_ns, channel ORDER BY version DESC) AS rn
  FROM checkpoint_blobs WHERE thread_id = $1
), prunable AS (
  SELECT r.checkpoint_ns, r.channel, r.version, r.bytes FROM ranked r
  WHERE r.rn > $2
    AND NOT EXISTS (SELECT 1 FROM checkpoints c
                    WHERE c.thread_id = $1 AND c.checkpoint_ns = r.checkpoint_ns
                      AND c.checkpoint -> 'channel_versions' ->> r.channel = r.version)
), picked AS (
  SELECT checkpoint_ns, channel, version, bytes,
         (sum(bytes) OVER (ORDER BY version, checkpoint_ns, channel
                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW))::bigint - bytes AS before
  FROM prunable
), gone AS (
  DELETE FROM checkpoint_blobs b USING picked p
  WHERE p.before < $3 AND b.thread_id = $1 AND b.checkpoint_ns = p.checkpoint_ns
    AND b.channel = p.channel AND b.version = p.version
  RETURNING p.bytes
)
SELECT (SELECT count(*) FROM gone) AS rows, (SELECT coalesce(sum(bytes), 0) FROM gone)::bigint AS bytes,
       (SELECT count(*) FROM prunable) AS candidates,
       (SELECT coalesce(sum(bytes), 0) FROM prunable)::bigint AS candidate_bytes"""

_WAL_INSERT_LSN_SQL = "SELECT pg_current_wal_insert_lsn()::text"

# $1 goes through text: asyncpg binds a pg_lsn parameter as int8, so the
# position string from read_wal_insert_lsn is refused as $1::pg_lsn.
_WAL_BYTES_SINCE_SQL = (
    "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::text::pg_lsn)::bigint"
)

_CHECKPOINT_WAL_RATE_CEILING_SQL = """SELECT pg_size_bytes(current_setting('max_wal_size'))::float8
       / (1 + current_setting('checkpoint_completion_target')::float8)
       / extract(epoch FROM current_setting('checkpoint_timeout')::interval)"""

_ARCHIVE_MODE_SQL = "SELECT current_setting('archive_mode')"

_ARCHIVE_STATE_SQL = (
    "SELECT a.last_archived_wal, a.last_archived_time, a.last_failed_time, "
    "pg_walfile_name(pg_current_wal_lsn()) AS current_wal, "
    "pg_size_bytes(current_setting('wal_segment_size')) AS segment_bytes "
    "FROM pg_stat_archiver a"
)

_WAL_FILE_NAME = re.compile(r"[0-9A-Fa-f]{24}")


def job_status_prunes_checkpoints(
    status: str | None, execution_lane: str | None
) -> bool:
    """Whether a job in this status has a dead checkpoint thread.

    The Python form of :data:`TERMINAL_PRUNE_STATUS_SQL`, the rule
    ``update_job_status`` prunes on: a completed job, or a failed or cancelled
    job outside the stateless lane (a stateless job can still resume).
    """

    return status == "completed" or (
        status in ("failed", "cancelled") and execution_lane != "stateless"
    )


@dataclass(frozen=True, slots=True)
class CheckpointPruneStep:
    """What one step deleted, in rows and stored blob bytes.

    ``prunable_bytes`` is the stored size of all blob versions that were
    prunable when the step started; ``drained`` is true when the step deleted
    every one of them.
    """

    checkpoints: int
    writes: int
    blob_rows: int
    blob_bytes: int
    prunable_bytes: int
    drained: bool

    @property
    def deleted(self) -> int:
        return self.checkpoints + self.writes + self.blob_rows


def _deleted_rows(status: Any) -> int:
    if isinstance(status, str) and status.startswith("DELETE "):
        return int(status.split()[1])
    return 0


def _is_undefined_table(exc: BaseException) -> bool:
    return type(exc).__name__ == "UndefinedTableError"


async def run_checkpoint_prune_step(
    conn: Any, thread_id: str, *, keep_n: int, byte_cap: int
) -> CheckpointPruneStep:
    """Run one bounded prune step on ``thread_id`` inside the caller's transaction.

    The step's first statement sets ``statement_timeout`` and ``lock_timeout``
    for the rest of the caller's transaction. Then checkpoints, writes and one
    blob batch are deleted, in that order, each statement in its own savepoint.
    A missing table (``UndefinedTableError``) skips its statement, and a
    missing blob table counts as drained. Any other error propagates and
    rolls back the caller's transaction; :func:`is_prune_timeout` tells a
    server-side timeout from other failures.

    ``keep_n == 0`` deletes the whole thread. The blob batch takes blob
    versions in version order until ``byte_cap`` stored bytes, and always at
    least one.

    Limit: a fork is protected once it has committed. A fork that commits
    during the blob batch and references a blob version ranked past
    ``keep_n`` can be missed. For linear histories the race is closed,
    because the saver's ``aput`` is atomic and the newest version of each
    channel ranks first.
    """

    await conn.execute(
        _SET_STEP_TIMEOUTS_SQL, STEP_STATEMENT_TIMEOUT, STEP_LOCK_TIMEOUT
    )

    deleted_checkpoints: list[Any] = []
    try:
        async with conn.transaction():
            deleted_checkpoints = list(
                await conn.fetch(_DELETE_CHECKPOINTS_SQL, thread_id, keep_n)
            )
    except Exception as exc:
        if not _is_undefined_table(exc):
            raise

    writes = 0
    if deleted_checkpoints:
        try:
            async with conn.transaction():
                writes += _deleted_rows(
                    await conn.execute(
                        _DELETE_WRITES_BY_ID_SQL,
                        thread_id,
                        [row["checkpoint_ns"] for row in deleted_checkpoints],
                        [row["checkpoint_id"] for row in deleted_checkpoints],
                    )
                )
        except Exception as exc:
            if not _is_undefined_table(exc):
                raise

    try:
        async with conn.transaction():
            writes += _deleted_rows(
                await conn.execute(_DELETE_OLD_ORPHAN_WRITES_SQL, thread_id, keep_n)
            )
    except Exception as exc:
        if not _is_undefined_table(exc):
            raise

    try:
        async with conn.transaction():
            batch = await conn.fetchrow(
                _DELETE_BLOB_BATCH_SQL, thread_id, keep_n, byte_cap
            )
    except Exception as exc:
        if not _is_undefined_table(exc):
            raise
        return CheckpointPruneStep(
            checkpoints=len(deleted_checkpoints),
            writes=writes,
            blob_rows=0,
            blob_bytes=0,
            prunable_bytes=0,
            drained=True,
        )

    return CheckpointPruneStep(
        checkpoints=len(deleted_checkpoints),
        writes=writes,
        blob_rows=batch["rows"],
        blob_bytes=batch["bytes"],
        prunable_bytes=batch["candidate_bytes"],
        drained=batch["rows"] == batch["candidates"],
    )


def is_prune_timeout(exc: BaseException) -> bool:
    """Whether ``exc`` is a step's statement or lock timeout, or a client timeout."""

    return type(exc).__name__ in _TIMEOUT_ERROR_NAMES


async def read_wal_insert_lsn(conn: Any) -> str | None:
    """The server's current WAL insert position, or ``None`` when unreadable."""

    try:
        async with conn.transaction():
            return await conn.fetchval(_WAL_INSERT_LSN_SQL)
    except Exception:
        return None


async def wal_bytes_since(conn: Any, lsn: str) -> int | None:
    """WAL bytes written since ``lsn``, or ``None`` when unreadable."""

    try:
        async with conn.transaction():
            return await conn.fetchval(_WAL_BYTES_SINCE_SQL, lsn)
    except Exception:
        return None


async def checkpoint_wal_rate_ceiling(conn: Any) -> float | None:
    """The WAL rate, in bytes per second, the server's checkpoint settings absorb.

    ``max_wal_size / (1 + checkpoint_completion_target) / checkpoint_timeout``.
    ``None`` when the settings cannot be read or the result is not positive.
    """

    try:
        async with conn.transaction():
            ceiling = float(await conn.fetchval(_CHECKPOINT_WAL_RATE_CEILING_SQL))
    except Exception:
        return None
    if not ceiling > 0:
        return None
    return ceiling


class CheckpointPrunePacer:
    """Sleeps between steps so the WAL they write keeps to ``bytes_per_second``.

    With ``None`` as the rate it never sleeps.
    """

    def __init__(
        self,
        bytes_per_second: float | None,
        *,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        self.bytes_per_second = bytes_per_second
        self._sleep = sleep

    async def after_step(
        self,
        written_bytes: int,
        elapsed_s: float,
        *,
        max_sleep_s: float | None = None,
    ) -> float:
        """Sleep the time ``written_bytes`` should have taken beyond ``elapsed_s``.

        ``max_sleep_s`` caps the sleep (a deadline). Returns the seconds slept.
        """

        if self.bytes_per_second is None:
            return 0.0
        seconds = max(0.0, written_bytes / self.bytes_per_second - elapsed_s)
        if max_sleep_s is not None:
            seconds = max(0.0, min(seconds, max_sleep_s))
        await self._sleep(seconds)
        return seconds

    async def wait(self, seconds: float) -> None:
        """Sleep ``seconds`` (at least 0) through the injected sleep."""

        await self._sleep(max(0.0, seconds))


@dataclass(frozen=True, slots=True)
class ArchiveState:
    """How far the WAL archive is behind, and whether its last upload failed."""

    backlog_bytes: int
    failing: bool

    @property
    def blocks_prune(self) -> bool:
        return self.failing or self.backlog_bytes > ARCHIVE_BACKLOG_LIMIT_BYTES


def wal_segment_number(name: str | None, segment_bytes: int) -> int | None:
    """The segment number of a WAL file name, ignoring its timeline.

    The first 24 hex characters (``TTTTTTTTLLLLLLLLSSSSSSSS``) give
    ``log * (0x100000000 // segment_bytes) + seg``; a ``.partial`` or
    ``.backup`` suffix is ignored. ``None`` for ``None``, a ``.history`` file,
    or a name that does not start with 24 hex characters.
    """

    if name is None or name.endswith(".history"):
        return None
    if _WAL_FILE_NAME.match(name) is None:
        return None
    log = int(name[8:16], 16)
    seg = int(name[16:24], 16)
    return log * (0x100000000 // segment_bytes) + seg


async def read_archive_state(conn: Any) -> ArchiveState | None:
    """The WAL archiver's backlog and failure state from ``pg_stat_archiver``.

    ``None`` when archiving is off, or when the state cannot be read (a
    standby, missing rights): there is then no back-off.

    The backlog counts the segments between the last archived WAL file and
    the current one. Known blind spot: after a statistics reset (a crash
    restart on PostgreSQL 15 and later, a failover,
    ``pg_stat_reset_shared('archiver')``), ``last_archived_wal`` is NULL until
    the first successful archive, so the backlog reads 0. A failing archive
    is still caught by ``failing``.
    """

    try:
        async with conn.transaction():
            if await conn.fetchval(_ARCHIVE_MODE_SQL) == "off":
                return None
            row = await conn.fetchrow(_ARCHIVE_STATE_SQL)
        segment_bytes = row["segment_bytes"]
        current = wal_segment_number(row["current_wal"], segment_bytes)
        archived = wal_segment_number(row["last_archived_wal"], segment_bytes)
        backlog_bytes = (
            0
            if current is None or archived is None
            else max(0, current - archived) * segment_bytes
        )
        last_failed = row["last_failed_time"]
        last_archived = row["last_archived_time"]
        failing = last_failed is not None and (
            last_archived is None or last_failed > last_archived
        )
    except Exception:
        return None
    return ArchiveState(backlog_bytes=backlog_bytes, failing=failing)
