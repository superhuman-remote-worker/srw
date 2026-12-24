"""In-flight LangGraph checkpoint retention.

The terminal prune (``PostgresDB.delete_checkpoint_thread``, fired from
``update_job_status``) only runs once a job reaches a terminal status. A job that
runs for hours therefore accumulates a full state blob per super-step for its
ENTIRE life, and concurrent long jobs can fill the checkpointer's Postgres PVC
before any of them terminates (observed 2026-07-23 and again 2026-07-27 — the
16Gi volume refilled to ~15GB of ``checkpoint_blobs`` in 4 days).

This sweeper is the *primary* defense: periodically cap every thread to the
newest ``CHECKPOINT_RETENTION_KEEP`` checkpoints via
``PostgresDB.run_checkpoint_retention_pass`` — bounding live threads *while they
run*, in short paced steps. Leader-gated so the two HA replicas don't run the
global prune at once; a pass stops between threads once leadership is lost.

The leader check is **injected** (``is_leader_fn``) rather than imported, so this
module has no dependency on ``leader_election`` and can't accidentally bind a
different ``is_leader`` Event than ``main`` under the repo's dual import paths
(``services.x`` at runtime vs ``orchestrator.services.x`` under pytest).

Config (env), set by the chart's ``checkpointer.retention``:
- ``CHECKPOINT_RETENTION_KEEP``          — checkpoints kept per (thread, ns).
  Default 3.
- ``CHECKPOINT_RETENTION_INTERVAL_S``    — seconds from the end of one sweep to
  the start of the next; a checkpoint cleanup admission open for longer is
  reported. Default 600.
- ``CHECKPOINT_RETENTION_PASS_BUDGET_S`` — longest one sweep runs, in seconds.
  Default 300.
- ``CHECKPOINT_PRUNE_BATCH_BYTES``       — most stored checkpoint bytes one
  delete transaction removes. Default 33554432.
- ``CHECKPOINT_PRUNE_WAL_RATE_BYTES_S``  — WAL bytes per second the sweep aims
  to stay under; 0 means half of what the server's checkpoint settings allow.
  Default 0.

For the last three, a non-number or a value below 1 (below 0 for the WAL rate)
gives the default.

NOTE: A DELETE makes the space reusable; it does not shrink the volume.
``VACUUM FULL`` needs a drained window, ``lock_timeout`` and free space the size
of the kept data.
"""

from __future__ import annotations

import asyncio
import logging
import os
from typing import Any, Callable

logger = logging.getLogger(__name__)

_DEFAULT_BATCH_BYTES = 33554432
_DEFAULT_PASS_BUDGET_S = 300
_DELETE_SUFFIX = ":delete"


def _keep_n() -> int:
    try:
        return int(os.environ.get("CHECKPOINT_RETENTION_KEEP", "3"))
    except ValueError:
        return 3


def _interval_s() -> int:
    try:
        return int(os.environ.get("CHECKPOINT_RETENTION_INTERVAL_S", "600"))
    except ValueError:
        return 600


def _env_int(name: str, default: int, minimum: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError:
        return default
    return value if value >= minimum else default


def _batch_bytes() -> int:
    return _env_int("CHECKPOINT_PRUNE_BATCH_BYTES", _DEFAULT_BATCH_BYTES, 1)


def _pass_budget_s() -> int:
    return _env_int("CHECKPOINT_RETENTION_PASS_BUDGET_S", _DEFAULT_PASS_BUDGET_S, 1)


def _wal_rate() -> int | None:
    """The WAL pace in bytes per second, or ``None`` for the automatic rate."""
    rate = _env_int("CHECKPOINT_PRUNE_WAL_RATE_BYTES_S", 0, 0)
    return rate or None


def _log_pace(rate: float, explicit: int | None, pace: dict[str, float]) -> None:
    """Log the pace a pass resolved: the first one, then each different one."""
    # 0: the pass ended before it resolved a rate.
    if rate <= 0 or pace.get("rate") == rate:
        return
    pace["rate"] = rate
    logger.info(
        "checkpoint retention: the prune aims to stay under %d WAL bytes per "
        "second (%s)",
        rate,
        "CHECKPOINT_PRUNE_WAL_RATE_BYTES_S" if explicit else "automatic",
    )


def _log_pass(result: Any, history: dict[str, int] | None) -> None:
    for key, outcome in result.threads.items():
        if outcome.deleted <= 0 and outcome.drained:
            continue
        # Skipped because the WAL archive is behind: the pass's one archive
        # warning already says so.
        if outcome.steps == 0 and outcome.stopped_on == "archive":
            continue
        if key.endswith(_DELETE_SUFFIX):
            thread_id, mode = key[: -len(_DELETE_SUFFIX)], "delete"
        else:
            thread_id, mode = key, "keep"
        if outcome.refused:
            state = "refused"
        elif outcome.drained:
            state = "drained"
        else:
            state = f"stopped: {outcome.stopped_on}"
        logger.info(
            "checkpoint prune: thread %s (%s): %d rows, %d blob bytes in %d steps "
            "and %.1f s, %s",
            thread_id,
            mode,
            outcome.deleted,
            outcome.blob_bytes,
            outcome.steps,
            outcome.seconds,
            state,
        )
    if result.stale_open_admissions > 0:
        logger.warning(
            "checkpoint retention: %d checkpoint cleanup admissions have been open "
            "longer than one sweep interval (oldest since %s); a prune step keeps "
            "failing, or another cleanup holds the thread",
            result.stale_open_admissions,
            result.oldest_open_admission,
        )
    if history is not None:
        undrained: dict[str, int] = {}
        for key, outcome in result.threads.items():
            if outcome.drained or outcome.prunable_bytes is None:
                continue
            previous = history.get(key)
            if previous is not None and outcome.prunable_bytes > previous:
                logger.warning(
                    "checkpoint retention: thread %s grows faster than the paced "
                    "prune removes it (%d prunable bytes, %d at the previous pass)",
                    key.removesuffix(_DELETE_SUFFIX),
                    outcome.prunable_bytes,
                    previous,
                )
            undrained[key] = outcome.prunable_bytes
        history.clear()
        history.update(undrained)
    if result.held_by_other_cleanup > 0:
        logger.info(
            "checkpoint retention: %d threads skipped because another cleanup "
            "holds them",
            result.held_by_other_cleanup,
        )


async def retention_tick(
    db: Any,
    *,
    leader: bool,
    history: dict[str, int] | None = None,
    pace: dict[str, float] | None = None,
    keep_going: Callable[[], bool] | None = None,
) -> int:
    """Run one retention pass. Prunes only when ``leader`` is True (so the two HA
    replicas don't run the global prune concurrently). Returns rows deleted
    (0 when skipped or nothing to prune).

    ``history`` maps each pass key (a thread ID, or ``"<thread ID>:delete"``
    for an ended job's delete mode) that the previous pass did not drain to
    its prunable bytes at that pass's first step; it is replaced with this
    pass's undrained keys. ``pace`` keeps the last logged WAL rate between
    passes. ``keep_going`` is asked before each thread.
    """
    if not leader:
        return 0
    wal_rate = _wal_rate()
    result = await db.run_checkpoint_retention_pass(
        _keep_n(),
        batch_bytes=_batch_bytes(),
        pass_budget_s=_pass_budget_s(),
        wal_rate_bytes_s=wal_rate,
        stale_admission_after_s=_interval_s(),
        keep_going=keep_going,
    )
    if pace is not None:
        _log_pace(result.wal_rate_bytes_s, wal_rate, pace)
    _log_pass(result, history)
    return result.deleted


async def run_retention_sweeper(
    db: Any,
    shutdown_event: asyncio.Event,
    is_leader_fn: Callable[[], bool],
) -> None:
    """Periodic leader-gated checkpoint-retention loop.

    ``is_leader_fn`` is called each tick for live leadership state (pass
    ``main``'s ``is_leader.is_set``), and handed to the pass as ``keep_going``
    so a pass stops between threads once leadership is lost. One ``history``
    is kept across passes for the growth warning. Best-effort: survives
    transient DB errors by logging and continuing. Mirrors
    ``security_events_prune_sweeper``.
    """
    interval_s = _interval_s()
    logger.info(
        "Checkpoint retention sweeper started (interval=%ds, keep=%d)",
        interval_s,
        _keep_n(),
    )
    history: dict[str, int] = {}
    pace: dict[str, float] = {}
    while not shutdown_event.is_set():
        try:
            deleted = await retention_tick(
                db,
                leader=bool(is_leader_fn()),
                history=history,
                pace=pace,
                keep_going=is_leader_fn,
            )
            if deleted:
                logger.info(
                    "checkpoint retention: pruned %d rows (keep_last=%d)",
                    deleted,
                    _keep_n(),
                )
        except Exception as e:
            logger.warning("checkpoint retention error (non-fatal): %s", e)
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=float(interval_s))
            break
        except asyncio.TimeoutError:
            pass
    logger.info("Checkpoint retention sweeper stopped")
