"""The request that ended a job holds its workspace while it reads the snapshot.

The background clean-up deletes a finished job's Pod once it lists the job's
cleanup intent. The request that ended the job reads the job's snapshot over
SSH from that Pod first, so it writes a lease on the intent right before its
read, renews it while it reads and puts it back when its teardown returns
(the column, the predicate and the bounds are described in
:mod:`orchestrator.database.job_end_snapshot_hold`).

The hold never fails or slows the request: it takes no lock, every database
error is a WARNING, and the request goes on as it did before the hold existed.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime
from typing import Any, Callable

from orchestrator.database import job_end_snapshot_hold as bounds
from orchestrator.database.job_end_snapshot_hold import JobEndCleanupHoldWrite

logger = logging.getLogger(__name__)


def _read_write_error(write: asyncio.Future) -> None:
    """Read a finished lease write's error; nothing else is done with it."""

    if not write.cancelled():
        write.exception()


class JobEndSnapshotHold:
    """The lease of one job-end request on its job's cleanup intent.

    Every lease write runs to its end, even when the request is cancelled
    while it waits for the answer, so after one cancellation the lease in the
    row is one this hold remembers and can put back. A second cancellation
    ends the wait: the write still runs to its end, but its lease is not
    remembered and runs out by itself.
    """

    def __init__(self, db: Any, *, job_id: str, runtime_incarnation: str) -> None:
        self._db = db
        self._job_id = job_id
        self._runtime_incarnation = runtime_incarnation
        self._started = False
        self._held_until: datetime | None = None
        self._renewal: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    async def start(self) -> None:
        """Write the lease and start renewing it; once per request."""

        if self._started:
            return
        self._started = True
        hold = getattr(type(self._db), "hold_job_end_workspace_cleanup", None)
        if not callable(hold):
            return
        try:
            written = await self._write_lease(hold)
        except Exception as exc:
            logger.warning(
                "Job %s: the hold on the workspace for its snapshot read could "
                "not be written (%s); the request goes on without it",
                self._job_id,
                exc,
            )
            return
        if written is None:
            # No unsettled intent admitted by the job's end: nothing to hold.
            return
        if not written.was_held:
            logger.warning(
                "Job %s: the background clean-up was free to take the workspace "
                "before this request held it; a clean-up already under way may "
                "still delete the Pod during the snapshot read",
                self._job_id,
            )
        self._renewal = asyncio.create_task(
            self._renew(hold, time.monotonic()),
            name=f"job-end-snapshot-hold:{self._job_id}",
        )

    async def close(self) -> None:
        """Stop renewing and put the hold back; raises only a cancellation.

        The renewal is told to stop, not cancelled: a renewal write already
        sent runs to its end first, so the put-back names the lease that is in
        the row. If this request is cancelled while it waits for that write,
        it still waits for the write once more and puts the hold back, then
        the cancellation goes on; a second cancellation ends the wait and the
        lease runs out by itself.
        """

        self._stop.set()
        renewal, self._renewal = self._renewal, None
        if renewal is not None:
            try:
                await asyncio.wait({renewal})
            except asyncio.CancelledError:
                await asyncio.wait({renewal})
                await self._put_back()
                raise
        await self._put_back()

    async def _put_back(self) -> None:
        held_until, self._held_until = self._held_until, None
        if held_until is None:
            return
        release = getattr(
            type(self._db), "release_job_end_workspace_cleanup_hold", None
        )
        if not callable(release):
            return
        try:
            await release(
                self._db,
                self._job_id,
                runtime_incarnation=self._runtime_incarnation,
                held_until=held_until,
            )
        except Exception as exc:
            logger.warning(
                "Job %s: the hold on the workspace could not be put back (%s); "
                "the background clean-up takes over within %d seconds",
                self._job_id,
                exc,
                bounds.JOB_END_SNAPSHOT_LEASE_SECONDS,
            )

    async def _write_lease(
        self, hold: Callable[..., Any]
    ) -> JobEndCleanupHoldWrite | None:
        """Write the lease and remember it.

        The write runs in its own task. If the caller is cancelled while it
        waits for the answer, the write that was sent still ends and its lease
        is remembered before the cancellation goes on. A write left alone by a
        second cancellation has its error read when it ends, so it is not
        reported as never retrieved.
        """

        write = asyncio.ensure_future(
            hold(
                self._db,
                self._job_id,
                runtime_incarnation=self._runtime_incarnation,
                hold_seconds=bounds.JOB_END_SNAPSHOT_LEASE_SECONDS,
            )
        )
        write.add_done_callback(_read_write_error)
        try:
            written = await asyncio.shield(write)
        except asyncio.CancelledError:
            await asyncio.wait({write})
            if not write.cancelled() and write.exception() is None:
                self._remember(write.result())
            raise
        self._remember(written)
        return written

    def _remember(self, written: JobEndCleanupHoldWrite | None) -> None:
        if written is not None:
            self._held_until = written.held_until

    async def _renew(self, hold: Callable[..., Any], started_at: float) -> None:
        while True:
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=bounds.JOB_END_SNAPSHOT_RENEW_SECONDS
                )
            except TimeoutError:
                pass
            else:
                # close(): the request's teardown has returned.
                return
            held_for = time.monotonic() - started_at
            if held_for >= bounds.JOB_END_SNAPSHOT_HOLD_MAX_SECONDS:
                logger.warning(
                    "Job %s: the snapshot read has held the workspace for %d "
                    "seconds; the hold is no longer renewed and runs out within "
                    "%d seconds",
                    self._job_id,
                    held_for,
                    bounds.JOB_END_SNAPSHOT_LEASE_SECONDS,
                )
                return
            try:
                written = await self._write_lease(hold)
            except Exception as exc:
                logger.warning(
                    "Job %s: the hold on the workspace could not be renewed (%s); "
                    "the background clean-up may take the workspace over %d "
                    "seconds after the last renewal",
                    self._job_id,
                    exc,
                    bounds.JOB_END_SNAPSHOT_LEASE_SECONDS,
                )
                continue
            if written is None:
                # The intent was settled or is gone: nothing left to hold.
                return
            if not written.was_held:
                logger.warning(
                    "Job %s: the hold on the workspace had run out during the "
                    "snapshot read and was taken again; a clean-up in between "
                    "may have deleted the Pod",
                    self._job_id,
                )
