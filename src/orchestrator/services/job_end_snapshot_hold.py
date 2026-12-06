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

logger = logging.getLogger(__name__)


class JobEndSnapshotHold:
    """The lease of one job-end request on its job's cleanup intent."""

    def __init__(self, db: Any, *, job_id: str, runtime_incarnation: str) -> None:
        self._db = db
        self._job_id = job_id
        self._runtime_incarnation = runtime_incarnation
        self._started = False
        self._held_until: datetime | None = None
        self._renewal: asyncio.Task[None] | None = None

    async def start(self) -> None:
        """Write the lease and start renewing it; once per request."""

        if self._started:
            return
        self._started = True
        hold = getattr(type(self._db), "hold_job_end_workspace_cleanup", None)
        if not callable(hold):
            return
        try:
            written = await self._write(hold)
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
        self._held_until = written.held_until
        self._renewal = asyncio.create_task(
            self._renew(hold, time.monotonic()),
            name=f"job-end-snapshot-hold:{self._job_id}",
        )

    async def close(self) -> None:
        """Stop renewing and put the hold back; never raises."""

        renewal, self._renewal = self._renewal, None
        if renewal is not None:
            renewal.cancel()
            await asyncio.gather(renewal, return_exceptions=True)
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

    async def _write(self, hold: Callable[..., Any]) -> Any:
        return await hold(
            self._db,
            self._job_id,
            runtime_incarnation=self._runtime_incarnation,
            hold_seconds=bounds.JOB_END_SNAPSHOT_LEASE_SECONDS,
        )

    async def _renew(self, hold: Callable[..., Any], started_at: float) -> None:
        while True:
            await asyncio.sleep(bounds.JOB_END_SNAPSHOT_RENEW_SECONDS)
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
                written = await self._write(hold)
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
            self._held_until = written.held_until
