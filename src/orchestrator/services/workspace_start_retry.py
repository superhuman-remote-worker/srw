"""Start a job's workspace again when it ran out of time, without a person.

A job whose workspace missed its readiness, image-pull or SSH window waits in
startup attention. The way out is Resume: exactly that Pod is retired, its
volume kept, and the dispatcher starts a new one. Nobody presses Resume for an
automation, a pipeline or a batch run, so the lifecycle tick does it here, at
most ``workspace.startRetries`` times per start of the job
(:mod:`orchestrator.database.workspace_start_retry` keeps the count). After
that, and for every other attention, the job waits for a person as before. The
job's status never changes because of this.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any

from orchestrator.database.workspace_start_retry import (
    RETIRABLE_STARTUP_ATTENTION_REASONS,
    workspace_start_retry_limit,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner

logger = logging.getLogger(__name__)

#: New starts one lifecycle tick begins; the rest wait for the next tick.
START_RETRIES_PER_TICK = 5


async def retire_unstarted_job_workspace(
    provisioner: Any, job_id: str, runtime: str, *, log: logging.Logger = logger
) -> bool:
    """Retire exactly the job's runtime whose startup ran out; keep its PVC.

    False when the retirement was not admitted; nothing was deleted then.
    True once it is admitted: what this call does not finish, the cleanup
    sweep does.
    """

    owner = WorkspaceOwner.job(job_id)
    intent = await provisioner.prepare_workspace_cleanup_intent(
        owner,
        expected_runtime_incarnation=runtime,
        target_disposition="deleted",
        reclaim_shared_resources=False,
        admission_source="explicit",
    )
    if not isinstance(intent, dict):
        return False
    try:
        async with asyncio.timeout(20):
            await provisioner.reconcile_workspace_cleanup_intent(
                owner,
                expected_runtime_incarnation=runtime,
                intent_generation=int(intent["intent_generation"]),
            )
    except TimeoutError:
        # The committed intent is finished by the cleanup sweep.
        log.info(
            "Retirement of job %s runtime %s continues in the background",
            job_id,
            runtime,
        )
    except Exception:
        log.exception(
            "Retirement of job %s runtime %s will be retried by the sweep",
            job_id,
            runtime,
        )
    return True


async def retry_timed_out_job_starts(
    *, store: Any, provisioner: Any, completion_commands_enabled: bool = False
) -> int:
    """Begin the automatic new starts that are due; how many were begun.

    The store decides and counts each one under the job's row lock, so a
    person's Resume, a Pause, a Cancel and a second replica are safe beside
    it. A retirement that is not admitted yet is tried again on the next tick
    without a second count.
    """

    limit = workspace_start_retry_limit()
    listing = getattr(type(store), "list_timed_out_job_creations", None)
    join = getattr(type(store), "join_resume_to_job_workspace_creation", None)
    if limit <= 0 or not callable(listing) or not callable(join):
        return 0
    due = await listing(
        store,
        reasons=sorted(RETIRABLE_STARTUP_ATTENTION_REASONS),
        retry_limit=limit,
        limit=START_RETRIES_PER_TICK,
    )
    begun = 0
    for row in due:
        job_id = str(row["job_id"])
        try:
            joined = await join(
                store,
                job_id,
                feedback=None,
                feedback_reason=None,
                retirable_attention_reasons=RETIRABLE_STARTUP_ATTENTION_REASONS,
                completion_commands_enabled=completion_commands_enabled,
                automatic_retry_limit=limit,
            )
            if not joined or joined.get("outcome") != "retire":
                continue
            retired = await retire_unstarted_job_workspace(
                provisioner, job_id, str(joined["runtime_incarnation"])
            )
        except Exception:
            logger.exception(
                "Job %s: the new start of its workspace failed; it is tried "
                "again on the next tick",
                job_id,
            )
            continue
        if not retired:
            logger.info(
                "Job %s: its workspace ran out of time (%s) and could not be "
                "replaced yet; it is tried again on the next tick",
                job_id,
                joined.get("reason_code"),
            )
            continue
        begun += 1
        logger.warning(
            "Job %s: its workspace ran out of time while starting (%s); it "
            "starts again by itself (at most %d times per start)",
            job_id,
            joined.get("reason_code"),
            limit,
        )
    return begun


__all__ = [
    "START_RETRIES_PER_TICK",
    "retire_unstarted_job_workspace",
    "retry_timed_out_job_starts",
]
