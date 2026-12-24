"""Complete-job admission, replay, and durable workflow composition."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
import logging
import time
from typing import Any

from fastapi import HTTPException, Request
from fastapi.responses import JSONResponse

from orchestrator.schemas.job_runtime import JobCompleteRequest
from orchestrator.services.completion import START_REFUSED_ERROR_TYPE


DURABLE_COMPLETION_HTTP_ERROR = "_completion_http_error"
#: Half of the 60 s after which an agent gives up on its completion call.
SLOW_COMPLETION_SECONDS = 30.0
#: Lane fences and transport fields: never part of the admitted payload.
_COMPLETION_TRANSPORT_FIELDS = frozenset(
    {
        "lease_token",
        "agent_id",
        "client_report_id",
        "pinned_delivery_id",
        "pinned_projection_digest",
        "pinned_delivery_proof",
        "pinned_process_generation",
        "pinned_pod_uid",
    }
)


@dataclass(frozen=True, slots=True)
class JobCompletionDependencies:
    """Per-application collaborators for completion report handling."""

    store: Any
    require_internal: Callable[[Request], Awaitable[Any]]
    commands_enabled: Callable[[], bool]
    status_reorder_enabled: Callable[[], bool]
    inline_delay_seconds: Callable[[], float]
    accept_command: Callable[..., Awaitable[Any]]
    finalizer: Callable[[], Any]
    legacy_complete: Callable[..., Awaitable[dict[str, Any]]]
    logger: logging.Logger
    sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep


@dataclass(frozen=True, slots=True)
class PersistedCompletionDependencies:
    """The sole operation needed by a background finalizer resume."""

    legacy_complete: Callable[..., Awaitable[dict[str, Any]]]


def durable_completion_http_outcome(exc: HTTPException) -> dict[str, Any]:
    """Encode a deterministic HTTP guard as an exact replayable outcome."""

    return {
        DURABLE_COMPLETION_HTTP_ERROR: {
            "status_code": int(exc.status_code),
            "detail": exc.detail,
            "headers": dict(exc.headers or {}),
        }
    }


def raise_durable_completion_http_outcome(outcome: Mapping[str, Any]) -> None:
    """Raise a stored deterministic HTTP result without changing its shape."""

    envelope = outcome.get(DURABLE_COMPLETION_HTTP_ERROR)
    if not isinstance(envelope, Mapping):
        return
    raise HTTPException(
        status_code=int(envelope.get("status_code", 500)),
        detail=envelope.get("detail"),
        headers=dict(envelope.get("headers") or {}) or None,
    )


async def run_persisted_completion_workflow(
    effect_runner: Any,
    *,
    dependencies: PersistedCompletionDependencies,
) -> dict[str, Any]:
    """Rebuild the authenticated request body for a background resume."""

    command = effect_runner.command
    payload = dict(command.get("payload") or {})
    from orchestrator.services.job_completion_commands import (
        ACCEPTED_COMPLETION_DECISION_KEY,
    )

    from orchestrator.services.workspace_idle_completion_events import (
        ACCEPTED_IDLE_WAIT_SOURCE_KEY,
    )

    payload.pop(ACCEPTED_COMPLETION_DECISION_KEY, None)
    payload.pop(ACCEPTED_IDLE_WAIT_SOURCE_KEY, None)
    payload.update(
        {
            "lease_token": command.get("accepted_lease_token"),
            "agent_id": command.get("accepted_agent_id"),
            "client_report_id": command.get("client_report_id"),
        }
    )
    body = JobCompleteRequest(**payload)
    try:
        return await dependencies.legacy_complete(
            None,
            str(command["job_id"]),
            body,
            _authorized=True,
            _effect_runner=effect_runner,
        )
    except HTTPException as exc:
        if exc.status_code >= 500:
            raise
        return durable_completion_http_outcome(exc)


async def complete_job(
    request: Request,
    job_id: str,
    body: JobCompleteRequest,
    *,
    dependencies: JobCompletionDependencies,
    _authorized: bool = False,
) -> Any:
    """Run :func:`_complete_job` and say so when the caller waited for long."""

    started = time.monotonic()
    try:
        return await _complete_job(
            request, job_id, body, dependencies=dependencies, _authorized=_authorized
        )
    finally:
        seconds = time.monotonic() - started
        if seconds > SLOW_COMPLETION_SECONDS:
            dependencies.logger.warning(
                "The completion call of job %s took %.0f s; an agent without a "
                "lease gives up after 60 s and reports again",
                job_id,
                seconds,
            )


async def _complete_job(
    request: Request,
    job_id: str,
    body: JobCompleteRequest,
    *,
    dependencies: JobCompletionDependencies,
    _authorized: bool = False,
) -> Any:
    """Authenticate, optionally admit a durable command, then run effects.

    With the default-off gate closed this calls the legacy implementation
    directly and never reads or writes any completion-command relation.
    """

    if not _authorized:
        await dependencies.require_internal(request)
    if (
        isinstance(body.error, Mapping)
        and body.error.get("type") == START_REFUSED_ERROR_TYPE
    ):
        # Reserved for the refusal the orchestrator admits for a claim
        # (refuse_job_start), which never comes through this route. An
        # agent's report must not claim it, in either mode.
        raise HTTPException(
            status_code=422,
            detail={
                "code": "completion_reserved_error_type",
                "message": (
                    f"error.type {START_REFUSED_ERROR_TYPE!r} is reserved for "
                    "the orchestrator"
                ),
            },
        )
    if not dependencies.commands_enabled():
        return await dependencies.legacy_complete(
            request,
            job_id,
            body,
            _authorized=True,
        )

    from orchestrator.services.job_completion_commands import (
        CompletionCommandNotFound,
        CompletionControlInProgress,
        CompletionFenceRejected,
        CompletionInProgress,
        CompletionNonTerminalReport,
        CompletionPayloadMismatch,
        CompletionTeardownInProgress,
    )

    payload = body.model_dump(mode="json", exclude=set(_COMPLETION_TRANSPORT_FIELDS))
    try:
        accepted = await dependencies.accept_command(
            dependencies.store,
            job_id=job_id,
            payload=payload,
            status_reorder_enabled=dependencies.status_reorder_enabled(),
            lease_token=body.lease_token,
            agent_id=str(body.agent_id) if body.agent_id is not None else None,
            pinned_delivery_id=body.pinned_delivery_id,
            pinned_projection_digest=body.pinned_projection_digest,
            pinned_delivery_proof=body.pinned_delivery_proof,
            pinned_process_generation=body.pinned_process_generation,
            pinned_pod_uid=body.pinned_pod_uid,
            client_report_id=(
                str(body.client_report_id)
                if body.client_report_id is not None
                else None
            ),
            requested_by=(
                f"agent:{body.agent_id}"
                if body.agent_id is not None
                else f"worker-lease:{body.lease_token}"
            ),
        )
    except CompletionCommandNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except CompletionNonTerminalReport as exc:
        raise HTTPException(
            status_code=422,
            detail={
                "code": "completion_non_terminal_report",
                "message": str(exc),
            },
        ) from exc
    except CompletionPayloadMismatch as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    except CompletionInProgress as exc:
        raise HTTPException(
            status_code=409,
            detail=str(exc),
            headers={"Retry-After": "1"},
        ) from exc
    except CompletionTeardownInProgress as exc:
        raise HTTPException(
            status_code=409,
            detail=str(exc),
            headers={"Retry-After": "1"},
        ) from exc
    except CompletionControlInProgress as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except CompletionFenceRejected as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc

    if accepted.disposition == "replay_done":
        raise_durable_completion_http_outcome(accepted.outcome or {})
        return JSONResponse(
            content=accepted.outcome or {},
            headers={"Idempotent-Replayed": "true"},
        )
    if accepted.disposition == "replay_parked":
        return JSONResponse(
            status_code=202,
            content={
                "status": "still_pending",
                "job_id": accepted.job_id,
                "command_id": accepted.command_id,
                "command_state": accepted.state,
            },
            headers={"Idempotent-Replayed": "true"},
        )
    if accepted.disposition == "replay_superseded":
        outcome = dict(accepted.outcome or {})
        outcome.setdefault("status", "superseded")
        outcome.setdefault("job_id", accepted.job_id)
        outcome.setdefault("winning_report_seq", accepted.winning_report_seq)
        return JSONResponse(
            content=outcome,
            headers={"Idempotent-Replayed": "true"},
        )
    if accepted.disposition == "replay_force_resolved":
        outcome = dict(accepted.outcome or {})
        outcome.setdefault("status", "force_resolved")
        outcome.setdefault("job_id", accepted.job_id)
        outcome.setdefault("abandoned_effects", list(accepted.abandoned_effects))
        return JSONResponse(
            content=outcome,
            headers={"Idempotent-Replayed": "true"},
        )

    dependencies.logger.info(
        "Completion command %s accepted for job %s",
        accepted.command_id,
        accepted.job_id,
    )

    if accepted.disposition == "fresh" and accepted.queue_terminalized:
        return JSONResponse(
            status_code=202,
            content={
                "status": "accepted_pending",
                "job_id": accepted.job_id,
                "command_id": accepted.command_id,
                "command_state": accepted.state,
            },
        )

    finalizer = dependencies.finalizer()
    inline_error: HTTPException | None = None

    async def _inline_workflow(effect_runner: Any) -> dict[str, Any]:
        nonlocal inline_error
        inline_delay = dependencies.inline_delay_seconds()
        if inline_delay > 0:
            dependencies.logger.info(
                "Completion command %s claimed for job %s; inline delay %.3fs",
                accepted.command_id,
                accepted.job_id,
                inline_delay,
            )
            await dependencies.sleep(inline_delay)
        try:
            return await dependencies.legacy_complete(
                request,
                job_id,
                body,
                _authorized=True,
                _effect_runner=effect_runner,
            )
        except HTTPException as exc:
            if exc.status_code >= 500:
                inline_error = exc
                raise
            return durable_completion_http_outcome(exc)

    finalized = await finalizer.finalize_command(
        accepted.command_id,
        callback=_inline_workflow,
        inline=True,
    )
    if (
        finalized.disposition in {"done", "terminal", "superseded", "force_resolved"}
        and finalized.outcome
    ):
        raise_durable_completion_http_outcome(finalized.outcome)
        return finalized.outcome
    if inline_error is not None:
        raise inline_error
    if finalized.state == "missing":
        raise HTTPException(
            status_code=404,
            detail="Accepted completion command no longer exists",
        )
    return JSONResponse(
        status_code=202,
        content={
            "status": "accepted_pending",
            "job_id": accepted.job_id,
            "command_id": accepted.command_id,
            "command_state": finalized.state,
        },
    )


async def refuse_job_start(
    job_id: str,
    *,
    reason: str,
    message: str,
    resume: bool,
    agent_id: str | None = None,
    lease_token: int | None = None,
    dependencies: JobCompletionDependencies,
) -> bool:
    """Fail a claimed job whose start bundle was refused, through the ledger.

    Connector drivers decision 34. While completion commands own job status,
    a claim owner cannot write ``failed`` itself: the refusal is admitted as
    the terminal report the job's claim would have sent, under that claim's
    own fence (the pinned claim's ``agent_id`` or the stateless worker's
    ``lease_token``) and only while the claimed row is still ``processing``.
    The finalizer then writes ``failed`` with ``message`` through its status
    CAS. A cancel or another control that won the row first, before admission
    or before the finalizer, keeps it; a stale claim is fenced out. A
    stateless admission also closes the queue unit, so nothing claims the job
    again. The row's origin is ``dispatch``.

    ``resume`` says whether the refused claim resumed a job that had already
    run (the pinned resume lane, or a stateless job with a checkpoint). The
    finalizer then keeps the job's workspace instead of tearing it down
    (``completion.refused_resume_keeps_workspace``); a refused fresh start
    still tears down what was provisioned for it.

    Only the admission runs here: it is bounded database work, and the
    background finalizer drain picks the command up. Returns whether the
    command was admitted. ``False`` leaves the job to its lane's earlier
    behaviour; that includes completion commands being off, where the caller
    keeps its own handling.
    """

    from orchestrator.services.job_completion_commands import CompletionCommandError

    logger = dependencies.logger
    if not dependencies.commands_enabled():
        return False
    body = JobCompleteRequest(
        should_stop=True,
        goal_achieved=False,
        error={
            "type": START_REFUSED_ERROR_TYPE,
            "reason": reason,
            "message": message,
            "recoverable": False,
            "resume": bool(resume),
        },
        lease_token=lease_token,
        agent_id=agent_id,
    )
    try:
        accepted = await dependencies.accept_command(
            dependencies.store,
            job_id=job_id,
            payload=body.model_dump(
                mode="json", exclude=set(_COMPLETION_TRANSPORT_FIELDS)
            ),
            status_reorder_enabled=dependencies.status_reorder_enabled(),
            lease_token=lease_token,
            agent_id=agent_id,
            client_report_id=None,
            # The claim set ``processing``; a control that moved the row
            # since keeps it, and nothing is admitted.
            expected_job_status="processing",
            origin="dispatch",
            requested_by=(
                f"start-refusal:agent:{agent_id}"
                if agent_id is not None
                else f"start-refusal:worker-lease:{lease_token}"
            ),
        )
    except CompletionCommandError as exc:
        # The claim lost its row first (a control, a newer owner, a stolen
        # lease): whoever won it decides the job.
        logger.warning(
            "Dispatch: start refusal for job %s (%s) not admitted: %s",
            job_id,
            reason,
            exc,
        )
        return False
    except Exception:
        logger.exception(
            "Dispatch: start refusal for job %s (%s) could not be admitted",
            job_id,
            reason,
        )
        return False
    logger.info(
        "Dispatch: start refusal for job %s (%s) admitted as completion command %s",
        job_id,
        reason,
        accepted.command_id,
    )
    return True


__all__ = [
    "DURABLE_COMPLETION_HTTP_ERROR",
    "JobCompletionDependencies",
    "PersistedCompletionDependencies",
    "START_REFUSED_ERROR_TYPE",
    "complete_job",
    "durable_completion_http_outcome",
    "raise_durable_completion_http_outcome",
    "refuse_job_start",
    "run_persisted_completion_workflow",
]
