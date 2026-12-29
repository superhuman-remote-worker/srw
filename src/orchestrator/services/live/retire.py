"""A job's talks before the job is deleted; knowledge-base/knowledge/features/browser_live_talk.md §4.14.

Who deletes a job expects that what was said in its talks is gone. The rows go
with the job's own row, in one transaction (``PostgresDB.delete_job``). Before
that a talk that still runs is ended and the cost of every talk is written: the
cost row has no words and stays.

SRW hangs up at the engine itself, with the line's own key. The path is the same
at the voice gateway and at OpenAI, and it works while the line's pod restarts.
The pod hears the end from the engine and reports it with the exact seconds; when
it does not in time, SRW counts them up to its own hang-up.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from fastapi import HTTPException

from orchestrator.services.live.exchange import LivePinnedEndpoint, live_engine
from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient
from orchestrator.services.live.ledger import record_session_usage
from orchestrator.services.live.store import LiveSessionStore
from shared.runtime.live.contract import SessionStatus

logger = logging.getLogger(__name__)

#: How long a delete asks for the end of a talk whose voice does not answer the
#: hang-up. It begins with the first try: a talk that still starts is waited for,
#: and that ends by itself (``RINGING_SECONDS``).
END_WAIT_SECONDS = 20.0
#: How long the pod has to report the end after the engine hung up.
REPORT_WAIT_SECONDS = 5.0
POLL_SECONDS = 0.25
#: A session nobody accepted in this time stopped ringing at its engine
#: (15 s at the provider), whatever its row says. A page's own talk with GPT-Live is
#: decided in 24 s: the engine's 10 (``direct``) and the pod's 14 (``pods``).
RINGING_SECONDS = 30
#: The longest a talk runs when its handoff does not say.
DEFAULT_MAX_DURATION_SECONDS = 900

CLOSE_REASON = "job_deleted"
RUNNING = (SessionStatus.RINGING, SessionStatus.ACTIVE)


@dataclass(frozen=True)
class LiveRetireDependencies:
    db: Any
    gateway: VoiceGatewayClient
    ledger: Any = None

    @property
    def sessions(self) -> LiveSessionStore:
        return LiveSessionStore(self.db)


def _over_by_the_clock(session: dict[str, Any], now: datetime) -> bool:
    """Its time has passed: nobody is talking any more, whoever forgot to say so."""
    if session["status"] == SessionStatus.RINGING:
        return now - session["created_at"] > timedelta(seconds=RINGING_SECONDS)
    limits = (session.get("handoff") or {}).get("limits") or {}
    longest = int(limits.get("max_duration_s") or DEFAULT_MAX_DURATION_SECONDS)
    since = session.get("accepted_at") or session["created_at"]
    return now - since > timedelta(seconds=longest + RINGING_SECONDS)


async def _hang_up(session: dict[str, Any], dependencies: LiveRetireDependencies):
    """Whether the engine ended the talk just now (``True``) or knows of none
    that runs (``False``). Raises :class:`GatewayRefused` when it did not say."""
    model = str(session.get("model") or "")
    try:
        engine = await live_engine(dependencies.db, model) if model else None
    except LivePinnedEndpoint as refusal:
        raise GatewayRefused(409, "no_live_voice_model", str(refusal)) from None
    if engine is None:
        raise GatewayRefused(409, "no_live_voice_model", "The voice's model is gone")
    return await dependencies.gateway.hang_up(engine, session["provider_session_id"])


async def _close(
    session: dict[str, Any],
    dependencies: LiveRetireDependencies,
    *,
    hung_up_at: datetime | None,
) -> None:
    """The end nobody reported. Only a talk SRW ended itself has seconds: for
    any other the real end is unknown, and a guess would be billed."""
    seconds = None
    if hung_up_at is not None and session.get("accepted_at"):
        seconds = max(0.0, (hung_up_at - session["accepted_at"]).total_seconds())
    else:
        logger.warning(
            "Live session %s ended without a report of its seconds", session["id"]
        )
    ringing = session["status"] == SessionStatus.RINGING
    await dependencies.sessions.transition(
        session["id"],
        SessionStatus.FAILED if ringing else SessionStatus.ENDED,
        ended_at=hung_up_at,
        close_reason=CLOSE_REASON,
        usage_seconds=seconds,
    )


async def _end(session: dict[str, Any], dependencies: LiveRetireDependencies) -> None:
    clock = asyncio.get_running_loop().time
    give_up_at: float | None = None
    report_by: float | None = None
    hung_up_at: datetime | None = None
    current: dict[str, Any] | None = session
    while current is not None and current["status"] in RUNNING:
        now = datetime.now(timezone.utc)
        if report_by is None and current["status"] == SessionStatus.ACTIVE:
            if give_up_at is None:
                give_up_at = clock() + END_WAIT_SECONDS
            try:
                if await _hang_up(current, dependencies):
                    hung_up_at = datetime.now(timezone.utc)
                report_by = clock() + REPORT_WAIT_SECONDS
            except GatewayRefused as exc:
                logger.warning(
                    "Live session %s was not hung up: %s", current["id"], exc
                )
        if report_by is None and _over_by_the_clock(current, now):
            return await _close(current, dependencies, hung_up_at=None)
        if report_by is not None and clock() >= report_by:
            return await _close(current, dependencies, hung_up_at=hung_up_at)
        if report_by is None and give_up_at is not None and clock() >= give_up_at:
            raise HTTPException(
                503,
                detail={
                    "code": "live_talk_running",
                    "message": (
                        "This job's talk is still running and its voice did not "
                        "answer the hang-up. End the talk, or delete the job again "
                        "in a few minutes."
                    ),
                },
            )
        await asyncio.sleep(POLL_SECONDS)
        current = await dependencies.sessions.get(session["id"])


async def end_job_talks(job_id: str, dependencies: LiveRetireDependencies) -> None:
    """End the job's running talks and write what each of its talks cost. The
    job's row and its talks are still there afterwards. 503 when a talk goes on
    and cannot be ended."""
    sessions = dependencies.sessions
    for session in await sessions.of_job(job_id):
        await _end(session, dependencies)
    for session in await sessions.of_job(job_id):
        if session["status"] in (SessionStatus.ENDED, SessionStatus.FAILED):
            # The report of the end may have reached another copy of SRW that
            # has not written the cost yet. A row that is there stays as it is.
            await record_session_usage(dependencies.ledger, dependencies.db, session)


__all__ = ["LiveRetireDependencies", "end_job_talks"]
