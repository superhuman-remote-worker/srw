"""A talk with a voice before it is saved; browser_live_talk.md §4.11 step 3, row "Talk".

The draft is checked and told what a test in writing is told (``tryout.prepare``),
and the page gets a way to talk like the one of a real talk: the voice gateway's
socket, or GPT-Live's answer to its offer (``direct.py``, with both lists of what a
page may do). There is no job, no live session and no journal.

**SRW listens to the talk's events until its end**, over the same side channel a
line's pod uses (``GET {api_base}/live/sessions/{id}/attach``). It writes what the
engine counted to the person who tests, and it ends the talk after its longest time:
the page is asked for neither. For GPT-Live it also plays the job there
(``PreparedJob``); the gateway does that itself for its own voices.

If this process ends in the middle, the page's own clock ends the talk. The gateway
has one too, and GPT-Live ends a talk 30 s after its page has gone.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Mapping
from typing import Any
from uuid import uuid4

import aiohttp
from fastapi import HTTPException

from orchestrator.services.live import direct
from orchestrator.services.live.gateway import TRANSPORT, GatewayRefused
from orchestrator.services.live.instructions import is_gpt_live
from orchestrator.services.live.ledger import record_test_usage
from orchestrator.services.live.pods import LivePodError
from orchestrator.services.live.tryout import (
    TALK,
    Prepared,
    VoiceTestDependencies,
    prepare,
)
from shared.live_voice.answers import PreparedJob, append
from shared.live_voice.tryout import ANSWER_DELAY_SECS, MAX_TEST_SECONDS

logger = logging.getLogger(__name__)

#: How long the job of a test takes for an answer, and the longest talk.
SCRIPT: dict[str, float] = {
    "delay_s": ANSWER_DELAY_SECS,
    "max_duration_s": MAX_TEST_SECONDS,
}
#: How long the talk's events may take to open. A voice of the gateway is accepted
#: a moment after its talk is made.
ATTACH_SECONDS = 5.0
ATTACH_POLL_SECONDS = 0.1
#: How long after a hang-up the engine may take to say what the talk was.
CLOSED_WAIT_SECONDS = 5.0
#: The gateway ends its own test after the longest time; SRW only if it does not.
GATEWAY_GRACE_SECONDS = 10.0


def _refusal(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status, detail={"code": code, "message": message})


class _Talk:
    """One talk that runs, followed from before its page connects."""

    def __init__(
        self,
        voice: Prepared,
        session_id: str,
        script: Mapping[str, Any],
        dependencies: VoiceTestDependencies,
        *,
        plays_the_job: bool,
        user_id: str,
    ):
        # Without its messages, which may hold keys.
        self._engine, self._model, self._models = (
            voice.engine,
            voice.model,
            voice.models,
        )
        self._session_id, self._script = session_id, script
        self._language = voice.language
        self._dependencies, self._user_id = dependencies, user_id
        self._plays = plays_the_job
        self._longest = script["max_duration_s"] + (
            0 if plays_the_job else GATEWAY_GRACE_SECONDS
        )
        #: Set when its events come in; it raises when they do not.
        self.followed: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    async def run(self) -> None:
        """To its end, however that comes, and then what it used."""
        began, seconds = time.monotonic(), None
        try:
            async with aiohttp.ClientSession() as http:
                events = await self._attach(http)
                self.followed.set_result(None)
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(self._longest):
                        seconds = await self._listen(events)
                if seconds is None:
                    await self.hang_up()
                    with contextlib.suppress(TimeoutError):
                        async with asyncio.timeout(CLOSED_WAIT_SECONDS):
                            seconds = await self._listen(events)
        except BaseException as exc:  # SRW stops, or it could not be followed
            waited_for, failed = not self.followed.done(), isinstance(exc, Exception)
            try:
                await self.hang_up()
            finally:  # whoever waits for the start hears of it in any case
                if waited_for and failed:
                    self.followed.set_exception(exc)
                elif waited_for:
                    self.followed.cancel()
            if waited_for and failed:
                return
            raise
        finally:
            if self.followed.done() and not self.followed.cancelled():
                if self.followed.exception() is None:
                    spent = time.monotonic() - began
                    await self._used(spent if seconds is None else seconds)

    async def _attach(self, http: aiohttp.ClientSession) -> Any:
        """The talk's events. An engine takes a moment to know a new talk."""
        base = str(self._engine["api_base"]).replace("http", "ws", 1)
        give_up_at = time.monotonic() + ATTACH_SECONDS
        while True:
            try:
                return await http.ws_connect(
                    f"{base}/live/sessions/{self._session_id}/attach",
                    headers={"Authorization": f"Bearer {self._engine['api_key']}"},
                    timeout=aiohttp.ClientWSTimeout(ws_close=CLOSED_WAIT_SECONDS),
                    max_msg_size=1024 * 1024,
                    heartbeat=20,
                )
            except (aiohttp.ClientError, TimeoutError) as exc:
                if time.monotonic() >= give_up_at:
                    # Its text may quote the request.
                    logger.warning(
                        "A talk to try a voice cannot be followed (%s)",
                        getattr(exc, "status", None) or type(exc).__name__,
                    )
                    raise GatewayRefused(
                        502,
                        "talk_not_followed",
                        "The voice did not let SRW follow the talk, so it was ended",
                    ) from None
            await asyncio.sleep(ATTACH_POLL_SECONDS)

    async def _listen(self, events: Any) -> float | None:
        """Until the talk is over: the seconds its engine counted. ``None`` when
        the events break off before that."""

        async def answer(delegation_id: str, text: str) -> None:
            with contextlib.suppress(ConnectionError):
                await events.send_json(
                    append("commentary", text, delegation_id=delegation_id)
                )

        job = PreparedJob(self._script, self._language, answer)
        try:
            async for message in events:
                if message.type is not aiohttp.WSMsgType.TEXT:
                    continue
                event = json.loads(message.data)
                if event["type"] == "session.closed":
                    return float((event.get("usage") or {}).get("seconds") or 0)
                if self._plays:
                    job.hear(event)
            return None
        finally:
            job.stop()

    async def hang_up(self) -> None:
        try:
            await self._dependencies.gateway.hang_up(self._engine, self._session_id)
        except GatewayRefused as exc:
            logger.warning("A talk to try a voice was not hung up: %s", exc)

    async def _used(self, seconds: float) -> None:
        await record_test_usage(
            self._dependencies.ledger,
            self._dependencies.db,
            test_id=str(uuid4()),
            model=self._model,
            mode=TALK,
            models=self._models,
            user_id=self._user_id,
            seconds=seconds,
        )


async def _made(
    voice: Prepared,
    script: Mapping[str, Any],
    offer: str,
    dependencies: VoiceTestDependencies,
) -> tuple[str, dict[str, Any]]:
    """The talk's id at its engine, and how the page gets to it."""
    if is_gpt_live(voice.model):
        talk = direct.DirectTalk(offer=offer, engine=voice.engine)
        made = await talk.create(voice.handoff)
        return made.session_id, {"type": direct.TRANSPORT, "sdp": made.answer}
    opened = await dependencies.gateway.open_session(
        voice.engine, model=None, test={**voice.voice, "script": dict(script)}
    )
    return opened.session_id, {
        "type": TRANSPORT,
        "url": opened.url,
        "version": opened.version,
        "ticket": opened.ticket,
    }


async def start_talk(
    dependencies: VoiceTestDependencies, live: Any, *, offer: str | None, user_id: str
) -> dict[str, Any]:
    """Start a talk with the voice in the form, or refuse it: ``transport`` as for
    a real talk, and the times of its job (``delay_s``) and its end."""
    voice = await prepare(
        dependencies.db, dependencies.gateway, live, user_id=user_id, mode=TALK
    )
    gpt_live = is_gpt_live(voice.model)
    if gpt_live and not direct.locks_pages_out(voice.engine):
        raise _refusal(
            501,
            "webrtc_unavailable",
            "This voice cannot be talked to from a page: its provider would let the "
            "page read and change the voice's instructions. Use a model at OpenAI's "
            "own address.",
        )
    if gpt_live and not direct.is_offer(offer):
        raise _refusal(
            409,
            "offer_required",
            "This voice is GPT-Live: a page talks to it directly and sends its WebRTC "
            "offer, with sound in it, with the start (field offer).",
        )
    script = {**voice.voice["script"], **SCRIPT}
    try:
        session_id, transport = await _made(voice, script, offer or "", dependencies)
        talk = _Talk(
            voice,
            session_id,
            script,
            dependencies,
            plays_the_job=gpt_live,
            user_id=user_id,
        )
        if dependencies.tasks.start(f"voice-talk-{uuid4()}", talk.run()) is None:
            await talk.hang_up()
            raise _refusal(503, "stopping", "SRW is restarting. Try again in a moment.")
        await asyncio.shield(talk.followed)  # the talk is followed without us too
    except GatewayRefused as refusal:
        raise _refusal(refusal.status, refusal.code, str(refusal)) from None
    except LivePodError as refusal:
        code = f" ({refusal.code})" if refusal.code else ""
        raise _refusal(
            502, "talk_refused", f"The talk could not start: {refusal}{code}"
        ) from None
    return {"transport": transport, **SCRIPT}


__all__ = ["SCRIPT", "start_talk"]
