"""Trying a voice out; browser_live_talk.md §4.11 step 3, docs/voice-gateway.md.

- ``written``: sentences a caller might say go to the talking model in
  writing, each several times, and are judged by rules (``judge.py``); or the
  quick check, one look at each server of the voice (``cascade/quick.py``). The
  results leave as lines while the test runs; nothing of it is kept.
- ``talk``: a talk with the voice whose far side is the gateway itself
  (``standin.py``).

One test runs at a time, at most five minutes. It never keeps a caller out: a
call or a talk that needs one of its model servers ends it at once (``take``).
Logs carry the voice, counts and the outcome; never what was said.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Callable, Iterable
from contextlib import aclosing, suppress
from dataclasses import asdict, dataclass, field, replace
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

from aiohttp import web

from shared.live_voice.answers import prepared
from shared.live_voice.schema import Refused
from shared.live_voice.tryout import (
    NOT_TESTED,
    QUICK,
    STEPS,
    check_test_request,
    check_test_talk,
)
from voice_gateway.engines import cascade
from voice_gateway.engines.cascade.failures import StageFailure
from voice_gateway.judge import HANDED_OVER, judge, relay_wording, wording
from voice_gateway.places import GATEWAY
from voice_gateway.session import ProtocolError, Session
from voice_gateway.standin import StandIn

if TYPE_CHECKING:
    from voice_gateway.server import Gateway

logger = logging.getLogger(__name__)

#: How often a running test looks whether its reader is still there.
WATCH_SECS = 0.1
#: Failures in a row after which a test ends, as a talk does.
MAX_FAILURES = 2
FAILED = "failed"

DONE, CALL, TIME, VOICE_FAILED, STOPPED, GONE = (
    "done",
    "call",
    "time",
    "voice_failed",
    "stopped",
    "gone",
)
MESSAGES = {
    CALL: "A call needed the voice's model server, so the test ended.",
    TIME: "The test reached its longest length.",
    VOICE_FAILED: "The voice stopped working (see the gateway's log)",
    STOPPED: "The gateway is stopping.",
}


@dataclass(eq=False)
class Running:
    """The one test of the moment."""

    #: Its model servers, and for a talk the gateway itself.
    servers: frozenset[str]
    #: Stops it without waiting.
    stop: Callable[[], object]
    #: A talk's; one in writing has no place that could keep a call out.
    session: Session | None = None
    #: Why it ended before its time.
    reason: str | None = None


class Tryouts:
    def __init__(self, gateway: Gateway):
        self.gateway = gateway
        self.running: Running | None = None

    # -- calls go first ------------------------------------------------------------

    def take(self, session: Session, *voice: Any, **more: Any) -> None:
        """``Places.take`` for calls and talks, with the running test out of
        their way."""
        take, test = self.gateway.places.take, self.running
        if test is None or test.session is session:
            take(session, *voice, **more)
            return
        try:
            take(session, *voice, **more)
        except ProtocolError:
            if test.session is None:
                raise
            held, test.session.places = test.session.places, {}
            try:
                take(session, *voice, **more)
            except ProtocolError:  # it is not the test that is in the way
                test.session.places = held
                raise
            self.end(CALL)
            return
        if session.places.keys() & test.servers - {GATEWAY}:
            self.end(CALL)

    def end(self, reason: str) -> None:
        """Stop the running test, if there is one. Its places are free now."""
        test, self.running = self.running, None
        if test is not None:
            test.reason = reason
            if test.session is not None:
                test.session.places = {}
            test.stop()

    def _over(self, test: Running) -> None:
        if self.running is test:
            self.running = None

    def _one_at_a_time(self) -> None:
        if self.running is not None:
            raise ProtocolError(
                409, "test_running", "Another test runs on this voice gateway."
            )

    # -- what is tested ------------------------------------------------------------

    def _checked(self, check: Callable[[Any], dict], body: Any) -> dict:
        try:
            return check(body)
        except Refused as exc:
            own = exc.at.partition(".")[0] == "pipeline"
            code = "invalid_pipeline" if own else "invalid_test"
            raise ProtocolError(400, code, str(exc), exc.at or None) from None

    def _voice(self, test: dict) -> Any:
        """The factory of the voice that is tried, a profile's or its own."""
        if "pipeline" in test:
            self.gateway.require_own_voices()
            voice = cascade.pushed_voice(
                test["pipeline"], self.gateway.config.pipeline_defaults
            )
        else:
            voice = self.gateway.engines.get(test["session"]["model"])
            if voice is None:
                raise ProtocolError(400, "model_not_found", "unknown model profile")
        fits = getattr(voice, "fits", None)
        if fits is not None and not fits(test["session"].get("instructions", "")):
            raise ProtocolError(
                400,
                "instructions_too_long",
                "The instructions leave no room for a talk in the talking model's "
                "window.",
            )
        return voice

    # -- in writing ----------------------------------------------------------------

    async def written(self, request: web.Request, body: Any) -> web.StreamResponse:
        """One test without a talk: the situations, or the quick check. It
        lasts as long as its answer is read."""
        test = self._checked(check_test_request, body)
        voice, name = self._voice(test), test["session"]["model"]
        instructions = test["session"].get("instructions", "")
        response = web.StreamResponse(
            headers={
                "Content-Type": "application/x-ndjson",
                "Cache-Control": "no-store",
            }
        )
        if test["mode"] == QUICK:
            if getattr(voice, "quick", None) is None:
                raise ProtocolError(
                    400,
                    "no_quick_check",
                    "This voice has no servers of its own that can be asked one by one.",
                )
            servers = self._room_for(name, voice.servers)
            spoken = _spoken(test["session"])
            work = _Quick(voice.quick(instructions, spoken), response)
            facts = {"steps": list(STEPS)}
        else:
            if getattr(voice, "written", None) is None:
                raise ProtocolError(
                    400,
                    "no_text_test",
                    "This voice has no talking model that can be asked in writing.",
                )
            servers = self._room_for(name, [voice.talking])
            talk = voice.written(instructions, test["script"].get("greeting", ""))
            work = _Situations(test, talk, response)
            facts = {"runs": test["runs"], "situations": len(test["situations"])}
        started = time.monotonic()
        runs = asyncio.create_task(work.run())
        running = Running(servers, runs.cancel)
        self.running = running
        logger.info("test of %s: %s %s", name, test["mode"], facts)
        try:
            await response.prepare(request)
            seconds = test["script"]["max_duration_s"]
            await _tell(
                response,
                type="started",
                model=name,
                mode=test["mode"],
                **facts,
                max_duration_s=seconds,
                not_tested=list(NOT_TESTED[test["mode"]]),
            )
            reason, message, failure = await self._watch(
                request, running, runs, started + seconds
            )
            logger.info("test of %s ended: %s", name, reason)
            if reason != GONE:
                await _tell(
                    response,
                    type="finished",
                    reason=reason,
                    message=message,
                    **failure,
                    seconds=round(time.monotonic() - started, 1),
                    **_use(work.talk.use),
                )
        except ConnectionError:
            logger.info("test of %s ended: %s", name, GONE)
        finally:
            self._over(running)
            runs.cancel()
            await asyncio.gather(runs, return_exceptions=True)
        return response

    def _room_for(self, name: str, servers: Iterable) -> frozenset[str]:
        """The servers of a test, if it may begin. As for a talk, so that it does
        not begin beside calls that have every place; it is counted nowhere
        and keeps nobody out."""
        self._one_at_a_time()
        asks = SimpleNamespace(id="of a test", places={})
        self.gateway.places.take(asks, name, servers=servers)
        return frozenset(asks.places)

    async def _watch(
        self, request: web.Request, test: Running, runs: asyncio.Task, until: float
    ) -> tuple[str, str, dict]:
        """Until the test is over: why, what to say of it, and of a failed request
        whose it was and how it failed."""
        while not runs.done():
            await asyncio.wait({runs}, timeout=WATCH_SECS)
            if runs.done() or test.reason is not None:
                break
            if time.monotonic() >= until:
                test.reason = TIME
            elif request.transport is None or request.transport.is_closing():
                test.reason = GONE
            if test.reason is not None:
                runs.cancel()
        await asyncio.wait({runs})
        reason = test.reason
        if reason is None and not runs.cancelled() and (exc := runs.exception()):
            if isinstance(exc, StageFailure):
                return VOICE_FAILED, str(exc), {"kind": exc.code, "stage": exc.stage}
            if isinstance(exc, ConnectionError):
                return GONE, "", {}
            # Its kind only: the text may repeat what it was about.
            logger.error("a test failed with %s", type(exc).__name__)
            reason = VOICE_FAILED
        reason = reason or DONE
        return reason, MESSAGES.get(reason, ""), {}

    # -- a talk --------------------------------------------------------------------

    def talk(self, body: Any, session_id: str | None) -> Session:
        """A talk over the audio socket with the gateway as its far side."""
        test = self._checked(check_test_talk, body)
        voice, name = self._voice(test), test["session"]["model"]
        self._one_at_a_time()
        own = "pipeline" in test
        session = self.gateway.incoming_call(
            None,
            [],
            self.gateway.socket,
            session_id=session_id,
            model=None if own else name,
            servers=voice.servers if own else None,
        )
        session.timed = True
        running = Running(
            frozenset(session.places),
            lambda: self.gateway.spawn(_hang_up(session, running.reason)),
            session,
        )
        self.running = running
        language = getattr(getattr(voice, "settings", None), "language", "de")

        async def run() -> None:
            try:
                if own:
                    await session.push(name, voice)
                await StandIn(session, test["script"], language).run(test["session"])
            finally:
                self._over(running)

        self.gateway.spawn(run())
        logger.info("call %s is a test of %s", session.id, name)
        return session


async def _hang_up(session: Session, reason: str) -> None:
    session.problem("test_ended", MESSAGES[reason], fatal=True)
    with suppress(ProtocolError):  # over meanwhile
        if session.state == "ringing":
            await session.control("reject", {"status_code": 480})
        else:
            await session.control("hangup", {})


async def _tell(response: web.StreamResponse, **line: Any) -> None:
    await response.write(json.dumps(line, ensure_ascii=False).encode() + b"\n")


def _use(use: Any, before: Any = None) -> dict:
    """What the talking model was asked, for the bill of who tests."""
    use = asdict(use)
    if before is not None:
        use = {name: count - getattr(before, name) for name, count in use.items()}
    requests = use.pop("requests")
    return {"requests": requests, "usage": use if any(use.values()) else None}


def _spoken(session: dict) -> str:
    """The voice the accept names."""
    return ((session.get("audio") or {}).get("output") or {}).get("voice") or ""


@dataclass
class _Quick:
    """The quick check: every step is a line, whether it failed or not."""

    talk: Any
    response: web.StreamResponse

    async def run(self) -> None:
        async with aclosing(self.talk.steps()) as steps:
            async for step in steps:
                await _tell(self.response, type="step", **step)


@dataclass
class _Situations:
    """The runs of one test. Every situation once, then all of them again, so
    that a test which is cut short has something to say about each."""

    test: dict
    talk: Any
    response: web.StreamResponse
    _failures: int = field(default=0, init=False)

    async def run(self) -> None:
        async with aclosing(self.talk):
            await self.talk.open()
            for run in range(1, self.test["runs"] + 1):
                for index, situation in enumerate(self.test["situations"]):
                    await self._one(index, situation, run)

    async def _one(self, index: int, situation: dict, run: int) -> None:
        started, before = time.monotonic(), replace(self.talk.use)
        failure = None
        try:
            result = await self._asked(situation)
        except StageFailure as exc:
            failure = exc
            result = {
                "got": FAILED,
                "right": None,
                "kind": exc.code,
                "error": str(exc),
            }
        await _tell(
            self.response,
            type="run",
            situation=index,
            run=run,
            **result,
            seconds=round(time.monotonic() - started, 2),
            **_use(self.talk.use, before),
        )
        self._failures = 0 if failure is None else self._failures + 1
        if failure and (failure.permanent or self._failures >= MAX_FAILURES):
            raise failure

    async def _asked(self, situation: dict) -> dict:
        turns = [{"role": "user", "content": situation["say"]}]
        voice = self.talk.settings
        own = (*voice.checking_phrases, *voice.person_phrases, voice.filler)
        reply = await self.talk.ask(turns)
        handed_over = reply.got == HANDED_OVER
        remarks, relayed = wording(reply.said, handed_over, own), ""
        if handed_over:
            answer = situation.get("answer") or prepared(
                self.test["script"],
                f"{situation['say']} {reply.request}",
                voice.language,
            )
            relayed = await self.talk.relay(turns, reply, answer)
            remarks += relay_wording(relayed, own)
            # The engine says an answer itself that the model leaves unsaid.
            relayed = relayed or answer
        verdict = judge(
            situation["handover"],
            reply,
            relayed,
            must_say=situation.get("must_say", ()),
            must_not_say=situation.get("must_not_say", ()),
        )
        return {
            "got": reply.got,
            "right": verdict.right,
            "why": list(verdict.why),
            "said": reply.said,
            "request": reply.request,
            "repaired": reply.repaired,
            "relayed": relayed or None,
            "asked_back": reply.asked_back,
            "remarks": list(dict.fromkeys(remarks)),
        }
