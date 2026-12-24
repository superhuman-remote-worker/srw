"""One call's cascade on Pipecat; knowledge-base/knowledge/features/local_voice_gateway.md §4.1, §4.3.

Pipeline: port → STT → caller transcripts → user turn (Silero VAD, barge-in
start, Smart Turn v3 stop) → voice LLM (delegate tool) → TTS → port →
assistant context. How the protocol's appends map onto it:

- ``instructions`` with quoted exact words (the greeting) are spoken as they
  are, sentence by sentence; while a request is open they are the back
  office's line about it and take the next hold sentence's place. Other
  instructions become a note the LLM acts on now.
- ``commentary`` with an open delegation's id is that ``delegate`` call's
  result, which the LLM phrases for the caller; any other ``commentary`` is
  a note to say now in its own words.
- ``thinking`` is a silent note.

Whatever the voice says on its own (the exact words, the notes it acts on
now) waits until the line is free: the caller neither speaking nor in a
turn, the voice silent and the LLM idle. It never cuts into the caller or a
sentence. A note that comes in while the caller speaks goes into the context
at once, so the reply to the caller takes it in; the LLM runs for it once
the line is free only if no request has.

A ``delegate`` call emits ``session.delegation.created`` (after the caller's
transcript, which STT emitted first) and plays the filler unless the LLM
already said it was checking, or an earlier request is still open (the
caller has heard a holding sentence for it). Pipecat runs the call as an
async tool, so the conversation goes on until the answer arrives. The filler
enters the LLM's context with the call, where the LLM's own holding sentence
would stand, before the LLM's next request; appended after the call's result
it made the LLM open the answer with a second holding sentence.

Several requests may be open at once: a caller who paused was cut off and
the voice hands on the rest as another request (the prompt's rules). An
answer to an earlier request while a later one is open goes to the LLM with
a note that it may be incomplete; an answer to a later one settles the
earlier ones still open (the back office answers the latest piece with
everything it knows). While a request is open, a caller turn of only
backchannel words ("Okay.", "Ja, gut.") gets no reply: the LLM tended to
invent the open answer for it. When the line has been quiet for
``hold_after_secs`` the voice says the back office's line, if one came, or
one of ``hold_phrases`` (never the same twice in a row), at most
``hold_max`` times, then ``hold_longer`` once. Once the call has had
``hold_max`` holding sentences, the filler and the back office's lines
included, each later one needs ``hold_later_secs`` of quiet: a caller who
has heard them knows the voice is still there.

An answer must be said. When the first reply after it says nothing and
calls no tool (Gemma 4 sometimes reasons after an answer and stops there,
§9.14), the LLM is asked once more with the answer as a note; when that
says nothing either, the voice speaks the answer as it came. An answer to
an earlier request while a later one is open may rightly be left unsaid for
now, so it gets no such net.

A stage that fails is heard (``_failed``; browser_live_talk.md §4.11). The
caller of a turn without a reply gets one prepared sentence, words of the
voice's own are said again, a note or an answer goes to the LLM again. The
same stage failing twice in a row, or in a way no second try can help, ends
the call: one prepared sentence if the voice can still speak, then
``Session.fail``. The voice prepares both sentences once the greeting was
played; when the voice is the broken part and they are missing, nothing is
said. An empty transcription and an interruption are no failures.
"""

from __future__ import annotations

import asyncio
import logging
import os
import random
import sys
import time
import traceback
from collections import deque
from dataclasses import dataclass

import aiohttp
from loguru import logger as pipecat_logger
from pipecat.adapters.schemas.function_schema import FunctionSchema
from pipecat.adapters.schemas.tools_schema import ToolsSchema
from pipecat.audio.turn.smart_turn.base_smart_turn import SmartTurnParams
from pipecat.audio.turn.smart_turn.local_smart_turn_v3 import (
    LocalSmartTurnAnalyzerV3,
)
from pipecat.frames.frames import (
    Frame,
    FunctionCallResultProperties,
    InterruptionWorkerFrame,
    LLMMessagesAppendFrame,
    LLMRunFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMAssistantAggregatorParams,
    LLMUserAggregator,
    LLMUserAggregatorParams,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.llm_service import FunctionCallParams
from pipecat.turns.empty_user_turn import DEFAULT_EMPTY_USER_TURN_INTERRUPTED_PROMPT
from pipecat.turns.user_stop import (
    SpeechTimeoutUserTurnStopStrategy,
    TurnAnalyzerUserTurnStopStrategy,
)
from pipecat.turns.user_turn_strategies import UserTurnStrategies
from pipecat.workers.runner import WorkerRunner

from voice_gateway.engines.cascade.clauses import sentences
from voice_gateway.engines.cascade.failures import (
    EMPTY,
    SAME_HANDOVER,
    StageFailure,
)
from voice_gateway.engines.cascade.prompt import (
    ADDITION_OPEN,
    COVERED,
    DELEGATE_TOOL,
    HOLDING_PHRASES,
    delegate_schema,
    exact_words,
    note,
    system_prompt,
)
from voice_gateway.engines.cascade.services import (
    SpeechTTS,
    TranscriptionSTT,
    Utterance,
    VoiceLLM,
    speak,
)
from voice_gateway.engines.cascade.settings import CascadeSettings
from voice_gateway.engines.cascade.timings import Timings
from voice_gateway.engines.cascade.transport import (
    CallInput,
    CallOutput,
    transport_params,
)
from voice_gateway.engines.cascade.turns import (
    BargeInStart,
    CallerTranscripts,
    CallVAD,
    HeardAssistant,
    LostTurn,
    is_backchannel,
)
from voice_gateway.interfaces import SAMPLE_RATE
from voice_gateway.session import ProtocolError, Session

# Session ids and counts only, like the rest of the gateway.
logger = logging.getLogger(__name__)

#: How long the line must have been free before the voice speaks on its own.
SETTLE_SECS = 0.3
#: How often the engine looks at the line.
WATCH_SECS = 0.1
#: A pause in the work this short is still "thinking" on a page's display:
#: between the reply's last word and its sentence reaching the voice.
THINKING_SECS = 0.5
#: Failures of one stage in a row that end the call.
MAX_FAILURES = 2
#: Handovers refused since the caller's last words after which the LLM is not
#: asked again (a confused model called ``delegate`` 35 times in 0.3 s).
MAX_REFUSED = 3
#: The longest the call stays open to say that it ends, and the silence
#: after which nothing more of it will come.
GOODBYE_SECS = 15.0
GOODBYE_GAP_SECS = 1.0
#: How long the phrases wait for the LLM's prefix, which may never come.
PREFIX_SECS = 10.0
#: A holding sentence said this recently covers a new request too.
HELD_RECENTLY_SECS = 10.0
#: What the owner reads when the pipeline ends without a hangup. Its kind only:
#: an exception's own text may hold a key.
STOPPED_WORKING = "The voice stopped working (see the gateway's log)"


@dataclass
class _Delegation:
    """A ``delegate`` call waiting for the back office's answer."""

    answer: object  # the call's result callback
    tool_call_id: str
    #: The filler the engine spoke for it (not yet in the LLM's context).
    filler: str | None = None


_quiet = False


def quiet_pipecat() -> None:
    """Pipecat logs transcripts and prompts at DEBUG; the gateway logs no
    content. ``VOICE_GATEWAY_PIPECAT_LOG=DEBUG`` brings them back locally."""
    global _quiet
    if not _quiet:
        _quiet = True
        pipecat_logger.remove()
        pipecat_logger.add(
            sys.stderr,
            level=os.environ.get("VOICE_GATEWAY_PIPECAT_LOG", "ERROR"),
            diagnose=False,  # it would print what variables hold, keys too
        )


class CascadeEngine:
    """The Engine port for one call. ``vad`` and ``turn_analyzer`` replace
    Silero and Smart Turn (tests feed synthetic audio)."""

    def __init__(self, settings: CascadeSettings, *, vad=None, turn_analyzer=None):
        quiet_pipecat()
        self.settings = settings
        self.timings = Timings()
        self._vad = vad
        self._turn_analyzer = turn_analyzer
        self._session: Session | None = None
        self._http: aiohttp.ClientSession | None = None
        self._worker: PipelineWorker | None = None
        self._runner: WorkerRunner | None = None
        self._task: asyncio.Task | None = None
        self._ready = asyncio.Event()
        self._early: list[Frame] = []
        #: Open delegations, oldest first.
        self._pending: dict[str, _Delegation] = {}
        #: What the voice says on its own, waiting for the line to be free.
        self._held: deque[list[Frame]] = deque()
        self._watch: asyncio.Task | None = None
        #: The line: caller speech (VAD), a caller turn in progress, and when
        #: anything last happened on it.
        self._caller_speaking = False
        self._turn_open = False
        #: Whether the turn has any words yet.
        self._turn_words = False
        self._last_busy = float("-inf")
        #: What a page is shown (``_show_state``).
        self._shown = "listening"
        self._last_thought = float("-inf")
        #: Hold sentences in the current wait and holding sentences in the
        #: call; the last hold sentence said.
        self._holds = 0
        self._call_holds = 0
        #: The back office's line about the open request, for the next hold.
        self._status: str | None = None
        #: A note went into the context while the caller spoke and no LLM
        #: request has taken it in yet.
        self._owed = False
        self._longer_said = False
        self._last_hold: str | None = None
        self._random = random.Random()
        #: When the voice last started a sentence, and the sentence.
        self._last_said: tuple[float, str] | None = None
        #: The answer the caller has not heard yet, and the LLM request after
        #: which a reply counts for it; whether the LLM was asked again.
        self._answer_owed: str | None = None
        self._owed_after = 0
        self._asked_again = False
        self._llm: VoiceLLM | None = None
        self._audioless = False
        self._stopped = False
        #: Failures in a row per stage, and the stage whose failure left the
        #: caller without a reply and is not explained yet.
        self._failures = {"stt": 0, "llm": 0, "tts": 0}
        self._sorry: str | None = None
        #: Handovers refused since the caller's last words.
        self._refused = 0
        #: Whether the LLM's request in flight replies to the caller.
        self._for_caller = False
        #: The call is ending because a stage failed; whether nothing more of
        #: its goodbye will come (the voice failed too, or a tap ended it).
        self._ending: asyncio.Task | None = None
        self._goodbye_over = asyncio.Event()
        self._lost_turn = LostTurn()
        self._prewarm: list[asyncio.Task] = []
        self._tts: SpeechTTS | None = None
        #: The sentences whose sound other calls may reuse: the profile's own
        #: and the greeting (the first exact words, before the caller spoke).
        self._phrases = {
            settings.filler,
            *HOLDING_PHRASES.get(settings.language, ()),
            *(s for p in settings.hold_phrases for s in sentences(p)),
            *sentences(settings.hold_longer),
            *sentences(settings.failed_turn),
            *sentences(settings.failed_talk),
        }
        self._opening = True
        #: Set once the voice first played audio (the greeting).
        self._greeted = asyncio.Event()
        self.output: CallOutput | None = None
        self.context: LLMContext | None = None

    # -- Engine port ------------------------------------------------------

    async def start(self, session: Session, accept_body: dict) -> None:
        self._session = session
        if session.audio is None:
            # A call without media (the scripted source): speak appends as
            # transcript, like the scripted engine.
            self._audioless = True
            logger.warning(
                "call %s has no audio; cascade runs without media", session.id
            )
            return
        config = accept_body.get("session") or {}
        self._task = asyncio.create_task(self._run(config))

    async def append(
        self, session: Session, kind: str, content: str, delegation_id: str | None
    ) -> None:
        if self._audioless:
            if kind != "thinking":
                self._say("assistant", content)
            return
        if self._ending is not None:
            return
        if kind == "commentary" and delegation_id in self._pending:
            await self._answered(delegation_id, content)
            return
        if kind == "instructions" and (words := exact_words(content)):
            if self._pending and self.settings.hold_after_secs:
                # Said at once, it followed the filler: two holding
                # sentences in a row (owner 2026-10-23).
                self._status = words
                return
            # One TTS request per sentence: a TTS that answers once a
            # request is synthesised starts with the first sentence.
            said = sentences(words)
            if self._opening:
                self._opening = False
                self._phrases.update(said)
            await self._say_when_free(speak(Utterance(said, again=True)))
            return
        message = {"role": "developer", "content": note(kind, content)}
        silent = kind == "thinking"
        if not self._held and (silent or self._caller_speaking or self._turn_open):
            # Held until the caller's turn was over, a late answer came
            # after the reply to it, which had guessed the answer: the
            # caller heard it twice (owner 2026-10-23).
            await self._queue(LLMMessagesAppendFrame(messages=[message], run_llm=False))
            self._owed = self._owed or not silent
        else:
            await self._say_when_free(
                [LLMMessagesAppendFrame(messages=[message], run_llm=not silent)]
            )

    async def interrupt(self, session: Session) -> None:
        """A tap while the voice speaks: what speech over the voice does, but
        no caller turn begins, so the voice waits for the caller's words. A
        call that is only saying goodbye ends with it."""
        if self._ending is not None:
            self._goodbye_over.set()
        if self._ready.is_set() and self._worker is not None and not self._stopped:
            await self._worker.queue_frame(
                InterruptionWorkerFrame(), FrameDirection.UPSTREAM
            )

    async def stop(self, session: Session) -> None:
        self._stopped = True
        self._pending.clear()
        self._held.clear()
        for task in self._prewarm:
            task.cancel()
        # ``Session.fail`` ends here too, from the task that ends the call.
        if self._ending not in (None, asyncio.current_task()):
            self._ending.cancel()
        if self._watch is not None:
            self._watch.cancel()
        try:
            if self._runner is not None:
                await self._runner.cancel()
            elif self._task is not None:
                self._task.cancel()  # still building the pipeline
            if self._task is not None:
                await asyncio.wait_for(asyncio.shield(self._task), 5)
        except (TimeoutError, asyncio.CancelledError):
            pass
        except Exception as exc:  # noqa: BLE001 - a failed pipeline must not block the close
            logger.error("call %s cascade ended with %s", session.id, _crash(exc))
        finally:  # nothing of it goes on, and its connections carry the keys
            if self._task is not None and not self._task.done():
                self._task.cancel()
                await asyncio.wait({self._task}, timeout=2)
            if self._http is not None:
                await self._http.close()
            if self._llm is not None:
                await self._llm.close()
        turns = [t.as_dict() for t in self.timings.turns]
        logger.info("call %s cascade turns: %s", session.id, turns)

    # -- pipeline ---------------------------------------------------------

    async def _run(self, config: dict) -> None:
        session = self._session
        try:
            pipeline = await self._build(config)
            if self._stopped:
                return
            self._worker = PipelineWorker(
                pipeline,
                params=PipelineParams(
                    audio_in_sample_rate=SAMPLE_RATE, audio_out_sample_rate=SAMPLE_RATE
                ),
                cancel_on_idle_timeout=False,
                idle_timeout_secs=None,
                enable_rtvi=False,
                enable_turn_tracking=False,
                check_dangling_tasks=False,
            )
            self._runner = WorkerRunner(handle_sigint=False, check_dangling_tasks=False)
            await self._runner.add_workers(self._worker)

            @self._worker.event_handler("on_pipeline_started")
            async def _started(worker, frame):
                for early in self._early:
                    await worker.queue_frame(early)
                self._early.clear()
                self._ready.set()
                self._watch = asyncio.create_task(self._watch_line())
                if self.settings.llm.prewarm:
                    prefix = LLMContext(tools=self.context.tools)
                    self._prewarm.append(asyncio.create_task(self._llm.prewarm(prefix)))
                self._prewarm.append(asyncio.create_task(self._prewarm_voice()))

            await self._runner.run()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("call %s cascade failed with %s", session.id, _crash(exc))
        if self._stopped:
            return
        # Nobody would answer the caller any more. Not awaited here: closing
        # the talk waits for this task.
        if self._ending is None:
            self._ending = asyncio.create_task(session.fail(STOPPED_WORKING))
        else:
            self._goodbye_over.set()

    async def _build(self, config: dict) -> Pipeline:
        settings, audio = self.settings, self._session.audio
        voice_name = ((config.get("audio") or {}).get("output") or {}).get(
            "voice"
        ) or ""
        voice = settings.tts.voices.get(voice_name, settings.tts.voice)
        system = system_prompt(
            config.get("instructions") or "", settings.language, settings.prompt
        )
        # The ONNX sessions take a moment to load; keep it off the event loop.
        vad = self._vad or await asyncio.to_thread(CallVAD, settings.turn)
        if not settings.turn.smart_turn:
            stop = SpeechTimeoutUserTurnStopStrategy(
                user_speech_timeout=settings.turn.speech_timeout_secs
            )
        else:
            analyzer = self._turn_analyzer or await asyncio.to_thread(
                LocalSmartTurnAnalyzerV3,
                params=SmartTurnParams(stop_secs=settings.turn.smart_turn_stop_secs),
            )
            stop = TurnAnalyzerUserTurnStopStrategy(turn_analyzer=analyzer)
        self._http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=60, sock_connect=5, sock_read=20)
        )
        params = transport_params()
        self._tts = tts = SpeechTTS(
            settings.tts,
            voice=voice,
            language=settings.language,
            http=self._http,
            timings=self.timings,
            phrases=self._phrases,
            on_failure=self._failed,
            on_answer=self._worked,
        )
        self.output = output = CallOutput(
            audio,
            params,
            lead_ms=settings.playout_lead_ms,
            on_sentence=lambda text: self._say("assistant", text),
            on_first_audio=self._audio_out,
            sentence_ms=tts.sentence_ms,
        )
        stt = TranscriptionSTT(
            settings.stt,
            language=settings.language,
            http=self._http,
            timings=self.timings,
            on_failure=self._failed,
            on_answer=self._worked,
            on_silence=self._nothing_said,
        )
        caller = CallerTranscripts(
            barge_in=settings.barge_in,
            voice_audible=output.audible,
            emit=lambda text: self._say("caller", text),
            timings=self.timings,
            on_speech=self._caller_speech,
        )
        self.context = context = LLMContext(
            tools=ToolsSchema(standard_tools=[FunctionSchema(**delegate_schema())])
        )
        user = LLMUserAggregator(
            context,
            params=LLMUserAggregatorParams(
                vad_analyzer=vad,
                user_turn_strategies=UserTurnStrategies(
                    start=[
                        BargeInStart(
                            barge_in=settings.barge_in,
                            voice_audible=output.audible,
                            closing=lambda: self._ending is not None,
                        )
                    ],
                    stop=[stop, self._lost_turn],
                ),
            ),
            _realtime_service_mode=False,
        )

        @user.event_handler("on_user_turn_started")
        async def _turn_started(aggregator, strategy):
            self._turn_open = True
            self._touch()

        @user.event_handler("on_user_turn_stopped")
        async def _turn_stopped(aggregator, strategy, message):
            self._turn_open = self._turn_words = False
            self._touch()
            self.timings.turn_released()

        assistant = HeardAssistant(
            context,
            params=LLMAssistantAggregatorParams(),
            _realtime_service_mode=False,
            _paired_user_aggregator=user,
            heard_tail=output.take_heard_tail,
        )
        self._llm = llm = VoiceLLM(
            settings.llm,
            system=system,
            timings=self.timings,
            prepare=self._prepare,
            on_reply=self._replied,
            on_failure=self._failed,
        )
        llm.register_function(
            DELEGATE_TOOL, self._delegate, cancel_on_interruption=False
        )
        return Pipeline(
            [CallInput(audio, params), stt, caller, user, llm, tts, output, assistant]
        )

    async def _prewarm_voice(self) -> None:
        """After the LLM's fixed prefix, and once the greeting has been played
        (a TTS server with one slot would make it wait), the audio of the
        filler and the holding phrases that are not cached yet, and of the
        two sentences for a stage that fails."""
        phrases = []
        if self._prewarm:
            await asyncio.wait({self._prewarm[0]}, timeout=PREFIX_SECS)
            phrases = [self.settings.filler] if self.settings.filler else []
            holding = HOLDING_PHRASES.get(self.settings.language, ())
            phrases += [p for p in holding if p not in phrases]
        failed = sentences(self.settings.failed_turn)
        failed += sentences(self.settings.failed_talk)
        if self._tts.recall(failed) and not self._tts.uncached(phrases):
            return
        try:
            await asyncio.wait_for(self._greeted.wait(), timeout=5)
        except TimeoutError:
            pass
        for _ in range(150):  # the greeting's rest, at most 15 s
            if self.output is None or not self.output.audible():
                break
            await asyncio.sleep(0.1)
        await self._tts.prewarm(phrases)
        await self._tts.prepare(failed)

    def _audio_out(self) -> None:
        self._greeted.set()
        self.timings.audio_out()

    async def _queue(self, frame: Frame) -> None:
        if self._ready.is_set() and self._worker is not None:
            await self._worker.queue_frame(frame)
        else:
            self._early.append(frame)

    async def _delegate(self, params: FunctionCallParams) -> None:
        try:
            delegation_id = self._session.delegate()
        except ProtocolError:
            # No caller words since the last delegation: the back office
            # already has this request.
            self._refused += 1
            again = self._refused < MAX_REFUSED
            await params.result_callback(
                "Not handed over again: the back office already has this request "
                "and its answer will follow.",
                properties=None
                if again
                else FunctionCallResultProperties(run_llm=False),
            )
            if not again:
                await self._failed(StageFailure("llm", SAME_HANDOVER))
            return
        self._worked("llm")
        self._answer_owed = None
        self.timings.delegated()
        self._touch()
        pending = _Delegation(params.result_callback, params.tool_call_id)
        # An addition to an open request: the caller has heard a holding
        # sentence for that one already, or has just heard one (a reply the
        # caller cut before its call went out).
        heard = bool(self._pending) or self._held_recently()
        self._pending[delegation_id] = pending
        if not heard and self._llm and self._llm.spoke:
            self._call_holds += 1  # the LLM's own holding sentence
        elif self.settings.filler and not heard:
            self._call_holds += 1
            pending.filler = self.settings.filler
            filler = Utterance([self.settings.filler], spare=True)
            for frame in speak(filler, append_to_context=False):
                await params.llm.push_frame(frame)
        logger.info("call %s delegated", self._session.id)

    async def _answered(self, delegation_id: str, content: str) -> None:
        """The back office's answer to one open delegation.

        Earlier requests still open are settled first, quietly: the back
        office answers the latest piece with everything it knows. While a
        later request is open, the LLM is told this answer may be
        incomplete."""
        order = list(self._pending)
        at = order.index(delegation_id)
        for older in order[:at]:
            await self._settle(older, COVERED, run_llm=False)
        later = order[at + 1 :]
        self._hold_reset()
        self._touch()
        if not later and self._llm is not None:
            self._answer_owed, self._asked_again = content, False
            self._owed_after = self._llm.started
        await self._settle(
            delegation_id, f"{content}\n{ADDITION_OPEN}" if later else content
        )

    async def _settle(
        self, delegation_id: str, result: str, *, run_llm: bool | None = None
    ) -> None:
        pending = self._pending.pop(delegation_id)
        if pending.filler:
            self._said_before_call(pending.tool_call_id, pending.filler)
            pending.filler = None
        properties = (
            None if run_llm is None else FunctionCallResultProperties(run_llm=run_llm)
        )
        await pending.answer(result, properties=properties)

    def _prepare(self, context: LLMContext) -> bool:
        """Before each LLM request: the fillers go in with their calls, and
        a caller's mere backchannel while a request is open gets no reply."""
        for pending in self._pending.values():
            if pending.filler and self._said_before_call(
                pending.tool_call_id, pending.filler
            ):
                pending.filler = None
        if self._ending is not None:
            return False
        messages = context.messages
        last = messages[-1] if messages else None
        role = last.get("role") if isinstance(last, dict) else None
        if self._sorry == "stt" and (
            role == "user"
            or (
                role == "developer"
                and last.get("content") == DEFAULT_EMPTY_USER_TURN_INTERRUPTED_PROMPT
            )
        ):
            return False  # part of the turn is lost: the caller is asked again
        before = messages[-2] if len(messages) > 1 else None
        run = not (
            self._pending
            and isinstance(last, dict)
            and last.get("role") == "user"
            and isinstance(last.get("content"), str)
            and is_backchannel(last["content"], self.settings.barge_in.backchannels)
            # A note or an answer that came in meanwhile is still owed.
            and not (isinstance(before, dict) and before.get("role") == "developer")
        )
        if run:
            self._owed = False
            self._for_caller = role == "user"
            waiting = {pending.tool_call_id for pending in self._pending.values()}
            if gone := self._llm.shorten(context, waiting):
                logger.info(
                    "call %s outgrew the model's window: %d messages left out",
                    self._session.id,
                    gone,
                )
        return run

    async def _replied(self, spoke: bool, called: bool) -> None:
        """An LLM request ran to its end: the net under an unsaid answer.

        Only a request sent after the answer counts (a reply already
        running when it came is about something else). The retry and the
        answer itself wait for the line like any speech of the voice's own."""
        if self._llm.ran_out and self._for_caller:
            await self._failed(StageFailure("llm", EMPTY))
            return
        if spoke or not called:  # a call counts once it was handed on
            self._worked("llm")
        owed = self._answer_owed
        if owed is None or self._llm is None or self._llm.started <= self._owed_after:
            return
        if spoke:
            self._answer_owed = None
        if spoke or called:  # a call may still be refused (``_delegate``)
            return
        if not self._asked_again:
            self._asked_again = True
            self._owed_after = self._llm.started
            logger.info(
                "call %s: the reply to an answer said nothing; asking again",
                self._session.id,
            )
            message = {"role": "developer", "content": note("commentary", owed)}
            self._held.append(
                [LLMMessagesAppendFrame(messages=[message], run_llm=True)]
            )
            return
        self._answer_owed = None
        logger.info(
            "call %s: the reply to an answer said nothing twice; speaking it",
            self._session.id,
        )
        self._held.append(speak(Utterance(sentences(owed), again=True)))

    def _said_before_call(self, tool_call_id: str, text: str) -> bool:
        """Put ``text`` into the context in front of the tool call, as an
        assistant message, where the LLM's own words would stand (the LLM's
        request makes them one message, ``services.note_messages``)."""
        if self.context is None:
            return False
        messages = list(self.context.messages)
        for index, message in enumerate(messages):
            calls = message.get("tool_calls") if isinstance(message, dict) else None
            if calls and any(call.get("id") == tool_call_id for call in calls):
                messages.insert(index, {"role": "assistant", "content": text})
                self.context.set_messages(messages)
                return True
        return False

    # -- a stage failed ----------------------------------------------------

    async def _failed(
        self, failure: StageFailure, utterance: Utterance | None = None
    ) -> None:
        """A stage failed. The only place that hears of it, and the only one
        that decides what follows (``utterance``: what the TTS was saying)."""
        if self._stopped:
            return
        stage = failure.stage
        if self._ending is not None:
            if stage == "tts":
                self._goodbye_over.set()
            return
        logger.warning(
            "call %s: %s%s",
            self._session.id,
            failure,
            f" ({failure.cause})" if failure.cause else "",
        )
        # Until the caller was told, it is still the same failed turn (two
        # stretches of one sentence that both could not be transcribed).
        if self._sorry != stage:
            self._failures[stage] += 1
        if failure.permanent or self._failures[stage] >= MAX_FAILURES:
            self._sorry = None
            self._held.clear()
            self._ending = asyncio.create_task(self._give_up(failure))
            return
        self._session.problem("stage_failed", str(failure))
        if stage == "stt":
            self._sorry = stage
            await self._lost_turn.end()
        elif failure.kind == SAME_HANDOVER:
            if self._answer_owed is not None:  # handed over instead of said
                answer, self._answer_owed = self._answer_owed, None
                self._held.append(speak(Utterance(sentences(answer), again=True)))
            elif not self._pending:  # else the caller waits for an answer
                self._sorry = stage
        elif stage == "llm" and not self._for_caller:
            self._owed = True  # a note or an answer: the LLM is asked again
        elif utterance is not None and utterance.again:
            unsaid = Utterance(utterance.sentences[utterance.said :], again=True)
            self._held.appendleft(speak(unsaid))
        elif utterance is None or not utterance.spare:
            self._sorry = stage

    def _worked(self, stage: str) -> None:
        """A stage gave a good answer."""
        self._failures[stage] = 0
        # What was not transcribed stays lost until the caller speaks again.
        if self._sorry == stage != "stt":
            self._sorry = None

    def _can_say(self, words: list[str], failed: str) -> bool:
        return bool(words) and (failed != "tts" or self._tts.has(words))

    async def _give_up(self, failure: StageFailure) -> None:
        """End the call: say so if the voice still can, then close. A task of
        its own, because closing waits for the pipeline to stop."""
        words = sentences(self.settings.failed_talk)
        if self._can_say(words, failure.stage):
            self._last_said = None
            for frame in speak(Utterance(words, spare=True)):
                await self._queue(frame)
            try:
                async with asyncio.timeout(GOODBYE_SECS):
                    await self._goodbye_said(words[-1])
            except TimeoutError:
                pass
        await self._session.fail(str(failure))

    async def _goodbye_said(self, last: str) -> None:
        """Until the goodbye's last sentence was heard. An interruption that
        was already under way may have dropped it: then until the voice has
        nothing left to say."""
        busy = time.monotonic()
        while not self._goodbye_over.is_set():
            await asyncio.sleep(0.05)
            if self.output.speaking() or self._llm.generating:
                busy = time.monotonic()
            elif self._last_said is not None and self._last_said[1] == last:
                return
            elif time.monotonic() - busy >= GOODBYE_GAP_SECS:
                return

    # -- the line ----------------------------------------------------------

    def _touch(self) -> None:
        """Something happened on the line: the quiet starts again."""
        self._last_busy = time.monotonic()

    def _caller_speech(self, speaking: bool) -> None:
        self._caller_speaking = speaking
        self._touch()

    async def _nothing_said(self) -> None:
        """What sounded like speech had no words (a cough, a door). Pipecat
        would keep the turn open for the words, five seconds long."""
        if self._turn_open and not self._turn_words and not self._caller_speaking:
            await self._lost_turn.end()

    def _line_busy(self) -> bool:
        return (
            self._caller_speaking
            or self._turn_open
            or bool(self._llm and self._llm.generating)
            or bool(self.output and self.output.speaking())
        )

    def _show_state(self) -> None:
        """Tell a page what the voice is doing (browser_live_talk.md §4.4):
        ``speaking`` while it is audible and between two of its sentences,
        ``thinking`` once the caller has finished and nothing is audible yet
        or while the back office has a question, else ``listening``."""
        output, now = self.output, time.monotonic()
        audible = bool(output and output.audible())
        on_the_way = bool(output and output.speaking())
        if audible or (on_the_way and self._shown == "speaking"):
            self._shown, self._last_thought = "speaking", float("-inf")
        elif self._caller_speaking or self._turn_open:
            self._shown, self._last_thought = "listening", float("-inf")
        elif on_the_way or self._pending or (self._llm and self._llm.generating):
            self._shown, self._last_thought = "thinking", now
        elif now - self._last_thought >= THINKING_SECS:
            self._shown = "listening"
        self._session.status(self._shown)

    def _line_free(self) -> bool:
        if self._line_busy():
            self._touch()
            return False
        return time.monotonic() - self._last_busy >= SETTLE_SECS

    async def _say_when_free(self, frames: list[Frame]) -> None:
        if not self._held and self._line_free():
            await self._release(frames)
        else:
            self._held.append(frames)

    async def _release(self, frames: list[Frame]) -> None:
        self._touch()
        for frame in frames:
            await self._queue(frame)

    async def _watch_line(self) -> None:
        """Release held speech when the line is free; bridge a long wait."""
        try:
            while not self._stopped:
                await asyncio.sleep(WATCH_SECS)
                self._show_state()
                await self._look_at_the_line()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the call goes on without it
            logger.warning(
                "call %s: the line watch stopped (%s)",
                self._session.id,
                type(exc).__name__,
            )

    async def _look_at_the_line(self) -> None:
        if self._ending is not None or not self._line_free():
            return
        if self._sorry is not None:
            stage, self._sorry = self._sorry, None
            words = sentences(self.settings.failed_turn)
            if self._can_say(words, stage):
                await self._release(speak(Utterance(words, spare=True)))
                return
        if self._held:
            await self._release(self._held.popleft())
            return
        if self._owed:
            self._owed = False
            await self._release([LLMRunFrame()])
            return
        settings = self.settings
        after = settings.hold_after_secs
        if self._call_holds >= settings.hold_max:
            after = after and max(after, settings.hold_later_secs)
        if not self._pending:
            self._hold_reset()
        elif after and time.monotonic() - self._last_busy >= after:
            phrase, self._status = self._status, None
            if phrase:
                self._holds += 1
            else:
                phrase = self._hold_phrase()
            if phrase:
                self._call_holds += 1
                await self._release(
                    speak(
                        Utterance(sentences(phrase), spare=True),
                        append_to_context=False,
                    )
                )

    def _hold_phrase(self) -> str | None:
        """The next hold sentence of this wait, if any is left."""
        settings = self.settings
        if self._holds < settings.hold_max:
            fresh = [p for p in settings.hold_phrases if p != self._last_hold]
            if fresh:
                self._holds += 1
                self._last_hold = self._random.choice(fresh)
                return self._last_hold
        if not self._longer_said:
            self._longer_said = True
            return settings.hold_longer or None
        return None

    def _hold_reset(self) -> None:
        self._holds = 0
        self._longer_said = False
        self._status = None

    def _held_recently(self) -> bool:
        """Whether the voice's last sentence, started a moment ago, was a
        holding sentence (the filler or one the rules prescribe)."""
        if self._last_said is None:
            return False
        at, text = self._last_said
        if time.monotonic() - at > HELD_RECENTLY_SECS:
            return False
        holding = (
            self.settings.filler,
            *HOLDING_PHRASES.get(self.settings.language, ()),
        )
        return _plain(text) in {_plain(p) for p in holding if p}

    def _say(self, speaker: str, text: str) -> None:
        if speaker == "assistant":
            self._last_said = (time.monotonic(), text)
        else:
            self._opening = False
            self._turn_words = True
            self._refused = 0
            if self._sorry == "stt":
                self._sorry = None
        try:
            self._session.transcript(speaker, text)
        except ProtocolError:
            pass  # the call ended while the pipeline drained


def _crash(exc: BaseException) -> str:
    """An exception for the log: its kind and where it was raised. Its text
    may repeat what it was about, and that can be a key."""
    return f"{type(exc).__name__}\n" + "".join(traceback.format_tb(exc.__traceback__))


def _plain(text: str) -> str:
    return " ".join(text.lower().replace(",", " ").replace(".", " ").split())
