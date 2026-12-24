"""Per-turn timings of a cascade call; knowledge-base/knowledge/features/local_voice_gateway.md §5 (A4).

One record per caller turn: when the caller stopped speaking, how long the
turn detector held the turn (``turn_wait_ms``: end of speech until the turn
went to the LLM, which also waits for the transcript, so a slow STT shows up
here too), how long STT, the voice LLM's first token, the first piece of
text for the TTS (a sentence or a clause) and the TTS's first audio took,
and when the reply's first audio reached the call. A turn that was handed to
the back office also has the time of its real answer: the first sound after its
holding sentences that is made of what came back. Times only, never content, so
the records may be logged, and the page of a test shows them (``changed``;
browser_live_talk.md §4.11 step 3).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import asdict, dataclass

#: The way of an answer that came back: it is there, the LLM was asked to say it,
#: the next sentence is made of it.
_THERE, _ASKED, _NEXT = 1, 2, 3


@dataclass
class TurnTiming:
    speech_end: float
    turn_wait_ms: float | None = None
    stt_ms: float | None = None
    llm_first_token_ms: float | None = None
    #: LLM request to the first text the TTS got (sentence or clause).
    llm_first_text_ms: float | None = None
    tts_first_audio_ms: float | None = None
    #: End of the caller's speech to the reply's first audio at the call.
    first_audio_ms: float | None = None
    delegated: bool = False
    #: End of the caller's speech to the first audio of what came back.
    answer_ms: float | None = None
    #: The model said it was checking and forgot the call: the engine made it.
    repaired: bool = False

    def as_dict(self) -> dict:
        data = asdict(self)
        data.pop("speech_end")
        return data


class Timings:
    """Filled by the pipeline's services; read by the harness and the logs."""

    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.turns: list[TurnTiming] = []
        self._llm_started: float | None = None
        self._llm_request: float | None = None
        #: Told of a turn (counted from 1) at its first sound, when it is handed
        #: over, and at its real answer.
        self.changed: Callable[[int, TurnTiming], None] | None = None
        self._handed: dict[str, TurnTiming] = {}
        #: The turn whose answer is on its way to the caller, and how far it is.
        self._answer: TurnTiming | None = None
        self._step = 0

    def _tell(self, turn: TurnTiming) -> None:
        if self.changed is not None:
            number = next(n for n, t in enumerate(self.turns, 1) if t is turn)
            self.changed(number, turn)

    @property
    def current(self) -> TurnTiming | None:
        return self.turns[-1] if self.turns else None

    def speech_ended(self, at: float) -> None:
        """The caller stopped speaking; a stretch that continues a turn which
        has no reply yet moves that turn's end instead of opening a new one."""
        turn = self.current
        if (
            turn is not None
            and turn.first_audio_ms is None
            and turn.llm_first_token_ms is None
        ):
            turn.speech_end = at
            return
        self.turns.append(TurnTiming(speech_end=at))

    def stt(self, ms: float) -> None:
        if self.current is not None:
            self.current.stt_ms = round(ms)

    def turn_released(self) -> None:
        """The turn detector handed the caller's turn to the LLM."""
        turn = self.current
        if turn is not None and turn.first_audio_ms is None:
            turn.turn_wait_ms = round((self.clock() - turn.speech_end) * 1000)

    def llm_started(self) -> None:
        self._llm_started = self._llm_request = self.clock()
        if self._step == _THERE:
            self._step = _ASKED

    def llm_first_token(self) -> None:
        if self._step == _ASKED:
            self._step = _NEXT
        turn = self.current
        if self._llm_started is None:
            return
        ms = (self.clock() - self._llm_started) * 1000
        self._llm_started = None
        if (
            turn is not None
            and turn.llm_first_token_ms is None
            and turn.first_audio_ms is None
        ):
            turn.llm_first_token_ms = round(ms)

    def tts_requested(self) -> None:
        """The TTS got a piece of text; the first one after the LLM started
        counts (the greeting before any turn does not)."""
        turn = self.current
        if self._llm_request is None:
            return
        ms = (self.clock() - self._llm_request) * 1000
        self._llm_request = None
        if (
            turn is not None
            and turn.llm_first_text_ms is None
            and turn.first_audio_ms is None
        ):
            turn.llm_first_text_ms = round(ms)

    def tts_first_audio(self, ms: float) -> None:
        turn = self.current
        if (
            turn is not None
            and turn.tts_first_audio_ms is None
            and turn.first_audio_ms is None
        ):
            turn.tts_first_audio_ms = round(ms)

    def delegated(self, delegation_id: str) -> None:
        self._step = 0  # an answer the LLM handed over again is not said
        turn = self.current
        if turn is not None:
            turn.delegated = True
            self._handed[delegation_id] = turn
            self._tell(turn)

    def answered(self, delegation_id: str) -> None:
        """The back office's answer is there; the caller has not heard it yet."""
        self._answer = self._handed.pop(delegation_id, None)
        self._step = _THERE if self._answer is not None else 0

    def answer_is_next(self) -> None:
        """The answer is said as it came, without the LLM."""
        if self._step:
            self._step = _NEXT

    def repaired(self) -> None:
        if self.current is not None:
            self.current.repaired = True

    def audio_out(self) -> None:
        turn = self.current
        if turn is not None and turn.first_audio_ms is None:
            turn.first_audio_ms = round((self.clock() - turn.speech_end) * 1000)
            self._tell(turn)

    def sentence_out(self, waits_ms: float) -> None:
        """A sentence's first audio went to the call, behind ``waits_ms`` that
        the caller has still to hear."""
        turn = self._answer
        if self._step == _NEXT and turn is not None:
            self._step = 0
            spent = (self.clock() - turn.speech_end) * 1000
            turn.answer_ms = round(spent + waits_ms)
            self._tell(turn)
