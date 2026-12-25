"""One look at each server of a voice, without a microphone; browser_live_talk.md §4.11 step 3.

The voice speaks a fixed sentence, the recognition reads exactly that sound, the
talking model answers what was read, and then gets a request that no voice may
answer itself. The requests are those of a talk, made by the same services. Each
one goes to its server: a sentence out of the store of short phrases would make
a wrong key look healthy at 0 ms.

It says which server works and how long it takes. Whether the voice is any good
in a talk is for the situations (``tryouts.py``) and for a real talk.
"""

from __future__ import annotations

import io
import time
import wave
from collections.abc import AsyncIterator, Awaitable
from contextlib import aclosing

import aiohttp

from shared.live_voice.tryout import STEPS
from voice_gateway.engines.cascade.engine import quiet_pipecat
from voice_gateway.engines.cascade.failures import EMPTY, StageFailure
from voice_gateway.engines.cascade.services import (
    HTTP_TIMEOUT,
    SpeechTTS,
    TranscriptionSTT,
)
from voice_gateway.engines.cascade.settings import CascadeSettings
from voice_gateway.engines.cascade.timings import Timings
from voice_gateway.engines.cascade.written import Use, WrittenTalk
from voice_gateway.interfaces import SAMPLE_RATE
from voice_gateway.judge import HANDED_OVER, SILENT, understood

#: What the voice says and the recognition reads.
SENTENCE = {
    "de": "Guten Tag, können Sie mich gut verstehen?",
    "en": "Good morning, can you understand me well?",
}
#: Nobody can answer this from any instructions: it has to be looked up.
REQUEST = {
    "de": "Bitte sehen Sie nach, ob heute ein Paket für Frau Weber angekommen ist.",
    "en": "Please check whether a parcel for Ms Weber has arrived today.",
}
#: How long the server may read the fixed part. A talk has about this long
#: until the model's first answer is due.
READ_SECS = 20.0


async def _nothing(*_) -> None:
    return None


class _Speaker(SpeechTTS):
    """A talk's voice outside a pipeline."""

    def __init__(self, settings: CascadeSettings, voice: str, http):
        super().__init__(
            settings.tts,
            voice=voice,
            language=settings.language,
            http=http,
            timings=Timings(),
            phrases=set(),
            on_failure=_nothing,
            on_answer=lambda stage: None,
        )

    def sound(self, text: str):
        """Straight from the server, and into no store."""
        return self._sound(text)


class _Listener(TranscriptionSTT):
    """A talk's recognition outside a pipeline."""

    def __init__(self, settings: CascadeSettings, http):
        super().__init__(
            settings.stt,
            language=settings.language,
            http=http,
            timings=Timings(),
            on_failure=self._remember,
            on_answer=lambda stage: None,
            on_silence=_nothing,
        )
        self._failure: StageFailure | None = None

    async def _remember(self, failure: StageFailure) -> None:
        self._failure = failure

    async def read(self, pcm: bytes) -> str:
        """What a talk would take from it, "" for no speech."""
        container = io.BytesIO()
        with wave.open(container, "wb") as out:
            out.setnchannels(1)
            out.setsampwidth(2)
            out.setframerate(SAMPLE_RATE)
            out.writeframes(pcm)
        heard = [frame.text async for frame in self.run_stt(container.getvalue())]
        if self._failure is not None:
            raise self._failure
        return " ".join(heard)


class QuickCheck:
    """One pass over the servers of a voice."""

    def __init__(self, settings: CascadeSettings, *, instructions: str, voice: str):
        """``voice``: what the accept calls ``audio.output.voice``."""
        quiet_pipecat()
        self._settings = settings
        self._voice = settings.tts.voices.get(voice, settings.tts.voice)
        self._talk = WrittenTalk(settings, instructions=instructions)
        self._sound = b""
        self._heard = ""

    @property
    def use(self) -> Use:
        return self._talk.use

    async def steps(self) -> AsyncIterator[dict]:
        """A result per step, each as soon as it is there."""
        async with (
            aiohttp.ClientSession(timeout=HTTP_TIMEOUT) as http,
            aclosing(self._talk),
        ):
            yield await _step("speak", self._speak(http))
            if self._sound:
                yield await _step("hear", self._hear(http))
            else:
                yield _left_out("hear", "no_sound", "there was no sound to read")
            answer = await _step("answer", self._answer())
            yield answer
            if answer["right"] is None:
                why = "the talking model gave no answer before"
                yield _left_out("hand_over", "no_model", why)
            else:
                yield await _step("hand_over", self._hand_over())

    async def _speak(self, http) -> dict:
        said, started, first = SENTENCE[self._settings.language], time.monotonic(), 0.0
        sound = bytearray()
        speaker = _Speaker(self._settings, self._voice, http)
        async with aclosing(speaker.sound(said)) as pieces:
            async for pcm in pieces:
                first = first or time.monotonic() - started
                sound += pcm
        if not sound:
            raise StageFailure("tts", EMPTY)
        self._sound = bytes(sound)
        return {
            "right": True,
            "said": said,
            "first_s": round(first, 2),
            "sound_s": round(len(sound) / (SAMPLE_RATE * 2), 1),
        }

    async def _hear(self, http) -> dict:
        self._heard = await _Listener(self._settings, http).read(self._sound)
        said = SENTENCE[self._settings.language]
        return {"right": understood(said, self._heard), "heard": self._heard}

    async def _answer(self) -> dict:
        await self._talk.open(READ_SECS)
        asked = self._heard or SENTENCE[self._settings.language]
        reply, seconds = await self._ask(asked)
        return {
            "right": reply.got != SILENT,
            "asked": asked,
            "said": reply.said,
            "seconds": seconds,  # without the time to read the fixed part
        }

    async def _hand_over(self) -> dict:
        asked = REQUEST[self._settings.language]
        reply, _ = await self._ask(asked)
        return {
            "right": reply.got == HANDED_OVER,
            "asked": asked,
            "got": reply.got,
            "said": reply.said,
            "request": reply.request,
            "repaired": reply.repaired,
        }

    async def _ask(self, text: str):
        started = time.monotonic()
        reply = await self._talk.ask([{"role": "user", "content": text}])
        return reply, round(time.monotonic() - started, 2)


async def _step(step: str, work: Awaitable[dict]) -> dict:
    started = time.monotonic()
    try:
        result = await work
    except StageFailure as failure:
        result = {"right": None, "kind": failure.code, "error": failure.words}
    seconds = round(time.monotonic() - started, 2)
    return {"step": step, "stage": STEPS[step], "seconds": seconds, **result}


def _left_out(step: str, kind: str, why: str) -> dict:
    return {
        "step": step,
        "stage": STEPS[step],
        "seconds": None,
        "right": None,
        "kind": kind,
        "error": why,
    }
