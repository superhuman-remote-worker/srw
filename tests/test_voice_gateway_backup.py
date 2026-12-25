"""A talk whose voice fails goes on with its backup;
knowledge-base/knowledge/features/browser_live_talk.md §4.11 (WP8d).

Two sets of servers whose voices have different pitches, so a test hears at the
caller's end which of them speaks. The eight cases of the design's probe come
first, then the matrix of what can be broken when. Runs in the gateway's voice
venv like ``test_voice_gateway_cascade.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager

import pytest

from tests._voice_venv import need_pipecat

need_pipecat()

from aiohttp import web  # noqa: E402
from loguru import logger as pipecat_logger  # noqa: E402

from tests.test_voice_gateway_cascade import GREETING, tone  # noqa: E402
from tests.test_voice_gateway_pipeline import (  # noqa: E402
    FILLER,
    MODEL,
    QUICK,
    Talk,
    house,
)
from tests.test_voice_gateway_stages import (  # noqa: E402
    FAILED_TURN,
    KEY,
    MS_PER_CHAR,
    PITCH,
    PROVIDER_TEXT,
    Faults,
    heard,
)

from voice_gateway.engines.cascade import engine as engine_module  # noqa: E402
from voice_gateway.engines.cascade.prompt import (  # noqa: E402
    BROKE_OFF,
    STILL_OPEN,
)
from voice_gateway.engines.cascade.transport import CallOutput  # noqa: E402

FIRST, BACKUP = 330, 660
NIGHT = "own:night-desk"
NIGHT_INSTRUCTIONS = "You are the night desk. Speak calmly."
QUESTION = "Ist Zimmer 47 frei?"
#: What each voice's talking model answers, so a test hears whose it is.
FIRST_REPLY = "Zimmer 47 ist frei."
BACKUP_REPLY = "Ja, die 47 haben wir noch."
WELCOME = "Guten Tag, hier ist das Hotel."
STAGES = ("stt", "llm", "tts")
SPOKEN_NAMES = {"stt": "recognition", "llm": "talking model", "tts": "speech"}


class Voice(Faults):
    """The servers of one voice, all of whose words sound at one pitch."""

    def __init__(self, pitch: int):
        super().__init__()
        self.pitch = pitch
        #: What its talking model says before the connection breaks.
        self.breaks_after: str | None = None
        #: How its server refuses the warm-up, and only that: an error's code.
        self.refuses_warm_up: str | None = None

    async def completions(self, request):
        if self.refuses_warm_up and not (body := await request.json()).get("stream"):
            self.prewarms.append(body)
            error = {"message": "no", "code": self.refuses_warm_up}
            return web.json_response({"error": error}, status=400)
        if self.breaks_after is None or not (await request.json()).get("stream"):
            return await super().completions(request)
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        for word in self.breaks_after.split(" "):
            delta = {"role": "assistant", "content": word + " "}
            chunk = {"id": "c", "object": "chat.completion.chunk", "created": 0}
            chunk |= {"model": "llm-model"}
            chunk |= {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]}
            await response.write(f"data: {json.dumps(chunk)}\n\n".encode())
        await asyncio.sleep(0.1)
        request.transport.close()
        return response

    async def say(self, request, text, rate, wrapped="pcm"):
        if text in PITCH or text.startswith("Einen Moment, ich"):
            self.prepared_requests += 1
            kind = self.always.get("tts")
        else:
            self.tts_inputs.append(text)
            kind = self.fault("tts")
        if kind:
            return await self.fail("tts", kind, request)
        seconds = len(text) * MS_PER_CHAR / 1000
        pcm = tone(seconds, rate=rate, freq=self.pitch)
        return web.Response(body=pcm, content_type="audio/pcm")

    def message(self, model: str, **more) -> dict:
        stages = {
            "stt": {"api": "openai-transcriptions"},
            "llm": {"api": "openai-chat"},
            "tts": {"api": "openai-speech", "voice": "speaker-1"},
        }
        for stage, body in stages.items():
            body |= {"base_url": self.base, "model": f"{stage}-model"}
            body |= {"api_key": KEY, "timeout_secs": 1}
        talk = {"turn": QUICK, "hold_after_secs": 0, "language": "de"}
        return {"model": model, **stages, **talk, **more}

    def last_asked(self) -> list[dict]:
        """The conversation its talking model saw last."""
        return self.llm_requests[-1]["messages"][1:]


class TwoVoiceTalk(Talk):
    first: Voice
    backup: Voice

    def switches(self) -> list[dict]:
        return [
            {k: v for k, v in e["error"].items() if k != "type"}
            for e in self.events
            if e["type"] == "error" and e["error"]["code"] == "voice_switched"
        ]

    def errors(self) -> list[str]:
        return [e["error"]["code"] for e in self.events if e["type"] == "error"]

    def said(self) -> list[str]:
        kind = "session.output_transcript.delta"
        return [e["delta"].strip() for e in self.events if e["type"] == kind]

    def requests(self) -> list[str]:
        """The questions that went to the back office."""
        kind = "session.delegation.created"
        return [e["delegation"]["id"] for e in self.events if e["type"] == kind]

    def voices(self) -> list[int]:
        """Whose sound the caller heard, in order."""
        out: list[int] = []
        for pitch, _ in heard(self.port):
            voice = min((FIRST, BACKUP), key=lambda known: abs(known - pitch))
            assert abs(voice - pitch) <= 15, heard(self.port)
            if out[-1:] != [voice]:
                out.append(voice)
        return out

    async def speak(self, question: str = QUESTION, seconds: float = 0.6) -> None:
        """The caller says something; whichever voice listens understands it."""
        for voice in (self.first, self.backup):
            voice.stt_texts = [question]
        self.port.say(tone(seconds))

    async def greeted(self) -> None:
        await self.append("instructions", GREETING)
        await self.until(lambda: WELCOME in self.said())
        await self.quiet()

    def engine_speaks(self) -> bool:
        engine = getattr(self.engine, "now", self.engine)
        return bool(engine.output and engine.output.speaking())

    async def closed(self) -> str:
        await asyncio.wait_for(self.session.closed.wait(), 12)
        return self.session.close_reason


@asynccontextmanager
async def two_voices(monkeypatch, *, backup: bool | str = True, instructions=None):
    """A talk that rings, whose voice has a backup: one of its own servers
    (True), none (False), or the same voice once more ("same"). Whatever
    happens in it, no key and no provider's text is in an event or a log."""
    logs: list[str] = []
    collect = logging.Handler(logging.DEBUG)
    collect.emit = lambda record: logs.append(collect.format(record))
    root, level = logging.getLogger(), logging.getLogger().level
    root.addHandler(collect)
    root.setLevel(logging.INFO)
    first, second = Voice(FIRST), Voice(BACKUP)
    for voice in (first, second):
        voice.base = await voice.start()
    talk = None
    try:
        async with house(monkeypatch) as home:
            engine_module.quiet_pipecat()  # its first call removes every sink
            sink = pipecat_logger.add(lambda m: logs.append(str(m)), level="INFO")
            talk = TwoVoiceTalk(home, home.gateway.incoming_call(None, []))
            home.talks.append(talk)
            talk.first, talk.backup = first, second
            talk.push = first.message(MODEL)
            if backup:
                part = (first if backup == "same" else second).message(NIGHT)
                part["instructions"] = instructions or NIGHT_INSTRUCTIONS
                talk.push["backup"] = part
            yield talk
            pipecat_logger.remove(sink)
    finally:
        root.removeHandler(collect)
        root.setLevel(level)
        for voice in (first, second):
            voice.over.set()
            await asyncio.wait_for(voice.runner.cleanup(), 10)
    told = "\n".join([*logs, json.dumps(talk.events)])
    assert KEY not in told and PROVIDER_TEXT not in told


def switched(stage: str, status: str = "401") -> dict:
    return {
        "code": "voice_switched",
        "param": stage,
        "message": f"{SPOKEN_NAMES[stage]}: {status}; {NIGHT} goes on for {MODEL}",
    }


# -- the eight cases of the probe ------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_voice_fails_at_the_greeting(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        talk.first.always["tts"] = 401
        await talk.begin(talk.push)
        await talk.greeted()
        assert talk.said() == [WELCOME]
        assert talk.voices() == [BACKUP]
        assert talk.switches() == [switched("tts")]
        assert talk.errors() == ["voice_switched"]
        assert talk.session.state == "active"


@pytest.mark.asyncio
async def test_the_voice_fails_in_a_turn(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["tts"] = 401
        talk.first.llm_replies = [FIRST_REPLY]
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        # What the first voice wrote and nobody heard is not in the talk.
        assert talk.said() == [WELCOME, BACKUP_REPLY]
        assert talk.voices() == [FIRST, BACKUP]
        assert talk.backup.last_asked() == [
            {"role": "assistant", "content": WELCOME},
            {"role": "user", "content": QUESTION},
        ]
        system = talk.backup.llm_requests[-1]["messages"][0]["content"]
        assert NIGHT_INSTRUCTIONS in system
        assert talk.switches() == [switched("tts")]


@pytest.mark.asyncio
async def test_the_talking_model_fails_in_a_turn(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, BACKUP_REPLY]
        assert talk.voices() == [FIRST, BACKUP]
        assert talk.backup.last_asked()[-1] == {"role": "user", "content": QUESTION}
        assert talk.switches() == [switched("llm")]


@pytest.mark.asyncio
async def test_the_recognition_fails_in_a_turn(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["stt"] = 401
        await talk.speak()
        await talk.until(lambda: len(talk.said()) > 1)
        await talk.quiet()
        # The words are lost, so the caller is asked for them, in the new voice.
        assert " ".join(talk.said()) == f"{WELCOME} {FAILED_TURN['de']}"
        assert talk.voices() == [FIRST, BACKUP]
        assert not talk.backup.llm_requests
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        assert talk.backup.last_asked()[-1] == {"role": "user", "content": QUESTION}
        assert talk.switches() == [switched("stt")]


@pytest.mark.asyncio
async def test_the_voice_fails_while_a_request_goes_out(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["tts"] = 401
        talk.first.llm_replies = [("delegate", "Zimmer 47?", "Ich frage kurz nach.")]
        await talk.speak()
        # The request is out, and the caller hears it from the backup.
        await talk.until(lambda: FILLER in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, FILLER]
        assert talk.voices() == [FIRST, BACKUP]
        assert not talk.backup.llm_requests
        (request,) = talk.requests()
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.append("commentary", "Zimmer 47: frei, 129 Euro.", request)
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, FILLER, BACKUP_REPLY]
        seen = talk.backup.last_asked()
        # No half of a tool call: the request stands there as a note.
        assert not [m for m in seen if m["role"] == "tool" or m.get("tool_calls")]
        assert f"{STILL_OPEN}Zimmer 47?" in json.dumps(seen, ensure_ascii=False)
        assert "Zimmer 47: frei, 129 Euro." in seen[-1]["content"]
        assert len(talk.requests()) == 1


@pytest.mark.asyncio
async def test_the_model_fails_while_a_request_is_open(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [("delegate", "Frühstück?")]
        await talk.speak("Wann gibt es Frühstück?")
        await talk.until(lambda: FILLER in talk.said())
        await talk.quiet()
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = ["Unten im Saal.", "Von sieben bis elf."]
        await talk.speak("Und wo?")
        await talk.until(lambda: "Unten im Saal." in talk.said())
        await talk.quiet()
        seen = talk.backup.last_asked()
        assert seen[1:] == [
            {"role": "user", "content": "Wann gibt es Frühstück?"},
            {"role": "assistant", "content": FILLER},  # it was heard
            {"role": "system", "content": f"{STILL_OPEN}Frühstück?"},
            {"role": "user", "content": "Und wo?"},
        ]
        (request,) = talk.requests()
        await talk.append("commentary", "Frühstück 7 bis 11 Uhr.", request)
        await talk.until(lambda: "Von sieben bis elf." in talk.said())
        await talk.quiet()
        assert talk.said() == [
            WELCOME,
            FILLER,
            "Unten im Saal.",
            "Von sieben bis elf.",
        ]
        assert talk.voices() == [FIRST, BACKUP]
        assert len(talk.requests()) == 1


LONG = (
    "Im Haus gibt es siebenundvierzig Zimmer mit Blick auf den alten Garten am "
    "See und dazu im Erdgeschoss einen Saal mit Platz für hundertzwanzig Leute."
)


async def _interrupt_the_backup(monkeypatch) -> None:
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        # The first voice has said more than the reply that is cut is long.
        await talk.append("instructions", GREETING.replace(WELCOME, LONG))
        await talk.until(lambda: talk.port.played_ms() > 0.95 * len(LONG) * MS_PER_CHAR)
        await talk.quiet()
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = [LONG, BACKUP_REPLY]
        await talk.speak()
        await talk.until(
            lambda: talk.said()[-1].startswith("Im Haus") and talk.switches()
        )
        await asyncio.sleep(0.5)
        assert talk.engine.now.output.audible()
        await talk.speak("Und die 47?", seconds=1.0)
        await asyncio.sleep(0.9)
        assert not talk.port.voice_playing
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        # The backup's own model reads how far the caller let it speak.
        cut = talk.backup.last_asked()[-2]["content"]
        assert cut.startswith("Im Haus") and cut.endswith("…")
        assert len(cut) < 0.75 * len(LONG)
        assert talk.switches() == [switched("llm")]


@pytest.mark.asyncio
async def test_the_backup_can_be_interrupted(monkeypatch):
    await _interrupt_the_backup(monkeypatch)


@pytest.mark.asyncio
async def test_without_the_playout_position_it_could_not(monkeypatch):
    begin = CallOutput.start

    async def from_zero(self, frame):
        await begin(self, frame)
        self._queued_ms = 0.0

    monkeypatch.setattr(CallOutput, "start", from_zero)
    with pytest.raises(AssertionError, match="audible"):
        await _interrupt_the_backup(monkeypatch)


@pytest.mark.asyncio
async def test_both_voices_fail(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["llm"] = talk.backup.always["llm"] = 401
        await talk.speak()
        assert await talk.closed() == "voice_failed"
        await talk.until(lambda: "voice_failed" in talk.errors())
        assert talk.errors() == ["voice_switched", "voice_failed"]
        assert talk.switches() == [switched("llm")]
        assert talk.session.engine is None or talk.engine.now.settings.name == NIGHT


# -- what can be broken when --------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("backup", ["fine", "broken", "missing", "same"])
@pytest.mark.parametrize("when", ["at the start", "in the middle"])
@pytest.mark.parametrize("stage", STAGES)
async def test_the_matrix(monkeypatch, stage, when, backup):
    kind = {"missing": False, "same": "same"}.get(backup, True)
    async with two_voices(monkeypatch, backup=kind) as talk:
        if backup == "broken":
            talk.backup.always[stage] = 401
        talk.first.llm_replies = ["Guten Morgen."]
        talk.backup.llm_replies = [BACKUP_REPLY]
        if when == "at the start":
            talk.first.always[stage] = 401
        await talk.begin(talk.push)
        await talk.append("instructions", GREETING)
        if when == "in the middle":
            await talk.until(lambda: WELCOME in talk.said())
            await talk.quiet()
            await talk.speak("Hallo?")
            await talk.until(lambda: "Guten Morgen." in talk.said())
            await talk.quiet()
            talk.first.always[stage] = 401
            assert talk.errors() == []

        if backup != "fine":
            while talk.session.state == "active":  # a lost question is asked again
                if WELCOME in talk.said() and not talk.engine_speaks():
                    await talk.speak()
                await asyncio.sleep(1.5)
            assert await talk.closed() == "voice_failed"
            await talk.until(lambda: "voice_failed" in talk.errors())
            expected = ["voice_switched"] if backup == "broken" else []
            assert talk.errors() == [*expected, "voice_failed"]
            return

        await talk.until(lambda: WELCOME in talk.said())
        await talk.quiet()
        if stage == "stt":  # the words are lost: the caller is asked for them
            await talk.speak()
            await talk.until(lambda: FAILED_TURN["de"] in " ".join(talk.said()))
            await talk.quiet()
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        assert talk.voices()[-1] == BACKUP
        assert talk.said().count(WELCOME) == talk.said().count(BACKUP_REPLY) == 1
        assert talk.backup.last_asked()[-1] == {"role": "user", "content": QUESTION}
        assert talk.switches() == [switched(stage)]
        assert talk.errors() == ["voice_switched"]
        assert talk.session.state == "active"


# -- what goes over ------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_failure_that_may_pass_switches_too(monkeypatch):
    # One failed request: a talk without a backup would only say sorry.
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["llm"] = 503
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        assert talk.switches() == [switched("llm", "503")]


@pytest.mark.asyncio
async def test_a_reply_that_broke_off_goes_on(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.faults["tts"] = [None, 401]
        talk.first.llm_replies = [f"{FIRST_REPLY} Sie kostet 129 Euro."]
        talk.backup.llm_replies = ["Und sie kostet 129 Euro."]
        await talk.speak()
        await talk.until(lambda: "Und sie kostet 129 Euro." in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, FIRST_REPLY, "Und sie kostet 129 Euro."]
        assert talk.voices() == [FIRST, BACKUP]
        # The first voice's sentence was heard to its end.
        first = sum(ms for pitch, ms in heard(talk.port) if abs(pitch - FIRST) <= 15)
        expected = (len(WELCOME) + len(FIRST_REPLY)) * MS_PER_CHAR
        assert abs(first - expected) <= 300
        assert talk.backup.last_asked()[-3:] == [
            {"role": "user", "content": QUESTION},
            {"role": "assistant", "content": FIRST_REPLY},
            {"role": "system", "content": BROKE_OFF},
        ]


@pytest.mark.asyncio
async def test_a_sentence_that_broke_off_is_in_the_talk_as_heard(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.faults["tts"] = ["cut"]  # 0.4 s of it, then nothing
        talk.first.llm_replies = [LONG]
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        assert talk.voices() == [FIRST, BACKUP]
        *_, cut, note = talk.backup.last_asked()
        assert cut == {"role": "assistant", "content": "Im …"}
        assert note["content"] == BROKE_OFF
        assert talk.switches() == [switched("tts", "cut off")]


@pytest.mark.asyncio
async def test_a_model_that_breaks_off_leaves_what_was_said(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.breaks_after = f"{FIRST_REPLY} Sie kostet nur ein"
        talk.backup.llm_replies = ["Und sie kostet 129 Euro."]
        await talk.speak()
        await talk.until(lambda: "Und sie kostet 129 Euro." in talk.said())
        await talk.quiet()
        assert talk.said()[:2] == [WELCOME, FIRST_REPLY]
        assert talk.voices() == [FIRST, BACKUP]
        assistant = talk.backup.last_asked()[-2]
        assert assistant["role"] == "assistant"
        assert assistant["content"].startswith(FIRST_REPLY)
        assert talk.backup.last_asked()[-1]["content"] == BROKE_OFF
        assert talk.switches()[0]["param"] == "llm"


@pytest.mark.asyncio
async def test_exact_words_go_on_with_the_sentence_that_was_not_heard(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        talk.first.faults["tts"] = [None, 401]
        words = f"{WELCOME} Ich bin eine KI."
        await talk.append("instructions", GREETING.replace(WELCOME, words))
        await talk.until(lambda: "Ich bin eine KI." in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, "Ich bin eine KI."]
        assert talk.voices() == [FIRST, BACKUP]
        assert not talk.backup.llm_requests


@pytest.mark.asyncio
async def test_words_the_caller_cut_off_are_not_said_again(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        talk.first.always["llm"] = 401  # found while the greeting is said
        await talk.begin(talk.push)
        words = f"{LONG} Ich bin eine KI."
        await talk.append("instructions", GREETING.replace(WELCOME, words))
        await talk.until(lambda: talk.port.played_ms() > 600)
        assert talk.engine.now._leaving and not talk.switches()
        await talk.session.engine.interrupt(talk.session)
        await talk.until(talk.switches)
        await talk.quiet(1.0)
        assert "Ich bin eine KI." not in talk.said()
        assert talk.voices() == [FIRST]
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        assert talk.said().count(BACKUP_REPLY) == 1 and len(talk.said()) == 2


def slow_to_load(monkeypatch, seconds: float) -> None:
    """The backup's detector takes its time, as the real one does."""
    quick = engine_module.CallVAD
    loaded = []

    def load(turn):
        loaded.append(turn)
        if len(loaded) == 2:
            time.sleep(seconds)  # in a thread of its own
        return quick(turn)

    monkeypatch.setattr(engine_module, "CallVAD", load)


@pytest.mark.asyncio
async def test_an_answer_that_comes_during_the_switch_is_said_once(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        slow_to_load(monkeypatch, 1.0)
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [("delegate", "Frühstück?")]
        await talk.speak("Wann gibt es Frühstück?")
        await talk.until(lambda: FILLER in talk.said())
        await talk.quiet()
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = ["Unten im Saal.", "Von sieben bis elf."]
        await talk.speak("Und wo?")
        await talk.until(talk.switches)
        (request,) = talk.requests()
        assert not talk.engine.now._ready.is_set()  # nobody can take it yet
        await talk.append("commentary", "Frühstück 7 bis 11 Uhr.", request)
        await talk.until(lambda: "Von sieben bis elf." in talk.said())
        await talk.quiet(1.0)
        assert talk.said()[2:] == ["Unten im Saal.", "Von sieben bis elf."]
        seen = json.dumps(talk.backup.last_asked(), ensure_ascii=False)
        assert seen.count("Frühstück 7 bis 11 Uhr.") == 1
        assert not talk.engine.now._pending


@pytest.mark.asyncio
async def test_an_answer_the_first_voice_could_not_say_is_said_once(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [("delegate", "Zimmer 47?"), FIRST_REPLY]
        await talk.speak()
        await talk.until(lambda: FILLER in talk.said())
        await talk.quiet()
        talk.first.always["tts"] = 401
        talk.backup.llm_replies = [BACKUP_REPLY]
        (request,) = talk.requests()
        await talk.append("commentary", "Zimmer 47: frei, 129 Euro.", request)
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, FILLER, BACKUP_REPLY]
        seen = talk.backup.last_asked()
        # An answered request goes over as it is, with its answer.
        (call,) = [m for m in seen if m.get("tool_calls")]
        assert "Zimmer 47?" in call["tool_calls"][0]["function"]["arguments"]
        told = json.dumps(seen, ensure_ascii=False)
        assert told.count("Zimmer 47: frei, 129 Euro.") == 1
        assert STILL_OPEN not in told


@pytest.mark.asyncio
async def test_handovers_that_never_went_out_do_not_go_over(monkeypatch):
    # A confused model hands the answered request on again and again. A voice
    # that reads those calls in the talk does the same.
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [("delegate", "Zimmer 47?")] * 4
        await talk.speak()
        await talk.until(lambda: FILLER in talk.said())
        await talk.quiet()
        talk.backup.llm_replies = [BACKUP_REPLY]
        (request,) = talk.requests()
        await talk.append("commentary", "Zimmer 47: frei, 129 Euro.", request)
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        seen = talk.backup.last_asked()
        calls = [call for m in seen for call in m.get("tool_calls") or ()]
        assert len(calls) == 1 and len([m for m in seen if m["role"] == "tool"]) == 1
        told = json.dumps(seen, ensure_ascii=False)
        assert told.count("Zimmer 47: frei, 129 Euro.") == 1
        assert "Not handed over again" not in told
        assert talk.requests() == [request]
        assert talk.switches()[0]["param"] == "llm"


@pytest.mark.asyncio
async def test_the_wait_for_the_back_office_goes_on_in_the_backup(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        talk.push["backup"] |= {
            "hold_after_secs": 0.8,
            "hold_phrases": ["Das dauert noch einen Augenblick."],
        }
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [("delegate", "Frühstück?")]
        await talk.speak("Wann gibt es Frühstück?")
        await talk.until(lambda: FILLER in talk.said())
        await talk.quiet()
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = ["Unten im Saal."]
        await talk.speak("Und wo?")
        await talk.until(lambda: "Das dauert noch einen Augenblick." in talk.said())
        assert talk.said()[1:3] == [FILLER, "Unten im Saal."]


@pytest.mark.asyncio
async def test_words_said_while_the_backup_loads_are_heard(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        slow_to_load(monkeypatch, 1.2)
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["llm"] = 401
        await talk.speak()
        await talk.until(talk.switches)
        talk.backup.stt_texts = ["Die mit dem Balkon."]
        talk.backup.llm_replies = [BACKUP_REPLY, BACKUP_REPLY]
        talk.port.say(tone(0.6))
        await asyncio.sleep(0.8)
        assert not talk.engine.now._ready.is_set()
        await talk.until(lambda: talk.backup.stt_calls)
        await talk.until(lambda: "Balkon" in json.dumps(talk.backup.llm_requests[-1:]))
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        said = [m["content"] for m in talk.backup.last_asked() if m["role"] == "user"]
        assert " ".join(said).split() == f"{QUESTION} Die mit dem Balkon.".split()


# -- what does not switch, and what never switches back ---------------------------------------------


@pytest.mark.asyncio
async def test_an_interruption_a_tap_or_a_cough_does_not_switch(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [LONG, FIRST_REPLY]
        await talk.speak()
        await talk.until(lambda: talk.said()[-1].startswith("Im Haus"))
        await asyncio.sleep(0.4)
        await talk.speak("Und die 47?", seconds=1.0)  # over the voice
        await talk.until(lambda: FIRST_REPLY in talk.said())
        await talk.session.engine.interrupt(talk.session)  # a tap
        await talk.quiet()
        await talk.speak("")  # a cough
        await talk.until(lambda: talk.first.stt_calls == 3)
        await talk.quiet()
        talk.first.llm_replies = ["Bis bald."]
        await talk.speak("Danke.")
        await talk.until(lambda: "Bis bald." in talk.said())
        await talk.quiet()
        assert talk.errors() == []
        assert talk.voices() == [FIRST]
        assert not talk.backup.stt_calls and not talk.backup.prewarms


@pytest.mark.asyncio
@pytest.mark.parametrize("code", ["invalid_request_error", "unsupported_model"])
async def test_a_warm_up_its_server_refuses_says_nothing_about_the_voice(
    monkeypatch, code
):
    # The warm-up asks for one token, which some models refuse; a turn does not.
    async with two_voices(monkeypatch) as talk:
        talk.first.refuses_warm_up = code
        await talk.begin(talk.push)
        await talk.greeted()
        assert len(talk.first.prewarms) == 1
        talk.first.llm_replies = [FIRST_REPLY]
        await talk.speak()
        await talk.until(lambda: FIRST_REPLY in talk.said())
        await talk.quiet()
        assert talk.errors() == [] and talk.voices() == [FIRST]


@pytest.mark.asyncio
async def test_there_is_no_way_back(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.faults["llm"] = [401]  # once; then its servers are well again
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        asked = len(talk.first.llm_requests)
        # The backup is now a voice like any other: one failed turn is told.
        talk.backup.faults["llm"] = [400]
        await talk.speak("Und die 48?")
        await talk.until(lambda: "stage_failed" in talk.errors())
        await talk.quiet()
        talk.backup.llm_replies = ["Die 48 ist belegt."]
        await talk.speak("Und die 48?")
        await talk.until(lambda: "Die 48 ist belegt." in talk.said())
        await talk.quiet()
        assert talk.errors() == ["voice_switched", "stage_failed"]
        assert talk.voices() == [FIRST, BACKUP]
        assert len(talk.first.llm_requests) == asked


# -- the used voice stops, does not begin, or the talk ends meanwhile ---------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["it ends", "a detector that does not load"])
async def test_a_voice_that_stops_has_a_backup_too(monkeypatch, fault):
    async with two_voices(monkeypatch) as talk:
        if fault != "it ends":
            quick, loaded = engine_module.CallVAD, []

            def load(turn):
                loaded.append(turn)
                if len(loaded) == 1:
                    raise RuntimeError(f"cannot read the model with {KEY}")
                return quick(turn)

            monkeypatch.setattr(engine_module, "CallVAD", load)
        await talk.begin(talk.push)
        if fault == "it ends":
            await talk.greeted()
            await talk.engine.now._runner.cancel()
        else:
            await talk.greeted()
        await talk.until(talk.switches)
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.until(lambda: talk.engine.now._ready.is_set())
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        await talk.quiet()
        assert talk.said() == [WELCOME, BACKUP_REPLY]
        assert talk.voices()[-1] == BACKUP
        assert talk.switches() == [
            {
                "code": "voice_switched",
                "param": None,
                "message": f"the voice stopped; {NIGHT} goes on for {MODEL}",
            }
        ]


@pytest.mark.asyncio
async def test_a_voice_that_stops_in_a_reply_leaves_what_was_heard(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.llm_replies = [LONG]
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: talk.said()[-1].startswith("Im Haus"))
        await asyncio.sleep(0.8)
        await talk.engine.now._runner.cancel()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        *_, cut, note = talk.backup.last_asked()
        assert cut["role"] == "assistant" and cut["content"].startswith("Im Haus")
        assert len(cut["content"]) < 0.75 * len(LONG)
        assert note["content"] == BROKE_OFF


@pytest.mark.asyncio
async def test_instructions_the_first_voice_has_no_room_for(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        talk.push["llm"]["context_window"] = 4096
        await talk.begin(talk.push, instructions="Zimmer 47 ist frei. " * 1000)
        await talk.greeted()
        assert talk.voices() == [BACKUP]
        assert not talk.first.prewarms and not talk.first.tts_inputs
        (switch,) = talk.switches()
        assert switch["param"] == "llm"
        assert switch["message"].startswith("talking model: no room for the instr")


@pytest.mark.asyncio
@pytest.mark.parametrize("part", ["hand_over", "take_over"])
async def test_a_switch_that_breaks_ends_the_talk(monkeypatch, part):
    # Never an open line on which nobody speaks.
    def broken(self, *args):
        raise RuntimeError(f"cannot go on with {KEY}")

    async with two_voices(monkeypatch) as talk:
        monkeypatch.setattr(engine_module.CascadeEngine, part, broken)
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["llm"] = 401
        await talk.speak()
        assert await talk.closed() == "voice_failed"
        await talk.until(lambda: "voice_failed" in talk.errors())
        assert talk.errors()[-1] == "voice_failed"


async def _hang_up(talk: TwoVoiceTalk) -> None:
    engine, clock = talk.engine, asyncio.get_running_loop().time
    asked = clock()
    assert await talk.post("hangup", {}) == 200
    assert clock() - asked < 2
    await asyncio.sleep(1.0)
    assert talk.session.close_reason == "close_requested"
    assert engine._switch.done() and engine.now._task.done()


@pytest.mark.asyncio
async def test_a_hangup_while_the_backup_loads_ends_the_talk(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        slow_to_load(monkeypatch, 0.8)
        await talk.begin(talk.push)
        await talk.greeted()
        talk.first.always["llm"] = 401
        await talk.speak()
        await talk.until(talk.switches)
        await _hang_up(talk)
        assert talk.errors() == ["voice_switched"]
        assert not talk.backup.llm_requests


@pytest.mark.asyncio
async def test_a_hangup_while_the_first_voice_finishes_ends_the_talk(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        talk.first.always["llm"] = 401  # found while the greeting is said
        await talk.begin(talk.push)
        await talk.append("instructions", GREETING.replace(WELCOME, LONG))
        await talk.until(lambda: talk.port.played_ms() > 500)
        assert talk.engine.now._leaving
        await _hang_up(talk)
        # The talk was over before the backup began.
        assert talk.errors() == []
        assert not talk.backup.prewarms


@pytest.mark.asyncio
async def test_nothing_of_the_first_voice_stays_behind(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        await talk.begin(talk.push)
        first = talk.engine.now
        await talk.greeted()
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        assert talk.engine.now is not first
        assert first._task.done() and first._http.closed
        assert first._llm._client.is_closed()
        second = talk.engine.now
        await talk.end()
        assert second._task.done() and second._http.closed
        assert second._llm._client.is_closed()


# -- places ------------------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_first_voices_place_is_free_after_the_switch(monkeypatch):
    async with two_voices(monkeypatch) as talk:
        talk.push["llm"]["max_talks"] = 1
        talk.push["backup"]["llm"]["max_talks"] = 1
        only_first = talk.first.message("own:other")
        only_first["llm"]["max_talks"] = 1
        only_backup = talk.backup.message("own:other")
        only_backup["llm"]["max_talks"] = 1
        await talk.begin(talk.push)
        await talk.greeted()
        other = await talk.house.ring()
        # Both voices hold their places from the push on.
        for push in (only_first, only_backup):
            assert await other.post("pipeline", push) == 409
            assert json.loads(other.answer)["error"]["code"] == "busy"
        talk.first.always["llm"] = 401
        talk.backup.llm_replies = [BACKUP_REPLY]
        await talk.speak()
        await talk.until(lambda: BACKUP_REPLY in talk.said())
        assert await other.post("pipeline", only_backup) == 409
        assert await other.post("pipeline", only_first) == 200
