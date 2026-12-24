"""What the cascade shows a page, and a tap that silences it; browser_live_talk.md §4.4.

Runs in the gateway's voice venv like ``test_voice_gateway_cascade.py``,
whose fake servers and call it uses.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys

import pytest

from tests._voice_venv import need_pipecat

need_pipecat()

from tests.test_voice_gateway_cascade import (  # noqa: E402, F401
    FILLER,
    GREETING,
    call,
    fakes,
    tone,
)


class Shown:
    def __init__(self):
        self.states: list[str] = []

    def state(self, state):
        self.states.append(state)

    def transcript(self, item_id, speaker, text, final):
        pass

    def error(self, code, message, fatal):
        self.states.append(code)


@pytest.fixture
def shown(call):  # noqa: F811
    call.session.display = Shown()
    return call.session.display


@pytest.mark.asyncio
async def test_a_turn_is_shown_as_it_happens(call, fakes, shown):  # noqa: F811
    fakes.stt_texts = ["Wann gibt es Frühstück?"]
    fakes.llm_replies = ["Ab sieben Uhr. Am Sonntag ab acht Uhr."]
    fakes.word_delay = 0.1  # the first sentence takes the model 0.3 s
    await call.append("instructions", GREETING)
    await call.until(lambda: "speaking" in shown.states)
    await call.quiet(1.0)
    greeting = shown.states[shown.states.index("speaking") :]
    assert greeting == ["speaking", "listening"]
    del shown.states[:]
    call.port.say(tone(1.0))
    await call.until(lambda: "speaking" in shown.states)
    await call.quiet(1.0)
    # Two sentences are one stretch of speaking.
    assert shown.states == ["thinking", "speaking", "listening"]


@pytest.mark.asyncio
async def test_an_open_question_is_shown_as_thinking(call, fakes, shown):  # noqa: F811
    fakes.stt_texts = ["Ist am Freitag ein Doppelzimmer frei?"]
    fakes.llm_replies = [
        ("delegate", "Doppelzimmer am Freitag frei?"),
        "Ja, am Freitag ist ein Doppelzimmer frei.",
    ]
    call.port.say(tone(1.0))
    await call.until(lambda: FILLER in call.transcripts("assistant"))
    await call.quiet(1.2)
    assert shown.states[-2:] == ["speaking", "thinking"]
    opened = call.events[call.index("session.delegation.created")]
    await call.append(
        "commentary",
        "Doppelzimmer am Freitag frei, 129 Euro.",
        opened["delegation"]["id"],
    )
    await call.until(lambda: len(call.transcripts("assistant")) > 1)
    await call.quiet(1.0)
    assert shown.states[-4:] == ["speaking", "thinking", "speaking", "listening"]


@pytest.mark.asyncio
async def test_a_tap_silences_the_voice_like_a_spoken_word(call, fakes, shown):  # noqa: F811
    fakes.ms_per_char = 60
    fakes.stt_texts = ["Wann gibt es Frühstück?", "Und am Sonntag?"]
    fakes.llm_replies = [
        "Das Frühstück gibt es von halb sieben bis halb elf im Wintergarten. "
        "Am Wochenende gibt es das Frühstück sogar bis elf Uhr für alle Gäste.",
        "Am Sonntag bis elf Uhr.",
    ]
    call.port.say(tone(1.0))
    await call.until(lambda: call.transcripts("assistant"))
    await asyncio.sleep(1.5)
    heard = call.port.played_ms()
    assert shown.states[-1] == "speaking"
    await call.engine.interrupt(call.session)
    await call.until(lambda: shown.states[-1] == "listening", 1.5)
    await asyncio.sleep(0.6)
    assert call.port.played_ms() <= heard + 200
    assert len(fakes.llm_requests) == 1  # no turn of the caller's
    # The talk goes on, and the voice knows how far it was heard.
    call.port.say(tone(1.0))
    await call.until(lambda: len(fakes.llm_requests) == 2)
    messages = fakes.llm_requests[1]["messages"]
    said = [
        m["content"] for m in messages if m["role"] == "assistant" and m.get("content")
    ]
    assert said[-1].startswith("Das Frühstück") and said[-1].endswith(" …")
    assert messages[-1] == {"role": "user", "content": "Und am Sonntag?"}
    await call.until(lambda: "Am Sonntag" in "".join(call.transcripts("assistant")))


@pytest.mark.asyncio
async def test_a_tap_in_silence_changes_nothing(call, fakes, shown):  # noqa: F811
    await call.engine.interrupt(call.session)
    await asyncio.sleep(0.3)
    fakes.stt_texts, fakes.llm_replies = ["Hallo?"], ["Ja, bitte?"]
    call.port.say(tone(1.0))
    await call.until(lambda: "Ja, bitte?" in call.transcripts("assistant"))
    assert call.session.state == "active"


STARTING = """
import asyncio, sys, time
from aiohttp import web
from voice_gateway.config import Config
from voice_gateway.engines import build_engines
from voice_gateway.server import Gateway

ENGINE = "voice_gateway.engines.cascade.engine"
stage = {"base_url": "http://127.0.0.1:9/v1", "model": "m"}
profiles = {
    "local": {"engine": "cascade", "stt": stage, "llm": stage,
              "tts": {**stage, "voice": "v"}}
}

async def main():
    gateway = Gateway(Config("127.0.0.1", 1, (b"k",), "http://127.0.0.1:9", {}, profiles))
    assert "pipecat" not in sys.modules  # a config check stays light
    beats = 0

    async def beat():
        nonlocal beats
        while True:
            await asyncio.sleep(0.01)
            beats += 1

    task = asyncio.create_task(beat())
    runner = web.AppRunner(gateway.app)
    await runner.setup()
    assert ENGINE in sys.modules
    assert beats >= 5, beats
    task.cancel()
    await runner.cleanup()

asyncio.run(main())
"""


def test_the_pipeline_is_loaded_when_the_gateway_starts():
    done = subprocess.run(
        [sys.executable, "-c", STARTING], capture_output=True, text=True, timeout=60
    )
    assert done.returncode == 0, done.stderr
