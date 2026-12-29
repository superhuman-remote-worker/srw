"""What the cascade shows a page, and a tap that silences it; browser_live_talk.md §4.4.

Runs in the gateway's voice venv like ``test_voice_gateway_cascade.py``,
whose fake servers and call it uses.
"""

from __future__ import annotations

import asyncio
import subprocess
import sys
from types import SimpleNamespace

import pytest

from tests._voice_venv import need_pipecat

need_pipecat()

from tests.test_voice_gateway_cascade import (  # noqa: E402, F401
    FILLER,
    GREETING,
    INSTRUCTIONS,
    Call,
    CascadeEngine,
    EnergyVAD,
    call,
    fakes,
    tone,
)
from tests.test_voice_gateway_meeting import KEY, Meeting, MeetingPage, make_talk  # noqa: E402


class Shown:
    def __init__(self):
        self.states: list[str] = []
        self.times: list[dict] = []

    def timing(self, turn, times):
        self.times.append({"turn": turn, **times})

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


def test_a_slow_sentence_between_two_is_still_speaking():
    """The next sentence is on its way: nothing is audible, and the voice has
    not finished. Before the first one the same is ``thinking``."""
    engine = CascadeEngine(Call(None, "http://127.0.0.1:9/v1").settings)
    states: list[str] = []
    engine._session = SimpleNamespace(status=states.append)
    heard = {"audible": False, "speaking": False}
    engine.output = SimpleNamespace(
        audible=lambda: heard["audible"], speaking=lambda: heard["speaking"]
    )
    for audible, speaking in ((0, 0), (0, 1), (1, 1), (0, 1), (1, 1), (0, 0)):
        heard.update(audible=bool(audible), speaking=bool(speaking))
        engine._show_state()
    assert states == [
        "listening",
        "thinking",
        "speaking",
        "speaking",
        "speaking",
        "listening",
    ]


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


@pytest.mark.asyncio
async def test_a_page_holds_a_talk_with_the_cascade(fakes):  # noqa: F811
    """The whole way: the client written from the docs, the audio socket, the
    pipeline and its three servers."""
    settings = Call(fakes, fakes.base).settings
    fakes.ms_per_char = 60
    fakes.word_delay = 0.05
    fakes.stt_texts = ["Wann gibt es Frühstück?", "Danke."]
    fakes.llm_replies = [
        "Das Frühstück gibt es von halb sieben bis halb elf im Wintergarten. "
        "Am Wochenende gibt es das Frühstück sogar bis elf Uhr für alle Gäste.",
        "Gern geschehen.",
    ]
    meeting = await Meeting().open()
    meeting.gateway.engines["talker"] = lambda: CascadeEngine(settings, vad=EnergyVAD())
    try:
        talk = await make_talk(meeting.http, meeting.address, KEY)
        session = meeting.gateway.sessions[talk["session_id"]]
        accept = {
            "type": "live",
            "model": "talker",
            "instructions": INSTRUCTIONS,
            "audio": {"output": {"voice": "marin"}},
            "delegation": {"type": "client"},
        }

        async def until(check):
            while not check():
                await asyncio.sleep(0.02)

        async with asyncio.timeout(40), MeetingPage(meeting.http, talk) as page:
            response = await meeting.post(session, "accept", {"session": accept})
            assert response.status == 200
            await page.ready.wait()
            driver = await meeting.api.ws_connect(
                f"/v1/live/sessions/{session.id}/attach"
            )
            await driver.send_json(
                {
                    "type": "session.instructions.append",
                    "event_id": "greeting",
                    "content": GREETING,
                }
            )
            words = len("Guten Tag, hier ist das Hotel.") * fakes.ms_per_char
            await until(lambda: page.played_ms >= words)
            assert page.said == [("assistant", "Guten Tag, hier ist das Hotel.")]
            await until(lambda: page.state == "listening")

            page.speak("guest", tone(1.0))
            await until(lambda: len(page.said) == 3)
            assert page.said[1] == ("user", "Wann gibt es Frühstück?")
            await until(lambda: page.state == "speaking")
            assert page.states[-2:] == ["thinking", "speaking"]
            await asyncio.sleep(1.5)
            await page.tap()
            await until(lambda: page.flushes)
            await until(lambda: page.state == "listening")
            heard = page.played_ms
            await asyncio.sleep(0.5)
            assert page.played_ms == heard

            page.speak("guest", tone(1.0))
            await until(lambda: ("assistant", "Gern geschehen.") in page.said)
            # What the voice believes was heard is what the page has played.
            said = [
                m["content"]
                for m in fakes.llm_requests[1]["messages"]
                if m["role"] == "assistant" and m.get("content")
            ]
            assert said[-1].startswith("Das Frühstück gibt es")
            assert said[-1].endswith(" …") and "Wochenende" not in said[-1]
            await page.leave()
            assert (page.reason, page.close_code) == ("remote_hangup", 1000)
            assert page.errors == []
    finally:
        await meeting.close()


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


async def _asks(call, fakes) -> dict:  # noqa: F811
    """One question the voice answers itself; the last times that were shown."""
    fakes.stt_texts = ["Wann gibt es Frühstück?"]
    fakes.llm_replies = ["Ab sieben Uhr."]
    call.port.say(tone(1.0))
    await call.until(lambda: call.transcripts("assistant"))
    await call.quiet()
    return call.session.display.times[-1] if call.session.display.times else {}


@pytest.mark.parametrize(
    "slow, shows_in",
    [
        ("stt", {"stt_ms", "turn_wait_ms"}),  # the turn waits for the words
        ("llm", {"llm_first_token_ms", "llm_first_text_ms"}),
        ("tts", {"tts_first_audio_ms"}),
    ],
)
@pytest.mark.asyncio
async def test_a_slow_server_shows_in_its_own_stage(call, fakes, shown, slow, shows_in):  # noqa: F811
    call.session.timed = True
    fakes.slow[slow] = 1.1
    times = await _asks(call, fakes)
    first = times.pop("first_audio_ms")
    assert first >= 1100
    assert (times.pop("turn"), times.pop("delegated")) == (1, False)
    assert times.pop("answer_ms") is None
    assert {stage for stage, ms in times.items() if ms >= 1100} == shows_in
    # The three that follow each other are the whole of it.
    parts = ("turn_wait_ms", "llm_first_text_ms", "tts_first_audio_ms")
    assert 0 <= first - sum(times[part] for part in parts) < 300
    logged = call.engine.timings.turns[0].as_dict()
    assert {**times, "first_audio_ms": first}.items() <= logged.items()


@pytest.mark.asyncio
async def test_the_real_answer_has_a_time_of_its_own(call, fakes, shown):  # noqa: F811
    call.session.timed = True
    fakes.stt_texts = ["Ist am Freitag ein Doppelzimmer frei?"]
    fakes.llm_replies = [
        ("delegate", "Doppelzimmer am Freitag frei?"),
        "Ja, am Freitag ist ein Doppelzimmer frei.",
    ]
    call.port.say(tone(1.0))
    await call.until(lambda: FILLER in call.transcripts("assistant"))
    held = shown.times[-1]
    assert held["delegated"] is True and held["answer_ms"] is None
    opened = call.events[call.index("session.delegation.created")]
    await asyncio.sleep(2.0)
    await call.append(
        "commentary",
        "Doppelzimmer am Freitag frei, 129 Euro.",
        opened["delegation"]["id"],
    )
    await call.until(lambda: len(call.transcripts("assistant")) > 1)
    last = shown.times[-1]
    assert last["answer_ms"] >= held["first_audio_ms"] + 2000
    assert last == {**held, "answer_ms": last["answer_ms"]}


@pytest.mark.asyncio
async def test_a_normal_talk_shows_no_times(call, fakes, shown):  # noqa: F811
    await _asks(call, fakes)
    assert call.engine.timings.turns[0].first_audio_ms is not None
    assert shown.times == []
