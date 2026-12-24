"""One look at each server of a voice; browser_live_talk.md §4.11 step 3.

Runs in the gateway's voice venv: the requests are those of the real services,
sent to servers that work, refuse or hang (``test_voice_gateway_pipeline.py``).
"""

from __future__ import annotations

import asyncio
import io
import json
import wave

import pytest
import pytest_asyncio
from aiohttp import web

from tests._voice_venv import need_pipecat

need_pipecat()

from tests import test_voice_gateway_pipeline as pipeline  # noqa: E402
from tests.test_voice_gateway_pipeline import house  # noqa: E402
from tests.test_voice_gateway_push import PUSH  # noqa: E402
from tests.test_voice_gateway_written import SESSION  # noqa: E402

from voice_gateway.engines.cascade import (  # noqa: E402
    CascadeFactory,
    parse_settings,
    quick,
    services,
)

SENTENCE, REQUEST = quick.SENTENCE["de"], quick.REQUEST["de"]
#: What the recognition makes of it: its own spelling of a word, and a mark.
READ = "guten Tag können Sie mich gut verstehn 47"
WORKS = [("speak", True), ("hear", True), ("answer", True), ("hand_over", True)]


class Providers(pipeline.Providers):
    """Servers of which some fail, with the sound the recognition got."""

    def __init__(self):
        super().__init__()
        #: Per stage: status and body, or "hangs" or "text".
        self.fails: dict[str, object] = {}
        self.sounds: list[tuple] = []

    async def _failure(self, stage: str, request: web.Request):
        kind = self.fails.get(stage)
        if kind == "hangs":
            await asyncio.sleep(30)
        if kind == "text":
            return web.json_response({"note": "key sk-47"})
        if kind:
            status, body = kind
            return web.json_response(body, status=status)
        return None

    async def stt(self, request):
        sent = (await request.post())["file"].file.read()
        with wave.open(io.BytesIO(sent)) as sound:
            pcm = sound.readframes(sound.getnframes())
            self.sounds.append((sound.getframerate(), sound.getnchannels(), pcm))
        return await self._failure("stt", request) or await super().stt(request)

    async def llm(self, request):
        return await self._failure("llm", request) or await super().llm(request)

    async def tts(self, request):
        failure = await self._failure("tts", request)
        if failure is not None:
            self.keep("tts", request, json=await request.json())
        return failure or await super().tts(request)


@pytest_asyncio.fixture
async def home(monkeypatch):
    monkeypatch.setattr(pipeline, "Providers", Providers)
    async with house(monkeypatch) as at:
        push, providers = await at.voice(PUSH)
        for stage in ("stt", "llm", "tts"):
            push[stage]["timeout_secs"] = 0.5
        at.push, at.models = push, providers
        providers.questions = [READ] * 3
        providers.replies = ["Ja, sehr gut.", ("delegate", "Paket für Weber?")] * 2
        yield at


async def check(home, **session) -> list[dict]:
    body = {
        "mode": "quick",
        "session": {**SESSION, **session},
        "pipeline": home.push,
    }
    async with home.api.post("/v1/live/tests", json=body) as response:
        assert response.status == 200, await response.text()
        return [json.loads(line) async for line in response.content]


def results(lines: list[dict]) -> list[tuple]:
    return [
        (line["step"], line.get("kind") or line["right"])
        for line in lines
        if line["type"] == "step"
    ]


def pitch(pcm: bytes, rate: int) -> float:
    samples = memoryview(pcm).cast("h")
    ups = sum(a < 0 <= b for a, b in zip(samples, samples[1:], strict=False))
    return ups * rate / len(samples)


@pytest.mark.asyncio
async def test_each_server_is_asked_once_for_what_it_is_there_for(home):
    first, speak, hear, answer, hand_over, last = await check(home)
    assert first["mode"] == "quick" and first["steps"] == [step for step, _ in WORKS]
    assert first["not_tested"] == ["microphone", "situations", "sound"]
    assert results([speak, hear, answer, hand_over]) == WORKS
    stages = [line["stage"] for line in (speak, hear, answer, hand_over)]
    assert stages == ["tts", "stt", "llm", "llm"]

    assert home.models.said() == [SENTENCE] == [speak["said"]]
    # The recognition reads the voice's own sound, whole and at its speed.
    [(rate, channels, pcm)] = home.models.sounds
    assert (rate, channels) == (16_000, 1)
    seconds = len(pcm) / 32_000
    own_pitch = home.models.pitch_of(home.models.seen["tts"][0]["json"])
    assert seconds == pytest.approx(len(SENTENCE) * 0.02, abs=0.03)
    assert speak["sound_s"] == round(seconds, 1)
    assert pitch(pcm, rate) == pytest.approx(own_pitch, rel=0.03)
    assert hear["heard"] == READ

    warm_up, asked, request = [r["json"]["messages"] for r in home.models.seen["llm"]]
    assert asked[-1] == {"role": "user", "content": READ} and answer["asked"] == READ
    assert request[-1] == {"role": "user", "content": REQUEST}
    assert SESSION["instructions"] in asked[0]["content"]
    assert answer["said"] == "Ja, sehr gut."
    assert hand_over["got"] == "handed_over"
    assert hand_over["request"] == "Paket für Weber?"
    assert all(0 <= line["seconds"] < 1 for line in (speak, hear, answer, hand_over))
    assert last["reason"] == "done" and last["requests"] == 3
    assert last["usage"]["completion_tokens"] == 27
    assert home.gateway.sessions == {} and home.gateway.tryouts.running is None


REFUSED = {"error": {"code": "invalid_api_key", "message": "no such key: sk-47"}}
SPENT = {"detail": {"status": "quota_exceeded", "message": "sk-47"}}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fails", "kinds"),
    [
        (
            {"tts": (401, REFUSED)},
            {"speak": "key_refused", "hear": "no_sound"},
        ),
        ({"tts": (401, SPENT)}, {"speak": "no_balance", "hear": "no_sound"}),
        ({"tts": "text"}, {"speak": "not_audio", "hear": "no_sound"}),
        ({"tts": "hangs"}, {"speak": "no_answer", "hear": "no_sound"}),
        ({"stt": (401, REFUSED)}, {"hear": "key_refused"}),
        ({"stt": (503, {})}, {"hear": "server_error"}),
        ({"stt": "text"}, {"hear": "unreadable"}),
        ({"stt": "hangs"}, {"hear": "no_answer"}),
        (
            {"llm": (401, REFUSED)},
            {"answer": "key_refused", "hand_over": "no_model"},
        ),
        ({"llm": (404, {})}, {"answer": "not_found", "hand_over": "no_model"}),
        ({"llm": "hangs"}, {"answer": "no_answer", "hand_over": "no_model"}),
    ],
)
async def test_a_failure_is_told_at_its_step_and_the_others_go_on(
    home, monkeypatch, fails, kinds
):
    monkeypatch.setattr(quick, "READ_SECS", 0.3)
    home.models.fails = fails
    lines = await check(home)
    assert results(lines) == [(step, kinds.get(step, ok)) for step, ok in WORKS]
    assert lines[-1]["reason"] == "done"
    assert lines[-1]["seconds"] < 5  # a server that hangs holds nobody up
    failed = next(line for line in lines[1:] if line.get("kind"))
    assert failed["right"] is None and failed["error"]
    assert "sk-47" not in json.dumps(lines)
    if "stt" in fails or "tts" in fails:  # it is asked what the voice said
        assert lines[3]["asked"] == SENTENCE


@pytest.mark.asyncio
async def test_a_server_that_is_not_there(home):
    home.push["tts"]["base_url"] = "http://127.0.0.1:9/v1"
    assert results(await check(home))[0] == ("speak", "not_reached")


@pytest.mark.asyncio
async def test_no_store_makes_a_wrong_key_look_healthy(home, monkeypatch):
    """The gateway keeps short phrases for all its talks. The sentence is asked
    for each time and never kept, and one that is there is not taken."""
    assert results(await check(home)) == WORKS
    kept = []
    monkeypatch.setattr(services.PHRASES, "get", lambda key: b"\1\0" * 16_000)
    monkeypatch.setattr(services.PHRASES, "put", lambda *what: kept.append(what))
    home.models.fails = {"tts": (401, REFUSED)}
    lines = await check(home)
    assert results(lines)[0] == ("speak", "key_refused")
    assert lines[1]["error"] == "the server refused the key (401)"
    assert home.models.said() == [SENTENCE] * 2 and kept == []


@pytest.mark.asyncio
async def test_an_answer_that_is_there_and_wrong(home):
    """Another language in the ear, and a model that never hands over."""
    home.models.questions = ["Oh dear, cannot is me good for steam"]
    home.models.replies = ["Ja.", "Das Paket ist angekommen."]
    lines = await check(home)
    assert results(lines) == [
        ("speak", True),
        ("hear", False),
        ("answer", True),
        ("hand_over", False),
    ]
    assert lines[2]["heard"].startswith("Oh dear")
    assert (lines[4]["got"], lines[4]["said"]) == (
        "answered",
        "Das Paket ist angekommen.",
    )


@pytest.mark.asyncio
async def test_a_model_that_only_says_it_checks_is_told(home):
    home.models.replies = ["Ja.", "Das weiß ich nicht. Einen Moment, ich schaue nach."]
    lines = await check(home)
    assert results(lines)[-1] == ("hand_over", True)
    assert (lines[4]["got"], lines[4]["repaired"]) == ("handed_over", True)
    assert lines[4]["request"] == REQUEST


@pytest.mark.asyncio
async def test_an_installed_voice_speaks_as_the_one_that_was_chosen(home):
    base = home.push["llm"]["base_url"]
    stages = {
        "stt": {"base_url": base, "model": "ear"},
        "llm": {"base_url": base, "model": "talker"},
        "tts": {
            "base_url": base,
            "model": "voice",
            "voice": "speaker-1",
            "voices": {"anna": "speaker-47"},
        },
    }
    home.gateway.engines["desk"] = CascadeFactory(parse_settings("desk", stages))
    session = {**SESSION, "model": "desk"}
    for chosen in ("anna", "somebody"):
        body = {
            "mode": "quick",
            "session": {**session, "audio": {"output": {"voice": chosen}}},
        }
        async with home.api.post("/v1/live/tests", json=body) as response:
            lines = [json.loads(line) async for line in response.content]
        assert results(lines) == WORKS
    voices = [r["json"]["voice"] for r in home.models.seen["tts"]]
    assert voices == ["speaker-47", "speaker-1"]


@pytest.mark.asyncio
async def test_silence_is_heard_as_nothing(home):
    home.models.questions = ["Vielen Dank fürs Zuschauen!"]  # Whisper's own
    lines = await check(home)
    assert (lines[2]["right"], lines[2]["heard"]) == (False, "")
