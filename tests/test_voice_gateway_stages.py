"""What the cascade sends to the servers of its three stages, and what happens when one fails;
knowledge-base/knowledge/features/browser_live_talk.md §4.11 (WP7).

The first part is a record: ``test_voice_gateway_stages_record.json`` holds the
requests of 24 December 2026, taken before a stage could name its format
(``api``). A profile without ``api`` must go on sending exactly those. Runs in
the gateway's voice venv like ``test_voice_gateway_cascade.py``, whose caller,
port and energy detector it uses.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import wave
from io import BytesIO
from pathlib import Path

import pytest
import pytest_asyncio

from tests._voice_venv import need_pipecat

need_pipecat()

from aiohttp import web  # noqa: E402

from tests import test_voice_gateway_cascade as cascade  # noqa: E402
from tests.test_voice_gateway_cascade import Call, tone  # noqa: E402

from voice_gateway.engines.cascade.clauses import sentences  # noqa: E402
from voice_gateway.engines.cascade.prompt import (  # noqa: E402
    delegate_schema,
    system_prompt,
)
from voice_gateway.engines.cascade.services import PHRASES  # noqa: E402
from voice_gateway.engines.cascade.settings import (  # noqa: E402
    FAILED_TALK,
    FAILED_TURN,
)

RECORD = Path(__file__).with_name("test_voice_gateway_stages_record.json")
#: What the engine prepares for a failure, besides what the record holds.
PREPARED = {
    "Das habe ich gerade nicht verstanden, bitte noch einmal.",
    "Entschuldigung, es gibt eine Störung.",
    "Bitte versuchen Sie es später noch einmal.",
    "Sorry, I didn't catch that, please say it again.",
    "Sorry, there is a technical problem.",
    "Please try again later.",
}


class Recorder(cascade.Fakes):
    """The cascade tests' servers, keeping every request as it came in."""

    def __init__(self):
        super().__init__()
        self.seen: dict[str, list[dict]] = {"stt": [], "llm": [], "tts": []}

    async def keep(self, stage: str, request: web.Request) -> bytes:
        body = await request.read()
        self.seen[stage].append(
            {
                "request": f"{request.method} {request.path_qs}",
                "headers": [[k.decode(), v.decode()] for k, v in request.raw_headers],
                "body": body,
            }
        )
        return body

    async def transcriptions(self, request):
        await self.keep("stt", request)
        self.stt_calls += 1
        return web.json_response({"text": self.stt_texts.pop(0)})

    async def completions(self, request):
        await self.keep("llm", request)
        return await super().completions(request)

    async def speech(self, request):
        body = json.loads(await self.keep("tts", request))
        self.tts_inputs.append(body["input"])
        pcm = tone(len(body["input"]) * 0.01, rate=24_000)
        if body["response_format"] == "pcm":
            return web.Response(body=pcm, content_type="audio/pcm")
        out = BytesIO()
        with wave.open(out, "wb") as wav:
            wav.setnchannels(1)
            wav.setsampwidth(2)
            wav.setframerate(24_000)
            wav.writeframes(pcm)
        return web.Response(body=out.getvalue(), content_type="audio/wav")


def _headers(headers: list) -> list:
    """Without what differs per run or machine (address, length, versions)."""
    out = []
    for name, value in headers:
        lower = name.lower()
        if lower in {"host", "content-length"}:
            continue
        if lower == "accept-encoding" or re.fullmatch(
            r"x-stainless-(package-version|runtime-version|os|arch)", lower
        ):
            value = "*"
        elif lower == "user-agent":
            value = re.sub(r"\d+(\.\d+)+\S*", "*", value)
        elif lower == "content-type":
            value = re.sub(r"boundary=\S+", "boundary=*", value)
        out.append([name, value])
    return out


def _form(request: dict) -> str:
    """A multipart body with its boundary and its sound named, else as sent."""
    header = next(v for k, v in request["headers"] if k.lower() == "content-type")
    boundary = header.split("boundary=")[1].strip('"').encode()
    parts = request["body"].split(b"--" + boundary)
    for index, part in enumerate(parts):
        head, found, sound = part.partition(b"\r\n\r\n")
        if found and sound.startswith(b"RIFF"):
            with wave.open(BytesIO(sound[:-2])) as wav:
                assert wav.getnframes() > 8_000  # the caller's second of speech
                kind = f"{wav.getframerate()}/{wav.getnchannels()}/{wav.getsampwidth()}"
            parts[index] = head + found + f"<wav {kind}>\r\n".encode()
    return b"--*".join(parts).decode()


def _record(fakes: Recorder, prompt: str) -> dict:
    """The requests as the record keeps them. The engine's own rules and the
    tool's texts are named, not copied: they are no part of a format."""
    schema = delegate_schema()
    texts = {
        prompt: "<system prompt>",
        schema["description"]: "<delegate>",
        schema["properties"]["request"]["description"]: "<request>",
    }
    out: dict = {}
    for stage, requests in fakes.seen.items():
        out[stage] = []
        for request in requests:
            body = _form(request) if stage == "stt" else request["body"].decode()
            for text, name in texts.items():
                # Without the quotes: Pipecat adds a paragraph to the prompt.
                body = body.replace(json.dumps(text, ensure_ascii=False)[1:-1], name)
            if stage == "tts" and json.loads(body)["input"] in PREPARED:
                continue
            out[stage].append(
                {
                    "request": request["request"],
                    "headers": _headers(request["headers"]),
                    "body": body,
                }
            )
    return out


async def _talk(call: Call, fakes: Recorder, lines: dict) -> None:
    """A greeting, a fact, a request that is handed on and answered, a note."""
    await call.accept()
    try:
        await call.append(
            "instructions",
            f'Greet the caller now with exactly these words, then listen: "{lines["greeting"]}"',
        )
        await call.until(lambda: fakes.prewarms and call.transcripts("assistant"))
        await call.until(lambda: set(lines["phrases"]) <= set(fakes.tts_inputs))
        await call.quiet()
        for question, replies in lines["turns"]:
            fakes.stt_texts, fakes.llm_replies = [question], list(replies)
            asked = len(fakes.llm_requests)
            call.port.say(tone(1.0))
            await call.until(lambda n=asked: len(fakes.llm_requests) > n)
            await call.quiet()
        ids = cascade.delegation_ids(call)
        fakes.llm_replies = [lines["answered"], lines["noted"]]
        await call.append("commentary", lines["answer"], ids[0])
        await call.until(lambda: not fakes.llm_replies[1:])
        await call.quiet()
        await call.append("thinking", lines["thought"])
        await call.append("commentary", lines["news"])
        await call.until(lambda: not fakes.llm_replies)
        await call.quiet()
    finally:
        await call.close()


GERMAN = {
    "greeting": "Guten Tag, hier ist das Hotel. Was kann ich für Sie tun?",
    "phrases": ["Einen Moment, ich schaue nach.", "Einen Moment, ich frage nach."],
    "turns": [
        ("Ab wann kann ich einchecken?", ["Ab fünfzehn Uhr. Gern auch später."]),
        ("Ist am Freitag „eins“ frei?", [("delegate", "Doppelzimmer am Freitag?")]),
    ],
    "answer": "Freitag frei, 129 Euro.",
    "answered": "Ja, für 129 Euro.",
    "thought": "Der Anrufer ist Stammgast.",
    "news": "Ein Kollege ruft zurück.",
    "noted": "Ein Kollege ruft Sie zurück.",
}
ENGLISH = {
    "greeting": "Hello, this is the workshop. How can I help?",
    "phrases": ["One moment.", "One moment, I'll check.", "One moment, I'll ask."],
    "turns": [
        ("When do you open?", ["We open at eight."]),
        ("Is my bike ready?", [("delegate", "Bike ready?", "Let me check.")]),
    ],
    "answer": "Ready since noon.",
    "answered": "Yes, it is ready.",
    "thought": "A regular customer.",
    "news": "A colleague will call back.",
    "noted": "A colleague will call you back.",
}


def _german(base: str, tmp_path: Path) -> dict:
    """As small as a profile can be: every default stands in the requests."""
    return {
        "stt": {"base_url": base, "model": "stt-model"},
        "llm": {"base_url": base, "model": "llm-model"},
        "tts": {"base_url": base, "model": "tts-model", "voice": "speaker-1"},
        "hold_after_secs": 0,
    }


def _english(base: str, tmp_path: Path) -> dict:
    """Every setting a stage had, WAV instead of PCM."""
    keys = {}
    for stage in ("stt", "llm", "tts"):
        keys[stage] = tmp_path / stage
        keys[stage].write_text(f"{stage}-key\n")
    return {
        "language": "en",
        "prompt": "Never name a price.",
        "stt": {
            "base_url": base + "/",
            "model": "stt-model",
            "api_key_file": str(keys["stt"]),
            "prompt": "Bottom bracket, derailleur",
            "extra_body": {"vad_filter": True, "beam_size": 5, "hotwords": "bike"},
        },
        "llm": {
            "base_url": base,
            "model": "llm-model",
            "api_key_file": str(keys["llm"]),
            "temperature": 0.75,
            "max_tokens": 120,
            "note_role": "user",
            "extra_body": {
                "cache_prompt": True,
                "chat_template_kwargs": {"enable_thinking": False},
            },
        },
        "tts": {
            "base_url": base,
            "model": "tts-model",
            "api_key_file": str(keys["tts"]),
            "voice": "speaker-1",
            "voices": {"marin": "speaker-2"},
            "response_format": "wav",
            "speed": 1.1,
            "clause_chars": 0,
            "extra_body": {"instructions": "warm", "stream": True},
        },
        "hold_after_secs": 0,
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["german", "english"])
async def test_a_profile_without_api_sends_what_it_always_sent(name, tmp_path):
    PHRASES.clear()
    fakes = Recorder()
    base = await fakes.start()
    try:
        raw = {"german": _german, "english": _english}[name](base, tmp_path)
        call = Call(fakes, base, **raw)
        lines = {"german": GERMAN, "english": ENGLISH}[name]
        await _talk(call, fakes, lines)
    finally:
        await asyncio.wait_for(fakes.runner.cleanup(), 10)
    prompt = system_prompt(
        cascade.INSTRUCTIONS, call.settings.language, call.settings.prompt
    )
    seen = _record(fakes, prompt)
    if os.environ.get("RECORD_STAGE_REQUESTS"):
        record = json.loads(RECORD.read_text()) if RECORD.exists() else {}
        record[name] = seen
        RECORD.write_text(json.dumps(record, ensure_ascii=False, indent=1) + "\n")
    expected = json.loads(RECORD.read_text())[name]
    for stage in ("stt", "llm", "tts"):
        assert seen[stage] == expected[stage]
    # The record holds a whole talk: both turns, the prewarm, the request that
    # was handed on, its answer and the note, and each sentence of the voice.
    assert [len(seen[s]) for s in ("stt", "llm")] == [2, 5]
    assert len(seen["tts"]) == {"german": 8, "english": 9}[name]


# -- a stage fails -----------------------------------------------------------

#: What a sentence sounds like: the fake voice says each kind at its own
#: pitch, so a test hears at the port what was said.
REPLY, SORRY, GOODBYE, GOODBYE_2 = 330, 500, 620, 760
PITCH = dict(
    zip(
        [*sentences(FAILED_TURN["de"]), *sentences(FAILED_TALK["de"])],
        (SORRY, GOODBYE, GOODBYE_2),
        strict=True,
    )
)
KEY = "sk-the-secret-key"
#: What a provider writes into its error: free text and the key it was sent.
PROVIDER_TEXT = f"PROVIDER-TEXT for key {KEY}"
MS_PER_CHAR = 20


def heard(port) -> list[tuple[int, int]]:
    """The sound at the audio port as runs of (pitch, milliseconds)."""
    step = 3200  # 100 ms of 16 kHz PCM16: a pitch to within 10 Hz
    runs: list[list[int]] = []
    pcm = bytes(port.heard)
    for at in range(0, len(pcm) - step + 1, step):
        window = pcm[at : at + step]
        if cascade.audioop.rms(window, 2) < 2_000:
            pitch = 0
        else:
            pitch = cascade.audioop.cross(window, 2) * 5
        if runs and abs(runs[-1][0] - pitch) <= 15:
            runs[-1][1] += 100
        else:
            runs.append([pitch, 100])
    # A window over the edge of two sounds has a pitch of neither.
    return [(pitch, ms) for pitch, ms in runs if pitch and ms > 100]


def pitches(port) -> list[int]:
    out: list[int] = []
    for pitch, _ in heard(port):
        kind = min((REPLY, SORRY, GOODBYE, GOODBYE_2), key=lambda p: abs(p - pitch))
        assert abs(kind - pitch) <= 15, heard(port)
        if out[-1:] != [kind]:
            out.append(kind)
    return out


class Faults(cascade.Fakes):
    """The three servers, each failing on demand."""

    def __init__(self):
        super().__init__()
        #: Per stage how its next requests go wrong, one after the other; the
        #: last one stays when it is in ``always``.
        self.faults: dict[str, list] = {"stt": [], "llm": [], "tts": []}
        self.always: dict[str, object] = {}
        self.over = asyncio.Event()

    def fault(self, stage: str):
        if self.faults[stage]:
            return self.faults[stage].pop(0)
        return self.always.get(stage)

    async def fail(self, stage: str, kind, request) -> web.StreamResponse:
        error = {"message": PROVIDER_TEXT, "code": "some_code"}
        if isinstance(kind, int):
            return web.json_response({"error": error}, status=kind)
        if kind == "no money":
            error["code"] = "insufficient_quota"
            return web.json_response({"error": error}, status=429)
        if kind == "no answer":
            await asyncio.wait_for(self.over.wait(), 30)
            return web.Response(status=500)
        if kind == "gone":
            request.transport.close()
            return web.Response()
        if kind == "text":
            return web.json_response({"error": error})
        kinds = {
            "stt": "application/json",
            "llm": "text/event-stream",
            "tts": "audio/pcm",
        }
        if kind == "empty":
            return web.Response(content_type=kinds[stage])
        assert kind == "cut"
        response = web.StreamResponse(headers={"Content-Type": kinds[stage]})
        await response.prepare(request)
        if stage == "stt":
            await response.write(b'{"text": "Ab wa')
        elif stage == "llm":
            delta = {"role": "assistant", "content": "Einen "}
            chunk = {
                "id": "c",
                "object": "chat.completion.chunk",
                "created": 0,
                "model": "llm-model",
                "choices": [{"index": 0, "delta": delta, "finish_reason": None}],
            }
            await response.write(f"data: {json.dumps(chunk)}\n\n".encode())
        else:
            await response.write(tone(0.4, rate=24_000, freq=REPLY))
        await asyncio.sleep(0.1)
        request.transport.close()
        return response

    async def transcriptions(self, request):
        if kind := self.fault("stt"):
            await request.read()
            self.stt_calls += 1
            return await self.fail("stt", kind, request)
        return await super().transcriptions(request)

    async def completions(self, request):
        body = await request.json()
        if body.get("stream") and (kind := self.fault("llm")):
            self.llm_requests.append(body)
            return await self.fail("llm", kind, request)
        if not body.get("stream") and self.always.get("llm"):
            return await self.fail("llm", self.always["llm"], request)
        return await super().completions(request)

    async def speech(self, request):
        text = (await request.json())["input"]
        prepared = text in PITCH or text.startswith("Einen Moment, ich")
        if prepared:
            self.prepared_requests += 1
            kind = self.always.get("tts")
        else:
            self.tts_inputs.append(text)
            kind = self.fault("tts")
        if kind:
            return await self.fail("tts", kind, request)
        pcm = tone(
            len(text) * MS_PER_CHAR / 1000, rate=24_000, freq=PITCH.get(text, REPLY)
        )
        return web.Response(body=pcm, content_type="audio/pcm")


class Talk(Call):
    """A call with short time limits and a key on every stage."""

    def __init__(self, fakes: Faults, tmp_path: Path, **overrides):
        key = tmp_path / "key"
        key.write_text(KEY + "\n")
        stages = {
            stage: {
                "base_url": fakes.base,
                "model": f"{stage}-model",
                "api_key_file": str(key),
                "timeout_secs": 1,
                **overrides.pop(stage, {}),
            }
            for stage in ("stt", "llm", "tts")
        }
        stages["tts"].setdefault("voice", "speaker-1")
        super().__init__(fakes, fakes.base, **stages, **overrides)

    def errors(self) -> list[tuple[str, str]]:
        return [
            (e["error"]["code"], e["error"]["message"])
            for e in self.events
            if e["type"] == "error"
        ]

    async def greet(self) -> None:
        """The greeting is said and the two sentences are prepared."""
        await self.append("instructions", cascade.GREETING)
        words = [*sentences(FAILED_TURN["de"]), *sentences(FAILED_TALK["de"])]
        await self.until(lambda: self.engine._tts and self.engine._tts.has(words))
        await self.quiet(0.4)
        self.port.heard.clear()

    async def ask(self, question: str = "Ab wann kann ich einchecken?") -> None:
        self.fakes.stt_texts = [question]
        self.port.say(tone(0.8))

    async def closed(self, timeout: float = 10.0) -> str:
        await asyncio.wait_for(self.session.closed.wait(), timeout)
        await self.until(lambda: self.index("session.closed") >= 0)
        return self.session.close_reason


@pytest_asyncio.fixture
async def faults():
    PHRASES.clear()
    fakes = Faults()
    fakes.base = await fakes.start()
    yield fakes
    fakes.over.set()
    await asyncio.wait_for(fakes.runner.cleanup(), 10)


@pytest_asyncio.fixture
async def talk(faults, tmp_path):
    talk = Talk(faults, tmp_path)
    await talk.accept()
    yield talk
    await asyncio.wait_for(talk.close(), 10)


NAMES = {"stt": "recognition", "llm": "talking model", "tts": "speech"}
STAGES = list(NAMES)


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", STAGES)
@pytest.mark.parametrize("kind", [401, 403, 404, "no money"])
async def test_a_failure_no_second_try_can_help_ends_the_talk(
    talk, faults, stage, kind
):
    await talk.greet()
    faults.always[stage] = kind
    started = asyncio.get_running_loop().time()
    await talk.ask()
    assert await talk.closed() == "voice_failed"
    status = 429 if kind == "no money" else kind
    assert talk.errors() == [("voice_failed", f"{NAMES[stage]}: {status}")]
    assert talk.events[-1]["type"] == "session.closed"
    # The voice says once that the talk is over, whichever stage is gone.
    assert pitches(talk.port) == [GOODBYE, GOODBYE_2]
    assert asyncio.get_running_loop().time() - started < 6


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", STAGES)
async def test_the_same_stage_failing_twice_in_a_row_ends_the_talk(talk, faults, stage):
    await talk.greet()
    faults.always[stage] = 500
    await talk.ask()
    await talk.until(talk.errors)
    await talk.quiet()
    assert talk.errors() == [("stage_failed", f"{NAMES[stage]}: 500")]
    assert pitches(talk.port) == [SORRY]
    await talk.ask()
    assert await talk.closed() == "voice_failed"
    assert talk.errors()[1:] == [("voice_failed", f"{NAMES[stage]}: 500")]
    assert pitches(talk.port) == [SORRY, GOODBYE, GOODBYE_2]


@pytest.mark.asyncio
async def test_a_voice_that_never_spoke_ends_the_talk_in_silence(faults, tmp_path):
    faults.always["tts"] = 401
    talk = Talk(faults, tmp_path)
    await talk.accept()
    try:
        started = asyncio.get_running_loop().time()
        await talk.append("instructions", cascade.GREETING)
        assert await talk.closed() == "voice_failed"
        assert asyncio.get_running_loop().time() - started < 2
        assert talk.errors() == [("voice_failed", "speech: 401")]
        assert heard(talk.port) == [] and talk.transcripts("assistant") == []
    finally:
        await asyncio.wait_for(talk.close(), 10)
