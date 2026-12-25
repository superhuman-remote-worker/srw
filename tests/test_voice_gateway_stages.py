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
import logging
import os
import re
import wave
from contextlib import asynccontextmanager
from io import BytesIO
from pathlib import Path

import pytest
import pytest_asyncio

from tests._voice_venv import need_pipecat

need_pipecat()

from aiohttp import web  # noqa: E402
from loguru import logger as pipecat_logger  # noqa: E402
from pipecat.frames.frames import InterruptionWorkerFrame  # noqa: E402
from pipecat.processors.frame_processor import FrameDirection  # noqa: E402

from tests import test_voice_gateway_cascade as cascade  # noqa: E402
from tests.test_voice_gateway_cascade import Call, tone  # noqa: E402

from voice_gateway.engines.cascade.clauses import sentences  # noqa: E402
from voice_gateway.engines.cascade.prompt import (  # noqa: E402
    delegate_schema,
    system_prompt,
)
from voice_gateway.engines.cascade.services import (  # noqa: E402
    PHRASES,
    PhraseCache,
    voice_identity,
)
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
        return web.Response(body=as_wav(pcm, 24_000), content_type="audio/wav")


def as_wav(pcm: bytes, rate: int) -> bytes:
    out = BytesIO()
    with wave.open(out, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(rate)
        wav.writeframes(pcm)
    return out.getvalue()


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

    async def start(self) -> str:
        app = web.Application()
        app.router.add_post("/v1/audio/transcriptions", self.transcriptions)
        app.router.add_post("/v1/chat/completions", self.completions)
        app.router.add_post("/v1/audio/speech", self.speech)
        app.router.add_post("/v1/speech-to-text", self.elevenlabs_transcription)
        app.router.add_post("/v1/text-to-speech/{voice}/stream", self.elevenlabs)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0)
        await site.start()
        return f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}/v1"

    async def fail(self, stage: str, kind, request) -> web.StreamResponse:
        error = {"message": PROVIDER_TEXT, "code": "some_code"}
        where = "detail" if "xi-api-key" in request.headers else "error"
        if isinstance(kind, int):
            return web.json_response({where: error}, status=kind)
        if kind == "no money":
            error["code"] = "insufficient_quota"
            return web.json_response({where: error}, status=429)
        if kind == "no answer":
            await asyncio.wait_for(self.over.wait(), 30)
            return web.Response(status=500)
        if kind == "gone":
            request.transport.close()
            return web.Response()
        if kind == "text":
            return web.json_response({where: error})
        if kind == "ran out":  # a model that thought until its tokens were used
            choice = {"index": 0, "delta": {"content": ""}, "finish_reason": "length"}
            chunk = {"id": "c", "object": "chat.completion.chunk", "created": 0}
            chunk |= {"model": "llm-model", "choices": [choice]}
            return web.Response(
                text=f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n",
                content_type="text/event-stream",
            )
        kinds = {
            "stt": "application/json",
            "llm": "text/event-stream",
            "tts": "audio/pcm",
        }
        if kind == "empty":
            return web.Response(content_type=kinds[stage])
        assert kind in {"cut", "stuck"}  # it begins, then breaks or waits
        response = web.StreamResponse(headers={"Content-Type": kinds[stage]})
        await response.prepare(request)
        if stage == "stt":
            await response.write(b'{"text": "Ab wa')
        elif stage == "llm":
            delta = {"role": "assistant", "content": "Einen Augenblick bitte "}
            chunk = {
                "id": "c",
                "object": "chat.completion.chunk",
                "created": 0,
                "model": "llm-model",
                "choices": [{"index": 0, "delta": delta, "finish_reason": None}],
            }
            await response.write(f"data: {json.dumps(chunk)}\n\n".encode())
        else:
            asked = request.query.get("output_format", "pcm_24000")
            rate = int(asked.removeprefix("pcm_"))
            await response.write(tone(0.4, rate=rate, freq=REPLY))
        if kind == "stuck":
            await asyncio.wait_for(self.over.wait(), 30)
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
        body = await request.json()
        rate = body.get("rate", 24_000)
        return await self.say(request, body["input"], rate, body["response_format"])

    async def say(self, request, text: str, rate: int, wrapped: str = "pcm"):
        if text in PITCH or text.startswith("Einen Moment, ich"):
            self.prepared_requests += 1
            kind = self.always.get("tts")
        else:
            self.tts_inputs.append(text)
            kind = self.fault("tts")
        if kind:
            return await self.fail("tts", kind, request)
        pcm = tone(
            len(text) * MS_PER_CHAR / 1000, rate=rate, freq=PITCH.get(text, REPLY)
        )
        if wrapped == "wav":
            return web.Response(body=as_wav(pcm, rate), content_type="audio/wav")
        return web.Response(body=pcm, content_type="audio/pcm")

    async def elevenlabs(self, request):
        assert "Authorization" not in request.headers
        body = await request.json()
        self.elevenlabs_requests.append(
            (request.path_qs, request.headers.get("xi-api-key"), body)
        )
        rate = int(request.query["output_format"].removeprefix("pcm_"))
        return await self.say(request, body["text"], rate)

    async def elevenlabs_transcription(self, request):
        assert "Authorization" not in request.headers
        self.stt_calls += 1
        if kind := self.fault("stt"):
            await request.read()
            return await self.fail("stt", kind, request)
        form = await request.post()
        fields = [(k, v) for k, v in form.items() if k != "file"]
        with wave.open(form["file"].file, "rb") as sound:
            seconds = sound.getnframes() / sound.getframerate()
        self.elevenlabs_requests.append(
            (request.path_qs, request.headers.get("xi-api-key"), fields)
        )
        assert seconds >= 0.8
        return web.json_response(
            {"language_code": "deu", "text": self.stt_texts.pop(0), "words": []}
        )


def cascade_turn() -> dict:
    """The turn settings of the cascade tests' calls."""
    return {
        "smart_turn": False,
        "speech_timeout_secs": 0.2,
        "vad_start_secs": 0.1,
        "vad_stop_secs": 0.2,
        "vad_min_volume": 0.0,
    }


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


@asynccontextmanager
async def talking(faults: Faults, tmp_path: Path, **overrides):
    """A talk on the line. Whatever happens in it, neither the key nor a
    provider's own text is in the events or in any log."""
    talk = Talk(faults, tmp_path, **overrides)
    logs: list[str] = []
    collect = logging.Handler(logging.INFO)
    collect.emit = lambda record: logs.append(collect.format(record))
    root, level = logging.getLogger(), logging.getLogger().level
    root.addHandler(collect)
    root.setLevel(logging.INFO)
    await talk.accept()
    sink = pipecat_logger.add(lambda message: logs.append(str(message)), level="INFO")
    talk.logs = logs
    try:
        yield talk
    finally:
        await asyncio.wait_for(talk.close(), 10)
        pipecat_logger.remove(sink)
        root.removeHandler(collect)
        root.setLevel(level)
    told = "\n".join([*logs, json.dumps(talk.events)])
    assert KEY not in told and "PROVIDER-TEXT" not in told


@pytest_asyncio.fixture
async def talk(faults, tmp_path):
    async with talking(faults, tmp_path) as talk:
        yield talk


NAMES = {"stt": "recognition", "llm": "talking model", "tts": "speech"}
STAGES = list(NAMES)
#: Each stage in each of its formats.
FORMATS = [
    ("stt", "openai-transcriptions"),
    ("stt", "elevenlabs"),
    ("llm", "openai-chat"),
    ("tts", "openai-speech"),
    ("tts", "elevenlabs"),
]


async def side_by_side(tmp_path: Path, check, cases: list, overrides) -> None:
    """One check for several cases at the same time, because a talk takes its
    time: each with a talk and servers of its own. ``overrides(case)`` is the
    talk's profile."""
    PHRASES.clear()

    async def one(number, case):
        fakes = Faults()
        fakes.base = await fakes.start()
        folder = tmp_path / str(number)
        folder.mkdir()
        try:
            async with talking(fakes, folder, **overrides(case)) as talk:
                await check(talk, fakes, case)
        except Exception as exc:
            exc.add_note(f"case: {case}")
            raise
        finally:
            fakes.over.set()
            await asyncio.wait_for(fakes.runner.cleanup(), 10)

    async with asyncio.TaskGroup() as group:
        for number, case in enumerate(cases):
            group.create_task(one(number, case))


async def on_every_stage(tmp_path: Path, check) -> None:
    async def of_stage(talk, faults, case):
        await check(talk, faults, case[0])

    await side_by_side(
        tmp_path, of_stage, FORMATS, lambda case: {case[0]: {"api": case[1]}}
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", [401, 403, 404, "no money"])
async def test_a_failure_no_second_try_can_help_ends_the_talk(tmp_path, kind):
    async def check(talk, faults, stage):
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

    await on_every_stage(tmp_path, check)


@pytest.mark.asyncio
async def test_the_same_stage_failing_twice_in_a_row_ends_the_talk(tmp_path):
    async def check(talk, faults, stage):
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

    await on_every_stage(tmp_path, check)


@pytest.mark.asyncio
async def test_a_voice_that_never_spoke_ends_the_talk_in_silence(faults, tmp_path):
    faults.always["tts"] = 401
    async with talking(faults, tmp_path) as talk:
        started = asyncio.get_running_loop().time()
        await talk.append("instructions", cascade.GREETING)
        assert await talk.closed() == "voice_failed"
        assert asyncio.get_running_loop().time() - started < 2
        assert talk.errors() == [("voice_failed", "speech: 401")]
        assert heard(talk.port) == [] and talk.transcripts("assistant") == []


#: How each failure of each stage is told.
TOLD = {
    "stt": {"empty": "unreadable answer", "text": "unreadable answer"},
    "llm": {"empty": "empty answer", "text": "empty answer"},
    "tts": {"empty": "empty answer", "text": "not audio"},
}
for told in TOLD.values():
    told |= {"cut": "cut off", "gone": "not reachable", "stuck": "no answer"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", [429, 500, "no answer", "stuck", "cut", "empty", "text", "gone"]
)
async def test_one_failed_turn_is_heard_and_the_next_one_works(tmp_path, kind):
    async def check(talk, faults, stage):
        await talk.greet()
        faults.always[stage] = kind
        started = asyncio.get_running_loop().time()
        await talk.ask()
        await talk.until(talk.errors)
        # 0.8 s of question, the stage's second, the end of the turn.
        assert asyncio.get_running_loop().time() - started < 3.5
        del faults.always[stage]
        await talk.quiet()
        told = TOLD[stage].get(kind, kind)
        assert talk.errors() == [("stage_failed", f"{NAMES[stage]}: {told}")]
        # What came before the connection broke was said, and nothing else: a
        # text or an error page never becomes sound.
        begun = [REPLY] if kind in {"cut", "stuck"} and stage != "stt" else []
        assert pitches(talk.port) == [*begun, SORRY]
        if stage == "tts" and begun:
            assert 200 <= heard(talk.port)[0][1] <= 600
        assert talk.session.state == "active"

        answer = "Ab fünfzehn Uhr können Sie einchecken."
        faults.llm_replies = [answer]
        talk.port.heard.clear()
        await talk.ask()
        await talk.until(lambda: "einchecken" in "".join(talk.transcripts("assistant")))
        await talk.quiet()
        [(pitch, ms)] = heard(talk.port)
        assert abs(pitch - REPLY) <= 10
        assert abs(ms - len(answer) * MS_PER_CHAR) <= 200
        assert len(talk.errors()) == 1

    await on_every_stage(tmp_path, check)


@pytest.mark.asyncio
async def test_a_busy_talking_model_is_asked_again_before_the_turn_fails(talk, faults):
    await talk.greet()
    faults.faults["llm"] = [429]
    faults.llm_replies = ["Ab fünfzehn Uhr."]
    await talk.ask()
    await talk.until(lambda: "Uhr" in "".join(talk.transcripts("assistant")))
    await talk.quiet()
    assert len(faults.llm_requests) == 2
    assert talk.errors() == [] and pitches(talk.port) == [REPLY]


@pytest.mark.asyncio
async def test_a_question_without_a_word_in_reply_is_a_failed_turn(talk, faults):
    await talk.greet()
    faults.faults["llm"] = ["ran out"]
    await talk.ask()
    await talk.until(talk.errors)
    await talk.quiet()
    assert talk.errors() == [("stage_failed", "talking model: empty answer")]
    assert pitches(talk.port) == [SORRY]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reply, heard_of_it",
    [
        ("Im ersten Stock ist noch ein ruhiges Zimmer zum Garten frei.", "Im …"),
        # Not even its first word was heard: then it is not in the talk at all.
        ("Selbstverständlich ist noch ein ruhiges Zimmer frei.", None),
    ],
)
async def test_a_sentence_that_broke_off_counts_as_far_as_it_was_heard(
    talk, faults, reply, heard_of_it
):
    await talk.greet()
    faults.faults["tts"] = ["cut"]  # 0.4 s of its sound, then the server is gone
    faults.llm_replies = [reply, "Gern."]
    await talk.ask()
    await talk.until(lambda: talk.errors())
    await talk.quiet()
    await talk.ask("Wie bitte?")
    await talk.until(lambda: len(faults.llm_requests) == 2)
    assert talk.errors() == [("stage_failed", "speech: cut off")]
    messages = faults.llm_requests[-1]["messages"][1:]
    said = [m["content"] for m in messages if m["role"] == "assistant"]
    # The model must not refer to what the caller never heard.
    told = " ".join(" ".join(said).split())
    expected = ["Guten Tag, hier ist das Hotel.", heard_of_it, FAILED_TURN["de"]]
    assert told == " ".join(part for part in expected if part)


@pytest.mark.asyncio
async def test_a_tap_on_a_sentence_that_broke_off_counts_no_more_of_it(talk, faults):
    # Its length is not known: the sound that came is not the whole of it.
    await talk.greet()
    faults.faults["tts"] = ["cut"]
    faults.llm_replies = [
        "Im ersten Stock ist noch ein ruhiges Zimmer zum Garten frei.",
        "Gern.",
    ]
    await talk.ask()
    await talk.until(lambda: talk.errors())
    assert talk.engine.output.audible()
    await talk.engine.interrupt(talk.session)
    await talk.quiet()
    await talk.ask("Wie bitte?")
    await talk.until(lambda: len(faults.llm_requests) == 2)
    messages = faults.llm_requests[-1]["messages"][1:]
    said = " ".join(m["content"] for m in messages if m["role"] == "assistant")
    assert "Stock" not in said and "Zimmer" not in said


@pytest.mark.asyncio
async def test_a_good_turn_between_two_failures_starts_the_count_again(talk, faults):
    await talk.greet()
    for number in (1, 2):
        faults.faults["tts"] = [500]
        faults.llm_replies = ["Ab fünfzehn Uhr.", "Ab fünfzehn Uhr."]
        await talk.ask()
        await talk.until(lambda n=number: len(talk.errors()) == n)
        await talk.quiet()
        await talk.ask()
        await talk.quiet(1.5)
    assert talk.errors() == [("stage_failed", "speech: 500")] * 2
    assert pitches(talk.port) == [SORRY, REPLY, SORRY, REPLY]
    assert talk.session.state == "active"


@pytest.mark.asyncio
async def test_a_wrong_key_of_the_talking_model_is_found_before_the_first_question(
    faults, tmp_path
):
    faults.always["llm"] = 401
    async with talking(faults, tmp_path) as talk:
        await talk.append("instructions", cascade.GREETING)
        assert await talk.closed() == "voice_failed"
        assert talk.errors() == [("voice_failed", "talking model: 401")]
        # The voice is fine, so the greeting is said and the goodbye as well.
        assert pitches(talk.port) == [REPLY, GOODBYE, GOODBYE_2]
        assert faults.llm_requests == []


@pytest.mark.asyncio
async def test_a_greeting_that_failed_is_said_again(talk, faults):
    faults.faults["tts"] = [500]
    await talk.append("instructions", cascade.GREETING)
    await talk.until(lambda: talk.transcripts("assistant"))
    await talk.quiet()
    assert talk.errors() == [("stage_failed", "speech: 500")]
    assert pitches(talk.port) == [REPLY]
    assert talk.transcripts("assistant") == ["Guten Tag, hier ist das Hotel."]
    # The caller heard it once, so the talking model is told of it once.
    said = [m["content"] for m in talk.engine.context.messages]
    assert said == ["Guten Tag, hier ist das Hotel."]


@pytest.mark.asyncio
async def test_an_answer_the_talking_model_failed_on_is_not_lost(talk, faults):
    await talk.greet()
    faults.llm_replies = [("delegate", "Doppelzimmer am Freitag?")]
    await talk.ask("Ist am Freitag ein Zimmer frei?")
    await talk.until(lambda: cascade.delegation_ids(talk))
    await talk.quiet()
    faults.always["llm"] = 500
    await talk.append("commentary", "Freitag frei.", cascade.delegation_ids(talk)[0])
    await talk.until(talk.errors)
    del faults.always["llm"]
    faults.llm_replies = ["Ja, am Freitag ist eins frei."]
    await talk.until(lambda: "eins frei" in "".join(talk.transcripts("assistant")))
    # The caller said nothing, so the caller is not asked to say it again.
    assert SORRY not in pitches(talk.port)
    assert talk.errors() == [("stage_failed", "talking model: 500")]


@pytest.mark.asyncio
async def test_two_lost_stretches_of_one_sentence_are_one_failed_turn(talk, faults):
    await talk.greet()
    faults.faults["stt"] = [500, 500]
    talk.port.say(tone(0.6) + bytes(9_600) + tone(0.6))  # 0.3 s between them
    await talk.until(lambda: len(talk.errors()) == 2)
    await talk.quiet()
    assert talk.errors() == [("stage_failed", "recognition: 500")] * 2
    assert pitches(talk.port) == [SORRY]
    assert talk.session.state == "active"


@pytest.mark.asyncio
async def test_silence_and_an_interruption_are_no_failures(talk, faults):
    await talk.greet()
    await talk.ask("")  # a cough: nothing was said
    await talk.until(lambda: faults.stt_calls)
    faults.llm_replies = ["Das ist eine lange Antwort. " * 6, "Bis elf Uhr."]
    await talk.ask()
    await talk.until(lambda: talk.transcripts("assistant")[1:], timeout=15)
    await talk.ask("Moment, noch eine Frage dazu.")  # cuts the answer off
    await talk.until(lambda: "elf" in "".join(talk.transcripts("assistant")))
    await talk.quiet()
    assert talk.errors() == [] and SORRY not in pitches(talk.port)


@pytest.mark.asyncio
async def test_a_cough_ends_the_callers_turn_at_once(talk, faults):
    """Pipecat waits five seconds for words that will not come, and the voice
    says nothing of its own meanwhile."""
    await talk.greet()
    await talk.ask("")
    await talk.until(lambda: talk.engine._turn_open)
    await talk.until(lambda: faults.stt_calls)
    clock = asyncio.get_running_loop().time
    asked = clock()
    await talk.until(lambda: not talk.engine._turn_open)
    assert clock() - asked < 1.0
    # The line is free: a question right after it is a turn like any other.
    faults.llm_replies = ["Ab 15 Uhr."]
    await talk.ask()
    await talk.until(lambda: "15 Uhr" in "".join(talk.transcripts("assistant")))
    assert len(faults.llm_requests) == 1 and talk.errors() == []


@pytest.mark.asyncio
async def test_a_cough_after_words_does_not_cut_the_turn(faults, tmp_path):
    """The caller said something and is still deciding how to go on."""
    turn = {**cascade_turn(), "speech_timeout_secs": 2.5}
    async with talking(faults, tmp_path, turn=turn) as talk:
        await talk.greet()
        await talk.ask("Ich möchte ein Zimmer,")
        await talk.until(lambda: talk.transcripts("caller"))
        faults.stt_texts = [""]
        talk.port.say(tone(0.4))
        await talk.until(lambda: faults.stt_calls == 2)
        await asyncio.sleep(0.5)
        assert talk.engine._turn_open and not faults.llm_requests


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["a model that does not load", "it ends by itself"])
async def test_a_voice_that_stops_working_ends_the_talk(
    faults, tmp_path, monkeypatch, caplog, fault
):
    """Without it the line stayed open and silent."""

    def broken(turn):
        raise RuntimeError(f"cannot read the model with {KEY}")

    if fault.startswith("a model"):
        monkeypatch.setattr(Call, "vad", None)
        monkeypatch.setattr("voice_gateway.engines.cascade.engine.CallVAD", broken)
    async with talking(faults, tmp_path) as talk:
        if fault.startswith("it ends"):
            await talk.greet()
            await talk.engine._runner.cancel()
        assert await talk.closed(3) == "voice_failed"
        ((code, message),) = talk.errors()
        assert code == "voice_failed" and message.startswith("The voice stopped")
        assert await asyncio.wait_for(asyncio.shield(talk.engine._task), 5) is None
        assert KEY not in json.dumps(talk.events)
    if fault.startswith("a model"):  # the log says where, not with what
        assert "RuntimeError" in caplog.text and "in broken" in caplog.text
    assert KEY not in caplog.text


@pytest.mark.asyncio
async def test_a_hangup_is_no_voice_that_stopped(talk, faults):
    await talk.greet()
    connections, model = talk.engine._http, talk.engine._llm._client
    assert not connections.closed and not model.is_closed()
    async with talk.session.lock:
        await talk.session.close("remote_hangup")
    assert await talk.closed() == "remote_hangup" and talk.errors() == []
    assert connections.closed and model.is_closed()  # they carry the keys


@pytest.mark.asyncio
async def test_the_goodbye_is_not_cut_off_by_the_caller(talk, faults):
    await talk.greet()
    faults.always["llm"] = 401
    await talk.ask()
    await talk.until(lambda: talk.port.voice_playing)
    faults.stt_texts = ["Hallo? Sind Sie noch da?"]
    talk.port.say(tone(2.0))
    assert await talk.closed() == "voice_failed"
    words = sum(map(len, sentences(FAILED_TALK["de"]))) * MS_PER_CHAR
    assert abs(sum(ms for _, ms in heard(talk.port)) - words) <= 200


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", ["tap", "interruption already under way"])
async def test_a_goodbye_that_is_cut_off_ends_the_talk_at_once(talk, faults, cut):
    await talk.greet()
    faults.always["llm"] = 401
    await talk.ask()
    await talk.until(lambda: GOODBYE in pitches(talk.port))
    if cut == "tap":
        await talk.engine.interrupt(talk.session)
        limit = 0.5
    else:  # it was sent before the stage failed and arrives after it
        await talk.engine._worker.queue_frame(
            InterruptionWorkerFrame(), FrameDirection.UPSTREAM
        )
        limit = 2.0
    assert await talk.closed(limit) == "voice_failed"
    assert pitches(talk.port) == [GOODBYE]  # the second sentence is gone
    assert talk.errors() == [("voice_failed", "talking model: 401")]


@pytest.mark.asyncio
async def test_a_tap_while_the_failure_is_explained_leaves_the_talk_listening(
    tmp_path,
):
    async def check(talk, faults, stage):
        await talk.greet()
        faults.always[stage] = 500
        await talk.ask()
        await talk.until(lambda: pitches(talk.port) == [SORRY])
        del faults.always[stage]
        await talk.engine.interrupt(talk.session)
        played = talk.port.played_ms()
        await asyncio.sleep(1.0)
        assert talk.port.played_ms() <= played + 200
        assert talk.engine._line_free() and talk.session._status == "listening"
        faults.llm_replies = ["Ab fünfzehn Uhr."]
        await talk.ask()
        await talk.until(lambda: "Uhr" in "".join(talk.transcripts("assistant")[2:]))
        assert talk.errors() == [("stage_failed", f"{NAMES[stage]}: 500")]

    await on_every_stage(tmp_path, check)


@pytest.mark.asyncio
async def test_a_hangup_during_the_goodbye_ends_the_talk_once(talk, faults):
    await talk.greet()
    faults.always["llm"] = 401
    await talk.ask()
    await talk.until(lambda: talk.port.voice_playing)
    await asyncio.wait_for(talk.session.control("hangup", {}), 5)
    await asyncio.sleep(0.3)
    assert talk.session.close_reason == "close_requested"
    assert [e["type"] for e in talk.events].count("session.closed") == 1
    assert talk.errors() == []


@pytest.mark.asyncio
async def test_the_same_handover_again_and_again_comes_to_an_end(talk, faults):
    await talk.greet()
    # A confused model hands the request over again when the answer is there.
    faults.llm_replies = [("delegate", "Zimmer frei?")] * 40
    await talk.ask("Ist ein Zimmer frei?")
    await talk.until(lambda: cascade.delegation_ids(talk))
    await talk.quiet()
    await talk.append("commentary", "Eins ist frei.", cascade.delegation_ids(talk)[0])
    await talk.until(talk.errors)
    await talk.quiet(1.0)
    assert talk.errors() == [("stage_failed", "talking model: same handover again")]
    # The request itself, and three more that were refused.
    assert len(faults.llm_requests) == 4
    assert len(cascade.delegation_ids(talk)) == 1
    # The answer the model never said is said as it came.
    assert talk.transcripts("assistant")[-1].strip() == "Eins ist frei."
    assert SORRY not in pitches(talk.port)
    # The next question starts the count again.
    faults.llm_replies = ["Bis elf Uhr."]
    await talk.ask("Bis wann gibt es Frühstück?")
    await talk.until(lambda: "elf" in "".join(talk.transcripts("assistant")))
    assert len(talk.errors()) == 1


@pytest.mark.asyncio
async def test_a_sentence_that_was_cut_off_is_never_replayed(faults, tmp_path):
    faults.faults["tts"] = ["cut"]
    async with talking(faults, tmp_path) as talk:
        await talk.append("instructions", cascade.GREETING)
        await talk.until(lambda: len(faults.tts_inputs) == 2)
        await talk.quiet()
        # The part that came, then the whole sentence.
        whole = len("Guten Tag, hier ist das Hotel.") * MS_PER_CHAR
        assert abs(talk.port.played_ms() - 400 - whole) <= 100
    async with talking(faults, tmp_path) as talk:
        await talk.append("instructions", cascade.GREETING)
        await talk.until(lambda: talk.transcripts("assistant"))
        await talk.quiet()
        assert len(faults.tts_inputs) == 2  # the whole one, from the store
        assert abs(talk.port.played_ms() - whole) <= 50


@pytest.mark.asyncio
async def test_the_sentences_for_a_failure_are_the_profiles_own(faults, tmp_path):
    own = {"failed_turn": "Bitte noch einmal.", "failed_talk": ""}
    async with talking(faults, tmp_path, **own) as talk:
        await talk.append("instructions", cascade.GREETING)
        await talk.until(lambda: "Bitte noch einmal." in faults.tts_inputs)
        await talk.quiet()
        faults.always["stt"] = 500
        await talk.ask()
        await talk.until(lambda: len(talk.transcripts("assistant")) == 2)
        assert talk.transcripts("assistant")[-1].strip() == "Bitte noch einmal."
        await talk.quiet()
        before = talk.port.played_ms()
        await talk.ask()
        assert await talk.closed() == "voice_failed"
        assert talk.port.played_ms() == before


# -- the phrase store --------------------------------------------------------


def _identity(tmp_path: Path, key: str | None = None, language="de", **tts) -> str:
    raw = _german("http://voice.example/v1", tmp_path)
    raw["tts"] |= tts
    if key:
        (tmp_path / "voice-key").write_text(key)
        raw["tts"]["api_key_file"] = str(tmp_path / "voice-key")
    stage = cascade.parse_settings("p", raw).tts
    return voice_identity(stage, stage.voice, language)


def test_every_setting_of_a_voice_tells_its_sound_apart(tmp_path):
    changes = [
        {},
        {"base_url": "http://other.example/v1"},
        {"model": "other"},
        {"voice": "speaker-2"},
        {"response_format": "wav"},
        {"sample_rate": 16_000},
        {"speed": 1.1},
        {"extra_body": {"voice_settings": {"stability": 0.5}}},
        {"extra_body": {"voice_settings": {"stability": 0.7}}},
        {"api": "elevenlabs", "sample_rate": 24_000},
        {"key": KEY},
        {"key": KEY + "2"},
        {"language": "en"},
    ]
    keys = [_identity(tmp_path, **change) for change in changes]
    assert len(set(keys)) == len(changes)
    assert keys == [_identity(tmp_path, **change) for change in changes]
    assert not any(KEY in key for key in keys)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["setting", "key"])
async def test_another_setting_or_key_is_another_voice_to_the_ear(
    faults, tmp_path, change
):
    # The server says the same words at another pitch for each of the two.
    async def speech(request):
        body = await request.json()
        second = body.get("style") == "calm" or "second" in str(request.headers)
        faults.tts_inputs.append(body["input"])
        pitch = GOODBYE if second else REPLY
        return web.Response(
            body=tone(0.6, rate=24_000, freq=pitch), content_type="audio/pcm"
        )

    faults.speech = speech
    await faults.runner.cleanup()
    faults.base = await faults.start()
    other = tmp_path / "other"
    other.write_text("second-key")
    changed = {
        "setting": {"extra_body": {"style": "calm"}},
        "key": {"api_key_file": str(other)},
    }[change]
    for tts, pitch in (({}, REPLY), (changed, GOODBYE), ({}, REPLY)):
        async with talking(faults, tmp_path, tts=tts) as talk:
            await talk.append("instructions", cascade.GREETING)
            await talk.until(lambda: talk.transcripts("assistant"))
            await talk.quiet()
            assert pitches(talk.port) == [pitch]
    # The third talk is the first one's voice: its greeting was kept.
    assert faults.tts_inputs.count("Guten Tag, hier ist das Hotel.") == 2


@pytest.mark.asyncio
async def test_only_sentences_known_beforehand_are_kept(talk, faults):
    await talk.greet()
    faults.llm_replies = ["Zimmer sieben, Frau Beispiel."] * 2
    for _ in range(2):
        await talk.ask()
        await talk.quiet(1.2)
    await talk.append("instructions", 'Say exactly: "Frau Beispiel wartet."')
    await talk.until(lambda: "wartet" in "".join(talk.transcripts("assistant")))
    await talk.quiet()
    # The same short reply twice is made twice, and is not in the store.
    assert faults.tts_inputs.count("Zimmer sieben, Frau Beispiel.") == 2
    (kept,) = PHRASES._voices.values()  # one voice spoke
    assert set(kept) == {
        "Guten Tag, hier ist das Hotel.",
        cascade.FILLER,
        "Einen Moment, ich frage nach.",
        *PITCH,
    }


@pytest.mark.asyncio
async def test_without_the_store_a_talk_still_has_its_sentences(faults, tmp_path):
    async with talking(faults, tmp_path, tts={"cache_phrases": False}) as talk:
        await talk.greet()
        faults.always["tts"] = 401
        await talk.ask()
        assert await talk.closed() == "voice_failed"
        assert pitches(talk.port) == [GOODBYE, GOODBYE_2]
        assert not PHRASES._voices


def test_a_busy_voice_leaves_the_others_their_phrases():
    store = PhraseCache()
    store.put(("quiet", cascade.FILLER), b"quiet voice")
    for number in range(500):  # a greeting with another name for each caller
        store.put(("busy", f"Guten Tag, Gast {number}."), bytes(1000))
        store.get(("busy", "Guten Tag, Gast 0."))  # said in every talk
    assert store.get(("quiet", cascade.FILLER)) == b"quiet voice"
    assert store.get(("busy", "Guten Tag, Gast 0.")) == bytes(1000)
    assert store.get(("busy", "Guten Tag, Gast 499.")) == bytes(1000)
    assert store.get(("busy", "Guten Tag, Gast 1.")) is None
    assert len(store._voices["busy"]) == store.max_per_voice
    # The same words of two voices are two sounds.
    assert store.get(("busy", cascade.FILLER)) is None


def test_the_store_has_a_limit_in_bytes_for_all_voices():
    store = PhraseCache(max_bytes=10_000)
    for voice in "abc":
        for text in ("one", "two"):
            store.put((voice, text), bytes(1500))
    assert store.size == 9000
    store.get(("a", "one"))  # "b" is now the one that spoke longest ago
    store.put(("c", "three"), bytes(2000))
    assert store.size == 9500
    assert store.get(("b", "one")) is None and store.get(("b", "two"))
    # The same phrase again takes the place of the old one.
    store.put(("c", "three"), bytes(1000))
    assert store.size == 8500
    # A sound that fills the store alone is not kept, and pushes nothing out.
    store.put(("a", "endless"), bytes(10_001))
    assert store.get(("a", "endless")) is None and store.size == 8500
    # A voice without any sound left is gone.
    store.put(("d", "one"), bytes(9500))
    assert list(store._voices) == ["d"] and store.size == 9500
    store.clear()
    assert store.size == 0 and store.get(("d", "one")) is None


def test_a_voice_has_room_for_all_its_own_sentences(tmp_path):
    """The most a profile can have by default, and a greeting beside them."""
    for language in ("de", "en"):
        settings = cascade.parse_settings(
            "p", {**_german("http://voice.example/v1", tmp_path), "language": language}
        )
        own = cascade.CascadeEngine(settings)._phrases
        assert len(own) + 5 <= PHRASES.max_per_voice


# -- the formats, as a server sees them and as the caller hears them ----------


@pytest.mark.asyncio
async def test_a_talk_with_elevenlabs_recognition_and_voice(faults, tmp_path):
    stt = {
        "api": "elevenlabs",
        "model": "scribe_v3",
        "extra_body": {"keyterms": ["Tretlager", "Seeblick"]},
    }
    tts = {
        "api": "elevenlabs",
        "model": "eleven_v4_turbo",
        "voice": "voice/1",
        "sample_rate": 22_050,
        "speed": 0.9,
        "extra_body": {"voice_settings": {"stability": 0.5}},
    }
    async with talking(faults, tmp_path, stt=stt, tts=tts) as talk:
        await talk.greet()
        assert pitches(talk.port) == []
        del faults.elevenlabs_requests[:]
        answer = "Das Zimmer Seeblick ist ab fünfzehn Uhr frei."
        faults.llm_replies = [answer]
        await talk.ask("Ist das Zimmer Seeblick frei?")
        await talk.until(lambda: "frei" in "".join(talk.transcripts("assistant")))
        await talk.quiet()
        assert talk.transcripts("caller") == ["Ist das Zimmer Seeblick frei?"]
        # Neither too fast nor too slow, at a rate that is not the gateway's.
        [(pitch, ms)] = heard(talk.port)
        assert abs(pitch - REPLY) <= 10
        assert abs(ms - len(answer) * MS_PER_CHAR) <= 150
    assert faults.elevenlabs_requests == [
        (
            "/v1/speech-to-text",
            KEY,
            [
                ("model_id", "scribe_v3"),
                ("language_code", "de"),
                ("tag_audio_events", "false"),
                ("keyterms", "Tretlager"),
                ("keyterms", "Seeblick"),
            ],
        ),
        (
            "/v1/text-to-speech/voice%2F1/stream?output_format=pcm_22050",
            KEY,
            {
                "text": answer,
                "model_id": "eleven_v4_turbo",
                "language_code": "de",
                "voice_settings": {"stability": 0.5},
            },
        ),
    ]
    assert [m for m in talk.logs if "takes no speed" in m]


@pytest.mark.asyncio
async def test_the_voice_has_its_pitch_and_length_at_every_rate(tmp_path):
    async def check(talk, faults, case):
        await talk.append("instructions", cascade.GREETING)
        await talk.until(lambda: talk.transcripts("assistant"))
        await talk.quiet()
        [(pitch, ms)] = heard(talk.port)
        assert abs(pitch - REPLY) <= 10
        whole = len("Guten Tag, hier ist das Hotel.") * MS_PER_CHAR
        assert abs(talk.port.played_ms() - whole) <= 30

    def profile(case):
        api, kind, rate = case
        stage = {"api": api, "response_format": kind}
        if kind == "pcm":  # a WAV says its own rate
            stage["sample_rate"] = rate
        if api == "openai-speech":
            stage["extra_body"] = {"rate": rate}  # what the fake sends
        return {"tts": stage}

    cases = [
        ("openai-speech", "pcm", 24_000),
        ("openai-speech", "pcm", 16_000),
        ("openai-speech", "wav", 22_050),
        ("openai-speech", "wav", 48_000),
        ("elevenlabs", "pcm", 16_000),
        ("elevenlabs", "pcm", 44_100),
    ]
    await side_by_side(tmp_path, check, cases, profile)


@pytest.mark.asyncio
async def test_a_talking_model_that_takes_other_fields(faults, tmp_path):
    llm = {
        "temperature": None,
        "max_tokens": 200,
        "max_tokens_field": "max_completion_tokens",
        "extra_body": {"reasoning_effort": "none", "stream_options": None},
    }
    async with talking(faults, tmp_path, llm=llm) as talk:
        await talk.until(lambda: faults.prewarms)
        await talk.ask()
        await talk.until(lambda: talk.transcripts("assistant"))
    [prewarm], [turn] = faults.prewarms, faults.llm_requests
    assert prewarm["max_completion_tokens"] == 1
    assert turn["max_completion_tokens"] == 200
    for body in (prewarm, turn):
        assert body["reasoning_effort"] == "none"
        assert not {"temperature", "max_tokens", "stream_options"} & body.keys()
