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

pytest.importorskip("pipecat")

from aiohttp import web  # noqa: E402

from tests import test_voice_gateway_cascade as cascade  # noqa: E402
from tests.test_voice_gateway_cascade import Call, tone  # noqa: E402

from voice_gateway.engines.cascade.prompt import (  # noqa: E402
    delegate_schema,
    system_prompt,
)
from voice_gateway.engines.cascade.services import PHRASES  # noqa: E402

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
