"""The three models behind SRW's voice gateway, played by a program.

Recognition, a talking model and a voice on one aiohttp server, in the formats
a cascade profile speaks by default (docs/voice-gateway.md, "Stages and their
formats"). For checks that must know what was *really* said, a talk through
these models can be read back from its sound:

- **The voice** says each word as two tones at once, chosen by the word itself
  (:func:`voiced`). Whoever records the sound can read the words' codes from it
  (:func:`codes_in`), so a check hears the sentence it waits for and not just
  "some sound".
- **The recognition** does not guess. A question is a recording of speech, which
  a voice activity detector takes for speech, with a quiet pair of tones under
  it that is this question's own (:func:`marked`). It gives the text that
  belongs to the tones it finds, once, and "" for anything else.
- **The talking model** follows a script: the question's own reply, or the
  request it hands on. What the back office answers it repeats word for word.

Each of the three can be switched off (:attr:`FakeVoiceModels.off`); it then
refuses every request as a hosted model does whose key is wrong.

Nothing here imports SRW or Pipecat.
"""

from __future__ import annotations

import array
import functools
import hashlib
import io
import itertools
import json
import math
import re
import sys
import time
import wave
from collections.abc import Callable, Sequence

from aiohttp import web

#: A word's or a question's two tones: one of these low ones and one of these
#: high ones. All lie below half of 16 kHz, the gateway's rate.
LOW = tuple(range(700, 1900, 80))
HIGH = tuple(range(2200, 4600, 160))
Code = tuple[int, int]
#: What the voice needs for a word, and the pause after it.
WORD_MS, PAUSE_MS = 110, 50
STAGES = ("stt", "llm", "tts")
_WORD = re.compile(r"\w+")
_LOUD = 600


# ---------------------------------------------------------------------------
# Sound
# ---------------------------------------------------------------------------


def samples(pcm: bytes) -> array.array:
    """16-bit little-endian PCM as numbers."""
    found = array.array("h", pcm[: len(pcm) // 2 * 2])
    if sys.byteorder == "big":
        found.byteswap()
    return found


def _pcm(values) -> bytes:
    found = array.array("h", (max(-32768, min(32767, round(v))) for v in values))
    if sys.byteorder == "big":
        found.byteswap()
    return found.tobytes()


def code(word: str) -> Code:
    """The two tones of a word, whatever its case."""
    digest = hashlib.sha256(word.lower().encode()).digest()
    return digest[0] % len(LOW), digest[1] % len(HIGH)


def codes(text: str) -> list[Code]:
    return [code(word) for word in _WORD.findall(text)]


@functools.lru_cache(maxsize=512)
def _word(word: Code, rate: int) -> bytes:
    a, b = (2 * math.pi * f / rate for f in (LOW[word[0]], HIGH[word[1]]))
    tone, edge = rate * WORD_MS // 1000, rate // 200
    sound = _pcm(
        7000
        * min(1.0, i / edge, (tone - i) / edge)
        * (math.sin(a * i) + math.sin(b * i))
        for i in range(tone)
    )
    return sound + bytes(rate * PAUSE_MS // 1000 * 2)


def voiced(text: str, rate: int = 24_000) -> bytes:
    """``text`` as sound: two tones for each word."""
    return b"".join(_word(word, rate) for word in codes(text))


def _strength(values: Sequence[int], frequency: float, rate: int) -> float:
    """How strongly one tone sounds in ``values`` (Goertzel)."""
    turn = 2 * math.cos(2 * math.pi * frequency / rate)
    last = before = 0.0
    for value in values:
        last, before = value + turn * last - before, last
    return last * last + before * before - turn * last * before


def _loudest(values: Sequence[int], rate: int) -> tuple[Code, float]:
    """The strongest low and high tone, and how far the weaker of the two
    stands out from the next one of its kind."""
    pair, clear = [], math.inf
    for tones in (LOW, HIGH):
        power = [_strength(values, tone, rate) for tone in tones]
        best = max(range(len(tones)), key=power.__getitem__)
        rest = max(p for i, p in enumerate(power) if i != best)
        clear = min(clear, power[best] / (rest or 1e-9))
        pair.append(best)
    return (pair[0], pair[1]), clear


def codes_in(pcm: bytes, rate: int = 16_000) -> list[Code]:
    """The words of :func:`voiced` in a recording, as their codes. A word that
    was cut off after less than half of it is not one."""
    values, step = samples(pcm), rate // 200
    loud = [
        max(map(abs, values[at : at + step]), default=0) > _LOUD
        for at in range(0, len(values), step)
    ]
    found, at = [], 0
    for sounding, stretch in itertools.groupby(loud):
        length = len(list(stretch))
        if sounding and length * 5 >= WORD_MS // 2:
            pair, clear = _loudest(values[at * step : (at + length) * step], rate)
            if clear > 3:
                found.append(pair)
        at += length
    return found


def times_said(heard: Sequence[Code], text: str) -> int:
    """How often ``text`` was said as it stands."""
    wanted, count, at = codes(text), 0, 0
    while wanted and at + len(wanted) <= len(heard):
        if list(heard[at : at + len(wanted)]) == wanted:
            count, at = count + 1, at + len(wanted)
        else:
            at += 1
    return count


def told(heard: Sequence[Code], words: str) -> bool:
    """Whether ``words`` were said in this order, whatever stood between."""
    left = iter(heard)
    return bool(words.strip()) and all(wanted in left for wanted in codes(words))


def marked(pcm: bytes, mark: Code, rate: int = 16_000) -> bytes:
    """A recording of speech with a question's own two tones under it, quiet
    enough that it stays speech."""
    a, b = (2 * math.pi * f / rate for f in (LOW[mark[0]], HIGH[mark[1]]))
    return _pcm(
        0.9 * value + 450 * (math.sin(a * i) + math.sin(b * i))
        for i, value in enumerate(samples(pcm))
    )


def mark_in(pcm: bytes, rate: int = 16_000) -> Code | None:
    if len(pcm) < rate // 5:
        return None
    pair, clear = _loudest(samples(pcm), rate)
    return pair if clear > 3 else None


def read_wav(data: bytes, rate: int = 16_000) -> bytes:
    """A mono 16-bit WAV file as PCM at ``rate``."""
    with wave.open(io.BytesIO(data)) as file:
        if (file.getnchannels(), file.getsampwidth()) != (1, 2):
            raise ValueError("the sound is not mono and 16 bits wide")
        source, values = (
            file.getframerate(),
            samples(file.readframes(file.getnframes())),
        )
    if source == rate:
        return _pcm(values)
    # Straight lines between the samples: enough for speech at these rates.
    last, out = len(values) - 1, []
    for i in range(len(values) * rate // source):
        where = i * source / rate
        low = min(int(where), last)
        high = min(low + 1, last)
        out.append(values[low] + (values[high] - values[low]) * (where - low))
    return _pcm(out)


def trimmed(pcm: bytes, rate: int = 16_000, quiet: int = 300) -> bytes:
    """Without the silence around it, so that its end is the end of speech."""
    values = samples(pcm)
    loud = [i for i, value in enumerate(values) if abs(value) > quiet]
    if not loud:
        return b""
    return pcm[2 * max(0, loud[0] - rate // 50) : 2 * (loud[-1] + rate // 50)]


def fluent(pcm: bytes, rate: int = 16_000, quiet: int = 300) -> bytes:
    """Speech without a pause in it, so that a detector takes it as one piece:
    every silence is cut down to 40 ms."""
    step, keep = rate // 100 * 2, 4
    out, silent = bytearray(), 0
    for at in range(0, len(pcm), step):
        piece = pcm[at : at + step]
        silent = 0 if max(map(abs, samples(piece)), default=0) > quiet else silent + 1
        if silent <= keep:
            out += piece
    return bytes(out)


# ---------------------------------------------------------------------------
# The server
# ---------------------------------------------------------------------------

#: What the talking model does with a question: say this text, hand this
#: request on, or say what a function of the request's messages gives.
Reply = str | tuple[str, str] | Callable[[list[dict]], str]


def delegate(request: str) -> tuple[str, str]:
    """A reply that hands ``request`` on to the back office."""
    return ("delegate", request)


def _result(content: str) -> str | None:
    """What a tool's message tells: its answer, or None while it still runs."""
    try:
        body = json.loads(content)
    except ValueError:
        return content
    if isinstance(body, str):
        return body
    if not isinstance(body, dict) or body.get("type") != "async_tool":
        return content
    if body.get("status") != "finished":
        return None
    result = body.get("result")
    return result if isinstance(result, str) else json.dumps(result)


class FakeVoiceModels:
    """``await start()``, then a profile's three stages point at ``api_base``."""

    def __init__(self, *, host: str = "127.0.0.1", port: int = 0) -> None:
        self.host, self.port = host, port
        #: The stages that refuse every request, by their names in a profile.
        self.off: set[str] = set()
        #: Requests each stage answered or refused, and when the last came.
        self.requests = dict.fromkeys(STAGES, 0)
        self.last_request = dict.fromkeys(STAGES, 0.0)
        #: What the recognition gave, in order ("" for sound without a mark).
        self.recognised: list[str] = []
        #: The messages of every reply the talking model was asked for.
        self.llm_requests: list[list[dict]] = []
        #: Every text the voice was asked for.
        self.spoken: list[str] = []
        self._questions: dict[Code, str] = {}
        self._replies: dict[str, Reply] = {}
        self._marks = itertools.cycle(
            (low, high) for high in range(len(HIGH)) for low in range(len(LOW))
        )
        self._runner: web.AppRunner | None = None

    @property
    def api_base(self) -> str:
        return f"http://{self.host}:{self.port}/v1"

    async def start(self) -> FakeVoiceModels:
        app = web.Application(client_max_size=32 * 1024 * 1024)
        # Under a second address too, which a gateway takes for another server.
        for path in ("/v1", "/one/v1"):
            app.router.add_post(f"{path}/audio/transcriptions", self._stt)
            app.router.add_post(f"{path}/chat/completions", self._llm)
            app.router.add_post(f"{path}/audio/speech", self._tts)
        self._runner = web.AppRunner(app, shutdown_timeout=1)
        await self._runner.setup()
        site = web.TCPSite(self._runner, self.host, self.port)
        await site.start()
        self.port = site._server.sockets[0].getsockname()[1]
        return self

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None

    # -- the script --------------------------------------------------------

    def question(self, speech: bytes, text: str, reply: Reply) -> bytes:
        """``speech`` as the sound of the question ``text``, and what the
        talking model does when it is asked."""
        mark = next(self._marks)
        self._questions[mark], self._replies[text] = text, reply
        return marked(speech, mark)

    def _reply(self, messages: list[dict]) -> Reply:
        last = messages[-1]
        text = last.get("content") or ""
        if not isinstance(text, str):
            text = " ".join(part.get("text", "") for part in text)
        if last.get("role") == "user":
            # Two questions in a row may stand in one message: the last counts.
            asked = max(self._replies, key=text.rfind, default="")
            return self._replies[asked] if asked and asked in text else "Good."
        if last.get("role") == "assistant":
            return ""
        result = _result(text)
        if result is None:
            return ""
        if result is text and text.startswith("Back office instruction"):
            return "One moment."  # what to do, not what to say
        if result is text and text.startswith("Back office"):
            # The gateway's own words around a note end with a colon.
            return text.partition(": ")[2]
        return result

    # -- the stages --------------------------------------------------------

    def _asked(self, stage: str) -> web.Response | None:
        self.requests[stage] += 1
        self.last_request[stage] = time.monotonic()
        if stage not in self.off:
            return None
        error = {"code": "invalid_api_key", "message": "switched off by the test"}
        return web.json_response({"error": error}, status=401)

    async def _stt(self, request: web.Request) -> web.Response:
        form = await request.post()
        if refused := self._asked("stt"):
            return refused
        mark = mark_in(read_wav(form["file"].file.read()))
        text = self._questions.pop(mark, "") if mark else ""
        self.recognised.append(text)
        return web.json_response({"text": text})

    async def _llm(self, request: web.Request) -> web.StreamResponse:
        body = await request.json()
        if refused := self._asked("llm"):
            return refused
        head = {"id": "c", "created": 0, "model": body["model"]}
        if not body.get("stream"):  # the gateway fills the model's cache
            message = {"role": "assistant", "content": "G"}
            choice = {"index": 0, "message": message, "finish_reason": "length"}
            return web.json_response(
                {**head, "object": "chat.completion", "choices": [choice]}
            )
        self.llm_requests.append(body["messages"])
        reply = self._reply(body["messages"])
        if callable(reply):
            reply = reply(body["messages"])
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)

        async def send(delta: dict, finish: str | None = None) -> None:
            choice = {"index": 0, "delta": delta, "finish_reason": finish}
            chunk = {**head, "object": "chat.completion.chunk", "choices": [choice]}
            await response.write(f"data: {json.dumps(chunk)}\n\n".encode())

        if isinstance(reply, tuple):
            function = {
                "name": reply[0],
                "arguments": json.dumps({"request": reply[1]}),
            }
            call = {"index": 0, "id": f"call_{self.requests['llm']}"}
            call |= {"type": "function", "function": function}
            await send({"role": "assistant", "tool_calls": [call]})
            await send({}, "tool_calls")
        else:
            for word in re.findall(r"\S+\s*", reply):
                await send({"role": "assistant", "content": word})
            await send({}, "stop")
        await response.write(b"data: [DONE]\n\n")
        return response

    async def _tts(self, request: web.Request) -> web.Response:
        body = await request.json()
        if refused := self._asked("tts"):
            return refused
        self.spoken.append(body["input"])
        return web.Response(body=voiced(body["input"]), content_type="audio/pcm")
