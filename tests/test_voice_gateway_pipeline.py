"""Talks whose voice was pushed to the gateway, against servers that write down
what they are asked; knowledge-base/knowledge/features/browser_live_talk.md §4.11 (WP8b).

The expected requests are the hand-written ones in ``tests/live_voice``. The
tests that show a talk is kept apart, or that a key is nowhere, are each run
once more with the gateway broken in the way they are there to find. Runs in
the gateway's voice venv like ``test_voice_gateway_cascade.py``.
"""

from __future__ import annotations

import asyncio
import copy
import gc
import json
import logging
import secrets
import weakref
from contextlib import asynccontextmanager

import pytest

from tests._voice_venv import need_pipecat

need_pipecat()

from aiohttp import web  # noqa: E402
from aiohttp.test_utils import TestClient, TestServer  # noqa: E402
from loguru import logger as pipecat_logger  # noqa: E402
from pipecat.workers.runner import WorkerRunner  # noqa: E402

from tests.test_voice_gateway_cascade import (  # noqa: E402
    GREETING,
    INSTRUCTIONS,
    EnergyVAD,
    audioop,
    tone,
)
from tests.test_voice_gateway_push import PUSH, VOICES, changed  # noqa: E402
from tests.test_voice_gateway_stages import as_wav  # noqa: E402

from voice_gateway.config import Config  # noqa: E402
from voice_gateway.engines import cascade  # noqa: E402
from voice_gateway.engines.cascade import engine as engine_module  # noqa: E402
from voice_gateway.engines.cascade import services  # noqa: E402
from voice_gateway.engines.cascade.fileport import FileAudioPort  # noqa: E402
from voice_gateway.server import Gateway  # noqa: E402
from voice_gateway.session import Session  # noqa: E402

HEADERS = {"Authorization": "Bearer gateway-test-key"}
MODEL = "own:front-desk"
#: Short waits, and an end of turn without a model.
QUICK = {
    "smart_turn": False,
    "speech_timeout_secs": 0.2,
    "vad_start_secs": 0.1,
    "vad_stop_secs": 0.2,
    "vad_min_volume": 0.0,
}
FILLER = "Einen Moment, ich schaue nach."


class Providers:
    """The model servers of one voice, in every format."""

    def __init__(self):
        self.seen: dict[str, list[dict]] = {"stt": [], "llm": [], "tts": []}
        self.questions: list[str] = []
        self.replies: list = []
        #: Tokens the talking model reads at most, and its characters per token.
        self.window: int | None = None
        self.chars_per_token = 3.0
        self.refused = 0
        #: Another host that answers for ElevenLabs' formats.
        self.moved_to: str | None = None

    async def start(self) -> str:
        app = web.Application(client_max_size=8 * 1024 * 1024)
        for path in ("/v1/audio/transcriptions", "/v1/speech-to-text"):
            app.router.add_post(path, self.stt)
        app.router.add_post("/v1/chat/completions", self.llm)
        app.router.add_post("/v1/audio/speech", self.tts)
        app.router.add_post("/v1/text-to-speech/{voice}/stream", self.tts)
        self.server = TestServer(app)
        await self.server.start_server()
        return str(self.server.make_url("/v1"))

    def keep(self, stage: str, request: web.Request, **body) -> None:
        self.seen[stage].append(
            {"path": request.raw_path, "headers": dict(request.headers), **body}
        )

    async def stt(self, request: web.Request) -> web.Response:
        form = await request.post()
        fields = [(k, v) for k, v in form.items() if k != "file"]
        self.keep("stt", request, form=fields)
        if self.moved_to:
            raise web.HTTPTemporaryRedirect(self.moved_to + request.raw_path)
        return web.json_response({"text": self.questions.pop(0)})

    async def llm(self, request: web.Request) -> web.StreamResponse:
        raw = await request.text()
        body = json.loads(raw)
        text = json.dumps([body["messages"], body["tools"]], ensure_ascii=False)
        tokens = int(len(text) / self.chars_per_token)
        self.keep("llm", request, json=body, tokens=tokens)
        room = body.get("max_tokens") or body.get("max_completion_tokens")
        if self.window and tokens + room > self.window:
            self.refused += 1
            error = {"code": "context_length_exceeded", "message": "too long"}
            return web.json_response({"error": error}, status=400)
        usage = {"prompt_tokens": tokens, "completion_tokens": 9, "total_tokens": 9}
        answer = {"id": "c", "created": 0, "model": body["model"]}
        if not body.get("stream"):
            choice = {"index": 0, "message": {"role": "assistant", "content": "G"}}
            answer |= {"object": "chat.completion", "usage": usage}
            return web.json_response(
                {**answer, "choices": [{**choice, "finish_reason": "length"}]}
            )
        reply = self.replies.pop(0) if self.replies else "Gern."
        delta, end = {"role": "assistant", "content": reply}, "stop"
        if isinstance(reply, tuple):
            asked = {"name": "delegate", "arguments": json.dumps({"request": reply[1]})}
            tool = {"index": 0, "id": "call_1", "type": "function", "function": asked}
            delta, end = {"role": "assistant", "tool_calls": [tool]}, "tool_calls"
        chunks = [
            {"choices": [{"index": 0, "delta": delta, "finish_reason": None}]},
            {"choices": [{"index": 0, "delta": {}, "finish_reason": end}]},
            {"choices": [], "usage": usage},
        ]
        lines = [
            f"data: {json.dumps({**answer, 'object': 'chat.completion.chunk', **chunk})}"
            for chunk in chunks
        ]
        return web.Response(
            text="\n\n".join([*lines, "data: [DONE]", ""]) + "\n",
            content_type="text/event-stream",
        )

    def pitch_of(self, body: dict) -> int:
        """An unsteady voice sounds higher: a setting can be heard."""
        steady = (body.get("voice_settings") or {}).get("stability", 0.5)
        return 500 if steady < 0.5 else 330

    async def tts(self, request: web.Request) -> web.Response:
        body = await request.json()
        self.keep("tts", request, json=body)
        if self.moved_to:
            raise web.HTTPTemporaryRedirect(self.moved_to + request.raw_path)
        asked = request.query.get("output_format", "pcm_24000")
        rate = int(asked.removeprefix("pcm_"))
        text = body.get("text") or body["input"]
        pcm = tone(len(text) * 0.02, rate=rate, freq=self.pitch_of(body))
        if body.get("response_format") == "wav":
            return web.Response(body=as_wav(pcm, rate), content_type="audio/wav")
        return web.Response(body=pcm, content_type="audio/pcm")

    def said(self) -> list[str]:
        return [r["json"].get("text") or r["json"]["input"] for r in self.seen["tts"]]


class Line:
    """A way in whose far side is a file."""

    async def answer(self, session):
        session.audio = FileAudioPort()
        session.audio.start()

    async def reject(self, session, status_code):
        pass

    async def hangup(self, session):
        pass

    async def stop(self):
        pass


class House:
    """A gateway, its API and any number of voices with servers of their own."""

    def __init__(self, monkeypatch, record: bool):
        monkeypatch.setattr(engine_module, "CallVAD", lambda turn: EnergyVAD())
        config = Config(
            "127.0.0.1",
            1,
            (b"gateway-test-key",),
            "http://127.0.0.1:9",
            {},
            {"echo": {"engine": "echo"}},
            record,
        )
        self.gateway = Gateway(config, source=Line())
        self.providers: list[Providers] = []
        self.talks: list[Talk] = []

    async def voice(self, push: dict):
        """The push with the address of its own servers, and those."""
        providers = Providers()
        self.providers.append(providers)
        base = await providers.start()
        push = {**copy.deepcopy(push), "turn": QUICK, "hold_after_secs": 0}
        for stage in ("stt", "llm", "tts"):
            push[stage]["base_url"] = base
        return push, providers

    async def ring(self) -> Talk:
        talk = Talk(self, self.gateway.incoming_call(None, []))
        self.talks.append(talk)
        return talk


class Talk:
    def __init__(self, house: House, session: Session):
        self.house, self.session = house, session
        self.events: list[dict] = []

    async def post(self, action: str, body: dict) -> int:
        response = await self.house.api.post(
            f"/v1/live/sessions/{self.session.id}/{action}", json=body
        )
        self.answer = await response.text()
        return response.status

    async def begin(self, push: dict | None = None, instructions=INSTRUCTIONS) -> None:
        if push is not None:
            assert await self.post("pipeline", push) == 200, self.answer
        config = {
            "type": "live",
            "model": MODEL,
            "instructions": instructions,
            "audio": {"output": {"voice": "marin"}},
            "delegation": {"type": "client"},
        }
        assert await self.post("accept", {"session": config}) == 200, self.answer
        self.port, self.engine = self.session.audio, self.session.engine
        self.ws = await self.house.api.ws_connect(
            f"/v1/live/sessions/{self.session.id}/attach"
        )
        self.reader = asyncio.create_task(self.read())

    async def read(self) -> None:
        async for message in self.ws:
            self.events.append(json.loads(message.data))

    async def append(self, kind: str, content: str, delegation=None) -> None:
        command = {"type": f"session.{kind}.append", "event_id": "e"}
        if delegation:
            command["delegation_id"] = delegation
        await self.ws.send_json({**command, "content": content})

    async def until(self, check, timeout: float = 10.0) -> None:
        try:
            async with asyncio.timeout(timeout):
                while not check():
                    await asyncio.sleep(0.02)
        except TimeoutError:
            kinds = [event["type"] for event in self.events]
            raise AssertionError(f"timed out; events: {kinds}") from None

    async def quiet(self, seconds: float = 0.4) -> None:
        """Until the voice has said what it had to say."""
        since = asyncio.get_running_loop().time()
        async with asyncio.timeout(20):
            while asyncio.get_running_loop().time() - since < seconds:
                await asyncio.sleep(0.02)
                output = getattr(self.engine, "now", self.engine).output
                if self.port.voice_playing or (output and output.speaking()):
                    since = asyncio.get_running_loop().time()

    def spoken(self) -> str:
        return " ".join(
            event["delta"].strip()
            for event in self.events
            if event["type"] == "session.output_transcript.delta"
        )

    async def greet(self) -> None:
        await self.append("instructions", GREETING)
        await self.until(lambda: "Guten Tag" in self.spoken())
        await self.quiet()

    async def ask(self, providers: Providers, question: str, reply) -> None:
        """One turn of the caller, to the end of what the voice says to it."""
        providers.questions.append(question)
        providers.replies.append(reply)
        self.port.heard.clear()
        self.port.say(tone(0.6))
        await self.until(lambda: not providers.replies)
        words = FILLER if isinstance(reply, tuple) else reply
        await self.until(lambda: words in self.spoken())
        await self.quiet()

    def pitch(self) -> int:
        """Of the last sound the caller heard, in steps of 10 Hz."""
        end = len(bytes(self.port.heard).rstrip(b"\0")) // 2 * 2
        window = bytes(self.port.heard)[end - 9600 : end - 3200]  # 200 ms
        return round(audioop.cross(window, 2) / 2 / 0.2 / 10) * 10

    async def end(self) -> None:
        if self.session.state == "active":
            assert await self.post("hangup", {}) == 200
        self.reader.cancel()
        await self.ws.close()
        await self.port.close()


@asynccontextmanager
async def house(monkeypatch, *, record: bool = False):
    services.PHRASES.clear()
    house = House(monkeypatch, record)
    async with TestClient(TestServer(house.gateway.app), headers=HEADERS) as api:
        house.api = api
        try:
            yield house
        finally:
            for talk in house.talks:
                if hasattr(talk, "ws"):
                    await asyncio.wait_for(talk.end(), 10)
    for providers in house.providers:
        if hasattr(providers, "server"):
            await providers.server.close()


# -- the contract ------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("voice", VOICES, ids=[v["name"] for v in VOICES])
async def test_a_pushed_voice_asks_its_servers_as_the_contract_says(monkeypatch, voice):
    async with house(monkeypatch) as home:
        push, providers = await home.voice(voice["push"])
        talk = await home.ring()
        await talk.begin(push)
        await talk.greet()
        reply = "Zimmer 47 ist frei."
        await talk.ask(providers, "Ist Zimmer 47 frei?", reply)
    expected = voice["requests"]
    (heard,) = providers.seen["stt"]
    assert heard["path"] == expected["stt"]["path"]
    assert sorted(heard["form"]) == sorted(map(tuple, expected["stt"]["form"]))
    warm_up, asked = providers.seen["llm"]
    own = {"messages", "tools", "stream", "stream_options"}
    assert {k: v for k, v in asked["json"].items() if k not in own} == expected["llm"][
        "json"
    ]
    assert INSTRUCTIONS in asked["json"]["messages"][0]["content"]
    assert asked["json"]["messages"][-1]["content"] == "Ist Zimmer 47 frei?"
    length = {"max_tokens", "max_completion_tokens"} & warm_up["json"].keys()
    assert [warm_up["json"][name] for name in length] == [1]
    (said,) = [r for r in providers.seen["tts"] if reply in json.dumps(r["json"])]
    assert said["path"] == expected["tts"]["path"]
    text = json.dumps(expected["tts"]["json"]).replace("{text}", reply)
    assert said["json"] == json.loads(text)
    for stage, requests in providers.seen.items():
        name, value = expected[stage]["header"]
        assert {request["headers"].get(name) for request in requests} == {value}


# -- two talks at once -----------------------------------------------------------------------


def _first_and_second(number: int, stability: float) -> dict:
    push = copy.deepcopy(PUSH)
    push["llm"].pop("max_talks")
    push["llm"]["model"] = f"talking-model-{number}"
    push["llm"]["request_fields"]["temperature"] = number / 10
    push["stt"]["settings"]["keyterms"] = [f"Haus {number}"]
    push["tts"]["settings"] = {"stability": stability}
    for stage in ("stt", "llm"):
        push[stage]["api_key"] = f"{stage}-key-{number}"
    return push


async def _two_talks(monkeypatch) -> None:
    """Two callers at once whose voices have the same name, and at the voice's
    server the same account, model, voice and words: only a setting differs."""
    async with house(monkeypatch) as home:
        one, first = await home.voice(_first_and_second(1, 0.9))
        two, second = await home.voice(_first_and_second(2, 0.1))
        two["tts"]["base_url"] = one["tts"]["base_url"]
        a, b = await home.ring(), await home.ring()
        for talk, push in ((a, one), (b, two)):
            assert await talk.post("pipeline", push) == 200
        await a.begin()
        await b.begin()
        for talk, providers in ((a, first), (b, second)):
            await talk.greet()
            await talk.ask(providers, "Ist Zimmer 47 frei?", ("delegate", "Zimmer 47?"))
        # The filler: words both voices have in the phrase store.
        assert (a.pitch(), b.pitch()) == (330, 500)
        for number, providers in ((1, first), (2, second)):
            for request in providers.seen["llm"]:
                assert request["json"]["model"] == f"talking-model-{number}"
                assert request["json"]["temperature"] == number / 10
                key = request["headers"]["Authorization"]
                assert key == f"Bearer llm-key-{number}"
            (heard,) = providers.seen["stt"]
            assert ("keyterms", f"Haus {number}") in heard["form"]
            assert heard["headers"]["xi-api-key"] == f"stt-key-{number}"


@pytest.mark.asyncio
async def test_two_talks_at_once_stay_apart(monkeypatch):
    await _two_talks(monkeypatch)


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["a setting out of the phrase key", "one voice kept"])
async def test_the_check_of_two_talks_finds(monkeypatch, fault):
    if fault == "one voice kept":  # the gateway keeps the last voice by its name
        kept: dict = {}

        async def push(self, name, factory):
            kept[name] = factory
            self.pushed = kept

        monkeypatch.setattr(Session, "push", push)
    else:
        identity = services.voice_identity

        def without_settings(stage, voice, language):
            told = json.loads(identity(stage, voice, language))
            return json.dumps({k: v for k, v in told.items() if k != "extra_body"})

        monkeypatch.setattr(services, "voice_identity", without_settings)
    with pytest.raises(AssertionError):
        await _two_talks(monkeypatch)


# -- keys --------------------------------------------------------------------------------------


def _holders(marks: list[str]) -> list[str]:
    """What in this process still holds one of the texts."""
    gc.collect()
    found = []
    for held in gc.get_objects():
        if held is marks:
            continue
        for value in gc.get_referents(held):
            if isinstance(value, bytes | bytearray):
                value = bytes(value).decode("latin-1")
            if isinstance(value, str):
                for mark in marks:
                    if mark in value:
                        found.append(type(held).__name__)
    return found


async def _look_for_the_keys(monkeypatch) -> dict[str, bool]:
    """A talk with three marked keys; then where one of them can be seen."""
    #: Written backwards, so that the test holds none of them itself.
    marks = {stage: secrets.token_hex(12) for stage in ("stt", "llm", "tts")}
    logs: list[str] = []
    collect = logging.Handler(logging.DEBUG)
    collect.setFormatter(logging.Formatter("%(name)s %(message)s"))
    collect.emit = lambda record: logs.append(collect.format(record))
    root = logging.getLogger()
    level = root.level
    root.addHandler(collect)
    root.setLevel(logging.DEBUG)
    routes: list[str] = []
    arrived: dict[str, bool] = {}
    try:
        async with house(monkeypatch, record=True) as home:
            push, providers = await home.voice(PUSH)
            for stage, mark in marks.items():
                push[stage]["api_key"] = mark[::-1]
            talk = await home.ring()
            # Refused messages first: their answers are shown to people.
            for wrong in (
                {"set": ["tts.settings.speed", 9]},
                {"set": ["llm.api_key_file", "/x"]},
                {"set": ["stt.api_key", push["stt"]["api_key"] + "\n"]},
                {"set": ["llm.base_url", f"http://a:{marks['llm'][::-1]}@b.example"]},
            ):
                assert await talk.post("pipeline", changed(push, wrong)) == 400
                routes.append(talk.answer)
            wrong = push["tts"]["api_key"]
            await talk.begin(push)
            del push, wrong
            sink = pipecat_logger.add(lambda m: logs.append(str(m)), level="INFO")
            await talk.greet()
            await talk.ask(providers, "Ist Zimmer 47 frei?", "Zimmer 47 ist frei.")
            headers = {"stt": "xi-api-key", "tts": "xi-api-key", "llm": "Authorization"}
            for stage, name in headers.items():
                arrived[stage] = all(
                    request["headers"][name].removeprefix("Bearer ")[::-1]
                    == marks[stage]
                    for request in providers.seen[stage]
                )
                for request in providers.seen[stage]:
                    request["headers"].clear()
            session, sid = talk.session, talk.session.id
            seen = [repr(session.pushed), repr(session.engine), repr(session)]
            seen += [repr(f.settings) for f in session.pushed.values()]
            seen += [repr(session.engine.settings), repr(services.PHRASES._entries)]
            paths = ("/v1/models", f"/test/calls/{sid}", f"/test/calls/{sid}/commands")
            for path in paths:
                routes.append(await (await home.api.get(path)).text())
            talk.engine = None  # the test holds it no longer
            assert await talk.post("hangup", {}) == 200
            await talk.until(lambda: "session.closed" in json.dumps(talk.events))
            async with session.lock:  # its engine has stopped
                pass
            pipecat_logger.remove(sink)
            events = json.dumps(talk.events)
            routes.append(await (await home.api.get(f"/test/calls/{sid}")).text())
            await asyncio.sleep(0.3)  # the collection, the last connections
            keys = [mark[::-1] for mark in marks.values()]
            told = {
                "log": "\n".join(logs),
                "journal": events,
                "route": "\n".join(routes),
                "repr": "\n".join(seen),
            }
            found = {
                place: any(key in text for key in keys) for place, text in told.items()
            }
            del keys, seen
            found["memory"] = bool(_holders([m[::-1] for m in marks.values()]))
    finally:
        root.removeHandler(collect)
        root.setLevel(level)
    assert arrived == {"stt": True, "llm": True, "tts": True}
    return found


@pytest.mark.asyncio
async def test_a_key_reaches_its_server_and_is_nowhere_else(monkeypatch):
    found = await _look_for_the_keys(monkeypatch)
    assert found == dict.fromkeys(["log", "journal", "route", "repr", "memory"], False)


@pytest.mark.asyncio
@pytest.mark.parametrize("place", ["log", "journal", "route", "repr", "memory"])
async def test_the_look_for_keys_finds_one_in(monkeypatch, place):
    voice = cascade.pushed_voice

    def leaking(push, defaults):
        key = push["tts"]["api_key"]
        made = voice(push, defaults)
        if place == "log":
            logging.getLogger("voice_gateway.server").info("a voice: %s", push)
        elif place == "repr":
            made.settings.tts.extra_body["key"] = key
        return made

    monkeypatch.setattr(cascade, "pushed_voice", leaking)
    push = Session.push

    async def kept(self, name, factory):
        await push(self, name, factory)
        key = factory.settings.tts.api_key
        if place == "route":
            self.rest_calls.append(("pipeline", {"key": key}))
        elif place == "journal":
            self.emit("error", error={"message": f"for {key}"})
        elif place == "memory":
            monkeypatch.setattr(Session, "forget", lambda self: bool(self.pushed))

    monkeypatch.setattr(Session, "push", kept)
    found = await _look_for_the_keys(monkeypatch)
    assert found[place]


@pytest.mark.asyncio
async def test_a_failure_inside_pipecat_does_not_print_what_variables_hold(
    monkeypatch, capfd
):
    monkeypatch.setattr(engine_module, "_quiet", False)  # once per process
    async with house(monkeypatch) as home:
        push, _ = await home.voice(PUSH)
        push["llm"]["api_key"] = "llm-key-seventeen"
        talk = await home.ring()
        await talk.begin(push)
        try:
            headers = {"Authorization": talk.engine.settings.llm.api_key}
            raise RuntimeError(f"{len(headers)} headers")
        except RuntimeError:
            pipecat_logger.exception("a stage broke")
    told = capfd.readouterr().err
    assert "a stage broke" in told and "1 headers" in told
    assert "llm-key-seventeen" not in told


@pytest.mark.asyncio
async def test_a_key_is_not_sent_on_to_another_address(monkeypatch):
    """ElevenLabs' header is none the client takes away by itself."""
    async with house(monkeypatch) as home:
        push, providers = await home.voice(PUSH)
        _, elsewhere = await home.voice(PUSH)
        providers.moved_to = str(elsewhere.server.make_url("/")).rstrip("/")
        talk = await home.ring()
        await talk.begin(push)
        await talk.until(talk.engine._ready.is_set)
        await asyncio.sleep(0.3)
        providers.questions.append("Ist Zimmer 47 frei?")
        talk.port.say(tone(0.6))
        await talk.until(lambda: "stage_failed" in json.dumps(talk.events))
        await talk.until(lambda: providers.seen["tts"])
        await talk.quiet()
    assert len(providers.seen["stt"]) == 1
    assert elsewhere.seen == {"stt": [], "llm": [], "tts": []}


# -- the end -------------------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "end", ["hangup", "the stop raises", "the caller leaves", "the voice crashes"]
)
async def test_a_voice_is_gone_when_its_talk_ends(monkeypatch, end):
    if end == "the voice crashes":
        run = WorkerRunner.run

        async def crashing(self, *args, **kwargs):
            await run(self, *args, **kwargs)
            raise RuntimeError("the pipeline broke")

        monkeypatch.setattr(WorkerRunner, "run", crashing)
    async with house(monkeypatch) as home:
        push, providers = await home.voice(PUSH)
        talk = await home.ring()
        await talk.begin(push)
        await talk.greet()
        voice = weakref.ref(talk.engine)
        settings = weakref.ref(talk.engine.settings)
        connections = weakref.ref(talk.engine._llm._client)
        if end == "the stop raises":

            async def broken():
                raise RuntimeError("the pipeline did not stop")

            talk.engine._runner.cancel = broken
        elif end == "the voice crashes":
            ended = asyncio.create_task(talk.engine._runner.cancel())
        talk.engine = None  # the test holds it no longer
        if end == "the voice crashes":
            await ended
            await talk.until(lambda: talk.session.state == "closed")
            assert talk.session.close_reason == "voice_failed"
        elif end == "the caller leaves":
            async with talk.session.lock:
                await talk.session.close("remote_hangup")
        else:
            assert await talk.post("hangup", {}) == 200
        await talk.until(lambda: talk.session.engine is None)
        await asyncio.sleep(0.1)
        assert talk.session.pushed == {} and settings() is None
        assert voice() is None and connections() is None


# -- a talk longer than the window ------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_talk_longer_than_the_window_goes_on(monkeypatch):
    async with house(monkeypatch) as home:
        push, providers = await home.voice(PUSH)
        push["llm"].update(context_window=4_000, prewarm=False)
        providers.window = 4_000
        talk = await home.ring()
        await talk.begin(push)
        await talk.greet()
        await talk.append("thinking", "Der Anrufer ist Stammgast 4711.")
        for number in range(1, 13):
            question = f"Frage {number}: " + "wie war das noch mit dem Zimmer " * 30
            await talk.ask(providers, question, f"Antwort {number}, gern.")
    asked = [request["json"]["messages"] for request in providers.seen["llm"]]
    assert len(asked) == 12 and not providers.refused
    for number, messages in enumerate(asked, 1):
        assert INSTRUCTIONS in messages[0]["content"]
        assert messages[-1]["content"].startswith(f"Frage {number}: ")
        assert "Stammgast 4711" in json.dumps(messages)
    assert "Frage 1: " not in json.dumps(asked[-1])
    assert "Antwort 11, gern." in json.dumps(asked[-1])
    # Cut now and then, not before every request: the server's cache holds.
    lengths = [len(messages) for messages in asked]
    cuts = [b for a, b in zip(lengths, lengths[1:]) if b <= a]
    assert 1 <= len(cuts) <= 3


@pytest.mark.asyncio
async def test_without_its_window_the_same_talk_ends(monkeypatch):
    async with house(monkeypatch) as home:
        push, providers = await home.voice(PUSH)
        push["llm"].pop("context_window")
        providers.window = 4_000
        talk = await home.ring()
        await talk.begin(push)
        await talk.greet()
        question = "Frage: " + "wie war das noch mit dem Zimmer " * 30
        while not providers.refused:
            providers.questions.append(question)
            talk.port.say(tone(0.6))
            asked = len(providers.seen["llm"])
            await talk.until(lambda n=asked: len(providers.seen["llm"]) > n)
            await talk.quiet()
        providers.questions.append(question)
        talk.port.say(tone(0.6))
        await talk.until(lambda: talk.session.state == "closed")
    assert talk.session.close_reason == "voice_failed"
