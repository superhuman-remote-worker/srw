"""The talking model asked in writing is asked as in a talk; browser_live_talk.md §4.11 step 3.

Runs in the gateway's voice venv like ``test_voice_gateway_cascade.py``, whose
servers and call it uses.
"""

from __future__ import annotations

import asyncio
import json
import logging

import pytest
import pytest_asyncio
from aiohttp import web

from tests._voice_venv import need_pipecat

need_pipecat()

from loguru import logger as pipecat_logger  # noqa: E402

from tests import test_voice_gateway_cascade as cascade  # noqa: E402
from tests.test_voice_gateway_cascade import INSTRUCTIONS, Call, tone  # noqa: E402
from tests.test_voice_gateway_pipeline import MODEL, house  # noqa: E402
from tests.test_voice_gateway_push import PUSH  # noqa: E402

from voice_gateway.engines.cascade import engine as engine_module  # noqa: E402
from voice_gateway.engines.cascade.failures import StageFailure  # noqa: E402
from voice_gateway.engines.cascade.written import WrittenTalk  # noqa: E402
from voice_gateway.standin import StandIn  # noqa: E402

fakes = cascade.fakes
ASKED = "Ist am Freitag ein Doppelzimmer frei?"
GREETING = 'Greet the caller now with exactly these words: "Guten Tag, das Hotel."'


@pytest_asyncio.fixture
async def talks(fakes):
    """The written talk of a voice whose model stands on the fake servers."""
    made = []

    async def make(greeting=GREETING, **overrides) -> WrittenTalk:
        settings = Call(fakes, fakes.base, **overrides).settings
        made.append(WrittenTalk(settings, instructions=INSTRUCTIONS, greeting=greeting))
        await made[-1].open()
        return made[-1]

    yield make
    for talk in made:
        await talk.aclose()


def user(text: str) -> list[dict]:
    return [{"role": "user", "content": text}]


def without_ids(request: dict) -> dict:
    """A request without the call's number, which the fake counts up."""
    return json.loads(json.dumps(request).replace("call_3", "call_1"))


LLM = {"model": "llm-model", "extra_body": {"cache_prompt": True, "top_p": 0.83}}


@pytest.mark.asyncio
@pytest.mark.parametrize("said", [(), ("Einen Moment, ich frage nach.",)])
@pytest.mark.parametrize("role", ["system", "user"])
async def test_it_sends_what_a_talk_sends(fakes, talks, said, role):
    """The greeting, a question that is handed over with or without words of
    the model's own, and its answer: the requests of the real pipeline."""
    llm = {**LLM, "base_url": fakes.base, "note_role": role, "temperature": 0.37}
    fakes.stt_texts = [ASKED]
    handed = ("delegate", "Doppelzimmer am Freitag", *said)
    fakes.llm_replies = [handed, "Ja, Zimmer 47.", handed, "Ja, Zimmer 47."]
    call = Call(fakes, fakes.base, llm=llm)
    await call.accept()
    try:
        await call.append("instructions", GREETING)
        await call.until(lambda: call.transcripts("assistant"))
        await call.quiet()
        call.port.say(tone(1.0))
        await call.until(lambda: call.index("session.delegation.created") >= 0)
        await call.quiet()
        event = call.events[call.index("session.delegation.created")]
        await call.append(
            "commentary", "Zimmer 47 ist frei.", event["delegation"]["id"]
        )
        await call.until(lambda: len(fakes.llm_requests) == 2)
    finally:
        await call.close()

    talk = await talks(llm=llm)
    reply = await talk.ask(user(ASKED))
    assert (reply.got, reply.request) == ("handed_over", "Doppelzimmer am Freitag")
    assert reply.said == "".join(said)
    relayed = await talk.relay(user(ASKED), reply, "Zimmer 47 ist frei.")
    assert relayed == "Ja, Zimmer 47."

    real, written = fakes.llm_requests[:2], fakes.llm_requests[2:]
    assert real[0]["temperature"] == 0.37 and real[0]["top_p"] == 0.83
    assert written[0] == real[0]
    assert without_ids(written[1]) == real[1]
    assert fakes.prewarms[1] == fakes.prewarms[0]


@pytest.mark.asyncio
async def test_a_forgotten_handover_is_made_as_in_a_talk(fakes, talks):
    """The model says it is checking, in a sentence of this voice, and calls
    nothing: the same request and the same second question as in a talk."""
    own = {
        "checking_phrases": ["Da sehe ich eben nach."],
        "person_phrases": ["Ich hole jemanden."],
    }
    said = "Das weiß ich nicht. Da sehe ich eben nach."
    fakes.stt_texts = [ASKED]
    fakes.llm_replies = [said, "Ja, Zimmer 47."] * 2 + ["Ich hole jemanden.", "Gern."]
    call = Call(fakes, fakes.base, **own)
    await call.accept()
    try:
        await call.append("instructions", GREETING)
        await call.until(lambda: call.transcripts("assistant"))
        await call.quiet()
        call.port.say(tone(1.0))
        await call.until(lambda: call.index("session.delegation.created") >= 0)
        await call.quiet()
        delegation = call.events[call.index("session.delegation.created")]
        await call.append(
            "commentary", "Zimmer 47 ist frei.", delegation["delegation"]["id"]
        )
        await call.until(lambda: len(fakes.llm_requests) == 2)
    finally:
        await call.close()

    talk = await talks(**own)
    reply = await talk.ask(user(ASKED))
    assert (reply.got, reply.request, reply.repaired) == ("handed_over", ASKED, True)
    assert reply.said == said
    assert await talk.relay(user(ASKED), reply, "Zimmer 47 ist frei.") == (
        "Ja, Zimmer 47."
    )
    real, written = fakes.llm_requests[:2], fakes.llm_requests[2:]
    number = real[1]["messages"][-1]["tool_call_id"]
    assert len(reply.call["id"]) == len(number) == 9 and reply.call["id"].isalnum()
    assert written[0] == real[0]
    assert "Da sehe ich eben nach." in real[0]["messages"][0]["content"]
    assert (
        json.loads(json.dumps(written[1]).replace(reply.call["id"], number))
        == (real[1])
    )

    # Who asks for a person is told so in the request, and only what the caller
    # hears last counts.
    person = await talk.ask(user("Ja, bitte."))
    assert person.request == "Möchte mit einem Menschen sprechen: Ja, bitte."
    kept = await talk.ask(user("Danke."))
    assert (kept.got, kept.repaired) == ("answered", False)


@pytest.mark.asyncio
async def test_a_greeting_without_exact_words_is_the_models_own(fakes, talks):
    fakes.llm_replies = ["Hier ist Haus 47.", "Ab sieben."]
    talk = await talks(greeting="Greet the person now in one short sentence.")
    await talk.ask(user("Wann gibt es Frühstück?"))
    _, instruction, greeted, asked = fakes.llm_requests[1]["messages"]
    assert "Greet the person now" in instruction["content"]
    assert greeted == {"role": "assistant", "content": "Hier ist Haus 47."}
    assert asked["content"] == "Wann gibt es Frühstück?"


@pytest.mark.asyncio
async def test_every_question_starts_a_new_talk(fakes, talks):
    talk = await talks()
    await talk.ask(user("Erste Frage 47?"))
    await talk.ask(user("Zweite Frage?"))
    assert "47" not in json.dumps(fakes.llm_requests[1]["messages"][1:])


class Refusing(cascade.Fakes):
    """A server that fails, and one that counts its tokens."""

    status = 200
    finish = "stop"

    async def completions(self, request):
        body = await request.json()
        if self.status != 200:
            return web.json_response(
                {"error": {"message": "key sk-47"}}, status=self.status
            )
        if not body.get("stream"):
            return await super().completions(request)
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        base = {
            "id": "c",
            "object": "chat.completion.chunk",
            "created": 0,
            "model": "m",
        }
        text = "" if self.finish == "length" else "Gern."
        choice = {"index": 0, "delta": {"content": text}, "finish_reason": self.finish}
        for tokens in (5, 9):  # a running count, as some servers send it
            usage = {
                "prompt_tokens": 700,
                "completion_tokens": tokens,
                "total_tokens": 0,
            }
            chunk = {**base, "choices": [choice] if tokens == 5 else [], "usage": usage}
            await response.write(f"data: {json.dumps(chunk)}\n\n".encode())
        await response.write(b"data: [DONE]\n\n")
        return response


@pytest_asyncio.fixture
async def refusing():
    server = Refusing()
    server.base = await server.start()
    yield server
    await server.runner.cleanup()


def written(server) -> WrittenTalk:
    settings = Call(server, server.base).settings
    return WrittenTalk(settings, instructions=INSTRUCTIONS)


@pytest.mark.asyncio
async def test_its_requests_and_tokens_are_counted(refusing):
    talk = written(refusing)
    await talk.open()
    for _ in range(3):
        await talk.ask(user("Hallo?"))
    use = talk.use
    await talk.aclose()
    # The first request only lets the server read; it says no tokens here.
    assert (use.requests, use.prompt_tokens, use.completion_tokens) == (4, 2100, 27)


@pytest.mark.asyncio
async def test_a_refused_key_is_told_without_the_servers_words(refusing):
    refusing.status = 401
    talk = written(refusing)
    with pytest.raises(StageFailure) as failed:
        await talk.open()
    await talk.aclose()
    assert str(failed.value) == "talking model: 401" and failed.value.permanent


@pytest.mark.asyncio
async def test_a_reply_that_never_comes_out_of_thinking_is_a_failure(refusing):
    refusing.finish = "length"
    talk = written(refusing)
    with pytest.raises(StageFailure, match="empty answer"):
        await talk.ask(user("Hallo?"))
    await talk.aclose()


# -- the whole test, with a voice of its own -----------------------------------------------------

SESSION = {
    "type": "live",
    "model": MODEL,
    "instructions": INSTRUCTIONS,
    "audio": {"output": {"voice": "marin"}},
    "delegation": {"type": "client"},
}
SITUATION = {
    "say": ASKED,
    "handover": "must",
    "must_say": ["129"],
    "answer": "Freitag frei, 129 Euro.",
}


@pytest.mark.asyncio
async def test_a_voice_of_its_own_is_tried_out_and_no_log_tells_of_it(monkeypatch):
    logs: list[str] = []
    collect = logging.Handler(logging.DEBUG)
    collect.emit = lambda record: logs.append(record.getMessage())
    root, level = logging.getLogger(), logging.getLogger().level
    root.addHandler(collect)
    root.setLevel(logging.DEBUG)
    try:
        async with house(monkeypatch) as home:
            push, providers = await home.voice(PUSH)
            push["llm"]["api_key"] = "key-of-the-model-47"
            # Pipecat logs what it asks, until the gateway makes it quiet.
            monkeypatch.setattr(engine_module, "_quiet", False)
            pipecat_logger.add(lambda line: logs.append(str(line)), level=0)
            providers.replies = [
                ("delegate", "Doppelzimmer Freitag"),
                "Am Freitag ist frei, für 129 Euro.",
                "Freitag? Gern.",
            ]
            message = {
                "session": SESSION,
                "pipeline": push,
                "script": {"greeting": GREETING},
                "situations": [SITUATION],
                "runs": 2,
            }
            async with home.api.post("/v1/live/tests", json=message) as response:
                assert response.status == 200, await response.text()
                lines = [json.loads(line) async for line in response.content]
            assert home.gateway.sessions == {}
    finally:
        root.removeHandler(collect)
        root.setLevel(level)
    _, handed, kept, last = lines
    assert (handed["right"], handed["relayed"]) == (
        True,
        "Am Freitag ist frei, für 129 Euro.",
    )
    assert kept["right"] is False and [why["code"] for why in kept["why"]] == [
        "not_handed_over",
        "word_missing",
    ]
    assert last["reason"] == "done"
    asked = providers.seen["llm"]
    assert {r["headers"]["Authorization"] for r in asked} == {
        "Bearer key-of-the-model-47"
    }
    assert last["requests"] == len(asked)
    assert last["usage"]["prompt_tokens"] == sum(r["tokens"] for r in asked)
    assert last["usage"]["completion_tokens"] == 9 * len(asked)
    assert providers.seen["stt"] == providers.seen["tts"] == []
    told = "\n".join(logs)
    assert "ended: done" in told
    for private in ("129", "Doppelzimmer", "key-of-the-model", INSTRUCTIONS[:20]):
        assert private not in told


@pytest.mark.asyncio
async def test_the_stand_in_talks_with_a_real_voice(monkeypatch):
    """Greeting, holding sentence and answer, with nobody else on the far side."""
    async with house(monkeypatch) as home:
        push, providers = await home.voice(PUSH)
        talk = await home.ring()
        assert await talk.post("pipeline", push) == 200
        events = talk.events
        stand_in = StandIn(
            talk.session,
            {
                "greeting": GREETING,
                "answers": [{"keywords": ["doppelzimmer"], "answer": "129 Euro."}],
                "delay_s": 0.3,
                "max_duration_s": 20,
            },
            "de",
        )
        running = asyncio.create_task(stand_in.run(SESSION))
        await talk.until(lambda: talk.session.state == "active")
        talk.port, talk.engine = talk.session.audio, talk.session.engine
        before, heard = talk.session.subscribe()
        events += before

        async def read():
            while (event := await heard.get()) is not None:
                events.append(event)

        reader = asyncio.create_task(read())
        await talk.until(lambda: "das Hotel" in talk.spoken())
        await talk.quiet()
        providers.questions.append(ASKED)
        providers.replies = [("delegate", ASKED), "Ja, für 129 Euro."]
        talk.port.say(tone(0.6))
        await talk.until(lambda: "129" in talk.spoken())
        await talk.quiet()
        result = providers.seen["llm"][-1]["json"]["messages"][-1]
        assert (result["role"], result["content"]) == ("tool", '"129 Euro."')
        await talk.session.control("hangup", {})
        await asyncio.wait_for(running, 5)
        reader.cancel()
        await talk.port.close()
