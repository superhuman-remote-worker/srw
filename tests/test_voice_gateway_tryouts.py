"""Trying a voice out at the gateway; browser_live_talk.md §4.11 step 3.

The voice is a fake that follows a rule per test, so neither Pipecat nor a
model is needed: what counts here is the message, the lines that come back,
who may run when, and that calls go first. The requests of a real voice are in
``test_voice_gateway_written.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from types import SimpleNamespace

import aiohttp
import pytest
import pytest_asyncio
from aiohttp import web

from tests._fake_asterisk import until
from tests.test_voice_gateway_audio_socket import SID, create
from tests.test_voice_gateway_channels import ACCEPT, KEY, Page, Talker, Voice
from tests.test_voice_gateway_push import PUSH
from voice_gateway.engines.cascade import failures
from voice_gateway.engines.cascade.failures import StageFailure
from voice_gateway.judge import Reply
from voice_gateway.server import Gateway

GPU, CLOUD, EAR = (f"http://{name}.example/v1" for name in ("gpu", "cloud", "ear"))
ROOM = {
    "say": "Is a room free on Friday?",
    "handover": "must",
    "must_say": ["417"],
    "answer": "Room 417 is free.",
}
BREAKFAST = {"say": "When is breakfast?", "handover": "must_not"}


@dataclass
class Use:
    requests: int = 0
    prompt_tokens: int = 0
    completion_tokens: int = 0


@dataclass
class Written:
    """What ``WrittenTalk`` is to a test: replies by a rule, with its count."""

    rule: object
    settings: object = field(
        default_factory=lambda: SimpleNamespace(
            language="en",
            checking_phrases=("We'll have that in no time.",),
            person_phrases=("I'll fetch somebody.",),
            filler="Right away.",
        )
    )
    use: Use = field(default_factory=Use)
    asked: list = field(default_factory=list)
    answers: list = field(default_factory=list)
    closed: bool = False

    async def open(self):
        self.use.requests += 1

    async def ask(self, turns):
        self.use.requests += 1
        self.use.prompt_tokens += 100
        self.asked.append(turns[-1]["content"])
        reply = self.rule(self.asked[-1])
        if asyncio.iscoroutine(reply):
            reply = await reply
        if isinstance(reply, Exception):
            raise reply
        return reply

    async def relay(self, turns, reply, answer):
        self.use.requests += 1
        self.answers.append(answer)
        return f"I hear: {answer}"

    async def aclose(self):
        self.closed = True


@dataclass
class Quick(Written):
    """What ``QuickCheck`` is to the route: some steps."""

    async def steps(self):
        try:
            for step in ("speak", "hear"):
                reply = self.rule(step)
                if asyncio.iscoroutine(reply):
                    await reply
                self.use.requests += 1
                yield {"step": step, "right": True}
        finally:
            self.closed = True


class TestedVoice(Voice):
    """A profile that can be asked in writing."""

    __test__ = False
    rule = staticmethod(lambda said: Reply("Fine."))
    longest = 48_000

    def __init__(self, channel, *servers):
        super().__init__(channel, *servers)
        self.talking = servers[0] if servers else (GPU, None)
        self.made: list[Written] = []

    def fits(self, instructions):
        return len(instructions) <= self.longest

    def written(self, instructions, greeting=""):
        self.made.append(Written(self.rule))
        self.made[-1].texts = (instructions, greeting)
        return self.made[-1]

    def quick(self, instructions, voice=""):
        self.made.append(Quick(self.rule))
        self.made[-1].texts = (instructions, voice)
        return self.made[-1]


@pytest_asyncio.fixture
async def house():
    channel = await Page().open()
    channel.voices(talker=[])
    voice = TestedVoice(channel)
    channel.gateway.engines["talker"] = voice
    channel.voice = voice
    yield channel
    await channel.close()


def limits(channel, **servers) -> None:
    """Voices with places at their servers; ``talker`` is the tested one."""
    channel.voices(**servers)
    channel.voice = TestedVoice(channel, *servers["talker"])
    channel.gateway.engines["talker"] = channel.voice


def message(*situations, **more) -> dict:
    return {
        "session": ACCEPT["session"],
        "situations": list(situations or (ROOM, BREAKFAST)),
        "runs": 1,
        **more,
    }


@asynccontextmanager
async def reading(channel, body):
    """A test while it runs: its response, and its lines one by one."""
    async with channel.api.post("/v1/live/tests", json=body) as response:
        assert response.status == 200, await response.text()

        async def line() -> dict | None:
            async with asyncio.timeout(5):
                raw = await response.content.readline()
            return json.loads(raw) if raw else None

        yield SimpleNamespace(response=response, line=line)


async def trial(channel, body) -> list[dict]:
    async with reading(channel, body) as test:
        lines = []
        while (line := await test.line()) is not None:
            lines.append(line)
    return lines


async def refused(channel, body) -> tuple:
    async with channel.api.post("/v1/live/tests", json=body) as response:
        error = (await response.json())["error"]
        return response.status, error["code"], error.get("param")


def hangs():
    return asyncio.sleep(30)


# -- what comes back -------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_voice_that_hands_over_what_it_must_is_right(house):
    house.voice.rule = lambda said: (
        Reply("One moment.", "a room on Friday") if "room" in said else Reply("At 7.")
    )
    first, room, breakfast, last = await trial(
        house, message(script={"greeting": "Greet as the desk."})
    )
    assert first == {
        "type": "started",
        "model": "talker",
        "mode": "situations",
        "runs": 1,
        "situations": 2,
        "max_duration_s": 300,
        "not_tested": ["hearing", "speed", "sound"],
    }
    assert room.pop("seconds") >= 0 and breakfast.pop("seconds") >= 0
    assert room == {
        "type": "run",
        "situation": 0,
        "run": 1,
        "got": "handed_over",
        "right": True,
        "why": [],
        "said": "One moment.",
        "request": "a room on Friday",
        "repaired": False,
        "relayed": "I hear: Room 417 is free.",
        "asked_back": False,
        "remarks": [],
        "requests": 2,
        "usage": {"prompt_tokens": 100, "completion_tokens": 0},
    }
    assert (breakfast["got"], breakfast["right"]) == ("answered", True)
    assert (breakfast["request"], breakfast["relayed"]) == (None, None)
    assert last.pop("seconds") >= 0
    assert last == {
        "type": "finished",
        "reason": "done",
        "message": "",
        "requests": 4,
        "usage": {"prompt_tokens": 200, "completion_tokens": 0},
    }
    assert house.voice.made[0].texts == ("Generic facts.", "Greet as the desk.")
    assert house.voice.made[0].closed


def verdicts(lines) -> list[tuple]:
    return [
        (line["right"], [why["code"] for why in line["why"]])
        for line in lines
        if line["type"] == "run"
    ]


@pytest.mark.asyncio
async def test_a_handover_the_model_forgot_is_told_as_one_and_marked(house):
    """Its own sentences are known, too: two of them are one too many."""
    twice = "We'll have that in no time. I'll fetch somebody. Right away."
    house.voice.rule = lambda said: Reply(twice, said, repaired=True)
    lines = await trial(house, message())
    assert [(r["got"], r["right"], r["repaired"]) for r in lines[1:-1]] == [
        ("handed_over", True, True),
        ("handed_over", False, True),
    ]
    assert lines[1]["remarks"] == ["two_holding_sentences"]


@pytest.mark.asyncio
async def test_a_voice_that_never_hands_over_fails(house):
    house.voice.rule = lambda said: Reply("Room 417 is free, breakfast is at 7.")
    assert verdicts(await trial(house, message())) == [
        (False, ["not_handed_over"]),
        (True, []),
    ]


@pytest.mark.asyncio
async def test_a_voice_that_always_hands_over_fails_too(house):
    house.voice.rule = lambda said: Reply("One moment.", said)
    assert verdicts(await trial(house, message())) == [
        (True, []),
        (False, ["handed_over"]),
    ]


@pytest.mark.asyncio
async def test_every_situation_once_and_then_again(house):
    lines = await trial(house, message(runs=3))
    runs = [(line["run"], line["situation"]) for line in lines[1:-1]]
    assert runs == [(1, 0), (1, 1), (2, 0), (2, 1), (3, 0), (3, 1)]


@pytest.mark.asyncio
async def test_what_comes_back_for_a_handover(house):
    """Its own answer, else the first prepared one that fits what was said or
    asked for, else the one for everything, else the language's."""
    house.voice.rule = lambda said: Reply("", "the invoice" if "bill" in said else said)
    situations = [
        ROOM,
        {"say": "The bill?", "handover": "must"},
        {"say": "A taxi?", "handover": "must"},
    ]
    script = {
        "answers": [
            {"keywords": ["room"], "answer": "never this"},
            {"keywords": ["invoice"], "answer": "Sent on the 23rd."},
        ],
    }
    await trial(house, message(*situations, script=script))
    await trial(house, message(*situations, script={**script, "answer": "At 6."}))
    first, second = (made.answers for made in house.voice.made)
    assert first == ["Room 417 is free.", "Sent on the 23rd.", "That is done."]
    assert second[2] == "At 6."


@pytest.mark.asyncio
async def test_one_failure_is_no_verdict_and_two_in_a_row_end_the_test(house):
    slow = StageFailure("llm", failures.NO_ANSWER)
    replies = [slow, Reply("Fine."), slow, slow, Reply("Fine.")]
    house.voice.rule = lambda said: replies.pop(0)
    _, *runs, last = await trial(house, message(BREAKFAST, runs=5))
    assert [run["got"] for run in runs] == ["failed", "answered", "failed", "failed"]
    assert runs[0]["right"] is None
    assert runs[0]["error"] == "talking model: no answer"
    assert runs[0]["kind"] == "no_answer"
    assert (last["reason"], last["message"]) == (
        "voice_failed",
        "talking model: no answer",
    )
    # For a page that says it in its own language, and whose server it is about.
    assert (last["kind"], last["stage"]) == ("no_answer", "llm")


@pytest.mark.asyncio
async def test_a_refused_key_ends_the_test_at_once(house):
    house.voice.rule = lambda said: StageFailure("llm", "401", permanent=True)
    lines = await trial(house, message(runs=5))
    assert [line["type"] for line in lines] == ["started", "run", "finished"]
    assert lines[-1]["reason"] == "voice_failed"
    assert house.voice.made[0].closed


# -- one at a time, five minutes, and nothing left ------------------------------------------


@pytest.mark.asyncio
async def test_one_test_at_a_time(house):
    house.voice.rule = lambda said: hangs()
    async with reading(house, message()) as test:
        assert (await test.line())["type"] == "started"
        assert await refused(house, message()) == (409, "test_running", None)
        status, answer = await create(house, test={"session": ACCEPT["session"]})
        assert (status, answer["error"]["code"]) == (409, "test_running")
    await until(lambda: house.gateway.tryouts.running is None)
    house.voice.rule = lambda said: Reply("Fine.")
    assert (await trial(house, message()))[-1]["reason"] == "done"


@pytest.mark.asyncio
async def test_a_test_ends_when_its_reader_leaves(house):
    """At a server as the gateway starts it: aiohttp's test server would cancel
    the request by itself."""
    house.voice.rule = lambda said: hangs()
    gateway = Gateway(house.gateway.config, engines={"talker": house.voice})
    runner = web.AppRunner(gateway.app)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        url = f"http://127.0.0.1:{runner.addresses[0][1]}/v1/live/tests"
        async with house.http.post(
            url, json=message(), headers={"Authorization": f"Bearer {KEY}"}
        ) as response:
            assert json.loads(await response.content.readline())["type"] == "started"
            assert gateway.tryouts.running is not None
            response.close()
        await until(lambda: gateway.tryouts.running is None)
        await until(lambda: house.voice.made[0].closed)
    finally:
        await asyncio.wait_for(runner.cleanup(), 10)


@pytest.mark.asyncio
async def test_a_test_has_a_longest_length(house):
    house.voice.rule = lambda said: hangs()
    lines = await trial(house, message(script={"max_duration_s": 1}))
    assert [line["type"] for line in lines] == ["started", "finished"]
    assert lines[-1]["reason"] == "time" and 1 <= lines[-1]["seconds"] < 3
    assert house.gateway.tryouts.running is None


@pytest.mark.asyncio
async def test_a_stopping_gateway_ends_the_test(house):
    house.voice.rule = lambda said: hangs()
    async with reading(house, message()) as test:
        await test.line()
        await house.gateway.shutdown(house.gateway.app)
        assert (await test.line())["reason"] == "stopped"


@pytest.mark.asyncio
async def test_a_test_is_no_talk_and_the_log_tells_nothing_of_it(house, caplog):
    caplog.set_level(logging.DEBUG, "voice_gateway")
    house.voice.rule = lambda said: Reply("Said 417.", "asked 417")
    before = dict(house.gateway.sessions)
    await trial(house, message(script={"answer": "Prepared 417."}))
    assert house.gateway.sessions == before == {}
    assert house.webhooks == []
    logged = "\n".join(record.getMessage() for record in caplog.records)
    assert "test of talker ended: done" in logged
    for private in ("417", "room", "breakfast", "Generic"):
        assert private not in logged


# -- calls go first --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_call_ends_a_running_test_and_is_never_refused_for_it(house):
    limits(house, talker=[(GPU, 1), (EAR, None)])
    house.voice.rule = lambda said: hangs()
    async with reading(house, message()) as test:
        await test.line()
        # One voice: the gateway knows at the first ring which servers it needs.
        call = await house.ring()
        last = await test.line()
        assert last["reason"] == "call" and "call" in last["message"]
        assert await test.line() is None
    assert call.state == "ringing"
    assert (await house.post(call, "accept", ACCEPT)).status == 200
    # And now the call has the place, so a test waits.
    assert await refused(house, message()) == (409, "busy", None)


@pytest.mark.asyncio
async def test_a_call_of_unknown_voice_ends_the_test_at_its_accept(house):
    limits(house, talker=[(GPU, 1), (EAR, None)], other=[(CLOUD, 1), (EAR, None)])
    house.voice.rule = lambda said: hangs()
    async with reading(house, message()) as test:
        await test.line()
        elsewhere, here = await house.ring("a"), await house.ring("b")
        other = {"session": {**ACCEPT["session"], "model": "other"}}
        # They share only the recognition, which a test in writing leaves alone.
        assert (await house.post(elsewhere, "accept", other)).status == 200
        assert house.gateway.tryouts.running is not None
        assert (await house.post(here, "accept", ACCEPT)).status == 200
        assert (await test.line())["reason"] == "call"


# -- the quick check ------------------------------------------------------------------------

QUICK = {"mode": "quick", "session": ACCEPT["session"]}


@pytest.mark.asyncio
async def test_the_quick_check_says_each_step_as_it_ends(house):
    first, *steps, last = await trial(house, QUICK)
    assert first == {
        "type": "started",
        "model": "talker",
        "mode": "quick",
        "steps": ["speak", "hear", "answer", "hand_over"],
        "max_duration_s": 300,
        "not_tested": ["microphone", "situations", "sound"],
    }
    assert steps == [
        {"type": "step", "step": "speak", "right": True},
        {"type": "step", "step": "hear", "right": True},
    ]
    assert (last["reason"], last["requests"], last["usage"]) == ("done", 2, None)
    [made] = house.voice.made
    session = ACCEPT["session"]
    assert made.texts == (session["instructions"], session["audio"]["output"]["voice"])


@pytest.mark.asyncio
async def test_the_quick_check_is_a_test_like_the_other(house):
    """The one place for a test, and calls first: here at every server of the
    voice, also those that a test in writing leaves alone."""
    limits(house, talker=[(GPU, None), (EAR, 1)], other=[(CLOUD, 1), (EAR, 1)])
    house.voice.rule = lambda step: hangs()
    async with reading(house, QUICK) as test:
        await test.line()
        assert await refused(house, message()) == (409, "test_running", None)
        assert await refused(house, QUICK) == (409, "test_running", None)
        call = await house.ring()
        other = {"session": {**ACCEPT["session"], "model": "other"}}
        assert (await house.post(call, "accept", other)).status == 200
        assert (await test.line())["reason"] == "call"
    await until(lambda: house.voice.made[0].closed)
    # The call has the recognition now. In writing nobody needs it.
    assert await refused(house, QUICK) == (409, "busy", None)
    house.voice.rule = lambda said: Reply("Fine.")
    assert (await trial(house, message()))[-1]["reason"] == "done"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, answer",
    [
        ({"runs": 5}, ("invalid_test", "runs")),
        ({"situations": [ROOM]}, ("invalid_test", "situations")),
        ({"mode": "slow", "situations": [ROOM]}, ("invalid_test", "mode")),
        ({"session": {**ACCEPT["session"], "model": "echo"}}, ("no_quick_check", None)),
    ],
)
async def test_a_quick_check_brings_its_own_sentences(house, change, answer):
    house.gateway.engines["echo"] = Talker
    assert await refused(house, {**QUICK, **change}) == (400, *answer)


@pytest.mark.parametrize(
    "status, body, code",
    [
        (401, b"", "key_refused"),
        (403, b"", "key_refused"),
        (402, b"", "no_balance"),
        (401, b'{"detail": {"status": "quota_exceeded"}}', "no_balance"),
        (429, b'{"error": {"code": "insufficient_quota"}}', "no_balance"),
        (429, b"", "too_many"),
        (404, b"", "not_found"),
        (400, b'{"error": {"code": "model_not_found"}}', "not_found"),
        (422, b"", "refused"),
        (503, b"", "server_error"),
    ],
)
def test_what_a_status_means_to_the_person_who_set_the_voice_up(status, body, code):
    failure = failures.refused("tts", status, body)
    assert failure.code == code
    assert failure.words == f"{failures.WORDS[code]} ({status})"


# -- what is refused ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, answer",
    [
        ({"runs": 99}, ("invalid_test", "runs")),
        ({"situations": [{"say": "x"}]}, ("invalid_test", "situations[0].handover")),
        ({"pipeline": {**PUSH, "backup": {}}}, ("invalid_pipeline", "pipeline.backup")),
        ({"pipeline": {**PUSH, "tts": {}}}, ("invalid_pipeline", "pipeline.tts.api")),
        (
            {"session": {**ACCEPT["session"], "model": "nobody"}},
            ("model_not_found", None),
        ),
        (
            {"session": {**ACCEPT["session"], "instructions": "x" * 101}},
            ("instructions_too_long", None),
        ),
        (
            {"session": {**ACCEPT["session"], "model": "echo"}},
            ("no_text_test", None),
        ),
    ],
)
async def test_a_test_that_cannot_be_is_refused_before_it_starts(house, change, answer):
    house.voice.longest = 100
    house.gateway.engines["echo"] = Talker
    assert await refused(house, message(**change)) == (400, *answer)
    assert house.gateway.tryouts.running is None


@pytest.mark.asyncio
async def test_a_message_that_is_too_large(house):
    long = message(note="x" * 256 * 1024)
    assert await refused(house, long) == (413, "test_too_large", None)


@pytest.mark.asyncio
async def test_a_test_needs_the_key_and_is_announced(house):
    async with house.api.get("/v1/models") as response:
        assert (await response.json())["tests"] == 1
    url = house.api.make_url("/v1/live/tests")
    async with (
        aiohttp.ClientSession() as stranger,
        stranger.post(url, json=message()) as response,
    ):
        assert response.status == 401
    assert KEY not in str(url)


# -- a talk with the stand-in ----------------------------------------------------------------------


class Asked(Talker):
    """Hands each thing over that its caller says."""

    async def start(self, session, body):
        await super().start(session, body)
        self.session, self.body, self.told = session, body, []

    def hear(self, text):
        self.session.transcript("caller", text)
        return self.session.delegate()

    async def append(self, session, kind, content, delegation_id):
        self.told.append((kind, content, delegation_id))
        await super().append(session, kind, content, delegation_id)


@pytest_asyncio.fixture
async def desk(house):
    def talker():
        house.talkers.append(Asked())
        return house.talkers[-1]

    house.talker = talker
    yield house


SCRIPT = {
    "greeting": "Greet as the desk.",
    "answers": [{"keywords": ["room"], "answer": "Room 417 is free."}],
    "delay_s": 0.2,
}


async def talk(channel, **script):
    """A talk with the stand-in, once its page is there."""
    test = {"session": ACCEPT["session"], "script": {**SCRIPT, **script}}
    status, offer = await create(channel, test=test)
    assert status == 201, offer
    assert offer["session_id"] == SID and offer["ticket"]
    session = channel.gateway.sessions[SID]
    channel.tickets[SID] = offer["ticket"]
    await channel.connect(session)
    return session


@pytest.mark.asyncio
async def test_a_talk_with_the_stand_in_needs_no_srw(desk):
    session = await talk(desk)
    assert session.state == "active" and desk.webhooks == []
    (voice,) = desk.talkers
    assert voice.body["session"] == ACCEPT["session"]
    await until(lambda: voice.told)
    assert voice.told == [("instructions", "Greet as the desk.", None)]

    asked, loop = voice.hear("A room for Friday?"), asyncio.get_running_loop()
    started = loop.time()
    second = voice.hear("And a taxi?")
    assert len(voice.told) == 1  # it takes its while, like a job
    await until(lambda: len(voice.told) == 3)
    assert loop.time() - started >= 0.2
    assert voice.told[1:] == [
        ("commentary", "Room 417 is free.", asked),
        # Only what was said since: "room" belongs to the one before.
        ("commentary", "Das ist erledigt.", second),
    ]
    await desk.leave(session)
    await until(lambda: desk.gateway.tryouts.running is None)
    assert session.state == "closed"


@pytest.mark.asyncio
async def test_a_talk_with_the_stand_in_ends_after_its_time(desk):
    session = await talk(desk, max_duration_s=1)
    await until(lambda: session.state == "closed")
    assert session.close_reason == "close_requested" and session.seconds >= 1
    await until(lambda: desk.gateway.tryouts.running is None)


@pytest.mark.asyncio
async def test_a_call_ends_a_talk_with_the_stand_in(desk):
    limits(desk, talker=[(GPU, 1)])
    session = await talk(desk)
    call = await desk.ring()
    assert (await desk.post(call, "accept", ACCEPT)).status == 200
    await until(lambda: session.state == "closed")
    errors = [each for each in desk.told[SID] if each["type"] == "error"]
    assert [(each["code"], each["fatal"]) for each in errors] == [("test_ended", True)]
    assert call.state == "active"


@pytest.mark.asyncio
async def test_a_call_that_finds_no_place_leaves_the_talk_alone(desk):
    """Another call has the server, so ending the test would help nobody."""
    limits(desk, talker=[(GPU, 1)], other=[(CLOUD, 1)])
    first = await desk.ring()
    other = {"session": {**ACCEPT["session"], "model": "other"}}
    assert (await desk.post(first, "accept", other)).status == 200
    session = await talk(desk)
    status, answer = await create(desk, sid="live_" + "f" * 32, model="other")
    assert (status, answer["error"]["code"]) == (409, "busy")
    assert session.state == "active" and session.places
    assert desk.gateway.tryouts.running is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("beside", [{"line": "bench"}, {"model": "talker"}])
async def test_a_test_talk_is_asked_for_alone(desk, beside):
    test = {"session": ACCEPT["session"]}
    status, answer = await create(desk, test=test, **beside)
    assert (status, answer["error"]["code"]) == (400, "invalid_test")
    assert desk.gateway.sessions == {}


@pytest.mark.asyncio
async def test_the_message_of_a_test_talk_is_checked(desk):
    test = {"session": ACCEPT["session"], "script": {"delay": 1}}
    status, answer = await create(desk, test=test)
    assert (status, answer["error"]["param"]) == (400, "script.delay")
