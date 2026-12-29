"""A page's own talk with GPT-Live, piece by piece (browser_live_talk.md §4.15).

The whole way through the application is in ``test_live_direct_postgres``.
"""

from __future__ import annotations

import asyncio
import json
import re
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import httpx
import pytest

from orchestrator.services.live import direct, gateway, inbound, pods, start
from orchestrator.services.live.admission import LiveAdmission, hand_off
from orchestrator.services.live.direct import (
    DirectTalk,
    MadeTalk,
    TalkNotMade,
    create_request,
)
from orchestrator.services.live.inbound import LiveTaskRegistry
from orchestrator.services.live.instructions import LiveVoice
from orchestrator.services.live.pods import LivePodClient, LivePodError
from shared.runtime.live.contract import SessionStatus

#: The driver's tests read the same file (``page_talk_test.go``).
PAGE_HANDOFF = json.loads(
    (
        Path(__file__).resolve().parents[1]
        / "drivers/gpt-live-sip/testdata/page_handoff.json"
    ).read_text()
)
SESSION, JOB = PAGE_HANDOFF["session_id"], PAGE_HANDOFF["job_id"]
CONNECTOR = "00000000-0000-0000-0000-00000000c0de"
#: Nobody listens there.
ENGINE = {"api_base": "http://127.0.0.1:9/v1", "api_key": "sk-unit-3K"}


def _accept(**accept) -> dict:
    return {
        "model": "gpt-live-1.1",
        "accept": {"instructions": "TELL", "voice": "cedar", **accept},
        "greeting_instruction": "GREET",
    }


class TestTheCreateRequest:
    def test_the_two_lists_are_these(self):
        """A change here opens the voice's instructions to every visitor, or takes
        the page's end button away. ``session.started`` and ``session.closed``
        carry the instructions."""
        for handoff in (_accept(), _accept(voice=None), _accept(voice={"id": "v"})):
            channel = create_request(handoff, "v=0")["session"]["client"]
            assert channel == {
                "data_channel": {
                    "allowed_client_events": ["session.close"],
                    "allowed_server_events": [
                        {"type": "session.input_transcript.delta"},
                        {"type": "session.output_transcript.delta"},
                        {"type": "session.delegation.created"},
                        {"type": "error"},
                    ],
                }
            }

    def test_the_voice_the_job_speaks_with(self):
        session = create_request(
            _accept(voice={"id": "voice_7741"}, speech_eagerness="low"), "v=0"
        )["session"]
        assert session["audio"] == {"output": {"voice": {"id": "voice_7741"}}}
        assert session["speech_eagerness"] == "low"
        assert session["instructions"] == "TELL"

    def test_what_nobody_chose_is_left_to_the_engine(self):
        handoff = {**_accept(voice=None), "greeting_instruction": ""}
        session = create_request(handoff, "v=0")["session"]
        assert not {"audio", "speech_eagerness", "input"} & set(session)

    @pytest.mark.parametrize(
        "api_base, locks",
        [
            ("https://api.openai.com/v1", True),
            ("https://eu.api.openai.com/v1", True),
            ("https://desk.openai.azure.com/openai/v1", False),
            ("https://desk.services.ai.azure.com:443/openai/v1", False),
            ("https://azure.com.desk.example/v1", True),
        ],
    )
    def test_the_engines_a_page_may_talk_to(self, api_base, locks):
        assert direct.locks_pages_out({"api_base": api_base}) is locks


@pytest.fixture
def live():
    """An admitted page's talk, its session store and the pod it goes to."""
    sessions = SimpleNamespace(
        db=None,
        note_admission=AsyncMock(),
        name_at_engine=AsyncMock(return_value=True),
        transition=AsyncMock(return_value=(True, {"status": "settled"})),
    )
    talk = DirectTalk(offer="OFFER", engine=ENGINE)

    async def create(handoff):
        assert handoff["accept"]["instructions"].startswith("INSTRUCTIONS")
        # The same words, which the pod sends again when the voice stays silent.
        assert handoff["greeting_instruction"] == PAGE_HANDOFF["greeting_instruction"]
        talk.answer = "ANSWER"
        return MadeTalk(
            PAGE_HANDOFF["provider_session_id"], "ANSWER", datetime.now(timezone.utc)
        )

    talk.create = AsyncMock(side_effect=create)
    talk.hang_up = AsyncMock()
    admission = LiveAdmission(
        session={
            "id": UUID(SESSION),
            "provider_session_id": "live_of_srw",
            "status": "ringing",
        },
        connector={
            "id": UUID(CONNECTOR),
            "type": "gpt_live_sip",
            "config": {
                "model": "gpt-live-1.1",
                "max_duration_s": 240,
                "no_job_fallback_s": 6,
                "transfer_target": "sip:desk@pbx",
            },
        },
        voice=LiveVoice(
            entry="voice",
            instructions="INSTRUCTIONS",
            greeting="GREET",
            voice="cedar",
            fallback="One moment, please.",
        ),
        sessions=sessions,
        direct=talk,
    )
    pod = SimpleNamespace(handoff=AsyncMock(return_value={"status": "active"}))
    return SimpleNamespace(admission=admission, talk=talk, sessions=sessions, pod=pod)


class TestHandOff:
    @pytest.mark.asyncio
    async def test_the_engine_then_the_row_then_the_pod(self, live):
        order = []
        for name, mock in (
            ("create", live.talk.create),
            ("name", live.sessions.name_at_engine),
            ("handoff", live.pod.handoff),
        ):
            mock.side_effect = _noted(order, name, mock)
        row = await hand_off(live.admission, {"id": JOB}, live.pod)
        assert row == {"status": "settled"} and order == ["create", "name", "handoff"]

        [(connector, sent)] = [call.args for call in live.pod.handoff.await_args_list]
        assert connector == CONNECTOR
        accepted_at = sent["accepted_at"]
        assert sent == {
            **PAGE_HANDOFF,
            "accepted_at": accepted_at,
            "idle_instruction": sent["idle_instruction"],
            "waiting_instruction": sent["waiting_instruction"],
        }
        assert sent["idle_instruction"] and sent["waiting_instruction"]
        # The shape of the file's time, which the driver reads.
        shape = r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?\+00:00"
        assert re.fullmatch(shape, accepted_at)
        assert re.fullmatch(shape, PAGE_HANDOFF["accepted_at"])

        named = live.sessions.name_at_engine.await_args.args
        assert named[:2] == (SESSION, PAGE_HANDOFF["provider_session_id"])
        assert named[2]["accept"]["voice"] == "cedar"
        # A pod that takes the talk over later does not greet: people have spoken.
        assert named[2]["greeting_instruction"] == ""
        assert {
            **named[2],
            "accept": sent["accept"],
            "greeting_instruction": sent["greeting_instruction"],
        } == sent
        [settled] = live.sessions.transition.await_args_list
        assert settled.args == (SESSION, SessionStatus.ACTIVE)
        assert settled.kwargs["accepted_at"].isoformat() == accepted_at
        live.talk.hang_up.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_no_talk_no_handoff(self, live):
        live.talk.create.side_effect = LivePodError("refused it", status=400, code="c")
        await hand_off(live.admission, {"id": JOB}, live.pod)
        live.sessions.transition.assert_awaited_once_with(
            SESSION,
            SessionStatus.FAILED,
            error="handoff failed: refused it, HTTP 400 c",
        )
        live.pod.handoff.assert_not_awaited()
        live.talk.hang_up.assert_not_awaited()

    @pytest.mark.parametrize("failure", [LivePodError("gone"), ValueError("other")])
    @pytest.mark.asyncio
    async def test_a_talk_the_pod_did_not_take_is_ended(self, live, failure):
        live.pod.handoff.side_effect = failure
        await hand_off(live.admission, {"id": JOB}, live.pod)
        live.talk.hang_up.assert_awaited_once_with(PAGE_HANDOFF["provider_session_id"])
        assert live.talk.answer is None
        [settled] = live.sessions.transition.await_args_list
        assert settled.args == (SESSION, SessionStatus.FAILED)

    @pytest.mark.asyncio
    async def test_an_engine_that_cannot_be_asked_to_end_it(self, caplog):
        """The reason of the failure stays the pod's; the engine ends a talk
        without its page by itself."""
        await DirectTalk(offer="OFFER", engine=ENGINE).hang_up("live_7741")
        assert "live_7741 was not hung up" in caplog.text
        assert ENGINE["api_key"] not in caplog.text


@pytest.mark.asyncio
async def test_an_engine_that_answers_in_drops_has_no_more_time(monkeypatch):
    """The limit is for the whole answer, not for each piece of it."""
    monkeypatch.setattr(direct, "CREATE_TIMEOUT_SECONDS", 0.4)

    async def drip(reader, writer):
        writer.write(b"HTTP/1.1 201 Created\r\n")
        try:
            for n in range(40):
                writer.write(b"X-%d: y\r\n" % n)
                await writer.drain()
                await asyncio.sleep(0.1)
        except ConnectionError:
            pass
        writer.close()

    server = await asyncio.start_server(drip, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    engine = {**ENGINE, "api_base": f"http://127.0.0.1:{port}/v1"}
    clock = asyncio.get_running_loop().time
    began = clock()
    with pytest.raises(LivePodError, match="did not answer \\(TimeoutError\\)"):
        await DirectTalk(offer="OFFER", engine=engine).create(_accept())
    assert clock() - began < 2
    server.close()


class TestAskedBeforeThereIsAJob:
    @pytest.fixture
    def talk(self, monkeypatch):
        """Its engine makes ``live_1``, ``live_2`` and so on, or refuses."""
        talk = DirectTalk(offer="OFFER", engine=ENGINE)
        asked = []

        async def ask(request):
            asked.append(request)
            if talk.refusal is not None:
                raise talk.refusal
            n = len(asked)
            return MadeTalk(f"live_{n}", f"ANSWER {n}", datetime.now(timezone.utc))

        talk.refusal, talk.asked = None, asked
        monkeypatch.setattr(talk, "_ask", ask)
        monkeypatch.setattr(talk, "hang_up", AsyncMock())
        return talk

    @pytest.mark.asyncio
    async def test_the_handoff_takes_the_talk_there_is(self, talk):
        assert await talk.ask_first(_accept()) is None
        assert talk.answer is None  # nobody has the talk yet
        made = await talk.create(_accept())
        assert (made.session_id, talk.answer) == ("live_1", "ANSWER 1")
        await talk.abandon()
        assert len(talk.asked) == 1
        talk.hang_up.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_refusal_is_told_once_more_and_not_asked_again(self, talk):
        talk.refusal = TalkNotMade("refused it", status=401, code="c")
        assert await talk.ask_first(_accept()) is talk.refusal
        with pytest.raises(TalkNotMade) as told:
            await talk.create(_accept())
        assert told.value is talk.refusal and len(talk.asked) == 1
        # Another voice is another question.
        talk.refusal = None
        made = await talk.create(_accept(voice="marin"))
        assert made.session_id == "live_2"
        talk.hang_up.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_the_texts_the_job_froze_count(self, talk):
        await talk.ask_first(_accept())
        made = await talk.create(_accept(instructions="TELL ANOTHER"))
        assert made.session_id == "live_2"
        talk.hang_up.assert_awaited_once_with("live_1")
        assert talk.asked[-1]["session"]["instructions"] == "TELL ANOTHER"

    @pytest.mark.asyncio
    async def test_no_job_took_it(self, talk):
        await talk.ask_first(_accept())
        await talk.abandon()
        await talk.abandon()
        talk.hang_up.assert_awaited_once_with("live_1")


def _noted(order, name, mock):
    before = mock.side_effect

    async def call(*args):
        order.append(name)
        return await before(*args) if before else mock.return_value

    return call


def test_the_offer_and_the_key_are_in_no_repr():
    talk = DirectTalk(offer="OFFER", engine=ENGINE, answer="ANSWER")
    assert repr(talk) == "DirectTalk()"


class TestWhatTheDriverCarries:
    @pytest.mark.parametrize(
        "answer, transports",
        [
            ({"ok": True, "transports": ["sip", "webrtc"]}, ["sip", "webrtc"]),
            ({"ok": True}, []),
            ({"ok": True, "transports": "webrtc"}, []),
        ],
    )
    @pytest.mark.asyncio
    async def test_it_says_so_when_it_is_ready(self, monkeypatch, answer, transports):
        monkeypatch.setattr(
            pods, "pod_endpoint", AsyncMock(return_value="http://pod.svc:8080")
        )
        asked = []

        def pod(request):
            asked.append((request.method, str(request.url), request.content))
            return httpx.Response(200, json=answer)

        client = LivePodClient(object(), transport=httpx.MockTransport(pod))
        assert await client.transports(CONNECTOR) == transports
        assert asked == [("GET", "http://pod.svc:8080/readyz", b"")]

    @pytest.mark.asyncio
    async def test_a_driver_that_is_not_ready(self, monkeypatch):
        monkeypatch.setattr(
            pods, "pod_endpoint", AsyncMock(return_value="http://pod.svc:8080")
        )
        answer = httpx.Response(503, json={"error": {"code": "not_ready"}})
        client = LivePodClient(
            object(), transport=httpx.MockTransport(lambda _request: answer)
        )
        with pytest.raises(LivePodError) as refused:
            await client.transports(CONNECTOR)
        assert refused.value.status == 503


class TestAnAnswerThatIsAskedForAgain:
    @pytest.mark.asyncio
    async def test_it_is_kept_for_a_while_and_for_one_offer(self):
        registry = LiveTaskRegistry()
        registry.keep(direct.answer_key(SESSION, "OFFER"), "ANSWER", 0.05)
        assert registry.kept.get(direct.answer_key(SESSION, "OFFER")) == "ANSWER"
        assert registry.kept.get(direct.answer_key(SESSION, "OTHER")) is None
        assert "OFFER" not in str(registry.kept)
        await asyncio.sleep(0.1)
        assert registry.kept == {}


def test_a_repeated_request_waits_for_the_longest_start():
    """Until the talk is there, or a talk that no pod took is ended."""
    longest = direct.CREATE_TIMEOUT_SECONDS + pods.HANDOFF_TIMEOUT_SECONDS
    assert longest + gateway.HANG_UP_TIMEOUT_SECONDS < start.REPEAT_WAIT_SECONDS


class TestARefusedAdmission:
    @pytest.mark.parametrize("transport, told", [("webrtc", 0), ("websocket", 1)])
    @pytest.mark.asyncio
    async def test_only_a_session_that_rings_is_turned_away(self, transport, told):
        dependencies = SimpleNamespace(
            pods=SimpleNamespace(reject=AsyncMock()),
            sessions=SimpleNamespace(transition=AsyncMock()),
        )
        await inbound._reject(
            dependencies,
            {"id": SESSION, "provider_session_id": "x", "transport": transport},
            {"id": CONNECTOR},
            status=SessionStatus.FAILED,
            reason="r",
        )
        assert dependencies.pods.reject.await_count == told
        dependencies.sessions.transition.assert_awaited_once()
