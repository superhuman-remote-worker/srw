"""SRW as a client of the voice gateway (browser_live_talk.md §4.1, §4.14)."""

from __future__ import annotations

import json

import httpx
import pytest

from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient

ENGINE = {"api_base": "https://voice.example/v1", "api_key": "sk-engine-31"}
OPENED = {
    "session_id": "live_7",
    "url": "wss://desk.example/live-audio",
    "ticket": "ticket-88",
    "version": 1,
}


def _client(status: int, body=None, seen: list | None = None) -> VoiceGatewayClient:
    def answer(request: httpx.Request) -> httpx.Response:
        if seen is not None:
            seen.append(request)
        return httpx.Response(status, json=body)

    return VoiceGatewayClient(transport=httpx.MockTransport(answer))


class TestOpen:
    @pytest.mark.asyncio
    async def test_the_request_and_the_answer(self):
        seen: list[httpx.Request] = []
        client = _client(201, OPENED, seen)
        opened = await client.open_session(
            ENGINE, model="desk-voice", session_id="live_7"
        )
        assert (opened.session_id, opened.url, opened.ticket, opened.version) == (
            "live_7",
            "wss://desk.example/live-audio",
            "ticket-88",
            1,
        )
        assert "ticket-88" not in repr(opened)
        await client.open_session(ENGINE, model="desk-voice")
        named, plain = seen
        assert str(named.url) == "https://voice.example/v1/live/sessions"
        assert named.headers["Authorization"] == "Bearer sk-engine-31"
        assert json.loads(named.content) == {
            "transport": {"type": "websocket"},
            "model": "desk-voice",
            "session_id": "live_7",
        }
        assert json.loads(plain.content) == {
            "transport": {"type": "websocket"},
            "model": "desk-voice",
        }

    @pytest.mark.parametrize(
        "change",
        [
            {"session_id": "live_8"},  # not the one that was asked for
            {"url": "https://desk.example/live-audio"},
            {"ticket": ""},
            {"ticket": 5},
            {"version": None},
            {"version": True},
        ],
    )
    @pytest.mark.asyncio
    async def test_an_answer_a_page_could_not_use_is_refused(self, change):
        with pytest.raises(GatewayRefused) as refused:
            await _client(201, {**OPENED, **change}).open_session(
                ENGINE, model="desk-voice", session_id="live_7"
            )
        assert (refused.value.status, refused.value.code) == (502, "gateway_failed")

    @pytest.mark.asyncio
    async def test_the_gateways_own_reason_reaches_the_page(self):
        body = {"error": {"code": "session_over", "message": "This talk is over"}}
        with pytest.raises(GatewayRefused) as refused:
            await _client(409, body).open_session(ENGINE, model="desk-voice")
        assert (refused.value.status, refused.value.code, str(refused.value)) == (
            409,
            "session_over",
            "This talk is over",
        )


class TestTryOut:
    """``POST {api_base}/live/tests``, answered line by line."""

    @pytest.mark.asyncio
    async def test_the_lines_as_they_come(self):
        seen: list[httpx.Request] = []

        def answer(request: httpx.Request) -> httpx.Response:
            seen.append(request)
            lines = ['{"type": "started", "runs": 3}', "no json", '{"runs": 1}', "[]"]
            return httpx.Response(200, content="\n".join([*lines, '{"type": "run"}']))

        client = VoiceGatewayClient(transport=httpx.MockTransport(answer))
        test = await client.open_test(ENGINE, {"runs": 3})
        lines = [line async for line in test.lines()]
        await test.aclose()
        assert lines == [{"type": "started", "runs": 3}, {"type": "run"}]
        [request] = seen
        assert str(request.url) == "https://voice.example/v1/live/tests"
        assert request.headers["Authorization"] == "Bearer sk-engine-31"
        assert json.loads(request.content) == {"runs": 3}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "error", "asked", "code", "words"),
        [
            (404, None, 409, "no_voice_tests", "Update the gateway"),
            (
                400,
                {"code": "instructions_too_long", "message": "9000 tokens, room 8000"},
                422,
                "instructions_too_long",
                "room 8000",
            ),
            (413, None, 422, "invalid_test", "refused the test"),
            (
                400,
                {"code": "no_quick_check", "message": "No servers 5W."},
                409,
                "no_quick_check",
                "servers 5W",
            ),
            (
                404,
                {"code": "no_pipeline", "message": "old"},
                409,
                "no_pipeline",
                "cannot take a voice of its own",
            ),
            (
                400,
                {
                    "code": "invalid_pipeline",
                    "message": "a text that is not passed on",
                    "param": "pipeline.tts.settings.speed",
                },
                409,
                "invalid_pipeline",
                "refuses engine.tts.settings.speed)",
            ),
            (
                409,
                {"code": "test_running", "message": "Another test 7Q is running."},
                409,
                "test_running",
                "test 7Q",
            ),
        ],
    )
    async def test_why_there_is_no_test(self, status, error, asked, code, words):
        client = _client(status, {"error": error} if error else None)
        with pytest.raises(GatewayRefused) as refused:
            await client.open_test(ENGINE, {})
        assert (refused.value.status, refused.value.code) == (asked, code)
        assert words in str(refused.value)

    @pytest.mark.asyncio
    async def test_a_gateway_that_does_not_answer(self):
        def nobody(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("no route")

        client = VoiceGatewayClient(transport=httpx.MockTransport(nobody))
        with pytest.raises(GatewayRefused) as refused:
            await client.open_test(ENGINE, {})
        assert (refused.value.status, refused.value.code) == (
            503,
            "gateway_unreachable",
        )


class TestHangUp:
    @pytest.mark.parametrize(
        "status, ended",
        [(200, True), (204, True), (404, False), (409, False), (410, False)],
    )
    @pytest.mark.asyncio
    async def test_whether_it_was_running(self, status, ended):
        seen: list[httpx.Request] = []
        client = _client(status, {}, seen)
        assert await client.hang_up(ENGINE, "live_7/../x") is ended
        assert seen[0].url.raw_path == b"/v1/live/sessions/live_7%2F..%2Fx/hangup"

    @pytest.mark.asyncio
    async def test_a_ringing_session_is_turned_away(self):
        """An engine hangs up only a talk that began."""
        seen: list[httpx.Request] = []
        await _client(200, {}, seen).turn_away(ENGINE, "live_7")
        assert seen[0].url.path == "/v1/live/sessions/live_7/reject"
        assert json.loads(seen[0].content) == {"status_code": 480}
        with pytest.raises(GatewayRefused):
            await _client(500, {}).turn_away(ENGINE, "live_7")

    @pytest.mark.parametrize("status", [401, 429, 500, 503])
    @pytest.mark.asyncio
    async def test_an_engine_that_does_not_say_is_no_end(self, status):
        with pytest.raises(GatewayRefused):
            await _client(status, {}).hang_up(ENGINE, "live_7")


def _listed(owner="srw-voice-gateway", **more) -> dict:
    data = [{"id": "night-porter", "owned_by": owner, "label": "Porter"}]
    return {"object": "list", "data": data, **more}


class TestAbout:
    """``GET {api_base}/models``: whether keys may be sent there at all."""

    @pytest.mark.asyncio
    async def test_what_a_gateway_says_of_itself(self):
        seen: list[httpx.Request] = []
        about = await _client(200, _listed(pipeline=2), seen).about(ENGINE)
        assert about.own_voices == 2
        assert about.installed["night-porter"]["label"] == "Porter"
        [request] = seen
        assert (request.method, str(request.url)) == (
            "GET",
            "https://voice.example/v1/models",
        )
        assert request.headers["Authorization"] == "Bearer sk-engine-31"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("said", [{}, {"pipeline": "2"}, {"pipeline": True}])
    async def test_one_from_before_has_voices_and_takes_none(self, said):
        about = await _client(200, _listed(**said)).about(ENGINE)
        assert (about.own_voices, list(about.installed)) == (0, ["night-porter"])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "body"),
        [
            (200, _listed("openai", pipeline=2)),
            (200, {"data": [], "pipeline": 2}),
            (200, {"pipeline": 2}),
            (200, ["pipeline"]),
            (404, {"error": {"code": "not_found"}}),
        ],
    )
    async def test_whoever_is_not_ours_can_do_nothing(self, status, body):
        about = await _client(status, body).about(ENGINE)
        assert (about.own_voices, dict(about.installed)) == (0, {})

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [401, 503])
    async def test_no_answer_is_not_a_no(self, status):
        with pytest.raises(GatewayRefused) as refused:
            await _client(status, {}).about(ENGINE)
        assert refused.value.status == 502


class TestGiveVoice:
    """``POST …/pipeline``: its body holds the keys of the voice's models."""

    KEY = "sk-of-the-model-93"
    PUSH = {"model": "own:porter", "llm": {"api_key": KEY}}

    @pytest.mark.asyncio
    async def test_it_goes_to_the_session(self):
        seen: list[httpx.Request] = []
        await _client(200, {}, seen).give_voice(ENGINE, "rtc_4/x", self.PUSH)
        [request] = seen
        assert request.url.raw_path == b"/v1/live/sessions/rtc_4%2Fx/pipeline"
        assert json.loads(request.content) == self.PUSH

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "error", "asked", "code", "at"),
        [
            (409, {"code": "busy"}, 409, "busy", None),
            (
                400,
                {"code": "invalid_pipeline", "param": "backup.llm.top_p"},
                409,
                "invalid_pipeline",
                "backup.llm.top_p",
            ),
            (
                400,
                {"code": "invalid_pipeline", "param": f"llm {KEY}"},
                409,
                "invalid_pipeline",
                None,
            ),
            (
                400,
                {"code": "instructions_too_long"},
                409,
                "instructions_too_long",
                None,
            ),
            (404, {"code": "no_pipeline"}, 409, "no_pipeline", None),
            (409, {"code": "odd-4"}, 409, "odd-4", None),
            (409, {"code": f"odd {KEY}"}, 409, "gateway_refused", None),
            (500, {"code": "unknown-5"}, 502, "gateway_failed", None),
        ],
    )
    async def test_a_refusal_says_nothing_of_the_message(
        self, caplog, status, error, asked, code, at
    ):
        error = {**error, "message": f"your body was {self.KEY}"}
        with caplog.at_level("DEBUG"), pytest.raises(GatewayRefused) as refused:
            await _client(status, {"error": error}).give_voice(ENGINE, "s", self.PUSH)
        exc = refused.value
        assert (exc.status, exc.code, exc.at) == (asked, code, at)
        assert self.KEY not in f"{exc!r} {exc} {exc.__cause__!r} {caplog.text}"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("first", [500, None])
    async def test_it_is_sent_once_more_when_nothing_usable_came(self, first):
        answers = [first, 200]

        def answer(request: httpx.Request) -> httpx.Response:
            status = answers.pop(0)
            if status is None:
                raise httpx.ReadTimeout("late", request=request)
            return httpx.Response(status, json={})

        client = VoiceGatewayClient(transport=httpx.MockTransport(answer))
        await client.give_voice(ENGINE, "s", self.PUSH)
        assert answers == []
