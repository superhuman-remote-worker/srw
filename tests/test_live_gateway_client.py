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
