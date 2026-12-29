"""A fake Asterisk for the voice gateway's tests; local_voice_gateway.md §4.2.

FakeAsterisk answers the ARI calls the source makes, sends Stasis events over
the events WebSocket, and connects back to the gateway's media listener the
way chan_websocket does for an externalMedia channel. The real behaviour was
checked against Asterisk 22.11 with the WP0 bench (tests/voice_bench).
"""

from __future__ import annotations

import asyncio
import base64
import json

import aiohttp
from aiohttp import web

from voice_gateway.interfaces import FRAME_BYTES

PASSWORD = "ari-test-password"
HEADERS = {
    "From": ['"Anrufer" <sip:1000@pbx.test>;tag=a1'],
    "To": ["<sip:2000@addon.test;line=abcdefg>"],
    "Diversion": ["<sip:200@pbx.test>;reason=unconditional"],
}


async def until(predicate, timeout=3.0):
    async with asyncio.timeout(timeout):
        while not (result := predicate()):
            await asyncio.sleep(0.01)
        return result


class FakeAsterisk:
    """The ARI slice the source uses, plus chan_websocket's media connection."""

    def __init__(self):
        self.calls: list[tuple[str, str, dict]] = []
        self.ws: web.WebSocketResponse | None = None
        self.connects = 0
        self.headers: dict[str, dict[str, list[str]]] = {}
        self.variables: dict[str, dict[str, str]] = {}
        self.lines: dict[str, str] = {}
        self.channels: list[dict] = []
        self.media_url: str | None = None
        self.media: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self.media_mode = "connect"
        self.transfer = ("SUCCESS", "0")
        self.dial = "answer"
        self.continue_status: int | None = None
        self.tasks: set[asyncio.Task] = set()
        self.http: aiohttp.ClientSession | None = None
        self.app = web.Application()
        self.app.router.add_get("/ari/events", self.events)
        self.app.router.add_route("*", "/ari/{tail:.*}", self.rest)
        self.auth = "Basic " + base64.b64encode(f"srw:{PASSWORD}".encode()).decode()

    def spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def made(self, method: str, path: str, **params) -> bool:
        return any(
            m == method
            and p == path
            and all(q.get(k) == str(v) for k, v in params.items())
            for m, p, q in self.calls
        )

    async def emit(self, kind: str, channel: str, **data) -> None:
        await until(lambda: self.ws is not None and not self.ws.closed)
        await self.ws.send_json({"type": kind, "channel": {"id": channel}, **data})

    async def incoming(self, channel="caller-1", line="bench", headers=HEADERS):
        self.headers[channel] = headers
        self.lines[channel] = line
        self.variables.setdefault(channel, {})["SRW_PBX"] = "pbx.test:5060"
        await self.ws.send_json(
            {
                "type": "StasisStart",
                "args": [line],
                "channel": {"id": channel, "caller": {"number": "1000"}},
            }
        )

    async def events(self, request: web.Request) -> web.StreamResponse:
        if request.headers.get("Authorization") != self.auth:
            return web.Response(status=401)
        assert request.query["app"] == "srw-voice"
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.ws = ws
        self.connects += 1
        async for _ in ws:
            pass
        return ws

    async def rest(self, request: web.Request) -> web.Response:
        if request.headers.get("Authorization") != self.auth:
            return web.Response(status=401)
        path = "/" + request.match_info["tail"]
        params = dict(request.query)
        self.calls.append((request.method, path, params))
        parts = path.strip("/").split("/")
        if request.method == "GET" and path == "/channels":
            return web.json_response(self.channels)
        if request.method == "GET" and parts[-1] == "variable":
            name = params["variable"]
            if name.startswith("PJSIP_HEADER(read,"):
                header, index = name[len("PJSIP_HEADER(read,") : -1].split(",")
                values = self.headers.get(parts[1], {}).get(header, [])
                if int(index) > len(values):
                    return web.json_response(
                        {"message": "Error With Function"}, status=500
                    )
                return web.json_response({"value": values[int(index) - 1]})
            value = self.variables.get(parts[1], {}).get(name)
            if value is None:
                return web.json_response({"message": "not found"}, status=404)
            return web.json_response({"value": value})
        if request.method == "POST" and path == "/channels/externalMedia":
            if self.media_mode == "connect":
                self.spawn(
                    self.connect_media(params["channelId"], params["external_host"])
                )
            elif self.media_mode == "fail":
                # chan_websocket could not reach the gateway: ARI said 200,
                # then the channel ends.
                self.spawn(self.emit("ChannelDestroyed", params["channelId"], cause=3))
            return web.json_response({"id": params["channelId"]})
        if request.method == "POST" and parts[-1] == "continue":
            if self.continue_status is not None:
                return web.json_response(
                    {"message": "Channel not found"}, status=self.continue_status
                )
            if params.get("context") == "srw-handover":
                # The caller leaves the app; Bridge() takes the dial leg out.
                self.spawn(self.emit("StasisEnd", parts[1]))
            else:
                self.spawn(self.run_transfer(parts[1]))
        elif request.method == "POST" and len(parts) == 2 and "endpoint" in params:
            self.spawn(self.originate(parts[1], params["appArgs"]))
        elif request.method == "DELETE" and parts[0] == "channels":
            self.spawn(self.destroyed(parts[1]))
        return web.Response(status=204)

    async def connect_media(self, channel: str, connection: str) -> None:
        assert connection == "srw-gateway"
        ws = await self.http.ws_connect(
            self.media_url,
            headers={"Authorization": self.auth},
            protocols=("media",),
        )
        self.media[channel] = ws
        await ws.send_str(
            json.dumps(
                {
                    "event": "MEDIA_START",
                    "connection_id": connection,
                    "channel": f"WebSocket/{connection}/0x1",
                    "channel_id": channel,
                    "format": "slin16",
                    "optimal_frame_size": FRAME_BYTES,
                    "ptime": 20,
                }
            )
        )
        # Answered after MEDIA_START, then it enters the app.
        await self.emit("StasisStart", channel, args=[])

    async def run_transfer(self, channel: str) -> None:
        await self.emit("StasisEnd", channel)
        await self.emit(
            "StasisStart",
            channel,
            args=[self.lines[channel], "transfer", *self.transfer],
        )

    async def originate(self, channel: str, args: str) -> None:
        if self.dial == "answer":
            await self.emit("StasisStart", channel, args=[args])
        else:
            await self.emit("ChannelDestroyed", channel, cause=19)

    async def destroyed(self, channel: str) -> None:
        if channel in self.media:
            await self.media.pop(channel).close()
        await self.emit("ChannelDestroyed", channel, cause=16)
