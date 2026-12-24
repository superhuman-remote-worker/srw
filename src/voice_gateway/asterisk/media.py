"""Call audio over chan_websocket; knowledge-base/knowledge/features/local_voice_gateway.md §4.2–4.3.

Asterisk's externalMedia channel connects out to the gateway (the entry in
websocket_client.conf) for every call. Its first text frame is MEDIA_START
(JSON control messages, ``chan_websocket.conf``) naming the channel id the
gateway chose, which ties the socket to its call. Binary frames carry slin16:
16 kHz PCM16 little-endian, 640 bytes per 20 ms.

Playback is paced by ``media.MediaPort``, a few frames ahead of the caller,
so a flush (barge-in) drops almost everything locally and FLUSH_MEDIA drops
the rest in Asterisk. Asterisk re-times frames itself, but would queue up to
20 s; nothing is buffered on disk on either side.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import logging

import aiohttp
from aiohttp import web

from voice_gateway.interfaces import FRAME_BYTES
from voice_gateway.media import MediaPort

logger = logging.getLogger(__name__)

MEDIA_FORMAT = "slin16"
PROTOCOL = "media"


class AsteriskPort(MediaPort):
    """The AudioPort of one phone call, in chan_websocket's words."""

    def __init__(self, channel_id: str, **options):
        super().__init__(channel_id, **options)
        self.ws: web.WebSocketResponse | None = None

    def attach(self, ws: web.WebSocketResponse) -> None:
        self.ws = ws
        self.begin()

    async def _send(self, frame: bytes) -> None:
        await self.ws.send_bytes(frame)

    async def _drop(self) -> None:
        if self.ws is not None and not self.ws.closed:
            try:
                await self.ws.send_str(json.dumps({"command": "FLUSH_MEDIA"}))
            except ConnectionError:
                pass

    def control(self, message: dict) -> None:
        event = message.get("event")
        if event == "MEDIA_XOFF":
            self.pause(True)
        elif event == "MEDIA_XON":
            self.pause(False)
        elif event == "ERROR":
            logger.warning("media %s: Asterisk reported an error", self.channel_id)


def _parse_listen(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    return host.strip("[]"), int(port)


class MediaServer:
    """Listener for Asterisk's per-call media connections."""

    def __init__(
        self,
        listen: str,
        user: str,
        password: str,
        *,
        start_timeout_s: float = 5.0,
    ):
        self.host, self.port = _parse_listen(listen)
        self._auth = hashlib.sha256(
            b"Basic " + base64.b64encode(f"{user}:{password}".encode())
        ).digest()
        self.start_timeout_s = start_timeout_s
        self.expected: dict[str, AsteriskPort] = {}
        self.app = web.Application()
        self.app.router.add_get("/media", self.handle)
        self.runner: web.AppRunner | None = None

    def expect(self, port: AsteriskPort) -> None:
        self.expected[port.channel_id] = port

    def forget(self, channel_id: str) -> None:
        self.expected.pop(channel_id, None)

    async def start(self) -> None:
        self.runner = web.AppRunner(self.app, access_log=None)
        await self.runner.setup()
        await web.TCPSite(self.runner, self.host, self.port).start()

    async def stop(self) -> None:
        if self.runner is not None:
            await self.runner.cleanup()
            self.runner = None

    async def handle(self, request: web.Request) -> web.StreamResponse:
        offered = hashlib.sha256(request.headers.get("Authorization", "").encode())
        if not hmac.compare_digest(offered.digest(), self._auth):
            return web.Response(status=401)
        ws = web.WebSocketResponse(
            protocols=(PROTOCOL,), max_msg_size=1024 * 1024, compress=False
        )
        await ws.prepare(request)
        port = None
        try:
            first = await ws.receive(timeout=self.start_timeout_s)
            start = (
                json.loads(first.data) if first.type == aiohttp.WSMsgType.TEXT else {}
            )
            if not isinstance(start, dict) or start.get("event") != "MEDIA_START":
                logger.warning("media connection without MEDIA_START; closing")
                return ws
            port = self.expected.pop(str(start.get("channel_id")), None)
            if port is None:
                logger.warning("media connection for an unknown channel; closing")
                return ws
            if (
                start.get("format") != MEDIA_FORMAT
                or start.get("optimal_frame_size") != FRAME_BYTES
            ):
                logger.error(
                    "media %s: expected %s in %d-byte frames, got %s/%s",
                    port.channel_id,
                    MEDIA_FORMAT,
                    FRAME_BYTES,
                    start.get("format"),
                    start.get("optimal_frame_size"),
                )
                return ws
            port.attach(ws)
            async for message in ws:
                if message.type == aiohttp.WSMsgType.BINARY:
                    port.feed(message.data)
                elif message.type == aiohttp.WSMsgType.TEXT:
                    try:
                        control = json.loads(message.data)
                    except ValueError:
                        continue
                    if isinstance(control, dict):
                        port.control(control)
        except (TimeoutError, ValueError, ConnectionError):
            pass
        finally:
            if port is not None:
                await port.close()
            await ws.close()
        return ws
