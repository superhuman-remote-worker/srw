"""A fake voice gateway with an audio socket, as the orchestrator sees it.

:class:`FakeGptLive` is the gateway's session API already; this adds the one
request a page's talk begins with (browser_live_talk.md §4.1, §4.2):
``POST /v1/live/sessions`` with ``{"transport": {"type": "websocket"}}`` answers
201 with ``{session_id, url, ticket, version}``. A ``model`` that is not in
``voices`` (when set) is refused. A ``session_id`` in the request
names the session: the same one again gets the same ticket, until a page has
connected (:meth:`connect_page`).

``mode`` makes it an old gateway (``"old"``: 404), one whose places are taken
(``"busy"``) or one that answers nonsense (``"broken"``).
"""

from __future__ import annotations

import asyncio
import uuid
from typing import Any

from aiohttp import web

from tests._fake_gpt_live import FakeGptLive, FakeSession

SOCKET_URL = "wss://desk.example/live-audio"


class FakeAudioGateway(FakeGptLive):
    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.mode = "socket"
        #: The profiles this gateway has; ``None``: whatever is asked for.
        self.voices: set[str] | None = None
        #: The voices whose places are all taken.
        self.full: set[str] = set()
        #: Every create request's body, in order.
        self.creates: list[dict[str, Any]] = []
        self.tickets: dict[str, str] = {}
        self.connected: set[str] = set()
        #: Answers no create before so many have arrived.
        self.together: asyncio.Barrier | None = None

    def connect_page(self, session_id: str) -> None:
        self.connected.add(session_id)

    def ringing(self) -> list[str]:
        """The sessions that hold a place and that nobody decided about."""
        return [sid for sid, one in self.sessions.items() if one.status == "pending"]

    async def _control(self, request: web.Request) -> web.Response:
        # As voice_gateway.session: only a talk that began can be hung up.
        if (
            request.match_info["action"] == "hangup"
            and request.match_info["sid"] in self.ringing()
        ):
            return self._error(409, "session_not_active", "session is not active")
        return await super()._control(request)

    async def _create(self, request: web.Request) -> web.Response:
        if not self._authorized(request):
            return self._error(401, "invalid_api_key", "bad key")
        self.creates.append(await request.json())
        if self.together is not None:
            await self.together.wait()
        if self.mode == "old":
            return web.json_response({"error": {"message": "Not Found"}}, status=404)
        if self.mode == "busy":
            return self._error(409, "busy", "2 of 2 places at tts are taken")
        if self.mode == "broken":
            return web.json_response({"ok": True}, status=201)
        body = self.creates[-1]
        if self.voices is not None and body.get("model") not in self.voices:
            return self._error(400, "model_not_found", "unknown model profile")
        if body.get("model") in self.full:
            return self._error(409, "busy", "1 of 1 places at tts are taken")
        assert body["transport"] == {"type": "websocket"}
        sid = body.get("session_id") or f"live_{uuid.uuid4().hex}"
        if sid in self.connected:
            return self._error(409, "already_connected", "a page has connected")
        if sid not in self.sessions:
            self.sessions[sid] = FakeSession(session_id=sid)
            self.tickets[sid] = f"ticket-{uuid.uuid4().hex}"
        return web.json_response(
            {
                "session_id": sid,
                "url": SOCKET_URL,
                "ticket": self.tickets[sid],
                "version": 1,
            },
            status=201,
        )
