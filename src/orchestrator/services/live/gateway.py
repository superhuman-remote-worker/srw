"""Orchestrator → voice gateway: a ringing session for a page; browser_live_talk.md §4.1, §4.2.

A phone call rings at SRW's voice gateway and the gateway tells SRW. A page's
talk goes the other way: SRW asks the gateway for a session that rings, and gets
the address and the one-time ticket the page connects with. From then on both are
the same session to the job, its driver and the gateway.

``POST {api_base}/live/sessions``, with the line's own engine key:

- request ``{"transport": {"type": "websocket"}, "model"}``: the model the accept
  will name, so that the session's place at that voice is taken now, before a job
  exists. ``"session_id"`` when the caller sent an ``Idempotency-Key``: the id the
  session must get. The same id again gets the same answer (the same ticket)
  while no page has connected, and 409 afterwards;
- answer 201 ``{"session_id", "url", "ticket", "version"}``;
- 404: a gateway from before pages could talk, or one without the entry;
- 400 ``model_not_found``: the gateway has no such voice;
- 409: refused with a reason (``busy``: no free place at one of the voice's
  servers).

A gateway without pages answers 404 whatever the request holds, and a field it
does not know changes nothing at one that has them. OpenAI's own endpoint never
gets this request: a page's talk on a GPT-Live line has another
(``services/live/direct.py``).

The ticket opens the talk's sound to whoever has it: it goes to the page and
nowhere else, no log, no row.

``POST {api_base}/live/sessions/{id}/hangup`` ends a talk whose job is deleted
(``services/live/retire.py``). OpenAI has the same path, so it ends a phone call
or a page's talk on a GPT-Live line as well.

``POST {api_base}/live/tests`` tries a voice out in writing (``services/live/
tryout.py``). It is answered line by line while the test runs, and closing the
connection ends it. A gateway from before that answers 404.
"""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import quote, urlsplit

import httpx

from shared.live_voice.tryout import MAX_TEST_SECONDS

logger = logging.getLogger(__name__)

TRANSPORT = "websocket"
#: A session that rings is made without touching a model, so it is quick.
OPEN_TIMEOUT_SECONDS = 10.0
HANG_UP_TIMEOUT_SECONDS = 5.0
#: The longest silence in a test's answer: it ends by itself before that.
TEST_TIMEOUT_SECONDS = MAX_TEST_SECONDS + 15.0
#: "Temporarily unavailable", what a refused phone call gets too.
TURNED_AWAY_STATUS = 480

BUSY_MESSAGE = "This voice is in use: every line of it is taken. Try again in a moment."


class GatewayRefused(Exception):
    """The gateway made no session, or no test. ``status`` and ``code`` are what SRW answers
    its own caller with; ``str(exc)`` is a sentence to show."""

    def __init__(self, status: int, code: str, message: str):
        super().__init__(message)
        self.status = status
        self.code = code


@dataclass(frozen=True)
class OpenedSession:
    session_id: str
    url: str
    version: int
    ticket: str = field(repr=False)


def _error_of(response: httpx.Response) -> tuple[Any, Any]:
    try:
        body = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    error = error if isinstance(error, dict) else {}
    return error.get("code"), error.get("message")


def _refused(response: httpx.Response) -> GatewayRefused:
    code, message = _error_of(response)
    if response.status_code in (404, 405):
        return GatewayRefused(
            409,
            "no_audio_socket",
            "This voice gateway has no audio socket, so a page cannot talk to it. "
            "Update the gateway, or turn its entry on "
            "(voiceGateway.audioSocket.enabled).",
        )
    if response.status_code == 400 and code == "model_not_found":
        return GatewayRefused(
            409,
            "no_live_voice_model",
            "The voice gateway does not have the line's voice (Admin → Models "
            "names one its configuration does not).",
        )
    if response.status_code == 409:
        code = code if isinstance(code, str) and code else "busy"
        if code == "busy":
            message = BUSY_MESSAGE
        elif not isinstance(message, str) or not message:
            message = "The voice gateway refused the talk"
        return GatewayRefused(409, code[:80], message[:300])
    if response.status_code in (401, 403):
        return GatewayRefused(
            502,
            "gateway_refused",
            "The voice gateway did not accept SRW's key for this voice (Admin → Models).",
        )
    return GatewayRefused(
        502,
        "gateway_failed",
        f"The voice gateway answered HTTP {response.status_code}",
    )


def _test_refused(response: httpx.Response) -> GatewayRefused:
    code, message = _error_of(response)
    if response.status_code in (404, 405):
        return GatewayRefused(
            409,
            "no_voice_tests",
            "This voice gateway cannot try out this voice in writing yet. Update the "
            "gateway.",
        )
    if code in ("no_text_test", "no_quick_check"):
        return GatewayRefused(409, code, str(message)[:300])
    if response.status_code in (400, 413) and code != "model_not_found":
        code = code if isinstance(code, str) and code else "invalid_test"
        if not isinstance(message, str) or not message:
            message = "The voice gateway refused the test"
        return GatewayRefused(422, code[:80], message[:300])
    return _refused(response)


class OpenedTest:
    """A test that runs at the gateway, until :meth:`aclose`."""

    def __init__(self, client: httpx.AsyncClient, response: httpx.Response):
        self._client = client
        self._response = response

    async def lines(self) -> AsyncIterator[dict[str, Any]]:
        """What the gateway says of it, one object after the other. It ends
        early when the gateway goes away."""
        try:
            async for text in self._response.aiter_lines():
                try:
                    line = json.loads(text)
                except ValueError:
                    continue
                if isinstance(line, dict) and isinstance(line.get("type"), str):
                    yield line
        except httpx.HTTPError as exc:
            logger.warning("A voice's test broke off (%s)", type(exc).__name__)

    async def aclose(self) -> None:
        await self._response.aclose()
        await self._client.aclose()


class VoiceGatewayClient:
    def __init__(self, *, transport: Any = None):
        self._transport = transport

    async def open_session(
        self, engine: dict[str, Any], *, model: str, session_id: str | None = None
    ) -> OpenedSession:
        """A ringing session at the line's gateway (``engine`` is what
        ``exchange.live_engine`` says of ``model``), or :class:`GatewayRefused`."""
        body: dict[str, Any] = {"transport": {"type": TRANSPORT}, "model": model}
        if session_id is not None:
            body["session_id"] = session_id
        response = await self._post(
            engine, "/live/sessions", body, timeout=OPEN_TIMEOUT_SECONDS
        )
        if response.status_code not in (200, 201):
            raise _refused(response)
        opened = _opened(response)
        if opened is None or (session_id and opened.session_id != session_id):
            raise GatewayRefused(
                502,
                "gateway_failed",
                "The voice gateway answered in a way this version does not know",
            )
        return opened

    async def hang_up(self, engine: dict[str, Any], session_id: str) -> bool:
        """End a session. ``True``: it was running until now; ``False``: the
        engine has no such session that runs. :class:`GatewayRefused` when the
        engine did not say."""
        response = await self._post(
            engine,
            f"/live/sessions/{quote(session_id, safe='')}/hangup",
            None,
            timeout=HANG_UP_TIMEOUT_SECONDS,
        )
        if response.status_code in (404, 409, 410):
            return False
        if not response.is_success:
            raise _refused(response)
        return True

    async def open_test(
        self, engine: dict[str, Any], body: dict[str, Any]
    ) -> OpenedTest:
        """A voice tried out in writing, or :class:`GatewayRefused`. Whoever gets
        it closes it."""
        timeout = httpx.Timeout(OPEN_TIMEOUT_SECONDS, read=TEST_TIMEOUT_SECONDS)
        client = httpx.AsyncClient(timeout=timeout, transport=self._transport)
        opened = False
        try:
            response = await client.send(
                client.build_request(
                    "POST",
                    engine["api_base"] + "/live/tests",
                    json=body,
                    headers={"Authorization": f"Bearer {engine['api_key']}"},
                ),
                stream=True,
            )
            if response.status_code != 200:
                await response.aread()
                raise _test_refused(response)
            opened = True
            return OpenedTest(client, response)
        except httpx.HTTPError as exc:
            raise _unreachable(exc) from None
        finally:
            if not opened:
                await client.aclose()

    async def turn_away(self, engine: dict[str, Any], session_id: str) -> None:
        """Refuse a session that still rings, so that it holds no place. An
        engine hangs up only a talk that began (:meth:`hang_up`)."""
        response = await self._post(
            engine,
            f"/live/sessions/{quote(session_id, safe='')}/reject",
            {"status_code": TURNED_AWAY_STATUS},
            timeout=HANG_UP_TIMEOUT_SECONDS,
        )
        if not response.is_success and response.status_code not in (404, 409, 410):
            raise _refused(response)

    async def _post(
        self,
        engine: dict[str, Any],
        path: str,
        body: dict[str, Any] | None,
        *,
        timeout: float,
    ) -> httpx.Response:
        try:
            async with httpx.AsyncClient(
                timeout=timeout, transport=self._transport
            ) as client:
                return await client.post(
                    engine["api_base"] + path,
                    json=body,
                    headers={"Authorization": f"Bearer {engine['api_key']}"},
                )
        except httpx.HTTPError as exc:
            raise _unreachable(exc) from None


def _unreachable(exc: httpx.HTTPError) -> GatewayRefused:
    logger.warning("The voice gateway did not answer (%s)", type(exc).__name__)
    return GatewayRefused(
        503, "gateway_unreachable", "The voice gateway did not answer"
    )


def _opened(response: httpx.Response) -> OpenedSession | None:
    try:
        body = response.json()
    except ValueError:
        return None
    if not isinstance(body, dict):
        return None
    sid, url, ticket = (body.get(key) for key in ("session_id", "url", "ticket"))
    version = body.get("version")
    if not all(isinstance(value, str) and value for value in (sid, url, ticket)):
        return None
    if urlsplit(url).scheme not in ("ws", "wss"):
        return None
    if not isinstance(version, int) or isinstance(version, bool):
        return None
    return OpenedSession(session_id=sid, url=url, version=version, ticket=ticket)


__all__ = [
    "TRANSPORT",
    "GatewayRefused",
    "OpenedSession",
    "OpenedTest",
    "VoiceGatewayClient",
]
