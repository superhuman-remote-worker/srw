"""HTTP, sideband and webhook transport; knowledge-base/knowledge/features/local_voice_gateway.md §4.1."""

from __future__ import annotations

import asyncio
import base64
import gc
import hashlib
import hmac
import json
import logging
import re
import time
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from urllib.parse import quote

import aiohttp
from aiohttp import web

from shared.live_voice.push import (
    MAX_PUSH_BYTES,
    PIPELINE_VERSION,
    check_push,
    is_installed,
)
from shared.live_voice.schema import Refused
from shared.live_voice.tryout import MAX_TEST_BYTES, TESTS_VERSION
from voice_gateway.audio_socket import SocketSource, call_headers
from voice_gateway.config import Config
from voice_gateway.engines import about, build_engines, cascade
from voice_gateway.interfaces import CallSource, Engine
from voice_gateway.places import Places
from voice_gateway.scripted import ScriptedCallSource
from voice_gateway.session import ProtocolError, Session
from voice_gateway.sources import build_sources
from voice_gateway.tryouts import STOPPED, Tryouts

# One line per call event: session id, line, outcome. Never phone numbers,
# instructions or anything the caller or the voice says.
logger = logging.getLogger(__name__)

#: The longest name a page's creator may give for who is calling.
MAX_CALLER = 80
SESSION_ID = re.compile(r"live_[0-9a-f]{32}")


def sign_webhook(key: bytes, webhook_id: str, timestamp: int, body: bytes) -> str:
    """Standard Webhooks HMAC; independent of the agent/orchestrator runtime."""
    signed = f"{webhook_id}.{timestamp}.".encode() + body
    return "v1," + base64.b64encode(hmac.digest(key, signed, "sha256")).decode()


@web.middleware
async def errors(request: web.Request, handler):
    try:
        return await handler(request)
    except ProtocolError as exc:
        error = {
            "type": "invalid_request_error",
            "code": exc.code,
            "message": exc.message,
        }
        if exc.param is not None:
            error["param"] = exc.param
        return web.json_response({"error": error}, status=exc.status)
    except web.HTTPException as exc:
        return web.json_response(
            {"error": {"code": "invalid_request", "message": exc.reason}},
            status=exc.status,
        )


async def object_body(request: web.Request) -> dict:
    if not request.can_read_body:
        return {}
    try:
        body = await request.json()
    except (ValueError, UnicodeError):
        raise ProtocolError(400, "invalid_body", "body must be a JSON object") from None
    if not isinstance(body, dict):
        raise ProtocolError(400, "invalid_body", "body must be a JSON object")
    return body


async def pushed_body(
    request: web.Request,
    most: int = MAX_PUSH_BYTES,
    too_large: str = "pipeline_too_large",
    what: str = "A voice",
) -> object:
    """The JSON of a pushed voice. It holds keys, so no error tells more of it
    than that it is not JSON."""
    raw = bytearray()
    async for piece in request.content.iter_chunked(16 * 1024):
        raw += piece
        if len(raw) > most:
            raise ProtocolError(
                413, too_large, f"{what} may be at most {most // 1024} KiB."
            )
    try:
        body = json.loads(raw)
    except (ValueError, RecursionError):
        body = None
    if not isinstance(body, dict):
        raise ProtocolError(400, "invalid_body", "body must be a JSON object")
    return body


class Gateway:
    """Sources create calls here; protocol handlers operate only on Sessions."""

    def __init__(
        self,
        config: Config,
        *,
        source: CallSource | None = None,
        sources: Sequence[CallSource] | None = None,
        engines: Mapping[str, Callable[[], Engine]] | None = None,
        ringing_timeout_s: float = 15.0,
        replay_window_s: float = 3.0,
        usage_interval_s: float = 5.0,
        retention_s: float | None = None,
    ):
        self.config = config
        # The test-control API reads a call's commands after the job has
        # finished, which can take minutes; a real call needs no history.
        if retention_s is None:
            retention_s = 600.0 if config.test_control else 60.0
        self.retention_s = retention_s
        if source is not None:
            sources = (source,)
        elif sources is None:
            sources = [
                make() for make in build_sources(config.sources, config.base_dir)
            ]
        self.sources: tuple[CallSource, ...] = tuple(sources)
        self.socket: SocketSource | None = next(
            (s for s in self.sources if isinstance(s, SocketSource)), None
        )
        # Calls of the test-control API: the first way in that needs no page.
        self.source: CallSource = next(
            (s for s in self.sources if s is not self.socket), ScriptedCallSource()
        )
        self.engines = (
            engines
            if engines is not None
            else build_engines(config.profiles, config.base_dir)
        )
        self.ringing_timeout_s, self.replay_window_s = (
            ringing_timeout_s,
            replay_window_s,
        )
        self.usage_interval_s = usage_interval_s
        self.sessions: dict[str, Session] = {}
        self.places = Places(self.engines, self.sessions, config.max_sessions)
        self.tryouts = Tryouts(self)
        #: Whether a talk may bring a voice of its own (``push``).
        self.own_voices = cascade.available()
        self.tasks: set[asyncio.Task] = set()
        self.sockets: set[web.WebSocketResponse] = set()
        self.http: aiohttp.ClientSession | None = None
        self.app = web.Application(
            middlewares=[errors, self.authorize], client_max_size=1024 * 1024
        )
        self.app.router.add_get("/v1/models", self.models)
        self.app.router.add_post("/v1/live/tests", self.test)
        self.app.router.add_post("/v1/live/sessions", self.create)
        self.app.router.add_post("/v1/live/sessions/{sid}/pipeline", self.push)
        self.app.router.add_post("/v1/live/sessions/{sid}/{action}", self.control)
        self.app.router.add_get("/v1/live/sessions/{sid}/attach", self.attach)
        if config.test_control:
            self.app.router.add_post("/test/calls", self.incoming)
            self.app.router.add_get("/test/calls/{sid}", self.state)
            self.app.router.add_get("/test/calls/{sid}/commands", self.commands)
            self.app.router.add_post("/test/calls/{sid}/{action}", self.test_action)
        self.app.on_shutdown.append(self.shutdown)
        self.app.cleanup_ctx.append(self.lifecycle)

    @web.middleware
    async def authorize(self, request: web.Request, handler):
        candidate = request.headers.get("Authorization", "").encode()
        digest = hashlib.sha256(candidate).digest()
        # Compare every key, including during key rotation, without early exit.
        matched = False
        for key in self.config.api_keys:
            matched |= hmac.compare_digest(
                digest, hashlib.sha256(b"Bearer " + key).digest()
            )
        if not matched:
            raise ProtocolError(401, "invalid_api_key", "invalid API key")
        return await handler(request)

    async def lifecycle(self, app):
        async with aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=5)
        ) as http:
            self.http = http
            # Before the first call, and beside the event loop: importing an
            # engine takes most of a second.
            for engine in self.engines.values():
                if (preload := getattr(engine, "preload", None)) is not None:
                    await asyncio.to_thread(preload)
            if self.own_voices:
                await asyncio.to_thread(cascade.preload)
            # A source with connections of its own (Asterisk, the audio
            # socket) runs alongside the app; the scripted source has nothing
            # to start.
            started = []
            try:
                for source in self.sources:
                    if (start := getattr(source, "start", None)) is not None:
                        started.append(source)
                        await start(self)
                yield
            finally:
                await self.shutdown(app)
                for source in started:
                    if (stop := getattr(source, "stop", None)) is not None:
                        await stop()
                self.http = None

    async def shutdown(self, app) -> None:
        self.tryouts.end(STOPPED)
        tasks = tuple(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for session in self.sessions.values():
            async with session.lock:
                await session.close("connection_lost")
        await asyncio.gather(
            *(ws.close() for ws in tuple(self.sockets)), return_exceptions=True
        )

    async def models(self, request: web.Request) -> web.Response:
        """The profiles as an OpenAI-style model list, each declaring
        ``live_voice``: SRW's Admin → Models tests the endpoint and imports
        the profiles from it, whatever they are named, and a page shows and
        copies what is behind each (``about``). ``pipeline`` says that a talk
        may bring a voice of its own, and which message (``push``); ``tests``
        that a voice can be tried out (``tryouts.py``)."""
        ability = {"pipeline": PIPELINE_VERSION} if self.own_voices else {}
        return web.json_response(
            {
                "object": "list",
                "tests": TESTS_VERSION,
                **ability,
                "data": [
                    {
                        "id": name,
                        "object": "model",
                        "owned_by": "srw-voice-gateway",
                        "capabilities": ["live_voice"],
                        **about(
                            profile,
                            self.engines.get(name),
                            self.config.pipeline_defaults,
                        ),
                    }
                    for name, profile in sorted(self.config.profiles.items())
                ],
            }
        )

    def spawn(self, coroutine) -> None:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)

    def session(self, request: web.Request) -> Session:
        session = self.sessions.get(request.match_info["sid"])
        if session is None:
            raise ProtocolError(404, "session_id_not_found", "no such session")
        return session

    def incoming_call(
        self,
        line_name: str | None,
        sip_headers: list[dict],
        source: CallSource | None = None,
        *,
        session_id: str | None = None,
        model: str | None = None,
        servers: Iterable[tuple[str, int | None]] | None = None,
    ) -> Session:
        """Source ingress: publish an incoming real or scripted call. SRW
        learns of it over its line's webhook; without a line whoever created
        the call tells SRW. Without a free place at the voice's servers the
        call is refused as ``busy`` and SRW never hears of it (``servers``:
        see ``Places.take``)."""
        line = None
        if line_name is not None:
            line = self.config.lines.get(line_name)
            if line is None:
                raise ProtocolError(404, "line_not_found", "no such line")
        session = Session(
            line,
            sip_headers,
            source or self.source,
            self.engines,
            replay_window_s=self.replay_window_s,
            record=self.config.test_control,
            session_id=session_id,
            admit=self.tryouts.take,
        )
        self.tryouts.take(session, model, servers)
        self.sessions[session.id] = session
        logger.info(
            "call %s ringing on %s",
            session.id,
            "the audio socket" if line is None else f"line {line_name}",
        )
        self.spawn(self.ringing_deadline(session))
        if line is not None:
            self.spawn(self.deliver_webhook(session))
        self.spawn(self.usage_loop(session))
        self.spawn(self.retire(session))
        return session

    async def retire(self, session: Session) -> None:
        """Forget a closed call after a grace period; later requests get 404.
        Its voice goes at once, a pushed one with its keys: an engine is full
        of cycles, which Python would leave for minutes (a collection takes
        about 30 ms, less than the voice plays ahead)."""
        await session.closed.wait()
        logger.info(
            "call %s closed: %s after %.1f s",
            session.id,
            session.close_reason,
            session.seconds,
        )
        async with session.lock:  # until its engine has stopped
            if session.forget():
                gc.collect()
        await asyncio.sleep(self.retention_s)
        self.sessions.pop(session.id, None)

    async def ringing_deadline(self, session: Session) -> None:
        try:
            await asyncio.wait_for(session.decided.wait(), self.ringing_timeout_s)
        except TimeoutError:
            await session.expire()

    async def usage_loop(self, session: Session) -> None:
        await session.decided.wait()
        while session.state == "active":
            await asyncio.sleep(self.usage_interval_s)
            if session.state == "active":
                session.usage()
                session.prune()

    async def deliver_webhook(self, session: Session) -> None:
        # Keep body and webhook-id stable across retries: the orchestrator
        # deduplicates deliveries by webhook-id. Never follow a redirect with
        # signed metadata, or log a response which might echo credentials.
        body = json.dumps(
            {
                "object": "event",
                "id": "evt_" + uuid.uuid4().hex,
                "type": "live.transport.incoming",
                "created_at": int(time.time()),
                "data": {
                    "type": "sip",
                    "session_id": session.id,
                    "sip_headers": session.sip_headers,
                },
            }
        ).encode()
        webhook_id = "wh_" + uuid.uuid4().hex
        url = (
            self.config.orchestrator_url
            + "/api/live/webhooks/"
            + quote(session.line.connector_id, safe="")
        )
        delay = 0.25
        deadline = time.monotonic() + self.ringing_timeout_s
        while session.state == "ringing":
            timestamp = int(time.time())
            headers = {
                "Content-Type": "application/json",
                "webhook-id": webhook_id,
                "webhook-timestamp": str(timestamp),
                "webhook-signature": sign_webhook(
                    session.line.webhook_key, webhook_id, timestamp, body
                ),
            }
            try:
                async with self.http.post(
                    url,
                    data=body,
                    headers=headers,
                    allow_redirects=False,
                    ssl=self.config.webhook_verify_ssl,
                ) as response:
                    status = response.status
            except (aiohttp.ClientError, TimeoutError):
                status = 0
            session.webhook_responses.append(status)
            logger.info(
                "call %s webhook answered %s", session.id, status or "no response"
            )
            session.notify()
            if 200 <= status < 300:
                return
            if status and status < 500 and status not in {408, 429}:
                # A phone rings on until its deadline; a page is told now.
                undelivered = getattr(session.source, "undelivered", None)
                if undelivered is not None:
                    await undelivered(session)
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0 or session.state != "ringing":
                return
            try:
                await asyncio.wait_for(session.decided.wait(), min(delay, remaining))
                return
            except TimeoutError:
                delay = min(delay * 2, 2.0)

    async def create(self, request: web.Request) -> web.Response:
        """A talk over the audio socket: a ringing session, and the address
        and ticket its page opens (docs/voice-gateway.md).

        With ``line`` the session is a call on that line and its webhook goes
        out, so SRW starts the job by itself; without it the creator does. A
        creator that names the ``session_id`` may ask again: the talk and its
        ticket stay the same until a page has used it. ``model``, the profile
        the accept will name, makes sure of its place now instead of then;
        ``pipeline`` says that the talk gets a voice of its own. ``test``
        stands alone: the gateway itself accepts such a talk (``tryouts.py``)."""
        if self.socket is None:
            raise ProtocolError(
                404, "no_audio_socket", "This gateway has no audio socket."
            )
        body = await object_body(request)
        transport, line = body.get("transport"), body.get("line")
        kind = transport.get("type") if isinstance(transport, dict) else None
        session_id = body.get("session_id")
        if session_id is not None and not (
            isinstance(session_id, str) and SESSION_ID.fullmatch(session_id)
        ):
            raise ProtocolError(
                400,
                "invalid_session_id",
                "session_id must be live_ and 32 lowercase hex digits",
            )
        session = self.sessions.get(session_id)
        if session is not None:
            named = session.line.name if session.line else None
            if session.source is not self.socket or (kind, line) != (
                "websocket",
                named,
            ):
                raise ProtocolError(
                    409,
                    "session_mismatch",
                    "This session_id belongs to a talk that was asked for differently.",
                )
            return self.offer(session)
        if kind != "websocket":
            raise ProtocolError(
                400, "unsupported_transport", "transport.type must be websocket"
            )
        if "test" in body:
            if other := body.keys() & {"line", "caller", "model", "pipeline"}:
                raise ProtocolError(
                    400,
                    "invalid_test",
                    f"{min(other)} does not stand beside test",
                    min(other),
                )
            return self.offer(self.tryouts.talk(body["test"], session_id))
        if line is not None and not isinstance(line, str):
            raise ProtocolError(400, "invalid_line", "line must be a line's name")
        caller = body.get("caller", "browser")
        if not isinstance(caller, str) or not 0 < len(caller.strip()) <= MAX_CALLER:
            raise ProtocolError(
                400, "invalid_caller", f"caller must be 1 to {MAX_CALLER} characters"
            )
        model = body.get("model")
        if model is not None and (
            not isinstance(model, str) or model not in self.engines
        ):
            raise ProtocolError(400, "model_not_found", "unknown model profile")
        own = body.get("pipeline", False)
        if not isinstance(own, bool) or (own and model is not None):
            raise ProtocolError(
                400,
                "invalid_pipeline",
                "pipeline must be true or false, and stands without model",
                "pipeline",
            )
        if own:
            self.require_own_voices()
        return self.offer(
            self.incoming_call(
                line,
                [] if line is None else call_headers(line, caller),
                self.socket,
                session_id=session_id,
                model=model,
                servers=() if own else None,
            )
        )

    def offer(self, session: Session) -> web.Response:
        return web.json_response(
            self.socket.offer(session),
            status=201,
            headers={"Cache-Control": "no-store"},
        )

    def require_own_voices(self) -> None:
        if not self.own_voices:
            raise ProtocolError(
                404, "no_pipeline", "This gateway cannot run a voice of its own."
            )

    async def push(self, request: web.Request) -> web.Response:
        """A voice for this ringing talk alone: three stages with their keys
        (docs/voice-gateway.md, ``shared.live_voice.push``). Neither the log
        nor an answer tells more of it than its fields' names."""
        session = self.session(request)
        self.require_own_voices()
        body = await pushed_body(request)
        try:
            push = check_push(body)
        except Refused as exc:
            raise ProtocolError(
                400, "invalid_pipeline", str(exc), exc.at or None
            ) from None
        voice = self.voice(push, "model")
        if (part := push.get("backup")) is not None:
            backup = self.voice(part, "backup.model")
            if not backup.fits(part["instructions"]):
                raise ProtocolError(
                    400,
                    "instructions_too_long",
                    "The backup's instructions leave no room for a talk in its "
                    "talking model's window.",
                    "backup.instructions",
                )
            voice = cascade.WithBackup(
                voice, backup, part["instructions"], part.get("voice")
            )
        await session.push(push["model"], voice)
        logger.info(
            "call %s has a voice of its own%s",
            session.id,
            "" if part is None else " and a backup",
        )
        return web.Response(status=200)

    async def test(self, request: web.Request) -> web.StreamResponse:
        """A voice tried out in writing, answered line by line."""
        body = await pushed_body(request, MAX_TEST_BYTES, "test_too_large", "A test")
        return await self.tryouts.written(request, body)

    def voice(self, part: dict, at: str) -> cascade.CascadeFactory:
        """One voice of a push: put together, or named and installed here."""
        if not is_installed(part):
            return cascade.pushed_voice(part, self.config.pipeline_defaults)
        voice = self.engines.get(part["model"])
        if voice is None:
            raise ProtocolError(400, "model_not_found", "unknown model profile", at)
        if not isinstance(voice, cascade.CascadeFactory):
            raise ProtocolError(
                400,
                "invalid_pipeline",
                f"{at} is a profile that cannot hand a talk over or take one",
                at,
            )
        return voice

    async def control(self, request: web.Request) -> web.Response:
        session = self.session(request)
        action = request.match_info["action"]
        await session.control(action, await object_body(request))
        logger.info("call %s %s", session.id, action)
        return web.Response(status=200)

    async def attach(self, request: web.Request) -> web.StreamResponse:
        session = self.session(request)
        session.require_active()
        ws = web.WebSocketResponse(compress=False, max_msg_size=1024 * 1024)
        await ws.prepare(request)
        self.sockets.add(ws)
        # Accept/close can run while the handshake drains. If the call closed,
        # finish this socket; its next attach gets the normal HTTP 409.
        if session.state != "active":
            await ws.close()
            self.sockets.discard(ws)
            return ws
        replay, queue = session.subscribe()
        logger.info("call %s attached (%d)", session.id, session.attach_count)

        async def write():
            try:
                for event in replay:
                    await ws.send_json(event)
                while True:
                    event = await queue.get()
                    if event is None:
                        break
                    await asyncio.wait_for(ws.send_json(event), 5)
                    if event["type"] == "session.closed":
                        break
            except (ConnectionError, TimeoutError, RuntimeError):
                pass
            finally:
                await ws.close()

        writer = asyncio.create_task(write())
        try:
            async for message in ws:
                if message.type != aiohttp.WSMsgType.TEXT:
                    if message.type == aiohttp.WSMsgType.BINARY:
                        await ws.close(code=1003, message=b"text frames required")
                    continue
                try:
                    command = json.loads(message.data)
                    if not isinstance(command, dict) or not isinstance(
                        command.get("type"), str
                    ):
                        raise ValueError
                except (ValueError, UnicodeError):
                    session.emit(
                        "error",
                        target=queue,
                        error={
                            "type": "invalid_request_error",
                            "code": "invalid_command",
                            "message": "expected a JSON command object",
                        },
                    )
                    continue
                await session.command(command, queue)
        finally:
            session.subscribers.discard(queue)
            session.notify()
            writer.cancel()
            await asyncio.gather(writer, return_exceptions=True)
            self.sockets.discard(ws)
        return ws

    async def incoming(self, request: web.Request) -> web.Response:
        body = await object_body(request)
        line = body.get("line")
        if not isinstance(line, str):
            raise ProtocolError(400, "invalid_line", "line is required")
        headers = body.get("sip_headers")
        if headers is None:
            headers = []
            for field, name in (("from_number", "From"), ("to_number", "To")):
                value = body.get(field)
                if not isinstance(value, str) or not value.strip():
                    raise ProtocolError(
                        400, "invalid_number", "from_number and to_number are required"
                    )
                headers.append({"name": name, "value": f"sip:{value}@gateway.example"})
        if (
            not isinstance(headers, list)
            or not all(
                isinstance(h, dict)
                and isinstance(h.get("name"), str)
                and isinstance(h.get("value"), str)
                for h in headers
            )
            or not {"from", "to"} <= {h["name"].lower() for h in headers}
        ):
            raise ProtocolError(
                400,
                "invalid_sip_headers",
                "sip_headers needs From and To name/value pairs",
            )
        session = self.incoming_call(line, headers)
        return web.json_response({"session_id": session.id}, status=201)

    async def state(self, request: web.Request) -> web.Response:
        return web.json_response(self.session(request).snapshot())

    async def test_action(self, request: web.Request) -> web.Response:
        session = self.session(request)
        body = await object_body(request)
        async with session.lock:
            action = request.match_info["action"]
            if action == "remote_hangup":
                await session.close("remote_hangup")
                return web.json_response({"ok": True})
            session.require_active()
            if action == "say":
                speaker, text = body.get("speaker", "caller"), body.get("text")
                if (
                    speaker not in {"caller", "assistant"}
                    or not isinstance(text, str)
                    or not text.strip()
                ):
                    raise ProtocolError(
                        400,
                        "invalid_transcript",
                        "speaker and nonempty text are required",
                    )
                for field in ("start_ms", "end_ms"):
                    if field in body and (
                        type(body[field]) is not int or body[field] < 0
                    ):
                        raise ProtocolError(
                            400,
                            "invalid_offset",
                            "offsets must be nonnegative integers",
                        )
                session.transcript(
                    speaker, text, body.get("start_ms"), body.get("end_ms")
                )
            elif action == "delegate":
                return web.json_response({"delegation_id": session.delegate()})
            elif action == "dtmf":
                digit = body.get("digit")
                if (
                    not isinstance(digit, str)
                    or len(digit) != 1
                    or digit not in "0123456789*#ABCD"
                ):
                    raise ProtocolError(400, "invalid_digit", "invalid DTMF digit")
                session.dtmf(digit)
            elif action == "usage":
                session.usage()
            else:
                raise ProtocolError(404, "unknown_action", "unknown action")
        return web.json_response({"ok": True})

    async def commands(self, request: web.Request) -> web.Response:
        session = self.session(request)
        try:
            after = int(request.query.get("after", "0"))
            timeout = float(request.query.get("timeout", "20"))
            if after < 0 or not 0 <= timeout <= 30:
                raise ValueError
        except ValueError:
            raise ProtocolError(
                400, "invalid_cursor", "after >= 0 and timeout 0..30 required"
            ) from None
        deadline = time.monotonic() + timeout
        while len(session.commands) <= after:
            changed = session.changed
            remaining = deadline - time.monotonic()
            if remaining <= 0 or session.state == "closed":
                return web.Response(status=204)
            try:
                await asyncio.wait_for(changed.wait(), remaining)
            except TimeoutError:
                return web.Response(status=204)
        return web.json_response(
            {"command": session.commands[after], "next_index": after + 1}
        )
