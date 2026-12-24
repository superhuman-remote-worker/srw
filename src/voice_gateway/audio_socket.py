"""Talks over a WebSocket; knowledge-base/knowledge/features/browser_live_talk.md §4.2.

A page, or whatever else opens a WebSocket, brings its sound to the gateway
and takes the voice's. ``docs/voice-gateway.md`` is the public contract;
this module is its server side, version 1.

``Gateway.create`` makes the session and hands out a ticket. The page opens
``GET /live-audio`` on this source's own listener (the API's port is never
reachable from a browser) and gives the ticket in its first frame, before or
after SRW accepts the talk. ``ready`` follows once both have happened; from
then on sound flows, and the page has to keep sending it.

Logs carry session ids and outcomes; never tickets, instructions or words.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import math
import re
import secrets
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import aiohttp
from aiohttp import web

from voice_gateway.errors import ConfigError
from voice_gateway.interfaces import SAMPLE_RATE
from voice_gateway.media import BYTES_PER_MS, FRAME_S, MediaPort, listen_address
from voice_gateway.session import VOICE_FAILED, ProtocolError

if TYPE_CHECKING:
    from voice_gateway.server import Gateway
    from voice_gateway.session import Session

logger = logging.getLogger(__name__)

#: The contract's version; what breaks an older page gets the next one.
VERSION = 1
PATH = "/live-audio"
AUDIO = {"type": "audio/pcm", "rate": SAMPLE_RATE, "channels": 1}

# Close codes. 1000 and 1011 end a talk, the others refuse a connection.
NORMAL = 1000
GATEWAY_FAILED = 1011
BAD_HELLO = 4400
BAD_TICKET = 4401
BAD_VERSION = 4406
HAS_A_PAGE = 4409

#: A ping this often; a page that does not answer within half of it is gone.
HEARTBEAT_S = 5.0
#: How long the last words to a page and its goodbye may take.
CLOSE_S = 2.0
#: How long a page may take to answer ``flush``. Without an answer its next
#: report of what it played counts from the gateway's own estimate.
FLUSHED_S = 1.0
#: How long one frame may take to leave; a page that takes no more is gone.
STALLED_S = 5.0
#: What a page that has not come yet is told when it comes.
EARLY_MESSAGES = 200


@dataclass(frozen=True)
class SocketSettings:
    host: str = "127.0.0.1"
    port: int = 18442
    #: The address a page opens, as it is given out with the ticket.
    public_url: str = ""
    #: Whose pages may connect; ``*`` is any.
    origins: frozenset[str] = frozenset()
    hello_timeout_s: float = 5.0
    silence_timeout_s: float = 5.0
    connect_timeout_s: float = 10.0
    max_message_bytes: int = 64 * 1024
    #: Open connections that have not shown a ticket yet.
    max_waiting: int = 50
    #: How far sound is sent ahead of the page's ear. The page drops its own
    #: queue on ``flush``, so more than a phone's costs nothing.
    lead_ms: int = 200


def _object(data) -> dict | None:
    try:
        value = json.loads(data)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _milliseconds(value) -> float | None:
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        return None
    return float(value)


class SocketPort(MediaPort):
    """One page: its sound (AudioPort) and what it shows (Display).

    Everything for the page goes through one queue and one writer, so no
    call here waits for a slow page and ``flush`` stays between the sound
    before it and the sound after it."""

    padded = False

    def __init__(self, session: Session, *, lead_ms: int, clock=None):
        super().__init__(
            session.id, lead_frames=lead_ms / (FRAME_S * 1000), clock=clock
        )
        self.session = session
        #: Kept until a page has used it, so that a repeated create can give
        #: it out again.
        self.ticket: str | None = secrets.token_urlsafe(32)
        self.ws: web.WebSocketResponse | None = None
        self.accepted = False
        #: The page went away or stayed silent; its talk ends for that.
        self.lost = False
        self.last_sound = 0.0
        #: Set once the page has been told goodbye.
        self.gone = asyncio.Event()
        self._out: deque[str | bytes] = deque()
        self._queued = asyncio.Event()
        self._last = False
        #: Set when the page takes nothing more.
        self.stalled = asyncio.Event()
        self._writer: asyncio.Task | None = None
        #: Hears the page; True once the page has ended the talk itself.
        self.reader: asyncio.Task[bool] | None = None
        self._early: deque[dict] = deque(maxlen=EARLY_MESSAGES)
        self._early_state: dict | None = None
        # What was heard, in ms. ``_sent`` is where the page's queue ends;
        # at ``_heard_at`` the page had played up to ``_heard`` and goes on
        # in real time. ``_shift`` turns the page's count into this one.
        self._sent = 0.0
        self._heard = 0.0
        self._heard_at = 0.0
        self._shift: float | None = 0.0
        self._reported = 0.0
        #: Where the flushes stood that the page has not answered yet.
        self._cuts: deque[tuple[float, float]] = deque()

    # -- the talk opens -------------------------------------------------------------

    def connect(self, ws: web.WebSocketResponse) -> None:
        self.ws, self.ticket = ws, None
        self._writer = asyncio.create_task(self._write())
        self._open()

    def accept(self) -> None:
        self.accepted = True
        self._open()

    def _open(self) -> None:
        """Once the page is there and SRW has accepted, sound may flow."""
        if self.ws is None or not self.accepted or self.started.is_set():
            return
        self.last_sound = self.clock()
        self.begin()
        self._tell(
            type="ready",
            version=VERSION,
            session_id=self.session.id,
            audio={"in": AUDIO, "out": AUDIO},
        )
        if self._early_state is not None:
            self._tell(**self._early_state)
        for message in self._early:
            self._tell(**message)
        self._early.clear()

    async def finish(self, reason: str, code: int) -> None:
        """The talk is over: say why, then close the socket."""
        try:
            await self.close()
            if self.ws is None:
                return
            if not self.ws.closed:
                self._drop_sound()
                for message in self._early:  # an error may be the reason
                    self._push(json.dumps(message))
                self._push(json.dumps({"type": "closed", "reason": reason}))
                self._last = True
                await asyncio.wait({self._writer}, timeout=CLOSE_S)
            self._writer.cancel()
            await asyncio.gather(self._writer, return_exceptions=True)
            # Under a reader, aiohttp's close drops the connection at once
            # instead of waiting for the page's answer; the page still sends
            # sound then, and its reset could overtake the close frame.
            if self.reader is not None:
                self.reader.cancel()
                await asyncio.wait({self.reader})
            async with asyncio.timeout(CLOSE_S):
                await self.ws.close(code=code)
        except TimeoutError:
            pass  # the handler returns and the connection goes with it
        finally:
            self.gone.set()

    # -- Display --------------------------------------------------------------------

    def state(self, state: str) -> None:
        self._tell(type="state", state=state)

    def transcript(self, item_id: str, speaker: str, text: str, final: bool) -> None:
        self._tell(
            type="transcript", id=item_id, speaker=speaker, text=text, final=final
        )

    def error(self, code: str, message: str, fatal: bool) -> None:
        self._tell(type="error", code=code, message=message, fatal=fatal)

    def timing(self, turn: int, times: dict) -> None:
        self._tell(type="timing", turn=turn, **times)

    def _tell(self, **message) -> None:
        if self.started.is_set():
            self._push(json.dumps(message, ensure_ascii=False))
        elif message["type"] == "state":
            self._early_state = message
        else:
            self._early.append(message)

    # -- sound to the page ------------------------------------------------------------

    async def _send(self, frame: bytes) -> None:
        now = self.clock()
        heard = self._position(now)
        if heard >= self._sent:  # the page had nothing left: this plays now
            self._heard, self._heard_at = self._sent, now
        self._sent += len(frame) / BYTES_PER_MS
        self._push(frame)

    async def flush(self) -> None:
        now = self.clock()
        self._heard = self._sent = self._position(now)
        self._heard_at = now
        self._drop_sound()
        await super().flush()

    async def _drop(self) -> None:
        if self.started.is_set():
            self._cuts.append((self._heard, self.clock()))
            self._tell(type="flush")

    def _drop_sound(self) -> None:
        self._out = deque(item for item in self._out if isinstance(item, str))

    def _push(self, item: str | bytes) -> None:
        self._out.append(item)
        self._queued.set()

    async def _write(self) -> None:
        try:
            while True:
                while self._out:
                    item = self._out.popleft()
                    send = (
                        self.ws.send_bytes
                        if isinstance(item, bytes)
                        else self.ws.send_str
                    )
                    async with asyncio.timeout(STALLED_S):
                        await send(item)
                if self._last:
                    return
                self._queued.clear()
                await self._queued.wait()
        except TimeoutError:
            self.stalled.set()
        except (ConnectionError, RuntimeError):
            pass  # the page is gone; the reader ends the talk

    # -- what the page heard ----------------------------------------------------------

    def played_ms(self) -> int:
        """The page's own count when it reports one, carried on in real time
        between two reports; without reports, time since the sound was sent."""
        return round(self._position(self.clock()))

    def _position(self, now: float) -> float:
        return min(self._sent, self._heard + (now - self._heard_at) * 1000)

    def played(self, ms: float) -> None:
        """The page has played ``ms`` of the gateway's sound since ``ready``."""
        now = self.clock()
        while self._cuts and now - self._cuts[0][1] >= FLUSHED_S:
            self._cuts.popleft()  # a page that does not answer ``flush``
            self._shift = None
        if self._cuts:
            return  # from before the flush, or not to be told apart from it
        if self._shift is None:
            self._reported = self._position(now)
            self._shift = self._reported - ms
        heard = min(ms + self._shift, self._sent)
        # A report without progress says that nothing plays, and that is
        # known already. Holding on to it would keep the voice "audible"
        # for good when a page lost a little of its sound on the way.
        if heard > self._reported:
            self._reported = self._heard = heard
            self._heard_at = now

    def flushed(self, played_ms: float) -> None:
        """The page's answer to the oldest open ``flush``: what it had played
        when it dropped its queue. Its count goes on from there, and so does
        the gateway's from where it stood."""
        if self._cuts:
            self._reported, _ = self._cuts.popleft()
            self._shift = self._reported - played_ms

    # -- sound from the page ----------------------------------------------------------

    def sound(self, data: bytes) -> None:
        if not self.started.is_set() or len(data) < 2:
            return  # nobody listens yet
        self.last_sound = self.clock()
        self.feed(data[: len(data) & ~1])


class SocketSource:
    """The CallSource of talks over a WebSocket, with its own listener."""

    def __init__(self, settings: SocketSettings):
        self.settings = settings
        self.ports: dict[str, SocketPort] = {}  # by session id
        self.tickets: dict[bytes, SocketPort] = {}  # by the ticket's digest
        self.waiting = 0
        self.tasks: set[asyncio.Task] = set()
        self.app = web.Application()
        self.app.router.add_get(PATH, self.handle)
        self.runner: web.AppRunner | None = None

    # -- lifecycle ------------------------------------------------------------------

    async def start(self, gateway: Gateway) -> None:
        self.runner = web.AppRunner(self.app, access_log=None, shutdown_timeout=CLOSE_S)
        await self.runner.setup()
        await web.TCPSite(self.runner, self.settings.host, self.settings.port).start()

    async def stop(self) -> None:
        """The gateway has closed every session; let each page hear it."""
        if self.tasks:
            await asyncio.wait(tuple(self.tasks), timeout=2 * CLOSE_S)
        tasks = tuple(self.tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if self.runner is not None:
            await self.runner.cleanup()
            self.runner = None

    def spawn(self, coroutine) -> asyncio.Task:
        task = asyncio.create_task(coroutine)
        self.tasks.add(task)
        task.add_done_callback(self.tasks.discard)
        return task

    # -- the ticket -----------------------------------------------------------------

    def offer(self, session: Session) -> dict:
        """What a page needs to join ``session``: the same as long as no page
        has used it, then 409."""
        if session.state == "closed":
            raise ProtocolError(409, "session_over", "This talk is over.")
        port = self.ports.get(session.id)
        if port is None:
            port = SocketPort(session, lead_ms=self.settings.lead_ms)
            self.ports[session.id] = port
            self.tickets[_digest(port.ticket)] = port
            session.display = port
            self.spawn(self.see_off(port))
        if port.ticket is None:
            raise ProtocolError(
                409, "already_connected", "This talk is already open on a page."
            )
        return {
            "session_id": session.id,
            "url": self.settings.public_url,
            "ticket": port.ticket,
            "version": VERSION,
        }

    async def see_off(self, port: SocketPort) -> None:
        """However the talk ends, tell the page why and forget it. A page
        that comes a moment too late is still told: SRW's refusal can be
        faster than the page."""
        await port.session.closed.wait()
        self.ports.pop(port.session.id, None)
        for digest in [d for d, owner in self.tickets.items() if owner is port]:
            if port.ws is None:
                asyncio.get_running_loop().call_later(
                    self.settings.connect_timeout_s, self.tickets.pop, digest, None
                )
            else:
                self.tickets.pop(digest)
        await port.finish(*self.ending(port))

    def ending(self, port: SocketPort) -> tuple[str, int]:
        """Why the talk ended, in the page's words, and the close code."""
        session = port.session
        refused = "busy" if session.reject_status == 486 else "rejected"
        reason = {"reject": refused, "timeout": "expired"}.get(
            session.decision, session.close_reason
        )
        failed = reason == VOICE_FAILED or (
            reason == "connection_lost" and not port.lost
        )
        return reason, GATEWAY_FAILED if failed else NORMAL

    # -- CallSource -----------------------------------------------------------------

    async def answer(self, session: Session) -> None:
        port = self.ports.get(session.id)
        if port is None:
            raise ProtocolError(409, "session_not_active", "the talk has no page")
        session.audio = port
        port.accept()
        self.spawn(self.watch(port))

    async def reject(self, session: Session, status_code: int) -> None:
        pass  # the session closes right after; see_off tells the page

    async def refer(self, session: Session, target_uri: str) -> None:
        raise ProtocolError(
            409, "no_transfer", "a talk over the audio socket has no transfer"
        )

    async def hangup(self, session: Session) -> None:
        pass  # the session closes right after; see_off tells the page

    async def undelivered(self, session: Session) -> None:
        """SRW refused the webhook for good, so nobody will take the talk."""
        async with session.lock:
            if session.state == "ringing":
                session.decision = "reject"
                await session.close("close_requested")

    async def watch(self, port: SocketPort) -> None:
        """An accepted talk needs its page, and then the page's sound."""
        limit = self.settings.silence_timeout_s
        if await self.over(port, self.settings.connect_timeout_s, port.started):
            return
        if not port.started.is_set():
            await self.lose(port, "no page came")
            return
        while (quiet := port.clock() - port.last_sound) < limit:
            if await self.over(port, limit - quiet + 0.001, port.stalled):
                return
            if port.stalled.is_set():
                await self.lose(port, "the page stopped reading")
                return
        port.error("no_sound", f"no sound arrived for {limit:g} s", True)
        await self.lose(port, "the page sent no sound")

    async def over(self, port: SocketPort, wait_s: float, *others) -> bool:
        """Whether the talk ended within ``wait_s``, or before one of
        ``others`` happened."""
        waits = [
            asyncio.create_task(event.wait())
            for event in (port.session.closed, *others)
        ]
        try:
            await asyncio.wait(
                waits, timeout=wait_s, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for wait in waits:
                wait.cancel()
        return port.session.closed.is_set()

    async def lose(self, port: SocketPort, why: str) -> None:
        session = port.session
        async with session.lock:
            if session.state != "closed":
                logger.info("call %s: %s", session.id, why)
                port.lost = True
                await session.close("connection_lost")

    # -- the page's socket ------------------------------------------------------------

    def welcome(self, origin: str | None) -> bool:
        """A browser names the page's origin. Others need not: the check
        keeps foreign pages from using a visitor's browser, no more."""
        origins = self.settings.origins
        return origin is None or "*" in origins or origin.lower() in origins

    async def handle(self, request: web.Request) -> web.StreamResponse:
        if not self.welcome(request.headers.get("Origin")):
            logger.warning(
                "refused a page of %s: the socket source's allowed_origins "
                "lists the origins that may connect",
                _name(request.headers["Origin"]) or "an unknown origin",
            )
            return web.Response(status=403)
        if self.waiting >= self.settings.max_waiting:
            return web.Response(status=503)
        ws = web.WebSocketResponse(
            compress=False,
            heartbeat=HEARTBEAT_S,
            max_msg_size=self.settings.max_message_bytes,
            timeout=CLOSE_S,
        )
        self.waiting += 1
        try:
            await ws.prepare(request)
            port = await self.greet(ws)
        finally:
            self.waiting -= 1
        if port is not None:
            await self.listen(port, ws)
        return ws

    async def greet(self, ws: web.WebSocketResponse) -> SocketPort | None:
        """The first frame: a page with a good ticket joins its talk, any
        other connection is closed."""
        try:
            first = await ws.receive(timeout=self.settings.hello_timeout_s)
        except TimeoutError:
            await ws.close(code=BAD_HELLO, message=b"no hello")
            return None
        if ws.closed:
            return None
        hello = _object(first.data) if first.type == aiohttp.WSMsgType.TEXT else None
        if (
            hello is None
            or hello.get("type") != "hello"
            or type(hello.get("version")) is not int
            or not isinstance(hello.get("ticket"), str)
        ):
            await ws.close(code=BAD_HELLO, message=b"bad hello")
            return None
        if hello["version"] != VERSION:
            await ws.close(code=BAD_VERSION, message=b"version 1 is spoken here")
            return None
        port = self.tickets.get(_digest(hello["ticket"]))
        if port is None:
            await ws.close(code=BAD_TICKET, message=b"unknown ticket")
            return None
        if port.ws is not None:
            await ws.close(code=HAS_A_PAGE, message=b"the talk has a page already")
            return None
        if port.session.state == "closed":
            reason, code = self.ending(port)
            await ws.send_json({"type": "closed", "reason": reason})
            await ws.close(code=code)
            return None
        port.connect(ws)
        logger.info(
            "call %s: page connected (%s)",
            port.session.id,
            _name(hello.get("client")) or "unnamed",
        )
        return port

    async def listen(self, port: SocketPort, ws: web.WebSocketResponse) -> None:
        session = port.session
        port.reader = asyncio.create_task(self.hear(port, ws))
        try:
            await asyncio.wait({port.reader})
        finally:
            port.reader.cancel()
        if port.reader.cancelled():
            pass  # the talk is over and ``finish`` closes the socket
        elif port.reader.result():
            async with session.lock:
                if session.state != "closed":
                    await session.close("remote_hangup")
        else:
            await self.lose(port, "the page's connection broke")
        # see_off may still be saying goodbye over this connection.
        try:
            await asyncio.wait_for(port.gone.wait(), 2 * CLOSE_S)
        except TimeoutError:
            pass

    async def hear(self, port: SocketPort, ws: web.WebSocketResponse) -> bool:
        """What the page sends, until it ends the talk (True) or is lost."""
        while True:
            message = await ws.receive()
            if message.type == aiohttp.WSMsgType.BINARY:
                port.sound(message.data)
            elif message.type == aiohttp.WSMsgType.TEXT:
                if self.command(port, _object(message.data) or {}):
                    return True
            else:
                return message.type == aiohttp.WSMsgType.CLOSE

    def command(self, port: SocketPort, message: dict) -> bool:
        """One text frame of the page; True when it ends the talk. What this
        version does not know is ignored: pages may be newer."""
        kind, session = message.get("type"), port.session
        if kind == "end":
            return True
        if kind == "played":
            if (ms := _milliseconds(message.get("ms"))) is not None:
                port.played(ms)
        elif kind == "flushed":
            if (ms := _milliseconds(message.get("played_ms"))) is not None:
                port.flushed(ms)
        elif kind == "interrupt" and session.state == "active":
            interrupt = getattr(session.engine, "interrupt", None)
            if interrupt is not None:
                # Not here: the voice's flush is answered over this reader.
                self.spawn(interrupt(session))
        return False


def _party(name: str) -> str:
    """A line or a caller as a phone call's From and To carry one. SRW shows
    the part before the ``@``; the whole name stands in front of it."""
    user = re.sub(r"[^\w.+-]+", "-", name).strip("-") or "unknown"
    shown = "".join(c for c in name if c.isprintable() and c not in '<>"\\')
    return f'"{shown.strip()}" <sip:{user}@gateway.example>'


def call_headers(line: str, caller: str) -> list[dict]:
    """The webhook headers of a talk that belongs to a line."""
    return [
        {"name": "From", "value": _party(caller)},
        {"name": "To", "value": _party(line)},
    ]


def _digest(ticket: str) -> bytes:
    return hashlib.sha256(ticket.encode("utf-8", "surrogatepass")).digest()


def _name(value) -> str:
    """A client's name for the log: short, and nothing that could forge one."""
    if not isinstance(value, str):
        return ""
    return re.sub(r"[^\w .:/()+-]", "", value, flags=re.ASCII)[:60].strip()


# -- settings ---------------------------------------------------------------------------------


def _origin(value: str) -> str:
    """``scheme://host[:port]`` as a browser writes it; ValueError otherwise."""
    if value in {"*", "null"}:
        return value
    url = urlsplit(value)
    if (
        url.scheme not in {"http", "https"}
        or not url.hostname
        or url.username
        or url.path not in {"", "/"}
        or url.query
        or url.fragment
    ):
        raise ValueError
    host = f"[{url.hostname}]" if ":" in url.hostname else url.hostname
    default = {"http": 80, "https": 443}[url.scheme]
    port = f":{url.port}" if url.port not in (None, default) else ""
    return f"{url.scheme}://{host}{port}".lower()


def _public_url(settings: dict, host: str, port: int) -> str:
    value = settings.get("public_url")
    if value is None:
        if host in {"0.0.0.0", "::"}:
            raise ConfigError(
                "source.public_url is needed: the address a page opens, "
                "such as wss://srw.example.com/live-audio"
            )
        return f"ws://{f'[{host}]' if ':' in host else host}:{port}{PATH}"
    try:
        url = urlsplit(value.strip())
        if (
            url.scheme not in {"ws", "wss"}
            or not url.hostname
            or url.username
            or url.query
            or url.fragment
        ):
            raise ValueError
        _ = url.port
    except (AttributeError, ValueError):
        raise ConfigError(
            "source.public_url must be a ws:// or wss:// address without "
            "credentials, query or fragment"
        ) from None
    if url.path in {"", "/"}:
        url = url._replace(path=PATH)
    return url.geturl()


def socket_kind(settings: dict, base: Path) -> Callable[[], SocketSource]:
    """The ``socket`` source kind: talks over the audio socket."""
    numbers = {
        # name: (default, lowest, highest)
        "hello_timeout_s": (5.0, 0.5, 60.0),
        "silence_timeout_s": (5.0, 1.0, 300.0),
        "connect_timeout_s": (10.0, 1.0, 300.0),
        "max_message_bytes": (64 * 1024, 1024, 1024 * 1024),
        "max_waiting": (50, 1, 10_000),
        "lead_ms": (200, 20, 2000),
    }
    allowed = {"listen", "public_url", "allowed_origins", *numbers}
    if unknown := sorted(str(k) for k in settings.keys() - allowed):
        raise ConfigError(
            f"source contains unknown socket settings: {', '.join(unknown)}"
        )
    listen = settings.get("listen", "127.0.0.1:18442")
    if not isinstance(listen, str):
        raise ConfigError("source.listen must be an IP address (or localhost) and port")
    host, port = listen_address(listen.strip(), "source.listen")
    public_url = _public_url(settings, host, port)
    listed = settings.get("allowed_origins") or []
    try:
        if not isinstance(listed, list):
            raise ValueError
        origins = {_origin(item.strip()) for item in listed}
    except (AttributeError, ValueError):
        raise ConfigError(
            "source.allowed_origins must be a list of origins such as "
            "https://srw.example.com, or * for any"
        ) from None
    # The installation's own pages: the address the socket is published at.
    own = urlsplit(public_url)
    scheme = "https" if own.scheme == "wss" else "http"
    origins.add(_origin(f"{scheme}://{own.netloc}"))
    values = {}
    for name, (default, low, high) in numbers.items():
        value = settings.get(name, default)
        whole = isinstance(default, int)
        if (
            type(value) not in ((int,) if whole else (int, float))
            or not low <= value <= high
        ):
            kind = "an integer" if whole else "a number"
            raise ConfigError(f"source.{name} must be {kind} from {low} to {high}")
        values[name] = value
    parsed = SocketSettings(
        host=host,
        port=port,
        public_url=public_url,
        origins=frozenset(origins),
        **values,
    )
    return lambda: SocketSource(parsed)
