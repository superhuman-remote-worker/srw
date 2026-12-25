"""One call's state and ordered timeline; knowledge-base/knowledge/features/local_voice_gateway.md §4.1."""

from __future__ import annotations

import asyncio
import time
import uuid
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from typing import Any

from shared.live_voice.push import MAX_INSTRUCTIONS
from voice_gateway.config import Line
from voice_gateway.interfaces import AudioPort, CallSource, Display, Engine

# GPT-Live counts its append budget in tokens (500). The driver clips to 1500
# code points and may add " …", so the gateway must accept a little more than
# 1500 characters or a clipped answer would never reach the caller.
MAX_APPEND_CHARS = 2000
APPEND_KINDS = {"instructions", "commentary", "thinking"}
STATES = {"listening", "thinking", "speaking"}
#: The code of the ``error`` right before the end of a call whose voice could
#: not go on. SRW marks the call's job as failed when it sees it.
VOICE_FAILED = "voice_failed"


class ProtocolError(Exception):
    def __init__(self, status: int, code: str, message: str, param: str | None = None):
        self.status, self.code, self.message = status, code, message
        #: The field of the request it is about.
        self.param = param


def _servers(voice: Any) -> tuple[Iterable | None, Iterable]:
    """The servers of a pushed voice and of its backup (``Places.take``)."""
    return voice and voice.servers, getattr(voice, "backup_servers", ())


class Session:
    """Lifecycle mutations are serialized; timeline publication never yields.

    An attach registers its queue and snapshots replay before yielding, so a
    live event cannot overtake replay. A slow subscriber is disconnected and
    can reattach without blocking the call or another subscriber.
    """

    def __init__(
        self,
        line: Line | None,
        headers: list[dict],
        source: CallSource,
        engine_factory: Mapping[str, Callable[[], Engine]],
        *,
        replay_window_s: float = 3.0,
        record: bool = False,
        session_id: str | None = None,
        admit: Callable[..., None] | None = None,
    ):
        self.id = session_id or "live_" + uuid.uuid4().hex
        #: Refuses an accept whose voice has no place left (places.py).
        self.admit = admit
        #: The servers this session counts at until it is closed, each with
        #: the talks its voice said it takes.
        self.places: dict[str, int | None] = {}
        #: None for a talk whose creator starts the job itself: no webhook.
        self.line, self.sip_headers, self.source = line, headers, source
        self.engine_factory = engine_factory
        #: The voice pushed for this talk alone, by the name its accept gives
        #: (docs/voice-gateway.md). It holds keys: ``forget`` drops it.
        self.pushed: dict[str, Callable[[], Engine]] = {}
        self.engine: Engine | None = None
        self.audio: AudioPort | None = None
        self.display: Display | None = None
        #: Whether its page is told how long each turn took: in a test only.
        self.timed = False
        self._status: str | None = None
        self.state = "ringing"
        self.decision: str | None = None
        self.accept_config: dict | None = None
        self.reject_status: int | None = None
        self.refer_target: str | None = None
        self.close_reason: str | None = None
        self.started_at: float | None = None
        self.ended_at: float | None = None
        self.history: deque[tuple[float, dict]] = deque()
        self.replay_window_s = replay_window_s
        self.subscribers: set[asyncio.Queue] = set()
        self.attach_count = 0
        # Commands and REST bodies carry what the caller hears; keep them only
        # for the test-control API.
        self.record = record
        self.commands: list[dict] = []
        self.rest_calls: list[tuple[str, dict]] = []
        self.delegations: set[str] = set()
        self.caller_since_delegation = False
        # Speaker and text of the last transcript delta (see transcript()).
        self._last_delta: tuple[str, str] | None = None
        self.webhook_responses: list[int] = []
        self.lock = asyncio.Lock()
        self.changed = asyncio.Event()
        self.decided = asyncio.Event()
        self.closed = asyncio.Event()

    def notify(self) -> None:
        self.changed.set()
        self.changed = asyncio.Event()

    @property
    def seconds(self) -> float:
        if self.started_at is None:
            return 0.0
        return round((self.ended_at or time.monotonic()) - self.started_at, 3)

    def require_active(self) -> None:
        if self.state != "active":
            raise ProtocolError(409, "session_not_active", "session is not active")

    def prune(self) -> None:
        cutoff = time.monotonic() - self.replay_window_s
        while self.history and self.history[0][0] < cutoff:
            self.history.popleft()

    def emit(
        self, event_type: str, *, target: asyncio.Queue | None = None, **payload
    ) -> dict:
        event = {
            **payload,
            "type": event_type,
            "event_id": "event_" + uuid.uuid4().hex,
            "session_id": self.id,
        }
        if not event_type.endswith(("_transcript.delta", "usage.updated")):
            # A delegation, an append or an error starts a new stretch in the
            # driver's journal and a new response: no joining space after it.
            self._last_delta = None
        self.prune()
        self.history.append((time.monotonic(), event))
        queues = (target,) if target is not None else tuple(self.subscribers)
        for queue in queues:
            if queue.full():
                self.subscribers.discard(queue)
                while not queue.empty():
                    queue.get_nowait()
                queue.put_nowait(None)
            else:
                queue.put_nowait(event)
        self.notify()
        return event

    def subscribe(self) -> tuple[list[dict], asyncio.Queue]:
        self.require_active()
        self.prune()
        queue = asyncio.Queue(maxsize=1024)
        self.subscribers.add(queue)
        self.attach_count += 1
        self.notify()
        return [event for _, event in self.history], queue

    def transcript(
        self,
        speaker: str,
        text: str,
        start_ms: int | None = None,
        end_ms: int | None = None,
    ) -> None:
        self.require_active()
        # GPT-Live deltas carry their own spacing, and the driver's readers
        # (the job's transcript, the cockpit's timeline) join a speaker's
        # consecutive deltas as they are. An engine emits whole pieces (an
        # STT result, a sentence), so a piece that directly continues the
        # same speaker's run starts with the space between the two; after
        # any other event (emit() forgets the run) it starts a new stretch.
        last = self._last_delta
        if (
            last is not None
            and last[0] == speaker
            and last[1][-1:].strip()
            and text[:1].strip()
        ):
            text = " " + text
        if text:
            self._last_delta = (speaker, text)
        offset = int(self.seconds * 1000)
        self.emit(
            f"session.{'input' if speaker == 'caller' else 'output'}_transcript.delta",
            delta=text,
            start_ms=offset if start_ms is None else start_ms,
            end_ms=offset if end_ms is None else end_ms,
        )
        if speaker == "caller":
            self.caller_since_delegation = True
        if self.display is not None and text.strip():
            self.display.transcript(
                "item_" + uuid.uuid4().hex,
                "user" if speaker == "caller" else "assistant",
                text.strip(),
                True,
            )

    def status(self, state: str) -> None:
        """What the engine is doing, for the way in's display only.

        Not an event of the timeline: the driver journals every event it does
        not know, and ``emit`` would forget the running transcript."""
        if state not in STATES:
            raise ValueError(f"unknown state {state}")
        if self.state != "active" or state == self._status:
            return
        self._status = state
        if self.display is not None:
            self.display.state(state)

    def timing(self, turn: int, times: dict) -> None:
        """How long a turn took, for the page of a test. Like ``status`` no event
        of the timeline."""
        if self.timed and self.display is not None and self.state == "active":
            self.display.timing(turn, times)

    def problem(
        self, code: str, message: str, *, fatal: bool = False, **more: str | None
    ) -> None:
        """Say that something failed: in the timeline (the driver journals it)
        and on the display. ``message`` names the part and its status, never a
        provider's own error text, which may repeat a key."""
        if self.state != "active":
            return
        self.emit(
            "error",
            error={"type": "voice_error", "code": code, "message": message, **more},
        )
        if self.display is not None:
            self.display.error(code, message, fatal)

    async def fail(self, message: str) -> None:
        """End the call because its voice cannot go on. Not from the engine's
        own task: closing waits for the engine to stop."""
        async with self.lock:
            if self.state != "active":
                return
            self.problem(VOICE_FAILED, message, fatal=True)
            try:
                await self.source.hangup(self)
            finally:  # never leave a call open whose voice is gone
                await self.close(VOICE_FAILED)

    def delegate(self) -> str:
        self.require_active()
        if not self.caller_since_delegation:
            raise ProtocolError(
                409, "missing_transcript", "delegation requires a caller transcript"
            )
        delegation_id = "item_" + uuid.uuid4().hex
        self.delegations.add(delegation_id)
        self.caller_since_delegation = False
        self.emit(
            "session.delegation.created",
            offset_ms=int(self.seconds * 1000),
            delegation={"id": delegation_id, "type": "delegation", "target": "client"},
        )
        return delegation_id

    def dtmf(self, digit: str) -> None:
        self.require_active()
        self.emit("transport.dtmf.received", event=digit)

    def usage(self) -> None:
        self.require_active()
        self.emit("session.usage.updated", usage={"seconds": self.seconds})

    async def push(self, name: str, factory: Callable[[], Engine]) -> None:
        """Give a ringing talk a voice of its own, or another one instead."""
        async with self.lock:
            if self.record:  # never the message: it holds keys
                self.rest_calls.append(("pipeline", {}))
            if self.state != "ringing":
                raise ProtocolError(
                    409,
                    "decision_already_made",
                    "The talk no longer rings: it was accepted or is over.",
                )
            if self.admit is not None:
                self.admit(self, name, *_servers(factory))
            self.pushed = {name: factory}
            self.notify()

    def use_only(self, name: str, servers) -> None:
        """The talk goes on with its backup voice: the first one's places are
        free again."""
        if self.admit is not None:
            self.admit(self, name, servers)

    def forget(self) -> bool:
        """Let go of a closed talk's voice; True if it came with the talk."""
        pushed, self.pushed, self.engine = bool(self.pushed), {}, None
        return pushed

    async def control(self, action: str, body: dict) -> None:
        async with self.lock:
            if self.record:
                self.rest_calls.append((action, body))
            if action in {"accept", "reject"}:
                if self.state != "ringing":
                    raise ProtocolError(409, "decision_already_made", "already decided")
                if action == "accept":
                    config = body.get("session")
                    if not isinstance(config, dict) or config.get("type") != "live":
                        raise ProtocolError(
                            400, "invalid_session", "session.type must be live"
                        )
                    model = config.get("model")
                    own = self.pushed.get(model) if isinstance(model, str) else None
                    if own is None and (
                        not isinstance(model, str) or model not in self.engine_factory
                    ):
                        raise ProtocolError(
                            400, "model_not_found", "unknown model profile"
                        )
                    factory = own or self.engine_factory[model]
                    instructions = config.get("instructions", "")
                    audio, delegation = (
                        config.get("audio", {}),
                        config.get("delegation", {}),
                    )
                    if (
                        not isinstance(instructions, str)
                        or len(instructions) > MAX_INSTRUCTIONS
                        or not isinstance(audio, dict)
                        or not isinstance(audio.get("output", {}), dict)
                        or not isinstance(audio.get("output", {}).get("voice", ""), str)
                        or not isinstance(delegation, dict)
                        or delegation.get("type") != "client"
                    ):
                        raise ProtocolError(
                            400,
                            "invalid_session",
                            "invalid instructions, audio or delegation",
                        )
                    fits = getattr(factory, "fits", None)
                    if fits is not None and not fits(instructions):
                        await self.refuse(480)
                        self.notify()
                        raise ProtocolError(
                            400,
                            "instructions_too_long",
                            "The instructions leave no room for a talk in the "
                            "talking model's window.",
                        )
                    if self.admit is not None:
                        try:
                            self.admit(self, model, *_servers(own))
                        except ProtocolError:
                            await self.refuse(486)
                            self.notify()
                            raise
                    self.engine = factory()
                    await self.source.answer(self)
                    self.started_at = time.monotonic()
                    self.accept_config = config
                    self.state, self.decision = "active", "accept"
                    self.decided.set()
                    self.emit("session.started")
                    await self.engine.start(self, body)
                else:
                    status = body.get("status_code")
                    if type(status) is not int or not 300 <= status <= 699:
                        raise ProtocolError(
                            400, "invalid_status_code", "status_code must be 300..699"
                        )
                    await self.refuse(status)
            elif action == "refer":
                self.require_active()
                target = body.get("target_uri")
                if not isinstance(target, str) or not target.strip():
                    raise ProtocolError(
                        400, "invalid_target_uri", "target_uri is required"
                    )
                await self.source.refer(self, target)
                self.refer_target = target
            elif action == "hangup":
                self.require_active()
                await self.source.hangup(self)
                await self.close("close_requested")
            else:
                raise ProtocolError(404, "unknown_action", "unknown action")
            self.notify()

    async def refuse(self, status: int) -> None:
        await self.source.reject(self, status)
        self.reject_status, self.decision = status, "reject"
        self.finish("close_requested")

    def finish(self, reason: str) -> None:
        self.ended_at = time.monotonic()
        self.state, self.close_reason = "closed", reason
        self.decided.set()
        self.closed.set()
        self.emit("session.usage.updated", usage={"seconds": self.seconds})
        self.emit("session.closed", reason=reason, usage={"seconds": self.seconds})

    async def close(self, reason: str) -> None:
        if self.state == "closed":
            return
        self.finish(reason)
        if self.engine is not None:
            await self.engine.stop(self)

    async def expire(self) -> None:
        async with self.lock:
            if self.state == "ringing":
                await self.source.reject(self, 480)
                self.reject_status, self.decision = 480, "timeout"
                await self.close("expired")

    async def command(self, command: dict, target: asyncio.Queue) -> None:
        async with self.lock:
            if self.record:
                self.commands.append(command)
                self.notify()
            kind = (
                command.get("type", "").removeprefix("session.").removesuffix(".append")
            )
            code = None
            param = None
            delegation = command.get("delegation_id")
            content = command.get("content")
            if self.state != "active":
                code = "session_not_active"
            elif command.get("type") == "session.close":
                await self.source.hangup(self)
                await self.close("close_requested")
                return
            elif (
                kind not in APPEND_KINDS
                or command.get("type") != f"session.{kind}.append"
            ):
                code = "unknown_command"
            elif (
                not isinstance(command.get("event_id"), str) or not command["event_id"]
            ):
                code, param = "invalid_event_id", "event_id"
            elif delegation is not None and (
                not isinstance(delegation, str) or delegation not in self.delegations
            ):
                code, param = "unknown_delegation", "delegation_id"
            elif not isinstance(content, str) or not content.strip():
                code, param = "empty_content", "content"
            elif len(content) > MAX_APPEND_CHARS:
                code, param = "content_too_long", "content"
            if code:
                self.emit(
                    "error",
                    target=target,
                    error={
                        "type": "invalid_request_error",
                        "code": code,
                        "message": "command refused",
                        "param": param,
                        "client_event_id": command.get("event_id"),
                    },
                )
                return
            offset = int(self.seconds * 1000)
            self.emit(
                f"session.{kind}.appended",
                target=target,
                client_event_id=command["event_id"],
                start_ms=offset,
                end_ms=offset,
            )
            await self.engine.append(self, kind, content, delegation)

    def snapshot(self) -> dict[str, Any]:
        return {
            "session_id": self.id,
            "state": self.state,
            "decision": self.decision,
            "accept_config": self.accept_config,
            "reject_status": self.reject_status,
            "refer_target": self.refer_target,
            "close_reason": self.close_reason,
            "usage_seconds": self.seconds,
            "attach_count": self.attach_count,
            "sockets": len(self.subscribers),
            "commands": self.commands,
            "rest_calls": self.rest_calls,
            "webhook_responses": self.webhook_responses,
        }
