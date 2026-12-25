"""A page talks to GPT-Live directly; knowledge-base/knowledge/features/browser_live_talk.md §4.15.

The sound goes from the page to the engine over WebRTC and never through SRW. The
page sends its half of the connection, the ``offer``, with the start; the
orchestrator creates the talk with it, with the line's own key and the voice's
instructions, and the page gets the engine's half back. The line's pod then joins
the running talk as it joins a phone call: events only.

``POST {api_base}/live/sessions`` (OpenAI's "Create session"):

- request ``{"session": {...}, "transport": {"type": "webrtc", "sdp": <offer>}}``;
- answer 201 ``{"session": {"id"}, "transport": {"type": "webrtc", "sdp"}}``.

It is sent once. Every create is a talk that costs, and one whose answer got lost
ends by itself: the engine closes a talk no page has joined after 30 seconds.

The talk is made in its job's handoff. Where the backup voice needs another line
(``other_line.py``), the engine is asked before there is a job
(:meth:`DirectTalk.ask_first`), and the handoff takes what came of it.

**The page is not trusted with the talk.** On its data channel it could change the
instructions, or read them: the engine repeats a talk's whole settings in
``session.started`` and ``session.closed``. Both lists below go into every create.
They are part of the program and no setting.

The offer holds the visitor's network addresses. It goes to the engine and nowhere
else: no row, no log, no job. An engine may quote it, or the instructions, in a
refusal, so only the status and the code of one are passed on.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Mapping
from urllib.parse import urlsplit

import httpx

from orchestrator.services.live.gateway import GatewayRefused, VoiceGatewayClient
from orchestrator.services.live.pods import LivePodClient, LivePodError
from orchestrator.services.live.store import LiveSessionStore

logger = logging.getLogger(__name__)

TRANSPORT = "webrtc"
#: What the page may do with the talk: end it.
PAGE_MAY_SEND = ("session.close",)
#: What it may see: the words of both, "is asking the agent", and its own errors.
#: Never ``session.started`` or ``session.closed``.
PAGE_MAY_SEE = (
    "session.input_transcript.delta",
    "session.output_transcript.delta",
    "session.delegation.created",
    "error",
)
#: Hosts whose GPT-Live does not know ``client.data_channel`` (Azure: "Unknown
#: parameter: 'session.client'"). Any other engine that refuses it refuses the talk.
_CANNOT_LOCK = (".azure.com", ".azure.us", ".azure.cn")

#: The engine answers within about a second.
CREATE_TIMEOUT_SECONDS = 10.0
#: How long a page can still connect with an answer it asks for again.
ANSWER_KEPT_SECONDS = 30.0

#: The longest offer SRW reads.
MAX_OFFER_CHARS = 65_536

_CODE = re.compile(r"[\w.\-]{1,80}")


def is_offer(text: str | None) -> bool:
    """Whether it is a connection's offer with sound in it."""
    return bool(text) and text.startswith("v=0") and "\nm=audio " in text


def locks_pages_out(engine: Mapping[str, Any]) -> bool:
    """Whether the engine can keep a page from the talk's settings. A line whose
    engine cannot is not offered to pages."""
    host = urlsplit(str(engine["api_base"])).hostname or ""
    return not host.endswith(_CANNOT_LOCK)


def create_request(handoff: Mapping[str, Any], offer: str) -> dict[str, Any]:
    """The talk a phone call's accept would describe (``handoff`` is what
    ``admission.handoff_body`` says of it), and the page's place in it. The
    greeting is a ``developer`` message: the engine speaks first then."""
    accept = handoff["accept"]
    session: dict[str, Any] = {
        "model": handoff["model"],
        "instructions": accept["instructions"],
        "delegation": {"type": "client"},
        "client": {
            "data_channel": {
                "allowed_client_events": list(PAGE_MAY_SEND),
                "allowed_server_events": [{"type": name} for name in PAGE_MAY_SEE],
            }
        },
    }
    if accept.get("voice"):
        session["audio"] = {"output": {"voice": accept["voice"]}}
    if accept.get("speech_eagerness"):
        session["speech_eagerness"] = accept["speech_eagerness"]
    if handoff["greeting_instruction"]:
        content = {"type": "input_text", "text": handoff["greeting_instruction"]}
        session["input"] = [
            {"type": "message", "role": "developer", "content": [content]}
        ]
    return {"session": session, "transport": {"type": TRANSPORT, "sdp": offer}}


def _refused(response: httpx.Response) -> TalkNotMade:
    try:
        body = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    code = error.get("code") if isinstance(error, dict) else None
    if not isinstance(code, str) or not _CODE.fullmatch(code):
        code = None
    status = response.status_code
    if status == 404:
        # Not as "HTTP 404": at a phone's accept that is a caller who hung up.
        reason = " ".join(filter(None, ("404", code)))
        return TalkNotMade(
            f"the voice's provider does not have its model or address ({reason})"
        )
    message = "the voice's provider refused the talk"
    if status in (401, 403):
        message = "the voice's provider did not accept its key (Admin → Models)"
    return TalkNotMade(message, status=status, code=code)


class TalkNotMade(LivePodError):
    """The engine did not make the talk: nothing runs, and it may be asked for
    another one."""


@dataclass(frozen=True)
class MadeTalk:
    """A talk that runs at the engine."""

    #: Its id there.
    session_id: str
    #: The engine's half of the connection.
    answer: str = field(repr=False)
    began_at: datetime


@dataclass
class DirectTalk:
    """A page's connection on its way through its job's admission: the offer goes
    in, the engine's answer comes out. It lives in this process only."""

    offer: str = field(repr=False)
    #: The engine's address and the line's key (``exchange.live_engine``).
    engine: Mapping[str, Any] = field(repr=False)
    answer: str | None = field(default=None, repr=False)
    #: When the page asked: the date and time the voice is told.
    asked_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc), repr=False
    )
    #: Why the backup voice cannot have the talk on another line either.
    no_backup: str | None = field(default=None, repr=False)
    #: What :meth:`ask_first` asked, and what came of it.
    _first: tuple[dict[str, Any], MadeTalk | TalkNotMade] | None = field(
        default=None, repr=False
    )

    async def ask_first(self, handoff: Mapping[str, Any]) -> TalkNotMade | None:
        """Ask before there is a job, with what its handoff will say. Why there is
        no talk, or ``None``: :meth:`create` finds it."""
        request = create_request(handoff, self.offer)
        try:
            self._first = (request, await self._ask(request))
        except TalkNotMade as exc:
            self._first = (request, exc)
            return exc
        return None

    async def create(self, handoff: Mapping[str, Any]) -> MadeTalk:
        """The talk this handoff describes, and :attr:`answer`. One that was asked
        for already is not asked for again, unless the job froze other texts than
        the ones it was asked with: what the job says counts."""
        request = create_request(handoff, self.offer)
        first, self._first = self._first, None
        if first is not None and first[0] == request:
            if isinstance(first[1], TalkNotMade):
                raise first[1]
            made = first[1]
        else:
            if first is not None and isinstance(first[1], MadeTalk):
                logger.warning("A page's talk is made again: its job froze other texts")
                await self.hang_up(first[1].session_id)
            made = await self._ask(request)
        self.answer = made.answer
        return made

    async def abandon(self) -> None:
        """End a talk that was asked for and that no job took."""
        first, self._first = self._first, None
        if first is not None and isinstance(first[1], MadeTalk):
            await self.hang_up(first[1].session_id)

    async def _ask(self, request: dict[str, Any]) -> MadeTalk:
        try:
            # For the whole answer: the client's own limit is one for each step.
            async with (
                asyncio.timeout(CREATE_TIMEOUT_SECONDS),
                httpx.AsyncClient(timeout=CREATE_TIMEOUT_SECONDS) as client,
            ):
                response = await client.post(
                    self.engine["api_base"] + "/live/sessions",
                    json=request,
                    headers={"Authorization": f"Bearer {self.engine['api_key']}"},
                )
        except (httpx.HTTPError, TimeoutError) as exc:
            raise TalkNotMade(
                f"the voice's provider did not answer ({type(exc).__name__})"
            ) from None
        if response.status_code not in (200, 201):
            raise _refused(response)
        try:
            body = response.json()
            session_id, answer = body["session"]["id"], body["transport"]["sdp"]
        except (ValueError, KeyError, TypeError):
            session_id = answer = None
        if not all(isinstance(v, str) and v for v in (session_id, answer)):
            raise TalkNotMade(
                "the voice's provider answered in a way this version does not know"
            )
        return MadeTalk(session_id, answer, datetime.now(timezone.utc))

    async def hang_up(self, provider_session_id: str) -> None:
        """End a talk that no pod took. Without it the engine does so itself: its
        page never gets the answer to connect with."""
        try:
            await VoiceGatewayClient().hang_up(dict(self.engine), provider_session_id)
        except GatewayRefused as exc:
            logger.warning(
                "Live talk %s was not hung up at its engine: %s",
                provider_session_id,
                exc,
            )


def recorded_handoff(
    handoff: Mapping[str, Any], provider_session_id: str, accepted_at: datetime
) -> dict[str, Any]:
    """The talk as its row keeps it and as a pod adopts it: it runs already, its
    greeting is over, and there is no telephone to transfer."""
    return {
        **handoff,
        "provider_session_id": provider_session_id,
        "transport": TRANSPORT,
        "accepted_at": accepted_at.isoformat(),
        "greeting_instruction": "",
        "transfer_target": None,
    }


async def hand_off_direct(
    talk: DirectTalk,
    handoff: Mapping[str, Any],
    connector_id: str,
    sessions: LiveSessionStore,
    pods: LivePodClient,
) -> datetime:
    """``admission.hand_off`` for a page's talk: the engine makes the talk, its row
    gets the engine's id, and the pod joins it. Returns when it began.

    The pod gets no instructions. The engine has them, and a driver from before such
    talks, which would accept this one as a phone call, needs them and refuses. It
    gets the greeting, which the create has too: GPT-Live does not always speak it,
    and the pod then asks once more.
    Raises :class:`LivePodError` when there is no talk; none is left running then."""
    made = await talk.create(handoff)
    provider_session_id, accepted_at = made.session_id, made.began_at
    recorded = recorded_handoff(handoff, provider_session_id, accepted_at)
    try:
        if not await sessions.name_at_engine(
            handoff["session_id"], provider_session_id, recorded
        ):
            raise LivePodError("it was ended while it started")
        await pods.handoff(
            connector_id,
            {
                **recorded,
                "accept": {"instructions": "", "voice": None},
                "greeting_instruction": handoff["greeting_instruction"],
            },
        )
    except Exception:
        talk.answer = None
        await talk.hang_up(provider_session_id)
        raise
    return accepted_at


def answer_key(session_id: Any, offer: str) -> str:
    """Names the engine's answer to one offer, for a request that comes again."""
    return f"{session_id} {hashlib.sha256(offer.encode()).hexdigest()}"


__all__ = [
    "PAGE_MAY_SEE",
    "PAGE_MAY_SEND",
    "TRANSPORT",
    "DirectTalk",
    "MadeTalk",
    "TalkNotMade",
    "answer_key",
    "create_request",
    "hand_off_direct",
    "is_offer",
    "locks_pages_out",
    "recorded_handoff",
]
