"""SRW and its job, played by the gateway; browser_live_talk.md §4.11 step 3.

A talk to try a voice out has nobody behind it: no webhook goes out and no job
starts. The stand-in does what they would do, over the same methods the API
uses: it accepts, greets, and answers what the voice hands over with a prepared
text after a while.
"""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Mapping

from shared.live_voice.tryout import DEFAULT_ANSWER
from voice_gateway.judge import match_answer
from voice_gateway.session import ProtocolError, Session


def prepared(script: Mapping, heard: str, language: str) -> str:
    """What comes back for a request with these words."""
    default = script.get("answer") or DEFAULT_ANSWER[language]
    return match_answer(script.get("answers") or (), heard, default=default)[1][
        "answer"
    ]


class StandIn:
    """One talk's far side. ``script`` is checked (``check_test_talk``)."""

    def __init__(self, session: Session, script: Mapping, language: str):
        self.session, self.script, self.language = session, script, language
        self._heard: list[str] = []
        self._answers: set[asyncio.Task] = set()

    async def run(self, accept: Mapping) -> None:
        """From the accept to the talk's end, or its longest length."""
        session = self.session
        try:
            await session.control("accept", {"session": dict(accept)})
            _, events = session.subscribe()
        except ProtocolError:  # refused for its instructions, or over already
            if session.state == "ringing":
                await session.control("reject", {"status_code": 480})
            return
        try:
            if greeting := self.script.get("greeting", "").strip():
                await self._say("instructions", greeting, events)
            async with asyncio.timeout(self.script["max_duration_s"]):
                while (event := await events.get()) is not None:
                    if event["type"] == "session.closed":
                        return
                    self._follow(event, events)
        except TimeoutError:
            pass
        finally:
            for task in self._answers:
                task.cancel()
            session.subscribers.discard(events)
            if session.state == "active":
                await session.control("hangup", {})

    def _follow(self, event: dict, events: asyncio.Queue) -> None:
        if event["type"] == "session.input_transcript.delta":
            self._heard.append(event["delta"])
        elif event["type"] == "session.delegation.created":
            heard, self._heard = "".join(self._heard), []
            task = asyncio.create_task(
                self._answer(event["delegation"]["id"], heard, events)
            )
            self._answers.add(task)
            task.add_done_callback(self._answers.discard)

    async def _answer(self, delegation_id: str, heard: str, events) -> None:
        await asyncio.sleep(self.script["delay_s"])
        text = prepared(self.script, heard, self.language)
        await self._say("commentary", text, events, delegation_id=delegation_id)

    async def _say(self, kind: str, content: str, events, **more) -> None:
        command = {"type": f"session.{kind}.append", "event_id": uuid.uuid4().hex}
        await self.session.command({**command, "content": content, **more}, events)
