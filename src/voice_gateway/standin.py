"""SRW and its job, played by the gateway; browser_live_talk.md §4.11 step 3.

A talk to try a voice out has nobody behind it: no webhook goes out and no job
starts. The stand-in does what they would do, over the same methods the API
uses: it accepts, greets, and answers what the voice hands over with a prepared
text after a while.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping

from shared.live_voice.answers import PreparedJob, append
from voice_gateway.session import ProtocolError, Session


class StandIn:
    """One talk's far side. ``script`` is checked (``check_test_talk``)."""

    def __init__(self, session: Session, script: Mapping, language: str):
        self.session, self.script, self.language = session, script, language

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

        async def answer(delegation_id: str, text: str) -> None:
            command = append("commentary", text, delegation_id=delegation_id)
            await session.command(command, events)

        job = PreparedJob(self.script, self.language, answer)
        try:
            if greeting := self.script.get("greeting", "").strip():
                await session.command(append("instructions", greeting), events)
            async with asyncio.timeout(self.script["max_duration_s"]):
                while (event := await events.get()) is not None:
                    if event["type"] == "session.closed":
                        return
                    job.hear(event)
        except TimeoutError:
            pass
        finally:
            job.stop()
            session.subscribers.discard(events)
            if session.state == "active":
                await session.control("hangup", {})
