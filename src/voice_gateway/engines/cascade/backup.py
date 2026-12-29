"""A talk with a backup voice; browser_live_talk.md §4.11 "When a voice fails".

``TwoVoices`` is the Engine port over two cascades. The used voice speaks until
a stage of it fails or its pipeline ends; then the backup goes on with the
talk, once and for good. Everything that has to go over is in ``handover.py``;
from then on the talk is one without a backup.
"""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from typing import TYPE_CHECKING

from shared.live_voice.push import VOICE_SWITCHED
from voice_gateway.engines.cascade.failures import StageFailure
from voice_gateway.engines.cascade.handover import Handover

if TYPE_CHECKING:
    from voice_gateway.engines.cascade import CascadeFactory
    from voice_gateway.engines.cascade.engine import CascadeEngine
    from voice_gateway.session import Session

logger = logging.getLogger(__name__)

#: What the owner reads when the used voice could not even begin, or ended.
NO_ROOM = "no room for the instructions"
STOPPED = "the voice stopped"


class TwoVoices:
    """``accept`` is what the backup starts with, in the shape of the accept's
    body: its own instructions and voice."""

    def __init__(self, first: CascadeFactory, backup: CascadeFactory, accept: dict):
        self._first, self._backup, self._accept = first, backup, accept
        self._session: Session | None = None
        #: The voice that speaks.
        self.now: CascadeEngine | None = None
        self._switch: asyncio.Task | None = None
        self._stopped = False
        #: What the job sent while neither of the two could take it.
        self._meanwhile: deque[tuple] = deque()

    # -- Engine port ------------------------------------------------------

    async def start(self, session: Session, accept_body: dict) -> None:
        self._session = session
        config = accept_body.get("session") or {}
        if not self._first.fits(config.get("instructions") or ""):
            await self._begin_backup(Handover(), StageFailure("llm", NO_ROOM))
            return
        self.now = self._first()
        if not self._first.same_voice(accept_body, self._backup, self._accept):
            self.now.stand_in = self._broken
        await self.now.start(session, accept_body)

    async def append(
        self, session: Session, kind: str, content: str, delegation_id: str | None
    ) -> None:
        if self._switch is not None and not self._switch.done():
            self._meanwhile.append((kind, content, delegation_id))
            return
        await self.now.append(session, kind, content, delegation_id)

    async def interrupt(self, session: Session) -> None:
        await self.now.interrupt(session)

    async def stop(self, session: Session) -> None:
        self._stopped = True
        switch = self._switch
        if switch not in (None, asyncio.current_task()) and not switch.done():
            switch.cancel()
            await asyncio.wait({switch}, timeout=5)
        if self.now is not None:
            await self.now.stop(session)

    # -- the switch -------------------------------------------------------

    def _broken(self, failure: StageFailure | None) -> None:
        """The used voice failed. Called from inside its pipeline, which
        cannot be stopped from there."""
        self._switch = asyncio.create_task(self._go_on(failure))

    async def _go_on(self, failure: StageFailure | None) -> None:
        session, broken = self._session, self.now
        try:
            talk = await broken.hand_over(failure.stage if failure else None)
            await broken.stop(session)
            if self._stopped:  # the talk ended meanwhile
                return
            await session.audio.flush()
            await self._begin_backup(talk, failure)
            await self.now.running()
            while self._meanwhile:
                await self.now.append(session, *self._meanwhile.popleft())
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - a talk without a voice must end
            logger.error(
                "call %s: the backup could not go on (%s)",
                session.id,
                type(exc).__name__,
            )
            await session.fail(str(failure) if failure else STOPPED)

    async def _begin_backup(self, talk: Handover, failure: StageFailure | None) -> None:
        name, backup_name = self._first.name, self._backup.name
        self._session.problem(
            VOICE_SWITCHED,
            f"{failure or STOPPED}; {backup_name} goes on for {name}",
            param=failure.stage if failure else None,
        )
        logger.info("call %s goes on with its backup voice", self._session.id)
        self._session.use_only(backup_name, self._backup.servers)
        self.now = self._backup()
        self.now.take_over(talk)
        await self.now.start(self._session, self._accept)
