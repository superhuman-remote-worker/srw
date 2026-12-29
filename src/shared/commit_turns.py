"""One commit at a time per branch, within one process.

A forge takes one commit after the other on a branch. Of several that arrive
together one lands and the others are refused (Gitea answers 500), also when
they are about different files. Waiting for one's turn saves those rounds.

Only a courtesy: what keeps two writers from overwriting each other is the
version every commit names, which also holds with several orchestrators. So a
wait has a limit, and the caller decides what happens then.
"""

from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator


class CommitTurns:
    """The waiting lines of one application, by any name for a branch."""

    def __init__(self) -> None:
        self._lines: dict[str, tuple[asyncio.Lock, int]] = {}

    @asynccontextmanager
    async def take(self, name: str, *, patience: float) -> AsyncIterator[bool]:
        """Wait for the turn; False when it did not come within ``patience``."""
        lock, waiting = self._lines.get(name) or (asyncio.Lock(), 0)
        self._lines[name] = (lock, waiting + 1)
        mine = False
        try:
            try:
                async with asyncio.timeout(patience):
                    mine = await lock.acquire()
            except TimeoutError:
                pass
            yield mine
        finally:
            if mine:
                lock.release()
            lock, waiting = self._lines[name]
            if waiting > 1:
                self._lines[name] = (lock, waiting - 1)
            else:
                del self._lines[name]


__all__ = ["CommitTurns"]
