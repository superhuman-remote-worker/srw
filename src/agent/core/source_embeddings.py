"""The source embeddings that run behind a job's or session's own work.

Registering a citation source writes its row and gives it its number; what is
slow is embedding its text for semantic search. The citation engine starts that
here and returns, so a web search answers when its provider has. One instance
belongs to one ``ToolContext``, and a subagent's copy of the context shares its
parent's, so the end of the parent covers what its children registered.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Awaitable, Callable, Dict, Hashable

logger = logging.getLogger(__name__)

#: How many sources are embedded at the same time. A crawl registers up to
#: hundreds, and other jobs use the same embedding service.
MAX_PARALLEL = 4


class SourceEmbeddings:
    """Embeddings in flight, a few at a time, one per key."""

    def __init__(self) -> None:
        self._running: Dict[Hashable, asyncio.Task] = {}
        self._pending: Dict[Hashable, Callable[[], Awaitable[None]]] = {}
        self._slots = asyncio.Semaphore(MAX_PARALLEL)

    def start(
        self,
        key: Hashable,
        embed: Callable[[], Awaitable[None]],
        on_cancelled: Callable[[], Awaitable[None]],
    ) -> None:
        """Serialize writes per source and keep the latest registration.

        A model can change while a request runs. The next check sees the
        committed stamp, so repeating the same model costs no provider call.
        """
        self._pending[key] = embed
        current = self._running.get(key)
        if current is not None and not current.done():
            return

        async def run() -> None:
            try:
                while key in self._pending:
                    async with self._slots:
                        await self._pending.pop(key)()
            except asyncio.CancelledError:
                await on_cancelled()
                raise

        # Held here, so the event loop cannot collect it half way.
        task = asyncio.create_task(run())
        self._running[key] = task

        def finished(done: asyncio.Task) -> None:
            if self._running.get(key) is done:
                del self._running[key]
                self._pending.pop(key, None)

        task.add_done_callback(finished)

    async def wait(self, timeout: float) -> int:
        """Give the running embeddings ``timeout`` seconds; how many are left."""
        running = set(self._running.values())
        if not running:
            return 0
        _, left = await asyncio.wait(running, timeout=timeout)
        return len(left)

    async def settle(self, timeout: float, *, cancel_timeout: float = 5.0) -> int:
        """Wait at the end of the work, then stop the rest and return its number.

        A stopped source is registered and citable. It has no embedding rows,
        which is what ``scripts/backfill_source_embeddings.py`` looks for.
        """
        if not await self.wait(timeout):
            return 0
        left = set(self._running.values())
        for task in left:
            task.cancel()
        if left:
            await asyncio.wait(left, timeout=cancel_timeout)
            logger.warning(
                "%d source embedding(s) were not done after %.0f s and were "
                "stopped; their sources are kept without semantic search",
                len(left),
                timeout,
            )
        return len(left)
