"""Gives stored notes their vectors.

A write stores a note's text, words and links and answers; the note can be
read, listed and found by its words from then on. This worker adds what a
search by meaning needs. So a slow embedding server delays nobody, and one that
is down costs only the search by meaning, until it is back.

The database is the queue: a row whose ``embedding_version`` is empty waits.
Every replica runs the loop and claims rows with ``FOR UPDATE SKIP LOCKED``; a
claim is a due time in the future, so a crashed worker's notes come up again by
themselves. Vectors are only stored for the text they were made from: when the
note has changed meanwhile, the newer text is due anyway.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §6.4.
"""

from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import Awaitable, Callable
from typing import Any, Optional

from shared.runtime.knowledge.chunker import (
    DEFAULT_MAX_EMBED_BATCH,
    build_embed_text,
    embedding_version_for_service,
)

logger = logging.getLogger(__name__)

#: How often a worker looks for notes that another replica stored, or that are
#: due again. Its own replica's writes wake it at once.
POLL_SECONDS = float(os.getenv("KB_EMBEDDER_POLL_SECONDS", "15"))
#: How long one request to the embedding server may take. The client itself
#: waits minutes and repeats; a note must not hold the worker that long.
REQUEST_TIMEOUT_SECONDS = float(os.getenv("KB_EMBEDDER_TIMEOUT_SECONDS", "60"))
#: A claimed note comes up again after this, should its worker be gone.
_CLAIM_SECONDS = 600.0
_CLAIM_NOTES = 8
_FIRST_RETRY_SECONDS = 15.0
_LAST_RETRY_SECONDS = 900.0
#: After this many failures in a row it is the server, not the note.
_FAILURES_IN_A_ROW = 2


def retry_delay(attempts: int) -> float:
    """Seconds until a note is tried again after its ``attempts``-th failure."""
    return min(_FIRST_RETRY_SECONDS * 2 ** max(0, attempts - 1), _LAST_RETRY_SECONDS)


async def _embed_note(store: Any, service: Any, stamp: str, note: dict) -> bool:
    """Embed what one note still lacks. False if the claim or chunks changed."""
    chunks = await store.list_chunks_to_embed(note["id"], stamp)
    # A slow server may never finish a full batch before the deadline.
    batch_size = max(1, DEFAULT_MAX_EMBED_BATCH >> (note["embed_attempts"] - 1))
    for start in range(0, len(chunks), batch_size):
        part = chunks[start : start + batch_size]
        vectors = await asyncio.wait_for(
            service.embed_batch(
                [
                    build_embed_text(
                        chunk["content"],
                        chunk["heading_path"],
                        note["title"],
                        note["note_type"],
                        note["tags"] or [],
                    )
                    for chunk in part
                ]
            ),
            REQUEST_TIMEOUT_SECONDS,
        )
        stored = await store.store_chunk_vectors(
            note["id"],
            note["embed_after"],
            stamp,
            [
                (chunk["id"], vector)
                for chunk, vector in zip(part, vectors, strict=True)
            ],
        )
        if not stored:
            return False
    return await store.finish_note_embedding(note["id"], note["embed_after"], stamp)


async def embed_due_notes(
    store: Any, service: Any, *, limit: int = _CLAIM_NOTES
) -> tuple[int, bool]:
    """One round: claim notes that are due and embed them.

    Returns how many were claimed, and whether the server seems to be down.
    """
    stamp = embedding_version_for_service(service)
    notes = await store.claim_notes_to_embed(limit=limit, claim_seconds=_CLAIM_SECONDS)
    failures = 0
    for position, note in enumerate(notes):
        try:
            if not await _embed_note(store, service, stamp, note):
                await store.release_notes_to_embed([note])
            failures = 0
        except Exception as exc:
            failures += 1
            reason = str(exc) or type(exc).__name__
            attempts = int(note["embed_attempts"] or 1)
            delay = retry_delay(attempts)
            logger.warning(
                "kb_embedder: %s in %s has no vectors yet (attempt %d, again in "
                "%ds): %s",
                note["path"],
                note["kb_id"],
                attempts,
                delay,
                reason[:300],
            )
            await store.defer_note_embedding(
                note["id"], note["embed_after"], delay, reason[:500]
            )
            if failures >= _FAILURES_IN_A_ROW:
                await store.release_notes_to_embed(notes[position + 1 :])
                return len(notes), True
    return len(notes), False


class EmbedderBell:
    """The worker of one application, and the bell a write rings for it."""

    def __init__(self) -> None:
        self._bell: Optional[asyncio.Event] = None

    def wake(self) -> None:
        """New work is available. Does nothing while no loop runs here."""
        if self._bell is not None:
            self._bell.set()

    async def _rest(
        self, shutdown: asyncio.Event, seconds: float, *, wakeable: bool
    ) -> None:
        assert self._bell is not None
        waits = [asyncio.ensure_future(shutdown.wait())]
        if wakeable:
            waits.append(asyncio.ensure_future(self._bell.wait()))
        try:
            await asyncio.wait(
                waits, timeout=seconds, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            for wait in waits:
                wait.cancel()
            await asyncio.gather(*waits, return_exceptions=True)


class KbEmbedder(EmbedderBell):
    async def run(
        self,
        store: Any,
        shutdown: asyncio.Event,
        *,
        embedding_service_factory: Callable[[], Awaitable[Any]],
    ) -> None:
        """Embed until shutdown.

        The embedding service is resolved anew before every round, so a model
        chosen in Admin → Models counts without a restart. Without one the
        notes wait; reading and searching by words go on.
        """
        self._bell = asyncio.Event()
        logger.info("KB embedder started (poll=%ds)", POLL_SECONDS)
        try:
            while not shutdown.is_set():
                self._bell.clear()
                pause = POLL_SECONDS
                try:
                    if await store.has_notes_to_embed():
                        while not shutdown.is_set():
                            service = await embedding_service_factory()
                            if service is None:
                                pause = 4 * POLL_SECONDS
                                break
                            claimed, down = await embed_due_notes(store, service)
                            if down or not claimed:
                                # The next write must not start the same wait
                                # for a dead server at once.
                                pause = 2 * POLL_SECONDS if down else pause
                                break
                except Exception:
                    logger.exception("kb_embedder: round failed")
                await self._rest(shutdown, pause, wakeable=pause == POLL_SECONDS)
        finally:
            self._bell = None
        logger.info("KB embedder stopped")


__all__ = ["EmbedderBell", "KbEmbedder", "embed_due_notes", "retry_delay"]
