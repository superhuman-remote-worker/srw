"""One picture at a time, independently of the notes and their model."""

from __future__ import annotations

import asyncio
import logging
import os
import sys
import time
from contextlib import suppress
from pathlib import Path

import asyncpg

from orchestrator.security.knowledge_access import KnowledgeApiError
from orchestrator.services import kb_pictures as queue
from orchestrator.services import kb_reindex, knowledge_index
from orchestrator.services.kb_embedder import (
    POLL_SECONDS,
    REQUEST_TIMEOUT_SECONDS,
    EmbedderBell,
    retry_delay,
)
from orchestrator.services.kb_files import MB, READ_LIMIT, FileBudget, read_bytes
from orchestrator.services.kb_forge import kb_client_for_repo
from orchestrator.services.knowledge_index import (
    PICTURE_EDGE,
    PICTURE_JPEG_QUALITY,
    picture_stamp,
)
from orchestrator.services.media_detection import SVG, detect_media, image_signature

logger = logging.getLogger(__name__)
_DAMAGED = "The file is damaged"
_MEMORY_ERROR = "This picture needs too much memory"
_SERVER_ERROR = "The picture model had trouble reading this picture"
_TIMEOUT = 20


class BadPicture(Exception):
    """The bytes cannot be used even if the server recovers."""


class Busy(Exception):
    """Give the claim back without spending a try."""


class DecoderOutOfMemory(Exception):
    """The child could not allocate its grant."""


class ForgeUnavailable(Exception):
    """Let another knowledge base make progress."""


async def shrink(data: bytes, budget: FileBudget) -> bytes:
    if not image_signature(data):
        if data[4:8] == b"ftyp" and data[8:12] in (b"heic", b"heix", b"mif1", b"msf1"):
            raise BadPicture(queue.unsupported("HEIC"))
        if detect_media(data[:4096]).media_type == SVG:
            raise BadPicture(queue.unsupported("SVG"))
        if data.startswith(b"version https://git-lfs.github.com/spec/"):
            raise BadPicture("The file is a Git LFS pointer, not a picture")
        raise BadPicture(_DAMAGED)

    # Also reserve the child's copy and interpreter before opening the header.
    held = len(data) + 32 * MB
    if held + len(data) > budget.capacity:
        raise BadPicture("The file is too large")
    if not budget.try_acquire(held):
        raise Busy
    proc = None
    try:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-sB",
            "-m",
            "kb_picture_decode",
            str(len(data)),
            str(PICTURE_EDGE),
            str(PICTURE_JPEG_QUALITY),
            str(budget.capacity),
            cwd=Path(__file__).parent,
            env={},
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        async with asyncio.timeout(_TIMEOUT):
            # An allocation failure while reading can close the pipe early.
            # Check the exit status even if the input did not all fit.
            with suppress(ConnectionError):
                for start in range(0, len(data), MB):
                    proc.stdin.write(memoryview(data)[start : start + MB])
                    await proc.stdin.drain()
            header = await proc.stdout.readline()
            if not header and await proc.wait() == os.EX_TEMPFAIL:
                raise DecoderOutOfMemory
            pixels, cost = map(int, header.split())
            extra = cost - 32 * MB
            if extra < 0 or held + extra + len(data) > budget.capacity:
                raise BadPicture(f"Too many pixels ({pixels / 1_000_000:g} million)")
            if not budget.try_acquire(extra):
                raise Busy
            held += extra
            jpeg, _ = await proc.communicate(b"+")
            if proc.returncode == os.EX_TEMPFAIL:
                raise DecoderOutOfMemory
            if proc.returncode or not jpeg:
                raise BadPicture(_DAMAGED)
            return jpeg
    except (TimeoutError, ValueError, ConnectionError):
        raise BadPicture(_DAMAGED) from None
    finally:
        try:
            if proc and proc.returncode is None:
                with suppress(ProcessLookupError):
                    proc.kill()
                await proc.communicate()
        finally:
            budget.release(held)


async def prepare(row, index, budget: FileBudget) -> bytes:
    size = row["size"] if row["size"] is not None else READ_LIMIT
    if size > min(READ_LIMIT, budget.capacity):
        raise BadPicture("The file is too large")
    if not budget.try_acquire(size):
        raise Busy
    try:
        try:
            ref = await kb_reindex.resolve_kb_repo(index.store, str(row["kb_id"]))
            if not ref:
                raise ForgeUnavailable
            client = await kb_client_for_repo(index.store, index.gitea_client, ref)
            data = await read_bytes(
                client,
                ref.repo,
                row["files_commit"],
                row["path"],
                row["blob_sha"],
                size,
            )
        except KnowledgeApiError as exc:
            if exc.status_code == 413:
                raise BadPicture("The file is too large") from None
            raise ForgeUnavailable from None
        except Exception:
            logger.warning("Cannot read a picture in knowledge base %s", row["kb_id"])
            raise ForgeUnavailable from None
        if size > len(data):
            budget.release(size - len(data))
            size = len(data)
        return await shrink(data, budget)
    finally:
        budget.release(size)


class KbPictureEmbedder(EmbedderBell):
    def __init__(self) -> None:
        super().__init__()
        self.stamp = None
        self.failures = 0
        self.resume_at = 0.0

    async def _failed(self, db, row, exc):
        status = getattr(exc, "status_code", None)
        attempts = row["embed_attempts"] + 1
        error = "The picture model is unavailable"
        delay = retry_delay(min(self.failures + 1, 7))
        if status in (400, 413, 422):
            if status == 413 or await queue.worked(db, row["stamp"]):
                await queue.finish(
                    db,
                    row,
                    error="The picture model refused this picture",
                    attempts=attempts,
                )
                return
            delay = 900
            error = "The model does not accept pictures. Test it in Admin → Models."
        elif status and 500 <= status < 600:
            error = _SERVER_ERROR
            # Only a peer success between failures distinguishes a bad
            # picture from a continued outage, including across replicas.
            attempts = 0
            if row["embed_error"] == error and row["embed_result_at"] is not None:
                attempts = row["embed_attempts"]
                if await queue.worked(db, row["stamp"], since=row["embed_result_at"]):
                    attempts += 1
            if attempts >= 3:
                await queue.finish(db, row, error=error, attempts=attempts)
                return
        elif status in (401, 403, 404):
            error = "Check the picture model's address and access in Admin → Models."
        elif status == 429:
            error = "The picture model is busy"
        elif not isinstance(exc, TimeoutError) and not status:
            from shared.runtime.services.embedding_service import (
                EmbeddingDimensionError,
                EmbeddingInvalidVectorError,
            )

            if isinstance(exc, (EmbeddingDimensionError, EmbeddingInvalidVectorError)):
                error = "The picture model returned an invalid vector"
        logger.warning(
            "Picture model paused for %ds: %s (%s)", delay, error, type(exc).__name__
        )
        self.failures += 1
        self.resume_at = time.monotonic() + delay
        # On 5xx let a different picture go first after the pause. Repeating
        # only the newest one cannot distinguish bad bytes from an outage.
        if error == _SERVER_ERROR:
            delay = min(900, delay + POLL_SECONDS)
        await queue.finish(db, row, error=error, attempts=attempts, delay=delay)

    async def round(self, index, budget) -> float:
        """Return the time to rest, or zero to take another four."""
        db = index.vector_db
        service = await knowledge_index.build_kb_picture_service(index)
        stamp = picture_stamp(service) if service else None
        if stamp != self.stamp:
            self.stamp, self.failures, self.resume_at = stamp, 0, 0
        remaining_pause = self.resume_at - time.monotonic()
        if remaining_pause > 0:
            return min(POLL_SECONDS, remaining_pause)
        try:
            await queue.prune(db, stamp)
        except asyncpg.UndefinedTableError:
            return POLL_SECONDS
        if not service:
            return POLL_SECONDS
        rows = await queue.claim(db, stamp)
        if not rows:
            return POLL_SECONDS

        async def selected():
            return (
                await index.store.resolve_default_for_capability("media_embedding")
                == service.catalog_model
            )

        remaining = list(reversed(rows))
        try:
            while remaining:
                row = remaining[-1]
                if not await selected():
                    return 0
                try:
                    jpeg = await prepare(row, index, budget)
                except Busy:
                    await queue.release(db, [row], delay=POLL_SECONDS)
                except DecoderOutOfMemory:
                    attempts = (
                        row["embed_attempts"] + 1
                        if row["embed_error"] == _MEMORY_ERROR
                        else 1
                    )
                    await queue.finish(
                        db,
                        row,
                        error=_MEMORY_ERROR,
                        attempts=attempts,
                        delay=retry_delay(attempts) if attempts < 3 else None,
                    )
                except ForgeUnavailable:
                    await queue.finish(
                        db,
                        row,
                        error="The repository is unavailable",
                        attempts=row["embed_attempts"],
                        delay=POLL_SECONDS,
                    )
                except BadPicture as exc:
                    await queue.finish(db, row, error=str(exc))
                else:
                    if not await queue.current(db, row):
                        return 0
                    # The endpoint and its settings can change under the same ID.
                    current = await knowledge_index.build_kb_picture_service(index)
                    if (
                        current is None
                        or not service.same_model(current)
                        or current.base_url != service.base_url
                        or current.api_key != service.api_key
                        or current.tls_pin != service.tls_pin
                        or current.min_score != service.min_score
                    ):
                        return 0
                    try:
                        vector = await asyncio.wait_for(
                            current.embed_picture(
                                jpeg, "image/jpeg", project_id=str(row["kb_id"])
                            ),
                            REQUEST_TIMEOUT_SECONDS,
                        )
                    except Exception as exc:
                        await self._failed(db, row, exc)
                    else:
                        self.failures = 0
                        await queue.finish(db, row, vector=vector)
                remaining.pop()
                if self.resume_at > time.monotonic():
                    return POLL_SECONDS
        finally:
            await queue.release(db, remaining)
        return 0

    async def run(self, index, budget, shutdown: asyncio.Event) -> None:
        self._bell = asyncio.Event()
        stopped = asyncio.create_task(shutdown.wait())
        try:
            while not shutdown.is_set():
                self._bell.clear()
                task = asyncio.create_task(self.round(index, budget))
                try:
                    await asyncio.wait(
                        (task, stopped), return_when=asyncio.FIRST_COMPLETED
                    )
                    if stopped.done():
                        return
                    pause = task.result()
                except Exception:
                    logger.exception("kb_picture_embedder: round failed")
                    pause = POLL_SECONDS
                finally:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                if pause:
                    await self._rest(shutdown, pause, wakeable=True)
        finally:
            self._bell = None
            stopped.cancel()
            await asyncio.gather(stopped, return_exceptions=True)
