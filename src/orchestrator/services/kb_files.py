"""Bound the bytes held by a knowledge request through its last ASGI send."""

from __future__ import annotations

import asyncio
import codecs
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from tempfile import SpooledTemporaryFile
from typing import Any, BinaryIO
from urllib.parse import quote

from fastapi import Request, Response
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from orchestrator.security.knowledge_access import KnowledgeApiError
from orchestrator.services.media_detection import image_signature
from shared.repo_path_safety import check_repo_path_shape
from shared.runtime.services.forge import git_blob_sha

MB = 1024 * 1024
MAX_NOTE_BYTES = 1_000_000
READ_LIMIT = 100 * MB
WAIT_SECONDS = 15.0


def storage_unavailable(message: str = "") -> KnowledgeApiError:
    error = KnowledgeApiError(
        503,
        "storage_unavailable",
        message
        or "The repository of this knowledge base does not answer. Try again soon",
    )
    error.headers = {"Retry-After": "5"}
    return error


def too_large(limit: int) -> KnowledgeApiError:
    return KnowledgeApiError(
        413, "file_too_large", f"Use a file of at most {limit // MB} MB"
    )


def invalid_link(path: str) -> KnowledgeApiError:
    return KnowledgeApiError(
        422, "invalid_path", "Choose a regular file instead of a link", path=path
    )


def missing(path: str) -> KnowledgeApiError:
    return KnowledgeApiError(404, "not_found", f"There is no file at {path}")


def check_path(path: str) -> str:
    try:
        check_repo_path_shape(path, what="File path")
    except ValueError as error:
        raise KnowledgeApiError(422, "invalid_path", str(error)) from error
    if not path.startswith("knowledge/"):
        raise KnowledgeApiError(
            422, "invalid_path", "A file path begins with knowledge/"
        )
    return path


def check_write_path(path: str, *, moving: bool = False) -> str:
    check_path(path)
    if len(path) > 400 or any(len(part) > 120 for part in path.split("/")):
        raise KnowledgeApiError(
            422,
            "invalid_path",
            "Use at most 400 characters for the path and 120 for each part",
        )
    if any(part.startswith(".") or part != part.strip() for part in path.split("/")):
        raise KnowledgeApiError(
            422,
            "invalid_path",
            "Remove leading dots and outer spaces from each part of the path",
        )
    if moving and (any(c in path for c in "[]#^|") or path.lower().endswith(".md.md")):
        raise KnowledgeApiError(
            422,
            "invalid_path",
            "A move needs a path without [ ] # ^ | and a name that does not end in .md.md",
        )
    return path


@dataclass(frozen=True)
class Upload:
    stream: BinaryIO
    size: int

    def read(self) -> bytes:
        self.stream.seek(0)
        return self.stream.read()


@asynccontextmanager
async def spool(request: Request, limit: int | None = None) -> AsyncIterator[Upload]:
    """Drain refused bodies so a client still receives the error over TCP."""
    try:
        declared = int(request.headers.get("content-length", "0"))
    except ValueError:
        raise KnowledgeApiError(
            422, "invalid_parameter", "Send the length in bytes"
        ) from None
    size = 0
    with SpooledTemporaryFile(max_size=MAX_NOTE_BYTES) as stream:
        async for part in request.stream():
            size += len(part)
            if limit is not None and max(size, declared) > limit:
                if size >= READ_LIMIT:
                    break
                continue
            if size > MAX_NOTE_BYTES:
                if size - len(part) <= MAX_NOTE_BYTES:
                    await asyncio.to_thread(stream.rollover)
                await asyncio.to_thread(stream.write, part)
            else:
                stream.write(part)
        if limit is not None and max(size, declared) > limit:
            if limit == MAX_NOTE_BYTES:
                raise KnowledgeApiError(
                    413,
                    "note_too_large",
                    f"A note holds at most {MAX_NOTE_BYTES} bytes",
                )
            raise too_large(limit)
        yield Upload(stream, size)


class Transfer:
    """A batch reads and encodes one large blob at a time."""

    def __init__(self, receive: Receive):
        self.receive = receive
        self.owner = asyncio.current_task()
        self.watcher: asyncio.Task | None = None
        self.held: asyncio.Semaphore | None = None
        self.disconnected = False
        self.started: float | None = None

    async def _watch(self) -> None:
        while True:
            message = await self.receive()
            if message["type"] == "http.disconnect":
                self.disconnected = True
                self.owner.cancel()
                return

    async def reserve(self, slots: asyncio.Semaphore, size: int) -> None:
        if self.held or size <= MAX_NOTE_BYTES:
            return
        # The request body has been consumed. Only disconnects remain.
        self.started = asyncio.get_running_loop().time()
        self.watcher = asyncio.create_task(self._watch())
        try:
            async with asyncio.timeout(WAIT_SECONDS):
                await slots.acquire()
                self.held = slots
        except TimeoutError:
            raise storage_unavailable("Too many large files. Try again soon") from None

    async def batch_reader(self, scope: Scope) -> Receive:
        """FastAPI joins JSON chunks in memory. Wait for capacity before parsing."""
        request = Request(scope, self.receive)
        async with spool(request) as upload:
            if upload.size > MAX_NOTE_BYTES:
                deps = request.app.state.knowledge_bases_dependencies_factory()
                await self.reserve(deps.service.file_slots, upload.size)
                data = await asyncio.to_thread(upload.read)
            else:
                data = upload.read()
        pending = [{"type": "http.request", "body": data, "more_body": False}]

        async def receive() -> Message:
            return pending.pop() if pending else await self.receive()

        return receive

    def close(self) -> None:
        if self.watcher:
            self.watcher.cancel()
        if self.held:
            self.held.release()
            self.held = None


@contextmanager
def transfer(scope: Scope, receive: Receive) -> Iterator[Transfer]:
    if existing := scope.get("kb_transfer"):
        yield existing
        return
    scope["kb_transfer"] = active = Transfer(receive)
    try:
        yield active
    finally:
        active.close()
        scope.pop("kb_transfer", None)


class FileTransfers:
    """Hold capacity outside middleware that buffers the response."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not scope["path"].startswith("/api/knowledge/"):
            return await self.app(scope, receive, send)
        with transfer(scope, receive) as active:
            try:
                if scope["method"] == "POST" and scope["path"].endswith("/changes"):
                    try:
                        receive = await active.batch_reader(scope)
                    except ClientDisconnect:
                        return
                    except KnowledgeApiError as error:
                        response = JSONResponse(
                            {"detail": error.detail},
                            status_code=error.status_code,
                            headers=error.headers,
                        )
                        return await response(scope, receive, send)
                await self.app(scope, receive, send)
            except asyncio.CancelledError:
                if not active.disconnected:
                    raise


async def read_bytes(
    client: Any, repo: str, commit: str, path: str, version: str, limit: int
) -> bytes:
    blob = await client.read_blob(
        repo, path, ref=commit, version=version, max_bytes=limit
    )
    if blob.status == "missing":
        raise missing(path)
    if blob.status == "too_large":
        raise too_large(limit)
    if blob.status == "unreadable":
        raise invalid_link(path)
    if blob.status != "found":
        raise storage_unavailable()
    if len(blob.data) > limit:
        raise too_large(limit)
    if await asyncio.to_thread(git_blob_sha, blob.data) != version:
        raise invalid_link(path)
    return blob.data


def media_type(path: str, data: bytes) -> str:
    if image := image_signature(data):
        return image
    if path.endswith(".md"):
        decoder = codecs.getincrementaldecoder("utf-8")()
        try:
            for start in range(0, len(data), MB):
                decoder.decode(data[start : start + MB])
            decoder.decode(b"", final=True)
        except UnicodeDecodeError:
            pass
        else:
            return "text/markdown; charset=utf-8"
    return "application/octet-stream"


def response(path: str, version: str, data: bytes | None, media: str = "") -> Response:
    headers = {
        "ETag": f'"{version}"',
        "X-Content-Type-Options": "nosniff",
        "Content-Security-Policy": "default-src 'none'; sandbox",
        "Referrer-Policy": "no-referrer",
        "Cache-Control": "private, no-cache",
    }
    if data is None:
        return Response(status_code=304, headers=headers)
    disposition = "attachment" if media == "application/octet-stream" else "inline"
    name = quote(path.rsplit("/", 1)[-1], safe="")
    headers["Content-Disposition"] = f"{disposition}; filename*=UTF-8''{name}"
    return Response(data, media_type=media, headers=headers)
