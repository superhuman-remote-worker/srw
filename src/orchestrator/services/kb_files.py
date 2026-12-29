"""Bound the bytes held by a knowledge request through its last ASGI send."""

from __future__ import annotations

import asyncio
import codecs
from collections import deque
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from tempfile import SpooledTemporaryFile
from typing import Any, BinaryIO
from urllib.parse import quote

from fastapi import Request, Response
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from orchestrator.security.auth import require_approved_user
from orchestrator.security.knowledge_access import KnowledgeApiError
from orchestrator.services.media_detection import image_signature
from shared.repo_path_safety import check_repo_path_shape
from shared.runtime.services.forge import git_blob_sha

MB = 1024 * 1024
MAX_NOTE_BYTES = 1_000_000
READ_LIMIT = 100 * MB
AGENT_READ_LIMIT = 25 * MB
WAIT_SECONDS = 15.0
BUDGET = 256 * MB


def commit_limit(file_limit: int) -> int:
    return max(50 * MB, file_limit)


def commit_too_large() -> KnowledgeApiError:
    return KnowledgeApiError(
        413, "commit_too_large", "Too many bytes for one commit. Use several batches"
    )


def write_cost(size: int) -> int:
    """The payload and room for the current and outgoing encoding blocks."""
    return size + 384 * 1024 if size > MB else 0


class NeedCapacity(Exception):
    """Leave the branch before waiting for a larger reservation."""

    def __init__(self, size: int):
        self.size = size


class FileBudget:
    """Grant requests in arrival order, including across knowledge bases."""

    def __init__(self, capacity: int = BUDGET):
        self.capacity = self.available = capacity
        self._waiting: deque[tuple[int, asyncio.Future]] = deque()

    def try_acquire(self, amount: int) -> bool:
        if self._waiting or amount > self.available:
            return False
        self.available -= amount
        return True

    async def acquire(self, amount: int) -> None:
        if self.try_acquire(amount):
            return
        ready = asyncio.get_running_loop().create_future()
        entry = (amount, ready)
        self._waiting.append(entry)
        try:
            await ready
        except asyncio.CancelledError:
            if ready.cancelled():
                self._waiting.remove(entry)
                self._wake()
            else:
                self.release(amount)
            raise

    def release(self, amount: int) -> None:
        self.available += amount
        self._wake()

    def _wake(self) -> None:
        while self._waiting:
            amount, ready = self._waiting[0]
            if ready.cancelled() or amount > self.available:
                return
            self._waiting.popleft()
            self.available -= amount
            ready.set_result(None)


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
async def spool(
    request: Request, limit: int, *, batch: bool = False
) -> AsyncIterator[Upload]:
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
            if max(size, declared) > limit:
                if size >= (limit + READ_LIMIT if batch else READ_LIMIT):
                    break
                continue
            if size > MAX_NOTE_BYTES:
                if size - len(part) <= MAX_NOTE_BYTES:
                    await asyncio.to_thread(stream.rollover)
                await asyncio.to_thread(stream.write, part)
            else:
                stream.write(part)
        if max(size, declared) > limit:
            if batch:
                raise commit_too_large()
            if limit == MAX_NOTE_BYTES:
                raise KnowledgeApiError(
                    413,
                    "note_too_large",
                    f"A note holds at most {MAX_NOTE_BYTES} bytes",
                )
            raise too_large(limit)
        yield Upload(stream, size)


class Transfer:
    """One reservation for the body, planner and outgoing files."""

    def __init__(self, receive: Receive):
        self.receive = receive
        self.owner = asyncio.current_task()
        self.watcher: asyncio.Task | None = None
        self.budget: FileBudget | None = None
        self.held = 0
        self.body_size = 0
        self.waited = 0.0
        self.planning = False
        self.writing = False
        self.disconnected = False
        self.started: float | None = None

    async def _watch(self) -> None:
        while True:
            message = await self.receive()
            if message["type"] == "http.disconnect":
                self.disconnected = True
                if not self.writing:
                    self.owner.cancel()
                return

    async def reserve(self, budget: FileBudget, size: int) -> None:
        """Reserve the peak for this request, counting bytes already held once."""
        amount = min(size, budget.capacity)
        if size <= MB or amount <= self.held:
            return
        loop = asyncio.get_running_loop()
        start = loop.time()
        if not self.watcher:
            self.started = start
            self.watcher = asyncio.create_task(self._watch())
        if self.planning:
            if not budget.try_acquire(amount - self.held):
                raise NeedCapacity(size)
            self.budget = budget
            self.held = amount
            return
        try:
            async with asyncio.timeout(WAIT_SECONDS - self.waited):
                await budget.acquire(amount - self.held)
                self.budget = budget
                self.held = amount
        except TimeoutError:
            raise storage_unavailable("Too many large files. Try again soon") from None
        finally:
            self.waited += loop.time() - start

    @contextmanager
    def on_branch(self) -> Iterator[None]:
        self.planning = True
        try:
            yield
        finally:
            self.planning = False

    async def wait_for_plan(self, budget: FileBudget, amount: int) -> None:
        # The discarded plan no longer owns any text. Keep the JSON and its fields.
        retained = min(2 * self.body_size, self.held)
        if retained < self.held:
            budget.release(self.held - retained)
            self.held = retained
        await self.reserve(budget, amount)

    @contextmanager
    def write(self) -> Iterator[None]:
        """A lost connection must not interrupt a commit or its receipt."""
        self.writing = True
        try:
            yield
        finally:
            self.writing = False

    def close(self) -> None:
        if self.watcher:
            self.watcher.cancel()
        if self.budget:
            self.budget.release(self.held)
            self.held = 0
            self.budget = None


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


class BatchUploads:
    """Check sign-in and bound the incoming JSON before FastAPI decodes it."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if not (
            scope["type"] == "http"
            and scope["method"] == "POST"
            and scope["path"].startswith("/api/knowledge/bases/")
            and scope["path"].endswith("/changes")
        ):
            return await self.app(scope, receive, send)
        sent = False

        async def batch_receive() -> Message:
            nonlocal sent
            if sent:
                return await receive()
            sent = True
            # FastAPI has matched the route. A token can now be checked against its scope.
            request = Request(scope, receive)
            deps = request.app.state.knowledge_bases_dependencies_factory()
            await require_approved_user(request, deps.store)
            limit = commit_limit(deps.service.knowledge_file_max_bytes)
            async with spool(request, 2 * limit, batch=True) as upload:
                if upload.size > MB:
                    # Claim the JSON, decoded text and its upload together. Otherwise
                    # two batches can each hold their text waiting to encode it.
                    active.body_size = upload.size
                    cost = 2 * upload.size + write_cost(min(limit, upload.size))
                    await active.reserve(deps.service.file_budget, cost)
                    data = await asyncio.to_thread(upload.read)
                else:
                    data = upload.read()
            return {"type": "http.request", "body": data, "more_body": False}

        with transfer(scope, receive) as active:
            await self.app(scope, batch_receive, send)


class FileTransfers:
    """Hold capacity outside middleware that buffers the response."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or not scope["path"].startswith(
            ("/api/knowledge/", "/api/session-runtime/knowledge/")
        ):
            return await self.app(scope, receive, send)
        with transfer(scope, receive) as active:

            async def send_if_connected(message: Message) -> None:
                if not active.disconnected:
                    await send(message)

            try:
                await self.app(scope, receive, send_if_connected)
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
