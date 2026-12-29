"""The file part of kb_read and kb_search, served by the orchestrator."""

from __future__ import annotations

import json
import logging
import mimetypes
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from time import monotonic

import httpx

from agent.services.image_compose import MAX_DECODE_PIXELS, image_size, sniff_mime
from agent.services.image_downscale import downscale_image_bytes, resolve_max_edge
from agent.tools.context import ToolContext
from agent.tools.session_runtime_client import runtime_actor_request
from agent.tools.workspace.files import (
    MAX_LINE_LENGTH,
    MAX_LINE_LIMIT,
    read_word_limit,
    show_image,
)
from shared.knowledge_bindings import KnowledgeBinding
from shared.runtime_actor import RuntimeActorContext
from shared.workspace_disk import format_bytes

logger = logging.getLogger(__name__)
_ROUTE = "/api/session-runtime/knowledge"
_SEARCH_SECONDS = 5.0
_searches = ThreadPoolExecutor(thread_name_prefix="kb-files")


def available(context: ToolContext, bindings: list[KnowledgeBinding]) -> bool:
    actor = getattr(context, "runtime_actor", None)
    return bool(
        isinstance(actor, RuntimeActorContext)
        and actor.access_credential
        and any(b.is_native for b in bindings)
    )


def _shown_in(ids: list[str]) -> str:
    return ", shown in " + ", ".join(ids) if ids else ""


def _literal(text: str) -> str:
    # Only an image we opened may produce a provider image block.
    return text.replace("<image_data", "&lt;image_data").replace(
        "<page_image", "&lt;page_image"
    )


def _text(context: ToolContext, data: bytes) -> str:
    if b"\0" in data:
        return "This tool cannot show this file."
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return "This tool cannot show this file."
    words = read_word_limit(context)
    if (
        len(text) > MAX_LINE_LIMIT * (MAX_LINE_LENGTH + 2)
        or len(lines := text.splitlines()) > MAX_LINE_LIMIT
        or any(len(line) > MAX_LINE_LENGTH for line in lines)
        or len(text.split(maxsplit=words)) > words
    ):
        return "This text is too long to show in one read."
    return _literal(text)


def _picture(context: ToolContext, data: bytes, mime: str) -> str:
    # The downscaler returns the original on failure. Never pass a full-size
    # repository picture through in that case, even to the vision helper.
    size = image_size(data)
    if size and size[0] * size[1] <= MAX_DECODE_PIXELS:
        edge = context.get_config("image_max_edge") or resolve_max_edge(None, None)
        small, mime = downscale_image_bytes(data, mime, edge)
        if max(size) <= edge or small is not data:
            return show_image(context, small, mime)
    return "You did not see this image. It is too large or damaged."


def _display(context: ToolContext, path: str, response: httpx.Response) -> str:
    data = response.content
    image = sniff_mime(data)
    media = image or mimetypes.guess_type(path)[0] or "application/octet-stream"
    notes = json.loads(response.headers.get("X-Knowledge-Notes", "[]"))
    header = f"{path} ({media}, {len(data):,} bytes){_shown_in(notes)}"
    if image:
        content = _picture(context, data, image)
    elif media.startswith(("image/", "audio/", "video/")) or media == "application/pdf":
        content = "This tool cannot show this file."
    else:
        content = _text(context, data)
    return f"{_literal(header)}\n{content}"


def read(context: ToolContext, bindings: list[KnowledgeBinding], path: str) -> str:
    missing = f"There is no file at {path}"
    if not available(context, bindings):
        return missing
    found = None
    try:
        for binding in bindings:
            if not binding.is_native:
                continue
            response = runtime_actor_request(
                context.runtime_actor,
                f"{_ROUTE}/file",
                params={"kb": str(binding.kb_id), "path": path},
                timeout=30.0,
            )
            if response is None or response.status_code in (401, 403, 404):
                continue
            if response.status_code == 413:
                return f"{path} is too large to open."
            response.raise_for_status()
            if found is not None:
                return f"More than one knowledge base has {path}. Give the path with its knowledge base alias."
            found = response
        return _display(context, path, found) if found is not None else missing
    except Exception as error:
        logger.warning("Knowledge file read failed: %s", type(error).__name__)
        return "The knowledge file could not be opened."


def _line(file: dict, path: str) -> str:
    notes = file["links"]["incoming"]
    label = next((note["label"] for note in notes if note.get("label")), None)
    media = file["media_type"].split("/")[-1].upper()
    size = (
        format_bytes(file["size"]).replace("iB", "B")
        if file.get("size") is not None
        else "size unknown"
    )
    caption = f' — "{label}"' if label else ""
    line = f"{path}{caption} ({media}, {size})" + _shown_in([n["id"] for n in notes])
    return _literal(" ".join(line.splitlines()))


def _search(
    actor: RuntimeActorContext,
    bases: dict[str, str],
    questions: list[tuple[str, str]],
    deadline: float,
) -> str:
    lines = {}
    for mode, query in questions:
        remaining = deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError
        response = runtime_actor_request(
            actor,
            f"{_ROUTE}/search-files",
            body={"query": query, "mode": mode, "bases": list(bases)},
            timeout=remaining,
        )
        if monotonic() > deadline:
            raise TimeoutError
        if response is not None and response.status_code == 404:
            return ""
        if response is None or response.status_code != 200:
            raise ValueError("File search unavailable")
        for file in response.json()["files"]:
            path = bases[file["kb_id"]] + file["path"]
            prefix = "may show it — " if file.get("picture_only") else ""
            lines[path] = prefix + _line(file, path)
            if len(lines) == 3:
                break
        if len(lines) == 3:
            break
    if not lines:
        return ""
    return "\n\nFiles (open one with kb_read):\n" + "\n".join(lines.values())


def start_search(
    context: ToolContext,
    bindings: list[KnowledgeBinding],
    query: str | None,
    exact: list[str],
    tags: list[str],
) -> Callable[[], str]:
    """Start beside the note lookup. Even a stuck HTTP call cannot hold up the notes."""
    if tags or not available(context, bindings):
        return lambda: ""
    qualify = sum(b.is_native for b in context.knowledge_bindings) > 1
    bases = {
        str(b.kb_id): b.handle("") if qualify else "" for b in bindings if b.is_native
    }
    questions = [("hybrid", query)] if query and query.strip() else []
    questions.extend(("exact", term) for term in exact)
    deadline = monotonic() + _SEARCH_SECONDS
    task = _searches.submit(_search, context.runtime_actor, bases, questions, deadline)

    def finish() -> str:
        try:
            return task.result(timeout=max(0, deadline - monotonic()))
        except Exception as error:
            task.cancel()
            logger.warning("Knowledge file search failed: %s", type(error).__name__)
            return "\n\nFiles were not searched."

    return finish
