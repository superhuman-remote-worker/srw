"""The knowledge base API: notes for any application, under ``/api/knowledge``.

``{kb_id}`` is a project's id for its own knowledge base, or a connector's id
for a connected one, which can be read only. Every answer that refuses carries
``{"detail": {"code", "message"}}``.

Personal access tokens need ``knowledge:read`` or ``knowledge:write``, or the
same for one knowledge base (``knowledge:read:<id>``); see
``security.token_scopes``.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from typing import Any

from fastapi import APIRouter, Depends, Header, Query, Request, Response

from orchestrator.schemas.knowledge_bases import (
    FileMove,
    KnowledgeChanges,
    KnowledgeSearch,
    NoteChangeRequest,
    NoteCreate,
    NoteRestore,
)
from orchestrator.security.knowledge_access import (
    KnowledgeApiError,
    require_knowledge_base,
    require_knowledge_reader,
)
from orchestrator.services import (
    kb_changes,
    kb_files,
    kb_history,
    kb_note_plan,
    kb_note_requests,
    knowledge_bases,
)
from orchestrator.services import kb_note_commands as commands

router = APIRouter(prefix="/api/knowledge", tags=["knowledge bases"])


@dataclass(frozen=True)
class KnowledgeBasesDependencies:
    """Per-app auth store and the collaborators of the service."""

    store: Any
    service: knowledge_bases.KnowledgeBaseDependencies
    #: What this application's change feeds keep between two requests.
    feeds: kb_changes.FeedMemory


def _has_nul(value: Any) -> bool:
    if isinstance(value, dict):
        return any(_has_nul(k) or _has_nul(v) for k, v in value.items())
    if isinstance(value, (list, tuple)):
        return any(map(_has_nul, value))
    return isinstance(value, str) and "\x00" in value


async def get_knowledge_bases_dependencies(
    request: Request,
) -> AsyncIterator[KnowledgeBasesDependencies]:
    """Reject NUL before a parameter can reach PostgreSQL or Git."""
    if _has_nul(request.path_params.get("note_id")):
        raise KnowledgeApiError(404, "not_found", "There is no such note")
    body = None
    if request.scope["route"].body_field is not None and await request.body():
        try:
            body = await request.json()
        except ValueError:
            raise KnowledgeApiError(
                422, "invalid_parameter", "Send a JSON body"
            ) from None
    if isinstance(body, dict) and isinstance(body.get("operations"), list):
        # A file's text goes only to Git. It may contain any UTF-8 bytes.
        body = {
            **body,
            "operations": [
                {**op, "text": None}
                if isinstance(op, dict)
                and op.get("op") == "put_file"
                and isinstance(op.get("path"), str)
                and not kb_note_plan.is_note_path(op["path"])
                else op
                for op in body["operations"]
            ],
        }
    if _has_nul((request.path_params, request.query_params.multi_items(), body)):
        raise KnowledgeApiError(
            422, "invalid_parameter", "Parameters cannot contain NUL"
        )
    deps = request.app.state.knowledge_bases_dependencies_factory()
    with kb_files.transfer(request.scope, request.receive) as active:
        yield replace(deps, service=replace(deps.service, transfer=active))


@router.get("/bases")
async def list_knowledge_bases(
    request: Request,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """The knowledge bases you can reach, with your role in each."""
    _user, bases = await require_knowledge_reader(request, dependencies.store)
    return await knowledge_bases.list_bases(bases, dependencies=dependencies.service)


@router.get("/bases/{kb_id}")
async def get_knowledge_base(
    request: Request,
    kb_id: str,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """One knowledge base: the state of its index, and its types, statuses and
    tags with how many notes have them."""
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    return await knowledge_bases.get_base(kb, dependencies=dependencies.service)


@router.post("/bases/{kb_id}/reindex", status_code=202)
async def reindex_knowledge_base(
    request: Request,
    kb_id: str,
    full: bool = Query(
        False, description="Read every file again and make new embeddings"
    ),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Look at the repository now instead of at the next regular time.

    Answers at once; the state is in ``GET /bases/{kb_id}``. For a connected
    knowledge base only its owner may ask.
    """
    _user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write"
    )
    return await knowledge_bases.refresh(
        kb, full=full, dependencies=dependencies.service
    )


@router.get("/bases/{kb_id}/notes")
async def list_notes(
    request: Request,
    kb_id: str,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """The notes, filtered and sorted.

    Filters, all combinable: ``type``, ``status``, ``tag`` (each repeatable),
    ``tag_mode=any|all``, ``path_prefix``, ``modified_after``,
    ``modified_before``, and any header field with ``property.<name>=<value>``,
    ``property.<name>.gte``, ``.lte`` and ``.exists=true|false``.

    ``sort`` is ``modified_at`` (the default), ``created_at``, ``title``,
    ``path`` or ``property.<name>``, with ``order=asc|desc``.
    ``include=body,links`` adds the text and the links. ``limit`` is 50, at
    most 500; ``cursor`` from the answer brings the next page.
    """
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    asked = knowledge_bases.parse_note_list(request.query_params.multi_items())
    return await knowledge_bases.list_notes(
        kb, asked, dependencies=dependencies.service
    )


@router.get("/bases/{kb_id}/notes/{note_id}")
async def get_note(
    request: Request,
    kb_id: str,
    note_id: str,
    commit: str | None = None,
    include: list[str] = Query([], description="links, targets or both"),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """One note with its text."""
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    if commit is not None:
        if "include" in request.query_params:
            raise KnowledgeApiError(
                422,
                "invalid_parameter",
                "Leave out include when asking for an older version",
            )
        history = await kb_history.history(kb, dependencies.service, dependencies.feeds)
        return await history.note(note_id, kb_history.commit_id(commit))
    fields = {name.strip() for part in include for name in part.split(",")}
    if fields - {"", "links", "targets"}:
        raise KnowledgeApiError(
            422, "invalid_parameter", "Use links or targets for include"
        )
    if "targets" in fields:
        history = await kb_history.history(kb, dependencies.service, dependencies.feeds)
    note = await knowledge_bases.get_note(
        kb, note_id, include=list(fields), dependencies=dependencies.service
    )
    if "targets" in fields:
        note["targets"] = await kb_note_plan.targets(history, note)
    return note


@router.get("/bases/{kb_id}/notes/{note_id}/versions")
async def note_versions(
    request: Request,
    kb_id: str,
    note_id: str,
    limit: int = Query(20, ge=1, le=50),
    cursor: str | None = Query(None, max_length=4000),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """The changes to a note, newest first, even after its deletion."""
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    history = await kb_history.history(kb, dependencies.service, dependencies.feeds)
    return await history.versions(note_id, limit, cursor)


@router.get("/bases/{kb_id}/deleted")
async def deleted_notes(
    request: Request,
    kb_id: str,
    limit: int = Query(50, ge=1, le=200),
    cursor: str | None = Query(None, max_length=4000),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Notes that can be brought back, most recently deleted first."""
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    return await kb_history.deleted(
        kb, limit, cursor, dependencies=dependencies.service, memory=dependencies.feeds
    )


@router.post("/bases/{kb_id}/notes/{note_id}/restore")
async def restore_note(
    request: Request,
    kb_id: str,
    note_id: str,
    body: NoteRestore = NoteRestore(),
    if_match: str | None = Header(None),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Restore a note in a new commit. Replacing a note needs its version."""
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write"
    )
    return await commands.run(
        kb_note_requests.restore(note_id, body, if_match, dependencies.feeds),
        kb,
        actor=commands.Actor.of(user),
        message=body.message,
        idempotency_key=body.idempotency_key,
        digest=kb_note_requests.digest("restore", kb.id, note_id, body, if_match),
        dependencies=dependencies.service,
    )


@router.post("/bases/{kb_id}/notes", status_code=201)
async def create_note(
    request: Request,
    kb_id: str,
    body: NoteCreate,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Create a note.

    Its id is made from the title, unless you name one. If that id is taken
    the answer is 409 ``id_exists`` with the note that has it; an archived or
    superseded note does not hold its title.
    """
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write"
    )
    return await commands.run(
        kb_note_requests.creation(body),
        kb,
        actor=commands.Actor.of(user),
        message=body.message,
        idempotency_key=body.idempotency_key,
        digest=kb_note_requests.digest("create", kb.id, None, body),
        dependencies=dependencies.service,
    )


@router.patch("/bases/{kb_id}/notes/{note_id}")
async def change_note(
    request: Request,
    kb_id: str,
    note_id: str,
    body: NoteChangeRequest,
    if_match: str | None = Header(None),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Change a note: its text, its fields, or several things together.

    What you do not send stays as it is. Every change but a whole new ``body``
    is applied to the newest text, so it needs no ``version``; ``body`` does,
    or ``"*"`` to replace whatever is there. If the version you name is not the
    current one, the answer is 412 ``version_changed`` with the note as it is.
    """
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write"
    )
    return await commands.run(
        kb_note_requests.change(note_id, body, if_match),
        kb,
        actor=commands.Actor.of(user),
        message=body.message,
        idempotency_key=body.idempotency_key,
        digest=kb_note_requests.digest("change", kb.id, note_id, body, if_match),
        dependencies=dependencies.service,
    )


@router.delete("/bases/{kb_id}/notes/{note_id}")
async def delete_note(
    request: Request,
    kb_id: str,
    note_id: str,
    if_match: str | None = Header(None),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Delete a note. Its text stays in the history of the repository.

    With ``If-Match`` only if it still has that version.
    """
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write"
    )
    return await commands.run(
        commands.Delete(note_id, kb_note_requests.guard(if_match)),
        kb,
        actor=commands.Actor.of(user),
        dependencies=dependencies.service,
    )


@router.post("/bases/{kb_id}/changes")
async def apply_changes(
    request: Request,
    kb_id: str,
    body: KnowledgeChanges,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Apply the operations in order in one commit, or check them with dry_run."""
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write"
    )
    return await commands.run(
        kb_note_requests.batch(body, dependencies.feeds),
        kb,
        actor=commands.Actor.of(user),
        message=body.message,
        idempotency_key=body.idempotency_key,
        digest=await asyncio.to_thread(
            kb_note_requests.digest, "batch", kb.id, None, body
        )
        if body.idempotency_key
        else "",
        dependencies=dependencies.service,
    )


@router.get("/bases/{kb_id}/changes")
async def list_changes(
    request: Request,
    kb_id: str,
    since: str | None = Query(
        None,
        max_length=4000,
        description="The cursor of an earlier answer, or `now` for a cursor only",
    ),
    wait: int = Query(
        0,
        ge=0,
        le=kb_changes.MAX_WAIT_SECONDS,
        description="Seconds to hold back an answer without changes",
    ),
    limit: int = Query(kb_changes.PAGE_DEFAULT, ge=1, le=kb_changes.PAGE_MAX),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """What changed after ``since``: each note and file once, as it is now.

    Without ``since`` it is everything there is. Keep the answer's ``cursor``
    and send it as ``since`` the next time; while ``more`` is true, ask again
    at once. With ``wait`` the answer comes as soon as something changes.

    The changes come from Git, so it does not matter who made them. If the
    state a cursor names no longer exists, the answer is 410
    ``cursor_unknown``: begin again without ``since``.
    """
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    return await kb_changes.list_changes(
        kb,
        since=since,
        wait=wait,
        limit=limit,
        dependencies=dependencies.service,
        memory=dependencies.feeds,
        hung_up=request.is_disconnected,
    )


@router.get("/bases/{kb_id}/files")
async def list_files(
    request: Request,
    kb_id: str,
    path_prefix: str | None = Query(None, max_length=1000),
    include: str | None = Query(None, pattern="^links$"),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Every file in the repository, notes and others.

    A Markdown file that could not be read as a note has the reason in
    ``error``. With ``include=links``, files list the notes that show them.
    """
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    return await knowledge_bases.list_files(
        kb,
        path_prefix=path_prefix,
        links=include == "links",
        dependencies=dependencies.service,
    )


@router.get("/bases/{kb_id}/files/{path:path}")
async def get_file(
    request: Request,
    kb_id: str,
    path: str,
    commit: str | None = None,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> Response:
    """Return bytes from a single Git tree, with the blob id as ETag."""
    _user, kb = await require_knowledge_base(request, dependencies.store, kb_id)
    history = await kb_history.history(kb, dependencies.service, dependencies.feeds)
    ref, files = await history.file_at(kb_files.check_path(path), commit)
    version = files.versions[path]
    for header in request.headers.getlist("if-none-match"):
        if any(
            tag.strip().removeprefix("W/") in ("*", f'"{version}"')
            for tag in header.split(",")
        ):
            return kb_files.response(path, version, None)
    size = files.sizes.get(path, kb_files.READ_LIMIT)
    if size > kb_files.READ_LIMIT:
        raise kb_files.too_large(kb_files.READ_LIMIT)
    await dependencies.service.hold(size)
    data = await kb_files.read_bytes(
        history.client, history.ref.repo, ref, path, version, kb_files.READ_LIMIT
    )
    media = await asyncio.to_thread(kb_files.media_type, path, data)
    return kb_files.response(path, version, data, media)


@router.put("/bases/{kb_id}/files/{path:path}")
async def put_file(
    request: Request,
    kb_id: str,
    path: str,
    if_match: str | None = Header(None),
    if_none_match: str | None = Header(None),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Store the file as sent. Only a note needs a readable header."""
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write", project_only=True
    )
    async with kb_note_requests.upload(
        request, path, dependencies.service.knowledge_file_max_bytes
    ) as content:
        return await commands.run(
            commands.PutFile(
                path,
                content,
                kb_note_requests.guard(if_match),
                only_new=if_none_match == "*",
            ),
            kb,
            actor=commands.Actor.of(user),
            dependencies=dependencies.service,
        )


@router.patch("/bases/{kb_id}/files/{path:path}")
async def move_file(
    request: Request,
    kb_id: str,
    path: str,
    body: FileMove,
    if_match: str | None = Header(None),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Move a file, keeping links to it unless asked to leave them alone."""
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write", project_only=True
    )
    return await commands.run(
        commands.MoveFile(
            path,
            body.to,
            kb_note_requests.guard(if_match, body.version),
            body.update_links,
        ),
        kb,
        actor=commands.Actor.of(user),
        message=body.message,
        idempotency_key=body.idempotency_key,
        digest=kb_note_requests.digest("move_file", kb.id, path, body, if_match),
        dependencies=dependencies.service,
    )


@router.delete("/bases/{kb_id}/files/{path:path}")
async def delete_file(
    request: Request,
    kb_id: str,
    path: str,
    if_match: str | None = Header(None),
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Delete a file by path, including a note with a broken header."""
    user, kb = await require_knowledge_base(
        request, dependencies.store, kb_id, need="write", project_only=True
    )
    return await commands.run(
        commands.DeleteFile(path, kb_note_requests.guard(if_match)),
        kb,
        actor=commands.Actor.of(user),
        dependencies=dependencies.service,
    )


@router.post("/search")
async def search_knowledge_bases(
    request: Request,
    body: KnowledgeSearch,
    dependencies: KnowledgeBasesDependencies = Depends(
        get_knowledge_bases_dependencies
    ),
) -> dict[str, Any]:
    """Search one, several or all of your knowledge bases.

    ``kind`` selects notes, files or both. Files match paths and link labels.
    ``mode``: ``hybrid`` by meaning and words, ``words``, ``exact`` for a text
    and ``regex`` for a regular expression, both line by line. The answer's
    ``mode`` is the one that really ran, with a ``notice`` when it is another.
    """
    _user, bases = await require_knowledge_reader(request, dependencies.store)
    if body.bases:
        reached = {kb.id: kb for kb in bases}
        missing = [str(kb_id) for kb_id in body.bases if kb_id not in reached]
        if missing:
            raise KnowledgeApiError(
                404,
                "not_found",
                "There is no such knowledge base, or you cannot reach it: "
                + ", ".join(missing),
            )
        bases = [reached[kb_id] for kb_id in dict.fromkeys(body.bases)]
    return await knowledge_bases.search(bases, body, dependencies=dependencies.service)
