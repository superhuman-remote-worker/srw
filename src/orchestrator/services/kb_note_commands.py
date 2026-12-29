"""Commit one plan with every version it replaces. The branch queue saves work,
but it is Git that decides which changes can land together.

Design: knowledge-base/knowledge/features/knowledge_base_api.md §5.6, §6.2.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Mapping
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Any, Optional

from orchestrator.security.knowledge_access import KnowledgeApiError, KnowledgeBase
from orchestrator.services import kb_graph, kb_materialize, kb_write_requests
from orchestrator.services import knowledge_bases as reads
from orchestrator.services.kb_changes import FeedMemory
from orchestrator.services.kb_files import NeedCapacity
from orchestrator.services.kb_history import History
from orchestrator.services.kb_note_operations import (
    Batch,
    Change,
    Command,
    Create,
    Delete,
    DeleteFile,
    Guard,
    MoveFile,
    PutFile,
    Refusal,
    Restore,
    _header,
    check_archive,
    check_note_path,
    make_plan,
    version_required,
)
from orchestrator.services.kb_note_plan import (
    MAX_NOTE_BYTES,
    Asset,
    Blob,
    Branch,
    Desk,
    File,
    FileChange,
    Plan,
    is_note_path,
    note_id_at,
)
from orchestrator.services.kb_reindex import NoteIndexError
from orchestrator.services.kb_write_requests import WriteRequest
from shared.runtime.knowledge.note_edits import TextEdit
from shared.runtime.services.knowledge_store import KnowledgeStore

logger = logging.getLogger(__name__)

#: How long a write waits for the others on its branch.
TURN_SECONDS = 10.0
#: How long a write may take in all.
DEADLINE_SECONDS = 20.0
_ATTEMPTS = 5
_COMMIT_PAGE = 50


def _now() -> datetime:
    return datetime.now(timezone.utc)


# =============================================================================
# Who asks, and what
# =============================================================================


@dataclass(frozen=True)
class Actor:
    """Whose change it is and through which door, for the commit."""

    user_id: str
    via: str

    @classmethod
    def of(cls, user: Mapping[str, Any]) -> "Actor":
        via = {"pat": "api", "mcp": "mcp"}.get(str(user.get("auth_method")), "cockpit")
        return cls(str(user["id"]), via)


def commit_message(
    plan: Plan,
    actor: Actor,
    request: WriteRequest,
    message: Optional[str],
    *,
    batch: bool,
) -> str:
    """Only our own trailers may speak for the caller or name the request."""
    if batch:
        subject = f"kb: {len(plan.results)} changes"
    else:
        result = plan.results[0]
        if plan.restores:
            verb = "restore"
        elif plan.moves:
            verb = "move"
        else:
            verb = {"create": "add", "update": "change", "delete": "delete"}[
                plan.changes[0].operation
            ]
        subject = f"kb: {verb} {result['id'] or result['path']}"
    lines = [
        line.rstrip()
        for line in (message or "").splitlines()
        if not line.strip().lower().startswith("srw-")
    ]
    text = "\n".join(lines).strip() or subject
    trailers = [
        f"SRW-Request: {request.id}",
        f"SRW-User: {actor.user_id}",
        f"SRW-Via: {actor.via}",
    ]
    for path, sha in plan.restores.items():
        value = json.dumps([path, sha]) if batch else sha
        trailers.append(f"SRW-Restored: {value}")
    for old, new in plan.moves.values():
        trailers.append(f"SRW-Moved: {json.dumps([old, new])}")
    return "\n".join([text[:2000], "", *trailers])


class _Unsure(Exception):
    """The forge stopped answering after it was sent a commit."""


async def _find_commit(
    history: History,
    request: WriteRequest,
    since: str | None,
    outcomes: Mapping[str, dict[str, Any]],
    sent: Mapping[str, Plan],
) -> tuple[Plan | None, dict[str, Any]] | None:
    """The trailer identifies the request. The changed blobs identify the attempt."""
    client, ref = history.client, history.ref
    line = f"SRW-Request: {request.id}"
    head = await client.get_branch_head_sha(ref.repo, ref.branch)
    if not head:
        raise _Unsure
    page = 1
    while True:
        commits = await client.get_commits(
            ref.repo, sha=head, page=page, limit=_COMMIT_PAGE
        )
        if commits is None:
            raise _Unsure
        for commit in commits:
            if commit["sha"] == since:
                return None
            if line in commit["message"].splitlines():
                if len(commit["parents"]) != 1:
                    raise _Unsure
                try:
                    before = (await history.files(commit["parents"][0])).versions
                    after = (await history.files(commit["sha"])).versions
                except KnowledgeApiError as error:
                    raise _Unsure from error
                key = kb_write_requests.request_digest(
                    {
                        path: (before.get(path), after.get(path))
                        for path in before.keys() | after.keys()
                        if before.get(path) != after.get(path)
                    }
                )
                if key not in outcomes:
                    raise _Unsure
                return sent.get(key), {**outcomes[key], "commit": commit["sha"]}
        if len(commits) < _COMMIT_PAGE:
            return None
        page += 1


async def _payload(change: FileChange, history: History, head: str) -> dict[str, Any]:
    file: dict[str, Any] = {"path": change.path, "operation": change.operation}
    after = change.after
    if isinstance(after, Asset):
        if change.reuses_blob(history.ref.forge):
            file["blob"] = after.version
        else:
            file["content"] = await after.read(
                history, head, history.dependencies.knowledge_file_max_bytes
            )
    elif after:
        file["content"] = after.text.encode()
    if change.before:
        file["sha"] = change.before.version
    return file


async def _before_delete(plan: Plan, desk: Desk, history: History) -> None:
    """Record the last pushed version even when its path is about to be reused."""
    store = KnowledgeStore(db=desk.db, embedding_service=None)
    for change in plan.changes:
        if (
            not change.old_id
            or not isinstance(change.before, File)
            or change.old_id == change.note_id
            or change.old_id in plan.moves
        ):
            continue
        if not await kb_materialize.index_before_delete(
            store,
            desk.kb.id,
            change.old_id,
            history.client,
            history.ref,
            change.path,
            change.before.version,
            change.before.text,
        ):
            raise reads.storage_unavailable("Cannot record the note before deletion")


async def _commit(
    command: Command | Batch,
    desk: Desk,
    history: History,
    *,
    actor: Actor,
    request: WriteRequest,
    message: Optional[str],
) -> tuple[Plan | None, dict[str, Any]]:
    """Check for a late commit after reading the next tree, before applying edits again."""
    client, ref = history.client, history.ref
    saved = request.planned if request.planned is not None else {}
    since = saved.get("since")
    outcomes = saved.get("attempts", {})
    sent = {}
    unanswered = False
    for attempt in range(_ATTEMPTS):
        if attempt:
            await kb_materialize.pause_before_attempt(attempt)
            history = History(desk.kb, ref, client, desk.dependencies, FeedMemory())
        try:
            head = await history.head()
            files = await history.files(head)
            if (sent or request.planned) and (
                landed := await _find_commit(history, request, since, outcomes, sent)
            ):
                return landed
            branch = Branch(history, head, files)
            plan = await make_plan(command, desk, branch)
        except KnowledgeApiError as error:
            if error.status_code != 503:
                raise
            if unanswered or request.planned:
                raise _Unsure from error
            raise reads.storage_unavailable(
                "The repository did not answer. Nothing was written."
            ) from error
        outcome = plan.outcome(desk.batch)
        if not plan.changes or (isinstance(command, Batch) and command.dry_run):
            return plan, outcome
        transfer = desk.dependencies.transfer
        if transfer:
            await desk.dependencies.hold(
                2 * transfer.body_size + plan.write_cost(ref.forge)
            )
        await _before_delete(plan, desk, history)
        since = since or head
        key = kb_write_requests.request_digest(
            {
                c.path: (
                    c.before.version if c.before else None,
                    c.after.version if c.after else None,
                )
                for c in plan.changes
            }
        )
        outcomes[key] = outcome
        sent = {key: plan}
        saved.update(
            since=since,
            now=desk.now.isoformat(),
            generated_ids=desk.generated_ids,
            attempts=outcomes,
        )
        await kb_write_requests.note_plan(desk.dependencies.store, request, saved)
        done = await client.commit_files(
            ref.repo,
            ref.branch,
            [await _payload(c, history, head) for c in plan.changes],
            commit_message(plan, actor, request, message, batch=desk.batch),
        )
        if done.status == "committed" and done.commit_sha:
            return plan, {**outcome, "commit": done.commit_sha}
        unanswered |= done.status in ("unanswered", "committed")
        if landed := await _find_commit(history, request, since, outcomes, sent):
            return landed
        if isinstance(command, Delete) and command.pin_first_version:
            command = Delete(
                command.note_id,
                Guard(outcome["previous_version"]),
                indexed_path=outcome["path"],
            )
        logger.info(
            "kb-write: commit in %s not taken (%s), attempt %d",
            desk.kb.id,
            done.detail,
            attempt + 1,
        )
    if unanswered:
        raise _Unsure
    raise reads.storage_unavailable(
        "The repository of this knowledge base did not take the change. Nothing was "
        "written; try again"
    )


async def _pending(desk: Desk, versions: Mapping[str, str | None]) -> bool:
    if not versions:
        return False
    rows = await desk.db.fetch(
        """SELECT path, blob_sha FROM knowledge_index
                WHERE kb_id = $1 AND path = ANY($2::text[])
           UNION ALL
           SELECT path, blob_sha FROM knowledge_skipped_files
                WHERE kb_id = $1 AND path = ANY($2::text[])""",
        desk.kb.id,
        list(versions),
    )
    indexed = {r["path"]: r["blob_sha"] for r in rows}
    return any(indexed.get(p) != sha for p, sha in versions.items())


async def _catch_up(desk: Desk) -> bool:
    """A sweep belongs to the application and can finish after this request."""
    while True:
        task = reads.look_at_git(desk.kb, dependencies=desk.dependencies)
        result = await asyncio.shield(task)
        if result.get("status") != "already-indexing":
            return result.get("status") not in ("completed", "up-to-date")
        await asyncio.sleep(0.25)


async def _store(plan: Plan, desk: Desk) -> bool:
    try:
        return await _store_index(plan, desk)
    finally:
        kb_graph.schedule(desk.dependencies, desk.kb.id, plan.changes)


async def _store_index(plan: Plan, desk: Desk) -> bool:
    """Release old paths before storing the notes that take their place."""
    notes = [c for c in plan.changes if is_note_path(c.path)]
    if len(notes) > 25:
        return await _catch_up(desk)
    store = KnowledgeStore(db=desk.db, embedding_service=None)
    for blob in plan.obsolete:
        await store.delete_kb_note(desk.kb.id, blob.path, expected=blob.version)
    for change in notes:
        if not change.before:
            continue
        if not change.after and not change.old_id:
            await desk.db.execute(
                "DELETE FROM knowledge_skipped_files WHERE kb_id = $1 AND path = $2 AND blob_sha = $3",
                desk.kb.id,
                change.path,
                change.before.version,
            )
        if not change.old_id or change.old_id == change.note_id:
            continue
        if change.old_id in plan.moves and not change.after:
            # The store can adopt the old row and keep its vectors.
            continue
        await store.delete_kb_note(
            desk.kb.id, change.path, expected=change.before.version
        )
        await store.delete_pathless_note(desk.kb.id, change.old_id)
    destinations = {new for _, new in plan.moves.values()}
    pending = False
    for change in sorted(notes, key=lambda c: c.path not in destinations):
        if change.after and change.note_id:
            pending |= await _store_text(
                desk, change.path, change.after.text, change.before
            )
    if not plan.changes and plan.note and not desk.batch:
        return await _store_text(desk, plan.note.path, plan.note.text, plan.note)
    return pending


async def _store_text(
    desk: Desk, path: str, text: str, before: Optional[Blob] = None
) -> bool:
    dependencies = desk.dependencies
    result = await kb_materialize.store_committed_note(
        postgres_db=dependencies.store,
        gitea_client=dependencies.gitea_client,
        store=KnowledgeStore(db=desk.db, embedding_service=None),
        embedding_service=await reads.embedding_service(dependencies),
        project_id=str(desk.kb.id),
        content=text,
        intent_id=None,
        path=path,
        previous_version=before.version if before else None,
    )
    dependencies.knowledge_index.wake_embedder()
    return not result["indexed"] or result.get("links_pending", False)


async def _release(
    db: Any, request: WriteRequest, deadline: float, *, uncertain: bool
) -> None:
    """A durable plan remains available for takeover if the pool is busy."""
    if not request.key:
        return
    try:
        async with asyncio.timeout_at(
            min(deadline, asyncio.get_running_loop().time() + 2)
        ):
            if uncertain:
                await kb_write_requests.let_go(db, request)
            else:
                await kb_write_requests.give_back(db, request)
    except TimeoutError:
        logger.warning("kb-write: key cleanup timed out for %s", request.id)


async def run(
    command: Command | Batch,
    kb: KnowledgeBase,
    *,
    actor: Actor,
    message: Optional[str] = None,
    idempotency_key: Optional[str] = None,
    digest: str = "",
    dependencies: reads.KnowledgeBaseDependencies,
) -> dict[str, Any]:
    """The same deadline covers waiting, planning, committing and indexing."""
    dry = isinstance(command, Batch) and command.dry_run
    started = dependencies.transfer.started if dependencies.transfer else None
    end = (started or asyncio.get_running_loop().time()) + DEADLINE_SECONDS
    cleanup = min(2, DEADLINE_SECONDS / 10) if idempotency_key and not dry else 0
    deadline = end - cleanup
    request = None
    try:
        async with asyncio.timeout_at(deadline):
            request = await kb_write_requests.begin(
                dependencies.store,
                caller_id=actor.user_id,
                key=None if dry else idempotency_key,
                digest=digest,
            )
            saved = request.planned or {}
            desk = Desk(
                kb,
                dependencies,
                isinstance(command, Batch),
                datetime.fromisoformat(saved["now"]) if "now" in saved else _now(),
                saved.get("generated_ids", {}),
            )
            if request.finished is not None:
                return await _answer_again(desk, request.finished, deadline)
            try:
                if not isinstance(command, Batch):
                    check_archive(kb, command)
                transfer = dependencies.transfer
                with transfer.write() if transfer and not dry else nullcontext():
                    return await _run(command, desk, actor, message, request, deadline)
            except KnowledgeApiError as error:
                await _release(dependencies.store, request, end, uncertain=False)
                if (
                    not desk.batch
                    and error.status_code == 412
                    and "file" not in error.detail
                ):
                    raise await _version_changed(command, desk) from None
                raise
    except asyncio.CancelledError:
        if request:
            await _release(dependencies.store, request, end, uncertain=True)
        raise
    except (TimeoutError, _Unsure):
        if request:
            await _release(dependencies.store, request, end, uncertain=True)
        if dry or not request:
            raise reads.storage_unavailable() from None
        raise reads.storage_unavailable(
            "The repository of this knowledge base took too long. The change may "
            "have been written: "
            + (
                "send the same request again to find out"
                if idempotency_key
                else "read the file before you send it again"
            )
        ) from None
    except NoteIndexError as error:
        await _release(dependencies.store, request, end, uncertain=False)
        raise reads.storage_unavailable(
            "Cannot record the note before deletion"
        ) from error


async def _run(
    command: Command | Batch,
    desk: Desk,
    actor: Actor,
    message: Optional[str],
    request: WriteRequest,
    deadline: float,
) -> dict[str, Any]:
    dependencies = desk.dependencies
    ref, client = await reads.repository(desk.kb, dependencies)
    transfer = dependencies.transfer
    request = replace(request, planned=request.planned or {})
    while True:
        try:
            async with dependencies.turns.take(
                f"{ref.repo}@{ref.branch}", patience=TURN_SECONDS
            ) as mine:
                if not mine:
                    raise reads.storage_unavailable(
                        "Too many changes are waiting here. Try again soon"
                    )
                history = History(desk.kb, ref, client, dependencies, FeedMemory())
                with transfer.on_branch() if transfer else nullcontext():
                    plan, outcome = await _commit(
                        command,
                        desk,
                        history,
                        actor=actor,
                        request=request,
                        message=message,
                    )
                if isinstance(command, Batch) and command.dry_run:
                    return _batch_answer(outcome, dry_run=True)
                if not desk.batch:
                    await kb_write_requests.finish(dependencies.store, request, outcome)
                    if plan is None:
                        return await _answer_again(desk, outcome, deadline)
                pending = await _index(desk, outcome, deadline, plan)
                if desk.batch:
                    await kb_write_requests.finish(
                        dependencies.store, request, {**outcome, "pending": pending}
                    )
                    return _batch_answer(
                        outcome, repeated=plan is None, pending=pending
                    )
                break
        except NeedCapacity as need:
            amount = need.size
        # Drop the exception and its plan before waiting. The next turn reads HEAD again.
        await transfer.wait_for_plan(dependencies.file_budget, amount)
    return await _answer(desk, outcome, plan.note)


async def _index(
    desk: Desk, outcome: Mapping[str, Any], deadline: float, plan: Plan | None = None
) -> bool:
    """Leave time for the answer even if the index is still catching up."""
    versions = outcome.get("versions", {})
    budget = asyncio.timeout_at(deadline - 0.05)
    try:
        async with budget:
            if outcome["commit"] and not versions:
                return False
            if plan is not None:
                if await _store(plan, desk):
                    return True
            elif not await _pending(desk, versions):
                # After a lost answer only Git has confirmed the change.
                if outcome.get("pending", desk.batch):
                    store = KnowledgeStore(db=desk.db, embedding_service=None)
                    await store.resolve_note_links(desk.kb.id)
                return False
            else:
                # Another writer may already have superseded the committed versions.
                if await _catch_up(desk):
                    return True
                ref, client = await reads.repository(desk.kb, desk.dependencies)
                history = History(desk.kb, ref, client, desk.dependencies, FeedMemory())
                current = await history.files(await history.head())
                versions = {path: current.versions.get(path) for path in versions}
            return desk.batch and await _pending(desk, versions)
    except TimeoutError:
        if not desk.batch and not budget.expired():
            raise
        return True
    except Exception:
        logger.exception("kb-write: index of %s is behind", desk.kb.id)
        return True
    finally:
        # A sweep must not race this batch to insert the same new notes.
        if outcome["commit"] and (not versions or outcome.get("refresh")):
            reads.look_at_git(desk.kb, after_write=True, dependencies=desk.dependencies)


def _batch_answer(
    outcome: Mapping[str, Any],
    *,
    repeated: bool = False,
    dry_run: bool = False,
    pending: bool = False,
) -> dict[str, Any]:
    return {
        "commit": outcome["commit"],
        "results": outcome["results"],
        "links_updated": outcome["links_updated"],
        "repeated": repeated,
        "dry_run": dry_run,
        "pending": pending,
    }


async def _answer(
    desk: Desk, outcome: Mapping[str, Any], file: File | None
) -> dict[str, Any]:
    if outcome.get("kind") == "file":
        return _file_answer(outcome, repeated=False)
    written = _written(outcome, repeated=False)
    if file is None:
        return {
            "id": outcome["note_id"],
            "path": outcome["path"],
            "deleted": True,
            **written,
        }
    note = await desk.note_or_none(outcome["note_id"])
    if not note or note["version"] != file.version or note["path"] != file.path:
        note = desk.note_from_file(file)
    return {**note, **written}


def _file_answer(outcome: Mapping[str, Any], *, repeated: bool) -> dict[str, Any]:
    return {
        "kind": "file",
        "path": outcome["path"],
        "version": outcome["version"],
        "size": outcome["size"],
        "previous_commit": outcome["previous_commit"],
        **({"deleted": True} if outcome["operation"] == "delete" else {}),
        **_written(outcome, repeated=repeated),
    }


def _written(outcome: Mapping[str, Any], *, repeated: bool) -> dict[str, Any]:
    return {
        "commit": outcome.get("commit"),
        "previous_version": outcome.get("previous_version"),
        "repeated": repeated,
        "already_applied": outcome.get("commit") is None,
        "moved_from": outcome.get("moved_from"),
        "links_updated": outcome.get("links_updated", []),
    }


async def _answer_again(
    desk: Desk, outcome: Mapping[str, Any], deadline: float
) -> dict[str, Any]:
    """Keep the original results. A single write also returns the note now."""
    if desk.batch:
        return _batch_answer(
            outcome, repeated=True, pending=await _index(desk, outcome, deadline)
        )
    if outcome.get("links_updated") or outcome.get("kind") == "file":
        await _index(desk, outcome, deadline)
    if outcome.get("kind") == "file":
        return _file_answer(outcome, repeated=True)
    written = _written(outcome, repeated=True)
    gone = {"id": outcome["note_id"], "path": outcome["path"], "deleted": True}
    if outcome["operation"] == "delete":
        return {**gone, **written}
    note = await _current_note(desk, note_id=outcome["note_id"])
    return {**(note or gone), **written}


async def _current_note(
    desk: Desk,
    *,
    note_id: str | None = None,
    path: str | None = None,
) -> dict[str, Any] | None:
    """A repeat or a conflict can arrive before the newest text was stored."""
    ref, client = await reads.repository(desk.kb, desk.dependencies)
    history = History(desk.kb, ref, client, desk.dependencies, FeedMemory())
    head = await history.head()
    files = await history.files(head)
    if note_id is not None:
        path = await history.find(note_id, head, files.versions, report_invalid=True)
    if not path or path not in files.notes:
        return None
    version = files.versions[path]
    if note_id is not None:
        note = await desk.note_or_none(note_id)
        if note and note["path"] == path and note["version"] == version:
            return note
    text = (await history.texts(head, [path]))[path]
    if text is None:
        raise reads.storage_unavailable()
    actual = note_id_at(path, _header(text))
    if note_id is not None and actual != note_id:
        raise reads.storage_unavailable()
    note_id = actual
    await _store_text(desk, path, text)
    note = await desk.note_or_none(note_id)
    if note and note["path"] == path and note["version"] == version:
        return note
    return desk.note_from_file(File(path, version, text))


async def _version_changed(command: Command, desk: Desk) -> KnowledgeApiError:
    """A conflict brings the current note when it can be read."""
    try:
        if isinstance(command, (Change, Restore, Delete)):
            note = await _current_note(desk, note_id=command.note_id)
        else:
            note = await _current_note(desk, path=command.path)
    except KnowledgeApiError:
        note = None
    return KnowledgeApiError(
        412,
        "version_changed",
        "Somebody changed this since you read it. It is in this answer as it is now"
        if note
        else "This changed since you read it, or is gone",
        note=note,
    )


__all__ = [
    "Actor",
    "Batch",
    "Refusal",
    "MAX_NOTE_BYTES",
    "Change",
    "Command",
    "Create",
    "Delete",
    "DeleteFile",
    "Guard",
    "MoveFile",
    "PutFile",
    "Restore",
    "TextEdit",
    "check_note_path",
    "run",
    "version_required",
]
