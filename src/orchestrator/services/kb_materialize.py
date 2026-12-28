"""Server-side materialisation of ONE knowledge note into a project's KB repo.

Step 3 of ``knowledge-base/knowledge/features/knowledge_base_repo_separation.md``. The agent used
to materialise every note as ``knowledge/<slug>.md`` inside its own workspace
checkout (``_dual_write_note``), which welded the vault to the jobs repo and,
because it was guarded on ``has_git()``, skipped entirely for anything without
git — persistent sessions, lite tiers, repo-less projects — leaving those
notes pathless and therefore invisible to ``kb_read`` / ``kb_search``. The
write moves here instead: one note, one Gitea commit, into whichever repo §5's
``resolve_kb_repo`` picks for the project.

Nothing downstream changes. Files stay canonical, the reindexer still ingests
``knowledge/**/*.md`` from git on its next sweep and sets ``path``, and reads
keep their ``path IS NOT NULL`` gate. Only the *writer* moved, from the agent's
workspace checkout to a commit the orchestrator makes.

By contract this **never raises for an expected condition**. Every outcome —
including "there is no repo" and "Gitea refused" — comes back as a status dict,
but mutation callers must fail closed unless that result proves the desired
bytes crossed the canonical repository boundary. The durable intent ledger
keeps a failed write visible and retryable instead of allowing an index-only
success.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import random
import re
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Mapping, Optional, Tuple

from orchestrator.services.kb_forge import kb_client_for_repo

# The vault prefix and the repo resolution are both owned by the reindexer:
# the writer and the sweep MUST agree on repo and path or they silently
# diverge (that is the shape of kb_reindex_watermark_never_advances).
from orchestrator.services.kb_reindex import (
    KNOWLEDGE_PREFIX,
    KbRepoRef,
    NoteIndexError,
    _is_duplicate_note_id,
    index_single_note,
    note_fields,
    resolve_kb_repo,
)
from shared.backlog_tags import normalize_tags
from shared.runtime.knowledge.chunker import embedding_version_for_service
from shared.runtime.knowledge.gardener import parse_note_md
from shared.runtime.knowledge.note_changes import NoteChange, apply_note_change
from shared.runtime.knowledge.note_header import HeaderError, as_list, header_json
from shared.runtime.services.forge import git_blob_sha
from shared.runtime.services.knowledge_store import ANY_VERSION

if TYPE_CHECKING:
    from orchestrator.services.kb_note_commands import Actor

logger = logging.getLogger(__name__)

# A slug becomes a repository path (``knowledge/<slug>.md``) and is authored by
# an LLM, so it is untrusted input to a path join. Anything with a separator,
# a leading dot or a traversal segment is refused rather than sanitised —
# silently rewriting a slug would make the file's stem disagree with the
# ``knowledge_index`` row's ``note_id``, and the reindexer matches them by
# stem. Underscores are common in live note ids, hence the permissive body.
_SAFE_SLUG = re.compile(r"^[A-Za-z0-9_][A-Za-z0-9._-]{0,199}$")

# OKF reserved basenames: generated navigation/history that the reindexer
# never indexes (``kb_reindex._RESERVED_BASENAMES``). A note written to one of
# these would clobber generated content AND be permanently invisible to every
# reader, so it is refused at the door instead.
_RESERVED_SLUGS = frozenset({"index", "log"})

_STATUS_COMMITTED = "committed"
_STATUS_SKIPPED = "skipped"
_STATUS_FAILED = "failed"

# How often one call offers its commit to the forge. Gitea answers a commit that
# lost the race for the branch with 500 even when the two touched different
# files, so a refusal alone says nothing about this note.
_COMMIT_ATTEMPTS = 5


async def pause_before_attempt(attempt: int) -> None:
    """A short random wait, so that writers who collided do not meet again."""
    await asyncio.sleep(random.uniform(0.05, 0.25) * attempt)  # noqa: S311


def note_repo_path(slug: str) -> str:
    """The vault-relative path a note materialises to."""
    return f"{KNOWLEDGE_PREFIX}{slug}.md"


def slug_error(slug: str) -> Optional[str]:
    """Operator-readable reason the slug is unusable as a path, else None."""
    candidate = str(slug or "").strip()
    if not candidate:
        return "empty note slug"
    if not _SAFE_SLUG.match(candidate):
        return (
            f"unsafe note slug {candidate!r} — a slug becomes the path "
            f"{KNOWLEDGE_PREFIX}<slug>.md and may only contain letters, "
            "digits, '.', '_' and '-' (no path separators, no leading dot)"
        )
    if candidate.lower() in _RESERVED_SLUGS:
        return (
            f"reserved note slug {candidate!r} — {KNOWLEDGE_PREFIX}"
            f"{candidate}.md is generated OKF navigation and is never indexed"
        )
    return None


#: Ledger operations that hold a change (JSON) instead of a whole file.
METADATA_UPDATE = "metadata-update"
CHANGE = "change"


def _uuid(value: Any) -> str | None:
    try:
        return str(uuid.UUID(str(value))) if value else None
    except ValueError:
        return None


def _delete_reason(reason: str | None) -> str | None:
    """Keep the journal entry separate from SRW's own lines."""
    lines = (
        line
        for line in str(reason or "").splitlines()
        if not line.strip().lower().startswith("srw-")
    )
    return " ".join(" ".join(lines).split())[:500] or None


@dataclass(frozen=True)
class CommitAttribution:
    """Only a job can also stamp the ledger."""

    trailers: str
    job_id: str | None


def commit_attribution(
    *,
    actor: Actor | None = None,
    job_id: str | None = None,
    session_id: str | None = None,
) -> CommitAttribution:
    """Keep external ids on their own lines, even in a repeated write."""
    job = _uuid(job_id) if not session_id else None
    session = _uuid(session_id)
    user = _uuid(actor.user_id) if actor else None
    via = "agent" if job_id or session_id else "system"
    if actor and actor.via in {"cockpit", "api", "mcp"}:
        via = actor.via

    lines = []
    if user:
        lines.append(f"SRW-User: {user}")
    lines.append(f"SRW-Via: {via}")
    if job:
        lines.append(f"SRW-Job: {job}")
    if session:
        lines.append(f"SRW-Session: {session}")
    return CommitAttribution("\n".join(lines), job)


def _commit_message(
    slug: str,
    writer: CommitAttribution,
    *,
    operation: str | None = None,
    reason: str | None = None,
) -> str:
    """A ticket close keeps its short subject even when we know the job."""
    subject = f"kb: {'delete ' if operation == 'delete' else ''}{slug}"
    if writer.job_id and operation != METADATA_UPDATE:
        subject += f" (job {writer.job_id[:8]})"
    if reason and (text := _delete_reason(reason)):
        subject += f"\n\nreason: {text}"
    return f"{subject}\n\n{writer.trailers}"


def _result(
    status: str,
    *,
    reason: Optional[str] = None,
    repo: Optional[str] = None,
    branch: Optional[str] = None,
    path: Optional[str] = None,
    operation: Optional[str] = None,
    canonical_state: Optional[str] = None,
    retry_state: Optional[str] = None,
    recorded: bool = True,
) -> dict[str, Any]:
    """Base result shape every materialiser outcome extends.

    ``canonical_state``/``retry_state`` default to ``None`` like the other
    optional fields — the durable-intent wrapper (``_finish_attempt``)
    overwrites both once an intent exists, so a caller that does not pass
    them keeps today's shape exactly. ``recorded`` defaults ``True`` because
    every existing caller of this function runs *after*
    ``begin_knowledge_materialization`` already opened an intent row; a
    caller returning before that call (a repo-less project can never satisfy
    the intent, so none is opened) must pass ``recorded=False`` explicitly.
    """
    return {
        "status": status,
        "reason": reason,
        "repo": repo,
        "branch": branch,
        "path": path,
        "operation": operation,
        "canonical_state": canonical_state,
        "retry_state": retry_state,
        "recorded": recorded,
    }


async def _path_exists(
    gitea_client: Any, repo_name: str, branch: str, path: str
) -> Tuple[Optional[bool], Optional[str]]:
    """``(exists, blob_sha)`` for ``path`` on ``branch``; ``(None, None)``
    when the tree could not be read at all.

    Same probe as the curated merge (``services.project_loops``): read the
    target ref's tree once and decide the ``change_files`` operation against
    it, because ``create`` on an existing path is a Gitea 422. ``None`` is
    deliberately distinct from ``False`` — an unreadable tree is a guess, and
    the caller flips the operation on refusal rather than pretending it knew.
    """
    try:
        tree = await gitea_client.list_tree(repo_name, branch)
    except Exception as e:  # noqa: BLE001 — a probe failure is not fatal
        logger.warning(
            "kb-materialize: tree read raised for %s@%s: %r", repo_name, branch, e
        )
        return None, None
    if tree is None:
        return None, None
    for entry in tree:
        if entry.get("type") == "blob" and str(entry.get("path")) == path:
            return True, entry.get("sha")
    return False, None


@dataclass(frozen=True)
class _NoteLocation:
    """Keep the text that proved the id together with its compare-and-swap token."""

    path: str
    exists: Optional[bool]
    blob_sha: Optional[str]
    text: str | None = None
    charter: bool = False
    error: str | None = None


def _note_stem(path: str) -> str:
    name = path.rsplit("/", 1)[-1]
    return name[:-3] if name.endswith(".md") else name


async def _resolve_note_path(
    repo_client: Any,
    resolved: KbRepoRef,
    slug: str,
    *,
    expected_blob_sha: Optional[str] = None,
    path_hint: Optional[str] = None,
) -> _NoteLocation:
    """Check each likely file against the id the index would give it.

    Prefer the indexed path, then the blob the caller read, then the flat
    path. Among the remaining subfolders there must be just one match.
    A copy can occupy the old path under a new id.
    """
    repo_name, branch = resolved.repo, resolved.branch or "main"
    flat = note_repo_path(slug)
    try:
        tree = await repo_client.list_tree(repo_name, branch)
    except Exception as e:  # noqa: BLE001 — a probe failure is not fatal
        logger.warning(
            "kb-materialize: tree read raised for %s@%s: %r", repo_name, branch, e
        )
        return _NoteLocation(flat, None, None)
    if tree is None:
        return _NoteLocation(flat, None, None)

    blobs: dict[str, Optional[str]] = {}
    for entry in tree:
        entry_path = str(entry.get("path") or "")
        if (
            entry.get("type") == "blob"
            and entry_path.startswith(KNOWLEDGE_PREFIX)
            and entry_path.endswith(".md")
        ):
            blobs[entry_path] = entry.get("sha")

    hint = str(path_hint or "").strip()
    expected = str(expected_blob_sha or "").strip()
    named = [path for path in blobs if _note_stem(path) == slug]
    preferred = [hint]
    if expected:
        same_blob = [path for path, sha in blobs.items() if sha == expected]
        matching = [path for path in same_blob if _note_stem(path) == slug]
        if flat in matching:
            preferred.append(flat)
        elif len(matching) == 1:
            preferred.extend(matching)
        elif len(same_blob) == 1:
            preferred.extend(same_blob)
    preferred.append(flat)

    found = None
    for path in dict.fromkeys([*preferred, *named]):
        if path not in blobs:
            continue
        sha = blobs[path]
        text = await _read_version(repo_client, resolved, path, sha) if sha else None
        if text is None:
            return _NoteLocation(path, True, sha, error="canonical-read-error")
        try:
            header, body = parse_note_md(text)
        except HeaderError:
            # A broken header can still be removed by filename.
            header, body = None, text
        fields = note_fields(path, header, body)
        if fields["note_id"] != slug:
            continue
        if found:
            logger.error(
                "kb-materialize: both %s and %s have id %r", found.path, path, slug
            )
            return _NoteLocation(flat, False, None, error="ambiguous-note-path")
        found = _NoteLocation(
            path, True, sha, text, charter=fields["note_type"] == "charter"
        )
        if path in preferred:
            return found

    if found:
        return found
    if flat in blobs:
        # Neither an upsert nor the cleanup of an absent note may touch this path.
        return _NoteLocation(flat, False, None, error="frontmatter-id-mismatch")
    return _NoteLocation(flat, False, None)


async def read_file(repo_client: Any, resolved: Any, path: str) -> Optional[str]:
    """The text of a file on the vault's branch; None without one, or without
    an answer."""
    from orchestrator.services.project_backlog import _read_note_file

    if resolved.forge == "gitea":
        return await repo_client.get_file_content(
            resolved.repo, path, ref=resolved.branch or "main"
        )
    text, _ = await _read_note_file(repo_client, resolved, path)
    return text


#: What one write makes of the file it finds: ``(text, path) -> new text``.
#: Raises ``HeaderError`` when that file's header cannot be changed.
Plan = Callable[[str, str], str]


async def _read_version(
    repo_client: Any, resolved: Any, path: str, blob_sha: Optional[str]
) -> Optional[str]:
    """The file's text, if it still is the version the tree listed."""
    from orchestrator.services.project_backlog import _read_note_file

    text, _ = await _read_note_file(repo_client, resolved, path)
    if text is None or (blob_sha and git_blob_sha(text.encode("utf-8")) != blob_sha):
        return None
    return text


async def _materialize_knowledge_note_once(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    content: str,
    writer: CommitAttribution,
    intent_operation: str | None = None,
    resolved_repo: Any = None,
    repo_client: Any = None,
    expected_blob_sha: Optional[str] = None,
    mode: Optional[str] = None,
    path_hint: Optional[str] = None,
    repeat: bool = False,
    plan: Optional[Plan] = None,
) -> dict[str, Any]:
    """Commit one rendered note to the project's KB repo, at the note's path.

    The path is the file that already holds the note, wherever it sits under
    ``knowledge/`` (:func:`_resolve_note_path`), or ``knowledge/<slug>.md``
    for a new note.

    Args:
        postgres_db: App-DB facade, passed straight to ``resolve_kb_repo``.
        gitea_client: ``GiteaClient`` (or any object with ``list_tree`` /
            ``change_files``).
        project_id: Project whose KB repo receives the note.
        slug: The note's id, taken from the filename only when the header omits it.
        content: Fully rendered OKF markdown. Rendering stays with the caller;
            the orchestrator does not know OKF's note format.
        writer: Attribution for all attempts at this write.
        intent_operation: Metadata changes keep the plain note subject.
        expected_blob_sha: Compare-and-swap token (kb_gardening G3). The blob
            SHA the caller read before deciding to rewrite; when given, the
            write is refused with ``failed/precondition-failed`` if the tree
            holds a different blob at the path **or no blob at all** (the file
            was removed under the caller — without this check a stale
            ``kb_update`` silently re-creates a deleted note). A concurrent
            writer therefore fails loudly instead of being overwritten.
            ``None`` keeps the historical last-writer-wins behaviour.
        mode: ``"create"`` refuses (``failed/already-exists``, permanent) when
            the note already exists, so a create can never overwrite a note it
            did not read (G15). ``"update"`` refuses
            (``failed/precondition-failed``) when the note is gone instead of
            re-creating it. ``None`` is the historical upsert, kept for agents
            that predate the field.
        path_hint: The note's indexed path, from a server-side caller that read
            its row (see :func:`_resolve_note_path`).
        repeat: The ledger repeats an earlier call that nobody waits for any
            more. It never replaces a text that call did not know: without
            ``expected_blob_sha`` it only creates.
        plan: Makes the new text out of the file that is there. It is asked
            again whenever the tree is read again, so a change meets the newest
            text. Without it ``content`` replaces the file.

    A commit the forge did not take says little by itself: Gitea answers a
    lost race for the branch with 500, also when the other commit was about
    another note, and an answer can get lost after the commit landed. So the
    tree is read again and decides: our bytes are there (done), somebody
    changed or created the note (refused), or nothing happened to it (offered
    again, up to ``_COMMIT_ATTEMPTS`` times).

    Returns:
        ``{status, reason, repo, branch, path, operation}``. ``status`` is one
        of:

        * ``committed`` — the note is on the branch as of this call.
        * ``skipped`` — nothing was written and nothing needed to be:
          ``unchanged`` (the identical bytes are already committed; writing
          again would add a no-op commit to the very history §3 wants to be
          readable).
        * ``failed`` — the note is NOT materialised. The caller's version or
          mode does not fit what is there: ``precondition-failed``,
          ``already-exists``, ``ambiguous-note-path``. Or the write could not
          be done: ``invalid-slug``, ``empty-content``, ``resolve-error``,
          ``client-error``, ``tree-unreadable``, ``commit-error`` (the forge
          stopped answering, or kept refusing although the note is as it was),
          ``no-repo``. ``no-repo`` (the
          project has no Gitea repo at all) is **permanent** — a repo-less
          project cannot grow one by retrying, so the caller
          (``_materialize_note_canonical``) resolves the repo *before*
          opening a durable intent and returns this outcome unrecorded; this
          branch only fires if that early resolution raised and a same-call
          retry then answers definitively "no repo".

        A write that could not be done also carries ``base_blob_sha`` and
        ``base_mode``: the version it found, for the ledger.

        A write that was done, or that found its text there, carries
        ``content``, the file's text, and ``version``, its blob id;
        ``previous_version`` is the one it replaced.

        Never raises. A ``failed`` result means canonical durability was not
        established; callers must not mutate the searchable projection or
        report READY/updated/closed. The enclosing durable intent supplies the
        retry path.
    """
    bad_slug = slug_error(slug)
    if bad_slug:
        logger.error(
            "kb-materialize: refusing note for project %s — %s", project_id, bad_slug
        )
        return _result(_STATUS_FAILED, reason="invalid-slug")

    slug = str(slug).strip()
    message = _commit_message(slug, writer, operation=intent_operation)
    path = note_repo_path(slug)

    if plan is None and not str(content or "").strip():
        logger.error(
            "kb-materialize: refusing empty body for %s (project %s)", path, project_id
        )
        return _result(_STATUS_FAILED, reason="empty-content", path=path)

    resolved = resolved_repo
    if resolved is None:
        try:
            resolved = await resolve_kb_repo(postgres_db, project_id)
        except Exception as e:  # noqa: BLE001 — resolution is not the caller's problem
            logger.error(
                "kb-materialize: KB repo resolution failed for project %s: %r",
                project_id,
                e,
                exc_info=True,
            )
            return _result(_STATUS_FAILED, reason="resolve-error", path=path)

    if not resolved:
        # No jobs repo and no knowledge repo — a repo-less project can never
        # satisfy the intent by retrying. The common case never reaches this
        # line at all: ``_materialize_note_canonical`` resolves before
        # opening the intent and returns the unrecorded/permanent outcome
        # itself. This is the rare fallback where that early resolution
        # raised and this same-call retry (with an intent already open)
        # answers definitively "no repo" — permanent, but recorded, since an
        # intent row does exist by this point.
        logger.info(
            "kb-materialize: project %s has no KB repo — refusing %s permanently",
            project_id,
            path,
        )
        return _result(_STATUS_FAILED, reason="no-repo", path=path)

    repo_name, branch = resolved.repo, resolved.branch
    branch = branch or "main"

    if repo_client is None:
        try:
            repo_client = await kb_client_for_repo(postgres_db, gitea_client, resolved)
        except Exception:  # noqa: BLE001 — credential/config failures stay non-fatal
            logger.error(
                "kb-materialize: no usable %s client for project %s",
                resolved.forge,
                project_id,
                exc_info=True,
            )
            return _result(
                _STATUS_FAILED,
                reason="client-error",
                repo=repo_name,
                branch=branch,
                path=path,
            )

    expected = str(expected_blob_sha or "").strip() or None
    text = str(content or "")
    own_blob_sha = git_blob_sha(text.encode("utf-8")) if text else None
    common: dict[str, Any] = dict(repo=repo_name, branch=branch, path=path)
    # The version this call found first. The ledger keeps it, so that a later
    # repeat only replaces the text this call was about to replace.
    base: dict[str, Any] = {}
    operation: Optional[str] = None
    unread = False

    for attempt in range(_COMMIT_ATTEMPTS):
        if attempt:
            await pause_before_attempt(attempt)
        location = await _resolve_note_path(
            repo_client,
            resolved,
            slug,
            expected_blob_sha=expected_blob_sha,
            path_hint=path_hint,
        )
        common["path"] = location.path
        if location.error == "canonical-read-error":
            unread = True
            continue
        unread = False
        if location.error:
            return _result(_STATUS_FAILED, reason=location.error, **common)
        path, exists, blob_sha = location.path, location.exists, location.blob_sha
        if exists is None:
            # Without the tree nobody knows whether the note exists or where it
            # lies, and a guess can put a second file with its id beside it.
            reason = "commit-error" if attempt else "tree-unreadable"
            return {**_result(_STATUS_FAILED, reason=reason, **common), **base}
        if not base:
            base = {
                "base_blob_sha": blob_sha if exists else None,
                "base_mode": "update" if exists else "create",
            }

        written = {"content": text, "version": own_blob_sha}
        if exists and blob_sha and blob_sha == own_blob_sha:
            if attempt:
                # The commit landed and its answer was lost.
                return {
                    **_result(_STATUS_COMMITTED, operation=operation, **common),
                    **written,
                    "previous_version": base["base_blob_sha"],
                }
            if mode != "create" or repeat:
                return {
                    **_result(_STATUS_SKIPPED, reason="unchanged", **common),
                    **written,
                }
        if exists and (mode == "create" or (repeat and not expected)):
            logger.info(
                "kb-materialize: create of %s refused — the note already exists at %s",
                slug,
                path,
            )
            return _result(_STATUS_FAILED, reason="already-exists", **common)
        if mode == "update" and not exists:
            return _result(_STATUS_FAILED, reason="precondition-failed", **common)
        if expected and (not exists or (blob_sha and blob_sha != expected)):
            logger.info(
                "kb-materialize: write of %s refused — caller read %s, tree holds %s",
                path,
                expected[:12],
                (str(blob_sha)[:12] if exists else "nothing"),
            )
            return _result(_STATUS_FAILED, reason="precondition-failed", **common)

        if exists and plan is not None:
            current = location.text
            assert current is not None
            try:
                text = plan(current, path)
            except HeaderError as error:
                logger.warning("kb-materialize: %s is not changed: %s", path, error)
                return _result(_STATUS_FAILED, reason="malformed-frontmatter", **common)
            own_blob_sha = git_blob_sha(text.encode("utf-8"))
            written = {"content": text, "version": own_blob_sha}
            if text == current:
                return {
                    **_result(_STATUS_SKIPPED, reason="unchanged", **common),
                    **written,
                }

        # ``create`` on an existing path is a 422 and ``update`` on a missing
        # one is refused too, so the operation follows the tree just read.
        operation = "update" if exists else "create"
        payload = {
            "path": path,
            "content_b64": base64.b64encode(text.encode("utf-8")).decode("ascii"),
            "operation": operation,
        }
        if blob_sha:
            # GitHub's contents API requires the current blob SHA for an
            # update; Gitea enforces it too when present (422 on mismatch).
            # This is what makes the check atomic: the tree catches a writer
            # that read long ago, the forge catches two writers whose probes
            # both preceded either commit (E4, S2).
            payload["sha"] = blob_sha
        try:
            committed = await repo_client.change_files(
                repo_name, branch, [payload], message=message
            )
        except Exception as e:  # noqa: BLE001 — non-fatal by contract
            logger.error(
                "kb-materialize: commit of %s to %s@%s raised: %r",
                path,
                repo_name,
                branch,
                e,
                exc_info=True,
            )
            committed = False
        if committed:
            logger.info(
                "kb-materialize: %s → %s@%s (%s%s)",
                path,
                repo_name,
                branch,
                operation,
                f", job {writer.job_id[:8]}" if writer.job_id else "",
            )
            return {
                **_result(_STATUS_COMMITTED, operation=operation, **common),
                **written,
                "previous_version": blob_sha,
            }
        # Not committed says neither why nor whether: the next round reads the
        # tree again and decides by what is there.

    if unread:
        return {
            **_result(_STATUS_FAILED, reason="canonical-read-error", **common),
            **base,
        }
    logger.error(
        "kb-materialize: %s on %s@%s was not committed in %d attempts although "
        "nobody changed the note",
        path,
        repo_name,
        branch,
        _COMMIT_ATTEMPTS,
    )
    return {
        **_result(_STATUS_FAILED, reason="commit-error", operation=operation, **common),
        **base,
    }


#: ``skipped`` reasons that still prove the desired state is on the branch:
#: the identical bytes are already there (write), or the path is already gone
#: (delete). Both are "nothing needed to be done", not "nothing was done".
_CANONICAL_SKIP_REASONS = frozenset({"unchanged", "absent"})


#: Refusals that a repeat of the same write cannot change.
_PERMANENT_REASONS = frozenset(
    {
        "invalid-slug",
        "empty-content",
        "precondition-failed",
        "no-repo",
        "already-exists",
        "ambiguous-note-path",
        "malformed-frontmatter",
        "frontmatter-id-mismatch",
        "canonical-file-missing",
    }
)


async def _finish_attempt(
    *,
    postgres_db: Any,
    intent: dict[str, Any],
    outcome: dict[str, Any],
    permanent: bool,
) -> dict[str, Any]:
    canonical = outcome.get("status") == _STATUS_COMMITTED or (
        outcome.get("status") == _STATUS_SKIPPED
        and outcome.get("reason") in _CANONICAL_SKIP_REASONS
    )
    intent_id = str(intent["id"])
    token = intent.get("attempt_token")
    try:
        # Named for what it is — the ledger's post-write row — not "recorded",
        # which is a distinct boolean already carried on `outcome` (whether an
        # intent was ever opened at all; see `_result`).
        ledger_row = await postgres_db.finish_knowledge_materialization(
            intent_id,
            canonical=canonical,
            permanent=permanent,
            reason=str(outcome.get("reason") or "") or None,
            error=str(outcome.get("reason") or "") or None,
            repo=outcome.get("repo"),
            branch=outcome.get("branch"),
            path=outcome.get("path"),
            operation=outcome.get("operation"),
            attempt_token=str(token) if token else None,
            expected_blob_sha=outcome.pop("base_blob_sha", None),
            write_mode=outcome.pop("base_mode", None),
        )
    except Exception as exc:
        logger.error(
            "kb-materialize: result ledger update failed for intent %s: %r",
            intent_id,
            exc,
            exc_info=True,
        )
        return {
            **outcome,
            "status": _STATUS_FAILED,
            "reason": "intent-result-store-error",
            "intent_id": intent_id,
            "canonical_state": "pending_sync",
            "projection_state": "projection_only",
            "retry_state": "retryable",
        }
    if ledger_row is None:
        return {
            **outcome,
            "status": _STATUS_FAILED,
            "reason": "intent-lease-lost",
            "intent_id": intent_id,
            "canonical_state": "pending_sync",
            "projection_state": "pending",
            "retry_state": "retryable",
        }
    return {
        **outcome,
        "intent_id": intent_id,
        "canonical_state": ledger_row.get("canonical_state")
        or ("canonical" if canonical else "pending_sync"),
        "projection_state": ledger_row.get("projection_state") or "pending",
        "retry_state": ledger_row.get("retry_state")
        or ("none" if canonical else "retryable"),
    }


def _change_from_rendered(current: str, rendered: str, path: str) -> NoteChange:
    """What an agent wanted that sends the whole file, rendered from the index.

    Agent images from before 2026-12-25 do that. They know a dozen header
    fields and pass on what the index made of them: ``active`` for a file that
    says ``proposal``. So both files are read the way the index reads them, and
    only what differs there was changed by the agent. ``author``, ``job`` and
    ``branch`` say who created the note and stay.
    """
    old_fm, old_body = parse_note_md(current)
    new_fm, new_body = parse_note_md(rendered)
    old, new = note_fields(path, old_fm, old_body), note_fields(path, new_fm, new_body)
    named = new_fm or {}
    fields: dict[str, Any] = {
        name: named[name]
        for name in ("status", "confidence", "keywords", "priority", "ready_at")
        if named.get(name) and new[name] != old[name]
    }
    if named.get("priority") and old["priority"] is None and new["priority"] == 1:
        fields.pop("priority", None)
    if new["superseded_by"] != old["superseded_by"]:
        fields["superseded_by"] = new["superseded_by"]
    if (
        old["description"]
        and new["description"]
        and new["description"].split() != old["description"].split()
    ):
        fields["description"] = new["description"]

    text = new_body.strip()
    had = old_body.replace("\r\n", "\n").strip()
    first, _, rest = text.partition("\n")
    if first == f"# {old['title']}" and not had.startswith("# "):
        text = rest.strip()  # the renderer put the title there
    return NoteChange(
        content=None if text == had else text,
        fields=fields,
        tags_add=tuple(tag for tag in new["tags"] if tag not in old["tags"]),
        tags_remove=tuple(tag for tag in old["tags"] if tag not in new["tags"]),
    )


async def _attempt_content_intent(
    *,
    postgres_db: Any,
    gitea_client: Any,
    intent: dict[str, Any],
    project_id: str,
    slug: str,
    content: str,
    writer: CommitAttribution,
    expected_blob_sha: Optional[str] = None,
    resolved_repo: Any = None,
    mode: Optional[str] = None,
    repeat: bool = False,
) -> dict[str, Any]:
    permanent_reason: str | None = None
    if slug_error(slug):
        permanent_reason = "invalid-slug"
    elif not content.strip():
        permanent_reason = "empty-content"
    else:
        try:
            frontmatter, _ = parse_note_md(content)
            if frontmatter is None:
                permanent_reason = "malformed-frontmatter"
            elif str(frontmatter.get("id") or "") != str(slug).strip():
                permanent_reason = "frontmatter-id-mismatch"
        except ValueError:
            permanent_reason = "malformed-frontmatter"

    if permanent_reason is not None:
        outcome = _result(_STATUS_FAILED, reason=permanent_reason)
    else:
        try:
            outcome = await _materialize_knowledge_note_once(
                postgres_db=postgres_db,
                gitea_client=gitea_client,
                project_id=project_id,
                slug=slug,
                content=content,
                writer=writer,
                expected_blob_sha=expected_blob_sha,
                resolved_repo=resolved_repo,
                mode=mode,
                repeat=repeat,
                plan=lambda current, path: apply_note_change(
                    current, _change_from_rendered(current, content, path)
                ),
            )
        except Exception as exc:
            logger.error(
                "kb-materialize: unexpected materializer exception for %s/%s: %r",
                project_id,
                slug,
                exc,
                exc_info=True,
            )
            outcome = _result(_STATUS_FAILED, reason="materializer-exception")
    # ``precondition-failed`` is permanent by design: the caller decided on a
    # version that is no longer there, so replaying its bytes later would be
    # exactly the lost update the token exists to prevent. It must re-read.
    # ``no-repo`` is permanent for the same reason a repo-less project always
    # is (WP5.3) — reached here only via the rare fallback documented on
    # ``_materialize_knowledge_note_once``'s own no-repo branch.
    # ``already-exists`` and ``ambiguous-note-path`` are decisions about the
    # tree, not hiccups: replaying the same bytes cannot change either answer.
    permanent = (
        permanent_reason is not None or outcome.get("reason") in _PERMANENT_REASONS
    )
    return await _finish_attempt(
        postgres_db=postgres_db,
        intent=intent,
        outcome=outcome,
        permanent=permanent,
    )


def _is_canonical(result: dict[str, Any]) -> bool:
    """Whether the bytes are proven to be on the canonical branch.

    The two ``skipped`` reasons are in here **deliberately**, and narrowing
    this to ``committed`` alone would be a regression, not a tightening. They
    are the retry-heals-a-deferred-index path: when a write commits but its
    inline index defers (lock held, oversized, index error), the note is
    canonical and unsearchable, and the natural repair is to write it again.
    That second write finds the identical bytes already on the branch
    (``skipped/unchanged``) or the intent already settled
    (``skipped/already-canonical``) — so if either were treated as
    non-canonical the retry would answer ``not-canonical`` and skip indexing,
    leaving the note invisible until the next sweep, which is exactly the
    900-second gap this slice exists to close. "Nothing was written" and
    "nothing needed to be written" are different facts; only the first is a
    reason to withhold the index.
    """
    if result.get("canonical_state") == "canonical":
        return True
    return result.get("status") == _STATUS_COMMITTED or (
        result.get("status") == _STATUS_SKIPPED
        and result.get("reason") in {"unchanged", "absent", "already-canonical"}
    )


async def _read_newest(
    *, postgres_db: Any, gitea_client: Any, project_id: str, path: str
) -> Optional[Tuple[str, str]]:
    """``(text, blob_sha)`` of a file on the branch now; None without one."""
    resolved = await resolve_kb_repo(postgres_db, project_id)
    if resolved is None:
        return None
    repo_client = await kb_client_for_repo(postgres_db, gitea_client, resolved)
    exists, blob_sha = await _path_exists(
        repo_client, resolved.repo, resolved.branch or "main", path
    )
    if not exists or not blob_sha:
        return None
    text = await _read_version(repo_client, resolved, path, blob_sha)
    return None if text is None else (text, blob_sha)


# How often a write looks again when somebody else stores the same note.
_STORE_ATTEMPTS = 4


async def store_committed_note(
    *,
    postgres_db: Any,
    gitea_client: Any,
    store: Any,
    embedding_service: Any,
    project_id: str,
    content: str,
    intent_id: Optional[str],
    path: str,
    previous_version: Any = ANY_VERSION,
    retrieval_messages: Optional[list[str]] = None,
    job_id: Optional[str] = None,
) -> dict[str, Any]:
    """Store a just-committed note, so it is found when the write returns.

    Its text, words and links, in one transaction; the vectors follow
    (``kb_embedder``), so no embedding server can hold up a write. The answer's
    ``embedding`` says where they are: ``ready``, ``pending``, or ``off`` when
    the installation has no embedding model.

    The row may hold another version than the one this write replaced: an
    outside push nobody has looked at yet, or the text of a writer who was
    faster to commit and slower to store. Which of the two is newer only the
    branch knows, so the file is read again and that text is stored.

    ``embedding_service`` is only asked for its version stamp. ``job_id``
    arrives as the request's string and becomes ``knowledge_index.job_id`` (a
    UUID column); an unparseable one costs the note its provenance, not its
    index: the commit has already happened and a note nobody can find is far
    worse than one whose author is unknown.

    Never raises. Every failure degrades to "committed but not yet indexed",
    which the next sweep heals.
    """
    try:
        kb_id = uuid.UUID(str(project_id))
    except (TypeError, ValueError):
        return {"indexed": False, "index_reason": "index-error"}

    writing_job: Optional[uuid.UUID] = None
    if job_id:
        try:
            writing_job = uuid.UUID(str(job_id))
        except (TypeError, ValueError):
            logger.warning(
                "kb-materialize: %s has an unparseable job_id %r — indexing "
                "without provenance",
                path,
                job_id,
            )

    text, blob_sha = content, git_blob_sha(content.encode("utf-8"))
    expected = previous_version
    try:
        stamp = (
            embedding_version_for_service(embedding_service)
            if embedding_service is not None
            else None
        )
        movable = []
        for _attempt in range(_STORE_ATTEMPTS):
            try:
                outcome = await index_single_note(
                    store=store,
                    kb_id=kb_id,
                    path=path,
                    text=text,
                    blob_sha=blob_sha,
                    embedding_stamp=stamp,
                    expected=expected,
                    movable_paths=movable,
                    retrieval_messages=retrieval_messages,
                    job_id=writing_job,
                    changed_at=datetime.now(timezone.utc),
                )
            except NoteIndexError as error:
                # A push may have moved this note before the sweep noticed.
                # A live duplicate must never take over the other file's row.
                if (
                    movable
                    or _attempt + 1 == _STORE_ATTEMPTS
                    or not _is_duplicate_note_id(error.cause)
                ):
                    raise
                owner = await store.find_note_id_owner(kb_id, error.note_id)
                old = owner and owner["path"]
                ref = await resolve_kb_repo(postgres_db, project_id)
                if not old or not ref or old == path:
                    raise
                client = await kb_client_for_repo(postgres_db, gitea_client, ref)
                exists, _ = await _path_exists(client, ref.repo, ref.branch, old)
                if exists is not False:
                    raise
                movable = [old]
                continue
            if outcome.status != "moved":
                break
            newest = await _read_newest(
                postgres_db=postgres_db,
                gitea_client=gitea_client,
                project_id=project_id,
                path=path,
            )
            if newest is None:
                break
            (text, blob_sha), expected = newest, outcome.blob_sha
        if outcome.status == "indexed":
            await store.resolve_note_links(kb_id, {path, outcome.note_id, *movable})
    except Exception as e:  # noqa: BLE001 — non-fatal by contract
        logger.error(
            "kb-materialize: inline index of %s failed — deferred:%s: %r — "
            "committed but not searchable until the next sweep",
            path,
            "index-error",
            e,
            exc_info=True,
        )
        return {"indexed": False, "index_reason": "index-error"}

    if outcome.status != "indexed":
        logger.warning(
            "kb-materialize: %s committed but deferred:%s — not indexed inline",
            path,
            outcome.status,
        )
        return {"indexed": False, "index_reason": outcome.status}

    if intent_id:
        try:
            await postgres_db.finish_knowledge_projection(
                intent_id, project_id=str(project_id), synced=True, error=None
            )
        except Exception as e:  # noqa: BLE001 — canonical truth already persisted
            logger.warning(
                "kb-materialize: projection ledger close failed for intent %s: %r",
                intent_id,
                e,
            )
    if stamp is None:
        embedding = "off"
    else:
        embedding = "ready" if outcome.embedded else "pending"
    return {"indexed": True, "index_reason": None, "embedding": embedding}


async def _materialize_note_canonical(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    content: str,
    writer: CommitAttribution,
    expected_blob_sha: Optional[str] = None,
    mode: Optional[str] = None,
) -> dict[str, Any]:
    """Persist intent, cross canonical git, and return both truth legs.

    The ledger keeps ``expected_blob_sha`` and ``mode`` with the text, so a
    sweep that repeats the write is held to the same version (see
    :func:`retry_knowledge_materialization_intent`). A refused attempt is
    recorded as permanent and never repeated by the sweep; a caller who sends
    the same text again, usually with a newer version, starts a new attempt.

    A repo-less project is resolved *before* any intent is opened (WP5.3): it
    can never satisfy the intent by retrying, so nothing should be durably
    recorded to retry. ``resolve_kb_repo`` raising here is left to the normal
    attempt below instead of being decided on the spot — that failure is
    transient (DB/forge hiccup, not "no repo"), and moving it in front of the
    intent would cost it the durable, ledger-tracked retry it has today.
    """
    content_text = str(content or "")
    content_hash = hashlib.sha256(content_text.encode("utf-8")).hexdigest()
    path = note_repo_path(str(slug or "").strip())

    resolved_repo: Any = None
    if slug_error(slug) is None and content_text.strip():
        try:
            resolved_repo = await resolve_kb_repo(postgres_db, project_id)
        except Exception:  # noqa: BLE001 — re-decided by the normal attempt below
            resolved_repo = None
        else:
            if not resolved_repo:
                logger.info(
                    "kb-materialize: project %s has no KB repo — refusing %s "
                    "permanently",
                    project_id,
                    path,
                )
                return _result(
                    _STATUS_FAILED,
                    reason="no-repo",
                    path=path,
                    canonical_state="failed",
                    retry_state="permanent",
                    recorded=False,
                )

    try:
        intent = await postgres_db.begin_knowledge_materialization(
            project_id=project_id,
            note_id=str(slug),
            content=content_text,
            content_hash=content_hash,
            job_id=writer.job_id,
            expected_blob_sha=str(expected_blob_sha or "").strip() or None,
            write_mode=mode,
        )
    except Exception as exc:
        logger.error(
            "kb-materialize: could not persist retry intent for %s/%s: %r",
            project_id,
            slug,
            exc,
            exc_info=True,
        )
        return {
            **_result(_STATUS_FAILED, reason="intent-store-error"),
            "canonical_state": "failed",
            "projection_state": "projection_only",
            "retry_state": "retryable",
        }
    intent_id = str(intent["id"])
    if str(intent.get("canonical_state")) == "canonical":
        return {
            **_result(
                _STATUS_SKIPPED,
                reason="already-canonical",
                repo=intent.get("repo"),
                branch=intent.get("branch"),
                path=intent.get("path"),
                operation=intent.get("operation"),
            ),
            "intent_id": intent_id,
            "canonical_state": "canonical",
            "projection_state": intent.get("projection_state") or "pending",
            "retry_state": "none",
        }
    if not intent.get("attempt_claimed"):
        return {
            **_result(_STATUS_SKIPPED, reason="attempt-in-progress"),
            "intent_id": intent_id,
            "canonical_state": intent.get("canonical_state") or "pending_sync",
            "projection_state": intent.get("projection_state") or "pending",
            "retry_state": intent.get("retry_state") or "retryable",
        }
    return await _attempt_content_intent(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        intent=intent,
        project_id=project_id,
        slug=slug,
        content=content_text,
        writer=writer,
        expected_blob_sha=expected_blob_sha,
        resolved_repo=resolved_repo,
        mode=mode,
    )


async def materialize_knowledge_note(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    content: str,
    job_id: Optional[str] = None,
    session_id: str | None = None,
    store: Any = None,
    embedding_service: Any = None,
    retrieval_messages: Optional[list[str]] = None,
    expected_blob_sha: Optional[str] = None,
    mode: Optional[str] = None,
) -> dict[str, Any]:
    """Commit one note and, when an indexer is supplied, index it inline.

    Two legs, in this order and no other: the commit is the write, the index
    is derived from it. A note is never indexed unless the bytes are proven
    canonical, so the searchable projection can never claim something git does
    not have.

    ``store`` is optional so the service stays testable without a vector DB;
    ``embedding_service`` because an installation may have no embedding model.

    ``retrieval_messages`` forwards to the inline index call (``None`` leaves
    any already-stored value alone) — see :func:`store_committed_note`. So does
    ``job_id``, which names the commit *and* stamps the row's provenance.

    ``mode`` (``"create"``/``"update"``/``None``) is the caller's intent; see
    :func:`_materialize_knowledge_note_once`.
    """
    writer = commit_attribution(job_id=job_id, session_id=session_id)
    result = await _materialize_note_canonical(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        project_id=project_id,
        slug=slug,
        content=content,
        writer=writer,
        expected_blob_sha=expected_blob_sha,
        mode=mode,
    )
    return await _index_result(
        result,
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        store=store,
        embedding_service=embedding_service,
        project_id=project_id,
        slug=slug,
        content=str(content or ""),
        retrieval_messages=retrieval_messages,
        job_id=writer.job_id or _uuid(session_id),
    )


async def _index_result(
    result: dict[str, Any],
    *,
    postgres_db: Any,
    gitea_client: Any,
    store: Any,
    embedding_service: Any,
    project_id: str,
    slug: str,
    content: Optional[str] = None,
    retrieval_messages: Optional[list[str]],
    job_id: Optional[str],
) -> dict[str, Any]:
    """Index what a write left in the file, and say so in its answer.

    ``content`` is the caller's text, for an answer that does not carry the
    file's own.
    """
    text = result.pop("content", None)
    text = content if text is None else text
    result = {
        name: value
        for name, value in result.items()
        if not name.startswith("canonical_") or name == "canonical_state"
    }
    if not _is_canonical(result):
        return {**result, "indexed": False, "index_reason": "not-canonical"}
    if store is None or text is None:
        return {**result, "indexed": False, "index_reason": "no-indexer"}
    index_state = await store_committed_note(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        store=store,
        embedding_service=embedding_service,
        project_id=project_id,
        content=text,
        retrieval_messages=retrieval_messages,
        job_id=job_id,
        intent_id=result.get("intent_id"),
        path=str(result.get("path") or "") or note_repo_path(slug),
        # An unchanged file is what the row should hold already.
        previous_version=result.get("previous_version") or result.get("version"),
    )
    return {**result, **index_state}


def _check_note_id(text: str, slug: str, path: str) -> dict[Any, Any]:
    """The header of the file, if that file is the note ``slug``."""
    fields, body = parse_note_md(text)
    if note_fields(path, fields, body)["note_id"] != slug:
        raise ValueError("canonical note has another id")
    return fields or {}


def _canonical_metadata_fields(content: str, slug: str, path: str) -> dict[str, Any]:
    """Return the exact projection metadata encoded in canonical markdown.

    Metadata mutation callers must project what Git contains, not reconstruct
    it from the request that happened to create an intent.  ``ready_at`` is
    normalized here so every projection consumer receives one typed contract
    and no database adapter is asked to infer an ISO string's timestamp type.
    """
    header = _check_note_id(content, slug, path)
    raw_ready_at = header.get("ready_at")
    if raw_ready_at is None:
        ready_at = None
    elif isinstance(raw_ready_at, (str, datetime)):
        try:
            ready_at = (
                raw_ready_at
                if isinstance(raw_ready_at, datetime)
                else datetime.fromisoformat(raw_ready_at.replace("Z", "+00:00"))
            )
        except ValueError as exc:
            raise ValueError("canonical ready_at must be an ISO timestamp") from exc
    else:
        raise ValueError("canonical ready_at must be a timestamp")
    if ready_at is not None and ready_at.tzinfo is None:
        ready_at = ready_at.replace(tzinfo=timezone.utc)

    status = header.get("status")
    return {
        "canonical_status": str(status) if status is not None else None,
        "canonical_tags": normalize_tags(map(str, as_list(header.get("tags")))),
        "canonical_ready_at": ready_at,
        "canonical_properties": header_json(header),
        "canonical_metadata_complete": True,
    }


async def _read_canonical_metadata(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    path_hint: Optional[str] = None,
) -> dict[str, Any]:
    """Reread canonical truth for an intent another actor already committed.

    A scheduled retry can win between a failed HTTP request and its client
    retry.  The durable intent then proves the mutation crossed Git, but it
    does not contain the complete, current tag set.  Reading the note avoids
    destructive defaults such as ``tags=[]`` or ``ready_at=NULL`` and also
    handles a later canonical mutation honestly.
    """
    try:
        resolved = await resolve_kb_repo(postgres_db, project_id)
        if resolved is None:
            return _result(_STATUS_FAILED, reason="no-repo")
        repo_client = await kb_client_for_repo(postgres_db, gitea_client, resolved)
        location = await _resolve_note_path(
            repo_client, resolved, slug, path_hint=path_hint
        )
        if location.error:
            return _result(
                _STATUS_FAILED, reason=location.error, operation="metadata-update"
            )
        current = location.text
        if current is None:
            return _result(
                _STATUS_FAILED,
                reason="canonical-file-missing",
                repo=resolved.repo,
                branch=resolved.branch,
                path=location.path,
                operation="metadata-update",
            )
        metadata = _canonical_metadata_fields(current, slug, location.path)
        return {
            **_result(
                _STATUS_SKIPPED,
                reason="already-canonical",
                repo=resolved.repo,
                branch=resolved.branch,
                path=location.path,
                operation="metadata-update",
            ),
            **metadata,
        }
    except ValueError:
        return _result(_STATUS_FAILED, reason="malformed-frontmatter")
    except Exception as exc:
        logger.error(
            "kb-materialize: canonical metadata reread failed for %s/%s: %r",
            project_id,
            slug,
            exc,
            exc_info=True,
        )
        return _result(_STATUS_FAILED, reason="canonical-read-error")


async def _attempt_change_intent(
    *,
    postgres_db: Any,
    gitea_client: Any,
    intent: dict[str, Any],
    project_id: str,
    slug: str,
    change: NoteChange,
    writer: CommitAttribution,
    path_hint: Optional[str] = None,
    expected_blob_sha: Optional[str] = None,
    repeat: bool = False,
) -> dict[str, Any]:
    """Apply one change to the note's file as it is now, and commit it."""

    try:
        outcome = await _materialize_knowledge_note_once(
            postgres_db=postgres_db,
            gitea_client=gitea_client,
            project_id=project_id,
            slug=slug,
            content="",
            writer=writer,
            intent_operation=intent.get("operation"),
            expected_blob_sha=expected_blob_sha,
            mode="update",
            path_hint=path_hint,
            # A status or a tag is right on whatever text the note has now;
            # text put in twice, or over somebody else's, is not.
            repeat=repeat and change.touches_text,
            plan=lambda current, _path: apply_note_change(current, change),
        )
    except Exception as exc:
        logger.error(
            "kb-materialize: canonical change failed for %s/%s: %r",
            project_id,
            slug,
            exc,
            exc_info=True,
        )
        outcome = _result(_STATUS_FAILED, reason="canonical-read-error")
    if outcome.get("reason") == "precondition-failed" and not expected_blob_sha:
        outcome["reason"] = "canonical-file-missing"
    if outcome.get("content") is not None:
        try:
            outcome.update(
                _canonical_metadata_fields(
                    outcome["content"], slug, str(outcome["path"])
                )
            )
        except ValueError:
            # The Git boundary may already have been crossed.  Preserve that
            # canonical truth in the ledger, but never let a caller project
            # guessed metadata from an incomplete result.
            outcome["canonical_metadata_complete"] = False
    outcome["operation"] = str(intent.get("operation") or outcome.get("operation"))
    return await _finish_attempt(
        postgres_db=postgres_db,
        intent=intent,
        outcome=outcome,
        permanent=outcome.get("reason") in _PERMANENT_REASONS,
    )


async def _materialize_change(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    change: NoteChange,
    operation: str,
    writer: CommitAttribution,
    path_hint: Optional[str] = None,
    expected_blob_sha: Optional[str] = None,
) -> dict[str, Any]:
    """Persist the change as an intent, then apply it to the canonical file."""
    asked = change.to_json()
    if path_hint:
        asked["path"] = str(path_hint)
    payload = json.dumps(asked, sort_keys=True, separators=(",", ":"))
    prefix = "metadata" if operation == METADATA_UPDATE else operation
    content_hash = f"{prefix}:" + hashlib.sha256(payload.encode()).hexdigest()
    expected = str(expected_blob_sha or "").strip() or None
    try:
        intent = await postgres_db.begin_knowledge_materialization(
            project_id=project_id,
            note_id=slug,
            content=payload,
            content_hash=content_hash,
            job_id=writer.job_id,
            operation=operation,
            expected_blob_sha=expected,
            write_mode="update",
        )
    except Exception as exc:
        logger.error(
            "kb-materialize: retry intent of a change failed for %s/%s: %r",
            project_id,
            slug,
            exc,
            exc_info=True,
        )
        return {
            **_result(_STATUS_FAILED, reason="intent-store-error"),
            "canonical_state": "failed",
            "projection_state": "projection_only",
            "retry_state": "retryable",
        }
    if str(intent.get("canonical_state")) == "canonical":
        canonical = await _read_canonical_metadata(
            postgres_db=postgres_db,
            gitea_client=gitea_client,
            project_id=project_id,
            slug=slug,
            path_hint=path_hint,
        )
        return {
            **canonical,
            "intent_id": str(intent["id"]),
            "canonical_state": "canonical",
            "projection_state": intent.get("projection_state") or "pending",
            "retry_state": "none",
        }
    if not intent.get("attempt_claimed"):
        return {
            **_result(_STATUS_SKIPPED, reason="attempt-in-progress"),
            "intent_id": str(intent["id"]),
            "canonical_state": intent.get("canonical_state") or "pending_sync",
            "projection_state": intent.get("projection_state") or "pending",
            "retry_state": intent.get("retry_state") or "retryable",
        }
    return await _attempt_change_intent(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        intent={"operation": operation, **intent},
        project_id=project_id,
        slug=slug,
        change=change,
        path_hint=path_hint,
        writer=writer,
        expected_blob_sha=expected,
    )


async def materialize_knowledge_change(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    change: NoteChange,
    job_id: Optional[str] = None,
    session_id: str | None = None,
    expected_blob_sha: Optional[str] = None,
    path_hint: Optional[str] = None,
    store: Any = None,
    embedding_service: Any = None,
    retrieval_messages: Optional[list[str]] = None,
) -> dict[str, Any]:
    """Change an existing note in place and index the result.

    The change meets the newest text, so nobody has to have read the note to
    add a line or a tag. ``expected_blob_sha`` is for a new text that replaces
    the old one: the version its author read. Same answer as
    :func:`materialize_knowledge_note`.
    """
    writer = commit_attribution(job_id=job_id, session_id=session_id)
    result = await _materialize_change(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        project_id=project_id,
        slug=slug,
        change=change,
        operation=CHANGE,
        path_hint=path_hint,
        writer=writer,
        expected_blob_sha=expected_blob_sha,
    )
    return await _index_result(
        result,
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        store=store,
        embedding_service=embedding_service,
        project_id=project_id,
        slug=slug,
        retrieval_messages=retrieval_messages,
        job_id=writer.job_id or _uuid(session_id),
    )


async def materialize_knowledge_metadata_update(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    actor: Actor | None = None,
    job_id: str | None = None,
    status: str | None = None,
    add_tags: list[str] | None = None,
    remove_tags: list[str] | None = None,
    path_hint: str | None = None,
) -> dict[str, Any]:
    """Apply a status/tag change to the note's canonical file, ledgered.

    ``path_hint`` is the note's indexed path when the caller read its row; it
    lets a note whose id is not its filename be found (see
    :func:`_resolve_note_path`).
    """
    result = await _materialize_change(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        project_id=project_id,
        slug=slug,
        change=NoteChange(
            fields={} if status is None else {"status": status},
            tags_add=tuple(add_tags or ()),
            tags_remove=tuple(remove_tags or ()),
        ),
        operation=METADATA_UPDATE,
        writer=commit_attribution(actor=actor, job_id=job_id),
        path_hint=path_hint,
    )
    result.pop("content", None)
    if result.get("status") == _STATUS_COMMITTED and not (add_tags or remove_tags):
        # A row indexed from the old blob is as good for the new one: only
        # header fields outside the embedded text differ. Tags are part of
        # that text, so after a tag change the row stays due for a reindex.
        result["replaced_blob_sha"] = result.get("previous_version")
        result["blob_sha"] = result.get("version")
    return result


# =============================================================================
# Delete — the purge primitive (kb_gardening_retire_consolidate_purge.md G2)
# =============================================================================


async def index_before_delete(
    store: Any,
    kb_id: uuid.UUID,
    slug: str,
    client: Any,
    ref: Any,
    path: str,
    version: str,
    text: str | None = None,
) -> bool:
    """The delete trigger must see the file about to go, even after a push."""
    owner = await store.find_note_id_owner(kb_id, slug)
    old = owner and owner["path"]
    if old == path and owner["blob_sha"] == version:
        return True
    if old and old != path:
        exists, _ = await _path_exists(client, ref.repo, ref.branch, old)
        if exists is not False:
            # Removing a duplicate by path leaves its live namesake alone.
            return exists is True
    if text is None:
        text = await _read_version(client, ref, path, version)
    if text is None:
        return False
    result = await index_single_note(
        store=store,
        kb_id=kb_id,
        path=path,
        text=text,
        blob_sha=version,
        embedding_stamp=None,
        movable_paths=[old] if old else [],
        expected=owner["blob_sha"] if old == path else ANY_VERSION,
    )
    return result.status != "moved"


async def _delete_note_once(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    writer: CommitAttribution,
    reason: Optional[str],
    expected_blob_sha: Optional[str],
    path_hint: Optional[str] = None,
    owner_authority: Callable[[], Awaitable[bool]] | None = None,
    repeat: bool = False,
    store: Any = None,
) -> dict[str, Any]:
    """Remove the note's file from the project's KB repo — once.

    The file is found wherever it sits under ``knowledge/``
    (:func:`_resolve_note_path`); before that, a nested note's delete found
    nothing at the flat path, reported ``absent`` as success, and the next
    sweep resurrected the row from the untouched file (G16).

    Returns the same ``{status, reason, repo, branch, path, operation}`` shape
    as the write path. Outcomes:

    * ``committed`` / ``delete`` — the file-removal commit landed.
    * ``skipped`` / ``absent`` — the path is not on the branch. This is the
      desired state, so it counts as canonical (idempotent delete: RFC 9110).
    * ``skipped`` / ``no-repo`` — repo-less project; nothing in git to remove.
    * ``failed`` / ``precondition-failed`` — ``expected_blob_sha`` did not
      match the tree, or the forge refused the SHA because a concurrent
      writer moved the file. **Permanent**: the caller must re-read and
      decide again; a blind retry would delete something it never looked at.
    * ``failed`` / ``tree-unreadable`` | ``commit-error`` | ``client-error``
      | ``resolve-error`` — transient; retried by the intent sweep.

    ``repeat`` marks that retry. It removes only the version the first call
    asked for or found; when that call never saw the tree, it removes nothing.

    Never raises.
    """
    bad_slug = slug_error(slug)
    if bad_slug:
        logger.error(
            "kb-materialize: refusing delete for project %s — %s", project_id, bad_slug
        )
        return _result(_STATUS_FAILED, reason="invalid-slug")
    slug = str(slug).strip()
    message = _commit_message(slug, writer, operation="delete", reason=reason)
    path = note_repo_path(slug)

    try:
        resolved = await resolve_kb_repo(postgres_db, project_id)
    except Exception as e:  # noqa: BLE001 — resolution is not the caller's problem
        logger.error(
            "kb-materialize: KB repo resolution failed for delete %s/%s: %r",
            project_id,
            slug,
            e,
            exc_info=True,
        )
        return _result(_STATUS_FAILED, reason="resolve-error", path=path)
    if not resolved:
        return _result(_STATUS_SKIPPED, reason="no-repo", path=path)

    repo_name, branch = resolved.repo, (resolved.branch or "main")
    try:
        repo_client = await kb_client_for_repo(postgres_db, gitea_client, resolved)
    except Exception:  # noqa: BLE001 — credential/config failures stay non-fatal
        logger.error(
            "kb-materialize: no usable %s client for delete in project %s",
            resolved.forge,
            project_id,
            exc_info=True,
        )
        return _result(
            _STATUS_FAILED,
            reason="client-error",
            repo=repo_name,
            branch=branch,
            path=path,
        )

    expected = str(expected_blob_sha or "").strip() or None
    common: dict[str, Any] = dict(
        repo=repo_name, branch=branch, path=path, operation="delete"
    )
    base: dict[str, Any] = {}

    for attempt in range(_COMMIT_ATTEMPTS):
        if attempt:
            await pause_before_attempt(attempt)
        location = await _resolve_note_path(
            repo_client,
            resolved,
            slug,
            expected_blob_sha=expected_blob_sha,
            path_hint=path_hint,
        )
        path, tree_sha = location.path, location.blob_sha
        common["path"] = path
        if location.error:
            return _result(_STATUS_FAILED, reason=location.error, **common)
        if location.exists is None:
            # A delete against an unknown tree could remove a note nobody
            # looked at. Refuse.
            reason = "commit-error" if attempt else "tree-unreadable"
            return {**_result(_STATUS_FAILED, reason=reason, **common), **base}
        if not location.exists:
            if attempt:
                # The commit landed and its answer was lost.
                return _result(_STATUS_COMMITTED, **common)
            return _result(_STATUS_SKIPPED, reason="absent", **common)
        # Without a caller's version the one found first counts: a text that
        # arrived since is one the caller never saw.
        expected = expected or tree_sha
        if repeat and not expected_blob_sha:
            return _result(_STATUS_FAILED, reason="precondition-failed", **common)
        if expected and tree_sha and expected != tree_sha:
            logger.info(
                "kb-materialize: delete of %s refused — caller read %s, tree holds %s",
                path,
                expected[:12],
                str(tree_sha)[:12],
            )
            return _result(_STATUS_FAILED, reason="precondition-failed", **common)
        # A push can turn a note into a charter before the next sweep.
        if (
            location.charter
            and owner_authority is not None
            and not await owner_authority()
        ):
            return _result(_STATUS_FAILED, reason="owner-only", **common)
        base = {"base_blob_sha": tree_sha}
        if store is not None and not await index_before_delete(
            store,
            uuid.UUID(str(project_id)),
            slug,
            repo_client,
            resolved,
            path,
            tree_sha,
            location.text,
        ):
            return {**_result(_STATUS_FAILED, reason="index-error", **common), **base}

        try:
            verdict = await repo_client.delete_path(
                repo_name, branch, path, message, expected_sha=expected
            )
        except Exception as e:  # noqa: BLE001 — non-fatal by contract
            logger.error(
                "kb-materialize: delete of %s from %s@%s raised: %r",
                path,
                repo_name,
                branch,
                e,
                exc_info=True,
            )
            verdict = "error"
        if verdict == "deleted":
            logger.info(
                "kb-materialize: %s removed from %s@%s%s",
                path,
                repo_name,
                branch,
                f", job {writer.job_id[:8]}" if writer.job_id else "",
            )
            return _result(_STATUS_COMMITTED, **common)
        if verdict == "absent":
            return _result(_STATUS_SKIPPED, reason="absent", **common)
        if verdict == "conflict":
            return _result(_STATUS_FAILED, reason="precondition-failed", **common)
        # As for a write: read the tree again and decide by what is there.

    return {**_result(_STATUS_FAILED, reason="commit-error", **common), **base}


async def _attempt_delete_intent(
    *,
    postgres_db: Any,
    gitea_client: Any,
    intent: dict[str, Any],
    project_id: str,
    slug: str,
    writer: CommitAttribution,
    mutation: dict[str, Any],
    owner_authority: Callable[[], Awaitable[bool]] | None = None,
    repeat: bool = False,
    store: Any = None,
) -> dict[str, Any]:
    try:
        outcome = await _delete_note_once(
            store=store,
            postgres_db=postgres_db,
            gitea_client=gitea_client,
            project_id=project_id,
            slug=slug,
            writer=writer,
            reason=mutation.get("reason"),
            expected_blob_sha=mutation.get("expected_blob_sha")
            or (intent.get("expected_blob_sha") if repeat else None),
            path_hint=mutation.get("path"),
            owner_authority=owner_authority,
            repeat=repeat,
        )
    except Exception as exc:  # noqa: BLE001 — never let the ledger dangle
        logger.error(
            "kb-materialize: unexpected delete exception for %s/%s: %r",
            project_id,
            slug,
            exc,
            exc_info=True,
        )
        outcome = _result(_STATUS_FAILED, reason="materializer-exception")
    permanent = outcome.get("reason") in {
        "invalid-slug",
        "precondition-failed",
        "ambiguous-note-path",
        "frontmatter-id-mismatch",
        "owner-only",
    }
    return await _finish_attempt(
        postgres_db=postgres_db,
        intent=intent,
        outcome=outcome,
        permanent=permanent,
    )


async def drop_note_rows(*, store: Any, project_id: str, slug: str, path: str) -> bool:
    """Remove the searchable projection of a note whose file is gone.

    Both keyings, because both row shapes exist: path-backed rows the sweep
    manages (``(kb_id, path)``; ``kb_id`` doubles as the project id for a
    native vault) and legacy born-pathless rows (``(project_id, note_id)``).
    The second must stay pathless-only: dropping every row with the note's id
    used to remove a row whose file was still on the branch (a nested note
    the delete never reached), and the next sweep put it back (G16).
    Best-effort: a failure here leaves a row the next sweep's tree-diff reaps.
    """
    try:
        project_uuid = uuid.UUID(str(project_id))
    except (TypeError, ValueError):
        return False
    dropped = False
    try:
        dropped = bool(await store.delete_kb_note(project_uuid, path))
    except Exception:  # noqa: BLE001 — the sweep self-heals
        logger.warning(
            "kb-materialize: row cleanup by path failed for %s/%s (sweep will reap)",
            project_id,
            slug,
            exc_info=True,
        )
        return False
    try:
        dropped = bool(await store.delete_pathless_note(project_uuid, slug)) or dropped
    except Exception:  # noqa: BLE001
        logger.debug(
            "kb-materialize: legacy row cleanup skipped for %s/%s", project_id, slug
        )
    if dropped:
        try:
            await store.resolve_note_links(project_uuid, {path, slug})
        except Exception:
            logger.warning(
                "kb-materialize: links after deleting %s await sweep",
                path,
                exc_info=True,
            )
    return dropped


async def materialize_knowledge_note_delete(
    *,
    postgres_db: Any,
    gitea_client: Any,
    project_id: str,
    slug: str,
    actor: Actor | None = None,
    owner_authority: Callable[[], Awaitable[bool]] | None = None,
    job_id: Optional[str] = None,
    session_id: str | None = None,
    reason: Optional[str] = None,
    expected_blob_sha: Optional[str] = None,
    store: Any = None,
    path_hint: Optional[str] = None,
) -> dict[str, Any]:
    """Purge one note: file-removal commit first, then drop its index rows.

    The git leg is the delete; the row drop is derived from it and only runs
    once the branch provably no longer holds the file (``committed`` or
    ``skipped/absent``). Like writes, the intent is persisted before the
    remote mutation so a crash mid-way is retried by the sweep — except a
    ``precondition-failed`` outcome, which is permanent by design (§G3):
    the caller must look again before asking again.

    ``expected_blob_sha`` is the compare-and-swap token: pass the SHA the
    caller read (``knowledge_index.blob_sha``) and the delete refuses if the
    tree holds anything else. Omit it only for a human-authorised purge.

    ``path_hint`` is the note's indexed path when the caller read its row
    (see :func:`_resolve_note_path`); it rides in the ledger payload so a
    sweep retry deletes the same file.

    Returns the write path's result shape plus ``row_deleted``.
    """
    writer = commit_attribution(actor=actor, job_id=job_id, session_id=session_id)
    mutation: dict[str, Any] = {
        "reason": _delete_reason(reason),
        "expected_blob_sha": str(expected_blob_sha or "").strip() or None,
    }
    if path_hint:
        mutation["path"] = str(path_hint)
    payload = json.dumps(mutation, sort_keys=True)
    content_hash = "delete:" + hashlib.sha256(payload.encode()).hexdigest()
    try:
        intent = await postgres_db.begin_knowledge_materialization(
            project_id=project_id,
            note_id=slug,
            content=payload,
            content_hash=content_hash,
            job_id=writer.job_id,
            operation="delete",
        )
    except Exception as exc:
        logger.error(
            "kb-materialize: delete retry intent failed for %s/%s: %r",
            project_id,
            slug,
            exc,
            exc_info=True,
        )
        return {
            **_result(_STATUS_FAILED, reason="intent-store-error"),
            "canonical_state": "failed",
            "projection_state": "projection_only",
            "retry_state": "retryable",
            "row_deleted": False,
        }
    intent_id = str(intent["id"])
    if str(intent.get("canonical_state")) == "canonical":
        result: dict[str, Any] = {
            **_result(
                _STATUS_SKIPPED,
                reason="already-canonical",
                repo=intent.get("repo"),
                branch=intent.get("branch"),
                path=intent.get("path") or note_repo_path(str(slug).strip()),
                operation="delete",
            ),
            "intent_id": intent_id,
            "canonical_state": "canonical",
            "projection_state": intent.get("projection_state") or "pending",
            "retry_state": "none",
        }
    elif not intent.get("attempt_claimed"):
        return {
            **_result(_STATUS_SKIPPED, reason="attempt-in-progress"),
            "intent_id": intent_id,
            "canonical_state": intent.get("canonical_state") or "pending_sync",
            "projection_state": intent.get("projection_state") or "pending",
            "retry_state": intent.get("retry_state") or "retryable",
            "row_deleted": False,
        }
    else:
        result = await _attempt_delete_intent(
            store=store,
            postgres_db=postgres_db,
            gitea_client=gitea_client,
            intent=intent,
            project_id=project_id,
            slug=slug,
            writer=writer,
            mutation=json.loads(payload),
            owner_authority=owner_authority,
        )

    row_deleted = False
    if store is not None and _is_canonical(result):
        row_deleted = await drop_note_rows(
            store=store,
            project_id=project_id,
            slug=str(slug).strip(),
            path=str(result.get("path") or note_repo_path(str(slug).strip())),
        )
    return {**result, "row_deleted": row_deleted}


async def retry_knowledge_materialization_intent(
    *, postgres_db: Any, gitea_client: Any, intent: dict[str, Any], store: Any = None
) -> dict[str, Any]:
    """Repeat one write that could not be done earlier.

    Whoever asked for it is gone, and others may have changed the note since.
    So a text or a delete only meets the version its first attempt was about;
    when the note has moved on, or that version was never known, the repeat
    ends and the note stays as it is. A status or tag change is applied to
    whatever text the note has now.
    """
    slug = str(intent["note_id"])
    writer = commit_attribution(job_id=intent.get("job_id"))
    operation = str(intent.get("operation") or "")
    if operation == "delete":
        try:
            mutation = json.loads(str(intent.get("content") or "{}"))
        except (TypeError, ValueError):
            mutation = {}
        return await _attempt_delete_intent(
            store=store,
            postgres_db=postgres_db,
            gitea_client=gitea_client,
            intent=intent,
            project_id=str(intent["project_id"]),
            slug=slug,
            writer=writer,
            mutation=mutation if isinstance(mutation, dict) else {},
            repeat=True,
        )
    if operation in (METADATA_UPDATE, CHANGE):
        try:
            asked = json.loads(str(intent.get("content") or "{}"))
        except (TypeError, ValueError):
            asked = {}
        if not isinstance(asked, Mapping):
            asked = {}
        change = NoteChange.from_json(asked)
        return await _attempt_change_intent(
            postgres_db=postgres_db,
            gitea_client=gitea_client,
            intent=intent,
            project_id=str(intent["project_id"]),
            slug=slug,
            change=change,
            path_hint=asked.get("path"),
            writer=writer,
            expected_blob_sha=(
                intent.get("expected_blob_sha") if change.touches_text else None
            ),
            repeat=True,
        )
    return await _attempt_content_intent(
        postgres_db=postgres_db,
        gitea_client=gitea_client,
        intent=intent,
        project_id=str(intent["project_id"]),
        slug=slug,
        content=str(intent["content"]),
        writer=writer,
        expected_blob_sha=intent.get("expected_blob_sha"),
        mode=intent.get("write_mode"),
        repeat=True,
    )
