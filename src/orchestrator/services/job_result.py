"""What a job handed in, and what the server itself could establish about it.

One answer for the result page, for a job that waits for review and for one
that finished long ago (knowledge-base/knowledge/features/job_result_page.md).
It is computed when it is read: one listing of the job's files says for every
named deliverable whether it is there and how big it is. They are read from the
job's repository at the completion commit or, for a job without a machine of its
own, from the workspace store as they are now. It gates nothing.

The first half of the module is pure: facts in, wording-free codes out. The
verdict never uses the agent's own estimate in its favour; an estimate of
:data:`UNSURE_AT_OR_BELOW` or lower counts against the result.

**Who may open what.** Content is served by item ID only. A deliverable's ID
is derived from its path and matched against the job's own list, so an ID
opens a file the job named and no other. Evidence goes through the same
provenance and checksum checks as ``read_job_evidence``.

**Redaction.** Everything the worker wrote as prose is sanitized like the
completion report. Evidence text is sanitized too, so this page and
``read_job_evidence`` show the same thing, and the answer says how much was
withheld. A deliverable is the product: it is served byte for byte, like
``/repo/file`` and the cloud export, because a rewritten source file or
configuration would be a broken deliverable.
"""

from __future__ import annotations

import hashlib
import logging
import math
import re
from bisect import bisect_left
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from fastapi import HTTPException

from orchestrator.services import job_evidence, job_repo_reads
from orchestrator.services.deliverable_gate import (
    _resolve_repo_ref,
    normalize_deliverable_path,
    parse_required_deliverables,
)
from orchestrator.services.job_artifacts import ItemContent, ItemUnavailable
from orchestrator.services.media_detection import (
    OCTET_STREAM,
    detect_media,
    is_text_media,
    media_type_for_name,
    preview_for,
)
from orchestrator.services.verification_ledger import fold_open_findings, is_blocking
from shared.content_redaction import sanitize_text
from shared.deliverable_contract import (
    CLONED_REPO_PREFIX,
    KB_DELIVERABLE_PREFIX,
    PR_DELIVERABLE_PREFIX,
)
from shared.task_status import could_not_do

logger = logging.getLogger(__name__)

UNSURE_AT_OR_BELOW = 0.5
#: How many the answer lists. The verdict counts every one the job named.
MAX_DELIVERABLES = 200
#: The largest deliverable the page serves; bigger files stay in the repository.
CONTENT_LIMIT_BYTES = job_evidence.FILE_LIMIT_BYTES
#: Text above this is offered as a download: no browser shows it usefully.
TEXT_PREVIEW_LIMIT_BYTES = 2 * 1024 * 1024
_TEXT_CHARS = 20_000
_FINDING_CHARS = 1_000

_PULL_REQUEST_URL = re.compile(
    r"https?://[^\s]+/(?:pull|pulls|merge_requests)/\d+/?", re.IGNORECASE
)

#: Why a file handed in as evidence cannot be opened, for a person. The
#: manifest's own ``availability_reason`` names revisions and byte bounds.
_UNAVAILABLE_REASONS = {
    "unresolved": "The file was not in the job's repository when the job finished.",
    "oversize": "The file is too large. Images may be 8 MB, other files 25 MB.",
    "over_budget": "The job's evidence is too large together. The limit is 100 MB.",
    "rejected_path": "The agent did not name a file inside its workspace.",
    "rejected_kind": "The agent handed this in as a server record, which it cannot write.",
    "rejected_image_cap": "The job handed in more images than were allowed.",
    "bad_media": "The file is damaged or not in a supported image format.",
    "empty": "The file is empty.",
}


# ---------------------------------------------------------------------------
# Pure: verdict
# ---------------------------------------------------------------------------


def agent_is_unsure(estimate: Any) -> bool:
    """Whether the agent itself doubts the result. No estimate is no doubt."""
    if isinstance(estimate, bool) or estimate is None:
        return False
    try:
        value = float(estimate)
    except (TypeError, ValueError):
        return False
    return not math.isnan(value) and value <= UNSURE_AT_OR_BELOW


def judge(
    *,
    deliverables: list[dict[str, Any]],
    evidence: list[dict[str, Any]],
    checks: list[dict[str, Any]],
    review: dict[str, Any] | None,
    unsure: bool,
    has_pull_request: bool = False,
    gave_up: bool = False,
) -> dict[str, Any]:
    """The verdict and every reason for it, strongest first.

    A deliverable that lives in an attached repository, a knowledge note or a
    pull request raises nothing: the page says where to look instead. A check
    the agent did not run raises nothing either; the page lists it.
    ``gave_up`` is the agent's answer that it could not do the task: no other
    fact makes such a result ready, and its low estimate says nothing more.
    """

    def count(items: Iterable[Mapping[str, Any]], **match: Any) -> int:
        return sum(all(item[k] == v for k, v in match.items()) for item in items)

    findings = (review or {}).get("open_findings") or []
    blocking = count(findings, blocking=True)
    problems = [
        ("could_not_do", int(gave_up)),
        ("deliverable_missing", count(deliverables, status="missing")),
        ("deliverable_empty", count(deliverables, status="empty")),
        ("check_failed", count(checks, status="failed")),
        ("review_blocking", blocking),
    ]
    doubts = [
        ("deliverable_unchecked", count(deliverables, reason="storage_unavailable")),
        ("evidence_unavailable", count(evidence, status="unavailable")),
        ("review_findings", len(findings) - blocking),
        ("agent_unsure", int(unsure and not gave_up)),
        (
            "nothing_to_check",
            int(not (deliverables or evidence or checks or has_pull_request)),
        ),
    ]
    reasons = [{"code": code, "count": n} for code, n in problems + doubts if n]
    if review and review["state"] == "returned" and not findings:
        # A reviewer may refuse a job without leaving a finding open
        # (verification_ledger.compute_verdict). That is still not a "ready".
        reasons.append({"code": "review_findings", "count": 0})
    if any(n for _, n in problems):
        state = "problem"
    else:
        state = "look" if reasons else "ready"
    return {"state": state, "reasons": reasons}


# ---------------------------------------------------------------------------
# Pure: deliverables
# ---------------------------------------------------------------------------


class RepositoryTree:
    """One recursive listing of a repository, asked about single paths."""

    def __init__(self, listing: list[dict[str, Any]]) -> None:
        self._sizes: dict[str, int | None] = {}
        for item in listing:
            if (
                isinstance(item, dict)
                and item.get("type") == "blob"
                # A symbolic link holds a path of the worker's choosing, not
                # the file it was named for.
                and item.get("mode") != "120000"
                and item.get("path")
            ):
                size = item.get("size")
                self._sizes[str(item["path"])] = (
                    size
                    if isinstance(size, int) and not isinstance(size, bool)
                    else None
                )
        #: In order, so that the files of one folder lie next to each other.
        self._paths = sorted(self._sizes)

    def file(self, path: str) -> tuple[str, int | None] | None:
        """``(stored path, size)``; the checkout's ``repo/`` spelling counts."""
        for name in (path, f"repo/{path}"):
            if name in self._sizes:
                return name, self._sizes[name]
        return None

    def folder(self, path: str) -> tuple[int, int, bool] | None:
        """``(files, bytes, has content)`` below a folder, or ``None`` when
        there is none.

        A ``.gitkeep`` keeps a folder in Git; it is not something in it.
        """
        for name in (path, f"repo/{path}"):
            # "0" is the character after "/".
            first = bisect_left(self._paths, f"{name}/")
            inside = self._paths[first : bisect_left(self._paths, f"{name}0")]
            if inside:
                sizes = [
                    self._sizes[stored]
                    for stored in inside
                    if not stored.endswith("/.gitkeep")
                ]
                total = sum(size or 0 for size in sizes)
                return len(sizes), total, any(size != 0 for size in sizes)
        return None


def deliverable_id(path: str) -> str:
    return f"dl_{hashlib.sha256(path.encode('utf-8')).hexdigest()[:16]}"


def named_deliverables(
    declared: Any, required: list[str]
) -> list[tuple[str, str | None, bool]]:
    """``(path, canonical path or None, required)`` once per deliverable.

    A required deliverable the agent left out of its own list is included:
    the omission is exactly what a reviewer has to see.
    """
    names = [declared] if isinstance(declared, str) else declared
    out: dict[str, tuple[str, str | None, bool]] = {}
    for raw in names if isinstance(names, (list, tuple)) else []:
        if not isinstance(raw, str) or not raw.strip():
            continue
        canonical = normalize_deliverable_path(raw.strip().rstrip("/"))
        path = canonical or raw.strip()[:512]
        out.setdefault(path, (path, canonical, canonical in required))
    for path in required:
        out.setdefault(path, (path, path, True))
    return list(out.values())


def describe_deliverable(
    path: str, canonical: str | None, required: bool, tree: RepositoryTree | None
) -> dict[str, Any]:
    """One deliverable as the server found it. ``tree`` is ``None`` when the
    job's repository could not be read."""
    item: dict[str, Any] = {
        "id": deliverable_id(path),
        "path": path,
        "name": path.rstrip("/").rsplit("/", 1)[-1] or path,
        "type": "file",
        "status": "not_checked",
        "reason": None,
        "media_type": None,
        "byte_size": None,
        "file_count": None,
        "preview": None,
        "required": required,
    }
    if canonical is None:
        if _PULL_REQUEST_URL.fullmatch(path):
            return {**item, "type": "pull_request", "reason": "pull_request"}
        # Not a path the job's repository could hold, so nothing is there.
        return {**item, "status": "missing"}
    if canonical.startswith(KB_DELIVERABLE_PREFIX):
        name = canonical.removeprefix(KB_DELIVERABLE_PREFIX)
        return {**item, "name": name, "type": "note", "reason": "knowledge_note"}
    if canonical.startswith(PR_DELIVERABLE_PREFIX):
        name = canonical.removeprefix(PR_DELIVERABLE_PREFIX)
        return {**item, "name": name, "type": "pull_request", "reason": "pull_request"}
    if canonical.startswith(CLONED_REPO_PREFIX):
        return {**item, "type": "repository_file", "reason": "in_repository"}
    media_type = media_type_for_name(canonical)
    if tree is None:
        return {**item, "reason": "storage_unavailable", "media_type": media_type}
    file = tree.file(canonical)
    if file is not None:
        size = file[1]
        if size == 0:
            return {
                **item,
                "status": "empty",
                "media_type": media_type,
                "byte_size": 0,
            }
        return {
            **item,
            "status": "found",
            # It is there, but opening it answers 413.
            "reason": "too_large" if (size or 0) > CONTENT_LIMIT_BYTES else None,
            "media_type": media_type,
            "byte_size": size,
            "preview": _bounded_preview(media_type, size),
        }
    folder = tree.folder(canonical)
    if folder is not None:
        files, size, has_content = folder
        return {
            **item,
            "type": "folder",
            "status": "found" if has_content else "empty",
            "byte_size": size,
            "file_count": files,
        }
    return {**item, "status": "missing", "media_type": media_type}


def _bounded_preview(media_type: str | None, size: int | None) -> str | None:
    """The preview, unless the file is too large to be served or shown."""
    size = size or 0
    limit = (
        TEXT_PREVIEW_LIMIT_BYTES if is_text_media(media_type) else CONTENT_LIMIT_BYTES
    )
    return preview_for(media_type) if size <= limit else None


# ---------------------------------------------------------------------------
# Pure: evidence, review, citations
# ---------------------------------------------------------------------------


def _worker_entries(manifest: dict[str, Any] | None) -> list[dict[str, Any]]:
    return [
        entry
        for entry in (manifest or {}).get("entries") or []
        if isinstance(entry, dict) and entry.get("producer") == "worker"
    ]


def describe_evidence(entry: dict[str, Any]) -> dict[str, Any]:
    """One worker entry of the manifest, without its object coordinates."""
    availability = entry.get("availability") or "available"
    available = availability == "available"
    kind = entry.get("kind")
    media_type = str(entry.get("media_type") or "").split(";", 1)[0].strip().lower()
    if not available and media_type == OCTET_STREAM:
        media_type = ""
    return {
        "id": str(entry.get("id")),
        "kind": kind if kind in job_evidence.WORKER_KINDS else "file",
        "label": sanitize_text(str(entry.get("label") or "")),
        "origin": "collected" if entry.get("origin") == "collected" else "declared",
        "status": "available" if available else "unavailable",
        "reason": None
        if available
        else _UNAVAILABLE_REASONS.get(availability, "The file could not be read."),
        "media_type": media_type or None,
        "byte_size": entry.get("byte_size"),
        "width": entry.get("image_width"),
        "height": entry.get("image_height"),
        "preview": _bounded_preview(media_type, entry.get("byte_size"))
        if available
        else None,
    }


def describe_review(context: dict[str, Any]) -> dict[str, Any] | None:
    """The reviewing agent's last word and what it left open."""
    rounds = context.get("verification_rounds")
    rounds = [r for r in rounds if isinstance(r, dict)] if _filled(rounds) else []
    if not rounds:
        return None
    return {
        # A round without a readable verdict is not an approval.
        "state": "approved" if rounds[-1].get("verdict") == "approved" else "returned",
        "rounds": len(rounds),
        "open_findings": [
            {
                "id": str(finding.get("id")),
                "severity": str(finding.get("severity") or "high").lower(),
                "text": _prose(finding.get("claim"), _FINDING_CHARS) or "",
                "blocking": is_blocking(finding),
            }
            for finding in fold_open_findings(rounds)
        ],
    }


def _filled(value: Any) -> bool:
    return isinstance(value, list) and bool(value)


def describe_citations(raw: Any) -> dict[str, int] | None:
    if not isinstance(raw, dict):
        return None
    total, verified = raw.get("total"), raw.get("verified")
    if not (isinstance(total, int) and isinstance(verified, int)) or total <= 0:
        return None
    return {"total": total, "verified": verified}


def _prose(value: Any, limit: int = _TEXT_CHARS) -> str | None:
    """Worker prose for a person: redacted before the cut, so that a
    truncation cannot strand half a credential."""
    return (value and sanitize_text(str(value).strip(), limit=limit)) or None


def _iso_time(*candidates: Any) -> str | None:
    """The first usable time. The agent's clock runs in UTC but writes no
    offset, and a browser would read such a time as its own local one."""
    for value in candidates:
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                continue
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=UTC)
            return value.isoformat()
    return None


# ---------------------------------------------------------------------------
# The completion claim
# ---------------------------------------------------------------------------


def _recorded_report(manifest: dict[str, Any] | None) -> dict[str, Any] | None:
    for entry in (manifest or {}).get("entries") or []:
        if (
            isinstance(entry, dict)
            and entry.get("kind") == "completion_report"
            and entry.get("producer") == "server"
        ):
            return job_evidence.payload_dict(entry.get("inline_content"))
    return None


@dataclass(frozen=True, slots=True)
class _Claim:
    """What the worker said when it completed the job."""

    payload: dict[str, Any]
    checks: list[dict[str, Any]]
    delivery_unproven: bool


async def _completion_claim(
    job: dict[str, Any], manifest: dict[str, Any] | None, *, store: Any, forge: Any
) -> _Claim | None:
    """The job's completion payload, wherever this job still keeps it.

    A job that waits for review, and one that completed without review
    (``autonomy: full``), has it in ``freeze_data``. Approval clears that
    column and a resume moves it to ``context.last_freeze_data``. The recorded
    report comes before that stash: it is written again at every completion,
    while the stash of an approved job is the round before the approved one.
    A job approved before manifests existed has only the file the approval
    wrote to its repository.
    """
    entries = _worker_entries(manifest)

    def from_payload(payload: dict[str, Any]) -> _Claim:
        return _Claim(
            payload,
            job_evidence.link_checks(job_evidence.declared_checks(payload), entries),
            job_evidence.delivery_unproven(job, payload),
        )

    current = job_evidence.payload_dict(job.get("freeze_data"))
    if current is not None and job_evidence.is_completion(current):
        return from_payload(current)
    report = _recorded_report(manifest)
    if report is not None:
        checks = report.get("checks")
        return _Claim(
            report,
            [c for c in checks if isinstance(c, dict)] if _filled(checks) else [],
            bool(report.get("delivery_unproven")),
        )
    context = job_evidence.payload_dict(job.get("context")) or {}
    stashed = job_evidence.payload_dict(context.get("last_freeze_data"))
    if stashed is not None and job_evidence.is_completion(stashed):
        return from_payload(stashed)
    if job.get("status") == "completed" and getattr(forge, "is_initialized", False):
        repo_name, _ = await _resolve_repo_ref(job, store)
        if repo_name:
            # Approval writes to the default branch, whatever the job's own is.
            written = await forge.get_file(repo_name, "output/job_completion.json")
            if isinstance(written, dict) and job_evidence.is_completion(written):
                return from_payload(written)
    return None


@dataclass(frozen=True, slots=True)
class _Files:
    """The job's files. ``tree`` is ``None`` when they could not be listed."""

    tree: RepositoryTree | None = None
    read: Callable[[str], Awaitable[bytes | None]] | None = None
    revision: str | None = None


def _kept_in_workspace_store(job: dict[str, Any]) -> bool:
    try:
        return job_repo_reads.uses_virtual_job_files(job)
    except HTTPException:  # an unreadable workspace assignment
        return False


async def _open_workspace_store(job_id: str) -> _Files:
    """The files of a job that has no machine and pushes to no repository."""
    try:
        listing = await job_repo_reads.list_virtual_job_tree(job_id)
    except HTTPException:
        logger.warning("Job result: file listing failed for job %s", job_id[:8])
        return _Files()

    async def read(path: str) -> bytes | None:
        try:
            return await job_repo_reads.read_virtual_job_file(job_id, path)
        except HTTPException as error:
            if error.status_code in (404, 413):
                raise ItemUnavailable(error.status_code, str(error.detail)) from None
            return None

    return _Files(RepositoryTree(listing), read)


async def _open_files(
    job: dict[str, Any], manifest: dict[str, Any] | None, *, store: Any, forge: Any
) -> _Files:
    """The job's files, in the repository at the completion commit.

    The repository comes from the job row, never from the manifest. Without a
    recorded commit the job branch's head answers.
    """
    if _kept_in_workspace_store(job):
        return await _open_workspace_store(str(job["id"]))
    revision = (manifest or {}).get("source_revision")
    if not (isinstance(revision, str) and re.fullmatch(r"[0-9a-fA-F]{40}", revision)):
        revision = None
    if not getattr(forge, "is_initialized", False):
        return _Files(revision=revision)
    try:
        repo_name, ref = await _resolve_repo_ref(job, store)
        if not repo_name or not ref:
            return _Files(revision=revision)
        if revision is None:
            revision = await forge.get_branch_head_sha(
                repo_name, ref, redact_coordinates=True
            )
        if revision is None:
            return _Files()
        listing = await forge.list_tree(repo_name, revision)
    except Exception:  # noqa: BLE001 -- an unreachable forge is an answer here
        logger.warning(
            "Job result: repository listing failed for job %s",
            str(job.get("id") or "")[:8],
        )
        return _Files(revision=revision)

    async def read(path: str) -> bytes | None:
        return await forge.get_file_bytes(
            repo_name, path, ref=revision, redact_coordinates=True
        )

    tree = RepositoryTree(listing) if isinstance(listing, list) else None
    return _Files(tree, read, revision)


def _deliverables_of(
    job: dict[str, Any], claim: _Claim
) -> list[tuple[str, str | None, bool]]:
    context = job_evidence.payload_dict(job.get("context")) or {}
    return named_deliverables(
        claim.payload.get("deliverables"), parse_required_deliverables(context)
    )


async def build_job_result(
    job: dict[str, Any], *, store: Any, forge: Any
) -> dict[str, Any] | None:
    """The job's result, or ``None`` when it never reported completion.

    An unreachable repository leaves deliverables ``not_checked``; it is never
    an error. So does a delivery the worker could not prove: the branch may be
    an older state, and calling its files "found" would vouch for work that
    never arrived.
    """
    manifest = job_evidence.parse_manifest(job)
    claim = await _completion_claim(job, manifest, store=store, forge=forge)
    if claim is None:
        return None
    payload = claim.payload
    context = job_evidence.payload_dict(job.get("context")) or {}

    files = await _open_files(job, manifest, store=store, forge=forge)
    # Without a commit there is no older state a file could come from.
    tree = None if claim.delivery_unproven and files.revision else files.tree
    deliverables = [
        describe_deliverable(path, canonical, required, tree)
        for path, canonical, required in _deliverables_of(job, claim)
    ]
    shown = job_evidence.within_cap(
        deliverables,
        MAX_DELIVERABLES,
        lambda item: 0
        if item["status"] in ("missing", "empty")
        else 1
        if item["required"]
        else 2,
    )
    for item in shown:
        item["path"] = sanitize_text(item["path"])
        item["name"] = sanitize_text(item["name"])
    evidence = [describe_evidence(entry) for entry in _worker_entries(manifest)]
    checks = [
        {
            "title": _prose(check.get("title")) or "",
            "status": check.get("status")
            if check.get("status") in job_evidence.CHECK_STATUSES
            else "not_checked",
            "detail": _prose(check.get("detail")),
            "evidence_ids": [str(item) for item in check.get("evidence_ids") or []],
        }
        for check in claim.checks
    ]
    review = describe_review(context)
    return {
        "job_id": str(job.get("id")),
        # The job may have moved on since: sent back, failed or cancelled.
        "job_status": str(job.get("status")),
        "recorded_at": _iso_time(
            (manifest or {}).get("recorded_at"),
            payload.get("timestamp"),
            payload.get("reported_at"),
            job.get("completed_at"),
        ),
        "revision": files.revision,
        "verdict": judge(
            deliverables=deliverables,
            evidence=evidence,
            checks=checks,
            review=review,
            unsure=agent_is_unsure(payload.get("confidence")),
            has_pull_request=isinstance(context.get("pull_request"), dict),
            gave_up=could_not_do(payload),
        ),
        "summary": _prose(payload.get("summary")),
        "notes": _prose(payload.get("notes")),
        "outcome": _prose(payload.get("outcome")),
        "checks": checks,
        "deliverables": shown,
        "evidence": evidence,
        "review": review,
        "citations": describe_citations(payload.get("citations")),
    }


# ---------------------------------------------------------------------------
# Content
# ---------------------------------------------------------------------------


_NOT_FOUND = "This job has no such result item"
_EVIDENCE_STATUS = {"unavailable": 503, "tampered": 409}


async def open_result_item(
    job: dict[str, Any], item_id: str, *, store: Any, forge: Any
) -> ItemContent:
    """The bytes of one deliverable or evidence item, by ID."""
    manifest = job_evidence.parse_manifest(job)
    if item_id.startswith("ev_"):
        return await _open_evidence(job, manifest, item_id, store=store, forge=forge)
    claim = await _completion_claim(job, manifest, store=store, forge=forge)
    canonical = next(
        (
            canonical
            for path, canonical, _ in (_deliverables_of(job, claim) if claim else [])
            if deliverable_id(path) == item_id
        ),
        None,
    )
    if canonical is None or canonical.startswith(
        (KB_DELIVERABLE_PREFIX, PR_DELIVERABLE_PREFIX, CLONED_REPO_PREFIX)
    ):
        raise ItemUnavailable(404, _NOT_FOUND)
    files = await _open_files(job, manifest, store=store, forge=forge)
    if files.tree is None or files.read is None:
        raise ItemUnavailable(503, "The job's files cannot be read right now")
    stored = files.tree.file(canonical)
    if stored is None:
        raise ItemUnavailable(404, "The file is not among the job's files")
    path, size = stored
    if (size or 0) > CONTENT_LIMIT_BYTES:
        raise ItemUnavailable(413, "The file is too large to be opened here")
    data = await files.read(path)
    if data is None:
        raise ItemUnavailable(503, "The job's files cannot be read right now")
    media = detect_media(data, path, image_limit=CONTENT_LIMIT_BYTES)
    return ItemContent(
        data=data,
        media_type=f"text/plain; charset={media.charset}"
        if preview_for(media.media_type) in ("markdown", "html", "text")
        else media.media_type,
        filename=path.rsplit("/", 1)[-1],
        inline=_bounded_preview(media.media_type, len(data)) is not None,
    )


async def _open_evidence(
    job: dict[str, Any],
    manifest: dict[str, Any] | None,
    item_id: str,
    *,
    store: Any,
    forge: Any,
) -> ItemContent:
    entry = next((e for e in _worker_entries(manifest) if e.get("id") == item_id), None)
    if entry is None:
        raise ItemUnavailable(404, _NOT_FOUND)
    loaded = await job_evidence.load_evidence_bytes(job, entry, db=store, gitea=forge)
    if loaded.data is None:
        raise ItemUnavailable(_EVIDENCE_STATUS.get(loaded.problem, 404), loaded.note)
    path = str(entry["source"]["path"])
    media = detect_media(loaded.data, path)
    data, media_type, redacted = loaded.data, media.media_type, 0
    if media.charset is not None:
        clean = await job_evidence.sanitize_file_text(
            job_evidence.evidence_text(loaded.data)
        )
        data, redacted = clean.text.encode("utf-8"), clean.count
        if preview_for(media_type) is not None:
            media_type = "text/plain; charset=utf-8"
    return ItemContent(
        data=data,
        media_type=media_type,
        filename=path.rsplit("/", 1)[-1],
        inline=_bounded_preview(media.media_type, len(loaded.data)) is not None,
        redacted_count=redacted,
    )


__all__ = [
    "CONTENT_LIMIT_BYTES",
    "RepositoryTree",
    "TEXT_PREVIEW_LIMIT_BYTES",
    "UNSURE_AT_OR_BELOW",
    "agent_is_unsure",
    "build_job_result",
    "deliverable_id",
    "describe_deliverable",
    "describe_evidence",
    "describe_review",
    "judge",
    "named_deliverables",
    "open_result_item",
]
