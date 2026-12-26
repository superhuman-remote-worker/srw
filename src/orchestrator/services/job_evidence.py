"""Job evidence manifest — declared, bounded disposition material (E4).

officer_supervision_surface §3.3: at completion the orchestrator records a
typed, immutable manifest in ``jobs.context.evidence_manifest`` (JSONB — v1
deliberately mints no new table):

- server-created entries for the completion report and the deliverable-check
  result (deliverable_gate output);
- worker entries: the files the completion payload names (``evidence[]``, and
  the files its ``checks[]`` point at), then whatever else the worker left
  under ``evidence/`` in its repository. Each is resolved inside the job's own
  Gitea repo, pinned to the exact completion commit, measured (byte_size +
  sha256), and only then published under an opaque ID.

A raw worker path is never copied into an officer tool call: reads resolve
the opaque ID server-side at the PINNED revision — the model cannot supply a
path, traverse directories, or switch revisions. Screenshot reads return one
bounded transient image attachment. Repository coordinates remain
server-private on both list and read surfaces.

Any file type is evidence (job_result_page §2.5). The type is read from the
bytes; a declared kind or media type that does not fit is corrected rather
than refused, because losing a good screenshot over a wrong label helps
nobody. Only the server kinds are refused from a worker: they would forge the
server's stamp.

Bounds: :data:`MAX_WORKER_ENTRIES` items, :data:`IMAGE_LIMIT_BYTES` per image,
:data:`FILE_LIMIT_BYTES` per other file, :data:`JOB_BUDGET_BYTES` per job.
What a bound keeps out is recorded with honest ``availability`` metadata but
is not readable; files past the item bound are counted in ``omitted_count``.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
import re
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, TypeVar

from orchestrator.services.deliverable_gate import (
    _resolve_repo_ref,
    _seal_names_no_revision,
    normalize_deliverable_path,
)
from orchestrator.services.media_detection import (
    IMAGE_LIMIT_BYTES,
    IMAGE_MEDIA_TYPES,
    OCTET_STREAM,
    DetectedMedia,
    decode_text,
    detect_media,
    is_text_media,
    preview_for,
    still_image,
)
from shared.content_redaction import Redaction, sanitize, sanitize_text
from shared.task_status import TASK_COULD_NOT_DO, TASK_STATUS_KEY, could_not_do

logger = logging.getLogger(__name__)

_T = TypeVar("_T")

CONTEXT_KEY = "evidence_manifest"

#: completion_report / deliverable_check are SERVER-created; a worker declaring
#: them is rejected (it would forge the server's stamp).
SERVER_KINDS = frozenset({"completion_report", "deliverable_check"})
WORKER_KINDS = frozenset(
    {
        "test_report",
        "screenshot",
        "change_summary",
        "document",
        "recording",
        "file",
    }
)
ALLOWED_KINDS = SERVER_KINDS | WORKER_KINDS

#: The folder the platform collects without being told (job_result_page §2.6).
EVIDENCE_FOLDER = "evidence/"

MAX_WORKER_ENTRIES = 40
FILE_LIMIT_BYTES = 25 * 1024 * 1024  #: per file that is not an image
JOB_BUDGET_BYTES = 100 * 1024 * 1024  #: all readable files of one job together
READ_PAGE_CHARS = 16000  #: pagination window for read_job_evidence

MAX_CHECKS = 40
MAX_CHECK_FILES = 10
CHECK_TITLE_CHARS = 200
CHECK_DETAIL_CHARS = 1000
CHECK_STATUSES = frozenset({"passed", "failed", "not_checked"})


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _opaque_id() -> str:
    return f"ev_{uuid.uuid4().hex[:12]}"


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def parse_manifest(job: dict[str, Any]) -> dict[str, Any] | None:
    """The recorded manifest bound to this exact job row, or ``None``.

    ``context`` was caller-writable before ES-01's ingress repair. Requiring
    the embedded job identity here makes every list/read/report surface reject
    a copied historical manifest instead of treating agreement inside the blob
    as authority.
    """
    context = job.get("context")
    if isinstance(context, str):
        try:
            context = json.loads(context)
        except (json.JSONDecodeError, ValueError):
            return None
    if not isinstance(context, dict):
        return None
    manifest = context.get(CONTEXT_KEY)
    if not isinstance(manifest, dict) or manifest.get("version") != 1:
        return None
    job_id = str(job.get("id") or "")
    if not job_id or str(manifest.get("job_id") or "") != job_id:
        return None
    return manifest


def _safe_repo_path(raw: Any) -> str | None:
    """Canonical repo-relative path, or None when the declaration is unsafe.

    Path-traversal gate: absolute paths, drive letters, backslashes, and any
    ``..`` segment are rejected before Gitea is ever consulted.
    """
    if not isinstance(raw, str):
        return None
    candidate = raw.strip()
    if not candidate or len(candidate) > 512:
        return None
    if "\\" in candidate or "\x00" in candidate:
        return None
    if candidate.startswith(("/", "~")) or ":" in candidate.split("/", 1)[0]:
        return None
    normalized = normalize_deliverable_path(candidate)
    if not normalized:
        return None
    if any(segment == ".." for segment in normalized.split("/")):
        return None
    return normalized


async def _resolve_repo_and_head(
    job: dict[str, Any], *, db: Any, gitea: Any
) -> tuple[str | None, str | None, str | None]:
    """(repo_name, ref, pinned head sha) for the job's pushed branch."""
    if gitea is None or not getattr(gitea, "is_initialized", False):
        return None, None, None
    repo_name, ref = await _resolve_repo_ref(job, db)
    if not repo_name or not ref:
        return None, None, None
    try:
        sha = await gitea.get_branch_head_sha(repo_name, ref, redact_coordinates=True)
    except Exception:  # noqa: BLE001
        sha = None
    return repo_name, ref, sha


def payload_dict(value: Any) -> dict[str, Any] | None:
    """A completion payload from a jsonb column or its JSON text."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (json.JSONDecodeError, ValueError):
            return None
    return value if isinstance(value, dict) and value else None


def _payloads(result: dict[str, Any], job: dict[str, Any]) -> list[dict[str, Any]]:
    """The reported payload (this completion), then the persisted job row's
    (resume/replay paths)."""
    candidates = (result.get("freeze_data"), job.get("freeze_data"))
    return [payload for raw in candidates if (payload := payload_dict(raw))]


def _first_list(payloads: list[dict[str, Any]], key: str) -> list[Any]:
    for payload in payloads:
        value = payload.get(key)
        if isinstance(value, list) and value:
            return value
    return []


def _declared_source(declaration: dict[str, Any]) -> Any:
    source = declaration.get("source") or declaration.get("path")
    if isinstance(source, dict):
        source = source.get("path")
    # A trailing slash names the same thing, and a lone one stays invalid.
    return source.strip().rstrip("/") or source if isinstance(source, str) else source


def _canonical(path: str) -> str:
    """A repository path without the ``repo/`` a repository checkout adds."""
    return path.removeprefix("repo/")


def within_cap(items: list[_T], cap: int, rank: Callable[[_T], int]) -> list[_T]:
    """At most ``cap`` items in their own order. When there are more, a low
    ``rank`` stays before a high one: a cap may not hide what is wrong."""
    if len(items) <= cap:
        return items
    ranked = sorted(range(len(items)), key=lambda i: rank(items[i]))
    return [items[i] for i in sorted(ranked[:cap])]


def _check_status(raw: Any) -> str:
    """A status outside the vocabulary claims nothing, but a failure written
    another way ("fail", "failure") must not be read as "not checked"."""
    status = str(raw or "").strip().lower().replace(" ", "_").replace("-", "_")
    if status.startswith("pass"):
        return "passed"
    if status.startswith("fail"):
        return "failed"
    return "not_checked"


def declared_checks(payload: dict[str, Any] | None) -> list[dict[str, Any]]:
    """What the worker says it checked, bounded: title, status, detail and the
    canonical paths of the files it names as evidence."""
    raw = (payload or {}).get("checks")
    named = [
        (title, _check_status(item.get("status")), item)
        for item in (raw if isinstance(raw, list) else [])
        if isinstance(item, dict)
        and (title := " ".join(str(item.get("title") or "").split()))
    ]
    checks: list[dict[str, Any]] = []
    for title, status, item in within_cap(
        named, MAX_CHECKS, lambda check: check[1] != "failed"
    ):
        files = item.get("evidence")
        if isinstance(files, str):
            files = [files]
        paths = [
            path
            for name in (files if isinstance(files, list) else [])
            if (path := _safe_repo_path(name)) is not None
        ]
        checks.append(
            {
                "title": sanitize_text(title, limit=CHECK_TITLE_CHARS),
                "status": status,
                "detail": sanitize_text(
                    str(item.get("detail") or "").strip(), limit=CHECK_DETAIL_CHARS
                )
                or None,
                "evidence": list(dict.fromkeys(paths))[:MAX_CHECK_FILES],
            }
        )
    return checks


def link_checks(
    checks: list[dict[str, Any]], entries: list[Any]
) -> list[dict[str, Any]]:
    """The checks with evidence IDs in place of paths. A file that was never
    recorded has no ID and is left out."""
    ids: dict[str, str] = {}
    for entry in entries:
        source = entry.get("source") if isinstance(entry, dict) else None
        if (
            isinstance(source, dict)
            and entry.get("producer") == "worker"
            and isinstance(source.get("path"), str)
        ):
            ids.setdefault(_canonical(source["path"]), str(entry.get("id")))
    return [
        {
            "title": check["title"],
            "status": check["status"],
            "detail": check["detail"],
            "evidence_ids": [ids[path] for path in check["evidence"] if path in ids],
        }
        for check in checks
    ]


def delivery_unproven(job: dict[str, Any], payload: dict[str, Any]) -> bool:
    """The worker's last push failed, or it could not name what it pushed.

    The job branch may then be an older state, so finding a file there proves
    nothing about the delivered work (see the deliverable gate).
    """
    return bool(payload.get("delivery_failed")) or _seal_names_no_revision(job, payload)


def is_completion(payload: dict[str, Any] | None) -> bool:
    """A job_complete payload, as opposed to a phase-boundary or VM pause."""
    if not payload:
        return False
    if payload.get("freeze_type") is not None:
        return payload["freeze_type"] == "job_complete"
    return payload.get("status") == "job_completed" or bool(
        payload.get("summary") or payload.get("deliverables")
    )


def _completion_report_payload(
    result: dict[str, Any], job: dict[str, Any], entries: list[dict[str, Any]]
) -> dict[str, Any] | None:
    """The worker's completion claim (summary/deliverables/confidence/notes/citations).

    Approval clears ``freeze_data``, so whatever a finished job's result page
    needs from the claim has to be in here. An empty claim is recorded too:
    without it, the approved round would show the claim of the round before.
    """
    for candidate in _payloads(result, job):
        if (
            candidate.get("summary")
            or candidate.get("deliverables")
            or is_completion(candidate)
        ):
            report = {
                "summary": candidate.get("summary"),
                "deliverables": candidate.get("deliverables") or [],
                "confidence": candidate.get("confidence"),
                "notes": candidate.get("notes"),
                "reported_at": candidate.get("timestamp"),
                # Citation state at completion (unverified ones by handle), so
                # a reviewer sees them before approving.
                "citations": candidate.get("citations"),
            }
            # Only a job that said it could not do its task has the key.
            if could_not_do(candidate):
                report[TASK_STATUS_KEY] = TASK_COULD_NOT_DO
            if candidate.get("outcome"):
                report["outcome"] = candidate["outcome"]
            if checks := link_checks(declared_checks(candidate), entries):
                report["checks"] = checks
            if delivery_unproven(job, candidate):
                report["delivery_unproven"] = True
            return report
    return None


def _inline_entry(
    *,
    kind: str,
    label: str,
    payload: dict[str, Any],
    revision: str | None,
    now: str,
) -> dict[str, Any]:
    content = json.dumps(payload, indent=2, ensure_ascii=False, default=str)
    raw = content.encode("utf-8")
    return {
        "id": _opaque_id(),
        "kind": kind,
        "label": label,
        "media_type": "application/json",
        "byte_size": len(raw),
        "sha256": _sha256(raw),
        "source": {"type": "inline", "revision": revision},
        "captured_at": now,
        "producer": "server",
        "availability": "available",
        "inline_content": content,
    }


@dataclass(frozen=True, slots=True)
class _Candidate:
    """One file the worker named, or one it left under ``evidence/``."""

    kind: str
    label: str
    source: Any
    origin: str


async def _repository_files(
    gitea: Any, repo_name: str, revision: str
) -> dict[str, dict[str, Any]] | None:
    """Every regular file at the revision by path; ``None`` when unreadable.

    One request answers existence and size for all candidates, so a file over
    a bound is never downloaded. Symbolic links are left out: their "content"
    is a path of the worker's choosing.
    """
    list_tree = getattr(gitea, "list_tree", None)
    if list_tree is None:
        return None
    try:
        tree = await list_tree(repo_name, revision)
    except Exception:  # noqa: BLE001 -- the single reads below still answer
        return None
    if not isinstance(tree, list):
        return None
    return {
        str(item["path"]): item
        for item in tree
        if isinstance(item, dict)
        and item.get("path")
        and item.get("type") == "blob"
        and item.get("mode") != "120000"
    }


async def _inherited_files(
    job: dict[str, Any], repo_name: str, ref: str, *, db: Any, gitea: Any
) -> set[tuple[str, Any]]:
    """``(path, blob)`` of the parent's branch, for a subjob.

    A subjob's branch starts as a copy of its parent's. The parent's evidence
    is not the subjob's work.
    """
    parent_id = job.get("parent_job_id")
    if not parent_id or db is None:
        return set()
    try:
        parent = await db.get_job(str(parent_id))
    except Exception:  # noqa: BLE001
        parent = None
    if not isinstance(parent, dict):
        return set()
    parent_repo, parent_ref = await _resolve_repo_ref(parent, db)
    if parent_repo != repo_name or not parent_ref or parent_ref == ref:
        return set()
    files = await _repository_files(gitea, repo_name, parent_ref) or {}
    return {(path, item.get("sha")) for path, item in files.items()}


def _natural_order(path: str) -> list[Any]:
    """``shot-2`` before ``shot-10``."""
    # The split puts the digit runs at the odd positions.
    return [
        (int(part), "") if index % 2 else (0, part.lower())
        for index, part in enumerate(re.split(r"(\d+)", path))
    ]


def _label_from_name(path: str) -> str:
    """``evidence/dark-mode_1440.png`` reads "Dark mode 1440"."""
    name = sanitize_text(path.rsplit("/", 1)[-1])
    words = " ".join(re.split(r"[-_\s]+", name.rsplit(".", 1)[0])).strip() or name
    return (words[:1].upper() + words[1:])[:200]


def _collectable(files: dict[str, dict[str, Any]]) -> list[str]:
    return sorted(
        (
            path
            for path, item in files.items()
            if _canonical(path).startswith(EVIDENCE_FOLDER)
            and not any(part.startswith(".") for part in path.split("/"))
            and item.get("size") != 0
            and _stored_path(path) is not None
        ),
        key=_natural_order,
    )


def _stored_path(path: Any) -> str | None:
    """The canonical form of a path as an entry stores it, or ``None``.

    An entry stores either a canonical path or that path under ``repo/``, the
    one spelling the builder itself adds. Anything else was not written here.
    """
    canonical = _safe_repo_path(path)
    if canonical is None or path not in (canonical, f"repo/{canonical}"):
        return None
    return canonical


def _candidates(
    evidence: list[Any],
    checks: list[dict[str, Any]],
    collected: list[str],
) -> list[_Candidate]:
    """Everything to record, once per file: declared, named by a check,
    collected."""
    out: list[_Candidate] = []
    seen: set[str] = set()

    def add(candidate: _Candidate) -> None:
        path = _safe_repo_path(candidate.source)
        if path is not None:
            if path in seen:
                return
            seen.add(path)
            # The folder is collected file by file; naming it adds nothing.
            if any(name.startswith(f"{path}/") for name in map(_canonical, collected)):
                return
        out.append(candidate)

    for item in evidence:
        if not isinstance(item, dict):
            continue
        add(
            _Candidate(
                kind=str(item.get("kind") or "").strip(),
                label=sanitize_text(str(item.get("label") or "").strip(), limit=200),
                source=_declared_source(item),
                origin="declared",
            )
        )
    for check in checks:
        for path in check["evidence"]:
            add(_Candidate("", "", path, "declared"))
    for path in collected:
        add(_Candidate("", "", path, "collected"))
    return out


def _fitting_kind(declared: str, media: DetectedMedia) -> str:
    """The declared kind when the file can be one, else what the file is."""
    media_type = media.media_type
    preview = preview_for(media_type)
    if media.animated or media_type.startswith(("audio/", "video/")):
        natural = "recording"
    elif preview == "image":
        natural = "screenshot"
    elif media_type == "text/x-diff":
        natural = "change_summary"
    elif preview in ("markdown", "html", "pdf") or media_type.startswith(
        "application/vnd."
    ):
        natural = "document"
    else:
        natural = "file"
    if declared == "file" or declared == natural:
        return declared
    if declared in ("test_report", "change_summary", "document") and natural not in (
        "screenshot",
        "recording",
    ):
        return declared
    return natural


class _WorkerFiles:
    """Resolves, measures and records worker files within the job's budget."""

    def __init__(
        self,
        *,
        gitea: Any,
        repo_name: str | None,
        ref: str | None,
        revision: str | None,
        files: dict[str, dict[str, Any]] | None,
        now: str,
        job_id: str,
    ) -> None:
        self._gitea = gitea
        self._repo_name = repo_name
        self._ref = ref
        self._revision = revision
        self._files = files
        self._now = now
        self._job_id = job_id
        self._used = 0

    async def record(self, candidate: _Candidate) -> dict[str, Any]:
        entry: dict[str, Any] = {
            "id": _opaque_id(),
            "kind": candidate.kind if candidate.kind in WORKER_KINDS else "file",
            "label": candidate.label or "(unlabeled)",
            "media_type": OCTET_STREAM,
            "byte_size": None,
            "sha256": None,
            "source": None,
            "captured_at": self._now,
            "producer": "worker",
            "origin": candidate.origin,
            "availability": "available",
        }

        def unavailable(code: str, reason: str) -> dict[str, Any]:
            entry["availability"] = code
            entry["availability_reason"] = reason
            return entry

        if candidate.kind in SERVER_KINDS:
            return unavailable(
                "rejected_kind",
                f"kind {candidate.kind!r} is written by the server only "
                f"(allowed: {', '.join(sorted(WORKER_KINDS))})",
            )
        path = _safe_repo_path(candidate.source)
        if path is None:
            return unavailable(
                "rejected_path",
                "source path is missing, absolute, traversing, or malformed",
            )
        if not candidate.label:
            entry["label"] = _label_from_name(path)
        if not self._repo_name or not self._revision:
            entry["source"] = {"type": "job_repo", "path": path}
            return unavailable(
                "unresolved", "job repository or completion revision unavailable"
            )

        # Repository checkouts may place files under repo/ — the same dual
        # spelling the deliverable gate accepts.
        spellings = [path, f"repo/{path}"]
        if self._files is not None:
            spellings = [name for name in spellings if name in self._files][:1]
        source = {
            "type": "job_repo",
            "repo": self._repo_name,
            "path": spellings[0] if spellings else path,
            "ref": self._ref,
            "revision": self._revision,
        }
        entry["source"] = source
        if self._files is not None and spellings:
            listed = self._files[spellings[0]].get("size")
            if _valid_recorded_size(listed):
                entry["byte_size"] = listed
                if over := self._over_bounds(listed, is_image=False):
                    return unavailable(*over)

        content: bytes | None = None
        try:
            for spelling in spellings:
                content = await self._gitea.get_file_bytes(
                    self._repo_name,
                    spelling,
                    ref=self._revision,
                    redact_coordinates=True,
                )
                if content is not None:
                    source["path"] = spelling
                    break
        except Exception:  # noqa: BLE001
            logger.warning(
                "evidence: private object resolution failed for job %s",
                self._job_id[:8],
            )
        if content is None:
            at = f"at the pinned completion revision {self._revision[:12]}"
            if self._files is not None and spellings:
                return unavailable("unresolved", f"the file could not be read {at}")
            return unavailable("unresolved", f"declared file not found {at}")

        entry["byte_size"] = len(content)
        entry["sha256"] = _sha256(content)
        media = detect_media(content, path)
        is_image = media.broken_image or preview_for(media.media_type) == "image"
        if over := self._over_bounds(len(content), is_image=is_image):
            return unavailable(*over)
        if not content:
            return unavailable("empty", "the file is empty")
        if media.broken_image:
            return unavailable(
                "bad_media",
                "the file is not a decodable image within the size bounds",
            )
        entry["kind"] = _fitting_kind(candidate.kind, media)
        entry["media_type"] = media.media_type
        if media.width is not None:
            entry["image_width"] = media.width
            entry["image_height"] = media.height
        if media.animated:
            entry["animated"] = True
        self._used += len(content)
        return entry

    def _over_bounds(self, size: int, *, is_image: bool) -> tuple[str, str] | None:
        limit = IMAGE_LIMIT_BYTES if is_image else FILE_LIMIT_BYTES
        if size > limit:
            what = "image" if is_image else "file"
            return "oversize", f"{size} B exceeds the {limit} B {what} bound"
        if self._used + size > JOB_BUDGET_BYTES:
            return (
                "over_budget",
                f"the job's evidence would exceed {JOB_BUDGET_BYTES} B together",
            )
        return None


def _without_leftovers(
    entries: list[dict[str, Any]], job: dict[str, Any], *, revision: str | None
) -> list[dict[str, Any]]:
    """The entries less collected files that would mislead beside named ones.

    A copy of a named file says nothing new, and a file unchanged since an
    earlier round shows the work as it was then. A worker that names nothing
    leaves the choice to the folder, so everything in it stays.
    """
    named = {
        entry["sha256"]
        for entry in entries
        if entry["origin"] == "declared" and entry["sha256"]
    }
    if not named:
        return entries
    before = payload_dict(
        (payload_dict(job.get("context")) or {}).get("evidence_manifest")
    )
    earlier: set[tuple[str, str]] = set()
    if before and before.get("source_revision") != revision:
        for entry in before.get("entries") or []:
            source = entry.get("source") if isinstance(entry, dict) else None
            if isinstance(source, dict) and source.get("path"):
                earlier.add((source["path"], entry.get("sha256")))
    return [
        entry
        for entry in entries
        if entry["origin"] != "collected"
        or not entry["sha256"]
        or (
            entry["sha256"] not in named
            and (entry["source"]["path"], entry["sha256"]) not in earlier
        )
    ]


async def build_evidence_manifest(
    job: dict[str, Any],
    result: dict[str, Any],
    *,
    db: Any,
    gitea: Any,
    gate_stamp: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the typed manifest for one completion. Never raises.

    Every entry is measured and pinned before its opaque ID exists; a
    declaration that cannot be resolved is still RECORDED with an honest
    ``availability`` so the officer sees that evidence was claimed but not
    verifiable — silence would hide the gap.
    """
    now = _now_iso()
    job_id = str(job.get("id"))
    repo_name, ref, head_sha = await _resolve_repo_and_head(job, db=db, gitea=gitea)

    # --- worker entries: named files, then the evidence folder -------------
    files: dict[str, dict[str, Any]] | None = None
    collected: list[str] = []
    if repo_name and ref and head_sha:
        files = await _repository_files(gitea, repo_name, head_sha)
        collected = _collectable(files or {})
        if collected:
            inherited = await _inherited_files(job, repo_name, ref, db=db, gitea=gitea)
            collected = [
                path
                for path in collected
                if (path, (files or {})[path].get("sha")) not in inherited
            ]
    payloads = _payloads(result, job)
    candidates = _candidates(
        _first_list(payloads, "evidence"),
        declared_checks({"checks": _first_list(payloads, "checks")}),
        collected,
    )
    recorder = _WorkerFiles(
        gitea=gitea,
        repo_name=repo_name,
        ref=ref,
        revision=head_sha,
        files=files,
        now=now,
        job_id=job_id,
    )
    worker_entries = [
        await recorder.record(candidate)
        for candidate in candidates[:MAX_WORKER_ENTRIES]
    ]
    worker_entries = _without_leftovers(worker_entries, job, revision=head_sha)
    omitted = max(0, len(candidates) - MAX_WORKER_ENTRIES)

    entries: list[dict[str, Any]] = []
    # --- server-created: completion report -------------------------------
    report = _completion_report_payload(result, job, worker_entries)
    if report is not None:
        entries.append(
            _inline_entry(
                kind="completion_report",
                label="Worker completion report",
                payload=report,
                revision=head_sha,
                now=now,
            )
        )

    # --- server-created: deliverable-check result ------------------------
    if gate_stamp is None:
        gate_stamp = (payload_dict(job.get("context")) or {}).get("deliverable_gate")
    if isinstance(gate_stamp, dict) and gate_stamp:
        entries.append(
            _inline_entry(
                kind="deliverable_check",
                label="Deliverable-contract gate result",
                payload=gate_stamp,
                revision=gate_stamp.get("commit_sha") or head_sha,
                now=now,
            )
        )

    manifest: dict[str, Any] = {
        "version": 1,
        "recorded_at": now,
        "job_id": job_id,
        "source_revision": head_sha,
        # Internal authority anchors used to revalidate every later opaque-ID
        # read. public_manifest() removes them from the list surface.
        "source_repository": repo_name,
        "source_ref": ref,
        "entries": entries + worker_entries,
    }
    if omitted:
        manifest["omitted_count"] = omitted
    return manifest


def _public_entry(entry: dict[str, Any]) -> dict[str, Any]:
    """Strip bytes and object-plane coordinates from an evidence record."""
    public = {
        key: value
        for key, value in entry.items()
        if key not in {"inline_content", "source"}
    }
    source = entry.get("source")
    if isinstance(source, dict):
        public_source = {
            key: source[key]
            for key in ("type", "revision")
            if source.get(key) is not None
        }
        if public_source:
            public["source"] = public_source
    return public


def public_manifest(manifest: dict[str, Any]) -> dict[str, Any]:
    """The manifest with bytes and object-plane coordinates stripped."""
    entries = [
        _public_entry(entry)
        for entry in manifest.get("entries") or []
        if isinstance(entry, dict)
    ]
    return {
        **{
            key: value
            for key, value in manifest.items()
            if key not in {"source_repository", "source_ref"}
        },
        "entries": entries,
    }


def find_entry(manifest: dict[str, Any], evidence_id: str) -> dict[str, Any] | None:
    for entry in manifest.get("entries") or []:
        if isinstance(entry, dict) and entry.get("id") == evidence_id:
            return entry
    return None


def _paginate(text: str, offset: int) -> dict[str, Any]:
    total = len(text)
    offset = max(0, min(offset, total))
    window = text[offset : offset + READ_PAGE_CHARS]
    return {
        "content": window,
        "offset": offset,
        "total_chars": total,
        "truncated": offset + len(window) < total,
    }


def _redaction_note(clean: Any) -> dict[str, Any]:
    """The machine-readable withheld-content signal (OC-05).

    Absent when nothing was removed, so a clean page stays byte-identical to
    what it was before redaction existed.
    """
    if not clean.redacted:
        return {}
    return {"redacted": True, "redacted_count": clean.count}


def _refused(public_entry: dict[str, Any]) -> dict[str, Any]:
    """One coordinate-free refusal for malformed or unauthoritative records."""
    return {
        "entry": public_entry,
        "note": "content REFUSED: evidence provenance is not authoritative",
    }


def _valid_revision(value: Any) -> bool:
    return (
        isinstance(value, str) and re.fullmatch(r"[0-9a-fA-F]{40}", value) is not None
    )


def _valid_sha256(value: Any) -> bool:
    return (
        isinstance(value, str) and re.fullmatch(r"[0-9a-fA-F]{64}", value) is not None
    )


def _valid_recorded_size(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


async def _canonical_repo_authority(
    job: dict[str, Any], db: Any
) -> tuple[str | None, str | None]:
    """Resolve repository/ref solely from job rows, never manifest fields."""
    try:
        return await _resolve_repo_ref(job, db)
    except Exception:  # noqa: BLE001 -- missing authority is a safe refusal
        return None, None


def _worker_named_path(job: dict[str, Any], canonical: str) -> bool:
    """Confirm the accepted completion payload named this artifact path.

    The manifest is a server projection of the completion payload. Historical
    context can be forged, but the accepted worker completion payload lives in
    the job's separate freeze column and is fenced by completion ownership.
    Checking it prevents a forged historical manifest from turning an
    arbitrary safe path in the otherwise-canonical job repository into an
    object-reader capability.

    The column is empty again once a resume moved the payload to
    ``last_freeze_data``, or once approval cleared it. Approval keeps no other
    copy, so for a ``completed`` job without a payload the manifest itself is
    the record: job creation strips a caller's ``evidence_manifest`` and every
    completion overwrites it. Without this, evidence became unreadable the
    moment somebody approved the job.
    """
    payload = payload_dict(job.get("freeze_data"))
    if payload is None:
        if job.get("status") == "completed":
            return True
        context = payload_dict(job.get("context")) or {}
        payload = payload_dict(context.get("last_freeze_data"))
    if payload is None:
        return False
    declared = payload.get("evidence")
    for item in declared if isinstance(declared, list) else []:
        if (
            isinstance(item, dict)
            and _safe_repo_path(_declared_source(item)) == canonical
        ):
            return True
    return any(canonical in check["evidence"] for check in declared_checks(payload))


def _entry_path_allowed(job: dict[str, Any], entry: dict[str, Any], path: Any) -> bool:
    """Whether this entry may open this path of the job's own repository.

    A collected entry opens files under ``evidence/`` and nothing else: that
    folder is what the platform collects without a declaration.
    """
    canonical = _stored_path(path)
    if canonical is None:
        return False
    if entry.get("origin") == "collected":
        return canonical.startswith(EVIDENCE_FOLDER)
    return _worker_named_path(job, canonical)


@dataclass(frozen=True, slots=True)
class EvidenceBytes:
    """The verified bytes of one worker file, or why there are none.

    ``problem`` is ``not_readable``, ``refused``, ``unavailable`` or
    ``tampered``; ``note`` says it in words without object coordinates.
    """

    data: bytes | None = None
    problem: str = ""
    note: str = ""


_UNAUTHORITATIVE = EvidenceBytes(
    problem="refused",
    note="content REFUSED: evidence provenance is not authoritative",
)


async def _pinned_source(
    job: dict[str, Any], entry: dict[str, Any], db: Any
) -> tuple[str, str, str] | EvidenceBytes:
    """``(repository, path, revision)`` once every recorded anchor agrees."""
    manifest = parse_manifest(job)
    if manifest is None:
        return _UNAUTHORITATIVE
    availability = entry.get("availability")
    if availability not in (None, "available"):
        reason = entry.get("availability_reason")
        return EvidenceBytes(
            problem="not_readable",
            note=f"content not readable: availability={availability}"
            + (f" — {reason}" if reason else ""),
        )
    source = entry.get("source")
    if not isinstance(source, dict):
        return _UNAUTHORITATIVE
    repo = source.get("repo")
    path = source.get("path")
    revision = source.get("revision")
    if not (repo and path and revision):
        return EvidenceBytes(
            problem="not_readable",
            note="content not readable: entry carries no pinned source",
        )
    pinned_revision = manifest.get("source_revision")
    canonical_repository, canonical_ref = await _canonical_repo_authority(job, db)
    recorded_size = entry.get("byte_size")
    media = entry.get("media_type")
    if (
        entry.get("kind") not in WORKER_KINDS
        or entry.get("producer") != "worker"
        or source.get("type") != "job_repo"
        or not _valid_revision(pinned_revision)
        or canonical_repository is None
        or canonical_ref is None
        or manifest.get("source_repository") != canonical_repository
        or manifest.get("source_ref") != canonical_ref
        or not _entry_path_allowed(job, entry, path)
        or revision != pinned_revision
        or repo != canonical_repository
        or source.get("ref") != canonical_ref
        or not _valid_sha256(entry.get("sha256"))
        or not _valid_recorded_size(recorded_size)
        or not isinstance(media, str)
        or not media
    ):
        return _UNAUTHORITATIVE
    is_image = preview_for(media) == "image"
    if recorded_size > (IMAGE_LIMIT_BYTES if is_image else FILE_LIMIT_BYTES):
        return _UNAUTHORITATIVE
    return canonical_repository, path, revision


async def load_evidence_bytes(
    job: dict[str, Any], entry: dict[str, Any], *, db: Any, gitea: Any
) -> EvidenceBytes:
    """One worker file at its PINNED revision, checked against its recorded
    size and sha256. Authorization happens upstream."""
    pinned = await _pinned_source(job, entry, db)
    if isinstance(pinned, EvidenceBytes):
        return pinned
    repository, path, revision = pinned
    if gitea is None or not getattr(gitea, "is_initialized", False):
        return EvidenceBytes(
            problem="unavailable",
            note="content unavailable: Gitea is not reachable right now",
        )
    try:
        content = await gitea.get_file_bytes(
            repository, path, ref=revision, redact_coordinates=True
        )
    except Exception:  # noqa: BLE001 — optional object tier, generic result only
        logger.warning(
            "evidence: pinned object read failed for job %s evidence %s",
            str(job.get("id") or "")[:8],
            str(entry.get("id") or "")[:20],
        )
        return EvidenceBytes(
            problem="unavailable",
            note="content unavailable: pinned evidence store read failed",
        )
    if content is None:
        return EvidenceBytes(
            problem="unavailable",
            note=(
                "content unavailable: pinned revision no longer resolvable "
                "(repository pruned or rewritten)"
            ),
        )
    if len(content) != entry["byte_size"] or _sha256(content) != entry["sha256"]:
        return EvidenceBytes(
            problem="tampered",
            note=(
                "content REFUSED: bytes at the pinned revision no longer match "
                "the recorded measurement — treat this evidence as tampered"
            ),
        )
    return EvidenceBytes(data=content)


_SANITIZE_CHUNK_CHARS = 256 * 1024
#: Longer than any private-key block the sanitizer matches.
_KEY_BLOCK_CHARS = 70_000


#: Longer than any other secret the sanitizer matches in practice.
_SECRET_CHARS = 5_000
_GAP = re.compile(r"[^\w.\-]")


def _cuts_a_secret(text: str, cut: int) -> bool:
    """Whether the two sides, taken apart, are redacted differently."""
    left = text[max(0, cut - _SECRET_CHARS) : cut]
    right = text[cut : cut + _SECRET_CHARS]
    return sanitize_text(left + right) != sanitize_text(left) + sanitize_text(right)


def _chunk_end(text: str, start: int) -> int:
    """Where a piece may end without cutting a secret in two.

    No secret shape spans a line break except a private-key block, and none
    contains a comma; the comma serves files that are one long line. A line
    without one is cut at a gap where the sanitizer finds the same on both
    sides as across it.
    """
    end = start + _SANITIZE_CHUNK_CHARS
    if end >= len(text):
        return len(text)
    cut = text.rfind("\n", start, end) + 1
    if cut <= start:
        cut = text.rfind(",", start, end) + 1
    if cut <= start:
        near = max(start, end - _SECRET_CHARS)
        gaps = [near + gap.end() for gap in _GAP.finditer(text[near:end])]
        # Spaces first: a long value can hold hundreds of other gaps.
        spaces = [gap for gap in gaps if text[gap - 1].isspace()]
        tries = [*reversed(spaces[-16:]), *reversed(gaps[-16:])]
        cut = next((gap for gap in tries if not _cuts_a_secret(text, gap)), end)
    opening = text.rfind("-----BEGIN ", start, cut)
    if (
        opening > start
        and cut - opening < _KEY_BLOCK_CHARS
        and text.find("-----END ", opening, cut) < 0
    ):
        return opening
    return cut


async def sanitize_file_text(text: str) -> Redaction:
    """:func:`sanitize` for a whole file, without holding the event loop.

    The sanitizer runs at a few MB per second and evidence may be 25 MB, so
    the text goes through in pieces with a yield between them.
    """
    parts: list[str] = []
    count = 0
    start = 0
    while start < len(text):
        end = _chunk_end(text, start)
        clean = sanitize(text[start:end])
        parts.append(clean.text)
        count += clean.count
        start = end
        await asyncio.sleep(0)
    return Redaction("".join(parts), count)


async def read_evidence_entry(
    job: dict[str, Any],
    entry: dict[str, Any],
    *,
    offset: int = 0,
    db: Any = None,
    gitea: Any = None,
) -> dict[str, Any]:
    """Resolve one manifest entry for reading. Authorization happens upstream.

    Text entries return a bounded, secret-redacted page; a still image returns
    one transient bounded image attachment; any other file its metadata only.
    All reads resolve at the PINNED revision recorded in the manifest — never
    a branch head — and verify the recorded sha256 before returning content.

    Redaction is reported, not silent (audit OC-05): a page that had secrets
    removed carries ``redacted: true`` and a count, so the officer judges a
    knowingly-incomplete artifact rather than a quietly-shortened one. The
    stored bytes and their sha256 are untouched — only this view is sanitized.
    """
    public_entry = _public_entry(entry)
    manifest = parse_manifest(job)
    if manifest is None:
        return _refused(public_entry)

    inline = entry.get("inline_content")
    if isinstance(inline, str) and entry.get("availability") in (None, "available"):
        raw_inline = inline.encode("utf-8")
        source = entry.get("source")
        if (
            entry.get("kind") not in SERVER_KINDS
            or entry.get("producer") != "server"
            or not isinstance(source, dict)
            or source.get("type") != "inline"
            or source.get("revision") != manifest.get("source_revision")
            or not _valid_recorded_size(entry.get("byte_size"))
            or entry.get("byte_size") != len(raw_inline)
            or not _valid_sha256(entry.get("sha256"))
            or entry.get("sha256") != _sha256(raw_inline)
        ):
            return _refused(public_entry)
        clean = sanitize(inline)
        page = _paginate(clean.text, offset)
        return {"entry": public_entry, **page, **_redaction_note(clean)}

    media = str(entry.get("media_type") or "")
    is_image = preview_for(media) == "image" and not entry.get("animated")
    if not is_image and not is_text_media(media):
        pinned = await _pinned_source(job, entry, db)
        return {
            "entry": public_entry,
            "note": pinned.note
            if isinstance(pinned, EvidenceBytes)
            else (
                f"metadata only: {media} is not readable here as text or as a "
                "still image; a person can open it on the job's result page"
            ),
        }

    loaded = await load_evidence_bytes(job, entry, db=db, gitea=gitea)
    if loaded.data is None:
        return {"entry": public_entry, "note": loaded.note}
    if is_image:
        image_info = still_image(loaded.data)
        if image_info is None or image_info[0] != media:
            return {
                "entry": public_entry,
                "note": (
                    "content REFUSED: bytes are not the recorded allowed image type"
                ),
            }
        return {
            "entry": public_entry,
            "attachment": {
                "type": "image",
                "media_type": image_info[0],
                "base64_data": base64.b64encode(loaded.data).decode("ascii"),
                "byte_size": len(loaded.data),
                "width": image_info[1],
                "height": image_info[2],
            },
        }
    clean = await sanitize_file_text(evidence_text(loaded.data))
    page = _paginate(clean.text, offset)
    return {"entry": public_entry, **page, **_redaction_note(clean)}


def evidence_text(data: bytes) -> str:
    """A text entry's bytes as text, whatever encoding they came in."""
    decoded = decode_text(data)
    return decoded[0] if decoded else data.decode("utf-8", errors="replace")


__all__ = [
    "ALLOWED_KINDS",
    "CONTEXT_KEY",
    "EVIDENCE_FOLDER",
    "EvidenceBytes",
    "FILE_LIMIT_BYTES",
    "IMAGE_LIMIT_BYTES",
    "IMAGE_MEDIA_TYPES",
    "JOB_BUDGET_BYTES",
    "MAX_CHECKS",
    "MAX_WORKER_ENTRIES",
    "READ_PAGE_CHARS",
    "SERVER_KINDS",
    "WORKER_KINDS",
    "build_evidence_manifest",
    "declared_checks",
    "delivery_unproven",
    "evidence_text",
    "find_entry",
    "is_completion",
    "link_checks",
    "load_evidence_bytes",
    "parse_manifest",
    "payload_dict",
    "public_manifest",
    "read_evidence_entry",
    "sanitize_file_text",
    "within_cap",
]
