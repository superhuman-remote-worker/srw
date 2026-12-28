"""An in-memory forge for the tests of notes kept in Git.

It stands in for the ``GiteaClient`` calls the memory service makes
(``read_text_file``, ``commit_text_file``, ``commit_exists``, ``get_commits``)
and those of the knowledge base (``list_tree``, ``get_file_content``,
``change_files``, ``delete_path``), and answers as Gitea 1.22.6 did in the k3d probe of 2026-11-21
(knowledge-base/knowledge/features/personal_memory.md §4.1, "Measured on
k3d"):

* a stale blob id is refused (422), and so is a create over an existing path;
* an update of a missing path is answered 500 and changes nothing;
* a commit that collides with another commit to the same repository is
  answered 500 and changes nothing (``collide``);
* a commit can land and lose its answer (``lose_answer``);
* an unknown commit and a missing file are each answered 404.

Outcomes are scripted per commit with :meth:`ForgeFake.script`; anything not
scripted behaves like a healthy forge.
"""

from __future__ import annotations

import base64
import hashlib
import io
import itertools
import tarfile
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from orchestrator.services.gitea import FileCommit, FileRead
from shared.runtime.services.forge import FilesCommit, commit_page


def blob_id(text: str) -> str:
    data = text.encode("utf-8")
    return hashlib.sha1(b"blob %d\x00" % len(data) + data).hexdigest()


@dataclass
class _Commit:
    sha: str
    message: str
    files: dict[str, str]
    date: str


@dataclass
class _Repo:
    branch: str
    commits: list[_Commit] = field(default_factory=list)

    @property
    def files(self) -> dict[str, str]:
        return dict(self.commits[-1].files) if self.commits else {}


class ForgeFake:
    def __init__(self) -> None:
        self.repos: dict[str, _Repo] = {}
        self.is_initialized = True
        self.down = False
        self._outcomes: deque[str] = deque()
        self._counter = itertools.count(1)
        self.commit_calls: list[dict] = []
        self.reads = 0
        #: Called once, right before the next commit is judged: somebody else's
        #: change between the caller's read and its commit.
        self.before_commit = None

    # -- setup ------------------------------------------------------------

    def add_repo(self, name: str, branch: str = "main") -> None:
        self.repos[name] = _Repo(branch=branch)
        self._land(name, "initial", {"knowledge/index.md": "# Vault\n"})

    def recreate(self, name: str) -> None:
        """Deleted and created again: same name, new history."""
        self.add_repo(name, self.repos[name].branch)

    def write_outside(self, name: str, path: str, text: str | None) -> str:
        """A commit made in the forge, not by SRW."""
        return self.push(name, {path: text})

    def push(
        self,
        name: str,
        changes: dict[str, str | None],
        *,
        message: str = "Update MEMORY.md",
    ) -> str:
        """Several files in one such commit; None takes one out."""
        files = {**self.repos[name].files, **changes}
        kept = {path: text for path, text in files.items() if text is not None}
        return self._land(name, message, kept)

    def script(self, *outcomes: str) -> None:
        """Outcomes of the next commits, in order: ``ok``, ``collide`` (500,
        nothing changes), ``lose_answer`` (lands, answered 500) or ``down``
        (no answer, nothing changes)."""
        self._outcomes.extend(outcomes)

    def text(self, name: str, path: str) -> str | None:
        return self.repos[name].files.get(path)

    def log(self, name: str, path: str | None = None) -> list[str]:
        """Commit messages, newest first, of the commits that changed ``path``."""
        return [c["message"] for c in self._history(name, path)]

    # -- internals --------------------------------------------------------

    def _land(self, name: str, message: str, files: dict[str, str]) -> str:
        sha = hashlib.sha1(f"commit {next(self._counter)}".encode()).hexdigest()
        self.repos[name].commits.append(
            _Commit(
                sha,
                message,
                dict(files),
                (
                    datetime(2026, 11, 23, 10, tzinfo=timezone.utc)
                    + timedelta(minutes=len(self.repos[name].commits))
                )
                .isoformat()
                .replace("+00:00", "Z"),
            )
        )
        return sha

    def _history(
        self, name: str, path: str | None, ref: str | None = None
    ) -> list[dict]:
        out = []
        previous: dict[str, str] = {}
        parents = []
        for commit in self.repos[name].commits:
            changed = [
                p
                for p in sorted({*commit.files, *previous})
                if commit.files.get(p) != previous.get(p)
            ]
            if path is None or path in changed:
                out.append(
                    {
                        "sha": commit.sha,
                        "parents": parents,
                        "message": commit.message,
                        "date": commit.date,
                        "files": changed,
                    }
                )
            parents = [{"sha": commit.sha}]
            previous = commit.files
            if commit.sha == ref:
                break
        return list(reversed(out))

    def _last_commit_of(self, name: str, path: str, ref: str | None) -> str | None:
        history = self._history(name, path, ref)
        return history[0]["sha"] if history else None

    # -- the GiteaClient calls ------------------------------------------------

    async def ensure_initialized(self) -> bool:
        return not self.down

    async def read_text_file(
        self, repo_name, path, *, ref=None, timeout=10.0
    ) -> FileRead:
        self.reads += 1
        if self.down:
            return FileRead("unavailable")
        repo = self.repos.get(repo_name)
        if repo is None:
            return FileRead("missing")
        if ref in (None, repo.branch):
            files = repo.files
        else:
            commit = next((c for c in repo.commits if c.sha == ref), None)
            if commit is None:
                return FileRead("missing")
            files = commit.files
        if path not in files:
            return FileRead("missing")
        text = files[path]
        if text.startswith("\x00BINARY"):
            return FileRead("unreadable", blob_sha=blob_id(text))
        return FileRead(
            "found",
            text=text,
            blob_sha=blob_id(text),
            last_commit_sha=self._last_commit_of(repo_name, path, ref),
        )

    async def commit_text_file(
        self,
        repo_name,
        branch,
        path,
        text,
        *,
        message,
        blob_sha=None,
        timeout=10.0,
        patience=5.0,
    ) -> FileCommit:
        self.commit_calls.append(
            {
                "repo": repo_name,
                "branch": branch,
                "text": text,
                "sha": blob_sha,
                "message": message,
            }
        )
        outcome = self._outcomes.popleft() if self._outcomes else "ok"
        if self.down or outcome == "down":
            return FileCommit("unknown", detail="no answer")
        repo = self.repos.get(repo_name)
        if repo is None or branch != repo.branch:
            return FileCommit("unknown", detail="status 404")
        if outcome == "collide":
            return FileCommit("unknown", detail="status 500")
        files = repo.files
        exists = path in files
        if blob_sha is None:
            if exists:
                return FileCommit("refused", detail="422 file already exists")
        elif not exists:
            return FileCommit("unknown", detail="status 500")
        elif blob_id(files[path]) != blob_sha:
            return FileCommit("refused", detail="422 sha does not match")
        if text is None:
            files.pop(path)
        else:
            files[path] = text
        sha = self._land(repo_name, message, files)
        if outcome == "lose_answer":
            return FileCommit("unknown", detail="status 500")
        return FileCommit(
            "committed",
            commit_sha=sha,
            blob_sha=None if text is None else blob_id(text),
        )

    async def commit_exists(self, repo_name, sha, *, timeout=10.0):
        if self.down:
            return None
        repo = self.repos.get(repo_name)
        if repo is None:
            return False
        return any(c.sha == sha for c in repo.commits)

    async def get_commits(
        self, repo_name, sha="main", page=1, limit=20, path=None, files=False
    ):
        if self._files_at(repo_name, sha) is None:
            return None
        history = self._history(repo_name, path, sha)
        if path and not history:
            return []  # Gitea answers 404 for a path it never had.
        # With a path Gitea 1.22 ignores limit and overlaps pages after the first.
        start = (page - 1) * (50 if path else limit)
        count = page * 50 if path else limit
        raw = [
            {
                "sha": c["sha"],
                "parents": c["parents"],
                "commit": {
                    "message": c["message"],
                    "author": {"name": "srw-admin", "date": c["date"]},
                    "committer": {"date": c["date"]},
                },
                "files": [{"filename": p} for p in c["files"]],
            }
            for c in history[start : start + count]
        ]
        return commit_page(raw, path=path, files=files)

    # -- the knowledge base's calls -------------------------------------------

    def _files_at(self, repo_name, ref) -> dict[str, str] | None:
        """The files on the branch, or at a commit; None for an unknown one."""
        repo = self.repos.get(repo_name)
        if self.down or repo is None:
            return None
        if ref in (None, repo.branch):
            return repo.files
        return next((c.files for c in repo.commits if c.sha == ref), None)

    async def list_tree(self, repo_name, ref):
        self.reads += 1
        files = self._files_at(repo_name, ref)
        if files is None:
            return None
        return [
            {"path": path, "type": "blob", "sha": blob_id(text), "size": len(text)}
            for path, text in files.items()
        ]

    async def get_branch_head_sha(self, repo_name, branch):
        repo = self.repos.get(repo_name)
        return None if self.down or repo is None else repo.commits[-1].sha

    async def get_file_content(self, repo_name, path, ref=None):
        return (self._files_at(repo_name, ref) or {}).get(path)

    async def download_repo_archive(self, repo_name, ref, dest_path):
        files = self._files_at(repo_name, ref)
        if files is None:
            return False
        with tarfile.open(dest_path, "w:gz") as archive:
            for path, text in files.items():
                data = text.encode("utf-8")
                member = tarfile.TarInfo(f"{repo_name}/{path}")
                member.size = len(data)
                archive.addfile(member, io.BytesIO(data))
        return True

    def _judge(self, repo_name, branch, message, changes) -> int:
        """One commit of several files, as Gitea's contents route judges it:
        the status it answers. ``changes`` are ``(operation, path, text, sha)``."""
        self.commit_calls.append(
            {"repo": repo_name, "changes": changes, "message": message}
        )
        outcome = self._outcomes.popleft() if self._outcomes else "ok"
        if self.down or outcome == "down":
            return 0
        if self.before_commit is not None:
            hook, self.before_commit = self.before_commit, None
            hook()
        repo = self.repos.get(repo_name)
        if repo is None or branch != repo.branch:
            return 404
        if outcome == "collide":
            return 500
        files = repo.files
        for operation, path, text, sha in changes:
            exists = path in files
            if operation == "create" and exists:
                return 422
            if operation != "create" and not exists:
                return 404 if operation == "delete" else 500
            if sha and blob_id(files[path]) != sha:
                return 400 if operation == "delete" else 422
            if operation == "delete":
                files.pop(path)
            else:
                files[path] = text
        self._land(repo_name, message, files)
        return 500 if outcome == "lose_answer" else 201

    async def commit_files(self, repo_name, branch, files, message):
        changes = [
            (
                f["operation"],
                f["path"],
                None
                if f["operation"] == "delete"
                else base64.b64decode(f["content_b64"]).decode("utf-8"),
                f.get("sha"),
            )
            for f in files
        ]
        status = self._judge(repo_name, branch, message, changes)
        if status == 201:
            return FilesCommit("committed", self.repos[repo_name].commits[-1].sha)
        if status == 0:
            return FilesCommit("unanswered")
        refused = status in (400, 404, 409, 422)
        return FilesCommit("refused" if refused else "unknown", detail=str(status))

    async def change_files(self, repo_name, branch, files, message):
        changes = [
            (
                f.get("operation", "create"),
                f["path"],
                base64.b64decode(f["content_b64"]).decode("utf-8"),
                f.get("sha"),
            )
            for f in files
        ]
        return self._judge(repo_name, branch, message, changes) == 201

    async def delete_path(self, repo_name, branch, path, message, expected_sha=None):
        status = self._judge(
            repo_name, branch, message, [("delete", path, None, expected_sha)]
        )
        return {201: "deleted", 404: "absent", 400: "conflict"}.get(status, "error")
