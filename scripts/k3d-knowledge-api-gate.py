#!/usr/bin/env python3
"""Local k3d gate for the knowledge base API (``/api/knowledge``).

Design: knowledge-base/knowledge/features/knowledge_base_api.md (section 11).
An application outside the cluster, with nothing but the API address and a
token for one knowledge base, creates, changes, finds and deletes notes. Behind
it are the real Gitea, PostgreSQL and pgvector, because what Gitea answers to
several commits at once is what the write path is built around.

Safety envelope, as for the other k3d gates: dry-run by default; only the exact
context k3d-srw and namespace srw; the server must be a localhost address;
tokens are generated here, only their hashes reach the database, and they are
never printed; the project the run works in is its own, and ``finally`` deletes
it with its repository and revokes the tokens.

The embedding server is not needed. What is written must be found by its words
at once whether it answers or not; the run says which of the two it met.

Phases:

  access    a token for one knowledge base opens that one and no other route
  write     create, small changes, a stale version, a repeated key, a delete
  crowd     20 ticks at the same moment in one note, and 6 new notes at once
  read      lists by a header field, search by words and line by line, files
  changes   the feed while two applications write and somebody pushes with git;
            a copy kept from it ends as the list of files
  file_index check file rows, labels and search after a batch, push and delete
  history   move, delete and restore a note, read old texts, follow 130 commits
            and keep private files out of history
  structure rename a recipe with 20 links, move a folder of 30 notes, refuse,
            preview and repeat batches, time 200 creates and move during a push
  files     time a PNG and 12 and 25 MB through the ingress, check limits,
            headers and versions, move a picture with five links, batch a move
            with its note, check pushes, a symlink and recovery after deletion,
            then run 12 transfers at once and check for orchestrator restarts
  pictures  index 40 pictures, switch the model off and on, check two failures
  cleanup   delete the project; revoke the tokens

  .venv/bin/python scripts/k3d-knowledge-api-gate.py             # the plan
  .venv/bin/python scripts/k3d-knowledge-api-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import json
import re
import secrets
import shlex
import subprocess
import sys
import time
from typing import Any
from urllib.parse import urlsplit

import httpx

CONTEXT = "k3d-srw"
NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
#: A write must answer within this, also without an embedding server.
QUICK_SECONDS = 1.5
MB = 1024 * 1024
PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk"
    "+A8AAQUBAScY42YAAAAASUVORK5CYII="
)
_EMAIL = re.compile(r"^[A-Za-z0-9._+-]+@[A-Za-z0-9.-]+$")


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--context", default=CONTEXT)
    p.add_argument("--namespace", default=NAMESPACE)
    p.add_argument("--run", action="store_true", help="touch the cluster")
    p.add_argument("--confirm", default="", help=f"must be {LOCAL_CONFIRMATION}")
    p.add_argument("--server", default="https://api.localhost")
    p.add_argument("--admin", default="admin@localhost", help="an existing admin")
    return p


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    if args.context != CONTEXT or args.namespace != NAMESPACE:
        return f"only the context {CONTEXT} and the namespace {NAMESPACE} are allowed"
    if args.run != (args.confirm == LOCAL_CONFIRMATION):
        return f"--run needs --confirm {LOCAL_CONFIRMATION}, and only together"
    url = urlsplit(args.server)
    host = (url.hostname or "").lower()
    if url.scheme not in ("http", "https") or not (
        host in ("localhost", "127.0.0.1") or host.endswith(".localhost")
    ):
        return "--server must be a localhost address of the k3d cluster"
    if not _EMAIL.match(args.admin):
        return "--admin is the e-mail address of an existing account"
    return None


def mint_sql(gate_id: str, name: str, email: str, digest: str, scope: str) -> str:
    """One token. Only its hash goes to the database."""
    return (
        "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
        f"scope, scopes, expires_at) SELECT id, '{gate_id}-{name}', '{digest}', "
        f"'ak_gate', 'api', 'user', ARRAY['{scope}']::text[], now() + interval "
        f"'1 hour' FROM users WHERE email = '{email}' RETURNING id;\n"
    )


def revoke_sql(gate_id: str) -> str:
    return (
        "UPDATE auth_tokens SET revoked_at = now() "
        f"WHERE name LIKE '{gate_id}-%' AND revoked_at IS NULL;\n"
    )


#: A push from a checkout of the repository. It runs in the orchestrator's pod,
#: which has git and the forge's address; the credentials stay there.
PUSH_COMMAND = (
    f"kubectl --context={CONTEXT} -n {NAMESPACE} exec -i "
    "deploy/srw-orchestrator -c orchestrator -- sh"
).split()
PUSH = """
set -e
export GIT_TERMINAL_PROMPT=0
checkout=$(mktemp -d)
trap 'rm -rf "$checkout"' EXIT
cd "$checkout"
helper='!f() { echo "username=$GITEA_ADMIN_USER"; echo "password=$GITEA_ADMIN_PASSWORD"; }; f'
git -c credential.helper="$helper" clone -q --depth 1 \\
    "$GITEA_INTERNAL_URL/$GITEA_ADMIN_USER/%(repo)s.git" .
base=$(git rev-parse HEAD)
%(work)s
git add -A
git -c user.name=Gate -c user.email=gate@example.invalid commit -q -m %(message)s
for attempt in 1 2 3 4 5; do
    if git -c credential.helper="$helper" push -q; then
        git rev-list "$base..HEAD"
        exit 0
    fi
    git -c credential.helper="$helper" -c user.name=Gate \\
        -c user.email=gate@example.invalid pull -q --rebase
done
exit 1
"""


def push(repo: str, work: str, message: str = "A push") -> list[str]:
    done = subprocess.run(
        [*PUSH_COMMAND, "-s"],
        input=PUSH % {"repo": repo, "work": work, "message": shlex.quote(message)},
        capture_output=True,
        text=True,
        timeout=60,
    )
    if done.returncode != 0:
        raise RuntimeError("push failed: " + done.stderr.strip())
    return done.stdout.splitlines()


def psql(sql: str, *, vector: bool = False) -> str:
    component, database = ("pgvector", "srw_vector") if vector else ("postgres", "srw")
    command = f"kubectl --context={CONTEXT} -n {NAMESPACE} exec -i srw-{component}-0"
    done = subprocess.run(
        [
            *command.split(),
            *f"-c {component} -- psql -U postgres -d {database} -At -v ON_ERROR_STOP=1".split(),
        ],
        input=sql,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if done.returncode != 0:
        raise RuntimeError("psql failed: " + done.stderr.strip())
    return done.stdout.strip()


def orchestrator_restarts() -> dict[str, int]:
    """A replaced pod must not hide a restart."""
    command = f"kubectl --context={CONTEXT} -n {NAMESPACE} get pods"
    pods = subprocess.run(
        [
            *command.split(),
            "-l",
            "app.kubernetes.io/component=orchestrator",
            "-o",
            "json",
        ],
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    counts = {}
    for pod in json.loads(pods.stdout)["items"]:
        [container] = [
            c for c in pod["status"]["containerStatuses"] if c["name"] == "orchestrator"
        ]
        counts[pod["metadata"]["uid"]] = container["restartCount"]
    if not counts:
        raise RuntimeError("no orchestrator pods found")
    return counts


def blob_id(data: bytes) -> str:
    digest = hashlib.sha1(f"blob {len(data)}\0".encode())
    digest.update(data)
    return digest.hexdigest()


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = "kbapi-" + secrets.token_hex(4)
        self.failed: list[str] = []
        self.project = ""
        # The cluster's own certificate; the address is this machine (refusal).
        self.http = httpx.AsyncClient(base_url=args.server, verify=False, timeout=60)

    def mint(self, name: str, scope: str) -> dict[str, str]:
        token = "ak_" + secrets.token_urlsafe(32)
        digest = hashlib.sha256(token.encode()).hexdigest()
        if not psql(mint_sql(self.gate_id, name, self.args.admin, digest, scope)):
            raise RuntimeError(f"there is no account {self.args.admin}")
        return {"Authorization": f"Bearer {token}"}

    def check(self, label: str, good: Any, seen: Any = "") -> None:
        print(f"{'PASS' if good else 'FAIL'}  {label}", flush=True)
        if not good:
            self.failed.append(label)
            print(f"      saw: {str(seen)[:600]}")

    async def ask(self, method: str, path: str, expect: int, label: str, **kw) -> Any:
        """One request of the application; its answer, checked by status."""
        kw.setdefault("headers", self.app)
        response = await self.http.request(method, path, **kw)
        kind = response.headers.get("content-type", "")
        answer = response.json() if "json" in kind else response
        self.check(label, response.status_code == expect, response.text)
        return answer

    # -- phases -----------------------------------------------------------

    async def access(self) -> None:
        self.admin = self.mint("admin", "admin")
        me = await self.http.get("/api/auth/me", headers=self.admin)
        self.user = me.json()["user"]
        made = await self.http.post(
            "/api/projects",
            headers=self.admin,
            json={"name": self.gate_id, "user_id": self.user["id"]},
        )
        if made.status_code >= 300:
            raise RuntimeError(f"no project: {made.text[:300]}")
        self.project = made.json()["id"]
        self.base = f"/api/knowledge/bases/{self.project}"
        self.app = self.mint("app", f"knowledge:write:{self.project}")
        self.reader = self.mint("reader", f"knowledge:read:{self.project}")

        answer = await self.ask("GET", "/api/knowledge/bases", 200, "its bases")
        names = [b["name"] for b in answer["bases"]]
        self.check(
            "the token shows its own knowledge base only", names == [self.gate_id]
        )
        for path in ("/api/jobs", "/api/projects", f"/api/projects/{self.project}"):
            await self.ask("GET", path, 403, f"no other route: {path}")
        everything = await self.ask(
            "GET", "/api/knowledge/bases", 200, "an admin's bases", headers=self.admin
        )
        others = [b["id"] for b in everything["bases"] if b["id"] != self.project]
        if others:
            path = f"/api/knowledge/bases/{others[0]}/notes"
            await self.ask("GET", path, 403, "no other knowledge base")
        await self.ask(
            "POST",
            f"{self.base}/notes",
            403,
            "a reading token cannot write",
            headers=self.reader,
            json={"title": "x"},
        )

    async def write(self) -> None:
        began = time.monotonic()
        note = await self.ask(
            "POST",
            f"{self.base}/notes",
            201,
            "create",
            json={
                "title": "Shopping",
                "type": "plan",
                "tags": ["family"],
                "body": "# Shopping\n\n- [ ] Zeppelin\n- [ ] Bread\n",
                "properties": {"due": "2027-01-02", "time": "18:30"},
                "idempotency_key": f"{self.gate_id}-create",
            },
        )
        took = time.monotonic() - began
        state = note["index"]["embedding"]
        self.check(
            f"it answers in {took:.2f} s, embedding {state}",
            took < QUICK_SECONDS and note["index"]["text"] == "ready",
            note["index"],
        )
        path = f"{self.base}/notes/shopping"
        again = await self.ask(
            "POST",
            f"{self.base}/notes",
            201,
            "the same key again",
            json={
                "title": "Shopping",
                "type": "plan",
                "tags": ["family"],
                "body": "# Shopping\n\n- [ ] Zeppelin\n- [ ] Bread\n",
                "properties": {"due": "2027-01-02", "time": "18:30"},
                "idempotency_key": f"{self.gate_id}-create",
            },
        )
        self.check(
            "makes no second note",
            again["repeated"] and again["commit"] == note["commit"],
            again,
        )
        ticked = await self.ask(
            "PATCH",
            path,
            200,
            "tick a line, add one, change a field",
            json={
                "edits": [
                    {"old": "- [ ] Bread", "new": "- [x] Bread", "whole_line": True}
                ],
                "append": "- [ ] Soap",
                "properties": {"due": None, "person": "anna"},
            },
        )
        self.check(
            "nothing else changed",
            ticked["body"] == "# Shopping\n\n- [ ] Zeppelin\n- [x] Bread\n- [ ] Soap\n"
            and ticked["properties"]["time"] == "18:30"
            and "due" not in ticked["properties"],
            ticked,
        )
        stale = await self.ask(
            "PATCH",
            path,
            412,
            "a whole text over a version somebody changed",
            json={"body": "Mine", "version": note["version"]},
        )
        self.check(
            "brings the current note",
            stale["detail"]["note"]["version"] == ticked["version"],
            stale,
        )
        raw = await self.ask(
            "GET", f"{self.base}/files/knowledge/shopping.md", 200, "its file"
        )
        self.check(
            "has the version of the note",
            raw.headers["etag"] == f'"{ticked["version"]}"',
            raw.headers,
        )
        put = await self.ask(
            "PUT",
            f"{self.base}/files/knowledge/lists/raw.md",
            200,
            "a file as it is",
            content="---\nid: raw\nx-app:   {a: 1}  # mine\n---\r\nText".encode(),
            headers={**self.app, "If-None-Match": "*"},
        )
        back = await self.ask(
            "GET", f"{self.base}/files/knowledge/lists/raw.md", 200, "and back"
        )
        self.check(
            "byte for byte",
            back.content == b"---\nid: raw\nx-app:   {a: 1}  # mine\n---\r\nText",
            back,
        )
        await self.ask("DELETE", f"{self.base}/notes/raw", 200, "delete it")
        await self.ask("GET", f"{self.base}/notes/{put['id']}", 404, "it is gone")
        await self.ask("DELETE", f"{self.base}/notes/raw", 404, "delete it again")

    async def crowd(self) -> None:
        path = f"{self.base}/notes/shopping"
        lines = "".join(f"- [ ] Item {n:02}\n" for n in range(20))
        await self.ask(
            "PATCH", path, 200, "a list of 20", json={"body": lines, "version": "*"}
        )

        async def tick(n: int) -> tuple[int, float]:
            began = time.monotonic()
            line = f"Item {n:02}"
            edit = {"old": f"- [ ] {line}", "new": f"- [x] {line}", "whole_line": True}
            response = await self.http.patch(
                path, headers=self.app, json={"edits": [edit]}
            )
            return response.status_code, time.monotonic() - began

        answers = await asyncio.gather(*(tick(n) for n in range(20)))
        slowest = max(seconds for _, seconds in answers)
        self.check(
            f"20 ticks at the same moment are all taken, the last after {slowest:.1f} s",
            all(status == 200 for status, _ in answers),
            answers,
        )
        note = await self.ask("GET", path, 200, "the list")
        self.check("and none is lost", note["body"].count("- [x]") == 20, note["body"])

        async def create(n: int) -> int:
            response = await self.http.post(
                f"{self.base}/notes", headers=self.app, json={"title": f"Note {n}"}
            )
            return response.status_code

        created = await asyncio.gather(*(create(n) for n in range(6)))
        self.check("6 new notes at once", created == [201] * 6, created)

    async def read(self) -> None:
        due = await self.ask(
            "POST",
            f"{self.base}/notes",
            201,
            "a note with a date",
            json={
                "title": "Roof",
                "body": "Tiles\n",
                "properties": {"due": "2027-03-01"},
            },
        )
        listed = await self.ask(
            "GET",
            f"{self.base}/notes",
            200,
            "list by a range of a field",
            params={"property.due.gte": "2027-01-01", "property.duo": "x"},
        )
        self.check(
            "a misspelled field is named", listed["unknown_properties"] == ["duo"]
        )
        listed = await self.ask(
            "GET",
            f"{self.base}/notes",
            200,
            "list by the field alone",
            params={"property.due.gte": "2027-01-01"},
        )
        self.check(
            "brings that note", [n["id"] for n in listed["notes"]] == [due["id"]]
        )
        found = await self.ask(
            "POST", "/api/knowledge/search", 200, "search", json={"query": "tiles"}
        )
        self.check(
            f"finds it first (mode {found['mode']}, {found['pending']} without vectors)",
            found["hits"] and found["hits"][0]["note"]["id"] == "roof",
            found,
        )
        found = await self.ask(
            "POST",
            "/api/knowledge/search",
            200,
            "search line by line",
            json={"query": "item 07", "mode": "exact"},
        )
        raw = await self.ask(
            "GET",
            f"{self.base}/files/knowledge/shopping.md",
            200,
            "the file of the hit",
        )
        hit = found["hits"][0]
        self.check(
            "names the line of the file",
            raw.text.splitlines()[hit["line"] - 1] == hit["text"] == "- [x] Item 07",
            hit,
        )
        base = await self.ask("GET", self.base, 200, "the state of the index")
        files = await self.ask("GET", f"{self.base}/files", 200, "the list of files")
        notes = [f for f in files["files"] if f["kind"] == "note"]
        self.check(
            "every note's file is known to the index",
            all(f["note_id"] and not f["pending"] for f in notes)
            and base["notes"] == len(notes),
            files,
        )

    async def changes(self) -> None:
        feed = f"{self.base}/changes"
        copy: dict[str, str] = {}

        async def files() -> dict[str, str]:
            answer = await self.http.get(f"{self.base}/files", headers=self.app)
            return {f["path"]: f["version"] for f in answer.json()["files"]}

        async def ask(**params: Any) -> dict[str, Any]:
            response = await self.http.get(feed, headers=self.app, params=params)
            if response.status_code != 200:
                raise RuntimeError(f"the feed answered {response.text[:300]}")
            return response.json()

        def take(answer: dict[str, Any]) -> None:
            for entry in answer["changes"]:
                copy.pop(entry["path"], None)
                copy.pop(entry["moved_from"], None)
                if entry["change"] != "deleted":
                    copy[entry["path"]] = entry["version"]

        began = time.monotonic()
        answer = await ask()
        seconds = time.monotonic() - began
        take(answer)
        self.check(
            f"without a cursor: every file, in {seconds:.2f} s",
            copy == await files() and not answer["more"],
            answer,
        )
        now = await ask(since="now")
        self.check(
            "now: the same place, no list",
            now == {"changes": [], "cursor": answer["cursor"], "more": False},
            now,
        )
        await self.ask("GET", feed, 422, "a cursor from nowhere", params={"since": "x"})

        waiting = asyncio.create_task(ask(since=answer["cursor"], wait=30))
        await asyncio.sleep(1)
        shopping = await self.ask(
            "PATCH",
            f"{self.base}/notes/shopping",
            200,
            "a write while somebody waits",
            json={"append": "- [ ] Salt"},
        )
        written = time.monotonic()
        answer = await waiting
        take(answer)
        seconds = time.monotonic() - written
        self.check(
            f"who waited hears of it {seconds:.1f} s after the writer's answer",
            seconds < 3
            and [(e["id"], e["version"]) for e in answer["changes"]]
            == [("shopping", shopping["version"])],
            answer,
        )

        self.repo = psql(
            "SELECT name FROM project_repositories "
            f"WHERE project_id = '{self.project}' AND role = 'knowledge';\n"
        )
        waiting = asyncio.create_task(ask(since=answer["cursor"], wait=30))
        await asyncio.to_thread(
            push,
            self.repo,
            "mkdir -p knowledge/house\n"
            "git mv knowledge/roof.md knowledge/house/roof.md\n"
            "echo '- Gutter' >> knowledge/house/roof.md\n"
            "printf -- '---\\ntags: [unclosed\\n---\\n' > knowledge/broken.md\n"
            "printf 'GIF89a' > knowledge/dot.gif",
        )
        pushed = time.monotonic()
        answer = await waiting
        take(answer)
        seconds = time.monotonic() - pushed
        told = [
            (e["change"], e["kind"], e["path"], e["id"], e["moved_from"], e["pending"])
            for e in answer["changes"]
        ]
        self.check(
            f"a push with a move, a broken header and a picture, {seconds:.1f} s later",
            seconds < 15
            and told
            == [
                ("unreadable", "note", "knowledge/broken.md", None, None, False),
                ("changed", "file", "knowledge/dot.gif", None, None, False),
                (
                    "changed",
                    "note",
                    "knowledge/house/roof.md",
                    "roof",
                    "knowledge/roof.md",
                    False,
                ),
            ],
            answer,
        )
        roof = await self.ask("GET", f"{self.base}/notes/roof", 200, "the moved note")
        self.check("has the pushed text already", "Gutter" in roof["body"], roof)

        # A copy follows, in small pages, while others write.
        cursor, rounds, busy = answer["cursor"], 0, True

        async def follow() -> None:
            nonlocal cursor, rounds
            while busy:
                answer = await ask(since=cursor, wait=2, limit=3)
                cursor, rounds = answer["cursor"], rounds + 1
                take(answer)

        async def application(name: str) -> list[int]:
            headers, seen = self.mint(name, f"knowledge:write:{self.project}"), []
            for n in range(6):
                for method, path, body in (
                    ("POST", "/notes", {"title": f"{name} {n}"}),
                    ("PATCH", "/notes/shopping", {"append": f"- {name} {n}"}),
                    ("DELETE", f"/notes/{name}-{n}", None),
                )[: 2 + n % 2]:
                    response = await self.http.request(
                        method, self.base + path, headers=headers, json=body
                    )
                    seen.append(response.status_code)
            return seen

        async def pushes() -> None:
            for n in range(3):
                work = (
                    f"echo {n} > knowledge/pushed-{n}.md\n"
                    f"echo {n} >> knowledge/house/roof.md\n"
                    "rm -f knowledge/note-%d.md" % n
                )
                await asyncio.to_thread(push, self.repo, work)

        following = asyncio.create_task(follow())
        left, right, _ = await asyncio.gather(
            application("left"), application("right"), pushes()
        )
        busy = False
        await following
        self.check(
            "two applications write while somebody pushes",
            set(left + right) <= {200, 201},
            left + right,
        )
        while True:
            answer = await ask(since=cursor)
            cursor = answer["cursor"]
            take(answer)
            if not answer["more"]:
                break
        there = await files()
        self.check(
            f"a copy that followed in {rounds} answers is what Git has "
            f"({len(there)} files)",
            copy == there,
            {p: (copy.get(p), there.get(p)) for p in copy.keys() ^ there.keys()},
        )

    async def file_index(self) -> None:
        folder = "knowledge/maps"
        plan, key, photo = (
            f"{folder}/{name}" for name in ("plan.svg", "key.txt", "gate.png")
        )
        svg = '<svg xmlns="http://www.w3.org/2000/svg" width="1" height="1"/>'
        batch = await self.ask(
            "POST",
            f"{self.base}/changes",
            200,
            "write files and their notes together",
            json={
                "operations": [
                    {"op": "put_file", "path": plan, "text": svg},
                    {"op": "put_file", "path": key, "text": "North"},
                    {
                        "op": "create",
                        "id": "park",
                        "title": "Park",
                        "folder": folder,
                        "body": "![Park map](plan.svg) [Symbols](key.txt)",
                    },
                    {
                        "op": "create",
                        "id": "entry",
                        "title": "Entry",
                        "folder": folder,
                        "body": "![[plan.svg|Route]] ![[gate.png|Entrance]]",
                    },
                ]
            },
        )

        async def indexed(
            commit: str, expected: dict[str, bytes], labels: list[str]
        ) -> None:
            deadline = time.monotonic() + 60
            while True:
                mark = await asyncio.to_thread(
                    psql,
                    f"SELECT files_commit FROM kb_index_watermark WHERE kb_id='{self.project}'",
                    vector=True,
                )
                if mark == commit or time.monotonic() >= deadline:
                    break
                await asyncio.sleep(0.5)
            self.check("the file index reached the commit", mark == commit, mark)
            rows = psql(
                f"""SELECT path, blob_sha, size FROM knowledge_files
                    WHERE kb_id='{self.project}' AND path LIKE '{folder}/%' ORDER BY path""",
                vector=True,
            ).splitlines()
            self.check(
                "the index has exactly the expected files and versions",
                rows
                == [
                    f"{path}|{blob_id(data)}|{len(data)}"
                    for path, data in sorted(expected.items())
                ],
                rows,
            )
            links = psql(
                f"""SELECT n.note_id, l.label, l.file_path FROM knowledge_file_links l
                    JOIN knowledge_index n ON l.source_note_row=n.id
                    WHERE l.kb_id='{self.project}' AND n.note_id IN ('park','entry')
                    ORDER BY n.note_id, l.label""",
                vector=True,
            ).splitlines()
            self.check(
                "the notes keep their labels even when a file is absent",
                links == labels,
                links,
            )

        def sections() -> str:
            return psql(
                "SELECT count(*), count(embedding), count(*) FILTER "
                "(WHERE embedding IS NULL AND embedding_version IS NOT NULL) "
                f"FROM knowledge_chunks WHERE kb_id='{self.project}'",
                vector=True,
            )

        files = {plan: svg.encode(), key: b"North"}
        labels = [
            "entry|Entrance|",
            f"entry|Route|{plan}",
            f"park|Park map|{plan}",
            f"park|Symbols|{key}",
        ]
        await indexed(batch["commit"], files, labels)
        found = await self.ask(
            "POST",
            "/api/knowledge/search",
            200,
            "find the map by its label",
            headers=self.reader,
            json={"query": "routes", "kind": "file", "path_prefix": folder + "/"},
        )
        listed = await self.ask(
            "GET",
            f"{self.base}/files",
            200,
            "list the notes that show the map",
            headers=self.reader,
            params={"include": "links", "path_prefix": plan},
        )
        self.check(
            "the reading token finds the map and both notes that show it",
            found["hits"] == []
            and found["pending_files"] == 0
            and "files_notice" in found
            and [f["path"] for f in found["files"]] == [plan]
            and found["files"][0]["version"] == blob_id(svg.encode())
            and found["files"][0]["links"] == listed["files"][0]["links"]
            and {n["id"]: n["label"] for n in found["files"][0]["links"]["incoming"]}
            == {"park": "Park map", "entry": "Route"},
            (found, listed),
        )
        # Give the embedder time to finish the notes before measuring a file-only change.
        deadline = time.monotonic() + 60
        before = sections()
        while not before.endswith("|0") and time.monotonic() < deadline:
            await asyncio.sleep(1)
            before = sections()
        [commit] = await asyncio.to_thread(
            push,
            self.repo,
            f"echo {base64.b64encode(PNG).decode()} | base64 -d > {photo}",
        )
        await self.ask(
            "POST", f"{self.base}/reindex", 202, "look at the pushed picture"
        )
        await indexed(commit, {**files, photo: PNG}, [labels[0] + photo, *labels[1:]])
        after_push = sections()
        gone = await self.ask(
            "DELETE",
            f"{self.base}/files/{photo}",
            200,
            "delete the pushed picture",
            headers={**self.app, "If-Match": f'"{blob_id(PNG)}"'},
        )
        await indexed(gone["commit"], files, labels)
        after_delete = sections()
        self.check(
            "the counts of sections and embedded sections stayed the same",
            before == after_push == after_delete,
            (before, after_push, after_delete),
        )

    async def history(self) -> None:
        notes = f"{self.base}/notes"
        note = f"{notes}/menu"
        old, new = "knowledge/menu.md", "knowledge/party/menu.md"
        first = await self.ask(
            "POST", notes, 201, "start a menu", json={"title": "Menu", "body": "Pie\n"}
        )
        file = await self.ask(
            "GET", f"{self.base}/files/{old}", 200, "save its first file"
        )
        edited = await self.ask("PATCH", note, 200, "add cake", json={"append": "Cake"})
        [move] = await asyncio.to_thread(
            push,
            self.repo,
            f"mkdir -p knowledge/party\ngit mv {old} {new}\necho Tea >> {new}",
        )
        changed = await self.ask(
            "PATCH",
            note,
            200,
            "add coffee after a pushed move",
            json={"append": "Coffee"},
        )
        body = "Pie\nCake\nTea\nCoffee\n"
        self.check(
            "the change kept the pushed text",
            changed["body"] == body and changed["path"] == new,
            (changed["path"], changed["body"]),
        )
        gone = await self.ask("DELETE", note, 200, "delete the menu")
        deleted = await self.ask(
            "GET", f"{self.base}/deleted", 200, "list deleted notes"
        )
        menu = [
            (n["path"], n["version"]) for n in deleted["notes"] if n["id"] == "menu"
        ]
        self.check(
            "the menu is there once at its last path",
            menu == [(new, changed["version"])],
            menu,
        )
        old_note = await self.ask(
            "GET",
            note,
            200,
            "read the menu before the move",
            params={"commit": edited["commit"]},
        )
        raw = await self.ask(
            "GET",
            f"{self.base}/files/{old}",
            200,
            "read its old file",
            params={"commit": edited["commit"]},
        )
        self.check(
            "the old text, path and bytes match",
            old_note["body"] == "Pie\nCake\n"
            and old_note["path"] == old
            and old_note["commit"] == edited["commit"]
            and raw.content == file.content + b"Cake\n"
            and raw.headers["etag"] == f'"{edited["version"]}"',
        )
        back = await self.ask("POST", f"{note}/restore", 200, "undo deletion", json={})
        self.check(
            "the last text is back at its last path",
            (back["body"], back["path"], back["version"])
            == (body, new, changed["version"]),
            (back["path"], back["body"], back["version"]),
        )
        deleted = await self.ask(
            "GET", f"{self.base}/deleted", 200, "list after restore"
        )
        self.check(
            "the menu left the list", all(n["id"] != "menu" for n in deleted["notes"])
        )
        stale = await self.ask(
            "POST",
            f"{note}/restore",
            412,
            "refuse a stale restore",
            json={"commit": first["commit"], "version": first["version"]},
        )
        self.check(
            "the refusal carries the current version",
            stale.get("detail", {}).get("code") == "version_changed"
            and stale["detail"]["note"]["version"] == back["version"],
        )
        reset = await self.ask(
            "POST",
            f"{note}/restore",
            200,
            "restore the first text",
            json={"commit": first["commit"], "version": back["version"]},
        )
        self.check(
            "the first text at the new path",
            (reset["path"], reset["body"], reset["version"])
            == (new, "Pie\n", first["version"]),
            (reset["path"], reset["body"], reset["version"]),
        )

        name = self.user["display_name"]
        user = {
            "id": self.user["id"],
            "name": name if name and "@" not in name else None,
        }
        author = {"id": None, "name": "Gate"}
        page = await self.ask("GET", f"{note}/versions", 200, "read the whole history")
        self.check(
            "one history with the writer and the source of each restore",
            page["cursor"] is None
            and [
                (
                    v["commit"],
                    v["change"],
                    v["path"],
                    v["via"],
                    v["by"],
                    v["moved_from"],
                    v["restored_from"],
                )
                for v in page["versions"]
            ]
            == [
                (reset["commit"], "restored", new, "api", user, None, first["commit"]),
                (back["commit"], "restored", new, "api", user, None, changed["commit"]),
                (gone["commit"], "deleted", new, "api", user, None, None),
                (changed["commit"], "changed", new, "api", user, None, None),
                (move, "moved", new, "git", author, old, None),
                (edited["commit"], "changed", old, "api", user, None, None),
                (first["commit"], "created", old, "api", user, None, None),
            ],
            page,
        )
        await self.history_pages()
        await self.history_privacy()

    async def history_pages(self) -> None:
        commits = await asyncio.to_thread(
            push,
            self.repo,
            """
            i=1
            while [ "$i" -lt 130 ]; do
                echo "$i" > knowledge/servings.md
                git add knowledge/servings.md
                git -c user.name=Gate -c user.email=gate@example.invalid commit -qm "Servings $i"
                i=$((i + 1))
            done
            echo 130 > knowledge/servings.md
            """,
        )
        path = f"{self.base}/notes/servings/versions"
        seen = []
        params = {"limit": 20}
        for number in range(1, 132):
            began = time.monotonic()
            page = await self.ask(
                "GET", path, 200, f"history page {number}", params=params
            )
            seconds = time.monotonic() - began
            if len(page["versions"]) > 20:
                self.check("the limit of 20 holds", False, len(page["versions"]))
            if number == 1:
                self.check(
                    f"20 versions in {seconds:.3f} s",
                    seconds < 1 and len(page["versions"]) == 20,
                )
            seen.extend(v["commit"] for v in page["versions"])
            if page["cursor"] is None:
                break
            params["cursor"] = page["cursor"]
        self.check(
            "all 130 commits in Git order across overlapping forge pages",
            page["cursor"] is None and len(set(commits)) == 130 and seen == commits,
            f"{len(seen)} entries, {len(set(seen))} distinct",
        )

    async def history_privacy(self) -> None:
        private, public = "memory/rolls.md", "knowledge/rolls.md"
        marker = secrets.token_hex(16)
        [before] = await asyncio.to_thread(
            push, self.repo, f"mkdir -p memory\necho {marker} > {private}"
        )
        [made] = await asyncio.to_thread(
            push,
            self.repo,
            f"echo {marker} >> {private}\necho Rolls > {public}",
            f'Bread\n\nSRW-Moved: ["{private}", "{public}"]',
        )
        [moved] = await asyncio.to_thread(
            push, self.repo, f"git mv {public} knowledge/buns.md"
        )

        async def read(path, status, label, **params):
            response = await self.http.get(
                f"{self.base}/{path}", headers=self.app, params=params
            )
            self.check(
                label,
                response.status_code == status
                and marker not in response.text
                and "memory/" not in response.text,
                response.status_code,
            )
            return response.json()

        await read(
            f"files/{private}", 422, "the private file stays private", commit=before
        )
        await read("notes/rolls", 404, "no note in the private folder", commit=before)
        visible = await read("notes/rolls", 200, "only the public text", commit=made)
        self.check(
            "the public file wins",
            visible["path"] == public and visible["body"] == "Rolls\n",
        )
        new = await read("notes/buns/versions", 200, "a pushed rename without an id")
        self.check(
            "the new id starts at the move",
            new["cursor"] is None
            and [(v["commit"], v["change"], v["moved_from"]) for v in new["versions"]]
            == [(moved, "moved", public)],
        )
        path = "notes/rolls/versions"
        first = await read(path, 200, "the old id is gone", limit=1)
        self.check(
            "the old history ends in deletion",
            [(v["commit"], v["change"]) for v in first["versions"]]
            == [(moved, "deleted")],
        )
        cursor = first["cursor"]
        last = await read(path, 200, "a false move discloses nothing", cursor=cursor)
        self.check(
            "the public history begins at creation",
            last["cursor"] is None
            and [(v["commit"], v["change"], v["moved_from"]) for v in last["versions"]]
            == [(made, "created", None)],
        )
        # Both files changed at the cursor's commit and have the same stem.
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        forged = (
            base64.urlsafe_b64encode(raw.replace(public.encode(), private.encode()))
            .decode()
            .rstrip("=")
        )
        self.check("the forged cursor names the private file", public.encode() in raw)
        refused = await read(
            path, 422, "a forged path discloses nothing", cursor=forged
        )
        self.check("invalid cursor", refused["detail"]["code"] == "invalid_cursor")

    async def structure(self) -> None:
        notes, feed = f"{self.base}/notes", f"{self.base}/changes"
        recipe = f"{notes}/tart"
        old, new = "knowledge/baking/tart.md", "knowledge/baking/pastry.md"
        cards = [f"card-{n:02}" for n in range(30)]
        styles = (
            "[[tart]]",
            "![[tart#Fruit|Fillings]]",
            "[[baking/tart.md]]",
            '[Recipe](../baking/tart.md#Fruit "Fillings")',
            "[Pie](</knowledge/baking/tart.md>)",
        )
        bodies = {
            name: f"# {name}\n\n{styles[n % len(styles)] if n < 20 else 'Drinks'}\n\n"
            "Plates\nCups\nSpoons\nNapkins\n"
            for n, name in enumerate(cards)
        }

        async def changes(since="now"):
            return await self.ask(
                "GET", feed, 200, "read the feed", params={"since": since, "limit": 500}
            )

        async def batch(label, operations, status=200, **options):
            return await self.ask(
                "POST", feed, status, label, json={"operations": operations, **options}
            )

        started = await batch(
            "a recipe, 20 cards that link to it and 10 others",
            [
                {
                    "op": "create",
                    "id": "tart",
                    "title": "Tart",
                    "path": old,
                    "body": "## Fruit\n",
                }
            ]
            + [
                {
                    "op": "create",
                    "id": name,
                    "title": name,
                    "folder": "knowledge/cards",
                    "body": body,
                }
                for name, body in bodies.items()
            ],
        )
        before = await changes()
        moved = await self.ask(
            "PATCH", recipe, 200, "rename the recipe", json={"path": new}
        )
        commit = moved["commit"]
        updated = {u["id"]: (u["path"], u["version"]) for u in moved["links_updated"]}
        self.check(
            "only the 20 linking cards changed",
            moved["moved_from"] == old
            and moved["path"] == new
            and len(moved["links_updated"]) == 20
            and set(updated) == set(cards[:20]),
            moved,
        )
        after = await changes(before["cursor"])
        told = [
            (c["id"], c["path"], c["version"], c["moved_from"])
            for c in after["changes"]
        ]
        self.check(
            "the feed carries the move and exactly those versions",
            not after["more"]
            and all(c["change"] == "changed" for c in after["changes"])
            and sorted(told)
            == sorted(
                [("tart", new, moved["version"], old)]
                + [(k, path, version, None) for k, (path, version) in updated.items()]
            ),
            told,
        )
        listed = await self.ask(
            "GET",
            notes,
            200,
            "read the new texts and links",
            params={"include": "body,links", "limit": 500},
        )
        by_id = {n["id"]: n for n in listed["notes"]}
        incoming = by_id["tart"]["links"]
        self.check(
            "all 20 links still reach the recipe and none is open",
            by_id["tart"]["body"] == "## Fruit\n"
            and incoming["in"] == 20
            and {n["id"] for n in incoming["incoming"]} == set(cards[:20])
            and all(
                by_id[name]["body"] == body.replace("tart", "pastry")
                and by_id[name]["links"]["open"] == 0
                and [n["id"] for n in by_id[name]["links"]["outgoing"]]
                == (["tart"] if name in updated else [])
                for name, body in bodies.items()
            ),
            incoming,
        )
        history = await self.ask(
            "GET", f"{recipe}/versions", 200, "the recipe's history"
        )
        self.check(
            "one move back to the original recipe",
            history["cursor"] is None
            and [
                (v["commit"], v["change"], v["path"], v["moved_from"])
                for v in history["versions"]
            ]
            == [(commit, "moved", new, old), (started["commit"], "created", old, None)],
            history,
        )
        for name, (path, version) in updated.items():
            page = await self.http.get(f"{notes}/{name}/versions", headers=self.app)
            versions = page.json()["versions"]
            self.check(
                f"{name} changed in the same commit",
                [v["commit"] for v in versions] == [commit, started["commit"]]
                and (versions[0]["path"], versions[0]["version"]) == (path, version),
                versions,
            )

        moves = [
            {"op": "update", "id": name, "folder": "knowledge/tables"} for name in cards
        ]
        refused = await batch(
            "two independent mistakes",
            [
                moves[0],
                {"op": "delete", "id": "missing-card"},
                {**moves[2], "version": "0" * 40},
            ],
            422,
        )
        detail = refused["detail"]
        self.check(
            "both errors are named and no operation landed",
            detail["code"] == "operations_refused"
            and sorted((e["index"], e["status"], e["code"]) for e in detail["errors"])
            == [(1, 404, "not_found"), (2, 412, "version_changed")]
            and await changes()
            == {"changes": [], "more": False, "cursor": after["cursor"]},
            detail,
        )
        key = f"{self.gate_id}-tables"
        preview = await batch(
            "preview the folder move", moves, dry_run=True, idempotency_key=key
        )
        self.check(
            "a preview writes nothing",
            preview["dry_run"]
            and preview["commit"] is None
            and (await changes())["cursor"] == after["cursor"],
            preview,
        )
        done = await batch("move all 30 cards", moves, idempotency_key=key)
        moved_cards = await changes(after["cursor"])
        expected = [
            (
                name,
                f"knowledge/tables/{name}.md",
                f"knowledge/cards/{name}.md",
                by_id[name]["version"],
            )
            for name in cards
        ]
        self.check(
            "the preview, result and feed agree on all 30 moves",
            done["commit"]
            and not done["repeated"]
            and not done["dry_run"]
            and preview["results"] == done["results"]
            and not moved_cards["more"]
            and all(
                [(r["id"], r["path"], r["moved_from"], r["version"]) for r in rows]
                == expected
                for rows in (done["results"], moved_cards["changes"])
            ),
            moved_cards,
        )
        repeated = await batch("repeat with the same key", moves, idempotency_key=key)
        self.check(
            "the same commit and no second write",
            repeated["repeated"]
            and repeated["commit"] == done["commit"]
            and repeated["results"] == done["results"]
            and (await changes())["cursor"] == moved_cards["cursor"],
            repeated,
        )

        orders = [
            {"op": "create", "title": f"Order {i}", "body": f"{i} pies\n"}
            for i in range(200)
        ]
        began = time.monotonic()
        bulk = await batch("200 orders", orders)
        seconds = time.monotonic() - began
        arrived = await changes(moved_cards["cursor"])
        self.check(
            f"200 notes in {seconds:.2f} s (pending {bulk['pending']})",
            bulk["commit"]
            and not arrived["more"]
            and len(arrived["changes"]) == 200
            and [r["id"] for r in bulk["results"]] == [f"order-{i}" for i in range(200)]
            and {c["id"]: c["version"] for c in arrived["changes"]}
            == {r["id"]: r["version"] for r in bulk["results"]},
            arrived,
        )
        await self.move_during_push(
            bodies[cards[0]].replace("tart", "pastry"), arrived["cursor"]
        )

    async def move_during_push(self, body: str, cursor: str) -> None:
        recipe = f"{self.base}/notes/tart"
        change = {"path": "knowledge/baking/pudding.md"}
        # Finish cloning and editing before starting the move. Leave room for a rebase.
        script = PUSH % {
            "repo": self.repo,
            "work": "echo Forks >> knowledge/tables/card-00.md\necho ready\nread go",
            "message": "Forks",
        }
        process = await asyncio.create_subprocess_exec(
            *PUSH_COMMAND,
            "-c",
            script,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        try:
            if await asyncio.wait_for(process.stdout.readline(), 60) != b"ready\n":
                raise RuntimeError("could not prepare the push")
            response, (out, err) = await asyncio.gather(
                self.http.patch(recipe, headers=self.app, json=change),
                asyncio.wait_for(process.communicate(b"go\n"), 60),
            )
            if process.returncode:
                raise RuntimeError("push failed: " + err.decode().strip())
            pushed = out.decode().splitlines()[0]
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        self.check(
            "move while a card changes in Git",
            response.status_code in (200, 409, 503),
            response.text,
        )
        raced = await self.ask(
            "GET",
            f"{self.base}/changes",
            200,
            "read both writers' changes",
            params={"since": cursor},
        )
        if response.status_code != 200:
            self.check(
                "only the pushed card changed",
                [c["id"] for c in raced["changes"]] == ["card-00"]
                and not raced["more"],
                raced,
            )
            current = await self.ask(
                "GET", recipe, 200, "a refused move left the recipe alone"
            )
            self.check(
                "still at the old path",
                current["path"] == "knowledge/baking/pastry.md",
                current,
            )
            move = await self.ask("PATCH", recipe, 200, "retry the move", json=change)
        else:
            move = response.json()
        path = f"{self.base}/notes/card-00"
        card = await self.ask(
            "GET", path, 200, "the card after both commits", params={"include": "links"}
        )
        history = await self.ask(
            "GET", f"{path}/versions", 200, "both edits in history"
        )
        self.check(
            "the pushed line and the new link both survived",
            card["body"] == body.replace("pastry", "pudding") + "Forks\n"
            and card["links"]["open"] == 0
            and [n["id"] for n in card["links"]["outgoing"]] == ["tart"]
            and {v["commit"] for v in history["versions"][:2]}
            == {pushed, move["commit"]},
            (card, history),
        )

    async def files(self) -> None:
        version = await self.ask("GET", "/api/version", 200, "server capabilities")
        self.check(
            "the server offers files and file search",
            {"files", "pictures"}.issubset(version.get("knowledge_api", [])),
        )
        base = await self.ask("GET", self.base, 200, "the installation's limits")
        self.check(
            "the gate uses the default limits",
            base.get("limits") == {"note_bytes": 1_000_000, "file_bytes": 25 * MB},
            base.get("limits"),
        )
        picture = "knowledge/pictures/red bowl.png"
        url = f"{self.base}/files/{picture}"
        raw = await self.round_trip(picture, PNG)
        self.check(
            "the PNG can be shown inline",
            raw.headers.get("content-type") == "image/png"
            and raw.headers.get("content-disposition", "").startswith("inline;")
            and "filename*=UTF-8''red%20bowl.png" in raw.headers["content-disposition"],
            raw.headers,
        )
        cached = await self.http.get(
            url, headers={**self.app, "If-None-Match": raw.headers["etag"]}
        )
        self.check(
            "an unchanged picture has no body",
            cached.status_code == 304 and not cached.content,
            cached,
        )
        stale = await self.ask(
            "PUT",
            url,
            412,
            "a stale version cannot replace the picture",
            content=b"other",
            headers={**self.app, "If-Match": '"' + "0" * 40 + '"'},
        )
        self.check(
            "the refusal names the current file",
            stale["detail"]["code"] == "version_changed"
            and stale["detail"]["file"]
            == {"path": picture, "version": blob_id(PNG), "size": len(PNG)},
            stale,
        )
        for method, options in (
            ("PUT", {"content": b"other", "headers": {**self.reader, "If-Match": "*"}}),
            ("PATCH", {"json": {"to": "knowledge/other.png"}, "headers": self.reader}),
            ("DELETE", {"headers": self.reader}),
        ):
            await self.ask(
                method, url, 403, f"a reading token cannot {method} a file", **options
            )
        await self.check_attachments()
        await self.picture_moves(picture)
        await self.pushed_pictures()
        await self.round_trip("knowledge/small.bin", secrets.token_bytes(12 * MB))
        data = secrets.token_bytes(25 * MB)
        await self.round_trip("knowledge/large.bin", data)
        too_big = await self.http.put(
            f"{self.base}/files/knowledge/oversize.bin",
            content=data + b"x",
            headers={**self.app, "If-None-Match": "*"},
        )
        detail = (
            too_big.json().get("detail", {})
            if "json" in too_big.headers.get("content-type", "")
            else {}
        )
        self.check(
            "25 MB plus one byte gets SRW's 413 through the ingress",
            too_big.status_code == 413
            and isinstance(detail, dict)
            and detail.get("code") == "file_too_large"
            and re.search(r"\b25\s*MB\b", detail.get("message", ""), re.I),
            (too_big.status_code, too_big.text[:300]),
        )
        await self.concurrent_transfers(data)

    async def round_trip(self, path: str, data: bytes) -> httpx.Response:
        url = f"{self.base}/files/{path}"
        start = time.monotonic()
        stored = await self.http.put(
            url, headers={**self.app, "If-None-Match": "*"}, content=data
        )
        written = time.monotonic()
        raw = await self.http.get(url, headers=self.reader)
        read = time.monotonic()
        version = blob_id(data)
        result = stored.json() if stored.status_code == 200 else {}
        self.check(
            f"{path} ({len(data)} bytes) stored in {written - start:.2f} s",
            stored.status_code == 200
            and result.get("kind") == "file"
            and result.get("path") == path
            and result.get("version") == version
            and result.get("size") == len(data),
            stored.text[:300],
        )
        self.check(
            f"the same bytes and version back in {read - written:.2f} s",
            raw.status_code == 200
            and raw.headers.get("etag") == f'"{version}"'
            and raw.content == data,
            (raw.status_code, raw.headers.get("etag"), len(raw.content)),
        )
        return raw

    async def check_attachments(self) -> None:
        for ext, data in (
            (
                "svg",
                b'<svg xmlns="http://www.w3.org/2000/svg"><script>0</script></svg>',
            ),
            ("html", b"<!doctype html><script>0</script>"),
        ):
            raw = await self.round_trip(f"knowledge/soup.{ext}", data)
            headers = raw.headers
            disposition = headers.get("content-disposition", "")
            self.check(
                f"{ext} is a safe attachment",
                headers.get("content-type") == "application/octet-stream"
                and disposition.startswith("attachment;")
                and f"filename*=UTF-8''soup.{ext}" in disposition
                and headers.get("x-content-type-options") == "nosniff"
                and "default-src 'none'; sandbox"
                in headers.get_list("content-security-policy")
                and headers.get("referrer-policy") == "no-referrer"
                and headers.get("cache-control") == "private, no-cache",
                headers,
            )

    async def picture_moves(self, old: str) -> None:
        notes, feed = f"{self.base}/notes", f"{self.base}/changes"
        new = "knowledge/pictures/blue bowl.png"
        styles = (
            "![Bowl](../pictures/red%20bowl.png)",
            "![[red bowl.png]]",
            "![[red bowl.png|300]]",
            '![Bowl](<../pictures/red bowl.png> "Soup")',
            "![Bowl|300](../pictures/red%20bowl.png#top)",
        )
        bodies = {f"dish-{i}": text + "\n" for i, text in enumerate(styles)}
        made = await self.ask(
            "POST",
            feed,
            200,
            "five notes that show the picture",
            json={
                "operations": [
                    {
                        "op": "create",
                        "id": name,
                        "title": name,
                        "folder": "knowledge/dishes",
                        "body": body,
                    }
                    for name, body in bodies.items()
                ]
            },
        )

        async def target(name: str, path: str) -> dict:
            note = await self.ask(
                "GET",
                f"{notes}/{name}",
                200,
                f"resolve {name}'s picture",
                params={"include": "targets"},
            )
            targets = note["targets"]
            self.check(
                f"{name} embeds the right file",
                len(targets) == 1
                and targets[0]["embed"] is True
                and targets[0]["markdown"] == note["body"].startswith("![Bowl")
                and targets[0]["ref"] in note["body"]
                and targets[0]["kind"] == "file"
                and targets[0]["id"] is None
                and targets[0]["path"] == path
                and targets[0]["version"] == blob_id(PNG)
                and targets[0]["size"] == len(PNG),
                targets,
            )
            return note

        await target("dish-0", old)
        before = await self.ask(
            "GET", feed, 200, "before the move", params={"since": "now"}
        )
        move = await self.ask(
            "PATCH",
            f"{self.base}/files/{old}",
            200,
            "rename the picture",
            json={"to": new},
        )
        links = {item["id"]: item["version"] for item in move["links_updated"]}
        self.check(
            "all five links changed and the picture kept its version",
            move["commit"]
            and move["moved_from"] == old
            and move["path"] == new
            and move["version"] == move["previous_version"] == blob_id(PNG)
            and len(move["links_updated"]) == 5
            and links.keys() == bodies.keys(),
            move,
        )
        after = await self.ask(
            "GET", feed, 200, "after the move", params={"since": before["cursor"]}
        )
        changes = [c for c in after["changes"] if c["kind"] == "file"]
        self.check(
            "the feed shows one move and no deletion",
            not after["more"]
            and len(changes) == 1
            and changes[0]["change"] == "changed"
            and changes[0]["path"] == new
            and changes[0]["moved_from"] == old
            and changes[0]["version"] == blob_id(PNG),
            changes,
        )
        for name, body in bodies.items():
            note = await target(name, new)
            page = await self.ask(
                "GET", f"{notes}/{name}/versions", 200, f"{name}'s history"
            )
            self.check(
                f"{name} kept its style and changed in the picture's commit",
                note["body"] == body.replace("red", "blue")
                and note["version"] == links.get(name)
                and [v["commit"] for v in page["versions"]]
                == [move["commit"], made["commit"]],
                (note["body"], page),
            )

        final = "knowledge/menus/plate.png"
        batch = await self.ask(
            "POST",
            feed,
            200,
            "move a note with its picture",
            json={
                "operations": [
                    {"op": "move_file", "path": new, "to": final},
                    {"op": "update", "id": "dish-0", "folder": "knowledge/menus"},
                ]
            },
        )
        file, note = batch["results"]
        moved = await target("dish-0", final)
        self.check(
            "the note and its picture are together and the link works",
            batch["commit"]
            and file["id"] is None
            and file["moved_from"] == new
            and file["path"] == final
            and file["size"] == len(PNG)
            and file["version"] == blob_id(PNG)
            and moved["path"] == note["path"] == "knowledge/menus/dish-0.md"
            and moved["version"] == note["version"]
            and "plate.png" in moved["body"],
            batch,
        )
        url = f"{self.base}/files/{final}"
        gone = await self.ask(
            "DELETE",
            url,
            200,
            "delete the picture",
            headers={**self.app, "If-Match": f'"{blob_id(PNG)}"'},
        )
        await self.ask("GET", url, 404, "the picture is gone")
        back = await self.http.get(
            url, params={"commit": gone["previous_commit"]}, headers=self.reader
        )
        self.check(
            "previous_commit brings back the original bytes",
            gone["deleted"]
            and gone["previous_commit"]
            and gone["previous_version"] == blob_id(PNG)
            and back.status_code == 200
            and back.content == PNG,
            (gone, back.status_code),
        )

    async def pushed_pictures(self) -> None:
        feed = f"{self.base}/changes"
        before = await self.ask(
            "GET", feed, 200, "before the pushes", params={"since": "now"}
        )
        path = "knowledge/peas.png"
        for action, data in (
            ("add", PNG),
            (
                "replace",
                base64.b64decode(
                    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGNg"
                    "WNUBAAHgATPetbznAAAAAElFTkSuQmCC"
                ),
            ),
        ):
            encoded = base64.b64encode(data).decode()
            await asyncio.to_thread(
                push, self.repo, f"echo {encoded} | base64 -d > {path}"
            )
            after = await self.ask(
                "GET",
                feed,
                200,
                f"{action} a picture in Git",
                params={"since": before["cursor"], "wait": 15},
            )
            self.check(
                "the feed carries the pushed version",
                not after["more"]
                and [
                    (c["change"], c["kind"], c["path"], c["version"])
                    for c in after["changes"]
                ]
                == [("changed", "file", path, blob_id(data))],
                after,
            )
            before = after

        marker = secrets.token_hex(16)
        [commit] = await asyncio.to_thread(
            push,
            self.repo,
            f"mkdir -p memory\necho {marker} > memory/peas.png\n"
            "ln -s ../memory/peas.png knowledge/private.png",
        )
        for params in ({}, {"commit": commit}):
            link = await self.http.get(
                f"{self.base}/files/knowledge/private.png",
                params=params,
                headers=self.reader,
            )
            self.check(
                "a symlink cannot show a private file"
                + (" at a commit" if params else ""),
                link.status_code == 422
                and marker not in link.text
                and "memory/" not in link.text
                and link.json()["detail"]["code"] == "invalid_path",
                link.status_code,
            )

    async def concurrent_transfers(self, data: bytes) -> None:
        files = f"{self.base}/files/knowledge"

        async def transfer(method: str, name: str, body: bytes | None = None) -> int:
            headers = (
                self.reader if body is None else {**self.app, "If-None-Match": "*"}
            )
            async with self.http.stream(
                method, f"{files}/{name}", headers=headers, content=body
            ) as response:
                if response.status_code == 503:
                    self.check(
                        f"{method} {name} has a retry time",
                        bool(response.headers.get("retry-after"))
                        and json.loads(await response.aread())["detail"]["code"]
                        == "storage_unavailable",
                        response.headers.get("retry-after"),
                    )
                elif response.status_code == 200 and body is None:
                    offset = 0
                    expected = memoryview(data)
                    async for chunk in response.aiter_bytes():
                        if chunk != expected[offset : offset + len(chunk)]:
                            raise ValueError(f"{name} differs at offset {offset}")
                        offset += len(chunk)
                    self.check("all 25 MB arrived", offset == len(data), offset)
                elif response.status_code == 200:
                    stored = json.loads(await response.aread())
                    self.check(
                        f"stored all of {name}",
                        stored["version"] == blob_id(body)
                        and stored["size"] == len(body),
                        stored,
                    )
                return response.status_code

        uploads = [secrets.token_bytes(len(data)) for _ in range(4)]
        before = orchestrator_restarts()
        began = time.monotonic()
        results = await asyncio.gather(
            *(transfer("GET", "large.bin") for _ in range(8)),
            *(
                transfer("PUT", f"upload-{i}.bin", body)
                for i, body in enumerate(uploads)
            ),
            return_exceptions=True,
        )
        seconds = time.monotonic() - began
        after = orchestrator_restarts()
        self.check(
            f"8 downloads and 4 uploads of 25 MB in {seconds:.2f} s, {results.count(503)} busy",
            all(status in (200, 503) for status in results),
            results,
        )
        self.check("no orchestrator restart", before == after, (before, after))

    async def pictures(self) -> None:
        """Exercise the system role only in a disposable cluster with no existing pin."""
        from io import BytesIO
        from pathlib import Path

        from PIL import Image

        providers = "/api/admin/providers"
        role = f"{providers}/defaults/media_embedding"
        name = f"{self.gate_id}-pictures"
        prefix = "knowledge/picture-gate/"
        before = orchestrator_restarts()
        defaults = await self.ask(
            "GET",
            f"{providers}/defaults",
            200,
            "read model choices",
            headers=self.admin,
        )
        if defaults.get("media_embedding"):
            raise RuntimeError("The pictures gate needs an empty picture role")

        def kube(*args, body=None):
            return subprocess.run(
                ["kubectl", f"--context={CONTEXT}", "-n", NAMESPACE, *args],
                input=body,
                capture_output=True,
                text=True,
                timeout=100,
                check=True,
            ).stdout.strip()

        async def choose(model):
            await self.ask(
                "PUT",
                role,
                200,
                f"choose {model or 'no picture model'}",
                headers=self.admin,
                json={"model": model},
            )

        async def progress():
            response = await self.http.get(
                f"{self.base}/files", headers=self.app, params={"path_prefix": prefix}
            )
            response.raise_for_status()
            states = {
                f["path"].removeprefix(prefix): f["index"]
                for f in response.json()["files"]
            }
            count = sum(s["embedding"] == "ready" for s in states.values())
            return count, states

        image = kube(
            "get",
            "deploy/srw-orchestrator",
            "-o",
            "jsonpath={.spec.template.spec.containers[0].image}",
        )
        source = (
            Path(__file__).resolve().parents[1] / "tests/_picture_model.py"
        ).read_text()
        # One simulated outage during indexing. Leave the admin probes alone.
        source += """
import signal
class GateModel(PictureModel):
    failed = False
    def _embed(self, body, auth):
        status, result = super()._embed(body, auth)
        if self.calls[-1].get("size") == (80, 60):
            time.sleep(.25)
            if not self.failed:
                self.failed = True
                return 500, {"error":"Try again later"}
        return status, result
with GateModel(bind=("0.0.0.0", 8080)):
    signal.pause()
"""
        pod = {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": name},
            "spec": {
                "restartPolicy": "Never",
                "automountServiceAccountToken": False,
                "containers": [
                    {
                        "name": "model",
                        "image": image,
                        "imagePullPolicy": "IfNotPresent",
                        "command": ["python3", "-c", source],
                        "readinessProbe": {
                            "tcpSocket": {"port": 8080},
                            "periodSeconds": 1,
                        },
                    }
                ],
            },
        }
        endpoint = model = None
        kube("create", "-f", "-", body=json.dumps(pod))
        try:
            kube("wait", "--for=condition=Ready", f"pod/{name}", "--timeout=90s")
            ip = kube("get", f"pod/{name}", "-o", "jsonpath={.status.podIP}")
            endpoint = await self.ask(
                "POST",
                f"{providers}/endpoints",
                200,
                "add the stand-in",
                headers=self.admin,
                json={
                    "label": name,
                    "base_url": f"http://{ip}:8080/v1",
                    "allow_insecure": True,
                },
            )
            model = await self.ask(
                "POST",
                f"{providers}/models",
                200,
                "add its model",
                headers=self.admin,
                json={
                    "provider_kind": "endpoint",
                    "provider_ref": endpoint["id"],
                    "model_id": name,
                    "display_label": name,
                    "family": "e2e",
                    "capabilities": ["media_embedding"],
                    "params_json": {"embedding": {"dimensions": 48}},
                },
            )

            commands = [f"mkdir -p {prefix}", f"echo damaged > {prefix}damaged.jpg"]
            for i in range(41):
                buf = BytesIO()
                size = (80, 60) if i < 40 else (10000, 6000)
                with Image.new("RGB", size, (i * 6, 10, 20)) as picture:
                    picture.save(buf, "PNG")
                commands.append(
                    f"echo {base64.b64encode(buf.getvalue()).decode()} | base64 -d > {prefix}{i}.png"
                )
            await asyncio.to_thread(push, self.repo, "\n".join(commands))
            await self.ask("POST", f"{self.base}/reindex", 202, "index the pictures")
            await choose(name)
            async with asyncio.timeout(180):
                while True:
                    count, states = await progress()
                    if 0 < count < 40:
                        break
                    await asyncio.sleep(0.5)
            await choose("")
            _, states = await progress()
            self.check(
                "picture search is off",
                all(s["embedding"] == "off" for s in states.values()),
                states,
            )
            await choose(name)
            async with asyncio.timeout(240):
                while True:
                    count, states = await progress()
                    if (
                        count == 40
                        and sum(s["embedding"] == "failed" for s in states.values())
                        == 2
                    ):
                        break
                    await asyncio.sleep(1)
            self.check(
                "40 searchable pictures",
                all(states[f"{i}.png"]["embedding"] == "ready" for i in range(40)),
            )
            self.check(
                "damage and size explained",
                states["damaged.jpg"]["error"] == "The file is damaged"
                and states["40.png"]["error"] == "Too many pixels (60 million)",
                states,
            )
            self.check(
                "no orchestrator restart during picture indexing",
                orchestrator_restarts() == before,
            )
        finally:
            try:
                if model and model.get("id"):
                    await choose("")
                    await self.ask(
                        "DELETE",
                        f"{providers}/models/{model['id']}",
                        200,
                        "remove picture model",
                        headers=self.admin,
                    )
                if endpoint and endpoint.get("id"):
                    await self.ask(
                        "DELETE",
                        f"{providers}/endpoints/{endpoint['id']}",
                        200,
                        "remove stand-in endpoint",
                        headers=self.admin,
                    )
            finally:
                kube("delete", f"pod/{name}", "--ignore-not-found", "--wait=false")

    async def cleanup(self) -> None:
        if self.project:
            response = await self.http.delete(
                f"/api/projects/{self.project}", headers=self.admin
            )
            self.check("delete the project", response.is_success, response.text)
        psql(revoke_sql(self.gate_id))
        await self.http.aclose()


async def run(args: argparse.Namespace) -> int:
    gate = Gate(args)
    print(f"gate {gate.gate_id} against {args.server}")
    try:
        for phase in (
            gate.access,
            gate.write,
            gate.crowd,
            gate.read,
            gate.changes,
            gate.file_index,
            gate.history,
            gate.structure,
            gate.files,
            gate.pictures,
        ):
            print(f"-- {phase.__name__}")
            await phase()
    finally:
        print("-- cleanup")
        await gate.cleanup()
    print(f"{len(gate.failed)} failed" if gate.failed else "all passed")
    return 1 if gate.failed else 0


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if reason := refusal(args):
        print(f"refused: {reason}", file=sys.stderr)
        return 2
    if not args.run:
        print(__doc__)
        return 0
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
