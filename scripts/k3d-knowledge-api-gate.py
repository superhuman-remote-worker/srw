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
  cleanup   delete the project; revoke the tokens

  .venv/bin/python scripts/k3d-knowledge-api-gate.py             # the plan
  .venv/bin/python scripts/k3d-knowledge-api-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import re
import secrets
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


def psql(sql: str) -> str:
    command = f"kubectl --context={CONTEXT} -n {NAMESPACE} exec -i srw-postgres-0"
    done = subprocess.run(
        [
            *command.split(),
            *"-c postgres -- psql -U postgres -d srw -At -v ON_ERROR_STOP=1".split(),
        ],
        input=sql,
        capture_output=True,
        text=True,
        timeout=60,
    )
    if done.returncode != 0:
        raise RuntimeError("psql failed: " + done.stderr.strip())
    return done.stdout.strip()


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
        made = await self.http.post(
            "/api/projects",
            headers=self.admin,
            json={"name": self.gate_id, "user_id": me.json()["user"]["id"]},
        )
        if made.status_code >= 300:
            raise RuntimeError(f"no project: {made.text[:300]}")
        self.project = made.json()["id"]
        self.base = f"/api/knowledge/bases/{self.project}"
        self.app = self.mint("app", f"knowledge:write:{self.project}")
        reader = self.mint("reader", f"knowledge:read:{self.project}")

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
            headers=reader,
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
        for phase in (gate.access, gate.write, gate.crowd, gate.read):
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
