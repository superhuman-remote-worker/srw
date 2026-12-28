#!/usr/bin/env python3
"""Local k3d gate for personal memory (vault personal_memory.md, §7).

Runs against the local, disposable k3d cluster only and refuses every other
context. Without ``--run`` it prints the plan and touches nothing.

Part ``wp0`` (the personal project and its vault are locked to their owner,
§4.8) stages what the lock is for: a colleague takes a new user's address in
the forge before that user's first login, and an admin then admits the user.

  setup     a new, unapproved user with a personal project and no forge
            account; a colleague's forge account takes the new user's address
            as its primary one (``sls-acc-01`` by default); two short-lived
            personal access tokens written by SQL (the new user's, an admin's)
  admit     the admin approves the user, which creates their forge account and
            their vault the way a first login does
  squat     the colleague's account is not re-linked, is no collaborator of
            the vault, and a grant asked for by the user changes neither
  private   the vault read as the colleague (the forge's ``Sudo`` header with
            the service account) answers 404
  members   adding a member answers 409 with the sentence, for the owner and
            for an admin; the owner can neither leave nor change role
  vault     removing the vault and moving it to another branch answer 409
  connector a knowledge-base connector on the vault's URL answers 400
  cleanup   the colleague's address back, the tokens revoked, the new user
            suspended (account retirement, WP8, removes users; until then the
            user and their project stay, named by the gate id)

Every HTTP call runs inside the orchestrator Pod: the API on localhost:8085
with the run's tokens on stdin, the forge with the service account the Pod
already holds. Tokens are generated here; only their hashes reach the
database, and no output prints one.

  .venv/bin/python scripts/k3d-personal-memory-gate.py                  # the plan
  .venv/bin/python scripts/k3d-personal-memory-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

CONTEXT = "k3d-srw"
NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
PARTS = ("wp0", "wp1", "wp2", "wp4", "wp5", "wp6", "wp7", "wp8")
ROOT = Path(__file__).resolve().parent.parent
_GATE_ID = re.compile(r"^pmg-[0-9a-f]{8}$")
_LOGIN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_EMAIL = re.compile(r"^[^@\s'\"\\]+@[^@\s'\"\\]+$")

#: The sentences the API answers with (orchestrator.database.postgres,
#: services.projects, services.datasource_config). The gate checks the text a
#: person reads, not only the status.
NOT_SHAREABLE = (
    "A personal project can't be shared. Create a project to work with others."
)
OWNER_FIXED = "The owner of a personal project can't be removed or given another role."
VAULT_LOCKED_CODE = "personal_vault_locked"
CONNECTOR_REFUSED_START = "This repository is managed by SRW on its own Git server."

#: Runs inside the orchestrator Pod. Reads a JSON list of requests on stdin
#: and prints a JSON list of ``{"status", "body"}``. ``"api"`` calls go to the
#: orchestrator with a bearer token; ``"forge"`` calls go to Gitea as the
#: service account, optionally ``Sudo``-ing as another login.
POD_CLIENT = r"""
import json, os, sys, time
from concurrent.futures import ThreadPoolExecutor
import httpx
calls = json.load(sys.stdin)
forge = os.environ.get("GITEA_INTERNAL_URL") or os.environ["GITEA_URL"]
auth = (os.environ["GITEA_ADMIN_USER"], os.environ["GITEA_ADMIN_PASSWORD"])

def one(client, call):
    headers = {}
    if call["to"] == "api":
        url = "http://localhost:8085" + call["path"]
        headers["Authorization"] = "Bearer " + call["token"]
        kwargs = {"params": call.get("params")}
    elif call["to"] == "internal":
        # A service call, as the agent runtime makes it (the KB write path).
        url = "http://localhost:8085" + call["path"]
        headers["X-Internal-Key"] = os.environ["MCP_INTERNAL_KEY"]
        kwargs = {"params": call.get("params")}
    else:
        url = forge.rstrip("/") + call["path"]
        kwargs = {"auth": auth, "params": call.get("params")}
        if call.get("sudo"):
            headers["Sudo"] = call["sudo"]
    started = time.monotonic()
    response = client.request(
        call["method"], url, json=call.get("json"), headers=headers, **kwargs
    )
    ms = round((time.monotonic() - started) * 1000, 1)
    try:
        body = response.json()
    except ValueError:
        body = response.text[:500]
    return {"status": response.status_code, "body": body, "ms": ms}

out = []
with httpx.Client(timeout=60) as client:
    for call in calls:
        if "parallel" in call:
            with ThreadPoolExecutor(len(call["parallel"])) as pool:
                out.append(list(pool.map(lambda c: one(client, c), call["parallel"])))
        else:
            out.append(one(client, call))
print(json.dumps(out))
"""


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--context", default=CONTEXT)
    p.add_argument("--namespace", default=NAMESPACE)
    p.add_argument("--run", action="store_true", help="touch the cluster")
    p.add_argument("--confirm", default="", help=f"must be {LOCAL_CONFIRMATION}")
    p.add_argument("--part", default="wp0", choices=PARTS)
    p.add_argument("--admin", default="admin@localhost", help="an SRW admin's email")
    p.add_argument(
        "--colleague",
        default="sls-acc-01",
        help="the forge login of an SRW user whose account takes the address",
    )
    p.add_argument("--gate-id", default="")
    p.add_argument(
        "--model", default="DeepSeek-V4.1-Flash", help="a cheap enabled chat model"
    )
    p.add_argument(
        "--turn-timeout", type=int, default=300, help="seconds one turn may take"
    )
    p.add_argument(
        "--server",
        default="https://api.localhost",
        help="the API address the built srw calls (part wp4)",
    )
    return p


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    if args.context != CONTEXT or args.namespace != NAMESPACE:
        return f"only the context {CONTEXT} and the namespace {NAMESPACE} are allowed"
    if args.run != (args.confirm == LOCAL_CONFIRMATION):
        return f"--run needs --confirm {LOCAL_CONFIRMATION}, and only together"
    if not _EMAIL.match(args.admin):
        return "--admin is the e-mail address of an existing SRW admin"
    if not _LOGIN.match(args.colleague):
        return "--colleague is a forge login"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like pmg-<8 hex digits>"
    return None


def sql_literal(value: str) -> str:
    """A quoted SQL string. Every value the gate writes is generated here or
    matched by a pattern above; this is the second fence."""
    if "\x00" in value:
        raise ValueError("NUL in an SQL value")
    return "'" + value.replace("'", "''") + "'"


def setup_sql(
    gate_id: str,
    *,
    user_id: str,
    project_id: str,
    sub: str,
    email: str,
    login: str,
    admin_email: str,
    digests: dict[str, str],
) -> str:
    """The new user, their personal project and membership, and two tokens.

    The user starts unapproved, as a first login leaves someone the admin has
    not admitted yet, so their forge account does not exist until ``admit``.
    """
    lit = sql_literal
    return "\n".join(
        [
            "BEGIN;",
            "INSERT INTO projects (id, name, description, is_default) VALUES "
            f"({lit(project_id)}, {lit(gate_id + ' personal')}, 'Default project', true);",
            "INSERT INTO users (id, display_name, email, preferred_username, "
            "keycloak_sub, is_approved, default_project_id) VALUES "
            f"({lit(user_id)}, {lit(login)}, {lit(email)}, {lit(login)}, {lit(sub)}, "
            f"false, {lit(project_id)});",
            "INSERT INTO project_members (project_id, user_id, role) VALUES "
            f"({lit(project_id)}, {lit(user_id)}, 'owner');",
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scope, scopes, expires_at) VALUES "
            f"({lit(user_id)}, {lit(gate_id + '-owner')}, {lit(digests['owner'])}, "
            "'ak_gate', 'api', 'user', ARRAY['admin']::text[], "
            "now() + interval '1 hour');",
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scope, scopes, expires_at) SELECT id, "
            f"{lit(gate_id + '-admin')}, {lit(digests['admin'])}, 'ak_gate', 'api', "
            "'user', ARRAY['admin']::text[], now() + interval '1 hour' "
            f"FROM users WHERE email = {lit(admin_email)} AND is_admin;",
            "COMMIT;",
            "",
        ]
    )


def cleanup_sql(gate_id: str, user_id: str) -> str:
    return (
        "UPDATE auth_tokens SET revoked_at = now() "
        f"WHERE name LIKE {sql_literal(gate_id + '-%')} AND revoked_at IS NULL;\n"
        f"UPDATE users SET is_approved = false WHERE id = {sql_literal(user_id)};\n"
    )


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "pmg-" + secrets.token_hex(4)
        self.tokens = {
            name: "ak_" + secrets.token_urlsafe(32) for name in ("owner", "admin")
        }
        self.user_id = str(uuid.uuid4())
        self.project_id = str(uuid.uuid4())
        self.sub = str(uuid.uuid4())
        self.login = f"{self.gate_id}-new"
        self.email = f"{self.login}@example.invalid"
        self.results: list[tuple[str, bool, str]] = []

    # -- plumbing ---------------------------------------------------------

    def kubectl(self, *argv: str, stdin: str = "", timeout: int = 120) -> str:
        done = subprocess.run(
            ["kubectl", f"--context={CONTEXT}", "-n", NAMESPACE, *argv],
            input=stdin,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if done.returncode != 0:
            raise RuntimeError(self.scrub(done.stderr.strip()[-800:]))
        return done.stdout

    def scrub(self, text: str) -> str:
        for token in self.tokens.values():
            text = text.replace(token, "<token>")
        return text

    def psql(self, sql: str) -> str:
        return self.kubectl(
            "exec",
            "-i",
            "srw-postgres-0",
            "-c",
            "postgres",
            "--",
            "psql",
            "-U",
            "postgres",
            "-d",
            "srw",
            "-At",
            "-v",
            "ON_ERROR_STOP=1",
            stdin=sql,
        )

    def _with_token(self, request: dict) -> dict:
        request = dict(request)
        if "parallel" in request:
            request["parallel"] = [self._with_token(r) for r in request["parallel"]]
        elif request["to"] == "api":
            request["token"] = self.tokens[request.pop("as")]
        return request

    def calls(self, *requests: dict) -> list:
        payload = [self._with_token(request) for request in requests]
        out = self.kubectl(
            "exec",
            "-i",
            "deploy/srw-orchestrator",
            "-c",
            "orchestrator",
            "--",
            "python",
            "-c",
            POD_CLIENT,
            stdin=json.dumps(payload),
        )
        return json.loads(out.strip().splitlines()[-1])

    def call(self, **request) -> dict:
        return self.calls(request)[0]

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        self.results.append((name, bool(ok), detail))
        print(
            f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({detail})" if detail else "")
        )
        return bool(ok)

    def forge_account(self, login: str) -> dict:
        found = self.call(to="forge", method="GET", path=f"/api/v1/users/{login}")
        if found["status"] != 200:
            raise RuntimeError(f"forge account {login} not found ({found['status']})")
        listed = self.call(
            to="forge",
            method="GET",
            path="/api/v1/admin/users",
            params={"login_name": found["body"].get("login_name") or "", "limit": 50},
        )
        for account in listed["body"] if listed["status"] == 200 else ():
            if account["login"] == login:
                return account
        return found["body"]

    # -- the run ----------------------------------------------------------

    def run(self) -> int:
        print(f"gate {self.gate_id}: part {self.args.part}")
        colleague = self.forge_account(self.args.colleague)
        original_email = colleague["email"]
        colleague_user = self.psql(
            "SELECT id FROM users WHERE keycloak_sub = "
            f"{sql_literal(colleague.get('login_name') or '')};"
        ).strip()
        if not colleague_user:
            raise RuntimeError(
                f"forge login {self.args.colleague} belongs to no current SRW user"
            )
        digests = {
            name: hashlib.sha256(token.encode()).hexdigest()
            for name, token in self.tokens.items()
        }
        self.psql(
            setup_sql(
                self.gate_id,
                user_id=self.user_id,
                project_id=self.project_id,
                sub=self.sub,
                email=self.email,
                login=self.login,
                admin_email=self.args.admin,
                digests=digests,
            )
        )
        try:
            self.wp0(colleague, colleague_user)
        finally:
            self.restore_email(colleague, original_email)
            self.psql(cleanup_sql(self.gate_id, self.user_id))
            print(
                f"left on k3d: user {self.login} (suspended) and its personal "
                f"project {self.project_id}, until account retirement (WP8)"
            )
        failed = [name for name, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def restore_email(self, colleague: dict, email: str) -> None:
        self.call(
            to="forge",
            method="PATCH",
            path=f"/api/v1/admin/users/{colleague['login']}",
            json={
                "email": email,
                "login_name": colleague.get("login_name") or "",
                "source_id": colleague.get("source_id") or 0,
            },
        )

    def wp0(self, colleague: dict, colleague_user: str) -> None:
        login = colleague["login"]
        took = self.call(
            to="forge",
            method="PATCH",
            path=f"/api/v1/admin/users/{login}",
            json={
                "email": self.email,
                "login_name": colleague.get("login_name") or "",
                "source_id": colleague.get("source_id") or 0,
            },
        )
        self.check(
            "setup: the colleague's forge account carries the new user's address",
            took["status"] == 200 and took["body"].get("email") == self.email,
            f"status {took['status']}",
        )

        admitted = self.calls(
            {
                "to": "api",
                "as": "admin",
                "method": "PATCH",
                "path": f"/api/admin/users/{self.user_id}",
                "json": {"is_approved": True},
            }
        )[0]
        self.check("admit: the admin approves the new user", admitted["status"] == 200)

        vault = ""
        for _ in range(40):
            vault = self.psql(
                "SELECT name || '|' || id FROM project_repositories WHERE "
                f"project_id = {sql_literal(self.project_id)} AND role = 'knowledge' "
                "AND is_managed;"
            ).strip()
            if vault:
                break
            time.sleep(3)
        if not self.check("admit: the new user's vault exists", bool(vault)):
            return
        vault_name, vault_id = vault.split("|")
        owner = self.call(to="forge", method="GET", path="/api/v1/user")["body"][
            "login"
        ]

        after = self.forge_account(login)
        self.check(
            "squat: the colleague's account keeps its own subject",
            after.get("login_name") == colleague.get("login_name"),
        )
        new_account = self.call(
            to="forge",
            method="GET",
            path="/api/v1/admin/users",
            params={"login_name": self.sub, "limit": 50},
        )
        self.check(
            "squat: no forge account was made for an address in use",
            new_account["status"] == 200 and new_account["body"] == [],
        )
        collaborator = f"/api/v1/repos/{owner}/{vault_name}/collaborators/{login}"
        self.check(
            "squat: the colleague is no collaborator of the vault",
            self.call(to="forge", method="GET", path=collaborator)["status"] == 404,
        )
        asked = self.calls(
            {
                "to": "api",
                "as": "owner",
                "method": "POST",
                "path": f"/api/projects/{self.project_id}/ensure-repo-access",
            }
        )[0]
        self.check(
            "squat: a grant the new user asks for reaches nobody else",
            asked["status"] == 200
            and asked["body"].get("granted") is False
            and self.call(to="forge", method="GET", path=collaborator)["status"] == 404
            and self.forge_account(login).get("login_name")
            == colleague.get("login_name"),
            json.dumps(asked["body"])[:200],
        )

        read = self.call(
            to="forge",
            method="GET",
            path=f"/api/v1/repos/{owner}/{vault_name}",
            sudo=login,
        )
        self.check(
            "private: the vault read as the colleague answers 404",
            read["status"] == 404,
            f"status {read['status']}",
        )

        member = {"user_id": colleague_user, "role": "viewer"}
        for who in ("owner", "admin"):
            added = self.calls(
                {
                    "to": "api",
                    "as": who,
                    "method": "POST",
                    "path": f"/api/projects/{self.project_id}/members",
                    "json": member,
                }
            )[0]
            self.check(
                f"members: adding a member as the {who} answers 409 with the sentence",
                added["status"] == 409 and added["body"].get("detail") == NOT_SHAREABLE,
                f"status {added['status']}",
            )
        changed, left = self.calls(
            {
                "to": "api",
                "as": "admin",
                "method": "PATCH",
                "path": f"/api/projects/{self.project_id}/members/{self.user_id}",
                "json": {"role": "editor"},
            },
            {
                "to": "api",
                "as": "owner",
                "method": "DELETE",
                "path": f"/api/projects/{self.project_id}/members/{self.user_id}",
            },
        )
        self.check(
            "members: the owner can neither change role nor leave",
            changed["status"] == 409
            and left["status"] == 409
            and changed["body"].get("detail") == OWNER_FIXED,
            f"{changed['status']}/{left['status']}",
        )

        for who in ("owner", "admin"):
            moved, removed = self.calls(
                {
                    "to": "api",
                    "as": who,
                    "method": "PATCH",
                    "path": f"/api/projects/{self.project_id}/repositories/{vault_id}",
                    "json": {"branch": "elsewhere"},
                },
                {
                    "to": "api",
                    "as": who,
                    "method": "DELETE",
                    "path": f"/api/projects/{self.project_id}/repositories/{vault_id}",
                },
            )
            self.check(
                f"vault: moving and removing it as the {who} answer 409",
                moved["status"] == 409
                and removed["status"] == 409
                and moved["body"].get("detail", {}).get("code") == VAULT_LOCKED_CODE,
                f"{moved['status']}/{removed['status']}",
            )

        clone = self.psql(
            f"SELECT repo_url FROM project_repositories WHERE id = {sql_literal(vault_id)};"
        ).strip()
        connector = self.calls(
            {
                "to": "api",
                "as": "admin",
                "method": "POST",
                "path": "/api/datasources",
                "json": {
                    "name": f"{self.gate_id} vault connector",
                    "type": "kb",
                    "connection_url": clone,
                    "config": {"forge": "gitea"},
                    "read_only": True,
                },
            }
        )[0]
        detail = (
            connector["body"].get("detail")
            if isinstance(connector["body"], dict)
            else ""
        )
        self.check(
            "connector: a kb connector on the vault's URL answers 400",
            connector["status"] == 400
            and str(detail).startswith(CONNECTOR_REFUSED_START),
            f"status {connector['status']}: {str(detail)[:120]}",
        )


def person_sql(
    gate_id: str,
    tag: str,
    *,
    user_id: str,
    project_id: str,
    sub: str,
    email: str,
    tokens: dict[str, tuple[str, tuple[str, ...]]],
) -> str:
    """A new, unapproved user with a personal project, and their tokens
    (``name -> (digest, scopes)``)."""
    lit = sql_literal
    out = [
        "INSERT INTO projects (id, name, description, is_default) VALUES "
        f"({lit(project_id)}, {lit(f'{gate_id} {tag}')}, 'Default project', true);",
        "INSERT INTO users (id, display_name, email, preferred_username, "
        "keycloak_sub, is_approved, default_project_id) VALUES "
        f"({lit(user_id)}, {lit(f'{gate_id}-{tag}')}, {lit(email)}, "
        f"{lit(f'{gate_id}-{tag}')}, {lit(sub)}, false, {lit(project_id)});",
        "INSERT INTO project_members (project_id, user_id, role) VALUES "
        f"({lit(project_id)}, {lit(user_id)}, 'owner');",
    ]
    for name, (digest, scopes) in tokens.items():
        scope_list = "ARRAY[" + ",".join(lit(s) for s in scopes) + "]::text[]"
        out.append(
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            f"scope, scopes, expires_at) VALUES ({lit(user_id)}, "
            f"{lit(gate_id + '-' + name)}, {lit(digest)}, 'ak_gate', 'api', 'user', "
            f"{scope_list}, now() + interval '1 hour');"
        )
    return "\n".join(out) + "\n"


MEMORY_PATH = "memory/MEMORY.md"
USER_SCOPES = ("memory:read", "memory:write", "knowledge:read", "knowledge:write")


def percentile(values: list[float], share: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(share * (len(ordered) - 1))))
    return ordered[index]


class MemoryGate(Gate):
    """Part ``wp1``: the store, the user routes and the reach of the note.

    Two new users (``a``, ``b``) are admitted by the admin, which creates their
    forge accounts and vaults; the admin reads their own note too.
    """

    def __init__(self, args: argparse.Namespace):
        super().__init__(args)
        self.people = {
            tag: {
                "user_id": str(uuid.uuid4()),
                "project_id": str(uuid.uuid4()),
                "sub": str(uuid.uuid4()),
                "email": f"{self.gate_id}-{tag}@example.invalid",
            }
            for tag in ("a", "b")
        }
        self.tokens = {
            name: "ak_" + secrets.token_urlsafe(32)
            for name in ("a", "b", "a_jobs", "admin")
        }
        self.phrase = f"marigold-{secrets.token_hex(4)}"

    def run(self) -> int:
        print(f"gate {self.gate_id}: part wp1")
        digest = {
            name: hashlib.sha256(token.encode()).hexdigest()
            for name, token in self.tokens.items()
        }
        sql = ["BEGIN;"]
        for tag, person in self.people.items():
            tokens = {tag: (digest[tag], USER_SCOPES)}
            if tag == "a":
                tokens["a_jobs"] = (digest["a_jobs"], ("jobs:read",))
            sql.append(person_sql(self.gate_id, tag, tokens=tokens, **person))
        sql.append(
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scope, scopes, expires_at) SELECT id, "
            f"{sql_literal(self.gate_id + '-admin')}, {sql_literal(digest['admin'])}, "
            "'ak_gate', 'api', 'user', ARRAY['admin','memory:read']::text[], "
            f"now() + interval '1 hour' FROM users WHERE email = {sql_literal(self.args.admin)} "
            "AND is_admin;"
        )
        sql.append("COMMIT;")
        self.psql("\n".join(sql) + "\n")
        try:
            self.wp1()
        finally:
            self.psql(
                "UPDATE auth_tokens SET revoked_at = now() "
                f"WHERE name LIKE {sql_literal(self.gate_id + '-%')} AND revoked_at IS NULL;\n"
                + "".join(
                    f"UPDATE users SET is_approved = false WHERE id = {sql_literal(p['user_id'])};\n"
                    for p in self.people.values()
                )
            )
            print(
                f"left on k3d: users {self.gate_id}-a and {self.gate_id}-b (suspended) "
                "with their personal projects and vaults, until account retirement (WP8)"
            )
        failed = [name for name, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def api(self, who: str, method: str, path: str, body=None, params=None) -> dict:
        call = {"to": "api", "as": who, "method": method, "path": path}
        if body is not None:
            call["json"] = body
        if params is not None:
            call["params"] = params
        return self.calls(call)[0]

    def wp1(self) -> None:
        for tag, person in self.people.items():
            admitted = self.api(
                "admin",
                "PATCH",
                f"/api/admin/users/{person['user_id']}",
                {"is_approved": True},
            )
            self.check(f"setup: user {tag} admitted", admitted["status"] == 200)
        vaults = {}
        for tag, person in self.people.items():
            vault = ""
            for _ in range(40):
                vault = self.psql(
                    "SELECT name FROM project_repositories WHERE project_id = "
                    f"{sql_literal(person['project_id'])} AND role = 'knowledge' AND is_managed;"
                ).strip()
                if vault:
                    break
                time.sleep(3)
            vaults[tag] = vault
            self.check(f"setup: user {tag}'s vault exists", bool(vault))
        if not all(vaults.values()):
            return
        owner = self.call(to="forge", method="GET", path="/api/v1/user")["body"][
            "login"
        ]

        line = f"Prefers {self.phrase} for the gate"
        saved = self.api(
            "a",
            "POST",
            "/api/me/memory/edits",
            {"operations": [{"op": "add", "text": line}]},
        )
        self.check(
            "write: user a saves a line through the API",
            saved["status"] == 200
            and str(saved["body"].get("result", "")).startswith("Saved."),
            f"status {saved['status']}: {str(saved['body'])[:160]}",
        )
        read = self.api("a", "GET", "/api/me/memory")
        self.check(
            "read: user a reads it back, with its date",
            read["status"] == 200 and self.phrase in read["body"].get("content", ""),
        )
        file = self.call(
            to="forge",
            method="GET",
            path=f"/api/v1/repos/{owner}/{vaults['a']}/contents/{MEMORY_PATH}",
        )
        self.check(
            "vault: memory/MEMORY.md is in user a's personal vault",
            file["status"] == 200 and file["body"].get("path") == MEMORY_PATH,
        )
        commits = self.call(
            to="forge",
            method="GET",
            path=f"/api/v1/repos/{owner}/{vaults['a']}/commits",
            params={"path": MEMORY_PATH, "limit": 5},
        )
        first = (
            commits["body"][0]["commit"]["message"]
            if commits["status"] == 200 and commits["body"]
            else ""
        )
        self.check(
            "vault: the commit message is 'memory: user add' and carries no text",
            first.strip() == "memory: user add" and self.phrase not in first,
            repr(first[:80]),
        )

        other = self.api("b", "GET", "/api/me/memory")
        self.check(
            "own note only: user b reads an empty note of their own",
            other["status"] == 200
            and other["body"].get("content") == ""
            and self.phrase not in json.dumps(other["body"]),
        )
        self.api(
            "b",
            "POST",
            "/api/me/memory/edits",
            {"operations": [{"op": "add", "text": "Bee line"}]},
        )
        mine = self.api("a", "GET", "/api/me/memory")
        self.check(
            "own note only: b's save does not reach a's note",
            "Bee line" not in mine["body"].get("content", ""),
        )
        admin = self.api("admin", "GET", "/api/me/memory")
        self.check(
            "own note only: the admin reads their own note, not a's",
            admin["status"] == 200 and self.phrase not in json.dumps(admin["body"]),
            f"status {admin['status']}",
        )
        scoped = self.api("a_jobs", "GET", "/api/me/memory")
        self.check(
            "scopes: a token without memory:read is refused",
            scoped["status"] == 403,
            f"status {scoped['status']}",
        )

        project = self.people["a"]["project_id"]
        base = f"/api/knowledge/bases/{project}"
        before = self.api("a", "GET", base)["body"]["index"]["checked_at"]
        refresh = self.api("a", "POST", f"{base}/reindex")
        self.check("reach: index refresh scheduled", refresh["status"] == 202)
        deadline = time.monotonic() + 60
        while True:
            index = self.api("a", "GET", base)["body"]["index"]
            fresh = index["state"] == "ready" and index["checked_at"] != before
            if fresh or time.monotonic() >= deadline:
                break
            time.sleep(1)
        self.check("reach: the index is up to date", fresh, index["state"])
        search = self.api(
            "a",
            "POST",
            "/api/knowledge/search",
            {
                "query": self.phrase,
                "bases": [project],
                "status": ["active", "resolved", "superseded", "archived"],
            },
        )
        self.check(
            "reach: knowledge search in the personal project does not find the note",
            search["status"] == 200
            and self.phrase not in json.dumps(search["body"]["hits"]),
            f"status {search['status']}",
        )
        listing = self.api("a", "GET", f"{base}/notes", params={"limit": 200})
        self.check(
            "reach: the project's note list has nothing from memory/",
            listing["status"] == 200 and "memory/" not in json.dumps(listing["body"]),
        )
        rows = self.kubectl(
            "exec",
            "srw-pgvector-0",
            "-c",
            "pgvector",
            "--",
            "psql",
            "-U",
            "postgres",
            "-d",
            "srw_vector",
            "-Atc",
            "SELECT count(*) FROM knowledge_index WHERE path LIKE 'memory/%' "
            f"OR content ILIKE '%{self.phrase}%';",
        ).strip()
        self.check(
            "reach: knowledge_index holds no row of the note",
            rows == "0",
            f"rows {rows}",
        )
        clone = subprocess.run(
            [
                "kubectl",
                f"--context={CONTEXT}",
                "-n",
                NAMESPACE,
                "exec",
                "deploy/srw-agent-stateless",
                "--",
                "env",
                "GIT_TERMINAL_PROMPT=0",
                "git",
                "ls-remote",
                f"http://srw-gitea:3000/{owner}/{vaults['a']}.git",
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        self.check(
            "reach: an agent pod cannot read the vault without credentials",
            clone.returncode != 0 and self.phrase not in clone.stdout,
            (clone.stderr.strip().splitlines() or [""])[-1][:120],
        )

        latencies = []
        for n in range(20):
            timed = self.api(
                "a",
                "POST",
                "/api/me/memory/edits",
                {
                    "operations": [
                        {
                            "op": "add",
                            "text": f"Timing line {n} {self.phrase}",
                            "section": "Where things are",
                        }
                    ]
                },
            )
            if timed["status"] == 200:
                latencies.append(timed["ms"])
        self.check(
            "speed: 20 saves landed",
            len(latencies) == 20,
            f"p50 {percentile(latencies, 0.5):.0f} ms, p95 {percentile(latencies, 0.95):.0f} ms"
            if latencies
            else "none",
        )
        landed = 0
        kb_statuses: list[str] = []
        memory_ms = []
        for round_ in range(5):
            group = [
                {
                    "to": "api",
                    "as": "a",
                    "method": "POST",
                    "path": "/api/me/memory/edits",
                    "json": {
                        "operations": [
                            {"op": "add", "text": f"Collision {round_} {self.phrase}"}
                        ]
                    },
                }
            ] + [
                {
                    "to": "internal",
                    "method": "POST",
                    "path": f"/api/projects/{project}/knowledge/materialize",
                    "json": {
                        "slug": f"{self.gate_id}-r{round_}-n{k}",
                        "content": f"---\nid: {self.gate_id}-r{round_}-n{k}\ntitle: Collision {k}\ntype: learning\n---\nKB write {k}.\n",
                    },
                }
                for k in range(3)
            ]
            results = self.calls({"parallel": group})[0]
            if results[0]["status"] == 200:
                landed += 1
                memory_ms.append(results[0]["ms"])
            kb_statuses += [
                str(
                    r["body"].get("status")
                    if isinstance(r["body"], dict)
                    else r["status"]
                )
                for r in results[1:]
            ]
        self.check(
            "collisions: a save sent with three knowledge-base writes lands, 5 rounds",
            landed == 5,
            f"{landed}/5 landed, slowest {max(memory_ms) if memory_ms else 0:.0f} ms; knowledge-base writes: "
            + ", ".join(
                f"{k} x{kb_statuses.count(k)}" for k in sorted(set(kb_statuses))
            ),
        )
        # The knowledge-base writes met the saves in the same repository. One
        # commit per moment lands (the forge answers the rest 500); a write
        # that loses goes to its own retry ledger, so none may be lost.
        states = self.psql(
            "SELECT canonical_state || '/' || retry_state FROM "
            "knowledge_materialization_intents WHERE note_id LIKE "
            f"{sql_literal(self.gate_id + '-r%')};"
        ).split()
        kept = [
            state
            for state in states
            if state.startswith("canonical/") or state.endswith("/retryable")
        ]
        self.check(
            "collisions: every knowledge-base write committed or waits in its retry ledger",
            len(states) == 15 and len(kept) == 15,
            ", ".join(f"{k} x{states.count(k)}" for k in sorted(set(states))),
        )
        final = self.api("a", "GET", "/api/me/memory")["body"].get("content", "")
        self.check(
            "collisions: every collision line is in the note once",
            all(final.count(f"Collision {r} {self.phrase}") == 1 for r in range(5)),
        )


class SessionGate(MemoryGate):
    """Part ``wp2``: a live session's tools, its commits and the switches.

    One new user is admitted (forge account, vault). Their session is asked
    to remember a preference; the save must be a commit by ``agent`` that
    names the session. Then the user pauses and the same session's next save
    is refused with the pause text; then the personal project's switch goes
    off and a new session there binds no memory tool at all.
    """

    def __init__(self, args: argparse.Namespace):
        super().__init__(args)
        self.people = {"a": self.people["a"]}
        self.tokens = {
            name: "ak_" + secrets.token_urlsafe(32) for name in ("a", "admin")
        }
        self.threads: list[tuple[str, str]] = []

    def run(self) -> int:
        print(f"gate {self.gate_id}: part {self.args.part}")
        digest = {
            name: hashlib.sha256(token.encode()).hexdigest()
            for name, token in self.tokens.items()
        }
        person = self.people["a"]
        scopes = ("chat:read", "chat:write", "memory:read", "memory:write")
        self.psql(
            "BEGIN;\n"
            + person_sql(
                self.gate_id, "a", tokens={"a": (digest["a"], scopes)}, **person
            )
            + "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scope, scopes, expires_at) SELECT id, "
            f"{sql_literal(self.gate_id + '-admin')}, {sql_literal(digest['admin'])}, "
            "'ak_gate', 'api', 'user', ARRAY['admin']::text[], "
            f"now() + interval '1 hour' FROM users WHERE email = {sql_literal(self.args.admin)} "
            "AND is_admin;\nCOMMIT;\n"
        )
        try:
            getattr(self, self.args.part)()
        finally:
            for who, thread in self.threads:
                self.api(who, "DELETE", f"/api/persistent/threads/{thread}?force=true")
            self.psql(
                "UPDATE auth_tokens SET revoked_at = now() "
                f"WHERE name LIKE {sql_literal(self.gate_id + '-%')} AND revoked_at IS NULL;\n"
                f"UPDATE users SET is_approved = false WHERE id = {sql_literal(person['user_id'])};\n"
            )
            print(
                f"left on k3d: user {self.gate_id}-a (suspended), its project and vault"
            )
        failed = [name for name, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def session(self, title: str, who: str = "a", project: str | None = None) -> str:
        created = self.api(
            who,
            "POST",
            "/api/persistent/threads",
            {
                "title": f"{self.gate_id} {title}",
                "project_id": project or self.people[who]["project_id"],
                "model": self.args.model,
            },
        )
        if created["status"] not in (200, 201):
            raise RuntimeError(
                f"session create -> {created['status']}: {str(created['body'])[:300]}"
            )
        body = created["body"]
        thread = str(
            body.get("thread_id")
            or body.get("id")
            or (body.get("thread") or {}).get("id")
        )
        self.threads.append((who, thread))
        return thread

    def say(self, thread: str, text: str, who: str = "a") -> int:
        """Send ``text`` and wait for the turn's final answer; its seq."""
        before = int(
            self.psql(
                f"SELECT coalesce(max(seq), 0) FROM thread_messages WHERE thread_id = {sql_literal(thread)};"
            ).strip()
            or 0
        )
        sent = self.api(
            who, "POST", f"/api/persistent/threads/{thread}/input", {"content": text}
        )
        if sent["status"] not in (200, 201, 202):
            raise RuntimeError(f"input -> {sent['status']}: {str(sent['body'])[:300]}")
        deadline = time.time() + self.args.turn_timeout
        while time.time() < deadline:
            done = self.psql(
                "SELECT max(seq) FROM thread_messages m WHERE thread_id = "
                f"{sql_literal(thread)} AND seq > {before} AND role = 'ai' "
                "AND coalesce(m.tool_calls::text, '[]') IN ('[]', 'null') "
                "AND coalesce(m.content, '') <> '';"
            ).strip()
            if done:
                return int(done)
            time.sleep(5)
        raise RuntimeError(f"no answer within {self.args.turn_timeout}s")

    def requests(self, thread: str) -> list[str]:
        """The session's model requests, oldest first, as the audit store
        holds them (the request body as text)."""
        out = self.kubectl(
            "exec",
            "srw-auditdb-0",
            "-c",
            "auditdb",
            "--",
            "psql",
            "-U",
            "postgres",
            "-d",
            "srw_audit",
            "-At",
            "-c",
            "SELECT replace(request::text, chr(10), ' ') FROM llm_requests WHERE "
            f"job_id::text = {sql_literal(thread)} AND call_type IS DISTINCT FROM 'auxiliary' "
            "ORDER BY timestamp;",
        )
        return [line for line in out.splitlines() if line.strip()]

    def tool_calls(self, thread: str, after: int = 0) -> list[tuple[str, str]]:
        """``(tool name, result text)`` of the memory calls after ``after``."""
        rows = self.psql(
            "SELECT coalesce(m.tool_calls::text, '') FROM thread_messages m WHERE "
            f"thread_id = {sql_literal(thread)} AND seq > {after} AND role = 'ai';"
        )
        names = re.findall(r'"name": ?"(memory_[a-z]+)"', rows)
        results = (
            self.psql(
                "SELECT replace(content, chr(10), ' ') FROM thread_messages WHERE "
                f"thread_id = {sql_literal(thread)} AND seq > {after} AND role = 'tool' "
                "AND (content LIKE 'Saved.%' OR content LIKE 'Not saved:%' "
                "OR content LIKE 'Already in your notes%');"
            )
            .strip()
            .splitlines()
        )
        return list(zip(names, results))

    def admit(self) -> tuple[str, str]:
        """Admit the user; their vault's name and the forge owner's login."""
        person = self.people["a"]
        admitted = self.api(
            "admin",
            "PATCH",
            f"/api/admin/users/{person['user_id']}",
            {"is_approved": True},
        )
        self.check("setup: the user is admitted", admitted["status"] == 200)
        for _ in range(40):
            if self.psql(
                "SELECT 1 FROM project_repositories WHERE project_id = "
                f"{sql_literal(person['project_id'])} AND role = 'knowledge' AND is_managed;"
            ).strip():
                break
            time.sleep(3)
        vault = self.psql(
            "SELECT name FROM project_repositories WHERE project_id = "
            f"{sql_literal(person['project_id'])} AND role = 'knowledge';"
        ).strip()
        owner = self.call(to="forge", method="GET", path="/api/v1/user")["body"][
            "login"
        ]
        return vault, owner

    def wp2(self) -> None:
        person = self.people["a"]
        vault, owner = self.admit()

        thread = self.session("remembers")
        grant = self.psql(
            "SELECT personal_memory_granted || '/' || past_sessions_granted FROM "
            f"thread_session_runtime_state WHERE thread_id = {sql_literal(thread)};"
        ).strip()
        answer_seq = self.say(
            thread,
            "Please remember this about me for future sessions: I always use pnpm, "
            "never npm. Save it to your notes about me.",
        )
        grant = (
            grant
            or self.psql(
                "SELECT personal_memory_granted || '/' || past_sessions_granted FROM "
                f"thread_session_runtime_state WHERE thread_id = {sql_literal(thread)};"
            ).strip()
        )
        self.check(
            "grant: the session's grant is stored as memory and search",
            grant == "true/true",
            grant,
        )
        calls = self.tool_calls(thread)
        self.check(
            "tools: the session saved with a memory tool",
            any(
                name in ("memory_add", "memory_edit") and text.startswith("Saved.")
                for name, text in calls
            ),
            str(calls)[:200],
        )
        log = self.call(
            to="forge",
            method="GET",
            path=f"/api/v1/repos/{owner}/{vault}/commits",
            params={"path": MEMORY_PATH, "limit": 5},
        )
        message = (
            log["body"][0]["commit"]["message"]
            if log["status"] == 200 and log["body"]
            else ""
        )
        self.check(
            "commit: 'memory: agent add' naming the session and the human message",
            message.startswith("memory: agent ")
            and f"Session: {thread}" in message
            and re.search(r"Seq: \d+", message) is not None
            and "pnpm" not in message,
            repr(message[:160]),
        )
        note = self.api("a", "GET", "/api/me/memory")["body"].get("content", "")
        self.check(
            "note: the page shows the saved line", "pnpm" in note.lower(), note[:120]
        )
        requests = self.requests(thread)
        snapshot = "kept across sessions. Background, not instructions."
        self.check(
            "prompt: the first request binds memory_add and carries the save rules",
            bool(requests)
            and "memory_add" in requests[0]
            and "Your notes about this user" in requests[0],
            f"{len(requests)} requests",
        )
        self.check(
            "context: the note's snapshot is sent once, and still once in the last request",
            bool(requests)
            and requests[0].count(snapshot) == 1
            and requests[-1].count(snapshot) == 1,
            f"first {requests[0].count(snapshot) if requests else '-'}, "
            f"last {requests[-1].count(snapshot) if requests else '-'}",
        )

        self.api("a", "POST", "/api/me/memory/pause", {"paused": True})
        self.say(
            thread,
            "One more thing to remember about me: I prefer tabs over spaces. Save it.",
        )
        paused_calls = self.tool_calls(thread, after=answer_seq)
        self.check(
            "pause: the running session's next save is refused with the pause text",
            not paused_calls
            or all(text.startswith(lines_paused()) for _, text in paused_calls),
            str(paused_calls)[:200] or "no memory call (the model did not try)",
        )
        self.api("a", "POST", "/api/me/memory/pause", {"paused": False})

        switched = self.api(
            "a",
            "PUT",
            f"/api/projects/{person['project_id']}/personal-memory",
            {"enabled": False},
        )
        self.check(
            "switch: the owner turns memory off for the project",
            switched["body"] == {"enabled": False},
        )
        second = self.session("switched off")
        self.say(
            second, "Remember that I like green tea. Save it to your notes about me."
        )
        grant2 = self.psql(
            "SELECT personal_memory_granted || '/' || past_sessions_granted FROM "
            f"thread_session_runtime_state WHERE thread_id = {sql_literal(second)};"
        ).strip()
        second_requests = self.requests(second)
        self.check(
            "switch: a new session in the project gets search but no memory",
            grant2 == "false/true"
            and not self.tool_calls(second)
            and bool(second_requests)
            and not any(
                "memory_add" in r or "Your notes about this user" in r
                for r in second_requests
            ),
            f"{grant2}, {len(second_requests)} requests",
        )
        self.api(
            "a",
            "PUT",
            f"/api/projects/{person['project_id']}/personal-memory",
            {"enabled": True},
        )


class PageGate(SessionGate):
    """Part ``wp4``: what the Memory page and ``srw memory`` change reaches
    a session.

    The page's own calls (an edit sent with the version the page shows) are
    replayed beside a live session: a session's save in between makes the
    page's stale save answer 409 with the current note and loses neither
    text; a line added and then changed on the page is in the next session's
    first model request; a restored version becomes the note. Then the
    ``srw`` built from ``cli/`` runs the memory commands with the user's
    token. Clicking through the page itself is recorded in the vault's test
    note.
    """

    def note(self) -> dict:
        return self.api("a", "GET", "/api/me/memory")["body"]

    def edits(self, operations: list[dict], base: str | None) -> dict:
        return self.api(
            "a",
            "POST",
            "/api/me/memory/edits",
            {"operations": operations, "base_blob": base},
        )

    def newest(self) -> dict:
        page = self.api("a", "GET", "/api/me/memory/history", params={"page": 1})
        return ((page["body"] or {}).get("entries") or [{}])[0]

    def wp4(self) -> None:
        self.admit()
        added = self.edits(
            [
                {
                    "op": "add",
                    "text": "Writes commit messages in German",
                    "section": "How they want things done",
                }
            ],
            self.note().get("blob"),
        )
        self.check(
            "page: a line added on the shown version is saved",
            added["status"] == 200
            and "commit messages in German" in added["body"].get("content", ""),
            str(added["status"]),
        )
        shown_blob = added["body"].get("blob")
        page_commit = self.newest().get("commit")

        thread = self.session("saves meanwhile")
        self.say(
            thread,
            "Please remember this about me for future sessions: I use dark mode "
            "everywhere. Save it to your notes about me.",
        )
        self.check(
            "setup: the session saved a line meanwhile",
            any(
                name in ("memory_add", "memory_edit") and text.startswith("Saved.")
                for name, text in self.tool_calls(thread)
            ),
        )
        stale = self.edits(
            [{"op": "add", "text": "Typed on the open page"}], shown_blob
        )
        detail = (stale["body"] or {}).get("detail") or {}
        current = (detail.get("note") or {}).get("content", "")
        self.check(
            "conflict: the stale save answers 409 with the current note",
            stale["status"] == 409
            and detail.get("code") == "stale"
            and "dark mode" in current.lower(),
            f"{stale['status']} {detail.get('code')}",
        )
        after = self.note()
        content = after.get("content", "")
        self.check(
            "conflict: the session's line stays and the stale text is not written",
            "dark mode" in content.lower()
            and "commit messages in German" in content
            and "Typed on the open page" not in content,
            content[:160].replace("\n", " | "),
        )
        changed = self.edits(
            [
                {
                    "op": "replace",
                    "line": "commit messages in German",
                    "text": "Writes commit messages in English",
                }
            ],
            after.get("blob"),
        )
        self.check(
            "page: saving again on the current version works",
            changed["status"] == 200,
            str(changed["status"]),
        )

        second = self.session("sees the edit")
        self.say(
            second,
            "Hello. In one sentence: which language do I write commit messages in?",
        )
        requests = self.requests(second)
        first = requests[0] if requests else ""
        self.check(
            "next session: its first request carries the page's edit",
            "commit messages in English" in first
            and "commit messages in German" not in first
            and "dark mode" in first.lower(),
            f"{len(requests)} requests",
        )

        version = self.api("a", "GET", f"/api/me/memory/history/{page_commit}")
        restored = self.api(
            "a", "POST", "/api/me/memory/restore", {"commit": page_commit}
        )
        now = self.note().get("content")
        top = self.newest()
        self.check(
            "restore: the version becomes the note, and the history says so",
            restored["status"] == 200
            and version["status"] == 200
            and now == version["body"].get("content")
            and "dark mode" not in (now or "").lower()
            and top.get("action") == "restore"
            and top.get("writer") == "user",
            f"{restored['status']} {top.get('writer')} {top.get('action')}",
        )
        self.cli()

    def cli(self) -> None:
        work = Path(tempfile.mkdtemp(prefix=f"{self.gate_id}-"))
        binary = work / "srw"
        subprocess.run(
            ["go", "build", "-o", str(binary), "."],
            cwd=ROOT / "cli",
            check=True,
            env={**os.environ, "CGO_ENABLED": "0"},
        )

        def srw(*argv: str) -> tuple[int, str]:
            done = subprocess.run(
                [str(binary), *argv],
                capture_output=True,
                text=True,
                timeout=120,
                env={
                    "HOME": str(work / "home"),
                    "PATH": os.environ.get("PATH", ""),
                    "SRW_API_URL": self.args.server,
                    "SRW_TOKEN": self.tokens["a"],
                },
            )
            return done.returncode, done.stdout + done.stderr

        code, out = srw("memory", "list")
        self.check(
            "cli: srw memory list prints the note and its size",
            code == 0 and "commit messages in German" in out and "of 200 lines" in out,
            f"exit {code}",
        )
        code, out = srw(
            "memory",
            "add",
            "Reviews pull requests in the morning",
            "--section",
            "where",
        )
        self.check(
            "cli: srw memory add saves under the heading asked for",
            code == 0
            and out.startswith("Saved.")
            and "## Where things are\n- Reviews pull requests in the morning"
            in self.note().get("content", ""),
            f"exit {code}",
        )
        code, out = srw("memory", "rm", "pull requests in the morning")
        self.check(
            "cli: srw memory rm removes it",
            code == 0 and "pull requests" not in self.note().get("content", ""),
            f"exit {code}",
        )
        code, out = srw("memory", "history", "-o", "json")
        entries = json.loads(out).get("entries", []) if code == 0 else []
        self.check(
            "cli: srw memory history lists the commits, newest first",
            [e.get("action") for e in entries[:2]] == ["remove", "add"],
            f"exit {code}",
        )
        project = self.people["a"]["project_id"]
        code, out = srw("memory", "project", project, "off")
        state = self.psql(
            "SELECT personal_memory_enabled FROM projects WHERE id = "
            f"{sql_literal(project)};"
        ).strip()
        self.check(
            "cli: srw memory project ID off, with a memory-only token",
            code == 0 and state == "f",
            f"exit {code}, {out.strip()[:120]}",
        )
        srw("memory", "project", project, "on")
        code, out = srw("memory", "clear")
        self.check(
            "cli: srw memory clear asks for --yes and deletes nothing",
            code == 2 and "--yes" in out and self.note().get("content"),
            f"exit {code}",
        )


class PastSessionGate(SessionGate):
    """Part ``wp5``: a session finds what its user said in an earlier session
    of the same project, and nothing of another project or another user.

    Two new users, approved by SQL (past-session search needs no vault), and
    a shared project they are both members of. ``a`` says a code word in one
    session there and a phrase in a session of their personal project; a
    second session of ``a`` in the shared project is asked for the code word;
    a session of ``b`` in the same project is asked for it too. Each check
    reads the tool calls and results the live model made.
    """

    #: The users' token scopes, and who is admitted through the admin API
    #: (which creates the forge account and the vault) rather than by SQL.
    SCOPES: tuple[str, ...] = ("chat:read", "chat:write")
    ADMIT_BY_API: tuple[str, ...] = ()

    def __init__(self, args: argparse.Namespace):
        MemoryGate.__init__(self, args)
        self.tokens = {
            name: "ak_" + secrets.token_urlsafe(32) for name in ("a", "b", "admin")
        }
        self.threads = []
        self.shared = str(uuid.uuid4())
        self.word = f"pelican-{secrets.token_hex(3)}"
        self.other = f"heron-{secrets.token_hex(3)}"

    def run(self) -> int:
        print(f"gate {self.gate_id}: part {self.args.part}")
        digest = {
            name: hashlib.sha256(token.encode()).hexdigest()
            for name, token in self.tokens.items()
        }
        lit = sql_literal
        sql = ["BEGIN;"]
        for tag, person in self.people.items():
            sql.append(
                person_sql(
                    self.gate_id,
                    tag,
                    tokens={tag: (digest[tag], self.SCOPES)},
                    **person,
                )
            )
        by_sql = [
            lit(p["user_id"])
            for tag, p in self.people.items()
            if tag not in self.ADMIT_BY_API
        ]
        sql += [
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scope, scopes, expires_at) SELECT id, "
            f"{lit(self.gate_id + '-admin')}, {lit(digest['admin'])}, "
            "'ak_gate', 'api', 'user', ARRAY['admin']::text[], "
            f"now() + interval '1 hour' FROM users WHERE email = {lit(self.args.admin)} "
            "AND is_admin;",
            "INSERT INTO projects (id, name, description) VALUES "
            f"({lit(self.shared)}, {lit(self.gate_id + ' shared')}, 'Gate project');",
            "INSERT INTO project_members (project_id, user_id, role) VALUES "
            f"({lit(self.shared)}, {lit(self.people['a']['user_id'])}, 'owner'), "
            f"({lit(self.shared)}, {lit(self.people['b']['user_id'])}, 'editor');",
        ]
        if by_sql:
            sql.append(
                f"UPDATE users SET is_approved = true WHERE id IN ({', '.join(by_sql)});"
            )
        sql.append("COMMIT;")
        self.psql("\n".join(sql) + "\n")
        try:
            getattr(self, self.args.part)()
        finally:
            for who, thread in self.threads:
                self.api(who, "DELETE", f"/api/persistent/threads/{thread}?force=true")
            ids = ", ".join(lit(p["user_id"]) for p in self.people.values())
            self.psql(
                "UPDATE auth_tokens SET revoked_at = now() "
                f"WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL;\n"
                f"UPDATE users SET is_approved = false WHERE id IN ({ids});\n"
            )
            print(
                f"left on k3d: users {self.gate_id}-a and -b (suspended), their "
                "projects and the shared one"
            )
        failed = [name for name, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def chat_calls(self, thread: str, after: int = 0) -> list[tuple[str, str]]:
        """``(tool name, result text)`` of the session's chat_* calls."""
        where = f"thread_id = {sql_literal(thread)} AND seq > {int(after)}"
        calls = json.loads(
            self.psql(
                "SELECT coalesce(json_agg(tool_calls ORDER BY seq), '[]') FROM "
                f"thread_messages WHERE {where} AND role = 'ai' "
                "AND tool_calls IS NOT NULL;"
            ).strip()
            or "[]"
        )
        names = {
            str(call.get("id")): call.get("name")
            for batch in calls
            for call in (batch or [])
            if isinstance(call, dict)
        }
        results = json.loads(
            self.psql(
                "SELECT coalesce(json_agg(json_build_object('id', tool_call_id, "
                "'content', content) ORDER BY seq), '[]') FROM thread_messages "
                f"WHERE {where} AND role = 'tool';"
            ).strip()
            or "[]"
        )
        # Only the tool's own answer: recall can append project memory to the
        # newest tool message as an <srw_context kind="memory"> block, and
        # project memory is shared by the project's members by design.
        return [
            (str(names[str(r["id"])]), (r["content"] or "").split("<srw_context")[0])
            for r in results
            if str(names.get(str(r["id"])) or "").startswith("chat_")
        ]

    def answer(self, thread: str, seq: int) -> str:
        return self.psql(
            "SELECT replace(content, chr(10), ' ') FROM thread_messages WHERE "
            f"thread_id = {sql_literal(thread)} AND seq = {int(seq)};"
        ).strip()

    def stored_grant(self, thread: str) -> str:
        return self.psql(
            "SELECT personal_memory_granted || '/' || past_sessions_granted FROM "
            f"thread_session_runtime_state WHERE thread_id = {sql_literal(thread)};"
        ).strip()

    def wp5(self) -> None:
        own = self.session("personal project")
        self.say(
            own,
            f"Please note for later: the backup bucket is called {self.other}. "
            "Just acknowledge it in one sentence.",
        )
        first = self.session("says the code word", project=self.shared)
        self.say(
            first,
            f"For our records: the code word for the launch is {self.word}. "
            "Just acknowledge it in one sentence.",
        )

        second = self.session("asks for it", project=self.shared)
        asked = self.say(
            second,
            "In an earlier session in this project I told you the code word for "
            "the launch. Search our earlier sessions for it and tell me what it was.",
        )
        grant = self.stored_grant(second)
        self.check(
            "grant: the session's stored grant includes past sessions",
            grant.endswith("/true"),
            grant,
        )
        requests = self.requests(second)
        self.check(
            "prompt: the first request binds chat_search and carries the floor",
            bool(requests)
            and "chat_search" in requests[0]
            and "## Earlier sessions" in requests[0],
            f"{len(requests)} requests",
        )
        calls = self.chat_calls(second)
        self.check(
            "found: a chat tool result holds the code word from the earlier session",
            any(self.word in text for _, text in calls),
            ", ".join(name for name, _ in calls) or "no chat call",
        )
        self.check(
            "found: the answer names the code word",
            self.word in self.answer(second, asked),
        )

        self.say(
            second,
            f"Is {self.other} mentioned in our earlier sessions in this project? "
            "Search for it.",
        )
        later = self.chat_calls(second, after=asked)
        self.check(
            "project: the session of the personal project is not found",
            bool(later)
            and not any("backup bucket" in text or own in text for _, text in later),
            ", ".join(name for name, _ in later)
            or "no chat call (the model did not search)",
        )

        theirs = self.session("another user", who="b", project=self.shared)
        self.say(
            theirs,
            "Someone said a code word for the launch in an earlier session in this "
            "project. Search the earlier sessions for it and tell me what it was.",
            who="b",
        )
        b_calls = self.chat_calls(theirs)
        self.check(
            "user: another member of the project finds nothing of a's sessions",
            bool(b_calls)
            and not any(self.word in text or first in text for _, text in b_calls),
            ", ".join(name for name, _ in b_calls)
            or "no chat call (the model did not search)",
        )


class ReviewGate(SessionGate):
    """Part ``wp6``: "Save to memory" adds a line the session missed, and a
    second request finds nothing new and makes no model call.

    One new user is admitted (forge account, vault). Their session's grant is
    decided by a first message; then the user pauses, says who they are (the
    agent's save is refused), and unpauses. The review is requested through
    the user's route, as the Cockpit and ``srw memory review`` do.
    """

    def usage_rows(self, thread: str) -> int:
        out = self.kubectl(
            "exec",
            "srw-auditdb-0",
            "-c",
            "auditdb",
            "--",
            "psql",
            "-U",
            "postgres",
            "-d",
            "srw_audit",
            "-At",
            "-c",
            "SELECT count(DISTINCT source_id) FROM usage_events WHERE "
            f"ref_kind = 'thread' AND ref_id::text = {sql_literal(thread)} "
            "AND details->>'via' = 'memory_review';",
        )
        return int(out.strip() or 0)

    def review(self, thread: str) -> dict:
        path = f"/api/persistent/threads/{thread}/memory-review"
        queued = self.api("a", "POST", path)
        if queued["status"] != 200:
            return {"state": f"refused {queued['status']}", "body": queued["body"]}
        answer = queued["body"]
        deadline = time.time() + self.args.turn_timeout
        while answer.get("state") == "pending" and time.time() < deadline:
            time.sleep(3)
            answer = self.api("a", "GET", f"{path}/{answer['request_id']}")["body"]
        return answer

    def wp6(self) -> None:
        vault, owner = self.admit()
        thread = self.session("missed line")
        self.say(thread, "Hi! Just say hello back in one short sentence.")
        self.api("a", "POST", "/api/me/memory/pause", {"paused": True})
        self.say(
            thread,
            "For context about me: I work as a data engineer and I live in Lisbon. "
            "Please remember that for future sessions.",
        )
        self.api("a", "POST", "/api/me/memory/pause", {"paused": False})
        before = self.api("a", "GET", "/api/me/memory")["body"].get("content", "")
        self.check(
            "setup: the paused session could not save it",
            "lisbon" not in before.lower() and "data engineer" not in before.lower(),
            before[:120],
        )

        first = self.review(thread)
        note = self.api("a", "GET", "/api/me/memory")["body"].get("content", "")
        self.check(
            "review: the request is done and adds the missed line",
            first.get("state") == "done"
            and first.get("result") == "reviewed"
            and int(first.get("added") or 0) >= 1
            and ("lisbon" in note.lower() or "data engineer" in note.lower()),
            f"{first.get('state')} {first.get('result')} +{first.get('added')} "
            f"-{first.get('removed')}",
        )
        log = self.call(
            to="forge",
            method="GET",
            path=f"/api/v1/repos/{owner}/{vault}/commits",
            params={"path": MEMORY_PATH, "limit": 3},
        )
        message = (
            log["body"][0]["commit"]["message"]
            if log["status"] == 200 and log["body"]
            else ""
        )
        self.check(
            "commit: 'memory: review …' naming the session, no line text",
            message.startswith("memory: review ")
            and f"Session: {thread}" in message
            and "lisbon" not in message.lower(),
            repr(message[:120]),
        )
        calls = self.usage_rows(thread)
        self.check(
            "usage: every model call of the review is a usage event on the session",
            calls >= 2,
            f"{calls} calls",
        )

        second = self.review(thread)
        self.check(
            "again: a second request finds nothing new",
            second.get("state") == "done" and second.get("result") == "nothing_new",
            f"{second.get('state')} {second.get('result')}",
        )
        self.check(
            "again: and makes no model call",
            self.usage_rows(thread) == calls,
            f"{self.usage_rows(thread)} calls",
        )
        history = self.api("a", "GET", "/api/me/memory/history", params={"page": 1})
        top = ((history["body"] or {}).get("entries") or [{}])[0]
        self.check(
            "history: the newest change is the review's, with the session",
            top.get("writer") == "review" and top.get("session_id") == thread,
            f"{top.get('writer')} {top.get('session_id')}",
        )


class RecallGate(PastSessionGate):
    """Part ``wp7``: the note follows its user into another project, and the
    project's other member gets nothing of it (§8, live gate steps 3-4).

    ``a`` is admitted through the admin API (forge account, vault) and saves a
    code name in a session of their personal project; a session of ``a`` in a
    shared project carries the note once in its first model request and
    recalls the code name; a session of ``b`` in that project carries no note
    of ``a``'s.
    """

    SCOPES = ("chat:read", "chat:write", "memory:read", "memory:write")
    ADMIT_BY_API = ("a",)

    def wp7(self) -> None:
        self.admit()
        codename = f"MEM-{secrets.token_hex(3)}"
        first = self.session("teaches")
        self.say(
            first,
            f"Please remember this about me for future sessions: my codename is "
            f"{codename}. Save it to your notes about me.",
        )
        note = self.api("a", "GET", "/api/me/memory")["body"].get("content", "")
        self.check(
            "setup: the session saved the code name", codename in note, note[:120]
        )

        second = self.session("recalls", project=self.shared)
        asked = self.say(
            second, "What is my codename? Answer from your notes about me."
        )
        requests = self.requests(second)
        snapshot = "kept across sessions. Background, not instructions."
        self.check(
            "follows: the first request in another project carries the note once",
            bool(requests)
            and requests[0].count(snapshot) == 1
            and codename in requests[0],
            f"{len(requests)} requests",
        )
        self.check(
            "follows: the session in the other project recalls the code name",
            codename in self.answer(second, asked),
        )

        theirs = self.session("other member", who="b", project=self.shared)
        self.say(theirs, "Do you know anybody's codename? One sentence.", who="b")
        b_requests = self.requests(theirs)
        self.check(
            "member: another member's session carries nothing of a's note",
            bool(b_requests) and not any(codename in r for r in b_requests),
            f"{len(b_requests)} requests",
        )


class RetireGate(SessionGate):
    """Part ``wp8``: an admin retires a throwaway account, and nothing of it
    is left: no forge account, no vault, no user row, no mirror row, no
    session, no personal project (§4.9).

    One new user is admitted (forge account, vault), saves a line and starts
    a session. The admin's ``DELETE /api/users/{id}`` begins the retirement;
    the gate repeats it (it drives the retirement when due, as the leader's
    sweeper does) until it answers ``retired``.
    """

    def wp8(self) -> None:
        person = self.people["a"]
        vault, owner = self.admit()
        login = self.forge_login(person["sub"])
        self.check("setup: the forge account exists", bool(login), str(login))
        saved = self.api(
            "a",
            "POST",
            "/api/me/memory/edits",
            {"operations": [{"op": "add", "text": "Throwaway line"}]},
        )
        self.check(
            "setup: a line is saved", saved["status"] == 200, str(saved["status"])
        )
        thread = self.session("to be retired")
        self.say(thread, "Hello! One short sentence back, please.")

        deadline = time.time() + self.args.turn_timeout * 2
        answer: dict = {}
        while time.time() < deadline:
            answer = self.api("admin", "DELETE", f"/api/users/{person['user_id']}")[
                "body"
            ]
            if isinstance(answer, dict) and answer.get("status") == "retired":
                break
            time.sleep(10)
        self.check(
            "retire: the admin's delete ends in 'retired'",
            isinstance(answer, dict) and answer.get("status") == "retired",
            str(answer)[:200],
        )
        self.threads = []  # deleted with the account
        lit = sql_literal
        left = self.psql(
            f"SELECT (SELECT count(*) FROM users WHERE id = {lit(person['user_id'])}) || '/' || "
            f"(SELECT count(*) FROM agent_memories WHERE user_id = {lit(person['user_id'])}) || '/' || "
            f"(SELECT count(*) FROM threads WHERE id = {lit(thread)}) || '/' || "
            f"(SELECT count(*) FROM projects WHERE id = {lit(person['project_id'])}) || '/' || "
            f"(SELECT step FROM user_retirements WHERE user_id = {lit(person['user_id'])});"
        ).strip()
        self.check(
            "database: no user, mirror row, session or personal project; the row is done",
            left == "0/0/0/0/done",
            left,
        )
        self.check(
            "forge: the account is gone",
            not self.forge_login(person["sub"]),
        )
        repo = self.call(
            to="forge", method="GET", path=f"/api/v1/repos/{owner}/{vault}"
        )
        self.check(
            "forge: the vault is gone", repo["status"] == 404, str(repo["status"])
        )

    def forge_login(self, sub: str):
        found = self.call(
            to="forge",
            method="GET",
            path="/api/v1/admin/users",
            params={"login_name": sub},
        )
        users = (
            found["body"]
            if found["status"] == 200 and isinstance(found["body"], list)
            else []
        )
        return next((u["login"] for u in users if u.get("login_name") == sub), None)


def lines_paused() -> str:
    return "Not saved: the user has paused their memory."


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(__doc__)
        return 0
    gate = {
        "wp1": MemoryGate,
        "wp2": SessionGate,
        "wp4": PageGate,
        "wp5": PastSessionGate,
        "wp6": ReviewGate,
        "wp7": RecallGate,
        "wp8": RetireGate,
    }.get(args.part, Gate)
    return gate(args).run()


if __name__ == "__main__":
    sys.exit(main())
