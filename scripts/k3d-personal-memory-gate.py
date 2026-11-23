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
import re
import secrets
import subprocess
import sys
import time
import uuid

CONTEXT = "k3d-srw"
NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
PARTS = ("wp0",)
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
import json, os, sys
import httpx
calls = json.load(sys.stdin)
forge = os.environ.get("GITEA_INTERNAL_URL") or os.environ["GITEA_URL"]
auth = (os.environ["GITEA_ADMIN_USER"], os.environ["GITEA_ADMIN_PASSWORD"])
out = []
with httpx.Client(timeout=60) as client:
    for call in calls:
        headers = {}
        if call["to"] == "api":
            url = "http://localhost:8085" + call["path"]
            headers["Authorization"] = "Bearer " + call["token"]
            kwargs = {}
        else:
            url = forge.rstrip("/") + call["path"]
            kwargs = {"auth": auth}
            if call.get("sudo"):
                headers["Sudo"] = call["sudo"]
        if call.get("path", "").startswith("/api/v1/") and call["to"] == "forge":
            kwargs["params"] = call.get("params")
        response = client.request(
            call["method"], url, json=call.get("json"), headers=headers, **kwargs
        )
        try:
            body = response.json()
        except ValueError:
            body = response.text[:500]
        out.append({"status": response.status_code, "body": body})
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

    def calls(self, *requests: dict) -> list[dict]:
        payload = []
        for request in requests:
            request = dict(request)
            if request["to"] == "api":
                request["token"] = self.tokens[request.pop("as")]
            payload.append(request)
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


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(__doc__)
        return 0
    return Gate(args).run()


if __name__ == "__main__":
    sys.exit(main())
