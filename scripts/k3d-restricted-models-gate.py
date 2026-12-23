#!/usr/bin/env python3
"""Local k3d gate for restricted models (knowledge-base/knowledge/features/
restricted_models.md, WP7).

Proves the acceptance list against the running orchestrator, through the same
HTTP API the Cockpit, the CLI and MCP use:

* A1  who sees the model in ``GET /api/models`` (U yes, V no, admin yes);
* A2  V is refused at create (job, session) with the model named;
* A3  V's account default naming it falls back to an allowed model, with a
      notice recorded on the job;
* A4  a project on the list opens it for that project's editors only;
* A5  ``model_selection`` and the list both hold (neither widens the other);
* A9  Preferences refuse it with ``model.not_allowed``;
* A12 it can't be a system default, and a default can't be restricted (409);
* A13 a non-admin's uncatalogued model with an explicit provider is refused
      at start (D8);
* A14 with user-defined experts switched off, V's job on it is refused at
      start (D9);
* A16 no deny list reaches a client, and a foreign project is refused.

One job really runs (U's, on the restricted model in its project); every
other job is refused before any model is called. Without ``--run --confirm
LOCAL-K3D-DISPOSABLE`` it prints this plan and touches nothing.

Fixtures (two users with personal access tokens, three projects, one
restricted catalog row) are created per run and removed at the end: the
model row (its list cascades), the projects, the jobs; the users' tokens are
revoked and the users suspended (account retirement removes them later), and
the ``user_experts`` switch is restored. Run it from the repository root:

    .venv/bin/python scripts/k3d-restricted-models-gate.py --run \\
        --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import re
import secrets
import ssl
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
LOCAL_CONTEXT = "k3d-srw"
LOCAL_NAMESPACE = "srw"
BASE_URL = "https://localhost"
_GATE_ID = re.compile(r"^rmg-[0-9a-f]{8}$")
#: The served (upstream) model the restricted row sends: a model that answers
#: on local k3d through the system openai key.
SERVED_MODEL = "gpt-5-mini"
PAT_SCOPES = ("admin", "jobs:read", "jobs:write", "projects:write", "chat:write")

PLAN = """\
Restricted-models gate (local k3d only). With --run --confirm {confirm} it will:
  1. create users U and V (database rows with personal access tokens) and
     projects P (V editor), Q (V editor) and R (V viewer);
  2. create catalog row {served}-<gate id> serving {served}, restricted, and
     list U and project P for it;
  3. check A1, A2, A4, A5, A9, A12, A16 through the API (no model is called);
  4. run one tiny job as V in P on the restricted model (it calls {served});
  5. check A3, A13 and A14 (refused before any model is called);
  6. remove the model row, the projects and the jobs, revoke the tokens,
     suspend the users and restore the user_experts switch.
"""


def sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    text = str(value)
    if "\x00" in text:
        raise ValueError("NUL in a SQL literal")
    return "'" + text.replace("'", "''") + "'"


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run", action="store_true")
    p.add_argument("--confirm", default="")
    p.add_argument("--context", default=LOCAL_CONTEXT)
    p.add_argument("--namespace", default=LOCAL_NAMESPACE)
    p.add_argument("--admin-user", default="test")
    p.add_argument("--admin-password", default="srw-k3d-dev-test")
    p.add_argument("--gate-id", default="")
    p.add_argument("--keep", action="store_true", help="leave the fixtures")
    return p


def refusal(args: argparse.Namespace) -> str | None:
    if args.context != LOCAL_CONTEXT:
        return f"--context must be {LOCAL_CONTEXT}"
    if args.namespace != LOCAL_NAMESPACE:
        return f"--namespace must be {LOCAL_NAMESPACE}"
    if args.run and args.confirm != LOCAL_CONFIRMATION:
        return f"--run needs --confirm {LOCAL_CONFIRMATION}"
    if args.confirm and not args.run:
        return "--confirm without --run"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like rmg-<8 hex digits>"
    return None


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "rmg-" + secrets.token_hex(4)
        self.kubectl = (
            "kubectl",
            "--context",
            args.context,
            "--namespace",
            args.namespace,
        )
        self.results: list[tuple[str, bool, str]] = []
        self.ctx = ssl.create_default_context()
        self.ctx.check_hostname = False
        self.ctx.verify_mode = ssl.CERT_NONE
        self.people: dict[str, dict[str, str]] = {}
        self.projects: dict[str, str] = {}
        self.jobs: list[str] = []
        self.model_row: str | None = None
        self.model_id = f"{SERVED_MODEL}-{self.gate_id}"
        self.user_experts_before: str | None = None

    # -- plumbing ---------------------------------------------------------
    def psql(self, sql: str) -> str:
        result = subprocess.run(
            [
                *self.kubectl,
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
            ],
            input=sql,
            capture_output=True,
            text=True,
            timeout=120,
        )
        if result.returncode:
            raise RuntimeError(result.stderr.strip())
        return result.stdout.strip()

    def call(self, token: str, method: str, path: str, body: Any = None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(
            BASE_URL + path,
            data=data,
            method=method,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
        )
        try:
            with urllib.request.urlopen(request, context=self.ctx, timeout=90) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                return error.code, json.loads(raw)
            except ValueError:
                return error.code, raw.decode(errors="replace")[:300]

    def check(self, name: str, ok: bool, detail: Any = "") -> bool:
        self.results.append((name, bool(ok), str(detail)[:300]))
        print(
            ("PASS " if ok else "FAIL ")
            + name
            + (f"  [{detail}]" if detail != "" else ""),
            flush=True,
        )
        return bool(ok)

    def admin_token(self) -> str:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )

    # -- fixtures ---------------------------------------------------------
    def make_person(self, tag: str) -> dict[str, str]:
        person = {
            "id": str(uuid.uuid4()),
            "project": str(uuid.uuid4()),
            "name": f"{self.gate_id}-{tag}",
            "token": "ak_" + secrets.token_urlsafe(32),
        }
        digest = hashlib.sha256(person["token"].encode()).hexdigest()
        scopes = "ARRAY[" + ",".join(sql_literal(s) for s in PAT_SCOPES) + "]::text[]"
        lit = sql_literal
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, description, is_default) VALUES ({lit(person['project'])}, {lit(person['name'])}, 'Default project', true);\n"
            "INSERT INTO users (id, display_name, email, preferred_username, keycloak_sub, is_approved, default_project_id) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(person['name'] + '@example.invalid')}, {lit(person['name'])}, {lit(str(uuid.uuid4()))}, true, {lit(person['project'])});\n"
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(person['project'])}, {lit(person['id'])}, 'owner');\n"
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, scope, scopes, expires_at) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(digest)}, 'ak_gate', 'api', 'user', {scopes}, now() + interval '3 hours');\n"
            "COMMIT;\n"
        )
        return person

    def make_project(self, tag: str, members: list[tuple[str, str]]) -> str:
        """A project with the gate's members and the admin as its owner: the
        orchestrator's startup manifest migration refuses a project that has
        members but no owner, and that refusal stops the orchestrator."""
        project_id = str(uuid.uuid4())
        lit = sql_literal
        members = [(self.admin_id, "owner"), *members]
        rows = "".join(
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(project_id)}, {lit(user)}, {lit(role)});\n"
            for user, role in members
        )
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, description) VALUES ({lit(project_id)}, {lit(f'{self.gate_id} {tag}')}, 'restricted-models gate');\n"
            + rows
            + "COMMIT;\n"
        )
        self.projects[tag] = project_id
        return project_id

    def chat_ids(self, listing: Any) -> set[str]:
        groups = (
            (listing or {}).get("groups") or [] if isinstance(listing, dict) else []
        )
        return {model for group in groups for model in group.get("models") or []}

    def wait_job(
        self, job_id: str, *, until: tuple[str, ...], timeout: float = 240
    ) -> dict:
        deadline = time.time() + timeout
        row: dict = {}
        while time.time() < deadline:
            _status, row = self.call(self.admin, "GET", f"/api/jobs/{job_id}")
            if isinstance(row, dict) and row.get("status") in until:
                return row
            time.sleep(5)
        return row if isinstance(row, dict) else {}

    def job_error(self, job_id: str) -> str:
        return self.psql(
            "SELECT COALESCE(error_message, '') || ' ' || COALESCE(error_details::text, '') "
            f"FROM jobs WHERE id = {sql_literal(job_id)}"
        )

    def create_job(
        self,
        token: str,
        *,
        project: str | None,
        model: str | None = None,
        provider: str | None = None,
        description: str = "Reply with READY.",
    ) -> tuple[int, Any]:
        llm: dict[str, Any] = {}
        if model:
            llm["model"] = model
        if provider:
            llm["provider"] = provider
        body: dict[str, Any] = {"description": description}
        if llm:
            body["config_override"] = {"llm": llm}
        if project:
            body["project_id"] = project
        status, job = self.call(token, "POST", "/api/jobs", body)
        if isinstance(job, dict) and job.get("id"):
            self.jobs.append(str(job["id"]))
        return status, job

    # -- the run ----------------------------------------------------------
    def run(self) -> int:
        print(f"gate {self.gate_id}")
        self.admin = self.admin_token()
        self.admin_id = self.psql(
            "SELECT id FROM users WHERE is_admin AND keycloak_sub IS NOT NULL "
            f"AND preferred_username = {sql_literal(self.args.admin_user)} LIMIT 1"
        ) or self.psql(
            "SELECT id FROM users WHERE is_admin AND display_name = "
            f"{sql_literal(self.args.admin_user)} LIMIT 1"
        )
        if not self.admin_id:
            raise RuntimeError("the admin user is not in the database")
        try:
            self.setup()
            self.checks()
        finally:
            if not self.args.keep:
                self.cleanup()
        failed = [n for n, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def setup(self) -> None:
        self.people["U"] = self.make_person("u")
        self.people["V"] = self.make_person("v")
        # W edits no listed project, so even W's save scope leaves it out.
        self.people["W"] = self.make_person("w")
        u, v = self.people["U"]["id"], self.people["V"]["id"]
        self.make_project("P", [(v, "editor")])
        self.make_project("Q", [(v, "editor"), (u, "editor")])
        self.make_project("R", [(v, "viewer")])
        family = (
            self.psql(
                f"SELECT family FROM models WHERE model_id = {sql_literal(SERVED_MODEL)}"
            )
            or "default"
        )
        status, row = self.call(
            self.admin,
            "POST",
            "/api/admin/providers/models",
            {
                "provider_kind": "system",
                "provider_ref": "openai",
                "model_id": self.model_id,
                "served_model_id": SERVED_MODEL,
                "display_label": f"Gate {self.gate_id}",
                "capabilities": ["chat", "auxiliary"],
                "family": family,
                "access": "restricted",
            },
        )
        if not self.check(
            "setup: create the restricted catalog row",
            status == 200 and row.get("access") == "restricted",
            status,
        ):
            raise RuntimeError(f"catalog create failed: {row}")
        self.model_row = row["id"]
        status, access = self.call(
            self.admin,
            "PUT",
            f"/api/admin/providers/models/{self.model_row}/access",
            {
                "access": "restricted",
                "user_ids": [u],
                "project_ids": [self.projects["P"]],
            },
        )
        self.check(
            "setup: list U and project P",
            status == 200
            and len(access["users"]) == 1
            and len(access["projects"]) == 1,
            status,
        )
        self.user_experts_before = (
            self.psql(
                "SELECT value::text FROM system_settings WHERE key = 'user_experts'"
            )
            or None
        )

    def checks(self) -> None:
        x = self.model_id
        U, V = self.people["U"]["token"], self.people["V"]["token"]
        W = self.people["W"]["token"]
        P, Q, R = self.projects["P"], self.projects["Q"], self.projects["R"]

        # A1: who sees it.
        _s, mine = self.call(U, "GET", "/api/models")
        self.check("A1: U sees the model", x in self.chat_ids(mine))
        _s, theirs = self.call(W, "GET", "/api/models")
        self.check(
            "A1: W (no listed project) does not, and the list says it was filtered",
            x not in self.chat_ids(theirs) and theirs.get("filtered") is True,
        )
        _s, save_scope = self.call(V, "GET", "/api/models")
        self.check(
            "A1: V's save scope counts P, a project V edits that is on the list",
            x in self.chat_ids(save_scope),
        )
        _s, everything = self.call(self.admin, "GET", "/api/models")
        self.check("A1: the admin does", x in self.chat_ids(everything))

        # A4 (lists): a project on the list opens it for its editors only.
        _s, in_p = self.call(V, "GET", f"/api/models?project_id={P}")
        self.check("A4: V sees it with P selected", x in self.chat_ids(in_p))
        _s, in_q = self.call(V, "GET", f"/api/models?project_id={Q}")
        self.check("A4: V does not with Q selected", x not in self.chat_ids(in_q))
        status, in_r = self.call(V, "GET", f"/api/models?project_id={R}")
        self.check(
            "A4: a viewer of R gets 200 without it",
            status == 200 and x not in self.chat_ids(in_r),
            status,
        )

        # A16: no disclosure.
        _s, caps = self.call(V, "GET", "/api/users/me/capabilities")
        self.check(
            "A16: /me/capabilities carries no deny list",
            "model_denied" not in json.dumps(caps) and x not in json.dumps(caps),
        )
        status, _ = self.call(V, "GET", f"/api/models?project_id={uuid.uuid4()}")
        self.check("A16: a foreign project is refused", status in (403, 404), status)

        # A2: V is refused at create, naming the model.
        status, body = self.create_job(V, project=Q, model=x)
        self.check(
            "A2: V's job on it is refused at create",
            status == 422 and "not available to you" in json.dumps(body),
            status,
        )
        status, body = self.call(
            V,
            "POST",
            "/api/persistent/threads",
            {"title": "gate", "model": x, "project_id": Q},
        )
        self.check(
            "A2: V's session on it is refused at create",
            status == 422 and x in json.dumps(body),
            status,
        )

        # A9: Preferences.
        status, body = self.call(
            W, "PATCH", "/api/settings/preferences", {"default_model": x}
        )
        self.check(
            "A9: Preferences refuse it with model.not_allowed",
            status == 400
            and (body or {}).get("detail", {}).get("code") == "model.not_allowed",
            status,
        )

        # A12: never a system default.
        status, body = self.call(
            self.admin, "PUT", "/api/admin/providers/defaults/chat", {"model": x}
        )
        self.check(
            "A12: Settings → Models → Defaults refuses it",
            status == 400 and "restricted" in json.dumps(body),
            status,
        )
        pinned = self.psql(
            "SELECT value->>'model' FROM system_settings WHERE key = 'llm.default_chat_model'"
        )
        pinned_row = (
            self.psql(f"SELECT id FROM models WHERE model_id = {sql_literal(pinned)}")
            if pinned
            else ""
        )
        if pinned_row:
            status, body = self.call(
                self.admin,
                "PUT",
                f"/api/admin/providers/models/{pinned_row}/access",
                {"access": "restricted"},
            )
            self.check(
                "A12: restricting the chat default is a 409 naming the kinds",
                status == 409 and "chat" in json.dumps(body),
                status,
            )

        # A5: both settings hold.
        lit = sql_literal
        self.psql(
            "INSERT INTO capability_grants (scope_kind, scope_id, key, value_json) VALUES "
            f"('user', {lit(self.people['U']['id'])}, 'model_selection', {lit(json.dumps([pinned or SERVED_MODEL]))}::jsonb)\n"
            "ON CONFLICT (scope_kind, scope_id, key) DO UPDATE SET value_json = EXCLUDED.value_json;\n"
        )
        status, body = self.create_job(U, project=Q, model=x)
        self.check("A5: a list without it refuses U too", status == 422, status)
        self.psql(
            f"DELETE FROM capability_grants WHERE scope_kind = 'user' AND scope_id = {lit(self.people['U']['id'])} AND key = 'model_selection';\n"
        )

        # A3: an account default naming it falls back, with a notice.
        self.psql(
            f"UPDATE users SET settings = COALESCE(settings, '{{}}'::jsonb) || {lit(json.dumps({'default_model': x}))}::jsonb "
            f"WHERE id = {lit(self.people['V']['id'])};\n"
        )
        status, job = self.create_job(V, project=Q)
        if self.check(
            "A3: V's job with the default is admitted", status == 200, status
        ):
            # The job's frozen configuration is its execution snapshot.
            resolved = self.psql(
                "SELECT jsonb_path_query_first(resolved, '$.**.llm.model') #>> '{}', "
                "jsonb_path_query_first(resolved, '$.**.agent._model_notices')::text "
                f"FROM srw_execution_specs WHERE work_id = {lit(job['id'])}"
            )
            model, _, notices = resolved.partition("|")
            self.check("A3: it runs on another model", model and model != x, model)
            self.check(
                "A3: the job records the notice",
                x in notices and "not_allowed" in notices,
                notices,
            )
            self.call(self.admin, "DELETE", f"/api/jobs/{job['id']}")

        # A13 (D8): an uncatalogued id with an explicit provider.
        status, job = self.create_job(
            V, project=Q, model=f"{SERVED_MODEL}-no-such-row", provider="openai"
        )
        if self.check(
            "A13: admitted at create (Layer 3 decides)", status == 200, status
        ):
            row = self.wait_job(
                job["id"], until=("failed", "completed", "pending_review")
            )
            error = self.job_error(job["id"])
            self.check(
                "A13: refused at start, never routed",
                row.get("status") == "failed" and "not configured" in error,
                f"{row.get('status')}: {error[:160]}",
            )

        # A14 (D9): user-defined experts switched off.
        self.psql(
            "INSERT INTO system_settings (key, value) VALUES ('user_experts', '{\"enabled\": false}'::jsonb) "
            "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;\n"
        )
        try:
            status, job = self.create_job(V, project=Q, model=x)
            if status == 200:
                row = self.wait_job(
                    job["id"], until=("failed", "completed", "pending_review")
                )
                error = self.job_error(job["id"])
                self.check(
                    "A14: refused at start with the switch off",
                    row.get("status") == "failed" and "not available to you" in error,
                    f"{row.get('status')}: {error[:160]}",
                )
            else:
                self.check(
                    "A14: refused at create with the switch off",
                    status == 422 and x in json.dumps(job),
                    status,
                )
        finally:
            self.restore_user_experts()

        # A4 (runs): V's job in P on the restricted model really runs.
        status, job = self.create_job(
            V,
            project=P,
            model=x,
            description="Reply with the single word READY and finish. Do not use any tools.",
        )
        if self.check("A4: V's job in P on it is admitted", status == 200, status):
            row = self.wait_job(
                job["id"], until=("failed", "completed", "pending_review"), timeout=600
            )
            self.check(
                "A4: it runs to the end",
                row.get("status") in ("completed", "pending_review"),
                f"{row.get('status')}: {self.job_error(job['id'])[:160]}",
            )

    # -- cleanup ----------------------------------------------------------
    def restore_user_experts(self) -> None:
        if self.user_experts_before is None:
            self.psql("DELETE FROM system_settings WHERE key = 'user_experts';\n")
        else:
            self.psql(
                f"UPDATE system_settings SET value = {sql_literal(self.user_experts_before)}::jsonb WHERE key = 'user_experts';\n"
            )

    def cleanup(self) -> None:
        lit = sql_literal
        for job_id in self.jobs:
            self.call(self.admin, "DELETE", f"/api/jobs/{job_id}")
        if self.model_row:
            self.call(
                self.admin, "DELETE", f"/api/admin/providers/models/{self.model_row}"
            )
        statements = []
        for project_id in self.projects.values():
            # Its jobs keep it referenced: archived, not deleted.
            statements.append(
                f"UPDATE projects SET status = 'archived' WHERE id = {lit(project_id)};"
            )
        statements.append(
            f"UPDATE auth_tokens SET revoked_at = now() WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL;"
        )
        statements.append(
            f"UPDATE users SET is_approved = false, settings = settings - 'default_model' WHERE email LIKE {lit(self.gate_id + '-%@example.invalid')};"
        )
        try:
            self.psql("\n".join(statements) + "\n")
        except RuntimeError as error:  # a project still has a job: left for the sweeper
            print(f"cleanup: {error}", file=sys.stderr)
        print(
            f"left on k3d: users {self.gate_id}-u/-v/-w (suspended) with their "
            "personal projects, and the archived projects P, Q, R with their jobs"
        )


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(PLAN.format(confirm=LOCAL_CONFIRMATION, served=SERVED_MODEL))
        return 0
    return Gate(args).run()


if __name__ == "__main__":
    sys.exit(main())
