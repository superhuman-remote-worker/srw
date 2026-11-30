#!/usr/bin/env python3
"""Local k3d gate for skills on an expert (knowledge-base/knowledge/features/
expert_skills.md, acceptance A1-A10).

Proves the acceptance list against the running orchestrator and agents,
through the same HTTP API the Cockpit, the CLI and MCP use:

* save:     a malformed list, the reserved app-guide, an unknown name and
            another user's private skill are refused when an expert is saved
            (422); ``skills: null`` is stored as ``[]``;
* A1        an expert without ``skills`` runs with the default list;
* A2        ``skills: []`` runs with no list and no ``use_skill``;
* A3/A4     a list runs with exactly those skills; a bound inline skill is
            frozen verbatim (its ``{% %}`` intact), marked unrendered, and
            keeps its reference file; ``use_skill`` is bound;
* A6        ``srw apply -f examples/manifests/expert-with-skills.yaml``
            stores the ``file:`` folder inline, and a job from it runs with it;
* A8        a job naming another user's private skill is refused at
            creation, with a message naming it;
* A9        a roster child declaring skills gets its own list;
* A10       a stored ``tools.skills: []`` (legacy) means no skills.

Jobs really run (``Reply with READY.`` on gpt-5-mini through the system
key); every refusal happens before any model is called. Without ``--run
--confirm LOCAL-K3D-DISPOSABLE`` it prints this plan and touches nothing.

Fixtures (two users with personal access tokens, one private skill, five
experts, one manifest Expert) are created per run and removed at the end;
the users' tokens are revoked and the users suspended. Run it from the
repository root:

    .venv/bin/python scripts/k3d-expert-skills-gate.py --run \\
        --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import secrets
import ssl
import subprocess
import sys
import tempfile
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
#: The CLI talks to the API host, as scripts/k3d-cli-gate.py does.
CLI_SERVER = "https://api.localhost"
REPO = Path(__file__).resolve().parents[1]
_GATE_ID = re.compile(r"^esg-[0-9a-f]{8}$")
SERVED_MODEL = "gpt-5-mini"
PAT_SCOPES = (
    "admin",
    "jobs:read",
    "jobs:write",
    "projects:write",
    "chat:write",
    "resources:read",
    "resources:write",
)
RAW_MARKER = "{% if has_shell %}KEPT-RAW{% endif %}"

PLAN = """\
Expert-skills gate (local k3d only). With --run --confirm {confirm} it will:
  1. create users U and V (database rows with personal access tokens) and a
     private DB skill owned by U;
  2. check the save-time refusals through POST /api/experts (no model call);
  3. create five experts for U (a list, none, null, default, legacy) and run
     one tiny job each on {served}, then read each job's frozen config;
  4. refuse V's job that names U's private skill (no model call);
  5. build the srw CLI, apply examples/manifests/expert-with-skills.yaml as U,
     check it is stored inline and run one job with it;
  6. delete the jobs, experts, manifest and skill, revoke the tokens and
     suspend the users.
"""


def sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    text = str(value)
    if "\x00" in text:
        raise ValueError("NUL in a SQL literal")
    return "'" + text.replace("'", "''") + "'"


def skill_md(name: str, body: str, description: str = "Gate skill.") -> str:
    return f"---\nname: {name}\ndescription: {description}\n---\n{body}\n"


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
        return "--gate-id looks like esg-<8 hex digits>"
    return None


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "esg-" + secrets.token_hex(4)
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
        self.jobs: list[str] = []
        self.experts: list[str] = []
        self.skill_id: str | None = None
        self.manifest_uid: str | None = None
        self.manifest_version = "1"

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
            + (f"  [{str(detail)[:300]}]" if detail != "" else ""),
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

    def wait_job(self, job_id: str, timeout: float = 600) -> dict:
        deadline = time.time() + timeout
        row: dict = {}
        while time.time() < deadline:
            _status, row = self.call(self.admin, "GET", f"/api/jobs/{job_id}")
            if isinstance(row, dict) and row.get("status") in (
                "completed",
                "failed",
                "pending_review",
                "paused",
            ):
                return row
            time.sleep(5)
        return row if isinstance(row, dict) else {}

    def frozen(self, job_id: str) -> dict:
        """The blob frozen at admission (the execution spec's resolved config)."""
        raw = self.psql(
            "SELECT (resolved->'spec'->'execution'->'expert'->'inline'->'runtime'"
            "->'config'->'resolved')::text FROM srw_execution_specs WHERE work_id = "
            f"{sql_literal(job_id)} ORDER BY generation DESC LIMIT 1"
        )
        return json.loads(raw) if raw else {}

    def job_error(self, job_id: str) -> str:
        return self.psql(
            "SELECT COALESCE(error_message, '') FROM jobs WHERE id = "
            f"{sql_literal(job_id)}"
        )

    def create_expert(self, token: str, name: str, config: dict) -> tuple[int, Any]:
        status, body = self.call(
            token,
            "POST",
            "/api/experts",
            {
                "name": name,
                "display_name": name,
                "expert_type": "worker",
                "description": "expert-skills gate",
                "config": config,
            },
        )
        if status == 200 and isinstance(body, dict) and body.get("id"):
            self.experts.append(str(body["id"]))
        return status, body

    def run_job(self, token: str, expert: str, project: str) -> dict:
        status, job = self.call(
            token,
            "POST",
            "/api/jobs",
            {
                "description": "Reply with the single word READY and finish. Do not use any tools.",
                "expert": expert,
                "project_id": project,
                "config_override": {"llm": {"model": SERVED_MODEL}},
            },
        )
        if status != 200 or not isinstance(job, dict) or not job.get("id"):
            return {"_status": status, "_body": job}
        self.jobs.append(str(job["id"]))
        row = self.wait_job(job["id"])
        row["_frozen"] = self.frozen(job["id"])
        return row

    # -- the run ----------------------------------------------------------
    def run(self) -> int:
        print(f"gate {self.gate_id}")
        self.admin = self.admin_token()
        try:
            self.setup()
            self.save_checks()
            self.job_checks()
            self.manifest_checks()
        finally:
            if not self.args.keep:
                self.cleanup()
        failed = [n for n, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def setup(self) -> None:
        self.people["U"] = self.make_person("u")
        self.people["V"] = self.make_person("v")
        U = self.people["U"]["token"]
        self.private_name = f"gate-private-{self.gate_id[4:]}"
        status, skill = self.call(
            U,
            "POST",
            "/api/skills",
            {"files": {"SKILL.md": skill_md(self.private_name, "U's private method.")}},
        )
        if not (status == 200 and isinstance(skill, dict) and skill.get("id")):
            raise RuntimeError(f"cannot create U's private skill: {status} {skill}")
        self.skill_id = str(skill["id"])

    def save_checks(self) -> None:
        U = self.people["U"]["token"]
        V = self.people["V"]["token"]
        for label, skills in (
            ("a string", "all"),
            ("the reserved app-guide", [{"$ref": "app-guide"}]),
            ("an unknown name", [{"$ref": "no-such-skill-anywhere"}]),
            ("two sources", [{"$ref": "code-review", "file": "x"}]),
        ):
            status, body = self.create_expert(
                U, f"{self.gate_id}-bad", {"skills": skills}
            )
            self.check(f"save: {label} is refused", status == 422, f"{status} {body}")
        status, body = self.create_expert(
            V, f"{self.gate_id}-steal", {"skills": [{"$ref": self.skill_id}]}
        )
        self.check(
            "save (D3): V cannot save an expert naming U's private skill",
            status == 422 and self.skill_id in json.dumps(body),
            f"{status} {body}",
        )
        status, body = self.create_expert(
            U, f"{self.gate_id}-null", {"phases": False, "skills": None}
        )
        stored = None
        if status == 200:
            _s, source = self.call(U, "GET", f"/api/experts/{body['id']}/source")
            stored = (source or {}).get("config", {}).get("skills", "absent")
        self.check("save (D2): skills: null is stored as []", stored == [], stored)

    def job_checks(self) -> None:
        U = self.people["U"]
        V = self.people["V"]
        house = {
            "inline": {
                "files": [
                    {
                        "path": "SKILL.md",
                        "content": skill_md("house-style", RAW_MARKER),
                    },
                    {"path": "references/r.md", "content": "reference text"},
                ]
            },
            "trigger": "phase_start:strategic",
        }
        experts = {
            "list": {
                "phases": False,
                "skills": [
                    {"$ref": "code-review"},
                    {"$ref": self.skill_id},
                    house,
                ],
                "subagents": {
                    "roster": {
                        "helper": {"skills": [{"$ref": "brainstorming"}]},
                    }
                },
            },
            "none": {"phases": False, "skills": []},
            "default": {"phases": False},
            "legacy": {"phases": False, "tools": {"skills": []}},
        }
        ids: dict[str, str] = {}
        for key, config in experts.items():
            status, body = self.create_expert(
                U["token"], f"{self.gate_id}-{key}", config
            )
            if self.check(
                f"save: the '{key}' expert is stored", status == 200, f"{status} {body}"
            ):
                ids[key] = str(body["id"])

        if "list" in ids:
            row = self.run_job(U["token"], ids["list"], U["project"])
            blob = row.get("_frozen") or {}
            skills = blob.get("skills") or {}
            menu = [m.get("name") for m in skills.get("menu") or []]
            self.check(
                "A3: the list job runs",
                row.get("status") in ("completed", "pending_review"),
                f"{row.get('status')} {row.get('_status', '')} {row.get('_body', '')} {self.job_error(row.get('id', '')) if row.get('id') else ''}",
            )
            self.check(
                "A3: its list is exactly the listed, untriggered skills",
                menu == ["code-review", self.private_name],
                menu,
            )
            tools = ((blob.get("agent") or {}).get("tools") or {}).get("skills")
            self.check("A3: use_skill is bound", tools == ["use_skill"], tools)
            body = (blob.get("instructions") or {}).get("house-style", "")
            self.check(
                "A4: the bound inline skill is frozen verbatim",
                RAW_MARKER in body,
                body[:120],
            )
            self.check(
                "A4: it is marked unrendered",
                skills.get("unrendered") == ["house-style"],
                skills.get("unrendered"),
            )
            self.check(
                "A4: it keeps its reference file, not its SKILL.md",
                (skills.get("files") or {}).get("house-style")
                == {"references/r.md": "reference text"},
                (skills.get("files") or {}).get("house-style"),
            )
            bindings = [
                e
                for e in (blob.get("agent") or {}).get("instruction_files") or []
                if e.get("skill") == "house-style"
            ]
            self.check(
                "A4: the binding is in instruction_files",
                bool(bindings)
                and bindings[0].get("trigger") == "phase_start:strategic",
                bindings,
            )
            roster = ((blob.get("agent") or {}).get("subagents") or {}).get(
                "roster"
            ) or {}
            child = (roster.get("helper") or {}).get("_resolved_skills") or {}
            self.check(
                "A9: the roster child has its own list",
                [m.get("name") for m in child.get("menu") or []] == ["brainstorming"],
                child.get("menu"),
            )
            if row.get("id"):
                _s, chat = self.call(U["token"], "GET", f"/api/jobs/{row['id']}/chat")
                text = json.dumps(chat)
                self.check(
                    "A4: the agent received the bound text with its {% %} intact",
                    "KEPT-RAW" in text and "has_shell" in text,
                    "found" if "KEPT-RAW" in text else "KEPT-RAW not in the job's chat",
                )

        for key, label in (
            ("none", "A2: skills: []"),
            ("legacy", "A10: legacy tools.skills: []"),
        ):
            if key not in ids:
                continue
            row = self.run_job(U["token"], ids[key], U["project"])
            blob = row.get("_frozen") or {}
            tools = ((blob.get("agent") or {}).get("tools") or {}).get("skills")
            menu = ((blob.get("skills") or {}).get("menu")) or []
            self.check(
                f"{label} runs",
                row.get("status") in ("completed", "pending_review"),
                row.get("status"),
            )
            self.check(
                f"{label} freezes no list", menu == [], [m.get("name") for m in menu]
            )
            if key == "none":
                # The legacy switch keeps use_skill for a framework read gate,
                # as it always did; a declared `skills: []` does not.
                self.check(f"{label} binds no use_skill", tools == [], tools)

        if "default" in ids:
            row = self.run_job(U["token"], ids["default"], U["project"])
            blob = row.get("_frozen") or {}
            names = {
                m.get("name") for m in (blob.get("skills") or {}).get("menu") or []
            }
            tools = ((blob.get("agent") or {}).get("tools") or {}).get("skills")
            self.check(
                "A1: no skills key runs with the default list",
                {"code-review", "brainstorming", self.private_name} <= names,
                sorted(names)[:12],
            )
            self.check("A1: use_skill is bound", tools == ["use_skill"], tools)

        status, body = self.call(
            V["token"],
            "POST",
            "/api/jobs",
            {
                "description": "Reply with READY.",
                "project_id": V["project"],
                "config_override": {"skills": [{"$ref": self.skill_id}]},
            },
        )
        if isinstance(body, dict) and body.get("id"):
            self.jobs.append(str(body["id"]))
        self.check(
            "A8: V's job naming U's private skill is refused at creation",
            status == 422 and "cannot see" in json.dumps(body),
            f"{status} {str(body)[:200]}",
        )

    def manifest_checks(self) -> None:
        U = self.people["U"]
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / "srw"
            build = subprocess.run(
                ["go", "build", "-o", str(binary), "."],
                cwd=REPO / "cli",
                capture_output=True,
                text=True,
                timeout=600,
            )
            if not self.check(
                "A6: the srw CLI builds", build.returncode == 0, build.stderr[-300:]
            ):
                return
            example = REPO / "examples" / "manifests" / "expert-with-skills.yaml"
            text = example.read_text().replace(
                "name: research-interviewer", f"name: {self.gate_id}-interviewer"
            )
            folder = Path(scratch) / "manifest"
            (folder / "skills").mkdir(parents=True)
            subprocess.run(
                [
                    "cp",
                    "-r",
                    str(example.parent / "skills" / "interview-notes"),
                    str(folder / "skills"),
                ],
                check=True,
            )
            manifest = folder / "expert.yaml"
            manifest.write_text(text)
            (Path(scratch) / "home").mkdir()
            env = {
                "HOME": str(Path(scratch) / "home"),
                "PATH": os.environ.get("PATH", ""),
                "SRW_API_URL": CLI_SERVER,
                "SRW_TOKEN": U["token"],
            }
            applied = subprocess.run(
                [str(binary), "apply", "-f", str(manifest), "-o", "json"],
                capture_output=True,
                text=True,
                env=env,
                timeout=120,
            )
            if not self.check(
                "A6: srw apply stores the expert",
                applied.returncode == 0,
                (applied.stderr or applied.stdout)[-300:],
            ):
                return
        row = self.psql(
            "SELECT id::text || '|' || resource_version::text || '|' || "
            "(document->'spec'->'runtime'->'config'->'config'->'skills')::text "
            "FROM srw_resources WHERE kind = 'Expert' AND name = "
            f"{sql_literal(self.gate_id + '-interviewer')} AND deleted_at IS NULL LIMIT 1"
        )
        uid, _, rest = row.partition("|")
        version, _, stored = rest.partition("|")
        self.manifest_uid = uid or None
        self.manifest_version = version or "1"
        stored_skills = json.loads(stored) if stored else []
        inline_names = [
            item.get("path")
            for entry in stored_skills
            for item in ((entry.get("inline") or {}).get("files") or [])
            if isinstance(entry, dict)
        ]
        self.check(
            "A6: the file: folder was stored inline",
            "references/template.md" in inline_names
            and all("file" not in entry for entry in stored_skills),
            inline_names,
        )
        # An applied Expert is stored as an expert row named
        # <name>-<resource uid> and linked by manifest_resource_id.
        expert_id = (
            self.psql(
                "SELECT id::text FROM experts WHERE manifest_resource_id = "
                f"{sql_literal(uid)}::uuid LIMIT 1"
            )
            if uid
            else ""
        )
        if not self.check(
            "A6: the manifest expert is listed", bool(expert_id), expert_id
        ):
            return
        job = self.run_job(U["token"], expert_id, U["project"])
        blob = job.get("_frozen") or {}
        menu = [m.get("name") for m in (blob.get("skills") or {}).get("menu") or []]
        self.check(
            "A6: a job from it runs with its list",
            job.get("status") in ("completed", "pending_review")
            and menu == ["brainstorming", "interview-notes"],
            f"{job.get('status')} {menu} {job.get('_body', '')}",
        )
        triggers = [
            e.get("trigger")
            for e in (blob.get("agent") or {}).get("instruction_files") or []
            if e.get("skill") == "house-style"
        ]
        self.check(
            "A6: its tactical binding moved to strategic in a job without phases",
            triggers == ["phase_start:strategic"],
            triggers,
        )

    # -- cleanup ----------------------------------------------------------
    def cleanup(self) -> None:
        lit = sql_literal
        for job_id in self.jobs:
            self.call(self.admin, "PUT", f"/api/jobs/{job_id}/cancel", {})
            self.call(self.admin, "DELETE", f"/api/jobs/{job_id}")
        for expert_id in self.experts:
            self.call(self.admin, "DELETE", f"/api/experts/{expert_id}")
        if self.manifest_uid:
            self.call(
                self.people["U"]["token"],
                "DELETE",
                f"/api/resources/{self.manifest_uid}?expected_version={self.manifest_version}",
            )
        if self.skill_id:
            self.call(self.admin, "DELETE", f"/api/skills/{self.skill_id}")
        statements = [
            f"UPDATE auth_tokens SET revoked_at = now() WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL;",
            f"UPDATE users SET is_approved = false WHERE email LIKE {lit(self.gate_id + '-%@example.invalid')};",
        ]
        try:
            self.psql("\n".join(statements) + "\n")
        except RuntimeError as error:
            print(f"cleanup: {error}", file=sys.stderr)
        print(
            f"left on k3d: users {self.gate_id}-u/-v (suspended) with their personal "
            "projects, and anything a refused delete kept"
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
