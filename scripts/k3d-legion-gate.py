#!/usr/bin/env python3
"""Local k3d gate for the legion view (knowledge-base/knowledge/features/
legion_view_on_the_new_chat_landing.md, § Verification "The k3d check"; test
note knowledge-base/knowledge/tests/legion_view_k3d_check.md).

Proves the read and the screen against the running orchestrator and Cockpit:

* users     two members U and V sharing one project S (database rows with
            personal access tokens, as scripts/k3d-expert-skills-gate.py makes
            them), each with a personal project, and the admin logged in
            through scripts/k3d_gate_oauth.py, made a viewer of S;
* units     in every state, cheaply: one real ``processing`` job on the
            local router's --model; V's job paused through the public Pause
            route (it stamps the hold and stays parked); a ``created`` job
            only with the operator hold (an unheld one is dispatched within
            seconds); a ``pending_review`` job from a short ``review``-autonomy
            run; automations by SQL (an enabled cron with its next run a week
            away, one switched off, one with a live run held paused); one
            session mid-turn on --model, a second with one short turn, and two
            by SQL whose last turn ended 23 h and 25 h ago; two named
            officers by SQL, one with an unfinished worker job on S and
            one held on U's project. The 1,000-queued case stays in PostgreSQL,
            never on k3d;
* reads     ``GET /api/me/legion`` as U, as V, and as the admin on "All data"
            and with ``X-Admin-View-As: user``, compared with the per-kind
            oracle of the WP2 gate, restricted to the gate's projects (the
            cluster is shared): the Jobs list's live top-level jobs that are
            not bench, lifecycle or automation jobs; the project-scoped
            Automations lists plus the caller's own project-less ones, and on
            "All data" the automations by SQL; the Sessions list without
            ownerless rows and officer threads, by the 24-hour window rule. A
            non-JSON answer fails;
* End       the second session, once its turn has ended, is ended through the
            route the Cockpit's End button calls (``DELETE
            /api/persistent/threads/<id>``, not permanent) and is gone from
            U's very next read, while the 23 h session stays (D24);
* browser   Python Playwright from .venv (``ignore_https_errors``,
            ``service_workers="block"``) as the admin in both view modes, both
            themes through ``localStorage['cockpit:theme']``, at 1440x900,
            1280x700 and 390x844 with touch: the landing does not scroll, the
            composer is in view, nothing scrolls sideways; a tap on a frame
            opens the full view at it; a keyboard-only pass (one tab stop,
            arrows, Enter); ``reduced_motion="reduce"`` stops the rings;
            screenshots into --shots.

Without ``--run --confirm LOCAL-K3D-DISPOSABLE`` it prints this plan and
touches nothing. Everything it makes is named with the gate id and removed at
the end (``finally``): jobs cancelled and deleted, sessions deleted, officer pairs
removed, the tokens revoked, the users suspended, automations and SQL
rows deleted (each statement on its own, so one failure skips nothing else),
the admin's membership removed and, when the gate read them, the admin's
preferences put back. Run it
alone, from the repository root, with the repository venv:

    .venv/bin/python scripts/k3d-legion-gate.py                 # the plan
    .venv/bin/python scripts/k3d-legion-gate.py --run \\
        --confirm LOCAL-K3D-DISPOSABLE [--shots DIR] [--keep]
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
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from typing import Any

LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
LOCAL_CONTEXT = "k3d-srw"
LOCAL_NAMESPACE = "srw"
BASE_URL = "https://localhost"
_GATE_ID = re.compile(r"^lvg-[0-9a-f]{8}$")
_MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,120}$")
DEFAULT_MODEL = "openrouter/deepseek/deepseek-v4.1-flash"
PAT_SCOPES = (
    "jobs:read",
    "jobs:write",
    "chat:read",
    "chat:write",
    "projects:read",
    "projects:write",
)

#: The seven live job statuses (orchestrator.database.repositories.legion
#: .LIVE_JOB_STATUSES) and the origins that are no job units.
LIVE_JOB_STATUSES = (
    "created",
    "processing",
    "reviewing",
    "waiting",
    "pending_review",
    "waiting_for_reply",
    "paused",
)
EXCLUDED_ORIGINS = ("bench", "lifecycle", "automation")
#: orchestrator.services.session_state_snapshot.TURN_LIFECYCLE_KINDS and
#: TURN_END_KINDS: the frames that open and close a turn.
TURN_LIFECYCLE_KINDS = (
    "turn.started",
    "turn.completed",
    "turn.error",
    "turn.interrupted",
    "turn.parked",
    "ready",
)
TURN_END_KINDS = ("turn.completed", "turn.error", "turn.interrupted", "turn.parked")

#: How long to watch for a processing job and an open session turn.
OBSERVE_SECONDS = 240
#: A long, cheap task, so the turn stays open long enough to be seen.
SLOW_TASK = (
    "Count from 1 to 300, one number per line, in a single reply. "
    "Do not use any tools. Then finish."
)

#: A short task: one turn that ends by itself, for the session to End.
SHORT_TASK = "Reply with the single word READY. Do not use any tools."

#: What the keyboard pass reads for a focused element inside the legion's
#: grid that is no cell of it (a second tab stop would show as this).
IN_GRID_NO_CELL = "<in the grid, on no cell>"

#: Waits until the fade-in and the router's view transition are over, as
#: ``settle`` in cockpit/e2e/legion/harness.ts does: the rings' two breaths
#: and what never ends are not waited for. Five seconds at most.
SETTLE = """async () => {
  const moving = document.getAnimations()
    .filter(a => a.animationName !== 'legion-breathe')
    .filter(a => a.effect && a.effect.getComputedTiming().endTime !== Infinity);
  await Promise.race([
    Promise.all(moving.map(a => a.finished.catch(() => undefined))),
    new Promise(done => setTimeout(done, 5000)),
  ]);
  await new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done)));
}"""

#: The browser sizes: (label, width, height, touch).
SIZES = (
    ("desktop-1440", 1440, 900, False),
    ("laptop-1280x700", 1280, 700, False),
    ("phone-390", 390, 844, True),
)

PLAN = """\
Legion gate (local k3d only). With --run --confirm {confirm} it will:
  1. create users U and V (database rows with personal access tokens and
     personal projects) and a project S they share (U owner, V editor); make
     the admin ({admin}) a viewer of S and remember the admin's preferences;
  2. seed units on {model}: a processing job (U, S), V's job paused through
     PUT /api/jobs/<id>/pause, a created job with the operator hold (SQL), a
     pending_review job (review autonomy, U's project); automations by SQL in
     S (enabled cron a week away, one off, one with a held live run); a
     session mid-turn (U, S), a second session (U, S) with one short turn,
     and two by SQL ended 23 h and 25 h ago; a named officer on S with an
     unfinished worker job and one held on U's project (SQL);
  3. watch U's legion for up to {observe} s until the processing job, the
     open turn and the awake officer show, then read GET /api/me/legion as U,
     V, the admin on "All data" and with X-Admin-View-As: user, and compare
     each kind with its oracle, restricted to the gate's projects;
  4. End (D24): once the second session's turn has ended and U's legion
     shows it resting, end it as the Cockpit's End button does (DELETE
     /api/persistent/threads/<id>, not permanent; ?force=true only if the
     server answers 409), then read U's legion once: the session is gone,
     the 23 h session is still there;
  5. drive the Cockpit as the admin with Python Playwright in both view modes
     and both themes at 1440x900, 1280x700 and 390x844 (touch), a keyboard
     pass and reduced motion; screenshots into {shots};
  6. clean up, each step on its own so one failure skips nothing (every
     failure is reported): remove the officer pairs, delete the sessions,
     cancel and delete the jobs, revoke the tokens, suspend the users,
     delete the automations and SQL rows, remove the admin's membership,
     and restore the admin's preferences if step 1 read them.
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
    p.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help="the model_id (not the label) of a cheap enabled chat model",
    )
    p.add_argument("--gate-id", default="")
    p.add_argument(
        "--shots", default="", help="screenshot folder (default: a new temp dir)"
    )
    p.add_argument("--skip-browser", action="store_true")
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
        return "--gate-id looks like lvg-<8 hex digits>"
    if not _MODEL.match(args.model):
        return "--model is not a model id"
    return None


#: The enabled chat models, by the id a job and a session take (not the label).
ENABLED_MODELS_SQL = (
    "SELECT model_id FROM models WHERE enabled AND 'chat' = ANY(capabilities) "
    "ORDER BY model_id;\n"
)


def model_refusal(model: str, enabled: list[str]) -> str | None:
    """Why the run cannot use this model; every job of it would fail."""
    if model in enabled:
        return None
    return (
        f"--model {model} is not an enabled chat model of this cluster. "
        f"Enabled: {', '.join(enabled) or 'none'}"
    )


def legion_units(read: Any, projects: set[str]) -> dict[str, dict[str, dict]]:
    """The read's units by kind and id, in the gate's projects only."""
    units: dict[str, dict[str, dict]] = {"job": {}, "automation": {}, "session": {}}
    for century in (read or {}).get("centuries") or []:
        if century.get("project_id") not in projects:
            continue
        for unit in century.get("units") or []:
            units.setdefault(unit["kind"], {})[unit["id"]] = unit
    return units


def legion_officers(read: Any, projects: set[str]) -> dict[str, dict]:
    """One named pair in each fixture project. Exclude old session posts."""
    return {
        century["project_id"]: officer
        for century in read.get("centuries") or []
        if century.get("project_id") in projects
        for officer in century.get("officers") or []
        if officer["name"] == "legion-gate"
    }


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "lvg-" + secrets.token_hex(4)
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
        self.shots = Path(args.shots or tempfile.mkdtemp(prefix=f"{self.gate_id}-"))
        self.people: dict[str, dict[str, str]] = {}
        self.shared: str = ""
        self.admin: str = ""
        # Every admin token minted in this run: a caller may hold an older one.
        self.admin_tokens: set[str] = set()
        self.admin_id: str = ""
        #: The admin's preferences as setup() read them; None until then,
        #: and cleanup restores nothing it never read.
        self.admin_prefs: dict[str, Any] | None = None
        self.jobs: dict[str, str] = {}
        self.sql_jobs: list[str] = []
        self.automations: dict[str, str] = {}
        self.sessions: dict[str, str] = {}
        self.sql_threads: list[str] = []
        self.seen: dict[str, dict] = {}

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

    def call(
        self,
        token: str,
        method: str,
        path: str,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, Any]:
        """One API call. A body that is not JSON comes back as
        ``("<non-JSON>", text)`` in place of the parsed body. The admin's
        Keycloak token lives minutes, shorter than a run: a 401 on it mints
        a new one and tries once more."""
        status, answer = self._call_once(token, method, path, body, headers)
        if status == 401 and token and token in self.admin_tokens:
            self.admin = self.admin_token()
            status, answer = self._call_once(self.admin, method, path, body, headers)
        return status, answer

    def _call_once(
        self,
        token: str,
        method: str,
        path: str,
        body: Any = None,
        headers: dict[str, str] | None = None,
    ) -> tuple[int, Any]:
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(
            BASE_URL + path,
            data=data,
            method=method,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                **(headers or {}),
            },
        )
        try:
            with urllib.request.urlopen(request, context=self.ctx, timeout=90) as resp:
                raw = resp.read()
                status = resp.status
        except urllib.error.HTTPError as error:
            raw = error.read()
            status = error.code
        if not raw:
            return status, None
        try:
            return status, json.loads(raw)
        except ValueError:
            return status, ("<non-JSON>", raw.decode(errors="replace")[:300])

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
        token = module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )
        self.admin_tokens.add(token)
        return token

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
            f"INSERT INTO project_officers (project_id) VALUES ({lit(person['project'])}) ON CONFLICT (project_id) DO NOTHING;\n"
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, scope, scopes, expires_at) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(digest)}, 'ak_gate', 'api', 'user', {scopes}, now() + interval '3 hours');\n"
            "COMMIT;\n"
        )
        return person

    def projects(self) -> set[str]:
        return {self.shared, self.people["U"]["project"], self.people["V"]["project"]}

    def job_status(self, job_id: str) -> str:
        return self.psql(
            f"SELECT COALESCE(status::text, '') FROM jobs WHERE id = {sql_literal(job_id)}"
        )

    def wait_status(self, job_id: str, wanted: tuple[str, ...], timeout: float) -> str:
        deadline = time.time() + timeout
        status = ""
        while time.time() < deadline:
            status = self.job_status(job_id)
            if status in wanted:
                return status
            time.sleep(3)
        return status

    def create_job(self, who: str, label: str, project: str, **extra: Any) -> str:
        override = {"llm": {"model": self.args.model}, **extra.pop("override", {})}
        status, body = self.call(
            self.people[who]["token"],
            "POST",
            "/api/jobs",
            {
                "description": f"{self.gate_id} {label}: {SLOW_TASK}",
                "project_id": project,
                "config_override": override,
                **extra,
            },
        )
        job = (body.get("job_id") or body.get("id")) if isinstance(body, dict) else None
        if status not in (200, 201) or not job:
            raise RuntimeError(f"creating job {label} answered {status} {body}")
        self.jobs[label] = str(job)
        return str(job)

    def legion(self, token: str, view_as_user: bool = False) -> tuple[int, Any]:
        headers = {"X-Admin-View-As": "user"} if view_as_user else None
        return self.call(token, "GET", "/api/me/legion?dots=200", headers=headers)

    # -- the run ----------------------------------------------------------
    def run(self) -> int:
        enabled = self.psql(ENABLED_MODELS_SQL).splitlines()
        problem = model_refusal(self.args.model, enabled)
        if problem:
            print(f"refused: {problem}", file=sys.stderr)
            return 2
        print(f"gate {self.gate_id}; screenshots in {self.shots}")
        self.admin = self.admin_token()
        try:
            self.setup()
            self.seed()
            self.observe()
            self.reads()
            self.end_session()
            if not self.args.skip_browser:
                self.browser()
        finally:
            if not self.args.keep:
                self.cleanup()
        failed = [n for n, ok, _ in self.results if not ok]
        print(f"{len(self.results) - len(failed)} passed, {len(failed)} failed")
        return 1 if failed else 0

    def setup(self) -> None:
        lit = sql_literal
        self.people["U"] = self.make_person("u")
        self.people["V"] = self.make_person("v")
        status, me = self.call(self.admin, "GET", "/api/auth/me")
        self.admin_id = str(((me or {}).get("user") or me or {}).get("id") or "")
        if not self.admin_id:
            raise RuntimeError(f"cannot read the admin's id: {status} {me}")
        status, prefs = self.call(self.admin, "GET", "/api/settings/preferences")
        if status != 200 or not isinstance(prefs, dict):
            # Not read, so not changed: cleanup could not put them back.
            raise RuntimeError(f"cannot read the admin's preferences: {status} {prefs}")
        self.admin_prefs = {
            key: prefs.get(key) for key in ("admin_view_mode", "legion_view")
        }
        self.shared = str(uuid.uuid4())
        U, V = self.people["U"], self.people["V"]
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, description, is_default) VALUES ({lit(self.shared)}, {lit(self.gate_id + '-shared')}, 'Legion gate', false);\n"
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(self.shared)}, {lit(U['id'])}, 'owner'), "
            f"({lit(self.shared)}, {lit(V['id'])}, 'editor'), ({lit(self.shared)}, {lit(self.admin_id)}, 'viewer');\n"
            f"INSERT INTO project_officers (project_id) VALUES ({lit(self.shared)}) ON CONFLICT (project_id) DO NOTHING;\n"
            "COMMIT;\n"
        )
        # The legion on, for the admin's browser pass, and "All data", so the
        # run starts from a known mode. The API reads follow only the
        # X-Admin-View-As header; the Cockpit sends it from the stored mode.
        # Both are put back in cleanup.
        self.call(
            self.admin, "PATCH", "/api/settings/preferences", {"legion_view": True}
        )
        self.set_admin_mode("all")

    def seed(self) -> None:
        lit = sql_literal
        U, V = self.people["U"], self.people["V"]
        hold = json.dumps(
            {"_operator_pause_hold": {"version": 1, "source": self.gate_id}}
        )

        # Jobs: one real processing job, V's paused through the public route,
        # a created one only with the hold, a review-autonomy one.
        processing = self.create_job("U", "processing", self.shared)
        paused = self.create_job("V", "paused", self.shared)
        started = self.wait_status(paused, ("processing", "paused"), 300)
        status, body = self.call(V["token"], "PUT", f"/api/jobs/{paused}/pause", {})
        self.check(
            "seed: V pauses his job through the public Pause route",
            status == 200,
            f"{started} -> {status} {body}",
        )
        self.check(
            "seed: the paused job stays parked",
            self.wait_status(paused, ("paused",), 120) == "paused",
            self.job_status(paused),
        )
        review = self.create_job(
            "U", "review", U["project"], override={"autonomy": "review"}
        )
        created = str(uuid.uuid4())
        self.psql(
            "INSERT INTO jobs (id, description, status, origin, user_id, project_id, context) "
            f"VALUES ({lit(created)}, {lit(self.gate_id + ' created (held)')}, 'created', 'user', "
            f"{lit(U['id'])}, {lit(self.shared)}, {lit(hold)}::jsonb);\n"
        )
        self.sql_jobs.append(created)
        self.jobs["created"] = created

        # Automations by SQL in S: V's enabled cron a week away, U's switched
        # off, U's with a live run held paused.
        for label, owner, enabled in (
            ("cron", V["id"], "true"),
            ("off", U["id"], "false"),
            ("live", U["id"], "true"),
        ):
            automation = str(uuid.uuid4())
            self.psql(
                "INSERT INTO automations (id, owner_id, project_id, name, trigger_type, cron_expr, "
                "enabled, expert, prompt, config_override, next_run_at) VALUES "
                f"({lit(automation)}, {lit(owner)}, {lit(self.shared)}, {lit(f'{self.gate_id}-{label}')}, "
                f"'cron', '0 6 * * 1', {enabled}, 'worker_base', 'Reply with READY.', "
                f"{lit(json.dumps({'llm': {'model': self.args.model}}))}::jsonb, "
                f"{'now() + interval ' + lit('7 days') if enabled == 'true' else 'NULL'});\n"
            )
            self.automations[label] = automation
        run = str(uuid.uuid4())
        context = json.dumps(
            {
                "automation_id": self.automations["live"],
                "_operator_pause_hold": {"version": 1, "source": self.gate_id},
            }
        )
        self.psql(
            "INSERT INTO jobs (id, description, status, origin, user_id, project_id, context) "
            f"VALUES ({lit(run)}, {lit(self.gate_id + ' live automation run')}, 'paused', 'automation', "
            f"{lit(U['id'])}, {lit(self.shared)}, {lit(context)}::jsonb);\n"
        )
        self.sql_jobs.append(run)
        self.jobs["automation-run"] = run

        # Sessions: one long real turn, one short one (the session step 4
        # ends), two by SQL whose last turn ended 23 h and 25 h ago (triggers
        # off: the read is under test, not the writers).
        self.start_session("mid-turn", SLOW_TASK)
        self.start_session("to-end", SHORT_TASK)
        for label, hours in (("23h", 23), ("25h", 25)):
            thread = str(uuid.uuid4())
            age = f"interval '{hours} hours'"
            self.psql(
                "BEGIN;\nSET LOCAL session_replication_role = replica;\n"
                "INSERT INTO threads (id, user_id, project_id, status, execution_lane, kind, "
                "total_turns, last_activity, events_epoch, metadata, title) VALUES "
                f"({lit(thread)}, {lit(U['id'])}, {lit(self.shared)}, 'suspended', 'pinned', 'session', "
                f"2, now() - {age}, 0, '{{}}'::jsonb, {lit(f'{self.gate_id} ended {label} ago')});\n"
                "INSERT INTO thread_events (thread_id, epoch, seq, kind, payload, created_at) VALUES "
                f"({lit(thread)}, 0, 1, 'turn.started', '{{}}'::jsonb, now() - {age} - interval '1 minute'), "
                f"({lit(thread)}, 0, 2, 'turn.completed', '{{}}'::jsonb, now() - {age}), "
                f"({lit(thread)}, 0, 3, 'ready', '{{}}'::jsonb, now() - {age});\n"
                "COMMIT;\n"
            )
            self.sql_threads.append(thread)
            self.sessions[label] = thread

        self.seed_officers()
        print(f"seeded: processing {processing}, review {review}", flush=True)

    def seed_officers(self) -> None:
        """Seed two pairs without a vault. Keep one unfinished worker paused."""
        lit = sql_literal
        U = self.people["U"]
        for label, project in (("awake", self.shared), ("held", U["project"])):
            wake, worker = str(uuid.uuid4()), str(uuid.uuid4())
            enabled = "true" if label == "awake" else "false"
            self.psql(
                "INSERT INTO automations (id,owner_id,project_id,name,officer,officer_role,"
                "trigger_type,cron_expr,enabled,expert,prompt,next_run_at) VALUES "
                f"({lit(wake)},{lit(U['id'])},{lit(project)},'Wake','legion-gate','wake',"
                f"'cron','0 6 * * 1',{enabled},'centurion-wake','Check.',"
                f"CASE WHEN {enabled} THEN now() + interval '7 days' END),"
                f"({lit(worker)},{lit(U['id'])},{lit(project)},'Worker','legion-gate','worker',"
                f"'manual',NULL,{enabled},'general-worker','Work.',NULL);"
            )
            self.automations[f"{label}-wake"] = wake
            self.automations[f"{label}-worker"] = worker
        job = str(uuid.uuid4())
        worker = self.automations["awake-worker"]
        context = json.dumps(
            {
                "automation_id": worker,
                "_operator_pause_hold": {"version": 1, "source": self.gate_id},
            }
        )
        self.psql(
            "INSERT INTO jobs (id,description,status,origin,user_id,project_id,context,"
            "automation_id,officer_role) VALUES "
            f"({lit(job)},'Officer worker','paused','automation',{lit(U['id'])},"
            f"{lit(self.shared)},{lit(context)}::jsonb,{lit(worker)},'worker');"
        )
        self.sql_jobs.append(job)
        self.jobs["officer-run"] = job

    def start_session(self, label: str, content: str) -> str:
        """U's real session in S, given one message."""
        U = self.people["U"]
        status, body = self.call(
            U["token"],
            "POST",
            "/api/persistent/threads",
            {
                "title": f"{self.gate_id} {label}",
                "project_ids": [self.shared],
                "model": self.args.model,
            },
        )
        thread = (
            (body.get("thread_id") or body.get("id"))
            if isinstance(body, dict)
            else None
        )
        if not self.check(
            f"seed: U's {label} session is created", bool(thread), f"{status} {body}"
        ):
            raise RuntimeError(f"no {label} session")
        self.sessions[label] = str(thread)
        deadline = time.time() + 300
        while True:
            status, body = self.call(
                U["token"],
                "POST",
                f"/api/persistent/threads/{thread}/input",
                {"content": content},
            )
            if status in (200, 201, 202, 204) or time.time() > deadline:
                break
            time.sleep(5)
        self.check(
            f"seed: the {label} session takes its message",
            status in (200, 201, 202, 204),
            f"{status} {body}",
        )
        return str(thread)

    def observe(self) -> None:
        """Watch U's legion until the units that exist only while a model
        runs have shown, and the review job has come to rest."""
        U = self.people["U"]
        wanted = {
            "job processing": lambda r: (
                legion_units(r, {self.shared})["job"].get(self.jobs["processing"]) or {}
            ).get("detail")
            == "processing",
            "session with an open turn": lambda r: (
                legion_units(r, {self.shared})["session"].get(self.sessions["mid-turn"])
                or {}
            ).get("state")
            in ("working", "waiting"),
            "officer awake": lambda r: (
                legion_officers(r, {self.shared}).get(self.shared) or {}
            ).get("detail")
            == "awake",
        }
        deadline = time.time() + OBSERVE_SECONDS
        while wanted and time.time() < deadline:
            status, read = self.legion(U["token"])
            if status == 200 and isinstance(read, dict):
                for name, test in list(wanted.items()):
                    if test(read):
                        self.seen[name] = read
                        del wanted[name]
            time.sleep(2)
        for name in ("job processing", "session with an open turn", "officer awake"):
            self.check(f"observe: U's legion showed the {name}", name in self.seen, "")
        self.check(
            "seed: the review-autonomy job rests in pending_review",
            self.wait_status(self.jobs["review"], ("pending_review",), 600)
            == "pending_review",
            self.job_status(self.jobs["review"]),
        )

    # -- the oracle -------------------------------------------------------
    def oracle_jobs(self, token: str, headers: dict[str, str] | None) -> set[str]:
        # One gate project at a time: for a caller who is no admin (U, V, the
        # admin with X-Admin-View-As: user) the Jobs list refuses with 403 a
        # project filter naming a project the caller cannot see (another
        # member's personal project), and such a project adds nothing.
        # No status filter: the Jobs list refuses ``waiting_for_reply`` as one
        # (422), so the oracle reads every job of the project and keeps the
        # live ones itself.
        ids: set[str] = set()
        for project in sorted(self.projects()):
            query = [("project_id", project)]
            offset = 0
            while True:
                path = "/api/jobs?" + urllib.parse.urlencode(
                    query + [("limit", "500"), ("offset", str(offset))]
                )
                status, body = self.call(token, "GET", path, headers=headers)
                if status == 403:
                    break
                if status != 200 or not isinstance(body, dict):
                    raise RuntimeError(f"the Jobs list answered {status} {body}")
                for job in body.get("jobs") or []:
                    if (
                        job.get("status") in LIVE_JOB_STATUSES
                        and not job.get("parent_job_id")
                        and job.get("origin") not in EXCLUDED_ORIGINS
                        and job.get("project_id") == project
                    ):
                        ids.add(str(job["id"]))
                if not body.get("has_more"):
                    break
                offset += 500
        return ids

    def oracle_automations(
        self, token: str, headers: dict[str, str] | None, all_data: bool
    ) -> set[str]:
        if all_data:
            rows = self.psql(
                "SELECT a.id FROM automations a JOIN projects p ON p.id = a.project_id "
                "WHERE p.status = 'active' AND a.officer IS NULL AND a.project_id IN ("
                + ",".join(sql_literal(p) for p in sorted(self.projects()))
                + ")"
            )
            return set(rows.split()) if rows else set()
        # The project-scoped lists of the gate's projects the caller may read
        # (another's personal project answers 403 and adds nothing). The
        # caller's own project-less automations stand in no gate project.
        ids: set[str] = set()
        for project in sorted(self.projects()):
            status, rows = self.call(
                token, "GET", f"/api/automations?project_id={project}", headers=headers
            )
            if status == 200 and isinstance(rows, list):
                ids |= {
                    str(r["id"])
                    for r in rows
                    if r.get("project_id") == project and not r.get("officer")
                }
        return ids

    def oracle_sessions(
        self, token: str, caller: str, headers: dict[str, str] | None
    ) -> set[str]:
        status, body = self.call(
            token, "GET", "/api/persistent/threads", headers=headers
        )
        if status != 200 or not isinstance(body, dict):
            raise RuntimeError(f"the Sessions list answered {status} {body}")
        # Without ownerless rows: the caller's own.
        listed = [
            str(t["id"])
            for t in body.get("threads") or []
            if t.get("user_id") is not None and str(t.get("user_id")) == caller
        ]
        if not listed:
            return set()
        ends = ",".join(sql_literal(k) for k in TURN_END_KINDS)
        lifecycle = ",".join(sql_literal(k) for k in TURN_LIFECYCLE_KINDS)
        projects = ",".join(sql_literal(p) + "::uuid" for p in sorted(self.projects()))
        # In the gate's projects, no officer's thread, and by the window rule:
        # a turn open now, or the last turn ended within 24 hours.
        rows = self.psql(
            "SELECT t.id FROM threads t WHERE t.id IN ("
            + ",".join(sql_literal(i) + "::uuid" for i in listed)
            + f") AND t.project_id IN ({projects}) "
            "AND NOT EXISTS (SELECT 1 FROM project_officers po WHERE po.thread_id = t.id) "
            "AND (EXISTS (SELECT 1 FROM thread_events e WHERE e.thread_id = t.id "
            f"AND e.kind IN ({ends}) AND e.created_at >= now() - interval '24 hours') "
            "OR (SELECT e.kind FROM thread_events e WHERE e.thread_id = t.id "
            f"AND e.epoch = t.events_epoch AND e.kind IN ({lifecycle}) "
            "ORDER BY e.seq DESC LIMIT 1) = 'turn.started')"
        )
        return set(rows.split()) if rows else set()

    # -- the reads ----------------------------------------------------------
    def reads(self) -> None:
        U, V = self.people["U"], self.people["V"]
        viewers = (
            ("U", U["token"], U["id"], None, False),
            ("V", V["token"], V["id"], None, False),
            ("admin on All data", self.admin, self.admin_id, None, True),
            (
                "admin as a user",
                self.admin,
                self.admin_id,
                {"X-Admin-View-As": "user"},
                False,
            ),
        )
        for label, token, caller, headers, all_data in viewers:
            # A unit may change state between the read and its oracle (the
            # processing job finishing): compare up to three times.
            for attempt in range(3):
                status, read = self.legion(token, view_as_user=headers is not None)
                if status != 200 or not isinstance(read, dict):
                    break
                units = legion_units(read, self.projects())
                oracles = {
                    "job": self.oracle_jobs(token, headers),
                    "automation": self.oracle_automations(token, headers, all_data),
                    "session": self.oracle_sessions(token, caller, headers),
                }
                if all(set(units[k]) == v for k, v in oracles.items()) or attempt == 2:
                    break
                time.sleep(3)
            if not self.check(
                f"read ({label}): GET /api/me/legion answers JSON",
                status == 200 and isinstance(read, dict),
                f"{status} {str(read)[:200]}",
            ):
                continue
            self.check(
                f"read ({label}): view is {'all' if all_data else 'mine'}",
                read.get("view") == ("all" if all_data else "mine"),
                read.get("view"),
            )
            capped = [
                c.get("project_id")
                for c in read.get("centuries") or []
                if c.get("project_id") in self.projects()
                and (c.get("more") or {}).get("count")
            ]
            self.check(
                f"read ({label}): dots=200 draws every gate unit", not capped, capped
            )
            for kind, expected in oracles.items():
                got = set(units[kind])
                self.check(
                    f"read ({label}): {kind} ids equal the oracle",
                    got == expected,
                    f"missing {sorted(expected - got)} extra {sorted(got - expected)}",
                )
        self.expectations()

    def expectations(self) -> None:
        """Each seeded unit in U's read, in its state, with its detail."""
        U, V = self.people["U"], self.people["V"]
        _status, read = self.legion(U["token"])
        units = legion_units(read, self.projects())
        officers = legion_officers(read, self.projects())
        looks = {
            "the paused job (V's, S)": (
                units["job"].get(self.jobs["paused"]),
                "paused",
                "held",
            ),
            "the created job with the hold": (
                units["job"].get(self.jobs["created"]),
                "standing_by",
                "queued",
            ),
            "the review job": (
                units["job"].get(self.jobs["review"]),
                "waiting",
                "pending_review",
            ),
            "V's cron automation": (
                units["automation"].get(self.automations["cron"]),
                "standing_by",
                "scheduled",
            ),
            "the automation switched off": (
                units["automation"].get(self.automations["off"]),
                "paused",
                "off",
            ),
            "the automation with a held live run": (
                units["automation"].get(self.automations["live"]),
                "paused",
                "held",
            ),
            "the session ended 23 h ago": (
                units["session"].get(self.sessions["23h"]),
                "standing_by",
                "resting",
            ),
            "the held officer": (officers.get(U["project"]), "paused", "held"),
        }
        for name, (unit, state, detail) in looks.items():
            got = (unit or {}).get("state"), (unit or {}).get("detail")
            self.check(
                f"U's legion: {name} is {state}/{detail}", got == (state, detail), got
            )
        self.check(
            "U's legion: the session ended 25 h ago is not drawn",
            self.sessions["25h"] not in units["session"],
        )
        self.check(
            "U's legion: the live run is no job unit of its own",
            self.jobs["automation-run"] not in units["job"],
        )
        live = units["automation"].get(self.automations["live"]) or {}
        self.check(
            "U's legion: the automation's dot names its live run",
            live.get("job_id") == self.jobs["automation-run"],
            live.get("job_id"),
        )
        # D23: V sees S's jobs and automations, never U's sessions.
        _status, v_read = self.legion(V["token"])
        v_units = legion_units(v_read, self.projects())
        self.check(
            "V's legion: U's automations in S are V's to see",
            self.automations["off"] in v_units["automation"],
        )
        self.check(
            "V's legion: none of U's sessions",
            not set(self.sessions.values()) & set(v_units["session"]),
            sorted(v_units["session"]),
        )
        self.check(
            "V's legion: no frame of U's personal project",
            U["project"]
            not in {c.get("project_id") for c in (v_read or {}).get("centuries") or []},
        )
        # D26/D27: the admin on All data sees U's personal project's units;
        # with the header, only the projects the admin is a member of.
        _status, all_read = self.legion(self.admin)
        _status, mine_read = self.legion(self.admin, view_as_user=True)
        all_projects = {
            c.get("project_id") for c in (all_read or {}).get("centuries") or []
        }
        mine_projects = {
            c.get("project_id") for c in (mine_read or {}).get("centuries") or []
        }
        self.check(
            "admin on All data: U's personal project is a frame",
            U["project"] in all_projects,
        )
        self.check(
            "admin as a user: U's personal project is no frame, S is",
            U["project"] not in mine_projects and self.shared in mine_projects,
            sorted(p or "none" for p in mine_projects)[:12],
        )
        self.check(
            "admin on All data: no gate session (sessions are always one's own)",
            not legion_units(all_read, self.projects())["session"],
        )

    # -- End (D24) ------------------------------------------------------------
    def end_session(self) -> None:
        """The owner's End through the Cockpit's route: the ended session
        leaves U's next read at once, not 24 hours later, while the 23 h
        session (its last turn ended by itself) stays."""
        U = self.people["U"]
        thread = self.sessions["to-end"]
        lane = self.psql(
            f"SELECT COALESCE(execution_lane::text, '') FROM threads WHERE id = {sql_literal(thread)}"
        )
        # The orchestrator picks the lane (a client cannot); End must work on
        # either, so the lane is recorded, not required.
        print(
            f"end: the session to End runs on the {lane or 'unknown'} lane", flush=True
        )
        # Its turn has ended and the legion shows it: resting.
        look: tuple[Any, Any] = (None, None)
        deadline = time.time() + OBSERVE_SECONDS
        while time.time() < deadline:
            _status, read = self.legion(U["token"])
            unit = legion_units(read, {self.shared})["session"].get(thread) or {}
            look = unit.get("state"), unit.get("detail")
            if look == ("standing_by", "resting"):
                break
            time.sleep(3)
        if not self.check(
            "end: before End, U's legion shows the session resting",
            look == ("standing_by", "resting"),
            look,
        ):
            return
        # The End button: not permanent; ?force=true is the Cockpit's answer,
        # after the user confirms, to a 409 for a turn in flight.
        path = f"/api/persistent/threads/{thread}"
        status, body = self.call(U["token"], "DELETE", path)
        if status == 409:
            status, body = self.call(U["token"], "DELETE", path + "?force=true")
        self.check("end: the End route answers 200", status == 200, f"{status} {body}")
        _status, read = self.legion(U["token"])
        sessions = legion_units(read, {self.shared})["session"]
        self.check(
            "end: U's next read no longer draws the ended session",
            thread not in sessions,
            sessions.get(thread),
        )
        self.check(
            "end: the session ended 23 h ago by itself stays",
            self.sessions["23h"] in sessions,
            sorted(sessions),
        )

    # -- the browser --------------------------------------------------------
    def set_admin_mode(self, mode: str) -> None:
        status, body = self.call(
            self.admin, "PATCH", "/api/settings/preferences", {"admin_view_mode": mode}
        )
        if status != 200:
            raise RuntimeError(
                f"setting the admin's view mode answered {status} {body}"
            )

    def login_state(self, browser: Any) -> Any:
        context = browser.new_context(ignore_https_errors=True, service_workers="block")
        page = context.new_page()
        page.goto(f"{BASE_URL}/auth/login?return_to=/", wait_until="domcontentloaded")
        page.locator("#username").wait_for(timeout=30_000)
        page.locator("#username").fill(self.args.admin_user)
        page.locator("#password").fill(self.args.admin_password)
        page.locator("#kc-login").click()
        page.wait_for_url(re.compile(r"^https://localhost/"), timeout=60_000)
        state = context.storage_state()
        context.close()
        return state

    def new_page(
        self, browser: Any, state: Any, theme: str, size: tuple, **extra: Any
    ) -> Any:
        _label, width, height, touch = size
        context = browser.new_context(
            ignore_https_errors=True,
            service_workers="block",
            storage_state=state,
            viewport={"width": width, "height": height},
            has_touch=touch,
            is_mobile=touch,
            **extra,
        )
        context.add_init_script(
            f"try {{ localStorage.setItem('cockpit:theme', {json.dumps(theme)}); }} catch (e) {{}}"
        )
        return context.new_page()

    def shoot(self, page: Any, name: str) -> None:
        """A picture of the page at rest, not in the middle of a fade."""
        page.evaluate(SETTLE)
        page.screenshot(path=str(self.shots / f"{name}.png"))

    def landing(self, page: Any, label: str) -> None:
        page.goto(f"{BASE_URL}/", wait_until="domcontentloaded")
        page.locator("app-legion [role=grid]").wait_for(timeout=60_000)
        page.wait_for_timeout(1500)  # the fade-in and the measured fold
        layout = page.evaluate(
            """() => {
              const m = document.querySelector('.messages');
              const c = document.querySelector('[data-testid="chat-composer"]').getBoundingClientRect();
              return {
                vertical: m.scrollHeight - m.clientHeight,
                sideways: document.documentElement.scrollWidth - innerWidth,
                composerBottom: c.bottom,
                height: innerHeight,
                frames: document.querySelectorAll('app-legion .frame-row[role=row]').length,
                stops: document.querySelectorAll('app-legion [role=grid] [data-cell][tabindex="0"]').length,
              };
            }"""
        )
        self.check(
            f"browser {label}: the landing does not scroll",
            layout["vertical"] <= 0,
            layout,
        )
        self.check(
            f"browser {label}: nothing scrolls sideways",
            layout["sideways"] <= 1,
            layout,
        )
        self.check(
            f"browser {label}: the composer is in view",
            layout["composerBottom"] <= layout["height"] + 1,
            layout,
        )
        self.check(
            f"browser {label}: at most nine places, one tab stop",
            0 < layout["frames"] <= 9 and layout["stops"] == 1,
            layout,
        )
        self.shoot(page, label)

    def browser(self) -> None:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.check(
                "browser: Playwright is installed in .venv",
                False,
                "pip install playwright && python -m playwright install chromium",
            )
            return
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            try:
                state = self.login_state(browser)
                for mode in ("all", "me"):
                    self.set_admin_mode(mode)
                    for theme in ("travertine", "senate"):
                        for size in SIZES:
                            label = f"{mode}-{theme}-{size[0]}"
                            page = self.new_page(browser, state, theme, size)
                            try:
                                self.landing(page, label)
                                if size[3]:
                                    self.tap(page, label)
                                page.goto(
                                    f"{BASE_URL}/legion?project={self.shared}",
                                    wait_until="domcontentloaded",
                                )
                                frame = page.locator(
                                    f'app-legion [data-frame="{self.shared}"]'
                                )
                                frame.locator(".frame-list").wait_for(timeout=60_000)
                                # The list reads its own rows: wait for them,
                                # and keep the picture of a miss as it was.
                                try:
                                    frame.locator(".list-row").first.wait_for(
                                        timeout=15_000
                                    )
                                except Exception:  # noqa: BLE001 - a miss is the FAIL below
                                    self.shoot(page, f"{label}-list-miss")
                                self.check(
                                    f"browser {label}: /legion?project=S opens S's list",
                                    frame.locator(".list-row").count() > 0,
                                    {
                                        "frames": page.locator(
                                            "app-legion [data-frame]"
                                        ).count(),
                                        "lists": page.locator(".frame-list").count(),
                                    },
                                )
                                self.shoot(page, f"{label}-full")
                            except Exception as exc:  # noqa: BLE001 - one pass's trouble is a FAIL
                                self.check(
                                    f"browser {label}: ran", False, str(exc)[:300]
                                )
                            finally:
                                page.context.close()
                self.set_admin_mode("all")
                self.keyboard(browser, state)
                self.reduced_motion(browser, state)
            finally:
                browser.close()

    def tap(self, page: Any, label: str) -> None:
        frame = page.locator("app-legion [data-frame]").first
        key = frame.get_attribute("data-frame")
        frame.tap()
        page.wait_for_url(re.compile(r"/legion\?project="), timeout=30_000)
        target = page.locator(f'app-legion [data-frame="{key}"] .frame-list')
        target.wait_for(timeout=60_000)
        page.wait_for_timeout(800)
        box = target.bounding_box()
        height = page.viewport_size["height"]
        self.check(
            f"browser {label}: a tapped frame opens the full view at it, its list in view",
            box is not None and box["y"] < height and box["y"] + box["height"] > 0,
            box,
        )
        self.shoot(page, f"{label}-tapped")

    def keyboard(self, browser: Any, state: Any) -> None:
        page = self.new_page(browser, state, "travertine", SIZES[0])
        try:
            page.goto(f"{BASE_URL}/", wait_until="domcontentloaded")
            page.locator("app-legion [role=grid]").wait_for(timeout=60_000)
            # The focused cell; IN_GRID_NO_CELL for an element inside the
            # grid that is no cell; None only outside the grid.
            cell = (
                "() => { const e = document.activeElement;"
                " if (!e || !e.closest('[role=grid]')) return null;"
                f" return e.getAttribute('data-cell') ?? {json.dumps(IN_GRID_NO_CELL)}; }}"
            )
            page.locator("app-legion-legend .legend-button").focus()
            page.keyboard.press("Tab")
            first = page.evaluate(cell)
            page.keyboard.press("Tab")
            left = page.evaluate(cell)
            page.keyboard.press("Shift+Tab")
            back = page.evaluate(cell)
            self.check(
                "keyboard: the legion is one tab stop",
                first not in (None, IN_GRID_NO_CELL) and left is None and back == first,
                (first, left, back),
            )
            page.keyboard.press("ArrowRight")
            moved = page.evaluate(cell)
            self.check(
                "keyboard: an arrow moves inside the legion",
                moved not in (None, IN_GRID_NO_CELL, first),
                moved,
            )
            page.keyboard.press("Enter")
            page.wait_for_timeout(1500)
            self.check(
                "keyboard: Enter opens the cell's target",
                page.url.rstrip("/") != BASE_URL,
                page.url,
            )
            self.shoot(page, "keyboard-opened")
        except Exception as exc:  # noqa: BLE001
            self.check("keyboard: ran", False, str(exc)[:300])
        finally:
            page.context.close()

    def reduced_motion(self, browser: Any, state: Any) -> None:
        page = self.new_page(
            browser, state, "senate", SIZES[0], reduced_motion="reduce"
        )
        try:
            page.goto(f"{BASE_URL}/", wait_until="domcontentloaded")
            page.locator("app-legion [role=grid]").wait_for(timeout=60_000)
            running = page.evaluate(
                "() => document.getAnimations().filter(a => a.effect && a.effect.target"
                " && a.effect.target.closest && a.effect.target.closest('app-legion')).length"
            )
            self.check(
                "reduced motion: nothing in the legion animates", running == 0, running
            )
            self.shoot(page, "reduced-motion")
        except Exception as exc:  # noqa: BLE001
            self.check("reduced motion: ran", False, str(exc)[:300])
        finally:
            page.context.close()

    # -- cleanup ------------------------------------------------------------
    def cleanup(self) -> None:
        lit = sql_literal
        U = self.people.get("U")
        failures: list[str] = []

        def quietly(what: str, step: Any) -> None:
            try:
                step()
            except Exception as error:  # noqa: BLE001 - clean up the rest regardless
                failures.append(what)
                print(f"cleanup: {what}: {error}", file=sys.stderr)

        def answered(token: str, method: str, path: str, body: Any = None) -> None:
            # An API refusal is a failure too, reported like an exception.
            status, answer = self.call(token, method, path, body)
            if status >= 400:
                raise RuntimeError(f"{status} {answer}")

        def delete_session(thread: str) -> None:
            # A permanent delete waits for the session's final-memory
            # extraction: the server answers 409 until it has settled.
            path = f"/api/persistent/threads/{thread}?force=true&permanent=true"
            deadline = time.time() + 180
            while True:
                status, answer = self.call(U["token"], "DELETE", path)
                if status < 400:
                    return
                pending = status == 409 and "still pending" in str(answer)
                if not pending or time.time() > deadline:
                    raise RuntimeError(f"{status} {answer}")
                time.sleep(5)

        for label in ("mid-turn", "to-end"):
            thread = self.sessions.get(label)
            if thread and U:
                quietly(f"delete session {thread}", lambda t=thread: delete_session(t))
        for job in self.jobs.values():
            # A job that has finished refuses its cancel; the delete that
            # follows is the step that counts.
            quietly(
                f"cancel job {job}",
                lambda j=job: self.call(self.admin, "PUT", f"/api/jobs/{j}/cancel", {}),
            )
            quietly(
                f"delete job {job}",
                lambda j=job: answered(self.admin, "DELETE", f"/api/jobs/{j}"),
            )
        # One psql call per statement: a failing DELETE skips nothing after
        # it. The tokens and the users go first; the API calls above are the
        # last to need U's token.
        statements: list[tuple[str, str]] = [
            (
                "revoke the tokens",
                f"UPDATE auth_tokens SET revoked_at = now() WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL;",
            ),
            (
                "suspend the users",
                f"UPDATE users SET is_approved = false WHERE email LIKE {lit(self.gate_id + '-%@example.invalid')};",
            ),
        ]
        if self.sql_jobs:
            statements.append(
                (
                    "delete the SQL jobs",
                    "DELETE FROM jobs WHERE id IN ("
                    + ",".join(lit(j) for j in self.sql_jobs)
                    + ");",
                )
            )
        if self.automations:
            statements.append(
                (
                    "delete the automations",
                    "DELETE FROM automations WHERE id IN ("
                    + ",".join(lit(a) for a in self.automations.values())
                    + ");",
                )
            )
        if self.sql_threads:
            # With the triggers off, as they were made: the pinned-thread
            # delete guard asks for a retirement these rows never had.
            ids = ",".join(lit(t) for t in self.sql_threads)
            statements.append(
                (
                    "delete the SQL sessions and their journal",
                    "BEGIN;\nSET LOCAL session_replication_role = replica;\n"
                    f"DELETE FROM thread_events WHERE thread_id IN ({ids});\n"
                    f"DELETE FROM threads WHERE id IN ({ids});\nCOMMIT;",
                )
            )
        if self.shared and self.admin_id:
            statements.append(
                (
                    "remove the admin's membership of S",
                    f"DELETE FROM project_members WHERE project_id = {lit(self.shared)} "
                    f"AND user_id = {lit(self.admin_id)};",
                )
            )
        for what, statement in statements:
            quietly(what, lambda sql=statement: self.psql(sql + "\n"))
        if self.admin_prefs is None:
            print(
                "cleanup: the admin's preferences were never read, so they are "
                "left as they are",
                file=sys.stderr,
            )
        else:
            # Absent means the defaults: the legion on, "All data".
            restore = {k: v for k, v in self.admin_prefs.items() if v is not None}
            restore.setdefault("legion_view", True)
            restore.setdefault("admin_view_mode", "all")

            def put_back() -> None:
                status, body = self.call(
                    self.admin, "PATCH", "/api/settings/preferences", restore
                )
                if status != 200:
                    raise RuntimeError(f"{status} {body}")

            quietly("restore the admin's preferences", put_back)
        print(
            f"left on k3d: users {self.gate_id}-u/-v (suspended) with their personal "
            f"projects, the project {self.gate_id}-shared, and anything a refused "
            "delete kept"
        )
        if failures:
            print(
                f"cleanup: {len(failures)} step(s) failed: " + "; ".join(failures),
                file=sys.stderr,
            )


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(
            PLAN.format(
                confirm=LOCAL_CONFIRMATION,
                admin=args.admin_user,
                model=args.model,
                observe=OBSERVE_SECONDS,
                shots=args.shots or "a new temp dir",
            )
        )
        return 0
    return Gate(args).run()


if __name__ == "__main__":
    sys.exit(main())
