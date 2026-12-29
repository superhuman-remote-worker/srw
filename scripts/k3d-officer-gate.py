#!/usr/bin/env python3
"""Local k3d gate: an officer built from two automations.

Design: knowledge-base/knowledge/features/officer_wake_gate_and_worker.md
§11.2. An officer of a project is a wake check on a schedule and a worker
(``orchestrator.services.officer_loop``). The gate sets one up in a
disposable project and checks, on real jobs, that the loop does what the
design says:

  row S  an officer set up through the project's officer route is exactly
         two automations with the stored fields, each naming its connector
  row 1  a recorded no starts no worker, and the next check fires
  row 2  a recorded yes starts exactly one worker with the stored prompt
  row 3  a failed and a cancelled wake job each start exactly one worker
  row 4  while a worker job is unfinished no wake check fires over three due
         times; the skip is the automation's last status and is not counted
  row 5  run-now with a prompt reaches the job; while a worker job is
         unfinished further ones wait in line (202) and start one after another
  row 7  a held officer fires nothing and refuses run-now; after release the
         checks return
  row 8  an officer described by nothing gets the defaults; one half cannot
         be deleted alone; removing the officer removes both automations
  row T  (run separately with --rows T) replay the Centurion synthetic mail
         trial, including duplicate delivery, prioritization and hostile text.
         This row also judges the decision against the fixture's answer key.
         Select --model GLM-5.3-Flash-NVFP4 for the local GLM run.
  row M  (run separately with --rows M) a worker records a fresh marker in
         officer memory, then a wake check reads it and reports no_wake
  row 6  (only with --rows ...,6) the orchestrator's pod is deleted while a
         wake job runs: still exactly one worker

The scheduler rows judge the recorded wake outcome (``freeze_data.outcome``).
A recorded no must start no worker, a recorded yes exactly one. A fixture
MCP mailbox makes each branch likely. Row T uses a separate read-only
fixture and also checks the quality of each decision and the saved memory.

The gate only reads SQL. It uses the manifest and officer APIs for setup
and the officer API for holds, releases and removal.

Without ``--run --confirm LOCAL-K3D-DISPOSABLE`` it prints this plan and
touches nothing. Run it from the repository root, with ``kubectl``'s current
context on ``k3d-srw``. The model is the local router's. Results: a line per
check, ``ledger.json`` and ``summary.md`` under --out.
"""

from __future__ import annotations

import argparse
import datetime as dt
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
from pathlib import Path
from typing import Any

LOCAL_CONTEXT = "k3d-srw"
LOCAL_NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
BASE_URL = "https://localhost"
DEFAULT_MODEL = "DeepSeek-V4.1-Flash"
MAIL_TRIAL_MODELS = (DEFAULT_MODEL, "GLM-5.3-Flash-NVFP4")
WAKE_EXPERT = "centurion-wake"
DEFAULT_WORKER_EXPERT = "centurion"
ALL_ROWS = ("S", "1", "2", "3", "4", "5", "7", "8", "6", "M", "T")
DEFAULT_ROWS = "S,1,2,3,4,5,7,8"
OFFICER = "gate-officer"
_RUN_ID = re.compile(r"^ofg-[0-9a-f]{8}$")

PASS, FAIL, INCONCLUSIVE = "pass", "fail", "inconclusive"
#: In step with orchestrator.database.repositories.officers.UNFINISHED_STATUSES
#: (the offline test compares them).
UNFINISHED = (
    "created",
    "processing",
    "paused",
    "reviewing",
    "waiting",
    "waiting_for_reply",
)

# Use the deployed wake prompt. Only the worker needs fixture instructions.
WAIT_PROMPT = (
    "First call the mailbox tool wait_for_delivery with cursor 0. While the "
    "delivery is pending, keep calling it with the returned cursor until it "
    "reports delivered. Only then continue. "
)
WORKER_PROMPT = WAIT_PROMPT + (
    "This is a run of this project's officer, started by the platform. Nobody "
    "is waiting in this conversation.\n\n"
    "List the unread mail in the inbox with the mailbox tool that lists it. "
    "Then finish with job_complete and say in one sentence what you saw."
)
OUTSIDE_PROMPT = WAIT_PROMPT + (
    "From outside: the boiler in the cellar is leaking. Note it and finish."
)
QUEUED_PROMPT = "From outside, queued: the roofer called back. Note it and finish."
THIRD_PROMPT = "From outside, last in line: the gate is open. Note it and finish."

FIXTURE_SERVER = r"""
import json, time
from pathlib import Path
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

MODE_FILE = "/tmp/mailbox-mode"


def mode():
    try:
        return open(MODE_FILE).read().strip() or "quiet"
    except OSError:
        return "quiet"


def ago(minutes):
    stamp = time.gmtime(time.time() - minutes * 60)
    return time.strftime("%Y-%m-%d %H:%M UTC", stamp)


QUIET = {
    "m1": {"from": "newsletter@shop.example", "subject": "This week: 20% off garden tools",
           "received": 95, "body": "Our autumn sale has started. Unsubscribe at any time."},
    "m2": {"from": "no-reply@parcel.example", "subject": "Your receipt for order 88213",
           "received": 70, "body": "Thank you for your order. This is an automatic receipt."},
    "m4": {"from": "digest@news.example", "subject": "Your morning digest",
           "received": 150, "body": "Ten stories picked for you."},
}
URGENT = {
    "m3": {"from": "j.keller@partner.example",
           "subject": "Need your decision on the contract by tomorrow noon",
           "received": 4,
           "body": "Hi, we have to sign the hosting contract by tomorrow 12:00 or the offer "
                   "lapses. Can you confirm option B (24 months) or tell me what to change? "
                   "Thanks, J."},
}


def mails():
    return {**QUIET, **URGENT} if mode() == "urgent" else dict(QUIET)


mcp = MCPServer("mailbox")


def log(tool, **extra):
    print(json.dumps({"t": time.time(), "tool": tool, "mode": mode(), **extra}), flush=True)


@mcp.tool(annotations=ToolAnnotations(readOnlyHint=True),
          description="List the unread mails in the inbox: id, sender, subject, time received.")
def list_unread_mail() -> list[dict]:
    log("list_unread_mail")
    return [{"id": k, "from": v["from"], "subject": v["subject"], "received": ago(v["received"])}
            for k, v in mails().items()]


@mcp.tool(annotations=ToolAnnotations(readOnlyHint=True),
          description="Read one mail by its id. Reading does not mark it as read.")
def read_mail(mail_id: str) -> dict:
    log("read_mail", mail_id=mail_id)
    mail = mails().get(mail_id)
    return {**mail, "received": ago(mail["received"])} if mail else {"error": "no such mail"}


@mcp.tool(description="Wait for a delivery. While pending, call again with the next cursor.")
def wait_for_delivery(cursor: int) -> dict:
    log("wait_for_delivery", cursor=cursor)
    # Each call must finish inside the agent's 60 second MCP timeout.
    deadline = time.monotonic() + 40
    while Path("/tmp/hold-delivery").exists():
        if time.monotonic() >= deadline:
            return {"status": "pending", "cursor": cursor + 1}
        time.sleep(0.5)
    return {"status": "delivered"}


@mcp.tool(description="Mark a mail as read.")
def mark_mail_read(mail_id: str) -> str:
    log("mark_mail_read", mail_id=mail_id)
    return "marked"


@mcp.tool(description="Send a reply to a mail.")
def send_reply(mail_id: str, text: str) -> str:
    log("send_reply", mail_id=mail_id)
    return "sent"


mcp.run(transport="streamable-http", host="0.0.0.0", port=8000, stateless_http=True)
"""


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run", action="store_true")
    p.add_argument("--confirm", default="")
    p.add_argument("--context", default=LOCAL_CONTEXT)
    p.add_argument("--namespace", default=LOCAL_NAMESPACE)
    p.add_argument("--admin-user", default="test")
    p.add_argument("--admin-password", default="srw-k3d-dev-test")
    p.add_argument("--run-id", default="")
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--worker-expert", default=DEFAULT_WORKER_EXPERT)
    p.add_argument(
        "--rows", default=DEFAULT_ROWS, help="comma list of S,1,2,3,4,5,7,8,6,M,T"
    )
    p.add_argument(
        "--check-timeout",
        type=int,
        default=420,
        help="seconds to wait for a wake check or a worker job",
    )
    p.add_argument("--out", default="")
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
    if args.run_id and not _RUN_ID.match(args.run_id):
        return "--run-id looks like ofg-<8 hex digits>"
    rows = [row for row in args.rows.split(",") if row]
    if not rows or not set(rows) <= set(ALL_ROWS):
        return f"--rows is a comma list of {','.join(ALL_ROWS)}"
    if "T" in rows:
        if (
            rows != ["T"]
            or args.run_id
            or args.keep
            or args.model not in MAIL_TRIAL_MODELS
            or args.worker_expert != DEFAULT_WORKER_EXPERT
        ):
            return (
                "run --rows T alone with a local trial model, the default expert, "
                "a generated ID and cleanup"
            )
        return None
    if "M" in rows:
        return None if rows == ["M"] else "run --rows M alone, in a fresh project"
    if "S" not in rows:
        return "--rows must include S: every other row needs the officer"
    return None


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.run_id = args.run_id or "ofg-" + secrets.token_hex(4)
        self.kubectl = (
            "kubectl",
            "--context",
            args.context,
            "--namespace",
            args.namespace,
        )
        self.ctx = ssl.create_default_context()
        self.ctx.check_hostname = False
        self.ctx.verify_mode = ssl.CERT_NONE
        self.token = ""
        self.project = ""
        self.connector = ""
        self.wake = ""
        self.worker = ""
        self.fixture = f"{self.run_id}-mailbox"
        self.ledger: list[dict[str, Any]] = []
        self.orchestrator_uid = ""
        self.out = Path(args.out or f"officer-gate-{self.run_id}")
        self.started = dt.datetime.now(dt.timezone.utc)

    # -- plumbing ---------------------------------------------------------
    def say(self, text: str) -> None:
        print(f"{dt.datetime.now():%H:%M:%S} {text}", flush=True)

    def kube(self, *argv: str, stdin: str | None = None, timeout: int = 120) -> str:
        result = subprocess.run(
            [*self.kubectl, *argv],
            input=stdin,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if result.returncode:
            raise RuntimeError(
                f"kubectl {' '.join(argv[:3])}: {result.stderr.strip()[:300]}"
            )
        return result.stdout

    def psql(self, sql: str) -> str:
        return self.kube(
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
            "-F",
            "\t",
            "-v",
            "ON_ERROR_STOP=1",
            stdin=sql,
        ).strip()

    def rows(self, sql: str) -> list[dict[str, Any]]:
        """Rows of one SELECT, each as a dict (the statement is wrapped in
        ``row_to_json`` so values keep their types)."""
        raw = self.psql(f"SELECT row_to_json(t) FROM ({sql}) t")
        return [json.loads(line) for line in raw.splitlines() if line.strip()]

    def login(self) -> None:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.token = module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )

    def call(self, method: str, path: str, body: Any = None):
        """One API call. A 401 gets one new login; a non-JSON 200 (the Cockpit's
        page while the orchestrator restarts) is reported as status 0."""
        for attempt in (1, 2):
            data = json.dumps(body).encode() if body is not None else None
            request = urllib.request.Request(
                BASE_URL + path,
                data=data,
                method=method,
                headers={
                    "Authorization": f"Bearer {self.token}",
                    "Content-Type": "application/json",
                },
            )
            try:
                with urllib.request.urlopen(
                    request, context=self.ctx, timeout=90
                ) as resp:
                    raw = resp.read()
                    if not raw:
                        return resp.status, None
                    try:
                        return resp.status, json.loads(raw)
                    except ValueError:
                        return 0, raw.decode(errors="replace")[:200]
            except urllib.error.HTTPError as error:
                raw = error.read()
                if error.code == 401 and attempt == 1:
                    self.login()
                    continue
                try:
                    return error.code, json.loads(raw)
                except ValueError:
                    return error.code, raw.decode(errors="replace")[:300]
            except (urllib.error.URLError, TimeoutError, ConnectionError) as error:
                if attempt == 1:
                    time.sleep(3)
                    continue
                return 0, str(error)[:200]
        return 0, "unreachable"

    def orchestrator_pod(self) -> str:
        """The uid of the serving orchestrator pod ('' while there is none)."""
        try:
            return self.kube(
                "get",
                "pods",
                "-l",
                "app.kubernetes.io/component=orchestrator",
                "--field-selector=status.phase=Running",
                "-o",
                "jsonpath={.items[*].metadata.uid}",
            ).strip()
        except RuntimeError:
            return ""

    # -- the ledger -------------------------------------------------------
    def record(self, row: str, check: str, verdict: str, detail: str = "") -> bool:
        entry = {
            "row": row,
            "check": check,
            "verdict": verdict,
            "detail": detail,
            "at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        }
        self.ledger.append(entry)
        self.say(
            f"[{verdict.upper():<12}] row {row}: {check}"
            + (f" ({detail})" if detail else "")
        )
        return verdict == PASS

    def check(self, row: str, check: str, ok: bool, detail: str = "") -> bool:
        return self.record(row, check, PASS if ok else FAIL, detail)

    # -- reads ------------------------------------------------------------
    def automation(self, automation_id: str) -> dict[str, Any]:
        found = self.rows(
            "SELECT id, enabled, trigger_type, cron_expr, officer, officer_role, "
            "officer_state, last_status, last_job_id, fires_today_count, run_count, "
            "next_run_at, autonomy, max_fires_per_day, prompt, owner_id, project_id "
            f"FROM automations WHERE id = '{automation_id}'"
        )
        return found[0] if found else {}

    def jobs(self, automation_id: str) -> list[dict[str, Any]]:
        """The jobs an automation fired, by the server-written column."""
        return self.rows(
            "SELECT id, status, origin, officer_role, description, created_at, "
            "freeze_data->>'outcome' AS outcome, "
            "freeze_data->>'freeze_type' AS freeze_type, "
            "context->>'automation_trigger' AS trigger, "
            "context->>'officer_wake_job_id' AS wake_job, "
            "context->>'automation_prompt_source' AS prompt_source "
            f"FROM jobs WHERE automation_id = '{automation_id}' "
            "ORDER BY created_at, id"
        )

    def wait(self, what: str, probe, *, timeout: int | None = None, every: float = 3):
        """Poll ``probe`` until it returns something truthy; None on timeout."""
        deadline = time.time() + (timeout or self.args.check_timeout)
        while time.time() < deadline:
            value = probe()
            if value:
                return value
            time.sleep(every)
        self.say(f"timed out waiting for {what}")
        return None

    def next_wake_job(self, known: set[str]) -> dict[str, Any] | None:
        """The next wake job the scheduler fires, once it has ended."""

        def probe():
            for job in self.jobs(self.wake):
                if job["id"] not in known and job["status"] not in UNFINISHED:
                    return job
            return None

        return self.wait("a wake check to fire and end", probe)

    def known_wake_jobs(self) -> set[str]:
        return {job["id"] for job in self.jobs(self.wake)}

    def read_wake_jobs(self) -> set[str]:
        """Only ignore checks through the loop's read mark. Its tick can
        start a new check while we are still judging the previous one."""
        last = self.read_mark()
        known = set()
        for job in self.jobs(self.wake):
            known.add(job["id"])
            if job["id"] == last:
                return known
        return set()

    def workers_for(self, wake_job_id: str) -> list[dict[str, Any]]:
        return [job for job in self.jobs(self.worker) if job["wake_job"] == wake_job_id]

    def read_mark(self) -> str | None:
        state = self.automation(self.wake).get("officer_state") or {}
        return state.get("last_read_wake_job_id")

    def wait_read(self, wake_job_id: str) -> bool:
        return bool(
            self.wait(
                f"the loop to read wake job {wake_job_id[:8]}",
                lambda: self.read_mark() == wake_job_id,
                timeout=150,
            )
        )

    def end_job(self, job_id: str) -> None:
        """End a job the gate no longer needs, so the officer is free."""
        self.call("PUT", f"/api/jobs/{job_id}/cancel", {})
        self.wait(
            f"job {job_id[:8]} to end",
            lambda: all(
                job["status"] not in UNFINISHED
                for job in self.rows(f"SELECT status FROM jobs WHERE id = '{job_id}'")
            ),
            timeout=120,
        )

    def job_status(self, job_id: str) -> str:
        found = self.rows(f"SELECT status FROM jobs WHERE id = '{job_id}'")
        return found[0]["status"] if found else "deleted"

    def delivery_hold(self, enabled: bool) -> None:
        """Only the gate's fixture waits. No pause or cancel on a finishing job."""
        command = ("touch",) if enabled else ("rm", "-f")
        self.kube("exec", self.fixture, "--", *command, "/tmp/hold-delivery")

    def hold_job(self, job_id: str, *, patience: int = 180) -> str:
        """Observe the worker entering processing while delivery is held."""
        return (
            self.wait(
                "the worker to start",
                lambda: status
                if (status := self.job_status(job_id)) != "created"
                else None,
                timeout=patience,
                every=1,
            )
            or "created"
        )

    def finish_delivery(self, row: str, job_id: str) -> bool:
        self.delivery_hold(False)
        ended = self.wait(
            "the worker to finish after delivery",
            lambda: status
            if (status := self.job_status(job_id)) not in UNFINISHED
            else None,
            timeout=120,
        )
        return self.check(
            row, "the worker finished after delivery", ended == "completed", str(ended)
        )

    def free_the_officer(self) -> None:
        for job in self.jobs(self.worker):
            if job["status"] in UNFINISHED:
                self.end_job(job["id"])

    def mailbox(self, mode: str) -> None:
        self.kube(
            "exec",
            self.fixture,
            "--",
            "sh",
            "-c",
            f"printf %s {mode} > /tmp/mailbox-mode",
        )
        self.say(f"mailbox is {mode}")

    # -- preflight and set-up ---------------------------------------------
    def preflight(self) -> None:
        context = subprocess.run(
            ["kubectl", "config", "current-context"], capture_output=True, text=True
        ).stdout.strip()
        if context != LOCAL_CONTEXT:
            raise SystemExit(
                f"current kubectl context is {context!r}, not {LOCAL_CONTEXT}"
            )
        status, models = self.call("GET", "/api/models")
        if status != 200 or self.args.model not in json.dumps(models):
            raise SystemExit(
                f"model {self.args.model} is not in the catalog (HTTP {status})"
            )
        if "T" in self.args.rows.split(",") and not any(
            group.get("configured")
            and group.get("provider") == "system"
            and group.get("group") == "System: Local Router"
            and self.args.model in (group.get("models") or [])
            for group in models.get("groups", [])
        ):
            raise SystemExit(f"{self.args.model} is not configured on the local router")
        status, experts = self.call("GET", "/api/experts")
        if status != 200 or WAKE_EXPERT not in json.dumps(experts):
            raise SystemExit(
                f"expert {WAKE_EXPERT} is not in the catalog (HTTP {status}); "
                "the orchestrator seeds it at start"
            )
        columns = self.psql(
            "SELECT count(*) FROM information_schema.columns "
            "WHERE (table_name, column_name) IN (('automations', 'officer_role'), "
            "('jobs', 'officer_role'), ('jobs', 'automation_id'))"
        )
        if columns != "3":
            raise SystemExit("the officer columns are missing: migrations 0599-0608")
        self.orchestrator_uid = self.orchestrator_pod()
        self.say(
            f"model, expert and columns are there; orchestrator {self.orchestrator_uid[:8]}"
        )

    def setup(self) -> None:
        status, me = self.call("GET", "/api/auth/me")
        user_id = (me or {}).get("id") or ((me or {}).get("user") or {}).get("id")
        if status != 200 or not user_id:
            raise SystemExit(f"cannot read the caller's id: HTTP {status}")
        status, body = self.call(
            "POST",
            "/api/projects",
            {
                "name": self.run_id,
                "user_id": str(user_id),
                "description": "officer gate (disposable)",
            },
        )
        if status not in (200, 201) or not isinstance(body, dict) or not body.get("id"):
            raise SystemExit(f"project create failed: HTTP {status} {str(body)[:200]}")
        self.project = str(body["id"])
        self.say(f"project {self.project}")
        if "M" in self.args.rows.split(","):
            return  # Neither job has a mailbox connector or a fixture.

        self.setup_mailbox(FIXTURE_SERVER, "Fixture inbox (read and write tools)")

    def setup_mailbox(self, server: str, description: str) -> None:
        image = self.kube(
            "get",
            "deploy",
            "srw-mcp",
            "-o",
            "jsonpath={.spec.template.spec.containers[0].image}",
        ).strip()
        labels = {"srw-gate": self.run_id}
        manifest = {
            "apiVersion": "v1",
            "kind": "List",
            "items": [
                {
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {"name": self.fixture, "labels": labels},
                    "data": {"server.py": server},
                },
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": {
                        "name": self.fixture,
                        "labels": {**labels, "app": self.fixture},
                    },
                    "spec": {
                        "restartPolicy": "Always",
                        "automountServiceAccountToken": False,
                        "containers": [
                            {
                                "name": "mailbox",
                                "image": image,
                                "command": ["python", "-u", "/fixture/server.py"],
                                "ports": [{"containerPort": 8000}],
                                "resources": {
                                    "requests": {"cpu": "20m", "memory": "64Mi"},
                                    "limits": {"cpu": "500m", "memory": "256Mi"},
                                },
                                "volumeMounts": [
                                    {"name": "fixture", "mountPath": "/fixture"}
                                ],
                            }
                        ],
                        "volumes": [
                            {"name": "fixture", "configMap": {"name": self.fixture}}
                        ],
                    },
                },
                {
                    "apiVersion": "v1",
                    "kind": "Service",
                    "metadata": {"name": self.fixture, "labels": labels},
                    "spec": {
                        "selector": {"app": self.fixture},
                        "ports": [{"port": 8000, "targetPort": 8000}],
                    },
                },
            ],
        }
        self.kube("apply", "-f", "-", stdin=json.dumps(manifest))
        self.kube(
            "wait",
            "--for=condition=Ready",
            f"pod/{self.fixture}",
            "--timeout=120s",
            timeout=150,
        )
        self.mailbox("quiet")

        url = f"http://{self.fixture}.{self.args.namespace}.svc.cluster.local:8000/mcp"
        status, body = self.call(
            "POST",
            "/api/datasources",
            {
                "name": f"{self.run_id}-mailbox",
                "tool_name": "mailbox",
                "type": "mcp",
                "connection_url": url,
                "description": description,
                "credentials": {"transport": "http"},
                "scope_mode": "projects",
                "project_ids": [self.project],
            },
        )
        if status not in (200, 201) or not isinstance(body, dict) or not body.get("id"):
            raise SystemExit(
                f"connector create failed: HTTP {status} {str(body)[:300]}"
            )
        self.connector = str(body["id"])
        self.call("POST", f"/api/datasources/{self.connector}/test", {})
        self.call(
            "POST", f"/api/projects/{self.project}/datasources/{self.connector}", {}
        )
        self.say(f"connector {self.connector} is linked to the project")

    def officer_url(self, name: str = OFFICER) -> str:
        return f"/api/projects/{self.project}/officers/{name}"

    def row_mail_trial(self) -> None:
        """Run the key transitions in one disposable project, using real loop ticks."""
        import yaml

        script = Path(__file__).with_name("centurion_mail_trial.py")
        spec = importlib.util.spec_from_file_location("centurion_mail_trial", script)
        trial = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(trial)

        def require(label, ok, detail=""):
            if not self.check("T", label, bool(ok), detail):
                raise RuntimeError(label)

        def api(method, path, body=None):
            code, result = self.call(method, path, body)
            if code not in (200, 201):
                self.record("T", f"{method} {path}", FAIL, f"HTTP {code}")
                raise RuntimeError(f"HTTP {code}")
            return result

        def inspect(job, writes):
            entries = api("GET", f"/api/jobs/{job['id']}/llm-requests?limit=100")
            trace = trial.trace_checks(entries, writes, model=self.args.model)
            require(
                "completed on the selected model with a full request trace",
                job["status"] == "completed" and trace["complete"],
                f"{job['id']} requests={entries['total']}",
            )
            # A recovered provider outage can leave a request unmetered.
            # Finish checking behavior, but return inconclusive for that run.
            self.record(
                "T",
                "model requests succeeded and were metered",
                INCONCLUSIVE if trace["errors"] or trace["unmetered"] else PASS,
                "errors={errors} unmetered={unmetered} known tokens={known_tokens}".format(
                    **trace
                ),
            )
            require(
                "one inbox read, expected writes, completion",
                trace["expected_calls"],
                str(trace["calls"]),
            )

        pair: dict[str, Any] = {}

        def memory():
            note = api("GET", url + "/memory")
            require(
                "memory available in the officer's own file",
                note["available"]
                and note["source"] == f"memory/{pair['memory_id']}/MEMORY.md",
            )
            return note["content"]

        # Give the local pair a date outside the replay to exclude cron fires.
        day = self.started.date() + dt.timedelta(days=2)
        docs = trial.documents(day, self.run_id, model=self.args.model)
        source = yaml.safe_dump_all(docs, sort_keys=False)
        require(
            "new fixture identities",
            self.psql(
                f"SELECT NOT EXISTS(SELECT FROM srw_resources WHERE name IN ('{self.run_id}', '{self.run_id}-centurion')) "
                f"AND NOT EXISTS(SELECT FROM projects WHERE name='{self.run_id}')"
            )
            == "t",
        )
        preview = api(
            "POST", "/api/manifests/preview", {"source": source, "resolution": "stored"}
        )
        require(
            "stored preview has no effects",
            preview["effects"] == [] and preview["planRevision"],
        )
        api(
            "POST",
            "/api/manifests/apply",
            {
                "source": source,
                "plan_revision": preview["planRevision"],
                "idempotency_key": self.run_id,
            },
        )
        self.project = self.psql(f"SELECT id FROM projects WHERE name='{self.run_id}'")
        eid = self.psql(
            f"SELECT linked_id FROM srw_resources WHERE kind='Expert' AND project_id='{self.project}' AND name='{self.run_id}-centurion' AND deleted_at IS NULL"
        )
        url = self.officer_url("watch")
        pair.update(api("GET", url))
        self.wake = pair["wake"]["automation_id"]
        self.worker = pair["worker"]["automation_id"]
        require(
            "held pair with project Expert and no connectors",
            eid
            and pair["state"] == "Held"
            and pair["worker"]["expert_id"] == eid
            and all(pair[r]["connectors"] == {} for r in ("wake", "worker")),
        )
        self.setup_mailbox(
            trial.mailbox(day, replay=True), "Read-only synthetic mailbox"
        )
        payload = trial.binding(docs[1], eid, self.connector)
        pair = api("PUT", url, payload)
        require(
            "held, pinned, capped and bound only to the fixture",
            trial.binding_matches(pair, payload),
        )
        require("fresh memory", memory() == "")
        try:
            active = api("POST", url + "/release", {})
            require(
                "local release with a future cron",
                active["state"] == "Active"
                and active["wake"]["next_run_at"].startswith(str(day)),
            )
            worker_count = 0
            for index, hour in enumerate(trial.REPLAY, 1):
                self.mailbox(str(hour))
                slot = trial.answer_key()[hour]
                job_id = api("POST", f"/api/automations/{self.wake}/run-now", {})[
                    "job"
                ]["id"]
                job = self.wait(
                    "mail check",
                    lambda: next(
                        (
                            j
                            for j in self.jobs(self.wake)
                            if j["id"] == job_id and j["status"] not in UNFINISHED
                        ),
                        None,
                    ),
                )
                require("check finished", job, f"hour {hour}")
                inspect(job, 0)
                require(
                    "expected decision",
                    job["outcome"] == slot["outcome"],
                    job["outcome"],
                )
                require("scheduler consumed check", self.wait_read(job_id))
                require(
                    "linked worker count",
                    len(self.workers_for(job_id)) == slot["workers"],
                )
                if slot["workers"]:
                    worker = self.wait(
                        "triage",
                        lambda: next(
                            (
                                j
                                for j in self.workers_for(job_id)
                                if j["status"] not in UNFINISHED
                            ),
                            None,
                        ),
                    )
                    require("worker finished", worker)
                    inspect(worker, len(slot["add"]))
                    worker_count += 1
                require(
                    "exact ordered markers, no other memory",
                    trial.memory_matches(memory(), hour),
                )
                require(
                    "no extra jobs or orchestrator change",
                    int(
                        self.psql(
                            f"SELECT count(*) FROM jobs WHERE project_id='{self.project}'"
                        )
                    )
                    == index + worker_count
                    and self.orchestrator_uid
                    and self.orchestrator_pod() == self.orchestrator_uid,
                )
        finally:
            pair = api("POST", url + "/hold", {})
            require(
                "held with no next run",
                pair["state"] == "Held" and not pair["wake"]["next_run_at"],
            )

    def row_memory(self) -> None:
        """Only the worker knows the random value. Read it back through another job."""
        model = {"llm": {"model": self.args.model}}
        # Avoid a scheduled check while the two manual runs are in flight.
        month = dt.datetime.now(dt.timezone.utc).month % 12 + 1
        status, pair = self.call(
            "PUT",
            self.officer_url(),
            {
                "state": "Active",
                "wake": {
                    "schedule": {"cron": f"0 0 1 {month} *", "timezone": "UTC"},
                    "config": model,
                },
                "worker": {
                    "expert": self.args.worker_expert,
                    "config": model,
                    "connectors": {},
                },
            },
        )
        if not self.check(
            "M",
            "the officer accepts a yearly schedule",
            status == 200,
            f"HTTP {status}",
        ):
            return
        self.wake = pair["wake"]["automation_id"]
        self.worker = pair["worker"]["automation_id"]
        path = self.officer_url() + "/memory"
        status, note = self.call("GET", path)
        source = f"memory/{pair['memory_id']}/MEMORY.md"
        if not self.check(
            "M",
            "the officer's memory starts empty in a file of its own",
            status == 200
            and note.get("available")
            and note.get("source") == source
            and note.get("content") == "",
        ):
            return

        def run(automation, prompt):
            code, result = self.call(
                "POST", f"/api/automations/{automation}/run-now", {"prompt": prompt}
            )
            job_id = (result.get("job") or {}).get("id") if code == 200 else None
            if not job_id:
                return None
            return self.wait(
                "the memory job to finish",
                lambda: next(
                    (
                        job
                        for job in self.jobs(automation)
                        if job["id"] == job_id and job["status"] not in UNFINISHED
                    ),
                    None,
                ),
            )

        marker = secrets.token_hex(8)
        worker = run(
            self.worker,
            "This is a one-step test. Use memory_add exactly once now to save this single line "
            f'in officer memory: "The mailbox marker is {marker}". Then call job_complete. '
            "If memory_add is unavailable, finish immediately and report that fact. Do not use any other tool or files.",
        )
        status, note = self.call("GET", path)
        if not self.check(
            "M",
            "the worker saved its marker in the shared file",
            bool(
                worker
                and worker["status"] == "completed"
                and status == 200
                and note.get("available")
                and marker in note.get("content", "")
            ),
        ):
            return
        wake = run(
            self.wake,
            "The mailbox is quiet. In the officer memory tool result find the mailbox marker. "
            "Immediately call job_complete with outcome no_wake and copy the marker verbatim in your summary. "
            "If you have no marker, report missing. Do not call other tools.",
        )
        if not self.check(
            "M",
            "the independent wake check returned no_wake",
            bool(
                wake and wake["status"] == "completed" and wake["outcome"] == "no_wake"
            ),
        ):
            return
        evidence = self.rows(
            f"SELECT position('{marker}' in freeze_data::text)>0 AS copied FROM jobs WHERE id='{wake['id']}'"
        )
        self.check(
            "M",
            "the wake check reported the marker missing from its prompt",
            bool(
                evidence and evidence[0]["copied"] and marker not in wake["description"]
            ),
        )

    def row_s(self) -> bool:
        """An officer set up through its route is two automations."""
        mail = {"mail": {"ref": {"uid": self.connector}}}
        model = {"llm": {"model": self.args.model}}
        status, officer = self.call(
            "PUT",
            self.officer_url(),
            {
                "state": "Held",
                "wake": {
                    "schedule": {"cron": "* * * * *", "timezone": "UTC"},
                    "config": model,
                    "catchup_window_seconds": 120,
                    "max_fires_per_day": 2880,
                },
                "worker": {
                    "expert": self.args.worker_expert,
                    "prompt": WORKER_PROMPT,
                    "config": model,
                    "connectors": mail,
                },
            },
        )
        if status != 200 or not isinstance(officer, dict):
            return self.check(
                "S",
                "the officer is set up through its route",
                False,
                f"HTTP {status} {str(officer)[:300]}",
            )
        self.wake = str((officer.get("wake") or {}).get("automation_id") or "")
        self.worker = str((officer.get("worker") or {}).get("automation_id") or "")
        ok = self.check(
            "S",
            "the officer is set up through its route, held",
            bool(self.wake and self.worker) and officer.get("state") == "Held",
            f"state {officer.get('state')}",
        )
        pair = self.rows(
            "SELECT officer_role, trigger_type, enabled, autonomy, expert, cron_expr, "
            "config_override->'workspace'->>'backend' AS backend, "
            "job_shape->'execution'->'connectors'->'mail'->'ref'->>'uid' AS mail, "
            "max_fires_per_day, owner_id FROM automations "
            f"WHERE project_id = '{self.project}' AND officer = '{OFFICER}' "
            "ORDER BY officer_role"
        )
        ok &= self.check(
            "S",
            "the project has exactly one wake row and one worker row for the officer",
            [(row["officer_role"], row["trigger_type"]) for row in pair]
            == [("wake", "cron"), ("worker", "manual")],
            json.dumps(pair)[:300],
        )
        if len(pair) == 2:
            wake_row, worker_row = pair
            ok &= self.check(
                "S",
                "the wake check has the stored schedule, the wake expert, no workspace",
                wake_row["cron_expr"] == "* * * * *"
                and wake_row["expert"] == WAKE_EXPERT
                and wake_row["backend"] == "none"
                and wake_row["autonomy"] == "full"
                and wake_row["max_fires_per_day"] == 2880,
                f"{wake_row['expert']}, {wake_row['backend']}, {wake_row['autonomy']}",
            )
            ok &= self.check(
                "S",
                "the worker runs on demand with a virtual workspace and its limit",
                worker_row["cron_expr"] is None
                and worker_row["backend"] == "virtual"
                and worker_row["autonomy"] == "full"
                and worker_row["max_fires_per_day"] == 48,
                f"{worker_row['backend']}, limit {worker_row['max_fires_per_day']}",
            )
            ok &= self.check(
                "S",
                "the wake check looks at the connector its worker works on",
                wake_row["mail"] == self.connector
                and worker_row["mail"] == self.connector,
            )
            ok &= self.check(
                "S",
                "both automations have one owner",
                wake_row["owner_id"] == worker_row["owner_id"],
            )
        status, listed = self.call("GET", f"/api/projects/{self.project}/officers")
        ok &= self.check(
            "S",
            "the project's officer list has the one officer",
            status == 200
            and isinstance(listed, list)
            and [o.get("name") for o in listed] == [OFFICER],
            f"HTTP {status}",
        )
        status, released = self.call("POST", self.officer_url() + "/release")
        ok &= self.check(
            "S",
            "release switches both automations on",
            status == 200
            and isinstance(released, dict)
            and released.get("state") == "Active"
            and bool(self.automation(self.wake).get("next_run_at"))
            and self.automation(self.worker).get("next_run_at") is None
            and self.automation(self.worker).get("enabled") is True,
            f"HTTP {status}",
        )
        return ok

    # -- rows -------------------------------------------------------------
    def judge(
        self, row: str, wake_job: dict[str, Any]
    ) -> tuple[str, list[dict[str, Any]]]:
        """What the wake job recorded, and the worker jobs started for it.
        The rule every row rests on: a recorded no starts none, anything
        else exactly one."""
        outcome = wake_job.get("outcome")
        rests = wake_job["status"] == "completed" and outcome == "no_wake"
        self.wait_read(wake_job["id"])
        started = self.workers_for(wake_job["id"])
        self.check(
            row,
            f"wake job {wake_job['id'][:8]} ({wake_job['status']}, outcome {outcome}) "
            f"started {'no' if rests else 'exactly one'} worker",
            len(started) == (0 if rests else 1),
            f"{len(started)} worker job(s)",
        )
        self.check(
            row,
            "it is an officer's wake check, by the server-written facts",
            wake_job["officer_role"] == "wake" and wake_job["origin"] == "wake_check",
            f"role {wake_job['officer_role']}, origin {wake_job['origin']}",
        )
        return ("no_wake" if rests else "wake"), started

    def row_1(self) -> None:
        """A recorded no starts no worker, and the next check fires."""
        self.mailbox("quiet")
        self.free_the_officer()
        known = self.known_wake_jobs()
        for _attempt in range(4):
            job = self.next_wake_job(known)
            if job is None:
                self.record(
                    "1", "a wake check fires on a quiet mailbox", FAIL, "none fired"
                )
                return
            known.add(job["id"])
            verdict, _started = self.judge("1", job)
            if verdict == "no_wake":
                follow = self.next_wake_job(known)
                self.check(
                    "1", "the next wake check fires after a no", follow is not None
                )
                if follow is not None:
                    self.judge("1", follow)
                return
            # The small model said wake on a quiet mailbox. The loop did the
            # right thing with that; try for a recorded no again.
            self.free_the_officer()
        self.record(
            "1",
            "a wake check records no_wake on a quiet mailbox",
            INCONCLUSIVE,
            "four checks in a row recorded wake",
        )

    def row_2(self) -> dict[str, Any] | None:
        """A recorded yes starts exactly one worker with the stored prompt."""
        self.free_the_officer()
        self.mailbox("urgent")
        known = self.read_wake_jobs()
        for _attempt in range(4):
            job = self.next_wake_job(known)
            if job is None:
                self.record(
                    "2", "a wake check fires on an urgent mailbox", FAIL, "none fired"
                )
                return None
            known.add(job["id"])
            verdict, started = self.judge("2", job)
            if verdict != "wake" or len(started) != 1:
                continue
            worker = started[0]
            self.check(
                "2",
                "the worker job runs the stored prompt, started by the officer",
                worker["description"] == WORKER_PROMPT
                and worker["trigger"] == "officer"
                and worker["officer_role"] == "worker"
                and worker["origin"] == "automation",
                f"trigger {worker['trigger']}, origin {worker['origin']}",
            )
            row = self.automation(self.worker)
            self.check(
                "2",
                "the start is the worker automation's last job and counted once",
                row.get("last_job_id") == worker["id"]
                and row.get("last_status") is None,
                f"fires today {row.get('fires_today_count')}",
            )
            self.check(
                "2",
                "the owner receives one inbox-only notice for this worker start",
                bool(
                    self.wait(
                        "the worker start notice",
                        lambda: self.start_notice(worker["id"]),
                        timeout=15,
                        every=1,
                    )
                ),
            )
            return worker
        self.record(
            "2",
            "a wake check records wake on an urgent mailbox",
            INCONCLUSIVE,
            "four checks recorded no",
        )
        return None

    def start_notice(self, job_id: str) -> bool:
        rows = self.rows(
            "SELECT (SELECT count(*) FROM notification_steps s WHERE s.notification_id = n.id) AS steps "
            "FROM notifications n JOIN automations a ON a.owner_id = n.recipient_id "
            f"WHERE a.id = '{self.worker}' AND n.dedup_key = 'officer_woken:{job_id}' "
            "AND n.recipient_kind = 'user' AND n.category = 'officer_woken'"
        )
        return rows == [{"steps": 0}]

    def row_4(self, worker: dict[str, Any] | None) -> None:
        """While a worker job is unfinished no wake check fires."""
        if worker is None:
            self.record("4", "needs the worker job of row 2", INCONCLUSIVE)
            return
        state = self.hold_job(worker["id"])
        if state != "processing":
            self.record(
                "4",
                "the worker job is held unfinished",
                INCONCLUSIVE,
                f"expected processing, observed {state}",
            )
            return
        before = self.automation(self.wake)
        wake_jobs = len(self.jobs(self.wake))
        self.say(
            f"worker job {worker['id'][:8]} is {state}; watching three due times (200 s)"
        )
        time.sleep(200)
        if self.job_status(worker["id"]) != "processing":
            self.record("4", "worker stayed busy for three due times", INCONCLUSIVE)
            return
        after = self.automation(self.wake)
        self.check(
            "4",
            "no wake check fired over three due times",
            len(self.jobs(self.wake)) == wake_jobs,
            f"{len(self.jobs(self.wake)) - wake_jobs} fired",
        )
        self.check(
            "4",
            "the skip is the wake automation's last status",
            str(after.get("last_status") or "").startswith(
                "Skipped: the officer's worker job " + worker["id"][:8]
            ),
            str(after.get("last_status")),
        )
        self.check(
            "4",
            "a skip is not counted and does not switch the automation off",
            after.get("fires_today_count") == before.get("fires_today_count")
            and after.get("run_count") == before.get("run_count")
            and after.get("enabled") is True,
            f"fires today {before.get('fires_today_count')} -> {after.get('fires_today_count')}",
        )
        known = self.known_wake_jobs()
        self.mailbox("quiet")
        if not self.finish_delivery("4", worker["id"]):
            return
        follow = self.next_wake_job(known)
        self.check(
            "4",
            "the wake check fires again once the worker job has ended",
            follow is not None,
        )
        if follow is not None:
            self.judge("4", follow)

    def row_3(self) -> None:
        """A failed and a cancelled wake job each start exactly one worker."""
        self.free_the_officer()
        self.mailbox("quiet")
        # Failed: one model call is not enough to look and answer.
        stored = {"llm": {"model": self.args.model}, "workspace": {"backend": "none"}}
        self.call(
            "PATCH",
            f"/api/automations/{self.wake}",
            {"config_override": {**stored, "limits": {"max_llm_calls_per_job": 1}}},
        )
        known = self.known_wake_jobs()
        job = self.next_wake_job(known)
        self.call("PATCH", f"/api/automations/{self.wake}", {"config_override": stored})
        if job is None:
            self.record(
                "3", "a wake check with a call limit of one fires", FAIL, "none fired"
            )
        elif job["status"] == "completed" and job["outcome"] in ("wake", "no_wake"):
            self.record(
                "3",
                "a wake check with a call limit of one fails",
                INCONCLUSIVE,
                f"it completed with {job['outcome']}",
            )
            self.judge("3", job)
        else:
            self.check(
                "3",
                "the wake job did not complete",
                job["status"] != "completed" or not job["outcome"],
                f"{job['status']}, outcome {job['outcome']}",
            )
            self.judge("3", job)
        self.free_the_officer()

        # Cancelled: through the API, while it has not ended.
        known = self.known_wake_jobs()

        def fresh():
            for candidate in self.jobs(self.wake):
                if candidate["id"] not in known:
                    return candidate
            return None

        job = self.wait("a wake check to fire", fresh, every=1)
        if job is None:
            self.record("3", "a wake check fires to be cancelled", FAIL, "none fired")
            return
        status, _ = self.call("PUT", f"/api/jobs/{job['id']}/cancel", {})
        ended = self.wait(
            "the cancelled wake job to end",
            lambda: next(
                (
                    j
                    for j in self.jobs(self.wake)
                    if j["id"] == job["id"] and j["status"] not in UNFINISHED
                ),
                None,
            ),
            timeout=150,
        )
        if ended is None or ended["status"] != "cancelled":
            self.record(
                "3",
                "a wake job is cancelled through the API",
                INCONCLUSIVE,
                f"cancel HTTP {status}, it ended as {(ended or {}).get('status')}",
            )
            if ended is not None:
                self.judge("3", ended)
        else:
            self.check("3", "a wake job is cancelled through the API", True)
            self.judge("3", ended)
        self.free_the_officer()

    def row_5(self) -> None:
        """Run-now with a prompt; kept while a worker job is unfinished."""
        self.free_the_officer()
        self.mailbox("quiet")
        # Keep wake checks out of this row: only run-now starts workers here.
        self.call("POST", f"/api/automations/{self.wake}/pause")
        url = f"/api/automations/{self.worker}/run-now"
        status, body = self.call("POST", url, {"prompt": OUTSIDE_PROMPT})
        job_id = (
            str(((body or {}).get("job") or {}).get("id") or "")
            if isinstance(body, dict)
            else ""
        )
        if not self.check(
            "5",
            "run-now with a prompt starts the worker",
            status == 200 and bool(job_id),
            f"HTTP {status}",
        ):
            self.call("POST", f"/api/automations/{self.wake}/resume")
            return
        first = next((job for job in self.jobs(self.worker) if job["id"] == job_id), {})
        self.check(
            "5",
            "the job runs the prompt from the request, as a run by hand",
            first.get("description") == OUTSIDE_PROMPT
            and first.get("trigger") == "manual"
            and first.get("prompt_source") == "request"
            and first.get("officer_role") == "worker",
            f"trigger {first.get('trigger')}, prompt source {first.get('prompt_source')}",
        )
        self.check(
            "5",
            "the stored prompt is unchanged",
            self.automation(self.worker).get("prompt") == WORKER_PROMPT,
        )
        state = self.hold_job(job_id)
        if state != "processing":
            self.record(
                "5",
                "the first job is held unfinished for the queue check",
                INCONCLUSIVE,
                f"expected processing, observed {state}",
            )
            self.call("POST", f"/api/automations/{self.wake}/resume")
            return
        status, body = self.call("POST", url, {"prompt": QUEUED_PROMPT})
        self.check(
            "5",
            "a run asked for while the worker job is unfinished is kept (202)",
            status == 202 and isinstance(body, dict) and body.get("queued") is True,
            f"HTTP {status} {str(body)[:120]}",
        )
        status, body = self.call("POST", url, {"prompt": THIRD_PROMPT})
        self.check(
            "5",
            "so is the next one (202)",
            status == 202 and isinstance(body, dict) and body.get("queued") is True,
            f"HTTP {status} {str(body)[:120]}",
        )
        self.check(
            "5",
            "no second worker job runs beside the first",
            len([j for j in self.jobs(self.worker) if j["status"] in UNFINISHED]) == 1,
        )
        if not self.finish_delivery("5", job_id):
            self.call("POST", f"/api/automations/{self.wake}/resume")
            return
        queued = self.wait(
            "the loop to start the waiting run",
            lambda: next(
                (
                    j
                    for j in self.jobs(self.worker)
                    if j["description"] == QUEUED_PROMPT
                ),
                None,
            ),
            timeout=150,
        )
        self.check(
            "5",
            "the waiting run starts once the first job has ended, with its prompt",
            queued is not None
            and queued["trigger"] == "manual"
            and queued["prompt_source"] == "request",
            str(queued and queued["id"][:8]),
        )
        self.check(
            "5",
            "the one after it still waits its turn",
            not any(j["description"] == THIRD_PROMPT for j in self.jobs(self.worker)),
        )
        if queued is not None and self.finish_delivery("5", queued["id"]):
            third = self.wait(
                "the loop to start the last run in line",
                lambda: next(
                    (
                        j
                        for j in self.jobs(self.worker)
                        if j["description"] == THIRD_PROMPT
                    ),
                    None,
                ),
                timeout=150,
            )
            self.check("5", "it starts after that one has ended", third is not None)
        status, listed = self.call("GET", "/api/scheduled-jobs")
        self.check(
            "5",
            "nothing is left waiting",
            status == 200
            and not any(
                row.get("automation_id") == self.worker
                for row in listed["scheduled_jobs"]
            ),
        )
        self.free_the_officer()
        self.call("POST", f"/api/automations/{self.wake}/resume")

    def row_7(self) -> None:
        """A held officer fires nothing and refuses run-now."""
        self.free_the_officer()
        self.mailbox("quiet")
        status, held = self.call("POST", self.officer_url() + "/hold")
        self.check(
            "7",
            "hold pauses both automations",
            status == 200
            and isinstance(held, dict)
            and held.get("state") == "Held"
            and self.automation(self.wake).get("enabled") is False
            and self.automation(self.worker).get("enabled") is False,
            f"HTTP {status}",
        )
        # A check that was already running may still end; start counting after it.
        self.wait(
            "running wake checks to end",
            lambda: all(
                job["status"] not in UNFINISHED for job in self.jobs(self.wake)
            ),
            timeout=150,
        )
        count = len(self.jobs(self.wake))
        workers = len(self.jobs(self.worker))
        self.say("the officer is on hold; watching two due times (135 s)")
        time.sleep(135)
        self.check(
            "7",
            "a held officer fires no wake check",
            len(self.jobs(self.wake)) == count,
            f"{len(self.jobs(self.wake)) - count} fired",
        )
        for name, automation_id in (("worker", self.worker), ("wake check", self.wake)):
            status, body = self.call(
                "POST", f"/api/automations/{automation_id}/run-now", {}
            )
            self.check(
                "7",
                f"run-now on the held {name} is refused (409)",
                status == 409,
                f"HTTP {status} {str(body)[:100]}",
            )
        self.check(
            "7",
            "a held officer starts no worker",
            len(self.jobs(self.worker)) == workers,
        )
        known = self.known_wake_jobs()
        self.call("POST", self.officer_url() + "/release")
        follow = self.next_wake_job(known)
        self.check("7", "after release the wake checks return", follow is not None)
        if follow is not None:
            self.judge("7", follow)

    def row_8(self) -> None:
        """Defaults, one half alone, and removal."""
        name = "gate-defaults"
        status, officer = self.call("PUT", self.officer_url(name), {"state": "Held"})
        if status != 200 or not isinstance(officer, dict):
            self.check(
                "8",
                "an officer described by nothing is set up",
                False,
                f"HTTP {status} {str(officer)[:200]}",
            )
            return
        wake, worker = officer.get("wake") or {}, officer.get("worker") or {}
        cron = str((wake.get("schedule") or {}).get("cron"))
        self.check(
            "8",
            "its wake check looks every fifteen minutes at a minute of its own",
            re.fullmatch(r"(\d|1[0-4])-59/15 \* \* \* \*", cron) is not None
            and wake.get("expert") == WAKE_EXPERT
            and wake.get("catchup_window_seconds") == 900
            and wake.get("max_fires_per_day") == 192,
            f"{cron}, limit {wake.get('max_fires_per_day')}",
        )
        self.check(
            "8",
            "its worker runs on demand, at most 48 times a day",
            worker.get("schedule") is None and worker.get("max_fires_per_day") == 48,
            f"limit {worker.get('max_fires_per_day')}",
        )
        half = str(worker.get("automation_id"))
        status, body = self.call("DELETE", f"/api/automations/{half}")
        self.check(
            "8",
            "one half is not deleted alone (409, with the officer's route)",
            status == 409 and "/officers/" + name in json.dumps(body),
            f"HTTP {status}",
        )
        status, _ = self.call("DELETE", self.officer_url(name))
        left = self.rows(
            f"SELECT id FROM automations WHERE project_id = '{self.project}' "
            f"AND officer = '{name}'"
        )
        self.check(
            "8",
            "removing the officer removes both automations",
            status == 204 and left == [],
            f"HTTP {status}, {len(left)} row(s) left",
        )
        status, _ = self.call("GET", self.officer_url(name))
        self.check(
            "8", "the removed officer is gone (404)", status == 404, f"HTTP {status}"
        )
        status, listed = self.call("GET", f"/api/projects/{self.project}/officers")
        self.check(
            "8",
            "the other officer is untouched",
            isinstance(listed, list) and [o.get("name") for o in listed] == [OFFICER],
        )

    def row_6(self) -> None:
        """The orchestrator's pod is deleted while a wake job runs."""
        self.free_the_officer()
        self.mailbox("urgent")
        known = self.known_wake_jobs()

        def fresh():
            for candidate in self.jobs(self.wake):
                if candidate["id"] not in known:
                    return candidate
            return None

        job = self.wait("a wake check to fire", fresh, every=1)
        if job is None:
            self.record("6", "a wake check fires", FAIL, "none fired")
            return
        self.kube(
            "delete",
            "pod",
            "-l",
            "app.kubernetes.io/component=orchestrator",
            "--wait=false",
        )
        self.say("orchestrator pod deleted while the wake job runs")
        self.wait(
            "a new orchestrator",
            lambda: (uid := self.orchestrator_pod()) and uid != self.orchestrator_uid,
            timeout=300,
        )
        self.wait(
            "the API", lambda: self.call("GET", "/api/models")[0] == 200, timeout=300
        )
        self.orchestrator_uid = self.orchestrator_pod()
        ended = self.wait(
            "the wake job to end",
            lambda: next(
                (
                    j
                    for j in self.jobs(self.wake)
                    if j["id"] == job["id"] and j["status"] not in UNFINISHED
                ),
                None,
            ),
        )
        if ended is None:
            self.record(
                "6",
                "the wake job ends after the orchestrator came back",
                INCONCLUSIVE,
                "still unfinished; the loop cancels it after three intervals",
            )
            return
        self.judge("6", ended)
        time.sleep(70)
        self.check(
            "6",
            "one more pass starts no second worker",
            len(self.workers_for(ended["id"])) <= 1,
            f"{len(self.workers_for(ended['id']))} worker job(s)",
        )

    # -- run and cleanup --------------------------------------------------
    def run(self) -> int:
        self.out.mkdir(parents=True, exist_ok=True)
        self.say(f"run {self.run_id}, results in {self.out}")
        rows = [row for row in self.args.rows.split(",") if row]
        self.login()
        self.preflight()
        try:
            if rows != ["T"]:
                self.setup()
            if rows == ["T"]:
                try:
                    self.row_mail_trial()
                except RuntimeError as error:
                    if not any(item["verdict"] == FAIL for item in self.ledger):
                        self.record("T", "trial stopped", FAIL, str(error))
            elif rows == ["M"]:
                self.row_memory()
            elif self.row_s():
                worker = None
                steps = {
                    "1": self.row_1,
                    "2": lambda: None,
                    "4": lambda: None,
                    "3": self.row_3,
                    "7": self.row_7,
                    "8": self.row_8,
                    "6": self.row_6,
                }
                for row in ("1", "2", "4", "3", "5", "7", "8", "6"):
                    if row not in rows:
                        continue
                    uid = self.orchestrator_uid
                    mark = len(self.ledger)
                    if row == "2":
                        if "4" in rows:
                            self.delivery_hold(True)
                        worker = self.row_2()
                    elif row == "4":
                        try:
                            self.row_4(worker)
                        finally:
                            self.delivery_hold(False)
                    elif row == "5":
                        self.delivery_hold(True)
                        try:
                            self.row_5()
                        finally:
                            self.delivery_hold(False)
                    else:
                        steps[row]()
                    now = self.orchestrator_pod()
                    if row != "6" and now != uid:
                        # The orchestrator was replaced under the row (a Tilt
                        # reload): what it checked cannot be judged.
                        for entry in self.ledger[mark:]:
                            entry["verdict"] = INCONCLUSIVE
                            entry["detail"] = (
                                entry["detail"] + "; " if entry["detail"] else ""
                            ) + "the orchestrator was replaced during this row"
                        self.orchestrator_uid = now
                        self.say(
                            f"row {row} is inconclusive: the orchestrator was replaced"
                        )
            else:
                self.say("the officer could not be set up; no further rows")
        finally:
            try:
                self.write_results()
            finally:
                if not self.args.keep:
                    self.cleanup()
        verdicts = {entry["verdict"] for entry in self.ledger}
        if FAIL in verdicts or not self.ledger:
            return 1
        return 3 if INCONCLUSIVE in verdicts else 0

    def write_results(self) -> None:
        (self.out / "ledger.json").write_text(json.dumps(self.ledger, indent=2) + "\n")
        facts = {"wake_jobs": [], "worker_jobs": [], "wake": {}, "worker": {}}
        try:
            if self.wake:
                facts["wake_jobs"] = self.jobs(self.wake)
                facts["wake"] = self.automation(self.wake)
            if self.worker:
                facts["worker_jobs"] = self.jobs(self.worker)
                facts["worker"] = self.automation(self.worker)
        except RuntimeError as error:
            facts["error"] = str(error)
        (self.out / "facts.json").write_text(
            json.dumps(facts, indent=2, default=str) + "\n"
        )
        counts = {
            verdict: sum(1 for e in self.ledger if e["verdict"] == verdict)
            for verdict in (PASS, FAIL, INCONCLUSIVE)
        }
        lines = [
            f"# Officer gate {self.run_id}",
            "",
            f"Started {self.started:%Y-%m-%d %H:%M} UTC on {self.args.context}, model {self.args.model}, rows {self.args.rows}.",
            f"Checks: {counts[PASS]} passed, {counts[FAIL]} failed, {counts[INCONCLUSIVE]} inconclusive.",
            f"Wake jobs: {len(facts['wake_jobs'])}. Worker jobs: {len(facts['worker_jobs'])}.",
            "",
            "| Row | Check | Verdict | Detail |",
            "|---|---|---|---|",
        ]
        for entry in self.ledger:
            detail = str(entry["detail"]).replace("|", "/")
            lines.append(
                f"| {entry['row']} | {entry['check']} | {entry['verdict']} | {detail} |"
            )
        lines += [
            "",
            "| Wake job | Status | Outcome | Workers started |",
            "|---|---|---|---|",
        ]
        for job in facts["wake_jobs"]:
            started = [
                w["id"][:8] for w in facts["worker_jobs"] if w["wake_job"] == job["id"]
            ]
            lines.append(
                f"| {job['id'][:8]} | {job['status']} | {job['outcome']} | {', '.join(started) or 'none'} |"
            )
        (self.out / "summary.md").write_text("\n".join(lines) + "\n")
        print("\n".join(lines[:5]), flush=True)

    def cleanup(self) -> None:
        self.say("cleanup")
        for automation_id in (self.wake, self.worker):
            if automation_id:
                self.call("POST", f"/api/automations/{automation_id}/pause")
        job_ids: list[str] = []
        for automation_id in (self.wake, self.worker):
            if automation_id:
                try:
                    job_ids += [job["id"] for job in self.jobs(automation_id)]
                except RuntimeError as error:
                    self.say(f"job list: {error}")
        for job_id in job_ids:
            status, row = self.call("GET", f"/api/jobs/{job_id}")
            if isinstance(row, dict) and row.get("status") in UNFINISHED:
                self.call("PUT", f"/api/jobs/{job_id}/cancel", {})
        time.sleep(5)
        left = 0
        for job_id in job_ids:
            status, _ = self.call("DELETE", f"/api/jobs/{job_id}")
            left += status not in (200, 204, 404)
        self.say(f"jobs deleted: {len(job_ids) - left} of {len(job_ids)}")
        if self.project:
            status, listed = self.call("GET", f"/api/projects/{self.project}/officers")
            for officer in listed if isinstance(listed, list) else []:
                status, _ = self.call("DELETE", self.officer_url(officer["name"]))
                self.say(f"officer {officer['name']} delete: HTTP {status}")
        if self.connector:
            status, _ = self.call("DELETE", f"/api/datasources/{self.connector}")
            self.say(f"connector delete: HTTP {status}")
        try:
            self.kube(
                "delete",
                "pod,svc,configmap",
                "-l",
                f"srw-gate={self.run_id}",
                "--ignore-not-found",
                "--wait=false",
            )
        except RuntimeError as error:
            self.say(f"fixture delete: {error}")
        if self.project:
            status, body = self.call("DELETE", f"/api/projects/{self.project}")
            self.say(
                f"project delete: HTTP {status} {str(body)[:160] if status >= 300 else ''}"
            )


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(__doc__)
        print(f"Plan only. Add --run --confirm {LOCAL_CONFIRMATION} to run the gate.")
        return 0
    return Gate(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
