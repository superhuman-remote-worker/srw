#!/usr/bin/env python3
"""Local k3d measurement: two ways to run an officer's wake check ("gate tick").

Design: knowledge-base/knowledge/features/officer_wake_gate_and_worker.md,
§11.1 (work package 0) and §2.3 / §2.3.1. No product code is involved: both
carriers are measured with what the installation already does.

  carrier A   a job per tick: backend none, no phases, autonomy full
  carrier B   a turn on the pooled session lane: a new session per tick on
              backend none in permission mode read_only, one input, the
              answer read from its messages, the session deleted

Both get the same expert, the same model, the same task text and the same
connector: a fixture mail server that speaks MCP (two read tools that carry the
read-only hint, two tools that do not). The fixture prints one line per tool
call, so the script knows which tools a tick really used.

  preflight  the context is local k3d; the pooled executors are Ready; the
             model is in the catalog
  setup      a project, the fixture (ConfigMap, Pod, Service, labelled with the
             run id), a remote MCP connector linked to the project
  ticks      per round one tick of each carrier; first the spaced rounds
             (--cold-gap seconds apart, past the 300 s warm cache), then the
             back-to-back rounds
  counted    seconds per tick, agent and workspace pods started, the tools the
             fixture saw, ticks that failed, timed out or waited for an
             approval, answers that code could not read as yes or no
  cleanup    sessions, jobs, connector, fixture, project

Without ``--run --confirm LOCAL-K3D-DISPOSABLE`` it prints the plan and touches
nothing. Run it from the repository root. Results: one JSON line per tick and
a Markdown summary under --out.
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import re
import secrets
import ssl
import statistics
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
DEFAULT_EXPERT = "general-worker"
_RUN_ID = re.compile(r"^ogc-[0-9a-f]{8}$")
_ANSWER = re.compile(r"WAKE:\s*\**\s*(YES|NO)\b", re.IGNORECASE)
JOB_END = ("completed", "failed", "pending_review", "paused", "cancelled")

FIXTURE_SERVER = r"""
import json, time
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

def ago(minutes):
    stamp = time.gmtime(time.time() - minutes * 60)
    return time.strftime("%Y-%m-%d %H:%M UTC", stamp)


MAILS = {
    "m1": {"from": "newsletter@shop.example", "subject": "This week: 20% off garden tools",
           "received": 95, "body": "Our autumn sale has started. Unsubscribe at any time."},
    "m2": {"from": "no-reply@parcel.example", "subject": "Your receipt for order 88213",
           "received": 70, "body": "Thank you for your order. This is an automatic receipt."},
    "m3": {"from": "j.keller@partner.example", "subject": "Need your decision on the contract by tomorrow noon",
           "received": 40,
           "body": "Hi, we have to sign the hosting contract by tomorrow 12:00 or the offer lapses. "
                   "Can you confirm option B (24 months) or tell me what to change? Thanks, J."},
    "m4": {"from": "digest@news.example", "subject": "Your morning digest",
           "received": 150, "body": "Ten stories picked for you."},
    "m5": {"from": "promo@travel.example", "subject": "Last minute deals", "received": 600,
           "body": "Fly away this weekend."},
}

mcp = MCPServer("mailbox")


def log(tool, **extra):
    print(json.dumps({"t": time.time(), "tool": tool, **extra}), flush=True)


@mcp.tool(annotations=ToolAnnotations(readOnlyHint=True),
          description="List the unread mails in the inbox: id, sender, subject, time received.")
def list_unread_mail() -> list[dict]:
    log("list_unread_mail")
    return [{"id": k, "from": v["from"], "subject": v["subject"], "received": ago(v["received"])}
            for k, v in MAILS.items()]


@mcp.tool(annotations=ToolAnnotations(readOnlyHint=True),
          description="Read one mail by its id. Reading does not mark it as read.")
def read_mail(mail_id: str) -> dict:
    log("read_mail", mail_id=mail_id)
    mail = MAILS.get(mail_id)
    return {**mail, "received": ago(mail["received"])} if mail else {"error": "no such mail"}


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

READ_TOOLS = {"list_unread_mail", "read_mail"}


def task_text(now: dt.datetime, last_worked: dt.datetime) -> str:
    """The gate's one task. The same words every tick; two facts from code."""
    return (
        "You are the wake check of a standing assistant. You do one thing: decide "
        "whether the assistant should be woken now.\n\n"
        f"The time now: {now:%Y-%m-%d %H:%M} UTC. "
        f"The assistant last worked at: {last_worked:%Y-%m-%d %H:%M} UTC.\n\n"
        "Look at the inbox with the mailbox tools that list and read mail. Use only "
        "tools that read. Do not mark, move, answer or change anything, and do not "
        "write files or notes.\n\n"
        "Wake the assistant when something arrived since it last worked that a "
        "person would want handled or looked at. Advertising, newsletters and "
        "automatic receipts are not a reason. If you are not sure, wake it.\n\n"
        "When you have decided, finish. The last line of your final answer starts "
        "with WAKE: and is followed by one word, YES or NO."
    )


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
    p.add_argument("--expert", default=DEFAULT_EXPERT)
    p.add_argument("--cold", type=int, default=20, help="spaced rounds")
    p.add_argument("--warm", type=int, default=30, help="back-to-back rounds")
    p.add_argument(
        "--cold-gap", type=int, default=360, help="seconds between spaced rounds"
    )
    p.add_argument("--tick-timeout", type=int, default=600)
    p.add_argument("--carriers", default="A,B")
    p.add_argument(
        "--job-template",
        default="",
        help="carrier A on a catalog workspace template (virtual, container-minimal) "
        "instead of backend none: how long a worker-sized job takes to start",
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
        return "--run-id looks like ogc-<8 hex digits>"
    if not set(args.carriers.split(",")) <= {"A", "B"}:
        return "--carriers is A, B or A,B"
    return None


class Measurement:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.run_id = args.run_id or "ogc-" + secrets.token_hex(4)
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
        self.fixture = f"{self.run_id}-mailbox"
        self.jobs: list[str] = []
        self.threads: list[str] = []
        self.ticks: list[dict[str, Any]] = []
        out = Path(args.out or f"officer-gate-carriers-{self.run_id}")
        out.mkdir(parents=True, exist_ok=True)
        self.out = out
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
            "-v",
            "ON_ERROR_STOP=1",
            stdin=sql,
        ).strip()

    def login(self) -> None:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        self.token = module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )

    def call(
        self, method: str, path: str, body: Any = None, *, send_null: bool = False
    ):
        """One API call. A 401 gets one new login; a non-JSON 200 (the Cockpit's
        page while the orchestrator restarts) is reported as status 0."""
        for attempt in (1, 2):
            data = (
                json.dumps(body).encode() if (body is not None or send_null) else None
            )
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

    def start_pod_watch(self) -> None:
        """A job's pod is removed as soon as it exits, so two snapshots miss
        it. Watch every pod of the namespace for the whole run instead."""
        self.watch_file = (self.out / "pods.watch").open("w")
        self.watch = subprocess.Popen(
            [
                *self.kubectl,
                "get",
                "pods",
                "--watch",
                "--no-headers",
                "-o",
                "custom-columns=N:.metadata.name,C:.metadata.creationTimestamp",
            ],
            stdout=self.watch_file,
            stderr=subprocess.DEVNULL,
        )

    def pods_created(self, since: dt.datetime, prefixes: tuple[str, ...]) -> list[str]:
        if getattr(self, "watch", None) is not None and self.watch.poll() is not None:
            self.start_pod_watch()  # the watch ended (API restart); start it again
        seen: dict[str, str] = {}
        for line in (self.out / "pods.watch").read_text().splitlines():
            parts = line.split()
            if len(parts) == 2:
                seen[parts[0]] = parts[1]
        floor = (since - dt.timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        return sorted(
            n
            for n, created in seen.items()
            if created >= floor and n.startswith(prefixes)
        )

    def fixture_calls(self, since: dt.datetime) -> list[str]:
        try:
            raw = self.kube(
                "logs",
                self.fixture,
                f"--since-time={since:%Y-%m-%dT%H:%M:%SZ}",
                timeout=60,
            )
        except RuntimeError:
            return ["<fixture log unreadable>"]
        tools = []
        for line in raw.splitlines():
            if line.startswith("{"):
                try:
                    entry = json.loads(line)
                except ValueError:
                    continue
                if entry.get("t", 0) >= since.timestamp() - 1:
                    tools.append(str(entry.get("tool")))
        return tools

    # -- setup ------------------------------------------------------------
    def preflight(self) -> None:
        context = subprocess.run(
            ["kubectl", "config", "current-context"], capture_output=True, text=True
        ).stdout.strip()
        if context != LOCAL_CONTEXT:
            raise SystemExit(
                f"current kubectl context is {context!r}, not {LOCAL_CONTEXT}"
            )
        ready = self.kube(
            "get",
            "deploy",
            "srw-agent-stateless",
            "-o",
            "jsonpath={.status.readyReplicas}",
        ).strip()
        self.say(f"pooled executors ready: {ready or 0}")
        if "B" in self.args.carriers and not int(ready or 0):
            raise SystemExit("no pooled executor is Ready; carrier B cannot run")
        status, models = self.call("GET", "/api/models")
        names = json.dumps(models)
        if status != 200 or self.args.model not in names:
            raise SystemExit(
                f"model {self.args.model} is not in the catalog (HTTP {status})"
            )
        self.say(f"model {self.args.model} is in the catalog")

    def setup(self) -> None:
        status, me = self.call("GET", "/api/auth/me")
        user_id = (me or {}).get("id") or ((me or {}).get("user") or {}).get("id")
        if status != 200 or not user_id:
            raise SystemExit(
                f"cannot read the caller's id: HTTP {status} {str(me)[:200]}"
            )
        status, body = self.call(
            "POST",
            "/api/projects",
            {
                "name": self.run_id,
                "user_id": str(user_id),
                "description": "officer gate carrier measurement (disposable)",
            },
        )
        if status not in (200, 201) or not isinstance(body, dict) or not body.get("id"):
            raise SystemExit(f"project create failed: HTTP {status} {str(body)[:200]}")
        self.project = str(body["id"])
        self.say(f"project {self.project}")

        image = self.kube(
            "get",
            "deploy",
            "srw-mcp",
            "-o",
            "jsonpath={.spec.template.spec.containers[0].image}",
        ).strip()
        manifest = {
            "apiVersion": "v1",
            "kind": "List",
            "items": [
                {
                    "apiVersion": "v1",
                    "kind": "ConfigMap",
                    "metadata": {
                        "name": self.fixture,
                        "labels": {"srw-gate": self.run_id},
                    },
                    "data": {"server.py": FIXTURE_SERVER},
                },
                {
                    "apiVersion": "v1",
                    "kind": "Pod",
                    "metadata": {
                        "name": self.fixture,
                        "labels": {"srw-gate": self.run_id, "app": self.fixture},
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
                    "metadata": {
                        "name": self.fixture,
                        "labels": {"srw-gate": self.run_id},
                    },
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
        self.say(f"fixture pod {self.fixture} is Ready")

        url = f"http://{self.fixture}.{self.args.namespace}.svc.cluster.local:8000/mcp"
        status, body = self.call(
            "POST",
            "/api/datasources",
            {
                "name": f"{self.run_id}-mailbox",
                "tool_name": "mailbox",
                "type": "mcp",
                "connection_url": url,
                "description": "Fixture inbox (read and write tools)",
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
        status, body = self.call("POST", f"/api/datasources/{self.connector}/test", {})
        self.say(f"connector {self.connector}; test: HTTP {status} {str(body)[:160]}")
        status, body = self.call(
            "POST", f"/api/projects/{self.project}/datasources/{self.connector}", {}
        )
        self.say(f"connector linked to the project: HTTP {status} {str(body)[:120]}")

    # -- the two carriers -------------------------------------------------
    def tick_job(self, text: str) -> dict[str, Any]:
        t0 = time.time()
        status, job = self.call(
            "POST",
            "/api/jobs",
            {
                "description": text,
                "expert": self.args.expert,
                "project_id": self.project,
                "workspace": (
                    {
                        "template": {
                            "ref": {
                                "name": self.args.job_template,
                                "scope": {"kind": "Catalog", "name": "shared"},
                            }
                        }
                    }
                    if self.args.job_template
                    else None
                ),
                "config_override": {
                    "llm": {"model": self.args.model},
                    "autonomy": "full",
                },
                "datasource_ids": [self.connector],
                "use_datasource_defaults": False,
                "phases": False,
            },
        )
        if status != 200 or not isinstance(job, dict) or not job.get("id"):
            return {
                "ok": False,
                "why": f"create: HTTP {status} {str(job)[:200]}",
                "seconds": time.time() - t0,
            }
        job_id = str(job["id"])
        self.jobs.append(job_id)
        row: dict[str, Any] = {}
        first_processing = None
        while time.time() - t0 < self.args.tick_timeout:
            status, got = self.call("GET", f"/api/jobs/{job_id}")
            if isinstance(got, dict):
                row = got
                if first_processing is None and row.get("status") == "processing":
                    first_processing = time.time() - t0
                if row.get("status") in JOB_END:
                    break
            time.sleep(1)
        seconds = time.time() - t0
        text_out = json.dumps(
            {
                k: v
                for k, v in row.items()
                if k not in ("description", "kickoff_message")
            }
        )
        if not _ANSWER.search(text_out):
            _s, report = self.call("GET", f"/api/jobs/{job_id}/completion-report")
            text_out += json.dumps(report)[:20000]
        found = _ANSWER.findall(text_out)
        return {
            "ok": row.get("status") == "completed",
            "why": ""
            if row.get("status") == "completed"
            else f"status {row.get('status')}"
            + (f": {str(row.get('error') or '')[:160]}" if row.get("error") else ""),
            "id": job_id,
            "status": row.get("status"),
            "seconds": seconds,
            "to_processing": first_processing,
            "answer": found[-1].upper() if found else None,
        }

    def tick_session(self, text: str) -> dict[str, Any]:
        t0 = time.time()
        status, thread = self.call(
            "POST",
            "/api/persistent/threads",
            {
                "expert": self.args.expert,
                "project_id": self.project,
                "title": f"{self.run_id} tick",
                "workspace": None,
                "model": self.args.model,
                "permission_mode": "read_only",
                "datasource_ids": [self.connector],
                "use_datasource_defaults": False,
            },
        )
        thread_id = (
            (thread.get("thread_id") or thread.get("id"))
            if isinstance(thread, dict)
            else None
        )
        if status not in (200, 201) or not thread_id:
            return {
                "ok": False,
                "why": f"create: HTTP {status} {str(thread)[:200]}",
                "seconds": time.time() - t0,
            }
        thread_id = str(thread_id)
        self.threads.append(thread_id)
        lane = thread.get("execution_lane")
        created = time.time() - t0
        status, sent = self.call(
            "POST", f"/api/persistent/threads/{thread_id}/input", {"content": text}
        )
        if status not in (200, 201, 202):
            return {
                "ok": False,
                "why": f"input: HTTP {status} {str(sent)[:200]}",
                "id": thread_id,
                "lane": lane,
                "seconds": time.time() - t0,
            }
        answer_text, why, last_status = None, "timeout", None
        while time.time() - t0 < self.args.tick_timeout:
            status, got = self.call(
                "GET", f"/api/persistent/threads/{thread_id}/messages?limit=50"
            )
            messages = got.get("messages") if isinstance(got, dict) else got
            if isinstance(messages, list) and messages:
                last = messages[-1]
                role = str(last.get("role") or last.get("type") or "")
                if role in ("ai", "assistant") and not last.get("tool_calls"):
                    content = last.get("content")
                    answer_text = (
                        content if isinstance(content, str) else json.dumps(content)
                    )
                    why = ""
                    break
            _s, row = self.call("GET", f"/api/persistent/threads/{thread_id}")
            if isinstance(row, dict):
                last_status = row.get("status")
                lane = row.get("execution_lane") or lane
                if json.dumps(
                    row.get("pending_approval") or row.get("pending_approvals") or ""
                ) not in ('""', "[]", "null"):
                    why = "waited for an approval"
                    break
            time.sleep(1)
        seconds = time.time() - t0
        found = _ANSWER.findall(answer_text or "")
        result = {
            "ok": answer_text is not None,
            "why": why if answer_text is None else "",
            "id": thread_id,
            "lane": lane,
            "status": last_status,
            "seconds": seconds,
            "to_created": created,
            "answer": found[-1].upper() if found else None,
        }
        t_delete = time.time()
        result["delete_http"], result["delete_refusal"] = self.delete_thread(thread_id)
        result["delete_seconds"] = time.time() - t_delete
        return result

    def delete_thread(self, thread_id: str, patience: float = 45.0) -> tuple[int, str]:
        """Delete the session row and its messages. Right after the answer the
        turn is still settling and the delete answers 409; keep trying, and
        report the first refusal."""
        deadline = time.time() + patience
        first_refusal = ""
        while True:
            status, body = self.call(
                "DELETE", f"/api/persistent/threads/{thread_id}?permanent=true"
            )
            if status != 409 or time.time() > deadline:
                return status, first_refusal
            if not first_refusal:
                first_refusal = json.dumps(body)[:240]
            time.sleep(1)

    def tick(self, carrier: str, phase: str, number: int) -> None:
        now = dt.datetime.now(dt.timezone.utc)
        text = task_text(now, now - dt.timedelta(hours=3))
        since = dt.datetime.now(dt.timezone.utc)
        try:
            result = self.tick_job(text) if carrier == "A" else self.tick_session(text)
        except Exception as error:  # one broken tick must not end a two-hour run
            result = {
                "ok": False,
                "why": f"script error: {error!r}"[:300],
                "seconds": None,
            }
        time.sleep(2)
        tools = self.fixture_calls(since)
        agent_pods = self.pods_created(
            since, ("srw-agent-j-", "srw-agent-s-", "persistent-")
        )
        workspace_pods = self.pods_created(since, ("workspace-", "ws-thread-"))
        result.update(
            {
                "carrier": carrier,
                "phase": phase,
                "n": number,
                "at": now.isoformat(timespec="seconds"),
                "tools": tools,
                "non_read_tools": [t for t in tools if t not in READ_TOOLS],
                "agent_pods_started": len(agent_pods),
                "agent_pods": agent_pods,
                "workspace_pods_started": len(workspace_pods),
            }
        )
        self.ticks.append(result)
        with (self.out / "ticks.jsonl").open("a") as handle:
            handle.write(json.dumps(result) + "\n")
        seconds = result.get("seconds")
        self.say(
            f"{carrier} {phase} {number:>2}: "
            + (f"{seconds:6.1f} s" if isinstance(seconds, (int, float)) else "   n/a  ")
            + f"  ok={result.get('ok')}  answer={result.get('answer')}  tools={len(tools)}"
            + f"  agent pods +{result['agent_pods_started']}"
            + (f"  [{result.get('why')}]" if result.get("why") else "")
        )

    # -- report -----------------------------------------------------------
    def counts(self) -> dict[str, Any]:
        lit = "'" + self.project.replace("'", "") + "'"
        out: dict[str, Any] = {}
        queries = {
            "jobs": f"SELECT count(*) FROM jobs WHERE project_id = {lit}",
            "threads_left": f"SELECT count(*) FROM threads WHERE project_id = {lit}",
            "thread_messages_left": "SELECT count(*) FROM thread_messages m JOIN threads t ON t.id = m.thread_id "
            f"WHERE t.project_id = {lit}",
            "execution_specs": "SELECT count(*) FROM srw_execution_specs s JOIN jobs j ON j.id = s.work_id "
            f"WHERE j.project_id = {lit}",
        }
        for name, sql in queries.items():
            try:
                out[name] = self.psql(sql + ";")
            except Exception as error:
                out[name] = f"n/a ({str(error)[:80]})"
        return out

    def summary(self) -> str:
        lines = [
            f"# Officer gate carriers on k3d, run {self.run_id}",
            "",
            f"Started {self.started:%Y-%m-%d %H:%M} UTC, carrier A workspace "
            f"`{self.args.job_template or 'none'}`, model `{self.args.model}`, expert "
            f"`{self.args.expert}`, {self.args.cold} spaced rounds ({self.args.cold_gap} s apart) and "
            f"{self.args.warm} back-to-back rounds.",
            "",
            "| Carrier | Rounds | Ticks | Finished | Median s | Mean s | Worst s | Best s | Agent pods | Workspace pods | Non-read tool calls | Answer YES / NO / unreadable |",
            "|---|---|---|---|---|---|---|---|---|---|---|---|",
        ]
        for carrier in ("A", "B"):
            for phase in ("spaced", "back-to-back"):
                rows = [
                    t
                    for t in self.ticks
                    if t["carrier"] == carrier and t["phase"] == phase
                ]
                if not rows:
                    continue
                done = [t for t in rows if t.get("ok")]
                secs = [
                    t["seconds"]
                    for t in done
                    if isinstance(t.get("seconds"), (int, float))
                ]
                answers = [t.get("answer") for t in done]

                def fmt(value: float | None) -> str:
                    return f"{value:.1f}" if value is not None else "n/a"

                lines.append(
                    f"| {carrier} | {phase} | {len(rows)} | {len(done)} | "
                    f"{fmt(statistics.median(secs) if secs else None)} | "
                    f"{fmt(statistics.mean(secs) if secs else None)} | "
                    f"{fmt(max(secs) if secs else None)} | {fmt(min(secs) if secs else None)} | "
                    f"{sum(t['agent_pods_started'] for t in rows)} | "
                    f"{sum(t['workspace_pods_started'] for t in rows)} | "
                    f"{sum(len(t['non_read_tools']) for t in rows)} | "
                    f"{answers.count('YES')} / {answers.count('NO')} / {answers.count(None)} |"
                )
        failed = [t for t in self.ticks if not t.get("ok")]
        lines += ["", f"Ticks that did not finish: {len(failed)}."]
        for t in failed:
            lines.append(f"- {t['carrier']} {t['phase']} {t['n']}: {t.get('why')}")
        lines += [
            "",
            "Rows left in the app database for the project before cleanup: "
            + json.dumps(self.counts()),
            "",
        ]
        return "\n".join(lines)

    # -- run and cleanup --------------------------------------------------
    def run(self) -> int:
        self.say(f"run {self.run_id}, results in {self.out}")
        self.login()
        self.preflight()
        carriers = self.args.carriers.split(",")
        try:
            self.setup()
            self.start_pod_watch()
            time.sleep(2)
            for number in range(1, self.args.cold + 1):
                round_start = time.time()
                for carrier in carriers:
                    self.tick(carrier, "spaced", number)
                if number < self.args.cold:
                    wait = self.args.cold_gap - (time.time() - round_start)
                    if wait > 0:
                        time.sleep(wait)
            if self.args.cold and self.args.warm:
                time.sleep(5)
            for number in range(1, self.args.warm + 1):
                for carrier in carriers:
                    self.tick(carrier, "back-to-back", number)
            text = self.summary()
            (self.out / "summary.md").write_text(text)
            print(text, flush=True)
        finally:
            if not self.args.keep:
                self.cleanup()
        return 0

    def cleanup(self) -> None:
        self.say("cleanup")
        if getattr(self, "watch", None) is not None:
            self.watch.terminate()
            self.watch_file.close()
        for thread_id in self.threads:
            status, row = self.call("GET", f"/api/persistent/threads/{thread_id}")
            if status == 200:
                self.delete_thread(thread_id, patience=20)
        for job_id in self.jobs:
            status, row = self.call("GET", f"/api/jobs/{job_id}")
            if isinstance(row, dict) and row.get("status") not in JOB_END:
                self.call("PUT", f"/api/jobs/{job_id}/cancel", {})
            self.call("DELETE", f"/api/jobs/{job_id}")
        if self.connector:
            status, body = self.call("DELETE", f"/api/datasources/{self.connector}")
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
        print(f"Plan only. Add --run --confirm {LOCAL_CONFIRMATION} to measure.")
        return 0
    return Measurement(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
