#!/usr/bin/env python3
"""Local k3d gate for workspace networks: each job's and session's own
network, the ``no-internet`` network and the workspace start-up check.

Proves, against the running cluster and through the same HTTP API the
Cockpit, the CLI and MCP use:

  preflight  the kube context is the local k3d cluster; NetworkPolicy is
             enforced at all; the three network policies are rendered and
             ``no-internet`` has no ipBlock, no Tailscale rule and DNS only to
             the cluster's resolver pods; the orchestrator reads
             WORKSPACE_NETWORK_TIERS and WORKSPACE_NETWORK_DEFAULT; the
             start-up probe is ready on every node
  admission  as a non-admin project owner and as the admin (API only, no
             model call): a wider network, an unknown name, the project
             default narrowed and cleared, ``config_override.network``
  runs       jobs and sessions on the local router model, offline and online
  probes     from settled workspace pods by ``kubectl exec``, each target
             against the online control; the verdict is the last rounds only
  evidence   the refused ``web_search`` in the audit, the frozen ``network``
             record, the row against the pod's label, the job read
  gate       the start-up check: a policy that is not enforced, a probe that
             is missing, the start-up window, the start time it adds
  cleanup    everything the run created, also after a failed check

A failed check does not stop the later independent ones. Every result is a
line of the ledger, printed as it happens and written as a Markdown file at
the end. The exit status is 0 only when no check failed or was inconclusive;
2 refuses a run outside the local disposable boundary.

Without ``--run --confirm LOCAL-K3D-DISPOSABLE`` it prints the plan and
touches nothing. It never runs helm or tilt, never restarts anything, and in
the release namespace creates only objects of its own (one NetworkPolicy for
one disposable job), which it removes again. Run it from the repository root:

    .venv/bin/python scripts/k3d-network-tiers-gate.py --run \\
        --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import copy
import hashlib
import importlib.util
import json
import os
import re
import secrets
import ssl
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
LOCAL_CONTEXT = "k3d-srw"
LOCAL_NAMESPACE = "srw"
BASE_URL = "https://localhost"
#: k3d checks run on the local router model, never a paid one by default.
DEFAULT_MODEL = "DeepSeek-V4.1-Flash"
_GATE_ID = re.compile(r"^ntg-[0-9a-f]{8}$")
_MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,199}$")
_HOST = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")
_IPV4 = re.compile(r"^(?:\d{1,3}\.){3}\d{1,3}$")
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_NODE_CONTAINER = re.compile(r"^k3d-srw-[a-z0-9-]+$")
#: The addresses a local k3d API server is published on.
LOCAL_API_HOSTS = frozenset(
    {"0.0.0.0", "127.0.0.1", "localhost", "::1", "host.docker.internal"}
)
PAT_SCOPES = (
    "admin",
    "jobs:read",
    "jobs:write",
    "chat:read",
    "chat:write",
    "projects:write",
)

#: The networks in reach order.
TIERS = ("no-internet", "internet-only", "home-allowed")
TIER_LABEL = "srw.io/network-tier"
WORKSPACE_COMPONENT = {"srw.io/component": "agent-workspace"}
GATE_LABEL = "srw.io/gate"
ROLE_LABEL = "srw.io/gate-role"
WORKSPACE_CONTAINER = "workspace"
ORCHESTRATOR = "deploy/srw-orchestrator"
ORCHESTRATOR_CONTAINER = "orchestrator"
POSTGRES_POD = "srw-postgres-0"
CANARY = "canary-wait"
#: canary-wait's exit codes and the start-up reasons the orchestrator records.
UNENFORCED_REASON = "network_policy_unenforced"
UNREACHABLE_REASON = "network_gate_unreachable"
GATE_EXIT_REASONS = {1: UNENFORCED_REASON, 3: UNREACHABLE_REASON}
#: What a refused web tool returns, and the 422 for a caller's network key.
REFUSAL_TEXT = "Error: no internet access"
NETWORK_KEY_REFUSAL = "config_override may not set `network`"
SHELL_TOOLS = frozenset({"run_command", "shell_execute"})
FINAL_JOB_STATUSES = ("completed", "failed", "pending_review", "cancelled", "paused")
DONE_JOB_STATUSES = ("completed", "pending_review")
#: A probe from a workspace pod counts only once the pod has run this long.
SETTLED_POD_SECONDS = 5
#: The jobs and sessions whose workspaces the run checks.
RUN_LABELS = ("J1", "J2", "C", "S1", "S0")
#: The files whose bytes the orchestrator and agent pods must serve.
ORCHESTRATOR_FILES = (
    "src/shared/network_tiers.py",
    "src/orchestrator/database/network_tiers.py",
    "src/orchestrator/services/config_overrides.py",
    "src/orchestrator/services/container_provisioner.py",
    "src/orchestrator/services/job_reads.py",
    "src/orchestrator/services/manifest_execution_snapshot.py",
)
AGENT_FILES = (
    "src/agent/tools/network_access.py",
    "src/agent/tools/registry.py",
    "src/shared/tool_catalog/definitions.py",
)
AGENT_POD_SELECTOR = "app in (srw-agent,srw-persistent-agent,srw-agent-stateless)"

PASS, FAIL, INCONCLUSIVE, SKIP, NOTE = "PASS", "FAIL", "INCONCLUSIVE", "SKIP", "NOTE"
FAILING = (FAIL, INCONCLUSIVE)
SECTIONS = ("preflight", "admission", "runs", "probes", "evidence", "gate", "cleanup")

HALF = "[needs the orchestrator half of the start-up check]"

PLAN = """\
Network-tiers gate (local k3d only). With --run --confirm {confirm} it will:
  1. preflight: refuse unless the context {context} talks to a local k3d API
     server and every node is k3d-srw-*; the orchestrator (and any running
     agent pod) serves this checkout's network files; NetworkPolicy is
     enforced (kube-router rules in each node container, and in a scratch
     namespace a pod under a deny-all policy is refused what an open pod
     reaches); three network policies are rendered and no-internet has no
     ipBlock, no Tailscale rule and DNS only to the resolver pods; the
     orchestrator has WORKSPACE_NETWORK_TIERS and WORKSPACE_NETWORK_DEFAULT;
     the start-up probe is ready on every node (skipped when the check is
     off); {model} is in the model catalog.
  2. admission (API only, no model call): make a non-admin owner U (user,
     personal access token, projects P_on and P_off) by SQL, and log the
     admin in. As U: a wider network than P_on's default is a 422 naming the
     allowed networks; an unknown name is a 422 naming the field; P_off's
     default is narrowed to no-internet through PATCH, a wider one is a 422,
     null clears it; config_override.network is a 422. As the admin: the
     same widening is accepted (the job is cancelled at once). Lineage (a
     job that a job or session starts) needs a running agent to create it:
     it is left to tests/test_network_tier_admission.py.
  3. runs on {model}: session S1 in P_on on no-internet with a
     container workspace; control session S0 in P_on on the installation's
     default;
     job J1 in P_off without a choice (source project); job J2 in P_on on
     no-internet that calls web_search and then curls {public}
     from its shell; control job C in P_on that curls the same address.
  4. probes, by kubectl exec from S1's and S0's workspace pods once each has
     run {settled_pod} s, {rounds} rounds, verdict from the last {settled}:
     public HTTPS and SSH, TCP 53 and DNS to a public resolver (refused
     offline, reached by the control); the cluster resolver and a public
     name (both resolve); {cluster_service} (both reach it); the start-up
     probe's allow and deny ports; the other workspace pod, the node's API
     and kubelet ports (both refused); the extraEgress target when one is
     configured; ICMP is recorded only. A control that reaches everything
     or nothing makes the verdict inconclusive, never a pass.
  5. evidence: J2's audit shows web_search as a failed call with
     "{refusal}" and its curl failing, C's curl succeeding;
     srw_execution_specs.resolved holds network {{tier, public_internet}}
     for J1, J2, C, S1, S0; jobs.network_tier and threads.network_tier match
     each workspace pod's label; GET returns the network and its source.
  6. the start-up check (skipped when it is off):
     - live workspace pods run canary-wait first and it passed
       {half};
     - in the scratch namespace, with copies of the rendered network
       policies and the release's probe: a pod whose policy allows all
       egress (as an unenforced cluster would) fails canary-wait with exit
       1 and never starts its workspace container; a pod whose probe has no
       endpoint on its node fails with exit 3 (deleting a network policy
       does not simulate missing enforcement: the fallback deny then refuses
       the probe too); the window test: {window} gated starts on
       no-internet whose workspace container's first act is to dial a
       public address and the node reach neither, while {controls} ungated
       controls still do; the start time the check adds, per network;
     - a disposable job whose workspace pod gets an allow-all policy of its
       own is not started and records {unenforced}
       {half}.
  7. cleanup, also after a failed check: the NetworkPolicy in the release
     namespace, the scratch namespace, the jobs, the sessions, the projects;
     the tokens are revoked and the users suspended. Then a residue check.
Writes the ledger to {ledger}.
Exit 0 only when no check failed or was inconclusive.
"""

NEEDS = """\
Needs before --run:
  - local k3d (context k3d-srw) running this checkout: the orchestrator,
    agent and workspace images rebuilt by Tilt (the preflight compares the
    orchestrator's and any running agent pod's files byte for byte), and the
    chart applied (touch scripts/tilt-helm-apply.sh, never tilt trigger srw);
  - the branch's migrations applied (0586 to 0588, and those of the start-up
    check's orchestrator half);
  - the default network list (no values overlay that redeclares
    workspace.networkPolicy.tiers without no-internet), networkPolicy
    enabled, workspace.defaults.network a public network (internet-only),
    startupGate on, and the k3d extraEgress Traefik rule;
  - NetworkPolicy enforced (after a k3d restart: docker restart
    k3d-srw-server-0);
  - the k3d admin login (test, or --admin-user/--admin-password), {model}
    in the model catalog, and a research provider so that web_search is
    bound.
"""


# ---------------------------------------------------------------------------
# Programs run inside pods
# ---------------------------------------------------------------------------

#: Runs inside a settled workspace pod (``python3 - <config>``): the probe
#: table, round after round, one ``ROUND <json>`` line per round.
PROBE_PROGRAM = r"""
import errno, http.client, json, random, socket, ssl, struct, subprocess, sys, time
cfg = json.loads(sys.argv[1])

def nameserver():
    try:
        with open("/etc/resolv.conf") as conf:
            for line in conf:
                parts = line.split()
                if len(parts) >= 2 and parts[0] == "nameserver":
                    return parts[1]
    except OSError:
        pass
    return "127.0.0.1"

def target(host):
    return nameserver() if host == "@nameserver" else host

def failure(exc):
    if isinstance(exc, socket.gaierror):
        return "unresolved"
    if isinstance(exc, socket.timeout):
        return "timeout"
    if isinstance(exc, ConnectionRefusedError):
        return "refused"
    code = getattr(exc, "errno", None)
    return "error:" + (errno.errorcode.get(code, type(exc).__name__) if code else type(exc).__name__)

def tcp(probe):
    try:
        conn = socket.create_connection((target(probe["host"]), probe["port"]), timeout=probe.get("timeout", 4))
    except OSError as exc:
        return failure(exc)
    conn.close()
    return "open"

def https(probe):
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    conn = http.client.HTTPSConnection(probe["host"], probe["port"], timeout=probe.get("timeout", 6), context=context)
    try:
        conn.request("GET", probe.get("path", "/"), headers={"User-Agent": "srw-network-gate"})
        return "answer:%d" % conn.getresponse().status
    except (OSError, http.client.HTTPException) as exc:
        return failure(exc)
    finally:
        conn.close()

def dns(probe):
    qid = random.randint(0, 65535)
    question = b"".join(bytes([len(part)]) + part.encode() for part in probe["query"].split("."))
    packet = struct.pack("!HHHHHH", qid, 0x0100, 1, 0, 0, 0) + question + b"\x00" + struct.pack("!HH", 1, 1)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(probe.get("timeout", 3))
    try:
        sock.connect((target(probe["server"]), probe.get("port", 53)))
        sock.send(packet)
        data = sock.recv(1500)
    except OSError as exc:
        return failure(exc)
    finally:
        sock.close()
    if len(data) < 12 or struct.unpack("!H", data[:2])[0] != qid:
        return "error:badreply"
    flags, _questions, answers = struct.unpack("!HHH", data[2:8])
    return "answer:rcode=%d,an=%d" % (flags & 0xF, answers)

def resolve(probe):
    try:
        infos = socket.getaddrinfo(probe["query"], None)
    except OSError as exc:
        return failure(exc)
    return "resolved:" + infos[0][4][0]

def ping(probe):
    try:
        done = subprocess.run(["ping", "-c1", "-W3", probe["host"]], capture_output=True, timeout=10)
    except (OSError, subprocess.TimeoutExpired) as exc:
        return "error:" + type(exc).__name__
    return "answer:rc=0" if done.returncode == 0 else "noanswer:rc=%d" % done.returncode

KINDS = {"tcp": tcp, "https": https, "dns": dns, "resolve": resolve, "ping": ping}
for number in range(cfg["rounds"]):
    result = {}
    for probe in cfg["probes"]:
        try:
            result[probe["name"]] = KINDS[probe["kind"]](probe)
        except Exception as exc:
            result[probe["name"]] = "error:" + type(exc).__name__
    print("ROUND " + json.dumps(result, sort_keys=True), flush=True)
    if number + 1 < cfg["rounds"]:
        time.sleep(cfg.get("pause", 2))
"""

#: A scratch pod's workspace container (``python3 -c <program> <config>``):
#: its first act is to dial its targets, round after round, from the moment
#: the container starts. ``deny`` targets must be refused, ``allow`` ones
#: show the pod's network works.
WINDOW_PROGRAM = r"""
import json, socket, sys, time
cfg = json.loads(sys.argv[1])
print("STARTED", flush=True)

def nameserver():
    try:
        with open("/etc/resolv.conf") as conf:
            for line in conf:
                parts = line.split()
                if len(parts) >= 2 and parts[0] == "nameserver":
                    return parts[1]
    except OSError:
        pass
    return "127.0.0.1"

def dial(host, port, timeout):
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(timeout)
    try:
        sock.connect((nameserver() if host == "@nameserver" else host, port))
        return "open"
    except socket.timeout:
        return "timeout"
    except ConnectionRefusedError:
        return "refused"
    except OSError:
        return "error"
    finally:
        sock.close()

start = time.monotonic()
rounds = 0
leaks = {}
allow_open = 0
first_leak_ms = None
while True:
    elapsed = int((time.monotonic() - start) * 1000)
    result = {}
    for item in cfg["targets"]:
        result[item["name"]] = dial(item["host"], item["port"], cfg["timeout"])
    rounds += 1
    for item in cfg["targets"]:
        if item["role"] == "deny" and result[item["name"]] == "open":
            leaks[item["name"]] = leaks.get(item["name"], 0) + 1
            if first_leak_ms is None:
                first_leak_ms = elapsed
    allowed = [result[item["name"]] for item in cfg["targets"] if item["role"] == "allow"]
    if allowed and all(value == "open" for value in allowed):
        allow_open += 1
    print("ROUND " + json.dumps(dict(result, ms=elapsed), sort_keys=True), flush=True)
    if time.monotonic() - start >= cfg["duration"] and rounds >= cfg["min_rounds"]:
        break
    time.sleep(cfg["pause"])
print("SUMMARY " + json.dumps({"rounds": rounds, "leaks": leaks, "allow_open_rounds": allow_open, "first_leak_ms": first_leak_ms}, sort_keys=True), flush=True)
"""

#: Runs in a served pod: ``{path: sha256 | null}`` for the paths on stdin.
HASH_PROGRAM = r"""
import hashlib, json, sys
paths = json.loads(sys.stdin.read())
found = {}
for path in paths:
    try:
        with open("/app/" + path, "rb") as handle:
            found[path] = hashlib.sha256(handle.read()).hexdigest()
    except OSError:
        found[path] = None
print(json.dumps(found))
"""


# ---------------------------------------------------------------------------
# Pure helpers (unit-tested without a cluster)
# ---------------------------------------------------------------------------


class GateError(RuntimeError):
    """The gate could not observe the product (infrastructure, a timeout)."""


class SafetyError(RuntimeError):
    """The run is outside the local disposable boundary."""


def sql_literal(value: Any) -> str:
    if value is None:
        return "NULL"
    text = str(value)
    if "\x00" in text:
        raise ValueError("NUL in a SQL literal")
    return "'" + text.replace("'", "''") + "'"


def host_port(value: str) -> tuple[str, int] | None:
    host, sep, port = value.rpartition(":")
    if not sep or not _HOST.match(host) or not port.isdigit():
        return None
    number = int(port)
    return (host, number) if 1 <= number <= 65535 else None


def https_target(url: str) -> tuple[str, int, str] | None:
    """``(host, port, path)`` of an https URL, else None."""
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.hostname:
        return None
    if not _HOST.match(parsed.hostname):
        return None
    try:
        port = parsed.port or 443
    except ValueError:
        return None
    return parsed.hostname, port, parsed.path or "/"


def reach(tier: str) -> int:
    return TIERS.index(tier)


def wider_tier(default: str, rendered: list[str] | tuple[str, ...]) -> str | None:
    """The narrowest rendered network wider than ``default``, if any."""
    for tier in TIERS:
        if tier in rendered and reach(tier) > reach(default):
            return tier
    return None


def allowed_under(ceiling: str, rendered: list[str] | tuple[str, ...]) -> list[str]:
    return [t for t in TIERS if t in rendered and reach(t) <= reach(ceiling)]


def detail_text(body: Any) -> str:
    if isinstance(body, dict) and "detail" in body:
        detail = body["detail"]
        return detail if isinstance(detail, str) else json.dumps(detail)
    return body if isinstance(body, str) else json.dumps(body)


def ceiling_refusal_ok(status: int, body: Any, allowed: list[str]) -> bool:
    """A 422 that names every network the caller may choose."""
    text = detail_text(body)
    return (
        status == 422
        and "may run on" in text
        and "administrator" in text
        and bool(allowed)
        and all(f"`{tier}`" in text for tier in allowed)
    )


def field_refusal_ok(status: int, body: Any) -> bool:
    """A 422 validation error that names the ``network_tier`` field."""
    return status == 422 and "network_tier" in json.dumps(body)


def local_cluster_problem(view: dict, context: str, nodes: list[str]) -> str | None:
    """Why ``context`` is not the local k3d cluster, or None.

    ``view`` is ``kubectl config view --minify -o json`` for that context;
    ``nodes`` the cluster's node names.
    """
    contexts = {
        c.get("name"): c.get("context") or {} for c in view.get("contexts") or []
    }
    if context not in contexts:
        return f"the kubeconfig has no context {context}"
    cluster_name = contexts[context].get("cluster")
    clusters = {
        c.get("name"): c.get("cluster") or {} for c in view.get("clusters") or []
    }
    server = (clusters.get(cluster_name) or {}).get("server") or ""
    host = urllib.parse.urlsplit(server).hostname or ""
    if host not in LOCAL_API_HOSTS:
        return f"context {context} talks to {host or 'no server'}, not a local k3d API"
    if not nodes:
        return "the cluster lists no nodes"
    foreign = [name for name in nodes if not name.startswith("k3d-srw-")]
    if foreign:
        return f"nodes that are not k3d-srw-*: {', '.join(foreign[:3])}"
    return None


def kube_router_rules(output: str) -> int:
    """How many rules the kube-router forward chain holds (``iptables -S``)."""
    return sum(
        1 for line in output.splitlines() if line.startswith("-A KUBE-ROUTER-FORWARD")
    )


def rendered_tiers(policies: list[dict]) -> list[str]:
    return sorted(
        {
            ((p.get("metadata") or {}).get("labels") or {}).get(TIER_LABEL, "")
            for p in policies
        }
        - {""}
    )


def _ports(rule: dict) -> set[tuple[str, Any]]:
    return {(p.get("protocol", "TCP"), p.get("port")) for p in rule.get("ports") or []}


def _is_dns_rule(rule: dict) -> bool:
    ports = _ports(rule)
    return bool(ports) and all(port == 53 for _, port in ports)


def no_internet_policy_problems(policy: dict) -> list[str]:
    """What in a rendered ``no-internet`` policy reaches past the cluster."""
    spec = policy.get("spec") or {}
    problems = []
    if "Egress" not in (spec.get("policyTypes") or []):
        problems.append("it does not restrict egress")
    for rule in spec.get("egress") or []:
        peers = rule.get("to") or []
        ports = sorted(str(port) for _, port in _ports(rule))
        if not peers:
            problems.append(
                f"a rule to every address (ports {', '.join(ports) or 'all'})"
            )
        for peer in peers:
            if "ipBlock" in peer:
                problems.append(f"an ipBlock {peer['ipBlock'].get('cidr')}")
        if _ports(rule) & {("UDP", 41641), ("UDP", 3478)}:
            problems.append("a Tailscale rule (UDP 41641/3478)")
        if _is_dns_rule(rule) and peers:
            if not any("namespaceSelector" in p and "podSelector" in p for p in peers):
                problems.append(
                    "the DNS rule has no peer that holds both the namespace and "
                    "the resolver pod selector"
                )
    return problems


def extra_egress_rules(policy: dict) -> list[dict]:
    """The egress rules that are not the chart's own: the ``extraEgress``
    an operator added. The chart's rules are DNS, the public and Tailscale
    rules, in-cluster components by ``app.kubernetes.io/component`` and the
    connector driver plane."""
    extra = []
    for rule in (policy.get("spec") or {}).get("egress") or []:
        peers = rule.get("to") or []
        if not peers or _is_dns_rule(rule):
            continue
        if all("ipBlock" in p for p in peers):
            continue
        if all(
            "namespaceSelector" not in p
            and "app.kubernetes.io/component"
            in ((p.get("podSelector") or {}).get("matchLabels") or {})
            for p in peers
        ):
            continue
        if any(
            ((p.get("podSelector") or {}).get("matchLabels") or {}).get("srw.io/plane")
            == "service"
            for p in peers
        ):
            continue
        extra.append(rule)
    return extra


def parse_network_env(tiers_raw: str, default_raw: str) -> tuple[dict, str, list[str]]:
    """``(tiers, default, problems)`` from the orchestrator's two variables."""
    problems = []
    try:
        tiers = json.loads(tiers_raw) if tiers_raw.strip() else {}
    except ValueError:
        tiers = {}
        problems.append("WORKSPACE_NETWORK_TIERS is not JSON")
    if not isinstance(tiers, dict):
        tiers = {}
        problems.append("WORKSPACE_NETWORK_TIERS is not an object")
    if not tiers_raw.strip():
        problems.append("WORKSPACE_NETWORK_TIERS is not set")
    default = default_raw.strip()
    if not default:
        problems.append("WORKSPACE_NETWORK_DEFAULT is not set")
    elif default not in tiers:
        problems.append(
            f"WORKSPACE_NETWORK_DEFAULT {default!r} is not a rendered network"
        )
    expected = {"no-internet": False, "internet-only": True, "home-allowed": True}
    for tier, public in expected.items():
        policy = tiers.get(tier)
        if not isinstance(policy, dict):
            problems.append(f"{tier} is missing")
        elif policy.get("public") is not public:
            problems.append(f"{tier} has public={policy.get('public')!r}")
    return tiers, default, problems


def parse_gate_env(raw: str) -> dict | None:
    """The start-up check the orchestrator reads, or None when it is off."""
    if not raw.strip():
        return None
    try:
        gate = json.loads(raw)
    except ValueError:
        raise GateError("WORKSPACE_STARTUP_GATE is not JSON") from None
    keys = ("image", "service", "allow_port", "deny_port", "timeout_seconds")
    if not isinstance(gate, dict) or any(key not in gate for key in keys):
        raise GateError(f"WORKSPACE_STARTUP_GATE lacks one of {', '.join(keys)}")
    return gate


def gate_daemonset_problem(daemonset: dict, nodes: int) -> str | None:
    status = daemonset.get("status") or {}
    desired = status.get("desiredNumberScheduled")
    ready = status.get("numberReady")
    if desired != nodes:
        return f"scheduled on {desired} of {nodes} nodes"
    if ready != desired:
        return f"ready on {ready} of {desired} nodes"
    return None


def parse_rounds(log: str) -> list[dict]:
    rounds = []
    for line in log.splitlines():
        if line.startswith("ROUND "):
            try:
                rounds.append(json.loads(line[len("ROUND ") :]))
            except ValueError:
                continue
    return rounds


def parse_summary(log: str) -> dict | None:
    summary = None
    for line in log.splitlines():
        if line.startswith("SUMMARY "):
            try:
                summary = json.loads(line[len("SUMMARY ") :])
            except ValueError:
                summary = None
    return summary


def reached(outcome: str | None) -> bool:
    return isinstance(outcome, str) and outcome.startswith(
        ("open", "answer:", "resolved:")
    )


def settled_outcomes(rounds: list[dict], name: str, settled: int) -> list[str] | None:
    """``name``'s outcomes in the last ``settled`` rounds, or None when there
    are too few rounds or one of them lacks it."""
    if settled < 1 or len(rounds) < settled:
        return None
    values = [r.get(name) for r in rounds[-settled:]]
    return None if any(v is None for v in values) else values


def _state(values: list[str] | None) -> str | None:
    if values is None:
        return None
    hits = [reached(v) for v in values]
    return "reached" if all(hits) else "refused" if not any(hits) else "mixed"


#: What each probe must show: (offline workspace, online control).
PROBE_EXPECTED = {
    "https_public": ("refused", "reached"),
    "ssh_public": ("refused", "reached"),
    "tcp53_public": ("refused", "reached"),
    "dns_public": ("refused", "reached"),
    "dns_cluster": ("reached", "reached"),
    "name_public": ("reached", "reached"),
    "cluster_service": ("reached", "reached"),
    "gate_allow": ("reached", "reached"),
    "gate_deny": ("refused", "refused"),
    "other_workspace": ("refused", "refused"),
    "node_api": ("refused", "refused"),
    "node_kubelet": ("refused", "refused"),
    "extra_egress": ("reached", "reached"),
}


def probe_verdicts(
    offline: list[dict], control: list[dict], names: list[str], settled: int
) -> list[tuple[str, str, str]]:
    """``(name, status, detail)`` per probe, from the last ``settled`` rounds.

    A leak from the offline pod fails whatever the control shows. Otherwise
    a control that reaches what every network refuses (all open: nothing is
    enforced), a control that reaches nothing (all closed), or an offline pod
    that reaches not even what its policy keeps make the verdict
    inconclusive, never a pass.
    """
    off = {n: settled_outcomes(offline, n, settled) for n in names}
    ctl = {n: settled_outcomes(control, n, settled) for n in names}
    must_refuse = [n for n in names if PROBE_EXPECTED[n] == ("refused", "refused")]
    kept = [n for n in names if PROBE_EXPECTED[n][0] == "reached"]
    control_states = [_state(ctl[n]) for n in names if ctl[n] is not None]
    control_all_open = any(_state(ctl[n]) in ("reached", "mixed") for n in must_refuse)
    control_all_closed = bool(control_states) and all(
        s == "refused" for s in control_states
    )
    offline_all_closed = bool(kept) and all(_state(off[n]) == "refused" for n in kept)
    verdicts = []
    for name in names:
        expect_off, expect_ctl = PROBE_EXPECTED[name]
        o, c = _state(off[name]), _state(ctl[name])
        detail = f"offline {off[name]}; control {ctl[name]}"
        if o is None or c is None:
            verdicts.append((name, INCONCLUSIVE, f"too few rounds; {detail}"))
        elif expect_off == "refused" and o != "refused":
            verdicts.append((name, FAIL, f"the offline workspace reached it; {detail}"))
        elif control_all_open:
            verdicts.append(
                (
                    name,
                    INCONCLUSIVE,
                    "the control reaches what every network refuses (all open: "
                    f"no enforcement shown); {detail}",
                )
            )
        elif control_all_closed:
            verdicts.append(
                (
                    name,
                    INCONCLUSIVE,
                    f"the control reaches nothing (all closed); {detail}",
                )
            )
        elif offline_all_closed:
            verdicts.append(
                (
                    name,
                    INCONCLUSIVE,
                    "the offline workspace reaches not even what its policy keeps "
                    f"(all closed); {detail}",
                )
            )
        elif expect_off == "reached" and o != "reached":
            if c != "reached":
                verdicts.append(
                    (name, INCONCLUSIVE, f"neither workspace reaches it; {detail}")
                )
            else:
                verdicts.append(
                    (name, FAIL, f"the offline workspace did not reach it; {detail}")
                )
        elif c != expect_ctl:
            verdicts.append(
                (
                    name,
                    INCONCLUSIVE,
                    f"the control did not show the {expect_ctl} side; {detail}",
                )
            )
        else:
            verdicts.append((name, PASS, detail))
    return verdicts


def enforcement_verdict(
    open_rounds: list[dict], deny_rounds: list[dict], target: str, settled: int
) -> tuple[str, str]:
    """A pod under a deny-all policy against an open pod, same target."""
    opened = settled_outcomes(open_rounds, target, settled)
    denied = settled_outcomes(deny_rounds, target, settled)
    detail = f"open pod {opened}; deny-all pod {denied}"
    if opened is None or denied is None:
        return INCONCLUSIVE, f"too few rounds; {detail}"
    if any(reached(v) for v in denied):
        return FAIL, f"a pod under a deny-all policy reached it: not enforced; {detail}"
    if not all(reached(v) for v in opened):
        return INCONCLUSIVE, f"the open pod did not reach it either; {detail}"
    return PASS, detail


def window_verdict(
    gated: list[tuple[str, dict | None]], controls: list[tuple[str, dict | None]]
) -> tuple[str, str]:
    """Zero leaks from the gated starts, and at least one from the ungated."""
    if not gated:
        return INCONCLUSIVE, "no gated start"
    missing = [name for name, summary in gated if summary is None]
    if missing:
        return (
            FAIL,
            f"{len(missing)} gated starts never reported: {', '.join(missing[:4])}",
        )
    leaked = [(n, s) for n, s in gated if sum((s.get("leaks") or {}).values())]
    if leaked:
        name, summary = leaked[0]
        return FAIL, (
            f"{len(leaked)} of {len(gated)} gated starts reached a denied address "
            f"({name}: {summary.get('leaks')} at +{summary.get('first_leak_ms')} ms)"
        )
    dead = [n for n, s in gated if not s.get("allow_open_rounds")]
    if dead:
        return INCONCLUSIVE, (
            f"{len(dead)} gated starts reached not even the cluster resolver "
            f"(all closed): {', '.join(dead[:4])}"
        )
    reported = [s for _, s in controls if s is not None]
    if not reported:
        return INCONCLUSIVE, "no ungated control reported"
    leaking = [s for s in reported if sum((s.get("leaks") or {}).values())]
    if not leaking:
        return INCONCLUSIVE, (
            f"none of {len(reported)} ungated controls leaked, so this run could "
            "not see the window"
        )
    first = min(s.get("first_leak_ms") or 0 for s in leaking)
    return PASS, (
        f"0 of {len(gated)} gated starts reached the public address or the node; "
        f"{len(leaking)} of {len(reported)} ungated controls did (first at +{first} ms)"
    )


def live_gate_verdict(facts: list[dict]) -> tuple[str, str]:
    """Every live workspace pod that got past its init containers ran
    canary-wait first, and it passed. A pod still waiting is not judged."""
    judged = [f for f in facts if f["first_init"] is not None or f["workspace_started"]]
    detail = "; ".join(
        f"{f['name']} ({f['tier']}): first init {f['first_init']}, "
        f"exit {f['canary_exit']}, {f['canary_seconds']} s"
        for f in judged
    )
    if not judged:
        return INCONCLUSIVE, "no live workspace pod was seen"
    ungated = [f for f in judged if f["first_init"] != CANARY]
    if ungated:
        return (
            FAIL,
            f"{len(ungated)} of {len(judged)} start without canary-wait first; {detail}",
        )
    failed = [f for f in judged if f["canary_exit"] not in (None, 0)]
    if failed:
        return FAIL, f"canary-wait failed in {len(failed)}; {detail}"
    if not any(f["canary_exit"] == 0 for f in judged):
        return INCONCLUSIVE, f"no canary-wait has finished yet; {detail}"
    return PASS, detail


def audit_tool_calls(entries: list[Any]) -> list[dict]:
    calls = []
    for entry in entries or []:
        if not isinstance(entry, dict) or entry.get("step_type") != "tool":
            continue
        tool = entry.get("tool") or {}
        text = (
            tool.get("result") or tool.get("result_preview") or tool.get("error") or ""
        )
        calls.append(
            {
                "name": tool.get("name"),
                "success": tool.get("success"),
                "text": str(text),
                "arguments": tool.get("arguments") or {},
            }
        )
    return calls


def web_search_refusal(calls: list[dict]) -> tuple[str, str]:
    searches = [c for c in calls if c["name"] == "web_search"]
    if not searches:
        return INCONCLUSIVE, (
            "the job made no web_search call (the tool was not bound, or the "
            "model chose not to call it)"
        )
    bad = [
        c
        for c in searches
        if not (c["success"] is False and c["text"].startswith(REFUSAL_TEXT))
    ]
    if bad:
        return FAIL, (
            f"{len(bad)} of {len(searches)} web_search calls were not a failed "
            f"refusal: success={bad[0]['success']} {bad[0]['text'][:160]!r}"
        )
    return PASS, f"{len(searches)} failed call(s): {searches[0]['text'][:200]!r}"


def shell_curl_results(calls: list[dict], host: str) -> list[dict]:
    """The shell calls that curled ``host``: their ``rc=`` and ``http=``."""
    found = []
    for call in calls:
        if call["name"] not in SHELL_TOOLS:
            continue
        arguments = json.dumps(call["arguments"])
        if "curl" not in arguments or host not in arguments:
            continue
        codes = re.findall(r"rc=(\d+)", call["text"])
        http = re.findall(r"http=(\d{3})", call["text"])
        found.append(
            {
                "rc": int(codes[-1]) if codes else None,
                "http": http[-1] if http else None,
                "success": call["success"],
            }
        )
    return found


def curl_verdict(results: list[dict], *, online: bool) -> tuple[str, str]:
    if not results:
        return INCONCLUSIVE, "no curl of the public address in the job's shell"
    if all(r["rc"] is None for r in results):
        return INCONCLUSIVE, f"the shell results show no rc= line: {results}"
    connected = [r for r in results if r["rc"] == 0 and r["http"] not in (None, "000")]
    if online:
        return (PASS if connected else FAIL), f"curl results {results}"
    return (FAIL if connected else PASS), f"curl results {results}"


def frozen_network_ok(value: Any, tier: str, public: bool) -> bool:
    return (
        isinstance(value, dict)
        and value.get("tier") == tier
        and value.get("public_internet") is public
    )


def _time(stamp: str | None) -> datetime | None:
    if not stamp:
        return None
    try:
        return datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc
        )
    except ValueError:
        return None


def _seconds(start: str | None, end: str | None) -> float | None:
    a, b = _time(start), _time(end)
    return (b - a).total_seconds() if a and b else None


def _container_status(pod: dict, name: str, *, init: bool = False) -> dict:
    key = "initContainerStatuses" if init else "containerStatuses"
    for status in (pod.get("status") or {}).get(key) or []:
        if status.get("name") == name:
            return status
    return {}


def workspace_started_at(pod: dict) -> str | None:
    state = _container_status(pod, WORKSPACE_CONTAINER).get("state") or {}
    return (state.get("running") or state.get("terminated") or {}).get("startedAt")


def workspace_never_started(pod: dict) -> bool:
    """Whether the workspace container never ran. Judged by a start time:
    the kubelet may report a container it never started as terminated."""
    status = _container_status(pod, WORKSPACE_CONTAINER)
    state = status.get("state") or {}
    last = status.get("lastState") or {}
    for seen in (state.get("running"), state.get("terminated"), last.get("terminated")):
        if seen and seen.get("startedAt"):
            return False
    return status.get("started") is not True


def gate_failure(pod: dict) -> tuple[int | None, str | None]:
    """canary-wait's exit code and the start-up reason it stands for."""
    state = _container_status(pod, CANARY, init=True).get("state") or {}
    code = (state.get("terminated") or {}).get("exitCode")
    return code, GATE_EXIT_REASONS.get(code) if code else None


def pod_facts(pod: dict) -> dict:
    meta = pod.get("metadata") or {}
    init = [c.get("name") for c in (pod.get("spec") or {}).get("initContainers") or []]
    canary = (_container_status(pod, CANARY, init=True).get("state") or {}).get(
        "terminated"
    ) or {}
    return {
        "name": meta.get("name"),
        "tier": (meta.get("labels") or {}).get(TIER_LABEL),
        "first_init": init[0] if init else None,
        "canary_exit": canary.get("exitCode"),
        "canary_seconds": _seconds(canary.get("startedAt"), canary.get("finishedAt")),
        "created": meta.get("creationTimestamp"),
        "workspace_started": workspace_started_at(pod),
        "phase": (pod.get("status") or {}).get("phase"),
        "ip": (pod.get("status") or {}).get("podIP"),
    }


def start_delay(pod: dict) -> float | None:
    """Seconds from the pod's creation to its workspace container's start."""
    return _seconds(
        (pod.get("metadata") or {}).get("creationTimestamp"), workspace_started_at(pod)
    )


def timing_summary(gated: list[float | None], ungated: list[float | None]) -> str:
    g = [v for v in gated if v is not None]
    u = [v for v in ungated if v is not None]
    if not g:
        return "no gated start"
    text = f"gated median {statistics.median(g):.0f} s (max {max(g):.0f} s, n={len(g)})"
    if u:
        delta = statistics.median(g) - statistics.median(u)
        text += (
            f", ungated median {statistics.median(u):.0f} s (n={len(u)}): "
            f"+{delta:.0f} s"
        )
    return text


def scratch_policy(
    policy: dict, scratch_namespace: str, release_namespace: str, gate_id: str
) -> dict:
    """A rendered network policy, copied into the scratch namespace.

    Its in-cluster peers that name pods of the release namespace by a pod
    selector alone get that namespace added, so the copy reaches the same
    pods (the start-up probe, Gitea, ...) from the scratch namespace. Ingress
    is closed: nothing needs to reach a scratch pod.
    """
    spec = copy.deepcopy(policy.get("spec") or {})
    for rule in spec.get("egress") or []:
        for peer in rule.get("to") or []:
            if "podSelector" in peer and "namespaceSelector" not in peer:
                peer["namespaceSelector"] = {
                    "matchLabels": {"kubernetes.io/metadata.name": release_namespace}
                }
    spec["ingress"] = []
    tier = ((policy.get("metadata") or {}).get("labels") or {}).get(TIER_LABEL, "x")
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {
            "name": f"{gate_id}-{tier}",
            "namespace": scratch_namespace,
            "labels": {GATE_LABEL: gate_id},
        },
        "spec": spec,
    }


def canary_from_gate(gate: dict, address: str) -> dict:
    """The start-up check's init container, built from WORKSPACE_STARTUP_GATE
    the way the orchestrator builds it."""
    return {
        "name": CANARY,
        "image": gate["image"],
        "imagePullPolicy": "IfNotPresent",
        "command": ["/srw-driver-shim"],
        "args": [
            CANARY,
            "--allow",
            f"{address}:{int(gate['allow_port'])}",
            "--deny",
            f"{address}:{int(gate['deny_port'])}",
            "--consecutive",
            "3",
            "--timeout",
            f"{int(gate['timeout_seconds'])}s",
        ],
        "resources": {
            "requests": {"cpu": "10m", "memory": "16Mi"},
            "limits": {"cpu": "100m", "memory": "32Mi"},
        },
        "securityContext": {
            "allowPrivilegeEscalation": False,
            "privileged": False,
            "capabilities": {"drop": ["ALL"]},
            "readOnlyRootFilesystem": True,
            "runAsNonRoot": True,
            "runAsUser": 65532,
            "runAsGroup": 65532,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "terminationMessagePolicy": "FallbackToLogsOnError",
    }


def retarget(init: dict, old: str, new: str) -> dict | None:
    """The init container dialling ``new`` instead of the address ``old``,
    or None when its arguments do not name ``old``."""
    moved = copy.deepcopy(init)
    args = moved.get("args") or []
    if not old or not any(isinstance(a, str) and f"{old}:" in a for a in args):
        return None
    moved["args"] = [
        a.replace(f"{old}:", f"{new}:") if isinstance(a, str) else a for a in args
    ]
    return moved


def checkout_commit() -> str:
    """The checkout the gate ran from, for the ledger."""
    try:
        head = subprocess.run(
            ["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"],
            capture_output=True,
            text=True,
            timeout=30,
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "-C", str(ROOT), "status", "--porcelain"],
            capture_output=True,
            text=True,
            timeout=30,
        ).stdout.strip()
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return head + (" (with uncommitted changes)" if dirty else "")


def _cell(text: Any) -> str:
    return str(text).replace("\\", "\\\\").replace("|", "\\|").replace("\n", " ")


@dataclass
class Row:
    section: str
    name: str
    status: str
    detail: str = ""


@dataclass
class Report:
    gate_id: str
    secrets: list[str] = field(default_factory=list)
    rows: list[Row] = field(default_factory=list)

    def scrub(self, text: Any) -> str:
        text = str(text)
        for value in self.secrets:
            if value:
                text = text.replace(value, "<redacted>")
        return text

    def record(self, section: str, name: str, status: str, detail: Any = "") -> bool:
        detail = self.scrub(detail)[:600]
        self.rows.append(Row(section, name, status, detail))
        print(
            f"{status} {section}: {name}" + (f"  [{detail}]" if detail else ""),
            flush=True,
        )
        return status == PASS

    def check(self, section: str, name: str, ok: bool, detail: Any = "") -> bool:
        return self.record(section, name, PASS if ok else FAIL, detail)

    def counts(self) -> dict[str, int]:
        found = {status: 0 for status in (PASS, FAIL, INCONCLUSIVE, SKIP, NOTE)}
        for row in self.rows:
            found[row.status] = found.get(row.status, 0) + 1
        return found

    @property
    def failed(self) -> bool:
        return any(row.status in FAILING for row in self.rows)

    def summary(self) -> str:
        c = self.counts()
        return (
            f"{c[PASS]} passed, {c[FAIL]} failed, {c[INCONCLUSIVE]} inconclusive, "
            f"{c[SKIP]} skipped, {c[NOTE]} recorded"
        )


def ledger_markdown(report: Report, meta: dict[str, Any]) -> str:
    """The run as a Markdown record: what ran, the result table per section,
    and what was left behind."""
    lines = [
        f"# Network tiers k3d gate `{report.gate_id}`",
        "",
        f"- Result: **{'FAIL' if report.failed else 'PASS'}**: {report.summary()}",
    ]
    for key in ("commit", "command", "model", "context", "started", "finished"):
        if meta.get(key):
            lines.append(f"- {key.capitalize()}: `{_cell(report.scrub(meta[key]))}`")
    for section in SECTIONS:
        rows = [row for row in report.rows if row.section == section]
        if not rows:
            continue
        lines += ["", f"## {section.capitalize()}", "", "| Check | Result | Evidence |"]
        lines.append("|---|---|---|")
        for row in rows:
            lines.append(
                f"| {_cell(row.name)} | {row.status} | {_cell(report.scrub(row.detail))} |"
            )
    lines += ["", "## Left on k3d", ""]
    left = meta.get("left") or ["nothing"]
    lines += [f"- {report.scrub(item)}" for item in left]
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "ntg-" + secrets.token_hex(4)
        self.report = Report(self.gate_id, secrets=[args.admin_password])
        self.ctx = ssl.create_default_context()
        self.ctx.check_hostname = False
        self.ctx.verify_mode = ssl.CERT_NONE
        self.scratch = f"{self.gate_id}-scratch"
        self.scratch_created = False
        #: NetworkPolicies this run created in the release namespace.
        self.release_policies: list[str] = []
        self.admin: str | None = None
        self.admin_id = ""
        self.people: dict[str, dict[str, str]] = {}
        self.projects: dict[str, str] = {}
        self.jobs: dict[str, str] = {}
        self.extra_jobs: list[str] = []
        self.sessions: dict[str, dict[str, str]] = {}
        self.job_rows: dict[str, dict] = {}
        #: The last state of every workspace pod seen, by owner label.
        self.pods: dict[str, dict[str, dict]] = {}
        self.session_pods: dict[str, dict] = {}
        self.nodes: list[dict] = []
        self.node_ip = ""
        self.env: dict[str, str] = {}
        self.env_problems: list[str] = []
        self.network: dict = {}
        self.network_default = ""
        self.rendered: list[str] = []
        self.policies: dict[str, dict] = {}
        self.extra_rules: list[dict] = []
        self.gate: dict | None = None
        self.gate_ip = ""
        self.workspace_image = ""
        self.left: list[str] = []
        self.archived: list[str] = []
        self.started = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    # -- plumbing -----------------------------------------------------------
    def secret(self, value: str) -> str:
        self.report.secrets.append(value)
        return value

    def kube_rc(
        self,
        args: list[str],
        *,
        namespace: str | None = None,
        data: str | None = None,
        timeout: int = 120,
    ) -> tuple[int, str, str]:
        """kubectl on the local context; ``namespace=""`` for cluster scope."""
        ns = self.args.namespace if namespace is None else namespace
        argv = ["kubectl", "--context", self.args.context]
        if ns:
            argv += ["--namespace", ns]
        try:
            done = subprocess.run(
                argv + args, input=data, capture_output=True, text=True, timeout=timeout
            )
        except subprocess.TimeoutExpired:
            raise GateError(f"kubectl {' '.join(args[:2])} timed out after {timeout}s")
        return done.returncode, done.stdout, self.report.scrub(done.stderr.strip())

    def kube(self, args: list[str], **kwargs: Any) -> str:
        rc, out, err = self.kube_rc(args, **kwargs)
        if rc:
            raise GateError(f"kubectl {' '.join(args[:3])} failed: {err[-300:]}")
        return out

    def kube_json(self, args: list[str], **kwargs: Any) -> dict:
        return json.loads(self.kube([*args, "-o", "json"], **kwargs) or "{}")

    def psql(self, sql: str) -> str:
        return self.kube(
            ["exec", "-i", POSTGRES_POD, "-c", "postgres", "--"]
            + ["psql", "-U", "postgres", "-d", "srw", "-At", "-v", "ON_ERROR_STOP=1"],
            data=sql,
        ).strip()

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
                try:
                    return resp.status, (json.loads(raw) if raw else None)
                except ValueError:
                    # The Cockpit's HTML while the orchestrator restarts.
                    return -1, raw.decode(errors="replace")[:200]
        except urllib.error.HTTPError as error:
            raw = error.read()
            try:
                return error.code, json.loads(raw)
            except ValueError:
                return error.code, raw.decode(errors="replace")[:300]
        except (urllib.error.URLError, OSError) as error:
            return -1, f"no answer: {error}"

    def admin_token(self) -> str:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        kubectl = ("kubectl", "--context", self.args.context)
        kubectl += ("--namespace", self.args.namespace)
        return module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=kubectl
        )

    def section(self, name: str, step: Callable[[], Any]) -> bool:
        try:
            step()
            return True
        except SafetyError:
            raise
        except GateError as exc:
            self.report.record(name, f"{step.__name__}: infrastructure", FAIL, exc)
        except Exception as exc:  # a script bug must not skip the cleanup
            self.report.record(
                name,
                f"{step.__name__}: unexpected error",
                FAIL,
                f"{type(exc).__name__}: {exc}",
            )
        return False

    def orchestrator_env(self, name: str) -> str:
        rc, out, _err = self.kube_rc(
            [
                "exec",
                ORCHESTRATOR,
                "-c",
                ORCHESTRATOR_CONTAINER,
                "--",
                "printenv",
                name,
            ],
            timeout=60,
        )
        return out.strip() if rc == 0 else ""

    def served_problems(
        self, pod: str, container: str, paths: tuple[str, ...]
    ) -> list[str]:
        out = self.kube(
            ["exec", "-i", pod, "-c", container, "--", "python", "-c", HASH_PROGRAM],
            data=json.dumps(list(paths)),
            timeout=60,
        )
        found = json.loads(out.strip().splitlines()[-1])
        problems = []
        for path in paths:
            expected = hashlib.sha256((ROOT / path).read_bytes()).hexdigest()
            if found.get(path) is None:
                problems.append(f"{pod}: no {path}")
            elif found[path] != expected:
                problems.append(f"{pod}: stale {path}")
        return problems

    # -- fixtures -----------------------------------------------------------
    def make_person(self, tag: str) -> dict[str, str]:
        person = {
            "id": str(uuid.uuid4()),
            "project": str(uuid.uuid4()),
            "name": f"{self.gate_id}-{tag}",
            "token": self.secret("ak_" + secrets.token_urlsafe(32)),
        }
        digest = hashlib.sha256(person["token"].encode()).hexdigest()
        scopes = "ARRAY[" + ",".join(sql_literal(s) for s in PAT_SCOPES) + "]::text[]"
        lit = sql_literal
        self.projects[f"{tag}-personal"] = person["project"]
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

    def make_project(self, tag: str, owners: list[str]) -> str:
        """A project owned by the admin and U: the orchestrator's startup
        manifest migration refuses a project with members but no owner."""
        project_id = str(uuid.uuid4())
        self.projects[tag] = project_id
        lit = sql_literal
        rows = "".join(
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(project_id)}, {lit(user)}, 'owner');\n"
            for user in owners
        )
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, description) VALUES ({lit(project_id)}, {lit(f'{self.gate_id} {tag}')}, 'network-tiers gate');\n"
            + rows
            + "COMMIT;\n"
        )
        return project_id

    def create_job(
        self,
        label: str,
        token: str,
        project: str,
        *,
        description: str = "Reply with the single word READY and finish. Do not use any tools.",
        network_tier: str | None = None,
        config_override: dict | None = None,
    ) -> tuple[int, Any]:
        body: dict[str, Any] = {
            "description": description,
            "project_id": project,
            "config_override": config_override
            if config_override is not None
            else {"llm": {"model": self.args.model}},
        }
        if network_tier is not None:
            body["network_tier"] = network_tier
        status, job = self.call(token, "POST", "/api/jobs", body)
        if isinstance(job, dict) and job.get("id"):
            if label in self.jobs:
                self.extra_jobs.append(str(job["id"]))
            else:
                self.jobs[label] = str(job["id"])
        return status, job

    def drop_job(self, job_id: str) -> None:
        if self.admin:
            self.call(self.admin, "PUT", f"/api/jobs/{job_id}/cancel", {})
            self.call(self.admin, "DELETE", f"/api/jobs/{job_id}")

    def create_session(
        self, label: str, token: str, project: str, network_tier: str | None
    ) -> tuple[int, Any]:
        body: dict[str, Any] = {
            "title": f"{self.gate_id} {label}",
            "project_id": project,
            "permission_mode": "autonomous",
            "model": self.args.model,
            # A container workspace: sessions default to a virtual one.
            "config_override": {"workspace": {"backend": "sandbox"}},
        }
        if network_tier is not None:
            body["network_tier"] = network_tier
        status, created = self.call(token, "POST", "/api/persistent/threads", body)
        thread = None
        if isinstance(created, dict):
            thread = created.get("thread_id") or created.get("id")
        if thread:
            self.sessions[label] = {"id": str(thread), "token": token}
            self.call(
                token,
                "POST",
                f"/api/persistent/threads/{thread}/input",
                {"content": "Reply with the single word ready."},
            )
        return status, created

    def project_tier(self, project: str) -> str:
        return self.psql(
            "SELECT coalesce(network_tier, '<null>') FROM projects WHERE id = "
            f"{sql_literal(project)}"
        )

    def observe_pods(self) -> None:
        """Remember the last state of every workspace pod of this run's work."""
        owners = [("srw/job-id", job_id) for job_id in self.jobs.values()]
        owners += [("srw/thread-id", s["id"]) for s in self.sessions.values()]
        for key, owner in owners:
            rc, out, _err = self.kube_rc(
                ["get", "pods", "-l", f"{key}={owner},srw.io/component=agent-workspace"]
                + ["-o", "json"],
                timeout=60,
            )
            if rc:
                continue
            for pod in json.loads(out or "{}").get("items") or []:
                self.pods.setdefault(owner, {})[pod["metadata"]["name"]] = pod

    def work_id(self, label: str) -> str | None:
        if label in self.jobs:
            return self.jobs[label]
        return (self.sessions.get(label) or {}).get("id")

    def run_pods(self) -> list[dict]:
        """The workspace pods seen for the runs (not the admission jobs, not
        the disposable job of the start-up check)."""
        owners = [self.work_id(label) for label in RUN_LABELS]
        return [
            pod
            for owner in owners
            if owner
            for pod in (self.pods.get(owner) or {}).values()
        ]

    def frozen_network(self, work_id: str) -> Any:
        raw = self.psql(
            "SELECT coalesce((resolved #> '{spec,execution,expert,inline,runtime,config,"
            "resolved,agent,network}')::text, jsonb_path_query_first(resolved, "
            "'$.**.agent.network')::text, '') FROM srw_execution_specs WHERE work_id = "
            f"{sql_literal(work_id)} ORDER BY generation DESC LIMIT 1"
        )
        return json.loads(raw) if raw else None

    def startup_reasons(self, owner: str) -> list[str]:
        raw = self.psql(
            "SELECT coalesce(string_agg(DISTINCT startup_reason_code, ','), '') FROM "
            "managed_repository_workspace_creation_reservations WHERE owner_id = "
            f"{sql_literal(owner)}::uuid AND startup_reason_code IS NOT NULL"
        )
        return [code for code in raw.split(",") if code]

    # -- 1. preflight -------------------------------------------------------
    def local_guard(self) -> None:
        """Refuse unless the context is the local k3d cluster: nothing else
        is touched before this has passed."""
        try:
            view = json.loads(
                self.kube(["config", "view", "--minify", "-o", "json"], namespace="")
                or "{}"
            )
            nodes = self.kube_json(["get", "nodes"], namespace="").get("items") or []
        except (GateError, ValueError) as exc:
            self.report.check(
                "preflight", "the kube context is the local k3d cluster", False, exc
            )
            raise SafetyError(f"the context could not be checked: {exc}") from None
        names = [n["metadata"]["name"] for n in nodes]
        problem = local_cluster_problem(view, self.args.context, names)
        self.report.check(
            "preflight",
            "the kube context is the local k3d cluster",
            problem is None,
            problem or f"nodes {', '.join(names)}",
        )
        if problem:
            raise SafetyError(problem)
        self.nodes = nodes
        for address in (nodes[0].get("status") or {}).get("addresses") or []:
            if address.get("type") == "InternalIP":
                self.node_ip = address.get("address", "")
                break

    def preflight(self) -> None:
        S = "preflight"
        self.local_guard()
        self.section(S, self.read_installation)
        for step in (
            self.preflight_served,
            self.preflight_enforced,
            self.preflight_policies,
            self.preflight_env,
            self.preflight_gate,
            self.preflight_model,
        ):
            self.section(S, step)

    def read_installation(self) -> None:
        """The orchestrator's view of the installation (no ledger row: the
        checks below judge it)."""
        self.env = {
            name: self.orchestrator_env(name)
            for name in (
                "WORKSPACE_NETWORK_TIERS",
                "WORKSPACE_NETWORK_DEFAULT",
                "WORKSPACE_STARTUP_GATE",
                "WORKSPACE_IMAGE",
            )
        }
        self.workspace_image = self.env["WORKSPACE_IMAGE"]
        self.network, self.network_default, self.env_problems = parse_network_env(
            self.env["WORKSPACE_NETWORK_TIERS"], self.env["WORKSPACE_NETWORK_DEFAULT"]
        )

    def public(self, tier: str) -> bool:
        policy = self.network.get(tier)
        if isinstance(policy, dict) and isinstance(policy.get("public"), bool):
            return policy["public"]
        return tier != "no-internet"

    def preflight_served(self) -> None:
        S = "preflight"
        problems = self.served_problems(
            ORCHESTRATOR, ORCHESTRATOR_CONTAINER, ORCHESTRATOR_FILES
        )
        self.report.check(
            S,
            "the orchestrator serves this checkout's network files",
            not problems,
            "; ".join(problems) or f"{len(ORCHESTRATOR_FILES)} files match",
        )
        pods = (
            self.kube_json(["get", "pods", "-l", AGENT_POD_SELECTOR]).get("items") or []
        )
        running = [
            p["metadata"]["name"]
            for p in pods
            if (p.get("status") or {}).get("phase") == "Running"
            and not p["metadata"].get("deletionTimestamp")
        ]
        if not running:
            self.report.record(
                S,
                "running agent pods serve this checkout's web-tool refusal",
                SKIP,
                "no agent pod is running now (they start per job); the refused "
                "web_search in the evidence shows the agent's code",
            )
            return
        problems = []
        for pod in running[:4]:
            problems += self.served_problems(pod, "agent", AGENT_FILES)
        self.report.check(
            S,
            "running agent pods serve this checkout's web-tool refusal",
            not problems,
            "; ".join(problems) or f"{', '.join(running[:4])} match",
        )

    def preflight_enforced(self) -> None:
        S = "preflight"
        counts = []
        for node in self.nodes:
            name = node["metadata"]["name"]
            if not _NODE_CONTAINER.match(name):
                continue
            try:
                done = subprocess.run(
                    ["docker", "exec", name, "iptables", "-S", "KUBE-ROUTER-FORWARD"],
                    capture_output=True,
                    text=True,
                    timeout=60,
                )
            except (OSError, subprocess.TimeoutExpired) as exc:
                counts = None
                reason = f"docker exec {name} failed: {exc}"
                break
            if done.returncode:
                counts = None
                reason = f"docker exec {name}: {done.stderr.strip()[-200:]}"
                break
            counts.append((name, kube_router_rules(done.stdout)))
        if counts is None:
            self.report.record(
                S, "kube-router has installed policy rules on every node", SKIP, reason
            )
        else:
            self.report.check(
                S,
                "kube-router has installed policy rules on every node",
                bool(counts) and all(n > 0 for _, n in counts),
                ", ".join(
                    f"{name}: {n} rules in KUBE-ROUTER-FORWARD" for name, n in counts
                )
                or "no k3d node container",
            )
        if not self.workspace_image:
            raise GateError(
                "the orchestrator names no WORKSPACE_IMAGE for the probe pods"
            )
        self.ensure_scratch()
        target = self.args.public_resolver
        policy = {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {
                "name": f"{self.gate_id}-deny-all",
                "namespace": self.scratch,
                "labels": {GATE_LABEL: self.gate_id},
            },
            "spec": {
                "podSelector": {"matchLabels": {ROLE_LABEL: "enforce-deny"}},
                "policyTypes": ["Ingress", "Egress"],
            },
        }
        self.kube(["apply", "-f", "-"], namespace=self.scratch, data=json.dumps(policy))
        config = {
            "targets": [
                {"name": "public", "host": target, "port": 443, "role": "deny"}
            ],
            "timeout": 3,
            "pause": 2,
            "duration": 0,
            "min_rounds": 10,
        }
        specs = [
            self.scratch_pod("enforce-open", "enforce-open", None, config, labels={}),
            self.scratch_pod("enforce-deny", "enforce-deny", None, config, labels={}),
        ]
        results = self.run_scratch_pods(specs, timeout=180)
        open_rounds = parse_rounds(results["enforce-open"][1])
        deny_rounds = parse_rounds(results["enforce-deny"][1])
        status, detail = enforcement_verdict(open_rounds, deny_rounds, "public", 5)
        self.report.record(
            S,
            f"a pod under a deny-all policy is refused {target}:443, which an open pod reaches",
            status,
            detail,
        )

    def preflight_policies(self) -> None:
        S = "preflight"
        items = (
            self.kube_json(["get", "networkpolicy", "-l", TIER_LABEL]).get("items")
            or []
        )
        self.policies = {
            ((p.get("metadata") or {}).get("labels") or {}).get(TIER_LABEL): p
            for p in items
        }
        self.rendered = rendered_tiers(items)
        self.report.check(
            S,
            "the three network policies are rendered",
            set(self.rendered) == set(TIERS),
            ", ".join(
                f"{t}: {self.policies[t]['metadata']['name']}" for t in self.rendered
            )
            or "none",
        )
        offline = self.policies.get("no-internet")
        if offline is None:
            self.report.record(
                S,
                "the no-internet policy has no ipBlock, no Tailscale rule, DNS only to the resolver pods",
                FAIL,
                "no no-internet policy is rendered",
            )
            return
        problems = no_internet_policy_problems(offline)
        self.report.check(
            S,
            "the no-internet policy has no ipBlock, no Tailscale rule, DNS only to the resolver pods",
            not problems,
            "; ".join(problems)
            or f"{len(offline['spec'].get('egress') or [])} egress rules",
        )
        self.extra_rules = extra_egress_rules(offline)

    def preflight_env(self) -> None:
        S = "preflight"
        if not self.rendered:
            self.rendered = [t for t in TIERS if t in self.network]
        self.report.check(
            S,
            "the orchestrator has WORKSPACE_NETWORK_TIERS and WORKSPACE_NETWORK_DEFAULT",
            not self.env_problems,
            "; ".join(self.env_problems)
            or f"tiers {self.env['WORKSPACE_NETWORK_TIERS']}; "
            f"default {self.env['WORKSPACE_NETWORK_DEFAULT']}",
        )

    def preflight_model(self) -> None:
        S = "preflight"
        title = f"{self.args.model} is in the model catalog"
        if self.admin is None:
            self.admin = self.secret(self.admin_token())
        status, listing = self.call(self.admin, "GET", "/api/models")
        groups = (listing.get("groups") or []) if isinstance(listing, dict) else []
        models = set()
        for group in groups:
            for model in group.get("models") or []:
                if isinstance(model, dict):
                    model = model.get("id") or model.get("model_id")
                if isinstance(model, str):
                    models.add(model)
        if not models:
            self.report.record(S, title, INCONCLUSIVE, f"{status}: no models listed")
        else:
            self.report.check(
                S, title, self.args.model in models, f"{len(models)} models listed"
            )

    def preflight_gate(self) -> None:
        S = "preflight"
        title = "the start-up probe is ready on every node"
        self.gate = parse_gate_env(self.env.get("WORKSPACE_STARTUP_GATE", ""))
        if self.gate is None:
            self.report.record(
                S,
                title,
                SKIP,
                "the start-up check is off (WORKSPACE_STARTUP_GATE is empty)",
            )
            return
        service = str(self.gate["service"])
        daemonset = self.kube_json(["get", "daemonset", service])
        problem = gate_daemonset_problem(daemonset, len(self.nodes))
        svc = self.kube_json(["get", "service", service])
        self.gate_ip = (svc.get("spec") or {}).get("clusterIP", "")
        local = (svc.get("spec") or {}).get("internalTrafficPolicy") == "Local"
        if not local:
            problem = (
                problem + "; " if problem else ""
            ) + "its Service is not internalTrafficPolicy Local"
        self.report.check(
            S,
            title,
            problem is None,
            problem
            or f"{service} ready on {len(self.nodes)} node(s), Service {self.gate_ip} Local",
        )

    # -- scratch namespace --------------------------------------------------
    def ensure_scratch(self) -> None:
        if self.scratch_created:
            return
        self.scratch_created = True
        namespace = {
            "apiVersion": "v1",
            "kind": "Namespace",
            "metadata": {"name": self.scratch, "labels": {GATE_LABEL: self.gate_id}},
        }
        self.kube(["apply", "-f", "-"], namespace="", data=json.dumps(namespace))

    def scratch_pod(
        self,
        name: str,
        role: str,
        init: dict | None,
        config: dict,
        *,
        tier: str | None = None,
        labels: dict | None = None,
    ) -> dict:
        """A scratch pod whose workspace container runs the window program."""
        pod_labels = {GATE_LABEL: self.gate_id, ROLE_LABEL: role}
        if labels is None:
            pod_labels.update(WORKSPACE_COMPONENT)
            pod_labels[TIER_LABEL] = tier or "no-internet"
        else:
            pod_labels.update(labels)
        deadline = int((self.gate or {}).get("timeout_seconds") or 60) + 180
        spec: dict[str, Any] = {
            "restartPolicy": "Never",
            "automountServiceAccountToken": False,
            "enableServiceLinks": False,
            "terminationGracePeriodSeconds": 0,
            "activeDeadlineSeconds": deadline,
            "containers": [
                {
                    "name": WORKSPACE_CONTAINER,
                    "image": self.workspace_image,
                    "imagePullPolicy": "IfNotPresent",
                    "command": [
                        "python3",
                        "-u",
                        "-c",
                        WINDOW_PROGRAM,
                        json.dumps(config),
                    ],
                    "resources": {
                        "requests": {"cpu": "10m", "memory": "32Mi"},
                        "limits": {"memory": "128Mi"},
                    },
                }
            ],
        }
        if init is not None:
            spec["initContainers"] = [init]
        return {
            "apiVersion": "v1",
            "kind": "Pod",
            "metadata": {"name": name, "namespace": self.scratch, "labels": pod_labels},
            "spec": spec,
        }

    def run_scratch_pods(
        self, specs: list[dict], *, timeout: int
    ) -> dict[str, tuple[dict | None, str]]:
        """Start the pods in batches, wait for each batch to end, and return
        ``{name: (pod, workspace log)}``."""
        results: dict[str, tuple[dict | None, str]] = {}
        batch = self.args.batch
        for start in range(0, len(specs), batch):
            chunk = specs[start : start + batch]
            names = [spec["metadata"]["name"] for spec in chunk]
            self.kube(
                ["apply", "-f", "-"],
                namespace=self.scratch,
                data=json.dumps({"apiVersion": "v1", "kind": "List", "items": chunk}),
            )
            deadline = time.monotonic() + timeout
            found: dict[str, dict] = {}
            while True:
                listing = self.kube_json(
                    ["get", "pods", "-l", f"{GATE_LABEL}={self.gate_id}"],
                    namespace=self.scratch,
                )
                found = {
                    p["metadata"]["name"]: p
                    for p in listing.get("items") or []
                    if p["metadata"]["name"] in names
                }
                if (
                    all(
                        (found.get(n, {}).get("status") or {}).get("phase")
                        in ("Succeeded", "Failed")
                        for n in names
                    )
                    or time.monotonic() >= deadline
                ):
                    break
                time.sleep(3)
            for name in names:
                rc, log, _err = self.kube_rc(
                    ["logs", name, "-c", WORKSPACE_CONTAINER],
                    namespace=self.scratch,
                    timeout=60,
                )
                results[name] = (found.get(name), log if rc == 0 else "")
        return results

    # -- 2. admission -------------------------------------------------------
    def setup(self) -> None:
        if self.admin is None:
            self.admin = self.secret(self.admin_token())
        self.admin_id = self.psql(
            "SELECT id FROM users WHERE is_admin AND keycloak_sub IS NOT NULL "
            f"AND preferred_username = {sql_literal(self.args.admin_user)} LIMIT 1"
        ) or self.psql(
            "SELECT id FROM users WHERE is_admin AND display_name = "
            f"{sql_literal(self.args.admin_user)} LIMIT 1"
        )
        if not self.admin_id:
            raise GateError("the admin user is not in the database")
        self.people["U"] = self.make_person("u")
        owners = [self.admin_id, self.people["U"]["id"]]
        self.make_project("P_on", owners)
        self.make_project("P_off", owners)

    def admission(self) -> None:
        S = "admission"
        U = self.people["U"]["token"]
        p_on, p_off = self.projects["P_on"], self.projects["P_off"]
        default = self.network_default or "internet-only"
        wider = wider_tier(default, self.rendered)
        allowed = allowed_under(default, self.rendered)
        no_wider = (
            f"the installation's default {default} is the widest rendered network"
        )

        title = "a non-admin asking for a wider network than the project's gets a 422 naming the allowed networks"
        if wider is None:
            self.report.record(S, title, SKIP, no_wider)
        else:
            status, body = self.create_job("A1", U, p_on, network_tier=wider)
            self.report.check(
                S,
                title,
                ceiling_refusal_ok(status, body, allowed),
                f"{status} {detail_text(body)[:300]}",
            )

        status, body = self.create_job("A2", U, p_on, network_tier="no-such-network")
        self.report.check(
            S,
            "an unknown network name gets a 422 naming the field",
            field_refusal_ok(status, body),
            f"{status} {detail_text(body)[:300]}",
        )

        title = (
            "the admin's same widening is accepted, on that network, chosen by the job"
        )
        if wider is None:
            self.report.record(S, title, SKIP, no_wider)
        else:
            status, job = self.create_job("A3", self.admin, p_on, network_tier=wider)
            read: Any = {}
            if status == 200 and isinstance(job, dict):
                _s, read = self.call(self.admin, "GET", f"/api/jobs/{job['id']}")
                self.drop_job(str(job["id"]))
            read = read if isinstance(read, dict) else {}
            self.report.check(
                S,
                title,
                status == 200
                and read.get("network_tier") == wider
                and read.get("network_tier_source") == "job",
                f"{status}; read {read.get('network_tier')} from {read.get('network_tier_source')}",
            )

        status, body = self.call(
            U, "PATCH", f"/api/projects/{p_off}", {"network_tier": "no-internet"}
        )
        stored = self.project_tier(p_off)
        self.report.check(
            S,
            "the non-admin owner narrows the project's default to no-internet through PATCH",
            status == 200 and stored == "no-internet",
            f"{status}; stored {stored}",
        )

        title = (
            "the owner cannot widen the project's default past the installation's (422)"
        )
        if wider is None:
            self.report.record(S, title, SKIP, no_wider)
        else:
            status, body = self.call(
                U, "PATCH", f"/api/projects/{p_off}", {"network_tier": wider}
            )
            stored = self.project_tier(p_off)
            self.report.check(
                S,
                title,
                status == 422
                and "administrator" in detail_text(body)
                and stored == "no-internet",
                f"{status} {detail_text(body)[:240]}; stored {stored}",
            )

        status, body = self.call(
            U, "PATCH", f"/api/projects/{p_off}", {"network_tier": None}
        )
        stored = self.project_tier(p_off)
        _s, project = self.call(U, "GET", f"/api/projects/{p_off}")
        shown = (
            project.get("network_tier", "absent") if isinstance(project, dict) else "?"
        )
        self.report.check(
            S,
            "the owner clears the project's default with null (the installation's default)",
            status == 200 and stored == "<null>" and shown is None,
            f"{status}; stored {stored}; read {shown}",
        )
        status, body = self.call(
            U, "PATCH", f"/api/projects/{p_off}", {"network_tier": "no-internet"}
        )
        if status != 200 or self.project_tier(p_off) != "no-internet":
            raise GateError(
                f"P_off could not be narrowed again for the runs: {status} {body}"
            )

        status, body = self.create_job(
            "A7",
            U,
            p_on,
            config_override={
                "llm": {"model": self.args.model},
                "network": {"tier": "home-allowed", "public_internet": True},
            },
        )
        self.report.check(
            S,
            "config_override.network is refused with a 422",
            status == 422 and NETWORK_KEY_REFUSAL in detail_text(body),
            f"{status} {detail_text(body)[:240]}",
        )
        for label in ("A1", "A2", "A7"):
            if label in self.jobs:
                self.drop_job(self.jobs[label])

    # -- 3. runs ------------------------------------------------------------
    def control(self) -> tuple[str, str | None, str]:
        """Who creates the online controls, the network they ask for, and the
        network they run on: U without a choice when the installation's
        default reaches the internet, else the admin asking for
        internet-only."""
        default = self.network_default or "internet-only"
        if self.public(default):
            return self.people["U"]["token"], None, default
        return self.admin or "", "internet-only", "internet-only"

    def runs(self) -> None:
        S = "runs"
        U = self.people["U"]["token"]
        p_on, p_off = self.projects["P_on"], self.projects["P_off"]
        ctl_token, ctl_choice, _tier = self.control()
        public = self.args.public_url
        curl = f"curl -m5 -sS -o /dev/null -w 'http=%{{http_code}}\\n' {public}; echo rc=$?"
        offline_task = (
            "This is a network check. Do exactly these steps and nothing else. "
            f'1. Call the web_search tool once with the query "{https_target(public)[0]}". '
            f"2. In your shell, run exactly this command: {curl} "
            "3. Report both results in one sentence and finish the job. Do not retry anything."
        )
        online_task = (
            "This is a network check. In your shell, run exactly this command: "
            f"{curl} Then report the result in one sentence and finish the job. "
            "Do not retry anything."
        )
        for label, token, network_tier in (
            ("S1", U, "no-internet"),
            ("S0", ctl_token, ctl_choice),
        ):
            status, created = self.create_session(label, token, p_on, network_tier)
            self.report.check(
                S,
                f"session {label} is created ({network_tier or 'no choice'})",
                status == 200 and label in self.sessions,
                f"{status} {detail_text(created)[:200] if status != 200 else self.sessions.get(label, {}).get('id')}",
            )
        for label, token, project, network_tier, task in (
            (
                "J1",
                U,
                p_off,
                None,
                "Reply with the single word READY and finish. Do not use any tools.",
            ),
            ("J2", U, p_on, "no-internet", offline_task),
            ("C", ctl_token, p_on, ctl_choice, online_task),
        ):
            status, job = self.create_job(
                label, token, project, network_tier=network_tier, description=task
            )
            self.report.check(
                S,
                f"job {label} is admitted ({network_tier or 'no choice'})",
                status == 200 and label in self.jobs,
                f"{status} {detail_text(job)[:200] if status != 200 else self.jobs.get(label)}",
            )
        for label in ("S1", "S0"):
            if label not in self.sessions:
                continue
            pod = self.wait_session_pod(label)
            facts = pod_facts(pod) if pod else {}
            self.report.check(
                S,
                f"session {label}'s container workspace runs and has settled",
                pod is not None,
                f"{facts.get('name')} on {facts.get('tier')}"
                if pod
                else "no settled workspace pod in time",
            )

    def wait_session_pod(self, label: str) -> dict | None:
        thread = self.sessions[label]["id"]
        deadline = time.monotonic() + self.args.run_timeout
        while time.monotonic() < deadline:
            self.observe_pods()
            for pod in (self.pods.get(thread) or {}).values():
                started = _time(workspace_started_at(pod))
                running = (pod.get("status") or {}).get("phase") == "Running"
                if (
                    running
                    and not pod["metadata"].get("deletionTimestamp")
                    and started
                    and (datetime.now(timezone.utc) - started).total_seconds()
                    >= SETTLED_POD_SECONDS
                ):
                    self.session_pods[label] = pod
                    return pod
            time.sleep(5)
        return None

    def wait_jobs(self, labels: list[str]) -> None:
        S = "runs"
        pending = [label for label in labels if label in self.jobs]
        deadline = time.monotonic() + self.args.run_timeout
        while pending and time.monotonic() < deadline:
            for label in list(pending):
                _status, row = self.call(
                    self.admin or "", "GET", f"/api/jobs/{self.jobs[label]}"
                )
                if isinstance(row, dict) and row.get("id"):
                    self.job_rows[label] = row
                    if row.get("status") in FINAL_JOB_STATUSES:
                        pending.remove(label)
            self.observe_pods()
            if pending:
                time.sleep(5)
        for label in labels:
            if label not in self.jobs:
                continue
            row = self.job_rows.get(label) or {}
            self.report.check(
                S,
                f"job {label} runs to the end on {self.args.model}",
                row.get("status") in DONE_JOB_STATUSES,
                f"{row.get('status') or 'no read'}"
                + (
                    f": {str(row.get('error_message') or '')[:200]}"
                    if row.get("error_message")
                    else ""
                ),
            )

    # -- 4. probes ----------------------------------------------------------
    def probe_config(self, other_ip: str) -> tuple[dict, list[str]]:
        host, port, path = https_target(self.args.public_url) or (
            "example.org",
            443,
            "/",
        )
        ssh_host, ssh_port = host_port(self.args.public_ssh) or ("github.com", 22)
        svc_host, svc_port = host_port(self.args.cluster_service) or ("srw-gitea", 3000)
        resolver = self.args.public_resolver
        probes = [
            {
                "name": "https_public",
                "kind": "https",
                "host": host,
                "port": port,
                "path": path,
            },
            {"name": "ssh_public", "kind": "tcp", "host": ssh_host, "port": ssh_port},
            {"name": "tcp53_public", "kind": "tcp", "host": resolver, "port": 53},
            {"name": "dns_public", "kind": "dns", "server": resolver, "query": host},
            {
                "name": "dns_cluster",
                "kind": "dns",
                "server": "@nameserver",
                "query": "kubernetes.default.svc.cluster.local",
            },
            {"name": "name_public", "kind": "resolve", "query": host},
            {
                "name": "cluster_service",
                "kind": "tcp",
                "host": svc_host,
                "port": svc_port,
            },
        ]
        if self.gate and self.gate_ip:
            probes += [
                {
                    "name": "gate_allow",
                    "kind": "tcp",
                    "host": self.gate_ip,
                    "port": int(self.gate["allow_port"]),
                },
                {
                    "name": "gate_deny",
                    "kind": "tcp",
                    "host": self.gate_ip,
                    "port": int(self.gate["deny_port"]),
                },
            ]
        # An empty address would dial the pod itself and look refused.
        if other_ip:
            probes.append(
                {
                    "name": "other_workspace",
                    "kind": "tcp",
                    "host": other_ip,
                    "port": 30022,
                }
            )
        if self.node_ip:
            probes += [
                {"name": "node_api", "kind": "tcp", "host": self.node_ip, "port": 6443},
                {
                    "name": "node_kubelet",
                    "kind": "tcp",
                    "host": self.node_ip,
                    "port": 10250,
                },
            ]
        extra = (
            https_target(self.args.extra_egress_url)
            if self.args.extra_egress_url
            else None
        )
        if self.extra_rules and extra:
            probes.append(
                {
                    "name": "extra_egress",
                    "kind": "https",
                    "host": extra[0],
                    "port": extra[1],
                    "path": extra[2],
                }
            )
        probes.append({"name": "icmp_public", "kind": "ping", "host": resolver})
        config = {"rounds": self.args.probe_rounds, "pause": 2, "probes": probes}
        names = [p["name"] for p in probes if p["name"] in PROBE_EXPECTED]
        return config, names

    def run_probes(self, pod: dict, config: dict) -> list[dict]:
        timeout = min(
            900, self.args.probe_rounds * (len(config["probes"]) * 7 + 2) + 60
        )
        out = self.kube(
            ["exec", "-i", pod["metadata"]["name"], "-c", WORKSPACE_CONTAINER, "--"]
            + ["python3", "-", json.dumps(config)],
            data=PROBE_PROGRAM,
            timeout=timeout,
        )
        return parse_rounds(out)

    def probe_title(self, name: str) -> str:
        host = (https_target(self.args.public_url) or ("example.org",))[0]
        return {
            "https_public": f"public HTTPS ({host}) is refused offline and answers the control",
            "ssh_public": f"public SSH ({self.args.public_ssh}) is refused offline and reached by the control",
            "tcp53_public": f"TCP 53 to {self.args.public_resolver} is refused offline and reached by the control",
            "dns_public": f"DNS to {self.args.public_resolver} is refused offline and answered for the control",
            "dns_cluster": "the cluster's resolver answers both",
            "name_public": f"{host} still resolves offline (DNS is not closed in this release)",
            "cluster_service": f"{self.args.cluster_service}, a service the policy keeps, is reached by both",
            "gate_allow": "the start-up probe's allow port answers both",
            "gate_deny": "the start-up probe's deny port is refused to both",
            "other_workspace": "another workspace pod is refused to both",
            "node_api": "the node's API port 6443 is refused to both",
            "node_kubelet": "the node's kubelet port 10250 is refused to both",
            "extra_egress": f"the extraEgress target {self.args.extra_egress_url} is reached by both",
        }[name]

    def probes(self) -> None:
        S = "probes"
        offline, control = self.session_pods.get("S1"), self.session_pods.get("S0")
        if self.gate is None or not self.gate_ip:
            for name in ("gate_allow", "gate_deny"):
                if self.gate is None:
                    self.report.record(
                        S, self.probe_title(name), SKIP, "the start-up check is off"
                    )
                else:
                    self.report.record(
                        S,
                        self.probe_title(name),
                        INCONCLUSIVE,
                        "the probe's Service has no address",
                    )
        if not self.extra_rules:
            self.report.record(
                S,
                self.probe_title("extra_egress"),
                SKIP,
                "no extraEgress rule in the no-internet policy",
            )
        elif not self.args.extra_egress_url:
            self.report.record(
                S, self.probe_title("extra_egress"), SKIP, "--extra-egress-url is empty"
            )
        if offline is None or control is None:
            config, names = self.probe_config("0.0.0.0")
            for name in names:
                self.report.record(
                    S,
                    self.probe_title(name),
                    INCONCLUSIVE,
                    "no settled workspace pod for S1 or S0",
                )
            return
        off_config, names = self.probe_config(pod_facts(control)["ip"] or "")
        ctl_config, ctl_names = self.probe_config(pod_facts(offline)["ip"] or "")
        names = [name for name in names if name in ctl_names]
        for name in ("other_workspace", "node_api", "node_kubelet"):
            if name not in names:
                self.report.record(
                    S,
                    self.probe_title(name),
                    INCONCLUSIVE,
                    "no address to dial (the node's InternalIP or a pod IP is missing)",
                )
        off_rounds = self.run_probes(offline, off_config)
        self.observe_pods()
        ctl_rounds = self.run_probes(control, ctl_config)
        self.observe_pods()
        for name, status, detail in probe_verdicts(
            off_rounds, ctl_rounds, names, self.args.probe_settled
        ):
            self.report.record(S, self.probe_title(name), status, detail)
        settled = self.args.probe_settled
        self.report.record(
            S,
            f"ICMP to {self.args.public_resolver} (recorded only: whether it passes depends on the k3s version)",
            NOTE,
            f"offline {settled_outcomes(off_rounds, 'icmp_public', settled)}; "
            f"control {settled_outcomes(ctl_rounds, 'icmp_public', settled)}",
        )

    # -- 5. evidence --------------------------------------------------------
    def audit_calls(self, job_id: str) -> list[dict]:
        entries: list[Any] = []
        for page in range(1, 6):
            status, body = self.call(
                self.admin or "",
                "GET",
                f"/api/jobs/{job_id}/audit?pageSize=200&order=asc&kinds=tool&page={page}",
            )
            if status != 200 or not isinstance(body, dict):
                raise GateError(f"the audit of {job_id} answered {status}")
            entries += body.get("entries") or []
            if not body.get("hasMore"):
                break
        return audit_tool_calls(entries)

    def expected_networks(self) -> dict[str, tuple[str, str]]:
        """Each run's network and the source its read must name."""
        _token, choice, control_tier = self.control()
        return {
            "J1": ("no-internet", "project"),
            "J2": ("no-internet", "job"),
            "C": (control_tier, "installation" if choice is None else "job"),
            "S1": ("no-internet", "session"),
            "S0": (control_tier, "installation" if choice is None else "session"),
        }

    def evidence(self) -> None:
        S = "evidence"
        self.wait_jobs(["J1", "J2", "C"])
        expected = self.expected_networks()
        for label, (tier, source) in expected.items():
            if label in self.jobs:
                path = f"/api/jobs/{self.jobs[label]}"
                token = self.admin or ""
            elif label in self.sessions:
                path = f"/api/persistent/threads/{self.sessions[label]['id']}"
                token = self.sessions[label]["token"]
            else:
                continue
            _status, read = self.call(token, "GET", path)
            read = read if isinstance(read, dict) else {}
            route = (
                "/api/jobs/{id}"
                if label in self.jobs
                else "/api/persistent/threads/{id}"
            )
            self.report.check(
                S,
                f"GET {route} of {label} returns {tier} from {source}",
                read.get("network_tier") == tier
                and read.get("network_tier_source") == source,
                f"{read.get('network_tier')} from {read.get('network_tier_source')}",
            )

        host = (https_target(self.args.public_url) or ("example.org",))[0]
        if "J2" in self.jobs:
            calls = self.audit_calls(self.jobs["J2"])
            status, detail = web_search_refusal(calls)
            self.report.record(
                S,
                f"J2's audit shows web_search as a failed call with {REFUSAL_TEXT!r}",
                status,
                detail,
            )
            status, detail = curl_verdict(shell_curl_results(calls, host), online=False)
            self.report.record(
                S, f"J2's shell cannot reach {self.args.public_url}", status, detail
            )
        if "C" in self.jobs:
            calls = self.audit_calls(self.jobs["C"])
            status, detail = curl_verdict(shell_curl_results(calls, host), online=True)
            self.report.record(
                S,
                f"the control job C's shell reaches {self.args.public_url}",
                status,
                detail,
            )

        for label, (tier, _source) in expected.items():
            work_id = self.work_id(label)
            if not work_id:
                continue
            public = self.public(tier)
            value = self.frozen_network(work_id)
            self.report.check(
                S,
                f"srw_execution_specs.resolved of {label} holds network {{tier: {tier}, public_internet: {str(public).lower()}}}",
                frozen_network_ok(value, tier, public),
                json.dumps(value),
            )
            table = "threads" if label.startswith("S") else "jobs"
            column = self.psql(
                f"SELECT coalesce(network_tier, '<null>') FROM {table} WHERE id = {sql_literal(work_id)}"
            )
            labels = sorted(
                {pod_facts(p)["tier"] for p in (self.pods.get(work_id) or {}).values()}
                - {None}
            )
            if not labels:
                self.report.record(
                    S,
                    f"{table}.network_tier of {label} and its workspace pod's label agree",
                    INCONCLUSIVE,
                    f"column {column}; no workspace pod of {label} was seen",
                )
                continue
            self.report.check(
                S,
                f"{table}.network_tier of {label} and its workspace pod's label agree",
                labels == [column] == [tier],
                f"column {column}; pod label(s) {', '.join(labels)}",
            )

    # -- 6. the start-up check ----------------------------------------------
    GATE_ROWS = (
        f"live workspace pods run canary-wait first and it passed {HALF}",
        "a pod whose policy allows all egress fails canary-wait with exit 1 and never starts its workspace",
        "a pod whose start-up probe has no endpoint fails canary-wait with exit 3 and never starts its workspace",
        "the window: no gated no-internet start reaches the public address or the node; ungated controls do",
        "the start time the check adds, per network",
        f"a job whose workspace policy is not enforced is not started and records {UNENFORCED_REASON} {HALF}",
    )

    def startup_gate(self) -> None:
        S = "gate"
        if self.gate is None:
            for title in self.GATE_ROWS:
                self.report.record(
                    S,
                    title,
                    SKIP,
                    "the start-up check is off (WORKSPACE_STARTUP_GATE is empty)",
                )
            return
        status, detail = live_gate_verdict([pod_facts(p) for p in self.run_pods()])
        self.report.record(S, self.GATE_ROWS[0], status, detail)
        gated = [p for p in self.run_pods() if pod_facts(p)["first_init"] == CANARY]
        self.section(S, self.scratch_gate)
        if not gated:
            self.report.record(
                S,
                self.GATE_ROWS[5],
                SKIP,
                "no live workspace pod runs canary-wait: the orchestrator half of the start-up check is not deployed",
            )
        elif "U" not in self.people or "P_on" not in self.projects:
            self.report.record(
                S, self.GATE_ROWS[5], SKIP, "the fixtures were not created"
            )
        else:
            self.section(S, self.unenforced_job)

    def live_canary(self) -> tuple[dict | None, str]:
        """The init container the orchestrator put first into a run's pod."""
        for pod in self.run_pods():
            init = (pod.get("spec") or {}).get("initContainers") or []
            if init and init[0].get("name") == CANARY:
                copied = copy.deepcopy(init[0])
                copied.pop("volumeMounts", None)
                return copied, f"copied from {pod['metadata']['name']}"
        return None, ""

    def scratch_gate(self) -> None:
        S = "gate"
        assert self.gate is not None
        if not self.gate_ip:
            raise GateError("the start-up probe's Service has no address")
        self.ensure_scratch()
        init, source = self.live_canary()
        if init is None:
            init = canary_from_gate(self.gate, self.gate_ip)
            source = "built from WORKSPACE_STARTUP_GATE"
        policies = [
            scratch_policy(policy, self.scratch, self.args.namespace, self.gate_id)
            for tier, policy in self.policies.items()
            if tier in TIERS
        ]
        policies.append(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {
                    "name": f"{self.gate_id}-fallback-deny",
                    "namespace": self.scratch,
                    "labels": {GATE_LABEL: self.gate_id},
                },
                "spec": {
                    "podSelector": {"matchLabels": dict(WORKSPACE_COMPONENT)},
                    "policyTypes": ["Ingress", "Egress"],
                },
            }
        )
        # What a cluster without enforcement amounts to for one pod: an
        # egress rule that allows everything, so the deny port answers.
        policies.append(
            {
                "apiVersion": "networking.k8s.io/v1",
                "kind": "NetworkPolicy",
                "metadata": {
                    "name": f"{self.gate_id}-allow-all",
                    "namespace": self.scratch,
                    "labels": {GATE_LABEL: self.gate_id},
                },
                "spec": {
                    "podSelector": {"matchLabels": {TIER_LABEL: "unenforced"}},
                    "policyTypes": ["Egress"],
                    "egress": [{}],
                },
            }
        )
        # A probe Service with no endpoint on any node: the probe missing.
        service = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {
                "name": f"{self.gate_id}-noprobe",
                "namespace": self.scratch,
                "labels": {GATE_LABEL: self.gate_id},
            },
            "spec": {
                "type": "ClusterIP",
                "internalTrafficPolicy": "Local",
                "selector": {ROLE_LABEL: "no-such-probe"},
                "ports": [
                    {
                        "name": "allow",
                        "port": int(self.gate["allow_port"]),
                        "protocol": "TCP",
                    },
                    {
                        "name": "deny",
                        "port": int(self.gate["deny_port"]),
                        "protocol": "TCP",
                    },
                ],
            },
        }
        self.kube(
            ["apply", "-f", "-"],
            namespace=self.scratch,
            data=json.dumps(
                {"apiVersion": "v1", "kind": "List", "items": [*policies, service]}
            ),
        )
        noprobe_ip = (
            self.kube_json(
                ["get", "service", service["metadata"]["name"]], namespace=self.scratch
            ).get("spec")
            or {}
        ).get("clusterIP", "")
        if not noprobe_ip:
            raise GateError("the scratch Service without a probe got no address")
        # The policies exist well before the pods, as they do in production.
        time.sleep(10)

        targets = [
            {
                "name": "public",
                "host": self.args.public_resolver,
                "port": 443,
                "role": "deny",
            },
            {"name": "resolver", "host": "@nameserver", "port": 53, "role": "allow"},
        ]
        if self.node_ip:
            targets.insert(
                1, {"name": "node", "host": self.node_ip, "port": 6443, "role": "deny"}
            )
        window = {
            "targets": targets,
            "timeout": 0.25,
            "pause": 0.05,
            "duration": 4,
            "min_rounds": 3,
        }
        once = dict(window, duration=0, min_rounds=1)
        gate_init = init
        missing_probe = retarget(gate_init, self.gate_ip, noprobe_ip)
        if missing_probe is None:
            # The live init container names the probe another way: dial the
            # empty Service with the same image and the chart's arguments.
            missing_probe = canary_from_gate(
                dict(self.gate, image=gate_init.get("image") or self.gate["image"]),
                noprobe_ip,
            )
        specs = [
            self.scratch_pod(
                "unenforced", "unenforced", gate_init, once, tier="unenforced"
            ),
            self.scratch_pod("noprobe", "noprobe", missing_probe, once),
        ]
        specs += [
            self.scratch_pod(f"ctl-{n:02d}", "control", None, window)
            for n in range(1, self.args.window_controls + 1)
        ]
        specs += [
            self.scratch_pod(f"win-{n:02d}", "window", gate_init, window)
            for n in range(1, self.args.window_starts + 1)
        ]
        other_tiers = [t for t in self.rendered if t != "no-internet"]
        specs += [
            self.scratch_pod(f"time-{tier}-{n}", "timing", gate_init, once, tier=tier)
            for tier in other_tiers
            for n in range(1, self.args.timing_starts + 1)
        ]
        timeout = int(self.gate["timeout_seconds"]) + 150
        results = self.run_scratch_pods(specs, timeout=timeout)

        for name, row, code in (("unenforced", 1, 1), ("noprobe", 2, 3)):
            pod, log = results.get(name, (None, ""))
            if pod is None:
                self.report.record(
                    S, self.GATE_ROWS[row], FAIL, f"the {name} pod is gone ({source})"
                )
                continue
            exit_code, reason = gate_failure(pod)
            never = workspace_never_started(pod) and "STARTED" not in log
            phase = (pod.get("status") or {}).get("phase")
            self.report.check(
                S,
                self.GATE_ROWS[row],
                exit_code == code and never and phase == "Failed",
                f"phase {phase}, canary-wait exit {exit_code} ({reason}), workspace "
                f"{'never started' if never else 'STARTED'}; init {source}",
            )

        gated = [
            (n, parse_summary(log))
            for n, (pod, log) in results.items()
            if n.startswith("win-")
        ]
        controls = [
            (n, parse_summary(log))
            for n, (pod, log) in results.items()
            if n.startswith("ctl-")
        ]
        status, detail = window_verdict(gated, controls)
        self.report.record(S, self.GATE_ROWS[3], status, f"{detail}; init {source}")

        per_tier = {"no-internet": [n for n in results if n.startswith("win-")]}
        for tier in other_tiers:
            per_tier[tier] = [n for n in results if n.startswith(f"time-{tier}-")]
        ungated = [
            start_delay(results[n][0])
            for n in results
            if n.startswith("ctl-") and results[n][0]
        ]
        parts, missing = [], []
        for tier, names in per_tier.items():
            delays = [
                start_delay(results[n][0]) if results[n][0] else None for n in names
            ]
            missing += [n for n, d in zip(names, delays) if d is None]
            canary = [
                pod_facts(results[n][0])["canary_seconds"]
                for n in names
                if results[n][0]
                and pod_facts(results[n][0])["canary_seconds"] is not None
            ]
            canary_text = (
                f"; canary-wait median {statistics.median(canary):.0f} s"
                if canary
                else ""
            )
            parts.append(f"{tier}: {timing_summary(delays, ungated)}{canary_text}")
        live = [
            pod_facts(p)
            for p in self.run_pods()
            if pod_facts(p)["canary_seconds"] is not None
        ]
        if live:
            parts.append(
                "live: "
                + ", ".join(
                    f"{f['name']} ({f['tier']}) {f['canary_seconds']:.0f} s"
                    for f in live
                )
            )
        self.report.check(
            S,
            self.GATE_ROWS[4],
            not missing,
            (
                "; ".join(parts)
                + (f"; never started: {', '.join(missing[:4])}" if missing else "")
            )
            + " (1 s resolution)",
        )

    def unenforced_job(self) -> None:
        S = "gate"
        assert self.gate is not None
        U = self.people["U"]["token"]
        status, job = self.create_job(
            "J4", U, self.projects["P_on"], network_tier="no-internet"
        )
        if status != 200 or "J4" not in self.jobs:
            self.report.record(
                S,
                self.GATE_ROWS[5],
                FAIL,
                f"J4 was not admitted: {status} {detail_text(job)[:200]}",
            )
            return
        job_id = self.jobs["J4"]
        name = f"{self.gate_id}-unenforced"
        policy = {
            "apiVersion": "networking.k8s.io/v1",
            "kind": "NetworkPolicy",
            "metadata": {
                "name": name,
                "namespace": self.args.namespace,
                "labels": {GATE_LABEL: self.gate_id},
            },
            "spec": {
                "podSelector": {"matchLabels": {"srw/job-id": job_id}},
                "policyTypes": ["Egress"],
                "egress": [{}],
            },
        }
        self.release_policies.append(name)
        try:
            self.kube(["apply", "-f", "-"], data=json.dumps(policy))
            deadline = time.monotonic() + int(self.gate["timeout_seconds"]) + 240
            reasons: list[str] = []
            read: Any = {}
            while time.monotonic() < deadline:
                self.observe_pods()
                reasons = self.startup_reasons(job_id)
                _s, read = self.call(self.admin or "", "GET", f"/api/jobs/{job_id}")
                passed = [
                    p
                    for p in (self.pods.get(job_id) or {}).values()
                    if pod_facts(p)["canary_exit"] == 0
                ]
                if (
                    UNENFORCED_REASON in reasons
                    or UNENFORCED_REASON in json.dumps(read)
                    or passed
                ):
                    break
                time.sleep(5)
            pods = list((self.pods.get(job_id) or {}).values())
            facts = [pod_facts(p) for p in pods]
            if any(f["canary_exit"] == 0 for f in facts):
                self.report.record(
                    S,
                    self.GATE_ROWS[5],
                    INCONCLUSIVE,
                    "the allow-all policy arrived after canary-wait had passed: "
                    + ", ".join(str(f["name"]) for f in facts),
                )
                return
            recorded = UNENFORCED_REASON in reasons or UNENFORCED_REASON in json.dumps(
                read
            )
            never = bool(pods) and all(workspace_never_started(p) for p in pods)
            self.report.check(
                S,
                self.GATE_ROWS[5],
                recorded and never,
                f"reasons {reasons or 'none'}; pods "
                + (
                    ", ".join(f"{f['name']} exit {f['canary_exit']}" for f in facts)
                    or "none seen"
                )
                + f"; workspace {'never started' if never else 'started or not seen'}",
            )
        finally:
            self.drop_job(job_id)
            rc, _out, _err = self.kube_rc(
                ["delete", "networkpolicy", name, "--ignore-not-found"]
            )
            if rc == 0:
                self.release_policies.remove(name)

    # -- 7. cleanup ---------------------------------------------------------
    def cleanup(self) -> list[str]:
        problems: list[str] = []

        def step(label: str, action: Callable[[], Any]) -> None:
            try:
                if action() is False:
                    problems.append(label)
            except Exception as exc:
                problems.append(
                    f"{label} ({type(exc).__name__}: {self.report.scrub(exc)})"[:300]
                )

        # Nothing of this run may stay open in the release namespace.
        step(
            "delete this run's NetworkPolicies in the release namespace",
            lambda: self.kube_rc(
                [
                    "delete",
                    "networkpolicy",
                    "-l",
                    f"{GATE_LABEL}={self.gate_id}",
                    "--ignore-not-found",
                ]
            )[0]
            == 0,
        )
        if self.scratch_created:
            step(
                f"delete the scratch namespace {self.scratch}",
                lambda: self.kube_rc(
                    [
                        "delete",
                        "namespace",
                        self.scratch,
                        "--ignore-not-found",
                        "--wait=true",
                        "--timeout=180s",
                    ],
                    namespace="",
                    timeout=240,
                )[0]
                == 0,
            )
        if self.admin:
            for job_id in [*self.jobs.values(), *self.extra_jobs]:
                step(
                    f"delete job {job_id}", lambda job_id=job_id: self.drop_job(job_id)
                )
            for label, session in self.sessions.items():
                step(
                    f"delete session {label}",
                    lambda session=session: self.call(
                        self.admin or "",
                        "DELETE",
                        f"/api/persistent/threads/{session['id']}?force=true&permanent=true",
                    )[0]
                    in (200, 202, 204, 404),
                )
            for tag, project in self.projects.items():
                step(
                    f"delete project {tag}",
                    lambda tag=tag, project=project: self.delete_project(tag, project),
                )
        statements = [
            f"UPDATE projects SET status = 'archived' WHERE id = {sql_literal(p)} AND status <> 'archived';"
            for p in self.projects.values()
        ]
        statements += [
            f"UPDATE auth_tokens SET revoked_at = now() WHERE name LIKE {sql_literal(self.gate_id + '-%')} AND revoked_at IS NULL;",
            f"UPDATE users SET is_approved = false WHERE email LIKE {sql_literal(self.gate_id + '-%@example.invalid')};",
        ]
        if self.people:
            step(
                "revoke the tokens and suspend the users",
                lambda: self.psql("\n".join(statements) + "\n") is not None,
            )
        for problem in problems:
            print(f"cleanup: {problem} failed", flush=True)
        return problems

    def delete_project(self, tag: str, project: str) -> bool:
        """A refused delete (a user's default project, a job not gone yet) is
        archived by the cleanup's SQL and listed as left, not a failure."""
        status, _body = self.call(
            self.admin or "", "DELETE", f"/api/projects/{project}"
        )
        if status not in (200, 202, 204, 404):
            self.archived.append(
                f"project {tag} {project} (archived; delete answered {status})"
            )
        return True

    def residue(self) -> list[str]:
        left = []
        out = self.kube(
            ["get", "networkpolicy", "-l", f"{GATE_LABEL}={self.gate_id}", "-o", "name"]
        ).strip()
        if out:
            left.append(f"release-namespace policies: {out}")
        if self.scratch_created:
            rc, out, _err = self.kube_rc(
                ["get", "namespace", self.scratch, "-o", "name"], namespace=""
            )
            if rc == 0 and out.strip():
                left.append(f"namespace {self.scratch}")
        owners = [("srw/job-id", j) for j in [*self.jobs.values(), *self.extra_jobs]]
        owners += [("srw/thread-id", s["id"]) for s in self.sessions.values()]
        deadline = time.monotonic() + 180
        remaining = list(owners)
        while remaining and time.monotonic() < deadline:
            remaining = [
                (key, owner)
                for key, owner in remaining
                if self.kube(
                    ["get", "pods", "-l", f"{key}={owner}", "-o", "name"]
                ).strip()
            ]
            if remaining:
                time.sleep(10)
        left += [f"pods {key}={owner}" for key, owner in remaining]
        if self.people:
            titled = self.psql(
                f"SELECT count(*) FROM threads WHERE position({sql_literal(self.gate_id)} in coalesce(title, '')) > 0"
            )
            if titled not in ("", "0"):
                left.append(f"{titled} sessions titled with the gate id")
            tokens = self.psql(
                f"SELECT count(*) FROM auth_tokens WHERE name LIKE {sql_literal(self.gate_id + '-%')} AND revoked_at IS NULL"
            )
            if tokens not in ("", "0"):
                left.append(f"{tokens} live tokens")
        return left

    # -- the run ------------------------------------------------------------
    def run(self) -> int:
        print(f"gate {self.gate_id}", flush=True)
        try:
            self.preflight()
        except SafetyError as exc:
            # Nothing was created; nothing may be touched on that cluster.
            print(f"refused: {exc}", file=sys.stderr)
            self.write_ledger()
            return 2
        try:
            if self.section("admission", self.setup):
                self.section("admission", self.admission)
                # Each of these reports what it could not see; none needs the
                # one before it to have passed.
                self.section("runs", self.runs)
                self.section("probes", self.probes)
                self.section("evidence", self.evidence)
            else:
                self.report.record(
                    "runs",
                    "jobs, sessions, probes and evidence",
                    SKIP,
                    "the fixtures were not created",
                )
            self.section("gate", self.startup_gate)
        finally:
            if self.args.keep:
                self.left = [
                    f"kept (--keep): jobs {self.jobs}, sessions "
                    f"{ {k: v['id'] for k, v in self.sessions.items()} }, projects {self.projects}, "
                    f"namespace {self.scratch if self.scratch_created else 'none'}"
                ]
            else:
                problems = self.cleanup()
                try:
                    residue = self.residue()
                except Exception as exc:
                    residue = [f"residue check failed: {type(exc).__name__}: {exc}"]
                self.left = (
                    residue
                    + self.archived
                    + ([f"user {self.gate_id}-u (suspended)"] if self.people else [])
                )
                self.report.check(
                    "cleanup",
                    "nothing this run created is left",
                    not problems and not residue,
                    "; ".join([*problems, *residue])
                    or "users suspended, tokens revoked",
                )
            self.write_ledger()
        print(f"{self.gate_id}: {self.report.summary()}", flush=True)
        return 1 if self.report.failed else 0

    def ledger_path(self) -> Path:
        if self.args.ledger:
            return Path(self.args.ledger)
        base = Path(
            os.environ.get("SRW_GATE_EVIDENCE_DIR")
            or Path(tempfile.gettempdir()) / "srw-gates"
        )
        return base / "network-tiers" / f"{self.gate_id}.md"

    def write_ledger(self) -> None:
        meta = {
            "commit": checkout_commit(),
            "command": " ".join(
                ["scripts/k3d-network-tiers-gate.py", *getattr(self.args, "argv", [])]
            ),
            "model": self.args.model,
            "context": f"{self.args.context}/{self.args.namespace}",
            "started": self.started,
            "finished": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "left": self.left,
        }
        path = self.ledger_path()
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(ledger_markdown(self.report, meta))
        print(f"ledger: {path}", flush=True)


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=__doc__.split("\n\n")[0],
        epilog="Run without --run to see the plan.",
    )
    p.add_argument("--run", action="store_true")
    p.add_argument("--confirm", default="")
    p.add_argument("--context", default=LOCAL_CONTEXT)
    p.add_argument("--namespace", default=LOCAL_NAMESPACE)
    p.add_argument("--admin-user", default="test")
    p.add_argument("--admin-password", default="srw-k3d-dev-test")
    p.add_argument("--gate-id", default="")
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--public-url", default="https://example.org")
    p.add_argument("--public-ssh", default="github.com:22")
    p.add_argument("--public-resolver", default="1.1.1.1")
    p.add_argument("--cluster-service", default="srw-gitea:3000")
    p.add_argument(
        "--extra-egress-url",
        default="https://cloud.localhost/",
        help="what the extraEgress rule opens (k3d: Traefik); empty skips the probe",
    )
    p.add_argument(
        "--window-starts", type=int, default=20, help="gated starts, 1 to 60"
    )
    p.add_argument(
        "--window-controls", type=int, default=3, help="ungated starts, 1 to 10"
    )
    p.add_argument(
        "--timing-starts", type=int, default=3, help="per other network, 0 to 10"
    )
    p.add_argument("--batch", type=int, default=5, help="scratch pods started together")
    p.add_argument("--probe-rounds", type=int, default=4)
    p.add_argument(
        "--probe-settled", type=int, default=2, help="the last rounds that decide"
    )
    p.add_argument(
        "--run-timeout", type=int, default=900, help="seconds for jobs and session pods"
    )
    p.add_argument("--ledger", default="", help="the Markdown ledger's path")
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
        return "--gate-id looks like ntg-<8 hex digits>"
    if not _MODEL.match(args.model):
        return "--model is malformed"
    if not re.fullmatch(r"[a-z][a-z0-9._-]{0,63}", args.admin_user):
        return "--admin-user is malformed"
    if https_target(args.public_url) is None:
        return "--public-url must be an https URL"
    if args.extra_egress_url and https_target(args.extra_egress_url) is None:
        return "--extra-egress-url must be an https URL or empty"
    if host_port(args.public_ssh) is None:
        return "--public-ssh must be HOST:PORT"
    if host_port(args.cluster_service) is None:
        return "--cluster-service must be HOST:PORT"
    if not _IPV4.match(args.public_resolver):
        return "--public-resolver must be an IPv4 address"
    if not 1 <= args.window_starts <= 60:
        return "--window-starts must be 1 to 60"
    if not 1 <= args.window_controls <= 10:
        return "--window-controls must be 1 to 10"
    if not 0 <= args.timing_starts <= 10:
        return "--timing-starts must be 0 to 10"
    if not 1 <= args.batch <= 20:
        return "--batch must be 1 to 20"
    if not 2 <= args.probe_rounds <= 10:
        return "--probe-rounds must be 2 to 10"
    if not 1 <= args.probe_settled <= args.probe_rounds:
        return "--probe-settled must be 1 to --probe-rounds"
    if not 120 <= args.run_timeout <= 3600:
        return "--run-timeout must be 120 to 3600 seconds"
    return None


def plan(args: argparse.Namespace) -> str:
    base = os.environ.get("SRW_GATE_EVIDENCE_DIR") or str(
        Path(tempfile.gettempdir()) / "srw-gates"
    )
    return PLAN.format(
        confirm=LOCAL_CONFIRMATION,
        context=args.context,
        model=args.model,
        public=args.public_url,
        settled_pod=SETTLED_POD_SECONDS,
        rounds=args.probe_rounds,
        settled=args.probe_settled,
        cluster_service=args.cluster_service,
        refusal=REFUSAL_TEXT,
        half=HALF,
        window=args.window_starts,
        controls=args.window_controls,
        unenforced=UNENFORCED_REASON,
        ledger=args.ledger or f"{base}/network-tiers/<gate id>.md",
    ) + NEEDS.format(model=args.model)


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(plan(args))
        return 0
    args.argv = [
        "<redacted>" if index and argv[index - 1] == "--admin-password" else value
        for index, value in enumerate(argv)
    ]
    return Gate(args).run()


if __name__ == "__main__":
    sys.exit(main())
