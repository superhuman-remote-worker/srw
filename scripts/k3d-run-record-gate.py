#!/usr/bin/env python3
"""Local k3d gate for the job run record (``GET /api/jobs/{id}/run-record``).

Design: knowledge-base/knowledge/features/job_run_record.md, § Verification
plan (A1 to A10 and the teardown). Template: scripts/k3d-network-tiers-gate.py
(the same safety envelope: plan by default, ``--run --confirm
LOCAL-K3D-DISPOSABLE``, the exact k3d-srw/srw context, a Markdown ledger, a
non-admin made by SQL, cleanup by gate id, and a run that survives an
orchestrator restart and an expiring admin login).

The gate computes every expected value itself, from what Kubernetes reports
for the pods while the jobs run, from the audit database and from the app
database. It never imports the record builder (nor anything under ``src/``):
the RFC 8785 canonical form, the date-line mask, the digest slice and the
``imageID`` reading are written out here again, so a bug in the product's own
helpers cannot make both sides agree.

  preflight  the context is local k3d; the orchestrator has settled (Ready for
             a while, no rollout) and serves this checkout's run-record files;
             migration 0591 is applied; the override switch, the echo driver's
             hosting and the model are read
  setup      a project P (owner: the admin), a viewer M made by SQL with a
             jobs:read token, a PostgreSQL connector (agent process; fake
             password and ``?token=`` in its URL), an echo connector
             (srw.echo-service/v1, service plane), a gate-only model endpoint
             whose URL carries userinfo and ``?token=`` and a catalog model on
             it, and (switch on) one guardrails override row with a marker
  runs       job PIN (pinned, both connectors, a caller header), job SL
             (stateless), job EP (stateless, its summarization slot on the
             gate endpoint); the pods' imageIDs, the queue's lease holder and
             the echo lease's digest are read while they run
  document   each record's digest by byte slice, its canonical form, every
             text against its key, the ETag
  software   A1: agent, executor and workspace digests against the pods'
             imageIDs; release, revision and orchestrator digest
  connectors A2: the names the agent saw against the first model call; the
             echo driver digest against its lease and its pod
  inputs     A3: the first main call's hashes; A7: no override marker, the
             snapshot path
  readers    A9: admin and viewer bytes identical, no seeded secret, the
             caller header hashed, the model route on the gate endpoint;
             the project's bulk export carries the same record
  surfaces   A10: API, ``srw record job/<id> --file``, the Cockpit download
  history    A8: a job from before the migration; A5: connector edit and
             delete change nothing
  audit      A6: the gate's own audit rows deleted; with --audit-outage the
             audit store scaled to 0 (503) and back
  builds     A4 (unless --skip-two-builds): a stateless and a pinned job
             paused, the agent image rebuilt BY HAND, resumed; two starts, two
             imageIDs
  cleanup    jobs, connectors, model and endpoint, override row, project;
             the token deleted, the user suspended; the audit store restored

A failed check does not stop the later independent ones. Every result is a
ledger row, printed as it happens and written as Markdown at the end. Exit 0
only when no check failed or was inconclusive; 2 refuses a run outside the
local disposable boundary.

Without ``--run --confirm LOCAL-K3D-DISPOSABLE`` it prints the plan and
touches nothing. Run it from the repository root with the venv that has
Playwright:

    .venv/bin/python scripts/k3d-run-record-gate.py --run \\
        --confirm LOCAL-K3D-DISPOSABLE

``--cleanup-only --gate-id <id> --confirm LOCAL-K3D-DISPOSABLE`` removes what
an earlier run left behind, found by its gate id, and creates nothing.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import secrets
import shutil
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[1]
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
LOCAL_CONTEXT = "k3d-srw"
LOCAL_NAMESPACE = "srw"
BASE_URL = "https://localhost"
#: k3d checks run on the local router model, never a paid one by default.
DEFAULT_MODEL = "DeepSeek-V4.1-Flash"
_GATE_ID = re.compile(r"^rrg-[0-9a-f]{8}$")
_MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,199}$")
_HOST = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9.-]{0,251}[A-Za-z0-9])?$")
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
#: The addresses a local k3d API server is published on.
LOCAL_API_HOSTS = frozenset(
    {"0.0.0.0", "127.0.0.1", "localhost", "::1", "host.docker.internal"}
)
#: The viewer reads only: the record routes need jobs:read (the bulk route's
#: sessions would need chat:read).
READER_SCOPES = ("jobs:read", "chat:read")

ORCHESTRATOR = "deploy/srw-orchestrator"
ORCHESTRATOR_DEPLOYMENT = "srw-orchestrator"
ORCHESTRATOR_SELECTOR = "app.kubernetes.io/component=orchestrator"
ORCHESTRATOR_CONTAINER = "orchestrator"
POSTGRES_POD = "srw-postgres-0"
AUDIT_POD = "srw-auditdb-0"
AUDIT_CONTAINER = "auditdb"
AUDIT_STATEFULSET = "srw-auditdb"
#: Annotation on the audit StatefulSet while the outage check holds it at 0:
#: ``<gate id>:<replicas before>``, so a later --cleanup-only can restore it.
AUDIT_HOLD_ANNOTATION = "srw.io/run-record-gate-hold"
EXECUTOR_LABEL = "srw-agent-stateless"
EXECUTOR_CONTAINER = "agent"
AGENT_PODS_SELECTOR = "app in (srw-agent,srw-agent-stateless)"
WORKSPACE_SELECTOR = "srw.io/component=agent-workspace"
CONFIG_MAP = "srw-config"
OVERRIDE_SWITCH = "CONFIG_DB_OVERRIDES_ENABLED"
MIGRATION = "0591_run_record_starts.sql"
ECHO_TYPE = "echo_service"
ECHO_DRIVER = "srw.echo-service/v1"
#: What the orchestrator says on a Tilt build (``installation.server_version``).
TILT_RELEASE = "development"
TILT_REVISION = "unavailable"
#: Seconds the orchestrator pod must have been Ready before the run starts.
SETTLE_SECONDS = 120
#: A4: how long the gate waits for Tilt's rebuild to replace the orchestrator.
BOUNCE_GRACE_SECONDS = 240
#: Seconds before its expiry that the admin's login is renewed.
TOKEN_MARGIN_SECONDS = 180

#: The run record's document (job_run_record.md § 5).
FORMAT = "srw/run-record-v1"
TEXT_THRESHOLD = 1024
TEXT_KEY = "$text"
MAX_SAFE_INTEGER = 2**53 - 1
DATE_PREFIX = "Current date:"
DATE_MASK = "Current date: <date>"
EARLIER_UNKNOWN = "unknown"
#: ``not_recorded`` entries that come only from the model inputs.
MODEL_INPUT_WHATS = frozenset(
    {"model_inputs", "tool_schemas", "wire_parameters", "audit_receipts"}
)
NO_ROWS = "no_rows"

FINAL_JOB_STATUSES = ("completed", "failed", "pending_review", "cancelled")
DONE_JOB_STATUSES = ("completed", "pending_review")
SHORT_TASK = "Reply with the single word READY and finish. Do not use any tools."
#: A4: long enough to be paused after its first start.
LONG_TASK = (
    "This is a timing check. In your shell run exactly `sleep 40`, then run "
    "exactly `sleep 40` again, then run exactly `sleep 40` a third time. Then "
    "reply DONE and finish the job. Do nothing else."
)
#: Tools the override row names: when a tool is listed, its description
#: gets the marker (``guardrails._replace_examples_block`` appends a block
#: when the tool has none), so any of them bound would show it.
OVERRIDE_TOOLS = (
    "job_complete",
    "read_file",
    "write_file",
    "edit_file",
    "list_files",
    "list_directory",
    "run_command",
    "shell_execute",
    "search_files",
    "sql_query",
)
CALLER_HEADER = "X-Srw-Gate-Probe"

#: The files whose bytes the orchestrator and agent pods must serve.
ORCHESTRATOR_FILES = (
    "src/orchestrator/routers/run_records.py",
    "src/orchestrator/services/run_record.py",
    "src/orchestrator/services/run_record_starts.py",
    "src/orchestrator/services/run_record_capture.py",
    "src/orchestrator/services/run_record_scrub.py",
    "src/orchestrator/services/connector_delivery_facts.py",
    "src/orchestrator/services/orchestrator_identity.py",
    "src/orchestrator/services/pod_image_observations.py",
    "src/orchestrator/database/audit_store.py",
    "src/shared/image_identity.py",
)
AGENT_FILES = (
    "src/shared/run_record_executor_identity.py",
    "src/agent/api/orchestrator_client.py",
)

PASS, FAIL, INCONCLUSIVE, SKIP, NOTE = "PASS", "FAIL", "INCONCLUSIVE", "SKIP", "NOTE"
FAILING = (FAIL, INCONCLUSIVE)
SECTIONS = (
    "preflight",
    "setup",
    "runs",
    "document",
    "software",
    "connectors",
    "inputs",
    "readers",
    "surfaces",
    "history",
    "audit",
    "builds",
    "cleanup",
)
#: Sections whose rows a replaced orchestrator pod does not excuse.
UNDISTURBED_SECTIONS = ("preflight", "cleanup")

PLAN = """\
Run-record gate (local k3d only). With --run --confirm {confirm} it will:
  1. preflight: refuse unless the context {context} talks to a local k3d API
     server and every node is k3d-srw-*; wait until the orchestrator has been
     Ready for {settle} s with no rollout and record its pods and imageIDs;
     the orchestrator (and running agent pods) serve this checkout's
     run-record files; migration {migration} is applied (its applied_at is
     the line for A8); /api/version; {switch} on the agent pods; the echo
     driver's hosting; {model} in the catalog.
  2. setup: a project P owned by the admin; a viewer M (user, default
     project, membership, a jobs:read token) by SQL; as the admin a
     PostgreSQL connector (agent process) whose URL carries a fake password
     and ?token=, and an echo connector ({echo_driver}, fake secret, egress
     {echo}); a gate-only model endpoint whose URL carries userinfo and
     ?token= (fake key) with a catalog model on it; with the switch on, one
     guardrails override row whose tool examples carry a marker.
  3. runs on {model}, one at a time, each after the one before has its
     workspace: PIN (pinned, both connectors, the caller header
     {header}), SL (stateless), EP (stateless, llm.summarization on the gate
     model). While they run: every agent, executor and workspace pod's
     imageIDs (init containers too), the run queue's lease holder, the echo
     lease's digest and its driver pod.
  4. document (PIN, SL, EP): sha256 of the bytes between the fixed prefix and
     the last ,"texts": equals the digest and the ETag; the record and the
     envelope are RFC 8785 bytes; every text hashes to its key and every
     $text reference has its body.
  5. software (A1): each start's agent / executor and workspace image
     entries equal the pods' imageIDs (raw and normalised); the executor is
     the queue's lease holder; release and revision equal /api/version
     (development / unavailable on Tilt: noted, not a failure); the
     orchestrator digest of the starts and of rendered_by equals its pod's.
  6. connectors (A2, PIN): each connector's name_seen is in the first main
     call's system message or tools; the echo driver's digest equals its
     lease's image_digest and its pod's imageID (a service-plane driver: the
     lease is the source, connector_bind_time_bindings is for registered
     image drivers).
  7. inputs: A3 (PIN, SL): the lowest-id non-rejected main llm_requests row,
     first "Current date:" line masked, sha256 of the system message and of
     the RFC 8785 text of request.tools equal a main variant's values. A7
     (switch on): no marker in that row's tools or system message, and every
     start says delivery_path snapshot.
  8. readers (A9): PIN and EP as the admin and as viewer M: identical bytes,
     none of the seeded secrets, the caller header kept by name with its
     value as sha256:<hex>, EP's llm.summarization routed through the gate
     endpoint; the project's bulk export (as M) carries each record line
     with the same digest and bytes, and its texts hash to their keys.
  9. surfaces (A10, PIN): the API bytes, `srw record job/<id> --file` (as M,
     {cli_server}) and {cockpit}: equal sha256.
 10. history: A8, a job created before {migration} was applied (picked, or
     made by SQL and tagged): served, coverage.earlier_starts unknown. A5:
     the PIN connectors are edited, then deleted: the record's bytes never
     change.
 11. audit: A6 deletes SL's own llm_requests and agent_audit rows:
     model_inputs null, not_recorded names no_rows, every other section the
     same. {outage}
 12. builds: {builds}
 13. cleanup, also after a failed check, with a fresh admin login: jobs,
     connectors, model and endpoint, the override row, the project; M's
     token deleted, M suspended (no route deletes a user); the audit store
     restored if it was scaled. Then a residue check.
The orchestrator pod is compared with the recorded one before the audit,
builds and cleanup steps; when it was replaced outside A4 the rows that
failed after that are inconclusive and the ledger says so.
Writes the ledger to {ledger}.
Exit 0 only when no check failed or was inconclusive.

--cleanup-only --gate-id <id> --confirm {confirm} finds what an earlier run
left (user, token, project, jobs, connectors, model, endpoint, override row,
an audit store it held at 0) by the gate id, removes it, and creates nothing.
"""

OUTAGE_ON = """With --audit-outage (the owner's go): the audit StatefulSet
     {statefulset} is scaled to 0 for the whole cluster (annotated with the
     gate id and its replica count), the record route must answer 503, then
     it is scaled back in a finally and the same bytes are served again."""
OUTAGE_OFF = "The audit outage (--audit-outage) is not part of this run."
BUILDS_ON = """A4: a stateless job B_SL and a pinned job B_PIN start a long
     task and are paused after their first start. Then the gate PRINTS A
     PROMPT and waits up to {timeout} s: change a byte in a src/agent/ file
     by hand so that Tilt rebuilds the agent image (identical bytes give the
     same digest). Once every stateless executor runs another imageID, the
     orchestrator is recorded again, B_SL is resumed; the idle
     srw-agent-j-* pods on the old image are deleted, B_PIN is resumed. Each
     record has two starts whose imageIDs differ: old, then new."""
BUILDS_OFF = "A4 is skipped (--skip-two-builds): it needs a rebuild by hand."

NEEDS = """\
Needs before --run:
  - local k3d (context k3d-srw) running this checkout under Tilt: the
    orchestrator and agent images built from it (the preflight compares the
    files byte for byte), migration {migration} applied;
  - the stateless lane on, the echo driver's hosting on (the k3d profile of
    deployment/values-local.yaml.example) or the echo rows are skipped;
  - the k3d admin login (test, or --admin-user/--admin-password), {model} in
    the model catalog, `go` (or --cli-binary) for the CLI, and Playwright's
    Chromium in this interpreter for the Cockpit (or --skip-cockpit);
  - nothing else editing files that Tilt deploys while the gate runs, except
    the one edit A4 asks for: a replaced orchestrator pod makes the run
    inconclusive.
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


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def text_key(text: str) -> str:
    """A text's key in ``texts``: ``sha256:`` of its UTF-8 bytes."""
    return "sha256:" + sha256_hex(text.encode("utf-8"))


# -- the date line ----------------------------------------------------------


def mask_date_line(text: str) -> tuple[str, str | None]:
    """``text`` with its FIRST line that starts with ``Current date:``
    replaced by ``Current date: <date>``, and what that line said after the
    prefix (stripped); ``(text, None)`` without such a line."""
    lines = text.split("\n")
    for index, line in enumerate(lines):
        if line.startswith(DATE_PREFIX):
            lines[index] = DATE_MASK
            return "\n".join(lines), line[len(DATE_PREFIX) :].strip()
    return text, None


def system_text(first_message: Any) -> Any:
    """The content of an archived first message when it is the system
    message (``{role: system}`` or ``{type: SystemMessage}``), else None."""
    if not isinstance(first_message, Mapping):
        return None
    if (
        first_message.get("role") != "system"
        and first_message.get("type") != "SystemMessage"
    ):
        return None
    return first_message.get("content")


# -- RFC 8785, written out again --------------------------------------------


def _jcs_number(value: float) -> str:
    """ECMAScript's Number-to-String of a finite double (RFC 8785 § 3.2.2.3)."""
    if value != value or value in (float("inf"), float("-inf")):
        raise ValueError("a non-finite number")
    if value == 0:
        return "0"
    if value < 0:
        return "-" + _jcs_number(-value)
    # repr is the shortest text that reads back as the same double, which
    # is the digit string ECMAScript uses; only the layout differs.
    _sign, digit_tuple, exponent = Decimal(repr(value)).as_tuple()
    digits = list(digit_tuple)
    assert isinstance(exponent, int)
    while len(digits) > 1 and digits[-1] == 0:
        digits.pop()
        exponent += 1
    while len(digits) > 1 and digits[0] == 0:
        digits.pop(0)
    s = "".join(str(d) for d in digits)
    k = len(s)
    n = exponent + k
    if k <= n <= 21:
        return s + "0" * (n - k)
    if 0 < n <= 21:
        return s[:n] + "." + s[n:]
    if -6 < n <= 0:
        return "0." + "0" * (-n) + s
    e = n - 1
    mantissa = s if k == 1 else s[0] + "." + s[1:]
    return f"{mantissa}e{'+' if e >= 0 else '-'}{abs(e)}"


def _jcs(value: Any) -> str:
    if value is None:
        return "null"
    if value is True:
        return "true"
    if value is False:
        return "false"
    if isinstance(value, int):
        # The record's own rule (run_record.json_value): an integer an
        # I-JSON reader cannot hold exactly is a string.
        if -MAX_SAFE_INTEGER <= value <= MAX_SAFE_INTEGER:
            return str(value)
        return json.dumps(str(value))
    if isinstance(value, float):
        return _jcs_number(value)
    if isinstance(value, str):
        return json.dumps(value, ensure_ascii=False)
    if isinstance(value, Mapping):
        keys = list(value)
        if not all(isinstance(key, str) for key in keys):
            raise TypeError("a non-string key")
        # RFC 8785 § 3.2.3: by UTF-16 code units.
        keys.sort(key=lambda key: key.encode("utf-16-be"))
        return (
            "{"
            + ",".join(
                json.dumps(key, ensure_ascii=False) + ":" + _jcs(value[key])
                for key in keys
            )
            + "}"
        )
    if isinstance(value, (list, tuple)):
        return "[" + ",".join(_jcs(item) for item in value) + "]"
    raise TypeError(f"a value of type {type(value).__name__}")


def jcs(value: Any) -> bytes:
    """The RFC 8785 bytes of a JSON value (raises on what JSON cannot hold)."""
    return _jcs(value).encode("utf-8")


def canonical_tools_text(tools: Any) -> str:
    """A tool list as the record keeps it: its RFC 8785 text."""
    return jcs(tools).decode("utf-8")


def expected_text_value(text: str) -> Any:
    """How the record shows a string: as written below 1 KiB of UTF-8, else
    ``{"$text": "sha256:<hex>", "bytes": N}``."""
    data = text.encode("utf-8")
    if len(data) < TEXT_THRESHOLD:
        return text
    return {TEXT_KEY: "sha256:" + sha256_hex(data), "bytes": len(data)}


def expected_inputs(row: Mapping[str, Any]) -> dict[str, Any]:
    """What the record's main variant must show for one ``llm_requests`` row
    (``{first, tools}`` as read): the masked system message and the tools'
    canonical text, each as the record shows a string."""
    content = system_text(row.get("first"))
    system: Any = None
    date = None
    if isinstance(content, str):
        masked, date = mask_date_line(content)
        system = expected_text_value(masked)
    elif content is not None:
        system = content
    tools = row.get("tools")
    return {
        "system": system,
        "tools": None
        if tools is None
        else expected_text_value(canonical_tools_text(tools)),
        "date": date,
    }


def short(value: Any) -> str:
    """A ledger-sized view of an expected or recorded text value."""
    if isinstance(value, Mapping) and TEXT_KEY in value:
        return f"{str(value[TEXT_KEY])[:19]}… ({value.get('bytes')} B)"
    text = (
        json.dumps(value, ensure_ascii=False) if not isinstance(value, str) else value
    )
    return (text[:60] + "…") if len(text) > 60 else text


def find_variant(main: Sequence[Any], system: Any, tools: Any) -> int | None:
    """The index of the main variant that shows exactly this system message
    and tool list, or None."""
    for index, entry in enumerate(main or ()):
        if (
            isinstance(entry, Mapping)
            and entry.get("system_message") == system
            and entry.get("tools") == tools
        ):
            return index
    return None


def tool_names(tools: Any) -> list[str]:
    """The names of an archived tool list (OpenAI ``function`` shape or flat)."""
    names = []
    for tool in tools if isinstance(tools, list) else []:
        if not isinstance(tool, Mapping):
            continue
        function = tool.get("function")
        source = function if isinstance(function, Mapping) else tool
        name = source.get("name")
        if isinstance(name, str):
            names.append(name)
    return names


# -- the envelope ------------------------------------------------------------

_ENVELOPE_HEAD = re.compile(rb'^\{"digest":"(sha256:[0-9a-f]{64})","record":')
_TEXTS_SEPARATOR = b',"texts":'
_BULK_RECORD = re.compile(
    rb'^\{"digest":"(sha256:[0-9a-f]{64})","record":(.*),"type":"record"\}$', re.S
)


@dataclass(frozen=True)
class Envelope:
    digest: str
    record_bytes: bytes
    texts_bytes: bytes


def split_envelope(body: bytes) -> Envelope:
    """The digest, the record's bytes and the texts' bytes of a served
    document, by byte slice: the record sits between the fixed-length prefix
    and the LAST ``,"texts":`` (inside the texts object a quote is always
    escaped, so the separator cannot occur there). Raises ValueError."""
    head = _ENVELOPE_HEAD.match(body)
    if head is None:
        raise ValueError('the body does not start with {"digest":"sha256:…","record":')
    cut = body.rfind(_TEXTS_SEPARATOR)
    if cut < head.end() or not body.endswith(b"}"):
        raise ValueError('the body has no ,"texts": after the record or no closing }')
    return Envelope(
        digest=head.group(1).decode("ascii"),
        record_bytes=body[head.end() : cut],
        texts_bytes=body[cut + len(_TEXTS_SEPARATOR) : -1],
    )


def text_references(value: Any) -> list[tuple[str, Any]]:
    """Every ``{"$text": key, "bytes": n}`` in a record, as ``(key, n)``."""
    found: list[tuple[str, Any]] = []

    def walk(node: Any) -> None:
        if isinstance(node, Mapping):
            if set(node) == {TEXT_KEY, "bytes"} and isinstance(node.get(TEXT_KEY), str):
                found.append((node[TEXT_KEY], node.get("bytes")))
                return
            for item in node.values():
                walk(item)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(value)
    return found


def envelope_problems(body: bytes) -> tuple[list[str], dict[str, Any] | None]:
    """What is wrong with a served run record, and the parsed document.

    Checks: the digest by byte slice; the record, the texts and the whole
    envelope are RFC 8785 bytes; the format; every text hashes to its key;
    every reference has its body with the right length; no body is unused.
    """
    try:
        parts = split_envelope(body)
    except ValueError as exc:
        return [str(exc)], None
    problems = []
    actual = "sha256:" + sha256_hex(parts.record_bytes)
    if actual != parts.digest:
        problems.append(
            f"digest {parts.digest[:19]}… but the record bytes hash to {actual[:19]}…"
        )
    try:
        document = json.loads(body)
        record = json.loads(parts.record_bytes)
        texts = json.loads(parts.texts_bytes)
    except ValueError as exc:
        return problems + [f"not JSON: {exc}"], None
    if not isinstance(document, dict) or set(document) != {"digest", "record", "texts"}:
        problems.append("the envelope is not {digest, record, texts}")
    for name, value, raw in (
        ("record", record, parts.record_bytes),
        ("texts", texts, parts.texts_bytes),
        ("envelope", document, body),
    ):
        try:
            if jcs(value) != raw:
                problems.append(f"the {name} is not RFC 8785 bytes")
        except (TypeError, ValueError) as exc:
            problems.append(f"the {name} cannot be canonicalised: {exc}")
    if not isinstance(record, dict) or record.get("format") != FORMAT:
        problems.append(f"format is not {FORMAT}")
    if not isinstance(texts, dict):
        return problems + ["texts is not an object"], None
    for key, text in texts.items():
        if not isinstance(text, str) or text_key(text) != key:
            problems.append(f"text {key[:19]}… does not hash to its key")
    used = set()
    for key, size in text_references(record):
        used.add(key)
        if key not in texts:
            problems.append(f"reference {key[:19]}… has no body")
        elif len(texts[key].encode("utf-8")) != size:
            problems.append(f"reference {key[:19]}… says {size} bytes")
    unused = set(texts) - used
    if unused:
        problems.append(f"{len(unused)} texts no reference uses")
    return problems, document if isinstance(document, dict) else None


def bulk_lines(
    body: bytes,
) -> tuple[list[str], dict[str, str], dict[str, tuple[str, bytes]]]:
    """``(problems, texts, records)`` of one bulk NDJSON page: every text
    line checked against its key, every record line checked by slice
    (``records[work id] = (digest, record bytes)``)."""
    problems: list[str] = []
    texts: dict[str, str] = {}
    records: dict[str, tuple[str, bytes]] = {}
    for number, line in enumerate(body.split(b"\n"), start=1):
        if not line:
            continue
        match = _BULK_RECORD.match(line)
        if match is not None:
            digest, record_bytes = match.group(1).decode("ascii"), match.group(2)
            if "sha256:" + sha256_hex(record_bytes) != digest:
                problems.append(
                    f"line {number}: the record does not hash to its digest"
                )
            try:
                work = json.loads(record_bytes)["work"]["id"]
            except (ValueError, KeyError, TypeError):
                problems.append(f"line {number}: no record.work.id")
                continue
            records[str(work)] = (digest, record_bytes)
            continue
        try:
            item = json.loads(line)
        except ValueError:
            problems.append(f"line {number}: not JSON")
            continue
        if not isinstance(item, dict) or item.get("type") != "text":
            problems.append(f"line {number}: neither a text nor a record line")
            continue
        key, text = item.get("sha256"), item.get("body")
        if not isinstance(text, str) or text_key(text) != key:
            problems.append(f"line {number}: the text does not hash to its key")
        else:
            texts[key] = text
        if jcs(item) != line:
            problems.append(f"line {number}: not RFC 8785 bytes")
    return problems, texts, records


# -- image IDs ----------------------------------------------------------------

_PULLABLE = re.compile(r"(?P<name>[^\s@]+)@(?P<digest>sha256:[0-9a-f]{64})")
_BARE = re.compile(r"sha256:[0-9a-f]{64}")


def normalise_image_id(raw: Any) -> tuple[str | None, str | None, bool]:
    """``(digest, repository, pullable)`` of a container status ``imageID``:
    ``repo@sha256:<hex>`` (after ``docker-pullable://``) is pullable; a bare
    ``sha256:<hex>`` (or ``docker://sha256:``) is a node-local id; anything
    else, or empty, has no digest."""
    text = raw.strip() if isinstance(raw, str) else ""
    if not text:
        return None, None, False
    pullable = _PULLABLE.fullmatch(text.removeprefix("docker-pullable://"))
    if pullable is not None:
        head, slash, last = pullable["name"].rpartition("/")
        return pullable["digest"], f"{head}{slash}{last.partition(':')[0]}", True
    bare = _BARE.fullmatch(
        text.removeprefix("docker-pullable://").removeprefix("docker://")
    )
    if bare is not None:
        return bare.group(0), None, False
    return None, None, False


def pod_facts(pod: Mapping[str, Any]) -> dict[str, Any]:
    """What the gate keeps of one pod read: identity, labels, node, state and
    ``{container: imageID}`` of init and regular containers."""
    meta = pod.get("metadata") or {}
    spec = pod.get("spec") or {}
    status = pod.get("status") or {}
    containers: dict[str, str] = {}
    ready = True
    for item in [
        *(status.get("initContainerStatuses") or []),
        *(status.get("containerStatuses") or []),
    ]:
        if isinstance(item, Mapping) and item.get("name"):
            containers[str(item["name"])] = str(item.get("imageID") or "")
    for item in status.get("containerStatuses") or []:
        if isinstance(item, Mapping) and not item.get("ready"):
            ready = False
    return {
        "name": meta.get("name"),
        "uid": meta.get("uid"),
        "labels": dict(meta.get("labels") or {}),
        "node": spec.get("nodeName"),
        "phase": status.get("phase"),
        "deleting": bool(meta.get("deletionTimestamp")),
        "ready": ready and status.get("phase") == "Running",
        "started": status.get("startTime"),
        "containers": containers,
    }


def merge_pod_facts(
    old: Mapping[str, Any] | None, new: Mapping[str, Any]
) -> dict[str, Any]:
    """The later read of a pod, keeping an ``imageID`` an earlier read saw
    for a container the later one no longer reports (a pod that is going)."""
    merged = dict(new)
    containers = dict((old or {}).get("containers") or {})
    for name, image_id in (new.get("containers") or {}).items():
        if image_id or name not in containers:
            containers[name] = image_id
    merged["containers"] = containers
    return merged


def image_problems(
    observed: Mapping[str, str], entries: Sequence[Any], role: str
) -> list[str]:
    """How a start's image entries of one role differ from the containers
    the gate saw on that pod: each started container must have an entry
    whose raw ``image_id`` is the pod's ``imageID`` and whose ``digest`` is
    its normalised digest; an entry for a container the pod does not have is
    a problem too."""
    mine = [
        e for e in entries or () if isinstance(e, Mapping) and e.get("role") == role
    ]
    if not mine:
        return [f"no image entry with role {role}"]
    by_container = {entry.get("container"): entry for entry in mine}
    problems = []
    for container, raw in sorted(observed.items()):
        if not raw:
            continue  # not started when the gate looked
        entry = by_container.get(container)
        if entry is None:
            problems.append(f"{role}/{container}: not in the record")
            continue
        digest = normalise_image_id(raw)[0]
        if entry.get("image_id") != raw:
            problems.append(
                f"{role}/{container}: recorded {entry.get('image_id')} but the pod ran {raw}"
            )
        elif entry.get("digest") != digest:
            problems.append(
                f"{role}/{container}: digest {entry.get('digest')} but {digest} by its imageID"
            )
    for container in by_container:
        if container not in observed:
            problems.append(f"{role}/{container}: in the record, not in the pod")
    return problems


def role_digests(
    entries: Sequence[Any], role: str, container: str | None = None
) -> set[str]:
    return {
        str(entry.get("digest"))
        for entry in entries or ()
        if isinstance(entry, Mapping)
        and entry.get("role") == role
        and entry.get("digest")
        and (container is None or entry.get("container") == container)
    }


def container_digest(facts: Mapping[str, Any] | None, container: str) -> str | None:
    if not facts:
        return None
    return normalise_image_id((facts.get("containers") or {}).get(container))[0]


def rebuild_done(old: set[str], pods: Sequence[Mapping[str, Any]]) -> tuple[bool, str]:
    """Whether the stateless executors have rolled to another image: at
    least one live Ready executor, and none still on an old digest."""
    live = [
        p
        for p in pods
        if not p.get("deleting") and p.get("phase") in ("Pending", "Running")
    ]
    digests = {p.get("name"): container_digest(p, EXECUTOR_CONTAINER) for p in live}
    ready_new = [
        p for p in live if p.get("ready") and digests.get(p.get("name")) not in old
    ]
    still_old = [name for name, digest in digests.items() if digest in old]
    detail = ", ".join(
        f"{name}={str(digest)[:19]}" for name, digest in sorted(digests.items())
    )
    return bool(ready_new) and not still_old, detail or "no executor pod"


def idle_old_pinned_pods(
    pods: Sequence[Mapping[str, Any]], old: set[str], busy: set[str]
) -> list[str]:
    """The pinned job pods (``srw-agent-j-*``) on an old agent image that no
    running job of anyone else holds: a new pinned start would land on them."""
    names = []
    for pod in pods:
        labels = pod.get("labels") or {}
        name = str(pod.get("name") or "")
        if (
            labels.get("app") == "srw-agent"
            and labels.get("srw/purpose") == "job"
            and name.startswith("srw-agent-j-")
            and not pod.get("deleting")
            and container_digest(pod, "agent") in old
            and name not in busy
        ):
            names.append(name)
    return sorted(names)


# -- other verdicts ------------------------------------------------------------


def audit_gap_problems(
    before: Mapping[str, Any], after: Mapping[str, Any]
) -> list[str]:
    """A record whose audit rows were deleted: ``model_inputs`` null, a
    ``not_recorded`` entry ``{model_inputs, no_rows}``, and every other part
    as before (the model-input-only ``not_recorded`` entries aside)."""
    problems = []
    if after.get("model_inputs") is not None:
        problems.append("model_inputs is not null")
    entries = [e for e in after.get("not_recorded") or [] if isinstance(e, Mapping)]
    if not any(
        e.get("what") == "model_inputs" and e.get("why") == NO_ROWS for e in entries
    ):
        problems.append("not_recorded has no {model_inputs, no_rows}")
    for key in sorted(set(before) | set(after)):
        if key in ("model_inputs", "not_recorded"):
            continue
        if before.get(key) != after.get(key):
            problems.append(f"{key} changed")

    def others(record: Mapping[str, Any]) -> list[Any]:
        return [
            e
            for e in record.get("not_recorded") or []
            if not (isinstance(e, Mapping) and e.get("what") in MODEL_INPUT_WHATS)
        ]

    if others(before) != others(after):
        problems.append("not_recorded changed beyond the model inputs")
    return problems


def secrets_found(body: bytes, seeded: Mapping[str, str]) -> list[str]:
    """The labels of seeded secret values that occur in ``body`` (raw, or as
    JSON escapes them)."""
    found = []
    for label, value in seeded.items():
        if not value:
            continue
        forms = {value.encode("utf-8"), json.dumps(value)[1:-1].encode("utf-8")}
        if any(form in body for form in forms):
            found.append(label)
    return found


def header_hash(value: str) -> str:
    """How the record shows a caller's header value."""
    return "sha256:" + sha256_hex(value.encode("utf-8"))


def local_cluster_problem(view: dict, context: str, nodes: list[str]) -> str | None:
    """Why ``context`` is not the local k3d cluster, or None."""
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


def jwt_expiry(token: str) -> float | None:
    """The ``exp`` of a JWT, read without checking its signature."""
    import base64

    parts = token.split(".")
    if len(parts) != 3:
        return None
    payload = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        claims = json.loads(base64.urlsafe_b64decode(payload))
    except (ValueError, TypeError):
        return None
    exp = claims.get("exp") if isinstance(claims, dict) else None
    return float(exp) if isinstance(exp, (int, float)) else None


def _time(stamp: str | None) -> datetime | None:
    if not stamp:
        return None
    try:
        return datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return None


def _live(pods: list[dict]) -> list[dict]:
    return [
        p
        for p in pods
        if not (p.get("metadata") or {}).get("deletionTimestamp")
        and (p.get("status") or {}).get("phase") in ("Pending", "Running")
    ]


def orchestrator_identity(pods: list[dict]) -> list[str]:
    """The orchestrator pods serving now, as ``name (started …)``."""
    return sorted(
        f"{(p.get('metadata') or {}).get('name')} (started "
        f"{(p.get('status') or {}).get('startTime')})"
        for p in _live(pods)
    )


def orchestrator_settled(
    deployment: dict, pods: list[dict], now: datetime, settle: int
) -> tuple[bool, str]:
    """Whether the orchestrator's rollout is done and every pod has been
    Ready for ``settle`` seconds, and why not."""
    meta = deployment.get("metadata") or {}
    status = deployment.get("status") or {}
    replicas = (deployment.get("spec") or {}).get("replicas", 1)
    if (status.get("observedGeneration") or 0) < (meta.get("generation") or 0):
        return False, "the deployment's latest change is not observed yet"
    counts = {
        key: status.get(key) or 0
        for key in ("replicas", "updatedReplicas", "readyReplicas", "availableReplicas")
    }
    if any(value != replicas for value in counts.values()):
        return False, f"a rollout is in progress: {counts}, want {replicas}"
    live = _live(pods)
    if len(live) != replicas or len(pods) != replicas:
        return (
            False,
            f"{len(pods)} orchestrator pods, {len(live)} serving, want {replicas}",
        )
    for pod in live:
        ready = next(
            (
                c
                for c in (pod.get("status") or {}).get("conditions") or []
                if c.get("type") == "Ready"
            ),
            {},
        )
        since = _time(ready.get("lastTransitionTime"))
        if ready.get("status") != "True" or since is None:
            return False, f"{pod['metadata']['name']} is not Ready"
        age = (now - since).total_seconds()
        if age < settle:
            return False, f"{pod['metadata']['name']} Ready for {age:.0f} s of {settle}"
    return True, ", ".join(orchestrator_identity(pods))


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
    #: Why the run's results cannot be trusted (a replaced orchestrator pod).
    disturbed: str = ""

    def disturb(self, reason: str, since: int) -> None:
        """From row ``since`` on, a failure outside the preflight and the
        cleanup is inconclusive: the product changed under the check."""
        self.disturbed = self.disturbed or reason
        changed = 0
        for row in self.rows[since:]:
            if row.status == FAIL and row.section not in UNDISTURBED_SECTIONS:
                row.status = INCONCLUSIVE
                row.detail = self.scrub(f"disturbed: {reason}; {row.detail}")[:700]
                changed += 1
        print(
            f"DISTURBED: {reason}; {changed} failed rows are now inconclusive",
            flush=True,
        )

    def scrub(self, text: Any) -> str:
        text = str(text)
        for value in self.secrets:
            if value:
                text = text.replace(value, "<redacted>")
        return text

    def record(self, section: str, name: str, status: str, detail: Any = "") -> bool:
        if self.disturbed and status == FAIL and section not in UNDISTURBED_SECTIONS:
            status, detail = INCONCLUSIVE, f"disturbed: {self.disturbed}; {detail}"
        detail = self.scrub(detail)[:700]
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
        f"# Run record k3d gate `{report.gate_id}`",
        "",
        f"- Result: **{'FAIL' if report.failed else 'PASS'}**: {report.summary()}",
    ]
    if report.disturbed:
        lines.append(
            f"- **Disturbed:** {report.scrub(report.disturbed)}. Rows that failed "
            "after it are counted inconclusive; this run proves nothing about "
            "them. Run again."
        )
    for key in ("commit", "command", "model", "context", "jobs", "started", "finished"):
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


@dataclass
class Fetched:
    status: int
    headers: dict[str, str]
    body: bytes

    @property
    def sha(self) -> str:
        return sha256_hex(self.body)


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


class Gate:
    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.gate_id = args.gate_id or "rrg-" + secrets.token_hex(4)
        self.report = Report(self.gate_id, secrets=[args.admin_password])
        self.ctx = ssl.create_default_context()
        self.ctx.check_hostname = False
        self.ctx.verify_mode = ssl.CERT_NONE
        self._admin: str | None = None
        self._admin_expires = 0.0
        self.admin_id = ""
        self.people: dict[str, dict[str, str]] = {}
        self.projects: dict[str, str] = {}
        self.jobs: dict[str, str] = {}
        self.job_lanes: dict[str, str] = {}
        #: Jobs made by SQL (A8); removed by SQL when the API refuses.
        self.sql_jobs: list[str] = []
        self.connectors: dict[str, str] = {}
        self.connector_names: dict[str, str] = {}
        self.deleted_connectors: set[str] = set()
        self.endpoint_id = ""
        self.catalog_model_id = ""
        self.catalog_model = ""
        self.override_row = False
        self.override_marker = ""
        #: Seeded secret values by label; none may reach a record.
        self.seeded: dict[str, str] = {}
        self.header_value = ""
        self.endpoint_url = ""
        self.echo_ready = False
        self.echo_namespace = ""
        self.switch_on = False
        self.version: dict[str, Any] = {}
        self.migration_applied_at = ""
        #: Pods seen while the jobs ran, by name (``pod_facts``), and the
        #: driver pods in the driver namespace.
        self.seen: dict[str, dict[str, Any]] = {}
        self.driver_pods: dict[str, dict[str, Any]] = {}
        #: Per job id: the pinned agent pods assigned, the queue's lease
        #: holders, the echo leases and the driver identities seen.
        self.assigned: dict[str, set[str]] = {}
        self.leased_by: dict[str, set[str]] = {}
        self.leases: dict[str, list[dict[str, Any]]] = {}
        self.identities: list[dict[str, Any]] = []
        self.job_rows: dict[str, dict[str, Any]] = {}
        #: Served records by job label (the admin's read).
        self.records: dict[str, Fetched] = {}
        self.parsed: dict[str, dict[str, Any]] = {}
        self.first_rows: dict[str, dict[str, Any] | None] = {}
        self.audit_hold: tuple[int, bool] | None = None
        self.orchestrator_pods: list[str] = []
        self.orchestrator_digests: set[str] = set()
        self.checked_at_row = 0
        self.work = Path(tempfile.mkdtemp(prefix=f"{self.gate_id}-"))
        self._cli: Path | None = None
        self.left: list[str] = []
        self.archived: list[str] = []
        self.started = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")

    # -- plumbing -----------------------------------------------------------
    def secret(self, value: str) -> str:
        self.report.secrets.append(value)
        return value

    @property
    def admin(self) -> str | None:
        """The admin's bearer token, logged in again before it expires
        (Keycloak issues it for 15 minutes; a run takes longer)."""
        if self._admin is None:
            return None
        if time.time() >= self._admin_expires - TOKEN_MARGIN_SECONDS:
            self.login_admin()
        return self._admin

    @admin.setter
    def admin(self, token: str | None) -> None:
        self._admin = token
        expiry = jwt_expiry(token) if token else None
        self._admin_expires = expiry if expiry else time.time() + 600

    def login_admin(self) -> str:
        self.admin = self.secret(self.admin_token())
        assert self._admin is not None
        return self._admin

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
        """The app database (``srw`` on srw-postgres-0)."""
        return self.kube(
            ["exec", "-i", POSTGRES_POD, "-c", "postgres", "--"]
            + ["psql", "-U", "postgres", "-d", "srw", "-At", "-v", "ON_ERROR_STOP=1"],
            data=sql,
        ).strip()

    def audit_psql(self, sql: str) -> str:
        """The audit database (``srw_audit`` on srw-auditdb-0)."""
        return self.kube(
            ["exec", "-i", AUDIT_POD, "-c", AUDIT_CONTAINER, "--"]
            + ["psql", "-U", "srw", "-d", "srw_audit", "-At", "-v", "ON_ERROR_STOP=1"],
            data=sql,
            timeout=180,
        ).strip()

    def call(
        self, token: str, method: str, path: str, body: Any = None, timeout: int = 90
    ):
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
            with urllib.request.urlopen(
                request, context=self.ctx, timeout=timeout
            ) as resp:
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

    def fetch(self, token: str, path: str, timeout: int = 180) -> Fetched:
        """GET ``path`` as bytes. The Cockpit's HTML (the orchestrator is
        restarting) and no answer are status -1."""
        request = urllib.request.Request(
            BASE_URL + path, method="GET", headers={"Authorization": f"Bearer {token}"}
        )
        try:
            with urllib.request.urlopen(
                request, context=self.ctx, timeout=timeout
            ) as resp:
                headers = {k.lower(): v for k, v in resp.headers.items()}
                body = resp.read()
                if "text/html" in headers.get("content-type", ""):
                    return Fetched(-1, headers, body[:200])
                return Fetched(resp.status, headers, body)
        except urllib.error.HTTPError as error:
            headers = {k.lower(): v for k, v in (error.headers or {}).items()}
            return Fetched(error.code, headers, error.read())
        except (urllib.error.URLError, OSError) as error:
            return Fetched(-1, {}, f"no answer: {error}".encode())

    def get_record(self, token: str, job_id: str, *, attempts: int = 6) -> Fetched:
        """The job's record; a restart (-1, 502, 504) or a passing 503 is
        tried again a few times."""
        last = Fetched(-1, {}, b"")
        for attempt in range(attempts):
            last = self.fetch(token, f"/api/jobs/{job_id}/run-record")
            if last.status not in (-1, 502, 503, 504):
                return last
            if attempt + 1 < attempts:
                time.sleep(10)
        return last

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
            expected = sha256_hex((ROOT / path).read_bytes())
            if found.get(path) is None:
                problems.append(f"{pod}: no {path}")
            elif found[path] != expected:
                problems.append(f"{pod}: stale {path}")
        return problems

    def job_id(self, label: str) -> str:
        return self.jobs[label]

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

    def preflight(self) -> None:
        S = "preflight"
        self.local_guard()
        self.section(S, self.wait_orchestrator_settled)
        for step in (
            self.preflight_served,
            self.preflight_migration,
            self.preflight_version,
            self.preflight_switch,
            self.preflight_echo,
            self.preflight_model,
            self.preflight_tools,
        ):
            self.section(S, step)

    def orchestrator_state(self) -> tuple[dict, list[dict]]:
        deployment = self.kube_json(["get", "deployment", ORCHESTRATOR_DEPLOYMENT])
        pods = self.kube_json(["get", "pods", "-l", ORCHESTRATOR_SELECTOR]).get("items")
        return deployment, pods or []

    def _orchestrator_digests(self, pods: list[dict]) -> set[str]:
        return {
            digest
            for pod in _live(pods)
            if (digest := container_digest(pod_facts(pod), ORCHESTRATOR_CONTAINER))
        }

    def wait_orchestrator_settled(self, *, title: str = "") -> None:
        """Start only on an orchestrator that has been Ready for a while
        with no rollout. Records its pods and their image digests."""
        settle = self.args.settle_seconds
        deadline = time.monotonic() + self.args.settle_timeout
        while True:
            deployment, pods = self.orchestrator_state()
            ok, detail = orchestrator_settled(
                deployment, pods, datetime.now(timezone.utc), settle
            )
            if ok or time.monotonic() >= deadline:
                break
            time.sleep(10)
        self.orchestrator_pods = orchestrator_identity(pods)
        self.orchestrator_digests |= self._orchestrator_digests(pods)
        self.checked_at_row = len(self.report.rows)
        self.report.check(
            "builds" if title else "preflight",
            title
            or f"the orchestrator has been Ready for {settle} s with no rollout in progress",
            ok,
            f"{detail}; digests {sorted(d[:19] for d in self.orchestrator_digests)}",
        )

    def checkpoint(self, before: str) -> None:
        """Compare the orchestrator pods with the recorded ones; a replaced
        pod makes the failures since the last unchanged check inconclusive."""
        if not self.orchestrator_pods or self.report.disturbed:
            return
        try:
            _deployment, pods = self.orchestrator_state()
        except GateError as exc:
            print(f"checkpoint before {before}: {exc}", flush=True)
            return
        now = orchestrator_identity(pods)
        if now == self.orchestrator_pods:
            self.checked_at_row = len(self.report.rows)
            return
        self.report.disturb(
            f"the orchestrator pod was replaced during the run (noticed before "
            f"{before}): {', '.join(self.orchestrator_pods)} -> {', '.join(now) or 'none serving'}",
            self.checked_at_row,
        )

    def preflight_served(self) -> None:
        S = "preflight"
        problems = self.served_problems(
            ORCHESTRATOR, ORCHESTRATOR_CONTAINER, ORCHESTRATOR_FILES
        )
        self.report.check(
            S,
            "the orchestrator serves this checkout's run-record files",
            not problems,
            "; ".join(problems) or f"{len(ORCHESTRATOR_FILES)} files match",
        )
        pods = (
            self.kube_json(["get", "pods", "-l", f"app={EXECUTOR_LABEL}"]).get("items")
            or []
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
                "the stateless executors serve this checkout's executor identity",
                SKIP,
                "no stateless executor is running now",
            )
            return
        problems = []
        for pod in running[:3]:
            problems += self.served_problems(pod, EXECUTOR_CONTAINER, AGENT_FILES)
        self.report.check(
            S,
            "the stateless executors serve this checkout's executor identity",
            not problems,
            "; ".join(problems) or f"{', '.join(running[:3])} match",
        )

    def preflight_migration(self) -> None:
        self.migration_applied_at = self.psql(
            "SELECT coalesce(to_char(applied_at AT TIME ZONE 'UTC', "
            "'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), '') FROM schema_migrations WHERE "
            f"filename = {sql_literal(MIGRATION)} AND success"
        )
        self.report.check(
            "preflight",
            f"migration {MIGRATION} is applied",
            bool(self.migration_applied_at),
            f"applied_at {self.migration_applied_at or 'none'}",
        )

    def preflight_version(self) -> None:
        if self.admin is None:
            self.login_admin()
        status, body = self.call(self.admin or "", "GET", "/api/version")
        self.version = body if isinstance(body, dict) else {}
        self.report.check(
            "preflight",
            "/api/version answers with a release and a revision",
            status == 200
            and bool(self.version.get("release_version"))
            and bool(self.version.get("source_revision")),
            f"{status} release {self.version.get('release_version')} revision "
            f"{self.version.get('source_revision')}",
        )

    def agent_env(self, name: str) -> tuple[str, str]:
        """An agent environment value: from a running stateless executor,
        else the ConfigMap every agent pod reads (``envFrom``)."""
        rc, out, _err = self.kube_rc(
            [
                "exec",
                f"deploy/{EXECUTOR_LABEL}",
                "-c",
                EXECUTOR_CONTAINER,
                "--",
                "printenv",
                name,
            ],
            timeout=60,
        )
        if rc == 0:
            return out.strip(), "a stateless executor's environment"
        rc, out, _err = self.kube_rc(
            ["get", "configmap", CONFIG_MAP, "-o", f"jsonpath={{.data.{name}}}"],
            timeout=60,
        )
        return (out.strip() if rc == 0 else ""), f"ConfigMap {CONFIG_MAP}"

    def preflight_switch(self) -> None:
        value, source = self.agent_env(OVERRIDE_SWITCH)
        self.switch_on = value.lower() in ("true", "1", "yes")
        others = self.psql(
            "SELECT count(*) FROM config_overrides WHERE kind = 'guardrails'"
        )
        self.report.record(
            "preflight",
            f"{OVERRIDE_SWITCH} on the agent pods (A7 needs it on)",
            NOTE,
            f"{value or 'unset'} ({source}); guardrails rows already there: {others}",
        )

    def preflight_echo(self) -> None:
        env = {
            name: self.orchestrator_env(name)
            for name in (
                "CONNECTOR_SERVICE_PODS_ENABLED",
                "CONNECTOR_SERVICE_NAMESPACE",
                "CONNECTOR_ECHO_DRIVER_IMAGE",
            )
        }
        self.echo_ready = (
            env["CONNECTOR_SERVICE_PODS_ENABLED"].lower() == "true"
            and bool(env["CONNECTOR_SERVICE_NAMESPACE"])
            and bool(env["CONNECTOR_ECHO_DRIVER_IMAGE"])
        )
        self.echo_namespace = env["CONNECTOR_SERVICE_NAMESPACE"]
        self.report.record(
            "preflight",
            f"service-plane hosting and the echo driver ({ECHO_DRIVER})",
            NOTE,
            json.dumps(env)
            + ("" if self.echo_ready else "; the echo rows are skipped"),
        )

    def preflight_model(self) -> None:
        title = f"{self.args.model} is in the model catalog"
        status, listing = self.call(self.admin or "", "GET", "/api/models")
        groups = (listing.get("groups") or []) if isinstance(listing, dict) else []
        models = set()
        for group in groups:
            for model in group.get("models") or []:
                if isinstance(model, dict):
                    model = model.get("id") or model.get("model_id")
                if isinstance(model, str):
                    models.add(model)
        if not models:
            self.report.record(
                "preflight", title, INCONCLUSIVE, f"{status}: no models listed"
            )
        else:
            self.report.check(
                "preflight",
                title,
                self.args.model in models,
                f"{len(models)} models listed",
            )

    def preflight_tools(self) -> None:
        go = shutil.which("go")
        cli = self.args.cli_binary or (f"built from cli/ with {go}" if go else "")
        self.report.record(
            "preflight", "the srw CLI for A10", NOTE, cli or "no go and no --cli-binary"
        )
        if self.args.skip_cockpit:
            return
        found = importlib.util.find_spec("playwright") is not None
        self.report.record(
            "preflight",
            "Python Playwright for the Cockpit download",
            NOTE,
            f"importable from {sys.executable}"
            if found
            else f"not importable from {sys.executable}",
        )

    # -- 2. setup ---------------------------------------------------------
    def make_person(self, tag: str, scopes: tuple[str, ...]) -> dict[str, str]:
        """A non-admin user with a default project and a personal access
        token, by SQL (no dev-user logins on this k3d)."""
        person = {
            "id": str(uuid.uuid4()),
            "project": str(uuid.uuid4()),
            "name": f"{self.gate_id}-{tag}",
            "token": self.secret("ak_" + secrets.token_urlsafe(32)),
        }
        digest = sha256_hex(person["token"].encode())
        scope_array = "ARRAY[" + ",".join(sql_literal(s) for s in scopes) + "]::text[]"
        lit = sql_literal
        self.projects[f"{tag}-personal"] = person["project"]
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, description, is_default) VALUES ({lit(person['project'])}, {lit(person['name'])}, 'Default project', true);\n"
            "INSERT INTO users (id, display_name, email, preferred_username, keycloak_sub, is_approved, default_project_id) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(person['name'] + '@example.invalid')}, {lit(person['name'])}, {lit(str(uuid.uuid4()))}, true, {lit(person['project'])});\n"
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(person['project'])}, {lit(person['id'])}, 'owner');\n"
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, scope, scopes, expires_at) VALUES "
            f"({lit(person['id'])}, {lit(person['name'])}, {lit(digest)}, 'ak_gate', 'api', 'user', {scope_array}, now() + interval '4 hours');\n"
            "COMMIT;\n"
        )
        return person

    def make_project(self, tag: str, owners: list[str], viewers: list[str]) -> str:
        project_id = str(uuid.uuid4())
        self.projects[tag] = project_id
        lit = sql_literal
        rows = "".join(
            f"INSERT INTO project_members (project_id, user_id, role) VALUES ({lit(project_id)}, {lit(user)}, {lit(role)});\n"
            for role, users in (("owner", owners), ("viewer", viewers))
            for user in users
        )
        self.psql(
            "BEGIN;\n"
            f"INSERT INTO projects (id, name, description) VALUES ({lit(project_id)}, {lit(f'{self.gate_id} {tag}')}, 'run-record gate (disposable)');\n"
            + rows
            + "COMMIT;\n"
        )
        return project_id

    def setup(self) -> None:
        S = "setup"
        if self.admin is None:
            self.login_admin()
        self.admin_id = self.psql(
            "SELECT id FROM users WHERE is_admin AND keycloak_sub IS NOT NULL "
            f"AND preferred_username = {sql_literal(self.args.admin_user)} LIMIT 1"
        ) or self.psql(
            "SELECT id FROM users WHERE is_admin AND display_name = "
            f"{sql_literal(self.args.admin_user)} LIMIT 1"
        )
        if not self.admin_id:
            raise GateError("the admin user is not in the database")
        self.people["M"] = self.make_person("m", READER_SCOPES)
        project = self.make_project("P", [self.admin_id], [self.people["M"]["id"]])
        self.report.record(
            S,
            "project P (owner: the admin) and viewer M with a jobs:read token",
            NOTE,
            project,
        )
        self.seed_connectors(project)
        self.seed_endpoint()
        self.seed_override()

    def create_connector(self, label: str, body: dict) -> bool:
        status, created = self.call(self.admin or "", "POST", "/api/datasources", body)
        if isinstance(created, dict) and created.get("id"):
            self.connectors[label] = str(created["id"])
            self.connector_names[label] = body["name"]
        self.report.check(
            "setup",
            f"connector {label} ({body['type']}) is created",
            status in (200, 201) and label in self.connectors,
            f"{status} {self.connectors.get(label) or str(created)[:200]}",
        )
        return label in self.connectors

    def seed_connectors(self, project: str) -> None:
        password = self.secret("rrgpw" + secrets.token_hex(12))
        token = self.secret("rrgtok" + secrets.token_hex(12))
        self.seeded.update(
            {"connector password": password, "connector URL token": token}
        )
        self.create_connector(
            "pg",
            {
                "name": f"{self.gate_id}-pg",
                "type": "postgresql",
                "connection_url": (
                    f"postgresql://rrgate:{password}@{self.gate_id}-pg.invalid:5432/rrg"
                    f"?token={token}&sslmode=disable"
                ),
                "description": "run-record gate database (disposable, never reached)",
                "scope_mode": "projects",
                "project_ids": [project],
            },
        )
        if not self.echo_ready:
            self.report.record(
                "setup",
                f"connector echo ({ECHO_TYPE})",
                SKIP,
                "no service-plane hosting",
            )
            return
        echo_secret = self.secret("rrgecho" + secrets.token_hex(12))
        self.seeded["echo secret"] = echo_secret
        self.create_connector(
            "echo",
            {
                "name": f"{self.gate_id}-echo",
                "type": ECHO_TYPE,
                "description": "run-record gate echo service (disposable)",
                "scope_mode": "projects",
                "project_ids": [project],
                "credentials": {"secret": echo_secret},
                "config": {
                    "host": self.args.echo_host,
                    "port": self.args.echo_port,
                    "message": f"{self.gate_id}-echo",
                },
            },
        )

    def seed_endpoint(self) -> None:
        """A gate-only model endpoint whose URL carries userinfo and a
        ``?token=``, and a catalog model on it. Only job EP's summarization
        slot names it; a READY job never summarises, so nothing calls it."""
        S = "setup"
        password = self.secret("rrgeppw" + secrets.token_hex(12))
        token = self.secret("rrgeptok" + secrets.token_hex(12))
        key = self.secret("sk-rrg" + secrets.token_hex(16))
        self.seeded.update(
            {
                "endpoint URL password": password,
                "endpoint URL token": token,
                "endpoint key": key,
            }
        )
        self.endpoint_url = (
            f"https://rrgate:{password}@{self.gate_id}-llm.invalid/v1?token={token}"
        )
        status, created = self.call(
            self.admin or "",
            "POST",
            "/api/admin/providers/endpoints",
            {
                "label": f"{self.gate_id} endpoint",
                "base_url": self.endpoint_url,
                "api_key": key,
            },
        )
        if isinstance(created, dict) and created.get("id"):
            self.endpoint_id = str(created["id"])
        if not self.report.check(
            S,
            "a gate-only model endpoint with userinfo and ?token= in its URL is created",
            status in (200, 201) and bool(self.endpoint_id),
            f"{status} {self.endpoint_id or str(created)[:200]}",
        ):
            return
        _status, rows = self.call(
            self.admin or "", "GET", "/api/admin/providers/models"
        )
        rows = rows if isinstance(rows, list) else []
        family = next(
            (
                str(row.get("family"))
                for row in rows
                if isinstance(row, dict) and row.get("model_id") == self.args.model
            ),
            "deepseek",
        )
        self.catalog_model = f"{self.gate_id}-summary"
        status, created = self.call(
            self.admin or "",
            "POST",
            "/api/admin/providers/models",
            {
                "provider_kind": "endpoint",
                "provider_ref": self.endpoint_id,
                "model_id": self.catalog_model,
                "display_label": f"{self.gate_id} summary",
                "capabilities": ["chat"],
                "family": family,
                "notes": "run-record gate (disposable)",
            },
        )
        if isinstance(created, dict) and created.get("id"):
            self.catalog_model_id = str(created["id"])
        self.report.check(
            S,
            f"a catalog model {self.catalog_model} on that endpoint is created",
            status in (200, 201) and bool(self.catalog_model_id),
            f"{status} family {family} {self.catalog_model_id or str(created)[:200]}",
        )

    def seed_override(self) -> None:
        S = "setup"
        if not self.switch_on:
            self.report.record(
                S,
                "the guardrails override row for A7",
                SKIP,
                f"{OVERRIDE_SWITCH} is off",
            )
            return
        self.override_marker = f"RRG-MARKER-{self.gate_id}-{secrets.token_hex(4)}"
        examples = {
            tool: f"Examples:\n    {self.override_marker} ({tool})"
            for tool in OVERRIDE_TOOLS
        }
        value = json.dumps({"tool_examples": examples})
        self.psql(
            "INSERT INTO config_overrides (family, kind, name, value_json, notes) VALUES "
            f"(NULL, 'guardrails', {sql_literal(self.gate_id)}, {sql_literal(value)}::jsonb, "
            f"{sql_literal(self.gate_id + ' run-record gate (disposable)')})"
        )
        self.override_row = True
        self.report.record(
            S,
            "one global guardrails override row with a marker in its tool examples",
            NOTE,
            f"name {self.gate_id}, {len(OVERRIDE_TOOLS)} tools",
        )

    # -- 3. runs -------------------------------------------------------------
    def create_job(
        self,
        label: str,
        lane: str,
        *,
        description: str = SHORT_TASK,
        llm: dict | None = None,
        connectors: list[str] | None = None,
    ) -> tuple[int, Any]:
        body: dict[str, Any] = {
            "description": description,
            "project_id": self.projects["P"],
            "execution_lane": lane,
            "config_override": {"llm": {"model": self.args.model, **(llm or {})}},
        }
        if connectors:
            body["datasource_ids"] = connectors
        status, job = self.call(self.admin or "", "POST", "/api/jobs", body)
        if isinstance(job, dict) and (job.get("id") or job.get("job_id")):
            self.jobs[label] = str(job.get("id") or job.get("job_id"))
            self.job_lanes[label] = lane
        return status, job

    def observe(self) -> None:
        """Remember what the jobs run on while they run: every agent,
        executor and workspace pod's imageIDs, the pinned agent assigned,
        the queue's lease holder, the echo leases and driver pods."""
        ids = list(self.jobs.values())
        if not ids:
            return
        listed = ", ".join(sql_literal(j) for j in ids)
        try:
            raw = self.psql(
                "SELECT coalesce(json_object_agg(j.id, json_build_object('status', j.status, "
                "'agent', (SELECT a.hostname FROM agents a WHERE a.id = j.assigned_agent_id), "
                "'leased', (SELECT coalesce(q.leased_by, q.last_leased_by) FROM run_queue q "
                "WHERE q.unit_id = j.id LIMIT 1))), '{}') FROM jobs j "
                f"WHERE j.id IN ({listed})"
            )
            rows = json.loads(raw or "{}")
            pods = (
                self.kube_json(["get", "pods", "-l", AGENT_PODS_SELECTOR]).get("items")
                or []
            )
            pods += (
                self.kube_json(["get", "pods", "-l", WORKSPACE_SELECTOR]).get("items")
                or []
            )
        except (GateError, ValueError) as exc:
            print(f"observe: {exc}", flush=True)
            return
        agents = set()
        for job_id, row in rows.items():
            if row.get("agent"):
                self.assigned.setdefault(job_id, set()).add(row["agent"])
                agents.add(row["agent"])
            if row.get("leased"):
                self.leased_by.setdefault(job_id, set()).add(row["leased"])
        for pod in pods:
            facts = pod_facts(pod)
            labels = facts["labels"]
            keep = (
                labels.get("app") == EXECUTOR_LABEL
                or facts["name"] in agents
                or (
                    labels.get("app") == "srw-agent"
                    and labels.get("srw/purpose") == "job"
                )
                or labels.get("srw/job-id") in ids
            )
            if keep:
                self.seen[facts["name"]] = merge_pod_facts(
                    self.seen.get(facts["name"]), facts
                )
        if "echo" in self.connectors:
            self.observe_echo(listed)

    def observe_echo(self, listed: str) -> None:
        echo = sql_literal(self.connectors["echo"])
        try:
            leases = json.loads(
                self.psql(
                    "SELECT coalesce(json_agg(json_build_object('job', job_id, 'digest', "
                    "image_digest, 'issued', issued_at) ORDER BY issued_at), '[]') FROM "
                    f"connector_credential_leases WHERE connector_id = {echo} AND job_id IN ({listed})"
                )
                or "[]"
            )
            identities = json.loads(
                self.psql(
                    "SELECT coalesce(json_agg(json_build_object('pod', pod_name, 'ns', "
                    "pod_namespace, 'digest', image_digest)), '[]') FROM "
                    f"connector_driver_identities WHERE connector_id = {echo}"
                )
                or "[]"
            )
        except (GateError, ValueError):
            return
        for lease in leases:
            known = self.leases.setdefault(str(lease["job"]), [])
            if lease not in known:
                known.append(lease)
        for identity in identities:
            if identity not in self.identities:
                self.identities.append(identity)
        names = {i["pod"] for i in self.identities if i.get("pod")}
        if names and self.echo_namespace:
            rc, out, _err = self.kube_rc(
                ["get", "pods", "-o", "json"], namespace=self.echo_namespace, timeout=60
            )
            if rc == 0:
                for pod in json.loads(out or "{}").get("items") or []:
                    facts = pod_facts(pod)
                    if facts["name"] in names:
                        self.driver_pods[facts["name"]] = merge_pod_facts(
                            self.driver_pods.get(facts["name"]), facts
                        )

    def job_status(self, label: str) -> dict[str, Any]:
        status, row = self.call(
            self.admin or "", "GET", f"/api/jobs/{self.jobs[label]}"
        )
        if status == 200 and isinstance(row, dict):
            self.job_rows[label] = row
            return row
        return self.job_rows.get(label) or {}

    def workspace_pods(self, job_id: str) -> list[dict[str, Any]]:
        return [
            p
            for p in self.seen.values()
            if (p.get("labels") or {}).get("srw/job-id") == job_id
            and (p.get("labels") or {}).get("srw.io/component") == "agent-workspace"
        ]

    def wait_job_workspace(self, label: str, timeout: int = 300) -> None:
        """Until the job's workspace runs, or it ended, or ``timeout``: the
        next job starts after that (workspaces created together have failed
        to be created)."""
        job_id = self.jobs[label]
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            self.observe()
            if any(p.get("phase") == "Running" for p in self.workspace_pods(job_id)):
                return
            if self.job_status(label).get("status") in FINAL_JOB_STATUSES:
                return
            time.sleep(5)

    def wait_jobs(self, labels: list[str], *, section: str = "runs") -> None:
        pending = [label for label in labels if label in self.jobs]
        deadline = time.monotonic() + self.args.run_timeout
        while pending and time.monotonic() < deadline:
            self.observe()
            for label in list(pending):
                if self.job_status(label).get("status") in (
                    *FINAL_JOB_STATUSES,
                    "paused",
                ):
                    pending.remove(label)
            if pending:
                time.sleep(5)
        self.observe()
        for label in labels:
            if label not in self.jobs:
                continue
            row = self.job_rows.get(label) or {}
            error = str(row.get("error_message") or "")
            self.report.check(
                section,
                f"job {label} ({self.job_lanes.get(label)}) runs to the end on {self.args.model}",
                row.get("status") in DONE_JOB_STATUSES,
                f"{self.jobs[label]} {row.get('status') or 'no read'}"
                + (f": {error[:200]}" if error else ""),
            )

    def runs(self) -> None:
        S = "runs"
        specs: list[tuple[str, str, dict, list[str]]] = [
            (
                "PIN",
                "pinned",
                {"extra_headers": {CALLER_HEADER: self.caller_header()}},
                [self.connectors[k] for k in ("pg", "echo") if k in self.connectors],
            ),
            ("SL", "stateless", {}, []),
        ]
        if self.catalog_model_id:
            specs.append(
                (
                    "EP",
                    "stateless",
                    {"summarization": {"model": self.catalog_model}},
                    [],
                )
            )
        for label, lane, llm, connectors in specs:
            status, job = self.create_job(label, lane, llm=llm, connectors=connectors)
            self.report.check(
                S,
                f"job {label} is admitted on the {lane} lane",
                status in (200, 201) and label in self.jobs,
                f"{status} {self.jobs.get(label) or str(job)[:200]}",
            )
            if label in self.jobs:
                self.wait_job_workspace(label)
        self.wait_jobs([label for label, *_rest in specs])
        for label in self.jobs:
            if label in ("PIN", "SL", "EP"):
                self.records[label] = self.get_record(
                    self.admin or "", self.jobs[label]
                )

    def caller_header(self) -> str:
        if not self.header_value:
            self.header_value = self.secret("rrghdr" + secrets.token_hex(12))
            self.seeded["caller header"] = self.header_value
        return self.header_value

    # -- 4. document ---------------------------------------------------------
    def document(self) -> None:
        S = "document"
        for label in ("PIN", "SL", "EP"):
            fetched = self.records.get(label)
            if fetched is None:
                continue
            if fetched.status != 200:
                self.report.check(
                    S,
                    f"{label}: the run record is served",
                    False,
                    f"{fetched.status} {fetched.body[:300]!r}",
                )
                continue
            problems, document = envelope_problems(fetched.body)
            if document is not None:
                self.parsed[label] = document
                digest = document.get("digest")
                etag = fetched.headers.get("etag", "").strip('"')
                if etag != digest:
                    problems.append(f"ETag {etag[:19]}… is not the digest")
                if fetched.headers.get("cache-control") != "private, no-store":
                    problems.append(
                        f"Cache-Control {fetched.headers.get('cache-control')}"
                    )
                expected_name = f'filename="run-record-{self.jobs[label]}.json"'
                if expected_name not in fetched.headers.get("content-disposition", ""):
                    problems.append("Content-Disposition names another file")
            self.report.check(
                S,
                f"{label}: digest by byte slice, RFC 8785 bytes, every text against its key, headers",
                not problems,
                "; ".join(problems)
                or f"{len(fetched.body)} B, {len((document or {}).get('texts') or {})} texts, "
                f"{(document or {}).get('digest', '')[:19]}…",
            )

    def starts(self, label: str) -> list[dict[str, Any]]:
        record = (self.parsed.get(label) or {}).get("record") or {}
        return [s for s in record.get("starts") or [] if isinstance(s, dict)]

    # -- 5. software (A1) ------------------------------------------------------
    def software(self) -> None:
        S = "software"
        for label in ("PIN", "SL"):
            if label not in self.parsed:
                self.report.record(S, f"A1 {label}: digests", SKIP, "no record")
                continue
            starts = self.starts(label)
            if not starts:
                self.report.check(
                    S, f"A1 {label}: the record has a start", False, "starts is []"
                )
                continue
            job_id = self.jobs[label]
            lane = self.job_lanes[label]
            role = "agent" if lane == "pinned" else "stateless_executor"
            agent_problems, workspace_problems = [], []
            for index, start in enumerate(starts):
                where = f"start {index + 1}"
                if start.get("lane") != lane:
                    agent_problems.append(f"{where}: lane {start.get('lane')}")
                agent = start.get("agent") or {}
                name = agent.get("pod_name")
                pod = self.seen.get(str(name)) if name else None
                if pod is None:
                    agent_problems.append(f"{where}: the gate never saw pod {name}")
                else:
                    agent_problems += [
                        f"{where}: {p}"
                        for p in image_problems(
                            pod["containers"], start.get("images") or [], role
                        )
                    ]
                    if agent.get("pod_uid") and agent.get("pod_uid") != pod.get("uid"):
                        agent_problems.append(f"{where}: pod_uid differs from {name}'s")
                holders = (
                    self.leased_by.get(job_id, set())
                    if lane == "stateless"
                    else self.assigned.get(job_id, set())
                )
                if name and name not in holders:
                    agent_problems.append(
                        f"{where}: {name} is not the job's "
                        f"{'lease holder' if lane == 'stateless' else 'assigned agent'} "
                        f"{sorted(holders)}"
                    )
                workspace_problems += [
                    f"{where}: {p}"
                    for p in self.workspace_image_problems(start, job_id)
                ]
            self.report.check(
                S,
                f"A1 {label}: the {role} image entries equal the pod's imageIDs, and the pod "
                f"is the job's {'lease holder' if lane == 'stateless' else 'assigned agent'}",
                not agent_problems,
                "; ".join(agent_problems)
                or ", ".join(
                    f"{s.get('agent', {}).get('pod_name')}: "
                    f"{sorted(d[:19] for d in role_digests(s.get('images') or [], role))}"
                    for s in starts
                ),
            )
            self.report.check(
                S,
                f"A1 {label}: the workspace image entries equal its pod's imageIDs (init containers too)",
                not workspace_problems,
                "; ".join(workspace_problems)
                or f"{len(starts)} starts, pods {[p['name'] for p in self.workspace_pods(job_id)]}",
            )
        self.orchestrator_rows()

    def workspace_image_problems(
        self, start: Mapping[str, Any], job_id: str
    ) -> list[str]:
        workspace = start.get("workspace") or {}
        pods = self.workspace_pods(job_id)
        uid = workspace.get("pod_uid")
        chosen = [p for p in pods if uid and p.get("uid") == uid]
        if not chosen and len(pods) == 1:
            chosen = pods
        if not chosen:
            return [
                f"no workspace pod seen with uid {uid} (seen: {[p['name'] for p in pods]})"
            ]
        return image_problems(
            chosen[0]["containers"], start.get("images") or [], "workspace"
        )

    def orchestrator_rows(self) -> None:
        S = "software"
        release = self.version.get("release_version")
        revision = self.version.get("source_revision")
        problems, digests = [], set()
        sources = []
        for label in ("PIN", "SL", "EP"):
            record = (self.parsed.get(label) or {}).get("record") or {}
            for index, start in enumerate(self.starts(label)):
                sources.append(
                    (f"{label} start {index + 1}", start.get("orchestrator") or {})
                )
            for entry in (record.get("config") or {}).get("rendered_by") or []:
                if isinstance(entry, dict):
                    sources.append(
                        (
                            f"{label} rendered_by {entry.get('generation')}",
                            entry.get("orchestrator") or {},
                        )
                    )
        for where, orchestrator in sources:
            if (
                orchestrator.get("release") != release
                or orchestrator.get("revision") != revision
            ):
                problems.append(
                    f"{where}: {orchestrator.get('release')}/{orchestrator.get('revision')}"
                )
        self.report.check(
            S,
            "A1: release and revision of every start and of rendered_by equal /api/version",
            bool(sources) and not problems,
            "; ".join(problems) or f"{len(sources)} places say {release}/{revision}",
        )
        if release == TILT_RELEASE or revision == TILT_REVISION:
            self.report.record(
                S,
                "A1: a Tilt build names no release or revision",
                NOTE,
                f"{release}/{revision}: expected on Tilt; real names belong to the dev-cluster check",
            )
        wrong = []
        for where, orchestrator in sources:
            digest = orchestrator.get("digest")
            digests.add(str(digest))
            if digest not in self.orchestrator_digests:
                wrong.append(
                    f"{where}: {str(digest)[:19]} ({orchestrator.get('reason')})"
                )
        self.report.check(
            S,
            "A1: the orchestrator digest of every start and of rendered_by is its pod's imageID",
            bool(sources) and not wrong,
            "; ".join(wrong)
            or f"{sorted(d[:19] for d in digests)} in {sorted(d[:19] for d in self.orchestrator_digests)}",
        )

    # -- the first main call ------------------------------------------------
    def first_row(self, label: str) -> dict[str, Any] | None:
        """The job's lowest-id main ``llm_requests`` row that was not
        rejected: its first message and its tools, as stored."""
        if label in self.first_rows:
            return self.first_rows[label]
        raw = self.audit_psql(
            "SELECT json_build_object('id', r.id, 'status', r.metadata->>'status', "
            "'first', r.request->'messages'->0, 'tools', r.request->'tools')::text "
            "FROM llm_requests r WHERE r.job_id = "
            f"{sql_literal(self.jobs[label])}::uuid AND r.call_type = 'main' AND "
            "(r.metadata->>'status') IS DISTINCT FROM 'rejected' ORDER BY r.id LIMIT 1"
        )
        row = json.loads(raw) if raw else None
        self.first_rows[label] = row
        return row

    def seen_text(self, row: Mapping[str, Any]) -> str:
        """What the model received first: its system message and tools."""
        system = system_text(row.get("first"))
        tools = row.get("tools")
        return (
            (system if isinstance(system, str) else "")
            + "\n"
            + (json.dumps(tools, ensure_ascii=False) if tools is not None else "")
        )

    # -- 6. connectors (A2) ----------------------------------------------------
    def connectors_check(self) -> None:
        S = "connectors"
        if "PIN" not in self.parsed or not self.connectors:
            self.report.record(
                S, "A2: connectors", SKIP, "no PIN record or no connector"
            )
            return
        starts = self.starts("PIN")
        facts = {
            str(f.get("connector_id")): f
            for start in starts[:1]
            for f in start.get("connectors") or []
            if isinstance(f, dict)
        }
        row = self.first_row("PIN")
        seen = self.seen_text(row) if row else ""
        for label in ("pg", "echo"):
            if label not in self.connectors:
                continue
            fact = facts.get(self.connectors[label])
            if fact is None:
                self.report.check(
                    S,
                    f"A2 {label}: the first start lists the connector",
                    False,
                    sorted(facts),
                )
                continue
            name_seen = fact.get("name_seen")
            problems = []
            if fact.get("delivered") is not True:
                problems.append(
                    f"not delivered: {fact.get('not_delivered')} {fact.get('notice')}"
                )
            if fact.get("name") != self.connector_names[label]:
                problems.append(f"name {fact.get('name')}")
            # The gate's connectors carry no tool_name, so the agent is
            # handed the connector's own name (connector_name_for_agent).
            if name_seen != self.connector_names[label]:
                problems.append(f"name_seen {name_seen!r}")
            self.report.check(
                S,
                f"A2 {label}: delivered, under the name the agent is given",
                not problems,
                "; ".join(problems)
                or f"name_seen {name_seen!r} plane {fact.get('plane')}",
            )
            # "Delivered" is SRW handing the connector over; what the agent
            # made of it shows in the model inputs, not in the start row. The
            # agent describes connectors in its workspace README, not in the
            # system message, binds tools only for some kinds, and drops a
            # connector it cannot open (the gate's PostgreSQL host is
            # .invalid on purpose, so its URL can carry seeded secrets).
            # Recorded, not judged.
            if row is None:
                seen_note = "no main call in the audit store"
            elif name_seen and str(name_seen) in seen:
                seen_note = "its name is in the first call's system message or tools"
            else:
                seen_note = (
                    "its name is in neither the first call's system message nor "
                    "its tools (connectors are described in the workspace README)"
                )
            self.report.record(
                S,
                f"A2 {label}: the first model call and the connector",
                NOTE,
                seen_note,
            )
            if label == "echo":
                self.echo_digest_row(fact)
            if label == "pg":
                endpoint = str(fact.get("endpoint") or "")
                self.report.check(
                    S,
                    "A2 pg: the endpoint is scheme://host:port only",
                    endpoint == f"postgresql://{self.gate_id}-pg.invalid:5432",
                    endpoint,
                )

    def echo_digest_row(self, fact: Mapping[str, Any]) -> None:
        """A service-plane driver's image is the digest its lease ran on
        (``connector_credential_leases.image_digest``; the bind-time
        bindings table is for registered image drivers), and the pod the
        identity names runs it."""
        images = [i for i in fact.get("images") or [] if isinstance(i, Mapping)]
        recorded = {
            str(i.get("image_digest"))
            for i in images
            if i.get("role") == "service_driver"
        }
        leases = {
            str(lease.get("digest"))
            for lease in self.leases.get(self.jobs["PIN"], [])
            if lease.get("digest")
        }
        pods = {
            name: {
                digest
                for raw in (pod.get("containers") or {}).values()
                if (digest := normalise_image_id(raw)[0])
            }
            for name, pod in self.driver_pods.items()
        }
        pod_digests = set().union(*pods.values()) if pods else set()
        problems = []
        if not recorded:
            problems.append("no service_driver image in the fact")
        if not leases:
            problems.append("the gate saw no lease of the echo connector for PIN")
        elif recorded != leases:
            problems.append(f"recorded {sorted(recorded)} but leased {sorted(leases)}")
        if pod_digests and not recorded <= pod_digests:
            problems.append(f"the driver pods run {sorted(pod_digests)}")
        self.report.check(
            "connectors",
            "A2 echo: the driver digest equals its lease's image_digest and its pod's imageID",
            not problems,
            "; ".join(problems)
            or f"{sorted(d[:19] for d in recorded)}; pods {sorted(pods)}",
        )

    # -- 7. inputs (A3, A7) ----------------------------------------------------
    def inputs(self) -> None:
        S = "inputs"
        for label in ("PIN", "SL"):
            if label not in self.parsed:
                continue
            row = self.first_row(label)
            if row is None:
                self.report.check(
                    S, f"A3 {label}: a main call is in the audit store", False, "none"
                )
                continue
            expected = expected_inputs(row)
            record = self.parsed[label]["record"]
            main = ((record.get("model_inputs") or {}).get("main")) or []
            index = find_variant(main, expected["system"], expected["tools"])
            detail = (
                f"row {row.get('id')} ({row.get('status') or 'ok'}), date {expected['date']!r}; "
                f"system {short(expected['system'])}; tools {short(expected['tools'])}"
            )
            if index is not None:
                detail += f"; variant {index + 1} of {len(main)}, first row {main[index].get('request_id')}"
            self.report.check(
                S,
                f"A3 {label}: the first main call's masked system message and canonical tools "
                "hash to a main variant's values",
                index is not None,
                detail,
            )
            if index is not None and str(main[index].get("request_id")) != str(
                row.get("id")
            ):
                self.report.record(
                    S,
                    f"A3 {label}: the variant's first row is another (a rejected or earlier row)",
                    NOTE,
                    f"{main[index].get('request_id')} vs {row.get('id')}",
                )
            self.override_rows(label, row)

    def override_rows(self, label: str, row: Mapping[str, Any]) -> None:
        S = "inputs"
        starts = self.starts(label)
        paths = [s.get("delivery_path") for s in starts]
        self.report.check(
            S,
            f"A7 {label}: every start says delivery_path snapshot",
            bool(paths) and all(path == "snapshot" for path in paths),
            str(paths),
        )
        if not self.override_row:
            self.report.record(
                S, f"A7 {label}: the override marker", SKIP, f"{OVERRIDE_SWITCH} is off"
            )
            return
        bound = set(tool_names(row.get("tools")))
        named = sorted(bound & set(OVERRIDE_TOOLS))
        present = self.override_marker in self.seen_text(row)
        if present:
            self.report.check(
                S,
                f"A7 {label}: the override row did not reach the snapshot job's first call",
                False,
                f"the marker is in the request; tools the row names: {named}",
            )
        elif not named:
            self.report.record(
                S,
                f"A7 {label}: the override row did not reach the snapshot job's first call",
                INCONCLUSIVE,
                f"none of the row's tools was bound ({len(bound)} tools): the marker had no target",
            )
        else:
            self.report.check(
                S,
                f"A7 {label}: the override row did not reach the snapshot job's first call",
                True,
                f"no marker; bound tools the row names: {named}",
            )

    # -- 8. readers (A9, bulk) -------------------------------------------------
    def readers(self) -> None:
        S = "readers"
        member = self.people["M"]["token"]
        for label in ("PIN", "EP"):
            admin = self.records.get(label)
            if admin is None or admin.status != 200:
                continue
            theirs = self.get_record(member, self.jobs[label])
            self.report.check(
                S,
                f"A9 {label}: the admin and viewer M get identical bytes",
                theirs.status == 200 and theirs.body == admin.body,
                f"{theirs.status}; admin {admin.sha[:12]} viewer {theirs.sha[:12]}",
            )
            leaked = sorted(
                set(secrets_found(admin.body, self.seeded))
                | set(secrets_found(theirs.body, self.seeded))
            )
            self.report.check(
                S,
                f"A9 {label}: none of the seeded secrets is in either body",
                not leaked,
                f"found: {leaked}" if leaked else f"{len(self.seeded)} values searched",
            )
        self.header_row()
        self.endpoint_row()
        self.bulk()

    def header_row(self) -> None:
        document = self.parsed.get("PIN")
        if document is None or not self.header_value:
            return
        requested = ((document["record"].get("config") or {}).get("requested")) or {}
        headers = (((requested.get("config_override") or {}).get("llm")) or {}).get(
            "extra_headers"
        ) or {}
        shown = headers.get(CALLER_HEADER)
        self.report.check(
            "readers",
            "A9 PIN: the caller header is kept by name, its value as sha256:<hex>",
            shown == header_hash(self.header_value),
            f"{CALLER_HEADER}: {str(shown)[:19]}…",
        )

    def endpoint_row(self) -> None:
        S = "readers"
        if "EP" not in self.parsed:
            self.report.record(
                S, "A9 EP: the gate endpoint route", SKIP, "no EP record"
            )
            return
        routes = [
            r
            for start in self.starts("EP")
            for r in start.get("model_routes") or []
            if isinstance(r, dict) and r.get("slot") == "llm.summarization"
        ]
        ok = bool(routes) and all(
            r.get("model") == self.catalog_model
            and str(r.get("endpoint_id")) == self.endpoint_id
            for r in routes
        )
        self.report.check(
            S,
            "A9 EP: llm.summarization is routed through the gate endpoint (so its URL was in play)",
            ok,
            json.dumps(routes)[:300] if routes else "no llm.summarization route",
        )
        host = f"{self.gate_id}-llm.invalid".encode()
        self.report.record(
            S,
            "A9 EP: where the gate endpoint's host appears",
            NOTE,
            "in the record (scrubbed URL)"
            if host in self.records["EP"].body
            else "not in the record",
        )

    def bulk(self) -> None:
        S = "readers"
        wanted = {
            label: self.jobs[label]
            for label in ("PIN", "SL", "EP")
            if label in self.parsed
        }
        if not wanted:
            return
        member = self.people["M"]["token"]
        path = f"/api/projects/{self.projects['P']}/run-records?limit=50"
        problems: list[str] = []
        found: dict[str, tuple[str, bytes]] = {}
        texts: dict[str, str] = {}
        pages = 0
        cursor = ""
        while pages < 20:
            fetched = self.fetch(
                member,
                path + (f"&cursor={urllib.parse.quote(cursor)}" if cursor else ""),
            )
            pages += 1
            if fetched.status != 200:
                problems.append(
                    f"page {pages}: {fetched.status} {fetched.body[:200]!r}"
                )
                break
            page_problems, page_texts, records = bulk_lines(fetched.body)
            problems += [f"page {pages}: {p}" for p in page_problems]
            texts.update(page_texts)
            found.update(records)
            cursor = fetched.headers.get("x-next-cursor", "")
            if not cursor:
                break
        for label, job_id in wanted.items():
            document = self.parsed[label]
            line = found.get(job_id)
            if line is None:
                problems.append(f"{label}: no record line")
                continue
            digest, record_bytes = line
            single = split_envelope(self.records[label].body)
            if digest != document["digest"] or record_bytes != single.record_bytes:
                problems.append(
                    f"{label}: the line's digest or bytes differ from the single route's"
                )
            missing = {k for k, _n in text_references(document["record"])} - set(texts)
            if missing:
                problems.append(f"{label}: {len(missing)} texts not sent in the page")
        self.report.check(
            S,
            "the bulk export (as M) carries each record line with the single route's digest and bytes",
            not problems,
            "; ".join(problems)
            or f"{pages} pages, {len(found)} records, {len(texts)} texts",
        )

    # -- 9. surfaces (A10) -----------------------------------------------------
    def surfaces(self) -> None:
        S = "surfaces"
        api = self.records.get("PIN")
        if api is None or api.status != 200:
            self.report.record(S, "A10: three surfaces", SKIP, "no PIN record")
            return
        job_id = self.jobs["PIN"]
        self.report.record(
            S, "A10: the API bytes (urllib, admin)", NOTE, f"sha256 {api.sha}"
        )
        try:
            target = self.work / "cli-record.json"
            code, err = self.cli_record(job_id, self.people["M"]["token"], target)
            data = target.read_bytes() if target.exists() else b""
            self.report.check(
                S,
                "A10: `srw record job/<id> --file` (as M) writes the API's bytes",
                code == 0 and data == api.body,
                f"exit {code}; sha256 {sha256_hex(data) if data else 'no file'}"
                + (f"; {err[-200:]}" if code else ""),
            )
        except (GateError, OSError, subprocess.SubprocessError) as exc:
            self.report.record(
                S, "A10: the CLI file", INCONCLUSIVE, f"{type(exc).__name__}: {exc}"
            )
        if self.args.skip_cockpit:
            self.report.record(S, "A10: the Cockpit download", SKIP, "--skip-cockpit")
            return
        try:
            target = self.work / "cockpit-record.json"
            data = self.cockpit_download(job_id, self.projects["P"], target)
            self.report.check(
                S,
                "A10: the Cockpit's 'Download run record' saves the API's bytes",
                data == api.body,
                f"sha256 {sha256_hex(data)}",
            )
        except ImportError as exc:
            self.report.record(
                S, "A10: the Cockpit download", INCONCLUSIVE, f"no Playwright: {exc}"
            )
        except Exception as exc:  # noqa: BLE001 -- the row reports it
            self.report.record(
                S,
                "A10: the Cockpit download",
                INCONCLUSIVE,
                f"{type(exc).__name__}: {str(exc).splitlines()[0][:300] if str(exc) else ''}",
            )

    def cli_binary(self) -> Path:
        if self._cli is not None:
            return self._cli
        if self.args.cli_binary:
            self._cli = Path(self.args.cli_binary)
            return self._cli
        if not shutil.which("go"):
            raise GateError("no go to build the CLI; pass --cli-binary")
        binary = self.work / "srw"
        done = subprocess.run(
            ["go", "build", "-o", str(binary), "."],
            cwd=ROOT / "cli",
            capture_output=True,
            text=True,
            timeout=900,
            env={**os.environ, "CGO_ENABLED": "0"},
        )
        if done.returncode:
            raise GateError(f"go build failed: {done.stderr.strip()[-300:]}")
        self._cli = binary
        return binary

    def cli_record(self, job_id: str, token: str, target: Path) -> tuple[int, str]:
        """``srw record job/<id> --file <target>`` in environment mode."""
        binary = self.cli_binary()
        home = self.work / "home"
        home.mkdir(exist_ok=True)
        done = subprocess.run(
            [str(binary), "record", f"job/{job_id}", "--file", str(target)],
            capture_output=True,
            text=True,
            timeout=300,
            env={
                "HOME": str(home),
                "PATH": os.environ.get("PATH", ""),
                "SRW_API_URL": self.args.cli_server,
                "SRW_TOKEN": token,
            },
        )
        return done.returncode, self.report.scrub(done.stdout + done.stderr)

    def cockpit_download(self, job_id: str, project_id: str, target: Path) -> bytes:
        """Log in as the admin, open the project's jobs, and take the row
        menu's "Download run record"."""
        from playwright.sync_api import sync_playwright

        with sync_playwright() as playwright:
            browser = playwright.chromium.launch(headless=True)
            try:
                context = browser.new_context(
                    ignore_https_errors=True,
                    service_workers="block",
                    accept_downloads=True,
                    viewport={"width": 1600, "height": 1000},
                )
                page = context.new_page()
                page.goto(
                    f"{BASE_URL}/auth/login?return_to=/", wait_until="domcontentloaded"
                )
                page.locator("#username").wait_for(timeout=60_000)
                page.locator("#username").fill(self.args.admin_user)
                page.locator("#password").fill(self.args.admin_password)
                page.locator("#kc-login").click()
                page.wait_for_url(re.compile(r"^https://localhost/"), timeout=60_000)
                page.goto(
                    f"{BASE_URL}/jobs?project_id={project_id}",
                    wait_until="domcontentloaded",
                )
                row = (
                    page.locator("tr")
                    .filter(has=page.locator(".job-id", has_text=job_id))
                    .first
                )
                row.wait_for(timeout=90_000)
                row.get_by_role("button", name="More actions").click()
                item = page.get_by_role("menuitem", name="Download run record")
                with page.expect_download(timeout=90_000) as download:
                    item.click()
                download.value.save_as(str(target))
            finally:
                browser.close()
        return target.read_bytes()

    # -- 10. history (A8, A5) --------------------------------------------------
    def history(self) -> None:
        self.old_job()
        self.connector_edits()

    def old_job(self) -> None:
        S = "history"
        if not self.migration_applied_at:
            self.report.record(
                S, "A8: a job from before the migration", SKIP, "no applied_at"
            )
            return
        applied = sql_literal(self.migration_applied_at)
        if self.args.old_job:
            job_id = self.psql(
                f"SELECT id FROM jobs WHERE id = {sql_literal(self.args.old_job)} "
                f"AND created_at < {applied}::timestamptz"
            )
            source = "--old-job"
        else:
            job_id = self.psql(
                f"SELECT id FROM jobs WHERE created_at < {applied}::timestamptz "
                "ORDER BY created_at DESC LIMIT 1"
            )
            source = "the newest job created before it"
        if not job_id:
            job_id = str(uuid.uuid4())
            try:
                self.psql(
                    "INSERT INTO jobs (id, description, user_id, project_id, status, created_at) "
                    f"VALUES ({sql_literal(job_id)}, {sql_literal(self.gate_id + ' A8 job from before the run record')}, "
                    f"{sql_literal(self.admin_id)}, {sql_literal(self.projects['P'])}, 'completed', "
                    f"{applied}::timestamptz - interval '1 day')"
                )
                self.sql_jobs.append(job_id)
                source = "made by SQL, tagged"
            except GateError as exc:
                self.report.record(
                    S, "A8: a job from before the migration", INCONCLUSIVE, exc
                )
                return
        fetched = self.get_record(self.admin or "", job_id)
        if fetched.status != 200:
            self.report.check(
                S,
                "A8: a job from before the migration gets a record",
                False,
                f"{job_id} ({source}): {fetched.status} {fetched.body[:200]!r}",
            )
            return
        problems, document = envelope_problems(fetched.body)
        coverage = ((document or {}).get("record") or {}).get("coverage") or {}
        self.report.check(
            S,
            "A8: a job from before the migration is served with coverage.earlier_starts unknown",
            not problems and coverage.get("earlier_starts") == EARLIER_UNKNOWN,
            f"{job_id} ({source}); coverage {coverage}; " + "; ".join(problems),
        )

    def connector_edits(self) -> None:
        S = "history"
        before = self.records.get("PIN")
        if before is None or before.status != 200 or not self.connectors:
            self.report.record(
                S, "A5: connector edit and delete", SKIP, "no PIN record"
            )
            return
        edits = {
            "pg": {
                "name": f"{self.gate_id}-pg-renamed",
                "description": "renamed after the job",
                "connection_url": f"postgresql://other@{self.gate_id}-pg2.invalid:5433/x",
            },
            "echo": {
                "name": f"{self.gate_id}-echo-renamed",
                "description": "renamed after the job",
            },
        }
        statuses = []
        for label, body in edits.items():
            if label in self.connectors:
                status, _ = self.call(
                    self.admin or "",
                    "PUT",
                    f"/api/datasources/{self.connectors[label]}",
                    body,
                )
                statuses.append(f"{label} {status}")
                if status == 200:
                    self.connector_names[label] = body["name"]
        edited = self.get_record(self.admin or "", self.jobs["PIN"])
        self.report.check(
            S,
            "A5: after the connectors were edited the record's bytes are unchanged",
            edited.status == 200 and edited.body == before.body,
            f"edits {statuses}; {edited.status} sha {edited.sha[:12]} vs {before.sha[:12]}",
        )
        statuses = []
        for label, connector in self.connectors.items():
            status, _ = self.call(
                self.admin or "", "DELETE", f"/api/datasources/{connector}"
            )
            statuses.append(f"{label} {status}")
            if status in (200, 204, 404):
                self.deleted_connectors.add(label)
        deleted = self.get_record(self.admin or "", self.jobs["PIN"])
        self.report.check(
            S,
            "A5: after the connectors were deleted the record's bytes are unchanged",
            deleted.status == 200 and deleted.body == before.body,
            f"deletes {statuses}; {deleted.status} sha {deleted.sha[:12]} vs {before.sha[:12]}",
        )

    # -- 11. audit (A6) --------------------------------------------------------
    def audit_gap(self) -> None:
        S = "audit"
        before = self.records.get("SL")
        if before is None or before.status != 200 or "SL" not in self.parsed:
            self.report.record(
                S, "A6: the gate's own audit rows deleted", SKIP, "no SL record"
            )
            return
        job = f"{sql_literal(self.jobs['SL'])}::uuid"
        counts = self.audit_psql(
            f"WITH r AS (DELETE FROM llm_requests WHERE job_id = {job} RETURNING 1), "
            f"a AS (DELETE FROM agent_audit WHERE job_id = {job} RETURNING 1) "
            "SELECT (SELECT count(*) FROM r) || ' ' || (SELECT count(*) FROM a)"
        )
        after = self.get_record(self.admin or "", self.jobs["SL"])
        problems, document = (
            envelope_problems(after.body)
            if after.status == 200
            else (
                [f"{after.status} {after.body[:200]!r}"],
                None,
            )
        )
        if document is not None:
            problems += audit_gap_problems(
                self.parsed["SL"]["record"], document["record"]
            )
        late = self.audit_psql(
            f"SELECT count(*) FROM llm_requests WHERE job_id = {job}"
        )
        status = PASS if not problems else FAIL
        if problems and late not in ("", "0"):
            status = INCONCLUSIVE
        self.report.record(
            S,
            "A6: with the job's audit rows deleted, model_inputs is null for no_rows and the rest is the same",
            status,
            f"deleted llm_requests/agent_audit {counts}; rows since {late}; "
            + "; ".join(problems),
        )

    def audit_replicas(self) -> int:
        out = self.kube(
            ["get", "statefulset", AUDIT_STATEFULSET, "-o", "jsonpath={.spec.replicas}"]
        ).strip()
        return int(out or "1")

    def audit_outage(self) -> None:
        """The audit store down for the whole cluster (the owner's go), the
        record route 503, then back. Restored in a finally."""
        S = "audit"
        before = self.records.get("PIN")
        if before is None or before.status != 200:
            self.report.record(S, "A6: the audit store down", SKIP, "no PIN record")
            return
        replicas = self.audit_replicas()
        if replicas < 1:
            self.report.record(
                S, "A6: the audit store down", INCONCLUSIVE, "it is already at 0"
            )
            return
        self.kube(
            [
                "annotate",
                "statefulset",
                AUDIT_STATEFULSET,
                "--overwrite",
                f"{AUDIT_HOLD_ANNOTATION}={self.gate_id}:{replicas}",
            ]
        )
        self.audit_hold = (replicas, False)
        try:
            self.kube(["scale", "statefulset", AUDIT_STATEFULSET, "--replicas=0"])
            deadline = time.monotonic() + self.args.outage_timeout
            gone = False
            while time.monotonic() < deadline:
                rc, _out, _err = self.kube_rc(
                    ["get", "pod", AUDIT_POD, "-o", "name"], timeout=60
                )
                if rc:
                    gone = True
                    break
                time.sleep(5)
            down = Fetched(-1, {}, b"")
            while gone and time.monotonic() < deadline:
                down = self.fetch(
                    self.admin or "", f"/api/jobs/{self.jobs['PIN']}/run-record"
                )
                if down.status == 503:
                    break
                time.sleep(10)
            self.report.check(
                S,
                "A6: with the audit store down the record route answers 503 and serves no record",
                gone and down.status == 503,
                f"pod gone {gone}; {down.status} {down.body[:200]!r}",
            )
        finally:
            self.restore_audit()
        back = Fetched(-1, {}, b"")
        deadline = time.monotonic() + self.args.outage_timeout
        while time.monotonic() < deadline:
            back = self.fetch(
                self.admin or "", f"/api/jobs/{self.jobs['PIN']}/run-record"
            )
            if back.status == 200:
                break
            time.sleep(10)
        self.report.check(
            S,
            "A6: with the audit store back the same record is served again",
            back.status == 200 and back.body == before.body,
            f"{back.status} sha {back.sha[:12]} vs {before.sha[:12]}",
        )

    def restore_audit(self) -> None:
        """Scale the audit store back to what it was, wait until it is
        Ready, drop the annotation. Safe to call twice."""
        if self.audit_hold is None or self.audit_hold[1]:
            return
        replicas = self.audit_hold[0]
        self.kube(["scale", "statefulset", AUDIT_STATEFULSET, f"--replicas={replicas}"])
        self.audit_hold = (replicas, True)
        rc, _out, err = self.kube_rc(
            ["rollout", "status", f"statefulset/{AUDIT_STATEFULSET}", "--timeout=300s"],
            timeout=330,
        )
        self.kube_rc(
            ["annotate", "statefulset", AUDIT_STATEFULSET, f"{AUDIT_HOLD_ANNOTATION}-"]
        )
        self.report.check(
            "audit",
            f"the audit store is scaled back to {replicas} and Ready",
            rc == 0,
            err[-200:] if rc else f"{AUDIT_STATEFULSET} {replicas}",
        )

    # -- 12. builds (A4) -------------------------------------------------------
    def two_builds(self) -> None:
        S = "builds"
        for label, lane in (("B_SL", "stateless"), ("B_PIN", "pinned")):
            status, job = self.create_job(label, lane, description=LONG_TASK)
            ok = status in (200, 201) and label in self.jobs
            self.report.check(
                S, f"A4: job {label} is admitted", ok, f"{status} {str(job)[:160]}"
            )
            if ok:
                self.wait_job_workspace(label)
                self.pause_after_first_start(label)
        paused = [
            label
            for label in ("B_SL", "B_PIN")
            if (self.job_rows.get(label) or {}).get("status") == "paused"
        ]
        if not paused:
            self.report.record(
                S, "A4: two builds", INCONCLUSIVE, "no job could be paused"
            )
            return
        # The old build, as the pods showed it (never the start rows): the
        # executor that held B_SL's lease, B_PIN's agent, every executor now.
        old = {
            digest
            for label, holders, container in (
                ("B_SL", self.leased_by, EXECUTOR_CONTAINER),
                ("B_PIN", self.assigned, "agent"),
            )
            if label in self.jobs
            for name in holders.get(self.jobs[label], set())
            if (digest := container_digest(self.seen.get(name), container))
        }
        old |= {
            d
            for p in self.executor_pods()
            if (d := container_digest(p, EXECUTOR_CONTAINER))
        }
        agent_image = self.agent_env("AGENT_IMAGE")[0]
        print(
            "\n" + "=" * 72 + "\n"
            f"A4 NEEDS YOU NOW ({self.gate_id}): change a byte in a file under src/agent/\n"
            "(for example a comment; identical bytes give the same image), so that\n"
            "Tilt rebuilds the agent image. The gate waits up to "
            f"{self.args.rebuild_timeout} s for the\n"
            "stateless executors to run another imageID, then resumes the jobs.\n"
            f"Old digests: {sorted(d[:19] for d in old)}; AGENT_IMAGE {agent_image}\n"
            + "=" * 72
            + "\n",
            flush=True,
        )
        deadline = time.monotonic() + self.args.rebuild_timeout
        done, detail = False, ""
        while time.monotonic() < deadline:
            self.observe()
            done, detail = rebuild_done(old, self.executor_pods(fresh=True))
            if done:
                break
            time.sleep(10)
        self.report.check(
            S,
            "A4: the agent image was rebuilt and every stateless executor runs another imageID",
            done,
            f"{detail}; AGENT_IMAGE now {self.agent_env('AGENT_IMAGE')[0]}",
        )
        if not done:
            return
        self.await_orchestrator_bounce()
        if "B_SL" in paused:
            self.resume("B_SL")
            self.two_starts("B_SL", "stateless_executor", old)
        if "B_PIN" in paused:
            busy = self.busy_agents(exclude=self.jobs["B_PIN"])
            self.observe()
            pinned = self.kube_json(
                ["get", "pods", "-l", "app=srw-agent,srw/purpose=job"]
            ).get("items")
            victims = idle_old_pinned_pods(
                [pod_facts(p) for p in pinned or []], old, busy
            )
            for name in victims:
                self.kube_rc(["delete", "pod", name, "--wait=false"], timeout=60)
            self.report.record(
                S,
                "A4: idle srw-agent-j-* pods on the old image deleted",
                NOTE,
                victims or "none",
            )
            self.resume("B_PIN")
            self.two_starts("B_PIN", "agent", old)

    def await_orchestrator_bounce(self) -> None:
        """Tilt's agent rebuild changes the ConfigMap, and the Reloader then
        replaces the orchestrator, some time after the executors rolled.
        Wait for that replacement (up to :data:`BOUNCE_GRACE_SECONDS`), then
        until the new pods have settled, and record them: the pods from here
        on are the new ones, which is not a disturbance."""
        before = list(self.orchestrator_pods)
        deadline = time.monotonic() + BOUNCE_GRACE_SECONDS
        replaced = False
        while time.monotonic() < deadline:
            try:
                _deployment, pods = self.orchestrator_state()
            except GateError:
                pods = []
            if pods and orchestrator_identity(pods) != before:
                replaced = True
                break
            time.sleep(10)
        self.report.record(
            "builds",
            "A4: the orchestrator after the rebuild",
            NOTE,
            "replaced by the rebuild"
            if replaced
            else f"not replaced within {BOUNCE_GRACE_SECONDS} s",
        )
        self.wait_orchestrator_settled(
            title="A4: the orchestrator settled again after the rebuild"
        )

    def executor_pods(self, *, fresh: bool = False) -> list[dict[str, Any]]:
        if fresh:
            pods = (
                self.kube_json(["get", "pods", "-l", f"app={EXECUTOR_LABEL}"]).get(
                    "items"
                )
                or []
            )
            return [pod_facts(p) for p in pods]
        return [
            p
            for p in self.seen.values()
            if (p.get("labels") or {}).get("app") == EXECUTOR_LABEL
        ]

    def busy_agents(self, *, exclude: str) -> set[str]:
        raw = self.psql(
            "SELECT coalesce(string_agg(a.hostname, ','), '') FROM agents a JOIN jobs j "
            "ON j.id = a.current_job_id WHERE j.status = 'processing' "
            f"AND j.id <> {sql_literal(exclude)}::uuid"
        )
        return {name for name in raw.split(",") if name}

    def start_rows(self, label: str) -> int:
        raw = self.psql(
            "SELECT count(*) FROM run_record_starts WHERE job_id = "
            f"{sql_literal(self.jobs[label])}::uuid"
        )
        return int(raw or "0")

    def pause_after_first_start(self, label: str) -> None:
        S = "builds"
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline and self.start_rows(label) < 1:
            self.observe()
            if self.job_status(label).get("status") in FINAL_JOB_STATUSES:
                break
            time.sleep(5)
        status, body = self.call(
            self.admin or "", "PUT", f"/api/jobs/{self.jobs[label]}/pause", {}
        )
        deadline = time.monotonic() + 600
        row: dict[str, Any] = {}
        while time.monotonic() < deadline:
            self.observe()
            row = self.job_status(label)
            if row.get("status") in (*FINAL_JOB_STATUSES, "paused"):
                break
            time.sleep(5)
        state = row.get("status")
        self.report.record(
            S,
            f"A4: job {label} is paused after its first start",
            PASS if state == "paused" else INCONCLUSIVE,
            f"pause {status} {str(body)[:120]}; now {state}; start rows {self.start_rows(label)}",
        )

    def resume(self, label: str) -> None:
        """Resume; a pinned job whose old pod was just deleted may be refused
        until its agent counts as gone, so a refusal is tried again."""
        deadline = time.monotonic() + 300
        status, body = -1, None
        while time.monotonic() < deadline:
            status, body = self.call(
                self.admin or "", "POST", f"/api/jobs/{self.jobs[label]}/resume", {}
            )
            if status in (200, 201, 202):
                break
            time.sleep(20)
        self.report.check(
            "builds",
            f"A4: job {label} is resumed after the rebuild",
            status in (200, 201, 202),
            f"{status} {str(body)[:200]}",
        )
        # A resumed job reads ``paused`` until the dispatcher or an executor
        # takes it again, and wait_jobs stops on ``paused``: wait for the
        # second start row first. That can take minutes on the pinned lane:
        # with its old idle pod deleted, the job waits for its claim to
        # expire before a new agent resumes it (the fourth live run: 3.5 min,
        # with the status leaving ``paused`` and coming back on the way).
        before = self.start_rows(label)
        deadline = time.monotonic() + max(600, self.args.run_timeout // 2)
        while time.monotonic() < deadline:
            if self.start_rows(label) > before:
                break
            self.observe()
            if self.job_status(label).get("status") in FINAL_JOB_STATUSES:
                break
            time.sleep(5)
        self.wait_jobs([label], section="builds")

    def two_starts(self, label: str, role: str, old: set[str]) -> None:
        S = "builds"
        fetched = self.get_record(self.admin or "", self.jobs[label])
        problems, document = (
            envelope_problems(fetched.body)
            if fetched.status == 200
            else (
                [f"{fetched.status}"],
                None,
            )
        )
        starts = [
            s
            for s in ((document or {}).get("record") or {}).get("starts") or []
            if isinstance(s, dict)
        ]
        # The main container only: the old set holds the main containers'
        # digests, and an init container (wait-for-orchestrator) keeps its
        # image across a rebuild of the agent.
        main = EXECUTOR_CONTAINER if role == "stateless_executor" else "agent"
        digests = [
            role_digests(s.get("images") or [], role, container=main) for s in starts
        ]
        if len(starts) < 2:
            problems.append(f"{len(starts)} starts")
        else:
            first, last = digests[0], digests[-1]
            if not first or not last or first == last:
                problems.append("the first and the last start show the same imageIDs")
            if not first <= old:
                problems.append("the first start is not on the old image")
            if last & old:
                problems.append("the last start is still on the old image")
            pod = self.seen.get(str((starts[-1].get("agent") or {}).get("pod_name")))
            if pod is not None:
                problems += image_problems(
                    pod["containers"], starts[-1].get("images") or [], role
                )
        self.report.check(
            S,
            f"A4 {label}: two starts whose {role} imageIDs differ, old then new, each its pod's",
            not problems,
            "; ".join(problems)
            or " -> ".join(str(sorted(d[:19] for d in ds)) for ds in digests),
        )

    # -- 13. cleanup -----------------------------------------------------------
    def gone(self, path: str, *, wait: int = 0) -> bool:
        deadline = time.monotonic() + wait
        while True:
            status, _body = self.call(self.admin or "", "GET", path)
            if status == 404:
                return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(5)

    def remove_job(self, job_id: str) -> bool:
        self.call(self.admin or "", "PUT", f"/api/jobs/{job_id}/cancel", {})
        path = f"/api/jobs/{job_id}"
        status, _body = self.call(self.admin or "", "DELETE", path, timeout=180)
        if status in (200, 202, 204, 404) or status < 0:
            if self.gone(path, wait=180):
                return True
        if job_id in self.sql_jobs:
            self.psql(f"DELETE FROM jobs WHERE id = {sql_literal(job_id)}")
            return True
        return self.gone(path, wait=120)

    def remove(self, path: str) -> bool:
        status, _body = self.call(self.admin or "", "DELETE", path, timeout=180)
        return status in (200, 202, 204, 404)

    def remove_project(self, tag: str, project: str) -> bool:
        path = f"/api/projects/{project}"
        deadline = time.monotonic() + 180
        while True:
            status, _body = self.call(self.admin or "", "DELETE", path, timeout=180)
            if status in (200, 202, 204, 404) and self.gone(path, wait=120):
                return True
            if status == 400:
                self.archived.append(
                    f"project {tag} {project} (a user's default project: archived)"
                )
                return True
            if status != 409 or time.monotonic() >= deadline:
                return False
            time.sleep(10)

    def discover(self) -> None:
        """What a run with this gate id left behind, from the database."""
        lit = sql_literal
        users = [
            row
            for row in self.psql(
                "SELECT id FROM users WHERE email LIKE "
                f"{lit(self.gate_id + '-%@example.invalid')} ORDER BY created_at"
            ).splitlines()
            if _UUID.match(row)
        ]
        for index, user in enumerate(users):
            self.people["M" if index == 0 else f"M{index}"] = {"id": user, "token": ""}
        for row in self.psql(
            "SELECT id || '|' || name FROM projects WHERE name LIKE "
            f"{lit(self.gate_id + ' %')} OR name LIKE {lit(self.gate_id + '-%')}"
        ).splitlines():
            project, _, name = row.partition("|")
            if _UUID.match(project):
                self.projects[name] = project
        owners = " OR ".join(
            [f"user_id = {lit(u)}::uuid" for u in users]
            + [f"project_id = {lit(p)}::uuid" for p in self.projects.values()]
        )
        if owners:
            for index, job in enumerate(
                row
                for row in self.psql(f"SELECT id FROM jobs WHERE {owners}").splitlines()
                if _UUID.match(row)
            ):
                self.jobs[f"found-{index + 1}"] = job
        # Only A8's job is made by SQL (tagged in its task); only it may be
        # removed by SQL when the API refuses.
        self.sql_jobs = [
            row
            for row in self.psql(
                f"SELECT id FROM jobs WHERE description LIKE {lit(self.gate_id + ' A8 %')}"
            ).splitlines()
            if _UUID.match(row)
        ]
        for index, connector in enumerate(
            row
            for row in self.psql(
                # The knowledge base SRW keeps for a project (the viewer's
                # default project gets one) goes with its project; deleting
                # it alone is refused (409).
                f"SELECT id FROM datasources WHERE name LIKE {lit(self.gate_id + '-%')} "
                "AND type <> 'kb'"
            ).splitlines()
            if _UUID.match(row)
        ):
            self.connectors[f"found-{index + 1}"] = connector
        self.catalog_model_id = self.psql(
            f"SELECT coalesce(string_agg(id::text, ','), '') FROM models WHERE model_id LIKE {lit(self.gate_id + '-%')}"
        )
        self.endpoint_id = self.psql(
            "SELECT coalesce(string_agg(id::text, ','), '') FROM llm_endpoints WHERE "
            f"user_id IS NULL AND label LIKE {lit(self.gate_id + ' %')}"
        )
        self.override_row = self.psql(
            f"SELECT count(*) FROM config_overrides WHERE name = {lit(self.gate_id)}"
        ) not in ("", "0")
        rc, out, _err = self.kube_rc(
            ["get", "statefulset", AUDIT_STATEFULSET, "-o", "json"], timeout=60
        )
        if rc == 0:
            annotations = (json.loads(out or "{}").get("metadata") or {}).get(
                "annotations"
            ) or {}
            hold = str(annotations.get(AUDIT_HOLD_ANNOTATION) or "")
            gate, _, replicas = hold.partition(":")
            if gate == self.gate_id and replicas.isdigit():
                self.audit_hold = (int(replicas), False)
        self.report.record(
            "cleanup",
            f"found what run {self.gate_id} left",
            NOTE,
            f"users {len(users)}, projects {sorted(self.projects)}, jobs {len(self.jobs)}, "
            f"connectors {len(self.connectors)}, model {bool(self.catalog_model_id)}, "
            f"endpoint {bool(self.endpoint_id)}, override row {self.override_row}, "
            f"audit hold {self.audit_hold}",
        )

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

        lit = sql_literal
        step("restore the audit store", self.restore_audit)
        if self.override_row:
            step(
                "delete the override row",
                lambda: self.psql(
                    f"DELETE FROM config_overrides WHERE name = {lit(self.gate_id)} "
                    "AND kind = 'guardrails'"
                )
                is not None,
            )
        if self.args.keep:
            return problems
        step("log the admin in again", self.login_admin)
        for job_id in self.jobs.values():
            step(f"delete job {job_id}", lambda job_id=job_id: self.remove_job(job_id))
        for job_id in self.sql_jobs:
            if job_id not in self.jobs.values():
                step(
                    f"delete job {job_id}",
                    lambda job_id=job_id: self.remove_job(job_id),
                )
        for label, connector in self.connectors.items():
            if label not in self.deleted_connectors:
                step(
                    f"delete connector {label}",
                    lambda connector=connector: self.remove(
                        f"/api/datasources/{connector}"
                    ),
                )
        for model in [m for m in self.catalog_model_id.split(",") if m]:
            step(
                f"delete catalog model {model}",
                lambda model=model: self.remove(f"/api/admin/providers/models/{model}"),
            )
        for endpoint in [e for e in self.endpoint_id.split(",") if e]:
            step(
                f"delete endpoint {endpoint}",
                lambda endpoint=endpoint: self.remove(
                    f"/api/admin/providers/endpoints/{endpoint}"
                ),
            )
        for tag, project in self.projects.items():
            step(
                f"delete project {tag} {project}",
                lambda tag=tag, project=project: self.remove_project(tag, project),
            )
        if self.people:
            # Revoke first: a delete that a reference refuses must not leave
            # the token alive.
            step(
                "revoke and delete the tokens, suspend the users",
                lambda: self.psql(
                    f"UPDATE auth_tokens SET revoked_at = now() WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL;\n"
                    f"UPDATE users SET is_approved = false WHERE email LIKE {lit(self.gate_id + '-%@example.invalid')};\n"
                    + "".join(
                        f"UPDATE projects SET status = 'archived' WHERE id = {lit(p)} AND status <> 'archived';\n"
                        for p in self.projects.values()
                    )
                    + f"DELETE FROM auth_tokens WHERE name LIKE {lit(self.gate_id + '-%')};\n"
                )
                is not None,
            )
        for problem in problems:
            print(f"cleanup: {problem} failed", flush=True)
        return problems

    def residue(self) -> list[str]:
        lit = sql_literal
        left = []
        if self.override_row and self.psql(
            f"SELECT count(*) FROM config_overrides WHERE name = {lit(self.gate_id)}"
        ) not in ("", "0"):
            left.append("the guardrails override row")
        if self.audit_hold is not None:
            replicas = self.audit_replicas()
            if replicas != self.audit_hold[0]:
                left.append(f"{AUDIT_STATEFULSET} at {replicas} replicas")
        if self.args.keep:
            return left
        jobs = [*self.jobs.values(), *self.sql_jobs]
        if jobs:
            count = self.psql(
                "SELECT count(*) FROM jobs WHERE id IN ("
                + ", ".join(lit(j) for j in jobs)
                + ")"
            )
            if count not in ("", "0"):
                left.append(f"{count} jobs")
        count = self.psql(
            f"SELECT count(*) FROM datasources WHERE name LIKE {lit(self.gate_id + '-%')} "
            "AND (type <> 'kb' OR NOT EXISTS (SELECT 1 FROM projects p WHERE "
            "p.status = 'archived' AND datasources.name LIKE p.name || ' %'))"
        )
        if count not in ("", "0"):
            left.append(f"{count} connectors")
        count = self.psql(
            f"SELECT (SELECT count(*) FROM models WHERE model_id LIKE {lit(self.gate_id + '-%')}) + "
            f"(SELECT count(*) FROM llm_endpoints WHERE label LIKE {lit(self.gate_id + ' %')})"
        )
        if count not in ("", "0"):
            left.append(f"{count} catalog models or endpoints")
        deletable = [
            p for p in self.projects.values() if not any(p in a for a in self.archived)
        ]
        for project in deletable:
            if self.psql(
                f"SELECT count(*) FROM projects WHERE id = {lit(project)}"
            ) not in ("", "0"):
                left.append(f"project {project}")
        tokens = self.psql(
            f"SELECT count(*) FROM auth_tokens WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL"
        )
        if tokens not in ("", "0"):
            left.append(f"{tokens} live tokens")
        return left

    def finish(self) -> None:
        problems = self.cleanup()
        try:
            residue = self.residue()
        except Exception as exc:
            residue = [f"residue check failed: {type(exc).__name__}: {exc}"]
        if self.args.keep:
            self.left = residue + [
                f"kept (--keep): jobs {self.jobs}, connectors {self.connectors}, projects "
                f"{self.projects}, model {self.catalog_model_id}, endpoint {self.endpoint_id}"
            ]
        else:
            self.left = (
                residue
                + self.archived
                + [
                    f"user {person['id']} of {self.gate_id} (suspended; no route deletes a user)"
                    for person in self.people.values()
                ]
            )
        self.report.check(
            "cleanup",
            "nothing this run created is left"
            if not self.args.keep
            else "the shared state is restored",
            not problems and not residue,
            "; ".join([*problems, *residue]) or "users suspended, tokens deleted",
        )

    # -- the run --------------------------------------------------------------
    def run(self) -> int:
        print(f"gate {self.gate_id}", flush=True)
        try:
            self.preflight()
        except SafetyError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            self.write_ledger()
            return 2
        try:
            if self.section("setup", self.setup):
                self.section("runs", self.runs)
                for name, step in (
                    ("document", self.document),
                    ("software", self.software),
                    ("connectors", self.connectors_check),
                    ("inputs", self.inputs),
                    ("readers", self.readers),
                    ("surfaces", self.surfaces),
                    ("history", self.history),
                ):
                    self.section(name, step)
                self.checkpoint("the audit checks")
                self.section("audit", self.audit_gap)
                if self.args.audit_outage:
                    self.section("audit", self.audit_outage)
                else:
                    self.report.record(
                        "audit",
                        "A6: the audit store down",
                        SKIP,
                        "--audit-outage not given",
                    )
                self.checkpoint("the two builds")
                if self.args.skip_two_builds:
                    self.report.record(
                        "builds", "A4: two builds", SKIP, "--skip-two-builds"
                    )
                else:
                    self.section("builds", self.two_builds)
            else:
                self.report.record(
                    "runs", "jobs and checks", SKIP, "the fixtures were not created"
                )
        finally:
            self.checkpoint("the cleanup")
            self.section("cleanup", self.finish)
            self.save_evidence()
            self.write_ledger()
            shutil.rmtree(self.work, ignore_errors=True)
        print(f"{self.gate_id}: {self.report.summary()}", flush=True)
        if self.report.disturbed:
            print(f"DISTURBED: {self.report.disturbed}. Run again.", flush=True)
        return 1 if self.report.failed else 0

    def cleanup_only(self) -> int:
        print(f"cleanup of gate {self.gate_id}", flush=True)
        try:
            self.local_guard()
        except SafetyError as exc:
            print(f"refused: {exc}", file=sys.stderr)
            self.write_ledger()
            return 2
        try:
            if self.section("cleanup", self.discover):
                self.section("cleanup", self.finish)
        finally:
            self.write_ledger()
            shutil.rmtree(self.work, ignore_errors=True)
        print(f"{self.gate_id}: {self.report.summary()}", flush=True)
        return 1 if self.report.failed else 0

    def ledger_path(self) -> Path:
        if self.args.ledger:
            return Path(self.args.ledger)
        base = Path(
            os.environ.get("SRW_GATE_EVIDENCE_DIR")
            or Path(tempfile.gettempdir()) / "srw-gates"
        )
        return base / "run-record" / f"{self.gate_id}.md"

    def save_evidence(self) -> None:
        """The served records next to the ledger, for the vault's check
        note: only those no seeded secret was found in."""
        ledger = self.ledger_path()
        for label, fetched in self.records.items():
            if fetched.status != 200 or secrets_found(fetched.body, self.seeded):
                continue
            try:
                ledger.parent.mkdir(parents=True, exist_ok=True)
                ledger.with_name(
                    f"{ledger.stem}-{label}-{self.jobs[label][:8]}.json"
                ).write_bytes(fetched.body)
            except OSError:
                pass

    def write_ledger(self) -> None:
        meta = {
            "commit": checkout_commit(),
            "command": " ".join(
                ["scripts/k3d-run-record-gate.py", *getattr(self.args, "argv", [])]
            ),
            "model": self.args.model,
            "context": f"{self.args.context}/{self.args.namespace}",
            "jobs": ", ".join(f"{k} {v}" for k, v in self.jobs.items()),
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
    p.add_argument(
        "--echo-host",
        default="one.one.one.one",
        help="the echo connector's declared egress host",
    )
    p.add_argument("--echo-port", type=int, default=443)
    p.add_argument(
        "--cli-server", default="https://api.localhost", help="SRW_API_URL for srw"
    )
    p.add_argument(
        "--cli-binary", default="", help="a built srw; built from cli/ if empty"
    )
    p.add_argument(
        "--old-job", default="", help="A8: a job id from before the migration"
    )
    p.add_argument(
        "--skip-two-builds",
        action="store_true",
        help="skip A4, which needs an agent rebuild by hand",
    )
    p.add_argument(
        "--audit-outage",
        action="store_true",
        help="A6: scale the audit store to 0 for the whole cluster, then back (owner's go)",
    )
    p.add_argument(
        "--skip-cockpit", action="store_true", help="A10 without the browser"
    )
    p.add_argument("--run-timeout", type=int, default=900, help="seconds for the jobs")
    p.add_argument(
        "--rebuild-timeout",
        type=int,
        default=1800,
        help="A4: seconds to wait for the rebuild",
    )
    p.add_argument(
        "--outage-timeout",
        type=int,
        default=300,
        help="A6: seconds for each outage step",
    )
    p.add_argument(
        "--settle-seconds",
        type=int,
        default=SETTLE_SECONDS,
        help="how long the orchestrator pod must have been Ready",
    )
    p.add_argument(
        "--settle-timeout", type=int, default=600, help="seconds to wait for that"
    )
    p.add_argument("--ledger", default="", help="the Markdown ledger's path")
    p.add_argument(
        "--keep",
        action="store_true",
        help="leave the fixtures (the override row and the audit store are always restored)",
    )
    p.add_argument(
        "--cleanup-only",
        action="store_true",
        help="remove what the run --gate-id left behind; needs --confirm",
    )
    return p


def refusal(args: argparse.Namespace) -> str | None:
    if args.context != LOCAL_CONTEXT:
        return f"--context must be {LOCAL_CONTEXT}"
    if args.namespace != LOCAL_NAMESPACE:
        return f"--namespace must be {LOCAL_NAMESPACE}"
    if args.run and args.cleanup_only:
        return "--cleanup-only replaces --run"
    if (args.run or args.cleanup_only) and args.confirm != LOCAL_CONFIRMATION:
        return f"--run and --cleanup-only need --confirm {LOCAL_CONFIRMATION}"
    if args.confirm and not (args.run or args.cleanup_only):
        return "--confirm without --run or --cleanup-only"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like rrg-<8 hex digits>"
    if args.cleanup_only and not args.gate_id:
        return "--cleanup-only needs the --gate-id of the run to clean up"
    if not _MODEL.match(args.model):
        return "--model is malformed"
    if not re.fullmatch(r"[a-z][a-z0-9._-]{0,63}", args.admin_user):
        return "--admin-user is malformed"
    if not _HOST.match(args.echo_host):
        return "--echo-host must be a host name or an IPv4 address"
    if not 1 <= args.echo_port <= 65535:
        return "--echo-port must be a port"
    server = urllib.parse.urlsplit(args.cli_server)
    if server.scheme != "https" or not (
        server.hostname in ("localhost", "127.0.0.1")
        or str(server.hostname).endswith(".localhost")
    ):
        return "--cli-server must be an https URL on localhost or *.localhost"
    if args.old_job and not _UUID.match(args.old_job):
        return "--old-job must be a job UUID"
    if not 120 <= args.run_timeout <= 3600:
        return "--run-timeout must be 120 to 3600 seconds"
    if not 120 <= args.rebuild_timeout <= 7200:
        return "--rebuild-timeout must be 120 to 7200 seconds"
    if not 60 <= args.outage_timeout <= 1800:
        return "--outage-timeout must be 60 to 1800 seconds"
    if not 0 <= args.settle_seconds <= 1800:
        return "--settle-seconds must be 0 to 1800"
    if not 30 <= args.settle_timeout <= 3600:
        return "--settle-timeout must be 30 to 3600 seconds"
    return None


def plan(args: argparse.Namespace) -> str:
    base = os.environ.get("SRW_GATE_EVIDENCE_DIR") or str(
        Path(tempfile.gettempdir()) / "srw-gates"
    )
    return PLAN.format(
        confirm=LOCAL_CONFIRMATION,
        context=args.context,
        settle=args.settle_seconds,
        migration=MIGRATION,
        switch=OVERRIDE_SWITCH,
        model=args.model,
        echo_driver=ECHO_DRIVER,
        echo=f"{args.echo_host}:{args.echo_port}",
        header=CALLER_HEADER,
        cli_server=args.cli_server,
        cockpit=(
            "the Cockpit download is skipped (--skip-cockpit)"
            if args.skip_cockpit
            else 'the Cockpit job row menu\'s "Download run record" (Python Playwright, the admin)'
        ),
        outage=(
            OUTAGE_ON.format(statefulset=AUDIT_STATEFULSET)
            if args.audit_outage
            else OUTAGE_OFF
        ),
        builds=(
            BUILDS_OFF
            if args.skip_two_builds
            else BUILDS_ON.format(timeout=args.rebuild_timeout)
        ),
        ledger=args.ledger or f"{base}/run-record/<gate id>.md",
    ) + NEEDS.format(model=args.model, migration=MIGRATION)


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not (args.run or args.cleanup_only):
        print(plan(args))
        return 0
    args.argv = [
        "<redacted>" if index and argv[index - 1] == "--admin-password" else value
        for index, value in enumerate(argv)
    ]
    gate = Gate(args)
    return gate.cleanup_only() if args.cleanup_only else gate.run()


if __name__ == "__main__":
    sys.exit(main())
