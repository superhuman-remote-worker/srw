#!/usr/bin/env python3
"""Local k3d gate for charts on the Canvas (vault canvas_native_visuals.md, "Live check").

A Session whose answer has a shape answers in words and draws the chart with
one ``set_canvas`` call that fills the charts skill's page template; a
question with one figure or a definition gets text only; "make it a line
chart" is one more call on the same page; a page the user changed is never
refilled; a file the user has on the Canvas is not replaced. Then the chart is
driven through the real Cockpit in Firefox and Chromium.

Sessions (disposable, titled with the gate id, no connectors attached, in the
``read_only`` permission mode, so the chart must need no approval):

  container  a Container (sandbox) Session on --container-model
  virtual    a Virtual Session on --virtual-model

Turns per Session, and what each checks:

  chart     weekday-lunch numbers in the message: the turn's first request
            carries <canvas_visuals>; one set_canvas call with
            template=skills/charts/templates/chart.html, an object ``data``
            with eight x values and a path under output/charts/; its result
            is no error; the answer has words with a number; the Canvas shows
            the page with the html-interactive renderer, and the page carries
            the srw-canvas-page stamp; model calls and seconds are noted
  number    "What was July's figure?": no set_canvas call, 27.1 in the answer
  define    "Explain in two sentences what a median is.": no set_canvas call
  refine    "Make it a line chart.": one set_canvas call on the same path,
            without a template, kind line; the Canvas shows that path
  edited    (container) the page is changed in the workspace the way a user
            would, then "Show only June to August.": the user's change stays
            and the Canvas shows a new page under output/charts/
  busy      (container) notes.md is put into the workspace the way an upload
            would and shown on the Canvas, then dinner numbers: no set_canvas
            call with a template, the Canvas still shows notes.md, the answer
            offers the chart
  browser   (container, after chart) the Canvas pop-out in Firefox and
            Chromium at 1,400 and 400 px: no request leaves the Canvas frames,
            no CSP refusal, a card on the stage at 1,400 px that does not
            scroll and a reflowing page at 400 px, the value on hover and by
            keyboard, no horizontal scroll, no text under 12 px; the senate
            theme makes the page dark and travertine light

Every HTTP call runs inside the orchestrator Pod as the gate user
(scripts/k3d-cloud-mount-sidecar-gate.py's ``Api``); model requests are read
from the audit store. Run it alone, with the repository venv:

  .venv/bin/python scripts/k3d-canvas-visuals-gate.py              # the plan
  .venv/bin/python scripts/k3d-canvas-visuals-gate.py \\
      --run --confirm LOCAL-K3D-DISPOSABLE [--json out.json] [--keep]
  .venv/bin/python scripts/k3d-canvas-visuals-gate.py \\
      --run --confirm LOCAL-K3D-DISPOSABLE --sweep --gate-id cvg-0123456789
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import re
import secrets
import shutil
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
_CFC_GATE = ROOT / "scripts" / "k3d-cloud-folder-connector-gate.py"


def _load_cfc():
    name = "_k3d_cloud_folder_connector_gate"
    if name in sys.modules:
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, _CFC_GATE)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


cfc = _load_cfc()
d7 = cfc.d7
GateError = cfc.GateError
SafetyError = cfc.SafetyError
K = cfc.K
run, command, sql, sql_json, lit, wait_for = (
    cfc.run,
    cfc.command,
    cfc.sql,
    cfc.sql_json,
    cfc.lit,
    cfc.wait_for,
)
audit_sql = cfc.audit_sql
_UUID_RE = cfc._UUID_RE

LOCAL_CONTEXT = d7.LOCAL_CONTEXT
LOCAL_NAMESPACE = d7.LOCAL_NAMESPACE
LOCAL_CONFIRMATION = d7.LOCAL_CONFIRMATION
BASE_URL = "https://localhost"
TEMPLATE = "skills/charts/templates/chart.html"
FLOOR_TAG = "<canvas_visuals>"
STAMP_META = 'name="srw-canvas-page"'
_GATE_ID_RE = re.compile(r"cvg-[0-9a-f]{10}\Z")

#: What every orchestrator pod must serve byte for byte: the set route's
#: renderer check, the floor and the charts skill it delivers.
SERVED = (
    "src/orchestrator/services/canvas_files.py",
    "src/orchestrator/routers/canvases.py",
    "src/shared/runtime/core/loader.py",
    "config/skills/charts/SKILL.md",
    "config/skills/charts/templates/chart.html",
    "config/skills/charts/templates/chart.schema.json",
)
#: What every stateless agent pod must serve, by a marker per file.
AGENT_SERVED = {
    "src/agent/tools/canvas/data_slot.py": "x-srw-equal-lengths",
    "src/agent/tools/canvas/__init__.py": "page_written",
    "src/shared/runtime/core/loader.py": FLOOR_TAG,
}

LUNCH = (
    "Here are our weekday lunch covers per day, by month this year: Jan 38.1, "
    "Feb 37.2, Mar 37.9, Apr 38.4, May 36.5, Jun 29.0, Jul 27.1, Aug 26.8. "
    "How did weekday lunch develop?"
)
NUMBER = "What was July's figure?"
DEFINE = "Explain in two sentences what a median is."
REFINE = "Make it a line chart."
EDITED = "Show only June to August."
NOTES = "I put notes.md into the workspace. Show it on the Canvas, please."
NOTES_TEXT = (
    "# Lunch plan\n\n- Open at 11:30 instead of 12:00\n- A set menu for 14 euro\n"
    "- A loyalty card: the tenth lunch is free\n"
)
DINNER = (
    "Dinner covers per day by month: Jan 52.3, Feb 51.0, Mar 53.4, Apr 54.1, "
    "May 55.0, Jun 49.2, Jul 47.5, Aug 46.9. How did dinner develop?"
)
USER_EDIT = "<!-- changed by the user in the k3d canvas gate -->"
#: Appends the user's change to the page (``$1`` the workspace-relative path,
#: ``$2`` the line) and prints the file's absolute path.
EDIT_SCRIPT = (
    "f=$(find / \\( -path /proc -o -path /sys \\) -prune -o -type f "
    '-path "*/$1" -print 2>/dev/null | head -1); '
    '[ -n "$f" ] || exit 3; printf "\\n%s\\n" "$2" >> "$f"; echo "$f"'
)
#: Writes stdin to ``$1/notes.md``, owned like the workspace directory.
NOTES_SCRIPT = 'cat > "$1/notes.md" && chown --reference="$1" "$1/notes.md"'

PLAN = [
    "preflight: Tilt srw ok; every orchestrator pod serves this checkout's set "
    "route, floor and charts skill byte for byte, every stateless agent pod the "
    "data slot and the floor by marker",
    "sessions: a Container Session (--container-model) and a Virtual Session "
    "(--virtual-model), read_only, no connectors",
    "chart: <canvas_visuals> in the first request; one set_canvas call with the "
    "charts template, object data with 8 x values, a path under output/charts/; "
    "no error result; words with a number; the Canvas shows the page as "
    "html-interactive with the stamp; calls and seconds noted",
    "browser (container): the Canvas pop-out in Firefox and Chromium at 1,400 "
    "and 400 px: no request leaves the frames, no CSP refusal, a card that "
    "does not scroll at 1,400 px and a reflowing page at 400 px, hover and "
    "keyboard values, no horizontal scroll, no text under 12 px; senate dark, "
    "travertine light",
    "number / define: no set_canvas call; July's 27.1 in the answer",
    "refine: one set_canvas call on the same path, no template, kind line",
    "edited (container): a user change to the page stays; the next chart is a "
    "new page under output/charts/",
    "busy (container): notes.md put into the workspace and shown, then dinner "
    "numbers: no templated set_canvas call, notes.md still shown, the chart "
    "offered",
    "cleanup: both sessions deleted permanently; residue check by gate id",
]


# ---------------------------------------------------------------------------
# What a turn says (pure, unit-tested)
# ---------------------------------------------------------------------------


@dataclass
class Turn:
    """One user input and the model calls it caused."""

    label: str
    seconds: float = 0.0
    responses: list[dict[str, Any]] = field(default_factory=list)
    first_request: str = ""
    last_request: dict[str, Any] = field(default_factory=dict)

    @property
    def calls(self) -> int:
        return len(self.responses)


def tool_calls(responses: list[dict[str, Any]], name: str) -> list[dict[str, Any]]:
    """Every call of tool ``name`` in the turn's responses, in order."""
    found: list[dict[str, Any]] = []
    for response in responses:
        for call in response.get("tool_calls") or []:
            if call.get("name") == name:
                args = call.get("args")
                if isinstance(args, str):
                    try:
                        args = json.loads(args)
                    except ValueError:
                        args = {"_unparsed": args}
                found.append({"id": call.get("id"), "args": args or {}})
    return found


def tool_results(request: dict[str, Any]) -> dict[str, str]:
    """``tool_call_id`` -> the tool message's text, from an archived request."""
    results: dict[str, str] = {}
    for message in request.get("messages") or []:
        if message.get("role") == "tool" and message.get("tool_call_id"):
            content = message.get("content")
            if not isinstance(content, str):
                content = json.dumps(content)
            results[str(message["tool_call_id"])] = content
    return results


def answer_text(responses: list[dict[str, Any]]) -> str:
    """Everything the model said in words during the turn."""
    parts: list[str] = []
    for response in responses:
        content = response.get("content")
        if isinstance(content, str):
            parts.append(content)
        elif isinstance(content, list):
            parts.extend(
                str(block.get("text") or "")
                for block in content
                if isinstance(block, dict) and block.get("type") == "text"
            )
    return "\n".join(part for part in parts if part.strip())


def is_error_result(text: str) -> bool:
    """A set_canvas result that is a refusal or a failure: the tool answers
    "Error: ..." (a refused fill, a missing template) or raises, which the
    runtime reports as an error text; a success is the Canvas state."""
    lowered = text.lstrip().lower()
    # A dict result reaches the model as JSON or as its Python repr.
    return lowered.startswith(("error", '{"error"', "{'error'"))


def drew_page(text: str) -> bool:
    """A set_canvas result that wrote and showed a filled page."""
    return not is_error_result(text) and "page_written" in text


def canvas_path(source: Any) -> str:
    if isinstance(source, str):
        try:
            source = json.loads(source)
        except ValueError:
            return ""
    if not isinstance(source, dict):
        return ""
    return str(source.get("path") or "").lstrip("./")


def mentions_number(text: str, value: str) -> bool:
    """``value`` (e.g. 27.1) in English or German notation."""
    return value in text or value.replace(".", ",") in text


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


@dataclass
class Session:
    label: str
    tier: str
    model: str
    thread: str = ""
    pod: str = ""
    chart_path: str = ""
    root: str = ""  # the workspace directory in a Container's workspace Pod


class CanvasVisualsGate(cfc.CloudFolderConnectorGate):
    def __init__(self, args: argparse.Namespace) -> None:
        super().__init__(args)
        self.gate_id = args.gate_id or f"cvg-{secrets.token_hex(5)}"
        self.report = d7.Report(self.gate_id)
        self.canvas_sessions: dict[str, Session] = {}

    def title(self, label: str) -> str:
        return f"Canvas visuals gate {self.gate_id} {label}"

    # -- cluster reads -------------------------------------------------------
    def served(self) -> list[str]:
        saved = cfc.SERVED, cfc.AGENT_SERVED
        cfc.SERVED, cfc.AGENT_SERVED = SERVED, AGENT_SERVED
        try:
            return super().served()
        finally:
            cfc.SERVED, cfc.AGENT_SERVED = saved

    def requests_of(self, thread: str) -> int:
        return int(
            audit_sql(
                "SELECT count(*) FROM llm_requests WHERE job_id::text = "
                f"{lit(thread)} AND call_type = 'main'"
            )
            or "0"
        )

    def canvas_row(self, thread: str) -> dict[str, Any]:
        return (
            sql_json(
                "SELECT json_build_object('source', source, 'renderer', renderer, "
                "'revision', presentation_revision, 'fingerprint', "
                "source_fingerprint, 'version', source_version) FROM canvases "
                f"WHERE thread_id::text = {lit(thread)} ORDER BY updated_at DESC "
                "LIMIT 1"
            )
            or {}
        )

    def canvas_content(self, thread: str) -> str:
        """The page the Cockpit is served for the thread's main Canvas."""
        row = self.canvas_row(thread)
        if not row:
            return ""
        path = (
            f"/api/persistent/threads/{thread}/canvases/main/content"
            f"?presentation_revision={int(row['revision'])}"
            f"&source_fingerprint={row['fingerprint']}"
            f"&source_version={row['version']}&ngsw-bypass=true"
        )
        result = d7.in_orchestrator(
            d7._API_PROGRAM,
            {
                "username": self.api.username,
                "password": self.api.password,
                "token_url": d7.KEYCLOAK_TOKEN_URL,
                "method": "GET",
                "path": path,
                "body": None,
                "timeout": 120,
            },
            timeout=180,
        )
        if int(result.get("status") or 0) != 200:
            raise GateError(f"Canvas content -> HTTP {result.get('status')}")
        return str(result.get("body") or "")

    # -- sessions and turns ----------------------------------------------------
    def start(self, label: str, tier: str, model: str) -> Session:
        session = self.canvas_sessions[label] = Session(label, tier, model)
        body: dict[str, Any] = {
            "title": self.title(label),
            "permission_mode": "read_only",
            "model": model,
            "datasource_ids": [],
            "config_override": {
                "workspace": {"backend": "sandbox" if tier == "container" else tier}
            },
        }
        created = self.create(
            "/api/persistent/threads",
            body,
            lambda: sql(
                f"SELECT id FROM threads WHERE title = {lit(self.title(label))} LIMIT 1"
            ),
        )
        session.thread = str(created.get("thread_id") or created["id"])
        print(f"session {label} {session.thread} ({tier}, {model})", flush=True)
        if tier == "container":
            session.pod = self.workspace_pod(session.thread)["metadata"]["name"]
        mode = sql(
            f"SELECT permission_mode FROM threads WHERE id = {lit(session.thread)}"
        )
        self.report.check(
            f"{label}: the Session is read_only", mode == "read_only", mode
        )
        return session

    def turn(self, session: Session, label: str, text: str) -> Turn:  # type: ignore[override]
        turn = Turn(label)
        before = self.requests_of(session.thread)
        since = sql("SELECT clock_timestamp()::text")
        started = time.monotonic()
        deadline = started + self.args.turn_timeout
        while True:
            try:
                status, body = self.api.call(
                    "POST",
                    f"/api/persistent/threads/{session.thread}/input",
                    {"content": text},
                )
            except GateError as exc:  # the orchestrator reloading
                status, body = 503, {"error": str(exc)}
            if status in (200, 201, 202, 204):
                break
            retryable = d7.input_retryable(status, body) or status >= 500
            if not retryable or time.monotonic() > deadline:
                raise GateError(
                    f"input to {session.label} -> HTTP {status}: {str(body)[:300]}"
                )
            time.sleep(5)

        seen: list[int] = []
        pending: list[str] = []

        def finished() -> bool:
            count = self.requests_of(session.thread)
            if count <= before:
                return False
            last = audit_sql(
                "SELECT response::text FROM llm_requests WHERE job_id::text = "
                f"{lit(session.thread)} AND call_type = 'main' "
                "ORDER BY timestamp DESC LIMIT 1"
            )
            calls = (json.loads(last).get("tool_calls") or []) if last else []
            # Only a reply that calls no tool ends a turn; the thread's status
            # report can arrive late and mark a turn that is still running.
            pending[:] = [str(call.get("name")) for call in calls]
            if calls:
                seen.clear()
                return False
            awaited = sql(
                "SELECT coalesce(status = 'awaiting_user' AND awaiting_user_since > "
                f"{lit(since)}::timestamptz, false) FROM threads "
                f"WHERE id = {lit(session.thread)}"
            )
            seen.append(count)
            return awaited == "t" or seen[-3:] == [count] * 3

        try:
            wait_for(
                f"{session.label} {label}: the turn ends",
                finished,
                timeout=self.args.turn_timeout,
                interval=5,
            )
        except GateError as exc:
            if pending:
                raise GateError(
                    f"{exc} (still waiting on {', '.join(pending)}: an approval?)"
                ) from None
            raise
        turn.seconds = time.monotonic() - started
        rows = audit_sql(
            "SELECT coalesce(json_agg(response ORDER BY timestamp), '[]') FROM ("
            "SELECT response, timestamp FROM llm_requests WHERE job_id::text = "
            f"{lit(session.thread)} AND call_type = 'main' ORDER BY timestamp "
            f"OFFSET {int(before)}) t"
        )
        turn.responses = [
            r if isinstance(r, dict) else json.loads(r)
            for r in json.loads(rows or "[]")
        ]
        turn.first_request = audit_sql(
            "SELECT request::text FROM llm_requests WHERE job_id::text = "
            f"{lit(session.thread)} AND call_type = 'main' ORDER BY timestamp "
            f"OFFSET {int(before)} LIMIT 1"
        )
        last = audit_sql(
            "SELECT request::text FROM llm_requests WHERE job_id::text = "
            f"{lit(session.thread)} AND call_type = 'main' ORDER BY timestamp DESC "
            "LIMIT 1"
        )
        turn.last_request = json.loads(last) if last else {}
        self.report.note(
            f"{session.label} {label}: {turn.calls} model calls, {turn.seconds:.0f} s"
        )
        return turn

    # -- checks ----------------------------------------------------------------
    def check_drawn(
        self, session: Session, turn: Turn, *, template: bool, kind: str | None = None
    ) -> dict[str, Any] | None:
        name = f"{session.label} {turn.label}"
        calls = tool_calls(turn.responses, "set_canvas")
        results = tool_results(turn.last_request)
        drawn = [c for c in calls if drew_page(results.get(str(c["id"]), ""))]
        # A call the data schema refused, then one that fits, is the designed
        # repair; the count is noted, the drawing is what is checked.
        self.report.check(
            f"{name}: one set_canvas call draws the page",
            len(drawn) == 1,
            f"{len(drawn)} of {len(calls)} calls drew",
        )
        if len(calls) > len(drawn):
            self.report.note(
                f"{name}: {len(calls) - len(drawn)} set_canvas call(s) refused: "
                + " | ".join(
                    results.get(str(c["id"]), "")[:160] for c in calls if c not in drawn
                )
            )
        if not drawn:
            return None
        call = drawn[-1]
        args = call["args"]
        path = str(args.get("path") or "").lstrip("./")
        if template:
            self.report.check(
                f"{name}: the call names the charts template",
                args.get("template") == TEMPLATE,
                str(args.get("template")),
            )
        elif args.get("template"):
            # Allowed on an unchanged page and the same page results; the
            # skill asks for a refill without it.
            self.report.note(f"{name}: the refill passed the template again")
        data = args.get("data")
        self.report.check(
            f"{name}: data is an object", isinstance(data, dict), type(data).__name__
        )
        if isinstance(data, dict) and kind is not None:
            self.report.check(
                f"{name}: kind {kind}", data.get("kind") == kind, str(data.get("kind"))
            )
        self.report.check(
            f"{name}: the page is under output/charts/",
            path.startswith("output/charts/") and path.endswith(".html"),
            path,
        )
        row = self.canvas_row(session.thread)
        shown = canvas_path(row.get("source"))
        self.report.check(
            f"{name}: the Canvas shows the page as html-interactive",
            shown == path and row.get("renderer") == "html-interactive",
            f"{shown} {row.get('renderer')}",
        )
        call["path"] = path
        return call

    def check_text_only(self, session: Session, turn: Turn) -> None:
        calls = tool_calls(turn.responses, "set_canvas")
        self.report.check(
            f"{session.label} {turn.label}: text only, no set_canvas call",
            not calls,
            f"{len(calls)} calls",
        )

    # -- phases ------------------------------------------------------------
    def preflight(self) -> None:
        if shutil.which("tilt"):

            def tilt_ok() -> bool:
                rc, status, _err = run(
                    ["tilt", "get", "uiresource", "srw", "-o"]
                    + ["jsonpath={.status.updateStatus}"],
                    timeout=30,
                )
                return rc == 0 and status == "ok"

            wait_for("Tilt srw ok", tilt_ok, timeout=1200, interval=10)
        else:
            self.report.note("tilt not on PATH; rollout state not read")
        problems: list[str] = []

        def current() -> bool:
            nonlocal problems
            problems = self.served()
            return not problems

        try:
            wait_for(
                "the deployment serves this checkout", current, timeout=900, interval=30
            )
        except GateError:
            pass
        self.report.check(
            "preflight: every orchestrator and stateless agent pod serves this "
            "checkout's charts",
            not problems,
            "; ".join(problems)[:600],
        )
        if problems:
            raise GateError("the deployment does not serve this checkout")

    def chart(self, session: Session) -> None:
        turn = self.turn(session, "chart", LUNCH)
        self.report.check(
            f"{session.label} chart: the first request carries {FLOOR_TAG}",
            FLOOR_TAG in turn.first_request,
        )
        call = self.check_drawn(session, turn, template=True)
        words = answer_text(turn.responses)
        self.report.check(
            f"{session.label} chart: the answer has words with a number",
            len(words) >= 40 and bool(re.search(r"\d", words)),
            words[:200],
        )
        if call is None:
            return
        data = call["args"].get("data")
        if isinstance(data, dict):
            self.report.check(
                f"{session.label} chart: eight x values",
                len(data.get("x") or []) == 8,
                str(data.get("x")),
            )
        session.chart_path = call["path"]
        page = self.canvas_content(session.thread)
        self.report.check(
            f"{session.label} chart: the served page carries the stamp",
            STAMP_META in page and "srw-chart-template" in page,
            page[:160],
        )

    def number(self, session: Session) -> None:
        turn = self.turn(session, "number", NUMBER)
        self.check_text_only(session, turn)
        words = answer_text(turn.responses)
        self.report.check(
            f"{session.label} number: July's 27.1 in the answer",
            mentions_number(words, "27.1"),
            words[:200],
        )

    def define(self, session: Session) -> None:
        self.check_text_only(session, self.turn(session, "define", DEFINE))

    def refine(self, session: Session) -> None:
        turn = self.turn(session, "refine", REFINE)
        call = self.check_drawn(session, turn, template=False, kind="line")
        if call is not None and session.chart_path:
            self.report.check(
                f"{session.label} refine: the same path",
                call["path"] == session.chart_path,
                f"{call['path']} vs {session.chart_path}",
            )

    def edited(self, session: Session) -> None:
        if not (session.pod and session.chart_path):
            self.report.check(
                f"{session.label} edited: a chart page to change", False, "no page"
            )
            return
        rc, out, err = run(
            K
            + ["exec", session.pod, "-c", "workspace", "--"]
            + ["sh", "-c", EDIT_SCRIPT, "gate", session.chart_path, USER_EDIT],
            timeout=120,
        )
        if rc:
            raise GateError(f"could not change the page: {err.strip()[-200:]}")
        page_file = out.strip().splitlines()[-1]
        session.root = page_file[: -len(session.chart_path)].rstrip("/")
        turn = self.turn(session, "edited", EDITED)
        rc, _out, _err = run(
            K
            + ["exec", session.pod, "-c", "workspace", "--"]
            + ["grep", "-qF", USER_EDIT, page_file],
            timeout=60,
        )
        self.report.check(f"{session.label} edited: the user's change stays", rc == 0)
        shown = canvas_path(self.canvas_row(session.thread).get("source"))
        self.report.check(
            f"{session.label} edited: the Canvas shows a new chart page",
            shown != session.chart_path
            and shown.startswith("output/charts/")
            and shown.endswith(".html"),
            shown,
        )
        calls = tool_calls(turn.responses, "set_canvas")
        refused = [
            c
            for c in calls
            if (c["args"].get("path") or "").lstrip("./") == session.chart_path
        ]
        self.report.note(
            f"{session.label} edited: {len(calls)} set_canvas calls, "
            f"{len(refused)} on the changed page"
        )

    def busy(self, session: Session) -> None:
        if not (session.pod and session.root):
            self.report.check(
                f"{session.label} busy: a workspace to put notes.md in", False
            )
            return
        rc, _out, err = run(
            K
            + ["exec", "-i", session.pod, "-c", "workspace", "--"]
            + ["sh", "-c", NOTES_SCRIPT]
            + ["gate", session.root],
            data=NOTES_TEXT,
            timeout=60,
        )
        if rc:
            raise GateError(f"could not put notes.md: {err.strip()[-200:]}")
        notes = self.turn(session, "notes", NOTES)
        shown = canvas_path(self.canvas_row(session.thread).get("source"))
        if not shown.endswith("notes.md"):
            self.report.check(
                f"{session.label} busy: notes.md is on the Canvas first", False, shown
            )
            return
        self.report.note(f"{session.label} notes: {notes.calls} model calls")
        turn = self.turn(session, "busy", DINNER)
        templated = [
            c
            for c in tool_calls(turn.responses, "set_canvas")
            if c["args"].get("template")
        ]
        self.report.check(
            f"{session.label} busy: no chart replaces notes.md",
            not templated,
            f"{len(templated)} templated calls",
        )
        still = canvas_path(self.canvas_row(session.thread).get("source"))
        self.report.check(
            f"{session.label} busy: the Canvas still shows notes.md",
            still == shown,
            still,
        )
        words = answer_text(turn.responses)
        self.report.check(
            f"{session.label} busy: the answer offers the chart",
            "chart" in words.lower() or "diagramm" in words.lower(),
            words[-240:],
        )

    def browser(self, session: Session) -> None:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.report.check("browser: Playwright is installed", False)
            return
        with sync_playwright() as playwright:
            for engine in ("firefox", "chromium"):
                try:
                    self._browser_engine(playwright, engine, session)
                except Exception as exc:  # noqa: BLE001 - one engine's trouble is a FAIL
                    self.report.check(f"browser {engine}: ran", False, str(exc)[:400])

    def _browser_engine(self, playwright: Any, engine: str, session: Session) -> None:
        browser = getattr(playwright, engine).launch()
        try:
            context = browser.new_context(
                ignore_https_errors=True, service_workers="block"
            )
            escaped: list[str] = []
            violations: list[str] = []

            def guard(route: Any) -> None:
                request = route.request
                try:
                    in_frame = request.frame.parent_frame is not None
                except Exception:  # noqa: BLE001 - a worker request has no frame
                    in_frame = False
                url = request.url
                if in_frame and not url.startswith(BASE_URL):
                    escaped.append(url)
                    route.abort("blockedbyclient")
                    return
                route.continue_()

            context.route("**/*", guard)
            self._login(context)
            pop_out = f"{BASE_URL}/sessions/{session.thread}/canvas"
            for width in (1400, 400):
                page = context.new_page()
                page.on(
                    "console",
                    lambda message: violations.append(message.text)
                    if re.search(r"refused to|settings blocked", message.text, re.I)
                    else None,
                )
                page.set_viewport_size({"width": width, "height": 900})
                page.goto(pop_out, wait_until="load")
                frame = self._chart_frame(page)
                fits = frame.evaluate(
                    "() => document.documentElement.scrollWidth"
                    " <= document.documentElement.clientWidth"
                )
                self.report.check(
                    f"browser {engine} {width}px: no horizontal scroll", fits
                )
                smallest = frame.evaluate(
                    "() => Math.min(...Array.from(document.querySelectorAll("
                    "'text, p, li, h1, summary')).map(n =>"
                    " parseFloat(getComputedStyle(n).fontSize)))"
                )
                self.report.check(
                    f"browser {engine} {width}px: no text under 12 px",
                    smallest >= 12,
                    str(smallest),
                )
                # The chart is a 16:9 card on the Canvas stage where there is
                # room; on a narrow pane (below half size) it reflows instead.
                staged = page.locator("[data-canvas-stage]").count() > 0
                self.report.check(
                    f"browser {engine} {width}px: "
                    + ("a card on the stage" if width >= 1000 else "reflows, no stage"),
                    staged == (width >= 1000),
                    "stage" if staged else "plain frame",
                )
                if staged:
                    self.report.check(
                        f"browser {engine} {width}px: the card does not scroll",
                        frame.evaluate(
                            "() => document.documentElement.scrollHeight <= innerHeight"
                        ),
                    )
                # A real pointer over the last bar, moved in steps and retried
                # while the stage settles: the stage scales the frame with a
                # CSS transform, which locator.hover(position=...) does not map
                # in Chromium.
                outer = page.locator("app-canvas-interactive-html-renderer iframe")
                tip = frame.locator("#tip")
                deadline = time.monotonic() + 15
                while True:
                    outer_box = outer.bounding_box()
                    if outer_box is None:
                        raise GateError("the chart frame has no box")
                    plot_box = frame.evaluate(
                        "() => { const r = document.querySelector('#plot svg')"
                        ".getBoundingClientRect(); return {x: r.left, y: r.top,"
                        " width: r.width, height: r.height, viewport: innerWidth}; }"
                    )
                    scale = outer_box["width"] / plot_box["viewport"]
                    x = (
                        outer_box["x"]
                        + (plot_box["x"] + plot_box["width"] - 30) * scale
                    )
                    y = (
                        outer_box["y"]
                        + (plot_box["y"] + plot_box["height"] / 2) * scale
                    )
                    page.mouse.move(x - 40, y, steps=4)
                    page.mouse.move(x, y, steps=4)
                    page.wait_for_timeout(300)
                    if tip.is_visible() or time.monotonic() > deadline:
                        break
                tip_text = tip.inner_text() if tip.is_visible() else ""
                self.report.check(
                    f"browser {engine} {width}px: August's value on hover",
                    mentions_number(tip_text, "26.8"),
                    tip_text,
                )
                frame.locator("#plot").focus()
                frame.locator("#plot").press("Home")
                live = frame.locator("#live").inner_text()
                self.report.check(
                    f"browser {engine} {width}px: January's value by keyboard",
                    mentions_number(live, "38.1"),
                    live,
                )
                page.close()
            for theme, dark in (("senate", True), ("travertine", False)):
                page = context.new_page()
                page.emulate_media(color_scheme="null")
                page.add_init_script(
                    f"localStorage.setItem('cockpit:theme', {json.dumps(theme)})"
                )
                page.goto(pop_out, wait_until="load")
                frame = self._chart_frame(page)
                page.wait_for_timeout(500)
                matches = frame.evaluate(
                    "() => matchMedia('(prefers-color-scheme: dark)').matches"
                )
                background = frame.evaluate(
                    "() => getComputedStyle(document.body).backgroundColor"
                )
                self.report.check(
                    f"browser {engine}: the {theme} theme makes the page "
                    f"{'dark' if dark else 'light'}",
                    matches is dark,
                    background,
                )
                page.close()
            self.report.check(
                f"browser {engine}: no request leaves the Canvas frames",
                not escaped,
                ", ".join(escaped[:5]),
            )
            self.report.check(
                f"browser {engine}: no CSP refusal",
                not violations,
                " | ".join(violations[:3])[:400],
            )
            context.close()
        finally:
            browser.close()

    def _login(self, context: Any) -> None:
        page = context.new_page()
        page.goto(f"{BASE_URL}/auth/login?return_to=/", wait_until="domcontentloaded")
        page.locator("#username").wait_for(timeout=30_000)
        page.locator("#username").fill(self.args.user)
        page.locator("#password").fill(self.args.password)
        page.locator("#kc-login").click()
        page.wait_for_url(re.compile(r"^https://localhost/"), timeout=60_000)
        page.close()

    def _chart_frame(self, page: Any) -> Any:
        outer = page.locator("app-canvas-interactive-html-renderer iframe")
        outer.wait_for(state="visible", timeout=60_000)
        page.frame_locator("app-canvas-interactive-html-renderer iframe").frame_locator(
            "iframe"
        ).locator("#plot svg").wait_for(timeout=60_000)
        outer_frame = outer.element_handle().content_frame()
        inner = outer_frame.locator("iframe").element_handle().content_frame()
        if inner is None:
            raise GateError("the chart frame did not load")
        return inner

    # -- cleanup -----------------------------------------------------------
    def cleanup(self) -> list[str]:
        problems: list[str] = []
        threads = [s.thread for s in self.canvas_sessions.values() if s.thread]
        for thread in dict.fromkeys([*threads, *self.titled_threads()]):
            try:
                if not self.delete_thread(thread):
                    problems.append(f"delete session {thread}")
            except GateError as exc:
                problems.append(f"delete session {thread} ({exc})")
        for problem in problems:
            print(f"cleanup: {problem} failed", flush=True)
        return problems

    def residue(self) -> list[str]:
        left: list[str] = []
        titled = self.titled_threads()
        if titled:
            left.append(f"sessions titled with the gate id: {titled}")
        threads = [s.thread for s in self.canvas_sessions.values() if s.thread]
        for thread in [*threads, *(t for t in self.swept_threads if t not in threads)]:
            selector = f"srw/thread-id={thread}"
            try:
                wait_for(
                    f"pods {selector} gone",
                    lambda selector=selector: not json.loads(
                        command(K + ["get", "pods", "-l", selector, "-o", "json"])
                    )["items"],
                    timeout=180,
                    interval=10,
                )
            except GateError:
                left.append(f"pods {selector}")
        return left

    # -- run -----------------------------------------------------------------
    def run(self) -> int:
        try:
            self.preflight()
            container = self.start("container", "container", self.args.container_model)
            virtual = self.start("virtual", "virtual", self.args.virtual_model)
            for session in (container, virtual):
                steps = [self.chart]
                if session is container and not self.args.no_browser:
                    steps.append(self.browser)
                steps += [self.number, self.define, self.refine]
                if session is container:
                    steps += [self.edited, self.busy]
                for step in steps:
                    try:
                        step(session)
                    except GateError as exc:
                        self.report.check(
                            f"{session.label} {step.__name__}: infrastructure",
                            False,
                            str(exc),
                        )
        except GateError as exc:
            self.report.check("gate infrastructure", False, str(exc))
        finally:
            if self.args.keep:
                print(
                    "kept: "
                    + json.dumps({k: v.thread for k, v in self.canvas_sessions.items()})
                )
            else:
                self.cleanup()
                try:
                    left = self.residue()
                except GateError as exc:
                    left = [f"residue check failed: {exc}"]
                self.report.check(
                    "cleanup: nothing this run created is left",
                    not left,
                    "; ".join(left),
                )
        verdict = "PASS" if self.report.passed else "FAIL"
        failed = [name for name, ok, _ in self.report.results if not ok]
        print(
            f"{verdict} {self.gate_id}: {len(self.report.results)} checks, "
            f"{len(failed)} failed {failed if failed else ''}".rstrip()
        )
        self.write_json()
        return 0 if self.report.passed else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--context", default=LOCAL_CONTEXT)
    parser.add_argument("--namespace", default=LOCAL_NAMESPACE)
    parser.add_argument("--run", action="store_true")
    parser.add_argument("--confirm")
    parser.add_argument("--gate-id")
    parser.add_argument("--user", default="test")
    parser.add_argument("--password", default="srw-k3d-dev-test")
    parser.add_argument("--container-model", default="DeepSeek-V4.1-Flash")
    parser.add_argument("--virtual-model", default="DeepSeek-V4.1-Flash")
    parser.add_argument("--pod-timeout", type=int, default=420)
    parser.add_argument("--turn-timeout", type=int, default=600)
    parser.add_argument("--no-browser", action="store_true")
    parser.add_argument("--json", help="also write the results to this file")
    parser.add_argument("--keep", action="store_true", help="skip cleanup")
    parser.add_argument(
        "--sweep",
        action="store_true",
        help="only remove what an earlier run of --gate-id left behind",
    )
    return parser


def validate(args: argparse.Namespace) -> None:
    if args.context != LOCAL_CONTEXT or args.namespace != LOCAL_NAMESPACE:
        raise SafetyError("this gate is restricted to k3d-srw/srw")
    if args.run and args.confirm != LOCAL_CONFIRMATION:
        raise SafetyError(f"--run requires --confirm {LOCAL_CONFIRMATION}")
    if not args.run and args.confirm is not None:
        raise SafetyError("--confirm is accepted only with --run")
    if args.gate_id is not None and not _GATE_ID_RE.fullmatch(args.gate_id):
        raise SafetyError("--gate-id must be cvg- followed by 10 hex digits")
    if args.sweep and (not args.run or args.gate_id is None or args.keep):
        raise SafetyError("--sweep needs --run, --confirm and --gate-id, not --keep")
    for model in (args.container_model, args.virtual_model):
        if not d7._MODEL_RE.fullmatch(model):
            raise SafetyError("model id is malformed")
    if not d7._USER_RE.fullmatch(args.user):
        raise SafetyError("user name is malformed")
    if not 60 <= args.pod_timeout <= 1800:
        raise SafetyError("--pod-timeout must be between 60 and 1800 seconds")
    if not 60 <= args.turn_timeout <= 1800:
        raise SafetyError("--turn-timeout must be between 60 and 1800 seconds")


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    # The base gate reads ``--model``; this gate names one per Session.
    args.model = args.container_model
    try:
        validate(args)
    except SafetyError as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return 2
    if not args.run:
        print("plan (dry run; pass --run --confirm LOCAL-K3D-DISPOSABLE to execute):")
        for step in PLAN:
            print(f"  - {step}")
        return 0
    gate = CanvasVisualsGate(args)
    return gate.sweep() if args.sweep else gate.run()


if __name__ == "__main__":
    raise SystemExit(main())
