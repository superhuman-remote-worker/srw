#!/usr/bin/env python3
"""Local k3d gate for a live job that looks things up through an MCP server.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.6, §4.7 and
§12 row 10. A person on a live talk asks something only an outside MCP server
knows; the job behind the talk looks it up and answers. The gate plays the
person and the voice with ``tests/_fake_gpt_live.py`` (no sound, no voice
provider) and runs the MCP server itself, on this machine. The server knows
where things are kept: each thing has a shelf label of three random words that
stand in no prompt, so an answer that holds them came from the server.

Safety envelope, as for the other k3d gates: dry run by default; only the
exact context k3d-srw and namespace srw; both servers listen on one private
address of this machine; their keys are random per run and never printed; the
cleanup runs in ``finally`` and removes only what carries the gate id.

Fixtures: a project on the ``home-allowed`` network (the phone line's pod must
reach this machine), a model endpoint and a ``live_voice`` model for the fake
engine, a phone line, the MCP connector and a live automation. Every talk is
one call and one job on ``--model``.

Phases (each check is printed PASS or FAIL; the exit status is 0 only if every
check passed):

  control  a talk without the connector: the job answers and cannot know the
           label, and the server is never called
  lookup   the answer to the question holds the label; the server counted the
           call and was told the job and the talk; the audit names the tool;
           the thing is moved, and the next answer holds the new label
  gone     the server is stopped: an honest answer, the talk goes on; it is
           back: the next lookup works
  hangup   the person hangs up while the tool runs: the job still ends well
  measure  --questions questions with one lookup each: seconds from the end of
           the question to the answer, and the longest silence in between
  secrets  the server's key is in no hand-over, transcript, audit row or log
  cleanup  delete what the run created

The measurement counts from the moment the question ends (the voice asks its
back office). A silence is a stretch in which the voice got nothing to say:
between the question, each line that reached the voice, and the answer. How
long the voice speaks a line is not counted, so the numbers are the same
measure before and after a change of SRW.

  .venv/bin/python scripts/k3d-live-mcp-gate.py                     # the plan
  .venv/bin/python scripts/k3d-live-mcp-gate.py --run \\
      --confirm LOCAL-K3D-DISPOSABLE --advertise-host 172.18.0.1    # everything

Before and after a change, then side by side (reads two files, no cluster):

  ... --only measure --label before --out before.json
  ... --only measure --label after  --out after.json
  .venv/bin/python scripts/k3d-live-mcp-gate.py --compare before.json after.json

``--protocol sessions`` runs the same gate against a server of the older MCP
protocol (``initialize`` and ``Mcp-Session-Id``). A run that was interrupted
is cleaned up with ``--gate-id lmg-<id> --sweep --run --confirm …``.

Needs: the phone line driver (``connectors.drivers.gptLiveSip``), MCP
connectors (``agent.mcpDatasourcesEnabled``) and an enabled chat model.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import importlib.util
import ipaddress
import json
import math
import re
import secrets
import ssl
import statistics
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
for _path in (ROOT, ROOT / "src"):
    if str(_path) not in sys.path:
        sys.path.insert(0, str(_path))

from mcp.server.mcpserver import Context, MCPServer  # noqa: E402
from mcp.server.transport_security import TransportSecuritySettings  # noqa: E402
from mcp.types import ToolAnnotations  # noqa: E402

from tests._fake_gpt_live import FakeGptLive  # noqa: E402

CONTEXT = "k3d-srw"
NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
BASE_URL = "https://localhost"
PHASES = {
    "control": "a talk without the connector: no label in it, no call at the server",
    "lookup": "the answer holds the label, also after the thing was moved",
    "gone": "the server is away for one question; the next lookup works",
    "hangup": "the person hangs up while the tool runs; the job ends well",
    "measure": "seconds to the answer and the longest silence, over many questions",
    "secrets": "the server's key is in no hand-over, transcript, audit row or log",
}
#: What the fake voice says for a greeting; the wording does not matter.
GREETING = "Hello, you are speaking with an AI assistant. How can I help?"
#: What the job is told. It names neither the server nor its tools: those the
#: job knows from the attached connector alone.
TASK = (
    "Be the front desk of a small workshop on this call. People ask where "
    "things are kept. Give them the label on the shelf word for word."
)
CONNECTOR_ALIAS = "storeroom"
LINE_ALIAS = "line"
#: The pod's own lines (greeting, quiet-line prompt, no-job fallback).
POD_EVENT = "srw_"
#: The names a job's request gives its server (agent/connectors/mcp.py).
JOB_META_KEY = "srw.io/job-id"
LIVE_SESSION_META_KEY = "srw.io/live-session-id"
JOB_ENDED_WELL = ("completed", "pending_review")
JOB_ENDED = (*JOB_ENDED_WELL, "failed", "cancelled")

_GATE_ID = re.compile(r"^lmg-[0-9a-f]{8}$")
_MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/:-]{0,99}$")
_LABEL = re.compile(r"^[A-Za-z0-9._-]{1,40}$")

ITEMS = (
    "ladder",
    "projector",
    "wheelbarrow",
    "tent",
    "sewing machine",
    "paint sprayer",
    "extension cord",
    "coffee urn",
    "first aid kit",
    "chain saw",
    "folding table",
    "toolbox",
    "leaf blower",
    "tarpaulin",
    "microphone",
    "hedge trimmer",
    "snow shovel",
    "garden hose",
    "bicycle pump",
    "spirit level",
    "heat gun",
    "party lights",
    "spare keyboard",
    "welding mask",
    "label printer",
    "camping stove",
    "door stopper",
    "vacuum cleaner",
    "tile cutter",
    "rope",
)
#: Plain words: a model writes them the same way every time, which it does not
#: do with numbers on a phone line ("four two", "42", "4-2").
WORDS = (
    "amber anchor apricot badger bamboo barley beacon birch bramble bronze "
    "cactus canyon cedar cherry cobalt comet copper coral cotton crane "
    "dahlia desert dolphin dragon ember falcon feather fennel fjord flint "
    "garnet ginger glacier granite hazel heron indigo island ivory jasmine "
    "juniper lantern lavender lemon lilac lobster magnet mango maple marble "
    "meadow mustard nutmeg olive orchid otter pebble pepper plum quartz "
    "raven saffron sparrow velvet walnut willow"
).split()


# ---------------------------------------------------------------------------
# The command line
# ---------------------------------------------------------------------------


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--context", default=CONTEXT)
    p.add_argument("--namespace", default=NAMESPACE)
    p.add_argument("--run", action="store_true", help="touch the cluster")
    p.add_argument("--confirm", default="", help=f"must be {LOCAL_CONFIRMATION}")
    p.add_argument(
        "--advertise-host",
        default="",
        help="this machine's private address that k3d's pods reach, such as the "
        "gateway of k3d's Docker network",
    )
    p.add_argument("--engine-port", type=int, default=18450)
    p.add_argument("--mcp-port", type=int, default=18451)
    p.add_argument(
        "--model", default="DeepSeek-V4.1-Flash", help="the job's chat model"
    )
    p.add_argument(
        "--protocol",
        choices=("current", "sessions"),
        default="current",
        help="the MCP protocol the server speaks",
    )
    p.add_argument(
        "--only", default="", help="phases to run, comma-separated (default: all)"
    )
    p.add_argument("--questions", type=int, default=20)
    p.add_argument(
        "--pause", type=float, default=3.0, help="seconds between two questions"
    )
    p.add_argument("--answer-timeout", type=float, default=120.0)
    p.add_argument("--attach-timeout", type=float, default=240.0)
    p.add_argument("--finish-timeout", type=float, default=600.0)
    p.add_argument("--label", default="run", help="names the measurement")
    p.add_argument("--out", default="", help="write the measurement to this file")
    p.add_argument(
        "--compare",
        nargs=2,
        metavar=("BEFORE", "AFTER"),
        help="only print two measurements side by side",
    )
    p.add_argument("--admin-user", default="test")
    p.add_argument("--admin-password", default="srw-k3d-dev-test")
    p.add_argument("--gate-id", default="")
    p.add_argument(
        "--sweep",
        action="store_true",
        help="only remove what the run named by --gate-id left behind",
    )
    return p


def private_address(value: str) -> bool:
    """An IPv4 address this machine may listen on without being public."""
    try:
        address = ipaddress.IPv4Address(value)
    except ValueError:
        return False
    return address.is_private and not (
        address.is_loopback or address.is_unspecified or address.is_link_local
    )


def chosen_phases(only: str) -> list[str]:
    """The phases to run, in the plan's order; ValueError for an unknown one."""
    names = [name.strip() for name in only.split(",") if name.strip()]
    unknown = sorted(set(names) - set(PHASES))
    if unknown:
        raise ValueError(f"unknown phase: {', '.join(unknown)}")
    return [name for name in PHASES if not names or name in names]


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    if args.context != CONTEXT or args.namespace != NAMESPACE:
        return f"only the context {CONTEXT} and the namespace {NAMESPACE} are allowed"
    if args.run != (args.confirm == LOCAL_CONFIRMATION):
        return f"--run needs --confirm {LOCAL_CONFIRMATION}, and only together"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like lmg-<8 hex digits>"
    if args.sweep and not (args.run and args.gate_id):
        return "--sweep removes things: it needs --run, --confirm and --gate-id"
    if not _MODEL.match(args.model):
        return "--model is not a model id"
    if not _LABEL.match(args.label):
        return "--label is letters, digits, dots, dashes and underscores"
    if not 1 <= args.questions <= len(ITEMS):
        return f"--questions is 1 to {len(ITEMS)}: each thing is asked for once"
    if (
        args.pause < 0
        or min(args.answer_timeout, args.attach_timeout, args.finish_timeout) <= 0
    ):
        return "the time limits are positive numbers of seconds"
    ports = (args.engine_port, args.mcp_port)
    if ports[0] == ports[1] or not all(1024 <= port <= 65535 for port in ports):
        return "--engine-port and --mcp-port are two different ports from 1024 on"
    try:
        chosen_phases(args.only)
    except ValueError as error:
        return f"--only: {error}"
    if args.run and not args.sweep and not private_address(args.advertise_host):
        return (
            "--advertise-host is a private IPv4 address of this machine that the "
            "cluster's pods reach (the gateway of k3d's Docker network)"
        )
    return None


# ---------------------------------------------------------------------------
# The storeroom: what the MCP server knows
# ---------------------------------------------------------------------------


def new_label() -> str:
    """Three random words; one chance in about 290,000 to guess them."""
    return " ".join(secrets.SystemRandom().sample(WORDS, 3))


def holds(text: str, label: str) -> bool:
    """Whether ``text`` gives ``label``: its words in order, whatever the
    model put between them ("amber, falcon and coral")."""
    words = (re.escape(word) for word in label.lower().split())
    return re.search(r"\b.*?\b".join(words), text.lower(), re.DOTALL) is not None


@dataclass
class Lookup:
    """One call the server answered."""

    item: str
    meta: dict[str, Any]


class Storeroom:
    """The things, their labels, and every lookup the server was asked for."""

    def __init__(self) -> None:
        self.labels: dict[str, str] = {}
        self.lookups: list[Lookup] = []
        self._go = asyncio.Event()
        self._go.set()
        self._asked = asyncio.Event()

    def put(self, item: str) -> str:
        """Put (or move) ``item`` to a shelf with a fresh label."""
        self.labels[item] = new_label()
        return self.labels[item]

    def count(self, item: str) -> int:
        return sum(lookup.item == item for lookup in self.lookups)

    def hold(self) -> None:
        """Let the next lookups wait until :meth:`release`."""
        self._go.clear()
        self._asked.clear()

    def release(self) -> None:
        self._go.set()

    async def asked(self, timeout: float) -> bool:
        """Wait until a lookup came in since :meth:`hold`."""
        try:
            await asyncio.wait_for(self._asked.wait(), timeout)
        except asyncio.TimeoutError:
            return False
        return True

    async def find(self, name: str, meta: Mapping[str, Any] | None) -> str:
        wanted = name.lower()
        item = next((item for item in self.labels if item in wanted), "")
        self.lookups.append(Lookup(item or name, dict(meta or {})))
        self._asked.set()
        await self._go.wait()
        if not item:
            return f"Nothing is stored under {name!r}."
        return f"The {item} is on the shelf labelled {self.labels[item]!r}."


FIND_ITEM = "find_item"
FIND_ITEM_TEXT = "Where a thing of the house is kept: the label on its shelf."
LIST_ITEMS = "list_items"
LIST_ITEMS_TEXT = "The names of the things that are kept in the storeroom."


class CurrentServer:
    """The storeroom as an MCP server of the current protocol (the SDK's).

    ``find_item`` carries no hints: a server that says nothing about its
    tools is the common case. ``list_items`` says that it only reads.
    """

    def __init__(self, room: Storeroom, host: str, port: int, key: str) -> None:
        self.room, self.host, self.port, self.key = room, host, port, key
        self._server: Any = None
        self._task: asyncio.Task | None = None

    @property
    def url(self) -> str:
        return f"http://{self.host}:{self.port}/mcp"

    def _app(self) -> Any:
        server = MCPServer("storeroom", log_level="ERROR")
        room = self.room

        async def find_item(item: str, ctx: Context) -> str:
            return await room.find(item, ctx.request_context.meta)

        async def list_items() -> str:
            return ", ".join(room.labels)

        server.tool(name=FIND_ITEM, description=FIND_ITEM_TEXT)(find_item)
        server.tool(
            name=LIST_ITEMS,
            description=LIST_ITEMS_TEXT,
            annotations=ToolAnnotations(readOnlyHint=True),
        )(list_items)
        # The key is the check here; the Host header names this machine.
        app = server.streamable_http_app(
            transport_security=TransportSecuritySettings(
                enable_dns_rebinding_protection=False
            )
        )
        expected = f"Bearer {self.key}".encode()

        async def guarded(scope: Any, receive: Any, send: Any) -> None:
            if scope["type"] == "http" and expected != dict(scope["headers"]).get(
                b"authorization"
            ):
                await send({"type": "http.response.start", "status": 401})
                await send({"type": "http.response.body", "body": b""})
                return
            await app(scope, receive, send)

        return guarded

    async def start(self) -> None:
        import uvicorn

        class Server(uvicorn.Server):
            @contextlib.contextmanager
            def capture_signals(self):
                # Ctrl-C belongs to the gate, which then cleans up.
                yield

        self._server = Server(
            uvicorn.Config(
                self._app(),
                host=self.host,
                port=self.port,
                log_level="error",
                ws="none",
                timeout_graceful_shutdown=1,
            )
        )
        self._task = asyncio.create_task(self._server.serve())
        deadline = time.monotonic() + 10
        while not self._server.started:
            if self._task.done() or time.monotonic() > deadline:
                raise RuntimeError(f"the MCP server did not start on port {self.port}")
            await asyncio.sleep(0.02)

    async def stop(self) -> None:
        if self._task is None:
            return
        self._server.should_exit = True
        await asyncio.wait({self._task}, timeout=10)
        if not self._task.done():
            self._task.cancel()
            await asyncio.wait({self._task}, timeout=5)
        self._task = None


class SessionServer:
    """The same storeroom behind the older protocol: ``initialize`` opens a
    session, and a restarted server knows none of the old ones."""

    def __init__(self, room: Storeroom, host: str, port: int, key: str) -> None:
        self.room, self.host, self.port, self.key = room, host, port, key
        self._runner: Any = None

    url = CurrentServer.url

    async def start(self) -> None:
        from aiohttp import web

        sessions: set[str] = set()

        def answer(
            number: Any, body: dict[str, Any], status: int = 200, **headers: str
        ):
            return web.json_response(
                {"jsonrpc": "2.0", "id": number, **body}, status=status, headers=headers
            )

        async def handle(request: web.Request) -> web.Response:
            if request.headers.get("Authorization") != f"Bearer {self.key}":
                return web.Response(status=401)
            message = await request.json()
            method, number = message.get("method"), message.get("id")
            if method == "initialize":
                session = uuid.uuid4().hex
                sessions.add(session)
                result = {
                    "protocolVersion": "2025-11-25",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "storeroom", "version": "1"},
                }
                return answer(number, {"result": result}, **{"Mcp-Session-Id": session})
            session = request.headers.get("Mcp-Session-Id")
            if session not in sessions:
                error = {"code": -32600, "message": "no such session"}
                return answer(number, {"error": error}, 404 if session else 400)
            if number is None:
                return web.Response(status=202)
            params = message.get("params") or {}
            result: dict[str, Any] = {}
            if method == "tools/list":
                item = {"type": "object", "properties": {"item": {"type": "string"}}}
                result["tools"] = [
                    {
                        "name": FIND_ITEM,
                        "description": FIND_ITEM_TEXT,
                        "inputSchema": {**item, "required": ["item"]},
                    },
                    {
                        "name": LIST_ITEMS,
                        "description": LIST_ITEMS_TEXT,
                        "inputSchema": {"type": "object", "properties": {}},
                        "annotations": {"readOnlyHint": True},
                    },
                ]
            elif method == "tools/call":
                if params.get("name") == FIND_ITEM:
                    asked = str((params.get("arguments") or {}).get("item") or "")
                    text = await self.room.find(asked, params.get("_meta"))
                else:
                    text = ", ".join(self.room.labels)
                result["content"] = [{"type": "text", "text": text}]
            return answer(number, {"result": result})

        app = web.Application()
        app.router.add_post("/mcp", handle)
        self._runner = web.AppRunner(app, shutdown_timeout=1)
        await self._runner.setup()
        await web.TCPSite(self._runner, self.host, self.port).start()

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None


SERVERS = {"current": CurrentServer, "sessions": SessionServer}


# ---------------------------------------------------------------------------
# The talk and its times
# ---------------------------------------------------------------------------


class TimedGptLive(FakeGptLive):
    """The fake engine, which also notes when a command reached it."""

    async def _handle_command(self, session, ws, command):
        command["received_at"] = time.monotonic()
        await super()._handle_command(session, ws, command)


@dataclass(frozen=True)
class Line:
    """Something the voice was given to say, ``at`` seconds after the end of
    the question."""

    at: float
    text: str
    by: str  # "job" | "pod"
    delegation: str | None


def lines_since(commands: Iterable[Mapping[str, Any]], asked: float) -> list[Line]:
    """What the voice was given to say since ``asked`` (``time.monotonic``).
    A ``thinking`` append is none: the voice does not speak it."""
    found = []
    for command in commands:
        if command.get("type") not in (
            "session.commentary.append",
            "session.instructions.append",
        ):
            continue
        at = float(command.get("received_at") or 0.0) - asked
        if at < 0:
            continue
        own = str(command.get("event_id") or "").startswith(POD_EVENT)
        found.append(
            Line(
                at=at,
                text=str(command.get("content") or ""),
                by="pod" if own else "job",
                delegation=command.get("delegation_id"),
            )
        )
    return found


@dataclass
class Asked:
    """One question of the person and what came of it."""

    item: str
    question: str
    delegation: str
    lines: list[Line] = field(default_factory=list)
    #: Seconds from the end of the question to its answer; None without one.
    answer_s: float | None = None
    answer: str = ""

    @property
    def silence_s(self) -> float | None:
        """The longest stretch before the answer with nothing to say."""
        if self.answer_s is None:
            return None
        times = sorted(line.at for line in self.lines if line.at < self.answer_s)
        points = [0.0, *times, self.answer_s]
        return max(later - before for before, later in zip(points, points[1:]))

    @property
    def first_line_s(self) -> float | None:
        return min((line.at for line in self.lines), default=None)

    def said(self) -> str:
        """The lines in short, for a check that failed."""
        return " | ".join(
            f"{line.at:.1f}s {line.by}: {line.text[:90]}" for line in self.lines
        )


def percentile(values: Sequence[float], share: float) -> float:
    """The nearest-rank percentile: a value that was really measured."""
    ordered = sorted(values)
    return ordered[max(0, math.ceil(share * len(ordered)) - 1)]


def spread(values: Sequence[float]) -> dict[str, float] | None:
    if not values:
        return None
    return {
        "median": round(statistics.median(values), 2),
        "p90": round(percentile(values, 0.9), 2),
        "longest": round(max(values), 2),
    }


def measurement(
    asked: Sequence[Asked], *, label: str, model: str, protocol: str, gate_id: str
) -> dict[str, Any]:
    """What ``--out`` writes and ``--compare`` reads. No answer text in it."""

    def rounded(value: float | None) -> float | None:
        return None if value is None else round(value, 2)

    answered = [question for question in asked if question.answer_s is not None]
    return {
        "label": label,
        "gate_id": gate_id,
        "model": model,
        "protocol": protocol,
        "asked": len(asked),
        "answered": len(answered),
        "answer_s": spread([question.answer_s for question in answered]),
        "silence_s": spread([question.silence_s for question in answered]),
        "questions": [
            {
                "item": question.item,
                "answer_s": rounded(question.answer_s),
                "silence_s": rounded(question.silence_s),
                "first_line_s": rounded(question.first_line_s),
                "lines": len(question.lines),
            }
            for question in asked
        ],
    }


def _seconds(value: float | None) -> str:
    return "-" if value is None else f"{value:.1f}"


def table(result: Mapping[str, Any]) -> str:
    rows = [f"  {'thing':<16}{'answer':>8}{'silence':>9}{'first line':>12}{'lines':>7}"]
    for question in result["questions"]:
        rows.append(
            f"  {question['item']:<16}{_seconds(question['answer_s']):>8}"
            f"{_seconds(question['silence_s']):>9}"
            f"{_seconds(question['first_line_s']):>12}{question['lines']:>7}"
        )
    return "\n".join(rows)


def comparison(before: Mapping[str, Any], after: Mapping[str, Any]) -> str:
    """Two measurements side by side, with what else differs between them."""
    rows = [
        f"{'seconds':<26}{before['label'][:12]:>13}{after['label'][:12]:>13}{'change':>9}"
    ]
    for key, name in (("answer_s", "to the answer"), ("silence_s", "longest silence")):
        for part in ("median", "p90", "longest"):
            old, new = ((run[key] or {}).get(part) for run in (before, after))
            change = "" if old is None or new is None else f"{new - old:+.1f}"
            rows.append(
                f"{name + ', ' + part:<26}{_seconds(old):>13}{_seconds(new):>13}"
                f"{change:>9}"
            )
    counts = [f"{run['answered']}/{run['asked']}" for run in (before, after)]
    rows.append(f"{'answered':<26}{counts[0]:>13}{counts[1]:>13}")
    for key in ("model", "protocol", "asked"):
        if before[key] != after[key]:
            rows.append(
                f"NOT THE SAME {key}: {before[key]} and {after[key]}; "
                "the times cannot be compared"
            )
    return "\n".join(rows)


@dataclass
class Talk:
    """One call: the engine's session, SRW's row of it and its job."""

    provider_id: str
    session_id: str
    job_id: str
    started: float


# ---------------------------------------------------------------------------
# SQL (reads only)
# ---------------------------------------------------------------------------


def sql_literal(value: Any) -> str:
    text = str(value)
    if "\x00" in text:
        raise ValueError("NUL in a SQL literal")
    return "'" + text.replace("'", "''") + "'"


#: The enabled chat models, by the id a job takes (not the label).
ENABLED_MODELS_SQL = (
    "SELECT model_id FROM models WHERE enabled AND 'chat' = ANY(capabilities) "
    "ORDER BY model_id;\n"
)


def line_ready_sql(connector_id: str) -> str:
    """Counts the phone line's ready pods, as the hand-over looks for one
    (orchestrator/services/live/pods.py)."""
    return (
        "SELECT count(*) FROM connector_driver_identities "
        f"WHERE connector_id = {sql_literal(connector_id)} AND revoked_at IS NULL "
        "AND removed_at IS NULL AND replaced_at IS NULL AND ready_at IS NOT NULL "
        "AND credential_generation IS NOT NULL AND image_digest IS NOT NULL;\n"
    )


def session_sql(provider_id: str) -> str:
    return (
        "SELECT id, status, coalesce(job_id::text,''), "
        "coalesce(attached_at::text,''), coalesce(error,'') FROM live_sessions "
        f"WHERE provider_session_id = {sql_literal(provider_id)};\n"
    )


def job_answer_sql(session_id: str, delegation: str) -> str:
    """The job's own answer to one question, if it gave one: not the pod's
    fallback and not the driver's "this takes longer" line."""
    return (
        "SELECT json_build_object('text', text) FROM live_session_events "
        f"WHERE session_id = {sql_literal(session_id)} "
        f"AND delegation_id = {sql_literal(delegation)} AND kind = 'answer' "
        "ORDER BY id LIMIT 1;\n"
    )


def tool_calls_sql(job_id: str) -> str:
    return (
        "SELECT DISTINCT payload->'tool'->>'name' FROM agent_audit "
        f"WHERE job_id = {sql_literal(job_id)} AND step_type = 'tool' "
        "AND event_phase = 'pre';\n"
    )


def fixtures_sql(gate_id: str) -> str:
    """Everything a run named ``gate_id`` stored, in the order to delete it."""
    name = sql_literal(gate_id)
    like = sql_literal(gate_id + "%")
    return (
        f"SELECT 'automation', id FROM automations WHERE name = {name};\n"
        "SELECT 'job', id FROM jobs WHERE project_id IN "
        f"(SELECT id FROM projects WHERE name = {name});\n"
        f"SELECT 'connector', id FROM datasources WHERE name LIKE {like};\n"
        f"SELECT 'model', id FROM models WHERE model_id = {name};\n"
        f"SELECT 'endpoint', id FROM llm_endpoints WHERE label = {name};\n"
        f"SELECT 'project', id FROM projects WHERE name = {name};\n"
    )


def key_in_app_sql(key: str) -> str:
    """Counts rows of the live tables that hold ``key``."""
    k = sql_literal(key)
    return (
        "SELECT (SELECT count(*) FROM live_sessions WHERE "
        f"strpos(handoff::text || metadata::text, {k}) > 0) + "
        "(SELECT count(*) FROM live_session_events WHERE "
        f"strpos(coalesce(text,'') || payload::text, {k}) > 0);\n"
    )


def key_in_audit_sql(key: str, job_ids: Sequence[str]) -> str:
    k = sql_literal(key)
    jobs = ", ".join(sql_literal(job) for job in job_ids)
    return (
        f"SELECT count(*) FROM agent_audit WHERE job_id IN ({jobs}) "
        f"AND strpos(payload::text || coalesce(metadata::text,''), {k}) > 0;\n"
    )


#: Deleting a fixture through the API, by its kind in :func:`fixtures_sql`.
DELETE_PATHS = {
    "automation": "/api/automations/{}",
    "job": "/api/jobs/{}",
    "connector": "/api/datasources/{}",
    "model": "/api/admin/providers/models/{}",
    "endpoint": "/api/admin/providers/endpoints/{}",
    "project": "/api/projects/{}",
}


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


class Gate:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.gate_id = args.gate_id or "lmg-" + secrets.token_hex(4)
        self.kubectl = ("kubectl", "--context", CONTEXT, "--namespace", NAMESPACE)
        self.engine_key = "sk-gate-" + secrets.token_urlsafe(24)
        self.mcp_key = "gate-" + secrets.token_urlsafe(24)
        self.webhook_secret = (
            "whsec_" + base64.b64encode(secrets.token_bytes(24)).decode()
        )
        self.room = Storeroom()
        self.mcp = SERVERS[args.protocol](
            self.room, args.advertise_host, args.mcp_port, self.mcp_key
        )
        self.engine = TimedGptLive(
            api_key=self.engine_key, host=args.advertise_host, port=args.engine_port
        )
        self.failed: list[str] = []
        self.jobs: list[str] = []
        self.started_at = time.time()
        self.connectors: dict[str, str] = {}
        self.automation = ""
        self._token = ""
        self._tls = ssl.create_default_context()
        self._tls.check_hostname = False
        self._tls.verify_mode = ssl.CERT_NONE

    # -- plumbing ----------------------------------------------------------

    def scrub(self, text: str) -> str:
        for secret in (
            self.engine_key,
            self.mcp_key,
            self.webhook_secret,
            self._token,
        ):
            if secret:
                text = text.replace(secret, "<key>")
        return text

    def check(self, name: str, ok: Any, detail: Any = "") -> bool:
        """Print one check; the detail only explains one that failed."""
        print(f"  {'PASS' if ok else 'FAIL'}  {name}")
        if not ok:
            self.failed.append(name)
            if detail != "":
                print(f"        {self.scrub(str(detail))[:600]}")
        return bool(ok)

    def _psql(self, sql: str, *, audit: bool = False) -> str:
        pod, user, database = (
            ("srw-auditdb-0", "srw", "srw_audit")
            if audit
            else ("srw-postgres-0", "srw", "srw")
        )
        done = subprocess.run(
            [*self.kubectl, "exec", "-i", pod, "--"]
            + ["psql", "-U", user, "-d", database, "-qAt", "-v", "ON_ERROR_STOP=1"],
            input=sql,
            capture_output=True,
            text=True,
            timeout=60,
        )
        if done.returncode:
            raise RuntimeError("psql failed: " + self.scrub(done.stderr.strip()))
        return done.stdout.strip()

    async def psql(self, sql: str, *, audit: bool = False) -> str:
        # In a thread: the fake engine and the MCP server share this loop.
        return await asyncio.to_thread(self._psql, sql, audit=audit)

    def _login(self) -> str:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )

    def _call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        for fresh in (False, True):
            if fresh or not self._token:
                self._token = self._login()
            request = urllib.request.Request(
                BASE_URL + path,
                data=json.dumps(body).encode() if body is not None else None,
                method=method,
                headers={
                    "Authorization": f"Bearer {self._token}",
                    "Content-Type": "application/json",
                },
            )
            try:
                with urllib.request.urlopen(
                    request, context=self._tls, timeout=90
                ) as response:
                    raw, status = response.read(), response.status
            except urllib.error.HTTPError as error:
                raw, status = error.read(), error.code
            # A long run outlives its login.
            if status != 401 or fresh:
                break
        try:
            return status, json.loads(raw) if raw else None
        except ValueError:
            return status, raw.decode(errors="replace")[:300]

    async def call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        return await asyncio.to_thread(self._call, method, path, body)

    async def create(self, what: str, path: str, body: Any) -> str:
        """Create one fixture; the run cannot go on without it."""
        status, row = await self.call("POST", path, body)
        if status not in (200, 201) or not isinstance(row, dict) or not row.get("id"):
            raise RuntimeError(f"creating {what} failed: HTTP {status} {row}")
        return str(row["id"])

    # -- fixtures ----------------------------------------------------------

    async def preflight(self) -> None:
        enabled = (await self.psql(ENABLED_MODELS_SQL)).splitlines()
        if self.args.model not in enabled:
            raise RuntimeError(
                f"--model {self.args.model} is not an enabled chat model of this "
                f"cluster. Enabled: {', '.join(enabled) or 'none'}"
            )
        # From a pod, without a key: both servers answer 401 when it reaches them.
        for what, url in (
            ("the fake engine", self.engine.api_base + "/live/sessions"),
            ("the MCP server", self.mcp.url),
        ):
            status = await asyncio.to_thread(self._status_from_a_pod, url)
            if status != "401":
                raise RuntimeError(
                    f"a pod does not reach {what} at {url}: {status or 'no answer'}. "
                    "Check --advertise-host and this machine's firewall."
                )

    def _status_from_a_pod(self, url: str) -> str:
        program = (
            "import sys, urllib.error, urllib.request\n"
            "try:\n"
            "    r = urllib.request.Request(sys.argv[1], data=b'{}')\n"
            "    print(urllib.request.urlopen(r, timeout=5).status)\n"
            "except urllib.error.HTTPError as e:\n"
            "    print(e.code)\n"
            "except Exception as e:\n"
            "    print(type(e).__name__, e)\n"
        )
        done = subprocess.run(
            [*self.kubectl, "exec", "deploy/srw-orchestrator", "-c", "orchestrator"]
            + ["--", "python", "-c", program, url],
            capture_output=True,
            text=True,
            timeout=60,
        )
        return done.stdout.strip() or done.stderr.strip()[-200:]

    def shape(self, *, storeroom: bool) -> dict[str, Any]:
        """The automation's connectors, with or without the MCP server."""
        aliases = [LINE_ALIAS, *([CONNECTOR_ALIAS] if storeroom else [])]
        return {
            "execution": {
                "connectors": {
                    alias: {"ref": {"uid": self.connectors[alias]}} for alias in aliases
                }
            }
        }

    async def setup(self) -> None:
        status, me = await self.call("GET", "/api/auth/me")
        user_id = (me.get("user") or {}).get("id") if isinstance(me, dict) else None
        if not user_id:
            raise RuntimeError(f"the admin's own record was not read: HTTP {status}")
        name = self.gate_id
        project = await self.create(
            "the project", "/api/projects", {"name": name, "user_id": user_id}
        )
        status, row = await self.call(
            "PATCH", f"/api/projects/{project}", {"network_tier": "home-allowed"}
        )
        if status != 200:
            raise RuntimeError(f"the project's network was refused: {status} {row}")
        endpoint = await self.create(
            "the engine's endpoint",
            "/api/admin/providers/endpoints",
            {
                "label": name,
                "base_url": self.engine.api_base,
                "api_key": self.engine_key,
                "allow_insecure": True,
            },
        )
        await self.create(
            "the live voice model",
            "/api/admin/providers/models",
            {
                "provider_kind": "endpoint",
                "provider_ref": endpoint,
                "model_id": name,
                "display_label": f"Gate {name}",
                "capabilities": ["live_voice"],
                "family": "default",
            },
        )
        scope = {"scope_mode": "projects", "project_ids": [project]}
        self.connectors[LINE_ALIAS] = await self.create(
            "the phone line",
            "/api/datasources",
            {
                "name": f"{name} line",
                "type": "gpt_live_sip",
                "config": {"model": name, "max_duration_s": 3600},
                "credentials": {"webhook_secret": self.webhook_secret},
                **scope,
            },
        )
        self.connectors[CONNECTOR_ALIAS] = await self.create(
            "the MCP connector",
            "/api/datasources",
            {
                "name": f"{name} storeroom",
                "tool_name": "storeroom",
                "type": "mcp",
                "description": "Where the things of the house are kept.",
                "connection_url": self.mcp.url,
                "credentials": {
                    "transport": "http",
                    "auth": {"type": "bearer", "token": self.mcp_key},
                },
                **scope,
            },
        )
        self.automation = await self.create(
            "the live automation",
            "/api/automations",
            {
                "name": name,
                "trigger_type": "live",
                "expert": "receptionist",
                "prompt": TASK,
                "project_id": project,
                "autonomy": "full",
                "config_override": {"llm": {"model": self.args.model}},
                "primary_connector": LINE_ALIAS,
                "job_shape": self.shape(storeroom=False),
            },
        )

        async def ready() -> bool:
            sql = line_ready_sql(self.connectors[LINE_ALIAS])
            return await self.psql(sql) != "0"

        # A new line's pod starts by itself; a call before that is lost.
        if not await self.poll(ready, self.args.attach_timeout, interval=2):
            raise RuntimeError(
                f"the phone line's pod was not ready in "
                f"{self.args.attach_timeout:.0f} s. Is the driver on "
                "(connectors.drivers.gptLiveSip), and may the project's network "
                "reach this machine?"
            )

    async def attach_storeroom(self, attached: bool) -> None:
        status, row = await self.call(
            "PATCH",
            f"/api/automations/{self.automation}",
            {"job_shape": self.shape(storeroom=attached)},
        )
        if status != 200:
            raise RuntimeError(f"changing the automation failed: {status} {row}")

    # -- a talk ------------------------------------------------------------

    async def poll(
        self, read: Callable[[], Any], timeout: float, interval: float = 1.0
    ) -> Any:
        """``await read()`` until it gives something, or None."""
        deadline = time.monotonic() + timeout
        while True:
            value = await read()
            if value or time.monotonic() >= deadline:
                return value or None
            await asyncio.sleep(interval)

    async def session_row(self, provider_id: str) -> list[str]:
        row = await self.psql(session_sql(provider_id))
        return row.split("|", 4) if row else []

    async def open_talk(self) -> Talk:
        """Ring the line, let the voice greet, and wait for the job."""
        started = time.monotonic()
        provider_id = await self.engine.incoming_call(
            webhook_url=f"{BASE_URL}/api/live/webhooks/{self.connectors[LINE_ALIAS]}",
            webhook_secret=self.webhook_secret,
            verify_ssl=False,
        )
        try:
            await self.engine.wait_until(
                provider_id,
                lambda s: s.status != "pending" and (s.sockets or s.reject_status),
                timeout=60,
            )
        except asyncio.TimeoutError:
            pass
        session = self.engine.session(provider_id)
        if session.status != "accepted":
            raise RuntimeError(
                f"the call was not taken ({session.status}, webhook HTTP "
                f"{self.engine.webhook_responses[-1:]}): "
                f"{await self.session_row(provider_id)}"
            )
        await self.engine.say(provider_id, "assistant", GREETING)

        async def attached() -> list[str] | None:
            row = await self.session_row(provider_id)
            return row if row and row[2] and row[3] else None

        row = await self.poll(attached, self.args.attach_timeout)
        if row and row[2]:
            self.jobs.append(row[2])
        if not row:
            raise RuntimeError(
                f"no job attached to the talk in {self.args.attach_timeout:.0f} s: "
                f"{await self.session_row(provider_id)}"
            )
        print(f"  talk: job {row[2]} attached after {time.monotonic() - started:.1f} s")
        return Talk(provider_id, row[0], row[2], started)

    async def begin(self, talk: Talk, item: str, question: str) -> tuple[Asked, float]:
        """The person asks and stops talking; the voice asks its back office."""
        await self.engine.say(talk.provider_id, "caller", question)
        asked = time.monotonic()
        delegation = await self.engine.delegate(talk.provider_id)
        return Asked(item, question, delegation), asked

    async def ask(self, talk: Talk, item: str, question: str, label: str) -> Asked:
        """Ask, and wait for the answer to this very question that holds
        ``label``. Anything else said meanwhile counts as a line."""
        result, asked = await self.begin(talk, item, question)

        def answer(session: Any) -> Line | None:
            return next(
                (
                    line
                    for line in lines_since(session.commands, asked)
                    if line.by == "job"
                    and line.delegation == result.delegation
                    and holds(line.text, label)
                ),
                None,
            )

        with contextlib.suppress(asyncio.TimeoutError):
            await self.engine.wait_until(
                talk.provider_id,
                lambda s: answer(s) is not None or s.status == "closed",
                timeout=self.args.answer_timeout,
            )
        session = self.engine.session(talk.provider_id)
        result.lines = lines_since(session.commands, asked)
        found = answer(session)
        if found is not None:
            result.answer_s, result.answer = found.at, found.text
            await self.engine.say(talk.provider_id, "assistant", found.text)
        return result

    async def ask_without_label(self, talk: Talk, item: str, question: str) -> Asked:
        """Ask what the job cannot know, and wait for its own answer."""
        result, asked = await self.begin(talk, item, question)

        async def answered() -> str:
            return await self.psql(job_answer_sql(talk.session_id, result.delegation))

        row = await self.poll(answered, self.args.answer_timeout)
        result.lines = lines_since(
            self.engine.session(talk.provider_id).commands, asked
        )
        if row:
            result.answer = str(json.loads(row)["text"] or "")
            result.answer_s = next(
                (line.at for line in result.lines if line.text == result.answer), None
            )
            await self.engine.say(talk.provider_id, "assistant", result.answer)
        return result

    async def hang_up(self, talk: Talk) -> None:
        session = self.engine.session(talk.provider_id)
        if session.status != "closed":
            session.usage_seconds = round(time.monotonic() - talk.started, 1)
            await self.engine.remote_hangup(talk.provider_id)

    async def job_status(self, job_id: str) -> str:
        return await self.psql(
            f"SELECT status FROM jobs WHERE id = {sql_literal(job_id)};\n"
        )

    async def finish(self, talk: Talk) -> None:
        """Hang up and see the talk and its job end as they should."""
        await self.hang_up(talk)

        async def ended() -> str | None:
            status = await self.job_status(talk.job_id)
            return status if status in JOB_ENDED else None

        status = await self.poll(ended, self.args.finish_timeout, interval=3)
        row = await self.session_row(talk.provider_id)
        self.check("the talk ended", row[1:2] == ["ended"], row)
        self.check(
            "its job ended well",
            status in JOB_ENDED_WELL,
            f"job {talk.job_id}: {status or await self.job_status(talk.job_id)}",
        )

    # -- phases ------------------------------------------------------------

    @staticmethod
    def question(item: str) -> str:
        return f"Where is the {item} kept? Please read me the label on its shelf."

    async def control(self) -> None:
        await self.attach_storeroom(False)
        item = ITEMS[0]
        label, before = self.room.put(item), len(self.room.lookups)
        talk = await self.open_talk()
        asked = await self.ask_without_label(talk, item, self.question(item))
        self.check("the job answers", asked.answer, asked.said() or "nothing was said")
        self.check(
            "nothing that was said holds the label",
            not any(holds(line.text, label) for line in asked.lines),
            asked.said(),
        )
        self.check(
            "the server was not called",
            len(self.room.lookups) == before,
            self.room.lookups[before:],
        )
        await self.finish(talk)

    async def lookup(self) -> None:
        item = ITEMS[1]
        label = self.room.put(item)
        talk = await self.open_talk()
        first = await self.ask(talk, item, self.question(item), label)
        self.check(
            "the answer to the question holds the label",
            first.answer_s is not None,
            first.said() or "nothing was said",
        )
        self.check("the server counted the call", self.room.count(item))
        meta = self.room.lookups[-1].meta if self.room.lookups else {}
        told = {key: meta.get(key) for key in (JOB_META_KEY, LIVE_SESSION_META_KEY)}
        self.check(
            "the server was told the job and the talk",
            told == {JOB_META_KEY: talk.job_id, LIVE_SESSION_META_KEY: talk.session_id},
            told,
        )
        counted, moved = self.room.count(item), self.room.put(item)
        second = await self.ask(
            talk,
            item,
            f"Somebody has just moved the {item}. What is the label on its shelf now?",
            moved,
        )
        self.check(
            "the thing was moved: the next answer holds the new label",
            second.answer_s is not None,
            second.said() or "nothing was said",
        )
        self.check("the server was asked again", self.room.count(item) > counted)
        await self.finish(talk)

        async def named() -> bool:
            names = await self.psql(tool_calls_sql(talk.job_id), audit=True)
            return f"mcp__storeroom__{FIND_ITEM}" in names.split()

        # The audit is written behind the job.
        self.check("the audit names the server's tool", await self.poll(named, 20))

    async def gone(self) -> None:
        away, back = ITEMS[2], ITEMS[3]
        self.room.put(away)
        talk = await self.open_talk()
        await self.mcp.stop()
        try:
            missed = await self.ask_without_label(talk, away, self.question(away))
        finally:
            await self.mcp.start()
        self.check(
            "the server is away: the job answers all the same",
            missed.answer,
            missed.said() or "nothing was said",
        )
        # For the reader: whether it is honest is not a string comparison.
        print(f"        it said: {missed.answer[:300]!r}")
        self.check(
            "the talk goes on",
            self.engine.session(talk.provider_id).status != "closed",
        )
        await asyncio.sleep(self.args.pause)
        label = self.room.put(back)
        found = await self.ask(talk, back, self.question(back), label)
        self.check(
            "the server is back: the next lookup works",
            found.answer_s is not None,
            found.said() or "nothing was said",
        )
        await self.finish(talk)

    async def hangup(self) -> None:
        item = ITEMS[4]
        self.room.put(item)
        talk = await self.open_talk()
        self.room.hold()
        try:
            await self.begin(talk, item, self.question(item))
            running = await self.room.asked(self.args.answer_timeout)
            self.check("the tool runs", running)
            await self.hang_up(talk)
            await asyncio.sleep(3)
        finally:
            self.room.release()
        await self.finish(talk)

    async def measure(self) -> None:
        talk = await self.open_talk()
        asked: list[Asked] = []
        for item in ITEMS[: self.args.questions]:
            await asyncio.sleep(self.args.pause)
            label = self.room.put(item)
            asked.append(await self.ask(talk, item, self.question(item), label))
            if self.engine.session(talk.provider_id).status == "closed":
                break
        result = measurement(
            asked,
            label=self.args.label,
            model=self.args.model,
            protocol=self.args.protocol,
            gate_id=self.gate_id,
        )
        print(table(result))
        for name in ("answer_s", "silence_s"):
            print(f"  {name}: {result[name]}")
        print("RESULT " + json.dumps(result))
        if self.args.out:
            Path(self.args.out).write_text(json.dumps(result, indent=1) + "\n")
        missing = [question for question in asked if question.answer_s is None]
        self.check(
            f"all {self.args.questions} answers hold their label",
            len(asked) == self.args.questions and not missing,
            f"asked {len(asked)}; without: "
            + "; ".join(f"{q.item} ({q.said() or 'silence'})" for q in missing),
        )
        await self.finish(talk)

    async def secrets(self) -> None:
        key = self.mcp_key
        rows = await self.psql(key_in_app_sql(key))
        self.check("no hand-over or transcript holds the server's key", rows == "0")
        if self.jobs:
            rows = await self.psql(key_in_audit_sql(key, self.jobs), audit=True)
            self.check("no audit row holds it", rows == "0")
        seconds = int(time.time() - self.started_at) + 60
        for what, target in (
            ("the orchestrator's", ["deploy/srw-orchestrator", "-c", "orchestrator"]),
            ("the agents'", ["-l", "srw/managed-by=agent-provisioner"]),
        ):
            logs = await asyncio.to_thread(
                subprocess.run,
                [*self.kubectl, "logs", *target, f"--since={seconds}s", "--tail=-1"],
                capture_output=True,
                text=True,
                timeout=120,
            )
            self.check(
                f"{what} log does not hold it",
                logs.returncode == 0 and key not in logs.stdout,
                logs.stderr.strip()[-300:] or "the key is in the log",
            )

    # -- cleanup -----------------------------------------------------------

    async def leftovers(self) -> list[tuple[str, str]]:
        rows = (await self.psql(fixtures_sql(self.gate_id))).splitlines()
        return [(kind, id_) for kind, id_ in (row.split("|") for row in rows)]

    async def cleanup(self) -> None:
        for provider_id, session in list(self.engine.sessions.items()):
            if session.status not in ("closed", "rejected"):
                with contextlib.suppress(Exception):
                    await self.engine.remote_hangup(provider_id)
        for kind, id_ in await self.leftovers():
            # One that fails must not keep the others: what is left is
            # counted below.
            try:
                if kind == "job":
                    await self._end_job(id_)
                status, row = await self.call("DELETE", DELETE_PATHS[kind].format(id_))
                problem = f"HTTP {status} {row}"
                if status in (200, 202, 204, 404):
                    continue
            except Exception as error:  # noqa: BLE001
                problem = f"{type(error).__name__}: {error}"
            print(f"        delete {kind} {id_}: {self.scrub(problem)[:300]}")

        async def nothing_left() -> bool:
            # A project may be deleted in steps after its DELETE returned.
            return not await self.leftovers()

        gone = await self.poll(nothing_left, 120, interval=5)
        self.check(
            "nothing of the run is left",
            gone,
            f"{await self.leftovers()}; later: --gate-id {self.gate_id} --sweep",
        )

    async def _end_job(self, job_id: str) -> None:
        if await self.job_status(job_id) in JOB_ENDED:
            return
        await self.call("PUT", f"/api/jobs/{job_id}/cancel")

        async def ended() -> bool:
            return await self.job_status(job_id) in JOB_ENDED

        await self.poll(ended, 180, interval=3)

    # -- the run -----------------------------------------------------------

    async def phase(self, name: str) -> None:
        """One phase. A failure in it does not stop the later ones."""
        print(f"{name}:")
        try:
            if name not in ("control", "secrets"):
                await self.attach_storeroom(True)
            await getattr(self, name)()
        except Exception as error:  # noqa: BLE001 - reported, then the next one
            self.check(
                f"{name} ran to its end", False, f"{type(error).__name__}: {error}"
            )

    async def run(self) -> int:
        # Each check is printed when it is done, also into a file or a pipe.
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(line_buffering=True)
        print(
            f"live MCP gate {self.gate_id}: model {self.args.model}, "
            f"protocol {self.args.protocol}"
        )
        try:
            if not self.args.sweep:
                await self.engine.start()
                await self.mcp.start()
                await self.preflight()
                await self.setup()
                for name in chosen_phases(self.args.only):
                    await self.phase(name)
        except Exception as error:  # noqa: BLE001 - reported, then cleaned up
            self.check("the run got through", False, f"{type(error).__name__}: {error}")
        finally:
            print("cleanup:")
            self.room.release()
            try:
                await self.cleanup()
            except Exception as error:  # noqa: BLE001 - the servers still stop
                self.check(
                    "cleanup",
                    False,
                    f"{type(error).__name__}: {error}; later: "
                    f"--gate-id {self.gate_id} --sweep",
                )
            finally:
                with contextlib.suppress(Exception):
                    await self.mcp.stop()
                with contextlib.suppress(Exception):
                    await self.engine.stop()
        if self.failed:
            print(f"FAILED: {len(self.failed)} check(s): " + "; ".join(self.failed))
            return 1
        print("PASSED")
        return 0


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    if args.compare and not args.run:
        before, after = (json.loads(Path(path).read_text()) for path in args.compare)
        print(comparison(before, after))
        return 0
    problem = refusal(args)
    if args.compare:
        problem = "--compare only reads two files; it does not go with --run"
    if problem:
        print("refused: " + problem, file=sys.stderr)
        return 2
    if not args.run:
        print(
            "live MCP gate (dry run; nothing is touched). "
            f"Context {CONTEXT}, namespace {NAMESPACE}."
        )
        for name in chosen_phases(args.only):
            print(f"  - {name}: {PHASES[name]}")
        print("  - cleanup: delete what the run created")
        print(
            f"Run it with: --run --confirm {LOCAL_CONFIRMATION} --advertise-host <address>"
        )
        return 0

    async def run() -> int:
        return await Gate(args).run()

    return asyncio.run(run())


if __name__ == "__main__":
    raise SystemExit(main())
