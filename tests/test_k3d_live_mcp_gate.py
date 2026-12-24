"""The k3d gate for lookups in a live job (``scripts/k3d-live-mcp-gate.py``;
never run against a cluster here).

Its safety contract, its two MCP servers through SRW's real MCP client, its
times, its SQL on a migrated PostgreSQL, and one whole run of it against a
stand-in for the cluster: the phone line's pod and the job are played by
:class:`Stand`, everything else is the gate's own code. The stand-in can also
do what the gate exists to catch.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib.util
import io
import json
import re
import socket
import subprocess
import sys
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from types import SimpleNamespace

import aiohttp
import pytest
import pytest_asyncio
from aiohttp import web

from agent.connectors.mcp import job_request_meta
from agent.tools.mcp.manager import MCPManager
from orchestrator.routers.automations import AutomationCreate, AutomationUpdate
from orchestrator.schemas.datasources import DatasourceCreate
from orchestrator.schemas.model_catalog import CatalogModelCreate
from orchestrator.schemas.projects import ProjectCreate, ProjectUpdate
from orchestrator.schemas.provider_catalog import LlmEndpointCreate
from orchestrator.services.connector_drivers.gpt_live_sip import (
    _CONFIG_KEYS,
    _webhook_secret_ok,
)
from orchestrator.services.datasource_config import validate_mcp_datasource
from shared.runtime.live.webhook import verify_webhook

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-live-mcp-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_live_mcp_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]
REACHABLE = [*CONFIRMED, "--advertise-host", "192.168.1.20"]
MODEL = "cheap-model"


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


# ---------------------------------------------------------------------------
# The safety contract
# ---------------------------------------------------------------------------


@pytest.fixture
def no_cluster(monkeypatch):
    def touched(*args, **kwargs):
        pytest.fail("must not touch the cluster")

    monkeypatch.setattr(subprocess, "run", touched)
    monkeypatch.setattr(urllib.request, "urlopen", touched)


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "main"],
        ["--context", "k3d-other"],
        ["--namespace", "default"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
        CONFIRMED,
        [*CONFIRMED, "--advertise-host", "0.0.0.0"],
        [*CONFIRMED, "--advertise-host", "127.0.0.1"],
        [*CONFIRMED, "--advertise-host", "8.8.8.8"],
        [*CONFIRMED, "--advertise-host", "example.com"],
        [*REACHABLE, "--gate-id", "lmg-xyz"],
        [*REACHABLE, "--gate-id", "x' OR 1=1"],
        [*REACHABLE, "--model", "bad model; rm -rf /"],
        [*REACHABLE, "--only", "lookup,nonsense"],
        [*REACHABLE, "--questions", "0"],
        [*REACHABLE, "--questions", "31"],
        [*REACHABLE, "--mcp-port", "18450"],
        [*REACHABLE, "--pause", "-1"],
        [*REACHABLE, "--label", "a b"],
        [*REACHABLE, "--engine-port", "80"],
        [*REACHABLE, "--answer-timeout", "0"],
        [*REACHABLE, "--compare", "a.json", "b.json"],
        ["--sweep"],
        ["--gate-id", "lmg-0123abcd", "--sweep"],
        [*CONFIRMED, "--sweep"],
    ],
)
def test_refuses_anything_outside_the_local_disposable_boundary(argv, no_cluster):
    assert gate.main(argv) == 2


def test_dry_run_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    for phase in gate.PHASES:
        assert f"  - {phase}:" in out
        assert callable(getattr(gate.Gate, phase))
    assert "dry run" in out and gate.LOCAL_CONFIRMATION in out


def test_only_keeps_the_plans_order():
    assert gate.chosen_phases("") == list(gate.PHASES)
    assert gate.chosen_phases("measure, lookup") == ["lookup", "measure"]


def test_the_gate_writes_nothing_by_sql():
    for script in (_SCRIPT, _SCRIPT.with_name("k3d_live_gate.py")):
        source = script.read_text()
        assert not re.search(r"INSERT INTO|UPDATE \w+ SET|DELETE FROM|TRUNCATE", source)
    kinds = re.findall(r"SELECT '(\w+)', id", gate.fixtures_sql("lmg-0123abcd"))
    # The order matters: no new work, then the jobs, then what they used.
    assert kinds == [kind for kind in gate.DELETE_PATHS if kind != "token"]
    assert kinds[:2] == ["automation", "job"] and kinds[-1] == "project"


# ---------------------------------------------------------------------------
# Labels and times
# ---------------------------------------------------------------------------


def test_a_label_is_found_however_the_model_strings_it_together():
    label = "amber falcon coral"
    for text in (
        "It says amber falcon coral.",
        "It says 'Amber, Falcon and Coral'.",
        "The label is AMBER-FALCON-CORAL",
    ):
        assert gate.holds(text, label), text
    for text in (
        "It says coral falcon amber.",
        "It says amber falcon.",
        "One moment, I am looking.",
        "chamber falconry corals",
        "",
    ):
        assert not gate.holds(text, label), text


def test_labels_are_fresh_and_stand_in_no_prompt():
    labels = {gate.new_label() for _ in range(200)}
    assert len(labels) > 195 and len(set(gate.WORDS)) == len(gate.WORDS)
    spoken = " ".join([gate.TASK, gate.GREETING, gate.FIND_ITEM_TEXT, *gate.ITEMS])
    assert not set(re.findall(r"[a-z]+", spoken.lower())) & set(gate.WORDS)
    # A name inside another one would answer for the wrong thing.
    assert not [(a, b) for a in gate.ITEMS for b in gate.ITEMS if a != b and a in b]


def _command(at: float, text: str, event="job_1", kind="commentary", delegation=None):
    return {
        "type": f"session.{kind}.append",
        "content": text,
        "event_id": event,
        "delegation_id": delegation,
        "received_at": at,
    }


def test_a_silence_is_what_lies_between_two_lines():
    lines = gate.lines_since(
        [
            _command(99.0, "before the question"),
            _command(102.0, "One moment.", kind="instructions"),
            _command(103.0, "not spoken", kind="thinking"),
            _command(110.0, "Still looking.", event="srw_fallback_x_d1"),
            _command(114.0, "It says amber.", delegation="d1"),
            {"type": "session.close", "received_at": 105.0},
        ],
        asked=100.0,
    )
    assert [(line.at, line.by) for line in lines] == [
        (2.0, "job"),
        (10.0, "pod"),
        (14.0, "job"),
    ]
    asked = gate.Asked("rope", "?", "d1", lines=lines, answer_s=14.0)
    assert asked.silence_s == 8.0 and asked.first_line_s == 2.0
    # Without a line in between, the whole wait was silent.
    alone = gate.Asked("rope", "?", "d1", lines=lines[-1:], answer_s=14.0)
    assert alone.silence_s == 14.0
    assert gate.Asked("rope", "?", "d1", lines=lines).silence_s is None


def _measured(label: str, answers: list[float | None], **changed) -> dict:
    asked = [
        gate.Asked(item, "?", "d", answer_s=seconds)
        for item, seconds in zip(gate.ITEMS, answers)
    ]
    values = {"model": MODEL, "protocol": "current", "gate_id": "lmg-0123abcd"}
    return gate.measurement(asked, label=label, **{**values, **changed})


def test_two_measurements_stand_side_by_side(tmp_path, capsys, no_cluster):
    before = _measured("before", [10.0, 12.0, 20.0, None])
    after = _measured("after", [5.0, 6.0, 8.0, 9.0])
    assert before["answer_s"] == {"median": 12.0, "p90": 20.0, "longest": 20.0}
    assert (before["asked"], before["answered"]) == (4, 3)
    assert before["questions"][3]["answer_s"] is None
    files = [tmp_path / "before.json", tmp_path / "after.json"]
    for path, result in zip(files, (before, after)):
        path.write_text(json.dumps(result))
    assert gate.main(["--compare", *map(str, files)]) == 0
    rows = [line.split() for line in capsys.readouterr().out.splitlines()]
    assert ["to", "the", "answer,", "median", "12.0", "7.0", "-5.0"] in rows
    assert ["longest", "silence,", "longest", "20.0", "9.0", "-11.0"] in rows
    assert ["answered", "3/4", "4/4"] in rows
    other = _measured("after", [5.0] * 4, model="other-model")
    assert "NOT THE SAME model" in gate.comparison(before, other)
    assert "NOT THE SAME" not in gate.comparison(before, after)


# ---------------------------------------------------------------------------
# The servers, through SRW's own MCP client
# ---------------------------------------------------------------------------


def _entry(server, key: str) -> dict:
    return {
        "type": "mcp",
        "name": "storeroom",
        "connection_url": server.url,
        "credentials": {"transport": "http", "auth": {"type": "bearer", "token": key}},
    }


async def _tools(manager) -> dict:
    await manager.connect_all()
    return {tool.name: tool for tool in manager.get_langchain_tools()}


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["current", "sessions"])
async def test_the_server_answers_counts_and_comes_back(protocol):
    room = gate.Storeroom()
    server = gate.SERVERS[protocol](room, "127.0.0.1", free_port(), "right-key")
    await server.start()
    meta = {gate.JOB_META_KEY: "job-7"}
    manager = MCPManager([_entry(server, "right-key")], request_meta=meta)
    stranger = MCPManager([_entry(server, "wrong-key")])
    try:
        assert await _tools(stranger) == {}
        tools = await _tools(manager)
        find = tools[f"mcp__storeroom__{gate.FIND_ITEM}"].coroutine
        assert f"mcp__storeroom__{gate.LIST_ITEMS}" in tools
        first = room.put("ladder")
        assert first in await find(item="the Ladder")
        assert room.count("ladder") == 1
        assert room.lookups[0].meta[gate.JOB_META_KEY] == "job-7"
        moved = room.put("ladder")
        assert moved != first and moved in await find(item="ladder")
        assert "Nothing is stored" in await find(item="spaceship")

        # Away, and back on the same port with nothing remembered.
        await server.stop()
        assert (await find(item="ladder")).startswith("Error: ")
        assert room.count("ladder") == 2
        await server.start()
        assert moved in await find(item="ladder")

        # A lookup the gate holds open.
        room.hold()
        waiting = asyncio.create_task(find(item="ladder"))
        assert await room.asked(5)
        await asyncio.sleep(0.2)
        assert not waiting.done()
        room.release()
        assert moved in await asyncio.wait_for(waiting, 5)
    finally:
        await manager.aclose()
        await stranger.aclose()
        await server.stop()


# ---------------------------------------------------------------------------
# A whole run against a stand-in for the cluster
# ---------------------------------------------------------------------------


class Stand:
    """What the gate meets instead of a cluster: the API with its request
    models, the line's pod, and a job that looks up and answers.

    ``fault`` is what the job does wrong, for the checks that must see it.
    """

    def __init__(self, run: "gate.Gate", fault: str = "") -> None:
        self.run, self.fault = run, fault
        self.fixtures: dict[str, tuple[str, dict]] = {}
        self.deleted: list[str] = []
        self.sessions: dict[str, dict] = {}
        self.jobs: dict[str, str] = {}
        self.answers: dict[tuple[str, str], str] = {}
        self.tasks: list[asyncio.Task] = []
        self.remembered: dict[str, str] = {}
        self.asked_for_the_pod = self.driver_pods = 0
        #: Jobs that wait for a chat model which gives no answer.
        self.paused: dict[str, str] = {}

    # -- the API ---------------------------------------------------------------

    MODELS = {
        "/api/projects": ("project", ProjectCreate),
        "/api/admin/providers/endpoints": ("endpoint", LlmEndpointCreate),
        "/api/admin/providers/models": ("model", CatalogModelCreate),
        "/api/datasources": ("connector", DatasourceCreate),
        "/api/automations": ("automation", AutomationCreate),
    }

    def call(self, method: str, path: str, body=None):
        if (method, path) == ("GET", "/api/auth/me"):
            return 200, {"user": {"id": str(uuid.uuid4())}, "credential": {}}
        if method == "POST":
            kind, model = self.MODELS[path]
            checked = model(**body)
            assert set(body) <= set(model.model_fields), body
            if getattr(checked, "type", "") == "mcp":
                validate_mcp_datasource(checked.connection_url, checked.credentials)
            elif kind == "connector":
                assert set(checked.config) <= _CONFIG_KEYS
                assert _webhook_secret_ok(checked.credentials["webhook_secret"])
            if kind == self.fault:
                return 422, {"detail": f"refused; key {self.run.mcp_key}"}
            row = str(uuid.uuid4())
            self.fixtures[row] = (kind, dict(body))
            return 200, {"id": row}
        kind, row = path.rsplit("/", 2)[1:]
        if method == "PATCH":
            {"projects": ProjectUpdate, "automations": AutomationUpdate}[kind](**body)
            self.fixtures[row][1].update(body)
            return 200, {"id": row}
        if method == "PUT" and path.endswith("/cancel"):
            self.jobs[kind] = "cancelled"
            return 200, {}
        assert method == "DELETE", (method, path)
        if self.fault == "delete-breaks" and not self.deleted:
            self.fault = ""
            raise ConnectionError("the orchestrator restarts")
        if row in self.jobs:
            assert self.jobs.pop(row) in gate.JOB_ENDED, "a running job is refused"
            self.deleted.append("job")
        else:
            self.deleted.append(self.fixtures.pop(row)[0])
        return 200, {"status": "deleted"}

    # -- the database ----------------------------------------------------------

    def psql(self, sql: str, *, audit: bool = False) -> str:
        if sql == gate.ENABLED_MODELS_SQL:
            return f"{MODEL}\nother-model"
        if "SELECT 'automation'" in sql:
            rows = [(kind, row) for row, (kind, _) in self.fixtures.items()]
            rows += [("job", job) for job in self.jobs]
            order = list(gate.DELETE_PATHS)
            rows.sort(key=lambda row: order.index(row[0]))
            return "\n".join("|".join(row) for row in rows)
        if "strpos(" in sql:
            assert self.run.mcp_key in sql
            return "1" if self.fault == "leak" else "0"
        quoted = re.findall(r"'([^']*)'", sql)
        if "FROM agent_audit" in sql:
            assert audit
            return f"wait_agent\nmcp__storeroom__{gate.FIND_ITEM}"
        if sql == gate.base.DRIVER_PODS_SQL:
            return str(self.driver_pods)
        if "FROM connector_driver_identities" in sql:
            # The pod is there a moment after the line.
            self.asked_for_the_pod += 1
            return "0" if self.fault == "no-pod" or self.asked_for_the_pod < 2 else "1"
        if "FROM live_session_events" in sql:
            answer = next(
                (text for key, text in self.answers.items() if set(key) <= set(quoted)),
                None,
            )
            return "" if answer is None else json.dumps({"text": answer})
        if "FROM live_sessions" in sql:
            row = self.sessions.get(quoted[-1])
            if row is None:
                return ""
            return "|".join([row["id"], row["status"], row["job"], row["at"], ""])
        if "'model_down'" in sql:
            job = next(job for job in self.jobs if job in quoted)
            return self.paused.get(job, "")
        assert sql.startswith("SELECT status FROM jobs")
        return self.jobs[quoted[0]]

    # -- the line's pod and the job ----------------------------------------------

    async def webhook(self, request: web.Request) -> web.Response:
        assert self.asked_for_the_pod >= 2, "a call before the pod is lost"
        payload = verify_webhook(
            self.run.webhook_secret, request.headers, await request.read()
        )
        provider = payload["data"]["session_id"]
        self.tasks.append(asyncio.create_task(self.talk(provider)))
        return web.json_response({"status": "ok"})

    def attached(self) -> bool:
        automation = next(b for k, b in self.fixtures.values() if k == "automation")
        connectors = automation["job_shape"]["execution"]["connectors"]
        assert gate.LINE_ALIAS in connectors
        return gate.CONNECTOR_ALIAS in connectors

    async def talk(self, provider: str) -> None:
        job = str(uuid.uuid4())
        row = {"id": str(uuid.uuid4()), "status": "active", "job": job, "at": ""}
        self.sessions[provider], self.jobs[job] = row, "processing"
        if self.fault == "model-down":
            self.jobs[job] = "paused"
            self.paused[job] = json.dumps(
                {"model_down": True, "reason": "503 no such lane", "status": "paused"}
            )
        base = f"{self.run.engine.api_base}/live/sessions/{provider}"
        headers = {"Authorization": f"Bearer {self.run.engine_key}"}
        manager, find = None, None
        if self.attached():
            entry = _entry(self.run.mcp, self.run.mcp_key)
            meta = job_request_meta(job, {"live_session": {"session_id": row["id"]}})
            manager = MCPManager([entry], request_meta=meta)
            tools = await _tools(manager)
            find = tools[f"mcp__storeroom__{gate.FIND_ITEM}"].coroutine
        async with aiohttp.ClientSession(headers=headers) as http:
            session = {"type": "live", "model": "fake"}
            await http.post(f"{base}/accept", json={"session": session})
            async with http.ws_connect(f"{base}/attach") as ws:

                async def say(text, *, event=None, kind="commentary", to=None):
                    await ws.send_json(
                        {
                            "type": f"session.{kind}.append",
                            "event_id": event or f"job_{uuid.uuid4().hex}",
                            "delegation_id": to,
                            "content": text,
                        }
                    )

                await say("Greet.", event="srw_greeting_1", kind="instructions")
                # The line answers all the same; only the job never comes.
                row["at"] = "" if job in self.paused else "2026-12-24"
                heard, answering = "", []
                async for message in ws:
                    event = message.json()
                    if event["type"] == "session.input_transcript.delta":
                        heard = event["delta"]
                    elif event["type"] == "session.delegation.created":
                        to = event["delegation"]["id"]
                        answering.append(
                            asyncio.create_task(self.answer(row, say, find, heard, to))
                        )
                hung_up_in_a_call = any(not task.done() for task in answering)
                for task in answering:
                    task.cancel()
                await asyncio.gather(*answering, return_exceptions=True)
        if manager is not None:
            await manager.aclose()
        row["status"] = "ended"
        failed = self.fault == "fails-on-hangup" and hung_up_in_a_call
        self.jobs[job] = "failed" if failed else "completed"

    async def answer(self, row, say, find, heard: str, to: str) -> None:
        item = next(item for item in gate.ITEMS if item in heard)
        await say("One moment, I am looking.", kind="instructions")
        if self.fault == "guesses":
            text = f"The label is {gate.new_label()}."
        elif self.fault == "tells-anyway":
            text = f"The label is {self.run.room.labels[item]}."
        elif self.fault == "stale" and item in self.remembered:
            text = self.remembered[item]
        elif find is None:
            text = "I cannot look that up. Shall I take a message?"
        else:
            text = await find(item=item)
            if text.startswith("Error: "):
                text = "I cannot look that up right now."
            self.remembered[item] = text
        await asyncio.sleep(0.05)
        if self.fault == "wrong-question":
            # The right words, but not as the answer to this question.
            await say(text, kind="instructions")
        await say(
            "I will come back to that." if self.fault == "wrong-question" else text,
            to=to,
        )
        self.answers[(row["id"], to)] = text


@contextlib.asynccontextmanager
async def stand_in(monkeypatch, *argv: str, fault: str = ""):
    args = gate.parser().parse_args(
        ["--run", "--confirm", gate.LOCAL_CONFIRMATION, "--model", MODEL]
        + ["--advertise-host", "127.0.0.1", "--pause", "0", "--questions", "3"]
        + ["--engine-port", str(free_port()), "--mcp-port", str(free_port())]
        + ["--answer-timeout", "8", "--attach-timeout", "10", "--finish-timeout", "10"]
        + list(argv)
    )
    run = gate.Gate(args)
    stand = Stand(run, fault)
    app = web.Application()
    app.router.add_post("/api/live/webhooks/{connector}", stand.webhook)
    runner = web.AppRunner(app)
    await runner.setup()
    port = free_port()
    await web.TCPSite(runner, "127.0.0.1", port).start()
    monkeypatch.setattr(gate, "BASE_URL", f"http://127.0.0.1:{port}")
    monkeypatch.setattr(run, "_call", stand.call)
    monkeypatch.setattr(run, "_psql", stand.psql)

    def from_a_pod(url: str) -> str:
        try:
            request = urllib.request.Request(url, data=b"{}")
            return str(urllib.request.urlopen(request, timeout=5).status)
        except urllib.error.HTTPError as error:
            return str(error.code)

    monkeypatch.setattr(run, "_status_from_a_pod", from_a_pod)
    refused = ["127.0.0.0/8"] if fault == "refused-range" else ["10.42.0.0/16"]
    monkeypatch.setattr(run, "_refused_ranges", lambda: refused)
    monkeypatch.setattr(run, "_setting", lambda name: "4")
    poll = run.poll
    monkeypatch.setattr(
        run, "poll", lambda read, timeout, interval=1.0: poll(read, timeout, 0.05)
    )
    log = run.mcp_key if fault == "logs-it" else "nothing special"
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda *a, **k: SimpleNamespace(returncode=0, stdout=log, stderr=""),
    )
    try:
        yield run, stand
    finally:
        for task in stand.tasks:
            task.cancel()
        await asyncio.gather(*stand.tasks, return_exceptions=True)
        await runner.cleanup()


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["current", "sessions"])
async def test_a_whole_run_passes_and_leaves_nothing(
    protocol, monkeypatch, capsys, tmp_path
):
    out_file = tmp_path / "after.json"
    async with stand_in(
        monkeypatch,
        *["--protocol", protocol, "--label", "after", "--out", str(out_file)],
    ) as (run, stand):
        assert await asyncio.wait_for(run.run(), 90) == 0, capsys.readouterr().out
        assert stand.fixtures == {} and stand.jobs == {}
        # The order of the deletes: nothing new, then the jobs, then the rest.
        assert stand.deleted[:2] == ["automation", "job"]
        assert stand.deleted[-1] == "project"
    out = capsys.readouterr().out
    for phase in gate.PHASES:
        assert f"\n{phase}:\n" in out
    assert "FAIL" not in out and out.rstrip().endswith("PASSED")
    for key in (run.mcp_key, run.engine_key, run.webhook_secret):
        assert key not in out
    result = json.loads(out_file.read_text())
    assert (result["asked"], result["answered"]) == (3, 3)
    assert result["protocol"] == protocol and result["label"] == "after"
    for question in result["questions"]:
        assert 0 <= question["first_line_s"] <= question["answer_s"] < 8
        assert question["silence_s"] <= question["answer_s"]
        assert question["lines"] == 2
    # The line for a log holds the same as the file.
    line = next(line for line in out.splitlines() if line.startswith("RESULT "))
    assert json.loads(line.removeprefix("RESULT ")) == result


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fault", "phase", "failed"),
    [
        (
            "tells-anyway",
            "control",
            ["nothing that was said holds the label"],
        ),
        (
            "guesses",
            "lookup",
            [
                "the answer to the question holds the label",
                "the server counted the call",
                "the server was told the job and the talk",
                "the thing was moved: the next answer holds the new label",
                "the server was asked again",
            ],
        ),
        (
            "stale",
            "lookup",
            [
                "the thing was moved: the next answer holds the new label",
                "the server was asked again",
            ],
        ),
        (
            "wrong-question",
            "measure",
            ["all 1 answers hold their label"],
        ),
        ("fails-on-hangup", "hangup", ["its job ended well"]),
        (
            "leak",
            "secrets",
            ["no hand-over or transcript holds the server's key"],
        ),
        (
            "logs-it",
            "secrets",
            [
                "the orchestrator's log does not hold it",
                "the agents' log does not hold it",
            ],
        ),
    ],
)
async def test_the_gate_sees_what_it_exists_to_catch(
    fault, phase, failed, monkeypatch, capsys
):
    more = ["--only", phase, "--questions", "1", "--answer-timeout", "1.5"]
    async with stand_in(monkeypatch, *more, fault=fault) as (run, stand):
        assert await asyncio.wait_for(run.run(), 60) == 1
        assert run.failed == failed, capsys.readouterr().out
        assert stand.fixtures == {} and stand.jobs == {}
    assert run.mcp_key not in capsys.readouterr().out


@pytest.mark.asyncio
async def test_a_server_that_stays_lost_fails_the_gate(monkeypatch, capsys):
    """The state before the repair: one lost connection, and the job had no
    tools any more."""
    monkeypatch.setattr("agent.tools.mcp.manager.MCP_RECONNECTS", 0)
    more = ["--only", "gone", "--answer-timeout", "2", "--protocol", "sessions"]
    async with stand_in(monkeypatch, *more) as (run, _stand):
        assert await asyncio.wait_for(run.run(), 60) == 1
    assert run.failed == ["the server is back: the next lookup works"]


@pytest.mark.asyncio
async def test_a_failed_set_up_is_cleaned_up_and_prints_no_key(monkeypatch, capsys):
    async with stand_in(monkeypatch, fault="automation") as (run, stand):
        assert await asyncio.wait_for(run.run(), 30) == 1
        assert stand.fixtures == {}
        assert stand.deleted == ["connector", "connector", "model", "endpoint"] + [
            "project"
        ]
    out = capsys.readouterr().out
    assert "creating the live automation failed: HTTP 422" in out
    assert "<key>" in out and run.mcp_key not in out
    for port in (run.args.engine_port, run.args.mcp_port):
        with socket.socket() as sock:
            assert sock.connect_ex(("127.0.0.1", port)) != 0


@pytest.mark.asyncio
async def test_a_delete_that_breaks_does_not_keep_the_others(monkeypatch, capsys):
    argv = ["--sweep", "--gate-id", "lmg-0123abcd"]
    async with stand_in(monkeypatch, *argv, fault="delete-breaks") as (run, stand):
        for kind in ("project", "connector", "automation"):
            stand.fixtures[str(uuid.uuid4())] = (kind, {})
        poll = run.poll
        monkeypatch.setattr(
            run, "poll", lambda read, timeout, interval=1: poll(read, 0)
        )
        assert await asyncio.wait_for(run.run(), 30) == 1
        assert stand.deleted == ["connector", "project"]
    assert run.failed == ["nothing of the run is left"]
    assert "--gate-id lmg-0123abcd --sweep" in capsys.readouterr().out


@pytest.mark.asyncio
async def test_a_line_without_a_pod_is_named_instead_of_called(monkeypatch, capsys):
    more = ["--attach-timeout", "0.5"]
    async with stand_in(monkeypatch, *more, fault="no-pod") as (run, stand):
        assert await asyncio.wait_for(run.run(), 30) == 1
        assert stand.fixtures == {} and stand.sessions == {}
    out = capsys.readouterr().out
    assert "the line's pod was not ready" in out and "Is the driver on" in out


@pytest.mark.asyncio
async def test_a_line_that_gets_no_place_for_its_pod_says_so(monkeypatch, capsys):
    """An installation at its cap only writes a warning into its log."""
    more = ["--attach-timeout", "0.5"]
    async with stand_in(monkeypatch, *more, fault="no-pod") as (run, stand):
        stand.driver_pods = 4
        assert await asyncio.wait_for(run.run(), 30) == 1
    out = capsys.readouterr().out
    assert "All 4 places for drivers' pods are taken" in out
    assert "connectors.servicePods.maxInstallation" in out


@pytest.mark.asyncio
async def test_a_model_that_is_away_is_named_at_once_and_ends_the_run(
    monkeypatch, capsys
):
    """SRW pauses such a job and tries again for hours. The gate waited for it
    phase after phase and then said that no job had attached."""
    more = ["--attach-timeout", "60"]
    async with stand_in(monkeypatch, *more, fault="model-down") as (run, stand):
        assert await asyncio.wait_for(run.run(), 20) == 1
        assert len(stand.sessions) == 1 and stand.fixtures == {}
    out = capsys.readouterr().out
    assert run.failed == ["the run got through"]
    assert f"the chat model {MODEL} gives no answer" in out
    assert "503 no such lane" in out and "--model" in out


@pytest.mark.asyncio
async def test_an_address_the_drivers_may_not_reach_is_named(monkeypatch, capsys):
    async with stand_in(monkeypatch, fault="refused-range") as (run, stand):
        assert await asyncio.wait_for(run.run(), 20) == 1
        assert stand.deleted == [] and stand.sessions == {}
    out = capsys.readouterr().out
    assert "refuses its drivers' pods 127.0.0.0/8" in out and "refusedCidrs" in out


@pytest.mark.asyncio
async def test_an_unknown_model_is_refused_before_anything_is_created(
    monkeypatch, capsys
):
    async with stand_in(monkeypatch, "--model", "nope") as (run, stand):
        assert await asyncio.wait_for(run.run(), 30) == 1
        assert stand.deleted == []
    assert f"Enabled: {MODEL}, other-model" in capsys.readouterr().out


@pytest.mark.asyncio
async def test_a_sweep_only_removes(monkeypatch, capsys):
    argv = ["--sweep", "--gate-id", "lmg-0123abcd"]
    async with stand_in(monkeypatch, *argv) as (run, stand):
        for kind in ("project", "connector", "automation"):
            stand.fixtures[str(uuid.uuid4())] = (kind, {})
        stand.jobs[str(uuid.uuid4())] = "processing"
        assert await asyncio.wait_for(run.run(), 30) == 0
        assert stand.deleted == ["automation", "job", "connector", "project"]
        assert run.engine._runner is None


def test_a_long_run_logs_in_again_when_its_login_ran_out(monkeypatch):
    args = gate.parser().parse_args(["--advertise-host", "127.0.0.1"])
    run = gate.Gate(argparse.Namespace(**vars(args)))
    tokens = iter(["first", "second"])
    monkeypatch.setattr(run, "_login", lambda: next(tokens))
    seen = []

    def urlopen(request, **kwargs):
        token = request.headers["Authorization"]
        seen.append(token)
        if token == "Bearer first":
            raise urllib.error.HTTPError(request.full_url, 401, "", {}, io.BytesIO(b""))
        return contextlib.nullcontext(SimpleNamespace(read=lambda: b"{}", status=200))

    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    assert run._call("GET", "/api/x") == (200, {})
    assert seen == ["Bearer first", "Bearer second"]


# ---------------------------------------------------------------------------
# The SQL on a migrated PostgreSQL
# ---------------------------------------------------------------------------


@pytest.fixture(scope="module")
def pg():
    from testcontainers.postgres import PostgresContainer

    container = None
    try:
        container = PostgresContainer("pgvector/pgvector:pg15")
        container.start()
    except Exception as exc:
        pytest.skip(f"No disposable PostgreSQL runtime: {type(exc).__name__}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2://", "postgresql://"
        )
    finally:
        container.stop()


@pytest_asyncio.fixture
async def databases(pg):
    import asyncpg

    from orchestrator.database.migrate import run_migrations

    migrations = ROOT / "src/orchestrator/database/migrations"
    admin = await asyncpg.connect(pg)
    await admin.execute("CREATE DATABASE gate_audit")
    await admin.close()
    app = await asyncpg.create_pool(pg, min_size=1, max_size=2)
    audit = await asyncpg.create_pool(
        pg.rsplit("/", 1)[0] + "/gate_audit", min_size=1, max_size=2
    )
    try:
        await run_migrations(app, migrations / "app")
        await run_migrations(audit, migrations / "audit")
        yield app, audit
    finally:
        await app.close()
        await audit.close()


async def _rows(pool, sql: str) -> list[tuple]:
    found: list[tuple] = []
    for statement in filter(None, (part.strip() for part in sql.split(";\n"))):
        found += [tuple(row) for row in await pool.fetch(statement)]
    return found


@pytest.mark.asyncio
async def test_the_sql_reads_what_the_gate_needs(databases):
    app, audit = databases
    name, other = "lmg-0123abcd", "lmg-ffffffff"
    job, session = uuid.uuid4(), uuid.uuid4()
    ids = {}
    for project in (name, other):
        ids[project] = await app.fetchval(
            "INSERT INTO projects (name) VALUES ($1) RETURNING id", project
        )
    await app.execute(
        "INSERT INTO jobs (id, description, project_id, status) "
        "VALUES ($1, 'call', $2, 'completed'), ($3, 'other', $4, 'completed')",
        job,
        ids[name],
        uuid.uuid4(),
        ids[other],
    )
    endpoint = await app.fetchval(
        "INSERT INTO llm_endpoints (label, base_url) VALUES ($1, 'http://x/v1') "
        "RETURNING id",
        name,
    )
    model = await app.fetchval(
        "INSERT INTO models (provider_kind, provider_ref, model_id, display_label, "
        "capabilities, family) VALUES ('endpoint', $1, $2, 'x', "
        "ARRAY['live_voice'], 'default') RETURNING id",
        str(endpoint),
        name,
    )
    connector = await app.fetchval(
        "INSERT INTO datasources (name, type) VALUES ($1, 'gpt_live_sip') RETURNING id",
        f"{name} line",
    )
    assert await _rows(app, gate.fixtures_sql(name)) == [
        ("job", job),
        ("connector", connector),
        ("model", model),
        ("endpoint", endpoint),
        ("project", ids[name]),
    ]
    assert await _rows(app, gate.ENABLED_MODELS_SQL) == []

    stuck = gate.base.job_stuck_sql(str(job))
    assert await _rows(app, stuck) == []
    outage = json.dumps({"freeze_type": "llm_unavailable", "error_summary": "503 x"})
    for change, reason in (
        # Paused by hand: it goes on when somebody resumes it.
        ("status='paused'", None),
        (f"freeze_data='{outage}'", "503 x"),
        # A pause may keep the freeze in the context instead.
        (
            "context=jsonb_build_object('last_freeze_data', freeze_data), "
            "freeze_data=NULL",
            "503 x",
        ),
        ("status='processing'", None),
        ("status='failed', error_message='no workspace'", "no workspace"),
        ("status='completed'", None),
    ):
        await app.execute(f"UPDATE jobs SET {change} WHERE id=$1", job)
        found = [json.loads(row[0]) for row in await _rows(app, stuck)]
        assert [row["reason"] for row in found] == ([reason] if reason else []), change
        assert [row["model_down"] for row in found] == (
            [reason == "503 x"] if reason else []
        )

    ready = gate.line_ready_sql(str(connector))
    assert await _rows(app, ready) == [(0,)]
    await app.execute(
        "INSERT INTO connector_driver_identities (token_hash, token_last_four, "
        "connector_id, driver, image_digest, pod_namespace, pod_name, "
        "credential_generation, image_reference) VALUES ($1, 'last', $2, "
        "'srw.gpt-live-sip/v1', $3, 'drivers', 'pod', $4, 'image:1')",
        b"x" * 32,
        connector,
        "sha256:" + "a" * 64,
        "hmac-sha256:" + "b" * 64,
    )
    assert await _rows(app, ready) == [(0,)]
    await app.execute("UPDATE connector_driver_identities SET ready_at = now()")
    assert await _rows(app, ready) == [(1,)]

    key = "gate-key-with-'quote"
    await app.execute(
        "INSERT INTO live_sessions (id, connector_id, provider_session_id, origin, "
        "status, job_id, attached_at) VALUES ($1, $2, 'live_1', 'webhook', 'active', "
        "$3, now())",
        session,
        connector,
        job,
    )
    ((row_id, status, row_job, attached, error),) = await _rows(
        app, gate.session_sql("live_1")
    )
    assert (row_id, status, row_job, error) == (session, "active", str(job), "")
    assert attached
    for kind, text in (
        ("fallback", "Please try again later."),
        ("follow_up", "This takes longer."),
        ("answer", "It says\namber falcon coral."),
    ):
        assert await _rows(app, gate.job_answer_sql(str(session), "d1")) == []
        await app.execute(
            "INSERT INTO live_session_events (session_id, kind, text, delegation_id) "
            "VALUES ($1, $2, $3, 'd1')",
            session,
            kind,
            text,
        )
    ((answer,),) = await _rows(app, gate.job_answer_sql(str(session), "d1"))
    # One line of psql's output, whatever the answer holds.
    assert "\n" not in answer
    assert json.loads(answer) == {"text": "It says\namber falcon coral."}

    assert await _rows(app, gate.key_in_app_sql(key)) == [(0,)]
    await app.execute(
        "UPDATE live_sessions SET handoff = jsonb_build_object('token', $1::text)", key
    )
    assert await _rows(app, gate.key_in_app_sql(key)) == [(1,)]

    await audit.execute(
        "INSERT INTO agent_audit (job_id, step_type, payload) VALUES "
        "($1, 'tool', $2::jsonb)",
        job,
        json.dumps({"tool": {"name": "mcp__storeroom__find_item"}}),
    )
    assert await _rows(audit, gate.tool_calls_sql(str(job))) == [
        ("mcp__storeroom__find_item",)
    ]
    jobs = [str(job), str(uuid.uuid4())]
    assert await _rows(audit, gate.key_in_audit_sql(key, jobs)) == [(0,)]
    assert await _rows(audit, gate.key_in_audit_sql("find_item", jobs)) == [(1,)]
