"""The browser talk gate against the real voice gateway.

``scripts/k3d-browser-talk-gate.py`` runs whole here: its page, its three
models, and between them SRW's own gateway with the audio socket, the cascade
and the detectors a cluster uses. Only SRW around the gateway is played: the
API, the databases, and for each talk the line's pod and the job. The faults
below are what the gate exists to notice.

Design: knowledge-base/knowledge/features/browser_live_talk.md §12 row 5, §12.1.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import json
import re
import sys
import time
import uuid
from pathlib import Path

import pytest
from aiohttp.test_utils import TestServer

from tests._voice_venv import need_pipecat

need_pipecat()

from voice_gateway.audio_socket import SocketSettings, SocketSource  # noqa: E402
from voice_gateway.config import Config  # noqa: E402
from voice_gateway.server import Gateway  # noqa: E402

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts/k3d-browser-talk-gate.py"
_spec = importlib.util.spec_from_file_location("k3d_browser_talk_gate", _SCRIPT)
gate = sys.modules[_spec.name] = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)


class Journal(list):
    """A talk's rows, each with what every row has."""

    def append(self, row: dict) -> None:
        super().append({"delegation": None, "event": None, "at": time.time(), **row})


KEY = "gateway-key"
VOICE, ONE_PLACE = "gate-models", "gate-one-place"


class Stand:
    """SRW around the gateway. ``fault`` is what it does wrong. ``joins`` is when
    a job is there: without a workspace, and with one to start first."""

    def __init__(self, run, fault: str = "", joins=(0.3, 0.3)) -> None:
        self.run, self.fault, self.joins = run, fault, joins
        self.fixtures: dict[str, tuple[str, dict]] = {}
        self.deleted: list[str] = []
        self.tokens: dict[str, list[str]] = {}
        self.sessions: dict[str, dict] = {}
        self.jobs: dict[str, str] = {}
        self.costs: dict[str, list[dict]] = {}
        self.keys: dict[str, tuple[int, dict]] = {}
        self.tasks: set[asyncio.Task] = set()
        self.http = None

    # -- the gateway -----------------------------------------------------------

    def gateway(self) -> Gateway:
        def profile(path: str, **llm) -> dict:
            base = f"http://127.0.0.1:{self.run.models.port}{path}"
            return {
                "engine": "cascade",
                "stt": {"base_url": base, "model": "gate"},
                "llm": {"base_url": base, "model": "gate", **llm},
                "tts": {"base_url": base, "model": "gate", "voice": "gate"},
            }

        self.pages = SocketSource(
            SocketSettings(port=0, public_url="ws://127.0.0.1/live-audio")
        )
        profiles = {VOICE: profile("/v1"), ONE_PLACE: profile("/one/v1", max_talks=1)}
        self.gateway_app = Gateway(
            Config("127.0.0.1", 0, (KEY.encode(),), "http://srw.test", {}, profiles),
            sources=[self.pages],
        )
        return self.gateway_app

    async def at_the_gateway(self, method: str, path: str, body=None):
        async with self.http.request(
            method,
            self.api.make_url(path),
            json=body,
            headers={"Authorization": f"Bearer {KEY}"},
        ) as response:
            return response.status, await response.json() if (
                response.content_length
            ) else None

    # -- the API ---------------------------------------------------------------

    KINDS = {
        "/api/projects": "project",
        "/api/datasources": "connector",
        "/api/automations": "automation",
    }

    async def call(self, method: str, path: str, body=None, headers=None):
        if path == "/api/admin/providers/defaults/live-voices":
            backup = {"name": "Spare 7741"} if self.fault == "has-a-backup" else None
            return 200, {"live_voice": None, "live_voice_fallback": backup}
        if path == "/api/auth/me":
            return 200, {"user": {"id": str(uuid.uuid4())}}
        if path.endswith("/live-sessions"):
            scopes = self.tokens.get((headers or {}).get("Authorization", ""))
            if scopes is None:
                return 401, {"detail": "not signed in"}
            if "live:start" not in scopes and self.fault != "any-scope":
                return 403, {"detail": "insufficient scope"}
            return await self.start(path.split("/")[3], body, headers)
        if path == "/api/jobs" and headers:
            return 403, {"detail": "insufficient scope"}
        assert headers is None, path
        if path == "/api/api-keys":
            token, row = "ak_" + uuid.uuid4().hex, str(uuid.uuid4())
            self.tokens[f"Bearer {token}"] = body["scopes"]
            self.fixtures[row] = ("token", body)
            return 200, {"id": row, "token": token}
        if method == "POST":
            row = str(uuid.uuid4())
            self.fixtures[row] = (self.KINDS[path], dict(body))
            return 201, {"id": row}
        kind, row = path.rsplit("/", 2)[1:]
        if method == "PATCH":
            self.fixtures[row][1].update(body)
            return 200, {"id": row}
        if method == "PUT":
            self.jobs[kind] = "cancelled"
            return 200, {}
        assert method == "DELETE"
        if kind == "jobs":
            await self.delete_job(row)
            self.deleted.append("job")
        else:
            self.deleted.append(self.fixtures.pop(row)[0])
        return 200, {}

    async def start(self, automation: str, body: dict, headers: dict):
        key = headers.get("Idempotency-Key")
        if key in self.keys:
            status, answer = self.keys[key]
            session = self.sessions[answer["session_id"]]
            if session["status"] != "active":
                return 409, {"detail": {"code": "live_session_over"}}
            status, again = await self.open(session["provider"], session["model"])
            if status != 201:
                return status, {"detail": again["error"]}
            return 201, {**answer, "transport": again}
        settings = self.fixtures[automation][1]
        uid = settings["job_shape"]["execution"]["connectors"]["line"]["ref"]["uid"]
        config = self.fixtures[uid][1]["config"]
        status, opened = await self.open("live_" + uuid.uuid4().hex, config["model"])
        if status != 201:
            if self.fault == "busy-leaves-a-job":
                self.jobs[str(uuid.uuid4())] = "failed"
            return status, {"detail": opened["error"]}
        session, job = str(uuid.uuid4()), str(uuid.uuid4())
        self.jobs[job] = "processing"
        self.sessions[session] = {
            "id": session,
            "automation": automation,
            "provider": opened["session_id"],
            "model": config["model"],
            "job_id": job,
            "status": "active",
            "attached": False,
            "attached_at": None,
            "accepted_at": time.time(),
            "close_reason": None,
            "error": None,
            "seconds": None,
            "place": body["place"],
            "journal": [],
        }
        live = settings["config_override"]["subagents"]["roster"]["voice"]["live"]
        facts = body.get("briefing", "")
        if self.fault == "no-briefing":
            facts = ""
        status, _ = await self.at_the_gateway(
            "POST",
            f"/v1/live/sessions/{opened['session_id']}/accept",
            {
                "session": {
                    "type": "live",
                    "model": config["model"],
                    "instructions": f"You answer for a guest house.\n{facts}",
                    "audio": {"output": {"voice": "marin"}},
                    "delegation": {"type": "client"},
                }
            },
        )
        assert status == 200
        task = asyncio.create_task(
            self.talk(self.sessions[session], live["greeting"], settings, config)
        )
        self.tasks.add(task)
        self.keys[key] = (
            201,
            {
                "job_id": job,
                "session_id": session,
                "transport": opened,
            },
        )
        return self.keys[key]

    async def open(self, provider: str, model: str):
        status, body = await self.at_the_gateway(
            "POST",
            "/v1/live/sessions",
            {
                "transport": {"type": "websocket"},
                "session_id": provider,
                "model": model,
            },
        )
        if status == 201:
            port = self.pages.runner.addresses[0][1]
            body["url"] = f"ws://127.0.0.1:{port}/live-audio"
        return status, body

    async def delete_job(self, job: str) -> None:
        for row in [s for s in self.sessions.values() if s["job_id"] == job]:
            if row["status"] == "active":
                await self.at_the_gateway(
                    "POST", f"/v1/live/sessions/{row['provider']}/hangup", {}
                )
                while row["status"] == "active":
                    await asyncio.sleep(0.02)
            if self.fault != "words-stay":
                del self.sessions[row["id"]]
        del self.jobs[job]

    # -- the line's pod and the job ----------------------------------------------

    async def talk(self, row: dict, greeting: str, automation: dict, config: dict):
        journal, count = Journal(), 0
        row["journal"] = journal
        there = asyncio.Event()
        starts = "workspace" not in automation["job_shape"]
        ws = await self.http.ws_connect(
            self.api.make_url(f"/v1/live/sessions/{row['provider']}/attach"),
            headers={"Authorization": f"Bearer {KEY}"},
        )

        async def append(kind: str, content: str, **more) -> None:
            nonlocal count
            count += 1
            event = {"type": f"session.{kind}.append", "event_id": f"e{count}"}
            await ws.send_json({**event, "content": content, **more})

        async def attach() -> None:
            await asyncio.sleep(self.joins[starts])
            row["attached"], row["attached_at"] = True, time.time()
            there.set()
            if self.fault == "greets-twice":
                await append("instructions", f'Say exactly: "{greeting}"')

        async def answer(delegation: str) -> None:
            asked = next(
                r["text"] for r in reversed(journal) if r["speaker"] == "caller"
            )
            await asyncio.sleep(0.5)
            if not there.is_set():
                early = asyncio.create_task(not_there_yet(delegation))
                helpers.append(early)
                await there.wait()
                early.cancel()
                if self.fault == "gives-up":
                    return
            text = "I do not know that."
            known = re.search(r"code word for the key box is: ([a-z ]+)", known_text())
            if "read back" in asked:
                text = "Here it is: " + asked.rpartition(": ")[2] + "."
            elif known and self.fault != "forgets":
                text = f"The code word is {known[1]}."
            if self.fault == "tells-the-other-room":
                told = [s for s in self.sessions.values() if s is not row]
                text += " ".join(r["text"] for s in told for r in s["journal"])
            journal.append(
                {
                    "kind": "answer",
                    "speaker": "job",
                    "text": text,
                    "delegation": delegation,
                }
            )
            await append("commentary", text, delegation_id=delegation)
            if self.fault == "says-it-twice":
                await append("commentary", text)

        async def not_there_yet(delegation: str) -> None:
            """The driver's word about a question whose job is on its way."""
            await asyncio.sleep(config.get("no_job_fallback_s", 8))
            if self.fault == "says-nothing":
                return
            about = {"speaker": "recorder", "delegation": delegation}
            if self.fault == "gives-up":
                text = "Tell the caller that a colleague will call."
                journal.append({"kind": "fallback", "text": text, **about})
                await append("commentary", text, delegation_id=delegation)
                return
            text = "Tell the caller that the answer takes a little longer."
            journal.append({"kind": "instruction", "text": text, **about})
            await append("instructions", text, delegation_id=delegation)

        def known_text() -> str:
            return automation["prompt"]

        helpers = [asyncio.create_task(attach())]
        await append("instructions", f'Say exactly these words: "{greeting}"')
        clock, quiet = asyncio.get_running_loop().time, config.get("idle_hangup_s")
        last, failed = clock(), False
        while True:
            left = quiet and max(0.01, last + quiet - clock())
            try:
                message = await ws.receive_json(timeout=left)
            except TimeoutError:
                row["close_reason"], quiet = "idle", None
                await ws.send_json({"type": "session.close"})
                continue
            kind = message["type"]
            if kind.endswith("_transcript.delta"):
                last = clock()
                speaker = "caller" if "input" in kind else "assistant"
                journal.append(
                    {"kind": "transcript", "speaker": speaker, "text": message["delta"]}
                )
            elif kind == "session.delegation.created":
                handed = {"text": "", "delegation": message["delegation"]["id"]}
                journal.append({"kind": "delegation", "speaker": "", **handed})
                helpers.append(asyncio.create_task(answer(message["delegation"]["id"])))
            elif kind == "error":
                failed = True
                text = message["error"]["message"]
                if self.fault != "hides-the-failure":
                    journal.append({"kind": "error", "speaker": "", "text": text})
            elif kind == "session.closed":
                break
        await ws.close()
        for helper in helpers:
            helper.cancel()
        row["seconds"] = message["usage"]["seconds"]
        # The driver knows six reasons and writes any other as this one.
        reason = message["reason"].replace("voice_failed", "unknown")
        row["close_reason"] = row["close_reason"] or reason
        cost = {"quantity": row["seconds"], "ref_id": row["job_id"]}
        self.costs[row["id"]] = [cost] * (2 if self.fault == "billed-twice" else 1)
        ends = "failed" if failed and self.fault != "calls-it-done" else "completed"
        if self.fault == "fails-on-hangup" and message["reason"] == "remote_hangup":
            ends = "failed"
        row["status"] = "ended"
        if row["job_id"] in self.jobs:
            self.jobs[row["job_id"]] = ends

    # -- the databases -----------------------------------------------------------

    def psql(self, sql: str, *, audit: bool = False) -> str:
        quoted = re.findall(r"'([^']*)'", sql)
        if sql == gate.base.ENABLED_MODELS_SQL:
            return "cheap-model"
        if sql == gate.LIVE_VOICES_SQL:
            return f"{VOICE}\n{ONE_PLACE}"
        if "SELECT 'automation'" in sql:
            rows = [(kind, row) for row, (kind, _) in self.fixtures.items()]
            rows += [("job", job) for job in self.jobs]
            order = list(gate.base.DELETE_PATHS)
            rows.sort(key=lambda row: order.index(row[0]))
            return "\n".join("|".join(row) for row in rows)
        if "FROM usage_events" in sql:
            assert audit
            return json.dumps(self.costs.get(quoted[-1], []))
        if "FROM connector_driver_identities" in sql:
            return "1"
        if "'model_down'" in sql:
            return ""
        if sql.startswith("SELECT status FROM jobs"):
            return self.jobs[quoted[0]]
        if "automation_id" in sql:
            talks = [s for s in self.sessions.values() if s["automation"] == quoted[0]]
            return str(len(talks) + len(self.jobs))
        if "count(*) FROM live_session_events" in sql:
            row = self.sessions.get(quoted[0])
            return str((1 + len(row["journal"]) if row else 0))
        if "FROM live_session_events" in sql:
            return json.dumps([*self.sessions[quoted[-1]]["journal"]])
        assert "FROM live_sessions" in sql, sql
        row = self.sessions[quoted[-1]]
        return json.dumps({k: v for k, v in row.items() if k != "journal"})


@contextlib.asynccontextmanager
async def stand_in(monkeypatch, *argv: str, fault: str = "", joins=(0.3, 0.3)):
    args = gate.parser().parse_args(
        ["--run", "--confirm", gate.base.LOCAL_CONFIRMATION, "--model", "cheap-model"]
        + ["--voice", VOICE, "--one-place-voice", ONE_PLACE]
        + ["--models-host", "192.168.1.20", *argv]
    )
    assert gate.refusal(args) is None
    args.models_host, args.models_port = "127.0.0.1", 0
    run = gate.Gate(args)
    stand, loop = Stand(run, fault, joins), asyncio.get_running_loop()

    def call(method, path, body=None, *, headers=None):
        waiting = stand.call(method, path, body, headers)
        return asyncio.run_coroutine_threadsafe(waiting, loop).result(60)

    monkeypatch.setattr(run, "_call", call)
    monkeypatch.setattr(run, "_psql", stand.psql)
    monkeypatch.setattr(run, "_status_from_a_pod", lambda url: "401")
    files = "/tmp/turn.wav 32044\nlooked" if fault == "keeps-sound" else "looked"
    monkeypatch.setattr(run, "_in_a_pod", lambda *_: files)
    start = run.start

    async def started() -> None:
        await start()
        stand.http = run.http
        stand.api = TestServer(stand.gateway().app)
        await stand.api.start_server()

    monkeypatch.setattr(run, "start", started)
    stop = run.stop

    async def stopped() -> None:
        for task in stand.tasks:
            task.cancel()
        await asyncio.gather(*stand.tasks, return_exceptions=True)
        await stand.api.close()
        await stop()

    monkeypatch.setattr(run, "stop", stopped)
    yield run, stand


async def finished(monkeypatch, phases: str, fault: str = "") -> gate.Gate:
    """One run of the gate, to its end."""
    more = ["--answer-timeout", "8"] if fault else []
    joins = (0.3, 0.3)
    if phases == "early":
        joins = (8.0, 16.0) if fault else (15.0, 45.0)
    asked = ("--only", phases, *more)
    async with stand_in(monkeypatch, *asked, fault=fault, joins=joins) as pair:
        run, stand = pair
        status = await asyncio.wait_for(run.run(), 110)
        assert status == bool(run.failed)
        assert fault or stand.fixtures == stand.jobs == {}
        return run


@pytest.mark.asyncio
async def test_every_phase_passes_against_the_real_gateway(monkeypatch):
    """At once, as talks are real time: each run has a gateway of its own."""
    monkeypatch.setattr(gate, "IDLE_S", 6)
    groups = ("rights,greeting,control,answer,idle", "interrupt,end,hangup", "stage")
    # A question at second 2, and the job at second 15 and at second 45.
    groups += ("reload,two", "delete,busy", "early")
    here = {name for group in groups for name in group.split(",")}
    assert set(gate.PHASES) - here == {"gateway-gone", "phone", "real"}
    runs = await asyncio.gather(*(finished(monkeypatch, group) for group in groups))
    assert [run.failed for run in runs] == [[]] * len(groups)


@pytest.mark.asyncio
async def test_an_installation_with_a_backup_voice(monkeypatch, capsys):
    """It goes on when the gate's voice fails, so ``stage`` cannot see the failure."""
    run = await finished(monkeypatch, "stage", "has-a-backup")
    assert run.failed == ["the run got through"] and run.talks == []
    assert "Spare 7741" in capsys.readouterr().out
    # A whole run says so and goes on without the phase.
    options = ("--only", "", "--advertise-host", "192.168.1.20")
    async with stand_in(monkeypatch, *options, fault="has-a-backup") as (run, _):
        await run.start()
        try:
            await run.preflight()
        finally:
            await run.stop()
    assert "stage" not in run.chosen_phases() and "greeting" in run.chosen_phases()
    assert "left out: stage" in (said := capsys.readouterr().out)
    assert "Spare 7741" in said and run.failed == []


FAULTS = {
    # First, as they take longest.
    "gives-up": ("early", "without a workspace: the job's answer is heard once"),
    "says-it-twice": ("early", "without a workspace: the job's answer is heard once"),
    "says-nothing": ("early", "the driver says that it takes longer"),
    "any-scope": ("rights", "with jobs:write alone: refused"),
    "greets-twice": ("greeting", "the greeting was heard once"),
    "no-briefing": ("greeting", "the voice knows what the page told it"),
    "forgets": ("answer", "the words only the job knows are heard"),
    "billed-twice": ("end", "it cost one row"),
    "keeps-sound": ("end", "the gateway wrote no file"),
    "calls-it-done": ("stage", "its job is marked as failed"),
    "hides-the-failure": ("stage", "the talk's record names the failure"),
    "fails-on-hangup": ("hangup", "its job ended well"),
    "tells-the-other-room": ("two", "has no word of the other"),
    "words-stay": ("delete", "no row of the talk or the job is left"),
    "busy-leaves-a-job": ("busy", "it left no talk and no job"),
}


@pytest.mark.asyncio
async def test_what_the_gate_must_notice(monkeypatch):
    few = asyncio.Semaphore(5)

    async def seen(fault: str, phases: str, check: str) -> bool:
        async with few:
            run = await finished(monkeypatch, phases, fault)
        return any(check in name for name in run.failed)

    noticed = await asyncio.gather(
        *(seen(fault, *expected) for fault, expected in FAULTS.items())
    )
    assert dict(zip(FAULTS, noticed)) == dict.fromkeys(FAULTS, True)
