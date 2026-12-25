"""The k3d gate for talks from a page (``scripts/k3d-browser-talk-gate.py``;
never run against a cluster here).

Its safety contract, the requests it sends against the API's own models, its
SQL on a migrated PostgreSQL, the sound it reads its answers from, and its
times. Its phases run whole, against the real voice gateway, in
``test_voice_gateway_browser_talk_gate.py``, which needs Pipecat.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import re
import subprocess
import sys
import time
import urllib.request
import uuid
import wave
from pathlib import Path

import pytest

from orchestrator.routers.automations import (
    AutomationCreate,
    AutomationUpdate,
    LiveSessionStart,
)
from orchestrator.schemas.datasources import DatasourceCreate
from orchestrator.schemas.model_catalog import CatalogModelCreate
from orchestrator.schemas.projects import ProjectCreate, ProjectUpdate
from orchestrator.schemas.provider_catalog import LlmEndpointCreate
from orchestrator.schemas.tokens import ApiKeyCreate
from orchestrator.security.token_scopes import VALID_PAT_SCOPES
from orchestrator.services.connector_drivers.gpt_live_sip import _CONFIG_KEYS
from tests import _fake_voice_models as models
from tests.test_k3d_live_mcp_gate import _rows, databases, pg  # noqa: F401 (fixtures)

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-browser-talk-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_browser_talk_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = sys.modules[_SPEC.name] = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.base.LOCAL_CONFIRMATION]
VOICE = ["--voice", "gate-models"]
READY = [*CONFIRMED, *VOICE, "--models-host", "192.168.1.20"]
PHONE = ["--advertise-host", "192.168.1.20"]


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
    ("argv", "why"),
    [
        (["--context", "main"], "only the context"),
        (["--namespace", "default"], "only the context"),
        (["--run"], "--confirm"),
        (["--confirm", gate.base.LOCAL_CONFIRMATION], "only together"),
        (CONFIRMED, "needs a line"),
        ([*CONFIRMED, *VOICE], "--models-host"),
        ([*CONFIRMED, *VOICE, "--models-host", "0.0.0.0"], "--models-host"),
        ([*CONFIRMED, *VOICE, "--models-host", "8.8.8.8"], "--models-host"),
        ([*READY, "--gate-id", "lmg-0123abcd"], "--gate-id looks like btg-"),
        ([*READY, "--gate-id", "x' OR 1=1"], "--gate-id looks like"),
        ([*READY, "--model", "bad model; rm -rf /"], "--model"),
        ([*READY, "--one-place-voice", "a b"], "is not a model id"),
        ([*READY, "--only", "end,nonsense"], "unknown phase: nonsense"),
        ([*READY, "--only", "end,real"], "run it alone"),
        ([*READY, "--only", "gateway-gone"], "--restart-gateway"),
        ([*READY, "--only", "phone"], "--advertise-host"),
        ([*READY, "--only", "busy"], "--one-place-voice"),
        ([*READY, "--only", "real"], "--sounds and --hardware"),
        ([*READY, "--models-port", "80"], "ports"),
        ([*READY, "--models-port", "18462"], "two different ports"),
        ([*CONFIRMED, "--connector", "x' OR 1=1"], "the id of a row"),
        ([*READY, "--sweep"], "--gate-id"),
        (["--gate-id", "btg-0123abcd", "--sweep"], "--sweep"),
        (
            [*CONFIRMED, "--automation", str(uuid.uuid4()), "--only", "answer"],
            "write the automation's text",
        ),
        (
            [*CONFIRMED, "--connector", str(uuid.uuid4()), "--only", "idle"],
            "--voice",
        ),
    ],
)
def test_refuses_what_lies_outside_its_boundary(argv, why, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert why in capsys.readouterr().err


def test_real_sound_is_asked_for_by_file(tmp_path, no_cluster, capsys):
    argv = [*CONFIRMED, *VOICE, "--only", "real", "--hardware", "a card"]
    for name in list(gate.sound_files())[1:]:
        (tmp_path / name).touch()
    assert gate.main([*argv, "--sounds", str(tmp_path)]) == 2
    assert "--sounds has no fruehstueck.wav" in capsys.readouterr().err


def test_dry_run_prints_the_plan_and_what_it_leaves_out(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    left_out = {"real", "gateway-gone", "phone", "busy"}
    for phase in gate.PHASES:
        assert callable(getattr(gate.Gate, phase.replace("-", "_")))
        assert (f"  - {phase}:" in out) is (phase not in left_out)
        assert (f"  left out: {phase} (" in out) is (phase in left_out)
    assert gate.main(["--only", "real"]) == 0
    out = capsys.readouterr().out
    assert all(f"  {f}: {text}" in out for f, text in gate.sound_files().items())
    sweep = gate.parser().parse_args(["--gate-id", "btg-0123abcd", "--sweep"])
    assert "left out" not in gate.Gate(sweep).headline()


def test_a_phase_that_was_named_is_never_left_out():
    args = gate.parser().parse_args(["--only", "two, phone,rights"])
    assert gate.plan(args) == (["rights", "two", "phone"], {})
    args = gate.parser().parse_args(["--automation", "x", *PHONE])
    names, left_out = gate.plan(args)
    assert {*gate.OWN_TEXT, "idle"} <= set(left_out) and "phone" in names


def test_the_gate_writes_nothing_by_sql():
    source = _SCRIPT.read_text()
    assert not re.search(r"INSERT INTO|UPDATE \w+ SET|DELETE FROM|TRUNCATE", source)
    kinds = re.findall(r"SELECT '(\w+)', id", gate.fixtures_sql("btg-0123abcd"))
    # The order matters: no new work, then the jobs, then what they used.
    assert kinds == list(gate.base.DELETE_PATHS)


# ---------------------------------------------------------------------------
# What it sends
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_api_takes_what_the_gate_sends(monkeypatch):
    args = gate.parser().parse_args([*READY, *PHONE, "--one-place-voice", "one"])
    run, sent = gate.Gate(args), []
    creates = {
        "/api/projects": ProjectCreate,
        "/api/datasources": DatasourceCreate,
        "/api/automations": AutomationCreate,
        "/api/api-keys": ApiKeyCreate,
        "/api/admin/providers/endpoints": LlmEndpointCreate,
        "/api/admin/providers/models": CatalogModelCreate,
    }
    changes = {"projects": ProjectUpdate, "automations": AutomationUpdate}

    def call(method, path, body=None, *, headers=None):
        if path == "/api/auth/me":
            return 200, {"user": {"id": str(uuid.uuid4())}}
        if method == "DELETE":
            return 200, {}
        if path.endswith("/live-sessions"):
            model = LiveSessionStart
        elif method == "PATCH":
            model = changes[path.split("/")[2]]
        else:
            model = creates[path]
        checked = model(**body)
        assert set(body) <= set(model.model_fields), (path, body)
        sent.append((path, checked))
        if path.endswith("/live-sessions"):
            return 409, {"detail": {"code": "busy"}}
        return 200, {"id": str(uuid.uuid4()), "token": "ak_secret"}

    async def ready(connector, hint):
        assert connector

    async def fake_call(command):
        assert "ak_secret" not in " ".join(command)
        return 0, ""

    monkeypatch.setattr(run, "_call", call)
    monkeypatch.setattr(run, "line_ready", ready)
    monkeypatch.setattr(run, "fake_call", fake_call)
    await run.setup()
    await run.tell_the_job("The door is blue.")
    await run.ask_for_a_talk("hall", briefing="The board is empty.", key="k")
    async with run.another_line("idle", "gate-models", idle_hangup_s=12):
        pass
    await run.phone()
    assert run.failed == []

    for path, body in sent:
        if path == "/api/datasources":
            assert set(body.config) <= _CONFIG_KEYS
        if path == "/api/api-keys":
            assert set(body.scopes) <= VALID_PAT_SCOPES
        if path == "/api/automations":
            # A live job needs no workspace, and starts a minute later with one.
            assert "workspace" in body.job_shape.model_fields_set
            assert body.job_shape.workspace is None
    scopes = [body.scopes for path, body in sent if path == "/api/api-keys"]
    assert scopes == [["live:start"], ["jobs:write"]]
    talk = next(body for path, body in sent if path.endswith("/live-sessions"))
    assert talk.place.startswith(run.gate_id), "the cleanup finds a talk by it"
    assert run.scrub("a line with ak_secret in it") == "a line with <key> in it"


def test_the_run_has_words_of_its_own():
    """No two answers of one run share a word, or a sound."""
    run = gate.Gate(gate.parser().parse_args([]))
    drawn = [run.greeting_words, run.secret, *(run.words() for _ in range(12))]
    words = " ".join(drawn).split()
    assert len(set(words)) == len(words) == 42
    texts = [gate.TASK, gate.SECRET, gate.ASK_SECRET, gate.GREETING, gate.BRIEFING]
    assert not set(re.findall(r"\w+", " ".join(texts).lower())) & set(gate.base.WORDS)
    facts = " ".join(q.text + q.fact for q in gate.QUESTIONS).lower()
    assert not [name for name in gate.NAMES if name.lower() in facts]
    assert len(gate.NAMES) >= len(gate.QUESTIONS)


# ---------------------------------------------------------------------------
# The sound
# ---------------------------------------------------------------------------


def _speech() -> bytes:
    return models.fluent(models.trimmed(models.read_wav(gate.SPEECH.read_bytes())))


def test_what_the_voice_says_can_be_read_from_its_sound():
    text = "The code word is amber, falcon and coral."
    heard = models.codes_in(models.voiced(text, 16_000))
    assert heard == models.codes(text) and len(heard) == 8
    assert models.times_said(heard * 2, text) == 2
    assert models.told(heard, "amber falcon coral")
    for other in ("falcon amber coral", "amber falcon cobalt", "", "  "):
        assert not models.told(heard, other), other
    # Quieter, and cut off in the middle of the last word but one.
    quiet = models._pcm(v * 0.3 for v in models.samples(models.voiced(text, 16_000)))
    assert models.codes_in(quiet) == heard
    assert models.codes_in(quiet[: -32 * 280]) == heard[:-2]


def test_a_question_is_known_by_the_tones_under_its_speech():
    speech = _speech()
    assert models.mark_in(speech) is None, "speech alone is no question"
    assert models.mark_in(b"\0" * 32_000) is None
    marks = [(0, 0), (14, 14), (3, 11), (9, 2)]
    for mark in marks:
        sound = models.marked(speech, mark)
        assert models.mark_in(sound) == mark
        # A detector cuts off its beginning and its end.
        assert models.mark_in(sound[6_400:-6_400]) == mark


def test_a_recording_is_read_at_the_pages_rate(tmp_path):
    path = tmp_path / "x.wav"
    with wave.open(str(path), "wb") as file:
        file.setnchannels(1)
        file.setsampwidth(2)
        file.setframerate(24_000)
        file.writeframes(b"\0\0" * 12_000 + models.voiced("amber coral", 24_000))
    pcm = models.read_wav(path.read_bytes())
    assert len(pcm) == 2 * 16_000 * (12_000 + 2 * 3_840) // 24_000
    assert models.codes_in(pcm) == models.codes("amber coral")
    assert len(models.trimmed(pcm)) < len(pcm) - 12_000
    stereo = path.read_bytes().replace(b"\x01\x00\x01\x00", b"\x01\x00\x02\x00", 1)
    with pytest.raises(ValueError):
        models.read_wav(stereo)


# ---------------------------------------------------------------------------
# The times
# ---------------------------------------------------------------------------


def test_the_voice_is_silent_once_it_stays_silent():
    # Sound every 20 ms until 10.6, a breath, then on until 11.0; more at 13.
    loud = [10 + i / 50 for i in range(31)] + [10.9, 11.0, 13.0]
    assert gate.silence_after(loud, 10.2) == pytest.approx(0.8)
    assert gate.silence_after(loud, 12.0) == 0
    assert gate.silence_after([], 5.0) == 0
    assert gate.longest_gap(loud, 9.0, 13.5) == pytest.approx(2.0)
    assert gate.longest_gap([], 1.0, 4.0) == 3.0


def _figures(first=1.0, life=1.0, cut=0.6, turns=30) -> "gate.Figures":
    figures = gate.Figures(interrupted_s=[cut] * 10, greeting_s=[1.0], end_s=[0.1])
    for number in range(turns):
        back_office = number % 3 == 0
        turn = {"back_office": back_office, "right": True}
        turn["sign_of_life_s" if back_office else "first_sound_s"] = (
            life if back_office else first
        )
        figures.turns.append(turn)
    return figures


def test_the_designs_limits_are_judged_by_measure():
    assert gate.beyond(_figures().summary()) == []
    for changed, said in (
        ({"first": 1.6}, "first_sound_s: median 1.6 s, the limit is 1.5 s"),
        ({"life": 2.1}, "sign_of_life_s: median 2.1 s"),
        ({"cut": 1.1}, "interrupted_s: median 1.1 s"),
    ):
        (found,) = gate.beyond(_figures(**changed).summary())
        assert said in found
    # A few slow ones miss the 90th percentile and not the median.
    slow = _figures()
    for turn in slow.turns[1:9:3]:
        turn["first_sound_s"] = 3.4
    assert gate.beyond(slow.summary()) == [
        "first_sound_s: p90 3.4 s, the limit is 3.0 s"
    ]
    assert len(gate.beyond(gate.Figures().summary())) == len(gate.LIMITS)


@pytest.mark.parametrize("state", ["", "free 9 GB"])
def test_a_measurement_says_what_it_was_taken_on(state, tmp_path, capsys):
    out = tmp_path / "figures.json"
    argv = ["--voice", "a-voice", "--hardware", "a card", "--out", str(out)]
    run = gate.Gate(gate.parser().parse_args(argv))
    run.report(_figures(), state, state and "free 8 GB")
    assert run.failed == []
    record = json.loads(out.read_text())
    assert record["hardware"] == "a card" and record["voice"] == "a-voice"
    assert record["summary"]["asked"] == 30 and len(record["turns"]) == 30
    said = capsys.readouterr().out
    if state:
        assert record["host"] == {"before": "free 9 GB", "after": "free 8 GB"}
    else:
        assert record["host"] is None and "SKIPPED: free GPU memory" in said
    run.report(_figures(turns=29), "", "")
    assert any("at least 30 questions" in name for name in run.failed)


@pytest.mark.asyncio
async def test_a_talk_that_ends_in_the_middle_of_a_sentence_holds_nobody_up():
    page = gate.Page(None, {"url": "", "ticket": ""})
    asyncio.get_running_loop().call_later(0.1, page.closed.set)
    await asyncio.wait_for(page.say(b"\1\0" * 320 * 20), 1)
    page.closed.clear()
    with pytest.raises(TimeoutError, match="took no more sound"):
        page.until = lambda check, timeout: asyncio.sleep(0, False)
        await page.say(b"\1\0" * 320)


@pytest.mark.asyncio
async def test_a_page_knows_when_the_person_has_finished():
    page = gate.Page(None, {"url": "", "ticket": ""})

    async def card() -> None:
        while True:
            del page.microphones.setdefault("person", bytearray())[:640]
            page.tick(b"")
            await asyncio.sleep(0.001)

    task = asyncio.create_task(card())
    try:
        started = time.monotonic()
        await page.say(b"\1\0" * 320 * 20)
        assert started < page.asked_at <= time.monotonic()
        assert not page.microphones["person"] and page.loud == []
        page.tick(models.voiced("amber", 16_000)[:640])
        assert len(page.loud) == 1
    finally:
        task.cancel()


# ---------------------------------------------------------------------------
# The SQL on a migrated PostgreSQL
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_sql_reads_what_the_gate_needs(databases):  # noqa: F811
    app, audit = databases
    name, other = "btg-0123abcd", "btg-ffffffff"
    user = await app.fetchval(
        "INSERT INTO users (display_name) VALUES ('g') RETURNING id"
    )
    projects = {
        project: await app.fetchval(
            "INSERT INTO projects (name) VALUES ($1) RETURNING id", project
        )
        for project in (name, other)
    }
    line = await app.fetchval(
        "INSERT INTO datasources (name, type) VALUES ($1, 'gpt_live_sip') RETURNING id",
        f"{name} line",
    )
    await app.execute(
        "INSERT INTO datasources (name, type) VALUES ($1, 'generic')", f"{name} files"
    )
    foreign = await app.fetchval(
        "INSERT INTO datasources (name, type) VALUES ('desk', 'gpt_live_sip') "
        "RETURNING id"
    )
    tokens = [
        await app.fetchval(
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "revoked_at) VALUES ($1, $2, $3, 'ak_', $4, $5) RETURNING id",
            *(user, token, uuid.uuid4().hex, kind, None),
        )
        for token, kind in (
            (f"{name} start", "api"),
            (f"{name} x", "mcp"),
            ("y", "api"),
        )
    ]
    own, elsewhere, not_ours = (uuid.uuid4() for _ in range(3))
    for job, project in ((own, name), (elsewhere, other), (not_ours, other)):
        await app.execute(
            "INSERT INTO jobs (id, description, project_id, status) "
            "VALUES ($1, 'talk', $2, 'completed')",
            *(job, projects[project]),
        )
    talks = {}
    for job, connector, place in (
        (own, line, f"{name} hall"),
        (elsewhere, foreign, f"{name} hall"),
        (not_ours, foreign, "hall"),
    ):
        talks[job] = await app.fetchval(
            "INSERT INTO live_sessions (connector_id, provider_session_id, origin, "
            "status, job_id, attached_at, usage_seconds, metadata) VALUES "
            "($1, $2, 'api', 'active', $3, now(), 12.5, $4) RETURNING id",
            *(connector, f"live_{job}", job, json.dumps({"place": place})),
        )
    # A job of somebody else's automation is found by the talk's place.
    rows = await _rows(app, gate.fixtures_sql(name))
    assert set(rows) == {
        ("job", own),
        ("job", elsewhere),
        ("connector", line),
        ("token", tokens[0]),
        ("project", projects[name]),
    }
    assert [kind for kind, _ in rows][-1] == "project"

    talk = str(talks[own])
    ((row,),) = await _rows(app, gate.session_sql(talk))
    session = json.loads(row)
    assert session.pop("attached_at") > 1_700_000_000, "seconds since 1970"
    assert session == {
        "status": "active",
        "job_id": str(own),
        "attached": True,
        "accepted_at": None,
        "close_reason": None,
        "error": None,
        "seconds": 12.5,
        "place": f"{name} hall",
    }
    assert await _rows(app, gate.journal_sql(talk)) == [("[]",)]
    for kind, speaker, text in (
        ("transcript", "assistant", "Two\nlines"),
        ("answer", "job", "amber"),
        ("closed", None, None),
    ):
        await app.execute(
            "INSERT INTO live_session_events (session_id, kind, speaker, text) "
            "VALUES ($1, $2, $3, $4)",
            *(talks[own], kind, speaker, text),
        )
    ((journal,),) = await _rows(app, gate.journal_sql(talk))
    assert "\n" not in journal, "one line of psql's output"
    assert [(r["kind"], r["text"]) for r in json.loads(journal)] == [
        ("transcript", "Two\nlines"),
        ("answer", "amber"),
        ("closed", ""),
    ]
    left = gate.rows_left_sql(talk, str(own))
    assert await _rows(app, left) == [(5,)]
    assert await _rows(app, gate.rows_left_sql(*[str(uuid.uuid4())] * 2)) == [(0,)]

    automation = str(uuid.uuid4())
    assert await _rows(app, gate.started_sql(automation)) == [(0,)]
    await app.execute(
        "UPDATE jobs SET context = jsonb_build_object('automation_id', $1::text) "
        "WHERE id = $2",
        *(automation, own),
    )
    assert await _rows(app, gate.started_sql(automation)) == [(1,)]
    assert await _rows(app, gate.LIVE_VOICES_SQL) == []

    assert await _rows(app, gate.base.DRIVER_PODS_SQL) == [(0,)]
    for generation, gone in (("1", None), ("2", "now"), (None, None)):
        await app.execute(
            "INSERT INTO connector_driver_identities (token_hash, token_last_four, "
            "connector_id, driver, credential_generation, image_digest, "
            "image_reference, pod_namespace, pod_name, revoked_at, revoke_reason, "
            "removed_at) SELECT $1, 'abcd', $2, 'srw.gpt-live-sip/v1', $3::text, "
            "'sha256:' || repeat('a', 64), 'x', 'n', 'p', t, r, t "
            "FROM (SELECT CASE WHEN $4 THEN now() END AS t, "
            "CASE WHEN $4 THEN 'over' END AS r) AS ended",
            *(uuid.uuid4().bytes * 2, line, generation, gone is not None),
        )
    assert await _rows(app, gate.base.DRIVER_PODS_SQL) == [(1,)]

    assert await _rows(audit, gate.cost_rows_sql(talk)) == [("[]",)]
    for source, source_id in (("live", talk), ("live", "x"), ("llm", talk)):
        await audit.execute(
            "INSERT INTO usage_events (ts, category, resource, quantity, unit, source, "
            "source_id, ref_kind, ref_id) VALUES (now(), 'llm', 'v', 12.5, "
            "'live-voice-second', $1, $2, 'job', $3)",
            *(source, source_id, str(own)),
        )
    ((costs,),) = await _rows(audit, gate.cost_rows_sql(talk))
    assert json.loads(costs) == [
        {"quantity": 12.5, "unit": "live-voice-second", "ref_id": str(own)}
    ]


# ---------------------------------------------------------------------------
# The cleanup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_cleanup_tries_again_what_could_not_go_yet(monkeypatch, capsys):
    """A cancelled job keeps its workspace for a while, and while the
    orchestrator restarts the Cockpit answers every path with a page."""
    run = gate.Gate(gate.parser().parse_args([]))
    rows = {("job", "j1"), ("connector", "c1"), ("project", "p1")}
    answers = {
        "/api/jobs/j1": [(409, {"detail": {"code": "job_workspace_kept"}})],
        "/api/datasources/c1": [(404, "<!DOCTYPE html>"), (503, None)],
    }
    asked = []

    def call(method, path, body=None, *, headers=None):
        asked.append(path)
        if answers.get(path):
            return answers[path].pop(0)
        rows.difference_update({row for row in rows if path.endswith(row[1])})
        return 200, {}

    async def leftovers():
        return sorted(rows)

    async def nothing(*args):
        pass

    async def poll(probe, timeout, interval=1.0):
        for _ in range(6):
            if await probe():
                return True
        return False

    monkeypatch.setattr(run, "_call", call)
    monkeypatch.setattr(run, "leftovers", leftovers)
    monkeypatch.setattr(run, "_end_job", nothing)
    monkeypatch.setattr(run, "poll", poll)
    await run.cleanup()
    assert run.failed == [] and not rows
    assert asked.count("/api/jobs/j1") == 2
    assert asked.count("/api/datasources/c1") == 3
    assert asked.count("/api/projects/p1") == 1

    rows.add(("job", "j2"))
    answers["/api/jobs/j2"] = [(409, {"detail": "still there"})] * 9
    await run.cleanup()
    assert run.failed == ["nothing of the run is left"]
    assert "still there" in capsys.readouterr().out
