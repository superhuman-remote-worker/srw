#!/usr/bin/env python3
"""Local k3d gate for a talk from a page with a live job.

Design: knowledge-base/knowledge/features/browser_live_talk.md §12 row 5, §12.1
and §7. A page asks SRW for a talk, opens the audio socket and speaks; the job
behind the talk answers what the voice cannot know. Everything of that is the
real thing here: the sign-in, the orchestrator, the line's connector pod, the
job, the databases and the voice gateway that runs in the cluster. The gate
plays the page (``tests/_meeting_client.py``, written from the public contract
in docs/voice-gateway.md alone) and, for most phases, the three models behind
the voice (``tests/_fake_voice_models.py``).

An earlier check of the voice was green because it accepted any answer. Here
every answer has to hold random words of this run, and it has to hold them in
the *sound* the page received: the gate's voice says each word as two tones the
gate can read back. A control asks the same question before the words are known.

Safety envelope, as for the other k3d gates: dry run by default; only the exact
context k3d-srw and namespace srw; keys are random or read from an answer and
never printed; the cleanup runs in ``finally`` and removes only what carries the
gate id. The gate does not change the gateway's configuration.

What the gateway's Helm values must hold for the phases with the gate's models
(the address is one of this machine that the gateway's pod reaches; the
gateway of k3d's Docker network will do):

  voiceGateway:
    enabled: true
    audioSocket: {enabled: true}
    maxSessions: null            # or at least 2
    profiles:
      gate-models:
        engine: cascade
        language: de
        stt: {base_url: "http://172.18.0.1:18460/v1", model: gate}
        llm: {base_url: "http://172.18.0.1:18460/v1", model: gate}
        tts: {base_url: "http://172.18.0.1:18460/v1", model: gate, voice: gate}
        turn: {vad_model_file: /opt/srw-voice/models/silero_vad-v6.2.3.onnx}
      gate-one-place:            # only for --one-place-voice
        engine: cascade
        language: de
        stt: {base_url: "http://172.18.0.1:18460/one/v1", model: gate}
        llm: {base_url: "http://172.18.0.1:18460/one/v1", model: gate, max_talks: 1}
        tts: {base_url: "http://172.18.0.1:18460/one/v1", model: gate, voice: gate}
        turn: {vad_model_file: /opt/srw-voice/models/silero_vad-v6.2.3.onnx}

Each line has a pod of its own, and an installation runs only so many of them
(connectors.servicePods.maxInstallation): the gate needs one place, and one
more while early, idle, busy or phone runs.

  .venv/bin/python scripts/k3d-browser-talk-gate.py              # the plan
  .venv/bin/python scripts/k3d-browser-talk-gate.py --run \\
      --confirm LOCAL-K3D-DISPOSABLE --voice gate-models --models-host 172.18.0.1

Phases (each check is printed PASS or FAIL; the exit status is 0 only if every
check passed):

  rights        no talk and no job without sign-in or with jobs:write alone;
                every later talk starts with a token that holds only live:start
  greeting      the greeting is said once, in the sound and in the journal; the
                voice was told what the page knows
  control       the job is asked for words it was never told, and says so
  answer        the same question once the job knows them: they are heard
  early         the question is asked before the job is there: it is answered
                once, when the job has come. A second time with a job that has a
                workspace to start first (40 to 60 s): the voice says that it
                takes longer, and answers something else meanwhile
  interrupt     a tap, then speech, silences a long reply; its end is never
                heard, and the next question is answered
  end           the page ends the talk: the session, its cost row, its job, and
                no sound on the gateway's disk
  hangup        the page is closed in the middle of a reply: the job ends well
  reload        a used ticket opens nothing, a repeated request starts nothing,
                a new talk begins
  stage         recognition, talking model and voice are switched off in a talk,
                one after the other: it is heard, named, and the job has failed.
                Not while Admin → Defaults has a backup voice, which would go on
  two           two talks at once are two jobs, and neither hears the other
  delete        a job deleted in its talk ends it; after a talk as well, what was
                said is gone and the cost row stays
  idle          a line with idle_hangup_s hangs up when nobody speaks
  busy          a voice with one place refuses a second talk before there is a
                job, and takes one again when the first has ended. Needs
                --one-place-voice
  gateway-gone  the gateway's pod is deleted in a talk: the page is told, the
                job ends. Ends everybody's talks: needs --restart-gateway
  phone         scripts/live_fake_call.py passes in all four scenarios. Needs
                --advertise-host
  real          30 questions to a voice with real models, 10 interruptions, and
                the times against the design's limits. A run of its own
  cleanup       delete what the run created

``--voice`` names a voice of the gateway (a live_voice model): the gate makes
the line and the automation. ``--connector`` takes an existing line that every
project may use and that no enabled automation holds. ``--automation`` takes a
live automation as it is; the phases that change its text are then left out.

The real voice needs prepared sound: a directory with one mono 16-bit WAV file
per question, named as the plan of ``--only real`` lists them. The times are
worth nothing without the machine they were taken on (``--hardware``) and what
else ran on it: ``--host-state-command`` is run before and after, and its output
(free GPU memory, tokens per second) is kept with the figures.

  .venv/bin/python scripts/k3d-browser-talk-gate.py --run \\
      --confirm LOCAL-K3D-DISPOSABLE --only real --voice cascade-cpu \\
      --sounds ~/sounds --hardware "RX 9070 XT" --out before.json \\
      --host-state-command "rocm-smi --showmeminfo vram --json"

A run that was interrupted is cleaned up with ``--gate-id btg-<id> --sweep
--run --confirm …``.
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
import importlib.util
import json
import random
import secrets
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import aiohttp

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from tests._fake_voice_models import (  # noqa: E402
    STAGES,
    Code,
    FakeVoiceModels,
    code,
    codes,
    codes_in,
    delegate,
    fluent,
    read_wav,
    samples,
    times_said,
    told,
    trimmed,
)
from tests._meeting_client import BYTES_PER_MS, MeetingPage  # noqa: E402


def _shared() -> Any:
    script = Path(__file__).with_name("k3d_live_gate.py")
    spec = importlib.util.spec_from_file_location("k3d_live_gate", script)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


base = _shared()
sql_literal, holds, spread = base.sql_literal, base.holds, base.spread

PHASES = {
    "rights": "no talk and no job without sign-in or with another scope",
    "greeting": "said once, in the sound and in the journal",
    "control": "the job is asked for words it was never told",
    "answer": "the same question once the job knows them: they are heard",
    "early": "a question asked before the job is there is answered when it comes",
    "interrupt": "a tap and speech silence the voice; its rest is never heard",
    "end": "the page ends the talk: session, cost row, job, no sound on disk",
    "hangup": "the page is closed in the middle of a reply; the job ends well",
    "reload": "a used ticket and a repeated request start nothing; a new talk does",
    "stage": "each model is switched off in a talk: heard, named, the job failed",
    "two": "two talks at once: two jobs, neither hears the other",
    "delete": "a deleted job ends its talk; its words go, its cost row stays",
    "idle": "a line hangs up when nobody speaks",
    "busy": "a voice with one place refuses a second talk, without a job",
    "gateway-gone": "the gateway's pod is deleted in a talk (--restart-gateway)",
    "phone": "scripts/live_fake_call.py passes in all four scenarios",
    "real": "30 questions and 10 interruptions with a real voice, against §7",
}
#: Phases that need an automation whose text the gate may write.
OWN_TEXT = ("greeting", "control", "answer")
#: Phases with a line of their own, which needs the gate's project.
OWN_LINE = ("early", "idle", "busy", "phone")
#: ``no_job_fallback_s`` of the line of ``early``: a job without a workspace is
#: there after 6 to 9 s, and the line's own 8 s would come after it.
EARLY_LINE_S = 3
#: How long the line of ``idle`` waits before it hangs up.
IDLE_S = 12
PHONE_SCENARIOS = ("no-automation", "cancel", "human", "missed")
#: The limits of the design's §7, in seconds: (median, 90th percentile).
LIMITS = {
    "first_sound_s": (1.5, 3.0),
    "sign_of_life_s": (2.0, 3.0),
    "interrupted_s": (1.0, None),
}
#: Turns and interruptions those limits are judged over, at least.
REAL_TURNS, REAL_INTERRUPTIONS = 30, 10
#: How many of the real voice's answers have to hold the right word. The
#: design names no figure; this one is the gate's own.
RIGHT_SHARE = 0.9
#: Speech for the questions to the gate's own models, which only need to hear
#: that somebody speaks. It was made by a program and is part of this repository.
SPEECH = ROOT / "docker/voice-models/voices/de-1.wav"

LINE_ALIAS, PHONE_ALIAS = "line", "phone"
DRIVER_HINT = "Is the driver on (connectors.drivers.gptLiveSip)?"
#: The two tasks the automation's job gets; the first one cannot answer.
TASK = (
    "You are the back office of a small guest house. A voice talks with a guest "
    "and hands on what it cannot answer. Everything you know stands in this "
    "text: look nothing up. When a guest asks you to read something back, "
    "answer with exactly those words. When this text does not answer a "
    "question, say that you do not know it.{secret}"
)
SECRET = " The code word for the key box is: {words}."
ASK_SECRET = "What is the code word for the key box?"
GREETING = "Welcome to the guest house, today with {words}. How can I help you?"
BRIEFING = "The board in the hall says: {words}."
PHONE_TASK = (
    "Answer the caller's questions briefly. Note a cancellation as a message and "
    "say that it was noted. Put a caller who asks for a person through to one."
)
PHONE_FACTS = (
    "This is the front desk of a small workshop, open from 8 to 17. Messages are "
    "passed on, and callers can be put through to a person."
)


# ---------------------------------------------------------------------------
# The questions for a real voice
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Question:
    #: The name of its sound file, without ``.wav``.
    file: str
    text: str
    #: What answers it, with a random word; the voice's own fact, or something
    #: only the back office knows.
    fact: str
    back_office: bool = False


QUESTIONS = (
    Question(
        "fruehstueck",
        "Wo gibt es morgens das Frühstück?",
        "Das Frühstück gibt es im Raum {word}.",
    ),
    Question(
        "wlan", "Wie heißt das WLAN für Gäste?", "Das WLAN für Gäste heißt {word}."
    ),
    Question(
        "parken", "Wo kann ich mein Auto parken?", "Gäste parken auf dem Hof {word}."
    ),
    Question("sauna", "Wo finde ich die Sauna?", "Die Sauna ist im Haus {word}."),
    Question(
        "fahrrad",
        "Wo kann ich ein Fahrrad leihen?",
        "Fahrräder verleiht die Werkstatt {word}.",
    ),
    Question(
        "abendessen",
        "Wo kann man hier abends essen?",
        "Abends isst man im Restaurant {word}.",
    ),
    Question(
        "treffpunkt",
        "Wo beginnt morgen die Führung?",
        "Die Führung beginnt morgen am Platz {word}.",
    ),
    Question(
        "schluessel",
        "Wo liegt der Ersatzschlüssel für Zimmer zwölf?",
        "Der Ersatzschlüssel für Zimmer zwölf liegt im Fach {word}.",
        back_office=True,
    ),
    Question(
        "paket",
        "Wo steht das Paket für die Werkstatt?",
        "Das Paket für die Werkstatt steht im Regal {word}.",
        back_office=True,
    ),
    Question(
        "heizung",
        "Welche Firma repariert heute die Heizung?",
        "Die Heizung repariert heute die Firma {word}.",
        back_office=True,
    ),
)
#: The files for an interruption: what gets a longer reply, and what cuts it.
LONG_QUESTION = (
    "erzaehlen",
    "Bitte erzählen Sie mir alles, was Sie über das Haus wissen.",
)
INTERRUPTION = ("moment", "Moment bitte, warten Sie kurz.")
#: One word each, spoken as they are written, in no question and no fact.
NAMES = (
    "Ahorn Birke Eiche Linde Buche Ulme Kastanie Lärche Pappel Esche Fichte "
    "Tanne Zeder Holunder Haselnuss Wacholder"
).split()


def sound_files() -> dict[str, str]:
    """File name -> what is said in it."""
    texts = {f"{q.file}.wav": q.text for q in QUESTIONS}
    texts |= {f"{name}.wav": text for name, text in (LONG_QUESTION, INTERRUPTION)}
    return texts


# ---------------------------------------------------------------------------
# Arguments
# ---------------------------------------------------------------------------


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    base.add_arguments(p, prefix="btg")
    line = p.add_mutually_exclusive_group()
    line.add_argument("--voice", default="", help="a voice of the gateway")
    line.add_argument("--connector", default="", help="an existing line's id")
    line.add_argument("--automation", default="", help="a live automation's id")
    p.add_argument(
        "--models-host",
        default="",
        help="a private IPv4 address of this machine for the gate's own models, as "
        "the voice's profile names it. The gateway's pod must reach it",
    )
    p.add_argument("--models-port", type=int, default=18460)
    p.add_argument(
        "--one-place-voice", default="", help="busy: a voice that takes one talk"
    )
    p.add_argument(
        "--restart-gateway",
        action="store_true",
        help="run gateway-gone too: it ends every talk and call of the cluster",
    )
    p.add_argument(
        "--advertise-host", default="", help="phone: " + base.ADVERTISE_HOST_HELP
    )
    p.add_argument("--engine-port", type=int, default=18462)
    p.add_argument("--sounds", type=Path, help="real: the questions' WAV files")
    p.add_argument("--hardware", default="", help="real: the machine, for the record")
    p.add_argument(
        "--host-state-command",
        default="",
        help="real: prints free GPU memory and tokens per second of that machine",
    )
    p.add_argument("--out", type=Path, help="real: write the figures as JSON")
    return p


def plan(args: argparse.Namespace) -> tuple[list[str], dict[str, str]]:
    """The phases of this run, and why others are left out of it. A phase that
    was named is never left out."""
    names = base.chosen(PHASES, args.only)
    if args.only:
        return names, {}
    out = {"real": "a run of its own: --only real"}
    if not args.restart_gateway:
        out["gateway-gone"] = "ends every talk of the cluster: --restart-gateway"
    if not args.advertise_host:
        out["phone"] = "needs --advertise-host"
    if not args.one_place_voice:
        out["busy"] = "needs --one-place-voice"
    if args.automation:
        out |= dict.fromkeys(OWN_TEXT, "changes the automation's text")
        out |= dict.fromkeys(
            ("early", "idle"), "needs a line of the gate's own: --voice"
        )
    return [name for name in names if name not in out], out


def refusal(args: argparse.Namespace) -> str | None:
    problem = base.refusal(args)
    if problem:
        return problem
    try:
        names, _ = plan(args)
    except ValueError as error:
        return str(error)
    if "real" in names and len(names) > 1:
        return "real talks to a real voice and the others to the gate's: run it alone"
    for given in (args.connector, args.automation):
        with contextlib.suppress(ValueError):
            given = given and str(uuid.UUID(given)) and ""
        if given:
            return "--connector and --automation take the id of a row"
    for voice in filter(None, (args.voice, args.one_place_voice)):
        if not base.MODEL_ID.match(voice):
            return f"{voice} is not a model id"
    if not all(1024 <= port <= 65535 for port in (args.models_port, args.engine_port)):
        return "the ports are 1024 to 65535"
    if args.models_port == args.engine_port:
        return "the models and the phone's engine need two different ports"
    if not args.run or args.sweep:
        return None
    line = args.voice or args.connector or args.automation
    if not line and names != ["phone"]:
        return "--run needs a line: --voice, --connector or --automation"
    if args.automation and set(names) & set(OWN_TEXT):
        return f"{', '.join(OWN_TEXT)} write the automation's text: not --automation"
    if {"early", "idle"} & set(names) and not args.voice:
        return "early and idle make a line of their own: they need --voice"
    if "busy" in names and not args.one_place_voice:
        return "busy needs --one-place-voice, a voice that takes one talk"
    if "gateway-gone" in names and not args.restart_gateway:
        return "gateway-gone ends every talk of the cluster: add --restart-gateway"
    if "phone" in names and not base.private_address(args.advertise_host):
        return f"--advertise-host is {base.ADVERTISE_HOST_HELP}"
    if "real" in names:
        if not (args.sounds and args.hardware.strip()):
            return "real needs --sounds and --hardware"
        missing = [f for f in sound_files() if not (args.sounds / f).is_file()]
        if missing:
            return f"--sounds has no {', '.join(missing)}"
    elif names != ["phone"] and not base.private_address(args.models_host):
        return "--models-host is a private IPv4 address of this machine"
    return None


# ---------------------------------------------------------------------------
# SQL (reads only)
# ---------------------------------------------------------------------------

LIVE_VOICES_SQL = (
    "SELECT model_id FROM models WHERE enabled AND 'live_voice' = ANY(capabilities) "
    "ORDER BY model_id;\n"
)


def session_sql(session_id: str) -> str:
    return (
        "SELECT json_build_object('status', status, 'job_id', job_id, 'attached', "
        "attached_at IS NOT NULL, 'attached_at', extract(epoch FROM attached_at), "
        "'accepted_at', extract(epoch FROM accepted_at), "
        "'close_reason', close_reason, 'error', error, "
        "'seconds', usage_seconds, 'place', metadata->>'place') "
        f"FROM live_sessions WHERE id = {sql_literal(session_id)};\n"
    )


def journal_sql(session_id: str) -> str:
    return (
        "SELECT coalesce(json_agg(json_build_object('kind', kind, 'speaker', speaker, "
        "'text', coalesce(text, ''), 'delegation', delegation_id, 'event', event_id, "
        "'at', extract(epoch FROM created_at)) ORDER BY id), '[]') "
        f"FROM live_session_events WHERE session_id = {sql_literal(session_id)};\n"
    )


def started_sql(automation_id: str) -> str:
    """Counts the talks and the jobs an automation has started."""
    automation = sql_literal(automation_id)
    return (
        "SELECT (SELECT count(*) FROM live_sessions "
        f"WHERE automation_id = {automation}) + (SELECT count(*) FROM jobs "
        f"WHERE context->>'automation_id' = {automation});\n"
    )


def cost_rows_sql(session_id: str) -> str:
    return (
        "SELECT coalesce(json_agg(json_build_object('quantity', quantity, 'unit', "
        "unit, 'ref_id', ref_id)), '[]') FROM usage_events "
        f"WHERE source = 'live' AND source_id = {sql_literal(session_id)};\n"
    )


def rows_left_sql(session_id: str, job_id: str) -> str:
    """Counts what the app database still holds of a talk and its job."""
    session, job = sql_literal(session_id), sql_literal(job_id)
    return (
        f"SELECT (SELECT count(*) FROM live_sessions WHERE id = {session}) + "
        "(SELECT count(*) FROM live_session_events "
        f"WHERE session_id = {session}) + "
        f"(SELECT count(*) FROM jobs WHERE id = {job});\n"
    )


def fixtures_sql(gate_id: str) -> str:
    """Everything a run named ``gate_id`` stored, in the order to delete it. Its
    talks carry the gate id as their place, also those with an automation that
    is not the gate's own."""
    name, like = sql_literal(gate_id), sql_literal(gate_id + "%")
    return (
        f"SELECT 'automation', id FROM automations WHERE name LIKE {like};\n"
        "SELECT 'job', id FROM jobs WHERE project_id IN "
        f"(SELECT id FROM projects WHERE name = {name}) OR id IN (SELECT job_id "
        f"FROM live_sessions WHERE metadata->>'place' LIKE {like});\n"
        f"SELECT 'connector', id FROM datasources WHERE name LIKE {like} "
        "AND type = 'gpt_live_sip';\n"  # the project's own go with it
        f"SELECT 'model', id FROM models WHERE model_id = {name};\n"
        f"SELECT 'endpoint', id FROM llm_endpoints WHERE label = {name};\n"
        "SELECT 'token', id FROM auth_tokens WHERE kind = 'api' AND "
        f"revoked_at IS NULL AND name LIKE {like};\n"
        f"SELECT 'project', id FROM projects WHERE name = {name};\n"
    )


#: Lists the files a pod wrote since a moment, wherever it may write.
NEW_FILES = """
import os, sys
since = float(sys.argv[1])
for root, dirs, files in os.walk('/'):
    if root == '/':
        dirs[:] = [d for d in dirs if d not in ('proc', 'sys')]
    for name in files:
        path = os.path.join(root, name)
        try:
            found = os.lstat(path)
        except OSError:
            continue
        if found.st_mtime >= since and found.st_size:
            print(path, found.st_size)
print('looked')
"""


# ---------------------------------------------------------------------------
# The page
# ---------------------------------------------------------------------------


class Page(MeetingPage):
    """The stand-in for a page, with a clock and a memory of what it heard."""

    def __init__(self, http: aiohttp.ClientSession, transport: Mapping[str, Any]):
        super().__init__(http, dict(transport))
        self.tasks = []
        #: When the loudspeaker made a sound, one entry per 20 ms.
        self.loud: list[float] = []
        self._spoken = asyncio.Event()
        self._speaking = False
        #: When the person's last words ended.
        self.asked_at = 0.0

    def tick(self, played: bytes) -> None:
        now = time.monotonic()
        if played and max(map(abs, samples(played))) > 300:
            self.loud.append(now)
        if self._speaking and not self.microphones["person"]:
            self._speaking, self.asked_at = False, now
            self._spoken.set()

    async def say(self, pcm: bytes) -> None:
        """The person speaks; returns when they have finished, or when the
        talk ended before that (a stage that is off can fail on the first half
        of a sentence)."""
        self._spoken.clear()
        self.speak("person", pcm)
        self._speaking = True
        if not await self.until(
            lambda: self._spoken.is_set() or self.closed.is_set(),
            len(pcm) / BYTES_PER_MS / 1000 + 5,
        ):
            raise TimeoutError("the page took no more sound")

    async def drop(self, code: int = 1000) -> None:
        """The page is gone, without a word to the gateway."""
        await self.ws.close(code=code)
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(self.closed.wait(), 5)

    async def until(self, check: Callable[[], Any], timeout: float) -> Any:
        """``check()``'s first true value, or its last one."""
        deadline = time.monotonic() + timeout
        while not (found := check()) and time.monotonic() < deadline:
            await asyncio.sleep(0.05)
        return found

    def silent_for(self) -> float:
        return time.monotonic() - (self.loud[-1] if self.loud else 0.0)

    async def quiet(
        self, seconds: float = 1.0, timeout: float = 40.0, after: float = 0.0
    ) -> bool:
        """Until the voice has said something, later than ``after``, and then
        nothing any more."""
        return await self.until(
            lambda: (
                self.closed.is_set()
                or (
                    self.loud
                    and self.loud[-1] > after
                    and self.silent_for() >= seconds
                    and self.state != "speaking"
                    and not self.queue
                )
            ),
            timeout,
        )

    def voice_said(self, since: int = 0) -> str:
        """The voice's sentences as the page was told them, from the
        ``since``-th transcript on."""
        return " ".join(text for who, text in self.said[since:] if who == "assistant")

    async def words(self, since: int = 0) -> list[Code]:
        """The words in the sound that was played since byte ``since``."""
        return await asyncio.to_thread(codes_in, bytes(self.heard[since:]))


def silence_after(loud: Sequence[float], moment: float, gap: float = 0.5) -> float:
    """How long after ``moment`` the voice went on before it fell silent."""
    last = moment
    for at in loud:
        if at > last + gap:
            break
        last = max(last, at)
    return last - moment


def longest_gap(loud: Sequence[float], start: float, end: float) -> float:
    """The longest silence between ``start`` and ``end``."""
    times = [start, *(at for at in loud if start < at < end), end]
    return max(after - before for before, after in zip(times, times[1:]))


@dataclass
class Talk:
    page: Page
    job_id: str
    session_id: str
    key: str
    place: str
    started: float


# ---------------------------------------------------------------------------
# The figures of a real voice
# ---------------------------------------------------------------------------


@dataclass
class Figures:
    #: One entry per question: what was asked, whether the answer was right,
    #: and its times.
    turns: list[dict[str, Any]] = field(default_factory=list)
    interrupted_s: list[float] = field(default_factory=list)
    greeting_s: list[float] = field(default_factory=list)
    end_s: list[float] = field(default_factory=list)

    def times(self, name: str) -> list[float]:
        if name == "interrupted_s":
            return self.interrupted_s
        back_office = name in ("sign_of_life_s", "silence_s", "answer_s")
        return [
            turn[name]
            for turn in self.turns
            if turn["back_office"] is back_office and turn.get(name) is not None
        ]

    def summary(self) -> dict[str, Any]:
        names = (*LIMITS, "answer_s", "silence_s")
        right = sum(turn["right"] for turn in self.turns)
        return {
            "asked": len(self.turns),
            "right": right,
            **{name: spread(self.times(name)) for name in names},
            "greeting_s": spread(self.greeting_s),
            "end_s": spread(self.end_s),
        }


def beyond(summary: Mapping[str, Any]) -> list[str]:
    """What misses the design's limits. A measure that was never taken does."""
    found = []
    for name, limits in LIMITS.items():
        row = summary.get(name)
        if row is None:
            found.append(f"{name}: nothing was measured")
            continue
        for key, limit in zip(("median", "p90"), limits):
            if limit is not None and row[key] > limit:
                found.append(f"{name}: {key} {row[key]} s, the limit is {limit} s")
    return found


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


class Gate(base.LiveGate):
    phases = PHASES

    def __init__(self, args: argparse.Namespace) -> None:
        super().__init__(args)
        self.names, self.left_out = plan(args)
        self.models = FakeVoiceModels(
            host=args.models_host or "127.0.0.1", port=args.models_port
        )
        self.http: aiohttp.ClientSession | None = None
        self.speech = b""
        self.talks: list[Talk] = []
        self.automation = args.automation
        self.line = args.connector
        self.project = ""
        #: Authorization headers: a token with live:start alone, and one with
        #: jobs:write alone.
        self.start_token: dict[str, str] = {}
        self.jobs_token: dict[str, str] = {}
        self._used: set[str] = set()
        #: The line of each automation the gate made.
        self.lines: dict[str, str] = {}
        self.greeting_words, self.secret = self.words(), self.words()

    def words(self) -> str:
        """Three words nobody has heard in this run, which the voice says with
        three different sounds."""
        while True:
            words = base.new_words()
            new = words.split()
            if len(set(map(code, new))) == 3 and not self._used & set(new):
                self._used |= set(new)
                return words
            if len(self._used) > len(base.WORDS) - 12:
                self._used.clear()

    @property
    def scripted(self) -> bool:
        """Whether the voice speaks with the gate's own models."""
        return not {"real", "phone"} >= set(self.names)

    def headline(self) -> str:
        line = next(
            f"{name} {value}"
            for name, value in (
                ("voice", self.args.voice),
                ("line", self.args.connector),
                ("automation", self.args.automation),
                ("gate id", self.gate_id),
            )
            if value
        )
        text = f"browser talk gate {self.gate_id}: {line}, model {self.args.model}"
        left_out = {} if self.args.sweep else self.left_out
        for name, why in left_out.items():
            text += f"\n  left out: {name} ({why})"
        return text

    def fixtures_sql(self) -> str:
        return fixtures_sql(self.gate_id)

    async def start(self) -> None:
        self.http = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(ssl=self._tls),
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=10),
        )
        if self.scripted:
            self.speech = fluent(trimmed(read_wav(SPEECH.read_bytes())))
            await self.models.start()

    async def stop(self) -> None:
        with contextlib.suppress(Exception):
            await self.models.stop()
        if self.http is not None:
            await self.http.close()

    # -- fixtures ----------------------------------------------------------

    async def preflight(self) -> None:
        await super().preflight()
        voices = (await self.psql(LIVE_VOICES_SQL)).splitlines()
        for voice in (self.args.voice, self.args.one_place_voice):
            if not voice or voice in voices:
                continue
            raise RuntimeError(
                f"{voice} is not an enabled live voice of this "
                f"cluster. Enabled: {', '.join(voices) or 'none'}. A voice of the "
                "gateway is one of voiceGateway.profiles; an upgrade seeds its row"
            )
        if "phone" in self.names:
            await self.check_driver_reach(self.args.advertise_host)
        if "stage" in self.names:
            await self.look_for_a_backup()
        if not self.scripted:
            return
        self.models.off.add("llm")
        try:
            url = self.models.api_base + "/chat/completions"
            status = await asyncio.to_thread(self._status_from_a_pod, url)
        finally:
            self.models.off.clear()
        if status != "401":
            raise RuntimeError(
                f"a pod does not reach the gate's models at {url}: "
                f"{status or 'no answer'}. Check --models-host and this machine's "
                "firewall"
            )

    def shape(self, alias: str, connector: str) -> dict[str, Any]:
        """The line, and no workspace: a live job works in none, and without
        this word SRW starts the installation's default one, which takes the
        job a minute."""
        return {
            "workspace": None,
            "execution": {"connectors": {alias: {"ref": {"uid": connector}}}},
        }

    def override(self, **live: str) -> dict[str, Any]:
        """The job's model, and what its voice says or knows for this run."""
        entry = {"subagents": {"roster": {"voice": {"live": live}}}} if live else {}
        return {"llm": {"model": self.args.model}, **entry}

    async def token(self, what: str, scopes: list[str]) -> dict[str, str]:
        name = f"{self.gate_id} {what}"
        body = {"name": name, "scopes": scopes, "expires_in_days": 1}
        status, row = await self.call("POST", "/api/api-keys", body)
        if status not in (200, 201) or not isinstance(row, dict):
            raise RuntimeError(f"creating the token {what} failed: HTTP {status}")
        self.keys.append(row["token"])
        return {"Authorization": f"Bearer {row['token']}"}

    async def setup(self) -> None:
        self.start_token = await self.token("start", ["live:start"])
        self.jobs_token = await self.token("jobs", ["jobs:write"])
        if self.automation and not set(self.names) & set(OWN_LINE):
            return
        self.project = await self.create(
            "the project",
            "/api/projects",
            {"name": self.gate_id, "user_id": await self.own_user_id()},
        )
        if "phone" in self.names:
            # The phone's line has to reach the fake engine on this machine.
            await self.change(
                "the project's network",
                f"/api/projects/{self.project}",
                {"network_tier": "home-allowed"},
            )
        if self.automation or self.names == ["phone"]:
            return
        if not self.line:
            self.line = await self.new_line("line", self.args.voice)
        self.automation = await self.new_automation("line", self.line)
        await self.line_ready(self.line, DRIVER_HINT)

    async def new_line(self, name: str, voice: str, **config: Any) -> str:
        """A line of the gate's own. It never asks whether anybody is there: a
        phase that waits would hear it."""
        return await self.create(
            f"the {name}",
            "/api/datasources",
            {
                "name": f"{self.gate_id} {name}",
                "type": "gpt_live_sip",
                "config": {
                    "model": voice,
                    "max_duration_s": 3600,
                    "idle_nudge_ms": 0,
                    **config,
                },
                "credentials": {},
                "scope_mode": "projects",
                "project_ids": [self.project],
            },
        )

    async def new_automation(self, name: str, line: str) -> str:
        live = {}
        if self.scripted:
            live["greeting"] = GREETING.format(words=self.greeting_words)
        automation = await self.create(
            f"the automation of the {name}",
            "/api/automations",
            {
                "name": f"{self.gate_id} {name}",
                "trigger_type": "live",
                "expert": "receptionist",
                "prompt": TASK.format(secret=""),
                "project_id": self.project,
                "autonomy": "full",
                "config_override": self.override(**live),
                "primary_connector": LINE_ALIAS,
                "job_shape": self.shape(LINE_ALIAS, line),
            },
        )
        self.lines[automation] = line
        return automation

    @contextlib.asynccontextmanager
    async def another_line(self, name: str, voice: str, **config: Any) -> Any:
        """The later talks of a phase run on a line of its own, which gives its
        pod's place back afterwards."""
        usual = self.automation
        line = await self.new_line(name, voice, **config)
        automation = await self.new_automation(name, line)
        try:
            await self.line_ready(line, DRIVER_HINT)
            self.automation = automation
            yield
        finally:
            self.automation = usual
            for path in (f"automations/{automation}", f"datasources/{line}"):
                status, row = await self.call("DELETE", f"/api/{path}")
                if status not in (200, 204):
                    print(f"        delete {path}: HTTP {status} {row}"[:300])

    async def tell_the_job(self, *facts: str) -> None:
        """What the jobs of the later talks know."""
        secret = "".join(" " + fact.strip() for fact in facts)
        await self.change(
            "the automation",
            f"/api/automations/{self.automation}",
            {"prompt": TASK.format(secret=secret)},
        )

    # -- a talk ------------------------------------------------------------

    async def ask_for_a_talk(
        self,
        place: str,
        *,
        briefing: str = "",
        key: str = "",
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, Any]:
        """What a page's server does. The place carries the gate id, so that the
        cleanup finds the talk whatever becomes of it."""
        body = {"place": f"{self.gate_id} {place}"}
        if briefing:
            body["briefing"] = briefing
        sent = dict(self.start_token if headers is None else headers)
        if key:
            sent["Idempotency-Key"] = key
        status, answer = await self.call(
            "POST",
            f"/api/automations/{self.automation}/live-sessions",
            body,
            headers=sent,
        )
        if status == 201:
            self.keys.append(answer["transport"]["ticket"])
        return status, answer

    async def connect(self, answer: Mapping[str, Any], place: str, key: str) -> Talk:
        """What the page does with its server's answer."""
        page = Page(self.http, answer["transport"])
        talk = Talk(
            page,
            answer["job_id"],
            answer["session_id"],
            key,
            f"{self.gate_id} {place}",
            time.monotonic(),
        )
        self.jobs.append(talk.job_id)
        self.talks.append(talk)
        async with asyncio.timeout(20):
            await page.__aenter__()
        await page.until(lambda: page.ready.is_set() or page.closed.is_set(), 30)
        if not page.ready.is_set():
            raise RuntimeError(
                f"the page was not let in: closed {page.close_code} {page.reason}, "
                f"{await self.session(talk)}"
            )
        return talk

    async def begin(self, place: str, *, briefing: str = "") -> Talk:
        """Start a talk and be let in, nothing more."""
        started, key = time.monotonic(), uuid.uuid4().hex
        status, answer = await self.ask_for_a_talk(place, briefing=briefing, key=key)
        if status != 201:
            raise RuntimeError(f"the talk did not start: HTTP {status} {answer}")
        talk = await self.connect(answer, place, key)
        talk.started = started
        return talk

    async def job_is_there(self, talk: Talk) -> None:
        async def attached() -> bool:
            row = await self.session(talk)
            if row.get("attached"):
                return True
            await self.raise_if_stuck(talk.job_id)
            return False

        if not await self.poll(attached, self.args.attach_timeout):
            raise RuntimeError(
                f"no job attached to the talk in {self.args.attach_timeout:.0f} s: "
                f"{await self.session(talk)}"
            )

    async def open_talk(self, place: str, *, briefing: str = "") -> Talk:
        """Start a talk, hear the greeting and wait for the job."""
        talk = await self.begin(place, briefing=briefing)
        started, page = talk.started, talk.page
        if not await page.until(lambda: page.loud or page.closed.is_set(), 30):
            raise RuntimeError(
                f"nothing was heard in 30 s; the page was told {page.said}, "
                f"{page.errors}"
            )
        greeted = page.loud[0] - started if page.loud else 0.0
        await self.job_is_there(talk)
        await page.quiet()
        print(
            f"  talk: job {talk.job_id}, greeting after {greeted:.1f} s, job there "
            f"after {time.monotonic() - started:.1f} s"
        )
        return talk

    async def session(self, talk: Talk) -> dict[str, Any]:
        row = await self.psql(session_sql(talk.session_id))
        return json.loads(row) if row else {}

    async def journal(self, talk: Talk) -> list[dict[str, Any]]:
        return json.loads(await self.psql(journal_sql(talk.session_id)) or "[]")

    async def journal_text(self, talk: Talk, speaker: str = "") -> str:
        """Everything the talk's journal holds, or what one side said."""
        return " ".join(
            row["text"]
            for row in await self.journal(talk)
            if not speaker
            or (row["kind"] == "transcript" and row["speaker"] == speaker)
        )

    async def ask(
        self, talk: Talk, text: str, reply: Any, words: str, timeout: float = 20.0
    ) -> tuple[bool, str]:
        """Ask a scripted question and hear the answer out. Whether ``words``
        were in its sound, and what the page was told."""
        page = talk.page
        said, heard = len(page.said), len(page.heard)
        await page.say(self.models.question(self.speech, text, reply))
        await self.unless_stuck(
            talk.job_id,
            page.until(
                lambda: holds(page.voice_said(said), words) or page.closed.is_set(),
                timeout,
            ),
        )
        # A sentence is told to the page when it begins to play.
        await page.quiet(timeout=20, after=time.monotonic())
        return told(await page.words(heard), words), page.voice_said(said)

    async def check_answer(
        self, name: str, talk: Talk, text: str, reply: Any, words: str, **more: Any
    ) -> bool:
        heard, said = await self.ask(talk, text, reply, words, **more)
        detail = f"the page was told {said!r}, recognised {self.models.recognised[-2:]}"
        return self.check(name, heard, detail)

    async def ended(self, talk: Talk, *, job_failed: bool = False) -> dict[str, Any]:
        """See the talk and its job end, and what it cost. Returns its row."""

        async def over() -> dict[str, Any] | None:
            row = await self.session(talk)
            return row if row.get("status") in ("ended", "failed", "rejected") else None

        row = await self.poll(over, 45) or await self.session(talk)
        self.check("the talk ended", row.get("status") == "ended", row)
        status = await self.job_ends(talk.job_id)
        name = "its job is marked as failed" if job_failed else "its job ended well"
        wanted = ("failed",) if job_failed else base.JOB_ENDED_WELL
        self.check(name, status in wanted, f"job {talk.job_id}: {status}")

        await self.check_cost(talk)
        return row

    async def cost_rows(self, talk: Talk) -> list[dict[str, Any]]:
        rows = await self.psql(cost_rows_sql(talk.session_id), audit=True)
        return json.loads(rows or "[]")

    async def check_cost(self, talk: Talk) -> None:
        rows = await self.poll(lambda: self.cost_rows(talk), 30, interval=2) or []
        longest = time.monotonic() - talk.started
        self.check(
            "it cost one row, with its job and no more seconds than it lasted",
            len(rows) == 1
            and rows[0]["ref_id"] == talk.job_id
            and 0 < float(rows[0]["quantity"]) <= longest,
            rows,
        )

    async def finish(self, talk: Talk) -> None:
        """End a talk whose end is not what the phase looks at."""
        if not talk.page.closed.is_set():
            await talk.page.leave()
        await self.ended(talk)

    # -- phases ------------------------------------------------------------

    async def rights(self) -> None:
        before = await self.psql(started_sql(self.automation))
        for name, headers, wanted in (
            ("without sign-in", {}, 401),
            ("with jobs:write alone", self.jobs_token, 403),
        ):
            status, answer = await self.ask_for_a_talk("rights", headers=headers)
            self.check(f"{name}: refused", status == wanted, f"HTTP {status} {answer}")
        # Proof that nothing else was in the way: the same request, with the
        # right to start a talk and nothing more.
        after = await self.psql(started_sql(self.automation))
        self.check("neither left a talk or a job", after == before, (before, after))
        status, _ = await self.call("GET", "/api/jobs", headers=self.start_token)
        self.check("live:start reads no jobs", status == 403, f"HTTP {status}")
        talk = await self.open_talk("rights")
        now = await self.psql(started_sql(self.automation))
        self.check(
            "live:start alone starts one talk with one job",
            int(now) == int(before) + 2,
            (before, now),
        )
        await self.finish(talk)

    async def greeting(self) -> None:
        board = self.words()
        talk = await self.open_talk("lobby", briefing=BRIEFING.format(words=board))
        page, greeting = talk.page, GREETING.format(words=self.greeting_words)
        # A second one would come when the job attaches, or a little later.
        await asyncio.sleep(3)
        await page.quiet()
        heard = await page.words()
        self.check(
            "the greeting was heard once, and nothing else",
            heard == codes(greeting),
            f"{times_said(heard, greeting)} times in {len(heard)} words; the page was "
            f"told {page.said}",
        )
        said = await self.journal_text(talk, "assistant")
        self.check(
            "the journal holds it once",
            times_said(codes(said), greeting) == 1,
            said,
        )
        row = await self.session(talk)
        self.check("the talk names the page's place", row["place"] == talk.place, row)

        def from_the_board(messages: list[dict]) -> str:
            system = str(messages[0].get("content"))
            return f"It says {board}." if holds(system, board) else "No idea."

        await self.check_answer(
            "the voice knows what the page told it",
            talk,
            "What does the board in the hall say?",
            from_the_board,
            board,
        )
        await self.finish(talk)

    async def control(self) -> None:
        await self.tell_the_job()
        talk = await self.open_talk("control")
        page = talk.page
        said, heard = len(page.said), len(page.heard)
        await page.say(
            self.models.question(self.speech, ASK_SECRET, delegate(ASK_SECRET))
        )

        async def answered() -> str:
            rows = await self.journal(talk)
            return next((r["text"] for r in rows if r["kind"] == "answer"), "")

        answer = await self.unless_stuck(
            talk.job_id, self.poll(answered, self.args.answer_timeout)
        )
        self.check("the job answers", answer, await self.journal(talk))
        if answer:
            last = " ".join(answer.split()[-3:])
            await page.until(lambda: holds(page.voice_said(said), last), 30)
        await page.quiet(timeout=20, after=time.monotonic())
        sound = await page.words(heard)
        self.check(
            "its answer is heard",
            answer and told(sound, answer),
            f"{answer!r}; the page was told {page.voice_said(said)!r}",
        )
        self.check(
            "nobody says the words the job was not told",
            not told(sound, self.secret)
            and not holds(await self.journal_text(talk), self.secret),
            answer,
        )
        await self.finish(talk)

    async def answer(self) -> None:
        await self.tell_the_job(SECRET.format(words=self.secret))
        asked = len(self.models.llm_requests)
        talk = await self.open_talk("answer")
        await self.check_answer(
            "the words only the job knows are heard",
            talk,
            ASK_SECRET,
            delegate(ASK_SECRET),
            self.secret,
            timeout=self.args.answer_timeout,
        )
        rows = [r["text"] for r in await self.journal(talk) if r["kind"] == "answer"]
        self.check(
            "they came from the job",
            any(holds(text, self.secret) for text in rows),
            rows,
        )
        first = json.dumps(self.models.llm_requests[asked : asked + 1])
        self.check(
            "the voice itself was not told them",
            ASK_SECRET in first and not holds(first, self.secret),
            first[:300],
        )
        await self.finish(talk)

    async def early(self) -> None:
        """The person speaks as soon as the page is let in, as people do."""
        async with self.another_line(
            "early", self.args.voice, no_job_fallback_s=EARLY_LINE_S
        ):
            await self.tell_the_job(SECRET.format(words=self.secret))
            await self.early_question("without a workspace", wait=False)
            shape = self.shape(LINE_ALIAS, self.lines[self.automation])
            del shape["workspace"]  # the project's default, which has to start
            await self.change(
                "the automation",
                f"/api/automations/{self.automation}",
                {"job_shape": shape},
            )
            await self.early_question("with a workspace to start", wait=True)

    async def early_question(self, name: str, *, wait: bool) -> None:
        """``wait``: the job takes long enough for a second question."""
        talk = await self.begin("early")
        page, about = talk.page, f"{name}: "
        await page.say(
            self.models.question(self.speech, ASK_SECRET, delegate(ASK_SECRET))
        )

        async def row_of(*kinds: str) -> dict[str, Any] | None:
            rows = await self.journal(talk)
            return next(
                (r for r in rows if r["kind"] in kinds and r["delegation"]), None
            )

        asked = await self.poll(lambda: row_of("delegation"), 20)
        if asked is None:
            raise RuntimeError(f"the voice handed nothing over; {page.said}")
        if wait:
            line = await self.poll(lambda: row_of("instruction"), EARLY_LINE_S + 15)
            self.check(
                about + "the driver says that it takes longer",
                line and line["speaker"] == "recorder",
                await self.journal(talk),
            )
            words = self.words()
            await self.check_answer(
                about + "the voice answers something else meanwhile",
                talk,
                "Is there a garden?",
                f"Yes, behind the {words}.",
                words,
            )
            self.check(
                about + "all that before the job was there",
                not (await self.session(talk)).get("attached"),
                await self.session(talk),
            )
            told_to_wait = line and await page.until(
                lambda: any(
                    line["text"] in str(messages[-1].get("content"))
                    for messages in self.models.llm_requests
                ),
                30,
            )
            self.check(about + "the voice is told so, in a pause", told_to_wait)
        await self.job_is_there(talk)
        answered = await self.unless_stuck(
            talk.job_id,
            page.until(
                lambda: holds(page.voice_said(), self.secret) or page.closed.is_set(),
                self.args.answer_timeout,
            ),
        )
        heard_after = time.monotonic() - talk.started
        if answered:
            await page.quiet(timeout=20, after=time.monotonic())
        await asyncio.sleep(3)  # a second time would come now
        row, rows = await self.session(talk), await self.journal(talk)
        about_it = [r for r in rows if r["delegation"] == asked["delegation"]]
        began = row["accepted_at"]
        print(
            f"  early, {name}: handed over after {asked['at'] - began:.1f} s, job "
            f"there after {row['attached_at'] - began:.1f} s, answer after "
            f"{heard_after:.1f} s"
        )
        self.check(
            about + "it was asked before the job was there",
            asked["at"] < row["attached_at"],
            row,
        )
        heard = times_said(await page.words(), self.secret)
        answers = [r["text"] for r in about_it if r["kind"] == "answer"]
        # A job may name the words twice in its one answer.
        named = sum(times_said(codes(text), self.secret) for text in answers)
        self.check(
            about + "the job's answer is heard once",
            len(answers) == 1 and heard == named > 0,
            f"{heard} times, {named} in {len(answers)} answers; the page was told "
            f"{page.said}",
        )
        self.check(
            about + "it is the job's answer to that question",
            any(holds(text, self.secret) for text in answers),
            about_it,
        )
        self.check(
            about + "nobody told the person not to wait",
            not any(r["kind"] in ("fallback", "follow_up") for r in rows),
            about_it,
        )
        await self.finish(talk)

    async def interrupt(self) -> None:
        talk = await self.open_talk("interrupt")
        page = talk.page
        for how in ("a tap", "speech"):
            tail, next_words = self.words(), self.words()
            story = "This is a long story. " + "It goes on and on. " * 12
            before, heard = len(page.loud), len(page.heard)
            text = f"Tell me a story, for {how}."
            await page.say(self.models.question(self.speech, text, story + tail + "."))
            if not await page.until(lambda: len(page.loud) >= before + 60, 20):
                raise RuntimeError(f"the story did not begin; {page.said}")
            flushes, at = len(page.flushes), time.monotonic()
            follow_up = f"And what else, after {how}?"
            question = self.models.question(
                self.speech, follow_up, f"Only {next_words}."
            )
            if how == "a tap":
                await page.tap()
                await asyncio.sleep(1.5)
            else:
                await page.say(question)
            silent = silence_after(page.loud, at)
            print(f"  {how}: silent after {silent:.2f} s")
            # Speech counts as an interruption only after half a second of it.
            self.check(
                f"{how} silences the voice",
                silent <= (1.0 if how == "a tap" else 1.5)
                and len(page.flushes) > flushes,
                f"{silent:.2f} s, {len(page.flushes) - flushes} flushes",
            )
            asked = len(self.models.llm_requests)
            if how == "a tap":
                await page.say(question)
            await page.until(lambda: holds(page.voice_said(), next_words), 20)
            await page.quiet(timeout=20, after=time.monotonic())
            sound = await page.words(heard)
            self.check(
                f"after {how} the next question is answered",
                told(sound, next_words),
                page.said[-4:],
            )
            self.check(
                f"the rest of the story is never heard after {how}",
                not told(sound, tail),
                page.said[-6:],
            )
            context = json.dumps(self.models.llm_requests[asked - 1 : asked + 1])
            self.check(
                f"the voice knows that {how} cut it off",
                "This is a long story" in context and not holds(context, tail),
                context[-400:],
            )
        await self.finish(talk)

    async def end(self) -> None:
        talk = await self.open_talk("end")
        page, words = talk.page, self.words()
        await self.check_answer(
            "a question is answered", talk, "Who is there?", f"It is {words}.", words
        )
        at = time.monotonic()
        await page.leave()
        print(f"  end: closed after {time.monotonic() - at:.2f} s")
        self.check(
            "the page is told that it hung up",
            (page.reason, page.close_code) == ("remote_hangup", 1000),
            (page.reason, page.close_code),
        )
        row = await self.ended(talk)
        self.check(
            "the talk's record says so too",
            row.get("close_reason") == "remote_hangup" and not row.get("error"),
            row,
        )
        target = ("deploy/srw-voice-gateway", "-c", "gateway")
        found = await asyncio.to_thread(
            self._in_a_pod, target, NEW_FILES, str(self.started_at)
        )
        lines = found.splitlines()
        self.check(
            "the gateway wrote no file since the run began",
            lines == ["looked"],
            found[-400:],
        )

    async def hangup(self) -> None:
        talk = await self.open_talk("hangup")
        page, loud = talk.page, len(talk.page.loud)
        story = "This is a long story. " + "It goes on and on. " * 12
        await page.say(self.models.question(self.speech, "Tell me a story.", story))
        begun = await page.until(lambda: len(page.loud) >= loud + 60, 20)
        self.check("the voice speaks when the page is closed", begun, page.said)
        await page.drop()
        await self.ended(talk)

    async def reload(self) -> None:
        key = uuid.uuid4().hex
        first = await self.ask_for_a_talk("reload", key=key)
        again = await self.ask_for_a_talk("reload", key=key)
        if first[0] != 201:
            raise RuntimeError(f"the talk did not start: HTTP {first[0]} {first[1]}")
        self.check(
            "a request sent twice is one talk, with the same ticket",
            first == again,
            [status for status, _ in (first, again)],
        )
        talk = await self.connect(first[1], "reload", key)
        await talk.page.quiet()
        await talk.page.drop(1001)  # what a browser sends when a page reloads
        late = Page(self.http, first[1]["transport"])
        async with asyncio.timeout(20), late:
            await late.until(late.closed.is_set, 10)
        self.check(
            "the used ticket opens nothing",
            not late.ready.is_set() and late.close_code in (4401, 4409),
            (late.close_code, late.reason),
        )
        status, answer = await self.ask_for_a_talk("reload", key=key)
        detail = answer.get("detail") if isinstance(answer, dict) else None
        reason = detail.get("code") if isinstance(detail, dict) else ""
        self.check(
            "the same request again starts nothing",
            status == 409
            and reason in ("live_session_over", "session_over", "already_connected"),
            f"HTTP {status} {answer}",
        )
        new = await self.open_talk("reload")
        words = self.words()
        self.check("a new request is a new job", new.job_id != talk.job_id)
        await self.check_answer(
            "the new talk answers", new, "Are you back?", f"Yes, {words}.", words
        )
        await self.finish(new)
        await self.ended(talk)

    async def stage(self) -> None:
        for stage in STAGES:
            talk = await self.open_talk(f"stage {stage}")
            page, words = talk.page, self.words()
            await self.check_answer(
                f"{stage} works at first",
                talk,
                f"Is everything all right with {stage}?",
                f"Yes, {words}.",
                words,
            )
            # The voice prepares its last words after the greeting.
            await page.until(
                lambda: time.monotonic() - self.models.last_request["tts"] > 2, 20
            )
            said, heard, scripted = len(page.said), len(page.heard), self.words()
            refused = self.models.requests[stage]
            self.models.off.add(stage)
            try:
                await page.say(
                    self.models.question(
                        self.speech, f"And now, {stage}?", f"Yes, {scripted}."
                    )
                )
                await page.until(page.closed.is_set, 40)
            finally:
                self.models.off.discard(stage)
            self.check(
                f"{stage} was asked when it was off",
                self.models.requests[stage] > refused,
            )
            last = page.voice_said(said)
            sound = await page.words(heard)
            self.check(
                f"{stage} off is heard: the voice says that it cannot go on",
                last and times_said(sound, last) == 1 and not holds(last, scripted),
                f"the page was told {last!r}, {len(sound)} words were heard",
            )
            fatal = [error for error in page.errors if error.get("fatal")]
            self.check(
                f"{stage} off is named to the page, which is then closed",
                len(fatal) == 1
                and (page.reason, page.close_code) == ("voice_failed", 1011),
                (page.errors, page.reason, page.close_code, page.ws.exception()),
            )
            row = await self.ended(talk, job_failed=True)
            self.check(
                "the talk's record names the failure",
                [(e["kind"], e["text"]) for e in await self.journal(talk)].count(
                    ("error", fatal[0].get("message") if fatal else None)
                )
                == 1,
                (row, await self.journal(talk)),
            )

    async def two(self) -> None:
        talks = await asyncio.gather(self.open_talk("room 1"), self.open_talk("room 2"))
        first, second = talks
        self.check("two talks are two jobs", first.job_id != second.job_id)
        words = [self.words(), self.words()]
        texts = [f"Please ask them to read back to me: {w}" for w in words]
        answers = await asyncio.gather(
            *(
                self.ask(talk, text, delegate(text), w, self.args.answer_timeout)
                for talk, text, w in zip(talks, texts, words)
            )
        )
        for number, (heard, said) in enumerate(answers, 1):
            self.check(f"room {number} hears its own answer", heard, said)
        for number, (talk, other) in enumerate(zip(talks, reversed(words)), 1):
            sound = await talk.page.words()
            text = await self.journal_text(talk)
            self.check(
                f"room {number} has no word of the other, in sound and journal",
                not told(sound, other)
                and not holds(text, other)
                and holds(text, words[number - 1]),
                text[-300:],
            )
        await self.finish(first)
        last = self.words()
        await self.check_answer(
            "the second talk goes on when the first has ended",
            second,
            "Are you still there?",
            f"Still here, {last}.",
            last,
        )
        await self.finish(second)

    async def delete(self) -> None:
        for when in ("in its talk", "after its talk"):
            talk = await self.open_talk(f"delete {when}")
            page, words = talk.page, self.words()
            await self.check_answer(
                "a question is answered",
                talk,
                f"Will you be deleted {when}?",
                f"Yes, {words}.",
                words,
            )
            if when == "after its talk":
                await self.finish(talk)
            held = holds(await self.journal_text(talk), words)
            self.check("the journal holds what was said", held)
            status, answer = await self.call("DELETE", f"/api/jobs/{talk.job_id}")
            if not self.check(
                f"the job is deleted {when}", status == 200, f"HTTP {status} {answer}"
            ):
                continue
            await page.until(page.closed.is_set, 10)
            if when == "in its talk":
                self.check(
                    "the page is told that the talk was ended",
                    page.reason == "close_requested",
                    (page.reason, page.close_code),
                )
            left = await self.psql(rows_left_sql(talk.session_id, talk.job_id))
            self.check("no row of the talk or the job is left", left == "0", left)
            # Whatever still reports late must not bring anything back.
            await asyncio.sleep(5)
            left = await self.psql(rows_left_sql(talk.session_id, talk.job_id))
            self.check("nothing comes back", left == "0", left)
            await self.check_cost(talk)

    async def idle(self) -> None:
        async with self.another_line("idle", self.args.voice, idle_hangup_s=IDLE_S):
            talk = await self.open_talk("idle")
            page, words = talk.page, self.words()
            await self.check_answer(
                "somebody who speaks is answered",
                talk,
                "Do you hang up when I say nothing?",
                f"Yes, {words}.",
                words,
            )
            last = page.loud[-1]
            await page.until(page.closed.is_set, IDLE_S + 15)
            silent = time.monotonic() - last
            print(f"  idle: closed after {silent:.1f} s of silence")
            self.check(
                f"the talk ends after {IDLE_S} s of silence",
                page.closed.is_set() and IDLE_S - 3 <= silent <= IDLE_S + 5,
                f"{silent:.1f} s, {page.reason}",
            )
            row = await self.ended(talk)
            self.check(
                "its record says that nobody spoke", row.get("close_reason") == "idle"
            )

    async def busy(self) -> None:
        async with self.another_line("busy", self.args.one_place_voice):
            first = await self.open_talk("busy")
            before = await self.psql(started_sql(self.automation))
            status, answer = await self.ask_for_a_talk("busy")
            detail = answer.get("detail") if isinstance(answer, dict) else None
            self.check(
                "a second talk is refused as busy",
                status == 409
                and isinstance(detail, dict)
                and detail.get("code") == "busy",
                f"HTTP {status} {answer}",
            )
            after = await self.psql(started_sql(self.automation))
            self.check("it left no talk and no job", after == before, (before, after))
            words = self.words()
            await self.check_answer(
                "the first talk goes on", first, "Are you busy?", f"No, {words}.", words
            )
            await self.finish(first)
            second = await self.open_talk("busy")
            self.check("a free place takes the next talk", second.page.ready.is_set())
            await self.finish(second)

    async def gateway_gone(self) -> None:
        talk = await self.open_talk("gateway")
        selector = "app.kubernetes.io/component=voice-gateway"

        def kubectl(*argv: str) -> str:
            done = subprocess.run(
                [*self.kubectl, *argv], capture_output=True, text=True, timeout=200
            )
            if done.returncode:
                raise RuntimeError(done.stderr.strip()[-300:])
            return done.stdout

        await asyncio.to_thread(
            kubectl, "delete", "pod", "-l", selector, "--wait=false"
        )
        page = talk.page
        await page.until(page.closed.is_set, 60)
        self.check(
            "the page is told that the connection is lost",
            page.closed.is_set() and page.reason == "connection_lost",
            (page.reason, page.close_code),
        )

        async def over() -> bool:
            return (await self.session(talk)).get("status") in ("ended", "failed")

        self.check("the talk is over", await self.poll(over, 120))
        status = await self.job_ends(talk.job_id)
        self.check("its job ends", status in base.JOB_ENDED, status)
        await asyncio.to_thread(
            kubectl, "rollout", "status", "deploy/srw-voice-gateway", "--timeout=180s"
        )
        words = self.words()
        after = await self.open_talk("gateway")
        await self.check_answer(
            "the new gateway answers", after, "Are you new?", f"Yes, {words}.", words
        )
        await self.finish(after)

    # -- the phone ---------------------------------------------------------

    async def phone(self) -> None:
        """The phone's way in is the same as before there were pages."""
        key = self.new_key("sk-gate-")
        secret = "whsec_" + base64.b64encode(secrets.token_bytes(24)).decode()
        self.keys.append(secret)
        address = f"http://{self.args.advertise_host}:{self.args.engine_port}/v1"
        endpoint = await self.create(
            "the engine's endpoint",
            "/api/admin/providers/endpoints",
            {
                "label": self.gate_id,
                "base_url": address,
                "api_key": key,
                "allow_insecure": True,
            },
        )
        await self.create(
            "the engine's model",
            "/api/admin/providers/models",
            {
                "provider_kind": "endpoint",
                "provider_ref": endpoint,
                "model_id": self.gate_id,
                "display_label": f"Gate {self.gate_id}",
                "capabilities": ["live_voice"],
                "family": "default",
            },
        )
        line = await self.create(
            "the phone line",
            "/api/datasources",
            {
                "name": f"{self.gate_id} phone",
                "type": "gpt_live_sip",
                "config": {
                    "model": self.gate_id,
                    "transfer_target": "sip:desk@pbx.example",
                },
                "credentials": {"webhook_secret": secret},
                "scope_mode": "projects",
                "project_ids": [self.project],
            },
        )
        await self.line_ready(line, "May the project's network reach this machine?")
        with tempfile.TemporaryDirectory(prefix="srw-gate-") as folder:
            files = {"--api-key-file": key, "--webhook-secret-file": secret}
            command = [sys.executable, str(ROOT / "scripts/live_fake_call.py")]
            command += ["--orchestrator", base.BASE_URL, "--insecure"]
            command += ["--connector-id", line, "--port", str(self.args.engine_port)]
            command += ["--advertise-host", self.args.advertise_host]
            command += ["--finish-timeout", str(self.args.finish_timeout)]
            for option, value in files.items():
                path = Path(folder) / option.strip("-")
                path.touch(0o600)
                path.write_text(value)
                command += [option, str(path)]
            for scenario in PHONE_SCENARIOS:
                if scenario == "cancel":  # the ones before it need a line without one
                    await self.create(
                        "the phone's automation",
                        "/api/automations",
                        {
                            "name": f"{self.gate_id} phone",
                            "trigger_type": "live",
                            "expert": "receptionist",
                            "prompt": PHONE_TASK,
                            "project_id": self.project,
                            "autonomy": "full",
                            "config_override": self.override(facts=PHONE_FACTS),
                            "primary_connector": PHONE_ALIAS,
                            "job_shape": self.shape(PHONE_ALIAS, line),
                        },
                    )
                status, output = await self.fake_call(
                    [*command, "--scenario", scenario]
                )
                lines = output.splitlines()
                told = [n for n in lines if "FAIL" in n or "answer after" in n]
                self.check(
                    f"live_fake_call.py {scenario}",
                    status == 0,
                    "\n        ".join(told or lines[-4:]),
                )

    async def fake_call(self, command: Sequence[str]) -> tuple[int | None, str]:
        limit = 2 * self.args.attach_timeout + self.args.finish_timeout + 240
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            output, _ = await asyncio.wait_for(process.communicate(), limit)
        except asyncio.TimeoutError:
            process.kill()
            await process.wait()
            return None, f"it did not end in {limit:.0f} s"
        return process.returncode, output.decode(errors="replace")

    # -- a real voice ------------------------------------------------------

    async def host_state(self) -> str:
        """What the machine with the models had free, as its command says it."""
        if not self.args.host_state_command:
            return ""
        done = await asyncio.to_thread(
            subprocess.run,
            self.args.host_state_command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=120,
        )
        if done.returncode:
            raise RuntimeError(f"--host-state-command: {done.stderr.strip()[-300:]}")
        return done.stdout.strip()

    async def real(self) -> None:
        sound = {
            name[: -len(".wav")]: trimmed(
                read_wav((self.args.sounds / name).read_bytes())
            )
            for name in sound_files()
        }
        figures, before = Figures(), await self.host_state()
        rounds = -(-REAL_TURNS // len(QUESTIONS))
        cuts = -(-REAL_INTERRUPTIONS // rounds)
        for number in range(rounds):
            names = random.SystemRandom().sample(NAMES, len(QUESTIONS))
            facts = {q: q.fact.format(word=n) for q, n in zip(QUESTIONS, names)}
            if self.project:
                await self.tell_the_job(*(f for q, f in facts.items() if q.back_office))
            talk = await self.open_talk(
                f"real {number + 1}",
                briefing=" ".join(f for q, f in facts.items() if not q.back_office),
            )
            figures.greeting_s.append(talk.page.loud[0] - talk.started)
            for question, name in zip(QUESTIONS, names):
                figures.turns.append(await self.real_turn(talk, question, name, sound))
            for _ in range(cuts):
                silent = await self.real_interruption(talk, sound)
                if silent is not None:
                    figures.interrupted_s.append(silent)
            at = time.monotonic()
            await talk.page.leave()
            figures.end_s.append(time.monotonic() - at)
            await self.ended(talk)
        self.report(figures, before, await self.host_state())

    async def real_turn(
        self, talk: Talk, question: Question, name: str, sound: Mapping[str, bytes]
    ) -> dict[str, Any]:
        page, said = talk.page, len(talk.page.said)
        await page.say(sound[question.file])
        asked = page.asked_at
        limit = self.args.answer_timeout if question.back_office else 20.0

        def first_sound() -> float | None:
            return next((at for at in page.loud if at > asked), None)

        def right() -> bool:
            return holds(page.voice_said(said), name)

        await page.until(lambda: first_sound() or page.closed.is_set(), limit)
        await self.unless_stuck(
            talk.job_id, page.until(lambda: right() or page.closed.is_set(), limit)
        )
        answered, first = time.monotonic(), first_sound()
        await page.quiet(1.5, timeout=20, after=answered)
        if page.closed.is_set():
            raise RuntimeError(f"the talk ended: {page.reason} {page.errors}")
        turn: dict[str, Any] = {
            "question": question.file,
            "back_office": question.back_office,
            "right": right(),
        }
        waited = None if first is None else round(first - asked, 2)
        turn["sign_of_life_s" if question.back_office else "first_sound_s"] = waited
        if question.back_office and right():
            turn["answer_s"] = round(answered - asked, 2)
            turn["silence_s"] = round(longest_gap(page.loud, asked, answered), 2)
        print(
            f"  {question.file}: first sound {waited} s, "
            f"{'right' if turn['right'] else 'WRONG: ' + page.voice_said(said)}"
        )
        return turn

    async def real_interruption(
        self, talk: Talk, sound: Mapping[str, bytes]
    ) -> float | None:
        """The seconds from the first word of an interruption to silence, or
        None when the reply was over before it."""
        page, before = talk.page, len(talk.page.loud)
        await page.say(sound[LONG_QUESTION[0]])
        # A second of the reply, then somebody speaks.
        if not await page.until(lambda: len(page.loud) >= before + 50, 20):
            raise RuntimeError(f"no reply to interrupt; the page was told {page.said}")
        at, flushes = time.monotonic(), len(page.flushes)
        await page.say(sound[INTERRUPTION[0]])
        await page.until(lambda: len(page.flushes) > flushes, 3)
        cut = len(page.flushes) > flushes
        silent = silence_after(page.loud, at)
        await page.quiet(1.5, after=at)
        return round(silent, 2) if cut else None

    def report(self, figures: Figures, before: str, after: str) -> None:
        summary = figures.summary()
        host = {"before": before, "after": after} if before and after else None
        for name, row in summary.items():
            print(f"  {name}: {row}")
        if host is None:
            print(
                "  SKIPPED: free GPU memory and tokens per second before and after "
                "(--host-state-command). Without them the times prove nothing."
            )
        else:
            print(f"  host before: {before}\n  host after: {after}")
        self.check(
            f"at least {REAL_TURNS} questions and {REAL_INTERRUPTIONS} interruptions",
            summary["asked"] >= REAL_TURNS
            and len(figures.interrupted_s) >= REAL_INTERRUPTIONS,
            f"{summary['asked']} and {len(figures.interrupted_s)}",
        )
        self.check(
            f"at least {RIGHT_SHARE:.0%} of the answers hold the right word",
            summary["right"] >= RIGHT_SHARE * summary["asked"] > 0,
            f"{summary['right']} of {summary['asked']}",
        )
        missed = beyond(summary)
        self.check("the times are within the design's limits", not missed, missed)
        if self.args.out:
            record = {
                "gate_id": self.gate_id,
                "voice": self.args.voice or self.args.connector or self.args.automation,
                "model": self.args.model,
                "hardware": self.args.hardware,
                "host": host,
                "summary": summary,
                "turns": figures.turns,
                "interrupted_s": figures.interrupted_s,
            }
            self.args.out.write_text(
                json.dumps(record, indent=2, ensure_ascii=False) + "\n"
            )
            print(f"  written: {self.args.out}")

    # -- around the phases -------------------------------------------------

    async def look_for_a_backup(self) -> None:
        """``stage`` waits for a talk that ends because its voice failed. In an
        installation with a backup voice that one goes on, and the talk with it."""
        path = "/api/admin/providers/defaults/live-voices"
        status, voices = await self.call("GET", path)
        if status == 404:
            return  # an installation from before there was a backup voice
        if status != 200:
            raise RuntimeError(f"the default voices were not read: HTTP {status}")
        backup = voices.get("live_voice_fallback")
        if not backup:
            return
        why = (
            f"this installation has the backup voice {backup.get('name')!r}, which "
            "goes on when the gate's voice fails. Clear it for the run: Admin → "
            "Defaults"
        )
        if self.args.only:
            raise RuntimeError(f"stage cannot run: {why}")
        self.names = [name for name in self.names if name != "stage"]
        print(f"  left out: stage ({why})")

    def chosen_phases(self) -> list[str]:
        return self.names

    async def end_talks(self) -> None:
        self.models.off.clear()
        for talk in self.talks:
            with contextlib.suppress(Exception):
                async with asyncio.timeout(10):
                    if not talk.page.closed.is_set():
                        await talk.page.leave()
            with contextlib.suppress(Exception):
                async with asyncio.timeout(10):
                    await talk.page.__aexit__(None, None, None)


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print("refused: " + problem, file=sys.stderr)
        return 2
    if not args.run:
        names, left_out = plan(args)
        example = "--voice <a voice of the gateway> --models-host <address>"
        if names == ["real"]:
            example = "--only real --voice <voice> --sounds <folder> --hardware <text>"
        base.dry_run("browser talk gate", PHASES, ",".join(names), example)
        for name, why in left_out.items():
            print(f"  left out: {name} ({why})")
        if "real" in names:
            print("Sound files (mono, 16 bits) for --sounds:")
            for file, text in sound_files().items():
                print(f"  {file}: {text}")
        return 0

    async def run() -> int:
        return await Gate(args).run()

    return asyncio.run(run())


if __name__ == "__main__":
    raise SystemExit(main())
