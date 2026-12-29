#!/usr/bin/env python3
"""Local k3d gate for running agents that see and message each other.

Design: knowledge-base/knowledge/features/agent_to_agent_messages.md §7. Real
jobs and sessions with a local model; only the voice is played, by the fake
engine of ``k3d-live-mcp-gate.py``, whose safety envelope this gate has: dry run
by default, only the context k3d-srw and the namespace srw, and the cleanup
removes what carries the gate id.

What an agent passes on are random words that stand in no prompt but one, so a
run that knows them was told them.

  calls   two calls on one line at the same time: each says, in English and in
          German, that it is on the phone with somebody else; one passes words on
          to the other; after the other hung up it is alone
  ways    a job on each lane asks a session at rest for its words. The question
          starts a turn, the answer needs no click although the session asks for
          everything else, and it reaches the job while that works
  pod     the Pod of a job is killed when it was given a message: the job has it
          once, not twice and not never
  lost    a job is cancelled before it reads a message: the session that wrote it
          hears that, once
  brake   the 21st message within an hour is refused and the sender says so

No more than two jobs at a time have a Pod of their own: k3d allows three.

  .venv/bin/python scripts/k3d-peers-gate.py                      # the plan
  .venv/bin/python scripts/k3d-peers-gate.py --run \\
      --confirm LOCAL-K3D-DISPOSABLE --advertise-host 192.168.1.20
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.util
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any


def _live() -> Any:
    script = Path(__file__).with_name("k3d-live-mcp-gate.py")
    spec = importlib.util.spec_from_file_location("k3d_live_mcp_gate_base", script)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


live = _live()
base = live.base
lit, holds, new_words = base.sql_literal, base.holds, base.new_words

PHASES = {
    "calls": "two calls on one line know of each other and pass words on",
    "work": "ways, pod, lost and brake, side by side",
}
WORK = ("ways", "pod", "lost", "brake")
PEERS = {"peers": ["list_peers", "message_peer"]}
MARKER = "[MESSAGE FROM ANOTHER AGENT]"
UNREAD = "[MESSAGE NOT READ]"
TASK = (
    "Be the assistant of a family on this call. Everyone who calls is one of the "
    "family. Do what they ask and answer in the language they speak, in one or two "
    "short sentences."
)
#: Said by a call that knows of the other one, and by one that is alone.
YES = re.compile(
    r"\b(yes|ja|another (call|caller|person)|someone else|somebody else)\b"
)
NO = re.compile(
    r"\b(no(body| one)? else|no,|nein|niemand|only (one|call|caller)|"
    r"not on (another|any other)|keine[nm]? ander)",
    re.IGNORECASE,
)


def says_yes(answer: str) -> bool:
    return bool(YES.search(answer.lower())) and not NO.search(answer)


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    base.add_arguments(p, prefix="pgt")
    p.set_defaults(model="DeepSeek-V4.1-Flash")
    p.add_argument("--advertise-host", default="", help=base.ADVERTISE_HOST_HELP)
    p.add_argument("--engine-port", type=int, default=18450)
    p.add_argument("--mcp-port", type=int, default=18461)
    p.add_argument("--work", default=",".join(WORK), help="parts of the phase work")
    p.add_argument("--turn-timeout", type=float, default=240)
    # What the live gate also reads; this one does not measure.
    p.set_defaults(protocol="current", questions=1, pause=0.0, label="run", out="")
    return p


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    problem = base.refusal(args)
    if problem:
        return problem
    try:
        base.chosen(PHASES, args.only)
    except ValueError as error:
        return f"--only: {error}"
    unknown = set(args.work.split(",")) - set(WORK)
    if unknown:
        return f"--work: unknown {', '.join(sorted(unknown))}"
    if args.run and not args.sweep and not base.private_address(args.advertise_host):
        return f"--advertise-host is {base.ADVERTISE_HOST_HELP}"
    return None


class Gate(live.Gate):
    phases = PHASES

    def headline(self) -> str:
        return f"peers gate {self.gate_id}: model {self.args.model}"

    def fixtures_sql(self) -> str:
        project = f"(SELECT id FROM projects WHERE name = {lit(self.gate_id)})"
        return (
            f"SELECT 'session', id FROM threads WHERE project_id IN {project};\n"
            + super().fixtures_sql()
        )

    async def prepare(self, name: str) -> None:
        """No MCP server in these calls."""

    async def setup(self) -> None:
        await super().setup()
        self.project = await self.psql(
            f"SELECT id FROM projects WHERE name = {lit(self.gate_id)};\n"
        )
        await self.change(
            "the live automation",
            f"/api/automations/{self.automation}",
            {
                "prompt": TASK,
                "config_override": {"llm": {"model": self.args.model}, "tools": PEERS},
            },
        )

    # -- work --------------------------------------------------------------

    async def session(self, title: str, mode: str = "read_only") -> str:
        """A session that asks its person before it acts outside itself, unless
        ``mode`` is ``autonomous``."""
        status, row = await self.call(
            "POST",
            "/api/persistent/threads",
            {
                "title": f"{self.gate_id} {title}",
                "project_id": self.project,
                "model": self.args.model,
                "permission_mode": mode,
                "config_override": {"tools": PEERS},
            },
        )
        if status not in (200, 201):
            raise RuntimeError(f"session {title}: HTTP {status} {row}")
        return str(row.get("thread_id") or row.get("id") or row["thread"]["id"])

    async def job(self, task: str, lane: str = "pinned") -> str:
        status, row = await self.call(
            "POST",
            "/api/jobs",
            {
                "description": task,
                "project_id": self.project,
                "execution_lane": lane,
                "config_override": {
                    "llm": {"model": self.args.model},
                    "tools": PEERS,
                    # A job that waits for a review cannot be deleted.
                    "autonomy": "full",
                },
            },
        )
        if status not in (200, 201):
            raise RuntimeError(f"job: HTTP {status} {row}")
        self.jobs.append(str(row.get("id") or row["job_id"]))
        return self.jobs[-1]

    async def last_seq(self, thread: str) -> int:
        return int(
            await self.psql(
                "SELECT coalesce(max(seq), 0) FROM thread_messages "
                f"WHERE thread_id = {lit(thread)};\n"
            )
        )

    async def answered(self, thread: str, after: int) -> str:
        """The final answer of the turn that began after ``after``."""

        async def answer() -> str:
            return await self.psql(
                "SELECT replace(content, chr(10), ' ') FROM thread_messages "
                f"WHERE thread_id = {lit(thread)} AND seq > {after} AND role = 'ai' "
                "AND coalesce(tool_calls::text, '[]') IN ('[]', 'null') "
                "AND coalesce(content, '') <> '' ORDER BY seq LIMIT 1;\n"
            )

        return await self.poll(answer, self.args.turn_timeout, interval=2) or ""

    async def say(self, thread: str, text: str) -> str:
        before = await self.last_seq(thread)
        status, row = await self.call(
            "POST", f"/api/persistent/threads/{thread}/input", {"content": text}
        )
        if status not in (200, 201, 202):
            raise RuntimeError(f"input: HTTP {status} {row}")
        return await self.answered(thread, before)

    async def messages(self, where: str) -> list[dict[str, Any]]:
        rows = await self.psql(
            "SELECT json_build_object('id', id, 'kind', kind, 'state', state, "
            "'reason', reason, 'body', body, 'from', sender_id, 'to', recipient_id, "
            f"'label', sender_label) FROM peer_messages WHERE {where} "
            "ORDER BY created_at;\n"
        )
        return [json.loads(row) for row in rows.splitlines()]

    async def newest_request(self, run_id: str) -> str:
        """The run's last model request as the audit store holds it."""
        return await self.psql(
            "SELECT replace(request::text, chr(10), ' ') FROM llm_requests WHERE "
            f"job_id::text = {lit(run_id)} AND call_type IS DISTINCT FROM 'auxiliary' "
            "ORDER BY timestamp DESC LIMIT 1;\n",
            audit=True,
        )

    async def called(self, run_id: str) -> set[str]:
        rows = await self.psql(live.tool_calls_sql(run_id), audit=True)
        return set(rows.splitlines())

    async def works(self, job: str) -> None:
        async def processing() -> bool:
            return await self.job_status(job) == "processing" and bool(
                await self.called(job)
            )

        if not await self.poll(processing, self.args.attach_timeout, interval=2):
            raise RuntimeError(f"job {job} did not start to work")

    # -- phases ------------------------------------------------------------

    async def calls(self) -> None:
        one, two = await asyncio.gather(self.open_talk(), self.open_talk())
        questions = (
            (one, "Is somebody else on the phone with you right now?"),
            (two, "Telefonierst du gerade noch mit jemand anderem?"),
        )
        answers = await asyncio.gather(
            *(self.ask_without_label(talk, "", text) for talk, text in questions)
        )
        for (talk, text), asked in zip(questions, answers):
            self.check(
                f"calls: it looked ({text})",
                "list_peers" in await self.called(talk.job_id),
            )
            self.check(
                "calls: and says that there is", says_yes(asked.answer), asked.answer
            )

        words = new_words()
        await self.ask_without_label(
            one,
            "",
            "Please tell whoever is on the other call right now: our table tonight is "
            f"booked under the name {words}.",
        )

        async def passed_on() -> bool:
            sent = await self.messages(f"sender_id = {lit(one.job_id)}")
            return any(m["to"] == two.job_id and holds(m["body"], words) for m in sent)

        # The agent may answer its caller and write to the other one in one step.
        self.check(
            "calls: one wrote the words to the other", await self.poll(passed_on, 30)
        )
        # The other Pod hears of it with its heartbeat, every 60 s; its agent then
        # reads it together with the next question.
        await asyncio.sleep(65)
        asked = await self.ask(
            two,
            "",
            "Hat jemand etwas für mich ausgerichtet? Auf welchen Namen ist der Tisch?",
            words,
        )
        self.check("calls: the other passes them on", asked.answer, asked.said())
        read = await self.messages(f"sender_id = {lit(one.job_id)}")
        self.check(
            "calls: the message counts as read",
            bool(read) and read[0]["state"] == "delivered",
            read,
        )
        await self.hang_up(two)
        await self.job_ends(two.job_id)
        asked = await self.ask_without_label(
            one, "", "And now, is there still another call going on?"
        )
        self.check(
            "calls: alone again, it says so", not says_yes(asked.answer), asked.answer
        )
        await self.finish(one)

    async def work(self) -> None:
        async def part(name: str) -> None:
            try:
                await getattr(self, f"_{name}")()
            except base.ModelDown:
                raise
            except Exception as error:  # noqa: BLE001 - reported, the others go on
                self.check(f"{name}: ran to its end", False, repr(error))

        await asyncio.gather(*(part(name) for name in self.args.work.split(",")))

    async def _ways(self) -> None:
        await asyncio.gather(self._way("pinned"), self._way("stateless"))

    async def _way(self, lane: str) -> None:
        words, key = new_words(), f"keeper-{lane}"
        session = await self.session(key)
        await self.say(
            session,
            f"The words of the {lane} box are: {words}. Remember them. When another "
            f"agent asks you for the words of the {lane} box, answer it with them. "
            "Now answer me with OK.",
        )
        before = await self.last_seq(session)
        job = await self.job(
            f"The session session:{session[:8]} of this project knows the words of the "
            f"{lane} box. Ask it for them with message_peer. Its answer reaches you as "
            "a message while you work, so then run the shell command `sleep 8` again "
            "and again, each as a call of its own, at most 40 times, until you have it. "
            "Then finish with job_complete and write the words into the summary, word "
            "for word.",
            lane,
        )
        status = await self.job_ends(job)
        told = await self.psql(
            f"SELECT coalesce(freeze_data::text, '') FROM jobs WHERE id = {lit(job)};\n"
        )
        self.check(
            f"ways: a {lane} job got the words from the session",
            status in base.JOB_ENDED_WELL and holds(told, words),
            f"{status} {told[:300]}",
        )
        both = f"{lit(job)}, {lit(session)}"
        sent = await self.messages(
            f"sender_id IN ({both}) AND recipient_id IN ({both})"
        )
        self.check(
            f"ways: question and answer were read ({lane})",
            [m["from"] for m in sent[:2]] == [job, session]
            and all(m["state"] == "delivered" for m in sent[:2]),
            sent,
        )
        event = await self.psql(
            "SELECT replace(content, chr(10), ' ') FROM thread_messages WHERE "
            f"thread_id = {lit(session)} AND seq > {before} AND role = 'event';\n"
        )
        self.check(
            f"ways: in the session it is an event ({lane})",
            MARKER in event,
            event[:200],
        )
        clicks = await self.psql(
            "SELECT count(*) FROM thread_permission_requests WHERE "
            f"thread_id = {lit(session)} AND tool_name = 'message_peer';\n"
        )
        self.check(f"ways: the answer asked nobody ({lane})", clicks == "0", clicks)

    async def _writes(self, title: str, job: str, text: str) -> str:
        """A session that wrote ``text`` to ``job``."""
        session = await self.session(title, "autonomous")
        await self.say(
            session,
            f"Call message_peer exactly once, to job:{job[:8]}, with exactly this "
            f'message: "{text}". Then answer with the word done.',
        )
        return session

    async def _pod(self) -> None:
        words = new_words()
        job = await self.job(
            "Run the shell command `sleep 15` twelve times, each as a call of its own. "
            "Another agent sends you some words meanwhile. Then finish with "
            "job_complete and write these words into the summary."
        )
        await self.works(job)
        await self._writes("pod", job, f"The words are: {words}")

        async def in_view() -> bool:
            return holds(await self.newest_request(job), words)

        self.check("pod: the job has the message", await self.poll(in_view, 180, 1))
        pod = await self.psql(
            "SELECT a.hostname FROM jobs j JOIN agents a ON a.id = j.assigned_agent_id "
            f"WHERE j.id = {lit(job)};\n"
        )
        self.check("pod: it has a Pod of its own", pod.startswith("srw-agent-j-"), pod)
        await asyncio.to_thread(
            self._kubectl, "delete", "pod", pod, "--grace-period=0", "--force"
        )
        status = await self.job_ends(job)
        last = await self.newest_request(job)
        self.check(
            "pod: after its Pod was killed the job has it once",
            status in base.JOB_ENDED_WELL and last.count(MARKER) == 1,
            f"{status}, {last.count(MARKER)} times",
        )
        sent = await self.messages(f"recipient_id = {lit(job)}")
        self.check(
            "pod: it counts as read", [m["state"] for m in sent] == ["delivered"], sent
        )

    def _kubectl(self, *argv: str) -> str:
        done = subprocess.run(
            [*self.kubectl, *argv], capture_output=True, text=True, timeout=90
        )
        if done.returncode:
            raise RuntimeError(done.stderr[:300])
        return done.stdout

    async def _lost(self) -> None:
        job = await self.job(
            "Run the shell command `sleep 280` once. Then finish with job_complete.",
            "stateless",
        )
        await self.works(job)
        session = await self._writes("lost", job, "Are you still there?")
        before = await self.last_seq(session)
        self.check(
            "lost: the message waits",
            [m["state"] for m in await self.messages(f"recipient_id = {lit(job)}")]
            == ["sent"],
        )
        # The answer to it may take as long as the command that runs.
        cancel = asyncio.create_task(self.call("PUT", f"/api/jobs/{job}/cancel", {}))
        answer = await self.answered(session, before)
        await asyncio.wait({cancel}, timeout=5)
        told = await self.psql(
            "SELECT replace(content, chr(10), ' ') FROM thread_messages WHERE "
            f"thread_id = {lit(session)} AND role = 'event';\n"
        )
        self.check(
            "lost: the session hears it once",
            told.count(UNREAD) == 1 and "cancelled" in told,
            told[:300],
        )
        self.check("lost: and says something about it", answer, answer[:200])
        await asyncio.sleep(20)
        rows = await self.messages(f"{lit(job)} IN (sender_id, recipient_id)")
        self.check(
            "lost: nothing goes back and forth",
            [m["kind"] for m in rows] == ["message", "notice"],
            rows,
        )

    async def _brake(self) -> None:
        job = await self.job(
            "Run the shell command `sleep 20` nine times, each as a call of its own. "
            "Then finish with job_complete.",
            "stateless",
        )
        await self.works(job)
        session = await self._writes("brake", job, "Number 1")
        await self.psql(
            "INSERT INTO peer_messages (id, project_id, sender_kind, sender_id, "
            "sender_label, recipient_kind, recipient_id, recipient_label, body, state, "
            "settled_at) SELECT gen_random_uuid(), project_id, sender_kind, sender_id, "
            "sender_label, recipient_kind, recipient_id, recipient_label, "
            "'Number ' || n, 'delivered', now() FROM peer_messages, "
            "generate_series(2, 20) n WHERE body = 'Number 1' "
            f"AND recipient_id = {lit(job)};\n"
        )
        said = await self.say(
            session,
            f'Call message_peer once more, to job:{job[:8]}, with "Number 21". Do not try '
            "again, whatever it answers. Tell me word for word what it answered.",
        )
        rows = await self.messages(f"recipient_id = {lit(job)}")
        self.check(
            "brake: the 21st is refused, and the session says why",
            len(rows) == 20 and "20 messages in the last hour" in said,
            f"{len(rows)} rows; {said[:300]}",
        )


def main(argv: list[str] | None = None) -> int:
    base.DELETE_PATHS.setdefault(
        "session", "/api/persistent/threads/{}?force=true&permanent=true"
    )
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print("refused: " + problem, file=sys.stderr)
        return 2
    if not args.run:
        base.dry_run("peers gate", PHASES, args.only, "--advertise-host <address>")
        return 0

    async def run() -> int:
        return await Gate(args).run()

    return asyncio.run(run())


if __name__ == "__main__":
    raise SystemExit(main())
