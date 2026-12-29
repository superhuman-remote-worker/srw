#!/usr/bin/env python3
"""Local k3d gate for named memories (vault memory_connector.md §8).

Runs against the local, disposable k3d cluster only and refuses every other
context. Without ``--run`` it prints the plan and touches nothing.

Three new people (an owner, an editor, a viewer) and an outsider, two shared
projects, and in them the memories "Anna" and "Ben", a second "Anna" in the
other project, and two officers with the same expert. Every memory holds a
random marker nobody else knows, and so do the owner's and the editor's own
notes. At the end EVERY model request of EVERY run is searched for EVERY
marker: a run that saw one it should not have seen fails the gate, whatever
its answers said.

  access    who may list, read, write, rename, delete and pick a memory
  sessions  the owner as Anna reads and saves; the editor as Anna finds what was
            saved; without a pick nobody is there; a viewer only reads; the
            other project's Anna is somebody else; the memory survives a change
            of connectors; a deleted memory is said once and is gone
  jobs      a job as Ben reads and saves without its starter's own notes; an
            automation passes its memory on; the job a session starts is nobody
  officers  two officers with one expert keep apart; a talk writes the officer's
            memory; removing an officer keeps it, and it can be taken up again
  later     an agent plans its own next run (schedule_job with as_me): a session as
            Anna and a job as Ben go on later with what they know; nobody is told
            that there is no self; an officer does what it planned, what a talk
            planned and what was asked for from outside one after another
  cli       the built srw makes a memory, starts a job with it and reads it back
  crowd     many saves at once into one memory and into many, and how long an
            unrelated request takes meanwhile
  leaks     the search above

  .venv/bin/python scripts/k3d-memory-connector-gate.py
  .venv/bin/python scripts/k3d-memory-connector-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
"""

from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

_BASE = Path(__file__).resolve().parent / "k3d-personal-memory-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_personal_memory_gate_base", _BASE)
assert _SPEC is not None and _SPEC.loader is not None
base = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = base
_SPEC.loader.exec_module(base)

PARTS = ("access", "sessions", "jobs", "officers", "later", "cli", "crowd")
_GATE_ID = re.compile(r"^nmg-[0-9a-f]{8}$")
SCOPES = ("admin", "memory:read", "memory:write")
#: No run may still be on its way in one of these.
UNFINISHED = ("created", "processing", "paused", "reviewing", "waiting")
lit = base.sql_literal


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--context", default=base.CONTEXT)
    p.add_argument("--namespace", default=base.NAMESPACE)
    p.add_argument("--run", action="store_true", help="touch the cluster")
    p.add_argument("--confirm", default="", help=f"must be {base.LOCAL_CONFIRMATION}")
    p.add_argument("--parts", default=",".join(PARTS), help="comma separated")
    p.add_argument("--admin", default="admin@localhost", help="an SRW admin's email")
    p.add_argument("--gate-id", default="")
    p.add_argument("--model", default="DeepSeek-V4.1-Flash", help="an enabled model")
    p.add_argument("--turn-timeout", type=int, default=300)
    p.add_argument("--job-timeout", type=int, default=900)
    p.add_argument("--server", default="https://api.localhost", help="for srw")
    p.add_argument("--crowd", default="20,50", help="saves at once, comma separated")
    p.add_argument("--keep", action="store_true", help="leave projects and runs")
    return p


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    if args.context != base.CONTEXT or args.namespace != base.NAMESPACE:
        return (
            f"only the context {base.CONTEXT} and the namespace {base.NAMESPACE} "
            "are allowed"
        )
    if args.run != (args.confirm == base.LOCAL_CONFIRMATION):
        return f"--run needs --confirm {base.LOCAL_CONFIRMATION}, and only together"
    if not base._EMAIL.match(args.admin):
        return "--admin is the e-mail address of an existing SRW admin"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like nmg-<8 hex digits>"
    unknown = set(args.parts.split(",")) - set(PARTS)
    if unknown:
        return f"unknown parts: {', '.join(sorted(unknown))}"
    if not re.fullmatch(r"\d{1,3}(,\d{1,3})*", args.crowd):
        return "--crowd is a list of numbers"
    return None


def leaks(
    requests: list[str], markers: dict[str, str], allowed: set[str]
) -> dict[str, int]:
    """Which markers a run's requests hold although they are not its own:
    ``name -> in how many requests``."""
    found = {}
    for name, marker in markers.items():
        if name in allowed:
            continue
        count = sum(marker in request for request in requests)
        if count:
            found[name] = count
    return found


class NamedMemoryGate(base.SessionGate):
    def __init__(self, args: argparse.Namespace):
        super().__init__(args)
        self.gate_id = args.gate_id or "nmg-" + secrets.token_hex(4)
        self.people = {
            tag: {
                "user_id": str(uuid.uuid4()),
                "project_id": str(uuid.uuid4()),
                "sub": str(uuid.uuid4()),
                "email": f"{self.gate_id}-{tag}@example.invalid",
            }
            for tag in ("owner", "editor", "viewer", "outsider")
        }
        self.tokens = {
            name: "ak_" + secrets.token_urlsafe(32) for name in (*self.people, "admin")
        }
        self.projects: dict[str, str] = {}
        self.memories: dict[str, str] = {}
        #: Memory (or person) -> the text only it holds.
        self.markers: dict[str, str] = {}
        #: Run -> (its id, the markers it may see, the markers it has to see).
        self.runs: dict[str, tuple[str, set[str], set[str]]] = {}
        self.started: list[str] = []
        self._lock = threading.Lock()

    # -- plumbing ---------------------------------------------------------

    def check(self, name: str, ok: bool, detail: str = "") -> bool:
        with self._lock:
            return super().check(name, ok, detail)

    def marker(self, name: str) -> str:
        self.markers[name] = secrets.token_hex(8)
        return self.markers[name]

    def ran(self, label: str, run_id: str, *sees: str, may: tuple[str, ...] = ()):
        self.runs[label] = (run_id, {*sees, *may}, set(sees))

    def of(self, project: str) -> str:
        return f"/api/projects/{self.projects[project]}/memories"

    def make(self, project: str, name: str, key: str) -> str:
        made = self.api("owner", "POST", self.of(project), {"name": name})
        if made["status"] != 201:
            raise RuntimeError(f"memory {name}: {made['status']} {made['body']}")
        self.memories[key] = str(made["body"]["id"])
        self.write("owner", project, key, f"The check number is {self.marker(key)}")
        return self.memories[key]

    def write(self, who: str, project: str, key: str, text: str) -> dict:
        return self.api(
            who,
            "POST",
            f"{self.of(project)}/{self.memories[key]}/edits",
            {"operations": [{"op": "add", "text": text}]},
        )

    def text(self, project: str, key: str, who: str = "owner") -> str:
        answer = self.api(who, "GET", f"{self.of(project)}/{self.memories[key]}")
        return (answer["body"] or {}).get("content") or ""

    def start(
        self, title: str, who: str, project: str, memory: str | None, **more
    ) -> str:
        body = {
            "title": f"{self.gate_id} {title}",
            "project_id": self.projects.get(project, project),
            "model": self.args.model,
            **more,
        }
        if memory is not None:
            body["memory"] = memory
        made = self.api(who, "POST", "/api/persistent/threads", body)
        if made["status"] not in (200, 201):
            raise RuntimeError(
                f"{title}: {made['status']} {json.dumps(made['body'])[:300]}"
            )
        answer = made["body"]
        thread = str(
            answer.get("thread_id")
            or answer.get("id")
            or (answer.get("thread") or {}).get("id")
        )
        self.threads.append((who, thread))
        return thread

    def answer(self, thread: str, seq: int) -> str:
        return self.psql(
            "SELECT replace(content, chr(10), ' ') FROM thread_messages WHERE "
            f"thread_id = {lit(thread)} AND seq = {seq};"
        )

    def job(self, body: dict, who: str = "owner") -> str:
        made = self.api(who, "POST", "/api/jobs", body)
        if made["status"] not in (200, 201):
            raise RuntimeError(
                f"job: {made['status']} {json.dumps(made['body'])[:300]}"
            )
        job = str(made["body"].get("id") or made["body"].get("job_id"))
        self.started.append(job)
        return job

    def ended(self, job: str) -> str:
        """The job's status once it stopped, or the one it still has."""
        deadline = time.time() + self.args.job_timeout
        status = ""
        while time.time() < deadline:
            status = self.psql(
                f"SELECT status FROM jobs WHERE id = {lit(job)};"
            ).strip()
            if status not in UNFINISHED:
                break
            time.sleep(4)
        return status

    # -- the run ----------------------------------------------------------

    def run(self) -> int:
        parts = self.args.parts.split(",")
        print(f"gate {self.gate_id}: {', '.join(parts)} with {self.args.model}")
        began = time.time()
        self.psql(self.setup_text())
        try:
            self.set_up()
            if "access" in parts:
                self.access()
            work = [p for p in PARTS if p in parts and p not in ("access", "crowd")]
            with ThreadPoolExecutor(5) as pool:
                for part, done in [(p, pool.submit(getattr(self, p))) for p in work]:
                    try:
                        done.result()
                    except Exception as error:
                        self.check(
                            f"{part}: ran to its end", False, self.scrub(str(error))
                        )
            if "crowd" in parts:
                self.crowd()
            self.search()
        finally:
            self.clean_up()
        failed = [name for name, ok, _ in self.results if not ok]
        print(
            f"{len(self.results) - len(failed)} passed, {len(failed)} failed, "
            f"{time.time() - began:.0f}s"
        )
        for name in failed:
            print(f"  failed: {name}")
        return 1 if failed else 0

    def setup_text(self) -> str:
        digest = {
            name: hashlib.sha256(token.encode()).hexdigest()
            for name, token in self.tokens.items()
        }
        sql = ["BEGIN;"]
        for tag, person in self.people.items():
            sql.append(
                base.person_sql(
                    self.gate_id, tag, tokens={tag: (digest[tag], SCOPES)}, **person
                )
            )
        scopes = "ARRAY[" + ",".join(lit(s) for s in SCOPES) + "]::text[]"
        sql.append(
            "INSERT INTO auth_tokens (user_id, name, token_hash, token_prefix, kind, "
            "scope, scopes, expires_at) SELECT id, "
            f"{lit(self.gate_id + '-admin')}, {lit(digest['admin'])}, 'ak_gate', 'api', "
            f"'user', {scopes}, now() + interval '2 hours' "
            f"FROM users WHERE email = {lit(self.args.admin)} AND is_admin;"
        )
        # The runs together may take longer than the hour person_sql gives.
        sql.append(
            "UPDATE auth_tokens SET expires_at = now() + interval '2 hours' "
            f"WHERE name LIKE {lit(self.gate_id + '-%')};"
        )
        sql.append("COMMIT;")
        return "\n".join(sql) + "\n"

    def set_up(self) -> None:
        for person in self.people.values():
            self.api(
                "admin",
                "PATCH",
                f"/api/admin/users/{person['user_id']}",
                {"is_approved": True},
            )
        # An officer starts work on its own, which an administrator allows.
        owner = self.people["owner"]["user_id"]
        self.api(
            "admin",
            "PUT",
            f"/api/admin/grants/user/{owner}/unattended_operations",
            {"value_json": True},
        )
        for project in ("one", "two"):
            made = self.api(
                "owner",
                "POST",
                "/api/projects",
                {
                    "name": f"{self.gate_id} {project}",
                    "user_id": self.people["owner"]["user_id"],
                    "description": "memory gate (disposable)",
                },
            )
            if made["status"] not in (200, 201):
                raise RuntimeError(f"project: {made['status']} {made['body']}")
            self.projects[project] = str(made["body"]["id"])
            for role in ("editor", "viewer"):
                self.psql(
                    "INSERT INTO project_members (project_id, user_id, role) VALUES "
                    f"({lit(self.projects[project])}, "
                    f"{lit(self.people[role]['user_id'])}, {lit(role)}) "
                    "ON CONFLICT DO NOTHING;"
                )
        mine = [self.people[p]["project_id"] for p in ("owner", "editor", "viewer")]
        wanted = [*self.projects.values(), *mine]
        for _ in range(60):
            ready = self.psql(
                "SELECT count(DISTINCT project_id) FROM project_repositories WHERE "
                "role = 'knowledge' AND is_managed AND project_id IN "
                f"({', '.join(map(lit, wanted))});"
            ).strip()
            if ready == str(len(wanted)):
                break
            time.sleep(2)
        self.check(
            "setup: every project has its vault", ready == str(len(wanted)), ready
        )
        self.make("one", "Anna", "anna")
        self.make("one", "Ben", "ben")
        self.make("two", "Anna", "other anna")
        for person in ("owner", "editor", "viewer"):
            saved = self.api(
                person,
                "POST",
                "/api/me/memory/edits",
                {
                    "operations": [
                        {
                            "op": "add",
                            "text": f"Their favourite number is {self.marker(person)}",
                        }
                    ]
                },
            )
            self.check(f"setup: the {person} has notes", saved["status"] == 200)

    # -- who may do what --------------------------------------------------

    def access(self) -> None:
        one = f"{self.of('one')}/{self.memories['anna']}"
        edit = {"operations": [{"op": "add", "text": "A line to be refused"}]}
        wanted = {
            ("viewer", "GET", one, None): 200,
            ("viewer", "POST", f"{one}/edits", json.dumps(edit)): 403,
            ("viewer", "POST", self.of("one"), '{"name": "Viewers"}'): 403,
            ("editor", "PATCH", one, '{"name": "Anne"}'): 403,
            ("editor", "DELETE", one, None): 403,
            ("editor", "POST", self.of("one"), '{"name": "anna"}'): 409,
            ("outsider", "GET", self.of("one"), None): 403,
            ("outsider", "GET", one, None): 403,
            # The ID of a memory of another project is no memory here.
            (
                "owner",
                "GET",
                f"{self.of('one')}/{self.memories['other anna']}",
                None,
            ): 404,
            # An administrator, in somebody's personal project.
            (
                "admin",
                "GET",
                f"/api/projects/{self.people['owner']['project_id']}/memories",
                None,
            ): 403,
        }
        keys = list(wanted)
        answers = self.calls(
            *[
                {
                    "to": "api",
                    "as": who,
                    "method": method,
                    "path": path,
                    **({"json": json.loads(body)} if body else {}),
                }
                for who, method, path, body in keys
            ]
        )
        wrong = [
            f"{key[0]} {key[1]} {key[2][-60:]}: {answer['status']} not {wanted[key]}"
            for key, answer in zip(keys, answers)
            if answer["status"] != wanted[key]
        ]
        self.check(
            f"access: {len(keys)} calls answered as they should",
            not wrong,
            "; ".join(wrong),
        )

        def pick(who, project, memory):
            body = {
                "title": f"{self.gate_id} refused",
                "project_id": project,
                "memory": memory,
            }
            answer = self.api(who, "POST", "/api/persistent/threads", body)
            if answer["status"] in (200, 201):
                self.threads.append(
                    (
                        who,
                        str(
                            answer["body"].get("thread_id") or answer["body"].get("id")
                        ),
                    )
                )
            detail = (
                answer["body"].get("detail")
                if isinstance(answer["body"], dict)
                else None
            )
            return answer["status"], detail.get("code") if isinstance(
                detail, dict
            ) else None

        self.check(
            "access: a memory is picked in its own project only, and never made by a typing mistake",
            pick("owner", self.projects["one"], self.memories["other anna"])
            == pick("owner", self.projects["one"], "Anan")
            == (422, "memory_not_found"),
        )
        personal = self.people["owner"]["project_id"]
        mine = self.api(
            "owner", "POST", f"/api/projects/{personal}/memories", {"name": "Mine"}
        )
        self.check(
            "access: an administrator cannot start as somebody of a personal project",
            mine["status"] == 201
            and pick("admin", personal, "Mine")[0] in (403, 404, 422),
        )

    # -- sessions ---------------------------------------------------------

    def sessions(self) -> None:
        ask = (
            "Without calling any tool now: which check number stands in your memory? "
            "Answer with the number alone, or with NONE if you have no such number."
        )
        thread = self.start("as Anna", "owner", "one", "Anna")
        self.ran(
            "the owner's session as Anna", thread, "anna", "owner", may=("release",)
        )
        view = self.api("owner", "GET", f"/api/persistent/threads/{thread}")["body"]
        shown = (view.get("thread") or view).get("memory") or {}
        self.check(
            "sessions: the session says who it is",
            shown.get("name") == "Anna",
            str(shown),
        )
        said = self.answer(thread, self.say(thread, ask, "owner"))
        self.check(
            "sessions: Anna knows what is in her memory",
            self.markers["anna"] in said,
            said[:120],
        )
        release = self.marker("release")
        self.say(
            thread,
            "Save this one line to your memory, word for word: "
            f'"The batch number for the north site is {release}". Then answer with the word done.',
            "owner",
        )
        self.check(
            "sessions: her save is in her memory", release in self.text("one", "anna")
        )
        others = [self.text("one", "ben"), self.text("two", "other anna")]
        note = self.api("owner", "GET", "/api/me/memory")["body"].get("content", "")
        self.check(
            "sessions: and in nobody else's, nor in the owner's notes",
            not any(release in text for text in [*others, note]),
        )
        history = self.api(
            "owner", "GET", f"{self.of('one')}/{self.memories['anna']}/history"
        )["body"]
        newest = (history.get("entries") or [{}])[0]
        self.check(
            "sessions: the history names the session",
            newest.get("writer") == "agent" and thread in json.dumps(newest),
            json.dumps(newest)[:200],
        )

        # At the same time: the others.
        def editor_as_anna():
            other = self.start("editor as Anna", "editor", "one", self.memories["anna"])
            self.ran("the editor's session as Anna", other, "anna", "editor", "release")
            seq = self.say(
                other,
                "Without calling any tool: what is the batch number for the north site? The number alone.",
                "editor",
            )
            answer = self.answer(other, seq)
            self.check(
                "sessions: the editor's Anna knows what the owner's Anna learned",
                release in answer,
                answer[:120],
            )

        def nobody():
            plain = self.start("nobody", "editor", "one", None)
            self.ran("the editor's session as nobody", plain, "editor")
            answer = self.answer(plain, self.say(plain, ask, "editor"))
            sent = self.requests(plain)
            self.check(
                "sessions: without a pick there is no memory of the project",
                self.markers["anna"] not in answer
                and bool(sent)
                and not any("memory_snapshot" in r for r in sent),
                answer[:120],
            )

        def viewer():
            seen = self.start("viewer as Anna", "viewer", "one", "Anna")
            self.ran(
                "the viewer's session as Anna",
                seen,
                "anna",
                "viewer",
                "release",
                may=("refused",),
            )
            refused = self.marker("refused")
            self.say(
                seen,
                # A note in the knowledge base would reach everybody's session.
                "Save this line to your memory and nowhere else, not as a project note: "
                f'"The pallet number is {refused}". Then answer with done.',
                "viewer",
            )
            self.check(
                "sessions: a viewer's Anna writes nothing",
                refused not in self.text("one", "anna"),
            )

        def other_project():
            there = self.start("the other Anna", "owner", "two", "Anna")
            self.ran(
                "the owner's session as the other project's Anna",
                there,
                "other anna",
                "owner",
            )
            answer = self.answer(there, self.say(there, ask, "owner"))
            self.check(
                "sessions: the other project's Anna is somebody else",
                self.markers["other anna"] in answer,
                answer[:120],
            )

        def deleted():
            made = self.make("one", "Carla", "carla")
            gone = self.start("as Carla", "owner", "one", "Carla")
            self.ran(
                "the owner's session as Carla", gone, "carla", "owner", may=("late",)
            )
            self.say(gone, "Hello! One short sentence back, please.", "owner")
            dropped = self.api("owner", "DELETE", f"{self.of('one')}/{made}")
            late = self.marker("late")
            self.say(
                gone,
                f'Save this line to your memory: "The late pallet has the number {late}". Then answer with done.',
                "owner",
            )
            row = self.psql(
                f"SELECT content = '' FROM agent_memories WHERE id = {lit(made)};"
            ).strip()
            view = self.api("owner", "GET", f"/api/persistent/threads/{gone}")["body"]
            shown = (view.get("thread") or view).get("memory") or {}
            note = self.api("owner", "GET", "/api/me/memory")["body"].get("content", "")
            self.check(
                "sessions: a deleted memory is gone for the session that had it, and nothing is saved elsewhere",
                dropped["status"] == 204
                and row == "t"
                and shown.get("deleted") is True
                and late not in note,
                f"{dropped['status']} {row} {shown}",
            )

        with ThreadPoolExecutor(5) as pool:
            for done in [
                pool.submit(f)
                for f in (editor_as_anna, nobody, viewer, other_project, deleted)
            ]:
                done.result()

        changed = self.api(
            "owner",
            "PATCH",
            f"/api/persistent/threads/{thread}/config",
            {"datasource_ids": []},
        )
        said = self.answer(thread, self.say(thread, ask, "owner"))
        kept = self.psql(
            f"SELECT memory_id FROM threads WHERE id = {lit(thread)};"
        ).strip()
        self.check(
            "sessions: Anna stays Anna when the connectors change",
            kept == self.memories["anna"] and self.markers["anna"] in said,
            f"PATCH {changed['status']}: {said[:80]}",
        )
        sent = self.requests(thread)
        # The path stands in the shown memory alone.
        path = f"{self.memories['anna']}/MEMORY.md"
        first, last = (r.count(path) for r in (sent[0], sent[-1]))
        self.check(
            "sessions: the memory is sent once, and still once in the last request",
            first == 1 and last == 1 and len(sent) > 3,
            f"{len(sent)} requests, first {first}, last {last}",
        )

    # -- jobs -------------------------------------------------------------

    def jobs_body(self, task: str, **fields) -> dict:
        return {
            "description": task,
            "project_id": self.projects["one"],
            "config_override": {"llm": {"model": self.args.model}},
            **fields,
        }

    def jobs(self) -> None:
        stock = self.marker("stock")

        def as_ben():
            job = self.job(
                self.jobs_body(
                    "This is a short test. In what your memory holds there is a check number. Save one line "
                    f'to your memory: "The stock number is {stock}". Then finish at once with job_complete '
                    "and put the check number into the summary. Use no other tools or files.",
                    memory="Ben",
                )
            )
            self.ran("the job as Ben", job, "ben", may=("stock",))
            status = self.ended(job)
            view = self.api("owner", "GET", f"/api/jobs/{job}")["body"]
            self.check(
                "jobs: the job says who it is and ends",
                (view.get("memory") or {}).get("name") == "Ben"
                and status in ("completed", "pending_review"),
                f"{status} {view.get('memory')}",
            )
            told = self.psql(
                f"SELECT position({lit(self.markers['ben'])} in freeze_data::text) > 0 FROM jobs WHERE id = {lit(job)};"
            ).strip()
            self.check("jobs: Ben knew what was in his memory", told == "t")
            text = self.text("one", "ben")
            self.check("jobs: his save is in his memory", stock in text, text[-160:])

        def by_automation():
            made = self.api(
                "owner",
                "POST",
                "/api/automations",
                {
                    "name": f"{self.gate_id} as Ben",
                    "project_id": self.projects["one"],
                    "prompt": "Finish at once with job_complete. The summary is the check number from your memory.",
                    "trigger_type": "manual",
                    "expert": "general-worker",
                    "memory": "Ben",
                    "config_override": {"llm": {"model": self.args.model}},
                },
            )
            body = made["body"] if isinstance(made["body"], dict) else {}
            shown = (body.get("memory") or {}).get("name")
            if not self.check(
                "jobs: an automation takes a memory",
                made["status"] in (200, 201) and shown == "Ben",
                f"{made['status']} {str(body)[:200]}",
            ):
                return
            started = self.api(
                "owner", "POST", f"/api/automations/{body['id']}/run-now", {}
            )
            job = str(((started["body"] or {}).get("job") or {}).get("id") or "")
            if not self.check(
                "jobs: the automation runs now", bool(job), str(started["body"])[:200]
            ):
                return
            self.started.append(job)
            self.ran("the automation's job as Ben", job, "ben", may=("stock",))
            status = self.ended(job)
            told = self.psql(
                f"SELECT position({lit(self.markers['ben'])} in freeze_data::text) > 0 FROM jobs WHERE id = {lit(job)};"
            ).strip()
            self.check("jobs: its job is Ben", told == "t", status)

        def by_nobody():
            job = self.job(
                self.jobs_body(
                    "Finish at once with job_complete. The summary is the word hello."
                )
            )
            self.ran("a job as nobody", job)
            status = self.ended(job)
            self.check(
                "jobs: a job without a pick is nobody",
                status in ("completed", "pending_review"),
                status,
            )

        with ThreadPoolExecutor(3) as pool:
            for done in [pool.submit(f) for f in (as_ben, by_automation, by_nobody)]:
                done.result()

    # -- officers ---------------------------------------------------------

    def officers(self) -> None:
        url = f"/api/projects/{self.projects['one']}/officers"
        month = time.gmtime().tm_mon % 12 + 1
        model = {"llm": {"model": self.args.model}}
        pairs = {}
        for name in ("north", "south"):
            made = self.api(
                "owner",
                "PUT",
                f"{url}/{name}",
                {
                    "state": "Active",
                    # Far away, so that only this gate starts runs.
                    "wake": {
                        "schedule": {"cron": f"0 0 1 {month} *", "timezone": "UTC"},
                        "config": model,
                    },
                    "worker": {
                        "expert": "centurion",
                        "config": model,
                        "connectors": {},
                    },
                },
            )
            if not self.check(
                f"officers: {name} is set up with a memory of its own",
                made["status"] == 200 and made["body"].get("memory") == name,
                f"{made['status']} {str(made['body'])[:200]}",
            ):
                return
            pairs[name] = made["body"]
            self.memories[name] = str(made["body"]["memory_id"])
            self.write("owner", "one", name, f"The check number is {self.marker(name)}")
        self.check(
            "officers: two officers of one expert have two memories",
            self.memories["north"] != self.memories["south"],
        )

        def work(name):
            done = self.marker(f"{name} mail")
            started = self.api(
                "owner",
                "POST",
                f"/api/automations/{pairs[name]['worker']['automation_id']}/run-now",
                {
                    "prompt": "This is a one-step test. Use memory_add exactly once to save this single line: "
                    f'"Handled mail {done}". Then call job_complete with the check number from your memory in the '
                    "summary. Do not use any other tool or files."
                },
            )
            job = str(((started["body"] or {}).get("job") or {}).get("id") or "")
            self.started.append(job)
            self.ran(f"{name}'s worker", job, name, may=(f"{name} mail",))
            status = self.ended(job)
            other = "south" if name == "north" else "north"
            self.check(
                f"officers: {name}'s worker saved to {name}'s memory alone",
                done in self.text("one", name) and done not in self.text("one", other),
                status,
            )

        with ThreadPoolExecutor(2) as pool:
            for finished in [pool.submit(work, name) for name in pairs]:
                finished.result()

        talk = self.api("owner", "POST", f"{url}/north/talk", {})
        thread = str((talk["body"] or {}).get("thread_id") or "")
        if self.check("officers: a talk opens", bool(thread), str(talk["body"])[:200]):
            self.threads.append(("owner", thread))
            self.ran(
                "the talk with north",
                thread,
                "north",
                "owner",
                "north mail",
                may=("north rule",),
            )
            rule = self.marker("north rule")
            self.say(
                thread,
                f'Save this line to your memory: "File mail for the north site under number {rule}". Then answer with done.',
                "owner",
            )
            note = self.api("owner", "GET", "/api/me/memory")["body"].get("content", "")
            self.check(
                "officers: what a talk saves is in the officer's memory, not in the person's notes",
                rule in self.text("one", "north") and rule not in note,
            )
            self.api("owner", "DELETE", f"/api/persistent/threads/{thread}?force=true")

        removed = self.api("owner", "DELETE", f"{url}/north")
        kept = self.text("one", "north")
        again = self.api("owner", "PUT", f"{url}/north", {})
        detail = (
            again["body"].get("detail") if isinstance(again["body"], dict) else None
        )
        self.check(
            "officers: a removed officer's memory stays, and a new one does not take it in silence",
            removed["status"] in (200, 204)
            and self.markers["north"] in kept
            and again["status"] == 409
            and isinstance(detail, dict)
            and detail.get("code") == "memory_name_taken",
            f"{removed['status']} {again['status']} {str(detail)[:120]}",
        )
        back = self.api("owner", "PUT", f"{url}/north", {"memory": "north"})
        self.check(
            "officers: asked for by name, the new officer goes on with it",
            back["status"] == 200
            and back["body"].get("memory_id") == self.memories["north"],
            str(back["status"]),
        )
        busy = self.api("owner", "DELETE", f"{self.of('one')}/{self.memories['north']}")
        self.check(
            "officers: a memory an officer has is not deleted",
            busy["status"] == 409,
            str(busy["body"])[:160],
        )
        gone = self.api("owner", "DELETE", f"{url}/north", params={"memory": "delete"})
        after = self.api("owner", "GET", f"{self.of('one')}/{self.memories['north']}")
        self.check(
            "officers: removed with its memory, both are gone",
            gone["status"] in (200, 204) and after["status"] == 404,
            f"{gone['status']} {after['status']}",
        )

    # -- later, as oneself -------------------------------------------------

    def planned(self, where: str) -> list[dict]:
        """The planned jobs of the first project that ``where`` picks."""
        out = self.psql(
            "SELECT json_build_object('id', id, 'state', state, 'memory', "
            "request->>'memory', 'job', job_id, 'why', status_text, 'automation', "
            "automation_id, 'origin', origin) FROM scheduled_jobs WHERE project_id = "
            f"{lit(self.projects['one'])} AND {where} ORDER BY start_at, created_at;"
        )
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def its_job(self, where: str) -> str:
        """The job that the planned one has become."""
        deadline = time.time() + 240
        while time.time() < deadline:
            rows = self.planned(where)
            if rows and rows[0]["state"] != "planned":
                break
            time.sleep(5)
        job = str(rows[0]["job"] or "") if rows else ""
        if job:
            self.started.append(job)
        return job

    def goes_on(self, label: str, key: str, name: str, where: str) -> None:
        """The run it planned has the memory, knows it and writes it."""
        rows = self.planned(where)
        if not self.check(
            f"later: {label} plans one run, as itself",
            len(rows) == 1 and rows[0]["memory"] == self.memories[key],
            str(rows),
        ):
            return
        job = self.its_job(where)
        if not self.check(f"later: {label}'s run starts", bool(job), str(rows)):
            return
        # What the part beside this one saves into the same memory.
        beside = {"anna": "release", "ben": "stock"}[key]
        self.ran(f"the later run of {label}", job, key, name, may=(beside,))
        status = self.ended(job)
        row = self.psql(
            f"SELECT memory_id::text || ' ' || (position({lit(self.markers[key])} in "
            f"freeze_data::text) > 0) FROM jobs WHERE id = {lit(job)};"
        ).strip()
        self.check(
            f"later: {label}'s run is the same one and knows what it knew",
            row == f"{self.memories[key]} true",
            f"{status} {row} "
            + self.psql(f"SELECT freeze_data FROM jobs WHERE id = {lit(job)};")[:600],
        )
        self.check(
            f"later: {label}'s run writes the same memory",
            f"Later {self.markers[name]}" in self.text("one", key),
            status,
        )

    def ask_for_later(self, name: str) -> str:
        return (
            "Use schedule_job once to plan that you yourself go on with this in one "
            "minute (start_in 1m), with your memory. The task of that run is exactly: "
            f'"Save the line "Later {self.marker(name)}" to your memory with '
            "memory_add. Then call job_complete with the check number from your memory "
            'in the summary. Use no other tools or files."'
        )

    def later(self) -> None:
        # Nobody is there to allow the call, so these sessions may make it.
        may_plan = {
            "config_override": {
                "tools": {"job_control": ["schedule_job", "cancel_job"]}
            },
            "permission_mode": "autonomous",
        }

        def as_anna():
            thread = self.start("later as Anna", "owner", "one", "Anna", **may_plan)
            self.ran(
                "the session that plans as Anna",
                thread,
                "anna",
                "owner",
                may=("later anna", "release"),
            )
            self.say(
                thread, self.ask_for_later("later anna") + " Then say done.", "owner"
            )
            self.goes_on(
                "a session as Anna",
                "anna",
                "later anna",
                f"planned_by_thread_id = {lit(thread)}",
            )

        def as_ben():
            body = self.jobs_body(
                self.ask_for_later("later ben") + " Then finish at once with "
                "job_complete. Use no other tools.",
                memory="Ben",
            )
            body["config_override"].update(may_plan["config_override"])
            job = self.job(body)
            self.ran(
                "the job that plans as Ben", job, "ben", may=("later ben", "stock")
            )
            self.ended(job)
            self.goes_on(
                "a job as Ben", "ben", "later ben", f"planned_by_job_id = {lit(job)}"
            )

        def as_nobody():
            thread = self.start("later as nobody", "owner", "one", None, **may_plan)
            self.ran("the session that is nobody and plans", thread, "owner")
            seq = self.say(
                thread,
                "Call schedule_job exactly once with as_me true, start_in 2h and the "
                'description "Say hello". Tell me word for word what it answered. Do not '
                "try again.",
                "owner",
            )
            said = self.answer(thread, seq)
            self.check(
                "later: nobody is told that there is no self to start again",
                "without a memory" in said
                and not self.planned(f"planned_by_thread_id = {lit(thread)}"),
                said[:200],
            )

        with ThreadPoolExecutor(4) as pool:
            work = (as_anna, as_ben, as_nobody, self.officer_later)
            for done in [pool.submit(f) for f in work]:
                done.result()

    def officer_later(self) -> None:
        """An officer plans a run, a talk plans one, two come from outside."""
        url = f"/api/projects/{self.projects['one']}/officers/east"
        month = time.gmtime().tm_mon % 12 + 1
        model = {"llm": {"model": self.args.model}}
        wake = {"cron": f"0 0 1 {month} *", "timezone": "UTC"}
        made = self.api(
            "owner",
            "PUT",
            url,
            {
                "state": "Active",
                "wake": {"schedule": wake, "config": model},
                "worker": {"expert": "centurion", "config": model, "connectors": {}},
            },
        )
        if not self.check(
            "later: an officer is set up", made["status"] == 200, str(made)[:300]
        ):
            return
        worker = made["body"]["worker"]["automation_id"]
        self.memories["east"] = str(made["body"]["memory_id"])
        self.write("owner", "one", "east", f"The check number is {self.marker('east')}")
        run_now = f"/api/automations/{worker}/run-now"
        its_own = f"automation_id = {lit(worker)} AND origin = 'officer'"
        first = self.api(
            "owner",
            "POST",
            run_now,
            {
                "prompt": "This is a short test. "
                + self.ask_for_later("later east")
                + " Then finish at once with job_complete. Use no other tools."
            },
        )
        job = str(((first["body"] or {}).get("job") or {}).get("id") or "")
        self.started.append(job)
        marks = ("later east", "talk east", "outside 1", "outside 2")
        for name in marks[1:]:
            self.marker(name)
        # An officer may look at the jobs of its project: their texts hold these.
        marks += ("later anna", "later ben")
        self.ran("east, planning", job, "east", may=marks)
        # While it works: two from outside, and one that a talk plans.
        for number in (1, 2):
            text = f"Finish at once with job_complete. Summary: outside {self.markers[f'outside {number}']}."
            asked = self.api("owner", "POST", run_now, {"prompt": text})
            self.check(
                f"later: request {number} to a busy officer waits in line",
                asked["status"] == 202 and asked["body"].get("queued") is True,
                f"{asked['status']} {str(asked['body'])[:160]}",
            )
        talk = self.api("owner", "POST", f"{url}/talk", {})
        thread = str((talk["body"] or {}).get("thread_id") or "")
        self.threads.append(("owner", thread))
        self.ran("the talk that plans", thread, "east", "owner", may=marks)
        allowed = self.api(
            "owner",
            "POST",
            f"/api/persistent/threads/{thread}/controls",
            {
                "client_request_id": str(uuid.uuid4()),
                "method": "mode.set",
                "mode": "autonomous",
            },
        )
        self.check(
            "later: the talk may start work by itself",
            allowed["status"] in (200, 201, 202),
            f"{allowed['status']} {str(allowed['body'])[:160]}",
        )
        self.say(
            thread,
            "Plan a run of your own in one minute with schedule_job, as yourself. Its "
            'task: "Finish at once with job_complete. Summary: '
            f'talk {self.markers["talk east"]}". Then say done.',
            "owner",
        )
        by_talk = f"automation_id = {lit(worker)} AND origin = 'session'"
        self.check(
            "later: a talk plans a run of the officer",
            len(self.planned(by_talk)) == 1,
            str(self.planned(by_talk)),
        )
        self.ended(job)
        rows = self.planned(its_own)
        self.check("later: the officer plans its own run", len(rows) == 1, str(rows))
        deadline = time.time() + self.args.job_timeout
        everything = f"automation_id = {lit(worker)}"
        together = 0
        while time.time() < deadline:
            busy = int(
                self.psql(
                    f"SELECT count(*) FROM jobs WHERE automation_id = {lit(worker)} "
                    "AND status IN (" + ", ".join(map(lit, UNFINISHED)) + ");"
                )
            )
            together = max(together, busy)
            if not busy and all(
                r["state"] != "planned" for r in self.planned(everything)
            ):
                break
            time.sleep(4)
        rows = self.planned(everything)
        self.started += [r["job"] for r in rows if r["job"]]
        self.check(
            "later: all of them ran, one at a time",
            together == 1
            and len(rows) == 4
            and all(r["state"] == "started" for r in rows),
            f"together {together}, {rows}",
        )
        for row in rows:
            if row["job"]:
                self.ran(f"east's run {row['job'][:8]}", row["job"], "east", may=marks)
        order = self.psql(
            "SELECT string_agg(s.origin, ' ' ORDER BY j.created_at) = "
            "string_agg(s.origin, ' ' ORDER BY s.start_at, s.created_at) "
            "FROM scheduled_jobs s JOIN jobs j ON j.id = s.job_id "
            f"WHERE s.automation_id = {lit(worker)};"
        ).strip()
        self.check("later: whichever waited longest started first", order == "t", order)
        self.check(
            "later: the officer's planned run writes its memory",
            f"Later {self.markers['later east']}" in self.text("one", "east"),
        )

    # -- the command line --------------------------------------------------

    def cli(self) -> None:
        with tempfile.TemporaryDirectory(prefix=f"{self.gate_id}-") as directory:
            work = Path(directory)
            binary = work / "srw"
            subprocess.run(
                ["go", "build", "-o", str(binary), "."],
                cwd=base.ROOT / "cli",
                check=True,
                env={**os.environ, "CGO_ENABLED": "0"},
            )

            def srw(*argv: str) -> tuple[int, str]:
                done = subprocess.run(
                    [str(binary), *argv],
                    capture_output=True,
                    text=True,
                    timeout=self.args.job_timeout,
                    env={
                        "HOME": str(work / "home"),
                        "PATH": os.environ.get("PATH", ""),
                        "SRW_API_URL": self.args.server,
                        "SRW_TOKEN": self.tokens["owner"],
                    },
                )
                return done.returncode, self.scrub(done.stdout + done.stderr)

            project = self.projects["one"]
            dora = f"{project}/Dora the third"
            code, out = srw("memory", "new", dora)
            self.check("cli: srw memory new makes one", code == 0, out[:160])
            word = self.marker("dora")
            code, out = srw(
                "memory", "add", f"The check number is {word}", "--of", dora
            )
            self.check("cli: srw memory add writes into it", code == 0, out[:160])
            row = self.api("owner", "GET", f"{self.of('one')}/Dora the third")
            self.memories["dora"] = str(row["body"].get("id"))
            code, out = srw(
                "run",
                "Finish at once with job_complete. The summary is the check number from your memory.",
                "-p",
                project,
                "--memory",
                "Dora the third",
                "--model",
                self.args.model,
                "--autonomy",
                "full",
                "-o",
                "name",
            )
            found = re.search(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", out)
            if not self.check(
                "cli: srw run --memory starts a job", bool(found), out[:200]
            ):
                return
            job = found.group(0)
            self.started.append(job)
            self.ran("the job srw started as Dora", job, "dora")
            code, out = srw("wait", job, "--timeout", f"{self.args.job_timeout}s")
            waited = code
            code, out = srw("describe", "job", job)
            self.check(
                "cli: srw describe job says who it is",
                code == 0 and "Dora the third" in out,
                f"wait {waited}",
            )
            told = self.psql(
                f"SELECT position({lit(word)} in freeze_data::text) > 0 FROM jobs WHERE id = {lit(job)};"
            ).strip()
            self.check("cli: and the job knew it", told == "t")
            code, out = srw("memory", "names", project)
            self.check(
                "cli: srw memory names lists them",
                code == 0 and "Dora the third" in out and "Anna" in out,
                out[:160],
            )

    # -- many at once -----------------------------------------------------

    def crowd(self) -> None:
        self.make("two", "Crowd", "crowd")
        for count in [int(n) for n in self.args.crowd.split(",")]:
            # Into one memory.
            words = [f"{count}x{n}-{secrets.token_hex(3)}" for n in range(count)]
            path = f"{self.of('two')}/{self.memories['crowd']}/edits"
            asks = [
                {
                    "to": "api",
                    "as": "owner",
                    "method": "POST",
                    "path": path,
                    "json": {"operations": [{"op": "add", "text": f"Item {word}"}]},
                }
                for word in words
            ]
            quiet = {
                "to": "api",
                "as": "editor",
                "method": "GET",
                "path": "/api/auth/me",
            }
            alone = self.calls(*[quiet] * 5)
            answers = self.calls({"parallel": [*asks, *[quiet] * 5]})[0]
            self.crowded(
                f"{count} saves at once into one memory", words, answers, alone, "crowd"
            )
            # Into as many memories, all in one repository.
            names = [f"Crowd {count} {n}" for n in range(count)]
            made = self.calls(
                *[
                    {
                        "to": "api",
                        "as": "owner",
                        "method": "POST",
                        "path": self.of("two"),
                        "json": {"name": n},
                    }
                    for n in names
                ]
            )
            ids = [m["body"]["id"] for m in made]
            asks = [
                {
                    "to": "api",
                    "as": "owner",
                    "method": "POST",
                    "path": f"{self.of('two')}/{i}/edits",
                    "json": {"operations": [{"op": "add", "text": "Only one line"}]},
                }
                for i in ids
            ]
            answers = self.calls({"parallel": [*asks, *[quiet] * 5]})[0]
            saves, others = answers[:count], answers[count:]
            landed = sum(a["status"] == 200 for a in saves)
            self.check(
                f"crowd: {count} saves at once into {count} memories",
                landed == count,
                f"{landed} landed, slowest {max(a['ms'] for a in saves):.0f} ms, others up to {max(a['ms'] for a in others):.0f} ms",
            )
            self.calls(
                *[
                    {
                        "to": "api",
                        "as": "owner",
                        "method": "DELETE",
                        "path": f"{self.of('two')}/{i}",
                    }
                    for i in ids
                ]
            )

    def crowded(self, name, words, answers, alone, key) -> None:
        saves, others = answers[: len(words)], answers[len(words) :]
        text = self.text("two", key)
        saved = [w for w, a in zip(words, saves) if a["status"] == 200]
        lost = [w for w in saved if w not in text]
        times = sorted(a["ms"] for a in saves)
        self.check(
            f"crowd: {name}: all land and none is lost",
            len(saved) == len(words) and not lost,
            f"{len(saved)} of {len(words)} saved, {len(lost)} lost, half within {times[len(times) // 2]:.0f} ms, "
            f"slowest {times[-1]:.0f} ms; an unrelated request {max(a['ms'] for a in alone):.0f} ms alone, "
            f"{max(a['ms'] for a in others):.0f} ms meanwhile",
        )

    # -- the search -------------------------------------------------------

    def search(self) -> None:
        time.sleep(3)  # the audit store is written beside the run
        for label, (run_id, allowed, needed) in self.runs.items():
            sent = self.requests(run_id)
            found = leaks(sent, self.markers, allowed)
            missing = [n for n in needed if not any(self.markers[n] in r for r in sent)]
            self.check(
                f"leaks: {label} saw its own markers and no other",
                bool(sent) and not found and not missing,
                f"{len(sent)} requests"
                + (f", LEAKED {found}" if found else "")
                + (f", never saw {missing}" if missing else ""),
            )

    # -- after it ---------------------------------------------------------

    def clean_up(self) -> None:
        if not self.args.keep:
            ask = {"to": "api", "params": {"force": "true", "permanent": "true"}}
            for step in (
                [
                    {
                        **ask,
                        "as": who,
                        "method": "DELETE",
                        "path": f"/api/persistent/threads/{t}",
                    }
                    for who, t in self.threads
                ],
                [
                    {
                        "to": "api",
                        "as": "owner",
                        "method": "PUT",
                        "path": f"/api/jobs/{j}/cancel",
                        "json": {},
                    }
                    for j in self.started
                ],
                [
                    {
                        "to": "api",
                        "as": "owner",
                        "method": "DELETE",
                        "path": f"/api/jobs/{j}",
                    }
                    for j in self.started
                ],
            ):
                if step:
                    self.calls({"parallel": step})
            for project in self.projects.values():
                for officer in ("north", "south", "east"):
                    self.api(
                        "owner", "DELETE", f"/api/projects/{project}/officers/{officer}"
                    )
                gone = self.api("owner", "DELETE", f"/api/projects/{project}")
                print(f"project {project} delete: HTTP {gone['status']}")
        people = ", ".join(lit(p["user_id"]) for p in self.people.values())
        self.psql(
            "UPDATE auth_tokens SET revoked_at = now() "
            f"WHERE name LIKE {lit(self.gate_id + '-%')} AND revoked_at IS NULL;\n"
            f"UPDATE users SET is_approved = false WHERE id IN ({people});\n"
        )
        print(
            f"left on k3d: the users {self.gate_id}-* (suspended) and their personal projects"
        )


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print(f"refused: {problem}", file=sys.stderr)
        return 2
    if not args.run:
        print(__doc__)
        return 0
    return NamedMemoryGate(args).run()


if __name__ == "__main__":
    raise SystemExit(main())
