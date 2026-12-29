"""What the local k3d gates for live jobs have in common.

``k3d-live-mcp-gate.py`` and ``k3d-browser-talk-gate.py`` both make a line and a
live automation of their own, talk, look at the job behind the talk and delete
everything again. Here is the part that is the same for both: the boundary
(only the context k3d-srw and the namespace srw), sign-in, the API, reads from
the databases, waits that notice a job which cannot go on, and the cleanup by
gate id. It needs nothing but Python, so that a gate also runs where SRW's own
dependencies are missing.

A gate loads it by path, as the gates load ``k3d_gate_oauth.py``: a gate is run
as a script and imported by its tests, so this directory is not always on the
import path.
"""

from __future__ import annotations

import argparse
import asyncio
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
from collections.abc import Awaitable, Callable, Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

CONTEXT = "k3d-srw"
NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
BASE_URL = "https://localhost"
#: The chat model of the job behind a talk, when none is named.
DEFAULT_MODEL = "claude-haiku-5-5"
#: Where ``kubectl exec`` finds the orchestrator.
ORCHESTRATOR = ("deploy/srw-orchestrator", "-c", "orchestrator")
JOB_ENDED_WELL = ("completed", "pending_review")
JOB_ENDED = (*JOB_ENDED_WELL, "failed", "cancelled")
#: A job that waits for its review cannot be deleted.
JOB_DELETABLE = ("completed", "failed", "cancelled")

MODEL_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/:-]{0,99}$")
LABEL = re.compile(r"^[A-Za-z0-9._-]{1,40}$")
ADVERTISE_HOST_HELP = (
    "a private IPv4 address of this machine that the drivers' pods may reach. The "
    "installation refuses them its cluster and node ranges "
    "(connectors.servicePods.clusterCidrs and refusedCidrs), with k3d usually "
    "10.42.0.0/16, 10.43.0.0/16 and Docker's 172.16.0.0/12: take an address "
    "outside those, such as this machine's in the local network"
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
# The boundary
# ---------------------------------------------------------------------------


def add_arguments(p: argparse.ArgumentParser, *, prefix: str) -> None:
    """The arguments every such gate has. ``prefix`` starts its gate ids."""
    p.set_defaults(prefix=prefix)
    p.add_argument("--context", default=CONTEXT)
    p.add_argument("--namespace", default=NAMESPACE)
    p.add_argument("--run", action="store_true", help="touch the cluster")
    p.add_argument("--confirm", default="", help=f"must be {LOCAL_CONFIRMATION}")
    p.add_argument("--model", default=DEFAULT_MODEL, help="the job's chat model")
    p.add_argument(
        "--only", default="", help="phases to run, comma-separated (default: all)"
    )
    p.add_argument("--answer-timeout", type=float, default=120.0)
    p.add_argument("--attach-timeout", type=float, default=240.0)
    p.add_argument("--finish-timeout", type=float, default=600.0)
    p.add_argument("--admin-user", default="test")
    p.add_argument("--admin-password", default="srw-k3d-dev-test")
    p.add_argument("--gate-id", default="")
    p.add_argument(
        "--sweep",
        action="store_true",
        help="only remove what the run named by --gate-id left behind",
    )


def private_address(value: str) -> bool:
    """An IPv4 address this machine may listen on without being public."""
    try:
        address = ipaddress.IPv4Address(value)
    except ValueError:
        return False
    return address.is_private and not (
        address.is_loopback or address.is_unspecified or address.is_link_local
    )


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    if args.context != CONTEXT or args.namespace != NAMESPACE:
        return f"only the context {CONTEXT} and the namespace {NAMESPACE} are allowed"
    if args.run != (args.confirm == LOCAL_CONFIRMATION):
        return f"--run needs --confirm {LOCAL_CONFIRMATION}, and only together"
    if args.gate_id and not re.fullmatch(rf"{args.prefix}-[0-9a-f]{{8}}", args.gate_id):
        return f"--gate-id looks like {args.prefix}-<8 hex digits>"
    if args.sweep and not (args.run and args.gate_id):
        return "--sweep removes things: it needs --run, --confirm and --gate-id"
    if not MODEL_ID.match(args.model):
        return "--model is not a model id"
    if min(args.answer_timeout, args.attach_timeout, args.finish_timeout) <= 0:
        return "the time limits are positive numbers of seconds"
    return None


def chosen(phases: Iterable[str], only: str) -> list[str]:
    """The phases to run, in the plan's order; ValueError for an unknown one."""
    phases = list(phases)
    names = [name.strip() for name in only.split(",") if name.strip()]
    unknown = sorted(set(names) - set(phases))
    if unknown:
        raise ValueError(f"unknown phase: {', '.join(unknown)}")
    return [name for name in phases if not names or name in names]


def refused_range(address: str, ranges: Iterable[str]) -> str | None:
    """The range of ``ranges`` that ``address`` lies in."""
    host = ipaddress.ip_address(address)
    for cidr in ranges:
        network = ipaddress.ip_network(cidr, strict=False)
        if host.version == network.version and host in network:
            return cidr
    return None


# ---------------------------------------------------------------------------
# Values and times
# ---------------------------------------------------------------------------


def new_words(count: int = 3) -> str:
    """Random words that stand in no prompt; three of them are guessed once in
    about 290,000 tries."""
    return " ".join(secrets.SystemRandom().sample(WORDS, count))


def holds(text: str, words: str) -> bool:
    """Whether ``text`` gives ``words``: in order, whatever the model put
    between them ("amber, falcon and coral")."""
    parts = (re.escape(word) for word in words.lower().split())
    return re.search(r"\b.*?\b".join(parts), text.lower(), re.DOTALL) is not None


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
    """Counts a line's ready pods, as the hand-over looks for one
    (orchestrator/services/live/pods.py)."""
    return (
        "SELECT count(*) FROM connector_driver_identities "
        f"WHERE connector_id = {sql_literal(connector_id)} AND revoked_at IS NULL "
        "AND removed_at IS NULL AND replaced_at IS NULL AND ready_at IS NOT NULL "
        "AND credential_generation IS NOT NULL AND image_digest IS NOT NULL;\n"
    )


#: The drivers' pods the installation counts against its cap
#: (connector_service_hosting).
DRIVER_PODS_SQL = (
    "SELECT count(*) FROM connector_driver_identities "
    "WHERE credential_generation IS NOT NULL AND removed_at IS NULL;\n"
)


def job_status_sql(job_id: str) -> str:
    return f"SELECT status FROM jobs WHERE id = {sql_literal(job_id)};\n"


def job_stuck_sql(job_id: str) -> str:
    """Why this job will not go on by itself soon: its chat model gives no
    answer (SRW then pauses it and tries again later and later), or it is over.
    No row for a job that works."""
    freeze = "coalesce(freeze_data, context->'last_freeze_data')"
    outage = f"status = 'paused' AND {freeze}->>'freeze_type' = 'llm_unavailable'"
    return (
        "SELECT json_build_object('model_down', "
        f"{outage}, 'reason', left(coalesce(CASE WHEN {outage} THEN "
        f"coalesce({freeze}->>'error_summary', {freeze}->>'reason') "
        "ELSE error_message END, 'no reason was recorded'), 400), "
        "'status', status) FROM jobs "
        f"WHERE id = {sql_literal(job_id)} AND "
        f"({outage} OR status IN ('failed', 'cancelled'));\n"
    )


#: Deleting a fixture through the API, by its kind in a gate's ``fixtures_sql``.
DELETE_PATHS = {
    "automation": "/api/automations/{}",
    "job": "/api/jobs/{}",
    "connector": "/api/datasources/{}",
    "model": "/api/admin/providers/models/{}",
    "endpoint": "/api/admin/providers/endpoints/{}",
    "token": "/api/api-keys/{}",
    "project": "/api/projects/{}",
}


#: How long the cleanup tries.
CLEANUP_S = 240


class JobStuck(RuntimeError):
    """The job behind a talk is over, or cannot go on."""


class ModelDown(JobStuck):
    """The chat model gives no answer, so every later talk would wait too."""


# ---------------------------------------------------------------------------
# The gate
# ---------------------------------------------------------------------------


class LiveGate:
    """One run. A gate adds its fixtures and phases (:meth:`setup`, one method
    per phase, :meth:`fixtures_sql`)."""

    #: Phase -> what it shows, in the order they run.
    phases: Mapping[str, str] = {}

    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.gate_id = args.gate_id or f"{args.prefix}-" + secrets.token_hex(4)
        self.kubectl = ("kubectl", "--context", CONTEXT, "--namespace", NAMESPACE)
        self.failed: list[str] = []
        self.jobs: list[str] = []
        self.started_at = time.time()
        #: What is never printed, however it gets into an error's text.
        self.keys: list[str] = []
        self._token = ""
        self._tls = ssl.create_default_context()
        self._tls.check_hostname = False
        self._tls.verify_mode = ssl.CERT_NONE

    # -- plumbing ----------------------------------------------------------

    def new_key(self, prefix: str) -> str:
        """A random key for this run, which no output shows."""
        self.keys.append(prefix + secrets.token_urlsafe(24))
        return self.keys[-1]

    def scrub(self, text: str) -> str:
        for secret in (*self.keys, self._token):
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
        # In a thread: the gate's own servers share this loop.
        return await asyncio.to_thread(self._psql, sql, audit=audit)

    def _in_a_pod(self, target: Sequence[str], program: str, *argv: str) -> str:
        """Run a Python program that only reads in a pod; what it printed."""
        done = subprocess.run(
            [*self.kubectl, "exec", *target, "--", "python", "-c", program, *argv],
            capture_output=True,
            text=True,
            timeout=60,
        )
        return done.stdout.strip() or done.stderr.strip()[-200:]

    def _login(self) -> str:
        script = Path(__file__).with_name("k3d_gate_oauth.py")
        spec = importlib.util.spec_from_file_location("k3d_gate_oauth", script)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module.access_token(
            self.args.admin_user, self.args.admin_password, kubectl=self.kubectl
        )

    def _call(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, Any]:
        """One request as the signed-in admin, or with ``headers`` as whoever
        they name (nobody, without an ``Authorization`` in them)."""
        for fresh in (False, True):
            if headers is None and (fresh or not self._token):
                self._token = self._login()
            sent = (
                {"Authorization": f"Bearer {self._token}"}
                if headers is None
                else dict(headers)
            )
            request = urllib.request.Request(
                BASE_URL + path,
                data=json.dumps(body).encode() if body is not None else None,
                method=method,
                headers={**sent, "Content-Type": "application/json"},
            )
            try:
                with urllib.request.urlopen(
                    request, context=self._tls, timeout=90
                ) as response:
                    raw, status = response.read(), response.status
            except urllib.error.HTTPError as error:
                raw, status = error.read(), error.code
            # A long run outlives its login.
            if status != 401 or fresh or headers is not None:
                break
        try:
            return status, json.loads(raw) if raw else None
        except ValueError:
            return status, raw.decode(errors="replace")[:300]

    async def call(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> tuple[int, Any]:
        if headers is None:
            return await asyncio.to_thread(self._call, method, path, body)
        return await asyncio.to_thread(self._call, method, path, body, headers=headers)

    async def create(self, what: str, path: str, body: Any) -> str:
        """Create one fixture; the run cannot go on without it."""
        status, row = await self.call("POST", path, body)
        if status not in (200, 201) or not isinstance(row, dict) or not row.get("id"):
            raise RuntimeError(f"creating {what} failed: HTTP {status} {row}")
        return str(row["id"])

    async def change(self, what: str, path: str, body: Any) -> None:
        status, row = await self.call("PATCH", path, body)
        if status != 200:
            raise RuntimeError(f"changing {what} failed: HTTP {status} {row}")

    async def own_user_id(self) -> str:
        status, me = await self.call("GET", "/api/auth/me")
        user_id = (me.get("user") or {}).get("id") if isinstance(me, dict) else None
        if not user_id:
            raise RuntimeError(f"the admin's own record was not read: HTTP {status}")
        return str(user_id)

    # -- what a pod reaches ------------------------------------------------

    def _setting(self, name: str) -> str:
        """One of the orchestrator's settings for its drivers' pods."""
        program = "import os, sys; print(os.environ.get(sys.argv[1], ''))"
        return self._in_a_pod(ORCHESTRATOR, program, f"CONNECTOR_SERVICE_{name}")

    def _refused_ranges(self) -> list[str]:
        """The ranges this installation refuses its drivers' pods."""
        text = self._setting("CLUSTER_CIDRS") + " " + self._setting("REFUSED_CIDRS")
        return [part for part in text.replace(",", " ").split() if "/" in part]

    async def check_driver_reach(self, address: str) -> None:
        """A driver's pod is refused some ranges whatever its project may
        reach. Its line would then only never get ready."""
        cidr = refused_range(address, await asyncio.to_thread(self._refused_ranges))
        if cidr:
            raise RuntimeError(
                f"--advertise-host {address}: this installation refuses its drivers' "
                f"pods {cidr}. It is {ADVERTISE_HOST_HELP}"
            )

    def _status_from_a_pod(
        self,
        url: str,
        target: Sequence[str] = ORCHESTRATOR,
    ) -> str:
        """The HTTP status ``url`` gives a POST from a pod, or its error."""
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
        return self._in_a_pod(target, program, url)

    # -- waiting -----------------------------------------------------------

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

    async def job_status(self, job_id: str) -> str:
        return await self.psql(job_status_sql(job_id))

    async def raise_if_stuck(self, job_id: str) -> None:
        """A job whose model is away is only paused, and every wait for it
        would run to its end and then say nothing about the cause."""
        row = await self.psql(job_stuck_sql(job_id))
        if not row:
            return
        found = json.loads(row)
        if found["model_down"]:
            raise ModelDown(
                f"the chat model {self.args.model} gives no answer, job {job_id} "
                f"waits for it: {found['reason']}. Name another one with --model"
            )
        raise JobStuck(f"job {job_id} is {found['status']}: {found['reason']}")

    async def unless_stuck(
        self, job_id: str, waiting: Awaitable[Any], every: float = 3.0
    ) -> Any:
        """``waiting``'s result; raises as soon as the job cannot go on."""
        task = asyncio.ensure_future(waiting)
        try:
            while True:
                done, _ = await asyncio.wait({task}, timeout=every)
                if done:
                    return task.result()
                await self.raise_if_stuck(job_id)
        finally:
            if not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    async def line_ready(self, connector_id: str, hint: str) -> None:
        """A new line's pod starts by itself; a talk before that is lost."""

        async def ready() -> bool:
            return await self.psql(line_ready_sql(connector_id)) != "0"

        if await self.poll(ready, self.args.attach_timeout, interval=2):
            return
        cap = await asyncio.to_thread(self._setting, "MAX_INSTALLATION")
        if cap.isdigit() and int(await self.psql(DRIVER_PODS_SQL)) >= int(cap):
            hint = (
                f"All {cap} places for drivers' pods are taken by other connectors "
                "(connectors.servicePods.maxInstallation)."
            )
        raise RuntimeError(
            f"the line's pod was not ready in {self.args.attach_timeout:.0f} s. {hint}"
        )

    async def job_ends(self, job_id: str) -> str:
        """The status the job ended with, or the one it still has."""

        async def ended() -> str | None:
            status = await self.job_status(job_id)
            if status == "paused":
                await self.raise_if_stuck(job_id)
            return status if status in JOB_ENDED else None

        return await self.poll(
            ended, self.args.finish_timeout, interval=3
        ) or await self.job_status(job_id)

    # -- the run -----------------------------------------------------------

    def headline(self) -> str:
        return f"gate {self.gate_id}: model {self.args.model}"

    def fixtures_sql(self) -> str:
        """Everything the run stored (kind, id), in the order to delete it."""
        raise NotImplementedError

    async def start(self) -> None:
        """Start the gate's own servers."""

    async def stop(self) -> None:
        """Stop them. Called once, also when :meth:`start` failed."""

    async def preflight(self) -> None:
        enabled = (await self.psql(ENABLED_MODELS_SQL)).splitlines()
        if self.args.model not in enabled:
            raise RuntimeError(
                f"--model {self.args.model} is not an enabled chat model of this "
                f"cluster. Enabled: {', '.join(enabled) or 'none'}"
            )

    async def setup(self) -> None:
        raise NotImplementedError

    def chosen_phases(self) -> list[str]:
        return chosen(self.phases, self.args.only)

    async def prepare(self, name: str) -> None:
        """What the phase ``name`` needs before it runs."""

    async def end_talks(self) -> None:
        """End the talks a broken phase left open, before the cleanup."""

    async def phase(self, name: str) -> None:
        """One phase. A failure in it does not stop the later ones, but a chat
        model that is away does: each of them would wait for it again."""
        print(f"{name}:")
        try:
            await self.prepare(name)
            await getattr(self, name.replace("-", "_"))()
        except ModelDown:
            raise
        except Exception as error:  # noqa: BLE001 - reported, then the next one
            self.check(
                f"{name} ran to its end", False, f"{type(error).__name__}: {error}"
            )

    async def leftovers(self) -> list[tuple[str, str]]:
        rows = (await self.psql(self.fixtures_sql())).splitlines()
        return [(kind, id_) for kind, id_ in (row.split("|") for row in rows)]

    async def cleanup(self) -> None:
        await self.end_talks()
        problems: dict[tuple[str, str], str] = {}
        accepted: set[tuple[str, str]] = set()

        async def nothing_left() -> bool:
            # Some things take a while: a cancelled job keeps its workspace for
            # about a minute, and a project goes in steps after its DELETE.
            # One that fails must not keep the others.
            for kind, id_ in await self.leftovers():
                if (kind, id_) in accepted:
                    continue
                problem = await self._delete(kind, id_)
                if problem:
                    problems[kind, id_] = problem
                else:
                    accepted.add((kind, id_))
            return not await self.leftovers()

        gone = await self.poll(nothing_left, CLEANUP_S, interval=5)
        left = await self.leftovers()
        for row in left:
            print(f"        {row}: {problems.get(row, 'its delete was accepted')}")
        self.check(
            "nothing of the run is left",
            gone,
            f"{left}; later: --gate-id {self.gate_id} --sweep",
        )

    async def _delete(self, kind: str, id_: str) -> str:
        """Delete one fixture; what stood in the way, or ""."""
        try:
            if kind == "job":
                await self._end_job(id_)
            status, row = await self.call("DELETE", DELETE_PATHS[kind].format(id_))
        except Exception as error:  # noqa: BLE001 - tried again
            return self.scrub(f"{type(error).__name__}: {error}")[:300]
        # While the orchestrator restarts, the Cockpit answers with a page, and
        # its 404 says nothing about the row.
        if status in (200, 202, 204) or (status == 404 and isinstance(row, dict)):
            return ""
        return self.scrub(f"HTTP {status} {row}")[:300]

    async def _end_job(self, job_id: str) -> None:
        if await self.job_status(job_id) in JOB_DELETABLE:
            return
        await self.call("PUT", f"/api/jobs/{job_id}/cancel")

        async def ended() -> bool:
            return await self.job_status(job_id) in JOB_DELETABLE

        await self.poll(ended, 180, interval=3)

    async def run(self) -> int:
        # Each check is printed when it is done, also into a file or a pipe.
        if hasattr(sys.stdout, "reconfigure"):
            sys.stdout.reconfigure(line_buffering=True)
        print(self.headline())
        try:
            if not self.args.sweep:
                await self.start()
                await self.preflight()
                await self.setup()
                for name in self.chosen_phases():
                    await self.phase(name)
        except Exception as error:  # noqa: BLE001 - reported, then cleaned up
            self.check("the run got through", False, f"{type(error).__name__}: {error}")
        finally:
            print("cleanup:")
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
                await self.stop()
        if self.failed:
            print(f"FAILED: {len(self.failed)} check(s): " + "; ".join(self.failed))
            return 1
        print("PASSED")
        return 0


def dry_run(title: str, phases: Mapping[str, str], only: str, example: str) -> None:
    """Say what a run would do, without touching anything."""
    print(
        f"{title} (dry run; nothing is touched). "
        f"Context {CONTEXT}, namespace {NAMESPACE}."
    )
    for name in chosen(phases, only):
        print(f"  - {name}: {phases[name]}")
    print("  - cleanup: delete what the run created")
    print(f"Run it with: --run --confirm {LOCAL_CONFIRMATION} {example}")
