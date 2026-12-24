#!/usr/bin/env python3
"""Local k3d gate for workspace save, release and restore.

Design: knowledge-base/knowledge/features/workspace_snapshot_release_and_restore.md.
An idle job or Session workspace is saved to the snapshot store and its Pod
released; a Resume, an IDE or a message restores it. Unit tests cover each
piece; only a run on a real cluster shows the pieces still fit. This gate runs
that on the local k3d cluster, end to end, and prints a numbered list: each
check PASS, FAIL or MANUAL. Checks 7, 11b and 12 stay manual (the dry run
prints them); everything else is automated.

``--volumes`` checks workspaces whose home folder is on a volume. It needs
WORKSPACE_PVC_ENABLED true and runs only the checks in ``VOLUME_CHECKS``:
nothing is saved for a sleep, the volume stays, and the claim must be the same
object before the sleep, during it and after the wake. At the end of a job the
files are saved and only then the claim goes (11v, only in this mode).

Safety envelope, as for the other k3d gates (template: scripts/k3d-cli-gate.py):

* dry run by default; ``--run`` only with ``--confirm LOCAL-K3D-DISPOSABLE``;
  only the context k3d-srw and the namespace srw, pinned on every kubectl call
  by one runner (:class:`KubectlRunner`);
* every API call runs inside the orchestrator Pod, with the internal key the
  Pod reads from its own environment; database reads use psql in
  srw-postgres-0; S3 reads and writes run in the orchestrator Pod. Nothing
  secret is on a command line, and nothing secret is printed: a failing
  subprocess is reported by its step name only, never with its output or its
  arguments, and a response body is never printed;
* every job and Session the run creates carries the gate id in its title (a
  job also in its task text); cleanup runs in ``finally``, gives the store
  back if check 9 took it away, and removes the run's jobs, Sessions and
  repository fixture, except the one job kept for manual step 11b;
* before anything is made it reads, on this machine's port of the local
  registry, whether the installation's images can still be pulled;
* the gate deploys no model, adds no ResourceQuota and no admission policy,
  and never opens the IDE of a job after its end;
* check 8r stops the orchestrator two to six times, for everybody on this
  cluster, for about a minute each time. Other people's releases and wakes
  are cut with it: a Session's goes on by itself, a job's release within 15
  minutes.

Check 13 is automated. Where a repository's credentials live (read for this
gate, never run): the agent writes them at attach, into the workspace home of
agent-host: a token repository behind the git swap driver gets its wiring
under ~/.srw-credentials/git/, included from ~/.gitconfig for that checkout's
gitdir; a token repository without the driver keeps the token in the
checkout's remote URL; an SSH repository gets its own ssh-agent, named by an
IdentityAgent line under ~/.ssh/srw-managed/, which ~/.ssh/config includes.
Each is read by any git that runs as agent-host with that home, so a
``git -C repos/<name> fetch`` through ``kubectl exec`` as agent-host uses the
same credentials as the agent's own git, once the agent's next turn has
attached the restored workspace again. The fixture is an SSH repository on the
cluster's own Gitea (the shape of scripts/k3d-ssh-agent-connectors-gate.py):
its key is made inside the orchestrator Pod and never leaves it.

  .venv/bin/python scripts/k3d-workspace-release-gate.py                # the plan
  .venv/bin/python scripts/k3d-workspace-release-gate.py --run --confirm LOCAL-K3D-DISPOSABLE
  .venv/bin/python scripts/k3d-workspace-release-gate.py --run --confirm LOCAL-K3D-DISPOSABLE --volumes
  .venv/bin/python scripts/k3d-workspace-release-gate.py --run --confirm LOCAL-K3D-DISPOSABLE \\
      --gate-id wsrg-0123abcd --sweep                                   # only clean up
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import re
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime
from types import SimpleNamespace
from typing import Any, Callable, Iterator

CONTEXT = "k3d-srw"
NAMESPACE = "srw"
LOCAL_CONFIRMATION = "LOCAL-K3D-DISPOSABLE"
ORCHESTRATOR = "deploy/srw-orchestrator"
ORCHESTRATOR_CONTAINER = "orchestrator"
ORCHESTRATOR_SELECTOR = "app.kubernetes.io/component=orchestrator"
POSTGRES_POD = "srw-postgres-0"
GARAGE_POD = "srw-garage-0"
STANDIN = "deploy/wsr-live-provider"
WORKSPACE_CONTAINER = "workspace"
STAGE3_EVIDENCE = "knowledge-base/knowledge/tests/2026-12-03-workspace-release-stage-3-k3d-live-pass-evidence"
DEFAULT_MODEL = "wsr-live-chat"
#: What the requirement check wants the orchestrator Pod to run with.
WAIT_MINUTES = 2
WAIT_SECONDS = WAIT_MINUTES * 60
TERMINAL = ("completed", "failed", "cancelled")

#: Texts the checks look for, copied from the product (never imported):
#: shared/workspace_restore_notice.py, the manifest of a strict capture, the
#: release's reason when the store does not answer, and the IDE's source for
#: a live workspace.
RESTORED_NOTICE = "Your workspace was asleep and has been restored from its saved copy."
VOLUME_NOTICE = (
    "Your workspace was asleep. The files in your home folder are as you left them."
)
CAPTURED_PATHS = ["/home/agent-host/"]
STORE_UNREACHABLE = "store_unreachable"
RESTORE_FAILED = "restore_failed"
LIVE_WORKSPACE = "live_workspace"
RELEASE_DURATIONS = ("quiesce", "capture", "verify", "settle")
#: On a volume nothing is captured, so nothing is verified.
VOLUME_RELEASE_DURATIONS = ("quiesce", "settle")
#: The view says ``suspended`` one write before the release's record (with
#: its durations) is finished; check 2 reads the record for this long.
DURATIONS_WAIT_SECONDS = 60
#: The folder the product's own IDE URL opens (ide_session.py's
#: ``_build_code_server_url``); code-server answers the bare proxy root with
#: a redirect to it.
IDE_FOLDER = "/home/agent-host/workspace"
#: The file check 11v writes, from the home folder on, and its name in a job's
#: archive.
NOT_PUSHED = "workspace/not-pushed.txt"
NOT_PUSHED_IN_ARCHIVE = "home/agent-host/" + NOT_PUSHED
#: How long after a job's end its volume may still be there: a pass of the
#: worker that saves, one save, and one that failed and is tried again.
CLAIM_WAIT_SECONDS = 900
#: Between two looks at a job's claim, or at its archive, while the job ends.
LOOK_PAUSE_SECONDS = 0.3
#: The local registry as the nodes name it, and where this machine reads it.
REGISTRY = "srw-registry:5000"
REGISTRY_URL = "http://localhost:5005/v2/"

_GATE_ID = re.compile(r"^wsrg-[0-9a-f]{8}$")
_MODEL = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/:-]{0,99}$")
_EMAIL = re.compile(r"^[A-Za-z0-9._+-]+@[A-Za-z0-9.-]+$")
_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_BUCKET = re.compile(r"^[a-z0-9][a-z0-9.-]{1,62}$")
_GARAGE_KEY = re.compile(r"^GK[0-9a-f]{24}$")
_RIGHTS = re.compile(r"^[RWO]+$")

#: The plan: id, ``automated`` or ``manual``, and what is checked. Ruling W7:
#: 7, 11b and 12 are manual; Step 1 of the task made 13 automated.
PLAN: tuple[tuple[str, str, str], ...] = (
    (
        "1",
        "automated",
        "Preconditions: inside the orchestrator Pod WORKSPACE_PVC_ENABLED is false "
        "(with --volumes: true), "
        "CONTAINER_IDLE_RELEASE_ENABLED is true, CONTAINER_IDLE_RELEASE_WAIT_MINUTES "
        "is 2, the snapshot bucket answers an in-pod read, the --model row exists and "
        "the images from the local registry can still be pulled. Nothing is created "
        "otherwise. Prints whether completion commands are on.",
    ),
    (
        "2",
        "automated",
        "Job, release: a job with review autonomy on --model reaches pending_review; "
        "committed.txt (committed), uncommitted.txt and ignored.log (in .gitignore) "
        "are written as agent-host; the workspace becomes suspended within the wait "
        "+ 5 minutes. Prints the time to suspended and last_idle_release "
        "durations_ms (quiesce, capture, verify, settle; with --volumes only quiesce "
        "and settle).",
    ),
    (
        "3",
        "automated",
        'Manifest: the snapshot\'s manifest.json has captured_paths == ["/home/agent-host/"] '
        "and strict_terminal == true. With --volumes: the store has no archive of the "
        "job, and last_idle_release names its claim.",
    ),
    (
        "4",
        "automated",
        "Pod gone: no workspace Pod for the job; the job is still pending_review. With "
        "--volumes, here and in 5 and 6: the claim has the UID it had before the sleep.",
    ),
    (
        "5",
        "automated",
        "Wake by Resume with feedback: waking, then the job runs; its first agent turn "
        "holds the notice of the restore (with --volumes: of the sleep) exactly once; "
        "the three files have their bytes; "
        "git status exits 0. Prints the time from Resume to the first agent turn.",
    ),
    (
        "6",
        "automated",
        "Job, IDE: the workspace sleeps again; opening the IDE answers restoring, then "
        "active with source live_workspace; the job stays pending_review with no "
        "agent; uncommitted.txt has its bytes in the workspace Pod; the IDE proxy, "
        "opened at the workspace folder as the product's IDE URL is, answers 200.",
    ),
    (
        "7",
        "manual",
        "IDE lease: open the kept job's IDE in a browser (it wakes) and keep the tab "
        "open for the wait + 2 minutes: the workspace is not released. Close the tab: "
        "it is released within the wait + 4 minutes.",
    ),
    (
        "8",
        "automated",
        "Session: a sandbox Session without a volume writes a file; past the wait it "
        "becomes suspended, with the same steps in durations_ms as in 2, and has no Pod; "
        "a message brings the reply and the file in a new Pod. End, Resume: the file is "
        "there. With --volumes: the Session is on a volume, durations_ms has only "
        "quiesce and settle, and the claim has the same UID before the sleep, asleep "
        "and after the wake.",
    ),
    (
        "8r",
        "automated",
        "Session, restart: the orchestrator is stopped at once, as by a crash, and "
        "restarted while the Session's release is open: it falls asleep all the same. A "
        "message, and the same while its new Pod is being made: it answers and has its "
        "file. A wake that was over before that is tried again, five times at most. "
        "Pod, file and claim as in 8. This stops the orchestrator for everybody on this "
        "cluster, two to six times for about a minute, and cuts other people's releases "
        "and wakes: a Session's goes on by itself, a job's release within 15 minutes.",
    ),
    (
        "9",
        "automated",
        "Store down: the orchestrator's Garage key loses read and write on the "
        "snapshot bucket. A job that reaches its wait is not released "
        "(store_unreachable, no quiesce, its sleep 9999 survives); a released job "
        "that is resumed is wake_held after the attempt limit and keeps its status. "
        "Rights given back; Resume again: restored.",
    ),
    (
        "10",
        "automated",
        "Corrupt archive: a released job's archive is overwritten in the store; "
        "Resume: wake_held with reason restore_failed, the job is not failed, no "
        "agent was assigned.",
    ),
    (
        "11a",
        "automated",
        "Ending a released job: one released job is cancelled and another approved; "
        "both end; both are deleted.",
    ),
    (
        "11b",
        "manual",
        "Approve the kept released job and open its IDE: it opens from its snapshot. "
        "Do not delete that job until the P1 "
        "job_with_an_expired_ide_pod_cannot_be_cancelled_approved_or_deleted is fixed.",
    ),
    (
        "11v",
        "automated",
        "Only with --volumes. Ending a job on a volume: two released jobs and two with "
        "a live Pod, each with a file that was never pushed. One of each is cancelled, "
        "the other approved. The claim goes only after the archive in the store lists "
        "that file: both are watched while the end runs, and an order that was not seen "
        "is a FAIL.",
    ),
    (
        "12",
        "manual",
        "The switch (needs a redeploy): with one job released, set "
        "orchestrator.containerIdleRelease.enabled false and deploy; that job still "
        "wakes on Resume; a second waiting job is not released within the wait + 4 "
        "minutes.",
    ),
    (
        "13",
        "automated",
        "Repository remotes: a job with a repository checkout under repos/ (an SSH "
        "repository on the cluster's Gitea); after a restore and the agent's next "
        "turn, git -C repos/<name> fetch as agent-host works. A FAIL names the "
        "remote URL's shape without its credentials.",
    ),
)
#: The automated checks after the preconditions, in the order they run.
AUTOMATED = tuple(
    check_id for check_id, mode, _ in PLAN if mode == "automated" and check_id != "1"
)

#: How often check 8r tries to stop the orchestrator during a wake.
WAKES = 5
#: How check 11v ends its jobs.
ENDS = ("cancel", "approve")
#: What ``--volumes`` runs, and what runs only then.
VOLUME_CHECKS = ("1", "2", "3", "4", "5", "6", "8", "8r", "11v")
ONLY_ON_VOLUMES = ("11v",)


def plan_of(volumes: bool) -> tuple[tuple[str, str, str], ...]:
    """The part of the plan that a run in this mode goes through."""
    return tuple(
        entry
        for entry in PLAN
        if (entry[0] in VOLUME_CHECKS if volumes else entry[0] not in ONLY_ON_VOLUMES)
    )


#: Step names that tests answer with fakes.
STEP_SETTINGS = "read the orchestrator's settings"
STEP_MODEL = "look up the model row"
STEP_USER = "look up the user"
STEP_IMAGES = "read the images of the installation"
STEP_NODES = "read the nodes' CPU types"
STEP_KEYS = "list the store's keys"
STEP_RIGHTS = "read the store key's rights"
STEP_DENY = "deny the store key read and write"
STEP_ALLOW = "give the store key its rights back"
STEP_RESTART = "restart the orchestrator"
STEP_STOP = "stop the old orchestrator"
STEP_ROLLOUT = "wait for the new orchestrator"

KEEP_MARK = "[kept for manual step 11b]"


def job_tag(gate_id: str) -> str:
    """What every title of a run carries, so its objects can be found again."""
    return f"(gate {gate_id})"


def repository_name(gate_id: str) -> str:
    return f"srw-{gate_id}-repo"


def repository_marker(gate_id: str) -> str:
    """The Gitea creation-intent marker of the run's repository. Derived from
    the gate id, so ``--sweep`` can prove the repository is the run's own."""
    return str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"srw-k3d-workspace-release-gate/{gate_id}")
    )


# ---------------------------------------------------------------------------
# Arguments and the boundary
# ---------------------------------------------------------------------------


def parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--context", default=CONTEXT)
    p.add_argument("--namespace", default=NAMESPACE)
    p.add_argument("--run", action="store_true", help="touch the cluster")
    p.add_argument("--confirm", default="", help=f"must be {LOCAL_CONFIRMATION}")
    p.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help="an existing model row (the gate deploys no model)",
    )
    p.add_argument(
        "--user", default="admin@localhost", help="the account the run acts as"
    )
    p.add_argument(
        "--volumes",
        action="store_true",
        help="check workspaces on a volume (needs WORKSPACE_PVC_ENABLED=true)",
    )
    p.add_argument("--gate-id", default="")
    p.add_argument(
        "--sweep",
        action="store_true",
        help="only clean up what the run named by --gate-id left behind",
    )
    return p


def refusal(args: argparse.Namespace) -> str | None:
    """Why this invocation is outside the local, disposable boundary."""
    if args.context != CONTEXT or args.namespace != NAMESPACE:
        return f"only the context {CONTEXT} and the namespace {NAMESPACE} are allowed"
    if args.run != (args.confirm == LOCAL_CONFIRMATION):
        return f"--run needs --confirm {LOCAL_CONFIRMATION}, and only together"
    if args.gate_id and not _GATE_ID.match(args.gate_id):
        return "--gate-id looks like wsrg-<8 hex digits>"
    if not _MODEL.match(args.model):
        return "--model is not a model id"
    if not _EMAIL.match(args.user):
        return "--user is the e-mail address of an existing account"
    if args.sweep and not (args.run and args.gate_id):
        return "--sweep removes things: it needs --run, --confirm and --gate-id"
    return None


# ---------------------------------------------------------------------------
# kubectl
# ---------------------------------------------------------------------------


class GateFailure(RuntimeError):
    """A failed step or check. Its text is safe to print: a step name and
    values the gate chose to show, never a command's output or arguments."""


class KubectlRunner:
    """The one way this gate reaches the cluster: kubectl with the context and
    the namespace pinned. A failure names the step only."""

    def argv(self, arguments: list[str]) -> list[str]:
        return ["kubectl", "--context", CONTEXT, "--namespace", NAMESPACE, *arguments]

    def run(
        self,
        arguments: list[str],
        *,
        step: str,
        stdin: str | None = None,
        timeout: int = 180,
    ) -> str:
        try:
            done = subprocess.run(
                self.argv(arguments),
                input=stdin,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise GateFailure(f"{step} timed out") from None
        except OSError:
            raise GateFailure(f"{step} could not start kubectl") from None
        if done.returncode != 0:
            raise GateFailure(f"{step} failed (rc={done.returncode})")
        return done.stdout


# ---------------------------------------------------------------------------
# Programs that run inside Pods (stdin carries their input; they print one
# JSON line; none prints a key, a token or a response body it was not asked
# for)
# ---------------------------------------------------------------------------

_IN_POD_HTTP = r"""
import json, os, sys, time, urllib.error, urllib.request
spec = json.loads(sys.stdin.read())
def call(method, path, body=None, timeout=120):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        "http://localhost:8085" + path, data=data, method=method,
        headers={"Content-Type": "application/json",
                 "X-Internal-Key": os.environ["MCP_INTERNAL_KEY"],
                 "X-MCP-User-Id": spec["user"]})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode("utf-8", "replace")
    except Exception:
        return -1, ""
"""

#: One API call; the gate keeps the body in memory and never prints it.
IN_POD_API = (
    _IN_POD_HTTP
    + r"""
status, text = call(spec["method"], spec["path"], spec.get("body"), spec.get("timeout", 120))
print(json.dumps({"status": status, "text": text}))
"""
)

#: An optional action, then a poll of one path every ``every`` seconds until
#: the picked fields match ``until`` (or ``stop``, or the time is up). Only
#: the picked scalar fields leave the Pod, as transitions.
IN_POD_WATCH = (
    _IN_POD_HTTP
    + r"""
def pick(text):
    try:
        body = json.loads(text)
    except ValueError:
        body = None
    out = {}
    for field in spec["fields"]:
        value = body
        for part in field.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        out[field] = value if isinstance(value, (str, int, float, bool)) else None
    return out
def matches(current, wanted):
    return bool(wanted) and all(current.get(f) in v for f, v in wanted.items())
def stopped(current, wanted):
    return any(current.get(f) in v for f, v in (wanted or {}).items())
t0 = time.time()
result = {"t0": t0, "transitions": [], "reached": False, "stopped": False}
act = spec.get("act")
if act:
    status, text = call(act["method"], act["path"], act.get("body"), 300)
    result["act_status"] = status
    result["act_fields"] = pick(text)
last = None
end = t0 + spec["timeout"]
while time.time() < end:
    status, text = call("GET", spec["path"], None, 60)
    current = pick(text)
    current["_http"] = status
    if current != last:
        result["transitions"].append([round(time.time() - t0, 2), current])
        last = current
    if status == 200 and matches(current, spec["until"]):
        result["reached"] = True
        break
    if status == 200 and stopped(current, spec.get("stop")):
        result["stopped"] = True
        break
    time.sleep(spec["every"])
result["elapsed"] = round(time.time() - t0, 2)
print(json.dumps(result))
"""
)

#: The job's first main model request at or after ``since`` (seconds since
#: the epoch, the orchestrator Pod's clock), and how often the restored
#: notice is in its messages. Only the count leaves the Pod.
IN_POD_FIRST_TURN = (
    _IN_POD_HTTP
    + r"""
from datetime import datetime
def moment(text):
    return datetime.fromisoformat(str(text).replace("Z", "+00:00")).timestamp()
def first_after():
    offset = 0
    while True:
        status, text = call("GET", f"/api/jobs/{spec['job']}/llm-requests?limit=100&offset={offset}")
        if status != 200:
            return None
        page = json.loads(text)
        for entry in page.get("entries") or []:
            if (entry.get("call_type") or "main") == "main" and moment(entry["timestamp"]) >= spec["since"]:
                return entry
        if not page.get("hasMore"):
            return None
        offset += 100
end = time.time() + spec["timeout"]
found = None
while time.time() < end:
    found = first_after()
    if found is not None:
        break
    time.sleep(2)
out = {"found": found is not None}
if found is not None:
    out["seconds"] = round(moment(found["timestamp"]) - spec["since"], 2)
    status, text = call("GET", f"/api/requests/{found['id']}")
    document = json.loads(text) if status == 200 else {}
    request = document.get("request")
    if isinstance(request, str):
        request = json.loads(request)
    messages = (request or {}).get("messages") or document.get("messages") or []
    count = 0
    for message in messages:
        content = message.get("content") if isinstance(message, dict) else None
        if isinstance(content, list):
            content = " ".join(
                str(part.get("text", "")) if isinstance(part, dict) else str(part)
                for part in content)
        if isinstance(content, str):
            count += content.count(spec["notice"])
    out.update(notice_count=count, messages=len(messages), detail_status=status)
print(json.dumps(out))
"""
)

#: How many model requests the job has (a turn that ran adds some).
IN_POD_REQUEST_COUNT = (
    _IN_POD_HTTP
    + r"""
status, text = call("GET", f"/api/jobs/{spec['job']}/llm-requests?limit=1")
print(json.dumps({"total": json.loads(text).get("total") if status == 200 else None}))
"""
)

_IN_POD_S3 = r"""
import hashlib, json, os, sys
spec = json.loads(sys.stdin.read())
def client():
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3", endpoint_url=os.environ["S3_ENDPOINT"],
        aws_access_key_id=os.environ.get("SNAPSHOT_S3_ACCESS_KEY_ID", ""),
        aws_secret_access_key=os.environ.get("SNAPSHOT_S3_SECRET_ACCESS_KEY", ""),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      connect_timeout=10, read_timeout=60, retries={"max_attempts": 2}))
bucket = os.environ.get("S3_BUCKET", "srw-snapshots")
"""

#: The settings the requirement check reads, a store read, the bucket, and a
#: digest of the orchestrator's access key id (to find its Garage key without
#: the id leaving the Pod).
IN_POD_SETTINGS = (
    _IN_POD_S3
    + r"""
names = ("WORKSPACE_PVC_ENABLED", "CONTAINER_IDLE_RELEASE_ENABLED",
         "CONTAINER_IDLE_RELEASE_WAIT_MINUTES", "CONTAINER_IDLE_RELEASE_MAX_FAILURES",
         "CONTAINER_RESTORE_MAX_ATTEMPTS", "COMPLETION_COMMANDS_ENABLED",
         "JOB_FINAL_SAVE_ENABLED", "WORKSPACE_IMAGE")
env = {name: os.environ.get(name) for name in names}
try:
    client().list_objects_v2(Bucket=bucket, MaxKeys=1)
    store = True
except Exception:
    store = False
key_id = os.environ.get("SNAPSHOT_S3_ACCESS_KEY_ID", "")
print(json.dumps({"env": env, "store": store, "bucket": bucket,
                  "key_digest": hashlib.sha256(key_id.encode()).hexdigest()[:16] if key_id else ""}))
"""
)

#: ``manifest``: two fields of a job's manifest; ``corrupt``: other bytes in
#: place of a job's archive; ``lists``: whether a job's archive can be read to
#: its end and has the given file, when it was written, and how far the store's
#: clock is behind; ``inventory``: a digest of every object outside the given
#: prefixes, and how many each of these has.
IN_POD_S3 = (
    _IN_POD_S3
    + r"""
out = {}
try:
    s3 = client()
    if spec["action"] == "manifest":
        body = s3.get_object(Bucket=bucket, Key=f"jobs/{spec['job']}/manifest.json")["Body"].read()
        manifest = json.loads(body)
        out = {"captured_paths": manifest.get("captured_paths"),
               "strict_terminal": manifest.get("strict_terminal")}
    elif spec["action"] == "corrupt":
        data = os.urandom(65536)
        s3.put_object(Bucket=bucket, Key=f"jobs/{spec['job']}/env.tar.zst", Body=data)
        out = {"written": len(data)}
    elif spec["action"] == "lists":
        import email.utils, shutil, subprocess, tempfile, time
        with tempfile.TemporaryFile() as archive:
            found = s3.get_object(Bucket=bucket, Key=f"jobs/{spec['job']}/env.tar.zst")
            now, date = time.time(), found["ResponseMetadata"]["HTTPHeaders"].get("date")
            shutil.copyfileobj(found["Body"], archive)
            archive.seek(0)
            names = subprocess.run(["bash", "-o", "pipefail", "-c", "zstd -dc | tar -tf -"],
                                   stdin=archive, capture_output=True, timeout=120)
        out = {"readable": names.returncode == 0,
               "listed": spec["file"].encode() in names.stdout.splitlines(),
               "written": found["LastModified"].timestamp(),
               "behind": now - email.utils.parsedate_to_datetime(date).timestamp()
                         if date else None}
    elif spec["action"] == "inventory":
        lines, own, token = [], {}, None
        while True:
            kwargs = {"Bucket": bucket}
            if token:
                kwargs["ContinuationToken"] = token
            page = s3.list_objects_v2(**kwargs)
            for item in page.get("Contents", []):
                prefix = next((p for p in spec["skip"] if item["Key"].startswith(p)), None)
                if prefix is None:
                    lines.append(f"{item['Key']} {item.get('ETag')} {item['Size']}")
                else:
                    own[prefix] = own.get(prefix, 0) + 1
            if not page.get("IsTruncated"):
                break
            token = page.get("NextContinuationToken")
        out = {"count": len(lines), "own": own,
               "digest": hashlib.sha256("\n".join(sorted(lines)).encode()).hexdigest()[:12]}
except Exception as error:
    out = {"error": type(error).__name__}
print(json.dumps(out))
"""
)

#: The stand-in's control port (its bearer token stays in its Pod).
IN_POD_CONTROL = r"""
import json, sys, urllib.error, urllib.request
spec = json.loads(sys.stdin.read())
token = open("/tmp/control-token").read().strip()
request = urllib.request.Request(
    "http://127.0.0.1:8001" + spec["path"], data=json.dumps(spec["body"]).encode(),
    method="POST", headers={"Content-Type": "application/json", "Authorization": "Bearer " + token})
try:
    with urllib.request.urlopen(request, timeout=30) as response:
        status = response.status
except urllib.error.HTTPError as error:
    status = error.code
print(json.dumps({"status": status}))
"""

#: Check 13's fixture: a Gitea repository, a read-only deploy key made here
#: (the private half never leaves this Pod) and an SSH repository connector of
#: the run's user; ``cleanup`` removes the connectors and the repository (the
#: latter only with the run's creation-intent marker).
IN_POD_REPOSITORY = (
    _IN_POD_HTTP
    + r"""
import asyncio
async def main():
    from orchestrator.services.gitea import GiteaClient
    client = GiteaClient()
    out = {}
    try:
        if not await client.ensure_initialized():
            return {"error": "gitea is not initialized"}
        if spec["action"] == "setup":
            from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
            from cryptography.hazmat.primitives.serialization import (
                Encoding, NoEncryption, PrivateFormat, PublicFormat)
            key = Ed25519PrivateKey.generate()
            private = key.private_bytes(Encoding.PEM, PrivateFormat.OpenSSH, NoEncryption()).decode()
            public = key.public_key().public_bytes(Encoding.OpenSSH, PublicFormat.OpenSSH).decode()
            if not await client.create_repo(spec["repo"], intent_marker=spec["marker"]):
                return {"error": "repository creation"}
            if await client.ensure_repo_deploy_key(
                    spec["repo"], title=spec["repo"], public_key=f"{public} {spec['repo']}",
                    access_mode="read") is None:
                return {"error": "deploy key"}
            host, port = client._ssh_internal_endpoint()
            url = f"ssh://git@{host}:{port}/{client.repository_owner}/{spec['repo']}.git"
            status, text = call("POST", "/api/datasources", {
                "name": spec["name"], "scope_mode": "all", "type": "repository",
                "connection_url": url, "config": {"forge": "gitea"},
                "credentials": {"auth_method": "ssh", "ssh_key": private}})
            created = json.loads(text) if status in (200, 201) else {}
            if not created.get("id"):
                return {"error": f"connector (HTTP {status})"}
            out["connector"] = str(created["id"])
        elif spec["action"] == "cleanup":
            out["connectors"] = [call("DELETE", f"/api/datasources/{c}")[0] for c in spec["connectors"]]
            out["repository"] = await client.delete_repo(spec["repo"], intent_marker=spec["marker"])
    finally:
        await client.close()
    return out
try:
    print(json.dumps(asyncio.run(main())))
except Exception as error:
    print(json.dumps({"error": type(error).__name__}))
"""
)


# ---------------------------------------------------------------------------
# Pure helpers
# ---------------------------------------------------------------------------


def _whole_number(raw: str | None, default: int) -> int:
    """``CONTAINER_IDLE_RELEASE_WAIT_MINUTES`` as the orchestrator reads it
    (container_idle_settings._int_at_least, floor 1)."""
    text = (raw or "").strip()
    try:
        value = int(text)
    except ValueError:
        try:
            number = float(text)
        except ValueError:
            return default
        if not number.is_integer():
            return default
        value = int(number)
    return value if value >= 1 else default


def requirement_problem(
    settings: dict[str, Any], *, volumes: bool = False
) -> str | None:
    """What is wrong with the orchestrator Pod's settings for this gate,
    read as the orchestrator reads them; None when they fit."""
    env = settings.get("env") or {}
    pvc = env.get("WORKSPACE_PVC_ENABLED")
    on = pvc is not None and pvc.strip().lower() not in {"0", "false", "no", "off"}
    if on is not volumes:
        wanted = "true" if volumes else "false"
        return f"WORKSPACE_PVC_ENABLED is {pvc!r}; the gate needs {wanted}"
    enabled = env.get("CONTAINER_IDLE_RELEASE_ENABLED")
    if (enabled or "").strip().lower() != "true":
        return f"CONTAINER_IDLE_RELEASE_ENABLED is {enabled!r}; the gate needs true"
    wait = env.get("CONTAINER_IDLE_RELEASE_WAIT_MINUTES")
    if _whole_number(wait, 15) != WAIT_MINUTES:
        return (
            f"CONTAINER_IDLE_RELEASE_WAIT_MINUTES is {wait!r}; "
            f"the gate needs {WAIT_MINUTES}"
        )
    if settings.get("store") is not True:
        return "the snapshot store does not answer an in-pod read"
    final_save = env.get("JOB_FINAL_SAVE_ENABLED")
    if volumes and (final_save or "").strip().lower() in {"0", "false", "no", "off"}:
        return f"JOB_FINAL_SAVE_ENABLED is {final_save!r}; check 11v needs it on"
    return None


def read_registry(path: str) -> dict[str, Any] | None:
    """One read of the local registry; None when it has no such thing. Any
    other refusal says nothing about the image."""
    request = urllib.request.Request(
        REGISTRY_URL + path,
        headers={
            "Accept": ", ".join(
                (
                    "application/vnd.oci.image.index.v1+json",
                    "application/vnd.docker.distribution.manifest.list.v2+json",
                    "application/vnd.oci.image.manifest.v1+json",
                    "application/vnd.docker.distribution.manifest.v2+json",
                )
            )
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            return json.loads(response.read())
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return None
        raise GateFailure(f"the local registry answered HTTP {error.code}") from None
    except (OSError, ValueError):
        raise GateFailure("the local registry does not answer") from None


def image_problem(image: str, cpus: set[str]) -> str | None:
    """Why a node with one of these CPU types cannot pull ``image`` from the
    local registry; None when each can or it comes from somewhere else.

    The tag alone proves nothing: scripts/local-dev-gc.sh takes the manifests an
    image index points to and leaves the index, whose tag still answers.
    """
    host, _, rest = image.partition("/")
    if host != REGISTRY:
        return None
    rest, _, digest = rest.partition("@")
    name, _, tag = rest.partition(":")
    reference = digest or tag or "latest"
    manifest = read_registry(f"{name}/manifests/{reference}")
    if manifest is None:
        return f"the image {image} cannot be pulled: the registry has no {reference}"
    if "manifests" not in manifest:
        return None
    parts = {
        (part.get("platform") or {}).get("architecture"): part.get("digest")
        for part in manifest["manifests"]
        # Not an attestation: nobody pulls it to run the image.
        if (part.get("platform") or {}).get("os") != "unknown"
    }
    for cpu in sorted(cpus):
        part = parts.get(cpu) or parts.get(None)  # None: it does not say for what
        if part is None:
            return f"the image {image} cannot be pulled: it has no part for {cpu}"
        if read_registry(f"{name}/manifests/{part}") is None:
            return (
                f"the image {image} cannot be pulled: its tag is there, but not "
                f"its part {part}. Push it again"
            )
    return None


def store_key(listing: str, key_digest: str) -> str | None:
    """The Garage key whose id the orchestrator Pod uses (by digest)."""
    for line in listing.splitlines():
        for token in line.split():
            if (
                _GARAGE_KEY.match(token)
                and hashlib.sha256(token.encode()).hexdigest()[:16] == key_digest
            ):
                return token
    return None


def key_rights(info: str, key: str) -> str:
    """The key's rights on the bucket from ``garage bucket info``: some of
    R, W and O; empty when the key is not listed (it has none)."""
    for line in info.splitlines():
        if "INFO" in line[:40]:
            continue
        tokens = line.split()
        if key in tokens:
            index = tokens.index(key)
            if index > 0 and _RIGHTS.match(tokens[index - 1]):
                return tokens[index - 1]
    return ""


def remote_shape(url: str) -> str:
    """A remote URL with its credentials replaced: what a FAIL may print."""
    url = (url or "").strip()
    if not url:
        return "<no remote>"
    match = re.match(r"^([A-Za-z][A-Za-z0-9+.-]*://)(?:[^@/]*@)?(.*)$", url)
    if match:
        scheme, rest = match.groups()
        credentials = (
            "<credentials>@" if "@" in url.split("//", 1)[1].split("/", 1)[0] else ""
        )
        return f"{scheme}{credentials}{rest}"
    if "@" in url.split(":", 1)[0]:
        return "<credentials>@" + url.split("@", 1)[1]
    return url


def _uuid(value: Any, what: str) -> str:
    text = str(value or "")
    if not _UUID.match(text):
        raise GateFailure(f"{what}: no id in the answer")
    return text


def _short(job_id: str) -> str:
    return job_id[:8]


# ---------------------------------------------------------------------------
# One run
# ---------------------------------------------------------------------------


@dataclass
class EndSeen:
    """What the gate saw of a job's claim and archive while the job ended.

    The gate and the Pods and nodes of the cluster are on one machine and have
    its clock. The store can be elsewhere: ``written`` is of its own clock, and
    ``behind`` says how that one goes. ``marked`` and ``written`` are whole
    seconds, so each may be up to a second later.
    """

    claim: str
    #: A look that began then found the claim, and nobody had asked it to go.
    stood: float = 0.0
    #: When it was asked to go, where a look met it on its way.
    marked: float | None = None
    #: A look that was over then found it on its way or gone.
    went: float | None = None
    other: str = ""  # the UID of another claim with its name
    archive: dict[str, Any] | None = None  # the last look at the archive
    #: When the archive with the file was written, and when a look that found
    #: the file in it was over. (The product copies a finished upload to this
    #: name, so its bytes are in the store by then.)
    written: float | None = None
    saved: float | None = None
    #: The Pod's time less the time in the store's answer to that look, which
    #: is a whole second too: 0 to 1 when the store's clock is right.
    behind: float | None = None

    def order(self) -> str:
        """``saved first``, ``claim first`` or ``not seen``: the first two only
        where the times prove it. The store's time counts only while its clock
        is within a second of this machine's, and as late as it can be."""
        if self.written is None or self.saved is None or self.went is None:
            return "not seen"
        stood_until = max(self.stood, self.marked or 0.0)
        gone_by = self.went if self.marked is None else min(self.went, self.marked + 1)
        if self.saved <= stood_until:
            return "saved first"
        if self.behind is None or not -1 <= self.behind <= 2:
            return "not seen"
        if self.written + 1 + self.behind <= stood_until:
            return "saved first"
        if self.written + self.behind - 1 >= gone_by:
            return "claim first"
        return "not seen"


class Gate:
    """One run: the cluster calls, the checks and the cleanup."""

    def __init__(self, args: argparse.Namespace):
        self.args = args
        self.kubectl = KubectlRunner()
        self.gate_id = args.gate_id or "wsrg-" + secrets.token_hex(4)
        self.tag = job_tag(self.gate_id)
        self.settings: dict[str, Any] = {}
        self.user_id = ""
        self.results: dict[str, tuple[str, str]] = {}
        self.jobs: dict[str, str] = {}  # label -> id, every job the run made
        self.sessions: list[str] = []
        self.connectors: list[str] = []
        self.batch_errors: dict[str, str] = {}
        self.files: dict[str, str] = {}  # file name -> sha256 of its bytes
        self.claim = ""  # the claim of check 2's job, before it slept
        self.store_denied: str | None = None  # the rights the key had
        self.store_key = ""
        self.cleanup_failed: list[str] = []
        # The job and Session ids the cleanup removed: the inventory after the
        # run leaves their store objects out.
        self.removed_ids: tuple[list[str], list[str]] = ([], [])

    # -- output --------------------------------------------------------------

    def report(self, check_id: str, verdict: str, detail: str) -> None:
        self.results[check_id] = (verdict, detail)
        print(f"{check_id:>4}. {verdict:<6} {detail}")

    def note(self, text: str) -> None:
        print(f"      {text}")

    # -- plumbing ------------------------------------------------------------

    def in_pod(
        self, program: str, spec: dict[str, Any], *, step: str, timeout: int = 180
    ):
        out = self.kubectl.run(
            ["exec", "-i", ORCHESTRATOR, "-c", ORCHESTRATOR_CONTAINER, "--"]
            + ["python3", "-c", program],
            step=step,
            stdin=json.dumps(spec),
            timeout=timeout,
        )
        lines = out.strip().splitlines()
        try:
            return json.loads(lines[-1])
        except (IndexError, ValueError):
            raise GateFailure(f"{step}: no answer") from None

    def psql(self, sql: str, *, step: str) -> str:
        return self.kubectl.run(
            ["exec", "-i", POSTGRES_POD, "-c", "postgres", "--"]
            + ["psql", "-U", "postgres", "-d", "srw", "-At", "-v", "ON_ERROR_STOP=1"],
            step=step,
            stdin=sql,
            timeout=60,
        )

    def rows(self, query: str, *, step: str) -> list[dict[str, Any]]:
        out = self.psql(
            f"SELECT coalesce(json_agg(t), '[]'::json) FROM ({query}) t;\n", step=step
        )
        try:
            return json.loads(out.strip() or "[]")
        except ValueError:
            raise GateFailure(f"{step}: no answer") from None

    def api(
        self, method: str, path: str, body: Any = None, *, step: str, timeout: int = 120
    ) -> tuple[int, Any]:
        answer = self.in_pod(
            IN_POD_API,
            {
                "user": self.user_id,
                "method": method,
                "path": path,
                "body": body,
                "timeout": timeout,
            },
            step=step,
            timeout=timeout + 60,
        )
        try:
            parsed = json.loads(answer.get("text") or "null")
        except ValueError:
            parsed = None
        return int(answer.get("status", -1)), parsed

    def api_ok(self, method: str, path: str, body: Any = None, *, step: str) -> Any:
        status, parsed = self.api(method, path, body, step=step)
        if status not in (200, 201, 202, 204):
            raise GateFailure(f"{step}: HTTP {status}")
        return parsed

    def api_retry(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        step: str,
        busy: tuple[int, ...] = (409, 500, 503),
        seconds: int = 180,
    ) -> int:
        """Call until the answer is not a busy one; the last status."""
        end = time.time() + seconds
        while True:
            status, _ = self.api(method, path, body, step=step)
            if status not in busy or time.time() > end:
                return status
            time.sleep(3)

    def watch(
        self,
        path: str,
        *,
        fields: list[str],
        until: dict[str, list[Any]],
        stop: dict[str, list[Any]] | None = None,
        timeout: int,
        every: float = 1.0,
        act: dict[str, Any] | None = None,
        step: str,
    ) -> dict[str, Any]:
        return self.in_pod(
            IN_POD_WATCH,
            {
                "user": self.user_id,
                "path": path,
                "fields": fields,
                "until": until,
                "stop": stop or {},
                "timeout": timeout,
                "every": every,
                "act": act,
            },
            step=step,
            timeout=timeout + 420,
        )

    def watch_job(
        self,
        job_id: str,
        *,
        until: dict[str, list[Any]],
        stop: dict[str, list[Any]] | None = None,
        timeout: int,
        act: dict[str, Any] | None = None,
        every: float = 1.0,
        step: str,
    ) -> dict[str, Any]:
        return self.watch(
            f"/api/jobs/{job_id}",
            fields=[
                "status",
                "workspace_lifecycle.state",
                "workspace_lifecycle.reason_code",
            ],
            until=until,
            stop=stop,
            timeout=timeout,
            every=every,
            act=act,
            step=step,
        )

    @staticmethod
    def last(result: dict[str, Any]) -> dict[str, Any]:
        transitions = result.get("transitions") or []
        return transitions[-1][1] if transitions else {}

    @staticmethod
    def seen(result: dict[str, Any], field: str, *, act: bool = False) -> list[Any]:
        """Every value ``field`` took while watched; with ``act``, first the
        value in the action's own answer (the IDE's POST answers in the shape
        of its GET; a Resume's answer is not a job)."""
        values = [fields.get(field) for _, fields in result.get("transitions") or []]
        if act and result.get("act_fields"):
            values.insert(0, result["act_fields"].get(field))
        return values

    def describe(self, result: dict[str, Any]) -> str:
        current = self.last(result)
        return (
            ", ".join(
                f"{name.split('.')[-1]}={current.get(name)}"
                for name in (
                    "status",
                    "workspace_lifecycle.state",
                    "workspace_lifecycle.reason_code",
                )
                if name in current
            )
            or f"HTTP {current.get('_http')}"
        )

    def workspace(self, pod: str, script: str, *, step: str, timeout: int = 180) -> str:
        """Run ``script`` as agent-host in a workspace Pod (on stdin, never in
        an argument)."""
        return self.kubectl.run(
            ["exec", "-i", pod, "-c", WORKSPACE_CONTAINER, "--"]
            + ["su", "-s", "/bin/bash", "agent-host", "-c", "bash -s"],
            step=step,
            stdin="set -u\ncd ~\n" + script,
            timeout=timeout,
        )

    def pods(self, selector: str, *, step: str) -> list[dict[str, Any]]:
        out = self.kubectl.run(["get", "pods", "-l", selector, "-o", "json"], step=step)
        try:
            return json.loads(out).get("items") or []
        except ValueError:
            raise GateFailure(f"{step}: no answer") from None

    def ready_pod(self, kind: str, owner_id: str, *, timeout: int = 240) -> str:
        """The name of the owner's running workspace Pod, once it is ready."""
        return self.ready_pod_and_uid(kind, owner_id, timeout=timeout)[0]

    def ready_pod_and_uid(
        self, kind: str, owner_id: str, *, timeout: int = 240
    ) -> tuple[str, str]:
        label = "srw/job-id" if kind == "job" else "srw/thread-id"
        end = time.time() + timeout
        while time.time() < end:
            for pod in self.pods(
                f"app=srw-workspace,{label}={owner_id}", step="find the workspace Pod"
            ):
                statuses = pod.get("status", {}).get("containerStatuses") or []
                if (
                    not pod["metadata"].get("deletionTimestamp")
                    and pod.get("status", {}).get("phase") == "Running"
                    and any(
                        s.get("name") == WORKSPACE_CONTAINER and s.get("ready")
                        for s in statuses
                    )
                ):
                    return pod["metadata"]["name"], pod["metadata"]["uid"]
            time.sleep(3)
        raise GateFailure(f"no ready workspace Pod for {kind} {_short(owner_id)}")

    def garage(self, arguments: list[str], *, step: str) -> str:
        return self.kubectl.run(
            ["exec", GARAGE_POD, "--", "/garage", *arguments], step=step, timeout=60
        )

    def arm(self, run: str, scenario: str) -> None:
        answer = self.kubectl.run(
            ["exec", "-i", STANDIN, "--", "python3", "-c", IN_POD_CONTROL],
            step="arm the model stand-in",
            stdin=json.dumps(
                {
                    "path": f"/control/scenarios/{run}/arm",
                    "body": {"scenario": scenario, "required_responses": 100},
                }
            ),
            timeout=60,
        )
        try:
            status = json.loads(answer.strip().splitlines()[-1])["status"]
        except (IndexError, ValueError, KeyError):
            status = -1
        if not 200 <= int(status) < 300:
            raise GateFailure(f"arm the model stand-in: HTTP {status}")

    # -- reads ---------------------------------------------------------------

    def job_row(self, job_id: str) -> dict[str, Any]:
        found = self.rows(
            "SELECT status, assigned_agent_id::text AS agent, "
            "context->'last_idle_release' AS last_release, "
            "context->'workspace_restore' AS restore "
            f"FROM jobs WHERE id = '{_uuid(job_id, 'job')}'",
            step="read the job row",
        )
        if not found:
            raise GateFailure(f"job {_short(job_id)} has no row")
        return found[0]

    def request_count(self, job_id: str) -> Any:
        return self.in_pod(
            IN_POD_REQUEST_COUNT,
            {"user": self.user_id, "job": job_id},
            step="count the job's model requests",
        ).get("total")

    def agent_marks(self, job_id: str) -> tuple[Any, Any]:
        """What changes when an agent takes the job: its assigned agent and
        its model requests."""
        return self.job_row(job_id).get("agent"), self.request_count(job_id)

    # -- requirements --------------------------------------------------------

    def requirements(self) -> str | None:
        """Check 1. None when the run may go on; else what is wrong."""
        self.settings = self.in_pod(
            IN_POD_SETTINGS, {}, step=STEP_SETTINGS, timeout=120
        )
        problem = requirement_problem(self.settings, volumes=self.args.volumes)
        if problem:
            return problem
        model = self.psql(
            f"SELECT count(*) FROM models WHERE model_id = '{self.args.model}';\n",
            step=STEP_MODEL,
        ).strip()
        if model in ("", "0"):
            return f"no model row for --model {self.args.model}"
        user = self.psql(
            f"SELECT id FROM users WHERE email = '{self.args.user}';\n", step=STEP_USER
        ).split()
        if len(user) != 1 or not _UUID.match(user[0]):
            return "--user names no single account"
        self.user_id = user[0]
        images = self.kubectl.run(
            ["get", "deploy,statefulset", "-o"]
            + [
                "jsonpath={.items[*].spec.template.spec.containers[*].image} "
                "{.items[*].spec.template.spec.initContainers[*].image}"
            ],
            step=STEP_IMAGES,
        ).split()
        cpus = self.kubectl.run(
            ["get", "nodes", "-o"]
            + ["jsonpath={.items[*].status.nodeInfo.architecture}"],
            step=STEP_NODES,
        ).split()
        images.append((self.settings.get("env") or {}).get("WORKSPACE_IMAGE") or "")
        for image in sorted(set(images)):
            problem = image_problem(image, set(cpus))
            if problem:
                return problem
        return None

    def settings_line(self) -> str:
        env = self.settings.get("env") or {}
        return (
            f"volumes {'on' if self.args.volumes else 'off'}, idle release on, "
            f"wait {WAIT_MINUTES} min, max failures "
            f"{env.get('CONTAINER_IDLE_RELEASE_MAX_FAILURES') or 'default'}, restore "
            f"attempts {env.get('CONTAINER_RESTORE_MAX_ATTEMPTS') or 'default'}; "
            f"completion commands {'on' if self.completion_commands() else 'off'}; "
            f"the snapshot store answers; model {self.args.model}"
        )

    def completion_commands(self) -> bool:
        """As application/settings.py reads it. Both settings are run: main dev
        has them on, this cluster and the chart have not."""
        env = self.settings.get("env") or {}
        value = env.get("COMPLETION_COMMANDS_ENABLED") or ""
        return value.lower() in ("true", "1", "yes")

    # -- jobs ----------------------------------------------------------------

    def create_job(self, label: str, *, keep: bool = False, datasources=()) -> str:
        """A review job on the stand-in, named after the run."""
        run = f"{self.gate_id}-{label}"
        self.arm(run, "worker-job")
        mark = f" {KEEP_MARK}" if keep else ""
        model = self.args.model
        body: dict[str, Any] = {
            "description": (
                f"E2E-{run} workspace release gate, {label}: write a marker file in "
                f"the workspace, read it back, then complete the job. {self.tag}{mark}"
            ),
            "user_id": self.user_id,
            "execution_lane": "stateless",
            "config_override": {
                "autonomy": "review",
                "llm": {"model": model},
                "auxiliary": {"model": model},
                "scholar": {"enabled": False},
                "memory": {"enabled": False},
                "verification": {"enabled": False},
            },
        }
        if datasources:
            body["datasource_ids"] = list(datasources)
        else:
            body["network_tier"] = "no-internet"
        created = self.api_ok("POST", "/api/jobs", body, step=f"create job {label}")
        created = created if isinstance(created, dict) else {}
        job_id = _uuid(
            created.get("id") or created.get("job_id"), f"create job {label}"
        )
        self.jobs[label] = job_id
        # A person's name wins over a generated one, in either order. The
        # task text carries the tag too, so a rename that never lands still
        # leaves the job findable.
        self.api_retry(
            "PATCH",
            f"/api/jobs/{job_id}",
            {"title": f"wsr gate {label} {self.tag}{mark}"},
            step=f"name job {label}",
            busy=(409,),
            seconds=30,
        )
        print(f"      job {label}: {job_id}")
        return job_id

    def wait_review(self, job_id: str, *, timeout: int = 600) -> None:
        result = self.watch_job(
            job_id,
            until={"status": ["pending_review"]},
            stop={"status": list(TERMINAL)},
            timeout=timeout,
            every=2.0,
            step="wait for pending_review",
        )
        if not result.get("reached"):
            raise GateFailure(
                f"job {_short(job_id)} did not wait for review ({self.describe(result)})"
            )

    def wait_suspended(self, job_id: str, *, timeout: int) -> dict[str, Any]:
        result = self.watch_job(
            job_id,
            until={"workspace_lifecycle.state": ["suspended"]},
            stop={"status": list(TERMINAL)},
            timeout=timeout,
            every=1.0,
            step="wait for the release",
        )
        if not result.get("reached"):
            raise GateFailure(
                f"job {_short(job_id)} not released within {timeout} s "
                f"({self.describe(result)})"
            )
        return result

    def resume(
        self, job_id: str, *, until, stop, timeout: int, step: str
    ) -> dict[str, Any]:
        return self.watch_job(
            job_id,
            act={
                "method": "POST",
                "path": f"/api/jobs/{job_id}/resume",
                "body": {
                    "feedback": "Please add a second marker file and check the first."
                },
            },
            until=until,
            stop=stop,
            timeout=timeout,
            every=0.5,
            step=step,
        )

    def start_batch(self) -> None:
        """The jobs checks 9, 10, 11 and 13 need released: started together
        after check 2, so they sleep while checks 3 to 8 run."""
        for label, keep in (
            ("held", False),
            ("corrupt", False),
            ("cancel", False),
            ("approve", False),
            ("kept", True),
        ):
            try:
                self.create_job(label, keep=keep)
            except GateFailure as error:
                self.batch_errors[label] = str(error)
        try:
            fixture = self.in_pod(
                IN_POD_REPOSITORY,
                {
                    "user": self.user_id,
                    "action": "setup",
                    "repo": repository_name(self.gate_id),
                    "marker": repository_marker(self.gate_id),
                    "name": f"{self.gate_id} repository {self.tag}",
                },
                step="set up the repository fixture",
                timeout=240,
            )
            if fixture.get("error") or not fixture.get("connector"):
                raise GateFailure(
                    f"set up the repository fixture: {fixture.get('error') or 'no connector'}"
                )
            connector = _uuid(fixture["connector"], "set up the repository fixture")
            self.connectors.append(connector)
            self.create_job("repository", datasources=[connector])
        except GateFailure as error:
            self.batch_errors["repository"] = str(error)

    def released_batch_job(self, label: str) -> str:
        if label in self.batch_errors:
            raise GateFailure(f"its job was not made: {self.batch_errors[label]}")
        if label not in self.jobs:
            raise GateFailure("its job was not made")
        job_id = self.jobs[label]
        self.wait_review(job_id, timeout=900)
        self.wait_suspended(job_id, timeout=WAIT_SECONDS + 600)
        return job_id

    # -- checks --------------------------------------------------------------

    def check_2(self) -> str:
        job_id = self.create_job("release")
        self.wait_review(job_id)
        contents = {
            name: secrets.token_hex(16)
            for name in ("committed.txt", "uncommitted.txt", "ignored.log")
        }
        self.files = {
            name: hashlib.sha256(text.encode()).hexdigest()
            for name, text in contents.items()
        }
        pod = self.ready_pod("job", job_id)
        self.claim = self.job_claim(job_id)[0]
        out = self.workspace(
            pod,
            "set -e\ncd ~/workspace\n"
            "printf '\\n%s\\n' 'ignored.log' >> .gitignore\n"
            f"printf '%s' '{contents['committed.txt']}' > committed.txt\n"
            "git add committed.txt .gitignore >/dev/null\n"
            "git -c user.name='workspace release gate' -c user.email=gate@example.invalid "
            "-c commit.gpgsign=false commit -q --no-verify "
            "-m 'workspace release gate: committed.txt' >/dev/null\n"
            f"printf '%s' '{contents['uncommitted.txt']}' > uncommitted.txt\n"
            f"printf '%s' '{contents['ignored.log']}' > ignored.log\n"
            "if git check-ignore -q ignored.log; then echo ignored=yes; else echo ignored=no; fi\n",
            step="write the three files",
        )
        if "ignored=yes" not in out:
            raise GateFailure("ignored.log is not ignored by git")
        result = self.wait_suspended(job_id, timeout=WAIT_SECONDS + 300)
        # Measured in the Pod: from the first poll of the wait to suspended.
        seconds = result["transitions"][-1][0]
        durations = self.release_durations(job_id)
        wanted = self.release_steps()
        missing = [key for key in wanted if key not in durations]
        measured = " ".join(f"{key}={durations.get(key)}" for key in wanted)
        if set(durations) & set(RELEASE_DURATIONS) - set(wanted):
            raise GateFailure(f"a release on a volume copied: {sorted(durations)}")
        if missing:
            raise GateFailure(
                f"suspended after {seconds} s, but durations_ms lacks {missing} "
                f"{DURATIONS_WAIT_SECONDS} s later ({measured})"
            )
        return f"suspended {seconds} s after the wait began; durations_ms {measured}"

    def release_steps(self) -> tuple[str, ...]:
        return VOLUME_RELEASE_DURATIONS if self.args.volumes else RELEASE_DURATIONS

    def release_durations(self, job_id: str) -> dict[str, Any]:
        """The job's ``last_idle_release.durations_ms``, read until all steps
        are there or ``DURATIONS_WAIT_SECONDS`` have passed."""
        end = time.monotonic() + DURATIONS_WAIT_SECONDS
        while True:
            release = self.job_row(job_id).get("last_release")
            durations = (
                release.get("durations_ms") if isinstance(release, dict) else None
            )
            if not isinstance(durations, dict):
                durations = {}
            if all(key in durations for key in self.release_steps()):
                return durations
            if time.monotonic() >= end:
                return durations
            time.sleep(2)

    def released_job(self) -> str:
        job_id = self.jobs.get("release")
        if not job_id or self.results.get("2", ("",))[0] != "PASS":
            raise GateFailure("not run: check 2 did not release its job")
        return job_id

    def check_3(self) -> str:
        job_id = self.released_job()
        if self.args.volumes:
            return self.nothing_copied(job_id)
        manifest = self.in_pod(
            IN_POD_S3, {"action": "manifest", "job": job_id}, step="read the manifest"
        )
        if manifest.get("error"):
            raise GateFailure(f"read the manifest: {manifest['error']}")
        if (
            manifest.get("captured_paths") != CAPTURED_PATHS
            or manifest.get("strict_terminal") is not True
        ):
            raise GateFailure(
                f"captured_paths={manifest.get('captured_paths')} "
                f"strict_terminal={manifest.get('strict_terminal')}"
            )
        return f"captured_paths {CAPTURED_PATHS}, strict_terminal true"

    def nothing_copied(self, job_id: str) -> str:
        """Check 3 on a volume: the store has no archive of the sleeping job,
        and its release names the claim that keeps the files."""
        if self.archive(job_id) is not None:
            raise GateFailure("the job is on a volume, but its home was copied")
        release = self.job_row(job_id).get("last_release") or {}
        if release.get("pvc_uid") != self.claim:
            raise GateFailure(
                f"last_idle_release names the claim {release.get('pvc_uid')}, "
                f"not {self.claim}"
            )
        return f"no archive in the store; the release names the claim {self.claim}"

    def archive(self, job_id: str) -> dict[str, Any] | None:
        """Whether the job's archive in the store is ``readable`` and has the
        file of check 11v (``listed``), when it was ``written``, and how far
        the store's clock is ``behind``; None without an archive."""
        found = self.in_pod(
            IN_POD_S3,
            {"action": "lists", "job": job_id, "file": NOT_PUSHED_IN_ARCHIVE},
            step="look into the job's archive",
        )
        if found.get("error") == "NoSuchKey":
            return None
        if found.get("error"):
            raise GateFailure(f"look into the job's archive: {found['error']}")
        return found

    def job_claim(self, job_id: str) -> tuple[str, str]:
        """The UID of the job's claim, empty when there is none, and when it
        was asked to go, empty if nobody did. Empty in the mode without
        volumes."""
        if not self.args.volumes:
            return "", ""
        uid, _, going = self.kubectl.run(
            ["get", "pvc", self.claim_name(job_id, "job"), "--ignore-not-found"]
            + ["-o", "jsonpath={.metadata.uid} {.metadata.deletionTimestamp}"],
            step="read the job's claim",
        ).partition(" ")
        return uid.strip(), going.strip()

    def same_job_claim(self, job_id: str) -> str:
        """What checks 4 to 6 add to their line on a volume."""
        if not self.args.volumes:
            return ""
        now, going = self.job_claim(job_id)
        if now != self.claim or going:
            raise GateFailure(
                f"another claim: {now or 'none'}{' (going)' if going else ''}, "
                f"was {self.claim}"
            )
        return "; the same claim"

    def check_4(self) -> str:
        job_id = self.released_job()
        pods = self.pods(
            f"app=srw-workspace,srw/job-id={job_id}", step="list the job's Pods"
        )
        status = self.job_row(job_id)["status"]
        if pods or status != "pending_review":
            raise GateFailure(f"{len(pods)} workspace Pod(s), status {status}")
        return "no workspace Pod; status pending_review" + self.same_job_claim(job_id)

    def files_script(self) -> str:
        return (
            "cd ~/workspace\n"
            "for f in committed.txt uncommitted.txt ignored.log; do\n"
            '  if [ -f "$f" ]; then echo "sha $f $(sha256sum < "$f" | cut -d" " -f1)"; '
            'else echo "sha $f missing"; fi\n'
            "done\n"
            'git status --porcelain >/dev/null 2>&1; echo "git_status_rc=$?"\n'
        )

    def file_hashes(self, out: str) -> dict[str, str]:
        found = {}
        for line in out.splitlines():
            parts = line.split()
            if len(parts) == 3 and parts[0] == "sha":
                found[parts[1]] = parts[2]
        return found

    def check_5(self) -> str:
        job_id = self.released_job()
        result = self.resume(
            job_id,
            until={"status": ["processing"]},
            stop={"status": list(TERMINAL)},
            timeout=600,
            step="resume the released job",
        )
        if result.get("act_status") not in (200, 202):
            raise GateFailure(f"Resume answered HTTP {result.get('act_status')}")
        waking = "waking" in self.seen(result, "workspace_lifecycle.state")
        if not result.get("reached"):
            raise GateFailure(f"the job did not run ({self.describe(result)})")
        turn = self.in_pod(
            IN_POD_FIRST_TURN,
            {
                "user": self.user_id,
                "job": job_id,
                "since": result["t0"],
                "notice": VOLUME_NOTICE if self.args.volumes else RESTORED_NOTICE,
                "timeout": 300,
            },
            step="read the first agent turn",
            timeout=480,
        )
        self.wait_review(job_id)
        out = self.workspace(
            self.ready_pod("job", job_id),
            self.files_script(),
            step="read the three files",
        )
        problems = []
        if not waking:
            problems.append("waking was never seen")
        if not turn.get("found"):
            problems.append("no agent turn after the Resume")
        elif turn.get("notice_count") != 1:
            problems.append(
                f"the notice is in the first turn {turn.get('notice_count')} times "
                f"({turn.get('messages')} messages)"
            )
        found = self.file_hashes(out)
        wrong = [
            name for name, digest in self.files.items() if found.get(name) != digest
        ]
        if wrong:
            problems.append(f"bytes differ or missing: {wrong}")
        if "git_status_rc=0" not in out:
            problems.append("git status did not exit 0")
        if problems:
            raise GateFailure("; ".join(problems))
        return (
            f"waking, then running; first agent turn {turn.get('seconds')} s after the "
            "Resume, notice once; the three files intact; git status 0"
            + self.same_job_claim(job_id)
        )

    def check_6(self) -> str:
        job_id = self.released_job()
        if self.results.get("5", ("",))[0] != "PASS":
            raise GateFailure("not run: check 5 did not wake the job")
        self.wait_suspended(job_id, timeout=WAIT_SECONDS + 300)
        before = self.agent_marks(job_id)
        result = self.watch(
            f"/api/jobs/{job_id}/ide",
            fields=["status", "source"],
            act={"method": "POST", "path": f"/api/jobs/{job_id}/ide", "body": {}},
            until={"status": ["active", "failed", "unavailable", "error"]},
            timeout=420,
            every=1.0,
            step="open the job's IDE",
        )
        final = self.last(result)
        problems = []
        if "restoring" not in self.seen(result, "status", act=True):
            problems.append("restoring was never answered")
        if final.get("status") != "active" or final.get("source") != LIVE_WORKSPACE:
            problems.append(
                f"IDE status={final.get('status')} source={final.get('source')}"
            )
        row = self.job_row(job_id)
        if row["status"] != "pending_review":
            problems.append(f"job status {row['status']}")
        if self.agent_marks(job_id) != before:
            problems.append("an agent took the job")
        if final.get("status") == "active":
            out = self.workspace(
                self.ready_pod("job", job_id),
                self.files_script(),
                step="read uncommitted.txt",
            )
            if (
                self.file_hashes(out).get("uncommitted.txt")
                != self.files["uncommitted.txt"]
            ):
                problems.append("uncommitted.txt lost its bytes")
            status, _ = self.api(
                "GET",
                f"/api/ide/{job_id}/proxy/?folder={IDE_FOLDER}",
                step="GET the IDE proxy at the workspace folder",
            )
            if status != 200:
                problems.append(f"the IDE proxy at the folder answered HTTP {status}")
        if problems:
            raise GateFailure("; ".join(problems))
        return (
            "restoring, then active from the live workspace; still pending_review, no "
            f"agent; uncommitted.txt intact{self.same_job_claim(job_id)}; proxy 200"
        )

    def session_queue(self, thread_id: str) -> tuple[str, int, int] | None:
        """The state of the Session's queue, its last input and the last one
        that was answered."""
        found = self.rows(
            "SELECT state, coalesce(input_seq, 0) AS input, coalesce(consumed_seq, 0) "
            f"AS consumed FROM run_queue WHERE unit_id = '{thread_id}'",
            step="read the Session's queue",
        )
        if not found:
            return None
        return found[0]["state"], int(found[0]["input"]), int(found[0]["consumed"])

    def session_turn(self, thread_id: str, run: str, text: str) -> None:
        self.wait_reply(thread_id, self.send_message(thread_id, run, text))

    def send_message(self, thread_id: str, run: str, text: str) -> int:
        """Send a message; the input the queue had before it."""
        before = self.session_queue(thread_id)
        self.api_ok(
            "POST",
            f"/api/persistent/threads/{thread_id}/input",
            {"content": f"E2E-{run} workspace release gate: {text}"},
            step="send a message",
        )
        return before[1] if before else 0

    def wait_reply(self, thread_id: str, previous: int) -> None:
        end = time.time() + 420
        while time.time() < end:
            current = self.session_queue(thread_id)
            if current and current[0] == "parked":
                raise GateFailure("the Session's queue parked")
            if (
                current
                and current[0] == "done"
                and current[1] > previous
                and current[1] == current[2]
            ):
                return
            time.sleep(3)
        raise GateFailure("no reply within 420 s")

    def thread_row(self, thread_id: str) -> dict[str, Any]:
        found = self.rows(
            "SELECT status, execution_lane AS lane, "
            "metadata->'workspace_container'->>'status' AS workspace, "
            "metadata ? '_stateless_workspace_retirement_pending' AS releasing, "
            "metadata->'workspace_container' ? '_runtime_creation' AS creating, "
            "metadata->'last_idle_release'->'durations_ms' AS durations "
            f"FROM threads WHERE id = '{thread_id}'",
            step="read the Session row",
        )
        if not found:
            raise GateFailure("the Session has no row")
        return found[0]

    def wait_thread(
        self,
        thread_id: str,
        want: Callable[[dict], bool],
        *,
        timeout: int,
        what: str,
        every: float = 3,
    ) -> tuple[float, dict[str, Any]]:
        """The seconds until the Session's row is as wanted, and that row."""
        started = time.time()
        while time.time() - started < timeout:
            row = self.thread_row(thread_id)
            if want(row):
                return round(time.time() - started, 1), row
            time.sleep(every)
        row = self.thread_row(thread_id)
        raise GateFailure(
            f"not {what} within {timeout} s (status {row['status']}, workspace {row['workspace']})"
        )

    def session_file(self, thread_id: str, name: str) -> str | None:
        out = self.workspace(
            self.ready_pod("thread", thread_id),
            f'if [ -f "{name}" ]; then sha256sum < "{name}" | cut -d" " -f1; else echo missing; fi\n',
            step="read the Session's file",
        )
        return out.strip() or None

    def open_session(self, label: str) -> SimpleNamespace:
        """A sandbox Session on the stand-in, named after the run."""
        run = f"{self.gate_id}-{label}"
        self.arm(run, "reply")
        model = self.args.model
        created = self.api_ok(
            "POST",
            "/api/persistent/threads",
            {
                "title": f"wsr gate {label} {self.tag}",
                "model": model,
                "datasource_ids": [],
                "config_override": {
                    "workspace": {"backend": "sandbox"},
                    "memory": {"enabled": False},
                    "scholar": {"enabled": False},
                    "auxiliary": {"model": model},
                },
            },
            step="create the Session",
        )
        created = created if isinstance(created, dict) else {}
        thread_id = _uuid(
            created.get("thread_id") or created.get("id"), "create the Session"
        )
        self.sessions.append(thread_id)
        print(f"      Session: {thread_id}")
        return SimpleNamespace(id=thread_id, run=run)

    def first_turn(self, session: SimpleNamespace) -> None:
        """The Session answers once and gets a file. Kept on ``session`` for
        the comparisons: ``file`` and the ``digest`` of its bytes, and the UIDs
        of its ``pod`` and of its ``claim``."""
        lane = self.thread_row(session.id)["lane"]
        if lane != "stateless":
            raise GateFailure(f"the Session runs on the {lane} lane, not stateless")
        self.session_turn(session.id, session.run, "say hello")
        content = secrets.token_hex(16)
        session.file = f"{session.run}.txt"
        session.digest = hashlib.sha256(content.encode()).hexdigest()
        pod, session.pod = self.ready_pod_and_uid("thread", session.id)
        self.workspace(
            pod,
            f"printf '%s' '{content}' > {session.file}\n",
            step="write the Session's file",
        )
        session.claim = self.claim_uid(session.id)

    def claim_uid(self, thread_id: str) -> str:
        """The UID of the Session's claim; empty in the mode without volumes."""
        if not self.args.volumes:
            return ""
        return self.kubectl.run(
            ["get", "pvc", self.claim_name(thread_id, "thread")]
            + ["-o", "jsonpath={.metadata.uid}"],
            step="read the Session's claim",
        ).strip()

    @staticmethod
    def claim_name(owner_id: str, kind: str) -> str:
        """As container_provisioner._pvc_name_for names it."""
        prefix = "pvc-workspace-" if kind == "job" else "pvc-ws-thread-"
        return prefix + owner_id[:12]

    def claims_left(self, claims: list[str]) -> int:
        """How many of these claims are still there after a minute."""
        if not self.args.volumes or not claims:
            return 0
        end = time.time() + 60
        while True:
            left = self.kubectl.run(
                ["get", "pvc", *claims, "--ignore-not-found", "-o", "name"],
                step="look for the run's claims",
            ).split()
            if not left or time.time() > end:
                return len(left)
            time.sleep(3)

    def same_claim(self, session: SimpleNamespace, when: str) -> None:
        now = self.claim_uid(session.id)
        if now != session.claim:
            raise GateFailure(
                f"another claim {when}: {now or 'none'}, was {session.claim}"
            )

    @staticmethod
    def session_asleep(row: dict[str, Any]) -> bool:
        """Its release is over too: the row says suspended before that."""
        return (
            row["status"] == "suspended"
            and row["workspace"] == "suspended"
            and not row["releasing"]
        )

    def sleep(self, session: SimpleNamespace) -> tuple[float, dict[str, Any]]:
        """Wait until the Session sleeps, by its row and by the cluster: no Pod,
        and on a volume the same claim and nothing copied. The seconds it took,
        and its durations_ms."""
        seconds, row = self.wait_thread(
            session.id,
            self.session_asleep,
            timeout=WAIT_SECONDS + 300,
            what="suspended",
        )
        pods = self.pods(
            f"srw/thread-id={session.id}", step="look for the Session's Pod"
        )
        if pods:
            raise GateFailure(
                "asleep, but its Pod is there: "
                + ", ".join(pod["metadata"]["name"] for pod in pods)
            )
        self.same_claim(session, "asleep")
        durations = row["durations"] or {}
        copied = sorted({"capture", "verify"} & set(durations))
        if self.args.volumes and copied:
            raise GateFailure(
                f"a release on a volume copied: durations_ms has {', '.join(copied)}"
            )
        return seconds, durations

    def woken(self, session: SimpleNamespace) -> None:
        """After a wake: another Pod than before, the file, the same claim."""
        _, pod = self.ready_pod_and_uid("thread", session.id)
        if pod == session.pod:
            raise GateFailure(f"after the wake it is in the old Pod ({pod})")
        session.pod = pod
        if self.session_file(session.id, session.file) != session.digest:
            raise GateFailure("after the wake the file is missing or changed")
        self.same_claim(session, "after the wake")

    def remove_checked_session(self, thread_id: str) -> None:
        """Gone before check 9 takes the store away, so its own release cannot
        fall into the outage. Cleanup tries again if this fails."""
        try:
            self.remove_session(thread_id)
        except GateFailure as error:
            self.note(f"the Session stays until cleanup: {error}")

    def check_8(self) -> str:
        session = self.open_session("session")
        try:
            self.first_turn(session)
            asleep, durations = self.sleep(session)
            wanted = self.release_steps()
            measured = " ".join(f"{key}={durations[key]}" for key in sorted(durations))
            if set(durations) != set(wanted):
                raise GateFailure(
                    f"durations_ms of the release has {measured or 'nothing'}, "
                    f"not {', '.join(wanted)}"
                    + (
                        "; perhaps a later pass finished it; run it again"
                        if set(durations) < set(wanted)
                        else ""
                    )
                )
            self.session_turn(session.id, session.run, "one more")
            self.woken(session)
            status = self.api_retry(
                "DELETE",
                f"/api/persistent/threads/{session.id}",
                step="end the Session",
                busy=(409,),
            )
            if status != 200:
                raise GateFailure(f"End answered HTTP {status}")
            self.wait_thread(
                session.id,
                lambda row: row["status"] == "ended",
                timeout=180,
                what="ended",
            )
            self.api_ok(
                "POST",
                f"/api/persistent/threads/{session.id}/resume",
                {},
                step="resume the Session",
            )
            self.session_turn(session.id, session.run, "after the Resume")
            if self.session_file(session.id, session.file) != session.digest:
                raise GateFailure("after End and Resume the file is missing or changed")
        finally:
            self.remove_checked_session(session.id)
        return (
            f"suspended {asleep} s after its reply, its Pod gone; durations_ms "
            f"{measured}; a message woke it in a new Pod with the file"
            + (f" on the same claim ({session.claim})" if session.claim else "")
            + "; End and Resume kept it"
        )

    def let_the_jobs_sleep(self) -> None:
        """A restart would also cut the release of a job that later checks
        need, and such a release stays open for 15 minutes."""
        for label in list(self.jobs):
            try:
                self.released_batch_job(label)
            except GateFailure as error:
                self.note(f"job {label}, before the restart: {error}")

    @staticmethod
    def release_open(row: dict[str, Any]) -> bool:
        return row["status"] == "suspended" and row["releasing"]

    @staticmethod
    def wake_open(row: dict[str, Any]) -> bool:
        """Its new Pod is being made, or its files are on their way into it."""
        return row["workspace"] != "ready" and (
            row["creating"] or row["workspace"] == "restoring"
        )

    def stopped_while(self, thread_id: str, open_: Callable[[dict], bool]) -> bool:
        """Stop the orchestrator and start a new one. Whether the Session's row
        still said ``open_`` while none lived: only then was something cut.

        A restart alone cuts nothing: the old Pod works on through its drain
        (``orchestrator.preStopDrainSeconds``, 15 s), and a release takes 13 s.
        So it is stopped at once first, as by a crash, whatever its name is by
        now.
        """
        try:
            # Returns once it is gone. The one made in its place takes longer to
            # start than this read.
            self.kubectl.run(
                ["delete", "pod", "-l", ORCHESTRATOR_SELECTOR, "--grace-period=1"],
                step=STEP_STOP,
            )
            return open_(self.thread_row(thread_id))
        finally:
            self.kubectl.run(["rollout", "restart", ORCHESTRATOR], step=STEP_RESTART)
            self.kubectl.run(
                ["rollout", "status", ORCHESTRATOR, "--timeout=300s"],
                step=STEP_ROLLOUT,
                timeout=330,
            )

    def cut_wake(self, session: SimpleNamespace) -> bool:
        """Wake the Session and stop the orchestrator meanwhile. Whether the
        wake was cut; it must succeed either way."""
        before = self.send_message(session.id, session.run, "wake up")
        _, row = self.wait_thread(
            session.id,
            lambda row: self.wake_open(row) or row["workspace"] == "ready",
            timeout=120,
            what="being woken",
            every=0.3,
        )
        cut = self.wake_open(row) and self.stopped_while(session.id, self.wake_open)
        self.wait_reply(session.id, before)
        self.woken(session)
        return cut

    def check_8r(self) -> str:
        self.let_the_jobs_sleep()
        session = self.open_session("session-restart")
        try:
            self.first_turn(session)
            self.wait_thread(
                session.id,
                self.release_open,
                timeout=WAIT_SECONDS + 300,
                what="going to sleep",
                every=0.3,
            )
            if not self.stopped_while(session.id, self.release_open):
                raise GateFailure(
                    "the release was over before the orchestrator stopped: "
                    "not proven, run it again"
                )
            asleep, _ = self.sleep(session)
            wake = 1
            while not self.cut_wake(session):
                if wake == WAKES:
                    raise GateFailure(
                        f"{WAKES} wakes were over before the orchestrator stopped: "
                        "not proven, run it again"
                    )
                self.note(f"wake {wake} was over before the orchestrator stopped")
                self.sleep(session)
                wake += 1
        finally:
            self.remove_checked_session(session.id)
        return (
            f"the sleep was cut, and over {asleep} s after the new orchestrator was "
            f"there, its Pod gone; wake {wake} was cut, and it answered in a new Pod "
            "with the file"
            + (f" on the same claim ({session.claim})" if session.claim else "")
        )

    def check_9(self) -> str:
        held = self.released_batch_job("held")
        down = self.store_down_job()
        try:
            # Inside the try: a deny that times out may still have applied,
            # and deny_store records the rights before it sends the deny.
            self.deny_store()
            not_released = self.expect_not_released(down)
            wake_held = self.expect_wake_held(held)
        finally:
            self.give_store_back()
        restored = self.expect_restored(held)
        return f"{not_released}; {wake_held}; {restored}"

    def store_down_job(self) -> str:
        """A job that waits with a live workspace and a ``sleep 9999`` in it,
        made before the store goes away so its creation does not meet it."""
        job_id = self.create_job("store-down")
        self.wait_review(job_id)
        pod = self.ready_pod("job", job_id)
        self.workspace(
            pod,
            f"setsid sh -c 'echo $$ > /tmp/{self.gate_id}-sleep.pid; exec sleep 9999' "
            ">/dev/null 2>&1 < /dev/null &\nsleep 1\n",
            step="start sleep 9999",
        )
        if not self.sleep_alive(job_id):
            raise GateFailure("sleep 9999 did not start in the store-down job")
        return job_id

    def sleep_alive(self, job_id: str) -> bool:
        out = self.workspace(
            self.ready_pod("job", job_id, timeout=30),
            f"pid=$(cat /tmp/{self.gate_id}-sleep.pid 2>/dev/null)\n"
            'if [ -n "$pid" ] && [ -r "/proc/$pid/cmdline" ] && '
            "[ \"$(tr '\\0' ' ' < \"/proc/$pid/cmdline\")\" = 'sleep 9999 ' ]; "
            "then echo alive=yes; else echo alive=no; fi\n",
            step="look for sleep 9999",
        )
        return "alive=yes" in out

    def deny_store(self) -> None:
        bucket = str(self.settings.get("bucket") or "")
        if not _BUCKET.match(bucket):
            raise GateFailure("the snapshot bucket's name is not usable")
        key = store_key(
            self.garage(["key", "list"], step=STEP_KEYS),
            str(self.settings.get("key_digest") or ""),
        )
        if key is None:
            raise GateFailure(
                "the orchestrator's store key is not in Garage's key list"
            )
        rights = key_rights(
            self.garage(["bucket", "info", bucket], step=STEP_RIGHTS), key
        )
        if "R" not in rights:
            raise GateFailure(
                f"the store key has rights {rights or 'none'}; the gate wants R"
            )
        self.store_key = key
        # Recorded before the deny: whatever happens next, the store is given back.
        self.store_denied = rights
        self.garage(
            ["bucket", "deny", "--read", "--write", bucket, "--key", key],
            step=STEP_DENY,
        )
        self.note(
            f"store key {key[:8]}… denied read and write on {bucket} (had {rights})"
        )

    def give_store_back(self) -> None:
        if self.store_denied is None:
            return
        rights, key = self.store_denied, self.store_key
        bucket = str(self.settings.get("bucket"))
        flags = [
            flag
            for letter, flag in (("R", "--read"), ("W", "--write"))
            if letter in rights
        ]
        if flags:
            self.garage(
                ["bucket", "allow", *flags, bucket, "--key", key], step=STEP_ALLOW
            )
        self.store_denied = None
        now = key_rights(self.garage(["bucket", "info", bucket], step=STEP_RIGHTS), key)
        if now != rights:
            raise GateFailure(
                f"the store key has {now or 'no'} rights after the give-back, had {rights}"
            )
        self.note(f"store key {key[:8]}… given back its rights ({rights})")

    def expect_not_released(self, job_id: str) -> str:
        end = time.time() + WAIT_SECONDS + 300
        release: dict[str, Any] = {}
        while time.time() < end:
            release = self.job_row(job_id).get("last_release") or {}
            if release.get("reason"):
                break
            time.sleep(5)
        problems = []
        if release.get("reason") != STORE_UNREACHABLE:
            problems.append(f"last_idle_release reason {release.get('reason')}")
        if "quiesce" in (release.get("durations_ms") or {}):
            problems.append("the workspace was quiesced")
        try:
            alive = self.sleep_alive(job_id)
        except GateFailure as error:
            alive = False
            problems.append(f"its workspace is not reachable ({error})")
        if not alive:
            problems.append("sleep 9999 did not survive")
        if problems:
            raise GateFailure("store-down job: " + "; ".join(problems))
        return (
            "waiting job not released (store_unreachable, no quiesce, sleep 9999 alive)"
        )

    def expect_wake_held(self, job_id: str) -> str:
        before = self.agent_marks(job_id)
        result = self.resume(
            job_id,
            until={"workspace_lifecycle.state": ["wake_held"]},
            stop={"status": list(TERMINAL) + ["processing"]},
            timeout=600,
            step="resume the released job under the outage",
        )
        # The status from the moment the wake is seen (the Resume has taken
        # effect) to the hold: one value, never an end.
        transitions = [fields for _, fields in result.get("transitions") or []]
        woken = next(
            (
                index
                for index, fields in enumerate(transitions)
                if fields.get("workspace_lifecycle.state") == "waking"
            ),
            0,
        )
        statuses = {
            fields.get("status")
            for fields in transitions[woken:]
            if fields.get("status")
        }
        problems = []
        if not result.get("reached"):
            problems.append(f"not wake_held ({self.describe(result)})")
        if len(statuses) != 1 or statuses & set(TERMINAL):
            problems.append(f"status went {sorted(statuses)}")
        if self.agent_marks(job_id) != before:
            problems.append("an agent took the job")
        if problems:
            raise GateFailure("held job: " + "; ".join(problems))
        reason = self.last(result).get("workspace_lifecycle.reason_code")
        return f"resumed job wake_held after {result.get('elapsed')} s ({reason}), status kept"

    def expect_restored(self, job_id: str) -> str:
        result = self.resume(
            job_id,
            until={"status": ["processing"]},
            stop={"status": list(TERMINAL)},
            timeout=600,
            step="resume the held job",
        )
        restore = self.job_row(job_id).get("restore") or {}
        if not result.get("reached") or restore.get("held") is True:
            raise GateFailure(f"held job not restored ({self.describe(result)})")
        return (
            f"after the give-back it was restored and ran ({result.get('elapsed')} s)"
        )

    def check_10(self) -> str:
        job_id = self.released_batch_job("corrupt")
        written = self.in_pod(
            IN_POD_S3,
            {"action": "corrupt", "job": job_id},
            step="overwrite the archive",
        )
        if not written.get("written"):
            raise GateFailure(
                f"overwrite the archive: {written.get('error') or 'nothing written'}"
            )
        before = self.agent_marks(job_id)
        result = self.resume(
            job_id,
            until={"workspace_lifecycle.state": ["wake_held"]},
            stop={"status": list(TERMINAL) + ["processing"]},
            timeout=600,
            step="resume the job with the corrupt archive",
        )
        final = self.last(result)
        problems = []
        if not result.get("reached"):
            problems.append(f"not wake_held ({self.describe(result)})")
        elif final.get("workspace_lifecycle.reason_code") != RESTORE_FAILED:
            problems.append(f"reason {final.get('workspace_lifecycle.reason_code')}")
        status = self.job_row(job_id)["status"]
        if status in TERMINAL:
            problems.append(f"status {status}")
        if self.agent_marks(job_id) != before:
            problems.append("an agent took the job")
        if problems:
            raise GateFailure("; ".join(problems))
        return f"wake_held (restore_failed) after {result.get('elapsed')} s; status {status}; no agent"

    def delete_job(self, job_id: str, *, step: str) -> bool:
        status = self.api_retry("DELETE", f"/api/jobs/{job_id}", step=step)
        gone = not self.rows(
            f"SELECT 1 FROM jobs WHERE id = '{_uuid(job_id, 'job')}'",
            step="look for the job",
        )
        return status in (200, 204, 404) and gone

    def end_job(self, job_id: str, how: str) -> list[str]:
        """Cancel or approve a waiting job and wait for its end; what is wrong."""
        problems = []
        if how == "cancel":
            want = "cancelled"
            status = self.api_retry(
                "PUT", f"/api/jobs/{job_id}/cancel", step="cancel the waiting job"
            )
        else:
            want = "completed"
            status = self.api_retry(
                "POST",
                f"/api/jobs/{job_id}/approve",
                {},
                step="approve the waiting job",
                busy=(409, 503),
            )
        if status != 200:
            problems.append(f"{how} answered HTTP {status}")
        result = self.watch_job(
            job_id,
            until={"status": [want]},
            stop={"status": list(TERMINAL)},
            timeout=300,
            every=1.0,
            step="wait for the end",
        )
        if self.last(result).get("status") != want:
            problems.append(
                f"{_short(job_id)} is {self.last(result).get('status')}, not {want}"
            )
        return problems

    def check_11a(self) -> str:
        cancel = self.released_batch_job("cancel")
        approve = self.released_batch_job("approve")
        problems = self.end_job(cancel, "cancel") + self.end_job(approve, "approve")
        if problems:
            raise GateFailure("; ".join(problems))
        for job_id in (cancel, approve):
            if not self.delete_job(job_id, step="delete the ended job"):
                problems.append(f"{_short(job_id)} could not be deleted")
        if problems:
            raise GateFailure("; ".join(problems))
        return "cancelled and approved while released; both deleted"

    def check_11v(self) -> str:
        # One after the other: each has its file before it can fall asleep.
        asleep = []
        for how in ENDS:
            job_id = self.create_job(f"asleep-{how}")
            asleep.append((job_id, how, self.write_not_pushed(job_id)))
        for job_id, _, _ in asleep:
            self.wait_suspended(job_id, timeout=WAIT_SECONDS + 300)
        seconds = [self.saved_before_its_claim_goes(*job) for job in asleep]
        # One after the other: it has to end within the wait, with its Pod.
        for how in ENDS:
            job_id = self.create_job(f"awake-{how}")
            claim = self.write_not_pushed(job_id)
            if not self.pods(
                f"app=srw-workspace,srw/job-id={job_id}", step="list the job's Pods"
            ):
                raise GateFailure(f"job {_short(job_id)} has no Pod any more")
            seconds.append(self.saved_before_its_claim_goes(job_id, how, claim))
        return (
            "four jobs ended (asleep: cancelled, approved; with a live Pod: cancelled, "
            "approved): each archive lists the file that was never pushed, and the "
            f"claim went after it, {', '.join(map(str, seconds))} s after the end"
        )

    def write_not_pushed(self, job_id: str) -> str:
        """Once the job waits: a file that is only on its volume. Its claim."""
        self.wait_review(job_id)
        self.workspace(
            self.ready_pod("job", job_id),
            f"printf '%s' '{secrets.token_hex(16)}' > {NOT_PUSHED}\n",
            step="write the file that is not pushed",
        )
        claim, going = self.job_claim(job_id)
        if not claim or going:
            raise GateFailure(f"job {_short(job_id)} has no claim")
        return claim

    @contextlib.contextmanager
    def meanwhile(self, *looks: Callable[[], None]) -> Iterator[None]:
        """Run each look again and again, in a thread of its own, until the
        block is left. A look that fails is one look less: who needs the last
        one takes it after the block and gets its failure."""
        over = threading.Event()

        def again(look: Callable[[], None]) -> None:
            while not over.is_set():
                with contextlib.suppress(GateFailure):
                    look()
                over.wait(LOOK_PAUSE_SECONDS)

        threads = [
            threading.Thread(target=again, args=(look,), daemon=True) for look in looks
        ]
        for thread in threads:
            thread.start()
        try:
            yield
        finally:
            over.set()
            for thread in threads:
                thread.join()

    def look_at_claim(self, job_id: str, seen: EndSeen) -> None:
        if seen.went is not None:
            return
        began = time.time()
        now, going = self.job_claim(job_id)
        if now == seen.claim and not going:
            seen.stood = began
            return
        if now == seen.claim:
            seen.marked = datetime.fromisoformat(going).timestamp()
        seen.other = now if now != seen.claim else ""
        seen.went = time.time()

    def look_at_archive(self, job_id: str, seen: EndSeen) -> None:
        if seen.written is not None:
            return
        seen.archive = self.archive(job_id)
        if seen.archive and seen.archive["readable"] and seen.archive["listed"]:
            seen.saved = time.time()
            seen.written, seen.behind = seen.archive["written"], seen.archive["behind"]

    def saved_before_its_claim_goes(self, job_id: str, how: str, claim: str) -> int:
        """End the job and prove that its archive had the file while its claim
        was still there; the seconds until the claim went.

        Both are watched from before the end is asked for: with a live Pod the
        whole end, the save and the delete, happens inside that one request.
        """
        what = f"job {_short(job_id)} ({how}): its claim"
        seen = EndSeen(claim=claim)
        started = time.time()
        with self.meanwhile(
            lambda: self.look_at_claim(job_id, seen),
            lambda: self.look_at_archive(job_id, seen),
        ):
            problems = self.end_job(job_id, how)
            if problems:
                raise GateFailure("; ".join(problems))
            ended = time.time()
            while seen.went is None and time.time() - ended < CLAIM_WAIT_SECONDS:
                time.sleep(1)
        self.look_at_claim(job_id, seen)
        self.look_at_archive(job_id, seen)
        if seen.other:
            raise GateFailure(f"{what} is another claim: {seen.other}, was {claim}")
        if seen.went is None:
            raise GateFailure(
                f"{what} is still there {CLAIM_WAIT_SECONDS} s after the end; archive: "
                f"{seen.archive or 'none'}"
            )
        if seen.archive is None:
            raise GateFailure(f"{what} went, and the store has no archive")
        if not seen.archive["readable"]:
            raise GateFailure(f"{what} went, and its archive cannot be read")
        if not seen.archive["listed"]:
            raise GateFailure(f"{what} went, and its archive does not list the file")
        order = seen.order()
        if order == "claim first":
            raise GateFailure(f"{what} went before its files were saved")
        if order != "saved first":
            raise GateFailure(
                f"{what} went, and the store has the file: order not seen, not "
                "proven, run it again"
            )
        return round(seen.went - started)

    def check_13(self) -> str:
        job_id = self.released_batch_job("repository")
        result = self.resume(
            job_id,
            until={"status": ["processing"]},
            stop={"status": list(TERMINAL)},
            timeout=600,
            step="resume the repository job",
        )
        if not result.get("reached"):
            raise GateFailure(f"the job did not run ({self.describe(result)})")
        # The agent's next turn has attached the workspace once it waits again.
        self.wait_review(job_id)
        repo = repository_name(self.gate_id)
        out = self.workspace(
            self.ready_pod("job", job_id),
            "cd ~/workspace\n"
            "for d in repos/*/; do\n"
            '  [ -d "$d.git" ] || continue\n'
            '  url=$(git -C "$d" remote get-url origin 2>/dev/null)\n'
            f'  case "$url" in *{repo}*) ;; *) continue ;; esac\n'
            '  GIT_TERMINAL_PROMPT=0 timeout 90 git -C "$d" fetch -q </dev/null >/dev/null 2>&1\n'
            '  echo "fetch_rc=$?"\n'
            '  echo "remote=$url"\n'
            "  break\n"
            "done\n",
            step="fetch in the repository checkout",
            timeout=180,
        )
        lines = dict(line.split("=", 1) for line in out.splitlines() if "=" in line)
        if "fetch_rc" not in lines:
            raise GateFailure("no checkout of the fixture repository under repos/")
        if lines["fetch_rc"] != "0":
            raise GateFailure(
                f"git fetch exited {lines['fetch_rc']}; remote {remote_shape(lines.get('remote', ''))}"
            )
        return "after the restore and the agent's next turn, git fetch in repos/ works"

    # -- cleanup -------------------------------------------------------------

    def remove_session(self, thread_id: str) -> bool:
        thread_id = _uuid(thread_id, "Session")
        status = self.api_retry(
            "DELETE",
            f"/api/persistent/threads/{thread_id}?permanent=true&force=true",
            step="delete the Session",
            busy=(409,),
        )
        gone = not self.rows(
            f"SELECT 1 FROM threads WHERE id = '{thread_id}'",
            step="look for the Session",
        )
        if not gone:
            self.note(f"Session {_short(thread_id)} not deleted (HTTP {status})")
        return gone

    def remove_job(self, job_id: str) -> bool:
        if not self.rows(
            f"SELECT 1 FROM jobs WHERE id = '{_uuid(job_id, 'job')}'",
            step="look for the job",
        ):
            return True
        if self.job_row(job_id)["status"] not in TERMINAL:
            self.api_retry(
                "PUT", f"/api/jobs/{job_id}/cancel", step="cancel the job", seconds=120
            )
            end = time.time() + 180
            while time.time() < end and self.job_row(job_id)["status"] not in TERMINAL:
                time.sleep(3)
        return self.delete_job(job_id, step="delete the job")

    def run_objects(
        self, *, from_memory: bool
    ) -> tuple[list[str], list[str], list[str], list[str]]:
        """Jobs to remove, jobs kept, Sessions and connectors of this run.

        ``from_memory`` adds the ids this run made to what the database
        holds (what to remove, so that nothing the run made is missed); the
        recount after the removal leaves it out and counts only what the
        database still holds. The job kept for 11b is left out either way.
        """
        jobs = self.rows(
            "SELECT id::text AS id, (coalesce(title, '') LIKE '%" + KEEP_MARK + "%' OR "
            "description LIKE '%" + KEEP_MARK + "%') AS kept FROM jobs WHERE "
            f"coalesce(title, '') LIKE '%{self.tag}%' OR description LIKE '%{self.tag}%'",
            step="find the run's jobs",
        )
        threads = self.rows(
            f"SELECT id::text AS id FROM threads WHERE title LIKE '%{self.tag}%'",
            step="find the run's Sessions",
        )
        connectors = self.rows(
            f"SELECT id::text AS id FROM datasources WHERE name LIKE '{self.gate_id} %'",
            step="find the run's connectors",
        )
        kept_ids = {row["id"] for row in jobs if row["kept"]}
        if "kept" in self.jobs:
            kept_ids.add(self.jobs["kept"])
        job_ids = {row["id"] for row in jobs}
        thread_ids = {row["id"] for row in threads}
        connector_ids = {row["id"] for row in connectors}
        if from_memory:
            job_ids |= set(self.jobs.values())
            thread_ids |= set(self.sessions)
            connector_ids |= set(self.connectors)
        return (
            sorted(job_ids - kept_ids),
            sorted(kept_ids),
            sorted(thread_ids),
            sorted(connector_ids),
        )

    def remove_run_objects(self) -> bool:
        remove, _kept, threads, connectors = self.run_objects(from_memory=True)
        self.removed_ids = (list(remove), list(threads))
        ok = True
        for thread_id in threads:
            ok = (
                self.step_ok(
                    lambda t=thread_id: self.remove_session(t),
                    f"Session {_short(thread_id)}",
                )
                and ok
            )
        for job_id in remove:
            ok = (
                self.step_ok(
                    lambda j=job_id: self.remove_job(j), f"job {_short(job_id)}"
                )
                and ok
            )
        fixture = self.in_pod(
            IN_POD_REPOSITORY,
            {
                "user": self.user_id,
                "action": "cleanup",
                "connectors": connectors,
                "repo": repository_name(self.gate_id),
                "marker": repository_marker(self.gate_id),
            },
            step="remove the repository fixture",
            timeout=240,
        )
        if fixture.get("error") or fixture.get("repository") is not True:
            self.note("the repository fixture was not removed")
            ok = False
        left_jobs, _kept, left_threads, left_connectors = self.run_objects(
            from_memory=False
        )
        left_claims = self.claims_left(
            [self.claim_name(thread_id, "thread") for thread_id in threads]
            + [self.claim_name(job_id, "job") for job_id in remove]
        )
        if left_jobs or left_threads or left_connectors or left_claims:
            self.note(
                f"left: {len(left_jobs)} job(s), {len(left_threads)} Session(s), "
                f"{len(left_connectors)} connector(s), {left_claims} claim(s)"
            )
            ok = False
        return ok

    def step_ok(self, step: Callable[[], bool], what: str) -> bool:
        try:
            if step():
                self.note(f"removed {what}")
                return True
        except GateFailure as error:
            self.note(f"{what}: {error}")
        self.cleanup_failed.append(what)
        return False

    def cleanup(self) -> None:
        try:
            self.give_store_back()
        except GateFailure as error:
            self.cleanup_failed.append(str(error))
            print(
                f"  FAIL  {error}; give it back by hand: garage bucket allow --read --write"
            )
        try:
            if not self.remove_run_objects():
                self.cleanup_failed.append("the run's objects")
        except GateFailure as error:
            self.cleanup_failed.append(str(error))
            print(f"  FAIL  cleanup stopped: {error}")
        if self.cleanup_failed:
            volumes = " --volumes" if self.args.volumes else ""
            print(f"  FAIL  cleanup; later: --gate-id {self.gate_id} --sweep{volumes}")
        else:
            kept = "" if self.args.volumes else " but the job kept for 11b"
            print(f"  PASS  nothing of the run is left{kept}")

    def sweep(self) -> int:
        """Clean up after an interrupted run with this gate id."""
        self.settings = self.in_pod(
            IN_POD_SETTINGS, {}, step=STEP_SETTINGS, timeout=120
        )
        user = self.psql(
            f"SELECT id FROM users WHERE email = '{self.args.user}';\n", step=STEP_USER
        ).split()
        self.user_id = user[0] if len(user) == 1 and _UUID.match(user[0]) else ""
        bucket = str(self.settings.get("bucket") or "")
        key = store_key(
            self.garage(["key", "list"], step=STEP_KEYS),
            str(self.settings.get("key_digest") or ""),
        )
        if key and _BUCKET.match(bucket):
            rights = key_rights(
                self.garage(["bucket", "info", bucket], step=STEP_RIGHTS), key
            )
            if "R" not in rights or "W" not in rights:
                # The rights before the run are not known here; the
                # orchestrator's own key needs both to work at all.
                self.garage(
                    ["bucket", "allow", "--read", "--write", bucket, "--key", key],
                    step=STEP_ALLOW,
                )
                self.note(
                    f"store key {key[:8]}… had {rights or 'no'} rights; given read and write"
                )
        print("cleanup:")
        self.cleanup()
        self.print_inventory(None, self.inventory())
        return 1 if self.cleanup_failed else 0

    # -- outside the run -----------------------------------------------------

    def inventory(self) -> dict[str, str]:
        """What must be the same after the run: one short line each; and what
        the store still has of the run itself, as a run that was killed in the
        middle of a save can leave it."""
        removed_jobs, removed_threads = self.removed_ids
        run_jobs = set(self.jobs.values()) | set(removed_jobs)
        run_threads = set(self.sessions) | set(removed_threads)
        found: dict[str, str] = {}

        def read(name: str, how: Callable[[], str]) -> None:
            try:
                found[name] = how()
            except GateFailure as error:
                found[name] = f"unreadable ({error})"

        read(
            "model rows",
            lambda: self.psql(
                "SELECT count(*) || ' rows ' || coalesce(left(md5(string_agg(m::text, '|' "
                "ORDER BY m.id)), 12), '-') FROM models m;\n",
                step="read the model rows",
            ).strip(),
        )
        read("store key rights", self.store_rights)
        skip = [f"jobs/{i}/" for i in sorted(run_jobs)] + [
            f"threads/{i}/" for i in sorted(run_threads)
        ]
        own: dict[str, int] = {}

        def objects() -> str:
            answer = self.in_pod(
                IN_POD_S3,
                {"action": "inventory", "skip": skip},
                step="list the store",
                timeout=600,
            )
            if answer.get("error"):
                raise GateFailure(f"list the store: {answer['error']}")
            own.update(answer["own"])
            return f"{answer['count']} objects {answer['digest']}"

        read("S3 objects outside the run", objects)
        own.pop(f"jobs/{self.jobs.get('kept')}/", None)  # asleep there on purpose
        if own:
            found["S3 objects of the run that are left"] = ", ".join(
                f"{count} under {prefix}" for prefix, count in sorted(own.items())
            )
        not_ours = f"NOT (coalesce(title, '') LIKE '%{self.tag}%' OR description LIKE '%{self.tag}%')"
        read(
            "jobs not created by the run",
            lambda: self.psql(
                "SELECT count(*) || ' jobs ' || coalesce(left(md5(string_agg(id::text, ',' "
                f"ORDER BY id)), 12), '-') FROM jobs WHERE {not_ours};\n",
                step="read the other jobs",
            ).strip(),
        )
        read(
            "Sessions not created by the run",
            lambda: self.psql(
                "SELECT count(*) || ' Sessions ' || coalesce(left(md5(string_agg(id::text, ',' "
                f"ORDER BY id)), 12), '-') FROM threads WHERE coalesce(title, '') NOT LIKE "
                f"'%{self.tag}%';\n",
                step="read the other Sessions",
            ).strip(),
        )
        return found

    def store_rights(self) -> str:
        bucket = str(self.settings.get("bucket") or "")
        key = store_key(
            self.garage(["key", "list"], step=STEP_KEYS),
            str(self.settings.get("key_digest") or ""),
        )
        if not key or not _BUCKET.match(bucket):
            return "unreadable (no store key)"
        return (
            key_rights(self.garage(["bucket", "info", bucket], step=STEP_RIGHTS), key)
            or "none"
        )

    @staticmethod
    def print_inventory(before: dict[str, str] | None, after: dict[str, str]) -> None:
        print(
            "outside the run"
            + (" (before -> after):" if before is not None else " (now):")
        )
        for name, now in after.items():
            if before is None:
                print(f"      {name}: {now}")
            else:
                was = before.get(name, "-")
                print(
                    f"      {name}: {was} -> {now}  {'same' if was == now else 'DIFFERS'}"
                )

    # -- the run -------------------------------------------------------------

    def run_checks(self) -> None:
        planned = {check_id for check_id, _, _ in plan_of(self.args.volumes)}
        for check_id in AUTOMATED:
            if check_id not in planned:
                continue
            if check_id == "3" and not self.args.volumes:
                self.start_batch()
            try:
                detail = getattr(self, f"check_{check_id}")()
                self.report(check_id, "PASS", detail)
            except GateFailure as error:
                self.report(check_id, "FAIL", str(error))
            except Exception as error:  # noqa: BLE001 - reported by type only
                self.report(check_id, "FAIL", f"stopped: {type(error).__name__}")

    def summary(self) -> bool:
        print("summary:")
        kept = self.jobs.get("kept")
        plan = plan_of(self.args.volumes)
        for check_id, mode, text in plan:
            verdict, detail = self.results.get(
                check_id, ("MANUAL", text) if mode == "manual" else ("FAIL", "not run")
            )
            print(f"{check_id:>4}. {verdict:<6} {detail}")
        if kept:
            print(
                f"The job kept for 7 and 11b: {kept} (delete it only once the P1 is fixed)."
            )
        failed = [c for c, (v, _) in self.results.items() if v == "FAIL"]
        if failed or self.cleanup_failed:
            print(
                f"FAILED: check(s) {', '.join(failed) or 'none'}; cleanup {'failed' if self.cleanup_failed else 'ok'}"
            )
            return False
        manual = any(mode == "manual" for _, mode, _ in plan)
        print(
            "PASSED (automated checks)"
            + ("; now run the MANUAL steps by hand" if manual else "")
        )
        return True


# ---------------------------------------------------------------------------
# The plan and main
# ---------------------------------------------------------------------------


def print_plan(volumes: bool) -> None:
    print(
        f"k3d workspace release gate (dry run; nothing is touched). "
        f"context {CONTEXT}, namespace {NAMESPACE}."
    )
    print(
        "Needs in the orchestrator Pod: WORKSPACE_PVC_ENABLED="
        f"{'true' if volumes else 'false'}, "
        "CONTAINER_IDLE_RELEASE_ENABLED=true, CONTAINER_IDLE_RELEASE_WAIT_MINUTES=2 "
        "(values or ConfigMap srw-config; the check reads the Pod's environment), the "
        "bundled object store, and the model stand-in below."
    )
    print("Plan:")
    for check_id, mode, text in plan_of(volumes):
        print(f"{check_id:>4}. [{mode}] {text}")
    print(
        f"The model stand-in. The gate deploys no model: --model names an existing row "
        f"(default {DEFAULT_MODEL}). Deploy it from {STAGE3_EVIDENCE}/ (the Stage 3 "
        "record says how), with the orchestrator's image and nothing pulled:"
    )
    k = f"kubectl --context {CONTEXT} -n {NAMESPACE}"
    print(
        f"  1. {k} create configmap wsr-live-provider-code "
        "--from-file=provider.py=tests/e2e/app/deterministic_provider/provider.py "
        f"--from-file=standin.py={STAGE3_EVIDENCE}/standin.py\n"
        f"     {k} label configmap wsr-live-provider-code app=wsr-live-provider\n"
        f"  2. IMAGE=$({k} get deploy srw-orchestrator -o "
        "jsonpath='{.spec.template.spec.containers[?(@.name==\"orchestrator\")].image}')\n"
        f'     sed "s#image: .*#image: $IMAGE#" {STAGE3_EVIDENCE}/deploy.yaml | {k} apply -f -\n'
        f"     {k} rollout status deploy/wsr-live-provider\n"
        "  3. As an admin (from inside the orchestrator Pod, as live.py in that folder "
        'does): POST /api/admin/providers/endpoints {"label": "wsr-live-standin", '
        '"base_url": "http://wsr-live-provider:8000/v1", "allow_insecure": true}, then '
        'POST /api/admin/providers/models {"provider_kind": "endpoint", "provider_ref": '
        '<endpoint id>, "model_id": "wsr-live-chat", "display_label": "wsr-live-chat", '
        '"capabilities": ["chat", "auxiliary"], "family": <what GET '
        '/api/admin/families/detect?model_id=wsr-live-chat names, else "default">}, '
        "then POST /api/admin/providers/models/<row id>/test.\n"
        "  Afterwards remove the model row and the endpoint through the admin API, and "
        f"`{k} delete deploy,svc,cm -l app=wsr-live-provider`."
    )
    print(
        f"Run it with: --run --confirm {LOCAL_CONFIRMATION}"
        + (" --volumes" if volumes else "")
    )
    if not volumes:
        print(
            f"With --volumes (and WORKSPACE_PVC_ENABLED=true) it runs only "
            f"{', '.join(VOLUME_CHECKS)}, on workspaces with a volume."
        )
    print(
        f"After an interrupted run: --run --confirm {LOCAL_CONFIRMATION} "
        f"--gate-id wsrg-<8 hex digits> --sweep{' --volumes' if volumes else ''} "
        "(gives the store back, removes the run's "
        "jobs, Sessions and repository fixture, keeps the 11b job)"
    )


def main(argv: list[str] | None = None) -> int:
    args = parser().parse_args(argv)
    problem = refusal(args)
    if problem:
        print("refused: " + problem, file=sys.stderr)
        return 2
    if not args.run:
        print_plan(args.volumes)
        return 0
    # Each line is printed when it is done, also into a file or a pipe.
    reconfigure = getattr(sys.stdout, "reconfigure", None)
    if reconfigure is not None:
        reconfigure(line_buffering=True)
    gate = Gate(args)
    print(
        f"k3d workspace release gate {gate.gate_id} (context {CONTEXT}, namespace {NAMESPACE})"
    )
    if args.sweep:
        return gate.sweep()
    try:
        problem = gate.requirements()
    except GateFailure as error:
        problem = str(error)
    if problem:
        gate.report("1", "FAIL", f"{problem}. Nothing was created.")
        return 1
    gate.report("1", "PASS", gate.settings_line())
    before = gate.inventory()
    try:
        gate.run_checks()
    finally:
        print("cleanup:")
        gate.cleanup()
    gate.print_inventory(before, gate.inventory())
    return 0 if gate.summary() else 1


if __name__ == "__main__":
    raise SystemExit(main())
