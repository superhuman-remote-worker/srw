"""Safety contract, verdicts and evidence parsers of the local k3d gate for
workspace networks (``scripts/k3d-network-tiers-gate.py``; never run here).

The gate's cluster run is the coordinator's. What these tests pin is what can
be judged without a cluster: the plan and the guards that refuse anything
outside local k3d, the verdict from the last probe rounds (a control that
reaches everything or nothing is inconclusive, never a pass), the parsing of
each piece of evidence against the product's own texts and the chart's own
render, the in-pod programs run here against local sockets, and the cleanup
being attempted after a failed check.
"""

from __future__ import annotations

import base64
import importlib.util
import json
import shutil
import socket
import struct
import subprocess
import sys
import threading
import types
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-network-tiers-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_network_tiers_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]
LOCAL_VIEW = {
    "contexts": [{"name": "k3d-srw", "context": {"cluster": "k3d-srw"}}],
    "clusters": [{"name": "k3d-srw", "cluster": {"server": "https://0.0.0.0:6550"}}],
}
REMOTE_VIEW = {
    "contexts": [{"name": "k3d-srw", "context": {"cluster": "main"}}],
    "clusters": [
        {"name": "main", "cluster": {"server": "https://rancher.example:6443"}}
    ],
}
NODES = {
    "items": [
        {
            "metadata": {"name": "k3d-srw-server-0"},
            "status": {"addresses": [{"type": "InternalIP", "address": "172.18.0.2"}]},
        }
    ]
}


@pytest.fixture
def no_cluster(monkeypatch):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )


# ---------------------------------------------------------------------------
# The plan and the guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "k3d-other"],
        ["--context", "main"],
        ["--namespace", "default"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
        [*CONFIRMED, "--gate-id", "ntg-nothex!"],
        [*CONFIRMED, "--gate-id", "rmg-0123abcd"],
        [*CONFIRMED, "--model", "bad model; rm -rf /"],
        [*CONFIRMED, "--admin-user", "Robert'); DROP"],
        [*CONFIRMED, "--window-starts", "0"],
        [*CONFIRMED, "--window-starts", "61"],
        [*CONFIRMED, "--window-controls", "0"],
        [*CONFIRMED, "--probe-rounds", "3", "--probe-settled", "4"],
        [*CONFIRMED, "--public-url", "http://example.org"],
        [*CONFIRMED, "--public-name", "1.1.1.1"],
        [*CONFIRMED, "--public-resolver", "one.one.one.one"],
        [*CONFIRMED, "--public-ssh", "github.com"],
        [*CONFIRMED, "--cluster-service", "srw-gitea"],
        [*CONFIRMED, "--run-timeout", "30"],
        [*CONFIRMED, "--settle-seconds", "-1"],
        ["--cleanup-only", "--confirm", gate.LOCAL_CONFIRMATION],
        ["--cleanup-only", "--gate-id", "ntg-0123abcd"],
        [*CONFIRMED, "--cleanup-only", "--gate-id", "ntg-0123abcd"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_the_window_goes_up_to_sixty_starts_and_a_cleanup_needs_only_a_gate_id():
    args = gate.parser().parse_args([*CONFIRMED, "--window-starts", "60"])
    assert gate.refusal(args) is None
    cleanup = ["--cleanup-only", "--gate-id", "ntg-0123abcd"]
    args = gate.parser().parse_args([*cleanup, "--confirm", gate.LOCAL_CONFIRMATION])
    assert gate.refusal(args) is None


def test_public_targets_are_addresses_so_no_name_must_resolve():
    args = gate.parser().parse_args([])
    assert gate._IPV4.match(gate.https_target(args.public_url)[0])
    assert gate._IPV4.match(gate.host_port(args.public_ssh)[0])
    assert gate._IPV4.match(args.public_resolver)
    assert not gate._IPV4.match(args.public_name)


def test_the_model_defaults_to_the_local_router():
    assert gate.DEFAULT_MODEL == "DeepSeek-V4.1-Flash"
    assert gate.parser().parse_args([]).model == gate.DEFAULT_MODEL


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert gate.LOCAL_CONFIRMATION in out and gate.DEFAULT_MODEL in out
    for step in range(1, 8):
        assert f"  {step}. " in out
    # The rows that need the orchestrator's half of the start-up check say so.
    assert out.count("[needs the orchestrator half") == 2
    assert gate.UNENFORCED_REASON in out
    # Lineage needs a running agent; the plan names where it is tested.
    assert "tests/test_network_tier_admission.py" in out
    assert (ROOT / "tests/test_network_tier_admission.py").is_file()
    assert "Needs before --run" in out
    assert "srw-k3d-dev-test" not in out
    assert "--cleanup-only --gate-id" in out
    assert "orchestrator pod" in out and "inconclusive" in out


def test_the_plan_follows_the_options(no_cluster, capsys):
    assert gate.main(["--model", "some-other-model", "--window-starts", "60"]) == 0
    out = capsys.readouterr().out
    assert "some-other-model" in out and "60 gated starts" in out


def test_a_kube_context_that_is_not_local_k3d_is_recognised():
    nodes = ["k3d-srw-server-0"]
    assert gate.local_cluster_problem(LOCAL_VIEW, "k3d-srw", nodes) is None
    loopback = json.loads(json.dumps(LOCAL_VIEW).replace("0.0.0.0", "127.0.0.1"))
    assert gate.local_cluster_problem(loopback, "k3d-srw", nodes) is None
    assert "rancher.example" in gate.local_cluster_problem(
        REMOTE_VIEW, "k3d-srw", nodes
    )
    assert gate.local_cluster_problem(LOCAL_VIEW, "k3d-other", nodes)
    assert gate.local_cluster_problem(LOCAL_VIEW, "k3d-srw", [])
    assert "worker-1" in gate.local_cluster_problem(
        LOCAL_VIEW, "k3d-srw", ["k3d-srw-server-0", "worker-1"]
    )


# ---------------------------------------------------------------------------
# A run against a fake cluster: the local guard and the cleanup
# ---------------------------------------------------------------------------


class FakeClock:
    """Sleeping advances the clock: waits end at once, deadlines still pass."""

    def __init__(self):
        self.now = 1_000_000.0

    def monotonic(self):
        return self.now

    def time(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


def _fake_gate(
    tmp_path,
    monkeypatch,
    *,
    view=LOCAL_VIEW,
    fail_http=None,
    answer=None,
    sql=None,
    extra=(),
):
    """A gate against a fake cluster. ``answer(token, method, path)`` may
    return a status; by default every DELETE succeeds and every GET of a
    deleted object is a 404. ``sql(text)`` answers psql."""
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )
    monkeypatch.setattr(gate, "checkout_commit", lambda: "abc1234")
    monkeypatch.setattr(gate, "time", FakeClock())
    args = gate.parser().parse_args(
        [
            *CONFIRMED,
            "--gate-id",
            "ntg-0123abcd",
            "--ledger",
            str(tmp_path / "l.md"),
            *extra,
        ]
    )
    args.argv = [*CONFIRMED]
    g = gate.Gate(args)
    calls: dict[str, list] = {
        "kubectl": [],
        "http": [],
        "sql": [],
        "events": [],
        "logins": [],
        "bodies": [],
    }

    def kube_rc(argv, *, namespace=None, data=None, timeout=120):
        calls["kubectl"].append(list(argv))
        calls["events"].append(("kubectl", " ".join(argv)))
        if argv[:2] == ["config", "view"]:
            return 0, json.dumps(view), ""
        if argv[:2] == ["get", "nodes"]:
            return 0, json.dumps(NODES), ""
        if argv[:1] == ["get"]:
            return 0, ("" if "name" in argv else '{"items": []}'), ""
        return 0, "", ""

    def call(token, method, path, body=None, timeout=90):
        calls["http"].append((method, path))
        calls["events"].append(("http", token, method, path))
        if fail_http and fail_http(method, path):
            raise RuntimeError(f"{method} {path} broke")
        status = answer(token, method, path) if answer else None
        if isinstance(status, tuple):
            calls["bodies"].append((method, path, body))
            return status
        if status is not None:
            return status, None
        return (404 if method == "GET" else 204), None

    def psql(text):
        calls["sql"].append(text)
        calls["events"].append(("sql", text))
        return sql(text) if sql else ""

    def login():
        calls["logins"].append(len(calls["events"]))
        return "admin-bearer-secret"

    monkeypatch.setattr(g, "kube_rc", kube_rc)
    monkeypatch.setattr(g, "call", call)
    monkeypatch.setattr(g, "psql", psql)
    monkeypatch.setattr(g, "admin_token", login)
    return g, calls


def test_a_context_that_is_not_local_stops_the_run_before_anything_is_created(
    tmp_path, monkeypatch, capsys
):
    g, calls = _fake_gate(tmp_path, monkeypatch, view=REMOTE_VIEW)
    assert g.run() == 2
    assert [c[:2] for c in calls["kubectl"]] == [["config", "view"], ["get", "nodes"]]
    assert calls["http"] == [] and calls["sql"] == []
    ledger = (tmp_path / "l.md").read_text()
    assert "| the kube context is the local k3d cluster | FAIL |" in ledger
    assert "rancher.example" in ledger


def _fail_setup(g):
    def preflight():
        g.scratch_created = True  # the preflight's scratch namespace exists

    def setup():
        g.admin = g.secret("admin-bearer-secret")
        g.people["U"] = {"id": "u", "token": g.secret("ak_user_secret_token")}
        g.projects["P_on"] = "11111111-1111-1111-1111-111111111111"
        g.jobs["J1"] = "22222222-2222-2222-2222-222222222222"
        g.job_tokens["22222222-2222-2222-2222-222222222222"] = "ak_user_secret_token"
        g.sessions["S1"] = {
            "id": "33333333-3333-3333-3333-333333333333",
            "token": "ak_user_secret_token",
        }
        raise gate.GateError("the database refused ak_user_secret_token")

    return preflight, setup


def test_the_cleanup_runs_after_a_failed_check(tmp_path, monkeypatch, capsys):
    g, calls = _fake_gate(tmp_path, monkeypatch)
    preflight, setup = _fail_setup(g)
    monkeypatch.setattr(g, "preflight", preflight)
    monkeypatch.setattr(g, "setup", setup)
    assert g.run() == 1
    kubectl = [" ".join(c) for c in calls["kubectl"]]
    assert any(
        c.startswith("delete networkpolicy -l srw.io/gate=ntg-0123abcd")
        for c in kubectl
    )
    assert any(c.startswith("delete namespace ntg-0123abcd-scratch") for c in kubectl)
    job = "/api/jobs/22222222-2222-2222-2222-222222222222"
    assert ("PUT", f"{job}/cancel") in calls["http"] and ("DELETE", job) in calls[
        "http"
    ]
    assert any(
        method == "DELETE" and path.startswith("/api/persistent/threads/3333")
        for method, path in calls["http"]
    )
    assert ("DELETE", "/api/projects/11111111-1111-1111-1111-111111111111") in calls[
        "http"
    ]
    assert any(
        "revoked_at = now()" in sql and "is_approved = false" in sql
        for sql in calls["sql"]
    )
    ledger = (tmp_path / "l.md").read_text()
    assert "| setup: infrastructure | FAIL |" in ledger
    assert "| nothing this run created is left | PASS |" in ledger
    # No token reaches the ledger or the terminal.
    printed = capsys.readouterr()
    for text in (ledger, printed.out, printed.err):
        assert "ak_user_secret_token" not in text
        assert "admin-bearer-secret" not in text
        assert "srw-k3d-dev-test" not in text


def test_one_failing_cleanup_step_does_not_stop_the_others(tmp_path, monkeypatch):
    g, calls = _fake_gate(
        tmp_path,
        monkeypatch,
        fail_http=lambda method, path: path.startswith("/api/jobs/"),
    )
    preflight, setup = _fail_setup(g)
    monkeypatch.setattr(g, "preflight", preflight)
    monkeypatch.setattr(g, "setup", setup)
    assert g.run() == 1
    kubectl = [" ".join(c) for c in calls["kubectl"]]
    assert any(c.startswith("delete namespace") for c in kubectl)
    assert any("revoked_at = now()" in sql for sql in calls["sql"])
    ledger = (tmp_path / "l.md").read_text()
    assert "| nothing this run created is left | FAIL |" in ledger
    assert "delete job 22222222" in ledger


def test_a_crashing_check_does_not_skip_the_later_ones(tmp_path, monkeypatch):
    g, calls = _fake_gate(tmp_path, monkeypatch)
    monkeypatch.setattr(g, "preflight", lambda: None)
    monkeypatch.setattr(g, "setup", lambda: None)
    seen = []

    def boom():
        seen.append("admission")
        raise KeyError("a bug")

    monkeypatch.setattr(g, "admission", boom)
    monkeypatch.setattr(g, "runs", lambda: seen.append("runs"))
    monkeypatch.setattr(g, "probes", lambda: seen.append("probes"))
    monkeypatch.setattr(g, "evidence", lambda: seen.append("evidence"))
    assert g.run() == 1
    assert seen == ["admission", "runs", "probes", "evidence"]
    # The start-up check is off in this fake: its rows are skipped, with why.
    ledger = (tmp_path / "l.md").read_text()
    assert "| boom: unexpected error | FAIL | KeyError" in ledger
    assert ledger.count("| SKIP | the start-up check is off") == len(
        gate.Gate.GATE_ROWS
    )


def test_an_interrupted_run_still_cleans_up_and_writes_its_ledger(
    tmp_path, monkeypatch
):
    g, calls = _fake_gate(tmp_path, monkeypatch)
    preflight, _setup = _fail_setup(g)
    monkeypatch.setattr(g, "preflight", preflight)
    monkeypatch.setattr(g, "setup", lambda: g.jobs.update(J1="job-1"))
    monkeypatch.setattr(g, "admission", lambda: None)

    def interrupted():
        g.admin = "admin-bearer-secret"
        raise KeyboardInterrupt

    monkeypatch.setattr(g, "runs", interrupted)
    with pytest.raises(KeyboardInterrupt):
        g.run()
    kubectl = [" ".join(c) for c in calls["kubectl"]]
    assert any(c.startswith("delete namespace ntg-0123abcd-scratch") for c in kubectl)
    assert ("DELETE", "/api/jobs/job-1") in calls["http"]
    assert "nothing this run created is left" in (tmp_path / "l.md").read_text()


def _events(calls):
    """The order things happened in: ('http', method, path) / ('sql', text)."""
    return [
        (kind, *rest[1:]) if kind == "http" else (kind, *rest)
        for kind, *rest in calls["events"]
    ]


def test_the_cleanup_logs_in_again_uses_owners_first_and_revokes_last(
    tmp_path, monkeypatch
):
    g, calls = _fake_gate(tmp_path, monkeypatch)
    preflight, setup = _fail_setup(g)
    monkeypatch.setattr(g, "preflight", preflight)
    monkeypatch.setattr(g, "setup", setup)
    assert g.run() == 1
    events = calls["events"]
    first_delete = next(
        i for i, e in enumerate(events) if e[0] == "http" and e[2] == "DELETE"
    )
    # A fresh admin login right before the cleanup, not only at the start.
    assert calls["logins"] and calls["logins"][-1] <= first_delete
    # The user's own token is tried first for the user's job and session.
    owned = [
        e
        for e in events
        if e[0] == "http" and e[2] == "DELETE" and "/api/projects/" not in e[3]
    ]
    assert owned and all(e[1] == "ak_user_secret_token" for e in owned)
    # The revocation comes after every removal that needed a token.
    revoke = next(
        i for i, e in enumerate(events) if e[0] == "sql" and "revoked_at" in e[1]
    )
    last_http = max(i for i, e in enumerate(events) if e[0] == "http")
    assert revoke > last_http


def test_the_admin_is_used_when_the_owner_is_refused(tmp_path, monkeypatch):
    def answer(token, method, path):
        if token == "ak_user_secret_token" and method == "DELETE":
            return 401
        return None

    g, calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    preflight, setup = _fail_setup(g)
    monkeypatch.setattr(g, "preflight", preflight)
    monkeypatch.setattr(g, "setup", setup)
    assert g.run() == 1
    deletes = [
        (e[1], e[3])
        for e in calls["events"]
        if e[0] == "http" and e[2] == "DELETE" and "/api/jobs/" in e[3]
    ]
    assert [token for token, _ in deletes] == [
        "ak_user_secret_token",
        "admin-bearer-secret",
    ]
    assert (
        "| nothing this run created is left | PASS |" in (tmp_path / "l.md").read_text()
    )


def test_a_delete_that_outlasts_its_request_counts_once_the_object_is_gone(
    tmp_path, monkeypatch
):
    state = {"gets": 0}

    def answer(token, method, path):
        if "/api/persistent/threads/" not in path:
            return None
        if method == "DELETE":
            return -1  # the request timed out while the workspace went away
        state["gets"] += 1
        return 200 if state["gets"] < 3 else 404

    g, _calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    g.admin = "admin-bearer-secret"
    assert g.remove_session({"id": "33333333-3333-3333-3333-333333333333", "token": ""})
    assert state["gets"] == 3


def test_a_session_whose_delete_answers_503_counts_once_it_is_gone(
    tmp_path, monkeypatch
):
    state = {"gets": 0}

    def answer(token, method, path):
        if method == "DELETE":
            return 503  # its runtime is still being retired
        state["gets"] += 1
        return 200 if state["gets"] < 30 else 404

    g, _calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    g.admin = "admin-bearer-secret"
    assert g.remove_session(
        {"id": "33333333-3333-3333-3333-333333333333", "token": "u"}
    )
    # Never gone: a failure, after a bounded wait.
    state["gets"] = -10_000
    assert not g.remove_session(
        {"id": "55555555-5555-5555-5555-555555555555", "token": "u"}
    )


def test_a_project_still_tearing_down_is_tried_again_and_a_default_one_is_kept(
    tmp_path, monkeypatch
):
    answers = iter([409, 409, 204])

    def answer(token, method, path):
        if method == "DELETE" and path.endswith("/busy"):
            return next(answers)
        if method == "DELETE" and path.endswith("/default"):
            return 400
        return None

    g, _calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    g.admin = "admin-bearer-secret"
    assert g.remove_project("P_on", "busy")
    assert g.remove_project("u-personal", "default")
    assert g.archived == [
        "project u-personal default (a user's default project: archived)"
    ]


def test_a_job_whose_workspace_was_not_created_is_started_once_more(
    tmp_path, monkeypatch
):
    def answer(token, method, path):
        if method == "POST" and path == "/api/jobs":
            return 200, {"id": "44444444-4444-4444-4444-444444444444"}
        return None

    g, calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    g.jobs["J2"] = "first-attempt"
    g.job_specs["J2"] = ("ak_user", "project-1", "no-internet", "the same task")
    waited = []
    monkeypatch.setattr(g, "wait_jobs", lambda labels: waited.append(labels) or [])
    g.run_again(["J2", "never-specified"])
    ((method, path, body),) = calls["bodies"]
    assert body["description"] == "the same task"
    assert body["network_tier"] == "no-internet" and body["project_id"] == "project-1"
    assert g.jobs["J2-first"] == "first-attempt"
    assert g.jobs["J2"] == "44444444-4444-4444-4444-444444444444"
    assert waited == [["J2"]]
    assert g.report.rows[-1].status == gate.PASS


def test_the_next_job_waits_for_the_workspace_of_the_one_before(tmp_path, monkeypatch):
    reads = {"n": 0}

    def answer(token, method, path):
        if method == "GET" and path == "/api/jobs/job-1":
            reads["n"] += 1
            return 200, {"status": "failed" if reads["n"] >= 3 else "pending"}
        return None

    g, _calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    g.admin = "admin-bearer-secret"
    g.jobs["J1"] = "job-1"
    seen = []
    monkeypatch.setattr(g, "observe_pods", lambda: seen.append(1))
    g.wait_job_workspace("J1")
    assert reads["n"] == 3  # it waited until the job had ended
    started = _pod(canary=EXIT[0], workspace=RUNNING)
    g.pods["job-2"] = {"workspace-2": started}
    g.jobs["J2"] = "job-2"
    before = len(seen)
    g.wait_job_workspace("J2")
    assert len(seen) == before + 1  # its workspace was already running


def test_a_disposable_job_without_a_workspace_is_tried_once_more(tmp_path, monkeypatch):
    g, _calls = _fake_gate(tmp_path, monkeypatch)
    g.gate = {"timeout_seconds": 60}
    results = iter(
        [
            (gate.FAIL, "error 'Workspace container could not be created'", True),
            (gate.PASS, "reasons ['network_policy_unenforced']", False),
        ]
    )
    labels = []

    def attempt(label):
        labels.append(label)
        return next(results)

    monkeypatch.setattr(g, "unenforced_attempt", attempt)
    g.unenforced_job()
    assert labels == ["J4", "J4-again"]
    rows = [(row.name, row.status) for row in g.report.rows]
    assert rows == [
        (gate.Gate.UNENFORCED_CREATED_ROW, gate.FAIL),
        (gate.Gate.GATE_ROWS[5], gate.PASS),
    ]
    assert g.report.rows[-1].detail.startswith("second attempt")


def test_a_job_the_admin_created_is_removed_with_a_fresh_admin_login(
    tmp_path, monkeypatch
):
    def answer(token, method, path):
        if method == "POST":
            return 200, {"id": f"job-{len(created)}"}
        return None

    created = []
    g, calls = _fake_gate(tmp_path, monkeypatch, answer=answer)
    g.admin = "an-admin-login-that-will-expire"
    g.create_job("A3", g.admin, "project-1")
    created.append(1)
    g.create_job("J1", "ak_user", "project-1")
    assert g.job_tokens == {"job-1": "ak_user"}
    g.login_admin()  # the cleanup's fresh login
    assert g.remove_job("job-0")
    deletes = [e[1] for e in calls["events"] if e[0] == "http" and e[2] == "DELETE"]
    assert deletes == ["admin-bearer-secret"]


def test_the_admin_logs_in_again_before_the_token_expires(monkeypatch):
    clock = FakeClock()
    monkeypatch.setattr(gate, "time", clock)
    g = gate.Gate(gate.parser().parse_args(CONFIRMED))

    def token(exp):
        claims = json.dumps({"exp": exp, "iat": exp - 900}).encode()
        body = base64.urlsafe_b64encode(claims).decode().rstrip("=")
        return f"h.{body}.s"

    issued = []

    def login():
        issued.append(token(clock.now + 900))
        return issued[-1]

    monkeypatch.setattr(g, "admin_token", login)
    assert g.admin is None
    first = g.login_admin()
    assert gate.jwt_expiry(first) == clock.now + 900
    assert g.admin == first and len(issued) == 1
    clock.sleep(900 - gate.TOKEN_MARGIN_SECONDS - 1)
    assert g.admin == first and len(issued) == 1
    clock.sleep(2)
    assert g.admin != first and len(issued) == 2
    assert gate.jwt_expiry("not-a-jwt") is None


def test_a_cleanup_only_run_finds_an_earlier_run_by_its_gate_id(
    tmp_path, monkeypatch, capsys
):
    user = "c2bc6c8c-a2e0-4597-bf0b-df6cef4f421a"
    project = "bcc443d1-07ba-4000-8a34-4c30b799825f"
    personal = "00292133-cf0b-48bd-8e20-9e2b0fb02cd3"
    job = "2c2ba28b-dc94-4b7f-9dcd-6f4b5e8adff3"
    thread = "b03e8802-8360-40dc-8dd3-47d3acb7c07d"

    def sql(text):
        if text.startswith("SELECT id FROM users"):
            return user
        if text.startswith("SELECT id || '|' || name FROM projects"):
            return f"{project}|ntg-0123abcd P_on\n{personal}|ntg-0123abcd-u"
        if text.startswith("SELECT id FROM jobs"):
            return job
        if text.startswith("SELECT id FROM threads"):
            return thread
        return "0"

    def answer(token, method, path):
        return 400 if method == "DELETE" and path.endswith(personal) else None

    g, calls = _fake_gate(
        tmp_path, monkeypatch, sql=sql, answer=answer, extra=["--cleanup-only"]
    )
    g.args.run = False
    assert g.cleanup_only() == 0
    find = next(s for s in calls["sql"] if s.startswith("SELECT id FROM jobs"))
    assert user in find and project in find
    deletes = {
        path
        for _t, method, path in (e[1:] for e in calls["events"] if e[0] == "http")
        if method == "DELETE"
    }
    assert f"/api/jobs/{job}" in deletes and f"/api/projects/{project}" in deletes
    assert f"/api/persistent/threads/{thread}?force=true&permanent=true" in deletes
    kubectl = [" ".join(c) for c in calls["kubectl"]]
    assert any(
        c.startswith("delete networkpolicy -l srw.io/gate=ntg-0123abcd")
        for c in kubectl
    )
    assert any(c.startswith("delete namespace ntg-0123abcd-scratch") for c in kubectl)
    # It creates nothing.
    assert not any(c.startswith(("apply", "create", "run")) for c in kubectl)
    assert not any(method in ("POST", "PATCH") for method, _ in calls["http"])
    ledger = (tmp_path / "l.md").read_text()
    assert "| nothing this run created is left | PASS |" in ledger
    assert "default project: archived" in ledger and "suspended" in ledger


def _orchestrator(name, started, ready_since, *, generation=1):
    deployment = {
        "metadata": {"generation": generation},
        "spec": {"replicas": 1},
        "status": {
            "observedGeneration": 1,
            "replicas": 1,
            "updatedReplicas": 1,
            "readyReplicas": 1,
            "availableReplicas": 1,
        },
    }
    pod = {
        "metadata": {"name": name},
        "status": {
            "phase": "Running",
            "startTime": started,
            "conditions": [
                {"type": "Ready", "status": "True", "lastTransitionTime": ready_since}
            ],
        },
    }
    return deployment, [pod]


def test_the_orchestrator_must_have_settled_before_the_run():
    now = datetime(2026, 12, 3, 12, 0, 0, tzinfo=timezone.utc)
    deployment, pods = _orchestrator(
        "o-1", "2026-12-03T11:50:00Z", "2026-12-03T11:55:00Z"
    )
    ok, detail = gate.orchestrator_settled(deployment, pods, now, 120)
    assert ok and "o-1" in detail
    young = _orchestrator("o-1", "2026-12-03T11:59:00Z", "2026-12-03T11:59:30Z")
    assert not gate.orchestrator_settled(*young, now, 120)[0]
    rolling = _orchestrator("o-1", "2026-12-03T11:50:00Z", "2026-12-03T11:55:00Z")
    rolling[0]["status"]["updatedReplicas"] = 0
    assert "rollout" in gate.orchestrator_settled(*rolling, now, 120)[1]
    unobserved = _orchestrator("o-1", "x", "2026-12-03T11:55:00Z", generation=2)
    assert not gate.orchestrator_settled(*unobserved, now, 120)[0]
    leaving = dict(pods[0], metadata={"name": "o-0", "deletionTimestamp": "t"})
    assert not gate.orchestrator_settled(deployment, [*pods, leaving], now, 120)[0]


def test_a_replaced_orchestrator_makes_failures_inconclusive_and_says_so(
    tmp_path, monkeypatch, capsys
):
    g, _calls = _fake_gate(tmp_path, monkeypatch)
    pods = {"now": _orchestrator("o-1", "2026-12-03T11:50:00Z", "2026-12-03T11:55:00Z")}
    monkeypatch.setattr(g, "orchestrator_state", lambda: pods["now"])
    g.orchestrator_pods = gate.orchestrator_identity(pods["now"][1])
    g.report.check("admission", "before the first check", False, "a real failure")
    g.checkpoint("the probes")
    g.report.check("probes", "after an unchanged check", False, "fails")
    pods["now"] = _orchestrator("o-2", "2026-12-03T12:10:00Z", "2026-12-03T12:11:00Z")
    g.checkpoint("the evidence")
    g.report.check("evidence", "after the replacement", False, "fails too")
    g.report.check("cleanup", "the gate's own cleanup", False, "still a failure")
    statuses = {row.name: row.status for row in g.report.rows}
    assert statuses["before the first check"] == gate.FAIL
    assert statuses["after an unchanged check"] == gate.INCONCLUSIVE
    assert statuses["after the replacement"] == gate.INCONCLUSIVE
    assert statuses["the gate's own cleanup"] == gate.FAIL
    text = gate.ledger_markdown(g.report, {"left": []})
    assert "**Disturbed:**" in text and "o-1" in text and "o-2" in text
    assert "DISTURBED" in capsys.readouterr().out


# ---------------------------------------------------------------------------
# The probe verdict: the last rounds, against the online control
# ---------------------------------------------------------------------------

NAMES = [
    "https_public",
    "ssh_public",
    "tcp53_public",
    "dns_public",
    "dns_cluster",
    "name_public",
    "cluster_service",
    "gate_allow",
    "gate_deny",
    "other_workspace",
    "node_api",
    "node_kubelet",
]
OFFLINE = {
    "https_public": "refused",
    "ssh_public": "refused",
    "tcp53_public": "refused",
    "dns_public": "refused",
    "dns_cluster": "answer:rcode=0,an=1",
    "name_public": "resolved:104.20.26.136",
    "cluster_service": "open",
    "gate_allow": "open",
    "gate_deny": "refused",
    "other_workspace": "refused",
    "node_api": "refused",
    "node_kubelet": "timeout",
}
CONTROL = dict(
    OFFLINE,
    https_public="answer:200",
    ssh_public="open",
    tcp53_public="open",
    dns_public="answer:rcode=0,an=2",
)
ALL_CLOSED = {name: "refused" for name in NAMES}
ALL_OPEN = {name: "open" for name in NAMES}


def _verdicts(offline_rounds, control_rounds, settled=2):
    return {
        name: (status, detail)
        for name, status, detail in gate.probe_verdicts(
            offline_rounds, control_rounds, NAMES, settled
        )
    }


def test_the_probe_table_passes_when_offline_refuses_what_the_control_reaches():
    verdicts = _verdicts([OFFLINE] * 4, [CONTROL] * 4)
    assert {status for status, _ in verdicts.values()} == {gate.PASS}


def test_a_leak_in_a_settled_round_fails_and_one_before_them_does_not():
    leaked = dict(OFFLINE, https_public="answer:200")
    late = _verdicts([OFFLINE, OFFLINE, OFFLINE, leaked], [CONTROL] * 4)
    assert late["https_public"][0] == gate.FAIL
    early = _verdicts([leaked, OFFLINE, OFFLINE, OFFLINE], [CONTROL] * 4)
    assert early["https_public"][0] == gate.PASS


def test_an_all_open_control_is_inconclusive_not_a_pass():
    verdicts = _verdicts([OFFLINE] * 4, [ALL_OPEN] * 4)
    assert gate.PASS not in {status for status, _ in verdicts.values()}
    assert verdicts["https_public"][0] == gate.INCONCLUSIVE
    assert "all open" in verdicts["https_public"][1]


def test_an_all_closed_control_is_inconclusive_not_a_pass():
    verdicts = _verdicts([OFFLINE] * 4, [ALL_CLOSED] * 4)
    assert gate.PASS not in {status for status, _ in verdicts.values()}
    assert "all closed" in verdicts["https_public"][1]


def test_an_offline_pod_that_reaches_nothing_proves_nothing():
    verdicts = _verdicts([ALL_CLOSED] * 4, [CONTROL] * 4)
    assert gate.PASS not in {status for status, _ in verdicts.values()}
    assert verdicts["https_public"][0] == gate.INCONCLUSIVE


def test_a_control_without_internet_makes_the_public_rows_inconclusive():
    no_internet = dict(CONTROL, https_public="timeout", ssh_public="timeout")
    verdicts = _verdicts([OFFLINE] * 4, [no_internet] * 4)
    assert verdicts["https_public"][0] == gate.INCONCLUSIVE
    assert verdicts["ssh_public"][0] == gate.INCONCLUSIVE
    assert verdicts["tcp53_public"][0] == gate.PASS


def test_a_kept_service_the_offline_pod_misses_fails_and_one_neither_reaches_does_not():
    missing = dict(OFFLINE, cluster_service="refused", name_public="unresolved")
    broken_dns = dict(CONTROL, name_public="unresolved")
    verdicts = _verdicts([missing] * 4, [broken_dns] * 4)
    assert verdicts["cluster_service"][0] == gate.FAIL
    # The k3d node's own DNS is stale, not a network result.
    assert verdicts["name_public"][0] == gate.INCONCLUSIVE


def test_a_public_name_neither_workspace_resolves_is_the_clusters_upstream():
    unresolved = dict(OFFLINE, name_public="unresolved")
    control = dict(CONTROL, name_public="unresolved")
    status, detail = _verdicts([unresolved] * 4, [control] * 4)["name_public"]
    assert status == gate.INCONCLUSIVE
    assert detail.startswith(gate.UPSTREAM_DNS_REASON)
    # Public reach does not need the name: those rows still decide.
    assert _verdicts([unresolved] * 4, [control] * 4)["https_public"][0] == gate.PASS


K3D_POLICY = {
    "metadata": {"labels": {"srw.io/network-tier": "no-internet"}},
    "spec": {
        "policyTypes": ["Ingress", "Egress"],
        "egress": [
            {
                "ports": [
                    {"port": 53, "protocol": "UDP"},
                    {"port": 53, "protocol": "TCP"},
                ],
                "to": [
                    {
                        "namespaceSelector": {
                            "matchLabels": {
                                "kubernetes.io/metadata.name": "kube-system"
                            }
                        },
                        "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
                    }
                ],
            },
            {
                "ports": [{"port": 8090, "protocol": "TCP"}],
                "to": [
                    {
                        "podSelector": {
                            "matchLabels": {
                                "app.kubernetes.io/component": "workspace-gate"
                            }
                        }
                    }
                ],
            },
            {
                "ports": [{"port": "srw-driver", "protocol": "TCP"}],
                "to": [
                    {
                        "namespaceSelector": {
                            "matchLabels": {
                                "kubernetes.io/metadata.name": "srw-connectors"
                            }
                        },
                        "podSelector": {"matchLabels": {"srw.io/plane": "service"}},
                    }
                ],
            },
            {
                "ports": [{"port": 18080, "protocol": "TCP"}],
                "to": [{"ipBlock": {"cidr": "172.18.0.1/32"}}],
            },
            {
                "ports": [{"port": 28080, "protocol": "TCP"}],
                "to": [{"ipBlock": {"cidr": "172.18.0.1/32"}}],
            },
            {
                "ports": [
                    {"port": 8443, "protocol": "TCP"},
                    {"port": 8000, "protocol": "TCP"},
                ],
                "to": [
                    {
                        "namespaceSelector": {
                            "matchLabels": {
                                "kubernetes.io/metadata.name": "kube-system"
                            }
                        },
                        "podSelector": {
                            "matchLabels": {"app.kubernetes.io/name": "traefik"}
                        },
                    }
                ],
            },
        ],
    },
}


def test_an_operators_ipblock_is_extra_egress_evidence_not_a_public_rule():
    problems, extras = gate.no_internet_policy_review(K3D_POLICY)
    assert problems == []
    assert extras == [
        "172.18.0.1/32 on TCP 18080",
        "172.18.0.1/32 on TCP 28080",
        "kube-system/app.kubernetes.io/name=traefik on TCP 8000,TCP 8443",
    ]


@pytest.mark.parametrize(
    "rule, problem",
    [
        (
            {"ports": [{"port": 443}], "to": [{"ipBlock": {"cidr": "0.0.0.0/0"}}]},
            "public rule to 0.0.0.0/0",
        ),
        (
            {
                "ports": [{"port": 443}],
                "to": [{"ipBlock": {"cidr": "0.0.0.0/0", "except": ["10.0.0.0/8"]}}],
            },
            "public rule to 0.0.0.0/0",
        ),
        (
            {"ports": [{"port": 443}], "to": [{"ipBlock": {"cidr": "::/0"}}]},
            "public rule to ::/0",
        ),
        ({"ports": [{"port": 443, "protocol": "TCP"}]}, "a rule to every address"),
        (
            {
                "ports": [
                    {"port": 41641, "protocol": "UDP"},
                    {"port": 3478, "protocol": "UDP"},
                ]
            },
            "Tailscale",
        ),
        (
            {
                "ports": [{"port": 53, "protocol": "UDP"}],
                "to": [{"podSelector": {"matchLabels": {"k8s-app": "kube-dns"}}}],
            },
            "DNS rule has no peer",
        ),
    ],
)
def test_a_public_or_tailscale_rule_fails_the_no_internet_policy(rule, problem):
    policy = json.loads(json.dumps(K3D_POLICY))
    policy["spec"]["egress"].append(rule)
    problems, _extras = gate.no_internet_policy_review(policy)
    assert any(problem in p for p in problems), problems


def test_extra_egress_targets_are_addresses_and_selectable_pods():
    rules = gate.extra_egress_rules(K3D_POLICY)
    assert len(rules) == 3  # the chart's own rules are not the operator's
    targets = gate.extra_egress_targets(rules)
    assert [t["label"] for t in targets] == [
        "172.18.0.1:18080",
        "172.18.0.1:28080",
        "kube-system/app.kubernetes.io/name=traefik:8000",
        "kube-system/app.kubernetes.io/name=traefik:8443",
    ]
    assert targets[0]["host"] == "172.18.0.1"
    assert targets[2]["namespace"] == "kube-system"
    wide = {
        "ports": [{"port": 443, "protocol": "TCP"}],
        "to": [{"ipBlock": {"cidr": "10.0.0.0/8"}}],
    }
    assert gate.extra_egress_targets([wide]) == []


def test_the_extra_egress_verdict_judges_what_answers_the_control():
    targets = {"extra_egress_1": "host:18080", "extra_egress_2": "traefik:8443"}
    offline = [{"extra_egress_1": "refused", "extra_egress_2": "open"}] * 3
    control = [{"extra_egress_1": "refused", "extra_egress_2": "open"}] * 3
    status, detail = gate.extra_egress_verdict(offline, control, targets, 2)
    assert status == gate.PASS and "nothing answers at host:18080" in detail
    missing = [{"extra_egress_1": "refused", "extra_egress_2": "refused"}] * 3
    assert gate.extra_egress_verdict(missing, control, targets, 2)[0] == gate.FAIL
    silent = [{"extra_egress_1": "refused", "extra_egress_2": "refused"}] * 3
    assert gate.extra_egress_verdict(silent, silent, targets, 2)[0] == gate.INCONCLUSIVE


RUN_1_TILT_LOG = """\
          srw │ 2026-12-03 11:35:54 DEBUG orchestrator.services.subjob_completion: Scholar not enabled
          srw │ 2026-12-03 11:35:57 ERROR orchestrator.services.job_dispatcher: Dispatcher error: workspace preflight failed for job 2c2ba28b-dc94-4b7f-9dcd-6f4b5e8adff3
          srw │ Traceback (most recent call last):
          srw │   File "/usr/local/lib/python3.11/site-packages/asyncpg/connection.py", line 2443, in connect
          srw │     return await connect_utils._connect(
          srw │ asyncio.exceptions.CancelledError
          srw │ 
          srw │ The above exception was the direct cause of the following exception:
          srw │ 
          srw │ Traceback (most recent call last):
          srw │   File "/app/src/orchestrator/services/job_dispatcher.py", line 498, in _run_preflight
          srw │     candidate = await _preflight_job(
          srw │   File "/app/src/orchestrator/database/postgres.py", line 6419, in workspace_runtime_mutation_lock
          srw │     conn = await asyncpg.connect(
          srw │ TimeoutError
          srw │ 2026-12-03 11:36:10 INFO orchestrator.services.job_naming: Job naming: job 2c2ba28b-dc94-4b7f-9dcd-6f4b5e8adff3 is named 'x'
          srw │ 2026-12-03 11:36:27 ERROR orchestrator.services.job_dispatcher: Dispatcher: workspace ensure failed for job 2c2ba28b-dc94-4b7f-9dcd-6f4b5e8adff3: Workspace container could not be created.
"""


def test_a_jobs_traceback_is_read_from_the_orchestrators_log():
    block = gate.extract_traceback(
        RUN_1_TILT_LOG, "2c2ba28b-dc94-4b7f-9dcd-6f4b5e8adff3"
    )
    assert block.startswith("2026-12-03 11:35:57 ERROR")
    assert block.rstrip().endswith("TimeoutError") and "│" not in block
    assert "Job naming" not in block
    summary = gate.traceback_summary(block)
    assert "workspace preflight failed" in summary
    assert "workspace_runtime_mutation_lock" in summary and summary.endswith(
        "TimeoutError"
    )
    # Without a traceback, the failure record itself.
    tail = "\n".join(RUN_1_TILT_LOG.splitlines()[-1:])
    assert "could not be created" in gate.extract_traceback(
        tail, "2c2ba28b-dc94-4b7f-9dcd-6f4b5e8adff3"
    )
    assert gate.extract_traceback(RUN_1_TILT_LOG, "other-job") == ""


def test_the_unenforced_job_is_judged_by_how_the_installation_records_it():
    failed = [gate.pod_facts(_pod(canary=EXIT[1], workspace=WAITING))]
    passed = [gate.pod_facts(_pod(canary=EXIT[0], workspace=RUNNING))]
    message = "Workspace container failed: The workspace was not started: the cluster did not enforce its network policy in time."
    on = gate.unenforced_verdict(
        tracking=True, reasons=[gate.UNENFORCED_REASON], error="", facts=failed
    )
    assert on[0] == gate.PASS
    assert (
        gate.unenforced_verdict(tracking=True, reasons=[], error=message, facts=failed)[
            0
        ]
        == gate.FAIL
    )
    off = gate.unenforced_verdict(
        tracking=False, reasons=[], error=message, facts=failed
    )
    assert off[0] == gate.PASS
    other = "Workspace container could not be created. Check orchestrator logs."
    assert (
        gate.unenforced_verdict(tracking=False, reasons=[], error=other, facts=[])[0]
        == gate.FAIL
    )
    assert (
        gate.unenforced_verdict(tracking=True, reasons=[], error="", facts=passed)[0]
        == gate.INCONCLUSIVE
    )


def test_the_verified_time_is_required_only_with_stage_tracking():
    values = {"S1": "2026-12-03T12:00:05Z", "J1": None}
    status, detail = gate.verified_at_verdict(False, values, {"S1": True, "J1": False})
    assert status == gate.NOTE and "tracking is off" in detail
    assert (
        gate.verified_at_verdict(True, values, {"S1": True, "J1": False})[0]
        == gate.PASS
    )
    assert (
        gate.verified_at_verdict(True, values, {"S1": True, "J1": True})[0] == gate.FAIL
    )
    assert gate.verified_at_verdict(True, values, {"S1": False})[0] == gate.INCONCLUSIVE


def test_too_few_rounds_are_inconclusive():
    verdicts = _verdicts([OFFLINE], [CONTROL] * 4, settled=2)
    assert {status for status, _ in verdicts.values()} == {gate.INCONCLUSIVE}
    assert gate.settled_outcomes([OFFLINE] * 3, "missing", 2) is None


def test_the_enforcement_check_needs_the_open_pod_to_reach_the_target():
    opened = [{"public": "open"}] * 6
    denied = [{"public": "refused"}] * 6
    assert gate.enforcement_verdict(opened, denied, "public", 5)[0] == gate.PASS
    leaking = [{"public": "open"}] + [{"public": "refused"}] * 4 + [{"public": "open"}]
    assert gate.enforcement_verdict(opened, leaking, "public", 5)[0] == gate.FAIL
    # The first round may race the policy: it does not count.
    racing = [{"public": "open"}] + denied[1:]
    assert gate.enforcement_verdict(opened, racing, "public", 5)[0] == gate.PASS
    closed = [{"public": "timeout"}] * 6
    assert gate.enforcement_verdict(closed, denied, "public", 5)[0] == gate.INCONCLUSIVE


# ---------------------------------------------------------------------------
# The start-up check: the window, the failed gates, the timing
# ---------------------------------------------------------------------------

CLEAN = {"rounds": 12, "leaks": {}, "allow_open_rounds": 12, "first_leak_ms": None}
LEAKY = {
    "rounds": 12,
    "leaks": {"public": 2},
    "allow_open_rounds": 12,
    "first_leak_ms": 4,
}


def test_the_window_passes_only_when_the_gated_never_leak_and_a_control_does():
    gated = [(f"win-{n}", CLEAN) for n in range(20)]
    status, detail = gate.window_verdict(gated, [("ctl-1", LEAKY), ("ctl-2", CLEAN)])
    assert status == gate.PASS and "0 of 20" in detail and "1 of 2" in detail
    status, detail = gate.window_verdict(
        gated[:-1] + [("win-19", LEAKY)], [("ctl-1", LEAKY)]
    )
    assert status == gate.FAIL and "win-19" in detail
    # A control that never leaked could not have seen a window.
    assert gate.window_verdict(gated, [("ctl-1", CLEAN)])[0] == gate.INCONCLUSIVE
    dead = dict(CLEAN, allow_open_rounds=0)
    assert gate.window_verdict([("win-1", dead)], [("ctl-1", LEAKY)])[0] == (
        gate.INCONCLUSIVE
    )
    assert gate.window_verdict([("win-1", None)], [("ctl-1", LEAKY)])[0] == gate.FAIL


def _pod(*, init=("canary-wait",), canary=None, workspace=None, tier="no-internet"):
    statuses = []
    if canary is not None:
        statuses.append({"name": "canary-wait", "state": canary})
    return {
        "metadata": {
            "name": "workspace-1",
            "creationTimestamp": "2026-12-03T10:00:00Z",
            "labels": {"srw.io/network-tier": tier},
        },
        "spec": {"initContainers": [{"name": name} for name in init]},
        "status": {
            "phase": "Failed"
            if canary and canary.get("terminated", {}).get("exitCode")
            else "Running",
            "podIP": "10.42.0.9",
            "initContainerStatuses": statuses,
            "containerStatuses": [{"name": "workspace", **(workspace or {})}],
        },
    }


EXIT = {
    code: {
        "terminated": {
            "exitCode": code,
            "startedAt": "2026-12-03T10:00:01Z",
            "finishedAt": "2026-12-03T10:00:04Z",
        }
    }
    for code in (0, 1, 3)
}
RUNNING = {"state": {"running": {"startedAt": "2026-12-03T10:00:05Z"}}, "started": True}
WAITING = {"state": {"waiting": {"reason": "PodInitializing"}}}


def test_a_failed_gate_maps_to_its_start_up_reason_and_the_workspace_never_ran():
    unenforced = _pod(canary=EXIT[1], workspace=WAITING)
    assert gate.gate_failure(unenforced) == (1, "network_policy_unenforced")
    assert gate.workspace_never_started(unenforced)
    missing = _pod(canary=EXIT[3], workspace=WAITING)
    assert gate.gate_failure(missing) == (3, "network_gate_unreachable")
    passed = _pod(canary=EXIT[0], workspace=RUNNING)
    assert gate.gate_failure(passed) == (0, None)
    assert not gate.workspace_never_started(passed)
    # A container the kubelet reports terminated but never started.
    unknown = {
        "state": {"terminated": {"exitCode": 137, "reason": "ContainerStatusUnknown"}}
    }
    assert gate.workspace_never_started(_pod(canary=EXIT[1], workspace=unknown))


def test_the_live_pods_must_run_canary_wait_first_and_pass_it():
    passed = gate.pod_facts(_pod(canary=EXIT[0], workspace=RUNNING))
    assert passed["canary_seconds"] == 3 and passed["tier"] == "no-internet"
    assert gate.live_gate_verdict([passed])[0] == gate.PASS
    ungated = gate.pod_facts(_pod(init=(), workspace=RUNNING))
    assert gate.live_gate_verdict([passed, ungated])[0] == gate.FAIL
    sidecar_first = gate.pod_facts(_pod(init=("srw-fuse-opener",), workspace=RUNNING))
    assert gate.live_gate_verdict([sidecar_first])[0] == gate.FAIL
    failed = gate.pod_facts(_pod(canary=EXIT[1], workspace=WAITING))
    assert gate.live_gate_verdict([failed])[0] == gate.FAIL
    assert gate.live_gate_verdict([])[0] == gate.INCONCLUSIVE


def test_the_start_time_is_measured_from_the_pod_and_compared_with_ungated_starts():
    pod = _pod(canary=EXIT[0], workspace=RUNNING)
    assert gate.start_delay(pod) == 5
    text = gate.timing_summary([5, 6, 4], [1, 2, 1])
    assert "gated median 5 s" in text and "+4 s" in text
    assert gate.timing_summary([None], [1]) == "no gated start"


def test_the_gate_init_container_follows_the_chart_and_can_be_pointed_elsewhere():
    config = {
        "image": "srw-registry:5000/srw-driver-shim:tilt-1",
        "service": "srw-workspace-gate",
        "allow_port": 8090,
        "deny_port": 8091,
        "timeout_seconds": 60,
    }
    init = gate.canary_from_gate(config, "10.43.7.7")
    assert init["name"] == "canary-wait" and init["command"] == ["/srw-driver-shim"]
    assert init["args"] == [
        "canary-wait",
        "--allow",
        "10.43.7.7:8090",
        "--deny",
        "10.43.7.7:8091",
        "--consecutive",
        "3",
        "--timeout",
        "60s",
    ]
    moved = gate.retarget(init, "10.43.7.7", "10.43.9.9")
    assert "10.43.9.9:8090" in moved["args"] and "10.43.7.7:8091" not in moved["args"]
    assert init["args"][2] == "10.43.7.7:8090"  # the original is untouched
    assert gate.retarget(init, "10.43.1.1", "10.43.9.9") is None
    assert gate.retarget(init, "", "10.43.9.9") is None


# ---------------------------------------------------------------------------
# The evidence, parsed against the product's own texts
# ---------------------------------------------------------------------------


def _audit_entry(name, *, success, text, arguments=None):
    return {
        "step_type": "tool",
        "tool": {
            "name": name,
            "arguments": arguments or {},
            "result_preview": text,
            "success": success,
        },
    }


def _product_refusal():
    from agent.tools.network_access import offline_refusal

    context = types.SimpleNamespace(config={}, thread_id=None)
    network = {"tier": "no-internet", "public_internet": False}
    return offline_refusal(context, network, "web_search")


def test_the_refused_web_search_is_recognised_in_the_audit():
    refusal = _product_refusal()
    assert refusal.startswith(gate.REFUSAL_TEXT)
    calls = gate.audit_tool_calls(
        [
            {"step_type": "llm"},
            _audit_entry("web_search", success=False, text=refusal),
        ]
    )
    assert gate.web_search_refusal(calls)[0] == gate.PASS
    recorded_as_success = gate.audit_tool_calls(
        [_audit_entry("web_search", success=True, text=refusal)]
    )
    assert gate.web_search_refusal(recorded_as_success)[0] == gate.FAIL
    searched = gate.audit_tool_calls(
        [_audit_entry("web_search", success=False, text="Error: rate limited")]
    )
    assert gate.web_search_refusal(searched)[0] == gate.FAIL
    assert gate.web_search_refusal([])[0] == gate.INCONCLUSIVE


def test_the_curl_in_the_shell_is_read_from_its_result():
    command = {"command": "curl -m5 -sS https://example.org; echo rc=$?"}
    refused = gate.audit_tool_calls(
        [
            _audit_entry(
                "run_command",
                success=True,
                text="curl: (7) Failed to connect\nhttp=000\nrc=7",
                arguments=command,
            )
        ]
    )
    results = gate.shell_curl_results(refused, "example.org")
    assert results == [{"rc": 7, "http": "000", "success": True}]
    assert gate.curl_verdict(results, online=False)[0] == gate.PASS
    assert gate.curl_verdict(results, online=True)[0] == gate.FAIL
    reached = gate.audit_tool_calls(
        [
            _audit_entry(
                "shell_execute", success=True, text="http=200\nrc=0", arguments=command
            )
        ]
    )
    results = gate.shell_curl_results(reached, "example.org")
    assert gate.curl_verdict(results, online=True)[0] == gate.PASS
    assert gate.curl_verdict(results, online=False)[0] == gate.FAIL
    other_host = gate.shell_curl_results(reached, "example.com")
    assert gate.curl_verdict(other_host, online=True)[0] == gate.INCONCLUSIVE


def test_the_refusals_of_admission_are_recognised_by_the_products_texts():
    from orchestrator.schemas.job_create import JobCreate
    from orchestrator.services.config_overrides import refuse_caller_network_key
    from pydantic import ValidationError
    from shared.network_tiers import (
        NetworkSettings,
        NetworkTierRefused,
        TierPolicy,
        decide_network_tier,
    )

    settings = NetworkSettings(
        tiers={
            "no-internet": TierPolicy(public=False, caller_extra_body=False),
            "internet-only": TierPolicy(public=True, caller_extra_body=True),
            "home-allowed": TierPolicy(public=True, caller_extra_body=True),
        },
        default="internet-only",
    )
    rendered = list(gate.TIERS)
    wider = gate.wider_tier("internet-only", rendered)
    allowed = gate.allowed_under("internet-only", rendered)
    assert wider == "home-allowed" and allowed == ["no-internet", "internet-only"]
    with pytest.raises(NetworkTierRefused) as refused:
        decide_network_tier(
            work="job",
            settings=settings,
            has_project=True,
            project_tier=None,
            requested=wider,
        )
    assert gate.ceiling_refusal_ok(422, {"detail": str(refused.value)}, allowed)
    assert not gate.ceiling_refusal_ok(200, {"detail": str(refused.value)}, allowed)
    assert not gate.ceiling_refusal_ok(422, {"detail": "nope"}, allowed)
    assert gate.wider_tier("home-allowed", rendered) is None

    with pytest.raises(ValidationError) as invalid:
        JobCreate.model_validate({"description": "x", "network_tier": "bogus"})
    detail = [
        {"loc": ["body", *error["loc"]], "msg": error["msg"], "type": error["type"]}
        for error in invalid.value.errors()
    ]
    assert gate.field_refusal_ok(422, {"detail": detail})
    assert not gate.field_refusal_ok(422, {"detail": "description is required"})

    with pytest.raises(Exception) as caller_key:
        refuse_caller_network_key({"network": {"tier": "home-allowed"}})
    assert caller_key.value.status_code == 422
    assert gate.NETWORK_KEY_REFUSAL in gate.detail_text(
        {"detail": caller_key.value.detail}
    )


def test_the_frozen_network_record_must_match_exactly():
    record = {"tier": "no-internet", "public_internet": False}
    assert gate.frozen_network_ok(record, "no-internet", False)
    assert not gate.frozen_network_ok(record, "no-internet", True)
    assert not gate.frozen_network_ok({"tier": "no-internet"}, "no-internet", False)
    assert not gate.frozen_network_ok(None, "no-internet", False)


def test_kube_router_rules_are_counted_from_iptables():
    empty = "-N KUBE-ROUTER-FORWARD\n"
    assert gate.kube_router_rules(empty) == 0
    enforced = empty + (
        '-A KUBE-ROUTER-FORWARD -m comment --comment "rule to jump" -j KUBE-POD-FW-X\n'
        "-A KUBE-ROUTER-FORWARD -j KUBE-POD-FW-Y\n"
    )
    assert gate.kube_router_rules(enforced) == 2


def test_the_gate_daemonset_must_be_ready_on_every_node():
    ready = {"status": {"desiredNumberScheduled": 2, "numberReady": 2}}
    assert gate.gate_daemonset_problem(ready, 2) is None
    assert "1 of 2" in gate.gate_daemonset_problem(
        {"status": {"desiredNumberScheduled": 2, "numberReady": 1}}, 2
    )
    assert gate.gate_daemonset_problem(ready, 3)


def test_the_orchestrators_environment_is_parsed():
    tiers = json.dumps(
        {
            "internet-only": {"public": True},
            "home-allowed": {"public": True},
            "no-internet": {"public": False},
        }
    )
    _tiers, default, problems = gate.parse_network_env(tiers, "internet-only")
    assert default == "internet-only" and problems == []
    _t, _d, problems = gate.parse_network_env(
        json.dumps({"internet-only": {"public": True}}), "no-internet"
    )
    assert any("no-internet" in p for p in problems)
    assert gate.parse_network_env("", "")[2]
    assert gate.parse_gate_env("") is None
    with pytest.raises(gate.GateError):
        gate.parse_gate_env("{not json")
    with pytest.raises(gate.GateError):
        gate.parse_gate_env('{"image": "x"}')


def test_a_scratch_copy_points_its_in_cluster_peers_at_the_release_namespace():
    policy = {
        "metadata": {
            "name": "srw-workspace-policy-no-internet",
            "labels": {"srw.io/network-tier": "no-internet"},
        },
        "spec": {
            "podSelector": {"matchLabels": {"srw.io/component": "agent-workspace"}},
            "policyTypes": ["Ingress", "Egress"],
            "ingress": [
                {"from": [{"podSelector": {"matchLabels": {"app": "srw-agent"}}}]}
            ],
            "egress": [
                {
                    "to": [
                        {
                            "podSelector": {
                                "matchLabels": {
                                    "app.kubernetes.io/component": "workspace-gate"
                                }
                            }
                        }
                    ]
                },
                {
                    "to": [
                        {
                            "namespaceSelector": {
                                "matchLabels": {
                                    "kubernetes.io/metadata.name": "kube-system"
                                }
                            },
                            "podSelector": {},
                        }
                    ]
                },
                {"to": [{"ipBlock": {"cidr": "10.0.0.0/8"}}]},
            ],
        },
    }
    copied = gate.scratch_policy(policy, "ntg-1-scratch", "srw", "ntg-1")
    assert copied["metadata"] == {
        "name": "ntg-1-no-internet",
        "namespace": "ntg-1-scratch",
        "labels": {"srw.io/gate": "ntg-1"},
    }
    gate_peer, dns_peer, block = (rule["to"][0] for rule in copied["spec"]["egress"])
    assert gate_peer["namespaceSelector"] == {
        "matchLabels": {"kubernetes.io/metadata.name": "srw"}
    }
    assert dns_peer["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": "kube-system"
    }
    assert block == {"ipBlock": {"cidr": "10.0.0.0/8"}}
    assert copied["spec"]["ingress"] == []
    assert copied["spec"]["podSelector"] == policy["spec"]["podSelector"]
    assert "namespaceSelector" not in policy["spec"]["egress"][0]["to"][0]


def test_the_ledger_is_markdown_with_every_row_and_no_secret():
    report = gate.Report("ntg-0123abcd", secrets=["s3cret-token"])
    report.check("preflight", "a | b", True, "detail with s3cret-token")
    report.record("probes", "skipped one", gate.SKIP, "the start-up check is off")
    report.record("gate", "inconclusive one", gate.INCONCLUSIVE, "no control leaked")
    text = gate.ledger_markdown(
        report,
        {"commit": "abc1234", "command": "scripts/x --run", "left": ["nothing"]},
    )
    assert text.startswith("# Network tiers k3d gate `ntg-0123abcd`")
    assert "**FAIL**" in text and report.summary() in text
    assert "| a \\| b | PASS | detail with <redacted> |" in text
    assert text.index("## Preflight") < text.index("## Probes") < text.index("## Gate")
    assert "## Left on k3d" in text and "s3cret-token" not in text
    assert report.failed and "1 inconclusive" in report.summary()


# ---------------------------------------------------------------------------
# The chart's own render
# ---------------------------------------------------------------------------

needs_helm = pytest.mark.skipif(
    shutil.which("helm") is None, reason="Helm is not installed"
)


def _render(*arguments: str) -> list[dict]:
    out = subprocess.run(
        ["helm", "template", "srw", str(ROOT / "helm"), "-n", "srw"]
        + ["-f", str(ROOT / "helm/ci/test-values.yaml"), *arguments],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    return [doc for doc in yaml.safe_load_all(out) if doc]


def _k3d_extra_egress() -> list:
    example = yaml.safe_load(
        (ROOT / "deployment/values-local.yaml.example").read_text()
    )
    return example["workspace"]["networkPolicy"]["extraEgress"]


@needs_helm
def test_the_rendered_policies_and_environment_pass_the_preflight_parsers():
    # The example's Traefik rule, and a host port by address as local k3d
    # adds one: an operator's exception, not a public rule.
    host = {
        "ports": [{"port": 18080, "protocol": "TCP"}],
        "to": [{"ipBlock": {"cidr": "172.18.0.1/32"}}],
    }
    extra = [*_k3d_extra_egress(), host]
    docs = _render(
        "--set-json", f"workspace.networkPolicy.extraEgress={json.dumps(extra)}"
    )
    policies = [
        doc
        for doc in docs
        if doc["kind"] == "NetworkPolicy"
        and "srw.io/network-tier" in (doc["metadata"].get("labels") or {})
    ]
    assert gate.rendered_tiers(policies) == sorted(gate.TIERS)
    by_tier = {p["metadata"]["labels"]["srw.io/network-tier"]: p for p in policies}
    problems, extras = gate.no_internet_policy_review(by_tier["no-internet"])
    assert problems == [] and "172.18.0.1/32 on TCP 18080" in extras
    # The detector sees what makes the online networks online.
    online = " ".join(gate.no_internet_policy_problems(by_tier["internet-only"]))
    assert "public rule to 0.0.0.0/0" in online and "Tailscale" in online
    # The operator's extraEgress is found, and only it.
    assert gate.extra_egress_rules(by_tier["no-internet"]) == extra
    data = next(
        doc["data"]
        for doc in docs
        if doc["kind"] == "ConfigMap"
        and "WORKSPACE_STARTUP_GATE" in (doc.get("data") or {})
    )
    _tiers, _default, problems = gate.parse_network_env(
        data["WORKSPACE_NETWORK_TIERS"], data["WORKSPACE_NETWORK_DEFAULT"]
    )
    assert problems == []
    startup = gate.parse_gate_env(data["WORKSPACE_STARTUP_GATE"])
    daemonsets = [d for d in docs if d["kind"] == "DaemonSet"]
    assert startup["service"] in {d["metadata"]["name"] for d in daemonsets}
    copied = gate.scratch_policy(
        by_tier["no-internet"], "ntg-1-scratch", "srw", "ntg-1"
    )
    gate_rules = [
        rule
        for rule in copied["spec"]["egress"]
        if any(
            (peer.get("podSelector") or {})
            .get("matchLabels", {})
            .get("app.kubernetes.io/component")
            == "workspace-gate"
            for peer in rule.get("to") or []
        )
    ]
    assert [r["ports"] for r in gate_rules] == [[{"protocol": "TCP", "port": 8090}]]
    assert gate_rules[0]["to"][0]["namespaceSelector"] == {
        "matchLabels": {"kubernetes.io/metadata.name": "srw"}
    }


@needs_helm
def test_without_an_operator_rule_no_extra_egress_is_found():
    docs = _render()
    offline = next(
        doc
        for doc in docs
        if doc["kind"] == "NetworkPolicy"
        and (doc["metadata"].get("labels") or {}).get("srw.io/network-tier")
        == "no-internet"
    )
    assert gate.extra_egress_rules(offline) == []


# ---------------------------------------------------------------------------
# The programs that run inside pods, run here against local sockets
# ---------------------------------------------------------------------------


def test_the_embedded_programs_compile():
    for name in ("PROBE_PROGRAM", "WINDOW_PROGRAM", "HASH_PROGRAM"):
        compile(getattr(gate, name), name, "exec")


@pytest.fixture
def listener():
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(16)
    stop = threading.Event()

    def accept():
        server.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = server.accept()
                conn.close()
            except OSError:
                continue

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    yield server.getsockname()[1]
    stop.set()
    thread.join(timeout=2)
    server.close()


def _closed_port() -> int:
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = probe.getsockname()[1]
    probe.close()
    return port


@pytest.fixture
def dns_server():
    """Answers one A query with one record."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(("127.0.0.1", 0))
    sock.settimeout(5)

    def answer():
        try:
            data, peer = sock.recvfrom(1500)
        except OSError:
            return
        header = data[:2] + struct.pack("!HHHHH", 0x8180, 1, 1, 0, 0)
        record = b"\xc0\x0c" + struct.pack("!HHIH", 1, 1, 60, 4) + bytes([10, 43, 0, 1])
        sock.sendto(header + data[12:] + record, peer)

    thread = threading.Thread(target=answer, daemon=True)
    thread.start()
    yield sock.getsockname()[1]
    thread.join(timeout=5)
    sock.close()


def test_the_probe_program_classifies_what_it_reaches(listener, dns_server):
    closed = _closed_port()
    config = {
        "rounds": 2,
        "pause": 0,
        "probes": [
            {"name": "open", "kind": "tcp", "host": "127.0.0.1", "port": listener},
            {"name": "closed", "kind": "tcp", "host": "127.0.0.1", "port": closed},
            {"name": "name", "kind": "resolve", "query": "localhost"},
            {"name": "https", "kind": "https", "host": "127.0.0.1", "port": closed},
            {
                "name": "dns",
                "kind": "dns",
                "server": "127.0.0.1",
                "port": dns_server,
                "query": "example.org",
            },
        ],
    }
    done = subprocess.run(
        [sys.executable, "-", json.dumps(config)],
        input=gate.PROBE_PROGRAM,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert done.returncode == 0, done.stderr
    rounds = gate.parse_rounds(done.stdout)
    assert len(rounds) == 2
    assert rounds[0]["open"] == "open" and gate.reached(rounds[0]["open"])
    assert rounds[0]["closed"] == "refused" and not gate.reached(rounds[0]["closed"])
    assert rounds[0]["name"].startswith("resolved:")
    assert rounds[0]["https"] == "refused"
    assert rounds[0]["dns"] == "answer:rcode=0,an=1"


def test_the_window_program_counts_leaks_from_its_first_moment(listener):
    closed = _closed_port()

    def window(deny_port):
        config = {
            "targets": [
                {
                    "name": "public",
                    "host": "127.0.0.1",
                    "port": deny_port,
                    "role": "deny",
                },
                {
                    "name": "resolver",
                    "host": "127.0.0.1",
                    "port": listener,
                    "role": "allow",
                },
            ],
            "timeout": 0.25,
            "pause": 0.01,
            "duration": 0.2,
            "min_rounds": 3,
        }
        done = subprocess.run(
            [sys.executable, "-c", gate.WINDOW_PROGRAM, json.dumps(config)],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert done.returncode == 0, done.stderr
        assert done.stdout.startswith("STARTED")
        return gate.parse_summary(done.stdout), gate.parse_rounds(done.stdout)

    summary, rounds = window(closed)
    assert summary["leaks"] == {} and summary["allow_open_rounds"] == summary["rounds"]
    assert summary["rounds"] >= 3 and len(rounds) == summary["rounds"]
    summary, _rounds = window(listener)
    assert summary["leaks"]["public"] == summary["rounds"]
    assert summary["first_leak_ms"] is not None
    assert gate.window_verdict([("win-1", summary)], [])[0] == gate.FAIL
