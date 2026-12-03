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

import importlib.util
import json
import shutil
import socket
import struct
import subprocess
import sys
import threading
import types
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
        [*CONFIRMED, "--extra-egress-url", "http://cloud.localhost/"],
        [*CONFIRMED, "--public-resolver", "one.one.one.one"],
        [*CONFIRMED, "--public-ssh", "github.com"],
        [*CONFIRMED, "--cluster-service", "srw-gitea"],
        [*CONFIRMED, "--run-timeout", "30"],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert "refused:" in capsys.readouterr().err


def test_the_window_goes_up_to_sixty_starts_and_the_egress_probe_can_be_skipped():
    args = gate.parser().parse_args(
        [*CONFIRMED, "--window-starts", "60", "--extra-egress-url", ""]
    )
    assert gate.refusal(args) is None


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


def _fake_gate(tmp_path, monkeypatch, *, view=LOCAL_VIEW, fail_http=None):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )
    monkeypatch.setattr(gate, "checkout_commit", lambda: "abc1234")
    args = gate.parser().parse_args(
        [*CONFIRMED, "--gate-id", "ntg-0123abcd", "--ledger", str(tmp_path / "l.md")]
    )
    args.argv = [*CONFIRMED]
    g = gate.Gate(args)
    calls: dict[str, list] = {"kubectl": [], "http": [], "sql": []}

    def kube_rc(argv, *, namespace=None, data=None, timeout=120):
        calls["kubectl"].append(list(argv))
        if argv[:2] == ["config", "view"]:
            return 0, json.dumps(view), ""
        if argv[:2] == ["get", "nodes"]:
            return 0, json.dumps(NODES), ""
        if argv[:1] == ["get"]:
            return 0, ("" if "name" in argv else '{"items": []}'), ""
        return 0, "", ""

    def call(token, method, path, body=None):
        calls["http"].append((method, path))
        if fail_http and fail_http(method, path):
            raise RuntimeError(f"{method} {path} broke")
        return 204, None

    monkeypatch.setattr(g, "kube_rc", kube_rc)
    monkeypatch.setattr(g, "call", call)
    monkeypatch.setattr(g, "psql", lambda sql: calls["sql"].append(sql) or "")
    monkeypatch.setattr(g, "admin_token", lambda: "admin-bearer-secret")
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
        g.sessions["S1"] = {"id": "33333333-3333-3333-3333-333333333333", "token": "t"}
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
    "extra_egress",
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
    "extra_egress": "answer:404",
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
    extra = _k3d_extra_egress()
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
    assert gate.no_internet_policy_problems(by_tier["no-internet"]) == []
    # The detector sees what makes the online networks online.
    online = " ".join(gate.no_internet_policy_problems(by_tier["internet-only"]))
    assert "ipBlock 0.0.0.0/0" in online and "Tailscale" in online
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
