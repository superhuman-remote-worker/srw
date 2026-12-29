"""Safety contract of the local k3d gate for workspace save, release and
restore (``scripts/k3d-workspace-release-gate.py``; never run against a
cluster here: every test either refuses before any call or answers the
kubectl calls with a fake)."""

from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import re
import shutil
import subprocess
import sys
import threading
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-workspace-release-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_workspace_release_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]
_PLAN_LINE = re.compile(r"^\s*(\d+[abrv]?)\. \[(automated|manual)\] ", re.MULTILINE)

#: The store key of the fakes below, and what the orchestrator Pod reports
#: about its own access key (a digest, never the id).
_KEY_ID = "GK0123456789abcdef01234567"
_KEY_DIGEST = hashlib.sha256(_KEY_ID.encode()).hexdigest()[:16]
_GOOD_ENV = {
    "WORKSPACE_PVC_ENABLED": "false",
    "CONTAINER_IDLE_RELEASE_ENABLED": "true",
    "CONTAINER_IDLE_RELEASE_WAIT_MINUTES": "2",
    "CONTAINER_IDLE_RELEASE_MAX_FAILURES": "5",
}


@pytest.fixture
def no_cluster(monkeypatch):
    monkeypatch.setattr(
        subprocess, "run", lambda *a, **k: pytest.fail("must not touch the cluster")
    )


class FakeRunner:
    """Answers one test's kubectl calls by step name and records them.

    A step without an answer is recorded in ``unexpected`` and raises, so a
    test can tell "the gate went further than it should" from "the gate
    stopped by itself".
    """

    def __init__(self, answers):
        self.answers = answers
        self.calls = []
        self.unexpected = []

    def run(self, arguments, *, step, stdin=None, timeout=None):
        self.calls.append(
            SimpleNamespace(step=step, arguments=list(arguments), stdin=stdin or "")
        )
        if step not in self.answers:
            self.unexpected.append(step)
            raise gate.GateFailure(f"{step} has no fake answer")
        answer = self.answers[step]
        return answer(arguments, stdin) if callable(answer) else answer

    def steps(self, step):
        return [call for call in self.calls if call.step == step]


def _settings(env=None, store=True):
    return json.dumps(
        {
            "env": {**_GOOD_ENV, **(env or {})},
            "store": store,
            "bucket": "srw-snapshots",
            "key_digest": _KEY_DIGEST,
        }
    )


def _use(monkeypatch, fake):
    monkeypatch.setattr(gate, "KubectlRunner", lambda: fake)


_BOTH_MODES = pytest.mark.parametrize(
    "volumes", [False, True], ids=["no volume", "volume"]
)
_JOB = "0b7c2f4e-1d2a-4c3b-9e8f-6a5b4c3d2e1f"
_DURATIONS = {"quiesce": 140, "capture": 3200, "verify": 90, "settle": 20}


class _Clock:
    """Stands in for the gate's ``time``: a sleep moves the clock on, so a
    wait ends at once and the test can read how long the gate waited."""

    def __init__(self):
        self.now = 1000.0
        self.slept = 0.0

    def time(self):
        return self.now

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds
        self.slept += seconds


def _gate(monkeypatch, answers=None, *, volumes=False):
    """A run's gate object whose kubectl calls go to a fake (none by default,
    so a step the test did not stub fails it)."""
    fake = FakeRunner(answers or {})
    _use(monkeypatch, fake)
    argv = [*CONFIRMED, *(["--volumes"] if volumes else [])]
    return gate.Gate(gate.parser().parse_args(argv)), fake


def test_plan_defaults_are_local_and_non_mutating(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert "dry run" in out and "nothing is touched" in out
    assert f"context {gate.CONTEXT}" in out and f"namespace {gate.NAMESPACE}" in out
    assert [found[0] for found in _PLAN_LINE.findall(out)] == [
        check_id for check_id, _, _ in gate.PLAN if check_id != "11v"
    ]
    assert f"--run --confirm {gate.LOCAL_CONFIRMATION}" in out


@pytest.mark.parametrize(
    "argv",
    [
        ["--context", "k3d-other"],
        ["--context", "main"],
        ["--namespace", "default"],
        [*CONFIRMED, "--context", "k3d-other"],
        [*CONFIRMED, "--context", "main"],
        [*CONFIRMED, "--namespace", "default"],
    ],
)
def test_context_and_namespace_cannot_escape_the_local_cluster(argv, no_cluster):
    assert gate.main(argv) == 2


@pytest.mark.parametrize(
    "argv",
    [
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
    ],
)
def test_mutation_requires_exact_confirmation(argv, no_cluster):
    assert gate.main(argv) == 2


def test_gate_id_must_be_an_exact_slug(no_cluster):
    for bad in ("wsrg-xyz", "clig-0123abcd", "wsrg-0123ABCD", "wsrg-0123abcd0"):
        assert gate.main([*CONFIRMED, "--gate-id", bad]) == 2
        assert gate.main(["--gate-id", bad]) == 2
    good = gate.parser().parse_args([*CONFIRMED, "--gate-id", "wsrg-0123abcd"])
    assert gate.refusal(good) is None
    # Accepted, and without --run it is still only the plan.
    assert gate.main(["--gate-id", "wsrg-0123abcd"]) == 0


@pytest.mark.parametrize(
    "argv",
    [
        ["--sweep"],
        ["--gate-id", "wsrg-0123abcd", "--sweep"],
        [*CONFIRMED, "--sweep"],
    ],
)
def test_sweep_needs_run_confirm_and_gate_id(argv, no_cluster):
    assert gate.main(argv) == 2


@pytest.mark.parametrize(
    "argv",
    [
        [*CONFIRMED, "--model", "bad model; rm -rf /"],
        [*CONFIRMED, "--user", "Robert'); DROP TABLE users;--"],
    ],
)
def test_values_that_reach_sql_or_a_shell_are_checked_first(argv, no_cluster):
    assert gate.main(argv) == 2


def test_kubectl_runner_always_pins_context_and_namespace(monkeypatch):
    observed = {}

    def fake_run(argv, **kwargs):
        observed["argv"] = argv
        observed["kwargs"] = kwargs
        return SimpleNamespace(returncode=0, stdout="{}", stderr="")

    monkeypatch.setattr(gate.subprocess, "run", fake_run)
    runner = gate.KubectlRunner()
    assert runner.run(["get", "pods"], step="test") == "{}"
    assert observed["argv"][:5] == [
        "kubectl",
        "--context",
        "k3d-srw",
        "--namespace",
        "srw",
    ]
    assert observed["argv"][5:] == ["get", "pods"]
    # Every call has a time limit.
    assert observed["kwargs"]["timeout"] > 0


def test_subprocess_failure_never_echoes_output_or_arguments(monkeypatch):
    private_marker = "-----BEGIN PRIVATE KEY-----"

    def fake_run(_argv, **_kwargs):
        return SimpleNamespace(
            returncode=41,
            stdout=private_marker,
            stderr="credential-bearing internal endpoint",
        )

    monkeypatch.setattr(gate.subprocess, "run", fake_run)
    runner = gate.KubectlRunner()
    with pytest.raises(gate.GateFailure) as caught:
        runner.run(
            ["exec", "pod", "--", "tool", "argument-must-not-echo"],
            step="redacted operation",
            stdin=private_marker,
        )
    message = str(caught.value)
    assert message == "redacted operation failed (rc=41)"
    assert private_marker not in message
    assert "endpoint" not in message
    assert "argument-must-not-echo" not in message

    def timed_out(argv, **_kwargs):
        raise subprocess.TimeoutExpired(argv, 5, output=private_marker)

    monkeypatch.setattr(gate.subprocess, "run", timed_out)
    with pytest.raises(gate.GateFailure) as caught:
        runner.run(["exec", "argument-must-not-echo"], step="slow operation")
    assert str(caught.value) == "slow operation timed out"
    # Nothing of the call travels on as the cause of the failure either.
    assert caught.value.__cause__ is None and caught.value.__suppress_context__


@pytest.mark.parametrize(
    ("env", "store", "named"),
    [
        ({"WORKSPACE_PVC_ENABLED": "true"}, True, "WORKSPACE_PVC_ENABLED"),
        (
            {"CONTAINER_IDLE_RELEASE_ENABLED": "false"},
            True,
            "CONTAINER_IDLE_RELEASE_ENABLED",
        ),
        (
            {"CONTAINER_IDLE_RELEASE_WAIT_MINUTES": "15"},
            True,
            "CONTAINER_IDLE_RELEASE_WAIT_MINUTES",
        ),
        ({}, False, "snapshot store"),
    ],
)
def test_wrong_values_are_refused_before_any_job_is_created(
    env, store, named, monkeypatch, no_cluster, capsys
):
    fake = FakeRunner(
        {
            gate.STEP_SETTINGS: _settings(env, store),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
        }
    )
    _use(monkeypatch, fake)
    assert gate.main(CONFIRMED) != 0
    out = capsys.readouterr()
    assert named in out.out + out.err
    # The settings were read; nothing that creates anything was attempted.
    assert fake.unexpected == []
    assert {call.step for call in fake.calls} <= {
        gate.STEP_SETTINGS,
        gate.STEP_MODEL,
        gate.STEP_USER,
    }
    assert not any("/api/jobs" in call.stdin for call in fake.calls)


@pytest.mark.parametrize(
    ("argv", "volumes"),
    [([], "true"), (["--volumes"], "false"), (["--volumes"], None)],
)
def test_volumes_mode_needs_the_volume_setting(
    argv, volumes, monkeypatch, no_cluster, capsys
):
    fake = FakeRunner(
        {
            gate.STEP_SETTINGS: _settings({"WORKSPACE_PVC_ENABLED": volumes}),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
        }
    )
    _use(monkeypatch, fake)

    assert gate.main([*CONFIRMED, *argv]) != 0

    wanted = "true" if argv else "false"
    out = capsys.readouterr().out
    assert f"WORKSPACE_PVC_ENABLED is {volumes!r}; the gate needs {wanted}" in out
    assert [call.step for call in fake.calls] == [gate.STEP_SETTINGS]


def test_the_volume_setting_that_fits_the_mode_is_accepted():
    for volumes, value in ((False, "false"), (False, None), (True, "true")):
        settings = json.loads(_settings({"WORKSPACE_PVC_ENABLED": value}))
        assert gate.requirement_problem(settings, volumes=volumes) is None


def test_a_missing_model_row_is_refused_before_any_job_is_created(
    monkeypatch, no_cluster, capsys
):
    fake = FakeRunner(
        {
            gate.STEP_SETTINGS: _settings(),
            gate.STEP_MODEL: "0\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
        }
    )
    _use(monkeypatch, fake)
    assert gate.main(CONFIRMED) != 0
    assert "model" in capsys.readouterr().out
    assert fake.unexpected == []
    assert not any("/api/jobs" in call.stdin for call in fake.calls)


def test_the_plan_lists_every_check_in_order_and_marks_the_manual_ones(
    no_cluster, capsys
):
    assert [check_id for check_id, _, _ in gate.PLAN] == [
        "1",
        "2",
        "3",
        "4",
        "5",
        "6",
        "7",
        "8",
        "8r",
        "9",
        "10",
        "11a",
        "11b",
        "11v",
        "12",
        "13",
    ]
    manual = {check_id for check_id, mode, _ in gate.PLAN if mode == "manual"}
    # Step 1 of the task made check 13 automated (see the module docstring).
    assert manual == {"7", "11b", "12"}
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    printed = _PLAN_LINE.findall(out)
    # 11v is about volumes, which this mode has not.
    assert [check_id for check_id, _ in printed] == [
        c for c, _, _ in gate.PLAN if c != "11v"
    ]
    assert {check_id for check_id, mode in printed if mode == "manual"} == manual
    # The model stand-in comes from the Stage 3 evidence folder; the gate
    # deploys none.
    assert "deploy.yaml" in out and "standin.py" in out
    assert "2026-12-03-workspace-release-stage-3-k3d-live-pass-evidence" in out
    assert "The gate deploys no model" in out
    # Every automated check the plan names is a method the run calls.
    for check_id, mode, _ in gate.PLAN:
        if mode == "automated" and check_id != "1":
            assert callable(getattr(gate.Gate, f"check_{check_id}"))
    assert [c for c, m, _ in gate.PLAN if m == "automated" and c != "1"] == list(
        gate.AUTOMATED
    )


@pytest.mark.parametrize("argv", [[], ["--volumes"]])
def test_the_plan_says_what_the_restarts_do_to_others(argv, no_cluster, capsys):
    assert gate.main(argv) == 0
    line = next(
        line
        for line in capsys.readouterr().out.splitlines()
        if line.lstrip().startswith("8r.")
    )
    for words in ("for everybody on this cluster", "two to six times", "other people"):
        assert words in line


_ON_A_VOLUME = ["2", "3", "4", "5", "6", "8", "8r", "11v"]


def test_volumes_mode_plans_the_checks_of_workspaces_on_a_volume(no_cluster, capsys):
    assert gate.main(["--volumes"]) == 0
    out = capsys.readouterr().out
    assert [found[0] for found in _PLAN_LINE.findall(out)] == ["1", *_ON_A_VOLUME]
    assert "WORKSPACE_PVC_ENABLED=true" in out
    assert "--run --confirm LOCAL-K3D-DISPOSABLE --volumes" in out


@_BOTH_MODES
@pytest.mark.parametrize("commands", ["true", "false", None])
def test_a_run_goes_through_the_checks_of_its_mode(
    volumes, commands, monkeypatch, no_cluster, capsys
):
    fake = FakeRunner(
        {
            gate.STEP_SETTINGS: _settings(
                {
                    "WORKSPACE_PVC_ENABLED": "true" if volumes else "false",
                    "COMPLETION_COMMANDS_ENABLED": commands,
                }
            ),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
            gate.STEP_IMAGES: "docker.io/library/postgres:17",
            gate.STEP_NODES: "amd64",
        }
    )
    _use(monkeypatch, fake)
    ran = []
    monkeypatch.setattr(gate.Gate, "start_batch", lambda self: ran.append("batch"))
    for check_id in gate.AUTOMATED:
        monkeypatch.setattr(
            gate.Gate,
            f"check_{check_id}",
            lambda self, check_id=check_id: ran.append(check_id) or "fine",
        )
    monkeypatch.setattr(gate.Gate, "inventory", lambda self: {})
    monkeypatch.setattr(gate.Gate, "remove_run_objects", lambda self: True)

    assert gate.main([*CONFIRMED, *(["--volumes"] if volumes else [])]) == 0
    out = capsys.readouterr().out
    if volumes:
        # Nobody reads the jobs of the checks that this mode leaves out.
        assert ran == _ON_A_VOLUME
        assert "MANUAL" not in out
    else:
        assert ran == ["2", "batch", *"3 4 5 6 8 8r 9 10 11a 13".split()]
        assert "11v" not in out
    assert fake.unexpected == []
    assert "not run" not in out
    # Both settings are run, so the output has to say which one this was.
    on = "on" if commands == "true" else "off"
    assert out.count(f"completion commands {on}") == 2


@pytest.mark.parametrize("value", ["false", "0", "no", "off", " OFF "])
def test_volumes_mode_needs_the_save_at_a_jobs_end(value):
    settings = json.loads(
        _settings({"WORKSPACE_PVC_ENABLED": "true", "JOB_FINAL_SAVE_ENABLED": value})
    )
    assert "JOB_FINAL_SAVE_ENABLED" in gate.requirement_problem(settings, volumes=True)
    settings["env"]["WORKSPACE_PVC_ENABLED"] = "false"
    assert gate.requirement_problem(settings, volumes=False) is None


_INDEX = {
    "manifests": [
        {"digest": "sha256:amd", "platform": {"os": "linux", "architecture": "amd64"}},
        {"digest": "sha256:arm", "platform": {"os": "linux", "architecture": "arm64"}},
        {"digest": "sha256:att", "platform": {"os": "unknown"}},
    ]
}
_ONLY_ARM = {"manifests": _INDEX["manifests"][1:]}


@pytest.mark.parametrize(
    ("image", "registry", "problem"),
    [
        ("srw-registry:5000/srw-ws:t1", {"srw-ws/manifests/t1": {}}, None),
        (
            "srw-registry:5000/srw-ws:t1",
            {"srw-ws/manifests/t1": _INDEX, "srw-ws/manifests/sha256:amd": {}},
            None,
        ),
        # The nightly clean-up leaves the tag, which still answers, and takes
        # what it points to.
        ("srw-registry:5000/srw-ws:t1", {"srw-ws/manifests/t1": _INDEX}, "sha256:amd"),
        (
            "srw-registry:5000/srw-ws:t1",
            {"srw-ws/manifests/t1": _ONLY_ARM, "srw-ws/manifests/sha256:arm": {}},
            "for amd64",
        ),
        ("srw-registry:5000/srw-ws:t1", {}, "t1"),
        (
            "srw-registry:5000/a/srw-ws:t1@sha256:own",
            {"a/srw-ws/manifests/sha256:own": {}},
            None,
        ),
        ("ghcr.io/somebody/srw-ws:t1", {}, None),
    ],
    ids=[
        "plain",
        "index",
        "index without its parts",
        "index for other nodes",
        "gone",
        "digest",
        "elsewhere",
    ],
)
def test_an_image_that_nobody_can_pull_is_refused_before_any_job_is_created(
    image, registry, problem, monkeypatch, no_cluster
):
    g, fake = _gate(
        monkeypatch,
        {
            gate.STEP_SETTINGS: _settings({"WORKSPACE_IMAGE": image}),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
            gate.STEP_IMAGES: "docker.io/library/postgres:17 docker.io/library/nats:2",
            gate.STEP_NODES: "amd64 amd64",
        },
    )
    monkeypatch.setattr(gate, "read_registry", lambda path: registry.get(path))

    found = g.requirements()

    if problem is None:
        assert found is None
    else:
        assert image in found and problem in found
    assert fake.unexpected == []


def test_the_image_of_an_init_container_is_looked_up_too(monkeypatch, no_cluster):
    init = "srw-registry:5000/srw-init:t1"
    g, _ = _gate(
        monkeypatch,
        {
            gate.STEP_SETTINGS: _settings(),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
            gate.STEP_IMAGES: lambda arguments, _stdin: (
                "docker.io/library/postgres:17 "
                + (init if ".initContainers[*].image" in arguments[-1] else "")
            ),
            gate.STEP_NODES: "amd64",
        },
    )
    monkeypatch.setattr(gate, "read_registry", lambda path: None)
    assert init in (g.requirements() or "")


def test_a_registry_that_does_not_answer_is_not_an_image_that_is_gone(monkeypatch):
    def refused(request, timeout):
        assert request.full_url == "http://localhost:5005/v2/srw-ws/manifests/t1"
        raise error

    monkeypatch.setattr(gate.urllib.request, "urlopen", refused)
    error = gate.urllib.error.HTTPError("", 404, "", {}, None)
    assert gate.read_registry("srw-ws/manifests/t1") is None
    for error in (ConnectionRefusedError(), TimeoutError()):
        with pytest.raises(gate.GateFailure, match="registry does not answer"):
            gate.read_registry("srw-ws/manifests/t1")
    for code in (401, 500, 503):
        error = gate.urllib.error.HTTPError("", code, "", {}, None)
        with pytest.raises(gate.GateFailure, match=f"answered HTTP {code}"):
            gate.read_registry("srw-ws/manifests/t1")


_ALLOW_READ_WRITE = ["allow", "--read", "--write", "srw-snapshots", "--key", _KEY_ID]


def _only_check_9(monkeypatch, deny_answer):
    """A whole run in which only check 9 does anything: the store key's
    calls are answered by a fake, every other check is skipped."""
    fake = FakeRunner(
        {
            gate.STEP_SETTINGS: _settings(),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
            gate.STEP_IMAGES: "",
            gate.STEP_NODES: "amd64",
            gate.STEP_KEYS: (
                "List of keys:\n"
                "GKaaaaaaaaaaaaaaaaaaaaaaaa  someone-else\n"
                f"{_KEY_ID}  srw-snapshots\n"
            ),
            gate.STEP_RIGHTS: (
                "Bucket: 0123\nAuthorized keys:\n"
                f"  RW   {_KEY_ID}  srw-snapshots\n"
                "  R    GKaaaaaaaaaaaaaaaaaaaaaaaa  someone-else\n"
            ),
            gate.STEP_DENY: deny_answer,
            gate.STEP_ALLOW: "New permissions: read true, write true\n",
        }
    )
    _use(monkeypatch, fake)
    for check_id in gate.AUTOMATED:
        if check_id != "9":
            monkeypatch.setattr(gate.Gate, f"check_{check_id}", lambda self: "skipped")
    monkeypatch.setattr(gate.Gate, "inventory", lambda self: {})
    monkeypatch.setattr(gate.Gate, "start_batch", lambda self: None)
    monkeypatch.setattr(gate.Gate, "remove_run_objects", lambda self: True)
    monkeypatch.setattr(gate.Gate, "released_batch_job", lambda self, label: "b" * 8)
    monkeypatch.setattr(gate.Gate, "store_down_job", lambda self: "a" * 8)
    return fake


def test_the_store_is_given_back_when_a_check_fails_after_the_deny(
    monkeypatch, no_cluster, capsys
):
    fake = _only_check_9(monkeypatch, "New permissions: read false, write false\n")

    def fails_after_the_deny(self, job_id):
        assert self.store_denied is not None
        raise gate.GateFailure("wait for the store-down job's release failed (rc=1)")

    monkeypatch.setattr(gate.Gate, "expect_not_released", fails_after_the_deny)

    assert gate.main(CONFIRMED) == 1
    out = capsys.readouterr().out
    assert len(fake.steps(gate.STEP_DENY)) == 1
    deny = fake.steps(gate.STEP_DENY)[0].arguments
    assert deny[-6:] == ["deny", "--read", "--write", "srw-snapshots", "--key", _KEY_ID]
    # Given back once, with exactly the rights the key had: read and write.
    allows = fake.steps(gate.STEP_ALLOW)
    assert len(allows) == 1
    assert allows[0].arguments[-6:] == [
        "allow",
        "--read",
        "--write",
        "srw-snapshots",
        "--key",
        _KEY_ID,
    ]
    assert fake.unexpected == []
    assert re.search(r"9\. FAIL", out)
    # Only the key's first 8 characters are ever printed.
    assert _KEY_ID[:8] in out and _KEY_ID not in out


def test_the_store_is_given_back_in_check_9_when_the_deny_call_itself_fails(
    monkeypatch, no_cluster, capsys
):
    # A deny that times out may still have been applied: check 9's own
    # finally gives the store back, before any later check runs against it.
    def deny_times_out(arguments, stdin):
        raise gate.GateFailure(f"{gate.STEP_DENY} timed out")

    fake = _only_check_9(monkeypatch, deny_times_out)
    checked = []
    monkeypatch.setattr(
        gate.Gate,
        "expect_not_released",
        lambda self, job_id: checked.append(job_id) or "not released",
    )
    later = []

    def check_10(self):
        later.append((self.store_denied, len(fake.steps(gate.STEP_ALLOW))))
        return "skipped"

    monkeypatch.setattr(gate.Gate, "check_10", check_10)

    assert gate.main(CONFIRMED) == 1
    out = capsys.readouterr().out
    assert len(fake.steps(gate.STEP_DENY)) == 1
    assert checked == []
    # Given back by check 9 itself: check 10 already found it so.
    assert later == [(None, 1)]
    allows = fake.steps(gate.STEP_ALLOW)
    assert len(allows) == 1
    assert allows[0].arguments[-6:] == _ALLOW_READ_WRITE
    assert fake.unexpected == []
    assert re.search(r"9\. FAIL .*timed out", out)
    assert _KEY_ID not in out


_RUN_JOBS = [f"{n}" * 8 + "-1d2a-4c3b-9e8f-6a5b4c3d2e1f" for n in range(1, 7)]
_KEPT_JOB = "0" * 8 + "-1d2a-4c3b-9e8f-6a5b4c3d2e1f"
_SESSION = "7" * 8 + "-1d2a-4c3b-9e8f-6a5b4c3d2e1f"
_CONNECTOR = "8" * 8 + "-1d2a-4c3b-9e8f-6a5b4c3d2e1f"


def _cleanup_gate(monkeypatch, *, memory=True, stays=()):
    """A run's gate at its cleanup. The database holds six jobs of the run,
    the job kept for 11b, one Session and one connector; with ``memory`` the
    gate's memory holds the same ids (a sweep's holds none). Each removal
    answers "removed" and takes its row away, except the ids in ``stays``."""
    db = {
        "jobs": [{"id": job, "kept": False} for job in _RUN_JOBS]
        + [{"id": _KEPT_JOB, "kept": True}],
        "threads": [{"id": _SESSION}],
        "connectors": [{"id": _CONNECTOR}],
    }

    def table(name):
        return lambda _arguments, _stdin: json.dumps(db[name])

    def remove_fixture(_arguments, stdin):
        assert json.loads(stdin)["connectors"] == [_CONNECTOR]
        db["connectors"] = [row for row in db["connectors"] if row["id"] in stays]
        return json.dumps({"repository": True})

    g, fake = _gate(
        monkeypatch,
        {
            "find the run's jobs": table("jobs"),
            "find the run's Sessions": table("threads"),
            "find the run's connectors": table("connectors"),
            "remove the repository fixture": remove_fixture,
        },
    )
    removed = []

    def removal(name):
        def remove(row_id):
            removed.append(row_id)
            if row_id not in stays:
                db[name] = [row for row in db[name] if row["id"] != row_id]
            return True

        return remove

    g.remove_job = removal("jobs")
    g.remove_session = removal("threads")
    if memory:
        g.jobs = {f"job {n}": job for n, job in enumerate(_RUN_JOBS)}
        g.jobs["kept"] = _KEPT_JOB
        g.sessions = [_SESSION]
        g.connectors = [_CONNECTOR]
    return g, fake, removed


@pytest.mark.parametrize("memory", [True, False], ids=["run", "sweep"])
def test_the_cleanup_counts_what_is_left_from_the_database(
    memory, monkeypatch, no_cluster, capsys
):
    # Gate run 1: everything was removed, but the recount still added the
    # ids in the gate's memory and printed "left: 7 job(s), 1 Session(s),
    # 1 connector(s)".
    g, fake, removed = _cleanup_gate(monkeypatch, memory=memory)

    assert g.remove_run_objects() is True
    out = capsys.readouterr().out
    assert "left:" not in out
    assert g.cleanup_failed == []
    assert fake.unexpected == []
    # A sweep finds the interrupted run's objects in the database alone.
    assert sorted(removed) == sorted([_SESSION, *_RUN_JOBS])
    assert len(fake.steps("find the run's jobs")) == 2


@_BOTH_MODES
@pytest.mark.parametrize(
    "claim",
    [f"pvc-ws-thread-{_SESSION[:12]}", f"pvc-workspace-{_RUN_JOBS[0][:12]}"],
    ids=["Session", "job"],
)
def test_a_claim_that_outlives_its_owner_is_named(
    claim, volumes, monkeypatch, no_cluster, capsys
):
    g, fake, _ = _cleanup_gate(monkeypatch)
    g.args.volumes = volumes
    fake.answers["look for the run's claims"] = lambda arguments, _: "".join(
        f"persistentvolumeclaim/{name}\n" for name in arguments if name == claim
    )
    monkeypatch.setattr(gate, "time", _Clock())

    assert g.remove_run_objects() is not volumes
    assert ("1 claim(s)" in capsys.readouterr().out) is volumes
    if volumes:
        # A claim goes a moment after its owner.
        assert len(fake.steps("look for the run's claims")) > 1


def test_the_cleanup_names_what_the_database_still_holds(
    monkeypatch, no_cluster, capsys
):
    g, fake, _removed = _cleanup_gate(monkeypatch, stays={_RUN_JOBS[0]})

    assert g.remove_run_objects() is False
    out = capsys.readouterr().out
    assert "left: 1 job(s), 0 Session(s), 0 connector(s)" in out
    assert fake.unexpected == []


def _check_2_gate(monkeypatch, releases, *, volumes=False):
    """Check 2 with its cluster steps stubbed; the job row's
    ``last_idle_release`` answers ``releases`` in turn, then the last one."""
    g, _ = _gate(monkeypatch, {"read the job's claim": f"{_CLAIM} "}, volumes=volumes)
    clock = _Clock()
    monkeypatch.setattr(gate, "time", clock)
    reads = []

    def job_row(job_id):
        reads.append(job_id)
        release = releases[min(len(reads), len(releases)) - 1]
        return {"status": "pending_review", "last_release": release}

    g.create_job = lambda label: _JOB
    g.wait_review = lambda job_id, **kwargs: None
    g.ready_pod = lambda *args, **kwargs: "pod"
    g.workspace = lambda pod, script, **kwargs: "ignored=yes\n"
    g.wait_suspended = lambda job_id, **kwargs: {
        "transitions": [[12.5, {"workspace_lifecycle.state": "suspended"}]]
    }
    g.job_row = job_row
    return g, clock, reads


def test_check_2_waits_for_the_release_durations_after_suspended(
    monkeypatch, no_cluster
):
    # The view says suspended one write before the release's record is done.
    g, clock, reads = _check_2_gate(
        monkeypatch,
        [
            None,
            {"outcome": "released"},
            {"outcome": "released", "durations_ms": _DURATIONS},
        ],
    )
    detail = g.check_2()
    assert "suspended 12.5 s" in detail
    assert "quiesce=140 capture=3200 verify=90 settle=20" in detail
    assert len(reads) == 3
    assert 0 < clock.slept < gate.DURATIONS_WAIT_SECONDS


def test_check_2_fails_when_the_release_durations_never_come(monkeypatch, no_cluster):
    g, clock, reads = _check_2_gate(
        monkeypatch,
        [{"outcome": "released", "durations_ms": {"quiesce": 140, "capture": 3200}}],
    )
    with pytest.raises(gate.GateFailure, match=r"lacks \['verify', 'settle'\]"):
        g.check_2()
    # Failed only once the wait was over, not on the first read.
    assert gate.DURATIONS_WAIT_SECONDS == 60
    assert clock.slept >= gate.DURATIONS_WAIT_SECONDS
    assert len(reads) > 1


_CLAIM = "c1a1c1a1-1d2a-4c3b-9e8f-6a5b4c3d2e1f"
_OTHER_CLAIM = "d" * 8 + _CLAIM[8:]


@pytest.mark.parametrize(
    ("durations", "problem"),
    [
        ({"quiesce": 1700, "settle": 11200}, None),
        ({"settle": 11200}, r"lacks \['quiesce'\]"),
        (_DURATIONS, "copied"),
    ],
)
def test_check_2_knows_the_steps_of_a_release_on_a_volume(
    durations, problem, monkeypatch, no_cluster
):
    g, _, _ = _check_2_gate(
        monkeypatch, [{"outcome": "released", "durations_ms": durations}], volumes=True
    )
    if problem is None:
        assert "quiesce=1700 settle=11200" in g.check_2()
        assert g.claim == _CLAIM
    else:
        with pytest.raises(gate.GateFailure, match=problem):
            g.check_2()


def _asleep_on_a_volume(monkeypatch, *, claim=_CLAIM, archive=None, released_on=_CLAIM):
    """The gate after check 2 put its job to sleep on ``_CLAIM``."""
    g, fake = _gate(
        monkeypatch,
        {
            "read the job's claim": f"{claim} ",
            "look into the job's archive": json.dumps(
                archive or {"error": "NoSuchKey"}
            ),
            "list the job's Pods": '{"items": []}',
        },
        volumes=True,
    )
    g.jobs = {"release": _JOB}
    g.results = {"2": ("PASS", ""), "5": ("PASS", "")}
    g.claim = _CLAIM
    g.job_row = lambda job_id: {
        "status": "pending_review",
        "last_release": {"outcome": "released", "pvc_uid": released_on},
    }
    return g, fake


def test_check_3_wants_nothing_copied_from_a_volume(monkeypatch, no_cluster):
    g, fake = _asleep_on_a_volume(monkeypatch)
    assert "no archive" in g.check_3()
    asked = json.loads(fake.steps("look into the job's archive")[0].stdin)
    assert (asked["action"], asked["job"]) == ("lists", _JOB)

    g, _ = _asleep_on_a_volume(monkeypatch, archive={"readable": True, "listed": True})
    with pytest.raises(gate.GateFailure, match="was copied"):
        g.check_3()
    g, _ = _asleep_on_a_volume(monkeypatch, released_on=None)
    with pytest.raises(gate.GateFailure, match="names the claim None"):
        g.check_3()
    # A store that does not answer proves nothing.
    g, _ = _asleep_on_a_volume(
        monkeypatch, archive={"error": "EndpointConnectionError"}
    )
    with pytest.raises(gate.GateFailure, match="EndpointConnectionError"):
        g.check_3()


def _wake_answers(g, *, notice_count=1):
    """The steps of checks 5 and 6 as a job that wakes well answers them."""
    seen = {}
    g.files = {"uncommitted.txt": "ab" * 32}
    g.resume = lambda job_id, **kwargs: {
        "act_status": 200,
        "reached": True,
        "t0": 1.0,
        "transitions": [[0.5, {"workspace_lifecycle.state": "waking"}]],
    }

    def in_pod(_program, spec, **kwargs):
        seen["notice"] = spec["notice"]
        return {"found": True, "notice_count": notice_count, "seconds": 9}

    g.in_pod = in_pod
    g.wait_review = lambda job_id, **kwargs: None
    g.wait_suspended = lambda job_id, **kwargs: {}
    g.ready_pod = lambda *args, **kwargs: "pod"
    g.workspace = lambda pod, script, **kwargs: (
        f"sha uncommitted.txt {'ab' * 32}\ngit_status_rc=0\n"
    )
    g.agent_marks = lambda job_id: (None, 1)
    g.watch = lambda path, **kwargs: {
        "act_fields": {"status": "restoring"},
        "transitions": [[3.0, {"status": "active", "source": gate.LIVE_WORKSPACE}]],
    }
    g.api = lambda *args, **kwargs: (200, None)
    return seen


@pytest.mark.parametrize("check", ["4", "5", "6"])
def test_the_job_checks_want_the_same_claim_all_along(check, monkeypatch, no_cluster):
    g, _ = _asleep_on_a_volume(monkeypatch)
    _wake_answers(g)
    assert "same claim" in getattr(g, f"check_{check}")()

    g, _ = _asleep_on_a_volume(monkeypatch, claim=_OTHER_CLAIM)
    _wake_answers(g)
    with pytest.raises(gate.GateFailure, match="another claim"):
        getattr(g, f"check_{check}")()


@_BOTH_MODES
def test_check_5_looks_for_the_notice_of_its_mode(volumes, monkeypatch, no_cluster):
    from shared import workspace_restore_notice as product

    assert product.VOLUME_NOTICE.startswith(gate.VOLUME_NOTICE)
    assert product.RESTORED_NOTICE.startswith(gate.RESTORED_NOTICE)
    g, _ = _asleep_on_a_volume(monkeypatch)
    g.args.volumes = volumes
    seen = _wake_answers(g)
    g.check_5()
    assert seen["notice"] == (gate.VOLUME_NOTICE if volumes else gate.RESTORED_NOTICE)


class _WatchedClock(_Clock):
    """A clock that runs the gate's ``looks`` twice a second while somebody
    sleeps; the gate itself runs them in threads."""

    looks = ()

    def sleep(self, seconds):
        until = self.now + seconds
        while self.now < until:
            self.now += 0.5
            for look in self.looks:
                look()


class FakeEndedJobs:
    """The jobs of check 11v, at the level of the gate's steps. Seconds after
    a job's end is asked for the clock decides: at ``saved`` its archive is in
    the store, at ``gone`` its claim is asked to go, which takes ``marked``.
    The request that ends the job answers after ``takes``. The store's clock
    is ``late``."""

    def __init__(
        self,
        monkeypatch,
        *,
        saved=20,
        gone=40,
        marked=2,
        takes=0,
        late=0,
        archive=None,
        dies=(),
    ):
        self.clock = _WatchedClock()
        monkeypatch.setattr(gate, "time", self.clock)
        self.saved, self.gone, self.marked = saved, gone, marked
        self.takes, self.late = takes, late
        self.archive = archive or {"readable": True, "listed": True}
        self.dies = dies  # the jobs that have no Pod although they should
        self.asleep, self.ended, self.log = set(), {}, []
        self.gate, self.runner = _gate(
            monkeypatch,
            {
                "read the job's claim": self.claim,
                "look into the job's archive": self.look,
            },
            volumes=True,
        )
        g = self.gate
        g.create_job = self.create
        g.wait_review = lambda job_id, **kwargs: None
        g.wait_suspended = lambda job_id, **kwargs: self.asleep.add(job_id)
        g.ready_pod = lambda kind, job_id, **kwargs: "pod"
        g.workspace = self.write
        g.pods = lambda selector, **kwargs: (
            [] if selector.split("=")[-1] in {*self.asleep, *self.dies} else [{}]
        )
        g.end_job = self.end
        g.meanwhile = self.meanwhile

    @contextlib.contextmanager
    def meanwhile(self, *looks):
        self.clock.looks = looks
        yield
        self.clock.looks = ()

    def create(self, label):
        self.log.append(label)
        self.gate.jobs[label] = label
        return label

    def write(self, _pod, script, **_kwargs):
        assert "git" not in script
        self.log.append(re.search(r"> (\S+)", script).group(1))
        return ""

    def end(self, job_id, how):
        self.ended[job_id] = self.clock.now
        self.log.append((how, job_id))
        self.clock.sleep(self.takes)
        return []

    def since_end(self, name):
        job_id = next(job for job in self.gate.jobs if job[:12] in name)
        now, self.clock.now = self.clock.now, self.clock.now + 0.1  # a look takes this
        return now - self.ended[job_id] if job_id in self.ended else -1

    def claim(self, arguments, _stdin):
        since = self.since_end(arguments[2])
        if since < self.gone:
            return f"{_CLAIM} "
        if since >= self.gone + self.marked:
            return ""
        # Whole seconds, as Kubernetes writes them.
        going = datetime.fromtimestamp(int(self.clock.now - since + self.gone), UTC)
        return f"{_CLAIM} {going:%Y-%m-%dT%H:%M:%SZ}"

    def look(self, _arguments, stdin):
        spec = json.loads(stdin)
        assert spec["file"] == "home/agent-host/workspace/not-pushed.txt"
        if self.since_end(spec["job"]) < self.saved:
            return json.dumps({"error": "NoSuchKey"})
        written = self.ended[spec["job"]] + self.saved
        return json.dumps(
            {
                **self.archive,
                "written": int(written - self.late),
                "behind": self.clock.now - int(self.clock.now - self.late),
            }
        )


_ELEVEN_V = ["asleep-cancel", "asleep-approve", "awake-cancel", "awake-approve"]


@pytest.mark.parametrize(
    "how",
    [
        {},
        {"takes": 60},
        {"takes": 60, "saved": 20.2, "gone": 22.5, "marked": 0},
        {"takes": 1, "saved": 0.2, "gone": 3},
        {"takes": 60, "late": 5},
        {"takes": 60, "late": -5},
    ],
    ids=[
        "after the request",
        "in the request",
        "close together",
        "at once",
        "store late",
        "store early",
    ],
)
def test_check_11v_ends_four_jobs_and_wants_the_file_before_the_claim_goes(
    how, monkeypatch, no_cluster
):
    jobs = FakeEndedJobs(monkeypatch, **how)

    detail = jobs.gate.check_11v()

    assert list(jobs.gate.jobs) == _ELEVEN_V
    ends = [entry for entry in jobs.log if isinstance(entry, tuple)]
    assert ends == [
        ("cancel", "asleep-cancel"),
        ("approve", "asleep-approve"),
        ("cancel", "awake-cancel"),
        ("approve", "awake-approve"),
    ]
    assert jobs.asleep == {"asleep-cancel", "asleep-approve"}
    # A job that is to sleep has its file before the next one is made: it
    # could be asleep by the time that one waits.
    file = "workspace/not-pushed.txt"
    assert jobs.log[:4] == ["asleep-cancel", file, "asleep-approve", file]
    # Each has its file before it ends, and one that is awake ends at once,
    # not after the next one was made: it would be asleep by then.
    at = jobs.log.index
    assert at(("cancel", "awake-cancel")) < at("awake-approve")
    assert jobs.log.count(file) == 4
    assert "archive lists the file" in detail
    assert jobs.runner.unexpected == []


@pytest.mark.parametrize(
    ("how", "problem"),
    [
        # A product that deletes first: all of it in the request, or after it.
        ({"takes": 60, "gone": 20, "saved": 40}, "went before its files were saved"),
        ({"takes": 3, "gone": 1, "saved": 2}, "went before its files were saved"),
        # The store's clock makes the archive look older than it is.
        ({"takes": 60, "gone": 20, "saved": 22, "late": 5}, "order not seen"),
        ({"takes": 60, "gone": 20, "saved": 20.4, "late": 1}, "order not seen"),
        ({"gone": 20, "saved": 40}, "went, and the store has no archive"),
        ({"saved": 9999}, "went, and the store has no archive"),
        ({"takes": 60, "saved": 9999}, "went, and the store has no archive"),
        (
            {"archive": {"readable": True, "listed": False}},
            "went, and its archive does not list the file",
        ),
        ({"archive": {"readable": False, "listed": False}}, "cannot be read"),
        # Written and gone in one second: perhaps in the right order.
        ({"takes": 60, "saved": 20.6, "gone": 20.9, "marked": 0}, "order not seen"),
        ({"saved": 20.6, "gone": 20.9}, "order not seen"),
        ({"gone": 9999}, "is still there"),
        ({"dies": ("awake-cancel",)}, "has no Pod any more"),
    ],
    ids=[
        "claim first, in the request",
        "claim first, at once",
        "claim first, store late",
        "claim first, store a second late",
        "claim first, archive later",
        "no archive",
        "no archive, in the request",
        "file missing",
        "unreadable",
        "too close",
        "too close, marked",
        "stays",
        "asleep",
    ],
)
def test_check_11v_fails_when_the_file_is_not_safe_or_the_claim_stays(
    how, problem, monkeypatch, no_cluster
):
    jobs = FakeEndedJobs(monkeypatch, **how)
    with pytest.raises(gate.GateFailure, match=problem):
        jobs.gate.check_11v()


def test_check_11v_fails_when_another_claim_has_the_name(monkeypatch, no_cluster):
    jobs = FakeEndedJobs(monkeypatch)
    claim = jobs.claim
    jobs.runner.answers["read the job's claim"] = lambda *args: (
        claim(*args).replace(_CLAIM, _OTHER_CLAIM if jobs.ended else _CLAIM)
    )
    with pytest.raises(gate.GateFailure, match="another claim"):
        jobs.gate.check_11v()


@pytest.mark.parametrize(
    ("times", "order"),
    [
        # A look found the file, and a later one still found the claim.
        ({"written": 20, "saved": 25, "stood": 30, "went": 40}, "saved first"),
        # No such pair of looks; the times of the store and the cluster tell.
        ({"written": 20, "saved": 41, "stood": 30, "went": 40}, "saved first"),
        # They tell nothing where the store's clock is wrong or not known.
        (
            {"written": 20, "saved": 41, "stood": 30, "went": 40, "behind": 5},
            "not seen",
        ),
        (
            {"written": 20, "saved": 41, "stood": 30, "went": 40, "behind": -5},
            "not seen",
        ),
        (
            {"written": 20, "saved": 41, "stood": 30, "went": 40, "behind": None},
            "not seen",
        ),
        (
            {"written": 45, "saved": 46, "stood": 30, "went": 40, "behind": -5},
            "not seen",
        ),
        # The first proof does not need it.
        (
            {"written": 20, "saved": 25, "stood": 30, "went": 40, "behind": None},
            "saved first",
        ),
        # What it may be late counts.
        (
            {"written": 28.5, "saved": 41, "stood": 30, "went": 40, "behind": 1.2},
            "not seen",
        ),
        (
            {"written": 38, "saved": 41, "stood": 35, "marked": 39, "went": 40},
            "saved first",
        ),
        ({"written": 42, "saved": 43, "stood": 38, "went": 40.5}, "claim first"),
        (
            {"written": 41, "saved": 42, "stood": 38, "marked": 39, "went": 41},
            "claim first",
        ),
        # Both times are whole seconds: the same one says nothing.
        (
            {"written": 39, "saved": 41, "stood": 38.5, "marked": 39, "went": 40},
            "not seen",
        ),
        # Between the last look with the claim and the first one without it.
        ({"written": 39, "saved": 41, "stood": 38, "went": 40.5}, "not seen"),
        ({"written": 29.5, "saved": 41, "stood": 30, "went": 40.5}, "not seen"),
        ({"stood": 38, "went": 40.5}, "not seen"),
        ({"written": 20, "saved": 25, "stood": 30}, "not seen"),
    ],
)
def test_the_order_is_only_told_where_the_times_prove_it(times, order):
    # ``behind`` 0.0: the store's clock is right, and its second just began.
    seen = gate.EndSeen(claim=_CLAIM, **{"behind": 0.0, **times})
    assert seen.order() == order


def test_the_gate_looks_again_and_again_while_the_end_runs(monkeypatch):
    g, _ = _gate(monkeypatch)
    monkeypatch.setattr(gate, "LOOK_PAUSE_SECONDS", 0.001)
    looks = {"claim": 0, "archive": 0}
    enough = {name: threading.Event() for name in looks}

    def look(name):
        looks[name] += 1
        if looks[name] == 3:
            enough[name].set()
        raise gate.GateFailure("one look that failed is not the last one")

    with g.meanwhile(lambda: look("claim"), lambda: look("archive")):
        # The end runs here, and it takes as long as it takes.
        assert all(event.wait(30) for event in enough.values())
    after = dict(looks)
    threading.Event().wait(0.05)
    assert looks == after


def test_the_looks_stop_when_the_end_fails(monkeypatch):
    g, _ = _gate(monkeypatch)
    before = threading.active_count()
    with pytest.raises(gate.GateFailure, match="the end failed"):
        with g.meanwhile(lambda: None):
            raise gate.GateFailure("the end failed")
    assert threading.active_count() == before


def _run_store_program(monkeypatch, store, spec):
    """The in-pod store program with ``store`` in place of boto3's client."""
    boto3 = SimpleNamespace(client=lambda *args, **kwargs: store)
    config = SimpleNamespace(Config=lambda **kwargs: None)
    monkeypatch.setitem(sys.modules, "boto3", boto3)
    monkeypatch.setitem(sys.modules, "botocore.config", config)
    monkeypatch.setenv("S3_ENDPOINT", "http://store.invalid")
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(spec)))
    printed = io.StringIO()
    with contextlib.redirect_stdout(printed):
        exec(compile(gate.IN_POD_S3, "IN_POD_S3", "exec"), {})
    return json.loads(printed.getvalue())


@pytest.mark.skipif(shutil.which("zstd") is None, reason="needs zstd")
@pytest.mark.parametrize("late", [0, 5, None])
@pytest.mark.parametrize("name", ["not-pushed.txt", "other.txt"])
def test_the_store_program_finds_a_file_in_an_archive(
    name, late, monkeypatch, tmp_path
):
    # The one in-pod program with logic of its own; boto3 is the only fake.
    home = tmp_path / "home" / "agent-host" / "workspace"
    home.mkdir(parents=True)
    (home / name).write_text("x")
    packed = subprocess.run(
        "tar -cf - home | zstd -q -1", shell=True, cwd=tmp_path, capture_output=True
    )

    class Store:
        def get_object(self, *, Bucket, Key):
            assert Key == f"jobs/{_JOB}/env.tar.zst"
            headers = {}
            if late is not None:
                now = datetime.now(UTC) - timedelta(seconds=late)
                headers["date"] = format_datetime(now, usegmt=True)
            return {
                "Body": io.BytesIO(packed.stdout),
                "LastModified": datetime(2026, 12, 24, 12, 0, 7, tzinfo=UTC),
                "ResponseMetadata": {"HTTPHeaders": headers},
            }

    asked = {
        "action": "lists",
        "job": _JOB,
        "file": "home/agent-host/workspace/not-pushed.txt",
    }
    found = _run_store_program(monkeypatch, Store(), asked)
    behind = found.pop("behind")
    # The header has whole seconds.
    assert behind is None if late is None else late <= behind < late + 1.5
    assert found == {
        "readable": True,
        "listed": name == "not-pushed.txt",
        "written": datetime(2026, 12, 24, 12, 0, 7, tzinfo=UTC).timestamp(),
    }


def test_the_inventory_names_the_runs_own_objects_that_are_left(monkeypatch):
    # A run that was killed while a save was under way leaves an archive that
    # no later delete knows about.
    other = "5f0c1d2e-3a4b-4c5d-8e6f-7a8b9c0d1e2f"
    keys = [
        f"jobs/{_JOB}/env.tar.zst",
        f"jobs/{_JOB}/manifest.json",
        f"jobs/{other}/env.tar.zst",
        "threads/x/env.tar.zst",
    ]

    class Store:
        def list_objects_v2(self, *, Bucket):
            return {"Contents": [{"Key": k, "ETag": "e", "Size": 1} for k in keys]}

    g, fake = _gate(
        monkeypatch,
        {
            "read the model rows": "1 rows x\n",
            gate.STEP_KEYS: "",
            "list the store": lambda _arguments, stdin: json.dumps(
                _run_store_program(monkeypatch, Store(), json.loads(stdin))
            ),
            "read the other jobs": "0 jobs -\n",
            "read the other Sessions": "0 Sessions -\n",
        },
    )
    left = "S3 objects of the run that are left"
    assert left not in g.inventory()

    g.removed_ids = ([_JOB], [])  # what a clean-up of an earlier run knows
    found = g.inventory()
    assert found[left] == f"2 under jobs/{_JOB}/"
    assert found["S3 objects outside the run"].startswith("2 objects ")
    # The job kept for a check by hand sleeps in the store on purpose.
    g.jobs["kept"] = other
    found = g.inventory()
    assert found[left] == f"2 under jobs/{_JOB}/"
    assert found["S3 objects outside the run"].startswith("1 objects ")
    assert fake.unexpected == []


class FakeSession:
    """A cluster with one Session, at the level of kubectl.

    ``stage`` is where its workspace is. A release takes 13 s and a wake 5 s,
    about as on k3d, and only while an orchestrator lives; a new one goes on
    with either. The clock is the test's, and every kubectl call takes a
    third of a second of it.
    """

    RELEASE_SECONDS = 13

    def __init__(self, clock, *, durations, stop_seconds=3, wakes=(5,)):
        self.clock = clock
        self.durations = durations
        self.stop_seconds = stop_seconds  # how long the old Pod takes to go
        self.wakes = list(wakes)  # how long each wake takes; the last one stays
        self.stage = "awake"
        self.since = clock.now
        self.orchestrator = "srw-orchestrator-1"
        self.replaced_meanwhile = False  # its Pod, while the Session waited
        self.pod = 1  # which workspace Pod it has
        self.pod_goes = self.pod_is_new = True
        self.claims = {}  # stage -> UID, where it is not _CLAIM
        self.file = None
        self.seq = self.consumed = 0
        self.stops = []  # the stage each time the orchestrator is stopped
        self.survived = 0  # stops that stopped nobody
        self.restarted = 0
        self.runner = FakeRunner(
            {
                gate.STEP_RESTART: self.restart,
                gate.STEP_STOP: self.stop,
                gate.STEP_ROLLOUT: self.rolled_out,
                "read the Session row": self.row,
                "read the Session's queue": self.queue,
                "read the Session's claim": self.claim,
                "arm the model stand-in": '{"status": 200}',
                "create the Session": self.answer({"id": _SESSION}),
                "send a message": self.message,
                "find the workspace Pod": self.workspace_pod,
                "look for the Session's Pod": self.workspace_pod,
                "write the Session's file": self.write,
                "read the Session's file": lambda *_: f"{self.file}\n",
                "end the Session": self.end,
                "resume the Session": self.resume,
                "delete the Session": self.answer({}),
                "look for the Session": "[]",
            }
        )
        run = self.runner.run

        def timed(arguments, **kwargs):
            clock.now += 0.33
            self.move_on()
            return run(arguments, **kwargs)

        self.runner.run = timed

    @staticmethod
    def answer(body):
        return json.dumps({"status": 200, "text": json.dumps(body)})

    def go_to(self, stage):
        self.stage, self.since = stage, self.clock.now

    def move_on(self):
        if self.orchestrator is None:
            return
        after = self.clock.now - self.since
        if self.stage == "awake" and after > gate.WAIT_SECONDS:
            self.go_to("releasing")
            if self.replaced_meanwhile:
                self.orchestrator = "srw-orchestrator-evicted-and-made-again"
        elif self.stage == "releasing" and after > self.RELEASE_SECONDS:
            self.go_to("asleep")
        elif self.stage == "waking" and after > self.wakes[0]:
            self.go_to("awake")
            self.consumed = self.seq
            self.pod += self.pod_is_new
            if len(self.wakes) > 1:
                self.wakes.pop(0)

    def restart(self, arguments, _stdin):
        assert arguments == ["rollout", "restart", gate.ORCHESTRATOR]
        return ""

    def stop(self, arguments, _stdin):
        assert arguments[:2] == ["delete", "pod"] and "--grace-period=1" in arguments
        self.stops.append(self.stage)
        self.clock.now += self.stop_seconds
        self.move_on()
        if ["-l", gate.ORCHESTRATOR_SELECTOR] == arguments[2:4] or (
            self.orchestrator in arguments
        ):
            self.orchestrator = None
        self.survived += self.orchestrator is not None
        return ""

    def rolled_out(self, arguments, _stdin):
        assert arguments[:3] == ["rollout", "status", gate.ORCHESTRATOR]
        self.clock.now += 40
        self.since = self.clock.now
        self.restarted += 1
        self.orchestrator = f"srw-orchestrator-{self.restarted + 1}"
        return ""

    def row(self, *_):
        asleep = self.stage in ("releasing", "asleep")
        workspace = {
            "awake": "ready",
            "releasing": "retiring_process_zero",
            "asleep": "suspended",
            "waking": "created",
            "ended": "deleted",
        }[self.stage]
        return json.dumps(
            [
                {
                    "status": "suspended"
                    if asleep
                    else "ended"
                    if self.stage == "ended"
                    else "awaiting_user",
                    "lane": "stateless",
                    "workspace": workspace,
                    "releasing": self.stage == "releasing",
                    "creating": self.stage == "waking",
                    "durations": self.durations if self.stage == "asleep" else None,
                }
            ]
        )

    def queue(self, *_):
        state = "done" if self.consumed == self.seq else "queued"
        return json.dumps(
            [{"state": state, "input": self.seq, "consumed": self.consumed}]
        )

    def message(self, *_):
        assert self.orchestrator is not None
        self.seq += 1
        if self.stage == "awake":
            self.consumed = self.seq
            self.since = self.clock.now
        else:
            self.go_to("waking")
        return self.answer({})

    def claim(self, arguments, _stdin):
        assert arguments[:3] == ["get", "pvc", f"pvc-ws-thread-{_SESSION[:12]}"]
        return self.claims.get(self.stage, _CLAIM)

    def workspace_pod(self, *_):
        status = {
            "phase": "Running",
            "containerStatuses": [{"name": gate.WORKSPACE_CONTAINER, "ready": True}],
        }
        metadata = {"name": "ws-thread", "uid": f"pod-{self.pod}"}
        there = self.stage == "awake" or (self.stage == "asleep" and not self.pod_goes)
        pod = {"metadata": metadata, "status": status}
        return json.dumps({"items": [pod] if there else []})

    def write(self, _arguments, stdin):
        content = re.search(r"printf '%s' '([0-9a-f]+)' > ", stdin).group(1)
        self.file = hashlib.sha256(content.encode()).hexdigest()
        return ""

    def end(self, *_):
        self.go_to("ended")
        return self.answer({})

    def resume(self, *_):
        self.go_to("waking")
        return self.answer({})


def _session_gate(monkeypatch, *, volumes, durations=None, **kwargs):
    clock = _Clock()
    monkeypatch.setattr(gate, "time", clock)
    expected = {"quiesce": 1700, "settle": 11200}
    if not volumes:
        expected = _DURATIONS
    session = FakeSession(clock, durations=durations or expected, **kwargs)
    _use(monkeypatch, session.runner)
    argv = [*CONFIRMED, *(["--volumes"] if volumes else [])]
    return gate.Gate(gate.parser().parse_args(argv)), session


@_BOTH_MODES
def test_the_restart_check_fires_during_sleep_and_during_wake(
    volumes, monkeypatch, no_cluster
):
    g, session = _session_gate(monkeypatch, volumes=volumes)

    detail = g.check_8r()

    assert session.stops == ["releasing", "waking"]
    assert session.survived == 0
    assert session.runner.unexpected == []
    # Each time: seen in the row, stopped at once, read again while no
    # orchestrator lives, and only then a new one.
    steps = [call.step for call in session.runner.calls]
    for at in (i for i, step in enumerate(steps) if step == gate.STEP_STOP):
        assert steps[at - 1 : at + 4] == [
            "read the Session row",
            gate.STEP_STOP,
            "read the Session row",
            gate.STEP_RESTART,
            gate.STEP_ROLLOUT,
        ]
    # The message that wakes it comes after the first restart is over.
    wake = [i for i, step in enumerate(steps) if step == "send a message"][1]
    assert steps.index(gate.STEP_ROLLOUT) < wake
    assert "the sleep was cut" in detail and "wake 1 was cut" in detail
    assert ("same claim" in detail) is volumes


def test_the_orchestrator_that_lives_at_that_moment_is_stopped(monkeypatch, no_cluster):
    # Its Pod was replaced while the Session waited: a name read before the
    # wait would stop nobody.
    g, session = _session_gate(monkeypatch, volumes=True)
    session.replaced_meanwhile = True

    assert "the sleep was cut" in g.check_8r()
    assert session.survived == 0


def test_the_jobs_of_later_checks_sleep_before_the_restart(monkeypatch, no_cluster):
    # A job's release that a restart cuts stays open for 15 minutes.
    g, session = _session_gate(monkeypatch, volumes=False)
    g.jobs = {"held": _JOB, "corrupt": _JOB}
    waited = []

    def released(label):
        waited.append((label, len(session.runner.calls)))
        if label == "held":
            raise gate.GateFailure("not released")
        return _JOB

    monkeypatch.setattr(g, "released_batch_job", released)

    g.check_8r()

    assert waited == [("held", 0), ("corrupt", 0)]


def test_a_session_is_asleep_only_once_its_release_is_over():
    # The release writes the record's status before it removes its marker.
    row = {"status": "suspended", "workspace": "suspended", "releasing": True}
    assert not gate.Gate.session_asleep(row)
    assert gate.Gate.session_asleep({**row, "releasing": False})


def test_a_restart_that_cuts_no_sleep_is_no_pass(monkeypatch, no_cluster):
    # The old orchestrator goes on for its 15 s drain: the release, 13 s long,
    # is over before it stops, and the check would prove nothing.
    g, session = _session_gate(monkeypatch, volumes=True, stop_seconds=15)

    with pytest.raises(gate.GateFailure, match="not proven, run it again"):
        g.check_8r()
    assert session.stops == ["releasing"]
    # The Session is removed all the same, once an orchestrator answers.
    steps = [call.step for call in session.runner.calls]
    assert steps.index(gate.STEP_ROLLOUT) < steps.index("delete the Session")


@pytest.mark.parametrize("fast", [0.2, 2], ids=["never seen", "over while it stops"])
def test_a_wake_that_was_over_is_tried_again_from_the_sleep(
    fast, monkeypatch, no_cluster
):
    g, session = _session_gate(monkeypatch, volumes=True, wakes=(*[fast] * 4, 5))

    assert "wake 5 was cut" in g.check_8r()
    assert session.stops[-1] == "waking"
    assert session.pod == 6


@pytest.mark.parametrize("fast", [0.2, 2], ids=["never seen", "over while it stops"])
def test_five_wakes_that_were_over_prove_nothing(fast, monkeypatch, no_cluster):
    g, session = _session_gate(monkeypatch, volumes=True, wakes=(fast,))

    with pytest.raises(gate.GateFailure, match="not proven, run it again"):
        g.check_8r()
    assert session.pod == 6
    # Nobody's orchestrator is stopped for a wake that is known to be over.
    assert session.stops == ["releasing", *(["waking"] * 5 if fast == 2 else [])]


@_BOTH_MODES
@pytest.mark.parametrize("check", ["8", "8r"])
@pytest.mark.parametrize(
    ("lie", "problem"),
    [("pod_goes", "asleep, but its Pod is there"), ("pod_is_new", "the old Pod")],
)
def test_a_pod_that_never_went_fails_the_session_checks(
    lie, problem, check, volumes, monkeypatch, no_cluster
):
    # The row says suspended, and later ready, all the same.
    g, session = _session_gate(monkeypatch, volumes=volumes)
    setattr(session, lie, False)

    with pytest.raises(gate.GateFailure, match=problem):
        getattr(g, f"check_{check}")()


def test_a_release_that_copied_a_volume_fails_the_restart_check(
    monkeypatch, no_cluster
):
    g, _ = _session_gate(monkeypatch, volumes=True, durations={"capture": 500})

    with pytest.raises(gate.GateFailure, match="copied"):
        g.check_8r()


@pytest.mark.parametrize(
    ("volumes", "durations", "again"),
    [
        (True, {}, True),
        (False, {"quiesce": 1700, "settle": 11200}, True),
        # A step too many is no matter of passes.
        (True, _DURATIONS, False),
    ],
)
def test_a_release_with_steps_missing_says_to_run_it_again(
    volumes, durations, again, monkeypatch, no_cluster
):
    g, session = _session_gate(monkeypatch, volumes=volumes)
    session.durations = durations

    with pytest.raises(gate.GateFailure) as failed:
        g.check_8()
    assert ("a later pass finished it; run it again" in str(failed.value)) is again


@pytest.mark.parametrize("check", ["8", "8r"])
@pytest.mark.parametrize(
    ("stage", "when"), [("asleep", "asleep"), ("awake", "after the wake")]
)
def test_another_claim_fails_the_session_checks(
    check, stage, when, monkeypatch, no_cluster
):
    g, session = _session_gate(monkeypatch, volumes=True)
    message = session.message

    def message_that_wakes(*args):
        if session.stage == "asleep":
            session.claims.setdefault("awake", _OTHER_CLAIM)
        return message(*args)

    if stage == "asleep":
        session.claims["asleep"] = _OTHER_CLAIM
    else:
        session.runner.answers["send a message"] = message_that_wakes

    with pytest.raises(gate.GateFailure, match=f"another claim {when}"):
        getattr(g, f"check_{check}")()


@pytest.mark.parametrize(
    ("volumes", "durations", "passes"),
    [
        (True, {"quiesce": 1700, "settle": 11200}, True),
        (True, _DURATIONS, False),
        (True, {"settle": 11200}, False),
        (False, _DURATIONS, True),
        (False, {"quiesce": 1700, "settle": 11200}, False),
    ],
)
def test_check_8_knows_the_steps_of_a_release_with_and_without_a_volume(
    volumes, durations, passes, monkeypatch, no_cluster
):
    g, session = _session_gate(monkeypatch, volumes=volumes, durations=durations)
    if passes:
        assert "settle=" in g.check_8()
    else:
        with pytest.raises(gate.GateFailure, match="durations_ms"):
            g.check_8()
    assert session.runner.unexpected == []


@pytest.mark.parametrize(("status", "passes"), [(200, True), (302, False)])
def test_check_6_opens_the_ide_proxy_at_the_workspace_folder(
    status, passes, monkeypatch, no_cluster
):
    g, _ = _gate(monkeypatch)
    g.results["5"] = ("PASS", "")
    g.files = {"uncommitted.txt": "ab" * 32}
    g.released_job = lambda: _JOB
    g.wait_suspended = lambda job_id, **kwargs: {}
    g.agent_marks = lambda job_id: (None, 1)
    g.watch = lambda path, **kwargs: {
        "act_fields": {"status": "restoring"},
        "transitions": [[3.0, {"status": "active", "source": gate.LIVE_WORKSPACE}]],
    }
    g.job_row = lambda job_id: {"status": "pending_review"}
    g.ready_pod = lambda *args, **kwargs: "pod"
    g.workspace = lambda pod, script, **kwargs: f"sha uncommitted.txt {'ab' * 32}\n"
    calls = []

    def api(method, path, body=None, **kwargs):
        calls.append((method, path))
        return status, None

    g.api = api
    if passes:
        assert g.check_6().endswith("proxy 200")
    else:
        with pytest.raises(gate.GateFailure, match="HTTP 302"):
            g.check_6()
    # The path the product's own IDE URL opens (ide_session.py), not the bare
    # proxy root, which code-server answers with a redirect.
    assert calls == [
        ("GET", f"/api/ide/{_JOB}/proxy/?folder=/home/agent-host/workspace")
    ]


def test_a_remote_url_is_named_by_its_shape_without_its_token():
    token = "s3cr3t-t0ken-value"
    assert (
        gate.remote_shape(f"https://oauth2:{token}@gitea.example:3000/o/r.git")
        == "https://<credentials>@gitea.example:3000/o/r.git"
    )
    assert (
        gate.remote_shape(f"https://{token}@forge.example/o/r.git")
        == "https://<credentials>@forge.example/o/r.git"
    )
    assert gate.remote_shape("ssh://git@srw-gitea:2222/o/r.git") == (
        "ssh://<credentials>@srw-gitea:2222/o/r.git"
    )
    assert gate.remote_shape("srw-repo-" + "0" * 32 + ":o/r.git") == (
        "srw-repo-" + "0" * 32 + ":o/r.git"
    )
    assert gate.remote_shape(f"{token}@host:o/r.git") == "<credentials>@host:o/r.git"
    assert gate.remote_shape("") == "<no remote>"
    for url in (
        f"https://oauth2:{token}@gitea.example:3000/o/r.git",
        f"{token}@host:o/r.git",
    ):
        assert token not in gate.remote_shape(url)


@pytest.mark.parametrize(
    "name",
    [
        "IN_POD_API",
        "IN_POD_WATCH",
        "IN_POD_FIRST_TURN",
        "IN_POD_REQUEST_COUNT",
        "IN_POD_SETTINGS",
        "IN_POD_S3",
        "IN_POD_CONTROL",
        "IN_POD_REPOSITORY",
    ],
)
def test_the_in_pod_programs_are_valid_python(name):
    # Compiled only, never run: a typo would otherwise first show on the
    # cluster, as a step that "failed" with no output to read.
    compile(getattr(gate, name), name, "exec")
