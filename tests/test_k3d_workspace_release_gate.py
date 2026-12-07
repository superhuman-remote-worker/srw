"""Safety contract of the local k3d gate for workspace save, release and
restore (``scripts/k3d-workspace-release-gate.py``; never run against a
cluster here: every test either refuses before any call or answers the
kubectl calls with a fake)."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import subprocess
import sys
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
_PLAN_LINE = re.compile(r"^\s*(\d+[ab]?)\. \[(automated|manual)\] ", re.MULTILINE)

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


def test_plan_defaults_are_local_and_non_mutating(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert "dry run" in out and "nothing is touched" in out
    assert f"context {gate.CONTEXT}" in out and f"namespace {gate.NAMESPACE}" in out
    assert [found[0] for found in _PLAN_LINE.findall(out)] == [
        check_id for check_id, _, _ in gate.PLAN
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
        "9",
        "10",
        "11a",
        "11b",
        "12",
        "13",
    ]
    manual = {check_id for check_id, mode, _ in gate.PLAN if mode == "manual"}
    # Step 1 of the task made check 13 automated (see the module docstring).
    assert manual == {"7", "11b", "12"}
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    printed = _PLAN_LINE.findall(out)
    assert [check_id for check_id, _ in printed] == [c for c, _, _ in gate.PLAN]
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


def test_the_store_is_given_back_when_a_check_fails_after_the_deny(
    monkeypatch, no_cluster, capsys
):
    fake = FakeRunner(
        {
            gate.STEP_SETTINGS: _settings(),
            gate.STEP_MODEL: "1\n",
            gate.STEP_USER: "6ed1b6f4-4931-461f-ba92-1d98f062af10\n",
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
            gate.STEP_DENY: "New permissions: read false, write false\n",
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
