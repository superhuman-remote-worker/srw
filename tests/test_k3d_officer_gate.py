"""Safety contract and verdicts of the local k3d gate for an officer built
from two automations (``scripts/k3d-officer-gate.py``; never run here).

The gate's cluster run is recorded in the design vault. What these tests pin
is what can be judged without a cluster: the plan and the guards that refuse
anything outside local k3d, the model defaulting to the local router, the
rule every row is judged by (a recorded no starts no worker, anything else
exactly one), a row turning inconclusive when the orchestrator was replaced
under it, and the cleanup being attempted after a failed check.
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SCRIPT = ROOT / "scripts" / "k3d-officer-gate.py"
_SPEC = importlib.util.spec_from_file_location("k3d_officer_gate", _SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
gate = importlib.util.module_from_spec(_SPEC)
sys.modules[_SPEC.name] = gate
_SPEC.loader.exec_module(gate)

CONFIRMED = ["--run", "--confirm", gate.LOCAL_CONFIRMATION]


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
        ["--namespace", "superhuman-remote-worker"],
        ["--run"],
        ["--run", "--confirm", "yes"],
        ["--confirm", gate.LOCAL_CONFIRMATION],
        [*CONFIRMED, "--run-id", "prod"],
        [*CONFIRMED, "--run-id", "ogc-0a1b2c3d"],
        [*CONFIRMED, "--rows", "1,2"],
        [*CONFIRMED, "--rows", "S,9"],
        [*CONFIRMED, "--rows", ""],
    ],
)
def test_anything_outside_the_local_boundary_is_refused(argv, no_cluster, capsys):
    assert gate.main(argv) == 2
    assert capsys.readouterr().err.startswith("refused: ")


def test_without_run_it_prints_the_plan_and_touches_nothing(no_cluster, capsys):
    assert gate.main([]) == 0
    out = capsys.readouterr().out
    assert "row S" in out and "row 7" in out
    assert f"--run --confirm {gate.LOCAL_CONFIRMATION}" in out


def test_the_model_defaults_to_the_local_router():
    args = gate.parser().parse_args([])
    assert args.model == "DeepSeek-V4.1-Flash"
    assert args.context == "k3d-srw" and args.namespace == "srw"


def test_the_orchestrator_is_restarted_only_when_asked():
    """Row 6 deletes the orchestrator's pod; it is not in the default run."""
    assert "6" not in gate.DEFAULT_ROWS.split(",")
    assert "6" in gate.ALL_ROWS
    assert gate.refusal(gate.parser().parse_args([*CONFIRMED, "--rows", "S,6"])) is None


def test_the_gate_and_the_loop_agree_on_what_unfinished_means():
    from orchestrator.database.repositories import officers

    assert set(gate.UNFINISHED) == set(officers.UNFINISHED_STATUSES)


def test_the_wake_prompt_names_the_two_declared_outcomes():
    from orchestrator.services import officer_loop, officer_setup

    prompt = officer_setup.DEFAULT_WAKE_PROMPT
    assert officer_loop.OUTCOME_WAKE in prompt
    assert officer_loop.OUTCOME_NO_WAKE in prompt
    assert "job_complete" in prompt
    assert "wait_for_delivery" not in prompt


def test_the_fixture_server_is_valid_python_with_a_mode_switch():
    compile(gate.FIXTURE_SERVER, "fixture-server", "exec")
    assert "/tmp/mailbox-mode" in gate.FIXTURE_SERVER
    assert gate.FIXTURE_SERVER.count("readOnlyHint=True") == 2


# ---------------------------------------------------------------------------
# A run against a scripted installation
# ---------------------------------------------------------------------------


class Scripted(gate.Gate):
    """A gate whose cluster and API are a script: what it would create is
    recorded, nothing is touched."""

    def __init__(self, args, tmp_path, *, pods=None):
        super().__init__(args)
        self.out = tmp_path / "out"
        self.calls: list[tuple[str, str]] = []
        self.kubes: list[tuple[str, ...]] = []
        self.sql: list[str] = []
        self._pods = list(pods or ["uid-1"])
        self.wake_jobs: list[dict] = []
        self.worker_jobs: list[dict] = []
        self.read: str | None = None

    def say(self, text):
        pass

    def login(self):
        self.token = "token"

    def kube(self, *argv, stdin=None, timeout=120):
        self.kubes.append(argv)
        if argv[:2] == ("get", "deploy"):
            return "image:tag"
        return ""

    def orchestrator_pod(self):
        return self._pods[0] if len(self._pods) == 1 else self._pods.pop(0)

    def psql(self, sql):
        self.sql.append(sql)
        return "3" if "information_schema" in sql else ""

    def rows(self, sql):
        if "officer = " in sql and "ORDER BY officer_role" in sql:
            shared = {"autonomy": "full", "mail": "connector-1", "owner_id": "user-1"}
            return [
                {
                    **shared,
                    "officer_role": "wake",
                    "trigger_type": "cron",
                    "cron_expr": "* * * * *",
                    "expert": gate.WAKE_EXPERT,
                    "backend": "none",
                    "max_fires_per_day": 2880,
                },
                {
                    **shared,
                    "officer_role": "worker",
                    "trigger_type": "manual",
                    "cron_expr": None,
                    "expert": "centurion",
                    "backend": "virtual",
                    "max_fires_per_day": 48,
                },
            ]
        return []

    def automation(self, automation_id):
        state = {"last_read_wake_job_id": self.read} if self.read else {}
        return {
            "enabled": True,
            "next_run_at": "soon" if automation_id == self.wake else None,
            "officer_state": state,
        }

    def jobs(self, automation_id):
        return self.wake_jobs if automation_id == self.wake else self.worker_jobs

    def call(self, method, path, body=None):
        self.calls.append((method, path))
        if path == "/api/models":
            return 200, [{"name": self.args.model}]
        if path == "/api/experts":
            return 200, [{"name": gate.WAKE_EXPERT}]
        if path == "/api/auth/me":
            return 200, {"id": "user-1"}
        if (method, path) == ("POST", "/api/projects"):
            return 201, {"id": "project-1"}
        if (method, path) == ("POST", "/api/datasources"):
            return 201, {"id": "connector-1"}
        officers = "/api/projects/project-1/officers"
        if (method, path) == ("PUT", f"{officers}/{gate.OFFICER}"):
            self.set_up = body
            return 200, {
                "name": gate.OFFICER,
                "state": body["state"],
                "wake": {"automation_id": "wake-1"},
                "worker": {"automation_id": "worker-1"},
                "memory_id": "memory-1",
            }
        if (method, path) == ("GET", officers):
            return 200, [{"name": gate.OFFICER}]
        if (method, path) == ("POST", f"{officers}/{gate.OFFICER}/release"):
            return 200, {"name": gate.OFFICER, "state": "Active"}
        if method == "DELETE" and path.startswith(officers):
            return 204, None
        return 200, {}


def _args(*extra):
    return gate.parser().parse_args([*CONFIRMED, *extra])


@pytest.fixture
def local(monkeypatch):
    """``kubectl config current-context`` answers local k3d; nothing else may
    be run."""

    def run(argv, **_):
        assert argv == ["kubectl", "config", "current-context"], argv
        return subprocess.CompletedProcess(argv, 0, stdout="k3d-srw\n", stderr="")

    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(gate.time, "sleep", lambda *_: None)


def test_a_context_that_is_not_local_stops_before_anything_is_created(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(
        subprocess,
        "run",
        lambda argv, **_: subprocess.CompletedProcess(
            argv, 0, stdout="main\n", stderr=""
        ),
    )
    run = Scripted(_args("--rows", "S"), tmp_path)

    with pytest.raises(SystemExit) as stopped:
        run.run()

    assert "not k3d-srw" in str(stopped.value)
    assert not any(method != "GET" for method, _ in run.calls)
    assert run.kubes == [] and run.sql == []


def test_an_installation_without_the_wake_expert_is_refused(tmp_path, local):
    class NoExpert(Scripted):
        def call(self, method, path, body=None):
            if path == "/api/experts":
                return 200, [{"name": "centurion"}]
            return super().call(method, path, body)

    run = NoExpert(_args("--rows", "S"), tmp_path)

    with pytest.raises(SystemExit) as stopped:
        run.run()

    assert gate.WAKE_EXPERT in str(stopped.value)
    assert ("POST", "/api/projects") not in run.calls


def test_the_set_up_goes_through_the_officers_route_and_writes_no_sql(tmp_path, local):
    run = Scripted(_args("--rows", "S"), tmp_path)

    assert run.run() == 0

    assert ("PUT", f"/api/projects/project-1/officers/{gate.OFFICER}") in run.calls
    assert ("POST", "/api/automations") not in run.calls
    # Set up on hold, so nothing fires before the rows were checked; both
    # halves get the model of the local router, the worker names the mailbox
    # and the wake check inherits it.
    assert run.set_up["state"] == "Held"
    assert run.set_up["wake"]["config"] == {"llm": {"model": "DeepSeek-V4.1-Flash"}}
    assert run.set_up["worker"]["connectors"] == {
        "mail": {"ref": {"uid": "connector-1"}}
    }
    assert "connectors" not in run.set_up["wake"]
    # Exercise the deployed wake instructions, including how to use memory.
    assert "prompt" not in run.set_up["wake"]
    # The gate reads the database and never writes it.
    assert run.sql and all(sql.lstrip().startswith("SELECT") for sql in run.sql)
    assert {entry["verdict"] for entry in run.ledger} == {gate.PASS}
    ledger = json.loads((run.out / "ledger.json").read_text())
    assert [entry["row"] for entry in ledger] == ["S"] * len(ledger)


def test_the_cleanup_runs_after_a_failed_check(tmp_path, local):
    class Broken(Scripted):
        def rows(self, sql):
            if "ORDER BY officer_role" in sql:
                return super().rows(sql)[:1]
            return super().rows(sql)

    run = Broken(_args("--rows", "S,1"), tmp_path)

    assert run.run() == 1

    assert any(entry["verdict"] == gate.FAIL for entry in run.ledger)
    # No further row ran, and everything the run created is taken down.
    assert {entry["row"] for entry in run.ledger} == {"S"}
    assert ("DELETE", f"/api/projects/project-1/officers/{gate.OFFICER}") in run.calls
    assert ("DELETE", "/api/datasources/connector-1") in run.calls
    assert ("DELETE", "/api/projects/project-1") in run.calls
    assert any(argv[:2] == ("delete", "pod,svc,configmap") for argv in run.kubes)
    assert (run.out / "summary.md").is_file()


def test_keep_leaves_the_fixtures(tmp_path, local):
    run = Scripted(_args("--rows", "S", "--keep"), tmp_path)

    run.run()

    assert not any(method == "DELETE" for method, _ in run.calls)


def test_a_crash_in_a_row_still_cleans_up_and_writes_the_ledger(tmp_path, local):
    class Crashing(Scripted):
        def row_1(self):
            raise RuntimeError("kubectl went away")

    run = Crashing(_args("--rows", "S,1"), tmp_path)

    with pytest.raises(RuntimeError):
        run.run()

    assert ("DELETE", "/api/projects/project-1") in run.calls
    assert (run.out / "ledger.json").is_file()


def test_a_row_under_which_the_orchestrator_was_replaced_is_inconclusive(
    tmp_path, local
):
    class Replaced(Scripted):
        def row_1(self):
            self.check("1", "a check that would have passed", True)
            self.check("1", "a check that would have failed", False)

    # Preflight and the row's start see uid-1; after the row it is uid-2.
    run = Replaced(_args("--rows", "S,1"), tmp_path, pods=["uid-1", "uid-2"])

    assert run.run() == 3

    row = [entry for entry in run.ledger if entry["row"] == "1"]
    assert {entry["verdict"] for entry in row} == {gate.INCONCLUSIVE}
    assert all("orchestrator was replaced" in entry["detail"] for entry in row)


# ---------------------------------------------------------------------------
# The rule every row is judged by
# ---------------------------------------------------------------------------


def _wake_job(status, outcome, job_id="wake-job-1"):
    return {
        "id": job_id,
        "status": status,
        "outcome": outcome,
        "officer_role": "wake",
        "origin": "wake_check",
    }


def _judged(tmp_path, wake_job, workers):
    run = Scripted(_args(), tmp_path)
    run.wake, run.worker = "wake-1", "worker-1"
    run.read = wake_job["id"]
    run.worker_jobs = [
        {"id": f"w{n}", "wake_job": wake_job["id"]} for n in range(workers)
    ]
    verdict, started = run.judge("x", wake_job)
    return verdict, len(started), run.ledger[0]["verdict"]


@pytest.mark.parametrize(
    ("status", "outcome", "workers", "expected"),
    [
        ("completed", "no_wake", 0, gate.PASS),
        ("completed", "no_wake", 1, gate.FAIL),
        ("completed", "wake", 1, gate.PASS),
        ("completed", "wake", 0, gate.FAIL),
        ("completed", "wake", 2, gate.FAIL),
        ("completed", None, 1, gate.PASS),
        ("failed", None, 1, gate.PASS),
        ("failed", "no_wake", 1, gate.PASS),
        ("failed", None, 0, gate.FAIL),
        ("cancelled", None, 1, gate.PASS),
        ("cancelled", None, 2, gate.FAIL),
    ],
)
def test_a_recorded_no_starts_none_and_anything_else_exactly_one(
    tmp_path, local, status, outcome, workers, expected
):
    _verdict, _count, recorded = _judged(tmp_path, _wake_job(status, outcome), workers)
    assert recorded == expected


def test_a_job_that_is_not_marked_as_a_wake_check_fails_the_row(tmp_path, local):
    job = {**_wake_job("completed", "no_wake"), "origin": "automation"}
    run = Scripted(_args(), tmp_path)
    run.wake, run.worker, run.read = "wake-1", "worker-1", job["id"]

    run.judge("x", job)

    assert [entry["verdict"] for entry in run.ledger] == [gate.PASS, gate.FAIL]


def test_the_exit_code_tells_a_failure_from_an_inconclusive_run(tmp_path, local):
    class OneInconclusive(Scripted):
        def row_1(self):
            self.record("1", "the small model never said no", gate.INCONCLUSIVE)

    assert OneInconclusive(_args("--rows", "S,1"), tmp_path).run() == 3


# ---------------------------------------------------------------------------
# Holding a worker job
# ---------------------------------------------------------------------------


class Stepping(Scripted):
    """A job whose status follows a script, one step per read."""

    def __init__(self, args, tmp_path, statuses):
        super().__init__(args, tmp_path)
        self.statuses = list(statuses)

    def job_status(self, job_id):
        return self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]


def test_worker_waits_in_the_fixture_without_a_job_control_claim(tmp_path, local):
    run = Stepping(_args(), tmp_path, ["created", "processing"])
    run.delivery_hold(True)
    assert run.hold_job("job-1") == "processing"
    run.delivery_hold(False)
    assert not run.calls
    assert [cmd[3:] for cmd in run.kubes] == [
        ("touch", "/tmp/hold-delivery"),
        ("rm", "-f", "/tmp/hold-delivery"),
    ]


def test_a_worker_that_cannot_be_held_makes_the_row_inconclusive(tmp_path, local):
    run = Stepping(_args(), tmp_path, ["created", "completed"])
    run.wake, run.worker = "wake-1", "worker-1"
    run.row_4({"id": "job-1"})
    assert [entry["verdict"] for entry in run.ledger] == [gate.INCONCLUSIVE]
    assert "completed" in run.ledger[0]["detail"]
    assert not run.calls


def test_worker_that_finishes_mid_observation_cannot_pass(tmp_path, local):
    run = Stepping(_args(), tmp_path, ["processing", "completed"])
    run.wake, run.worker = "wake-1", "worker-1"
    run.row_4({"id": "job-1"})
    assert run.ledger[-1]["verdict"] == gate.INCONCLUSIVE
    assert not run.calls


def test_both_busy_worker_prompts_wait_for_the_fixture_only():
    for prompt in (gate.WORKER_PROMPT, gate.OUTSIDE_PROMPT):
        assert "wait_for_delivery" in prompt
    assert "wait_for_delivery" not in gate.QUEUED_PROMPT


def test_a_check_already_in_flight_at_the_mailbox_switch_is_judged(tmp_path, local):
    run = Scripted(_args(), tmp_path)
    run.wake, run.worker = "wake-1", "worker-1"
    run.wake_jobs = [
        _wake_job("completed", "no_wake", "previous"),
        _wake_job("processing", None, "fresh"),
    ]
    run.read = "previous"
    assert run.read_wake_jobs() == {"previous"}
    run.wake_jobs[-1]["status"] = "completed"
    assert run.read_wake_jobs() == {"previous"}


@pytest.mark.parametrize(
    ("steps", "expected"), [([], False), ([0], True), ([1], False), ([0, 0], False)]
)
def test_worker_start_notice_is_exactly_one_inbox_item(
    tmp_path, local, steps, expected
):
    run = Scripted(_args(), tmp_path)
    run.rows = lambda sql: [{"steps": value} for value in steps]
    assert run.start_notice("job-1") is expected


@pytest.mark.parametrize("copied", [True, False])
def test_memory_row_checks_an_independent_answer_and_cleans_up(tmp_path, local, copied):
    class MemoryRun(Scripted):
        marker = None

        def call(self, method, path, body=None):
            if path.endswith("/memory"):
                return 200, {
                    "available": True,
                    "content": self.marker or "",
                    "source": "memory/memory-1/MEMORY.md",
                }
            if path.endswith("/run-now"):
                if "worker-1" in path:
                    self.marker = body["prompt"].split("marker is ")[1].split('"')[0]
                    target = self.worker_jobs
                else:
                    assert self.marker and self.marker not in body["prompt"]
                    target = self.wake_jobs
                job = {
                    "id": path.split("/")[-2],
                    "status": "completed",
                    "outcome": "no_wake",
                    "wake_job": None,
                    "description": body["prompt"],
                }
                target.append(job)
                return 200, {"job": job}
            return super().call(method, path, body)

        def rows(self, sql):
            if "freeze_data::text" in sql:
                assert sql.startswith("SELECT") and self.marker in sql
                return [{"copied": copied}]
            return super().rows(sql)

    run = MemoryRun(_args("--rows", "M"), tmp_path)
    assert run.run() == (0 if copied else 1)
    assert len(run.ledger) == 5
    assert ("POST", "/api/datasources") not in run.calls
    assert ("DELETE", "/api/projects/project-1") in run.calls
    assert gate.refusal(_args("--rows", "S,M"))


def test_mail_replay_is_isolated_and_opt_in(no_cluster):
    assert "T" not in gate.DEFAULT_ROWS
    assert gate.refusal(_args("--rows", "T")) is None
    assert gate.refusal(_args("--rows", "T", "--model", "GLM-5.3-Flash-NVFP4")) is None
    for extra in (
        ["--keep"],
        ["--run-id", "ofg-00000000"],
        ["--model", "other"],
        ["--model", "gpt-6.3-astra"],
        ["--worker-expert", "other"],
        ["--context", "main"],
    ):
        assert gate.refusal(_args("--rows", "T", *extra))
    assert gate.refusal(_args("--rows", "S,T"))


@pytest.mark.parametrize(
    "group, configured, suffix",
    [
        ("System: Local Router", True, ""),
        ("System: Local Router", False, ""),
        ("System: Local Router", True, "-unrelated"),
        ("System: Other", True, ""),
    ],
)
def test_mail_replay_checks_the_selected_route(
    tmp_path, local, group, configured, suffix
):
    class Catalog(Scripted):
        def call(self, method, path, body=None):
            if path == "/api/models":
                return 200, {
                    "groups": [
                        {
                            "provider": "system",
                            "group": group,
                            "configured": configured,
                            "models": [self.args.model + suffix],
                        }
                    ]
                }
            return super().call(method, path, body)

    run = Catalog(_args("--rows", "T", "--model", "GLM-5.3-Flash-NVFP4"), tmp_path)
    if group == "System: Local Router" and configured and not suffix:
        run.preflight()
    else:
        with pytest.raises(SystemExit, match="local router"):
            run.preflight()
        assert not run.calls
