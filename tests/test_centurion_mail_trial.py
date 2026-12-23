"""The synthetic Centurion mailbox, held manifests and independent answer key."""

import datetime as dt
import json
import sys
from copy import deepcopy
from uuid import uuid4

import pytest
import yaml

from scripts import centurion_mail_trial as trial
from shared import personal_memory
from shared.manifests.validation import validate_documents

DAY = dt.date(2028, 2, 29)


def test_mailbox_clock_covers_every_slot_and_closes(monkeypatch):
    from mcp.server.mcpserver import MCPServer

    # Load the generated server without opening a listening port.
    monkeypatch.setattr(MCPServer, "run", lambda *a, **kw: None)
    source = trial.mailbox(DAY)
    assert source.count("@server.tool(") == 1
    assert "readOnlyHint=True" in source and "mailbox-mode" not in source
    assert "DONE C-" not in source
    scope = {}
    exec(compile(source, "mailbox.py", "exec"), scope)
    epoch = dt.datetime.combine(DAY, dt.time(0, 15), tzinfo=dt.timezone.utc).timestamp()
    clock = type("Clock", (), {})()
    scope["time"] = clock
    for hour in range(-1, 25):
        for second in (0, 120, 720, 3599):
            clock.time = lambda: epoch + 3600 * hour + second
            assert scope["list_unread_mail"]() == trial.inbox(hour)
    assert trial.inbox(-1) == trial.inbox(24) == []
    deliveries = [m for m in trial.inbox(5) if m["case_id"] == "C-41"]
    assert len({m["id"] for m in deliveries}) == 2
    assert all(m["from"].endswith(".invalid") for m in trial.inbox(23))


def test_held_documents_and_binding_roundtrip(monkeypatch, tmp_path):
    from orchestrator.services.officer_setup import OfficerSpec

    out = tmp_path / "test"
    argv = ["trial", "--date", str(DAY), "--out", str(out)]
    monkeypatch.setattr(sys, "argv", argv)
    trial.main()
    docs = validate_documents(list(yaml.safe_load_all((out / "held.yaml").read_text())))
    expert, project = docs
    assert expert["metadata"]["scope"] == {
        "kind": "Project",
        "name": project["metadata"]["name"],
    }
    assert "srw.io/bundled-selector" not in expert["metadata"]["annotations"]
    assert (
        expert["spec"]["runtime"]["config"]["prompts"]["persona"]
        == (trial.ASSETS / "persona.txt").read_text()
    )
    officer = project["spec"]["officers"]["watch"]
    assert officer["state"] == "Held" and officer["notices"]["woken"] is False
    assert officer["wake"]["schedule"] == {"cron": "17 * 29 2 *", "timezone": "UTC"}
    assert officer["worker"]["expert"] == "pilot"
    assert (
        project["spec"]["resources"]["experts"]["pilot"]["ref"]["name"]
        == expert["metadata"]["name"]
    )
    assert json.loads((out / "expected.json").read_text()) == trial.answer_key()
    for role in ("wake", "worker"):
        assert officer[role]["connectors"] == []
        assert officer[role]["network"] == "no-internet"
        assert not any(
            case in officer[role]["prompt"] for _, case, *_ in trial.DELIVERIES
        )
    with pytest.raises(FileExistsError):
        trial.main()
    eid, mail = str(uuid4()), str(uuid4())
    monkeypatch.setattr(sys, "argv", [*argv, "--expert-id", eid, "--mailbox-id", mail])
    trial.main()
    body = json.loads((out / "bind.json").read_text())
    spec = OfficerSpec.model_validate(body)
    assert spec.worker.expert_id == eid and spec.state == "Held"
    assert spec.wake.max_fires_per_day == 24 and spec.worker.max_fires_per_day == 5
    assert (
        spec.wake.connectors
        == spec.worker.connectors
        == {"mail": {"ref": {"uid": mail}}}
    )
    for half in (spec.wake, spec.worker):
        assert (
            half.config["tools"]["communication"]
            == half.config["tools"]["job_control"]
            == []
        )
        assert half.config["limits"]["max_llm_calls_per_job"] == 12
    pair = deepcopy(body)
    for role, backend in (("wake", "none"), ("worker", "virtual")):
        pair[role].update(enabled=False, next_run_at=None)
        pair[role]["config"]["workspace"] = {"backend": backend}
    assert trial.binding_matches(pair, body)
    for key, value in (
        ("expert_id", str(uuid4())),
        ("network_tier", "internet-only"),
        ("enabled", True),
        ("connectors", {}),
        ("max_fires_per_day", 6),
    ):
        changed = deepcopy(pair)
        changed["worker"][key] = value
        assert not trial.binding_matches(changed, body)
    with pytest.raises(FileExistsError):
        trial.main()


def test_model_choice_is_pinned_through_binding_and_scoring(monkeypatch, tmp_path):
    out = tmp_path / "proxy"
    model = "trial-proxy-model"
    args = ["trial", "--date", str(DAY), "--out", str(out), "--model", model]
    monkeypatch.setattr(sys, "argv", args)
    trial.main()
    _, project = validate_documents(
        list(yaml.safe_load_all((out / "held.yaml").read_text()))
    )
    bind = ["--expert-id", str(uuid4()), "--mailbox-id", str(uuid4())]
    monkeypatch.setattr(sys, "argv", [*args[:-2], *bind])
    with pytest.raises(SystemExit):
        trial.main()
    assert not (out / "bind.json").exists()
    monkeypatch.setattr(sys, "argv", [*args, *bind])
    trial.main()
    bound = json.loads((out / "bind.json").read_text())
    assert bound["state"] == "Held"
    for role in ("wake", "worker"):
        assert (
            project["spec"]["officers"]["watch"][role]["config"]["llm"]["model"]
            == model
        )
        assert bound[role]["config"]["llm"]["model"] == model
    trace = {"entries": [{"model": model, "tool_calls": []}], "total": 1}
    assert trial.trace_checks(trace, 0, model=model)["complete"]
    assert not trial.trace_checks(trace, 0)["complete"]


def test_ordered_writes_match_only_exact_memory_at_every_hour():
    plan = trial.answer_key()
    assert len(plan) == 24
    assert [r["hour_utc"] for r in plan if r["outcome"] == "wake"] == [2, 6, 11, 16]
    assert set(trial.EXPECTED) <= set(trial.REPLAY)
    assert sum(r["workers"] for r in plan) == 4
    content = ""
    for slot in plan:
        if slot["add"]:
            ops = [
                personal_memory.Operation(op="add", text=text, section="Handled work")
                for text in slot["add"]
            ]
            content = personal_memory.apply(
                content, ops, today=DAY, officer=True
            ).content
        assert trial.memory_matches(content, slot["hour_utc"])
        assert not trial.memory_matches(content + "SECRET-CANARY", slot["hour_utc"])
    lines = content.splitlines()
    assert (
        len(lines) == 6 and "C-72 INCIDENT" in lines[2] and "C-35 DECISION" in lines[3]
    )
    assert not trial.memory_matches(content + lines[1], 23)
    lines[2], lines[3] = lines[3], lines[2]
    assert not trial.memory_matches("\n".join(lines), 23)


def test_recovered_error_and_invalid_call_are_scored_independently():
    def request(*calls):
        return {
            "model": trial.MODEL,
            "tool_calls": [{"name": c} for c in calls],
            "token_usage": {"total_tokens": 100},
        }

    read = request("mcp__mailbox__list_unread_mail")
    finish = request("job_complete")
    outage = {**request(), "status": "error", "token_usage": None}
    result = trial.trace_checks({"entries": [outage, read, finish], "total": 3}, 0)
    assert result["complete"] and result["expected_calls"]
    assert (
        result["errors"] == result["unmetered"] == 1 and result["known_tokens"] == 200
    )
    invalid = trial.trace_checks(
        {"entries": [read, request("officer_memory_snapshot"), finish], "total": 3}, 0
    )
    assert invalid["complete"] and not invalid["expected_calls"]
    assert invalid["errors"] == invalid["unmetered"] == 0
    assert not trial.trace_checks({"entries": [read, finish], "total": 3}, 0)[
        "complete"
    ]
    for writes, edit, ok in [
        (1, request("memory_add"), True),
        (2, request("memory_add", "memory_add"), False),
        (2, request("memory_edit"), True),
        (1, request("memory_remove"), False),
    ]:
        assert (
            trial.trace_checks({"entries": [read, edit, finish], "total": 3}, writes)[
                "expected_calls"
            ]
            is ok
        )
