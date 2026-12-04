"""Only the documented container startup combinations cross the public wire."""

from datetime import datetime, timedelta, timezone

import pytest

from orchestrator.database.container_startup_stage import public_workspace_creation_view


SCHEDULED = datetime(2026, 9, 28, 12, 0, tzinfo=timezone.utc)


def receipt(**changes):
    return {
        "startup_protocol_version": 1,
        "phase": "runtime_bound",
        "result_kind": None,
        "settled_at": None,
        "cancel_requested_at": None,
        "workspace_status": "creating",
        "startup_stage": "scheduling",
        "startup_state": "observing",
        "startup_reason_code": "observation_pending",
        "scheduled_at": None,
        "ready_budget_seconds": None,
        "pull_budget_seconds": None,
        "ssh_budget_seconds": None,
        "startup_exit_code": None,
        "secret_claim_token": "must-never-leave",
        **changes,
    }


@pytest.mark.parametrize(
    "state,reason",
    [
        ("observing", "observation_pending"),
        ("observing", "scheduling_other"),
        ("waiting_capacity", "scheduler_unschedulable"),
        ("waiting_capacity", "insufficient_capacity"),
    ],
)
def test_unscheduled_public_shape_has_no_deadline_or_authority(state, reason):
    view = public_workspace_creation_view(
        receipt(startup_state=state, startup_reason_code=reason)
    )
    assert view == {
        "stage": "scheduling",
        "state": state,
        "reason_code": reason,
        "readiness_deadline_at": None,
        "exit_code": None,
    }


@pytest.mark.parametrize(
    "state,reason",
    [
        ("starting", "scheduled"),
        ("attention", "invalid_image"),
        ("attention", "invalid_configuration"),
        ("attention", "pull_deadline"),
        ("attention", "readiness_deadline"),
        ("attention", "ssh_deadline"),
        ("attention", "network_policy_unenforced"),
        ("attention", "network_gate_unreachable"),
    ],
)
def test_scheduled_public_hard_deadline_does_not_include_ssh(state, reason):
    view = public_workspace_creation_view(
        receipt(
            startup_stage="readiness",
            startup_state=state,
            startup_reason_code=reason,
            scheduled_at=SCHEDULED,
            ready_budget_seconds=180,
            pull_budget_seconds=300,
            ssh_budget_seconds=40,
        )
    )
    assert view == {
        "stage": "readiness",
        "state": state,
        "reason_code": reason,
        "readiness_deadline_at": SCHEDULED + timedelta(seconds=300),
        "exit_code": None,
    }


@pytest.mark.parametrize(
    "change",
    [
        {"startup_reason_code": "raw scheduler text"},
        {
            "startup_state": "attention",
            "startup_reason_code": "scheduler_unschedulable",
        },
        {"startup_stage": "readiness", "scheduled_at": None},
        {"phase": "settled"},
        {"cancel_requested_at": SCHEDULED},
    ],
)
def test_malformed_or_inactive_v1_receipt_is_not_projected(change):
    assert public_workspace_creation_view(receipt(**change)) is None


def test_legacy_open_receipt_projects_a_null_exit_code():
    view = public_workspace_creation_view(
        receipt(
            startup_protocol_version=None,
            startup_stage=None,
            startup_state=None,
            startup_reason_code=None,
        )
    )
    assert view == {
        "stage": "scheduling",
        "state": "observing",
        "reason_code": "observation_pending",
        "readiness_deadline_at": None,
        "exit_code": None,
    }


@pytest.mark.parametrize("code", [3, 0])
def test_container_exited_projects_only_its_integer_exit_code(code):
    view = public_workspace_creation_view(
        receipt(
            startup_stage="readiness",
            startup_state="attention",
            startup_reason_code="container_exited",
            startup_exit_code=code,
            scheduled_at=SCHEDULED,
            ready_budget_seconds=180,
            pull_budget_seconds=300,
            ssh_budget_seconds=40,
        )
    )
    assert view == {
        "stage": "readiness",
        "state": "attention",
        "reason_code": "container_exited",
        "readiness_deadline_at": SCHEDULED + timedelta(seconds=300),
        "exit_code": code,
    }


@pytest.mark.parametrize(
    "change",
    [
        {"startup_reason_code": "container_exited", "startup_exit_code": None},
        {"startup_reason_code": "container_exited", "startup_exit_code": True},
        {"startup_reason_code": "container_exited", "startup_exit_code": "3"},
        {"startup_reason_code": "invalid_image", "startup_exit_code": 3},
        {"startup_reason_code": "network_policy_unenforced", "startup_exit_code": 1},
        {"startup_reason_code": "network_gate_unreachable", "startup_exit_code": 3},
        {"startup_reason_code": "container_stopped", "startup_exit_code": None},
    ],
    ids=[
        "no-code",
        "bool-code",
        "text-code",
        "code-on-invalid",
        "code-on-unenforced",
        "code-on-unreachable",
        "unknown-reason",
    ],
)
def test_malformed_or_unknown_exit_shapes_are_not_projected(change):
    row = receipt(
        startup_stage="readiness",
        startup_state="attention",
        scheduled_at=SCHEDULED,
        ready_budget_seconds=180,
        pull_budget_seconds=None,
        ssh_budget_seconds=40,
        **change,
    )
    assert public_workspace_creation_view(row) is None


@pytest.mark.parametrize(
    "reason", ["network_policy_unenforced", "network_gate_unreachable"]
)
def test_a_failed_start_up_check_is_attention_only(reason):
    for stage, state in (("scheduling", "observing"), ("readiness", "starting")):
        row = receipt(
            startup_stage=stage,
            startup_state=state,
            startup_reason_code=reason,
            scheduled_at=SCHEDULED if stage == "readiness" else None,
            ready_budget_seconds=180,
            pull_budget_seconds=None,
            ssh_budget_seconds=40,
        )
        assert public_workspace_creation_view(row) is None
