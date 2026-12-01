"""Which container jobs wait for a person, and which Pod they wait on."""

from uuid import UUID, uuid4

import pytest

from shared.container_idle_wait import (
    container_job_runtime_identity,
    container_job_wait_kind,
)
from shared.workspace_idle_policy import RuntimeIdentity

PUBLIC_PAUSE = {"version": 1, "source": "public_pause", "hold_id": "h1"}


def test_wait_kinds():
    def kind(status, context=None):
        return container_job_wait_kind(
            status=status, assigned_agent_id=None, context=context or {}
        )

    assert kind("pending_review") == "human_review"
    assert kind("waiting_for_reply") == "human_message"
    assert kind("paused", {"_operator_pause_hold": PUBLIC_PAUSE}) == "human_pause"
    assert kind("paused") is None
    assert (
        kind(
            "paused",
            {
                "_operator_pause_hold": PUBLIC_PAUSE,
                "_worker_execution_hold": {"reason": "unknown"},
            },
        )
        is None
    )
    for status in ("reviewing", "processing", "completed"):
        assert kind(status) is None


@pytest.mark.parametrize(
    "hold",
    [
        {**PUBLIC_PAUSE, "source": "workspace_recovery_exhausted"},
        {**PUBLIC_PAUSE, "version": 2},
        {**PUBLIC_PAUSE, "version": True},
        {**PUBLIC_PAUSE, "hold_id": ""},
        {"version": 1, "source": "public_pause"},
        "public_pause",
    ],
)
def test_only_the_public_pause_hold_is_a_wait(hold):
    assert (
        container_job_wait_kind(
            status="paused",
            assigned_agent_id=None,
            context={"_operator_pause_hold": hold},
        )
        is None
    )


@pytest.mark.parametrize(
    "status",
    [
        "pending_review",
        "waiting_for_reply",
        "paused",
        "reviewing",
        "processing",
        "completed",
    ],
)
def test_an_assigned_agent_is_never_a_wait(status):
    assert (
        container_job_wait_kind(
            status=status,
            assigned_agent_id="a",
            context={"_operator_pause_hold": PUBLIC_PAUSE},
        )
        is None
    )


def _context(job_runtime):
    generation, uid = job_runtime
    return {
        "workspace_container": {
            "provisioner": "k8s",
            "status": "ready",
            "_runtime_incarnation": uid,
        },
        "_workspace_binding": {"kind": "remote", "generation": generation},
    }


@pytest.fixture
def job_runtime():
    return str(uuid4()), str(uuid4())


def test_runtime_identity_needs_a_ready_k8s_pod_and_a_binding(job_runtime):
    job_id = str(uuid4())
    generation, uid = job_runtime
    assert container_job_runtime_identity(job_id, _context(job_runtime)) == (
        RuntimeIdentity("job", job_id, "kubernetes", generation, uid)
    )
    # Database drivers hand out UUID objects for id columns.
    assert container_job_runtime_identity(UUID(job_id), _context(job_runtime)) == (
        RuntimeIdentity("job", job_id, "kubernetes", generation, uid)
    )

    def without(change):
        context = _context(job_runtime)
        change(context)
        return container_job_runtime_identity(job_id, context)

    assert (
        without(lambda c: c["workspace_container"].update(provisioner="docker")) is None
    )
    assert (
        without(lambda c: c["workspace_container"].update(status="suspended")) is None
    )
    assert (
        without(lambda c: c["workspace_container"].update(_runtime_incarnation="pod-1"))
        is None
    )
    assert without(lambda c: c.pop("_workspace_binding")) is None
    assert without(lambda c: c["_workspace_binding"].update(kind="local")) is None
    assert without(lambda c: c["_workspace_binding"].update(generation="7")) is None
