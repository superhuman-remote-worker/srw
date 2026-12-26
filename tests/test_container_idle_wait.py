"""Which container jobs wait for a person, and which Pod they wait on."""

from datetime import datetime, timezone
from uuid import UUID, uuid4

import pytest

from orchestrator.services.vm_idle_phase_approval import (
    approval_source_snapshot,
    review_source_snapshot,
)
from shared.container_idle_wait import (
    automatic_cleanup_refuses,
    container_job_runtime_identity,
    container_job_wait_kind,
)
from shared.workspace_idle_policy import IdleEpisode, RuntimeIdentity, episode_document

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


@pytest.mark.parametrize(
    ("snapshot", "freeze_type", "wait_kind"),
    [
        (review_source_snapshot, "job_complete", "human_review"),
        (approval_source_snapshot, "phase_boundary", "human_approval"),
    ],
)
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
def test_only_a_vm_episode_enters_the_approval_protocols(
    snapshot, freeze_type, wait_kind, lane
):
    job_id = str(uuid4())

    def job(backend):
        episode = IdleEpisode(
            episode_id=str(uuid4()),
            revision=1,
            wait_kind=wait_kind,
            wait_key=str(uuid4()),
            entered_at=datetime.now(timezone.utc),
            override_until=None,
            extend_count=0,
            runtime_identity=RuntimeIdentity(
                "job", job_id, backend, str(uuid4()), str(uuid4())
            ),
        )
        return {
            "id": job_id,
            "status": "pending_review",
            "execution_lane": lane,
            "freeze_data": {"freeze_type": freeze_type},
            "workspace_idle_revision": 1,
            "workspace_idle_episode": episode_document(episode),
        }

    assert snapshot(job("vm")) is not None
    assert snapshot(job("kubernetes")) is None


ENDED = ("completed", "failed", "cancelled")


@pytest.mark.parametrize(
    ("status", "agent", "freeze", "context", "refused"),
    [
        ("processing", None, None, {}, True),
        ("created", None, None, {}, True),
        ("pending_review", None, None, {}, False),
        ("waiting_for_reply", None, None, {}, False),
        ("reviewing", None, None, {}, False),
        ("pending_review", "agent", None, {}, True),
        # A paused job is picked up again, unless a person or a freeze holds it.
        ("paused", None, None, {}, True),
        ("paused", None, {"freeze_type": "phase_boundary"}, {}, False),
        ("paused", None, None, {"_operator_pause_hold": PUBLIC_PAUSE}, False),
        ("paused", None, None, {"_operator_pause_hold": {}}, True),
        (
            "paused",
            None,
            None,
            {"_operator_pause_hold": PUBLIC_PAUSE, "_worker_execution_hold": {}},
            True,
        ),
        ("paused", "agent", None, {"_operator_pause_hold": PUBLIC_PAUSE}, True),
        *((status, "agent", None, {}, False) for status in ENDED),
        *((status, None, None, {}, False) for status in ENDED),
    ],
)
def test_whom_the_automatic_cleanup_refuses(status, agent, freeze, context, refused):
    assert (
        automatic_cleanup_refuses(
            status=status, assigned_agent_id=agent, freeze_data=freeze, context=context
        )
        is refused
    )
